#include "duckskein/planning/distributed_plan.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/join_filter_pushdown.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/execution/operator/join/physical_blockwise_nl_join.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/join/physical_iejoin.hpp"
#include "duckdb/execution/operator/join/physical_piecewise_merge_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/projection/physical_unnest.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_unnest_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/snapshot_scan.hpp"

#include <functional>

namespace duckdb {
namespace duckskein {

namespace {

using RefChecker = std::function<void(const BoundReferenceExpression &)>;

constexpr idx_t MAX_DYNAMIC_FILTER_DEPTH = 64;
constexpr idx_t MAX_DYNAMIC_FILTER_NODES = 65536;
// SelectivityStats::Update asserts n_vectors_to_check < VECTOR_PAUSE (10).
constexpr idx_t SELECTIVITY_VECTOR_PAUSE = 10;

void RecordSharedDynamicFilterType(unordered_map<const DynamicFilterData *, LogicalType> &shared_types,
                                   const DynamicFilterData &filter_data, const LogicalType &value_type) {
	const auto inserted = shared_types.emplace(&filter_data, value_type);
	if (!inserted.second && inserted.first->second != value_type) {
		throw SerializationException("decoded dynamic filter has mismatched producer and consumer types");
	}
}

void ValidateCanonicalVirtualColumnType(column_t col_id, const LogicalType &type) {
	if ((col_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME && type != LogicalType::VARCHAR) ||
	    (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX && type != LogicalType::UBIGINT) ||
	    (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER && type != LogicalType::BIGINT) ||
	    (col_id == COLUMN_IDENTIFIER_EMPTY && type != LogicalType::BOOLEAN) ||
	    (col_id == COLUMN_IDENTIFIER_ROW_ID && type != LogicalType::BIGINT) ||
	    (col_id == COLUMN_IDENTIFIER_ROW_NUMBER && type != LogicalType::BIGINT)) {
		throw SerializationException("decoded table scan virtual column has an invalid canonical type");
	}
}

LogicalType ResolveScanColumnType(const PhysicalTableScan &scan, const ColumnIndex &col_idx) {
	const auto *mf_bind = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
	const auto *ts_bind = !mf_bind ? dynamic_cast<const TableScanBindData *>(scan.bind_data.get()) : nullptr;
	if (col_idx.IsVirtualColumn()) {
		const auto primary = col_idx.GetPrimaryIndex();
		const auto it = scan.virtual_columns.find(primary);
		if (it == scan.virtual_columns.end() || col_idx.IsPushdownExtract()) {
			throw SerializationException("decoded table scan references an invalid virtual column");
		}
		ValidateSnapshotType(it->second.type);
		if (mf_bind) {
			const auto mf_it = mf_bind->virtual_columns.find(primary);
			if (mf_it == mf_bind->virtual_columns.end() || mf_it->second.type != it->second.type) {
				throw SerializationException("decoded multi-file scan virtual column does not match bind_data");
			}
			ValidateCanonicalVirtualColumnType(primary, it->second.type);
		} else if (ts_bind) {
			const auto table_vcols = ts_bind->table.GetVirtualColumns();
			const auto table_it = table_vcols.find(primary);
			if (table_it == table_vcols.end() || table_it->second.type != it->second.type) {
				throw SerializationException("decoded table scan virtual column does not match catalog table");
			}
		}
		return it->second.type;
	}
	// DeserializeTableScan guarantees HasPrimaryIndex() and GetPrimaryIndex() < scan.returned_types.size() for
	// non-virtual column_ids.
	D_ASSERT(col_idx.HasPrimaryIndex() && col_idx.GetPrimaryIndex() < scan.returned_types.size());
	const auto primary = col_idx.GetPrimaryIndex();
	const auto &root_type = scan.returned_types[primary];
	ValidateSnapshotType(root_type);
	if (mf_bind) {
		const auto &global_columns =
		    mf_bind->reader_bind.schema.empty() ? mf_bind->columns : mf_bind->reader_bind.schema;
		const bool is_generated = mf_bind->IsGeneratedColumn(primary);
		if ((!is_generated && primary >= global_columns.size()) ||
		    (primary < global_columns.size() && global_columns[primary].type != mf_bind->types[primary]) ||
		    primary >= mf_bind->columns.size() || mf_bind->columns[primary].type != mf_bind->types[primary]) {
			throw SerializationException("decoded multi-file scan column type does not match bind_data schema");
		}
		if (is_generated) {
			bool bad_generated =
			    (mf_bind->reader_bind.filename_idx.IsValid() &&
			     mf_bind->reader_bind.filename_idx.GetIndex() == primary &&
			     mf_bind->types[primary] != LogicalType::VARCHAR) ||
			    (mf_bind->reader_bind.file_row_number_idx.IsValid() &&
			     mf_bind->reader_bind.file_row_number_idx.GetIndex() == primary &&
			     (mf_bind->types[primary] != LogicalType::BIGINT ||
			      !mf_bind->virtual_columns.count(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER) ||
			      mf_bind->virtual_columns.at(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER).type !=
			          LogicalType::BIGINT));
			for (const auto &hp : mf_bind->reader_bind.hive_partitioning_indexes) {
				if (hp.index == primary &&
				    mf_bind->types[primary] != mf_bind->file_options.GetHiveLogicalType(hp.value)) {
					bad_generated = true;
				}
			}
			if (bad_generated) {
				throw SerializationException("decoded multi-file scan generated column has an invalid type");
			}
		}
	} else if (ts_bind) {
		const auto &columns = ts_bind->table.GetColumns();
		if (primary >= columns.LogicalColumnCount() || columns.GetColumn(LogicalIndex(primary)).Generated() ||
		    root_type != columns.GetColumn(LogicalIndex(primary)).Type()) {
			throw SerializationException("decoded table scan column does not match catalog table schema");
		}
	}
	if (!col_idx.IsPushdownExtract()) {
		if (col_idx.HasType()) {
			throw SerializationException("decoded FULL_READ table scan column_id cannot carry type info");
		}
		return root_type;
	}
	const ColumnIndex *node = &col_idx;
	const LogicalType *cur_type = &root_type;
	idx_t depth = 0;
	while (node->IsPushdownExtract()) {
		if (++depth > MAX_DYNAMIC_FILTER_DEPTH || !node->HasType() || node->GetChildIndexes().size() != 1) {
			throw SerializationException("decoded table scan pushdown extract column_id is malformed");
		}
		ValidateSnapshotType(node->GetType(), depth);
		const auto &child = node->GetChildIndexes()[0];
		if (child.HasPrimaryIndex()) {
			if (cur_type->id() != LogicalTypeId::STRUCT || node->GetType().id() != LogicalTypeId::STRUCT ||
			    child.GetPrimaryIndex() >= StructType::GetChildTypes(*cur_type).size() ||
			    child.GetPrimaryIndex() >= StructType::GetChildTypes(node->GetType()).size()) {
				throw SerializationException("decoded table scan STRUCT pushdown extract is invalid");
			}
			cur_type = &StructType::GetChildTypes(*cur_type)[child.GetPrimaryIndex()].second;
		} else if (cur_type->id() != LogicalTypeId::VARIANT || node->GetType().id() != LogicalTypeId::VARIANT) {
			throw SerializationException("decoded table scan VARIANT pushdown extract is invalid");
		}
		node = &child;
	}
	if (!node->HasType() || node->HasChildren()) {
		throw SerializationException("decoded table scan pushdown extract leaf is malformed");
	}
	ValidateSnapshotType(node->GetType(), depth + 1);
	return node->GetType();
}

void ValidateExpressionDynamicFilters(const Expression &expr,
                                      unordered_map<const DynamicFilterData *, LogicalType> &shared_types,
                                      idx_t &visited_nodes, idx_t depth, bool in_select_context,
                                      bool require_single_col_ref, const RefChecker &check_ref) {
	if (depth > MAX_DYNAMIC_FILTER_DEPTH || ++visited_nodes > MAX_DYNAMIC_FILTER_NODES) {
		throw SerializationException("decoded expression exceeds maximum nesting depth or size");
	}
	auto visit_child = [&](const unique_ptr<Expression> &child, bool child_select_context, bool child_single_col_ref,
	                       const RefChecker &child_check_ref) {
		if (child) {
			ValidateExpressionDynamicFilters(*child, shared_types, visited_nodes, depth + 1, child_select_context,
			                                 child_single_col_ref, child_check_ref);
		}
	};
	auto visit_value = [&](const unique_ptr<Expression> &child) {
		visit_child(child, /*in_select_context=*/false, require_single_col_ref, check_ref);
	};
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
		if (check_ref) {
			check_ref(expr.Cast<BoundReferenceExpression>());
		}
		return;
	case ExpressionClass::BOUND_FUNCTION: {
		const auto &func = expr.Cast<BoundFunctionExpression>();
		const auto &func_name = func.Function().GetName();
		const auto &children = func.GetChildren();
		if (func_name == DynamicFilterScalarFun::NAME) {
			const auto *dyn_data = dynamic_cast<const DynamicFilterFunctionData *>(func.BindInfo().get());
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN || !dyn_data) {
				throw SerializationException("decoded dynamic filter has invalid arity, return type, or metadata");
			}
			if (!in_select_context) {
				throw SerializationException("decoded dynamic filter requires a selection context");
			}
			visit_value(children[0]);
			if (dyn_data->filter_data) {
				const auto &input_type = children[0]->GetReturnType();
				ValidateDynamicFilterData(*dyn_data->filter_data, input_type, depth + 1);
				RecordSharedDynamicFilterType(shared_types, *dyn_data->filter_data, input_type);
			}
			return;
		}
		if (func_name == OptionalFilterScalarFun::NAME || func_name == SelectivityOptionalFilterScalarFun::NAME) {
			const bool is_selectivity = func_name == SelectivityOptionalFilterScalarFun::NAME;
			const auto *sel_data =
			    is_selectivity ? dynamic_cast<const SelectivityOptionalFilterFunctionData *>(func.BindInfo().get())
			                   : nullptr;
			const auto *opt_data =
			    !is_selectivity ? dynamic_cast<const OptionalFilterFunctionData *>(func.BindInfo().get()) : nullptr;
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN ||
			    (is_selectivity ? (!sel_data || sel_data->n_vectors_to_check >= SELECTIVITY_VECTOR_PAUSE)
			                    : !opt_data)) {
				throw SerializationException("decoded optional filter has invalid arity, return type, or metadata");
			}
			if (is_selectivity && !in_select_context) {
				throw SerializationException("decoded selectivity optional filter requires a selection context");
			}
			// ExpressionFilter::EvaluateWithConstant unwraps single-column table filters by passing the scan column
			// directly to child_filter_expr, so children[0] must be BoundReferenceExpression(0) in that context.
			if (require_single_col_ref && (children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF ||
			                               children[0]->Cast<BoundReferenceExpression>().Index() != 0)) {
				throw SerializationException("decoded single-column optional filter input must be BoundRef(0)");
			}
			visit_value(children[0]);
			const optional_ptr<const Expression> optional_child =
			    is_selectivity ? sel_data->child_filter_expr.get() : opt_data->child_filter_expr.get();
			if (optional_child) {
				if (optional_child->GetReturnType() != LogicalType::BOOLEAN) {
					throw SerializationException("decoded optional filter child must return BOOLEAN");
				}
				const auto &input_type = children[0]->GetReturnType();
				const RefChecker optional_check_ref = [&](const BoundReferenceExpression &ref) {
					if (ref.Index() != 0 || ref.GetReturnType() != input_type) {
						throw SerializationException("decoded optional filter reference index or type mismatch");
					}
				};
				ValidateExpressionDynamicFilters(*optional_child, shared_types, visited_nodes, depth + 1,
				                                 in_select_context, require_single_col_ref, optional_check_ref);
			}
			return;
		}
		if (func_name == BloomFilterScalarFun::NAME || func_name == PrefixRangeScalarFun::NAME) {
			const bool is_bloom = func_name == BloomFilterScalarFun::NAME;
			const auto *bf_data =
			    is_bloom ? dynamic_cast<const BloomFilterFunctionData *>(func.BindInfo().get()) : nullptr;
			const auto *prf_data =
			    !is_bloom ? dynamic_cast<const PrefixRangeFunctionData *>(func.BindInfo().get()) : nullptr;
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN ||
			    (is_bloom ? (!bf_data || bf_data->n_vectors_to_check >= SELECTIVITY_VECTOR_PAUSE)
			              : (!prf_data || prf_data->n_vectors_to_check >= SELECTIVITY_VECTOR_PAUSE))) {
				throw SerializationException("decoded runtime filter has invalid arity, return type, or metadata");
			}
			if (!in_select_context) {
				throw SerializationException("decoded runtime filter requires a selection context");
			}
			visit_value(children[0]);
			ValidateSnapshotType(is_bloom ? bf_data->key_type : prf_data->key_type, depth + 1);
			return;
		}
		if (const auto *lambda_data = dynamic_cast<const LambdaFunctionData *>(func.BindInfo().get())) {
			if (const auto lambda_expr = lambda_data->GetLambdaExpression()) {
				// Lambda bodies reference their own local parameter chunk rather than the enclosing operator's input.
				ValidateExpressionDynamicFilters(*lambda_expr, shared_types, visited_nodes, depth + 1,
				                                 /*in_select_context=*/false, /*require_single_col_ref=*/false,
				                                 nullptr);
			}
		}
		for (const auto &child : children) {
			visit_value(child);
		}
		return;
	}
	case ExpressionClass::BOUND_LAMBDA: {
		const auto &lambda = expr.Cast<BoundLambdaExpression>();
		visit_child(lambda.LambdaExpr(), /*in_select_context=*/false, /*require_single_col_ref=*/false, nullptr);
		for (const auto &capture : lambda.Captures()) {
			visit_child(capture, /*in_select_context=*/false, /*require_single_col_ref=*/false, nullptr);
		}
		return;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		const auto &conj = expr.Cast<BoundConjunctionExpression>();
		if ((conj.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
		     conj.GetExpressionType() != ExpressionType::CONJUNCTION_OR) ||
		    conj.GetReturnType() != LogicalType::BOOLEAN) {
			throw SerializationException("decoded conjunction expression has invalid type or return type");
		}
		if (conj.GetChildren().size() < 2) {
			throw SerializationException("decoded conjunction expression requires at least two children");
		}
		for (const auto &child : conj.GetChildren()) {
			if (!child) {
				throw SerializationException("decoded conjunction expression contains a null child");
			}
			if (child->GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("decoded conjunction expression child must return BOOLEAN");
			}
			ValidateExpressionDynamicFilters(*child, shared_types, visited_nodes, depth + 1, in_select_context,
			                                 require_single_col_ref, check_ref);
		}
		return;
	}
	case ExpressionClass::BOUND_OPERATOR:
		for (const auto &child : expr.Cast<BoundOperatorExpression>().GetChildren()) {
			visit_value(child);
		}
		return;
	case ExpressionClass::BOUND_CASE: {
		const auto &case_expr = expr.Cast<BoundCaseExpression>();
		for (const auto &check : case_expr.CaseChecks()) {
			visit_value(check.when_expr);
			visit_value(check.then_expr);
		}
		visit_value(case_expr.ElseExpression());
		return;
	}
	case ExpressionClass::BOUND_AGGREGATE: {
		const auto &aggr = expr.Cast<BoundAggregateExpression>();
		for (const auto &child : aggr.GetChildren()) {
			visit_value(child);
		}
		visit_value(aggr.GetFilter());
		if (aggr.GetOrderBys()) {
			for (const auto &order : aggr.GetOrderBys()->orders) {
				visit_value(order.expression);
			}
		}
		return;
	}
	case ExpressionClass::BOUND_WINDOW: {
		const auto &win = expr.Cast<BoundWindowExpression>();
		for (const auto &part : win.Partitions()) {
			visit_value(part);
		}
		for (const auto &order : win.OrderBy()) {
			visit_value(order.expression);
		}
		for (const auto &child : win.GetChildren()) {
			visit_value(child);
		}
		visit_value(win.Filter());
		visit_value(win.StartExpr());
		visit_value(win.EndExpr());
		for (const auto &order : win.ArgOrders()) {
			visit_value(order.expression);
		}
		return;
	}
	case ExpressionClass::BOUND_UNNEST:
		visit_value(expr.Cast<BoundUnnestExpression>().Child());
		return;
	default:
		return;
	}
}

void ValidateDecodedDynamicFilters(const PhysicalOperator &op,
                                   unordered_map<const DynamicFilterData *, LogicalType> &shared_types) {
	idx_t visited_nodes = 0;
	auto check_expr = [&](const Expression &expr, bool in_select_context, bool require_single_col_ref,
	                      const RefChecker &check_ref) {
		ValidateExpressionDynamicFilters(expr, shared_types, visited_nodes, 0, in_select_context,
		                                 require_single_col_ref, check_ref);
	};
	auto check_opt = [&](const unique_ptr<Expression> &expr) {
		if (expr) {
			check_expr(*expr, /*in_select_context=*/false, /*require_single_col_ref=*/false, nullptr);
		}
	};
	auto check_list = [&](const vector<unique_ptr<Expression>> &exprs) {
		for (const auto &expr : exprs) {
			check_opt(expr);
		}
	};
	auto check_orders = [&](const vector<BoundOrderByNode> &orders) {
		for (const auto &order : orders) {
			check_opt(order.expression);
		}
	};
	auto check_boolean_filter = [&](const Expression &expr, bool require_single_col_ref, const RefChecker &check_ref) {
		if (expr.GetReturnType() != LogicalType::BOOLEAN) {
			throw SerializationException("decoded filter expression must return BOOLEAN");
		}
		check_expr(expr, /*in_select_context=*/true, require_single_col_ref, check_ref);
	};

	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN: {
		const auto &scan = op.Cast<PhysicalTableScan>();
		if (const auto *mf_bind = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get())) {
			if (scan.returned_types != mf_bind->types) {
				throw SerializationException("decoded multi-file scan returned_types do not match bind_data");
			}
		}
		if (!scan.table_filters) {
			break;
		}
		for (const auto &entry : *scan.table_filters) {
			const auto &expr_filter = entry.Filter().Cast<ExpressionFilter>();
			D_ASSERT(expr_filter.expr);
			const auto expected_type = ResolveScanColumnType(scan, scan.column_ids[entry.GetIndex().GetIndex()]);
			const RefChecker single_col_check = [&](const BoundReferenceExpression &ref) {
				if (ref.Index() != 0 || ref.GetReturnType() != expected_type) {
					throw SerializationException("decoded table scan filter column reference mismatch");
				}
			};
			check_boolean_filter(*expr_filter.expr, /*require_single_col_ref=*/true, single_col_check);
		}
		for (const auto &filter : scan.table_filters->GetMultiColumnFilters()) {
			const auto &expr_filter = filter->Cast<ExpressionFilter>();
			D_ASSERT(expr_filter.expr);
			vector<LogicalType> expected_types;
			expected_types.reserve(expr_filter.column_indexes.size());
			for (const auto &col_pos : expr_filter.column_indexes) {
				expected_types.push_back(ResolveScanColumnType(scan, scan.column_ids[col_pos.GetIndex()]));
			}
			const RefChecker multi_col_check = [&](const BoundReferenceExpression &ref) {
				if (ref.Index() >= expected_types.size() || ref.GetReturnType() != expected_types[ref.Index()]) {
					throw SerializationException("decoded multi-column scan filter reference mismatch");
				}
			};
			check_boolean_filter(*expr_filter.expr, /*require_single_col_ref=*/false, multi_col_check);
		}
		break;
	}
	case PhysicalOperatorType::FILTER: {
		const auto &filter = op.Cast<PhysicalFilter>();
		D_ASSERT(filter.expression && !op.children.empty());
		const auto &child_types = op.children[0].get().types;
		const RefChecker child_ref_check = [&](const BoundReferenceExpression &ref) {
			if (ref.Index() >= child_types.size() || ref.GetReturnType() != child_types[ref.Index()]) {
				throw SerializationException("decoded filter column reference index or type mismatch");
			}
		};
		check_boolean_filter(*filter.expression, /*require_single_col_ref=*/false, child_ref_check);
		break;
	}
	case PhysicalOperatorType::TOP_N: {
		const auto &top_n = op.Cast<PhysicalTopN>();
		if (top_n.dynamic_filter) {
			// DeserializeSortOrders rejects empty order lists and null order expressions before this check runs.
			D_ASSERT(!top_n.orders.empty() && top_n.orders[0].expression);
			const auto &order_type = top_n.orders[0].expression->GetReturnType();
			ValidateDynamicFilterData(*top_n.dynamic_filter, order_type);
			RecordSharedDynamicFilterType(shared_types, *top_n.dynamic_filter, order_type);
		}
		check_orders(top_n.orders);
		break;
	}
	case PhysicalOperatorType::EXPRESSION_SCAN:
		for (const auto &row : op.Cast<PhysicalExpressionScan>().expressions) {
			check_list(row);
		}
		break;
	case PhysicalOperatorType::PROJECTION:
		check_list(op.Cast<PhysicalProjection>().select_list);
		break;
	case PhysicalOperatorType::UNNEST:
		check_list(op.Cast<PhysicalUnnest>().select_list);
		break;
	case PhysicalOperatorType::ORDER_BY:
		check_orders(op.Cast<PhysicalOrder>().orders);
		break;
	case PhysicalOperatorType::LIMIT:
		check_opt(op.Cast<PhysicalLimit>().limit_val.GetExpression());
		check_opt(op.Cast<PhysicalLimit>().offset_val.GetExpression());
		break;
	case PhysicalOperatorType::STREAMING_LIMIT:
		check_opt(op.Cast<PhysicalStreamingLimit>().limit_val.GetExpression());
		check_opt(op.Cast<PhysicalStreamingLimit>().offset_val.GetExpression());
		break;
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN: {
		const auto &join = static_cast<const PhysicalComparisonJoin &>(op);
		for (const auto &cond : join.conditions) {
			check_expr(cond.GetLHS(), /*in_select_context=*/false, /*require_single_col_ref=*/false, nullptr);
			check_expr(cond.GetRHS(), /*in_select_context=*/false, /*require_single_col_ref=*/false, nullptr);
		}
		check_opt(join.predicate);
		if (join.filter_pushdown) {
			check_list(join.filter_pushdown->min_max_aggregates);
		}
		if (op.type == PhysicalOperatorType::PIECEWISE_MERGE_JOIN) {
			const auto &pmj = op.Cast<PhysicalPiecewiseMergeJoin>();
			check_orders(pmj.lhs_orders);
			check_orders(pmj.rhs_orders);
		} else if (op.type == PhysicalOperatorType::IE_JOIN) {
			const auto &iej = op.Cast<PhysicalIEJoin>();
			check_orders(iej.lhs_orders);
			check_orders(iej.rhs_orders);
		} else if (op.type == PhysicalOperatorType::ASOF_JOIN) {
			const auto &asof = op.Cast<PhysicalAsOfJoin>();
			check_list(asof.lhs_partitions);
			check_list(asof.rhs_partitions);
			check_orders(asof.lhs_orders);
			check_orders(asof.rhs_orders);
		}
		break;
	}
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
		check_opt(op.Cast<PhysicalBlockwiseNLJoin>().condition);
		break;
	case PhysicalOperatorType::HASH_GROUP_BY: {
		const auto &data = op.Cast<PhysicalHashAggregate>().grouped_aggregate_data;
		check_list(data.groups);
		check_list(data.aggregates);
		break;
	}
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &agg = op.Cast<PhysicalPerfectHashAggregate>();
		check_list(agg.groups);
		check_list(agg.aggregates);
		break;
	}
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		check_list(op.Cast<PhysicalUngroupedAggregate>().aggregates);
		break;
	case PhysicalOperatorType::LIMITED_DISTINCT: {
		const auto &distinct = op.Cast<PhysicalLimitedDistinct>();
		check_list(distinct.groups);
		check_list(distinct.aggregates);
		break;
	}
	case PhysicalOperatorType::WINDOW:
		check_list(op.Cast<PhysicalWindow>().select_list);
		break;
	case PhysicalOperatorType::STREAMING_WINDOW:
		check_list(op.Cast<PhysicalStreamingWindow>().select_list);
		break;
	case PhysicalOperatorType::COPY_TO_FILE: {
		const auto &copy = op.Cast<PhysicalCopyToFile>();
		check_opt(copy.partition_path_expression);
		check_orders(copy.order_columns);
		break;
	}
	default:
		break;
	}
	for (const auto &child : op.children) {
		ValidateDecodedDynamicFilters(child.get(), shared_types);
	}
}

void ValidateDecodedDynamicFilters(const PhysicalOperator &root) {
	unordered_map<const DynamicFilterData *, LogicalType> shared_types;
	ValidateDecodedDynamicFilters(root, shared_types);
}

} // namespace

void RuntimeFilter::Target::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteProperty(101, "scan", scan);
	serializer.WriteProperty(102, "column", column);
}

RuntimeFilter::Target RuntimeFilter::Target::Deserialize(Deserializer &deserializer) {
	Target result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadProperty(101, "scan", result.scan);
	deserializer.ReadProperty(102, "column", result.column);
	return result;
}

void RuntimeFilter::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "id", id);
	serializer.WriteProperty(101, "stage", stage);
	serializer.WriteProperty(102, "join", join);
	serializer.WriteProperty(103, "condition", condition);
	serializer.WriteProperty(104, "estimated_keys", estimated_keys);
	serializer.WriteProperty(105, "targets", targets);
}

RuntimeFilter RuntimeFilter::Deserialize(Deserializer &deserializer) {
	RuntimeFilter result;
	deserializer.ReadProperty(100, "id", result.id);
	deserializer.ReadProperty(101, "stage", result.stage);
	deserializer.ReadProperty(102, "join", result.join);
	deserializer.ReadProperty(103, "condition", result.condition);
	deserializer.ReadProperty(104, "estimated_keys", result.estimated_keys);
	deserializer.ReadProperty(105, "targets", result.targets);
	return result;
}

string EncodePlan(ClientContext &context, PhysicalOperator &root) {
	MemoryStream stream;
	PhysicalPlanCodec::Serialize(context, root, stream);
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

PhysicalOperator &DecodePlan(ClientContext &context, const string &bytes, PhysicalPlan &plan) {
	EnsureSnapshotScanRegistered(*context.db);
	BytesReadStream stream(const_data_ptr_cast(bytes.data()), bytes.size());
	bound_parameter_map_t parameters;
	try {
		auto &root = PhysicalPlanCodec::Deserialize(context, stream, plan, parameters);
		if (stream.Remaining() != 0) {
			throw SerializationException("unexpected bytes after the plan");
		}
		ValidateDecodedDynamicFilters(root);
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(root, scans);
		for (auto &scan : scans) {
			ValidateDecodedSnapshotScan(context, scan.get());
		}
		return root;
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		if (error.Type() != ExceptionType::INTERNAL) {
			throw;
		}
		throw SerializationException("the plan of a stage is damaged: %s", error.RawMessage());
	}
}

string DirectorySecretProbeUri(const string &uri) {
	const auto scheme = uri.find("://");
	const auto query = scheme != string::npos ? uri.find('?', scheme + 3) : string::npos;
	const auto path_part = query == string::npos ? uri : uri.substr(0, query);
	if (path_part.empty() || path_part.back() == '/') {
		return uri;
	}
	return query == string::npos ? path_part + "/" : path_part + "/" + uri.substr(query);
}

} // namespace duckskein
} // namespace duckdb
