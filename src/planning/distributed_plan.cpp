#include "duckskein/planning/distributed_plan.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/snapshot_scan.hpp"

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_DYNAMIC_FILTER_DEPTH = 64;
constexpr idx_t MAX_DYNAMIC_FILTER_NODES = 65536;

void RecordSharedDynamicFilterType(unordered_map<const DynamicFilterData *, LogicalType> &shared_types,
                                   const DynamicFilterData &filter_data, const LogicalType &value_type) {
	const auto inserted = shared_types.emplace(&filter_data, value_type);
	if (!inserted.second && inserted.first->second != value_type) {
		throw SerializationException("decoded dynamic filter has mismatched producer and consumer types");
	}
}

void ValidateExpressionDynamicFilters(const Expression &expr,
                                      unordered_map<const DynamicFilterData *, LogicalType> &shared_types,
                                      idx_t &visited_nodes, idx_t depth, bool in_select_context) {
	if (depth > MAX_DYNAMIC_FILTER_DEPTH || ++visited_nodes > MAX_DYNAMIC_FILTER_NODES) {
		throw SerializationException("decoded table filter exceeds maximum nesting depth or size");
	}
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION: {
		const auto &func = expr.Cast<BoundFunctionExpression>();
		const auto &func_name = func.Function().GetName();
		if (func_name == DynamicFilterScalarFun::NAME) {
			const auto &children = func.GetChildren();
			const auto *dyn_data = dynamic_cast<const DynamicFilterFunctionData *>(func.BindInfo().get());
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN || !dyn_data) {
				throw SerializationException("decoded dynamic filter has invalid arity, return type, or metadata");
			}
			if (!in_select_context) {
				throw SerializationException("decoded dynamic filter requires a selection context");
			}
			if (dyn_data->filter_data) {
				const auto &input_type = children[0]->GetReturnType();
				ValidateDynamicFilterData(*dyn_data->filter_data, input_type, depth + 1);
				RecordSharedDynamicFilterType(shared_types, *dyn_data->filter_data, input_type);
			}
		} else if (func_name == SelectivityOptionalFilterScalarFun::NAME || func_name == BloomFilterScalarFun::NAME ||
		           func_name == PrefixRangeScalarFun::NAME) {
			if (!in_select_context) {
				throw SerializationException("decoded table filter function requires a selection context");
			}
			if (func_name == SelectivityOptionalFilterScalarFun::NAME) {
				const auto *sel_data =
				    dynamic_cast<const SelectivityOptionalFilterFunctionData *>(func.BindInfo().get());
				if (sel_data && sel_data->child_filter_expr) {
					ValidateExpressionDynamicFilters(*sel_data->child_filter_expr, shared_types, visited_nodes,
					                                 depth + 1, /*in_select_context=*/true);
				}
			}
		} else if (func_name == OptionalFilterScalarFun::NAME) {
			const auto *opt_data = dynamic_cast<const OptionalFilterFunctionData *>(func.BindInfo().get());
			if (opt_data && opt_data->child_filter_expr) {
				ValidateExpressionDynamicFilters(*opt_data->child_filter_expr, shared_types, visited_nodes, depth + 1,
				                                 in_select_context);
			}
		}
		for (const auto &child : func.GetChildren()) {
			if (child) {
				ValidateExpressionDynamicFilters(*child, shared_types, visited_nodes, depth + 1,
				                                 /*in_select_context=*/false);
			}
		}
		return;
	}
	case ExpressionClass::BOUND_CONJUNCTION:
		for (const auto &child : expr.Cast<BoundConjunctionExpression>().GetChildren()) {
			if (child) {
				ValidateExpressionDynamicFilters(*child, shared_types, visited_nodes, depth + 1, in_select_context);
			}
		}
		return;
	case ExpressionClass::BOUND_OPERATOR:
		for (const auto &child : expr.Cast<BoundOperatorExpression>().GetChildren()) {
			if (child) {
				ValidateExpressionDynamicFilters(*child, shared_types, visited_nodes, depth + 1,
				                                 /*in_select_context=*/false);
			}
		}
		return;
	case ExpressionClass::BOUND_CASE: {
		const auto &case_expr = expr.Cast<BoundCaseExpression>();
		for (const auto &check : case_expr.CaseChecks()) {
			if (check.when_expr) {
				ValidateExpressionDynamicFilters(*check.when_expr, shared_types, visited_nodes, depth + 1,
				                                 /*in_select_context=*/false);
			}
			if (check.then_expr) {
				ValidateExpressionDynamicFilters(*check.then_expr, shared_types, visited_nodes, depth + 1,
				                                 /*in_select_context=*/false);
			}
		}
		if (case_expr.ElseExpression()) {
			ValidateExpressionDynamicFilters(*case_expr.ElseExpression(), shared_types, visited_nodes, depth + 1,
			                                 /*in_select_context=*/false);
		}
		return;
	}
	default:
		return;
	}
}

void ValidateDecodedDynamicFilters(const PhysicalOperator &op,
                                   unordered_map<const DynamicFilterData *, LogicalType> &shared_types) {
	if (op.type == PhysicalOperatorType::TOP_N) {
		const auto &top_n = op.Cast<PhysicalTopN>();
		if (top_n.dynamic_filter) {
			// DeserializeSortOrders rejects empty order lists and null order expressions before this check runs.
			D_ASSERT(!top_n.orders.empty() && top_n.orders[0].expression);
			const auto &order_type = top_n.orders[0].expression->GetReturnType();
			ValidateDynamicFilterData(*top_n.dynamic_filter, order_type);
			RecordSharedDynamicFilterType(shared_types, *top_n.dynamic_filter, order_type);
		}
	} else if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		const auto &scan = op.Cast<PhysicalTableScan>();
		if (scan.table_filters) {
			idx_t visited_nodes = 0;
			auto check_filter = [&](const TableFilter &filter) {
				if (filter.filter_type == TableFilterType::EXPRESSION_FILTER) {
					const auto &expr_filter = filter.Cast<ExpressionFilter>();
					if (expr_filter.expr) {
						ValidateExpressionDynamicFilters(*expr_filter.expr, shared_types, visited_nodes, 0,
						                                 /*in_select_context=*/true);
					}
				}
			};
			for (const auto &entry : *scan.table_filters) {
				check_filter(entry.Filter());
			}
			for (const auto &filter : scan.table_filters->GetMultiColumnFilters()) {
				if (filter) {
					check_filter(*filter);
				}
			}
		}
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
