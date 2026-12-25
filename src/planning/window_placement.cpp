#include "duckskein/planning/fragmenter.hpp"

#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/join/physical_cross_product.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckskein/planning/two_stage_aggregate.hpp"

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_CLASS_C_HALO_ROWS = 100000;

vector<unique_ptr<Expression>> CopyExpressions(const vector<unique_ptr<Expression>> &expressions) {
	vector<unique_ptr<Expression>> result;
	result.reserve(expressions.size());
	for (const auto &expr : expressions) {
		result.push_back(expr->Copy());
	}
	return result;
}

vector<BoundOrderByNode> CopyOrders(const vector<BoundOrderByNode> &orders) {
	vector<BoundOrderByNode> result;
	result.reserve(orders.size());
	for (const auto &order : orders) {
		result.push_back(order.Copy());
	}
	return result;
}

bool OrdersEqual(const vector<BoundOrderByNode> &lhs, const vector<BoundOrderByNode> &rhs) {
	if (lhs.size() != rhs.size()) {
		return false;
	}
	for (idx_t i = 0; i < lhs.size(); i++) {
		if (lhs[i].type != rhs[i].type || lhs[i].null_order != rhs[i].null_order ||
		    !lhs[i].expression->Equals(*rhs[i].expression)) {
			return false;
		}
	}
	return true;
}

bool TryEvalConstantInt64(ClientContext &context, const Expression &expr, int64_t &out_value, bool &out_is_null) {
	if (!expr.IsFoldable() || expr.IsVolatile()) {
		return false;
	}
	Value val;
	if (!ExpressionExecutor::TryEvaluateScalar(context, expr, val)) {
		return false;
	}
	if (val.IsNull()) {
		out_is_null = true;
		out_value = 0;
		return true;
	}
	string error;
	const auto cast_val = val.DefaultTryCastAs(LogicalType::BIGINT, &error, /*strict=*/true);
	if (!cast_val.has_value()) {
		return false;
	}
	out_is_null = false;
	out_value = BigIntValue::Get(*cast_val);
	return true;
}

bool ParsedExprHasColumnRef(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
		return true;
	}
	bool found = false;
	ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
		if (!found && ParsedExprHasColumnRef(child)) {
			found = true;
		}
	});
	return found;
}

//===--------------------------------------------------------------------===//
// Window Expression Classification
//===--------------------------------------------------------------------===//

enum class UnpartitionedWindowClass : uint8_t {
	UNSUPPORTED = 0,
	CLASS_A = 1,
	CLASS_B = 2,
	CLASS_C_ROWS = 3,
	CLASS_C_GLOBAL = 4,
	CLASS_C_GLOBAL_FIRST_UNBOUNDED = 5,
	CLASS_C_RANGE = 6
};

struct ClassifiedWindowExpr {
	UnpartitionedWindowClass cls = UnpartitionedWindowClass::UNSUPPORTED;
	// For CLASS_C_ROWS / CLASS_C_GLOBAL / CLASS_C_RANGE:
	idx_t rows_preceding = 0;
	idx_t rows_following = 0;
	idx_t global_first_rows = 0;
	idx_t global_last_rows = 0;
	bool range_need_leading = false;
	bool range_need_trailing = false;
};

bool IsClassAExpr(ClientContext &context, const BoundWindowExpression &wexpr) {
	if (!wexpr.Partitions().empty() || !wexpr.OrderBy().empty() || !wexpr.ArgOrders().empty() ||
	    wexpr.GetExpressionType() != ExpressionType::WINDOW_AGGREGATE || !wexpr.AggregateFunction() ||
	    wexpr.Distinct() || wexpr.IgnoreNulls() || wexpr.WindowExclude() != WindowExcludeMode::NO_OTHER) {
		return false;
	}
	// Whole-table aggregate: UNBOUNDED PRECEDING to UNBOUNDED FOLLOWING (or default RANGE without ORDER BY).
	const bool whole_table = wexpr.WindowStart() == WindowBoundary::UNBOUNDED_PRECEDING &&
	                         (wexpr.WindowEnd() == WindowBoundary::UNBOUNDED_FOLLOWING ||
	                          wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE);
	if (!whole_table) {
		return false;
	}
	vector<unique_ptr<Expression>> aggrs;
	aggrs.push_back(make_uniq<BoundAggregateExpression>(
	    *wexpr.AggregateFunction(), CopyExpressions(wexpr.GetChildren()),
	    wexpr.Filter() ? wexpr.Filter()->Copy() : nullptr, wexpr.BindInfo() ? wexpr.BindInfo()->Copy() : nullptr,
	    AggregateType::NON_DISTINCT));
	TwoStageAggregate split;
	return TrySplitAggregate(context, {}, aggrs, {}, split);
}

bool HasVolatileOrderBy(const BoundWindowExpression &wexpr) {
	return std::any_of(wexpr.OrderBy().begin(), wexpr.OrderBy().end(),
	                   [](const BoundOrderByNode &order) { return order.expression->IsVolatile(); });
}

bool IsClassBExpr(ClientContext &context, const BoundWindowExpression &wexpr) {
	if (!wexpr.Partitions().empty() || !wexpr.ArgOrders().empty() || wexpr.Distinct() || wexpr.IgnoreNulls() ||
	    wexpr.WindowExclude() != WindowExcludeMode::NO_OTHER || HasVolatileOrderBy(wexpr)) {
		return false;
	}
	const bool has_order = !wexpr.OrderBy().empty();
	switch (wexpr.GetExpressionType()) {
	case ExpressionType::WINDOW_ROW_NUMBER:
	case ExpressionType::WINDOW_RANK:
	case ExpressionType::WINDOW_RANK_DENSE:
	case ExpressionType::WINDOW_PERCENT_RANK:
	case ExpressionType::WINDOW_CUME_DIST:
		return true;
	case ExpressionType::WINDOW_NTILE: {
		if (wexpr.GetChildren().size() != 1) {
			return false;
		}
		int64_t buckets = 0;
		bool is_null = false;
		if (!TryEvalConstantInt64(context, *wexpr.GetChildren()[0], buckets, is_null)) {
			return false;
		}
		// Let DuckDB raise its standard error for non-positive or NULL bucket counts on Coordinator.
		return !is_null && buckets >= 1;
	}
	case ExpressionType::WINDOW_AGGREGATE: {
		if (!wexpr.AggregateFunction()) {
			return false;
		}
		if (wexpr.WindowStart() != WindowBoundary::UNBOUNDED_PRECEDING) {
			return false;
		}
		const bool valid_end = wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_ROWS ||
		                       (has_order && wexpr.WindowEnd() == WindowBoundary::CURRENT_ROW_RANGE);
		if (!valid_end) {
			return false;
		}
		const auto name = StringUtil::Lower(wexpr.AggregateFunction()->GetName().GetIdentifierName());
		if (name == "count_star" || name == "count") {
			return wexpr.GetReturnType() == LogicalType::BIGINT;
		}
		if (name == "sum" || name == "sum_no_overflow") {
			// INT128 inputs (HUGEINT and DECIMAL(w > 18, s)) can overflow a Worker's local running sum even when
			// opposite-sign rows on earlier Workers keep the true global running sum in range.
			return wexpr.GetChildren().size() == 1 &&
			       wexpr.GetChildren()[0]->GetReturnType().InternalType() != PhysicalType::INT128 &&
			       IsSupportedWindowSumType(wexpr.GetReturnType());
		}
		if (name == "min" || name == "max") {
			return IsSupportedWindowMinMaxType(wexpr.GetReturnType());
		}
		if (name == "avg") {
			if (wexpr.GetChildren().size() != 1 || wexpr.GetReturnType() != LogicalType::DOUBLE) {
				return false;
			}
			// Rewriting AVG to independent SUM + COUNT windows would evaluate volatile expressions twice.
			if (wexpr.GetChildren()[0]->IsVolatile() || (wexpr.Filter() && wexpr.Filter()->IsVolatile())) {
				return false;
			}
			const auto &arg_type = wexpr.GetChildren()[0]->GetReturnType();
			// INT128 inputs (HUGEINT and DECIMAL(w > 18, s)) can overflow local SUM(arg) even when AVG(arg) succeeds
			// or opposite-sign rows on earlier Workers keep the running total in range.
			if (!arg_type.IsNumeric() || arg_type.InternalType() == PhysicalType::INT128) {
				return false;
			}
			const auto sum_fn = TryGetBuiltinAggregateFunction(context, "sum", {arg_type});
			if (!sum_fn) {
				return false;
			}
			vector<unique_ptr<Expression>> args;
			args.push_back(wexpr.GetChildren()[0]->Copy());
			auto bound_sum = FunctionBinder(context).BindAggregateFunction(sum_fn, std::move(args));
			return bound_sum && IsSupportedWindowSumType(bound_sum->GetReturnType());
		}
		return false;
	}
	default:
		return false;
	}
}

bool TryClassifyRowsBoundary(ClientContext &context, WindowBoundary boundary, const optional_ptr<const Expression> expr,
                             idx_t &preceding, idx_t &following) {
	switch (boundary) {
	case WindowBoundary::CURRENT_ROW_ROWS:
	case WindowBoundary::CURRENT_ROW_RANGE:
		return true;
	case WindowBoundary::EXPR_PRECEDING_ROWS:
	case WindowBoundary::EXPR_FOLLOWING_ROWS: {
		if (!expr) {
			return false;
		}
		int64_t offset = 0;
		bool is_null = false;
		if (!TryEvalConstantInt64(context, *expr, offset, is_null) || is_null || offset < 0 ||
		    static_cast<idx_t>(offset) > MAX_CLASS_C_HALO_ROWS) {
			return false;
		}
		if (boundary == WindowBoundary::EXPR_PRECEDING_ROWS) {
			preceding = MaxValue(preceding, static_cast<idx_t>(offset));
		} else {
			following = MaxValue(following, static_cast<idx_t>(offset));
		}
		return true;
	}
	default:
		return false;
	}
}

bool IsConstantRangeBoundary(const BoundWindowExpression &wexpr, bool is_start) {
	const auto boundary = is_start ? wexpr.WindowStart() : wexpr.WindowEnd();
	if (boundary == WindowBoundary::CURRENT_ROW_RANGE) {
		return true;
	}
	if (boundary != WindowBoundary::EXPR_PRECEDING_RANGE && boundary != WindowBoundary::EXPR_FOLLOWING_RANGE) {
		return false;
	}
	const auto &bound_expr = is_start ? wexpr.StartExpr() : wexpr.EndExpr();
	const auto &sql_offset = is_start ? wexpr.SQLRangeStart() : wexpr.SQLRangeEnd();
	if (!bound_expr || bound_expr->IsVolatile() || !sql_offset || ParsedExprHasColumnRef(*sql_offset)) {
		return false;
	}
	return true;
}

ClassifiedWindowExpr ClassifyClassCExpr(ClientContext &context, const BoundWindowExpression &wexpr,
                                        const vector<LogicalType> &input_types) {
	ClassifiedWindowExpr out;
	// Reject volatile window functions, arguments, ORDER BY keys, FILTERs, or frame bounds so shared halo rows are
	// never re-evaluated independently across Workers.
	if (!wexpr.Partitions().empty() || wexpr.OrderBy().empty() || !wexpr.ArgOrders().empty() || wexpr.IgnoreNulls() ||
	    wexpr.IsVolatile()) {
		return out;
	}
	const auto type = wexpr.GetExpressionType();
	if (type == ExpressionType::WINDOW_LAG || type == ExpressionType::WINDOW_LEAD) {
		int64_t offset = 1;
		bool is_null = false;
		if (wexpr.GetChildren().size() >= 2) {
			if (!TryEvalConstantInt64(context, *wexpr.GetChildren()[1], offset, is_null)) {
				return out;
			}
		}
		if (is_null) {
			out.cls = UnpartitionedWindowClass::CLASS_C_ROWS;
			return out;
		}
		const idx_t magnitude = offset < 0 ? static_cast<idx_t>(-(offset + 1)) + 1 : static_cast<idx_t>(offset);
		if (magnitude > MAX_CLASS_C_HALO_ROWS) {
			return out;
		}
		const bool looks_back = (type == ExpressionType::WINDOW_LAG) ? (offset >= 0) : (offset < 0);
		if (looks_back) {
			out.rows_preceding = magnitude;
		} else {
			out.rows_following = magnitude;
		}
		out.cls = UnpartitionedWindowClass::CLASS_C_ROWS;
		return out;
	}

	// FIRST_VALUE / LAST_VALUE / NTH_VALUE with UNBOUNDED frame start/end (no EXCLUDE).
	if (type == ExpressionType::WINDOW_FIRST_VALUE || type == ExpressionType::WINDOW_LAST_VALUE ||
	    type == ExpressionType::WINDOW_NTH_VALUE) {
		const auto start = wexpr.WindowStart();
		const auto end = wexpr.WindowEnd();
		if (wexpr.WindowExclude() == WindowExcludeMode::NO_OTHER &&
		    (start == WindowBoundary::UNBOUNDED_PRECEDING || end == WindowBoundary::UNBOUNDED_FOLLOWING)) {
			const bool safe_start = start == WindowBoundary::UNBOUNDED_PRECEDING ||
			                        start == WindowBoundary::CURRENT_ROW_ROWS ||
			                        start == WindowBoundary::CURRENT_ROW_RANGE;
			const bool safe_end = end == WindowBoundary::UNBOUNDED_FOLLOWING ||
			                      end == WindowBoundary::CURRENT_ROW_ROWS || end == WindowBoundary::CURRENT_ROW_RANGE;
			if (!safe_start || !safe_end) {
				return out;
			}
			if (type == ExpressionType::WINDOW_FIRST_VALUE) {
				if (start == WindowBoundary::UNBOUNDED_PRECEDING) {
					out.global_first_rows = 1;
				}
				out.cls = UnpartitionedWindowClass::CLASS_C_GLOBAL;
				return out;
			}
			if (type == ExpressionType::WINDOW_LAST_VALUE) {
				if (end == WindowBoundary::UNBOUNDED_FOLLOWING) {
					out.global_last_rows = 1;
				}
				out.cls = UnpartitionedWindowClass::CLASS_C_GLOBAL;
				return out;
			}
			// NTH_VALUE(x, n)
			if (wexpr.GetChildren().size() != 2) {
				return out;
			}
			int64_t nth = 0;
			bool is_null = false;
			if (!TryEvalConstantInt64(context, *wexpr.GetChildren()[1], nth, is_null) || is_null || nth < 1 ||
			    static_cast<idx_t>(nth) > MAX_CLASS_C_HALO_ROWS) {
				return out;
			}
			if (start == WindowBoundary::UNBOUNDED_PRECEDING) {
				out.global_first_rows = static_cast<idx_t>(nth);
				// NTH_VALUE(x, n > 1) with UNBOUNDED FOLLOWING requires ordered trailing rows for early Workers with
				// fewer than n cumulative rows, so isolate it from global-last halos.
				out.cls = (end == WindowBoundary::UNBOUNDED_FOLLOWING && nth > 1)
				              ? UnpartitionedWindowClass::CLASS_C_GLOBAL_FIRST_UNBOUNDED
				              : UnpartitionedWindowClass::CLASS_C_GLOBAL;
				return out;
			}
			// CURRENT_ROW to UNBOUNDED_FOLLOWING needs `nth` following rows from next Workers.
			out.rows_following = static_cast<idx_t>(nth);
			out.cls = UnpartitionedWindowClass::CLASS_C_ROWS;
			return out;
		}
	}

	// Any aggregate or value function with bounded ROWS (or CURRENT_ROW_RANGE) frame.
	if (type == ExpressionType::WINDOW_AGGREGATE || type == ExpressionType::WINDOW_FIRST_VALUE ||
	    type == ExpressionType::WINDOW_LAST_VALUE || type == ExpressionType::WINDOW_NTH_VALUE) {
		idx_t prec = 0;
		idx_t foll = 0;
		if (TryClassifyRowsBoundary(context, wexpr.WindowStart(), wexpr.StartExpr().get(), prec, foll) &&
		    TryClassifyRowsBoundary(context, wexpr.WindowEnd(), wexpr.EndExpr().get(), prec, foll)) {
			out.rows_preceding = prec;
			out.rows_following = foll;
			out.cls = UnpartitionedWindowClass::CLASS_C_ROWS;
			return out;
		}
		// Bounded RANGE frame (single ORDER BY key, constant offset expressions allowed by DecodeWindowExpression).
		if (wexpr.OrderBy().size() == 1 && IsConstantRangeBoundary(wexpr, /*is_start=*/true) &&
		    IsConstantRangeBoundary(wexpr, /*is_start=*/false)) {
			const bool start_is_range = wexpr.WindowStart() == WindowBoundary::EXPR_PRECEDING_RANGE ||
			                            wexpr.WindowStart() == WindowBoundary::EXPR_FOLLOWING_RANGE;
			const bool end_is_range = wexpr.WindowEnd() == WindowBoundary::EXPR_PRECEDING_RANGE ||
			                          wexpr.WindowEnd() == WindowBoundary::EXPR_FOLLOWING_RANGE;
			if (IsAllowedWindowRangeExpression(*wexpr.OrderBy()[0].expression, input_types) &&
			    (!start_is_range || IsAllowedWindowRangeExpression(*wexpr.StartExpr(), input_types)) &&
			    (!end_is_range || IsAllowedWindowRangeExpression(*wexpr.EndExpr(), input_types))) {
				out.range_need_leading = wexpr.WindowStart() == WindowBoundary::EXPR_PRECEDING_RANGE ||
				                         wexpr.WindowEnd() == WindowBoundary::EXPR_PRECEDING_RANGE;
				out.range_need_trailing = wexpr.WindowStart() == WindowBoundary::EXPR_FOLLOWING_RANGE ||
				                          wexpr.WindowEnd() == WindowBoundary::EXPR_FOLLOWING_RANGE;
				out.cls = UnpartitionedWindowClass::CLASS_C_RANGE;
				return out;
			}
		}
	}
	return out;
}

ClassifiedWindowExpr ClassifyUnpartitionedExpr(ClientContext &context, const BoundWindowExpression &wexpr,
                                               const vector<LogicalType> &input_types) {
	if (IsClassAExpr(context, wexpr)) {
		ClassifiedWindowExpr res;
		res.cls = UnpartitionedWindowClass::CLASS_A;
		return res;
	}
	if (IsClassBExpr(context, wexpr)) {
		ClassifiedWindowExpr res;
		res.cls = UnpartitionedWindowClass::CLASS_B;
		return res;
	}
	return ClassifyClassCExpr(context, wexpr, input_types);
}

unique_ptr<BoundWindowExpression> MakeBoundWindowCall(ClientContext &context, const char *name,
                                                      const vector<BoundOrderByNode> &orders) {
	auto fn = GetBuiltinWindowFunction(context, name, {});
	vector<LogicalType> order_types;
	order_types.reserve(orders.size());
	for (const auto &order : orders) {
		order_types.push_back(order.expression->GetReturnType());
	}
	vector<LogicalType> arg_order_types;
	auto bound = FunctionBinder(context).BindWindowFunction(std::move(fn), {}, order_types, arg_order_types);
	bound->OrderByMutable() = CopyOrders(orders);
	bound->WindowStartMutable() = WindowBoundary::UNBOUNDED_PRECEDING;
	bound->WindowEndMutable() = WindowBoundary::CURRENT_ROW_RANGE;
	return bound;
}

unique_ptr<BoundWindowExpression> MakeBoundAggregateWindow(ClientContext &context, const char *name,
                                                           vector<unique_ptr<Expression>> children,
                                                           const BoundWindowExpression &tmpl, WindowBoundary start,
                                                           WindowBoundary end) {
	vector<LogicalType> arg_types;
	arg_types.reserve(children.size());
	for (const auto &child : children) {
		arg_types.push_back(child->GetReturnType());
	}
	auto fn = GetBuiltinAggregateFunction(context, name, arg_types);
	auto aggr = FunctionBinder(context).BindAggregateFunction(std::move(fn), std::move(children));
	auto result =
	    make_uniq<BoundWindowExpression>(aggr->GetReturnType(), make_uniq<BoundAggregateFunction>(aggr->Function()),
	                                     nullptr, aggr->BindInfo() ? aggr->BindInfo()->Copy() : nullptr);
	result->GetChildrenMutable() = std::move(aggr->GetChildrenMutable());
	result->OrderByMutable() = CopyOrders(tmpl.OrderBy());
	if (tmpl.Filter()) {
		result->FilterMutable() = tmpl.Filter()->Copy();
	}
	result->WindowStartMutable() = start;
	result->WindowEndMutable() = end;
	result->WindowExcludeMutable() = WindowExcludeMode::NO_OTHER;
	return result;
}

} // namespace

//===--------------------------------------------------------------------===//
// Fragmenter Unpartitioned Window Placement
//===--------------------------------------------------------------------===//

bool Fragmenter::TryPlaceUnpartitionedWindow(PhysicalOperator &op, const vector<unique_ptr<Expression>> &select_list,
                                             bool is_streaming, Fragment &child, Fragment &result) {
	if (select_list.empty()) {
		return false;
	}
	// Classify every expression and group compatible expressions into execution buckets.
	struct Bucket {
		UnpartitionedWindowClass cls;
		vector<BoundOrderByNode> orders;
		vector<idx_t> expr_indices;
		WindowHaloSpec halo_spec;
	};
	vector<Bucket> buckets;

	const auto &child_input_types = child.root.get().types;
	for (idx_t i = 0; i < select_list.size(); i++) {
		const auto &wexpr = select_list[i]->Cast<BoundWindowExpression>();
		if (!wexpr.Partitions().empty()) {
			return false;
		}
		const auto classified = ClassifyUnpartitionedExpr(context, wexpr, child_input_types);
		if (classified.cls == UnpartitionedWindowClass::UNSUPPORTED) {
			return false;
		}
		// Find an existing bucket with identical class and identical ORDER BY specification.
		Bucket *target = nullptr;
		for (auto &bucket : buckets) {
			if (bucket.cls == classified.cls && OrdersEqual(bucket.orders, wexpr.OrderBy())) {
				target = &bucket;
				break;
			}
		}
		if (!target) {
			buckets.emplace_back();
			target = &buckets.back();
			target->cls = classified.cls;
			target->orders = CopyOrders(wexpr.OrderBy());
		}
		target->expr_indices.push_back(i);
		if (classified.cls == UnpartitionedWindowClass::CLASS_C_ROWS) {
			target->halo_spec.enabled = true;
			target->halo_spec.rows_preceding = MaxValue(target->halo_spec.rows_preceding, classified.rows_preceding);
			target->halo_spec.rows_following = MaxValue(target->halo_spec.rows_following, classified.rows_following);
		} else if (classified.cls == UnpartitionedWindowClass::CLASS_C_GLOBAL) {
			target->halo_spec.enabled = true;
			target->halo_spec.global_first_rows =
			    MaxValue(target->halo_spec.global_first_rows, classified.global_first_rows);
			target->halo_spec.global_last_rows =
			    MaxValue(target->halo_spec.global_last_rows, classified.global_last_rows);
		} else if (classified.cls == UnpartitionedWindowClass::CLASS_C_GLOBAL_FIRST_UNBOUNDED) {
			target->halo_spec.enabled = true;
			target->halo_spec.global_first_rows =
			    MaxValue(target->halo_spec.global_first_rows, classified.global_first_rows);
			target->halo_spec.global_first_needs_trailing = true;
		} else if (classified.cls == UnpartitionedWindowClass::CLASS_C_RANGE) {
			target->halo_spec.enabled = true;
			target->halo_spec.has_range_halo = true;
			target->halo_spec.range_order_type = wexpr.OrderBy()[0].type;
			target->halo_spec.range_null_order = wexpr.OrderBy()[0].null_order;
			if (target->halo_spec.range_order_expr.empty()) {
				target->halo_spec.range_order_expr = EncodeWindowExpression(context, *wexpr.OrderBy()[0].expression);
			}
			if (wexpr.WindowStart() == WindowBoundary::EXPR_PRECEDING_RANGE) {
				target->halo_spec.range_leading_exprs.push_back(EncodeWindowExpression(context, *wexpr.StartExpr()));
			}
			if (wexpr.WindowEnd() == WindowBoundary::EXPR_PRECEDING_RANGE) {
				target->halo_spec.range_leading_exprs.push_back(EncodeWindowExpression(context, *wexpr.EndExpr()));
			}
			if (wexpr.WindowStart() == WindowBoundary::EXPR_FOLLOWING_RANGE) {
				target->halo_spec.range_trailing_exprs.push_back(EncodeWindowExpression(context, *wexpr.StartExpr()));
			}
			if (wexpr.WindowEnd() == WindowBoundary::EXPR_FOLLOWING_RANGE) {
				target->halo_spec.range_trailing_exprs.push_back(EncodeWindowExpression(context, *wexpr.EndExpr()));
			}
			if (target->halo_spec.range_leading_exprs.size() > 256 ||
			    target->halo_spec.range_trailing_exprs.size() > 256) {
				return false;
			}
		}
	}

	const idx_t orig_input_cols = child.root.get().types.size();
	if (buckets.size() == 1) {
		auto &bucket = buckets[0];
		switch (bucket.cls) {
		case UnpartitionedWindowClass::CLASS_A:
			result = PlaceClassAWindow(select_list, op.types, op.estimated_cardinality, std::move(child));
			return true;
		case UnpartitionedWindowClass::CLASS_B:
			result = PlaceClassBWindow(select_list, op.types, op.estimated_cardinality, is_streaming, std::move(child));
			return true;
		case UnpartitionedWindowClass::CLASS_C_ROWS:
		case UnpartitionedWindowClass::CLASS_C_GLOBAL:
		case UnpartitionedWindowClass::CLASS_C_GLOBAL_FIRST_UNBOUNDED:
		case UnpartitionedWindowClass::CLASS_C_RANGE:
			result =
			    PlaceClassCWindow(select_list, op.types, op.estimated_cardinality, bucket.halo_spec, std::move(child));
			return true;
		default:
			return false;
		}
	}

	// Multiple incompatible buckets (e.g. OVER () + OVER (ORDER BY a) + OVER (ORDER BY a, b)):
	// Execute each bucket sequentially while keeping original input columns at indices [0..orig_input_cols - 1],
	// then project into the exact `op.types` column layout.
	Fragment current = std::move(child);
	vector<idx_t> output_slot(select_list.size(), 0);
	for (auto &bucket : buckets) {
		vector<unique_ptr<Expression>> sub_select;
		vector<LogicalType> sub_types = current.root.get().types;
		for (const auto expr_idx : bucket.expr_indices) {
			output_slot[expr_idx] = sub_types.size();
			sub_select.push_back(select_list[expr_idx]->Copy());
			sub_types.push_back(select_list[expr_idx]->GetReturnType());
		}
		switch (bucket.cls) {
		case UnpartitionedWindowClass::CLASS_A:
			current = PlaceClassAWindow(sub_select, sub_types, op.estimated_cardinality, std::move(current));
			break;
		case UnpartitionedWindowClass::CLASS_B:
			current = PlaceClassBWindow(sub_select, sub_types, op.estimated_cardinality, /*is_streaming=*/false,
			                            std::move(current));
			break;
		case UnpartitionedWindowClass::CLASS_C_ROWS:
		case UnpartitionedWindowClass::CLASS_C_GLOBAL:
		case UnpartitionedWindowClass::CLASS_C_GLOBAL_FIRST_UNBOUNDED:
		case UnpartitionedWindowClass::CLASS_C_RANGE:
			current = PlaceClassCWindow(sub_select, sub_types, op.estimated_cardinality, bucket.halo_spec,
			                            std::move(current));
			break;
		default:
			return false;
		}
	}

	vector<unique_ptr<Expression>> final_proj;
	final_proj.reserve(op.types.size());
	for (idx_t c = 0; c < orig_input_cols; c++) {
		final_proj.push_back(make_uniq<BoundReferenceExpression>(op.types[c], c));
	}
	for (idx_t i = 0; i < select_list.size(); i++) {
		final_proj.push_back(make_uniq<BoundReferenceExpression>(op.types[orig_input_cols + i], output_slot[i]));
	}
	auto &proj = physical_plan.Make<PhysicalProjection>(op.types, std::move(final_proj), op.estimated_cardinality);
	proj.children.push_back(current.root);
	current.root = proj;
	result = std::move(current);
	return true;
}

Fragment Fragmenter::PlaceClassAWindow(const vector<unique_ptr<Expression>> &select_list,
                                       const vector<LogicalType> &output_types, idx_t estimated_cardinality,
                                       Fragment child) {
	vector<unique_ptr<Expression>> aggr_exprs;
	vector<LogicalType> agg_result_types;
	aggr_exprs.reserve(select_list.size());
	agg_result_types.reserve(select_list.size());
	for (const auto &expr : select_list) {
		const auto &wexpr = expr->Cast<BoundWindowExpression>();
		aggr_exprs.push_back(make_uniq<BoundAggregateExpression>(
		    *wexpr.AggregateFunction(), CopyExpressions(wexpr.GetChildren()),
		    wexpr.Filter() ? wexpr.Filter()->Copy() : nullptr, wexpr.BindInfo() ? wexpr.BindInfo()->Copy() : nullptr,
		    AggregateType::NON_DISTINCT));
		agg_result_types.push_back(wexpr.GetReturnType());
	}
	TwoStageAggregate split;
	const bool ok = TrySplitAggregate(context, {}, aggr_exprs, {}, split);
	if (!ok) {
		throw InternalException("Class A window aggregate split unexpectedly failed");
	}

	// Materialize input locally on every Worker (zero input shuffle).
	const bool keep_order = child.fixed_order || require_insertion_order ||
	                        Settings::Get<PreserveInsertionOrderSetting>(context) || ShouldPreserveOrder(child);
	const uint32_t data_exchange = CutMaterializedStage(child, keep_order, child.fixed_order);

	// Stage 1: local partial aggregate on every Worker -> GATHER to 1 Worker.
	auto agg_input = CreateMaterializedSource(data_exchange, Distribution::PARTITIONED, child.hash_columns,
	                                          /*fixed_order=*/false, child.root.get().estimated_cardinality);
	auto &local_agg = physical_plan.Make<PhysicalUngroupedAggregate>(
	    split.types, std::move(split.export_states), idx_t(1), TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	local_agg.children.push_back(agg_input.root);
	agg_input.root = local_agg;
	agg_input.hash_columns.clear();
	auto gathered = CutStage(agg_input, ExchangeKind::GATHER);

	// Stage 2: combine states + finalize on 1 Worker -> BROADCAST 1-row global scalar to all Workers.
	auto &global_agg = physical_plan.Make<PhysicalUngroupedAggregate>(
	    split.types, std::move(split.combine_states), idx_t(1), TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	global_agg.children.push_back(gathered.root);
	auto &global_proj =
	    physical_plan.Make<PhysicalProjection>(std::move(agg_result_types), std::move(split.results), idx_t(1));
	global_proj.children.push_back(global_agg);
	gathered.root = global_proj;
	// Preserve INSERTION_ORDER on the 1-row scalar BROADCAST when `keep_order` is true so PhysicalCrossProduct keeps
	// PreserveInsertionOrder(context, cross) == true instead of reporting NO_ORDER from its right child.
	Exchange broadcast_exchange;
	broadcast_exchange.kind = ExchangeKind::BROADCAST;
	broadcast_exchange.ordered = keep_order;
	auto broadcast = CutStage(gathered, std::move(broadcast_exchange));

	// Local CrossProduct on every Worker: left = E_data, right = 1-row global scalar.
	auto left_data = CreateMaterializedSource(data_exchange, Distribution::PARTITIONED, child.hash_columns,
	                                          child.fixed_order, estimated_cardinality);
	auto &cross =
	    physical_plan.Make<PhysicalCrossProduct>(output_types, left_data.root, broadcast.root, estimated_cardinality);
	Fragment result(cross, Distribution::PARTITIONED);
	result.hash_columns = child.hash_columns;
	result.fixed_order = child.fixed_order;
	result.inputs = {data_exchange, broadcast.inputs[0]};
	return result;
}

Fragment Fragmenter::PlaceClassBWindow(const vector<unique_ptr<Expression>> &select_list,
                                       const vector<LogicalType> &output_types, idx_t estimated_cardinality,
                                       bool is_streaming, Fragment child) {
	const auto &first_wexpr = select_list[0]->Cast<BoundWindowExpression>();
	const bool has_order = !first_wexpr.OrderBy().empty();
	const idx_t input_cols = child.root.get().types.size();
	const vector<LogicalType> input_types = child.root.get().types;

	// If ordered, route via peer-preserving RANGE so equal order keys never split across Workers.
	if (has_order) {
		vector<BoundOrderByNode> rewritten_orders;
		bool added_key_columns = false;
		child = CutRangeStage(std::move(child), first_wexpr.OrderBy(), /*preserve_peers=*/true, rewritten_orders,
		                      added_key_columns);
		if (added_key_columns) {
			// Restore original input column count so every BoundReferenceExpression in select_list stays unchanged.
			vector<unique_ptr<Expression>> strip_cols;
			strip_cols.reserve(input_cols);
			for (idx_t c = 0; c < input_cols; c++) {
				strip_cols.push_back(make_uniq<BoundReferenceExpression>(input_types[c], c));
			}
			auto &strip_proj = physical_plan.Make<PhysicalProjection>(input_types, std::move(strip_cols),
			                                                          child.root.get().estimated_cardinality);
			strip_proj.children.push_back(child.root);
			child.root = strip_proj;
		}
	}

	WindowPatchSpec spec;
	spec.enabled = true;
	spec.input_column_count = input_cols;
	spec.stage_types = input_types;
	vector<unique_ptr<Expression>> stage_select_list;
	bool can_keep_streaming = is_streaming && !has_order;

	for (const auto &expr : select_list) {
		const auto &wexpr = expr->Cast<BoundWindowExpression>();
		WindowPatchOp patch_op;
		patch_op.stage_col = spec.stage_types.size();

		switch (wexpr.GetExpressionType()) {
		case ExpressionType::WINDOW_ROW_NUMBER:
			stage_select_list.push_back(wexpr.Copy());
			spec.stage_types.push_back(LogicalType::BIGINT);
			patch_op.kind = WindowPatchKind::ADD_PREFIX_ROWS;
			break;
		case ExpressionType::WINDOW_RANK:
			stage_select_list.push_back(wexpr.Copy());
			spec.stage_types.push_back(LogicalType::BIGINT);
			patch_op.kind = has_order ? WindowPatchKind::ADD_PREFIX_ROWS : WindowPatchKind::PASSTHROUGH;
			break;
		case ExpressionType::WINDOW_RANK_DENSE:
			stage_select_list.push_back(wexpr.Copy());
			spec.stage_types.push_back(LogicalType::BIGINT);
			patch_op.kind = has_order ? WindowPatchKind::ADD_PREFIX_GROUPS : WindowPatchKind::PASSTHROUGH;
			break;
		case ExpressionType::WINDOW_NTILE: {
			int64_t buckets = 0;
			bool is_null = false;
			TryEvalConstantInt64(context, *wexpr.GetChildren()[0], buckets, is_null);
			stage_select_list.push_back(MakeBoundWindowCall(context, "row_number", wexpr.OrderBy()));
			spec.stage_types.push_back(LogicalType::BIGINT);
			patch_op.kind = WindowPatchKind::NTILE;
			patch_op.ntile_buckets = buckets;
			can_keep_streaming = false;
			break;
		}
		case ExpressionType::WINDOW_PERCENT_RANK:
			if (!has_order) {
				stage_select_list.push_back(wexpr.Copy());
				spec.stage_types.push_back(LogicalType::DOUBLE);
				patch_op.kind = WindowPatchKind::PASSTHROUGH;
			} else {
				stage_select_list.push_back(MakeBoundWindowCall(context, "rank", wexpr.OrderBy()));
				spec.stage_types.push_back(LogicalType::BIGINT);
				patch_op.kind = WindowPatchKind::PERCENT_RANK;
				can_keep_streaming = false;
			}
			break;
		case ExpressionType::WINDOW_CUME_DIST:
			if (!has_order) {
				stage_select_list.push_back(wexpr.Copy());
				spec.stage_types.push_back(LogicalType::DOUBLE);
				patch_op.kind = WindowPatchKind::PASSTHROUGH;
			} else {
				// COUNT(*) OVER (ORDER BY ... RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) yields exact peer_end.
				stage_select_list.push_back(MakeBoundAggregateWindow(context, "count_star", {}, wexpr,
				                                                     WindowBoundary::UNBOUNDED_PRECEDING,
				                                                     WindowBoundary::CURRENT_ROW_RANGE));
				spec.stage_types.push_back(LogicalType::BIGINT);
				patch_op.kind = WindowPatchKind::CUME_DIST;
				can_keep_streaming = false;
			}
			break;
		case ExpressionType::WINDOW_AGGREGATE: {
			const auto name = StringUtil::Lower(wexpr.AggregateFunction()->GetName().GetIdentifierName());
			if (name == "count_star" || name == "count") {
				stage_select_list.push_back(wexpr.Copy());
				spec.stage_types.push_back(LogicalType::BIGINT);
				patch_op.kind = WindowPatchKind::RUNNING_COUNT;
			} else if (name == "sum" || name == "sum_no_overflow") {
				stage_select_list.push_back(wexpr.Copy());
				spec.stage_types.push_back(wexpr.GetReturnType());
				patch_op.kind = WindowPatchKind::RUNNING_SUM;
			} else if (name == "min") {
				stage_select_list.push_back(wexpr.Copy());
				spec.stage_types.push_back(wexpr.GetReturnType());
				patch_op.kind = WindowPatchKind::RUNNING_MIN;
			} else if (name == "max") {
				stage_select_list.push_back(wexpr.Copy());
				spec.stage_types.push_back(wexpr.GetReturnType());
				patch_op.kind = WindowPatchKind::RUNNING_MAX;
			} else {
				// Running AVG -> local running SUM + running COUNT for exact prefix combination.
				auto sum_expr = MakeBoundAggregateWindow(context, "sum", CopyExpressions(wexpr.GetChildren()), wexpr,
				                                         wexpr.WindowStart(), wexpr.WindowEnd());
				auto cnt_expr = MakeBoundAggregateWindow(context, "count", CopyExpressions(wexpr.GetChildren()), wexpr,
				                                         wexpr.WindowStart(), wexpr.WindowEnd());
				patch_op.stage_col = spec.stage_types.size();
				spec.stage_types.push_back(sum_expr->GetReturnType());
				stage_select_list.push_back(std::move(sum_expr));
				patch_op.stage_col_aux = spec.stage_types.size();
				spec.stage_types.push_back(LogicalType::BIGINT);
				stage_select_list.push_back(std::move(cnt_expr));
				patch_op.kind = WindowPatchKind::RUNNING_AVG;
				can_keep_streaming = false;
			}
			break;
		}
		default:
			throw InternalException("Unexpected expression in Class B window placement");
		}
		spec.ops.push_back(patch_op);
	}

	if (can_keep_streaming) {
		auto &win = physical_plan.Make<PhysicalStreamingWindow>(spec.stage_types, std::move(stage_select_list),
		                                                        estimated_cardinality);
		win.children.push_back(child.root);
		child.root = win;
	} else {
		auto &win =
		    physical_plan.Make<PhysicalWindow>(spec.stage_types, std::move(stage_select_list), estimated_cardinality);
		win.children.push_back(child.root);
		child.root = win;
	}

	const bool fixed_order = has_order || child.fixed_order;
	const uint32_t stage_id =
	    CutMaterializedStage(child, /*ordered=*/true, fixed_order, &output_types, std::move(spec));
	return CreateMaterializedSource(stage_id, Distribution::PARTITIONED,
	                                has_order ? vector<idx_t>() : child.hash_columns, fixed_order,
	                                estimated_cardinality);
}

Fragment Fragmenter::PlaceClassCWindow(const vector<unique_ptr<Expression>> &select_list,
                                       const vector<LogicalType> &output_types, idx_t estimated_cardinality,
                                       const WindowHaloSpec &halo_spec_in, Fragment child) {
	const auto &first_wexpr = select_list[0]->Cast<BoundWindowExpression>();
	const idx_t input_cols = child.root.get().types.size();
	const vector<LogicalType> input_types = child.root.get().types;

	// Stage S1: peer-preserving RANGE exchange by shared ORDER BY.
	vector<BoundOrderByNode> rewritten_orders;
	bool added_key_columns = false;
	child = CutRangeStage(std::move(child), first_wexpr.OrderBy(), /*preserve_peers=*/true, rewritten_orders,
	                      added_key_columns);

	// Stage S2: local PhysicalOrder (projecting back to original input_types) + WindowHalo collector.
	vector<idx_t> order_projections;
	order_projections.reserve(input_cols);
	for (idx_t c = 0; c < input_cols; c++) {
		order_projections.push_back(c);
	}
	auto &local_order = physical_plan.Make<PhysicalOrder>(
	    input_types, std::move(rewritten_orders), std::move(order_projections), child.root.get().estimated_cardinality);
	local_order.children.push_back(child.root);
	child.root = local_order;

	WindowHaloSpec halo_spec = halo_spec_in;
	halo_spec.enabled = true;
	halo_spec.input_types = input_types;
	vector<LogicalType> halo_output_types = input_types;
	halo_output_types.push_back(LogicalType::BOOLEAN); // is_local at column `input_cols`
	halo_output_types.push_back(LogicalType::BIGINT);  // monotonic row_seq at column `input_cols + 1`

	const uint32_t halo_stage_id = CutMaterializedStage(child, /*ordered=*/true, /*fixed_order=*/true,
	                                                    &halo_output_types, {}, std::move(halo_spec));

	// Stage S3: native PhysicalWindow on [leading_halo, local_rows, trailing_halo] -> Filter(is_local) -> Projection.
	// Append a helper ROW_NUMBER() OVER (ORDER BY <orig_orders...>, row_seq ASC) so PhysicalWindow's shared sort
	// deterministically preserves Stage S2's exact tie order across halos while each user window expression keeps its
	// original ORDER BY prefix for exact RANGE/peer boundary masks.
	auto halo_source = CreateMaterializedSource(halo_stage_id, Distribution::PARTITIONED, {}, /*fixed_order=*/true,
	                                            estimated_cardinality);
	auto s3_select_list = CopyExpressions(select_list);
	auto tie_orders = CopyOrders(first_wexpr.OrderBy());
	tie_orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST,
	                        make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, input_cols + 1));
	s3_select_list.push_back(MakeBoundWindowCall(context, "row_number", tie_orders));

	vector<LogicalType> s3_window_types = halo_output_types;
	for (const auto &expr : s3_select_list) {
		s3_window_types.push_back(expr->GetReturnType());
	}
	auto &s3_window =
	    physical_plan.Make<PhysicalWindow>(s3_window_types, std::move(s3_select_list), estimated_cardinality);
	s3_window.children.push_back(halo_source.root);

	vector<unique_ptr<Expression>> filter_exprs;
	filter_exprs.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BOOLEAN, input_cols));
	auto &s3_filter =
	    physical_plan.Make<PhysicalFilter>(s3_window_types, std::move(filter_exprs), estimated_cardinality);
	s3_filter.children.push_back(s3_window);

	// Drop `is_local`, `row_seq`, and the trailing helper row_number to restore exact `output_types`.
	vector<unique_ptr<Expression>> drop_local;
	drop_local.reserve(output_types.size());
	for (idx_t c = 0; c < input_cols; c++) {
		drop_local.push_back(make_uniq<BoundReferenceExpression>(output_types[c], c));
	}
	for (idx_t w = 0; w < select_list.size(); w++) {
		drop_local.push_back(make_uniq<BoundReferenceExpression>(output_types[input_cols + w], input_cols + 2 + w));
	}
	auto &s3_proj = physical_plan.Make<PhysicalProjection>(output_types, std::move(drop_local), estimated_cardinality);
	s3_proj.children.push_back(s3_filter);

	Fragment result(s3_proj, Distribution::PARTITIONED);
	result.inputs = {halo_stage_id};
	result.fixed_order = true;
	return result;
}

} // namespace duckskein
} // namespace duckdb
