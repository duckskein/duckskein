#include "duckskein/planning/zonemap_stats.hpp"

#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <cmath>
#include <unordered_map>

namespace duckdb {
namespace duckskein {

namespace {

constexpr double DEFAULT_FILTER_SELECTIVITY = 0.2;
// Floor when file-footer statistics come from a sampled subset of files, preventing file 0's range from falsely
// collapsing a multi-file scan estimate to zero rows.
constexpr double SAMPLED_EMPTY_FLOOR = 0.001;
constexpr idx_t MAX_BACKOFF_EXP = 4;

bool IsDiscreteType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return true;
	default:
		return false;
	}
}

bool TryValueToDouble(const Value &val, double &out) {
	if (val.IsNull()) {
		return false;
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		out = val.GetValueUnsafe<bool>() ? 1.0 : 0.0;
		return true;
	case LogicalTypeId::TINYINT:
		out = static_cast<double>(val.GetValueUnsafe<int8_t>());
		return true;
	case LogicalTypeId::SMALLINT:
		out = static_cast<double>(val.GetValueUnsafe<int16_t>());
		return true;
	case LogicalTypeId::INTEGER:
		out = static_cast<double>(val.GetValueUnsafe<int32_t>());
		return true;
	case LogicalTypeId::BIGINT:
		out = static_cast<double>(val.GetValueUnsafe<int64_t>());
		return true;
	case LogicalTypeId::UTINYINT:
		out = static_cast<double>(val.GetValueUnsafe<uint8_t>());
		return true;
	case LogicalTypeId::USMALLINT:
		out = static_cast<double>(val.GetValueUnsafe<uint16_t>());
		return true;
	case LogicalTypeId::UINTEGER:
		out = static_cast<double>(val.GetValueUnsafe<uint32_t>());
		return true;
	case LogicalTypeId::UBIGINT:
		out = static_cast<double>(val.GetValueUnsafe<uint64_t>());
		return true;
	case LogicalTypeId::HUGEINT:
		out = Hugeint::Cast<double>(val.GetValueUnsafe<hugeint_t>());
		return std::isfinite(out);
	case LogicalTypeId::UHUGEINT:
		out = Uhugeint::Cast<double>(val.GetValueUnsafe<uhugeint_t>());
		return std::isfinite(out);
	case LogicalTypeId::FLOAT:
		out = static_cast<double>(val.GetValueUnsafe<float>());
		return std::isfinite(out);
	case LogicalTypeId::DOUBLE:
		out = val.GetValueUnsafe<double>();
		return std::isfinite(out);
	case LogicalTypeId::DECIMAL:
		out = val.GetValue<double>();
		return std::isfinite(out);
	case LogicalTypeId::DATE:
		out = static_cast<double>(val.GetValueUnsafe<int32_t>());
		return true;
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
		out = static_cast<double>(val.GetValueUnsafe<int64_t>());
		return true;
	default:
		return false;
	}
}

bool TryCastConstantToDouble(const Value &val, const LogicalType &target_type, double &out) {
	if (val.IsNull()) {
		return false;
	}
	if (val.type() == target_type) {
		return TryValueToDouble(val, out);
	}
	const auto cast_val = val.DefaultTryCastAs(target_type);
	if (!cast_val) {
		return false;
	}
	return TryValueToDouble(*cast_val, out);
}

idx_t ComputeMinMaxDomain(const BaseStatistics &stats, idx_t base_cardinality) {
	if (base_cardinality == 0 || stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
	    !NumericStats::HasMinMax(stats) || !IsDiscreteType(stats.GetType())) {
		return 0;
	}
	const auto min_val = NumericStats::Min(stats);
	const auto max_val = NumericStats::Max(stats);
	uint64_t span = 0;
	const auto physical_type = stats.GetType().InternalType();
	switch (physical_type) {
	case PhysicalType::BOOL:
		span = (min_val.GetValueUnsafe<bool>() == max_val.GetValueUnsafe<bool>()) ? 0 : 1;
		break;
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64: {
		const auto read_signed = [physical_type](const Value &v) -> int64_t {
			switch (physical_type) {
			case PhysicalType::INT8:
				return v.GetValueUnsafe<int8_t>();
			case PhysicalType::INT16:
				return v.GetValueUnsafe<int16_t>();
			case PhysicalType::INT32:
				return v.GetValueUnsafe<int32_t>();
			default:
				return v.GetValueUnsafe<int64_t>();
			}
		};
		const int64_t lo = read_signed(min_val);
		const int64_t hi = read_signed(max_val);
		if (hi < lo) {
			return 0;
		}
		span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
		break;
	}
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64: {
		const auto read_unsigned = [physical_type](const Value &v) -> uint64_t {
			switch (physical_type) {
			case PhysicalType::UINT8:
				return v.GetValueUnsafe<uint8_t>();
			case PhysicalType::UINT16:
				return v.GetValueUnsafe<uint16_t>();
			case PhysicalType::UINT32:
				return v.GetValueUnsafe<uint32_t>();
			default:
				return v.GetValueUnsafe<uint64_t>();
			}
		};
		const uint64_t lo = read_unsigned(min_val);
		const uint64_t hi = read_unsigned(max_val);
		if (hi < lo) {
			return 0;
		}
		span = hi - lo;
		break;
	}
	default:
		return 0;
	}
	// Match DuckDB Core's GetMinMaxDistinctCount: span + 1 overflowing uint64_t (e.g. INT64_MIN..INT64_MAX or
	// 0..UINT64_MAX) returns 0 so equality filters fall back to DEFAULT_FILTER_SELECTIVITY.
	if (span == NumericLimits<uint64_t>::Maximum()) {
		return 0;
	}
	const idx_t capped = MinValue<idx_t>(span + 1, base_cardinality);
	return capped == NumericLimits<idx_t>::Maximum() ? 0 : capped;
}

// Fetches column BaseStatistics without opening additional files or reading data pages.
unique_ptr<BaseStatistics> GetFileColumnStatistics(ClientContext &context, const LogicalGet &get,
                                                   const ColumnIndex &col_idx, bool &is_sampled) {
	is_sampled = false;
	if (!get.bind_data || col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
		return nullptr;
	}
	const idx_t primary = col_idx.GetPrimaryIndex();
	if (primary >= get.names.size()) {
		return nullptr;
	}
	const auto &expected_type = get.GetColumnType(col_idx);

	// Prefer DuckDB's table-function statistics callback when it covers the scan (single file or union_by_name).
	if (get.function.statistics_extended) {
		TableFunctionGetStatisticsInput input(get.bind_data.get(), col_idx);
		auto stats = get.function.statistics_extended(context, input);
		if (stats && stats->GetType() == expected_type) {
			return stats;
		}
	} else if (get.function.statistics) {
		auto stats = get.function.statistics(context, get.bind_data.get(), primary);
		if (stats && stats->GetType() == expected_type) {
			return stats;
		}
	}

	if (!TableFunctionMultiFileWrapper::CanSerializeBindData(get.bind_data.get())) {
		return nullptr;
	}
	const auto &mf = get.bind_data->Cast<MultiFileBindData>();
	if (mf.IsGeneratedColumn(primary) || !mf.union_readers.empty()) {
		return nullptr;
	}
	const auto &col_name = get.names[primary];
	if (mf.initial_reader) {
		auto stats = mf.initial_reader->GetStatistics(context, col_name);
		if (stats && stats->GetType() == expected_type) {
			const idx_t file_count = mf.file_list ? mf.file_list->GetFileCount(2).count : 2;
			is_sampled = (file_count != 1);
			return stats;
		}
	}
	return nullptr;
}

ExpressionType FlipComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

struct ColumnMatcher {
	// True when matching a TableFilter expression (uses BoundReferenceExpression(0)); false when matching a
	// LogicalFilter expression (uses BoundColumnRefExpression with `binding`).
	bool is_table_filter = true;
	ColumnBinding binding;

	bool Matches(const Expression &expr) const {
		if (is_table_filter) {
			return expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
			       expr.Cast<BoundReferenceExpression>().Index() == 0;
		}
		return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		       expr.Cast<BoundColumnRefExpression>().Binding() == binding;
	}
};

struct ColumnEvalResult {
	double selectivity = 1.0;
	bool used_zonemap = false;
	bool has_predicate = false;
};

struct NumericIntervalState {
	bool active = false;
	bool discrete = false;
	double stat_min = 0.0;
	double stat_max = 0.0;
	double lo = 0.0;
	double hi = 0.0;
	bool lo_exclusive = false;
	bool hi_exclusive = false;
	bool tightened = false;
	bool empty = false;
	bool has_equality = false;
	bool has_discrete_ndv = false;
	double ndv = 1.0;

	void Init(BaseStatistics &stats, idx_t base_card, bool is_sampled) {
		if (stats.GetStatsType() != StatisticsType::NUMERIC_STATS || !NumericStats::HasMinMax(stats)) {
			return;
		}
		if (!TryValueToDouble(NumericStats::Min(stats), stat_min) ||
		    !TryValueToDouble(NumericStats::Max(stats), stat_max) || stat_max < stat_min) {
			return;
		}
		// On multi-file scans sampled from a single file, skip constant-valued columns (likely partitioned/sorted).
		if (is_sampled && stat_min == stat_max) {
			return;
		}
		active = true;
		discrete = IsDiscreteType(stats.GetType());
		lo = stat_min;
		hi = stat_max;
		const idx_t hll = stats.GetDistinctCount();
		const idx_t min_max = ComputeMinMaxDomain(stats, base_card);
		if (hll > 0) {
			has_discrete_ndv = true;
			ndv = static_cast<double>(MinValue(hll, MaxValue<idx_t>(1, base_card)));
		} else if (min_max > 0) {
			has_discrete_ndv = true;
			ndv = static_cast<double>(min_max);
		} else {
			// Continuous/DECIMAL columns without HLL distinct counts have no integer-span NDV; keep range
			// interpolation active, but fall back to default selectivity for point equalities (e.g. gmt_offset = -5).
			has_discrete_ndv = false;
			ndv = 1.0 / DEFAULT_FILTER_SELECTIVITY;
		}
	}

	void ApplyBound(ExpressionType cmp, double c) {
		tightened = true;
		switch (cmp) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			has_equality = true;
			if (c < stat_min || c > stat_max) {
				empty = true;
				return;
			}
			if (c > lo || (c == lo && lo_exclusive)) {
				if (c == lo && lo_exclusive) {
					empty = true;
					return;
				}
				lo = c;
				lo_exclusive = false;
			}
			if (c < hi || (c == hi && hi_exclusive)) {
				if (c == hi && hi_exclusive) {
					empty = true;
					return;
				}
				hi = c;
				hi_exclusive = false;
			}
			break;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			if (c > lo) {
				lo = c;
				lo_exclusive = false;
			}
			break;
		case ExpressionType::COMPARE_GREATERTHAN: {
			const double eff = discrete ? (c + 1.0) : c;
			if (eff > lo) {
				lo = eff;
				lo_exclusive = !discrete;
			} else if (eff == lo && !discrete) {
				lo_exclusive = true;
			}
			break;
		}
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			if (c < hi) {
				hi = c;
				hi_exclusive = false;
			}
			break;
		case ExpressionType::COMPARE_LESSTHAN: {
			const double eff = discrete ? (c - 1.0) : c;
			if (eff < hi) {
				hi = eff;
				hi_exclusive = !discrete;
			} else if (eff == hi && !discrete) {
				hi_exclusive = true;
			}
			break;
		}
		default:
			break;
		}
		if (lo > hi || (lo == hi && (lo_exclusive || hi_exclusive))) {
			empty = true;
		}
	}

	double ComputeSelectivity(idx_t base_card, bool is_sampled) const {
		if (!tightened) {
			return 1.0;
		}
		if (empty) {
			return is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0;
		}
		const double card_floor = base_card > 0 ? (1.0 / static_cast<double>(base_card)) : 0.0;
		if (has_equality || (lo == hi && stat_min < stat_max)) {
			if (!has_discrete_ndv) {
				return DEFAULT_FILTER_SELECTIVITY;
			}
			return MaxValue(card_floor, MinValue(1.0, 1.0 / MaxValue(1.0, ndv)));
		}
		// Half-scale before subtracting so finite extremes spanning > DBL_MAX (e.g. [-1e308, +1e308]) never overflow
		// to +Inf and yield NaN.
		const double total_span = (stat_max * 0.5 - stat_min * 0.5) + (discrete ? 0.5 : 0.0);
		if (!std::isfinite(total_span) || total_span <= 0.0) {
			return 1.0;
		}
		const double matched_span = (hi * 0.5 - lo * 0.5) + (discrete ? 0.5 : 0.0);
		if (!std::isfinite(matched_span) || matched_span < 0.0) {
			return 1.0;
		}
		return MaxValue(card_floor, MinValue(1.0, matched_span / total_span));
	}
};

double CombineExponentialBackoff(vector<double> &selectivities) {
	if (selectivities.empty()) {
		return 1.0;
	}
	for (auto &s : selectivities) {
		s = std::isfinite(s) ? MaxValue(0.0, MinValue(1.0, s)) : 1.0;
	}
	std::sort(selectivities.begin(), selectivities.end());
	double combined = 1.0;
	for (idx_t i = 0; i < selectivities.size(); i++) {
		const double s = selectivities[i];
		if (s == 0.0) {
			return 0.0;
		}
		const double exponent = std::pow(0.5, static_cast<double>(MinValue<idx_t>(i, MAX_BACKOFF_EXP)));
		combined *= std::pow(s, exponent);
	}
	return std::isfinite(combined) ? MaxValue(0.0, MinValue(1.0, combined)) : 1.0;
}

void FlattenAndTerms(const Expression &expr, vector<const Expression *> &terms) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		const auto &conj = expr.Cast<BoundConjunctionExpression>();
		for (const auto &child : conj.GetChildren()) {
			FlattenAndTerms(*child, terms);
		}
		return;
	}
	terms.push_back(&expr);
}

ColumnEvalResult EvaluateSingleColumnExpr(ClientContext &context, const Expression &expr, BaseStatistics &stats,
                                          idx_t base_card, bool is_sampled, const ColumnMatcher &matcher);

ColumnEvalResult EvaluateSingleColumnTerms(ClientContext &context, const vector<const Expression *> &terms,
                                           BaseStatistics &stats, idx_t base_card, bool is_sampled,
                                           const ColumnMatcher &matcher) {
	ColumnEvalResult result;
	NumericIntervalState interval;
	interval.Init(stats, base_card, is_sampled);
	vector<double> extra_selectivities;

	for (const auto *term : terms) {
		if (!term || ExpressionFilter::IsOptionalExpression(*term)) {
			continue;
		}
		result.has_predicate = true;

		// 1. Comparison: col <op> const or const <op> col.
		if (BoundComparisonExpression::IsComparison(*term)) {
			const auto &func = term->Cast<BoundFunctionExpression>();
			const auto &lhs = BoundComparisonExpression::Left(func);
			const auto &rhs = BoundComparisonExpression::Right(func);
			ExpressionType cmp = func.GetExpressionType();
			const Expression *const_expr = nullptr;
			if (matcher.Matches(lhs) && rhs.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				const_expr = &rhs;
			} else if (matcher.Matches(rhs) && lhs.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				const_expr = &lhs;
				cmp = FlipComparison(cmp);
			}
			if (const_expr) {
				const auto &val = const_expr->Cast<BoundConstantExpression>().GetValue();
				if (val.IsNull()) {
					if (cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
						extra_selectivities.push_back(stats.CanHaveNull() ? (stats.CanHaveNoNull() ? 0.05 : 1.0)
						                                                  : (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0));
					} else if (cmp == ExpressionType::COMPARE_DISTINCT_FROM) {
						extra_selectivities.push_back(
						    stats.CanHaveNull()
						        ? (stats.CanHaveNoNull() ? 0.95 : (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0))
						        : 1.0);
					} else {
						extra_selectivities.push_back(0.0);
					}
					result.used_zonemap = true;
					continue;
				}
				double c = 0.0;
				if (interval.active && TryCastConstantToDouble(val, stats.GetType(), c)) {
					if (cmp == ExpressionType::COMPARE_NOTEQUAL || cmp == ExpressionType::COMPARE_DISTINCT_FROM) {
						if (c < interval.stat_min || c > interval.stat_max) {
							extra_selectivities.push_back(1.0);
						} else {
							extra_selectivities.push_back(1.0 - 1.0 / MaxValue(2.0, interval.ndv));
						}
					} else {
						interval.ApplyBound(cmp, c);
					}
					result.used_zonemap = true;
					continue;
				}
				// String or non-numeric comparison: check DuckDB's zonemap pruning when single-column ref.
				if (matcher.is_table_filter) {
					const auto prop = ExpressionFilter::CheckExpressionStatistics(context, *term, stats);
					if (prop == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
						extra_selectivities.push_back(1.0);
						result.used_zonemap = true;
						continue;
					}
					if (prop == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
						extra_selectivities.push_back(is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0);
						result.used_zonemap = true;
						continue;
					}
				}
				extra_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
		}

		// 2. BETWEEN: col BETWEEN lo AND hi.
		if (term->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
		    term->GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			const auto &func = term->Cast<BoundFunctionExpression>();
			if (BoundBetweenExpression::HasValidBindData(func) &&
			    matcher.Matches(BoundBetweenExpression::Input(func)) &&
			    BoundBetweenExpression::LowerBound(func).GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
			    BoundBetweenExpression::UpperBound(func).GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				const auto &lo_val =
				    BoundBetweenExpression::LowerBound(func).Cast<BoundConstantExpression>().GetValue();
				const auto &hi_val =
				    BoundBetweenExpression::UpperBound(func).Cast<BoundConstantExpression>().GetValue();
				if (lo_val.IsNull() || hi_val.IsNull()) {
					extra_selectivities.push_back(0.0);
					result.used_zonemap = true;
					continue;
				}
				double lo_d = 0.0;
				double hi_d = 0.0;
				if (interval.active && TryCastConstantToDouble(lo_val, stats.GetType(), lo_d) &&
				    TryCastConstantToDouble(hi_val, stats.GetType(), hi_d)) {
					interval.ApplyBound(BoundBetweenExpression::LowerComparisonType(func), lo_d);
					interval.ApplyBound(BoundBetweenExpression::UpperComparisonType(func), hi_d);
					result.used_zonemap = true;
					continue;
				}
			}
		}

		// 3. IN / NOT IN.
		if (term->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
		    (term->GetExpressionType() == ExpressionType::COMPARE_IN ||
		     term->GetExpressionType() == ExpressionType::COMPARE_NOT_IN)) {
			const auto &op = term->Cast<BoundOperatorExpression>();
			const auto &children = op.GetChildren();
			if (children.size() >= 2 && matcher.Matches(*children[0])) {
				const bool is_not_in = term->GetExpressionType() == ExpressionType::COMPARE_NOT_IN;
				idx_t in_range = 0;
				idx_t constant_count = 0;
				bool all_constants = true;
				bool has_null = false;
				for (idx_t i = 1; i < children.size(); i++) {
					if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
						all_constants = false;
						break;
					}
					const auto &val = children[i]->Cast<BoundConstantExpression>().GetValue();
					if (val.IsNull()) {
						has_null = true;
						continue;
					}
					constant_count++;
					if (interval.active) {
						double c = 0.0;
						if (TryCastConstantToDouble(val, stats.GetType(), c)) {
							if (c >= interval.stat_min && c <= interval.stat_max) {
								in_range++;
							}
						} else {
							in_range++;
						}
					} else {
						in_range++;
					}
				}
				if (all_constants) {
					if (is_not_in && has_null) {
						// In SQL three-valued logic, `col NOT IN (..., NULL)` never evaluates to TRUE.
						extra_selectivities.push_back(0.0);
						result.used_zonemap = true;
						continue;
					}
					double in_sel = DEFAULT_FILTER_SELECTIVITY;
					if (constant_count == 0 || in_range == 0) {
						in_sel = is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0;
					} else if (interval.active) {
						in_sel = MinValue(1.0, static_cast<double>(in_range) / MaxValue(1.0, interval.ndv));
					} else {
						in_sel = MinValue(0.8, static_cast<double>(in_range) * 0.05);
					}
					extra_selectivities.push_back(is_not_in ? MaxValue(0.05, 1.0 - in_sel) : in_sel);
					result.used_zonemap = true;
					continue;
				}
			}
		}

		// 4. IS NULL / IS NOT NULL.
		if (term->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
		    (term->GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
		     term->GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL)) {
			const auto &op = term->Cast<BoundOperatorExpression>();
			if (op.GetChildren().size() == 1 && matcher.Matches(*op.GetChildren()[0])) {
				const bool is_null = term->GetExpressionType() == ExpressionType::OPERATOR_IS_NULL;
				double sel = is_null ? 0.05 : 0.95;
				if (!stats.CanHaveNull()) {
					sel = is_null ? (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0) : 1.0;
				} else if (!stats.CanHaveNoNull()) {
					sel = is_null ? 1.0 : (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0);
				}
				extra_selectivities.push_back(sel);
				result.used_zonemap = true;
				continue;
			}
		}

		// 4b. Logical NOT over a single-column predicate (e.g. DuckDB lowers NOT IN / NOT BETWEEN to OPERATOR_NOT).
		if (term->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
		    term->GetExpressionType() == ExpressionType::OPERATOR_NOT) {
			const auto &op = term->Cast<BoundOperatorExpression>();
			if (op.GetChildren().size() == 1) {
				const auto inner =
				    EvaluateSingleColumnExpr(context, *op.GetChildren()[0], stats, base_card, is_sampled, matcher);
				if (inner.used_zonemap) {
					const double negated = MaxValue(0.0, MinValue(1.0, 1.0 - inner.selectivity));
					extra_selectivities.push_back(negated == 0.0 && is_sampled ? SAMPLED_EMPTY_FLOOR : negated);
					result.used_zonemap = true;
					continue;
				}
			}
		}

		// 5. Disjunction (OR): inclusion-exclusion across branches.
		if (term->GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
			const auto &disj = term->Cast<BoundConjunctionExpression>();
			double miss_prob = 1.0;
			bool any_zonemap = false;
			for (const auto &branch : disj.GetChildren()) {
				const auto branch_res =
				    EvaluateSingleColumnExpr(context, *branch, stats, base_card, is_sampled, matcher);
				any_zonemap |= branch_res.used_zonemap;
				miss_prob *= (1.0 - MaxValue(0.0, MinValue(1.0, branch_res.selectivity)));
			}
			extra_selectivities.push_back(MaxValue(0.0, MinValue(1.0, 1.0 - miss_prob)));
			result.used_zonemap |= any_zonemap;
			continue;
		}

		// 6. Fallback: check DuckDB's generic expression-statistics propagation on TableFilters.
		if (matcher.is_table_filter) {
			const auto prop = ExpressionFilter::CheckExpressionStatistics(context, *term, stats);
			if (prop == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
				extra_selectivities.push_back(1.0);
				result.used_zonemap = true;
				continue;
			}
			if (prop == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
				extra_selectivities.push_back(is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0);
				result.used_zonemap = true;
				continue;
			}
		}
		extra_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
	}

	if (interval.tightened) {
		extra_selectivities.push_back(interval.ComputeSelectivity(base_card, is_sampled));
	}
	result.selectivity = CombineExponentialBackoff(extra_selectivities);
	return result;
}

ColumnEvalResult EvaluateSingleColumnExpr(ClientContext &context, const Expression &expr, BaseStatistics &stats,
                                          idx_t base_card, bool is_sampled, const ColumnMatcher &matcher) {
	vector<const Expression *> terms;
	FlattenAndTerms(expr, terms);
	return EvaluateSingleColumnTerms(context, terms, stats, base_card, is_sampled, matcher);
}

// Extracts the single ColumnBinding referenced by `expr` if every BoundColumnRefExpression inside it points to the
// exact same column of `table_index`.
bool TryGetSingleColumnBinding(const Expression &expr, TableIndex table_index, ColumnBinding &out_binding) {
	bool found = false;
	bool valid = true;
	std::function<void(const Expression &)> visit = [&](const Expression &e) {
		if (!valid) {
			return;
		}
		if (e.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			const auto b = e.Cast<BoundColumnRefExpression>().Binding();
			if (b.table_index != table_index) {
				valid = false;
				return;
			}
			if (!found) {
				out_binding = b;
				found = true;
			} else if (out_binding != b) {
				valid = false;
			}
			return;
		}
		ExpressionIterator::EnumerateChildren(e, [&](const Expression &child) { visit(child); });
	};
	visit(expr);
	return valid && found;
}

idx_t ScaleCardinality(idx_t base_cardinality, double selectivity) {
	if (base_cardinality == 0 || selectivity <= 0.0) {
		return 0;
	}
	if (!std::isfinite(selectivity) || selectivity >= 1.0) {
		return base_cardinality;
	}
	const double scaled = std::round(static_cast<double>(base_cardinality) * selectivity);
	if (!std::isfinite(scaled) || scaled >= static_cast<double>(base_cardinality)) {
		return base_cardinality;
	}
	return MinValue(base_cardinality, MaxValue<idx_t>(1, static_cast<idx_t>(scaled)));
}

void RefineRecursive(ClientContext &context, LogicalOperator &op) {
	for (auto &child : op.children) {
		RefineRecursive(context, *child);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		if (!ReadsFiles(get) || get.extra_info.sample_options) {
			return;
		}
		const auto est = EstimateParquetZonemapScan(context, get);
		if (est.used_zonemap) {
			get.SetEstimatedCardinality(est.estimated_cardinality);
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		auto &filter = op.Cast<LogicalFilter>();
		if (filter.children.size() != 1) {
			return;
		}
		if (filter.children[0]->type == LogicalOperatorType::LOGICAL_GET && ReadsFiles(*filter.children[0]) &&
		    !filter.children[0]->Cast<LogicalGet>().extra_info.sample_options) {
			auto &get = filter.children[0]->Cast<LogicalGet>();
			vector<const Expression *> extra;
			extra.reserve(filter.expressions.size());
			for (const auto &expr : filter.expressions) {
				extra.push_back(expr.get());
			}
			const auto est = EstimateParquetZonemapScan(context, get, extra);
			if (est.used_zonemap) {
				filter.SetEstimatedCardinality(est.estimated_cardinality);
			}
		} else {
			const idx_t child_card = filter.children[0]->EstimateCardinality(context);
			const idx_t current = filter.EstimateCardinality(context);
			if (child_card < current) {
				filter.SetEstimatedCardinality(child_card);
			}
		}
		return;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
	case LogicalOperatorType::LOGICAL_ORDER_BY: {
		if (op.children.size() == 1) {
			const idx_t child_card = op.children[0]->EstimateCardinality(context);
			const idx_t current = op.EstimateCardinality(context);
			if (child_card < current) {
				op.SetEstimatedCardinality(child_card);
			}
		}
		return;
	}
	default:
		return;
	}
}

} // namespace

ZonemapEstimate EstimateParquetZonemapScan(ClientContext &context, const LogicalGet &get,
                                           const vector<const Expression *> &extra_filters) {
	ZonemapEstimate result;
	if (!ReadsFiles(get)) {
		return result;
	}
	// Respect catalog-provided table cardinality/statistics (e.g. DuckLake / Iceberg / custom lakehouse tables),
	// matching EstimateRowsByFileSize's DSK-OPT-027 contract.
	if (const auto *mf = dynamic_cast<const MultiFileBindData *>(get.bind_data.get())) {
		if (mf->file_list && mf->file_list->GetCardinality(context)) {
			return result;
		}
	}
	// EstimateSourceCardinality is non-const in DuckDB even though it does not mutate the LogicalGet; query the
	// bind data directly when possible and fall back cleanly.
	idx_t base_card = 0;
	if (get.function.cardinality && get.bind_data) {
		const auto node_stats = get.function.cardinality(context, get.bind_data.get());
		if (node_stats && node_stats->has_estimated_cardinality) {
			base_card = node_stats->estimated_cardinality;
		}
	}
	result.base_cardinality = base_card;
	result.estimated_cardinality = base_card;
	result.row_retention = base_card > 0 ? 1.0 : 0.0;

	// 1. Collect MIN_MAX domains and ranges for projected columns. For multi-file scans sampled from initial_reader,
	// detect dense-per-file sequences (e.g. range-partitioned primary keys where span ~= file_0_rows) and scale by
	// file count so range-partitioned keys are never under-estimated, while low-cardinality FKs (e.g. date_sk across
	// 5 years in a 48k-row file) and round-robin PKs keep their accurate footer domain.
	idx_t sampled_file_count = 1;
	idx_t sampled_file_rows = 0;
	if (TableFunctionMultiFileWrapper::CanSerializeBindData(get.bind_data.get())) {
		const auto &mf = get.bind_data->Cast<MultiFileBindData>();
		if (mf.file_list) {
			sampled_file_count = MaxValue<idx_t>(1, mf.file_list->GetFileCount(500).count);
		}
		if (const auto *reader = dynamic_cast<const TableFunctionFileReader *>(mf.initial_reader.get())) {
			if (reader->GetCardinality().IsValid()) {
				sampled_file_rows = reader->GetCardinality().GetIndex();
			}
		}
	}
	const auto &column_ids = get.GetColumnIds();
	const auto &proj_ids = get.projection_ids;
	const idx_t out_count = proj_ids.empty() ? column_ids.size() : proj_ids.size();
	for (idx_t i = 0; i < out_count; i++) {
		const idx_t col_pos = proj_ids.empty() ? i : proj_ids[i];
		if (col_pos >= column_ids.size()) {
			continue;
		}
		bool is_sampled = false;
		const auto stats = GetFileColumnStatistics(context, get, column_ids[col_pos], is_sampled);
		if (!stats) {
			continue;
		}
		idx_t domain = ComputeMinMaxDomain(*stats, base_card);
		if (domain == 0) {
			continue;
		}
		if (is_sampled) {
			// Skip constant columns sampled from a single file (likely partitioned by that column).
			if (domain <= 1) {
				continue;
			}
			const bool dense_per_file =
			    sampled_file_rows > 0 && domain >= sampled_file_rows / 2 && domain <= sampled_file_rows * 2;
			if (dense_per_file && sampled_file_count > 1) {
				const double scaled = static_cast<double>(domain) * static_cast<double>(sampled_file_count);
				domain = scaled >= static_cast<double>(base_card) ? base_card : static_cast<idx_t>(scaled);
				result.column_domains.emplace(ColumnBinding(get.table_index, ProjectionIndex(col_pos)), domain);
				continue;
			}
			// A single-file sample whose span already covers >= 50% of the entire table (e.g. round-robin sharded
			// primary keys such as date_sk or cd_demo_sk) proves a full-table PK-scale domain. Export it so
			// equality-class partners never fall back to a narrower FK MIN_MAX domain.
			const bool full_table_span = domain * 2 >= base_card;
			if (!full_table_span && (domain < 64 || (sampled_file_rows > 0 && domain > sampled_file_rows * 2))) {
				continue;
			}
		}
		const ColumnBinding binding(get.table_index, ProjectionIndex(col_pos));
		result.column_domains.emplace(binding, domain);
		double lo = 0.0;
		double hi = 0.0;
		if (TryValueToDouble(NumericStats::Min(*stats), lo) && TryValueToDouble(NumericStats::Max(*stats), hi) &&
		    hi >= lo) {
			result.column_ranges.emplace(binding, ZonemapRange {lo, hi, is_sampled});
		}
	}

	if (!get.table_filters.HasFilters() && extra_filters.empty()) {
		return result;
	}

	// 2. Group single-column predicates by ColumnIndex primary position so conjunctive predicates on the same column
	// (e.g. a >= 10 AND a <= 20 across TableFilter + LogicalFilter) tighten one interval instead of multiplying.
	struct PerColumnPredicates {
		ColumnIndex col_idx;
		vector<const Expression *> table_filter_terms;
		vector<const Expression *> extra_filter_terms;
		ColumnBinding extra_binding;
		bool has_extra_binding = false;
	};
	unordered_map<idx_t, PerColumnPredicates> per_column;
	vector<double> unattributed_selectivities;

	for (const auto &entry : get.table_filters) {
		if (ExpressionFilter::IsOptionalFilter(entry.Filter())) {
			continue;
		}
		const auto &expr_filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "EstimateParquetZonemapScan");
		if (expr_filter.column_indexes.size() > 1) {
			unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		const auto &col_idx = get.GetColumnIndex(entry.GetIndex());
		if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
			unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		auto &bucket = per_column[col_idx.GetPrimaryIndex()];
		bucket.col_idx = col_idx;
		FlattenAndTerms(*expr_filter.expr, bucket.table_filter_terms);
	}

	for (const auto *extra : extra_filters) {
		if (!extra) {
			continue;
		}
		vector<const Expression *> terms;
		FlattenAndTerms(*extra, terms);
		for (const auto *term : terms) {
			ColumnBinding binding;
			if (!TryGetSingleColumnBinding(*term, get.table_index, binding)) {
				unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
			// LogicalGet::GetColumnBindings emits ProjectionIndex values that already index into get.column_ids.
			const idx_t col_pos = binding.column_index;
			if (col_pos >= column_ids.size()) {
				unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
			const auto &col_idx = column_ids[col_pos];
			if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
				unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
			auto &bucket = per_column[col_idx.GetPrimaryIndex()];
			bucket.col_idx = col_idx;
			bucket.extra_binding = binding;
			bucket.has_extra_binding = true;
			bucket.extra_filter_terms.push_back(term);
		}
	}

	vector<double> col_selectivities = unattributed_selectivities;
	for (const auto &entry : per_column) {
		const auto &bucket = entry.second;
		bool is_sampled = false;
		auto stats = GetFileColumnStatistics(context, get, bucket.col_idx, is_sampled);
		if (!stats) {
			col_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		// Evaluate TableFilter terms and extra LogicalFilter terms for this column.
		bool col_used_zonemap = false;
		if (!bucket.table_filter_terms.empty() && bucket.extra_filter_terms.empty()) {
			const auto res = EvaluateSingleColumnTerms(context, bucket.table_filter_terms, *stats, base_card,
			                                           is_sampled, ColumnMatcher {true, ColumnBinding()});
			col_used_zonemap |= res.used_zonemap;
			if (res.has_predicate) {
				col_selectivities.push_back(res.selectivity);
			}
		} else if (bucket.table_filter_terms.empty() && !bucket.extra_filter_terms.empty()) {
			const auto res = EvaluateSingleColumnTerms(context, bucket.extra_filter_terms, *stats, base_card,
			                                           is_sampled, ColumnMatcher {false, bucket.extra_binding});
			col_used_zonemap |= res.used_zonemap;
			if (res.has_predicate) {
				col_selectivities.push_back(res.selectivity);
			}
		} else {
			vector<double> parts;
			const auto tf_res = EvaluateSingleColumnTerms(context, bucket.table_filter_terms, *stats, base_card,
			                                              is_sampled, ColumnMatcher {true, ColumnBinding()});
			const auto ex_res = EvaluateSingleColumnTerms(context, bucket.extra_filter_terms, *stats, base_card,
			                                              is_sampled, ColumnMatcher {false, bucket.extra_binding});
			col_used_zonemap |= tf_res.used_zonemap || ex_res.used_zonemap;
			if (tf_res.has_predicate) {
				parts.push_back(tf_res.selectivity);
			}
			if (ex_res.has_predicate) {
				parts.push_back(ex_res.selectivity);
			}
			if (!parts.empty()) {
				col_selectivities.push_back(CombineExponentialBackoff(parts));
			}
		}
		result.used_zonemap |= col_used_zonemap;
	}

	if (!result.used_zonemap) {
		return result;
	}
	const double combined_sel = CombineExponentialBackoff(col_selectivities);
	result.estimated_cardinality = ScaleCardinality(base_card, combined_sel);
	result.row_retention =
	    base_card == 0
	        ? 0.0
	        : MinValue(1.0, static_cast<double>(result.estimated_cardinality) / static_cast<double>(base_card));
	return result;
}

void RefineLogicalPlanCardinalities(ClientContext &context, LogicalOperator &root) {
	RefineRecursive(context, root);
}

} // namespace duckskein
} // namespace duckdb
