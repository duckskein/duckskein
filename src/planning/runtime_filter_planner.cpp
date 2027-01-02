#include "duckskein/planning/runtime_filter_planner.hpp"

#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <map>
#include <tuple>

namespace duckdb {
namespace duckskein {

namespace {

// An output column of a scan. `primary` is true on the direct provenance of the probed key and false on equijoin
// partner branches, which reduce work on the partner side without guaranteeing that every output row is filtered.
// `allow_late` becomes false once traversal steps below a grouping or window operator.
struct ScanColumn {
	reference<PhysicalTableScan> scan;
	idx_t column;
	bool primary = true;
	bool allow_late = true;
};

// JoinKeyFilter::CreateConditions handles exact type matches and integer columns narrower than the filter key type.
bool IsCompatibleFilterType(const LogicalType &target_type, const LogicalType &filter_key_type) {
	return target_type.EqualsIncludingCollation(filter_key_type) || IsNarrowerInteger(target_type, filter_key_type);
}

// Whether dropping rows absent from the downstream build keys on the equijoin partner side preserves semantics. Only
// monotonic join types qualify: non-monotonic/antitonic joins (LEFT, RIGHT, ANTI, RIGHT_ANTI, MARK, SINGLE, OUTER)
// would fabricate NULL-extended or phantom rows if the preserved side stays unfiltered.
bool CanPropagateToOtherSide(JoinType join_type, JoinSide source_side) {
	switch (join_type) {
	case JoinType::INNER:
		return true;
	case JoinType::SEMI:
		return source_side == JoinSide::LEFT;
	case JoinType::RIGHT_SEMI:
		return source_side == JoinSide::RIGHT;
	default:
		return false;
	}
}

// Whether every window expression in `window` partitions by the plain input column `column`.
bool WindowPartitionsInclude(const PhysicalWindow &window, idx_t column) {
	if (window.select_list.empty()) {
		return false;
	}
	return std::all_of(
	    window.select_list.begin(), window.select_list.end(), [column](const unique_ptr<Expression> &expr) {
		    const auto &partitions = expr->Cast<BoundWindowExpression>().Partitions();
		    return std::any_of(partitions.begin(), partitions.end(), [column](const unique_ptr<Expression> &partition) {
			    return partition->GetExpressionClass() == ExpressionClass::BOUND_REF &&
			           partition->Cast<BoundReferenceExpression>().Index() == column;
		    });
	    });
}

void AddTarget(RuntimeFilter &filter, RuntimeFilter::Target target) {
	for (auto &existing : filter.targets) {
		if (existing.stage == target.stage && existing.scan == target.scan && existing.column == target.column) {
			existing.allow_late = existing.allow_late && target.allow_late;
			return;
		}
	}
	filter.targets.push_back(target);
}

// Returns the position in the column ids of a scan that a filter on one of its output columns must refer to. Invalid if
// the scan cannot filter by this column.
optional_idx GetFilterColumn(const PhysicalTableScan &scan, idx_t column) {
	if (!dynamic_cast<const MultiFileBindData *>(scan.bind_data.get()) || !scan.function.filter_pushdown) {
		return optional_idx();
	}
	const auto position = scan.projection_ids.empty() ? column : scan.projection_ids[column];
	const auto &source = scan.column_ids[position];
	if (!source.HasPrimaryIndex() || source.IsVirtualColumn() || source.HasChildren() || source.IsPushdownExtract() ||
	    scan.returned_types[source.GetPrimaryIndex()] != scan.types[column]) {
		return optional_idx();
	}
	if (scan.function.supports_pushdown_type &&
	    !scan.function.supports_pushdown_type(*scan.bind_data, source.GetPrimaryIndex())) {
		return optional_idx();
	}
	return position;
}

bool CanBeKey(const LogicalType &type, const string &default_collation) {
	if (type.IsNested() || type.id() == LogicalTypeId::INTERVAL || type.id() == LogicalTypeId::TIME_TZ ||
	    type.id() == LogicalTypeId::BIT || type.id() == LogicalTypeId::ENUM || type.id() == LogicalTypeId::TYPE ||
	    type.id() == LogicalTypeId::SQLNULL) {
		return false;
	}
	if (type.id() == LogicalTypeId::VARCHAR) {
		auto collation = StringUtil::Lower(StringType::GetCollation(type));
		if (collation.empty()) {
			collation = StringUtil::Lower(default_collation);
		}
		if (!collation.empty() && collation != "binary" && collation != "c" && collation != "posix") {
			return false;
		}
	}
	return true;
}

class RuntimeFilterPlanner {
public:
	RuntimeFilterPlanner(const DistributedPlan &plan_p, const vector<reference<PhysicalOperator>> &stage_roots_p,
	                     bool allow_eager_only_p, string default_collation_p)
	    : plan(plan_p), stage_roots(stage_roots_p), allow_eager_only(allow_eager_only_p),
	      default_collation(std::move(default_collation_p)) {
	}

	// Plans the filters of the joins in a stage, or in the part of the plan that is no stage.
	void PlanFiltersOf(optional_idx stage, PhysicalOperator &root) {
		vector<reference<PhysicalHashJoin>> joins;
		CollectHashJoins(root, joins);
		for (idx_t join_idx = 0; join_idx < joins.size(); join_idx++) {
			auto &join = joins[join_idx].get();
			// The rows of the probe side that match nothing must not be in the result, and the join itself must not
			// evaluate volatile expressions on every probe row before matching.
			if ((!CanReplicate(join.join_type, JoinSide::LEFT) && join.join_type != JoinType::SEMI) ||
			    IsVolatile(join)) {
				continue;
			}
			for (idx_t condition_idx = 0; condition_idx < join.conditions.size(); condition_idx++) {
				const auto &condition = join.conditions[condition_idx];
				if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
				    !CanBeKey(condition.GetRHS().GetReturnType(), default_collation)) {
					continue;
				}
				const auto probe_key = GetSourceColumn(condition.GetLHS());
				if (!probe_key.IsValid()) {
					continue;
				}
				const auto &filter_key_type = condition.GetRHS().GetReturnType();
				RuntimeFilter filter;
				filter.id = NumericCast<uint32_t>(filters.size());
				filter.stage = stage;
				filter.join = join_idx;
				filter.condition = condition_idx;
				filter.estimated_keys = join.children[1].get().estimated_cardinality;
				build_is_filtered = ReducesRows(join.children[1].get());
				VisitedMap visited;
				AddTargets(join.children[0].get(), probe_key.GetIndex(), filter_key_type, filter, visited);
				if (!allow_eager_only) {
					// Prune eager-only targets after full DAG traversal so shared targets reached via both
					// allow_late = true and allow_late = false paths reflect their intersected allow_late value.
					filter.targets.erase(
					    std::remove_if(filter.targets.begin(), filter.targets.end(),
					                   [](const RuntimeFilter::Target &target) { return !target.allow_late; }),
					    filter.targets.end());
				}
				if (!filter.targets.empty()) {
					filters.push_back(std::move(filter));
				}
			}
		}
	}

	vector<RuntimeFilter> filters;

private:
	using VisitedMap = std::map<std::tuple<uint32_t, idx_t, bool>, bool>;

	// Whether `op` or any operator in its input subtree (across ExchangeSources) evaluates a volatile expression.
	// Memoized per stage to avoid exponential walks on diamond DAGs.
	bool SubtreeHasVolatile(const PhysicalOperator &op) const {
		if (IsVolatile(op)) {
			return true;
		}
		if (op.type == PhysicalOperatorType::TABLE_SCAN) {
			if (const auto exchange = TryGetExchangeSource(op.Cast<PhysicalTableScan>())) {
				const auto stage = exchange->exchange;
				const auto cached = stage_volatile.find(stage);
				if (cached != stage_volatile.end()) {
					return cached->second;
				}
				const bool has_volatile = SubtreeHasVolatile(stage_roots[stage].get());
				stage_volatile.emplace(stage, has_volatile);
				return has_volatile;
			}
		}
		for (const auto &child : op.GetChildren()) {
			if (SubtreeHasVolatile(child.get())) {
				return true;
			}
		}
		return false;
	}

	// Finds the scan columns whose values are in `column` of `op` (plus compatible equijoin partner columns). Dropping
	// rows of any returned scan by a value absent from the build keys preserves all matching rows of `op` without
	// skipping volatile expressions. Returns false if the primary output path may still produce values not covered by
	// the returned primary scans.
	bool FindSources(PhysicalOperator &op, idx_t column, const LogicalType &filter_key_type, bool primary,
	                 bool allow_late, vector<ScanColumn> &sources) const {
		if (!IsCompatibleFilterType(op.types[column], filter_key_type) || IsVolatile(op)) {
			return false;
		}
		optional_idx child_column;
		bool child_allow_late = allow_late;
		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN:
			sources.push_back({op.Cast<PhysicalTableScan>(), column, primary, allow_late});
			return true;
		case PhysicalOperatorType::UNION: {
			bool found_all = true;
			for (auto &child : op.children) {
				found_all =
				    FindSources(child.get(), column, filter_key_type, primary, allow_late, sources) && found_all;
			}
			return found_all;
		}
		case PhysicalOperatorType::HASH_JOIN: {
			const auto &join = op.Cast<PhysicalHashJoin>();
			const auto source = GetJoinColumn(join, column);
			const auto other_side = source.side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
			// Never push runtime filters below a SINGLE join: dropping a probe row before NextSingleJoin would suppress
			// "More than one row returned by a subquery used as an expression".
			if (!source.column.IsValid() || join.join_type == JoinType::SINGLE ||
			    !CanReplicate(join.join_type, other_side)) {
				return false;
			}
			// Filtering a hash join's build side (children[1]) can empty it and skip the probe pipeline (children[0])
			// via PhysicalHashJoin::EmptyResultIfRHSIsEmpty, suppressing volatile side effects in children[0].
			const auto can_filter_side = [&](JoinSide side) {
				return side != JoinSide::RIGHT || !SubtreeHasVolatile(join.children[0].get());
			};
			const bool found_primary =
			    can_filter_side(source.side) &&
			    FindSources(op.children[source.side == JoinSide::LEFT ? 0 : 1].get(), source.column.GetIndex(),
			                filter_key_type, primary, allow_late, sources);
			if (CanPropagateToOtherSide(join.join_type, source.side) && can_filter_side(other_side)) {
				auto &other_child = op.children[other_side == JoinSide::LEFT ? 0 : 1].get();
				vector<idx_t> seen_partners;
				for (const auto &condition : join.conditions) {
					if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL) {
						continue;
					}
					const auto &own_expr = source.side == JoinSide::LEFT ? condition.GetLHS() : condition.GetRHS();
					const auto &other_expr = source.side == JoinSide::LEFT ? condition.GetRHS() : condition.GetLHS();
					const auto own_col = GetSourceColumn(own_expr);
					const auto partner_col = GetSourceColumn(other_expr);
					if (!own_col.IsValid() || own_col.GetIndex() != source.column.GetIndex() ||
					    !partner_col.IsValid()) {
						continue;
					}
					const auto partner_idx = partner_col.GetIndex();
					if (std::find(seen_partners.begin(), seen_partners.end(), partner_idx) != seen_partners.end()) {
						continue;
					}
					seen_partners.push_back(partner_idx);
					FindSources(other_child, partner_idx, filter_key_type, /*primary=*/false, allow_late, sources);
				}
			}
			return found_primary;
		}
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::SECURE_VIEW:
			child_column = column;
			break;
		case PhysicalOperatorType::PROJECTION:
			child_column = GetSourceColumn(*op.Cast<PhysicalProjection>().select_list[column]);
			break;
		case PhysicalOperatorType::HASH_GROUP_BY: {
			const auto &aggregate = op.Cast<PhysicalHashAggregate>();
			const auto &groups = aggregate.grouped_aggregate_data.groups;
			if (aggregate.grouping_sets.size() == 1 && aggregate.grouping_sets[0].size() == groups.size() &&
			    column < groups.size()) {
				child_column = GetSourceColumn(*groups[column]);
				child_allow_late = false;
			}
			break;
		}
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
			const auto &groups = op.Cast<PhysicalPerfectHashAggregate>().groups;
			if (column < groups.size()) {
				child_column = GetSourceColumn(*groups[column]);
				child_allow_late = false;
			}
			break;
		}
		case PhysicalOperatorType::ORDER_BY: {
			const auto &order = op.Cast<PhysicalOrder>();
			if (order.projections.empty()) {
				child_column = column;
			} else if (column < order.projections.size()) {
				child_column = order.projections[column];
			}
			break;
		}
		case PhysicalOperatorType::WINDOW: {
			const auto &window = op.Cast<PhysicalWindow>();
			if (column < op.children[0].get().types.size() && WindowPartitionsInclude(window, column)) {
				child_column = column;
				child_allow_late = false;
			}
			break;
		}
		default:
			break;
		}
		return child_column.IsValid() && FindSources(op.children[0].get(), child_column.GetIndex(), filter_key_type,
		                                             primary, child_allow_late, sources);
	}

	// Whether something below `op` drops rows, so that the build side is likely to lack keys of the probe side. That
	// can be another runtime filter, too. Memoized per stage to avoid exponential walks on diamond CTE DAGs.
	bool ReducesRows(PhysicalOperator &op) const {
		unordered_map<uint32_t, bool> memo;
		return ReducesRows(op, memo);
	}

	bool ReducesRows(PhysicalOperator &op, unordered_map<uint32_t, bool> &memo) const {
		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN: {
			const auto &scan = op.Cast<PhysicalTableScan>();
			if (const auto exchange = TryGetExchangeSource(scan)) {
				const auto stage = exchange->exchange;
				const auto cached = memo.find(stage);
				if (cached != memo.end()) {
					return cached->second;
				}
				const bool reduces = ReducesRows(stage_roots[stage].get(), memo) ||
				                     std::any_of(filters.begin(), filters.end(),
				                                 [stage](const RuntimeFilter &filter) { return filter.IsFor(stage); });
				memo.emplace(stage, reduces);
				return reduces;
			}
			return scan.table_filters &&
			       (scan.table_filters->HasFilters() || scan.table_filters->HasMultiColumnFilters());
		}
		case PhysicalOperatorType::EMPTY_RESULT:
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::LIMIT:
		case PhysicalOperatorType::STREAMING_LIMIT:
		case PhysicalOperatorType::TOP_N:
			return true;
		case PhysicalOperatorType::HASH_JOIN:
		case PhysicalOperatorType::NESTED_LOOP_JOIN:
		case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
		case PhysicalOperatorType::IE_JOIN:
		case PhysicalOperatorType::ASOF_JOIN: {
			const auto join_type = static_cast<const PhysicalJoin &>(op).join_type;
			if (join_type == JoinType::SEMI || join_type == JoinType::ANTI || join_type == JoinType::RIGHT_SEMI ||
			    join_type == JoinType::RIGHT_ANTI) {
				return true;
			}
			break;
		}
		default:
			break;
		}
		for (auto &child : op.children) {
			if (ReducesRows(child.get(), memo)) {
				return true;
			}
		}
		return false;
	}

	bool IsWorthwhile(const RuntimeFilter &filter, const PhysicalOperator &probe) const {
		// Above JoinKeyFilter's Bloom capacity, the Bloom filter is dropped at runtime and only min/max remains.
		if (filter.estimated_keys > DistributedCostModel::MAX_RUNTIME_FILTER_BLOOM_KEYS) {
			return false;
		}
		// An unfiltered build side with many keys is likely to have all keys of the probe side.
		// Compare without idx_t multiplication overflow on large estimated_keys.
		const idx_t ratio = build_is_filtered ? 1 : DistributedCostModel::UNFILTERED_RF_MIN_RATIO;
		const idx_t quotient = probe.estimated_cardinality / ratio;
		const idx_t remainder = probe.estimated_cardinality % ratio;
		return filter.estimated_keys < quotient || (filter.estimated_keys == quotient && remainder > 0);
	}

	// Follows a column of `op` through the exchanges to the stages that its values come from. Within the stage of `op`,
	// DuckDB filters the scans itself.
	void AddTargets(PhysicalOperator &op, idx_t column, const LogicalType &filter_key_type, RuntimeFilter &filter,
	                VisitedMap &visited) const {
		vector<ScanColumn> sources;
		FindSources(op, column, filter_key_type, /*primary=*/true, /*allow_late=*/true, sources);
		for (const auto &source : sources) {
			if (const auto exchange = TryGetExchangeSource(source.scan)) {
				AddTargetsInStage(exchange->exchange, source.column, filter_key_type, source.allow_late, filter,
				                  visited);
			}
		}
	}

	bool AddTargetsInStage(uint32_t stage, idx_t column, const LogicalType &filter_key_type, bool allow_late,
	                       RuntimeFilter &filter, VisitedMap &visited) const {
		// Never push one consumer branch's join filter into a shared MATERIALIZED stage (DSK-FILTER-007).
		if (plan.exchanges[stage].kind == ExchangeKind::MATERIALIZED) {
			return false;
		}
		const auto key = std::make_tuple(stage, column, allow_late);
		const auto cached = visited.find(key);
		if (cached != visited.end()) {
			return cached->second;
		}
		// Memoize before recursing to avoid repeated walks on diamond DAGs.
		visited.emplace(key, false);

		auto &root = stage_roots[stage].get();
		vector<ScanColumn> sources;
		bool primary_complete = FindSources(root, column, filter_key_type, /*primary=*/true, allow_late, sources);
		const bool is_coordinator = plan.IsRunByCoordinator(stage);
		vector<reference<PhysicalTableScan>> scans;
		bool collected_scans = false;
		for (const auto &source : sources) {
			const auto &scan = source.scan.get();
			if (const auto exchange = TryGetExchangeSource(scan)) {
				const bool pushed = AddTargetsInStage(exchange->exchange, source.column, filter_key_type,
				                                      source.allow_late, filter, visited);
				if (source.primary && !pushed) {
					primary_complete = false;
				}
				continue;
			}
			const auto filter_column = is_coordinator ? optional_idx() : GetFilterColumn(scan, source.column);
			if (!filter_column.IsValid()) {
				if (source.primary) {
					primary_complete = false;
				}
				continue;
			}
			if (IsWorthwhile(filter, scan)) {
				if (!collected_scans) {
					CollectTableScans(root, scans);
					collected_scans = true;
				}
				idx_t scan_idx = 0;
				while (!RefersToSameObject(scans[scan_idx].get(), scan)) {
					scan_idx++;
				}
				AddTarget(filter, {stage, scan_idx, filter_column.GetIndex(), source.allow_late});
			}
		}
		if (is_coordinator) {
			visited[key] = primary_complete;
			return primary_complete;
		}
		if (!primary_complete && IsWorthwhile(filter, root)) {
			AddTarget(filter, {stage, optional_idx(), column, allow_late});
		}
		visited[key] = true;
		return true;
	}

	const DistributedPlan &plan;
	const vector<reference<PhysicalOperator>> &stage_roots;
	const bool allow_eager_only = true;
	const string default_collation;
	mutable unordered_map<uint32_t, bool> stage_volatile;
	bool build_is_filtered = false;
};

} // namespace

vector<RuntimeFilter> PlanRuntimeFilters(const DistributedPlan &plan,
                                         const vector<reference<PhysicalOperator>> &stage_roots,
                                         PhysicalOperator &coordinator_root, bool allow_eager_only,
                                         const string &default_collation) {
	RuntimeFilterPlanner planner(plan, stage_roots, allow_eager_only, default_collation);
	// Every join comes before those on its build side. It may filter their rows.
	planner.PlanFiltersOf(optional_idx(), coordinator_root);
	for (idx_t stage = stage_roots.size(); stage > 0; stage--) {
		planner.PlanFiltersOf(stage - 1, stage_roots[stage - 1].get());
	}
	return std::move(planner.filters);
}

} // namespace duckskein
} // namespace duckdb
