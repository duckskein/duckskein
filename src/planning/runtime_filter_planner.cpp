#include "duckskein/planning/runtime_filter_planner.hpp"

#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/planning/plan_operators.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// An output column of a scan
struct ScanColumn {
	reference<PhysicalTableScan> scan;
	idx_t column;
};

// Finds the scan columns whose values are in `column` of `op`. Dropping the rows of a scan by such a value does nothing
// but drop the rows of `op` with this value. Returns false if `column` may also have other values.
bool FindSources(PhysicalOperator &op, idx_t column, vector<ScanColumn> &sources) {
	optional_idx child_column;
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN:
		sources.push_back({op.Cast<PhysicalTableScan>(), column});
		return true;
	case PhysicalOperatorType::UNION: {
		bool found_all = true;
		for (auto &child : op.children) {
			found_all = FindSources(child.get(), column, sources) && found_all;
		}
		return found_all;
	}
	case PhysicalOperatorType::HASH_JOIN: {
		const auto &join = op.Cast<PhysicalHashJoin>();
		const auto source = GetJoinColumn(join, column);
		const auto other_side = source.side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
		if (!source.column.IsValid() || !CanReplicate(join.join_type, other_side)) {
			return false;
		}
		return FindSources(op.children[source.side == JoinSide::LEFT ? 0 : 1].get(), source.column.GetIndex(), sources);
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
		}
		break;
	}
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &groups = op.Cast<PhysicalPerfectHashAggregate>().groups;
		if (column < groups.size()) {
			child_column = GetSourceColumn(*groups[column]);
		}
		break;
	}
	default:
		break;
	}
	return child_column.IsValid() && FindSources(op.children[0].get(), child_column.GetIndex(), sources);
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

bool CanBeKey(const LogicalType &type) {
	return !type.IsNested() && type.id() != LogicalTypeId::INTERVAL;
}

class RuntimeFilterPlanner {
public:
	RuntimeFilterPlanner(const DistributedPlan &plan_p, const vector<reference<PhysicalOperator>> &stage_roots_p)
	    : plan(plan_p), stage_roots(stage_roots_p) {
	}

	// Plans the filters of the joins in a stage, or in the part of the plan that is no stage.
	void PlanFiltersOf(optional_idx stage, PhysicalOperator &root) {
		vector<reference<PhysicalHashJoin>> joins;
		CollectHashJoins(root, joins);
		for (idx_t join_idx = 0; join_idx < joins.size(); join_idx++) {
			auto &join = joins[join_idx].get();
			// The rows of the probe side that match nothing must not be in the result.
			if (!CanReplicate(join.join_type, JoinSide::LEFT) && join.join_type != JoinType::SEMI) {
				continue;
			}
			for (idx_t condition_idx = 0; condition_idx < join.conditions.size(); condition_idx++) {
				const auto &condition = join.conditions[condition_idx];
				if (condition.GetComparisonType() != ExpressionType::COMPARE_EQUAL ||
				    !CanBeKey(condition.GetRHS().GetReturnType())) {
					continue;
				}
				const auto probe_key = GetSourceColumn(condition.GetLHS());
				if (!probe_key.IsValid()) {
					continue;
				}
				RuntimeFilter filter;
				filter.id = NumericCast<uint32_t>(filters.size());
				filter.stage = stage;
				filter.join = join_idx;
				filter.condition = condition_idx;
				filter.estimated_keys = join.children[1].get().estimated_cardinality;
				build_is_filtered = ReducesRows(join.children[1].get());
				AddTargets(join.children[0].get(), probe_key.GetIndex(), filter);
				if (!filter.targets.empty()) {
					filters.push_back(std::move(filter));
				}
			}
		}
	}

	vector<RuntimeFilter> filters;

private:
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
			return scan.table_filters && scan.table_filters->HasFilters();
		}
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::LIMIT:
		case PhysicalOperatorType::STREAMING_LIMIT:
		case PhysicalOperatorType::TOP_N:
			return true;
		default:
			for (auto &child : op.children) {
				if (ReducesRows(child.get(), memo)) {
					return true;
				}
			}
			return false;
		}
	}

	bool IsWorthwhile(const RuntimeFilter &filter, const PhysicalOperator &probe) const {
		// An unfiltered build side with many keys is likely to have all keys of the probe side.
		constexpr idx_t MIN_RATIO = 10;
		return filter.estimated_keys * (build_is_filtered ? 1 : MIN_RATIO) < probe.estimated_cardinality;
	}

	// Follows a column of `op` through the exchanges to the stages that its values come from. Within the stage of `op`,
	// DuckDB filters the scans itself. Returns whether every row is dropped that the filter can drop.
	bool AddTargets(PhysicalOperator &op, idx_t column, RuntimeFilter &filter) const {
		vector<ScanColumn> sources;
		bool complete = FindSources(op, column, sources);
		for (const auto &source : sources) {
			const auto exchange = TryGetExchangeSource(source.scan);
			complete = exchange && AddTargetsInStage(exchange->exchange, source.column, filter) && complete;
		}
		return complete;
	}

	bool AddTargetsInStage(uint32_t stage, idx_t column, RuntimeFilter &filter) const {
		// Never push one consumer branch's join filter into a shared MATERIALIZED stage (DSK-FILTER-007).
		if (plan.exchanges[stage].kind == ExchangeKind::MATERIALIZED) {
			return false;
		}
		auto &root = stage_roots[stage].get();
		bool complete = AddTargets(root, column, filter);
		if (complete || plan.IsRunByCoordinator(stage)) {
			return complete;
		}
		vector<ScanColumn> sources;
		complete = FindSources(root, column, sources);
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(root, scans);
		for (const auto &source : sources) {
			const auto &scan = source.scan.get();
			if (TryGetExchangeSource(scan)) {
				complete = false;
				continue;
			}
			const auto filter_column = GetFilterColumn(scan, source.column);
			if (!filter_column.IsValid()) {
				complete = false;
				continue;
			}
			if (IsWorthwhile(filter, scan)) {
				idx_t scan_idx = 0;
				while (!RefersToSameObject(scans[scan_idx].get(), scan)) {
					scan_idx++;
				}
				filter.targets.push_back({stage, scan_idx, filter_column.GetIndex()});
			}
		}
		if (!complete && IsWorthwhile(filter, root)) {
			filter.targets.push_back({stage, optional_idx(), column});
		}
		return true;
	}

	const DistributedPlan &plan;
	const vector<reference<PhysicalOperator>> &stage_roots;
	bool build_is_filtered = false;
};

} // namespace

vector<RuntimeFilter> PlanRuntimeFilters(const DistributedPlan &plan,
                                         const vector<reference<PhysicalOperator>> &stage_roots,
                                         PhysicalOperator &coordinator_root) {
	RuntimeFilterPlanner planner(plan, stage_roots);
	// Every join comes before those on its build side. It may filter their rows.
	planner.PlanFiltersOf(optional_idx(), coordinator_root);
	for (idx_t stage = stage_roots.size(); stage > 0; stage--) {
		planner.PlanFiltersOf(stage - 1, stage_roots[stage - 1].get());
	}
	return std::move(planner.filters);
}

} // namespace duckskein
} // namespace duckdb
