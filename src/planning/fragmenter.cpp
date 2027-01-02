#include "duckskein/planning/fragmenter.hpp"

#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "duckdb/execution/operator/aggregate/physical_partitioned_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/execution/operator/join/physical_delim_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/execution/adaptive_partial_aggregate.hpp"
#include "duckskein/execution/coordinator_stage.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/planning/scan_files.hpp"
#include "duckskein/planning/two_stage_aggregate.hpp"

#include <algorithm>
#include <limits>
#include <typeinfo>

namespace duckdb {
namespace duckskein {

namespace {

constexpr double IMPOSSIBLE = std::numeric_limits<double>::infinity();

// Whether rows that agree in all `columns` are on the same Worker.
bool IsPartitionedBy(const Fragment &fragment, const vector<idx_t> &columns) {
	return IsColumnSubset(fragment.hash_columns, columns);
}

// Whether every pipeline source beneath `root` can supply `partition_info` (e.g. Hive file partition columns).
bool AllSourcesSupportPartitioning(const PhysicalOperator &root, const OperatorPartitionInfo &partition_info) {
	for (const auto &source : root.GetSources()) {
		if (!source.get().SupportsPartitioning(partition_info)) {
			return false;
		}
	}
	return true;
}

vector<idx_t> Range(idx_t count) {
	vector<idx_t> result;
	for (idx_t i = 0; i < count; i++) {
		result.push_back(i);
	}
	return result;
}

bool SubtreeScansCTE(const PhysicalOperator &op, TableIndex cte_index) {
	if (op.type == PhysicalOperatorType::CTE_SCAN && op.Cast<PhysicalColumnDataScan>().cte_index == cte_index) {
		return true;
	}
	if ((op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) &&
	    SubtreeScansCTE(op.Cast<PhysicalDelimJoin>().join, cte_index)) {
		return true;
	}
	for (const auto &child : op.children) {
		if (SubtreeScansCTE(child.get(), cte_index)) {
			return true;
		}
	}
	return false;
}

// Returns true if any subtree that PlaceOnOne does not traverse (RECURSIVE_CTE / RECURSIVE_KEY_CTE recursive member
// `children[1]`, or `PhysicalDelimJoin::join`) scans `cte_index`. Such an outer CTE must stay on the Coordinator so
// the unvisited scan still sees its materialized table.
bool HasUnvisitedCTEScan(const PhysicalOperator &op, TableIndex cte_index) {
	if ((op.type == PhysicalOperatorType::RECURSIVE_CTE || op.type == PhysicalOperatorType::RECURSIVE_KEY_CTE) &&
	    op.children.size() > 1 && SubtreeScansCTE(op.children[1].get(), cte_index)) {
		return true;
	}
	if ((op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) &&
	    SubtreeScansCTE(op.Cast<PhysicalDelimJoin>().join, cte_index)) {
		return true;
	}
	for (const auto &child : op.children) {
		if (HasUnvisitedCTEScan(child.get(), cte_index)) {
			return true;
		}
	}
	return false;
}

// What rows can be partitioned by on both sides so that all matches meet
struct JoinKeys {
	vector<idx_t> left;
	vector<idx_t> right;
	// Per key pair in `left`/`right`: whether NULL on one side matches NULL on the other (IS NOT DISTINCT FROM).
	vector<bool> null_matches_per_key;
	// Only if there are no such columns
	vector<unique_ptr<Expression>> left_expressions;
	vector<unique_ptr<Expression>> right_expressions;
	// Whether NULL on one side can match NULL on the other across all keys
	bool null_matches = false;

	bool Exist() const {
		return !left.empty() || !left_expressions.empty();
	}
};

// Returns `expression` for the hash of a row. If it fails, a join might not even need the value, for example because
// the other side is empty. So such a row is sent with NULL as its key, and the operator that needs the value reports
// the error.
unique_ptr<Expression> MakeHashKey(const Expression &expression) {
	if (!expression.CanThrow()) {
		return expression.Copy();
	}
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, expression.GetReturnType());
	result->GetChildrenMutable().push_back(expression.Copy());
	return std::move(result);
}

JoinKeys GetJoinKeys(const PhysicalOperator &op) {
	JoinKeys keys;
	if (op.type != PhysicalOperatorType::HASH_JOIN && op.type != PhysicalOperatorType::ASOF_JOIN) {
		return keys;
	}
	// One NULL on the right side of a MARK join changes the result for all rows on the left side.
	if (GetPhysicalJoinType(op) == JoinType::MARK) {
		return keys;
	}
	const auto &conditions = static_cast<const PhysicalComparisonJoin &>(op).conditions;
	const auto is_equality = [](const JoinCondition &condition) {
		return condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
		       condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	};
	for (const auto &condition : conditions) {
		if (!is_equality(condition)) {
			continue;
		}
		const auto left = GetSourceColumn(condition.GetLHS());
		const auto right = GetSourceColumn(condition.GetRHS());
		if (left.IsValid() && right.IsValid() &&
		    HashAlike(op.children[0].get().types[left.GetIndex()], op.children[1].get().types[right.GetIndex()])) {
			const bool is_not_distinct = condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
			keys.left.push_back(left.GetIndex());
			keys.right.push_back(right.GetIndex());
			keys.null_matches_per_key.push_back(is_not_distinct);
			keys.null_matches |= is_not_distinct;
		}
	}
	if (!keys.left.empty()) {
		return keys;
	}
	for (const auto &condition : conditions) {
		if (is_equality(condition) && !condition.GetLHS().IsVolatile() && !condition.GetRHS().IsVolatile()) {
			keys.left_expressions.push_back(MakeHashKey(condition.GetLHS()));
			keys.right_expressions.push_back(MakeHashKey(condition.GetRHS()));
			keys.null_matches |= condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		}
	}
	return keys;
}

// Returns whether every deferred scan in `fragment` exposes `column` as a Hive partition column.
bool HasDeferredColumn(const Fragment &fragment, idx_t column) {
	return !fragment.deferred_scans.empty() &&
	       std::all_of(fragment.deferred_scans.begin(), fragment.deferred_scans.end(),
	                   [column](const DeferredPartitionScan &ds) {
		                   return std::any_of(ds.columns.begin(), ds.columns.end(),
		                                      [column](const pair<idx_t, HivePartitionColumn> &entry) {
			                                      return entry.first == column;
		                                      });
	                   });
}

// Selects an ordered subset of join key indices from `keys` that aligns with downstream `preferred` output columns
// on a surviving side of `join`. Rejects strict subsets composed exclusively of low-cardinality columns.
template <class LOW_CARD_FN>
vector<idx_t> ChooseJoinKeyIndices(const PhysicalOperator &join, const JoinKeys &keys, const vector<idx_t> &preferred,
                                   const LOW_CARD_FN &is_low_cardinality) {
	const auto type = GetPhysicalJoinType(join);
	const bool left_survives = CanReplicate(type, JoinSide::RIGHT);
	const bool right_survives = CanReplicate(type, JoinSide::LEFT);
	if (join.type != PhysicalOperatorType::HASH_JOIN || preferred.empty() || keys.left.empty() ||
	    (!left_survives && !right_survives)) {
		return {};
	}
	const auto &hash_join = join.Cast<PhysicalHashJoin>();
	const auto choose_for_side = [&](JoinSide side) {
		vector<idx_t> chosen;
		const auto &side_keys = side == JoinSide::LEFT ? keys.left : keys.right;
		const auto &side_op = join.children[side == JoinSide::LEFT ? 0 : 1].get();
		for (const auto out_col : preferred) {
			D_ASSERT(out_col < join.types.size());
			const auto source = GetJoinColumn(hash_join, out_col);
			if (source.side != side || !source.column.IsValid()) {
				continue;
			}
			const idx_t col = source.column.GetIndex();
			for (idx_t idx = 0; idx < side_keys.size(); idx++) {
				if (side_keys[idx] != col) {
					continue;
				}
				const bool already = std::any_of(chosen.begin(), chosen.end(), [&](idx_t existing) {
					return existing == idx || keys.left[existing] == keys.left[idx] ||
					       keys.right[existing] == keys.right[idx];
				});
				if (!already) {
					chosen.push_back(idx);
				}
				break;
			}
		}
		if (chosen.size() < keys.left.size() && !chosen.empty()) {
			vector<idx_t> chosen_cols;
			chosen_cols.reserve(chosen.size());
			for (const auto idx : chosen) {
				chosen_cols.push_back(side_keys[idx]);
			}
			if (is_low_cardinality(side_op, chosen_cols)) {
				chosen.clear();
			}
		}
		return chosen;
	};
	auto left_chosen = left_survives ? choose_for_side(JoinSide::LEFT) : vector<idx_t>();
	auto right_chosen = right_survives ? choose_for_side(JoinSide::RIGHT) : vector<idx_t>();
	return right_chosen.size() > left_chosen.size() ? right_chosen : left_chosen;
}

// Tries `try_fn` with preferred subsets first (preserving order), then the full `indices`, then each single key.
template <class FN>
bool TryKeyCombinations(const vector<idx_t> &indices, const vector<idx_t> &preferred_indices, const FN &try_fn) {
	if (indices.empty()) {
		return false;
	}
	if (!preferred_indices.empty()) {
		vector<idx_t> aligned;
		for (const auto pref : preferred_indices) {
			if (std::find(indices.begin(), indices.end(), pref) != indices.end() &&
			    std::find(aligned.begin(), aligned.end(), pref) == aligned.end()) {
				aligned.push_back(pref);
			}
		}
		if (!aligned.empty() && try_fn(aligned)) {
			return true;
		}
		if (aligned.size() > 1 &&
		    std::any_of(aligned.begin(), aligned.end(), [&](idx_t idx) { return try_fn(vector<idx_t> {idx}); })) {
			return true;
		}
	}
	if (try_fn(indices)) {
		return true;
	}
	return indices.size() > 1 &&
	       std::any_of(indices.begin(), indices.end(), [&](idx_t idx) { return try_fn(vector<idx_t> {idx}); });
}

// Remaps fragment output column indices of deferred scans according to (from -> to) pairs. Returns empty if any scan
// loses all partition columns.
vector<DeferredPartitionScan> RemapDeferredScans(const vector<DeferredPartitionScan> &scans,
                                                 const vector<pair<idx_t, idx_t>> &mapping) {
	vector<DeferredPartitionScan> result;
	result.reserve(scans.size());
	for (const auto &ds : scans) {
		DeferredPartitionScan remapped {ds.scan, ds.files, {}};
		for (const auto &entry : ds.columns) {
			for (const auto &map_entry : mapping) {
				if (map_entry.first == entry.first) {
					remapped.columns.emplace_back(map_entry.second, entry.second);
				}
			}
		}
		if (remapped.columns.empty()) {
			return {};
		}
		result.push_back(std::move(remapped));
	}
	return result;
}

// What the aggregate operators of DuckDB have in common
struct Aggregation {
	const vector<unique_ptr<Expression>> &groups;
	const vector<unique_ptr<Expression>> &aggregates;
	reference_map_t<const Expression, size_t> filter_columns;
	TupleDataValidityType group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
	// Empty if there is only one, with all groups
	vector<GroupingSet> grouping_sets;
	vector<unsafe_vector<ProjectionIndex>> grouping_functions;
};

Aggregation DescribeAggregation(const PhysicalOperator &op) {
	static const vector<unique_ptr<Expression>> NO_GROUPS;
	switch (op.type) {
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		return {NO_GROUPS, op.Cast<PhysicalUngroupedAggregate>().aggregates};
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &aggregate = op.Cast<PhysicalPerfectHashAggregate>();
		return {aggregate.groups, aggregate.aggregates, aggregate.filter_indexes};
	}
	default: {
		const auto &aggregate = op.Cast<PhysicalHashAggregate>();
		const auto &data = aggregate.grouped_aggregate_data;
		Aggregation result {data.groups, data.aggregates, aggregate.filter_indexes, aggregate.group_validity};
		const auto &sets = aggregate.grouping_sets;
		if (sets.size() != 1 || sets[0].size() != data.groups.size() || !data.grouping_functions.empty()) {
			result.grouping_sets = sets;
			for (const auto &function : data.grouping_functions) {
				result.grouping_functions.emplace_back(function.begin(), function.end());
			}
		}
		return result;
	}
	}
}

// Restores a boolean flag when leaving scope.
struct ScopedFlag {
	bool &flag;
	bool saved;
	ScopedFlag(bool &flag_p, bool value) : flag(flag_p), saved(flag_p) {
		flag = value;
	}
	~ScopedFlag() {
		flag = saved;
	}
};

OrderPreservationType FragmentOrder(const Fragment &fragment) {
	if (fragment.fixed_order) {
		return OrderPreservationType::FIXED_ORDER;
	}
	if (fragment.preserves_insertion_order) {
		return OrderPreservationType::INSERTION_ORDER;
	}
	return PhysicalPlanGenerator::OrderPreservationRecursive(fragment.root);
}

// Whether a single-participant operator's output has a fixed order that must survive preserve_insertion_order = false.
bool HasFixedOrder(const PhysicalOperator &op, const vector<Fragment> &children) {
	if (op.IsSource()) {
		if (op.SourceOrder() == OrderPreservationType::FIXED_ORDER) {
			return true;
		}
		// PhysicalLimit preserves its input's fixed order (its SourceOrder() defaults to INSERTION_ORDER because
		// locally ParallelSource() is false, which does not hold across an exchange).
		return op.type == PhysicalOperatorType::LIMIT && !children.empty() && children[0].fixed_order;
	}
	if (op.type == PhysicalOperatorType::STREAMING_LIMIT) {
		return !op.Cast<PhysicalStreamingLimit>().parallel && !children.empty() && children[0].fixed_order;
	}
	if (op.type == PhysicalOperatorType::CTE) {
		return children.size() == 2 && FragmentOrder(children[1]) == OrderPreservationType::FIXED_ORDER;
	}
	if (op.type == PhysicalOperatorType::UNION || children.size() == 2) {
		// Match DuckDB's OrderPreservationRecursive: the first non-INSERTION_ORDER child determines the order
		// (covering UNION and non-source joins).
		for (const auto &child : children) {
			const auto preservation = FragmentOrder(child);
			if (preservation == OrderPreservationType::FIXED_ORDER) {
				return true;
			}
			if (preservation == OrderPreservationType::NO_ORDER) {
				return false;
			}
		}
		return false;
	}
	return op.OperatorOrder() != OrderPreservationType::NO_ORDER && children.size() == 1 && children[0].fixed_order;
}

class InsertionOrderBarrierSinkState : public GlobalSinkState {
public:
	InsertionOrderBarrierSinkState(ClientContext &context, const vector<LogicalType> &types)
	    : rows(BufferManager::GetBufferManager(context), types) {
		rows.InitializeAppend(append_state);
	}

	ColumnDataCollection rows;
	ColumnDataAppendState append_state;
};

class InsertionOrderBarrierSourceState : public GlobalSourceState {
public:
	explicit InsertionOrderBarrierSourceState(const ColumnDataCollection &rows) {
		rows.InitializeScan(scan_state);
	}

	ColumnDataScanState scan_state;
};

// Coordinator-local sink/source barrier that restores INSERTION_ORDER on a Coordinator-only fragment whose root was
// rewritten to a NO_ORDER operator (such as PhysicalPartitionedAggregate -> PhysicalHashAggregate).
class InsertionOrderBarrier : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	InsertionOrderBarrier(PhysicalPlan &physical_plan, PhysicalOperator &child)
	    : PhysicalOperator(physical_plan, TYPE, child.types, child.estimated_cardinality) {
		children.push_back(child);
	}

	string GetName() const override {
		return "DUCKSKEIN_INSERTION_ORDER_BARRIER";
	}
	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return false;
	}
	bool IsSource() const override {
		return true;
	}
	bool ParallelSource() const override {
		return false;
	}
	OrderPreservationType SourceOrder() const override {
		return OrderPreservationType::INSERTION_ORDER;
	}
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<InsertionOrderBarrierSinkState>(context, types);
	}
	SinkResultType Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &state = input.global_state.Cast<InsertionOrderBarrierSinkState>();
		state.rows.Append(state.append_state, chunk);
		return SinkResultType::NEED_MORE_INPUT;
	}
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		return make_uniq<InsertionOrderBarrierSourceState>(sink_state->Cast<InsertionOrderBarrierSinkState>().rows);
	}
	SourceResultType GetDataInternal(ExecutionContext &, DataChunk &chunk, OperatorSourceInput &input) const override {
		auto &gstate = sink_state->Cast<InsertionOrderBarrierSinkState>();
		auto &source = input.global_state.Cast<InsertionOrderBarrierSourceState>();
		gstate.rows.Scan(source.scan_state, chunk);
		return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
	}
};

} // namespace

Fragmenter::Fragmenter(ClientContext &context_p, PhysicalPlan &physical_plan_p, DistributedPlan &plan_p,
                       ParquetWidthCache *width_cache_p)
    : context(context_p), physical_plan(physical_plan_p), plan(plan_p), worker_count(plan.workers.size()),
      cost_model(DistributedCostModel::FromContext(context_p, plan.workers.size())), shared_width_cache(width_cache_p) {
}

PhysicalOperator &Fragmenter::Cut(PhysicalOperator &root) {
	dp_plan = PhysicalDPPlanner::Analyze(context, root, cost_model, shared_width_cache);
	auto rest = Place(root, /*order_matters=*/true);
	Gather(rest, /*ordered=*/true);
	if (plan.stages.empty()) {
		refusal = rest.coordinator_only;
		if (refusal.empty()) {
			Exchange exchange;
			exchange.ordered = rest.fixed_order || ShouldPreserveOrder(rest);
			exchange.fixed_order = rest.fixed_order;
			rest = CutStage(rest, std::move(exchange));
		}
	}
	for (const auto input : rest.inputs) {
		AddConsumers(input, {plan.Coordinator()});
	}
	vector<uint8_t> visited_mask(plan.stages.size(), 0);
	MarkSecureStages(rest.root, /*in_secure_view=*/false, visited_mask);
	return rest.root;
}

void Fragmenter::MarkSecureStages(const PhysicalOperator &op, bool in_secure_view, vector<uint8_t> &visited_mask) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		if (const auto source = TryGetExchangeSource(op.Cast<PhysicalTableScan>())) {
			const auto id = source->exchange;
			plan.stages[id].in_secure_view |= in_secure_view;
			const uint8_t bit = in_secure_view ? 2 : 1;
			if (!(visited_mask[id] & bit)) {
				visited_mask[id] |= bit;
				MarkSecureStages(stage_roots[id], in_secure_view, visited_mask);
			}
		}
	}
	for (const auto &child : op.children) {
		MarkSecureStages(child.get(), in_secure_view || op.type == PhysicalOperatorType::SECURE_VIEW, visited_mask);
	}
}

void Fragmenter::SetPlan(const shared_ptr<const DistributedPlan> &shared_plan) {
	for (const auto &exchange : plan.exchanges) {
		if (!exchange.consumers.empty() && exchange.consumers[0] == plan.Coordinator()) {
			for (auto &source : sources[exchange.id]) {
				TryGetExchangeSource(source)->plan = shared_plan;
			}
		}
	}
	for (auto &copy : distributed_copies) {
		copy.get().SetPlan(shared_plan);
	}
}

PhysicalOperator &Fragmenter::AddCoordinatorStages(PhysicalOperator &root,
                                                   const shared_ptr<const DistributedPlan> &shared_plan) {
	const idx_t stage_count = plan.stages.size();
	// For each Worker stage `e`, the set of Coordinator stages directly required to produce `e` without crossing
	// another Coordinator stage. Stages are numbered in topological order (`input < stage.id`).
	vector<unordered_set<uint32_t>> direct_needs(stage_count);
	for (idx_t id = 0; id < stage_count; id++) {
		if (plan.IsRunByCoordinator(NumericCast<uint32_t>(id))) {
			continue;
		}
		for (const auto input : plan.stages[id].input_exchanges) {
			if (plan.IsRunByCoordinator(input)) {
				direct_needs[id].insert(input);
			} else {
				direct_needs[id].insert(direct_needs[input].begin(), direct_needs[input].end());
			}
		}
	}

	// Collect all ExchangeSource exchange IDs appearing in each Coordinator operator tree (Coordinator stage roots
	// [0..stage_count - 1] and the main Coordinator plan at index `main_tree`).
	const idx_t main_tree = stage_count;
	vector<vector<uint32_t>> tree_exchanges(stage_count + 1);
	const std::function<void(const PhysicalOperator &, vector<uint32_t> &)> collect_sources =
	    [&](const PhysicalOperator &op, vector<uint32_t> &out) {
		    if (op.type == PhysicalOperatorType::TABLE_SCAN) {
			    if (const auto source = TryGetExchangeSource(op.Cast<PhysicalTableScan>())) {
				    out.push_back(source->exchange);
			    }
		    }
		    for (const auto &child : op.children) {
			    collect_sources(child.get(), out);
		    }
	    };
	for (idx_t id = 0; id < stage_count; id++) {
		if (plan.IsRunByCoordinator(NumericCast<uint32_t>(id))) {
			collect_sources(stage_roots[id].get(), tree_exchanges[id]);
		}
	}
	collect_sources(root, tree_exchanges[main_tree]);

	// Determine the single owner tree for every Coordinator stage `s`. If `s` is needed inside multiple trees (e.g.
	// both inside a Coordinator stage root `c` and inside the main plan), promote `s` out of `c` into every exchange
	// that depends on `c` until `s` has a single owner tree.
	auto attached_needs = direct_needs;
	vector<unordered_set<uint32_t>> owned_by_tree(stage_count + 1);
	bool changed = true;
	while (changed) {
		changed = false;
		for (auto &owned : owned_by_tree) {
			owned.clear();
		}
		vector<vector<idx_t>> owners(stage_count);
		for (idx_t tree = 0; tree <= main_tree; tree++) {
			for (const auto ex_id : tree_exchanges[tree]) {
				for (const auto coord_stage : attached_needs[ex_id]) {
					if (owned_by_tree[tree].insert(coord_stage).second) {
						owners[coord_stage].push_back(tree);
					}
				}
			}
		}
		for (idx_t s = 0; s < stage_count; s++) {
			if (owners[s].size() <= 1) {
				continue;
			}
			for (const auto owner_tree : owners[s]) {
				if (owner_tree == main_tree) {
					continue;
				}
				const auto coord_owner = NumericCast<uint32_t>(owner_tree);
				for (const auto ex_id : tree_exchanges[owner_tree]) {
					attached_needs[ex_id].erase(NumericCast<uint32_t>(s));
				}
				for (idx_t ex_id = 0; ex_id < stage_count; ex_id++) {
					if (attached_needs[ex_id].count(coord_owner)) {
						attached_needs[ex_id].insert(NumericCast<uint32_t>(s));
					}
				}
				changed = true;
			}
		}
	}

	// Within each owner tree, attach each Coordinator stage `s` at the lowest common ancestor (LCA) of all
	// ExchangeSources needing `s`. CoordinatorStage::BuildPipelines enforces that `s` finishes before any consumer
	// pipeline below that LCA starts (including join build sides on multi-consumer MATERIALIZED CTEs).
	const auto attach_in_tree = [&](idx_t tree_id, reference<PhysicalOperator> &tree_root) {
		const auto &owned = owned_by_tree[tree_id];
		if (owned.empty()) {
			return;
		}
		unordered_map<uint32_t, idx_t> total_occurrences;
		for (const auto ex_id : tree_exchanges[tree_id]) {
			for (const auto s : attached_needs[ex_id]) {
				if (owned.count(s)) {
					total_occurrences[s]++;
				}
			}
		}
		const std::function<unordered_map<uint32_t, idx_t>(reference<PhysicalOperator> &)> visit =
		    [&](reference<PhysicalOperator> &op) {
			    unordered_map<uint32_t, idx_t> counts;
			    for (auto &child : op.get().children) {
				    for (const auto &entry : visit(child)) {
					    counts[entry.first] += entry.second;
				    }
			    }
			    if (op.get().type == PhysicalOperatorType::TABLE_SCAN) {
				    if (const auto source = TryGetExchangeSource(op.get().Cast<PhysicalTableScan>())) {
					    for (const auto s : attached_needs[source->exchange]) {
						    if (owned.count(s)) {
							    counts[s]++;
						    }
					    }
				    }
			    }
			    vector<uint32_t> ready;
			    for (const auto &entry : counts) {
				    if (entry.second == total_occurrences.at(entry.first)) {
					    ready.push_back(entry.first);
				    }
			    }
			    if (!ready.empty()) {
				    // Combine all stages ready at this LCA into one CoordinatorStage so they run concurrently.
				    std::sort(ready.begin(), ready.end());
				    vector<CoordinatorStageInput> stage_inputs;
				    stage_inputs.reserve(ready.size());
				    for (const auto s : ready) {
					    counts.erase(s);
					    stage_inputs.push_back({stage_roots[s], s});
				    }
				    op = physical_plan.Make<CoordinatorStage>(op.get(), std::move(stage_inputs), shared_plan);
			    }
			    return counts;
		    };
		visit(tree_root);
	};

	for (idx_t id = 0; id < stage_count; id++) {
		if (plan.IsRunByCoordinator(NumericCast<uint32_t>(id))) {
			attach_in_tree(id, stage_roots[id]);
		}
	}
	reference<PhysicalOperator> result(root);
	attach_in_tree(main_tree, result);
	return result;
}

void Fragmenter::ShowStages() {
	for (idx_t stage = 0; stage < sources.size(); stage++) {
		for (auto &source : sources[stage]) {
			TryGetExchangeSource(source)->spooled = plan.exchanges[stage].spooled;
		}
		if (!sources[stage].empty()) {
			sources[stage][0].get().children.push_back(stage_roots[stage]);
		}
	}
}

Fragment Fragmenter::Place(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred) {
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN:
		return PlaceFileScan(op.Cast<PhysicalTableScan>(), order_matters);
	case PhysicalOperatorType::CTE:
		return PlaceCTE(op.Cast<PhysicalCTE>(), order_matters, preferred);
	case PhysicalOperatorType::CTE_SCAN:
		return PlaceCTEScan(op.Cast<PhysicalColumnDataScan>(), order_matters);
	case PhysicalOperatorType::COLUMN_DATA_SCAN:
	case PhysicalOperatorType::DUMMY_SCAN:
	case PhysicalOperatorType::EMPTY_RESULT: {
		auto result = PlaceOnOne(op, order_matters);
		if (result.coordinator_only.empty()) {
			result.distribution = Distribution::REPLICATED;
		}
		return result;
	}
	case PhysicalOperatorType::EXPRESSION_SCAN:
	case PhysicalOperatorType::FILTER:
	case PhysicalOperatorType::PROJECTION:
	case PhysicalOperatorType::SECURE_VIEW:
	case PhysicalOperatorType::UNNEST:
		return PlaceRowWise(op, order_matters, preferred);
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN:
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
	case PhysicalOperatorType::CROSS_PRODUCT:
		return PlaceJoin(op, order_matters, preferred);
	case PhysicalOperatorType::UNION:
		return PlaceUnion(op, order_matters, preferred);
	case PhysicalOperatorType::HASH_GROUP_BY:
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
	case PhysicalOperatorType::PARTITIONED_AGGREGATE:
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		return PlaceAggregate(op, preferred);
	case PhysicalOperatorType::LIMITED_DISTINCT:
		return PlaceLimitedDistinct(op.Cast<PhysicalLimitedDistinct>());
	case PhysicalOperatorType::ORDER_BY:
		return PlaceOrder(op.Cast<PhysicalOrder>());
	case PhysicalOperatorType::TOP_N:
		return PlaceTopN(op.Cast<PhysicalTopN>());
	case PhysicalOperatorType::LIMIT: {
		const auto &limit = op.Cast<PhysicalLimit>();
		return PlaceLimit(op, limit.limit_val, limit.offset_val, order_matters);
	}
	case PhysicalOperatorType::STREAMING_LIMIT: {
		const auto &limit = op.Cast<PhysicalStreamingLimit>();
		return PlaceLimit(op, limit.limit_val, limit.offset_val, order_matters);
	}
	case PhysicalOperatorType::WINDOW:
		return PlaceWindow(op.Cast<PhysicalWindow>(), preferred);
	case PhysicalOperatorType::STREAMING_WINDOW:
		return PlaceStreamingWindow(op.Cast<PhysicalStreamingWindow>());
	case PhysicalOperatorType::COPY_TO_FILE:
		return PlaceCopy(op.Cast<PhysicalCopyToFile>());
	default:
		return PlaceOnOne(op, order_matters);
	}
}

bool Fragmenter::ShouldPreserveOrder(PhysicalOperator &root) const {
	if (PhysicalPlanGenerator::PreserveInsertionOrder(context, root)) {
		return true;
	}
	return require_insertion_order &&
	       PhysicalPlanGenerator::OrderPreservationRecursive(root) == OrderPreservationType::INSERTION_ORDER;
}

bool Fragmenter::ShouldPreserveOrder(const Fragment &fragment) const {
	if (fragment.preserves_insertion_order) {
		return require_insertion_order || Settings::Get<PreserveInsertionOrderSetting>(context);
	}
	return fragment.fixed_order || ShouldPreserveOrder(fragment.root);
}

Fragment Fragmenter::PlaceChild(PhysicalOperator &op, idx_t child, bool order_matters, const vector<idx_t> &preferred) {
	const bool keep_scope =
	    require_insertion_order && !op.IsSource() && !(op.type == PhysicalOperatorType::CTE && child == 0);
	ScopedFlag scope(require_insertion_order, keep_scope);
	return Place(op.children[child].get(), NeedsOrderedInput(op, child, order_matters), preferred);
}

Fragment Fragmenter::PlaceCTE(PhysicalCTE &op, bool order_matters, const vector<idx_t> &preferred) {
	const auto *cte_dec = dp_plan.FindCTEDecision(op);
	const vector<idx_t> body_pref = cte_dec ? cte_dec->target_hash_columns : vector<idx_t>();
	auto body = PlaceChild(op, 0, order_matters, body_pref);
	const double body_bytes = EstimateOpBytes(body.root);
	const bool wants_replicated = cte_dec && cte_dec->replicate && worker_count > 1 &&
	                              cost_model.CanBroadcastWithinBudget(body_bytes, used_broadcast_bytes);
	const bool can_materialize = !op.cte_body_has_side_effects && !op.cte_scans.empty() &&
	                             body.coordinator_only.empty() &&
	                             !HasUnvisitedCTEScan(op.children[1].get(), op.table_index) &&
	                             (body.distribution != Distribution::SINGLE || wants_replicated);
	if (!can_materialize) {
		auto consumer = PlaceChild(op, 1, order_matters, preferred);
		return PlaceOnOne(op, {std::move(body), std::move(consumer)}, order_matters);
	}
	const bool cte_order_needed =
	    body.fixed_order || (op.preserve_order && (cte_dec ? cte_dec->consumers_need_order : order_matters));
	const bool ordered = body.fixed_order || (cte_order_needed && ShouldPreserveOrder(body));
	uint32_t exchange_id = 0;
	Distribution cte_dist = body.distribution;
	vector<idx_t> cte_hash = body.hash_columns;
	bool cte_fixed_order = body.fixed_order;
	if (wants_replicated && body.distribution != Distribution::REPLICATED) {
		used_broadcast_bytes += body_bytes;
		exchange_id = CutReplicatedMaterializedStage(body, ordered, body.fixed_order);
		cte_dist = Distribution::REPLICATED;
		cte_hash.clear();
		cte_fixed_order = ordered && body.fixed_order;
	} else {
		if (cte_dec && cte_dec->enforce_repartition && !cte_dec->target_hash_columns.empty() &&
		    body.distribution == Distribution::PARTITIONED && !ordered &&
		    !IsPartitionedBy(body, cte_dec->target_hash_columns)) {
			if (!TryCommitDeferredSubset(body, cte_dec->target_hash_columns, cte_dec->target_hash_columns)) {
				body = Repartition(body, cte_dec->target_hash_columns, NullKeys::TOGETHER);
			}
		}
		exchange_id = CutMaterializedStage(body, ordered, body.fixed_order);
		cte_dist = body.distribution;
		cte_hash = body.hash_columns;
		cte_fixed_order = body.fixed_order;
	}

	// Register in a scoped map so nested CTEs and exception unwinding both keep the map consistent.
	const auto prev = materialized_ctes.find(op.table_index);
	const bool had_prev = prev != materialized_ctes.end();
	const MaterializedCTEInfo prev_info = had_prev ? prev->second : MaterializedCTEInfo {};
	materialized_ctes[op.table_index] = {exchange_id, cte_dist, std::move(cte_hash), cte_fixed_order};
	struct ScopeGuard {
		unordered_map<TableIndex, MaterializedCTEInfo> &map;
		TableIndex key;
		bool restore;
		MaterializedCTEInfo saved;
		~ScopeGuard() {
			if (restore) {
				map[key] = saved;
			} else {
				map.erase(key);
			}
		}
	} guard {materialized_ctes, op.table_index, had_prev, prev_info};

	return Place(op.children[1].get(), order_matters, preferred);
}

Fragment Fragmenter::PlaceCTEScan(PhysicalColumnDataScan &op, bool order_matters) {
	const auto entry = materialized_ctes.find(op.cte_index);
	if (entry == materialized_ctes.end()) {
		return PlaceOnOne(op, order_matters);
	}
	const auto &info = entry->second;
	return CreateMaterializedSource(info.exchange_id, info.distribution, info.hash_columns, info.fixed_order,
	                                op.estimated_cardinality);
}

Fragment Fragmenter::PlaceOnOne(PhysicalOperator &op, bool order_matters) {
	idx_t child_count = op.children.size();
	if (op.type == PhysicalOperatorType::RECURSIVE_CTE || op.type == PhysicalOperatorType::RECURSIVE_KEY_CTE) {
		// The recursive member runs many times, but an exchange can only be read once.
		child_count = 1;
	}
	vector<Fragment> children;
	for (idx_t i = 0; i < child_count; i++) {
		children.push_back(PlaceChild(op, i, order_matters));
	}
	return PlaceOnOne(op, std::move(children), order_matters);
}

Fragment Fragmenter::PlaceOnOne(PhysicalOperator &op, vector<Fragment> children, bool order_matters) {
	Fragment result(op);
	// For non-source operators (UNION, non-source joins) with a FIXED_ORDER child, preserve INSERTION_ORDER on
	// every earlier child and FIXED_ORDER on that child under preserve_insertion_order = false.
	optional_idx first_fixed;
	if (!op.IsSource() && (order_matters || require_insertion_order) && HasFixedOrder(op, children)) {
		for (idx_t i = 0; i < children.size(); i++) {
			if (op.type == PhysicalOperatorType::CTE && i == 0) {
				continue;
			}
			if (FragmentOrder(children[i]) == OrderPreservationType::FIXED_ORDER) {
				first_fixed = i;
				break;
			}
		}
	}
	const bool saved_require = require_insertion_order;
	ScopedFlag scope(require_insertion_order, saved_require);
	bool any_preserved_insertion_order = false;
	bool all_insertion_order = !op.IsSource();
	for (idx_t i = 0; i < children.size(); i++) {
		auto &child = children[i];
		const bool skip_cte_body = op.type == PhysicalOperatorType::CTE && i == 0;
		const bool before_fixed = first_fixed.IsValid() && i < first_fixed.GetIndex() && !skip_cte_body;
		const bool is_fixed_child = first_fixed.IsValid() && i == first_fixed.GetIndex();
		require_insertion_order = saved_require || before_fixed;
		const bool preserve_non_source =
		    !op.IsSource() && !skip_cte_body &&
		    (require_insertion_order || (order_matters && Settings::Get<PreserveInsertionOrderSetting>(context)));
		const bool child_ordered = NeedsOrderedInput(op, i, order_matters) || is_fixed_child || preserve_non_source;
		Gather(child, child_ordered);
		Attach(op.children[i], child);
		if (!skip_cte_body) {
			any_preserved_insertion_order |= child.preserves_insertion_order;
			all_insertion_order &= FragmentOrder(child) == OrderPreservationType::INSERTION_ORDER;
		}
		result.inputs.insert(result.inputs.end(), child.inputs.begin(), child.inputs.end());
		if (result.coordinator_only.empty()) {
			result.coordinator_only = child.coordinator_only;
		}
	}
	require_insertion_order = saved_require;
	if (!result.inputs.empty()) {
		ForgetFilePartitions(op);
	}
	if (result.coordinator_only.empty()) {
		result.coordinator_only = FindWorkerObstacle(context, op);
	}
	result.fixed_order = HasFixedOrder(op, children);
	result.preserves_insertion_order = !result.fixed_order && all_insertion_order && any_preserved_insertion_order;
	return result;
}

void Fragmenter::RecordSecretTarget(const OpenFileInfo &file) {
	string secret_name;
	const bool has_secret_name = file.extended_info && file.extended_info->TryGetSecretName(secret_name);
	const bool is_remote = FileSystem::IsRemoteFile(file.path) || !Path::FromString(file.path).IsLocal();
	if (has_secret_name || is_remote) {
		plan.secret_targets.push_back({file.path, std::move(secret_name)});
	}
}

Fragment Fragmenter::PlaceFileScan(PhysicalTableScan &scan, bool order_matters) {
	Fragment result(scan);
	vector<ScanFile> files;
	std::function<vector<idx_t>(const vector<OpenFileInfo> &)> count_row_groups;
	FrozenSnapshotScan frozen;
	bool is_frozen_snapshot = false;

	const bool is_custom_multi_file = IsCustomMultiFileScan(scan);
	if (is_custom_multi_file) {
		result.coordinator_only = FindExpressionObstacle(context, scan);
		if (!result.coordinator_only.empty()) {
			return result;
		}
		if (!TryFreezeSnapshotScan(context, scan, frozen, result.coordinator_only)) {
			return result;
		}
		files = frozen.files;
		is_frozen_snapshot = true;
		count_row_groups = [&](const vector<OpenFileInfo> &cut) {
			vector<idx_t> counts;
			counts.reserve(cut.size());
			for (const auto &file : cut) {
				counts.push_back(CountSnapshotFileRowGroups(context, frozen, file));
			}
			return counts;
		};
	} else {
		result.coordinator_only = FindWorkerObstacle(context, scan);
		if (!result.coordinator_only.empty()) {
			return result;
		}
		if (!ResolveScanFiles(context, scan, scan.bind_data->Cast<MultiFileBindData>(), files)) {
			result.coordinator_only = "Workers cannot open the files of a scan under the names that the statement uses";
			return result;
		}
		count_row_groups = [&](const vector<OpenFileInfo> &cut) {
			return CountRowGroups(context, scan, cut);
		};
	}

	unordered_set<string> paths;
	for (const auto &file : files) {
		if (!paths.insert(file.file.path).second) {
			result.coordinator_only = "a scan reads the same file more than once";
			return result;
		}
		const bool is_local = !FileSystem::IsRemoteFile(file.file.path) && Path::FromString(file.file.path).IsLocal();
		reads_local_files = reads_local_files || is_local;
	}
	const auto read_all = [&](Distribution distribution) {
		vector<OpenFileInfo> all;
		all.reserve(files.size());
		for (const auto &file : files) {
			all.push_back(file.file);
		}
		scan_files[scan] = {make_shared_ptr<SimpleMultiFileList>(std::move(all))};
		if (is_frozen_snapshot) {
			frozen_scans[scan] = std::move(frozen);
		}
		result.distribution = distribution;
		return result;
	};
	if (!frozen.has_volatile_expression && files.size() <= 1 &&
	    EstimateRowsBeforeFilters(context, scan) <= MAX_REPLICATED_SCAN_ROWS &&
	    cost_model.CanBroadcastBytes(EstimateOpBytes(scan))) {
		return read_all(Distribution::REPLICATED);
	}
	const bool ordered = order_matters && ShouldPreserveOrder(scan);
	auto split = SplitScanFiles(files, plan.workers, ordered, count_row_groups);
	const auto active_parts = std::count_if(split.begin(), split.end(),
	                                        [](const shared_ptr<MultiFileList> &part) { return !part->IsEmpty(); });
	if (active_parts <= 1) {
		// Only one Worker would read anything (e.g., a single CSV or single-row-group Parquet file).
		return read_all(Distribution::SINGLE);
	}
	result.distribution = Distribution::PARTITIONED;
	scan_files[scan] = std::move(split);
	if (is_frozen_snapshot) {
		frozen_scans[scan] = std::move(frozen);
	} else if (!ordered) {
		auto hive_columns = FindHivePartitionColumns(context, scan, scan.bind_data->Cast<MultiFileBindData>());
		if (!hive_columns.empty()) {
			DeferredPartitionScan deferred {scan, std::move(files), {}};
			for (auto &col : hive_columns) {
				const idx_t out_col = col.output_column;
				deferred.columns.emplace_back(out_col, std::move(col));
			}
			result.deferred_scans.push_back(std::move(deferred));
		}
	}
	return result;
}

Fragment Fragmenter::PlaceRowWise(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred) {
	vector<idx_t> child_preferred;
	if (!preferred.empty()) {
		if (op.type == PhysicalOperatorType::FILTER || op.type == PhysicalOperatorType::SECURE_VIEW) {
			child_preferred = preferred;
		} else if (op.type == PhysicalOperatorType::PROJECTION) {
			child_preferred = MapProjectionPreferred(op.Cast<PhysicalProjection>(), preferred);
		}
	}
	auto child = PlaceChild(op, 0, order_matters, child_preferred);
	if (child.distribution == Distribution::SINGLE || !FindWorkerObstacle(context, op).empty() ||
	    (child.distribution == Distribution::REPLICATED && IsVolatile(op))) {
		return PlaceOnOne(op, {child}, order_matters);
	}
	Attach(op.children[0], child);
	if (op.type == PhysicalOperatorType::PROJECTION) {
		vector<idx_t> from;
		vector<idx_t> to;
		vector<pair<idx_t, idx_t>> deferred_mapping;
		const auto &select_list = op.Cast<PhysicalProjection>().select_list;
		const auto &child_types = child.root.get().types;
		for (idx_t i = 0; i < select_list.size(); i++) {
			if (select_list[i]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
				const idx_t idx = select_list[i]->Cast<BoundReferenceExpression>().Index();
				from.push_back(idx);
				to.push_back(i);
				deferred_mapping.emplace_back(idx, i);
			} else if (!child.deferred_scans.empty()) {
				const auto src = GetSourceColumn(*select_list[i]);
				if (src.IsValid() && HashAlike(child_types[src.GetIndex()], select_list[i]->GetReturnType())) {
					deferred_mapping.emplace_back(src.GetIndex(), i);
				}
			}
		}
		child.hash_columns = MapColumns(child.hash_columns, from, to);
		if (!child.deferred_scans.empty()) {
			child.deferred_scans = RemapDeferredScans(child.deferred_scans, deferred_mapping);
		}
	} else if (op.type == PhysicalOperatorType::EXPRESSION_SCAN) {
		// Its columns are not those of its input.
		child.hash_columns.clear();
		child.deferred_scans.clear();
	}
	child.fixed_order = child.fixed_order && op.OperatorOrder() != OrderPreservationType::NO_ORDER;
	child.preserves_insertion_order =
	    child.preserves_insertion_order && op.OperatorOrder() != OrderPreservationType::NO_ORDER;
	child.root = op;
	return child;
}

Fragment Fragmenter::PlaceJoin(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred) {
	const auto *dp_decision = dp_plan.FindOpDecision(op);
	const bool use_dp_pref = dp_decision && !dp_decision->preferred_hash_columns.empty() &&
	                         (preferred.empty() || !IsColumnSubset(preferred, dp_decision->preferred_hash_columns));
	const auto &effective_preferred = use_dp_pref ? dp_decision->preferred_hash_columns : preferred;
	const PhysicalOperator *orig_left_op = &op.children[0].get();
	const PhysicalOperator *orig_right_op = &op.children[1].get();
	const auto is_low_card = [&](const PhysicalOperator &side_op, const vector<idx_t> &cols) {
		return AreAllLowCardinality(side_op, cols);
	};
	vector<idx_t> left_pref;
	vector<idx_t> right_pref;
	const auto join_keys = GetJoinKeys(op);
	bool aligned_join_prefs = false;
	if (op.type == PhysicalOperatorType::HASH_JOIN) {
		const auto &hash_join = op.Cast<PhysicalHashJoin>();
		const auto chosen = ChooseJoinKeyIndices(op, join_keys, effective_preferred, is_low_card);
		if (!chosen.empty()) {
			left_pref.reserve(chosen.size());
			right_pref.reserve(chosen.size());
			for (const auto idx : chosen) {
				left_pref.push_back(join_keys.left[idx]);
				right_pref.push_back(join_keys.right[idx]);
			}
			aligned_join_prefs = true;
		} else {
			// When one side is likely broadcast, forward the parent's hint straight through to the streamed side.
			const auto type = GetPhysicalJoinType(op);
			const double left_bytes = EstimateOpBytes(op.children[0].get());
			const double right_bytes = EstimateOpBytes(op.children[1].get());
			const auto left_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const auto right_rows = static_cast<double>(op.children[1].get().estimated_cardinality);
			if (!effective_preferred.empty() && CanReplicate(type, JoinSide::RIGHT) &&
			    cost_model.CanBroadcastWithinBudget(right_bytes, used_broadcast_bytes) &&
			    cost_model.WorkerBroadcastCost(right_rows, right_bytes) <
			        cost_model.RepartitionCost(left_rows, left_bytes)) {
				left_pref = MapPreferredToJoinSide(hash_join, JoinSide::LEFT, effective_preferred);
			}
			const bool left_forwarded = !left_pref.empty();
			if (!left_forwarded) {
				left_pref = join_keys.left;
			}
			if (!effective_preferred.empty() && CanReplicate(type, JoinSide::LEFT) &&
			    cost_model.CanBroadcastWithinBudget(left_bytes, used_broadcast_bytes) &&
			    cost_model.WorkerBroadcastCost(left_rows, left_bytes) <
			        cost_model.RepartitionCost(right_rows, right_bytes)) {
				right_pref = MapPreferredToJoinSide(hash_join, JoinSide::RIGHT, effective_preferred);
			}
			const bool right_forwarded = !right_pref.empty();
			if (!right_forwarded) {
				right_pref = join_keys.right;
			}
			aligned_join_prefs = !left_forwarded && !right_forwarded && !join_keys.left.empty();
		}
		// In bushy multi-key joins (e.g. `(b JOIN c ON k1, k2) JOIN (a JOIN d ON k1) ON k1, k2, k3`), narrow both
		// sides' hints to any stricter key subset naturally produced by either child so neither side reshuffles.
		if (aligned_join_prefs && left_pref.size() > 1) {
			const auto right_narrow = InferNarrowKeys(op.children[1].get(), right_pref);
			if (!right_narrow.empty()) {
				auto narrow_left = MapColumns(right_narrow, right_pref, left_pref);
				if (!narrow_left.empty() && !AreAllLowCardinality(op.children[0].get(), narrow_left)) {
					left_pref = std::move(narrow_left);
					right_pref = right_narrow;
				}
			}
		}
		if (aligned_join_prefs && left_pref.size() > 1) {
			const auto left_narrow = InferNarrowKeys(op.children[0].get(), left_pref);
			if (!left_narrow.empty()) {
				auto narrow_right = MapColumns(left_narrow, left_pref, right_pref);
				if (!narrow_right.empty() && !AreAllLowCardinality(op.children[1].get(), narrow_right)) {
					left_pref = left_narrow;
					right_pref = std::move(narrow_right);
				}
			}
		}
	} else if (op.type == PhysicalOperatorType::ASOF_JOIN && !join_keys.left.empty()) {
		left_pref = join_keys.left;
		right_pref = join_keys.right;
	}
	bool preserve_left = false;
	bool preserve_right = false;
	const auto place_side = [&](idx_t child, bool child_order_matters, bool child_require_insertion_order) {
		ScopedFlag scope(require_insertion_order, child_require_insertion_order);
		return Place(op.children[child].get(), child_order_matters, child == 0 ? left_pref : right_pref);
	};
	const auto refine_right_pref = [&](const Fragment &placed_left) {
		if (!aligned_join_prefs || placed_left.hash_columns.empty()) {
			return;
		}
		auto partner = MapColumns(placed_left.hash_columns, join_keys.left, join_keys.right);
		if (!partner.empty() &&
		    (partner.size() == join_keys.right.size() || !AreAllLowCardinality(op.children[1].get(), partner))) {
			right_pref = std::move(partner);
		}
	};
	Fragment left(op.children[0].get());
	Fragment right(op.children[1].get());
	bool placed = false;
	if (!op.IsSource() && (order_matters || require_insertion_order)) {
		const auto left_order = PhysicalPlanGenerator::OrderPreservationRecursive(op.children[0].get());
		const auto right_order = PhysicalPlanGenerator::OrderPreservationRecursive(op.children[1].get());
		if (left_order == OrderPreservationType::FIXED_ORDER) {
			left = place_side(0, /*child_order_matters=*/true, /*child_require_insertion_order=*/false);
			refine_right_pref(left);
			right = place_side(1, /*child_order_matters=*/false, /*child_require_insertion_order=*/false);
			preserve_left = true;
			placed = true;
		} else if (left_order == OrderPreservationType::INSERTION_ORDER &&
		           right_order == OrderPreservationType::FIXED_ORDER) {
			left = place_side(0, /*child_order_matters=*/true, /*child_require_insertion_order=*/true);
			refine_right_pref(left);
			right = place_side(1, /*child_order_matters=*/true, /*child_require_insertion_order=*/false);
			preserve_left = true;
			preserve_right = true;
			placed = true;
		} else if ((require_insertion_order || Settings::Get<PreserveInsertionOrderSetting>(context)) &&
		           left_order == OrderPreservationType::INSERTION_ORDER &&
		           right_order == OrderPreservationType::INSERTION_ORDER) {
			const bool keep_req = require_insertion_order;
			left = place_side(0, /*child_order_matters=*/true, /*child_require_insertion_order=*/keep_req);
			refine_right_pref(left);
			right = place_side(1, /*child_order_matters=*/true, /*child_require_insertion_order=*/keep_req);
			preserve_left = true;
			preserve_right = true;
			placed = true;
		}
	}
	if (!placed) {
		left = PlaceChild(op, 0, order_matters, left_pref);
		refine_right_pref(left);
		right = PlaceChild(op, 1, order_matters, right_pref);
	}
	if (!FindWorkerObstacle(context, op).empty() || !left.coordinator_only.empty() ||
	    !CollocateJoinSides(op, left, right, orig_left_op, orig_right_op, preserve_left, preserve_right,
	                        effective_preferred)) {
		return PlaceOnOne(op, {left, right}, order_matters);
	}
	Attach(op.children[0], left);
	Attach(op.children[1], right);
	if (!left.inputs.empty() || !right.inputs.empty()) {
		ForgetFilePartitions(op);
	}
	Fragment result(op, left.distribution == Distribution::PARTITIONED ? left.distribution : right.distribution);
	result.inputs = left.inputs;
	result.inputs.insert(result.inputs.end(), right.inputs.begin(), right.inputs.end());
	if (!op.IsSource()) {
		const auto left_ord = FragmentOrder(left);
		const auto right_ord = FragmentOrder(right);
		result.fixed_order =
		    left_ord == OrderPreservationType::FIXED_ORDER ||
		    (left_ord == OrderPreservationType::INSERTION_ORDER && right_ord == OrderPreservationType::FIXED_ORDER);
		result.preserves_insertion_order = !result.fixed_order && left_ord == OrderPreservationType::INSERTION_ORDER &&
		                                   right_ord == OrderPreservationType::INSERTION_ORDER &&
		                                   (left.preserves_insertion_order || right.preserves_insertion_order);
	}
	auto left_hash = GetJoinedHashColumns(op, JoinSide::LEFT, left.hash_columns);
	auto right_hash = GetJoinedHashColumns(op, JoinSide::RIGHT, right.hash_columns);
	const auto matches_preferred = [&](const vector<idx_t> &cols) {
		return !effective_preferred.empty() && IsColumnSubset(cols, effective_preferred);
	};
	if (matches_preferred(right_hash) && !matches_preferred(left_hash)) {
		result.hash_columns = std::move(right_hash);
	} else if (!left_hash.empty()) {
		result.hash_columns = std::move(left_hash);
	} else {
		result.hash_columns = std::move(right_hash);
	}
	const auto propagate_deferred = [&](const Fragment &side_fragment, JoinSide side) {
		const auto other_side = side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
		if (!result.hash_columns.empty() || !result.deferred_scans.empty() || side_fragment.deferred_scans.empty() ||
		    !side_fragment.hash_columns.empty() || op.type != PhysicalOperatorType::HASH_JOIN ||
		    !CanReplicate(GetPhysicalJoinType(op), other_side)) {
			return;
		}
		vector<pair<idx_t, idx_t>> mapping;
		for (idx_t i = 0; i < op.types.size(); i++) {
			const auto source = GetJoinColumn(op.Cast<PhysicalHashJoin>(), i);
			if (source.side == side && source.column.IsValid()) {
				mapping.emplace_back(source.column.GetIndex(), i);
			}
		}
		result.deferred_scans = RemapDeferredScans(side_fragment.deferred_scans, mapping);
	};
	propagate_deferred(left, JoinSide::LEFT);
	propagate_deferred(right, JoinSide::RIGHT);
	return result;
}

bool Fragmenter::PlanDeferred(const Fragment &fragment, const vector<idx_t> &columns, DeferredPlan &plan_out) const {
	if (columns.empty() || fragment.distribution != Distribution::PARTITIONED || !fragment.hash_columns.empty() ||
	    fragment.deferred_scans.empty()) {
		return false;
	}
	vector<vector<shared_ptr<MultiFileList>>> splits;
	splits.reserve(fragment.deferred_scans.size());
	vector<uint64_t> worker_bytes(worker_count, 0);
	for (const auto &ds : fragment.deferred_scans) {
		vector<HivePartitionColumn> scan_cols;
		scan_cols.reserve(columns.size());
		for (const auto col : columns) {
			const auto entry =
			    std::find_if(ds.columns.begin(), ds.columns.end(),
			                 [col](const pair<idx_t, HivePartitionColumn> &e) { return e.first == col; });
			if (entry == ds.columns.end()) {
				return false;
			}
			scan_cols.push_back(entry->second);
		}
		vector<shared_ptr<MultiFileList>> split;
		const auto &bind_data = ds.scan.get().bind_data->Cast<MultiFileBindData>();
		if (!SplitScanFilesByPartition(context, bind_data, ds.files, scan_cols, NumericCast<uint32_t>(worker_count),
		                               split, worker_bytes)) {
			return false;
		}
		splits.push_back(std::move(split));
	}
	if (!IsPartitionSplitBalanced(worker_bytes)) {
		return false;
	}
	plan_out.splits = std::move(splits);
	plan_out.hash_columns = columns;
	return true;
}

void Fragmenter::CommitDeferred(Fragment &fragment, DeferredPlan &deferred_plan) {
	D_ASSERT(deferred_plan.splits.size() == fragment.deferred_scans.size());
	for (idx_t i = 0; i < fragment.deferred_scans.size(); i++) {
		scan_files[fragment.deferred_scans[i].scan] = std::move(deferred_plan.splits[i]);
	}
	fragment.hash_columns = std::move(deferred_plan.hash_columns);
	fragment.deferred_scans.clear();
}

bool Fragmenter::TryCommitDeferredSubset(Fragment &fragment, const vector<idx_t> &columns,
                                         const vector<idx_t> &preferred) {
	if (fragment.deferred_scans.empty() || !fragment.hash_columns.empty()) {
		return false;
	}
	vector<idx_t> subset;
	for (const auto col : columns) {
		if (HasDeferredColumn(fragment, col) && std::find(subset.begin(), subset.end(), col) == subset.end()) {
			subset.push_back(col);
		}
	}
	if (subset.empty()) {
		return false;
	}
	vector<idx_t> pref_subset;
	for (const auto col : preferred) {
		if (std::find(subset.begin(), subset.end(), col) != subset.end() &&
		    std::find(pref_subset.begin(), pref_subset.end(), col) == pref_subset.end()) {
			pref_subset.push_back(col);
		}
	}
	if (pref_subset.size() < subset.size() && AreAllLowCardinality(fragment.root.get(), pref_subset)) {
		pref_subset.clear();
	}
	DeferredPlan deferred_plan;
	const bool ok = TryKeyCombinations(
	    subset, pref_subset, [&](const vector<idx_t> &cols) { return PlanDeferred(fragment, cols, deferred_plan); });
	if (ok) {
		CommitDeferred(fragment, deferred_plan);
	}
	return ok;
}

vector<idx_t> Fragmenter::InferNarrowKeys(const PhysicalOperator &op, const vector<idx_t> &candidate_cols) const {
	if (candidate_cols.size() <= 1) {
		return {};
	}
	switch (op.type) {
	case PhysicalOperatorType::FILTER:
	case PhysicalOperatorType::SECURE_VIEW:
		return InferNarrowKeys(op.children[0].get(), candidate_cols);
	case PhysicalOperatorType::PROJECTION: {
		const auto &select_list = op.Cast<PhysicalProjection>().select_list;
		vector<idx_t> child_candidates;
		vector<idx_t> mapped_out;
		for (const auto out_col : candidate_cols) {
			if (out_col < select_list.size() &&
			    select_list[out_col]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
				const idx_t src = select_list[out_col]->Cast<BoundReferenceExpression>().Index();
				if (std::find(child_candidates.begin(), child_candidates.end(), src) == child_candidates.end()) {
					child_candidates.push_back(src);
					mapped_out.push_back(out_col);
				}
			}
		}
		const auto narrow = InferNarrowKeys(op.children[0].get(), child_candidates);
		return MapColumns(narrow, child_candidates, mapped_out);
	}
	case PhysicalOperatorType::CTE_SCAN: {
		const auto entry = materialized_ctes.find(op.Cast<PhysicalColumnDataScan>().cte_index);
		if (entry == materialized_ctes.end() || entry->second.hash_columns.empty() ||
		    entry->second.hash_columns.size() >= candidate_cols.size()) {
			return {};
		}
		const auto &hashed = entry->second.hash_columns;
		const bool all_in = std::all_of(hashed.begin(), hashed.end(), [&](idx_t col) {
			return std::find(candidate_cols.begin(), candidate_cols.end(), col) != candidate_cols.end();
		});
		return all_in ? hashed : vector<idx_t>();
	}
	case PhysicalOperatorType::HASH_JOIN: {
		const auto child_keys = GetJoinKeys(op);
		const auto chosen = ChooseJoinKeyIndices(op, child_keys, candidate_cols,
		                                         [&](const PhysicalOperator &side_op, const vector<idx_t> &cols) {
			                                         return AreAllLowCardinality(side_op, cols);
		                                         });
		if (chosen.empty()) {
			return {};
		}
		const auto type = GetPhysicalJoinType(op);
		const auto map_side = [&](JoinSide side) {
			const auto &side_keys = side == JoinSide::LEFT ? child_keys.left : child_keys.right;
			vector<idx_t> cols;
			cols.reserve(chosen.size());
			for (const auto idx : chosen) {
				cols.push_back(side_keys[idx]);
			}
			return GetJoinedHashColumns(op, side, cols);
		};
		const auto is_subset = [&](const vector<idx_t> &cols) {
			return !cols.empty() && std::all_of(cols.begin(), cols.end(), [&](idx_t col) {
				return std::find(candidate_cols.begin(), candidate_cols.end(), col) != candidate_cols.end();
			});
		};
		auto out_cols = CanReplicate(type, JoinSide::RIGHT) ? map_side(JoinSide::LEFT) : vector<idx_t>();
		if (!is_subset(out_cols) && CanReplicate(type, JoinSide::LEFT)) {
			out_cols = map_side(JoinSide::RIGHT);
		}
		if (!is_subset(out_cols)) {
			return {};
		}
		if (out_cols.size() > 1) {
			for (idx_t side = 0; side < 2; side++) {
				const auto &side_keys = side == 0 ? child_keys.left : child_keys.right;
				vector<idx_t> cand;
				cand.reserve(chosen.size());
				for (const auto idx : chosen) {
					cand.push_back(side_keys[idx]);
				}
				const auto narrow = InferNarrowKeys(op.children[side].get(), cand);
				if (!narrow.empty()) {
					auto mapped = MapColumns(narrow, cand, out_cols);
					if (!mapped.empty()) {
						return mapped;
					}
				}
			}
		}
		return out_cols.size() < candidate_cols.size() ? out_cols : vector<idx_t>();
	}
	default:
		return {};
	}
}

bool Fragmenter::CollocateJoinSides(const PhysicalOperator &join, Fragment &left, Fragment &right,
                                    const PhysicalOperator *orig_left_op, const PhysicalOperator *orig_right_op,
                                    bool preserve_left, bool preserve_right, const vector<idx_t> &preferred) {
	if (left.distribution != Distribution::PARTITIONED && right.distribution != Distribution::PARTITIONED) {
		return left.distribution == Distribution::REPLICATED && right.distribution == Distribution::REPLICATED &&
		       !IsVolatile(join);
	}
	const auto type = GetPhysicalJoinType(join);
	const bool is_asof = join.type == PhysicalOperatorType::ASOF_JOIN;
	if (is_asof && !CanReplicate(type, JoinSide::RIGHT)) {
		// With few keys on each side, DuckDB 2.0.1 loses rows of the right side that match nothing. A Worker would have
		// fewer keys than a local run.
		return false;
	}
	const double left_rows = static_cast<double>(left.root.get().estimated_cardinality);
	const double right_rows = static_cast<double>(right.root.get().estimated_cardinality);
	const double left_bytes = EstimateOpBytes(left.root);
	const double right_bytes = EstimateOpBytes(right.root);
	const auto keys = GetJoinKeys(join);
	const bool has_keys = keys.Exist();
	const auto is_shared_broadcast_hit = [&](const Fragment &side, const PhysicalOperator *orig_op,
	                                         bool preserve_side_order) {
		if (preserve_side_order || !orig_op || !side.inputs.empty() || !side.coordinator_only.empty() ||
		    worker_count <= 1) {
			return false;
		}
		const auto *shared_key = dp_plan.FindSharedBroadcastKey(*orig_op);
		return shared_key && shared_broadcasts.count(*shared_key) > 0;
	};
	const auto cut_broadcast = [&](const Fragment &side, const PhysicalOperator *orig_op, bool preserve_side_order,
	                               double side_bytes) {
		if (!preserve_side_order && orig_op && side.inputs.empty() && side.coordinator_only.empty() &&
		    worker_count > 1) {
			if (const auto *shared_key = dp_plan.FindSharedBroadcastKey(*orig_op)) {
				const auto it = shared_broadcasts.find(*shared_key);
				if (it != shared_broadcasts.end()) {
					return CreateMaterializedSource(it->second, Distribution::REPLICATED, {}, /*fixed_order=*/false,
					                                side.root.get().estimated_cardinality);
				}
				used_broadcast_bytes += side_bytes;
				const uint32_t id = CutReplicatedMaterializedStage(side, /*ordered=*/false, /*fixed_order=*/false);
				shared_broadcasts.emplace(*shared_key, id);
				return CreateMaterializedSource(id, Distribution::REPLICATED, {}, /*fixed_order=*/false,
				                                side.root.get().estimated_cardinality);
			}
		}
		used_broadcast_bytes += side_bytes;
		Exchange exchange;
		exchange.kind = ExchangeKind::BROADCAST;
		if (!join.IsSource() && preserve_side_order) {
			const bool keep_fixed = side.fixed_order;
			ScopedFlag scope(require_insertion_order, true);
			exchange.ordered = keep_fixed || ShouldPreserveOrder(side);
			exchange.fixed_order = keep_fixed;
		}
		return CutStage(side, std::move(exchange));
	};
	if (!right.coordinator_only.empty()) {
		// Otherwise, the Coordinator gets the rows of the left side and joins them itself. It cannot send a left side,
		// which the Workers would read only while somebody takes their rows. See CoordinatorStage.
		const double coord_bcast = cost_model.CoordinatorBroadcastCost(right_rows, right_bytes);
		const double coord_gather =
		    cost_model.GatherCost(left_rows, left_bytes) +
		    static_cast<double>(worker_count - 1) * static_cast<double>(join.estimated_cardinality);
		if (left.distribution != Distribution::PARTITIONED || !CanReplicate(type, JoinSide::RIGHT) ||
		    (has_keys && !cost_model.CanBroadcastWithinBudget(right_bytes, used_broadcast_bytes)) ||
		    coord_bcast >= coord_gather) {
			return false;
		}
		right = cut_broadcast(right, orig_right_op, preserve_right, right_bytes);
		return true;
	}
	const auto cost_of_copying = [&](const Fragment &copied, const PhysicalOperator *orig_op, JoinSide side,
	                                 bool preserve_side_order, double rows, double bytes, const Fragment &other) {
		if (other.distribution != Distribution::PARTITIONED || !CanReplicate(type, side)) {
			return IMPOSSIBLE;
		}
		if (copied.distribution == Distribution::REPLICATED ||
		    is_shared_broadcast_hit(copied, orig_op, preserve_side_order)) {
			return 0.0;
		}
		if (has_keys && !cost_model.CanBroadcastWithinBudget(bytes, used_broadcast_bytes)) {
			return IMPOSSIBLE;
		}
		return cost_model.WorkerBroadcastCost(rows, bytes);
	};
	// An AsOf join finds the best match of a row on the left, so it needs all candidates in one place.
	const double copy_left =
	    is_asof ? IMPOSSIBLE
	            : cost_of_copying(left, orig_left_op, JoinSide::LEFT, preserve_left, left_rows, left_bytes, right);
	const double copy_right =
	    cost_of_copying(right, orig_right_op, JoinSide::RIGHT, preserve_right, right_rows, right_bytes, left);

	const double move_both = has_keys ? cost_model.RepartitionCost(left_rows, left_bytes) +
	                                        cost_model.RepartitionCost(right_rows, right_bytes)
	                                  : IMPOSSIBLE;
	// A side that is partitioned by some of the keys can stay where it is.
	const auto left_partner = MapColumns(right.hash_columns, keys.right, keys.left);
	const auto right_partner = MapColumns(left.hash_columns, keys.left, keys.right);
	DeferredPlan left_partner_plan;
	const bool left_matches_right_deferred =
	    !left_partner.empty() && left.hash_columns.empty() && PlanDeferred(left, left_partner, left_partner_plan);
	DeferredPlan right_partner_plan;
	const bool right_matches_left_deferred =
	    !right_partner.empty() && right.hash_columns.empty() && PlanDeferred(right, right_partner, right_partner_plan);

	const auto preferred_key_indices =
	    ChooseJoinKeyIndices(join, keys, preferred, [&](const PhysicalOperator &side_op, const vector<idx_t> &cols) {
		    return AreAllLowCardinality(side_op, cols);
	    });

	// Check if both sides can commit deferred Hive scans on a shared subset of join keys for zero network movement.
	DeferredPlan both_left_plan;
	DeferredPlan both_right_plan;
	bool can_colocate_both = false;
	if (!keys.left.empty() && left.hash_columns.empty() && right.hash_columns.empty() && !left.deferred_scans.empty() &&
	    !right.deferred_scans.empty()) {
		vector<idx_t> shared;
		for (idx_t i = 0; i < keys.left.size(); i++) {
			if (HasDeferredColumn(left, keys.left[i]) && HasDeferredColumn(right, keys.right[i])) {
				shared.push_back(i);
			}
		}
		const auto try_shared = [&](const vector<idx_t> &indices) {
			vector<idx_t> lcols;
			vector<idx_t> rcols;
			for (const auto idx : indices) {
				lcols.push_back(keys.left[idx]);
				rcols.push_back(keys.right[idx]);
			}
			return PlanDeferred(left, lcols, both_left_plan) && PlanDeferred(right, rcols, both_right_plan);
		};
		can_colocate_both = TryKeyCombinations(shared, preferred_key_indices, try_shared);
	}

	// Check one-sided deferred Hive scans: keep the Hive side local and repartition only the other side.
	const auto plan_one_sided = [&](const Fragment &hive_side, const vector<idx_t> &hive_keys,
	                                const vector<idx_t> &other_keys, DeferredPlan &plan_out,
	                                vector<idx_t> &other_cols_out, vector<idx_t> &used_indices_out) {
		if (hive_keys.empty() || !hive_side.hash_columns.empty() || hive_side.deferred_scans.empty()) {
			return;
		}
		vector<idx_t> avail;
		for (idx_t i = 0; i < hive_keys.size(); i++) {
			if (HasDeferredColumn(hive_side, hive_keys[i])) {
				avail.push_back(i);
			}
		}
		TryKeyCombinations(avail, preferred_key_indices, [&](const vector<idx_t> &indices) {
			vector<idx_t> hcols;
			vector<idx_t> ocols;
			for (const auto idx : indices) {
				hcols.push_back(hive_keys[idx]);
				ocols.push_back(other_keys[idx]);
			}
			if (PlanDeferred(hive_side, hcols, plan_out)) {
				other_cols_out = std::move(ocols);
				used_indices_out = indices;
				return true;
			}
			return false;
		});
	};
	DeferredPlan one_left_plan;
	vector<idx_t> one_left_right_cols;
	vector<idx_t> one_left_indices;
	if (!can_colocate_both && right_partner.empty()) {
		plan_one_sided(left, keys.left, keys.right, one_left_plan, one_left_right_cols, one_left_indices);
	}
	DeferredPlan one_right_plan;
	vector<idx_t> one_right_left_cols;
	vector<idx_t> one_right_indices;
	if (!can_colocate_both && left_partner.empty()) {
		plan_one_sided(right, keys.right, keys.left, one_right_plan, one_right_left_cols, one_right_indices);
	}

	const double colocate_both = can_colocate_both ? 0.0 : IMPOSSIBLE;
	double move_left = IMPOSSIBLE;
	if (!left_partner.empty()) {
		move_left = (left.hash_columns == left_partner || left_matches_right_deferred)
		                ? 0.0
		                : cost_model.RepartitionCost(left_rows, left_bytes);
	} else if (!one_right_left_cols.empty()) {
		move_left = cost_model.RepartitionCost(left_rows, left_bytes);
	}
	double move_right = IMPOSSIBLE;
	if (!right_partner.empty()) {
		move_right = (right.hash_columns == right_partner || right_matches_left_deferred)
		                 ? 0.0
		                 : cost_model.RepartitionCost(right_rows, right_bytes);
	} else if (!one_left_right_cols.empty()) {
		move_right = cost_model.RepartitionCost(right_rows, right_bytes);
	}

	const auto null_matches_for = [&](const vector<idx_t> &indices) {
		return std::any_of(indices.begin(), indices.end(), [&](idx_t idx) { return keys.null_matches_per_key[idx]; });
	};
	const auto null_matches_for_side = [&](const vector<idx_t> &used_cols, const vector<idx_t> &side_keys) {
		for (const auto col : used_cols) {
			const auto it = std::find(side_keys.begin(), side_keys.end(), col);
			if (it != side_keys.end() && keys.null_matches_per_key[NumericCast<idx_t>(it - side_keys.begin())]) {
				return true;
			}
		}
		return false;
	};
	const auto null_keys = [&](bool matches_null, JoinSide side) {
		if (matches_null) {
			return NullKeys::TOGETHER;
		}
		// See MakeHashKey for the NULL of an expression.
		return keys.left.empty() || KeepsUnmatchedRows(type, side) ? NullKeys::ANYWHERE : NullKeys::NOWHERE;
	};
	const double best = std::min({copy_right, copy_left, colocate_both, move_right, move_left, move_both});
	if (best == IMPOSSIBLE) {
		return false;
	}
	const auto collocate_one_side = [&](Fragment &staying, Fragment &moving, JoinSide moving_side,
	                                    const vector<idx_t> &staying_keys, const vector<idx_t> &partner,
	                                    bool matches_deferred, DeferredPlan &partner_plan, DeferredPlan &one_plan,
	                                    const vector<idx_t> &one_cols, const vector<idx_t> &one_indices) {
		if (matches_deferred) {
			if (null_matches_for_side(staying.hash_columns, staying_keys)) {
				KeepNullKeysTogether(staying);
			}
			CommitDeferred(moving, partner_plan);
		} else if (!partner.empty()) {
			const bool used_null_matches = null_matches_for_side(staying.hash_columns, staying_keys);
			if (used_null_matches) {
				KeepNullKeysTogether(staying);
			}
			if (moving.hash_columns != partner) {
				moving = Repartition(moving, partner, null_keys(used_null_matches, moving_side));
			} else if (used_null_matches) {
				KeepNullKeysTogether(moving);
			}
		} else {
			const bool used_null_matches = null_matches_for(one_indices);
			CommitDeferred(staying, one_plan);
			moving = Repartition(moving, one_cols, null_keys(used_null_matches, moving_side));
		}
	};
	if (best == copy_right) {
		if (right.distribution != Distribution::REPLICATED) {
			right = cut_broadcast(right, orig_right_op, preserve_right, right_bytes);
		}
	} else if (best == copy_left) {
		if (left.distribution != Distribution::REPLICATED) {
			left = cut_broadcast(left, orig_left_op, preserve_left, left_bytes);
		}
	} else if (best == colocate_both) {
		CommitDeferred(left, both_left_plan);
		CommitDeferred(right, both_right_plan);
	} else if (best == move_right) {
		collocate_one_side(left, right, JoinSide::RIGHT, keys.left, right_partner, right_matches_left_deferred,
		                   right_partner_plan, one_left_plan, one_left_right_cols, one_left_indices);
	} else if (best == move_left) {
		collocate_one_side(right, left, JoinSide::LEFT, keys.right, left_partner, left_matches_right_deferred,
		                   left_partner_plan, one_right_plan, one_right_left_cols, one_right_indices);
	} else if (!keys.left.empty()) {
		if (!preferred_key_indices.empty()) {
			vector<idx_t> chosen_left;
			vector<idx_t> chosen_right;
			chosen_left.reserve(preferred_key_indices.size());
			chosen_right.reserve(preferred_key_indices.size());
			for (const auto idx : preferred_key_indices) {
				chosen_left.push_back(keys.left[idx]);
				chosen_right.push_back(keys.right[idx]);
			}
			const bool chosen_null_matches = null_matches_for(preferred_key_indices);
			left = Repartition(left, std::move(chosen_left), null_keys(chosen_null_matches, JoinSide::LEFT));
			right = Repartition(right, std::move(chosen_right), null_keys(chosen_null_matches, JoinSide::RIGHT));
		} else {
			left = Repartition(left, keys.left, null_keys(keys.null_matches, JoinSide::LEFT));
			right = Repartition(right, keys.right, null_keys(keys.null_matches, JoinSide::RIGHT));
		}
	} else {
		left = Repartition(left, keys.left_expressions, null_keys(keys.null_matches, JoinSide::LEFT));
		right = Repartition(right, keys.right_expressions, null_keys(keys.null_matches, JoinSide::RIGHT));
	}
	return true;
}

Fragment Fragmenter::PlaceUnion(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred) {
	// Every Worker has a part of each input, so that together they do not have the rows in the order of the inputs.
	const bool effective_order_matters = order_matters || require_insertion_order;
	const bool ordered = effective_order_matters && ShouldPreserveOrder(op);
	const bool has_fixed_union = effective_order_matters && PhysicalPlanGenerator::OrderPreservationRecursive(op) ==
	                                                            OrderPreservationType::FIXED_ORDER;
	idx_t first_fixed = op.children.size();
	if (has_fixed_union) {
		for (idx_t i = 0; i < op.children.size(); i++) {
			if (PhysicalPlanGenerator::OrderPreservationRecursive(op.children[i].get()) ==
			    OrderPreservationType::FIXED_ORDER) {
				first_fixed = i;
				break;
			}
		}
	}
	const bool saved_require = require_insertion_order;
	ScopedFlag scope(require_insertion_order, saved_require);
	vector<Fragment> children;
	children.reserve(op.children.size());
	for (idx_t i = 0; i < op.children.size(); i++) {
		require_insertion_order = saved_require || (has_fixed_union && i < first_fixed);
		children.push_back(PlaceChild(op, i, order_matters, preferred));
	}
	require_insertion_order = saved_require;
	const auto have = [&](Distribution distribution) {
		return std::any_of(children.begin(), children.end(),
		                   [&](const Fragment &child) { return child.distribution == distribution; });
	};
	const bool runs_on_workers = std::all_of(children.begin(), children.end(),
	                                         [](const Fragment &child) { return child.coordinator_only.empty(); });
	const bool partitioned = have(Distribution::PARTITIONED);
	if (partitioned ? ordered || !runs_on_workers : have(Distribution::SINGLE)) {
		return PlaceOnOne(op, std::move(children), order_matters);
	}
	if (partitioned) {
		const auto *dp_decision = dp_plan.FindOpDecision(op);
		const bool dp_forced_union = dp_decision && !dp_decision->union_target_hash.empty();
		vector<idx_t> target_hash = dp_forced_union ? dp_decision->union_target_hash : vector<idx_t>();
		if (target_hash.empty() && !preferred.empty()) {
			for (const auto &child : children) {
				if (child.distribution == Distribution::PARTITIONED && !child.hash_columns.empty() &&
				    std::all_of(child.hash_columns.begin(), child.hash_columns.end(), [&](idx_t col) {
					    return std::find(preferred.begin(), preferred.end(), col) != preferred.end();
				    })) {
					target_hash = child.hash_columns;
					break;
				}
			}
		}
		if (!target_hash.empty() &&
		    !std::all_of(target_hash.begin(), target_hash.end(), [&](idx_t col) { return col < op.types.size(); })) {
			target_hash.clear();
		}
		for (idx_t i = 0; i < children.size(); i++) {
			auto &child = children[i];
			// One Worker has the rows, or adds them. The others can do their part of the work on them.
			const bool spread = child.distribution != Distribution::PARTITIONED;
			// DuckDB may start an input only when the ones before it have ended, and these may wait until somebody
			// reads their rows. A stage of its own reads the rows of the Coordinator without waiting for that.
			const bool reads_from_coordinator =
			    i > 0 && std::any_of(child.inputs.begin(), child.inputs.end(),
			                         [&](uint32_t input) { return plan.IsRunByCoordinator(input); });
			if (!target_hash.empty() && child.hash_columns != target_hash &&
			    (spread || reads_from_coordinator || dp_forced_union)) {
				child = Repartition(child, target_hash, NullKeys::TOGETHER);
			} else if (spread || reads_from_coordinator) {
				child = Repartition(child, vector<idx_t>());
			}
		}
	}
	const auto &first = children[0];
	Fragment result(op, first.distribution);
	result.hash_columns = first.hash_columns;
	for (idx_t i = 0; i < children.size(); i++) {
		Attach(op.children[i], children[i]);
		result.inputs.insert(result.inputs.end(), children[i].inputs.begin(), children[i].inputs.end());
		if (children[i].hash_columns != result.hash_columns) {
			result.hash_columns.clear();
		}
	}
	// If every child is an uncut deferred Hive scan (or union of them) with common partition columns, combine them so
	// an operator above the UNION ALL can partition all scans together.
	if (partitioned && result.hash_columns.empty() &&
	    std::all_of(children.begin(), children.end(), [](const Fragment &child) {
		    return child.hash_columns.empty() && !child.deferred_scans.empty();
	    })) {
		vector<pair<idx_t, idx_t>> common_cols;
		for (idx_t col = 0; col < op.types.size(); col++) {
			if (std::all_of(children.begin(), children.end(),
			                [col](const Fragment &child) { return HasDeferredColumn(child, col); })) {
				common_cols.emplace_back(col, col);
			}
		}
		if (!common_cols.empty()) {
			for (const auto &child : children) {
				auto filtered = RemapDeferredScans(child.deferred_scans, common_cols);
				result.deferred_scans.insert(result.deferred_scans.end(), std::make_move_iterator(filtered.begin()),
				                             std::make_move_iterator(filtered.end()));
			}
		}
	}
	return result;
}

Fragment Fragmenter::PlaceAggregate(PhysicalOperator &op, const vector<idx_t> &preferred) {
	const auto *dp_decision = dp_plan.FindOpDecision(op);
	const bool use_dp_pref = dp_decision && !dp_decision->preferred_hash_columns.empty() &&
	                         (preferred.empty() || !IsColumnSubset(preferred, dp_decision->preferred_hash_columns));
	const auto &effective_preferred = use_dp_pref ? dp_decision->preferred_hash_columns : preferred;
	vector<idx_t> child_preferred;
	if (op.type == PhysicalOperatorType::PARTITIONED_AGGREGATE) {
		child_preferred = GetBoundRefColumns(op.Cast<PhysicalPartitionedAggregate>().groups);
	} else if (op.type != PhysicalOperatorType::UNGROUPED_AGGREGATE) {
		const auto aggregation = DescribeAggregation(op);
		if (aggregation.grouping_sets.empty()) {
			child_preferred = GetBoundRefColumns(aggregation.groups);
		}
	}
	const auto &child_op = op.children[0].get();
	if (!child_preferred.empty() && !effective_preferred.empty()) {
		vector<idx_t> narrowed;
		for (const auto out_col : effective_preferred) {
			if (out_col < child_preferred.size()) {
				const idx_t col = child_preferred[out_col];
				if (!ContainsColumn(narrowed, col)) {
					narrowed.push_back(col);
				}
			}
		}
		if (!narrowed.empty() && !AreAllLowCardinality(child_op, narrowed)) {
			child_preferred = std::move(narrowed);
		}
	}
	if (AreAllLowCardinality(child_op, child_preferred)) {
		child_preferred.clear();
	}
	bool order_matters = NeedsOrderedInput(op, 0, false);
	if (order_matters) {
		// DuckDB says so for most aggregates without groups, if only because of the last digits of a sum. Its threads
		// do not keep the order either. So it counts if the rows have to move in any case, as for list, but does not
		// keep the Workers from aggregating them.
		const auto aggregation = DescribeAggregation(op);
		TwoStageAggregate split;
		order_matters =
		    !TrySplitAggregate(context, aggregation.groups, aggregation.aggregates, aggregation.filter_columns, split);
	}
	Fragment child = [&]() {
		ScopedFlag scope(require_insertion_order, false);
		return Place(op.children[0].get(), order_matters, child_preferred);
	}();
	const bool reads_scan_directly = child.distribution == Distribution::SINGLE && child.inputs.empty();
	if (op.type == PhysicalOperatorType::PARTITIONED_AGGREGATE && !reads_scan_directly) {
		auto result = PlaceAggregate(MakeHashAggregate(op.Cast<PhysicalPartitionedAggregate>()), std::move(child),
		                             child_preferred, effective_preferred);
		result.preserves_insertion_order = true;
		return result;
	}
	return PlaceAggregate(op, std::move(child), child_preferred, effective_preferred);
}

PhysicalOperator &Fragmenter::MakeHashAggregate(const PhysicalPartitionedAggregate &op) {
	auto &result = physical_plan.Make<PhysicalHashAggregate>(
	    context, op.types, CopyExpressions(op.aggregates), CopyExpressions(op.groups), vector<GroupingSet>(),
	    vector<unsafe_vector<ProjectionIndex>>(), op.estimated_cardinality, TupleDataValidityType::CAN_HAVE_NULL_VALUES,
	    TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	result.children.push_back(op.children[0]);
	operator_row_bytes[&result] = EstimateRowBytes(op);
	operator_low_card_cols[&result] = GetLowCardinalityColumns(op);
	return result;
}

Fragment Fragmenter::PlaceAggregate(PhysicalOperator &op, Fragment child, const vector<idx_t> &preferred_groups,
                                    const vector<idx_t> &preferred_out) {
	if (!FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	const auto aggregation = DescribeAggregation(op);
	// Pure DISTINCT / GROUP BY deduplication (no aggregate functions) over a REPLICATED input is deterministic and
	// keeps REPLICATED on every Worker with zero exchange (e.g., IN (SELECT k FROM replicated_cte)).
	if (child.distribution == Distribution::REPLICATED && aggregation.aggregates.empty() && !IsVolatile(op)) {
		Attach(op.children[0], child);
		child.root = op;
		child.hash_columns.clear();
		child.fixed_order = false;
		child.preserves_insertion_order = false;
		return child;
	}
	if (child.distribution != Distribution::PARTITIONED) {
		return PlaceOnOne(op, {child}, false);
	}
	const auto group_columns =
	    aggregation.grouping_sets.empty() ? GetBoundRefColumns(aggregation.groups) : vector<idx_t>();
	const auto groups = Range(aggregation.groups.size());
	const auto make_aggregate = [&](const vector<LogicalType> &types, vector<unique_ptr<Expression>> aggregates,
	                                vector<unique_ptr<Expression>> group_expressions, bool with_grouping_sets,
	                                const Fragment &input) -> PhysicalOperator & {
		auto &result =
		    aggregation.groups.empty() && aggregation.grouping_sets.empty()
		        ? physical_plan.Make<PhysicalUngroupedAggregate>(types, std::move(aggregates), op.estimated_cardinality,
		                                                         TupleDataValidityType::CAN_HAVE_NULL_VALUES)
		        : physical_plan.Make<PhysicalHashAggregate>(
		              context, types, std::move(aggregates), std::move(group_expressions),
		              with_grouping_sets ? aggregation.grouping_sets : vector<GroupingSet>(),
		              with_grouping_sets ? aggregation.grouping_functions : vector<unsafe_vector<ProjectionIndex>>(),
		              op.estimated_cardinality, aggregation.group_validity,
		              TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		result.children.push_back(input.root);
		return result;
	};

	// All rows of a group are on one Worker already if the input is partitioned by some of the groups, or its
	// Hive-partitioned file scan(s) can divide cleanly by some of them.
	auto partitioned_groups = MapColumns(child.hash_columns, group_columns, groups);
	if (partitioned_groups.empty() && !group_columns.empty() &&
	    TryCommitDeferredSubset(child, group_columns, preferred_groups)) {
		partitioned_groups = MapColumns(child.hash_columns, group_columns, groups);
	}
	TwoStageAggregate split;
	if (partitioned_groups.empty() &&
	    TrySplitAggregate(context, aggregation.groups, aggregation.aggregates, aggregation.filter_columns, split)) {
		// Does not look at the estimated number of groups: files have no distinct counts, so it is often the number of
		// rows. A first stage that reduces nothing is cheap compared with a needless exchange of all rows.
		child.root = make_aggregate(split.types, std::move(split.export_states), CopyExpressions(aggregation.groups),
		                            false, child);
		child.hash_columns.clear();
		vector<idx_t> repart_groups;
		if (aggregation.grouping_sets.empty()) {
			repart_groups = groups;
		} else if (!aggregation.groups.empty()) {
			// When every grouping set shares a non-empty key intersection (e.g. GROUP BY k, ROLLUP(a, b)), partial
			// states can repartition in parallel on that common intersection instead of gathering to one Worker.
			for (const auto idx : aggregation.grouping_sets[0]) {
				const idx_t col = idx;
				if (col >= aggregation.groups.size()) {
					continue;
				}
				const bool in_all = std::all_of(aggregation.grouping_sets.begin() + 1, aggregation.grouping_sets.end(),
				                                [&](const GroupingSet &gs) { return gs.count(idx) > 0; });
				if (in_all) {
					repart_groups.push_back(col);
				}
			}
			if (AreAllLowCardinality(op, repart_groups)) {
				repart_groups.clear();
			}
		}
		if (!repart_groups.empty() && !preferred_out.empty()) {
			vector<idx_t> narrowed;
			for (const auto out_col : preferred_out) {
				if (ContainsColumn(repart_groups, out_col) && !ContainsColumn(narrowed, out_col)) {
					narrowed.push_back(out_col);
				}
			}
			if (!narrowed.empty() && !AreAllLowCardinality(op, narrowed)) {
				repart_groups = std::move(narrowed);
			}
		}
		auto states = repart_groups.empty() ? CutStage(child, ExchangeKind::GATHER) : Repartition(child, repart_groups);
		if (!states.inputs.empty()) {
			plan.stages[states.inputs.back()].is_partial_aggregate = true;
		}
		// Enable streaming adaptive partial aggregation on single-grouping-set 2-stage grouped aggregates only when
		// estimated input rows exceed one sampling window per Worker so small aggregates keep native cross-task merge.
		const idx_t input_est = op.children[0].get().estimated_cardinality;
		if (!repart_groups.empty() && aggregation.grouping_sets.empty() && !aggregation.groups.empty() &&
		    !states.inputs.empty() && input_est >= AdaptivePartialAggregate::SAMPLE_ROWS * plan.workers.size()) {
			auto &partial_ex = plan.exchanges[states.inputs.back()];
			if (partial_ex.kind == ExchangeKind::REPARTITION && !partial_ex.ordered) {
				partial_ex.adaptive_partial_agg = true;
			}
		}
		for (idx_t i = 0; i < aggregation.grouping_functions.size(); i++) {
			split.results.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, split.types.size()));
			split.types.push_back(LogicalType::BIGINT);
		}
		states.root =
		    make_aggregate(split.types, std::move(split.combine_states), std::move(split.groups), true, states);
		auto &results =
		    physical_plan.Make<PhysicalProjection>(op.types, std::move(split.results), op.estimated_cardinality);
		results.children.push_back(states.root);
		states.root = results;
		return states;
	}
	if (group_columns.empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	if (partitioned_groups.empty()) {
		vector<idx_t> target_cols = group_columns;
		if (!preferred_out.empty()) {
			vector<idx_t> narrow_in;
			for (const auto out_col : preferred_out) {
				if (out_col < group_columns.size() &&
				    std::find(narrow_in.begin(), narrow_in.end(), group_columns[out_col]) == narrow_in.end()) {
					narrow_in.push_back(group_columns[out_col]);
				}
			}
			if (!narrow_in.empty() && !AreAllLowCardinality(child.root.get(), narrow_in)) {
				target_cols = std::move(narrow_in);
			}
		}
		child = Repartition(child, std::move(target_cols));
		partitioned_groups = MapColumns(child.hash_columns, group_columns, groups);
	}
	KeepNullKeysTogether(child);
	Attach(op.children[0], child);
	child.root = op;
	child.hash_columns = partitioned_groups.empty() ? groups : partitioned_groups;
	child.fixed_order = false;
	child.preserves_insertion_order = false;
	return child;
}

Fragment Fragmenter::PlaceLimitedDistinct(PhysicalLimitedDistinct &op) {
	auto child = PlaceChild(op, 0, false);
	if (child.distribution != Distribution::PARTITIONED || !op.aggregates.empty() ||
	    !FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	// Every Worker sends as many groups as the result needs, or all that it has.
	Attach(op.children[0], child);
	vector<unique_ptr<Expression>> groups;
	for (const auto &type : op.types) {
		groups.push_back(make_uniq<BoundReferenceExpression>(type, groups.size()));
	}
	auto &result = physical_plan.Make<PhysicalLimitedDistinct>(
	    op.types, std::move(groups), vector<unique_ptr<Expression>>(), op.limit, op.estimated_cardinality);
	result.children.push_back(op);
	child.root = op;
	return PlaceOnOne(result, {child}, false);
}

Fragment Fragmenter::PlaceOrder(PhysicalOrder &op) {
	auto child = PlaceChild(op, 0, false);
	if (child.distribution != Distribution::PARTITIONED || worker_count <= 1 || op.orders.empty() ||
	    !FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	const idx_t orig_cols = child.root.get().types.size();
	vector<BoundOrderByNode> rewritten_orders;
	bool added_key_columns = false;
	child = CutRangeStage(std::move(child), op.orders, /*preserve_peers=*/false, rewritten_orders, added_key_columns);
	if (added_key_columns) {
		changes.Set(op.orders, std::move(rewritten_orders));
		if (op.projections.empty()) {
			changes.Set(op.projections, Range(orig_cols));
		}
	}
	Attach(op.children[0], child);
	child.root = op;
	child.hash_columns.clear();
	child.fixed_order = true;
	return child;
}

Fragment Fragmenter::PlaceTopN(PhysicalTopN &op) {
	auto child = PlaceChild(op, 0, false);
	if (child.distribution == Distribution::PARTITIONED && FindWorkerObstacle(context, op).empty() &&
	    op.limit <= NumericLimits<idx_t>::Maximum() - op.offset) {
		// Every Worker sends only the rows that can be in the result.
		const idx_t limit = op.limit + op.offset;
		vector<BoundOrderByNode> orders;
		for (const auto &order : op.orders) {
			orders.push_back(order.Copy());
		}
		auto &first = physical_plan.Make<PhysicalTopN>(op.types, std::move(orders), limit, idx_t(0), op.dynamic_filter,
		                                               MinValue(limit, child.root.get().estimated_cardinality));
		first.children.push_back(child.root);
		child.root = first;
	}
	return PlaceOnOne(op, {child}, false);
}

Fragment Fragmenter::PlaceLimit(PhysicalOperator &op, const BoundLimitNode &limit, const BoundLimitNode &offset,
                                bool order_matters) {
	// Each thread keeps this many rows if their order counts. DuckDB has the same limit.
	constexpr idx_t MAX_ORDERED_ROWS = 10000;
	auto child = PlaceChild(op, 0, order_matters);
	const bool has_offset = offset.Type() != LimitNodeType::UNSET;
	if (child.distribution != Distribution::PARTITIONED || limit.Type() != LimitNodeType::CONSTANT_VALUE ||
	    (has_offset && offset.Type() != LimitNodeType::CONSTANT_VALUE)) {
		return PlaceOnOne(op, {child}, order_matters);
	}
	const idx_t limit_val = limit.GetConstantValue();
	const idx_t offset_val = has_offset ? offset.GetConstantValue() : 0;
	if (limit_val > PhysicalLimit::MAX_LIMIT_VALUE || offset_val > PhysicalLimit::MAX_LIMIT_VALUE - limit_val) {
		return PlaceOnOne(op, {child}, order_matters);
	}
	const idx_t rows = limit_val + offset_val;
	const bool ordered = NeedsOrderedInput(op, 0, order_matters) && (child.fixed_order || ShouldPreserveOrder(child));
	// PhysicalLimit requires every source in its pipeline to support batch index (e.g. a rewritten
	// PhysicalHashAggregate does not). Match DuckDB Core's LogicalLimit planning: emit PhysicalLimit only when
	// ordered && AllSourcesSupportBatchIndex(), and fall back to PhysicalStreamingLimit(..., parallel = !ordered).
	const bool use_parallel_ordered_limit =
	    ordered && rows <= MAX_ORDERED_ROWS && child.root.get().AllSourcesSupportBatchIndex();
	if (use_parallel_ordered_limit || !ordered || rows <= MAX_ORDERED_ROWS) {
		// Every Worker sends only rows that can be in the result.
		auto first_rows = BoundLimitNode::ConstantValue(NumericCast<int64_t>(rows));
		const auto cardinality = MinValue(rows, child.root.get().estimated_cardinality);
		auto &first = use_parallel_ordered_limit
		                  ? static_cast<PhysicalOperator &>(physical_plan.Make<PhysicalLimit>(
		                        op.types, std::move(first_rows), BoundLimitNode(), cardinality))
		                  : physical_plan.Make<PhysicalStreamingLimit>(op.types, std::move(first_rows),
		                                                               BoundLimitNode(), cardinality, !ordered);
		first.children.push_back(child.root);
		child.root = first;
		if (!ordered) {
			child.fixed_order = false;
		}
	}
	return PlaceOnOne(op, {child}, order_matters);
}

Fragment Fragmenter::PlaceWindow(PhysicalWindow &op, const vector<idx_t> &preferred) {
	const auto *dp_decision = dp_plan.FindOpDecision(op);
	const auto &effective_preferred =
	    (dp_decision && !dp_decision->preferred_hash_columns.empty()) ? dp_decision->preferred_hash_columns : preferred;
	vector<idx_t> child_preferred;
	if (!op.is_order_dependent && !op.select_list.empty()) {
		const auto &partitions = op.select_list[0]->Cast<BoundWindowExpression>().Partitions();
		if (!partitions.empty()) {
			auto partition_columns = GetBoundRefColumns(partitions);
			const auto &child_op = op.children[0].get();
			if (!partition_columns.empty() && !effective_preferred.empty()) {
				vector<idx_t> narrowed;
				for (const auto col : effective_preferred) {
					if (ContainsColumn(partition_columns, col) && !ContainsColumn(narrowed, col)) {
						narrowed.push_back(col);
					}
				}
				if (!narrowed.empty() && !AreAllLowCardinality(child_op, narrowed)) {
					partition_columns = std::move(narrowed);
				}
			}
			if (!AreAllLowCardinality(child_op, partition_columns)) {
				child_preferred = std::move(partition_columns);
			}
		}
	}
	auto child = PlaceChild(op, 0, false, child_preferred);
	if (child.distribution != Distribution::PARTITIONED || !FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	bool all_unpartitioned = !op.select_list.empty();
	for (const auto &expression : op.select_list) {
		if (!expression->Cast<BoundWindowExpression>().Partitions().empty()) {
			all_unpartitioned = false;
			break;
		}
	}
	if (all_unpartitioned && worker_count > 1) {
		Fragment distributed(op);
		if (TryPlaceUnpartitionedWindow(op, op.select_list, /*is_streaming=*/false, child, distributed)) {
			return distributed;
		}
		return PlaceOnOne(op, {child}, false);
	}
	if (op.is_order_dependent) {
		return PlaceOnOne(op, {child}, false);
	}
	// DuckDB only puts windows with the same partitions into one operator.
	const auto &partitions = op.select_list[0]->Cast<BoundWindowExpression>().Partitions();
	if (partitions.empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	const auto partition_columns = GetBoundRefColumns(partitions);
	if (partition_columns.empty()) {
		vector<unique_ptr<Expression>> keys;
		for (const auto &partition : partitions) {
			keys.push_back(MakeHashKey(*partition));
		}
		child = Repartition(child, keys, NullKeys::TOGETHER);
	} else if (!IsPartitionedBy(child, partition_columns) &&
	           !TryCommitDeferredSubset(child, partition_columns, child_preferred)) {
		child = Repartition(child, child_preferred.empty() ? partition_columns : child_preferred);
	}
	KeepNullKeysTogether(child);
	Attach(op.children[0], child);
	// Strip inherited file-partition metadata both across exchanges and when DuckDB's window planner attached
	// partition_columns to a stacked PhysicalWindow whose pipeline source cannot supply them.
	if (!child.inputs.empty() || (op.partition_info.RequiresPartitionColumns() &&
	                              !AllSourcesSupportPartitioning(child.root.get(), op.partition_info))) {
		ForgetFilePartitions(op);
	}
	child.root = op;
	child.fixed_order = false;
	child.preserves_insertion_order = false;
	return child;
}

Fragment Fragmenter::PlaceStreamingWindow(PhysicalStreamingWindow &op) {
	auto child = PlaceChild(op, 0, true);
	if (child.distribution == Distribution::PARTITIONED && worker_count > 1 &&
	    FindWorkerObstacle(context, op).empty()) {
		Fragment distributed(op);
		if (TryPlaceUnpartitionedWindow(op, op.select_list, /*is_streaming=*/true, child, distributed)) {
			return distributed;
		}
	}
	return PlaceOnOne(op, {child}, true);
}

// Canonicalizes a remapped PARTITION_PATH expression identically to PartitionFileRequestBuilder::BuildDirectory
// (collapsing empty and "." segments so equivalent paths like "a//b", "a/./b", and "a/b/" hash to the same Worker
// and preserve single-node ClaimDirectory collision detection).
unique_ptr<Expression> NormalizePartitionPathHashExpr(ClientContext &context, unique_ptr<Expression> path_expr,
                                                      bool is_remote_target) {
	if (!path_expr) {
		return nullptr;
	}
	if (path_expr->GetReturnType().id() != LogicalTypeId::VARCHAR) {
		path_expr = BoundCastExpression::AddCastToType(context, std::move(path_expr), LogicalType::VARCHAR);
	}
	FunctionBinder binder(context);
	ErrorData err;
#ifdef _WIN32
	if (!is_remote_target) {
		vector<unique_ptr<Expression>> rep_args;
		rep_args.push_back(std::move(path_expr));
		rep_args.push_back(make_uniq<BoundConstantExpression>(Value("\\")));
		rep_args.push_back(make_uniq<BoundConstantExpression>(Value("/")));
		path_expr = binder.BindScalarFunction(DEFAULT_SCHEMA, "replace", std::move(rep_args), err);
		if (!path_expr || err.HasError()) {
			return nullptr;
		}
	}
#else
	(void)is_remote_target;
#endif
	vector<unique_ptr<Expression>> concat_args;
	concat_args.push_back(make_uniq<BoundConstantExpression>(Value("/")));
	concat_args.push_back(std::move(path_expr));
	concat_args.push_back(make_uniq<BoundConstantExpression>(Value("/")));
	auto wrapped = binder.BindScalarFunction(DEFAULT_SCHEMA, "concat", std::move(concat_args), err);
	if (!wrapped || err.HasError()) {
		return nullptr;
	}
	vector<unique_ptr<Expression>> regex_args;
	regex_args.push_back(std::move(wrapped));
	regex_args.push_back(make_uniq<BoundConstantExpression>(Value("/(?:\\./|/)+")));
	regex_args.push_back(make_uniq<BoundConstantExpression>(Value("/")));
	regex_args.push_back(make_uniq<BoundConstantExpression>(Value("g")));
	auto normalized = binder.BindScalarFunction(DEFAULT_SCHEMA, "regexp_replace", std::move(regex_args), err);
	if (!normalized || err.HasError()) {
		return nullptr;
	}
	return normalized;
}

Fragment Fragmenter::PlaceCopy(PhysicalCopyToFile &copy) {
	const bool can_distribute = CanDistributeCopy(context, copy);
	vector<idx_t> child_preferred;
	if (can_distribute && !copy.children.empty()) {
		child_preferred = GetCopyPartitionAlignmentColumns(copy, copy.children[0].get());
	}
	auto child = PlaceChild(copy, 0, false, child_preferred);
	const bool is_subclass = typeid(copy) != typeid(PhysicalCopyToFile);
	const bool is_deferred = IsDeferredCopy(copy);
	const bool is_remote_target =
	    !is_deferred && (FileSystem::IsRemoteFile(copy.file_path) || !Path::FromString(copy.file_path).IsLocal());
	// Local files that the statement reads are on storage that all Workers share. Then the directory may be too.
	const bool is_shared = is_deferred || is_remote_target || reads_local_files;
	if (child.distribution != Distribution::PARTITIONED || !is_shared || !can_distribute) {
		return PlaceOnOne(copy, {child}, false);
	}

	// Align partitioned writes so each output partition lands on a single Worker (eliminating W*P small-file
	// fragmentation and enabling exact per-partition sorting). When PARTITION_PATH is set, hash on the remapped path
	// expression so distinct partitions mapping to the same directory land on the same Worker and preserve
	// PartitionWriteManager::ClaimDirectory collision checks.
	bool partition_aligned = false;
	if (copy.partition_output && copy.partition_path_expression) {
		auto remapped_path = RemapPartitionPathExpression(copy, child.root.get());
		auto normalized_path = NormalizePartitionPathHashExpr(context, std::move(remapped_path), is_remote_target);
		if (!normalized_path) {
			return PlaceOnOne(copy, {child}, false);
		}
		vector<unique_ptr<Expression>> keys;
		keys.push_back(MakeHashKey(*normalized_path));
		child = Repartition(child, keys, NullKeys::TOGETHER);
		partition_aligned = true;
	} else {
		const auto align_cols = GetCopyPartitionAlignmentColumns(copy, child.root.get());
		if (!align_cols.empty()) {
			if (IsPartitionedBy(child, align_cols) || TryCommitDeferredSubset(child, align_cols, align_cols)) {
				KeepNullKeysTogether(child);
			} else {
				child = Repartition(child, align_cols, NullKeys::TOGETHER);
			}
			partition_aligned = true;
		}
	}

	const bool returns_file_stats =
	    GetCopyFunctionBaseReturnType(copy.return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;

	if (is_deferred) {
		auto &shell_copy = MakePlainCopyToFile(physical_plan, copy, child.root.get());
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(child.root.get(), scans);
		vector<DeferredCopyScanBinding> scan_bindings;
		for (auto &scan : scans) {
			const auto entry = scan_files.find(scan.get());
			if (entry == scan_files.end()) {
				continue;
			}
			const auto &lists = entry->second;
			if (lists.size() == 1) {
				for (const auto &file : lists[0]->GetAllFiles()) {
					RecordSecretTarget(file);
				}
			} else {
				for (idx_t worker = 0; worker < worker_count; worker++) {
					for (const auto &file : lists[worker]->GetAllFiles()) {
						RecordSecretTarget(file);
					}
				}
			}
			const auto frozen = frozen_scans.find(scan.get());
			scan_bindings.push_back(
			    {scan, lists, frozen != frozen_scans.end() ? make_uniq<FrozenSnapshotScan>(frozen->second) : nullptr});
		}

		Stage stage;
		stage.id = NumericCast<uint32_t>(plan.stages.size());
		stage.participants = Range(worker_count);
		stage.input_exchanges = RegisterInputExchanges(child.inputs, stage.participants);

		Exchange exchange;
		exchange.id = stage.id;
		exchange.kind = ExchangeKind::GATHER;
		exchange.producers = stage.participants;
		exchange.types = copy.types;

		auto &source = CreateExchangeSource(physical_plan, exchange, copy.estimated_cardinality);
		plan.stages.push_back(std::move(stage));
		plan.exchanges.push_back(std::move(exchange));
		stage_roots.push_back(shell_copy);
		RecordStageMetadata(shell_copy, &source);
		sources.push_back({source});

		const idx_t copy_index = plan.copy_targets.size();
		plan.copy_targets.push_back({string(), copy.overwrite_mode, string(), returns_file_stats,
		                             /*create_parents=*/true, /*materialized_empty_directory=*/false});
		plan.deferred_copies.push_back(make_shared_ptr<DeferredCopyPlan>(
		    stage.id, copy_index, copy, child.root.get(), partition_aligned ? copy.partition_columns : vector<idx_t>(),
		    partition_aligned && copy.partition_output, copy.return_type,
		    copy.partition_path_expression ? copy.partition_path_expression->Copy() : nullptr, reads_local_files,
		    std::move(scan_bindings)));

		auto &result =
		    physical_plan.Make<DistributedCopy>(copy, string(), copy_index, /*deferred=*/true).Cast<DistributedCopy>();
		distributed_copies.push_back(result);
		result.children.push_back(source);
		Fragment rest(result);
		rest.inputs = {stage.id};
		rest.coordinator_only = "only the Coordinator can finish a COPY";
		return rest;
	}

	LocalFileSystem local_fs;
	const string resolved_path = is_remote_target
	                                 ? copy.file_path
	                                 : local_fs.MakePathAbsolute(copy.file_path, ClientData::Get(context).file_opener);
	// Tag non-UUID patterns, DuckDB's default APPEND pattern ("{uuid}" with no literal prefix/suffix), and every
	// lakehouse/stats/subclass write (which shares a table data/ directory with committed historical snapshots) so
	// failure cleanup never trusts untagged FILE_CREATED paths or touches pre-existing table files.
	const bool is_default_append_pattern =
	    copy.overwrite_mode == CopyOverwriteMode::COPY_APPEND && copy.filename_pattern.HasUUID() &&
	    copy.filename_pattern.SerializeSegments().empty() && copy.filename_pattern.SerializeBase().empty();
	string file_tag;
	auto tagged_pattern = copy.filename_pattern;
	if (!copy.filename_pattern.HasUUID() || is_default_append_pattern || returns_file_stats || is_subclass) {
		file_tag = UUID::ToString(UUID::GenerateRandomUUID());
		tagged_pattern = TagCopyFilenamePattern(copy.filename_pattern, file_tag);
	}

	const idx_t copy_index = plan.copy_targets.size();
	plan.copy_targets.push_back({resolved_path, copy.overwrite_mode, file_tag, returns_file_stats,
	                             /*create_parents=*/is_subclass, /*materialized_empty_directory=*/false});

	auto &result =
	    physical_plan.Make<DistributedCopy>(copy, file_tag, copy_index, /*deferred=*/false).Cast<DistributedCopy>();
	distributed_copies.push_back(result);

	Fragment reports(result);
	if (is_subclass) {
		// Mirror lakehouse subclasses into a plain PhysicalCopyToFile so Core's exact-type codec serializes it cleanly
		// while leaving the original subclass instance untouched.
		D_ASSERT(returns_file_stats);
		auto &plain = MakePlainCopyToFile(physical_plan, copy, child.root.get());
		plain.file_path = resolved_path;
		plain.filename_pattern = std::move(tagged_pattern);
		plain.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;
		// Borrow bind_data strictly during CutStage/EncodePlans and restore unconditionally on exit.
		struct ScopedBindDataBorrow {
			unique_ptr<FunctionData> &from;
			unique_ptr<FunctionData> &to;
			ScopedBindDataBorrow(unique_ptr<FunctionData> &from_p, unique_ptr<FunctionData> &to_p)
			    : from(from_p), to(to_p) {
				to = std::move(from);
			}
			~ScopedBindDataBorrow() {
				from = std::move(to);
			}
		};
		ScopedBindDataBorrow borrow(copy.bind_data, plain.bind_data);
		child.root = plain;
		reports = CutStage(child, ExchangeKind::GATHER);
	} else {
		Attach(copy.children[0], child);
		if (!is_remote_target) {
			changes.Set(copy.file_path, resolved_path);
		}
		changes.Set(copy.filename_pattern, std::move(tagged_pattern));
		// The Coordinator has checked the directory, and other Workers may already have written to it.
		changes.Set(copy.overwrite_mode, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
		if (!returns_file_stats) {
			changes.Set(copy.return_type, CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST);
			// one report from each Worker
			changes.Set(copy.types, DistributedCopy::ReportTypes());
			changes.Set(copy.estimated_cardinality, worker_count);
		}
		child.root = copy;
		reports = CutStage(child, ExchangeKind::GATHER);
	}
	result.children.push_back(reports.root);
	Fragment rest(result);
	rest.inputs = reports.inputs;
	rest.coordinator_only = "only the Coordinator can finish a COPY";
	return rest;
}

void Fragmenter::Gather(Fragment &fragment, bool ordered) {
	const bool restore_insertion_order =
	    ordered && fragment.preserves_insertion_order && ShouldPreserveOrder(fragment) &&
	    PhysicalPlanGenerator::OrderPreservationRecursive(fragment.root) == OrderPreservationType::NO_ORDER;
	if (restore_insertion_order && !fragment.coordinator_only.empty()) {
		auto &barrier = physical_plan.Make<InsertionOrderBarrier>(fragment.root);
		fragment.root = barrier;
		fragment.preserves_insertion_order = false;
	} else if (fragment.distribution == Distribution::PARTITIONED ||
	           (fragment.distribution == Distribution::REPLICATED && !fragment.inputs.empty()) ||
	           restore_insertion_order) {
		Exchange exchange;
		const bool keep_fixed = ordered && fragment.fixed_order;
		exchange.ordered = keep_fixed || (ordered && ShouldPreserveOrder(fragment));
		exchange.fixed_order = keep_fixed;
		fragment = CutStage(fragment, std::move(exchange));
	}
	// Any participant has all rows of a REPLICATED fragment.
	fragment.distribution = Distribution::SINGLE;
}

void Fragmenter::KeepNullKeysTogether(const Fragment &fragment) {
	// Walk backwards through MATERIALIZED exchanges so hash partitioning preserved across a CTE or Class A/B window
	// still promotes upstream REPARTITION NullKeys::ANYWHERE to TOGETHER.
	vector<uint32_t> pending = fragment.inputs;
	unordered_set<uint32_t> visited;
	while (!pending.empty()) {
		const auto input = pending.back();
		pending.pop_back();
		if (!visited.insert(input).second) {
			continue;
		}
		auto &exchange = plan.exchanges[input];
		if (exchange.null_keys == NullKeys::ANYWHERE) {
			exchange.null_keys = NullKeys::TOGETHER;
		}
		if (exchange.kind == ExchangeKind::MATERIALIZED) {
			for (const auto upstream : plan.stages[input].input_exchanges) {
				pending.push_back(upstream);
			}
		}
	}
}

void Fragmenter::AddConsumers(uint32_t exchange_id, const vector<idx_t> &participants) {
	auto &exchange = plan.exchanges[exchange_id];
	if (exchange.kind == ExchangeKind::MATERIALIZED) {
		for (const auto participant : participants) {
			const auto it = std::find(exchange.consumers.begin(), exchange.consumers.end(), participant);
			if (it == exchange.consumers.end()) {
				exchange.consumers.push_back(participant);
				exchange.reader_counts.push_back(1);
			} else {
				exchange.reader_counts[NumericCast<idx_t>(it - exchange.consumers.begin())]++;
			}
		}
		return;
	}
	exchange.consumers = participants;
}

vector<uint32_t> Fragmenter::RegisterInputExchanges(const vector<uint32_t> &inputs, const vector<idx_t> &participants) {
	vector<uint32_t> unique_inputs;
	for (const auto input : inputs) {
		AddConsumers(input, participants);
		if (std::find(unique_inputs.begin(), unique_inputs.end(), input) == unique_inputs.end()) {
			unique_inputs.push_back(input);
		}
	}
	return unique_inputs;
}

Fragment Fragmenter::Repartition(const Fragment &fragment, vector<idx_t> hash_columns, NullKeys null_keys) {
	Exchange exchange;
	exchange.kind = ExchangeKind::REPARTITION;
	exchange.hash_columns = std::move(hash_columns);
	exchange.null_keys = null_keys;
	return CutStage(fragment, std::move(exchange));
}

Fragment Fragmenter::Repartition(Fragment fragment, const vector<unique_ptr<Expression>> &keys, NullKeys null_keys) {
	auto &root = fragment.root.get();
	Exchange exchange;
	exchange.kind = ExchangeKind::REPARTITION;
	exchange.null_keys = null_keys;
	exchange.types = root.types;

	auto types = root.types;
	vector<unique_ptr<Expression>> columns;
	for (const auto &type : root.types) {
		columns.push_back(make_uniq<BoundReferenceExpression>(type, columns.size()));
	}
	for (const auto &key : keys) {
		exchange.hash_columns.push_back(columns.size());
		types.push_back(key->GetReturnType());
		columns.push_back(key->Copy());
	}
	auto &projection =
	    physical_plan.Make<PhysicalProjection>(std::move(types), std::move(columns), root.estimated_cardinality);
	projection.children.push_back(root);
	fragment.root = projection;
	auto result = CutStage(fragment, std::move(exchange));
	// The rows do not contain what they are partitioned by.
	result.hash_columns.clear();
	return result;
}

Fragment Fragmenter::CutStage(const Fragment &fragment, ExchangeKind kind) {
	Exchange exchange;
	exchange.kind = kind;
	return CutStage(fragment, std::move(exchange));
}

Fragment Fragmenter::CutStage(const Fragment &fragment, Exchange exchange) {
	auto &root = fragment.root.get();
	Stage stage;
	stage.id = NumericCast<uint32_t>(plan.stages.size());
	if (!fragment.coordinator_only.empty()) {
		stage.participants = {plan.Coordinator()};
	} else if (fragment.distribution == Distribution::PARTITIONED) {
		stage.participants = Range(worker_count);
	} else {
		// The Workers take turns.
		stage.participants = {stage.id % worker_count};
	}
	stage.input_exchanges = RegisterInputExchanges(fragment.inputs, stage.participants);
	if (fragment.coordinator_only.empty()) {
		stage.plans = EncodePlans(root, stage.participants);
	}

	exchange.id = stage.id;
	exchange.producers = stage.participants;
	if (exchange.types.empty()) {
		exchange.types = root.types;
	}

	auto distribution = Distribution::SINGLE;
	if (exchange.kind != ExchangeKind::GATHER) {
		distribution = exchange.kind == ExchangeKind::BROADCAST ? Distribution::REPLICATED : Distribution::PARTITIONED;
	}
	auto &source = CreateExchangeSource(physical_plan, exchange, root.estimated_cardinality);
	Fragment result(source, distribution);
	result.hash_columns = exchange.hash_columns;
	result.inputs = {exchange.id};
	result.fixed_order = exchange.fixed_order;
	plan.stages.push_back(std::move(stage));
	plan.exchanges.push_back(std::move(exchange));
	stage_roots.push_back(root);
	RecordStageMetadata(root, &source);
	sources.push_back({source});
	return result;
}

uint32_t Fragmenter::CutMaterializedStage(const Fragment &fragment, bool ordered, bool fixed_order,
                                          const vector<LogicalType> *override_types, WindowPatchSpec window_patch,
                                          WindowHaloSpec window_halo) {
	auto &root = fragment.root.get();
	Stage stage;
	stage.id = NumericCast<uint32_t>(plan.stages.size());
	stage.participants = Range(worker_count);
	stage.input_exchanges = RegisterInputExchanges(fragment.inputs, stage.participants);
	stage.plans = EncodePlans(root, stage.participants);

	Exchange exchange;
	exchange.id = stage.id;
	exchange.kind = ExchangeKind::MATERIALIZED;
	exchange.ordered = ordered;
	exchange.fixed_order = fixed_order;
	exchange.window_patch = std::move(window_patch);
	exchange.window_halo = std::move(window_halo);
	exchange.types = override_types ? *override_types : root.types;
	exchange.producers = stage.participants;

	plan.stages.push_back(std::move(stage));
	plan.exchanges.push_back(std::move(exchange));
	stage_roots.push_back(root);
	RecordStageMetadata(root);
	sources.emplace_back();
	return stage.id;
}

uint32_t Fragmenter::CutReplicatedMaterializedStage(const Fragment &fragment, bool ordered, bool fixed_order) {
	auto &root = fragment.root.get();
	Stage stage;
	stage.id = NumericCast<uint32_t>(plan.stages.size());
	if (!fragment.coordinator_only.empty()) {
		stage.participants = {plan.Coordinator()};
	} else if (fragment.distribution == Distribution::PARTITIONED) {
		stage.participants = Range(worker_count);
	} else {
		stage.participants = {stage.id % worker_count};
	}
	stage.input_exchanges = RegisterInputExchanges(fragment.inputs, stage.participants);
	if (fragment.coordinator_only.empty()) {
		stage.plans = EncodePlans(root, stage.participants);
	}

	Exchange exchange;
	exchange.id = stage.id;
	exchange.kind = ExchangeKind::MATERIALIZED;
	exchange.replicated = true;
	exchange.ordered = ordered;
	exchange.fixed_order = fixed_order;
	exchange.types = root.types;
	exchange.producers = stage.participants;

	plan.stages.push_back(std::move(stage));
	plan.exchanges.push_back(std::move(exchange));
	stage_roots.push_back(root);
	RecordStageMetadata(root);
	sources.emplace_back();
	return stage.id;
}

Fragment Fragmenter::CreateMaterializedSource(uint32_t exchange_id, Distribution distribution,
                                              vector<idx_t> hash_columns, bool fixed_order, idx_t estimated_rows) {
	auto &source = CreateExchangeSource(physical_plan, plan.exchanges[exchange_id], estimated_rows);
	if (exchange_id < stage_row_bytes.size()) {
		operator_row_bytes[&source] = stage_row_bytes[exchange_id];
	}
	if (exchange_id < stage_low_card_cols.size()) {
		operator_low_card_cols[&source] = stage_low_card_cols[exchange_id];
	}
	sources[exchange_id].push_back(source);
	Fragment result(source, distribution);
	result.hash_columns = std::move(hash_columns);
	result.inputs = {exchange_id};
	result.fixed_order = fixed_order;
	return result;
}

double Fragmenter::EstimateRowBytes(const PhysicalOperator &op) const {
	const auto it = operator_row_bytes.find(&op);
	if (it != operator_row_bytes.end()) {
		return it->second;
	}
	return dp_plan.EstimateRowBytes(op);
}

double Fragmenter::EstimateOpBytes(const PhysicalOperator &op) const {
	return static_cast<double>(op.estimated_cardinality) * EstimateRowBytes(op);
}

double Fragmenter::EstimateStageBytes(idx_t stage_id) const {
	if (stage_id >= stage_roots.size()) {
		return 0.0;
	}
	const double row_bytes =
	    stage_id < stage_row_bytes.size() ? stage_row_bytes[stage_id] : EstimateRowBytes(stage_roots[stage_id].get());
	return static_cast<double>(stage_roots[stage_id].get().estimated_cardinality) * row_bytes;
}

vector<bool> Fragmenter::GetLowCardinalityColumns(const PhysicalOperator &op) const {
	const auto it = operator_low_card_cols.find(&op);
	if (it != operator_low_card_cols.end()) {
		return it->second;
	}
	const auto dp_it = dp_plan.op_low_card_cols.find(&op);
	if (dp_it != dp_plan.op_low_card_cols.end()) {
		return dp_it->second;
	}
	vector<bool> flags(op.types.size(), false);
	for (idx_t i = 0; i < op.types.size(); i++) {
		flags[i] = op.types[i].id() == LogicalTypeId::BOOLEAN;
	}
	return flags;
}

bool Fragmenter::AreAllLowCardinality(const PhysicalOperator &op, const vector<idx_t> &columns) const {
	if (columns.empty()) {
		return false;
	}
	const auto it = operator_low_card_cols.find(&op);
	if (it != operator_low_card_cols.end()) {
		return std::all_of(columns.begin(), columns.end(),
		                   [&](idx_t col) { return col < it->second.size() && it->second[col]; });
	}
	return dp_plan.AreAllLowCardinality(op, columns);
}

void Fragmenter::RecordStageMetadata(const PhysicalOperator &root, const PhysicalOperator *source) {
	const double row_bytes = EstimateRowBytes(root);
	auto low_card = GetLowCardinalityColumns(root);
	stage_row_bytes.push_back(row_bytes);
	if (source) {
		operator_row_bytes[source] = row_bytes;
		operator_low_card_cols[source] = low_card;
	}
	stage_low_card_cols.push_back(std::move(low_card));
}

Fragment Fragmenter::CutRangeStage(Fragment fragment, const vector<BoundOrderByNode> &orders, bool preserve_peers,
                                   vector<BoundOrderByNode> &rewritten_orders, bool &added_key_columns) {
	vector<RangeOrderKey> range_keys;
	range_keys.reserve(orders.size());
	rewritten_orders.clear();
	rewritten_orders.reserve(orders.size());

	added_key_columns = false;
	for (const auto &order : orders) {
		if (order.expression->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			added_key_columns = true;
			break;
		}
	}

	if (added_key_columns) {
		const auto &child_types = fragment.root.get().types;
		vector<LogicalType> proj_types = child_types;
		vector<unique_ptr<Expression>> select_list;
		select_list.reserve(child_types.size() + orders.size());
		for (idx_t c = 0; c < child_types.size(); c++) {
			select_list.push_back(make_uniq<BoundReferenceExpression>(child_types[c], c));
		}
		for (const auto &order : orders) {
			idx_t key_col = 0;
			if (order.expression->GetExpressionClass() == ExpressionClass::BOUND_REF) {
				key_col = order.expression->Cast<BoundReferenceExpression>().Index();
			} else {
				key_col = proj_types.size();
				proj_types.push_back(order.expression->GetReturnType());
				select_list.push_back(order.expression->Copy());
			}
			range_keys.push_back({key_col, order.type, order.null_order});
			rewritten_orders.emplace_back(
			    order.type, order.null_order,
			    make_uniq<BoundReferenceExpression>(order.expression->GetReturnType(), key_col));
		}
		auto &proj = physical_plan.Make<PhysicalProjection>(std::move(proj_types), std::move(select_list),
		                                                    fragment.root.get().estimated_cardinality);
		proj.children.push_back(fragment.root);
		fragment.root = proj;
	} else {
		for (const auto &order : orders) {
			const auto key_col = order.expression->Cast<BoundReferenceExpression>().Index();
			range_keys.push_back({key_col, order.type, order.null_order});
			rewritten_orders.push_back(order.Copy());
		}
	}

	auto &root = fragment.root.get();
	Stage stage;
	stage.id = NumericCast<uint32_t>(plan.stages.size());
	stage.participants = Range(worker_count);
	stage.input_exchanges = RegisterInputExchanges(fragment.inputs, stage.participants);
	stage.plans = EncodePlans(root, stage.participants);

	Exchange exchange;
	exchange.id = stage.id;
	exchange.kind = ExchangeKind::RANGE;
	exchange.range_keys = std::move(range_keys);
	exchange.preserve_peers = preserve_peers;
	exchange.ordered = false;
	exchange.fixed_order = false;
	exchange.types = root.types;
	exchange.producers = stage.participants;

	auto &source = CreateExchangeSource(physical_plan, exchange, root.estimated_cardinality);
	Fragment result(source, Distribution::PARTITIONED);
	result.inputs = {exchange.id};
	plan.stages.push_back(std::move(stage));
	plan.exchanges.push_back(std::move(exchange));
	stage_roots.push_back(root);
	RecordStageMetadata(root, &source);
	sources.push_back({source});
	return result;
}

vector<string> Fragmenter::EncodePlans(PhysicalOperator &root, const vector<idx_t> &participants) {
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(root, scans);
	// Record secret targets strictly from Worker stages so Coordinator-only remote scans never ship secrets.
	if (root.type == PhysicalOperatorType::COPY_TO_FILE) {
		const auto &copy = root.Cast<PhysicalCopyToFile>();
		if (FileSystem::IsRemoteFile(copy.file_path) || !Path::FromString(copy.file_path).IsLocal()) {
			RecordSecretTarget(OpenFileInfo(copy.file_path));
			const auto dir_probe = DirectorySecretProbeUri(copy.file_path);
			if (dir_probe != copy.file_path) {
				RecordSecretTarget(OpenFileInfo(dir_probe));
			}
		}
	}
	for (auto &scan : scans) {
		const auto entry = scan_files.find(scan.get());
		if (entry == scan_files.end()) {
			continue;
		}
		const auto &lists = entry->second;
		if (lists.size() == 1) {
			for (const auto &file : lists[0]->GetAllFiles()) {
				RecordSecretTarget(file);
			}
		} else {
			for (const auto participant : participants) {
				for (const auto &file : lists[participant]->GetAllFiles()) {
					RecordSecretTarget(file);
				}
			}
		}
	}
	vector<string> plans;
	for (const auto participant : participants) {
		// Until the plan of this participant is encoded
		PlanChanges files_of_participant;
		for (auto &scan : scans) {
			const auto entry = scan_files.find(scan.get());
			if (entry == scan_files.end()) {
				continue;
			}
			const auto &lists = entry->second;
			const auto &part_list = lists[lists.size() == 1 ? 0 : participant];
			const auto frozen = frozen_scans.find(scan.get());
			if (frozen != frozen_scans.end()) {
				files_of_participant.Set(scan.get().function, frozen->second.function);
				files_of_participant.Set(scan.get().bind_data, MakeSnapshotBindData(frozen->second, part_list));
				continue;
			}
			auto &data = scan.get().bind_data->Cast<MultiFileBindData>();
			files_of_participant.Set(data.file_list, part_list);
			files_of_participant.Set(data.initial_reader, shared_ptr<BaseFileReader>());
			files_of_participant.Set(data.union_readers, vector<shared_ptr<BaseUnionData>>());
		}
		plans.push_back(EncodePlan(context, root));
	}
	return plans;
}

void Fragmenter::ForgetFilePartitions(PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::WINDOW) {
		changes.Set(op.Cast<PhysicalWindow>().partition_info.partition_columns, {});
	} else if (op.type == PhysicalOperatorType::ASOF_JOIN) {
		changes.Set(op.Cast<PhysicalAsOfJoin>().partition_infos, {});
	}
}

void Fragmenter::Attach(reference<PhysicalOperator> &child, const Fragment &fragment) {
	if (!RefersToSameObject(child.get(), fragment.root.get())) {
		changes.Set(child, reference<PhysicalOperator>(fragment.root));
	}
}

} // namespace duckskein
} // namespace duckdb
