#include "duckskein/planning/physical_dp.hpp"

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_partitioned_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/join/physical_comparison_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/two_stage_aggregate.hpp"

#include <algorithm>
#include <limits>
#include <typeinfo>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_DP_REPLICATED_SCAN_ROWS = 1000;
constexpr idx_t MAX_INTERESTING_KEYSETS_PER_OP = 12;
constexpr double DP_IMPOSSIBLE = std::numeric_limits<double>::infinity();
constexpr double NARROW_SUBSET_EPSILON = 1e-6;

bool ContainsCol(const vector<idx_t> &cols, idx_t col) {
	return std::find(cols.begin(), cols.end(), col) != cols.end();
}

bool AreAllBooleanTypes(const vector<LogicalType> &types, const vector<idx_t> &cols) {
	return !cols.empty() && std::all_of(cols.begin(), cols.end(), [&](idx_t col) {
		return col < types.size() && types[col].id() == LogicalTypeId::BOOLEAN;
	});
}

vector<idx_t> DeduplicateCols(const vector<idx_t> &cols, idx_t max_col) {
	vector<idx_t> out;
	out.reserve(cols.size());
	for (const auto c : cols) {
		if (c < max_col && !ContainsCol(out, c)) {
			out.push_back(c);
		}
	}
	return out;
}

vector<idx_t> IntersectCols(const vector<idx_t> &a, const vector<idx_t> &b) {
	vector<idx_t> out;
	for (const auto c : a) {
		if (ContainsCol(b, c) && !ContainsCol(out, c)) {
			out.push_back(c);
		}
	}
	return out;
}

vector<idx_t> GetBoundRefColumns(const vector<unique_ptr<Expression>> &exprs) {
	vector<idx_t> cols;
	cols.reserve(exprs.size());
	for (const auto &expr : exprs) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return {};
		}
		cols.push_back(expr->Cast<BoundReferenceExpression>().Index());
	}
	return cols;
}

vector<idx_t> MapColumnsDP(const vector<idx_t> &cols, const vector<idx_t> &from, const vector<idx_t> &to) {
	vector<idx_t> out;
	out.reserve(cols.size());
	for (const auto c : cols) {
		const auto it = std::find(from.begin(), from.end(), c);
		if (it == from.end()) {
			return {};
		}
		out.push_back(to[NumericCast<idx_t>(it - from.begin())]);
	}
	return out;
}

vector<idx_t> MapProjectionPreferred(const PhysicalProjection &proj, const vector<idx_t> &preferred) {
	vector<idx_t> out;
	for (const auto out_col : preferred) {
		if (out_col < proj.select_list.size() &&
		    proj.select_list[out_col]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			const auto src = proj.select_list[out_col]->Cast<BoundReferenceExpression>().Index();
			if (!ContainsCol(out, src)) {
				out.push_back(src);
			}
		}
	}
	return out;
}

vector<idx_t> MapProjectionHashForward(const PhysicalProjection &proj, const vector<idx_t> &child_hash) {
	if (child_hash.empty()) {
		return {};
	}
	vector<idx_t> from;
	vector<idx_t> to;
	for (idx_t i = 0; i < proj.select_list.size(); i++) {
		if (proj.select_list[i]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			from.push_back(proj.select_list[i]->Cast<BoundReferenceExpression>().Index());
			to.push_back(i);
		}
	}
	return MapColumnsDP(child_hash, from, to);
}

struct DPJoinKeys {
	vector<idx_t> left;
	vector<idx_t> right;
	bool has_any = false;
};

JoinType GetDPJoinType(const PhysicalOperator &op) {
	return op.type == PhysicalOperatorType::CROSS_PRODUCT ? JoinType::INNER
	                                                      : static_cast<const PhysicalJoin &>(op).join_type;
}

DPJoinKeys ExtractDPJoinKeys(const PhysicalOperator &op) {
	DPJoinKeys result;
	if (op.type != PhysicalOperatorType::HASH_JOIN && op.type != PhysicalOperatorType::ASOF_JOIN) {
		return result;
	}
	if (GetDPJoinType(op) == JoinType::MARK) {
		return result;
	}
	const auto &conditions = static_cast<const PhysicalComparisonJoin &>(op).conditions;
	for (const auto &cond : conditions) {
		if (cond.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		    cond.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			continue;
		}
		result.has_any = true;
		const auto left = GetSourceColumn(cond.GetLHS());
		const auto right = GetSourceColumn(cond.GetRHS());
		if (left.IsValid() && right.IsValid() &&
		    HashAlike(op.children[0].get().types[left.GetIndex()], op.children[1].get().types[right.GetIndex()])) {
			result.left.push_back(left.GetIndex());
			result.right.push_back(right.GetIndex());
		}
	}
	return result;
}

vector<idx_t> MapPreferredToJoinSideDP(const PhysicalHashJoin &join, JoinSide side, const vector<idx_t> &preferred) {
	vector<idx_t> mapped;
	for (const auto out_col : preferred) {
		if (out_col >= join.types.size()) {
			continue;
		}
		const auto src = GetJoinColumn(join, out_col);
		if (src.side == side && src.column.IsValid() && !ContainsCol(mapped, src.column.GetIndex())) {
			mapped.push_back(src.column.GetIndex());
		}
	}
	return mapped;
}

vector<idx_t> MapJoinHashForward(const PhysicalHashJoin &join, JoinSide side, const vector<idx_t> &side_hash) {
	if (side_hash.empty()) {
		return {};
	}
	const auto other_side = side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
	if (!CanReplicate(join.join_type, other_side)) {
		return {};
	}
	vector<idx_t> from;
	vector<idx_t> to;
	for (idx_t i = 0; i < join.types.size(); i++) {
		const auto src = GetJoinColumn(join, i);
		if (src.side == side && src.column.IsValid()) {
			from.push_back(src.column.GetIndex());
			to.push_back(i);
		}
	}
	return MapColumnsDP(side_hash, from, to);
}

vector<idx_t> ExtractAggregateGroupColumns(const PhysicalOperator &op) {
	switch (op.type) {
	case PhysicalOperatorType::PARTITIONED_AGGREGATE:
		return GetBoundRefColumns(op.Cast<PhysicalPartitionedAggregate>().groups);
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
		return GetBoundRefColumns(op.Cast<PhysicalPerfectHashAggregate>().groups);
	case PhysicalOperatorType::HASH_GROUP_BY: {
		const auto &agg = op.Cast<PhysicalHashAggregate>();
		const auto &data = agg.grouped_aggregate_data;
		if (agg.grouping_sets.size() != 1 || agg.grouping_sets[0].size() != data.groups.size() ||
		    !data.grouping_functions.empty()) {
			return {};
		}
		return GetBoundRefColumns(data.groups);
	}
	default:
		return {};
	}
}

bool IsAggregateSplittable(ClientContext &context, const PhysicalOperator &op) {
	static const vector<unique_ptr<Expression>> NO_GROUPS;
	TwoStageAggregate split;
	try {
		switch (op.type) {
		case PhysicalOperatorType::UNGROUPED_AGGREGATE: {
			const auto &agg = op.Cast<PhysicalUngroupedAggregate>();
			return TrySplitAggregate(context, NO_GROUPS, agg.aggregates, {}, split);
		}
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
			const auto &agg = op.Cast<PhysicalPerfectHashAggregate>();
			return TrySplitAggregate(context, agg.groups, agg.aggregates, agg.filter_indexes, split);
		}
		case PhysicalOperatorType::PARTITIONED_AGGREGATE: {
			const auto &agg = op.Cast<PhysicalPartitionedAggregate>();
			return TrySplitAggregate(context, agg.groups, agg.aggregates, {}, split);
		}
		case PhysicalOperatorType::HASH_GROUP_BY: {
			const auto &agg = op.Cast<PhysicalHashAggregate>();
			return TrySplitAggregate(context, agg.grouped_aggregate_data.groups, agg.grouped_aggregate_data.aggregates,
			                         agg.filter_indexes, split);
		}
		default:
			return false;
		}
	} catch (const std::exception &) {
		return false;
	}
}

vector<idx_t> ExtractWindowPartitionColumns(const PhysicalWindow &window) {
	if (window.is_order_dependent || window.select_list.empty()) {
		return {};
	}
	const auto &partitions = window.select_list[0]->Cast<BoundWindowExpression>().Partitions();
	if (partitions.empty()) {
		return {};
	}
	return GetBoundRefColumns(partitions);
}

// Consumer demand record collected for each CTE_SCAN inside a PhysicalCTE's consumer subtree.
struct CTEConsumerDemand {
	vector<idx_t> demanded_hash_cols;
	double consumer_rows = 0.0;
	double consumer_bytes = 0.0;
	bool prefers_broadcast = false;
	bool requires_exact_key_order = false;
};

struct CTEDemandSummary {
	idx_t consumer_count = 0;
	idx_t broadcast_consumers = 0;
	bool any_order_sensitive = false;
	vector<CTEConsumerDemand> consumers;
};

// Pareto candidate computed at each physical operator during bottom-up DP.
struct DPCandidate {
	DistributionProperty prop;
	double cost = 0.0;
	// Indices into child DP candidate lists used to build this candidate.
	vector<idx_t> child_indices;
	OperatorDPDecision decision;
};

bool SubtreeReadsLocalFiles(const PhysicalOperator &root) {
	if (root.type == PhysicalOperatorType::TABLE_SCAN) {
		const auto &scan = root.Cast<PhysicalTableScan>();
		const auto *mf = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
		if (mf && mf->file_list) {
			for (const auto &file : mf->file_list->GetAllFiles()) {
				if (!FileSystem::IsRemoteFile(file.path) && Path::FromString(file.path).IsLocal()) {
					return true;
				}
			}
		}
	}
	for (const auto &child : root.children) {
		if (SubtreeReadsLocalFiles(child.get())) {
			return true;
		}
	}
	return false;
}

// Read-only analyzer state.
class PhysicalDPAnalyzer {
public:
	PhysicalDPAnalyzer(ClientContext &context_p, const DistributedCostModel &cost_model_p)
	    : context(context_p), cost_model(cost_model_p) {
	}

	PhysicalDPPlan Run(PhysicalOperator &root) {
		reads_local_files = SubtreeReadsLocalFiles(root);
		// Pass 1: Top-down demand analysis + global CTE optimization (handles arbitrarily nested CTEs in O(N)).
		CollectDemands(root, /*preferred=*/ {}, /*as_broadcast_side=*/false, /*in_secure_view=*/false,
		               /*order_matters=*/true);
		// Pass 2: Bottom-up multi-candidate DP across operators using the unified DistributedCostModel.
		BuildDP(root);
		// Pass 3: Top-down extraction of globally optimal per-operator decisions.
		ExtractBestPlan(root);
		return std::move(result);
	}

private:
	void AddInterestingKeyset(const PhysicalOperator &op, const vector<idx_t> &cols) {
		auto dedup = DeduplicateCols(cols, op.types.size());
		if (dedup.empty() || AreAllBooleanTypes(op.types, dedup)) {
			return;
		}
		auto &list = interesting_keysets[&op];
		if (list.size() >= MAX_INTERESTING_KEYSETS_PER_OP) {
			return;
		}
		if (std::find(list.begin(), list.end(), dedup) == list.end()) {
			list.push_back(std::move(dedup));
		}
	}

	bool IsEligibleSharedBroadcastSubtree(const PhysicalOperator &op, bool in_secure_view) const {
		if (in_secure_view || cost_model.WorkerCount() <= 1) {
			return false;
		}
		if (!cost_model.CanBroadcastBytes(EstimateBytes(op))) {
			return false;
		}
		const PhysicalOperator *cur = &op;
		idx_t depth = 0;
		while (true) {
			if (++depth > 16 || IsVolatile(*cur)) {
				return false;
			}
			switch (cur->type) {
			case PhysicalOperatorType::FILTER:
			case PhysicalOperatorType::PROJECTION:
				if (cur->children.size() != 1 || !FindWorkerObstacle(context, *cur).empty()) {
					return false;
				}
				cur = &cur->children[0].get();
				break;
			case PhysicalOperatorType::TABLE_SCAN: {
				const auto &scan = cur->Cast<PhysicalTableScan>();
				if (TryGetExchangeSource(scan) || (scan.dynamic_filters && scan.dynamic_filters->HasFilters())) {
					return false;
				}
				if (!TableFunctionMultiFileWrapper::CanSerializeBindData(scan.bind_data.get())) {
					return false;
				}
				if (!FindWorkerObstacle(context, scan).empty()) {
					return false;
				}
				// Tiny single-file scans (<= MAX_DP_REPLICATED_SCAN_ROWS) are already read locally on every Worker
				// with zero exchange; only share subtrees that would otherwise incur a network broadcast.
				const auto &mf = scan.bind_data->Cast<MultiFileBindData>();
				const auto files = mf.file_list ? mf.file_list->GetAllFiles() : vector<OpenFileInfo>();
				if (files.empty()) {
					return false;
				}
				const auto stats =
				    scan.function.cardinality ? scan.function.cardinality(context, scan.bind_data.get()) : nullptr;
				const idx_t base_rows = stats && stats->has_estimated_cardinality ? stats->estimated_cardinality
				                                                                  : scan.estimated_cardinality;
				if (files.size() <= 1 && base_rows <= MAX_DP_REPLICATED_SCAN_ROWS) {
					return false;
				}
				return true;
			}
			default:
				return false;
			}
		}
	}

	void RecordPotentialSharedBroadcast(PhysicalOperator &op, bool in_secure_view) {
		if (!IsEligibleSharedBroadcastSubtree(op, in_secure_view)) {
			return;
		}
		try {
			auto encoded = EncodePlan(context, op);
			if (encoded.empty()) {
				return;
			}
			result.shared_broadcast_counts[encoded]++;
			result.shared_broadcast_keys.emplace(&op, std::move(encoded));
		} catch (const std::exception &) {
		}
	}

	CTEDecision ChooseCTEDecision(const PhysicalCTE &cte, const CTEDemandSummary &summary) const {
		CTEDecision decision;
		decision.consumers_need_order = summary.any_order_sensitive;
		if (summary.consumer_count == 0 || cost_model.WorkerCount() <= 1) {
			return decision;
		}
		const auto &body = cte.children[0].get();
		const double body_rows = static_cast<double>(body.estimated_cardinality);
		const double body_bytes = EstimateBytes(body);
		const double single_repart = cost_model.RepartitionCost(body_rows, body_bytes);
		const double single_bcast = cost_model.WorkerBroadcastCost(body_rows, body_bytes);

		// Build candidate hash keysets from non-broadcast consumer demands plus pairwise intersections so a narrower
		// keyset can satisfy multiple consumers simultaneously (e.g. ROLLUP cascades and multi-way CTE self-joins).
		vector<vector<idx_t>> candidate_keys;
		const auto add_key = [&](vector<idx_t> key) {
			key = DeduplicateCols(key, body.types.size());
			if (key.empty() || AreAllBooleanTypes(body.types, key)) {
				return;
			}
			if (std::find(candidate_keys.begin(), candidate_keys.end(), key) == candidate_keys.end()) {
				candidate_keys.push_back(std::move(key));
			}
		};
		for (const auto &c : summary.consumers) {
			if (!c.prefers_broadcast) {
				add_key(c.demanded_hash_cols);
			}
		}
		const idx_t base_count = candidate_keys.size();
		for (idx_t i = 0; i < base_count && candidate_keys.size() < MAX_INTERESTING_KEYSETS_PER_OP; i++) {
			for (idx_t j = i + 1; j < base_count && candidate_keys.size() < MAX_INTERESTING_KEYSETS_PER_OP; j++) {
				add_key(IntersectCols(candidate_keys[i], candidate_keys[j]));
			}
		}

		// Score each candidate hash keyset by total consumer exchange cost saved. Broadcast consumers join against an
		// unpartitioned probe side, so hash-partitioning the CTE does NOT avoid their broadcast cost.
		vector<idx_t> best_key;
		double best_partitioned_consumer_cost = 0.0;
		for (const auto &c : summary.consumers) {
			if (c.prefers_broadcast) {
				best_partitioned_consumer_cost += single_bcast;
			} else if (!c.demanded_hash_cols.empty()) {
				best_partitioned_consumer_cost += single_repart;
			}
		}
		const double baseline_unaligned_cost = best_partitioned_consumer_cost;

		for (const auto &key : candidate_keys) {
			double consumer_cost = 0.0;
			for (const auto &c : summary.consumers) {
				if (c.prefers_broadcast) {
					consumer_cost += single_bcast;
					continue;
				}
				if (c.demanded_hash_cols.empty()) {
					continue;
				}
				const bool satisfied = std::all_of(key.begin(), key.end(),
				                                   [&](idx_t col) { return ContainsCol(c.demanded_hash_cols, col); });
				if (!satisfied) {
					consumer_cost += single_repart;
				}
			}
			if (consumer_cost < best_partitioned_consumer_cost - 1e-6 ||
			    (std::abs(consumer_cost - best_partitioned_consumer_cost) <= 1e-6 && !best_key.empty() &&
			     key.size() < best_key.size())) {
				best_partitioned_consumer_cost = consumer_cost;
				best_key = key;
			}
		}

		// Compare replicated MATERIALIZED (broadcast once, read locally by all consumers) against local MATERIALIZED
		// (possibly hash-aligned on `best_key`).
		const bool can_replicate = !cte.cte_body_has_side_effects && cost_model.CanBroadcastBytes(body_bytes) &&
		                           summary.broadcast_consumers >= 2;
		const double cost_partitioned =
		    cost_model.MaterializeLocalCost(body_rows, body_bytes) + best_partitioned_consumer_cost;
		if (can_replicate) {
			double replicated_consumer_cost = 0.0;
			for (const auto &c : summary.consumers) {
				if (!c.prefers_broadcast && !c.demanded_hash_cols.empty()) {
					replicated_consumer_cost += single_repart;
				}
			}
			const double cost_replicated =
			    cost_model.ReplicatedMaterializeCost(body_rows, body_bytes, /*from_coordinator=*/false) +
			    replicated_consumer_cost;
			if (cost_replicated < cost_partitioned) {
				decision.replicate = true;
				return decision;
			}
		}

		if (!best_key.empty()) {
			decision.target_hash_columns = best_key;
			// Enforce an explicit repartition before materializing if the savings across consumers exceed one shuffle
			// of the CTE body (e.g., ROLLUP cascades or a filtered scan CTE joined >= 2 times on the same key).
			const double saved = baseline_unaligned_cost - best_partitioned_consumer_cost;
			if (saved > single_repart) {
				decision.enforce_repartition = true;
			}
		}
		return decision;
	}

	void CollectDemands(PhysicalOperator &op, const vector<idx_t> &preferred, bool as_broadcast_side,
	                    bool in_secure_view, bool order_matters) {
		AddInterestingKeyset(op, preferred);
		const bool child_secure = in_secure_view || op.type == PhysicalOperatorType::SECURE_VIEW;
		switch (op.type) {
		case PhysicalOperatorType::CTE: {
			auto &cte = op.Cast<PhysicalCTE>();
			// Traverse consumer subtree FIRST so all CTE_SCAN demands (including transitive demands from enclosing
			// windows, aggregates, joins, and outer CTEs) are collected before deciding CTE distribution.
			const auto prev = cte_demands.find(cte.table_index);
			const bool had_prev = prev != cte_demands.end();
			CTEDemandSummary saved_prev = had_prev ? std::move(prev->second) : CTEDemandSummary {};
			cte_demands[cte.table_index] = CTEDemandSummary {};

			CollectDemands(cte.children[1].get(), preferred, as_broadcast_side, child_secure, order_matters);

			const auto summary = std::move(cte_demands[cte.table_index]);
			if (had_prev) {
				cte_demands[cte.table_index] = std::move(saved_prev);
			} else {
				cte_demands.erase(cte.table_index);
			}

			auto decision = ChooseCTEDecision(cte, summary);
			const auto body_pref = decision.target_hash_columns;
			const bool body_order = decision.consumers_need_order && cte.preserve_order;
			result.cte_decisions[&cte] = std::move(decision);

			CollectDemands(cte.children[0].get(), body_pref, /*as_broadcast_side=*/false, child_secure, body_order);
			return;
		}
		case PhysicalOperatorType::CTE_SCAN: {
			const auto &scan = op.Cast<PhysicalColumnDataScan>();
			const auto it = cte_demands.find(scan.cte_index);
			if (it != cte_demands.end()) {
				auto &summary = it->second;
				summary.consumer_count++;
				summary.any_order_sensitive |= order_matters;
				if (as_broadcast_side) {
					summary.broadcast_consumers++;
				}
				CTEConsumerDemand demand;
				demand.demanded_hash_cols = DeduplicateCols(preferred, scan.types.size());
				if (AreAllBooleanTypes(scan.types, demand.demanded_hash_cols)) {
					demand.demanded_hash_cols.clear();
				}
				demand.consumer_rows = static_cast<double>(scan.estimated_cardinality);
				demand.consumer_bytes = EstimateBytes(scan);
				demand.prefers_broadcast = as_broadcast_side;
				summary.consumers.push_back(std::move(demand));
			}
			return;
		}
		case PhysicalOperatorType::PROJECTION: {
			const auto &proj = op.Cast<PhysicalProjection>();
			auto child_pref = MapProjectionPreferred(proj, preferred);
			CollectDemands(op.children[0].get(), child_pref, as_broadcast_side, child_secure,
			               NeedsOrderedInput(op, 0, order_matters));
			return;
		}
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::SECURE_VIEW:
			CollectDemands(op.children[0].get(), preferred, as_broadcast_side, child_secure,
			               NeedsOrderedInput(op, 0, order_matters));
			return;
		case PhysicalOperatorType::UNION:
			for (idx_t c = 0; c < op.children.size(); c++) {
				CollectDemands(op.children[c].get(), preferred, /*as_broadcast_side=*/false, child_secure,
				               NeedsOrderedInput(op, c, order_matters));
			}
			return;
		case PhysicalOperatorType::HASH_GROUP_BY:
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
		case PhysicalOperatorType::PARTITIONED_AGGREGATE:
		case PhysicalOperatorType::UNGROUPED_AGGREGATE: {
			auto group_cols = ExtractAggregateGroupColumns(op);
			vector<idx_t> child_pref = group_cols;
			if (!group_cols.empty() && !preferred.empty()) {
				vector<idx_t> narrowed;
				for (const auto out_col : preferred) {
					if (out_col < group_cols.size() && !ContainsCol(narrowed, group_cols[out_col])) {
						narrowed.push_back(group_cols[out_col]);
					}
				}
				if (!narrowed.empty() && !AreAllBooleanTypes(op.children[0].get().types, narrowed)) {
					child_pref = std::move(narrowed);
				}
			}
			if (AreAllBooleanTypes(op.children[0].get().types, child_pref)) {
				child_pref.clear();
			}
			AddInterestingKeyset(op.children[0].get(), group_cols);
			const bool forward_bcast = as_broadcast_side && op.type == PhysicalOperatorType::HASH_GROUP_BY &&
			                           op.Cast<PhysicalHashAggregate>().grouped_aggregate_data.aggregates.empty() &&
			                           cost_model.CanBroadcastBytes(EstimateBytes(op.children[0].get()));
			const bool agg_needs_order = NeedsOrderedInput(op, 0, false) && !IsAggregateSplittable(context, op);
			CollectDemands(op.children[0].get(), child_pref, forward_bcast, child_secure, agg_needs_order);
			return;
		}
		case PhysicalOperatorType::WINDOW: {
			auto part_cols = ExtractWindowPartitionColumns(op.Cast<PhysicalWindow>());
			vector<idx_t> child_pref = part_cols;
			if (!part_cols.empty() && !preferred.empty()) {
				auto narrowed = IntersectCols(preferred, part_cols);
				if (!narrowed.empty() && !AreAllBooleanTypes(op.children[0].get().types, narrowed)) {
					child_pref = std::move(narrowed);
				}
			}
			if (AreAllBooleanTypes(op.children[0].get().types, child_pref)) {
				child_pref.clear();
			}
			AddInterestingKeyset(op.children[0].get(), part_cols);
			CollectDemands(op.children[0].get(), child_pref, /*as_broadcast_side=*/false, child_secure,
			               op.Cast<PhysicalWindow>().is_order_dependent);
			return;
		}
		case PhysicalOperatorType::ORDER_BY:
		case PhysicalOperatorType::TOP_N:
			CollectDemands(op.children[0].get(), /*preferred=*/ {}, /*as_broadcast_side=*/false, child_secure,
			               /*order_matters=*/false);
			return;
		case PhysicalOperatorType::HASH_JOIN:
		case PhysicalOperatorType::ASOF_JOIN:
		case PhysicalOperatorType::NESTED_LOOP_JOIN:
		case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
		case PhysicalOperatorType::IE_JOIN:
		case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
		case PhysicalOperatorType::CROSS_PRODUCT: {
			const auto type = GetDPJoinType(op);
			const auto keys = ExtractDPJoinKeys(op);
			const double left_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double right_rows = static_cast<double>(op.children[1].get().estimated_cardinality);
			const double left_bytes = EstimateBytes(op.children[0].get());
			const double right_bytes = EstimateBytes(op.children[1].get());

			const double bcast_right =
			    (CanReplicate(type, JoinSide::RIGHT) && (!keys.has_any || cost_model.CanBroadcastBytes(right_bytes)))
			        ? cost_model.WorkerBroadcastCost(right_rows, right_bytes)
			        : DP_IMPOSSIBLE;
			const double bcast_left =
			    (op.type != PhysicalOperatorType::ASOF_JOIN && CanReplicate(type, JoinSide::LEFT) &&
			     (!keys.has_any || cost_model.CanBroadcastBytes(left_bytes)))
			        ? cost_model.WorkerBroadcastCost(left_rows, left_bytes)
			        : DP_IMPOSSIBLE;
			const double repart_both = keys.has_any ? (cost_model.RepartitionCost(left_rows, left_bytes) +
			                                           cost_model.RepartitionCost(right_rows, right_bytes))
			                                        : DP_IMPOSSIBLE;

			const bool likely_bcast_right =
			    bcast_right < DP_IMPOSSIBLE && bcast_right <= bcast_left && bcast_right < repart_both;
			const bool likely_bcast_left =
			    !likely_bcast_right && bcast_left < DP_IMPOSSIBLE && bcast_left < repart_both;

			if (likely_bcast_right) {
				RecordPotentialSharedBroadcast(op.children[1].get(), child_secure);
			}
			if (likely_bcast_left) {
				RecordPotentialSharedBroadcast(op.children[0].get(), child_secure);
			}

			vector<idx_t> left_pref;
			vector<idx_t> right_pref;
			if (op.type == PhysicalOperatorType::HASH_JOIN) {
				const auto &hj = op.Cast<PhysicalHashJoin>();
				if (likely_bcast_right && !preferred.empty()) {
					left_pref = MapPreferredToJoinSideDP(hj, JoinSide::LEFT, preferred);
				}
				if (likely_bcast_left && !preferred.empty()) {
					right_pref = MapPreferredToJoinSideDP(hj, JoinSide::RIGHT, preferred);
				}
				// Try narrowing join keys to preferred output columns when hash-repartitioning.
				if (!preferred.empty() && !keys.left.empty() && left_pref.empty() && right_pref.empty()) {
					auto l_mapped = MapPreferredToJoinSideDP(hj, JoinSide::LEFT, preferred);
					auto r_mapped = MapPreferredToJoinSideDP(hj, JoinSide::RIGHT, preferred);
					vector<idx_t> chosen_left;
					vector<idx_t> chosen_right;
					for (idx_t i = 0; i < keys.left.size(); i++) {
						if (ContainsCol(l_mapped, keys.left[i]) || ContainsCol(r_mapped, keys.right[i])) {
							if (!ContainsCol(chosen_left, keys.left[i]) && !ContainsCol(chosen_right, keys.right[i])) {
								chosen_left.push_back(keys.left[i]);
								chosen_right.push_back(keys.right[i]);
							}
						}
					}
					if (!chosen_left.empty() && !AreAllBooleanTypes(op.children[0].get().types, chosen_left)) {
						left_pref = std::move(chosen_left);
						right_pref = std::move(chosen_right);
					}
				}
			}
			if (left_pref.empty() && !likely_bcast_left) {
				left_pref = keys.left;
			}
			if (right_pref.empty() && !likely_bcast_right) {
				right_pref = keys.right;
			}
			AddInterestingKeyset(op.children[0].get(), keys.left);
			AddInterestingKeyset(op.children[1].get(), keys.right);
			CollectDemands(op.children[0].get(), left_pref, likely_bcast_left, child_secure,
			               NeedsOrderedInput(op, 0, order_matters));
			CollectDemands(op.children[1].get(), right_pref, likely_bcast_right, child_secure,
			               NeedsOrderedInput(op, 1, order_matters));
			return;
		}
		case PhysicalOperatorType::COPY_TO_FILE: {
			if (op.children.empty()) {
				return;
			}
			const auto &copy = op.Cast<PhysicalCopyToFile>();
			vector<idx_t> child_pref;
			if (IsSharedCopyTarget(copy) && CanDistributeCopy(context, copy)) {
				child_pref = GetCopyPartitionAlignmentColumns(copy, op.children[0].get());
				if (!child_pref.empty()) {
					AddInterestingKeyset(op.children[0].get(), child_pref);
				}
			}
			CollectDemands(op.children[0].get(), child_pref, /*as_broadcast_side=*/false, child_secure,
			               NeedsOrderedInput(op, 0, order_matters));
			return;
		}
		default:
			for (idx_t c = 0; c < op.children.size(); c++) {
				CollectDemands(op.children[c].get(), /*preferred=*/ {}, /*as_broadcast_side=*/false, child_secure,
				               NeedsOrderedInput(op, c, order_matters));
			}
			return;
		}
	}

	// Partial-order Pareto dominance: `a` dominates `b` when `a` is no more expensive than `b` and satisfies every
	// physical distribution property that `b` satisfies (exact equality, or a specific HASH(K) dominating
	// PARTITIONED_ANY).
	static bool Dominates(const DPCandidate &a, const DPCandidate &b) {
		if (a.cost > b.cost) {
			return false;
		}
		if (a.prop == b.prop) {
			return true;
		}
		return a.prop.IsPartitioned() && !a.prop.hash_columns.empty() && b.prop.IsPartitioned() &&
		       b.prop.hash_columns.empty();
	}

	static void AddParetoCandidate(vector<DPCandidate> &candidates, DPCandidate cand) {
		for (const auto &existing : candidates) {
			if (Dominates(existing, cand)) {
				return;
			}
		}
		candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
		                                [&](const DPCandidate &existing) { return Dominates(cand, existing); }),
		                 candidates.end());
		candidates.push_back(std::move(cand));
	}

	const vector<DPCandidate> &BuildDP(PhysicalOperator &op) {
		const auto existing = dp_table.find(&op);
		if (existing != dp_table.end()) {
			return existing->second;
		}
		vector<DPCandidate> candidates;
		const double rows = static_cast<double>(op.estimated_cardinality);
		const double bytes = EstimateBytes(op);
		const bool worker_ok = FindWorkerObstacle(context, op).empty();

		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN: {
			const auto &scan = op.Cast<PhysicalTableScan>();
			if (!worker_ok) {
				AddParetoCandidate(candidates,
				                   {DistributionProperty {PhysicalDistKind::SINGLE_COORD, {}}, 0.0, {}, {}});
			} else {
				const auto *mf = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
				const auto files = mf && mf->file_list ? mf->file_list->GetAllFiles() : vector<OpenFileInfo>();
				const auto stats =
				    scan.function.cardinality ? scan.function.cardinality(context, scan.bind_data.get()) : nullptr;
				const idx_t base_rows = stats && stats->has_estimated_cardinality ? stats->estimated_cardinality
				                                                                  : scan.estimated_cardinality;
				if (files.size() <= 1 && base_rows <= MAX_DP_REPLICATED_SCAN_ROWS) {
					AddParetoCandidate(candidates,
					                   {DistributionProperty {PhysicalDistKind::REPLICATED, {}}, 0.0, {}, {}});
				} else {
					AddParetoCandidate(candidates,
					                   {DistributionProperty {PhysicalDistKind::PARTITIONED, {}}, 0.0, {}, {}});
				}
			}
			break;
		}
		case PhysicalOperatorType::COLUMN_DATA_SCAN:
		case PhysicalOperatorType::DUMMY_SCAN:
		case PhysicalOperatorType::EMPTY_RESULT: {
			const auto kind = worker_ok ? PhysicalDistKind::REPLICATED : PhysicalDistKind::SINGLE_COORD;
			AddParetoCandidate(candidates, {DistributionProperty {kind, {}}, 0.0, {}, {}});
			break;
		}
		case PhysicalOperatorType::CTE: {
			auto &cte = op.Cast<PhysicalCTE>();
			const auto &body_cands = BuildDP(cte.children[0].get());
			const auto *cte_dec = result.FindCTEDecision(cte);
			const double body_rows = static_cast<double>(cte.children[0].get().estimated_cardinality);
			const double body_bytes = EstimateBytes(cte.children[0].get());

			DistributionProperty cte_prop {PhysicalDistKind::SINGLE_COORD, {}};
			double best_body_cost = DP_IMPOSSIBLE;
			idx_t best_body_idx = 0;

			if (cte_dec && cte_dec->replicate) {
				for (idx_t i = 0; i < body_cands.size(); i++) {
					if (body_cands[i].prop.kind == PhysicalDistKind::SINGLE_COORD) {
						continue;
					}
					const double c =
					    body_cands[i].cost + cost_model.ReplicatedMaterializeCost(body_rows, body_bytes, false);
					if (c < best_body_cost) {
						best_body_cost = c;
						best_body_idx = i;
						cte_prop = {PhysicalDistKind::REPLICATED, {}};
					}
				}
			} else if (cte_dec && !cte_dec->target_hash_columns.empty()) {
				const auto &target = cte_dec->target_hash_columns;
				for (idx_t i = 0; i < body_cands.size(); i++) {
					if (body_cands[i].prop.kind == PhysicalDistKind::SINGLE_COORD) {
						continue;
					}
					const bool aligned = body_cands[i].prop.SatisfiesSubset(target);
					const double extra = aligned ? cost_model.MaterializeLocalCost(body_rows, body_bytes)
					                             : (cte_dec->enforce_repartition
					                                    ? cost_model.RepartitionCost(body_rows, body_bytes) +
					                                          cost_model.MaterializeLocalCost(body_rows, body_bytes)
					                                    : cost_model.MaterializeLocalCost(body_rows, body_bytes));
					const double c = body_cands[i].cost + extra;
					if (c < best_body_cost) {
						best_body_cost = c;
						best_body_idx = i;
						if (aligned) {
							cte_prop = body_cands[i].prop;
						} else if (cte_dec->enforce_repartition) {
							cte_prop = {PhysicalDistKind::PARTITIONED, target};
						} else {
							cte_prop = body_cands[i].prop;
						}
					}
				}
			}
			if (best_body_cost == DP_IMPOSSIBLE) {
				for (idx_t i = 0; i < body_cands.size(); i++) {
					if (body_cands[i].cost < best_body_cost) {
						best_body_cost = body_cands[i].cost;
						best_body_idx = i;
						cte_prop = body_cands[i].prop;
					}
				}
			}

			const auto prev = active_cte_props.find(cte.table_index);
			const bool had_prev = prev != active_cte_props.end();
			const auto saved_prop = had_prev ? prev->second : DistributionProperty {};
			active_cte_props[cte.table_index] = cte_prop;

			const auto &consumer_cands = BuildDP(cte.children[1].get());

			if (had_prev) {
				active_cte_props[cte.table_index] = saved_prop;
			} else {
				active_cte_props.erase(cte.table_index);
			}

			for (idx_t i = 0; i < consumer_cands.size(); i++) {
				DPCandidate cand;
				cand.prop = consumer_cands[i].prop;
				cand.cost = best_body_cost + consumer_cands[i].cost;
				cand.child_indices = {best_body_idx, i};
				AddParetoCandidate(candidates, std::move(cand));
			}
			break;
		}
		case PhysicalOperatorType::CTE_SCAN: {
			const auto &scan = op.Cast<PhysicalColumnDataScan>();
			const auto it = active_cte_props.find(scan.cte_index);
			const auto prop =
			    it != active_cte_props.end() ? it->second : DistributionProperty {PhysicalDistKind::SINGLE_COORD, {}};
			AddParetoCandidate(candidates, {prop, 0.0, {}, {}});
			break;
		}
		case PhysicalOperatorType::PROJECTION:
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::SECURE_VIEW: {
			const auto &child_cands = BuildDP(op.children[0].get());
			for (idx_t i = 0; i < child_cands.size(); i++) {
				DPCandidate cand;
				cand.prop = child_cands[i].prop;
				if (!worker_ok) {
					cand.prop = {PhysicalDistKind::SINGLE_COORD, {}};
					cand.cost = child_cands[i].cost +
					            (child_cands[i].prop.IsPartitioned() ? cost_model.GatherCost(rows, bytes) : 0.0);
				} else {
					if (op.type == PhysicalOperatorType::PROJECTION && cand.prop.IsPartitioned()) {
						cand.prop.hash_columns =
						    MapProjectionHashForward(op.Cast<PhysicalProjection>(), cand.prop.hash_columns);
					}
					cand.cost = child_cands[i].cost;
				}
				cand.child_indices = {i};
				AddParetoCandidate(candidates, std::move(cand));
			}
			break;
		}
		case PhysicalOperatorType::HASH_GROUP_BY:
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
		case PhysicalOperatorType::PARTITIONED_AGGREGATE:
		case PhysicalOperatorType::UNGROUPED_AGGREGATE: {
			const auto &child_cands = BuildDP(op.children[0].get());
			const auto group_cols = ExtractAggregateGroupColumns(op);
			const bool splittable = worker_ok && IsAggregateSplittable(context, op);
			const double child_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double child_bytes = EstimateBytes(op.children[0].get());

			vector<idx_t> full_out_groups;
			for (idx_t g = 0; g < group_cols.size(); g++) {
				full_out_groups.push_back(g);
			}

			// Collect interesting narrow output group subsets requested by ancestors.
			vector<vector<idx_t>> narrow_targets;
			const auto it_int = interesting_keysets.find(&op);
			if (it_int != interesting_keysets.end() && !full_out_groups.empty()) {
				for (const auto &want : it_int->second) {
					auto sub = IntersectCols(want, full_out_groups);
					if (!sub.empty() && sub.size() < full_out_groups.size() && !AreAllBooleanTypes(op.types, sub) &&
					    std::find(narrow_targets.begin(), narrow_targets.end(), sub) == narrow_targets.end()) {
						narrow_targets.push_back(std::move(sub));
					}
				}
			}

			for (idx_t i = 0; i < child_cands.size(); i++) {
				const auto &child = child_cands[i];
				if (!worker_ok || !child.prop.IsPartitioned()) {
					DPCandidate cand;
					cand.prop = {worker_ok && child.prop.kind != PhysicalDistKind::SINGLE_COORD
					                 ? PhysicalDistKind::SINGLE_WORKER
					                 : PhysicalDistKind::SINGLE_COORD,
					             {}};
					cand.cost = child.cost +
					            (child.prop.IsPartitioned() ? cost_model.GatherCost(child_rows, child_bytes) : 0.0);
					cand.child_indices = {i};
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				// Case 1: Child is already partitioned by a subset of group_cols -> 0-shuffle 1-stage aggregate.
				if (!group_cols.empty() && child.prop.SatisfiesSubset(group_cols)) {
					auto out_hash = MapColumnsDP(child.prop.hash_columns, group_cols, full_out_groups);
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, out_hash};
					cand.cost = child.cost;
					cand.child_indices = {i};
					cand.decision.preferred_hash_columns = out_hash;
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				// Case 2: Ungrouped or grouping sets -> 2-stage partial + gather.
				if (group_cols.empty()) {
					const double move_cost = splittable ? cost_model.GatherCost(rows, bytes)
					                                    : cost_model.GatherCost(child_rows, child_bytes);
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::SINGLE_WORKER, {}};
					cand.cost = child.cost + move_cost;
					cand.child_indices = {i};
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				// Case 3: Grouped repartition (2-stage partial states or 1-stage input rows) on full groups AND every
				// interesting narrow subset.
				const double move_rows = splittable ? rows : child_rows;
				const double move_bytes = splittable ? bytes : child_bytes;
				const double repart_cost = cost_model.RepartitionCost(move_rows, move_bytes);
				{
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, full_out_groups};
					cand.cost = child.cost + repart_cost;
					cand.child_indices = {i};
					cand.decision.preferred_hash_columns = full_out_groups;
					AddParetoCandidate(candidates, std::move(cand));
				}
				for (const auto &narrow : narrow_targets) {
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, narrow};
					cand.cost = child.cost + repart_cost + NARROW_SUBSET_EPSILON;
					cand.child_indices = {i};
					cand.decision.preferred_hash_columns = narrow;
					AddParetoCandidate(candidates, std::move(cand));
				}
			}
			break;
		}
		case PhysicalOperatorType::HASH_JOIN: {
			const auto &hj = op.Cast<PhysicalHashJoin>();
			const auto &left_cands = BuildDP(op.children[0].get());
			const auto &right_cands = BuildDP(op.children[1].get());
			const auto keys = ExtractDPJoinKeys(op);
			const double left_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double right_rows = static_cast<double>(op.children[1].get().estimated_cardinality);
			const double left_bytes = EstimateBytes(op.children[0].get());
			const double right_bytes = EstimateBytes(op.children[1].get());

			// Interesting join key index subsets requested by ancestors.
			vector<vector<idx_t>> subset_indices;
			const auto it_int = interesting_keysets.find(&op);
			if (it_int != interesting_keysets.end() && keys.left.size() > 1) {
				for (const auto &want : it_int->second) {
					auto l_want = MapPreferredToJoinSideDP(hj, JoinSide::LEFT, want);
					auto r_want = MapPreferredToJoinSideDP(hj, JoinSide::RIGHT, want);
					vector<idx_t> chosen;
					for (idx_t k = 0; k < keys.left.size(); k++) {
						if (ContainsCol(l_want, keys.left[k]) || ContainsCol(r_want, keys.right[k])) {
							chosen.push_back(k);
						}
					}
					if (!chosen.empty() && chosen.size() < keys.left.size()) {
						vector<idx_t> l_cols;
						for (const auto k : chosen) {
							l_cols.push_back(keys.left[k]);
						}
						if (!AreAllBooleanTypes(op.children[0].get().types, l_cols) &&
						    std::find(subset_indices.begin(), subset_indices.end(), chosen) == subset_indices.end()) {
							subset_indices.push_back(std::move(chosen));
						}
					}
				}
			}

			for (idx_t li = 0; li < left_cands.size(); li++) {
				const auto &lc = left_cands[li];
				for (idx_t ri = 0; ri < right_cands.size(); ri++) {
					const auto &rc = right_cands[ri];
					const double base_cost = lc.cost + rc.cost;

					// Option A: Coordinator single-node fallback.
					{
						const double g_left =
						    lc.prop.IsPartitioned() ? cost_model.GatherCost(left_rows, left_bytes) : 0.0;
						const double g_right =
						    rc.prop.IsPartitioned() ? cost_model.GatherCost(right_rows, right_bytes) : 0.0;
						const double alone_work = static_cast<double>(cost_model.WorkerCount()) * rows;
						DPCandidate cand;
						cand.prop = {PhysicalDistKind::SINGLE_COORD, {}};
						cand.cost = base_cost + g_left + g_right + alone_work;
						cand.child_indices = {li, ri};
						AddParetoCandidate(candidates, std::move(cand));
					}

					if (!worker_ok || lc.prop.kind == PhysicalDistKind::SINGLE_COORD) {
						continue;
					}
					if (lc.prop.IsReplicated() && rc.prop.IsReplicated() && !IsVolatile(op)) {
						DPCandidate cand;
						cand.prop = {PhysicalDistKind::REPLICATED, {}};
						cand.cost = base_cost;
						cand.child_indices = {li, ri};
						AddParetoCandidate(candidates, std::move(cand));
						continue;
					}

					// Option B: Broadcast Right into partitioned Left.
					if (lc.prop.IsPartitioned() && CanReplicate(hj.join_type, JoinSide::RIGHT)) {
						const bool coord_right = rc.prop.kind == PhysicalDistKind::SINGLE_COORD;
						if (rc.prop.IsReplicated() || !keys.has_any || cost_model.CanBroadcastBytes(right_bytes) ||
						    coord_right) {
							const double bcost =
							    rc.prop.IsReplicated()
							        ? 0.0
							        : (coord_right ? cost_model.CoordinatorBroadcastCost(right_rows, right_bytes)
							                       : cost_model.WorkerBroadcastCost(right_rows, right_bytes));
							DPCandidate cand;
							cand.prop = {PhysicalDistKind::PARTITIONED,
							             MapJoinHashForward(hj, JoinSide::LEFT, lc.prop.hash_columns)};
							cand.cost = base_cost + bcost;
							cand.child_indices = {li, ri};
							cand.decision.prefer_broadcast_child = 1;
							AddParetoCandidate(candidates, std::move(cand));
						}
					}

					// Option C: Broadcast Left into partitioned Right.
					if (rc.prop.IsPartitioned() && CanReplicate(hj.join_type, JoinSide::LEFT) &&
					    rc.prop.kind != PhysicalDistKind::SINGLE_COORD) {
						if (lc.prop.IsReplicated() || !keys.has_any || cost_model.CanBroadcastBytes(left_bytes)) {
							const double bcost =
							    lc.prop.IsReplicated() ? 0.0 : cost_model.WorkerBroadcastCost(left_rows, left_bytes);
							DPCandidate cand;
							cand.prop = {PhysicalDistKind::PARTITIONED,
							             MapJoinHashForward(hj, JoinSide::RIGHT, rc.prop.hash_columns)};
							cand.cost = base_cost + bcost;
							cand.child_indices = {li, ri};
							cand.decision.prefer_broadcast_child = 0;
							AddParetoCandidate(candidates, std::move(cand));
						}
					}

					// Option D: Hash-partitioned join (co-located / 1-sided / 2-sided on full keys and interesting
					// subsets).
					if (keys.has_any && rc.prop.kind != PhysicalDistKind::SINGLE_COORD &&
					    (lc.prop.IsPartitioned() || rc.prop.IsPartitioned())) {
						const auto eval_hash_keys = [&](const vector<idx_t> &l_keys, const vector<idx_t> &r_keys,
						                                double tie_eps) {
							const bool l_aligned =
							    !l_keys.empty() && lc.prop.IsPartitioned() && lc.prop.hash_columns == l_keys;
							const bool r_aligned =
							    !r_keys.empty() && rc.prop.IsPartitioned() && rc.prop.hash_columns == r_keys;
							const double move_l = l_aligned ? 0.0 : cost_model.RepartitionCost(left_rows, left_bytes);
							const double move_r = r_aligned ? 0.0 : cost_model.RepartitionCost(right_rows, right_bytes);
							auto out_hash = MapJoinHashForward(hj, JoinSide::LEFT, l_keys);
							if (out_hash.empty()) {
								out_hash = MapJoinHashForward(hj, JoinSide::RIGHT, r_keys);
							}
							DPCandidate cand;
							cand.prop = {PhysicalDistKind::PARTITIONED, out_hash};
							cand.cost = base_cost + move_l + move_r + tie_eps;
							cand.child_indices = {li, ri};
							if (l_keys.size() < keys.left.size()) {
								cand.decision.preferred_hash_columns = out_hash;
							}
							AddParetoCandidate(candidates, std::move(cand));
						};

						// Check existing left or right partner alignment first (0-shuffle or 1-sided shuffle).
						const auto r_partner = MapColumnsDP(lc.prop.hash_columns, keys.left, keys.right);
						if (!r_partner.empty()) {
							eval_hash_keys(lc.prop.hash_columns, r_partner, 0.0);
						}
						const auto l_partner = MapColumnsDP(rc.prop.hash_columns, keys.right, keys.left);
						if (!l_partner.empty()) {
							eval_hash_keys(l_partner, rc.prop.hash_columns, 0.0);
						}
						// Full join keys.
						eval_hash_keys(keys.left, keys.right, 0.0);
						// Interesting narrow key subsets.
						for (const auto &sub : subset_indices) {
							vector<idx_t> lk;
							vector<idx_t> rk;
							for (const auto k : sub) {
								lk.push_back(keys.left[k]);
								rk.push_back(keys.right[k]);
							}
							eval_hash_keys(lk, rk, NARROW_SUBSET_EPSILON);
						}
					}
				}
			}
			break;
		}
		case PhysicalOperatorType::UNION: {
			vector<const vector<DPCandidate> *> child_lists;
			child_lists.reserve(op.children.size());
			vector<idx_t> best_any_idx;
			double best_any_cost = 0.0;
			bool any_coord = false;
			bool any_part = false;
			vector<vector<idx_t>> candidate_hashes;

			for (auto &child : op.children) {
				const auto &cands = BuildDP(child.get());
				child_lists.push_back(&cands);
				idx_t best_i = 0;
				for (idx_t i = 1; i < cands.size(); i++) {
					if (cands[i].cost < cands[best_i].cost) {
						best_i = i;
					}
				}
				best_any_idx.push_back(best_i);
				best_any_cost += cands[best_i].cost;
				if (cands[best_i].prop.kind == PhysicalDistKind::SINGLE_COORD) {
					any_coord = true;
				}
				if (cands[best_i].prop.IsPartitioned()) {
					any_part = true;
				}
				for (const auto &c : cands) {
					if (c.prop.IsPartitioned() && !c.prop.hash_columns.empty() &&
					    std::find(candidate_hashes.begin(), candidate_hashes.end(), c.prop.hash_columns) ==
					        candidate_hashes.end()) {
						candidate_hashes.push_back(c.prop.hash_columns);
					}
				}
			}
			const auto it_int = interesting_keysets.find(&op);
			if (it_int != interesting_keysets.end()) {
				for (const auto &want : it_int->second) {
					if (std::find(candidate_hashes.begin(), candidate_hashes.end(), want) == candidate_hashes.end()) {
						candidate_hashes.push_back(want);
					}
				}
			}

			if (any_coord || !any_part) {
				DPCandidate cand;
				cand.prop = {any_coord ? PhysicalDistKind::SINGLE_COORD : PhysicalDistKind::REPLICATED, {}};
				cand.cost = best_any_cost;
				cand.child_indices = best_any_idx;
				AddParetoCandidate(candidates, std::move(cand));
			} else {
				// Unpartitioned union candidate.
				{
					double spread_cost = 0.0;
					for (idx_t c = 0; c < op.children.size(); c++) {
						const auto &chosen = (*child_lists[c])[best_any_idx[c]];
						if (!chosen.prop.IsPartitioned()) {
							spread_cost += cost_model.RepartitionCost(
							    static_cast<double>(op.children[c].get().estimated_cardinality),
							    EstimateBytes(op.children[c].get()));
						}
					}
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, {}};
					cand.cost = best_any_cost + spread_cost;
					cand.child_indices = best_any_idx;
					AddParetoCandidate(candidates, std::move(cand));
				}
				// Hash-aligned union candidates: each child uses its matching HASH(K) candidate or repartitions to K.
				for (const auto &target_hash : candidate_hashes) {
					double total_cost = 0.0;
					vector<idx_t> indices;
					indices.reserve(op.children.size());
					bool feasible = true;
					for (idx_t c = 0; c < op.children.size(); c++) {
						const auto &cands = *child_lists[c];
						const double crows = static_cast<double>(op.children[c].get().estimated_cardinality);
						const double cbytes = EstimateBytes(op.children[c].get());
						double best_c = DP_IMPOSSIBLE;
						idx_t best_ci = 0;
						for (idx_t i = 0; i < cands.size(); i++) {
							if (cands[i].prop.kind == PhysicalDistKind::SINGLE_COORD) {
								continue;
							}
							const bool matches =
							    cands[i].prop.IsPartitioned() && cands[i].prop.hash_columns == target_hash;
							const double cost_i =
							    cands[i].cost + (matches ? 0.0 : cost_model.RepartitionCost(crows, cbytes));
							if (cost_i < best_c) {
								best_c = cost_i;
								best_ci = i;
							}
						}
						if (best_c == DP_IMPOSSIBLE) {
							feasible = false;
							break;
						}
						total_cost += best_c;
						indices.push_back(best_ci);
					}
					if (feasible) {
						DPCandidate cand;
						cand.prop = {PhysicalDistKind::PARTITIONED, target_hash};
						cand.cost = total_cost;
						cand.child_indices = std::move(indices);
						cand.decision.union_target_hash = target_hash;
						cand.decision.preferred_hash_columns = target_hash;
						AddParetoCandidate(candidates, std::move(cand));
					}
				}
			}
			break;
		}
		case PhysicalOperatorType::WINDOW: {
			const auto &child_cands = BuildDP(op.children[0].get());
			const auto part_cols = ExtractWindowPartitionColumns(op.Cast<PhysicalWindow>());
			const double child_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double child_bytes = EstimateBytes(op.children[0].get());
			for (idx_t i = 0; i < child_cands.size(); i++) {
				const auto &child = child_cands[i];
				if (!worker_ok || !child.prop.IsPartitioned()) {
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::SINGLE_COORD, {}};
					cand.cost = child.cost +
					            (child.prop.IsPartitioned() ? cost_model.GatherCost(child_rows, child_bytes) : 0.0);
					cand.child_indices = {i};
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				if (part_cols.empty()) {
					// Unpartitioned window: range/gather cost.
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, {}};
					cand.cost = child.cost + cost_model.RepartitionCost(child_rows, child_bytes);
					cand.child_indices = {i};
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				if (child.prop.SatisfiesSubset(part_cols)) {
					DPCandidate cand;
					cand.prop = child.prop;
					cand.cost = child.cost;
					cand.child_indices = {i};
					cand.decision.preferred_hash_columns = child.prop.hash_columns;
					AddParetoCandidate(candidates, std::move(cand));
				} else {
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, part_cols};
					cand.cost = child.cost + cost_model.RepartitionCost(child_rows, child_bytes);
					cand.child_indices = {i};
					cand.decision.preferred_hash_columns = part_cols;
					AddParetoCandidate(candidates, std::move(cand));
				}
			}
			break;
		}
		case PhysicalOperatorType::COPY_TO_FILE: {
			if (op.children.empty()) {
				AddParetoCandidate(candidates,
				                   {DistributionProperty {PhysicalDistKind::SINGLE_COORD, {}}, 0.0, {}, {}});
				break;
			}
			const auto &copy = op.Cast<PhysicalCopyToFile>();
			const auto &child_cands = BuildDP(op.children[0].get());
			const double child_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double child_bytes = EstimateBytes(op.children[0].get());
			const bool can_split = IsSharedCopyTarget(copy) && CanDistributeCopy(context, copy);
			const auto align_cols =
			    can_split ? GetCopyPartitionAlignmentColumns(copy, op.children[0].get()) : vector<idx_t>();
			const bool repartitions_by_path_expr =
			    can_split && copy.partition_output && copy.partition_path_expression != nullptr;
			for (idx_t i = 0; i < child_cands.size(); i++) {
				const auto &child = child_cands[i];
				double extra_cost = 0.0;
				if (!can_split || !child.prop.IsPartitioned()) {
					extra_cost = child.prop.IsPartitioned() ? cost_model.GatherCost(child_rows, child_bytes) : 0.0;
				} else if (repartitions_by_path_expr ||
				           (!align_cols.empty() && !child.prop.SatisfiesSubset(align_cols))) {
					extra_cost = cost_model.RepartitionCost(child_rows, child_bytes);
				}
				DPCandidate cand;
				cand.prop = {PhysicalDistKind::SINGLE_COORD, {}};
				cand.cost = child.cost + extra_cost;
				cand.child_indices = {i};
				AddParetoCandidate(candidates, std::move(cand));
			}
			break;
		}
		default: {
			// Generic operator: pick cheapest child candidate for each child.
			double total = 0.0;
			vector<idx_t> indices;
			bool any_coord = !worker_ok;
			bool any_part = false;
			for (auto &child : op.children) {
				const auto &cands = BuildDP(child.get());
				idx_t best_i = 0;
				for (idx_t i = 1; i < cands.size(); i++) {
					if (cands[i].cost < cands[best_i].cost) {
						best_i = i;
					}
				}
				total += cands[best_i].cost;
				any_coord |= cands[best_i].prop.kind == PhysicalDistKind::SINGLE_COORD;
				any_part |= cands[best_i].prop.IsPartitioned();
				indices.push_back(best_i);
			}
			DPCandidate cand;
			cand.prop = {any_coord ? PhysicalDistKind::SINGLE_COORD
			                       : (any_part ? PhysicalDistKind::PARTITIONED : PhysicalDistKind::SINGLE_WORKER),
			             {}};
			cand.cost = total;
			cand.child_indices = std::move(indices);
			AddParetoCandidate(candidates, std::move(cand));
			break;
		}
		}

		if (candidates.empty()) {
			candidates.push_back({DistributionProperty {PhysicalDistKind::SINGLE_COORD, {}}, 0.0, {}, {}});
		}
		return dp_table.emplace(&op, std::move(candidates)).first->second;
	}

	void ExtractRecursive(const PhysicalOperator &op, idx_t cand_idx) {
		const auto it = dp_table.find(&op);
		if (it == dp_table.end() || cand_idx >= it->second.size()) {
			return;
		}
		const auto &chosen = it->second[cand_idx];
		if (!chosen.decision.preferred_hash_columns.empty() || !chosen.decision.union_target_hash.empty() ||
		    chosen.decision.prefer_broadcast_child.IsValid()) {
			result.op_decisions[&op] = chosen.decision;
		}
		for (idx_t c = 0; c < chosen.child_indices.size() && c < op.children.size(); c++) {
			ExtractRecursive(op.children[c].get(), chosen.child_indices[c]);
		}
	}

	void ExtractBestPlan(const PhysicalOperator &root) {
		const auto it = dp_table.find(&root);
		if (it == dp_table.end() || it->second.empty()) {
			return;
		}
		const double root_rows = static_cast<double>(root.estimated_cardinality);
		const double root_bytes = EstimateBytes(root);
		idx_t best_idx = 0;
		double best_cost = DP_IMPOSSIBLE;
		for (idx_t i = 0; i < it->second.size(); i++) {
			const auto &cand = it->second[i];
			const double final_gather =
			    cand.prop.kind == PhysicalDistKind::SINGLE_COORD ? 0.0 : cost_model.GatherCost(root_rows, root_bytes);
			const double total = cand.cost + final_gather;
			if (total < best_cost) {
				best_cost = total;
				best_idx = i;
			}
		}
		ExtractRecursive(root, best_idx);
	}

	bool IsSharedCopyTarget(const PhysicalCopyToFile &copy) const {
		if (IsDeferredCopy(copy)) {
			return true;
		}
		const bool is_remote_target =
		    FileSystem::IsRemoteFile(copy.file_path) || !Path::FromString(copy.file_path).IsLocal();
		return is_remote_target || reads_local_files;
	}

	ClientContext &context;
	const DistributedCostModel &cost_model;
	bool reads_local_files = false;
	PhysicalDPPlan result;
	unordered_map<TableIndex, CTEDemandSummary> cte_demands;
	unordered_map<TableIndex, DistributionProperty> active_cte_props;
	unordered_map<const PhysicalOperator *, vector<vector<idx_t>>> interesting_keysets;
	unordered_map<const PhysicalOperator *, vector<DPCandidate>> dp_table;
};

} // namespace

bool DistributionProperty::SatisfiesSubset(const vector<idx_t> &required) const {
	return kind == PhysicalDistKind::PARTITIONED && !hash_columns.empty() &&
	       std::all_of(hash_columns.begin(), hash_columns.end(), [&](idx_t col) { return ContainsCol(required, col); });
}

const CTEDecision *PhysicalDPPlan::FindCTEDecision(const PhysicalOperator &op) const {
	const auto it = cte_decisions.find(&op);
	return it == cte_decisions.end() ? nullptr : &it->second;
}

const OperatorDPDecision *PhysicalDPPlan::FindOpDecision(const PhysicalOperator &op) const {
	const auto it = op_decisions.find(&op);
	return it == op_decisions.end() ? nullptr : &it->second;
}

const string *PhysicalDPPlan::FindSharedBroadcastKey(const PhysicalOperator &op) const {
	const auto it = shared_broadcast_keys.find(&op);
	if (it == shared_broadcast_keys.end()) {
		return nullptr;
	}
	const auto count_it = shared_broadcast_counts.find(it->second);
	if (count_it == shared_broadcast_counts.end() || count_it->second < 2) {
		return nullptr;
	}
	return &it->second;
}

PhysicalDPPlan PhysicalDPPlanner::Analyze(ClientContext &context, PhysicalOperator &root,
                                          const DistributedCostModel &cost_model) {
	PhysicalDPAnalyzer analyzer(context, cost_model);
	return analyzer.Run(root);
}

} // namespace duckskein
} // namespace duckdb
