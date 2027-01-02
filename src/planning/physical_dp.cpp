#include "duckskein/planning/physical_dp.hpp"

#include "duckdb/common/error_data.hpp"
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
#include "duckdb/execution/operator/order/physical_order.hpp"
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
#include "duckskein/planning/zonemap_stats.hpp"

#include <algorithm>
#include <limits>
#include <typeinfo>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_INTERESTING_KEYSETS_PER_OP = 12;
constexpr double DP_IMPOSSIBLE = std::numeric_limits<double>::infinity();
constexpr double NARROW_SUBSET_EPSILON = 1e-6;

bool IsFatalException(const std::exception &ex) {
	const auto type = ErrorData(ex).Type();
	return type == ExceptionType::INTERRUPT || type == ExceptionType::INTERNAL || type == ExceptionType::FATAL ||
	       type == ExceptionType::OUT_OF_MEMORY;
}

vector<idx_t> DeduplicateCols(const vector<idx_t> &cols, idx_t max_col) {
	vector<idx_t> out;
	out.reserve(cols.size());
	for (const auto c : cols) {
		if (c < max_col && !ContainsColumn(out, c)) {
			out.push_back(c);
		}
	}
	return out;
}

vector<idx_t> IntersectCols(const vector<idx_t> &a, const vector<idx_t> &b) {
	vector<idx_t> out;
	for (const auto c : a) {
		if (ContainsColumn(b, c) && !ContainsColumn(out, c)) {
			out.push_back(c);
		}
	}
	return out;
}

struct DPJoinKeys {
	vector<idx_t> left;
	vector<idx_t> right;
	bool has_any = false;
};

DPJoinKeys ExtractDPJoinKeys(const PhysicalOperator &op) {
	DPJoinKeys result;
	if (op.type != PhysicalOperatorType::HASH_JOIN && op.type != PhysicalOperatorType::ASOF_JOIN) {
		return result;
	}
	if (GetPhysicalJoinType(op) == JoinType::MARK) {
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
	} catch (const std::exception &ex) {
		if (IsFatalException(ex)) {
			throw;
		}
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
	bool prefers_broadcast = false;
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
	PhysicalDPAnalyzer(ClientContext &context_p, const DistributedCostModel &cost_model_p,
	                   ParquetWidthCache *shared_width_cache_p)
	    : context(context_p), cost_model(cost_model_p),
	      width_cache(shared_width_cache_p ? *shared_width_cache_p : local_width_cache) {
	}

	PhysicalDPPlan Run(PhysicalOperator &root) {
		reads_local_files = SubtreeReadsLocalFiles(root);
		// Pass 0: Bottom-up Parquet column-width & verified low-cardinality metadata propagation.
		// Skip extra Parquet footer inspection on simple scan/filter/projection/ungrouped-aggregate/limit plans
		// where no operator compares broadcast vs shuffle costs or inspects low-cardinality skew.
		if (PlanNeedsScanColumnMetadata(root)) {
			AnalyzeColumnMetadata(root);
		}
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
	static bool HasExchangeChoosingOperator(const PhysicalOperator &op) {
		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN:
		case PhysicalOperatorType::PROJECTION:
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::SECURE_VIEW:
		case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		case PhysicalOperatorType::LIMIT:
		case PhysicalOperatorType::STREAMING_LIMIT:
		case PhysicalOperatorType::TOP_N:
		case PhysicalOperatorType::DUMMY_SCAN:
		case PhysicalOperatorType::EMPTY_RESULT:
		case PhysicalOperatorType::COLUMN_DATA_SCAN:
			break;
		default:
			return true;
		}
		for (const auto &child : op.children) {
			if (HasExchangeChoosingOperator(child.get())) {
				return true;
			}
		}
		return false;
	}

	static bool PlanNeedsScanColumnMetadata(const PhysicalOperator &root) {
		if (HasExchangeChoosingOperator(root)) {
			return true;
		}
		// Simple gather-only queries still need scan varlen widths when variable-size columns cross the root Gather
		// exchange (e.g. for accurate auto-spool byte estimates), but not when an ungrouped aggregate or projection
		// collapses them into fixed-size scalars locally on each Worker.
		return std::any_of(root.types.begin(), root.types.end(),
		                   [](const LogicalType &t) { return !TypeIsConstantSize(t.InternalType()); });
	}

	struct ColumnMeta {
		vector<double> bytes;
		vector<bool> low_card;
	};

	ColumnMeta DefaultColumnMeta(const PhysicalOperator &op) const {
		ColumnMeta meta;
		meta.bytes.resize(op.types.size());
		meta.low_card.resize(op.types.size(), false);
		for (idx_t i = 0; i < op.types.size(); i++) {
			meta.bytes[i] = EstimateValueBytes(op.types[i]);
			meta.low_card[i] = op.types[i].id() == LogicalTypeId::BOOLEAN;
		}
		return meta;
	}

	const ColumnMeta &AnalyzeColumnMetadata(const PhysicalOperator &op) {
		const auto existing = op_meta_cache.find(&op);
		if (existing != op_meta_cache.end()) {
			return existing->second;
		}
		ColumnMeta meta = DefaultColumnMeta(op);
		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN: {
			const auto &scan = op.Cast<PhysicalTableScan>();
			if (!TryGetExchangeSource(scan)) {
				auto scanned = InspectPhysicalScanColumnMetadata(context, scan, cost_model.WorkerCount(), width_cache);
				meta.bytes = std::move(scanned.column_bytes);
				meta.low_card = std::move(scanned.low_cardinality_columns);
			}
			break;
		}
		case PhysicalOperatorType::CTE: {
			const auto &cte = op.Cast<PhysicalCTE>();
			const auto body_meta = AnalyzeColumnMetadata(cte.children[0].get());
			const auto prev = cte_meta.find(cte.table_index);
			const bool had_prev = prev != cte_meta.end();
			ColumnMeta saved = had_prev ? prev->second : ColumnMeta {};
			cte_meta[cte.table_index] = body_meta;
			meta = AnalyzeColumnMetadata(cte.children[1].get());
			if (had_prev) {
				cte_meta[cte.table_index] = std::move(saved);
			} else {
				cte_meta.erase(cte.table_index);
			}
			break;
		}
		case PhysicalOperatorType::CTE_SCAN: {
			const auto &scan = op.Cast<PhysicalColumnDataScan>();
			const auto it = cte_meta.find(scan.cte_index);
			if (it != cte_meta.end() && it->second.bytes.size() == op.types.size()) {
				meta = it->second;
			}
			break;
		}
		case PhysicalOperatorType::FILTER:
		case PhysicalOperatorType::SECURE_VIEW:
		case PhysicalOperatorType::TOP_N:
		case PhysicalOperatorType::LIMIT:
		case PhysicalOperatorType::STREAMING_LIMIT: {
			if (op.children.size() == 1) {
				const auto &child = AnalyzeColumnMetadata(op.children[0].get());
				if (child.bytes.size() == op.types.size()) {
					meta = child;
				}
			}
			break;
		}
		case PhysicalOperatorType::ORDER_BY: {
			if (op.children.size() == 1) {
				const auto &child = AnalyzeColumnMetadata(op.children[0].get());
				const auto &order = op.Cast<PhysicalOrder>();
				if (order.projections.empty()) {
					if (child.bytes.size() == op.types.size()) {
						meta = child;
					}
				} else {
					for (idx_t i = 0; i < op.types.size() && i < order.projections.size(); i++) {
						const idx_t src = order.projections[i];
						if (src < child.bytes.size()) {
							meta.bytes[i] = MaxValue(meta.bytes[i], child.bytes[src]);
							meta.low_card[i] = meta.low_card[i] || child.low_card[src];
						}
					}
				}
			}
			break;
		}
		case PhysicalOperatorType::PROJECTION: {
			if (op.children.size() == 1) {
				const auto &child = AnalyzeColumnMetadata(op.children[0].get());
				const auto &proj = op.Cast<PhysicalProjection>();
				for (idx_t i = 0; i < op.types.size() && i < proj.select_list.size(); i++) {
					if (proj.select_list[i]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
						const idx_t src = proj.select_list[i]->Cast<BoundReferenceExpression>().Index();
						if (src < child.bytes.size()) {
							meta.bytes[i] = MaxValue(meta.bytes[i], child.bytes[src]);
							meta.low_card[i] = meta.low_card[i] || child.low_card[src];
						}
					}
				}
			}
			break;
		}
		case PhysicalOperatorType::HASH_JOIN: {
			const auto &hj = op.Cast<PhysicalHashJoin>();
			const auto &left = AnalyzeColumnMetadata(op.children[0].get());
			const auto &right = AnalyzeColumnMetadata(op.children[1].get());
			for (idx_t i = 0; i < op.types.size(); i++) {
				const auto src = GetJoinColumn(hj, i);
				if (!src.column.IsValid()) {
					continue;
				}
				const auto &side_meta = src.side == JoinSide::LEFT ? left : right;
				const idx_t col = src.column.GetIndex();
				if (col < side_meta.bytes.size()) {
					meta.bytes[i] = MaxValue(meta.bytes[i], side_meta.bytes[col]);
					meta.low_card[i] = meta.low_card[i] || side_meta.low_card[col];
				}
			}
			break;
		}
		case PhysicalOperatorType::UNION: {
			for (const auto &child_op : op.children) {
				const auto &child = AnalyzeColumnMetadata(child_op.get());
				for (idx_t i = 0; i < op.types.size() && i < child.bytes.size(); i++) {
					meta.bytes[i] = MaxValue(meta.bytes[i], child.bytes[i]);
				}
			}
			break;
		}
		case PhysicalOperatorType::HASH_GROUP_BY:
		case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
		case PhysicalOperatorType::PARTITIONED_AGGREGATE: {
			if (op.children.size() == 1) {
				const auto &child = AnalyzeColumnMetadata(op.children[0].get());
				const auto group_cols = ExtractAggregateGroupColumns(op);
				for (idx_t g = 0; g < group_cols.size() && g < op.types.size(); g++) {
					const idx_t src = group_cols[g];
					if (src < child.bytes.size()) {
						meta.bytes[g] = MaxValue(meta.bytes[g], child.bytes[src]);
						meta.low_card[g] = meta.low_card[g] || child.low_card[src];
					}
				}
			}
			break;
		}
		case PhysicalOperatorType::WINDOW:
		case PhysicalOperatorType::STREAMING_WINDOW: {
			if (op.children.size() == 1) {
				const auto &child = AnalyzeColumnMetadata(op.children[0].get());
				for (idx_t i = 0; i < child.bytes.size() && i < op.types.size(); i++) {
					meta.bytes[i] = MaxValue(meta.bytes[i], child.bytes[i]);
					meta.low_card[i] = meta.low_card[i] || child.low_card[i];
				}
			}
			break;
		}
		default: {
			for (const auto &child_op : op.children) {
				AnalyzeColumnMetadata(child_op.get());
			}
			break;
		}
		}
		result.op_column_bytes[&op] = meta.bytes;
		result.op_low_card_cols[&op] = meta.low_card;
		return op_meta_cache.emplace(&op, std::move(meta)).first->second;
	}

	void AddInterestingKeyset(const PhysicalOperator &op, const vector<idx_t> &cols) {
		auto dedup = DeduplicateCols(cols, op.types.size());
		if (dedup.empty() || result.AreAllLowCardinality(op, dedup)) {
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
		if (!cost_model.CanBroadcastBytes(result.EstimateOpBytes(op))) {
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
				// Tiny single-file scans (<= MAX_REPLICATED_SCAN_ROWS) are already read locally on every Worker with
				// zero exchange; only share subtrees that would otherwise incur a network broadcast.
				const auto &mf = scan.bind_data->Cast<MultiFileBindData>();
				const idx_t file_count = mf.file_list ? mf.file_list->GetTotalFileCount() : 0;
				if (file_count == 0) {
					return false;
				}
				const idx_t base_rows = EstimateRowsBeforeFilters(context, scan);
				if (file_count <= 1 && base_rows <= MAX_REPLICATED_SCAN_ROWS) {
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
		} catch (const std::exception &ex) {
			if (IsFatalException(ex)) {
				throw;
			}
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
		const double body_bytes = result.EstimateOpBytes(body);
		const double single_repart = cost_model.RepartitionCost(body_rows, body_bytes);
		const double single_bcast = cost_model.WorkerBroadcastCost(body_rows, body_bytes);

		// Build candidate hash keysets from non-broadcast consumer demands plus pairwise intersections so a narrower
		// keyset can satisfy multiple consumers simultaneously (e.g. ROLLUP cascades and multi-way CTE self-joins).
		vector<vector<idx_t>> candidate_keys;
		const auto add_key = [&](vector<idx_t> key) {
			key = DeduplicateCols(key, body.types.size());
			if (key.empty() || result.AreAllLowCardinality(body, key)) {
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
				const bool satisfied = IsColumnSubset(key, c.demanded_hash_cols);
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
				if (result.AreAllLowCardinality(scan, demand.demanded_hash_cols)) {
					demand.demanded_hash_cols.clear();
				}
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
					if (out_col < group_cols.size() && !ContainsColumn(narrowed, group_cols[out_col])) {
						narrowed.push_back(group_cols[out_col]);
					}
				}
				if (!narrowed.empty() && !result.AreAllLowCardinality(op.children[0].get(), narrowed)) {
					child_pref = std::move(narrowed);
				}
			}
			if (result.AreAllLowCardinality(op.children[0].get(), child_pref)) {
				child_pref.clear();
			}
			AddInterestingKeyset(op.children[0].get(), group_cols);
			const bool forward_bcast = as_broadcast_side && op.type == PhysicalOperatorType::HASH_GROUP_BY &&
			                           op.Cast<PhysicalHashAggregate>().grouped_aggregate_data.aggregates.empty() &&
			                           cost_model.CanBroadcastBytes(result.EstimateOpBytes(op.children[0].get()));
			const bool agg_needs_order = NeedsOrderedInput(op, 0, false) && !IsAggregateSplittable(context, op);
			CollectDemands(op.children[0].get(), child_pref, forward_bcast, child_secure, agg_needs_order);
			return;
		}
		case PhysicalOperatorType::WINDOW: {
			auto part_cols = ExtractWindowPartitionColumns(op.Cast<PhysicalWindow>());
			vector<idx_t> child_pref = part_cols;
			if (!part_cols.empty() && !preferred.empty()) {
				auto narrowed = IntersectCols(preferred, part_cols);
				if (!narrowed.empty() && !result.AreAllLowCardinality(op.children[0].get(), narrowed)) {
					child_pref = std::move(narrowed);
				}
			}
			if (result.AreAllLowCardinality(op.children[0].get(), child_pref)) {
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
			const auto type = GetPhysicalJoinType(op);
			const auto keys = ExtractDPJoinKeys(op);
			const double left_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double right_rows = static_cast<double>(op.children[1].get().estimated_cardinality);
			const double left_bytes = result.EstimateOpBytes(op.children[0].get());
			const double right_bytes = result.EstimateOpBytes(op.children[1].get());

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
					left_pref = MapPreferredToJoinSide(hj, JoinSide::LEFT, preferred);
				}
				if (likely_bcast_left && !preferred.empty()) {
					right_pref = MapPreferredToJoinSide(hj, JoinSide::RIGHT, preferred);
				}
				// Try narrowing join keys to preferred output columns when hash-repartitioning.
				if (!preferred.empty() && !keys.left.empty() && left_pref.empty() && right_pref.empty()) {
					auto l_mapped = MapPreferredToJoinSide(hj, JoinSide::LEFT, preferred);
					auto r_mapped = MapPreferredToJoinSide(hj, JoinSide::RIGHT, preferred);
					vector<idx_t> chosen_left;
					vector<idx_t> chosen_right;
					for (idx_t i = 0; i < keys.left.size(); i++) {
						if (ContainsColumn(l_mapped, keys.left[i]) || ContainsColumn(r_mapped, keys.right[i])) {
							if (!ContainsColumn(chosen_left, keys.left[i]) &&
							    !ContainsColumn(chosen_right, keys.right[i])) {
								chosen_left.push_back(keys.left[i]);
								chosen_right.push_back(keys.right[i]);
							}
						}
					}
					if (!chosen_left.empty() && !result.AreAllLowCardinality(op.children[0].get(), chosen_left)) {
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
		const double bytes = result.EstimateOpBytes(op);
		const bool worker_ok = FindWorkerObstacle(context, op).empty();

		switch (op.type) {
		case PhysicalOperatorType::TABLE_SCAN: {
			const auto &scan = op.Cast<PhysicalTableScan>();
			// Custom multi-file lakehouse scans (e.g. Iceberg / Delta) are frozen into Worker-capable Parquet
			// snapshots by Fragmenter::PlaceFileScan when they have no expression obstacles.
			const bool scan_worker_ok =
			    IsCustomMultiFileScan(scan) ? FindExpressionObstacle(context, scan).empty() : worker_ok;
			if (!scan_worker_ok) {
				AddParetoCandidate(candidates,
				                   {DistributionProperty {PhysicalDistKind::SINGLE_COORD, {}}, 0.0, {}, {}});
			} else {
				const auto *mf = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
				const idx_t file_count = mf && mf->file_list ? mf->file_list->GetTotalFileCount() : 0;
				const idx_t base_rows = EstimateRowsBeforeFilters(context, scan);
				if (!IsVolatile(scan) && file_count <= 1 && base_rows <= MAX_REPLICATED_SCAN_ROWS &&
				    cost_model.CanBroadcastBytes(bytes)) {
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
			const double body_bytes = result.EstimateOpBytes(cte.children[0].get());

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
				bool best_aligned = false;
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
					// Prefer an aligned candidate over an unaligned one when costs differ only by tie-break epsilon.
					const bool better = (aligned && !best_aligned && c <= best_body_cost + 1.0) ||
					                    ((aligned == best_aligned || !aligned) && c < best_body_cost - 1.0) ||
					                    (aligned == best_aligned && c < best_body_cost);
					if (better) {
						best_body_cost = c;
						best_body_idx = i;
						best_aligned = aligned;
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
			const double child_bytes = result.EstimateOpBytes(op.children[0].get());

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
					if (!sub.empty() && sub.size() < full_out_groups.size() && !result.AreAllLowCardinality(op, sub) &&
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
					cand.cost =
					    child.cost + (child.prop.IsPartitioned()
					                      ? cost_model.GatherCost(child_rows, child_bytes,
					                                              cand.prop.kind == PhysicalDistKind::SINGLE_COORD)
					                      : 0.0);
					cand.child_indices = {i};
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				// Case 1: Child is already partitioned by a subset of group_cols -> 0-shuffle 1-stage aggregate.
				if (!group_cols.empty() && child.prop.SatisfiesSubset(group_cols)) {
					auto out_hash = MapColumns(child.prop.hash_columns, group_cols, full_out_groups);
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, out_hash};
					cand.cost = child.cost;
					cand.child_indices = {i};
					if (out_hash.size() < full_out_groups.size()) {
						cand.decision.preferred_hash_columns = out_hash;
					}
					AddParetoCandidate(candidates, std::move(cand));
					continue;
				}
				// Case 2: Ungrouped or grouping sets -> 2-stage partial + gather.
				if (group_cols.empty()) {
					const double move_cost =
					    splittable ? cost_model.GatherCost(rows, bytes, /*to_coordinator=*/false)
					               : cost_model.GatherCost(child_rows, child_bytes, /*to_coordinator=*/false);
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
			const double left_bytes = result.EstimateOpBytes(op.children[0].get());
			const double right_bytes = result.EstimateOpBytes(op.children[1].get());

			// Interesting join key index subsets requested by ancestors.
			vector<vector<idx_t>> subset_indices;
			const auto it_int = interesting_keysets.find(&op);
			if (it_int != interesting_keysets.end() && keys.left.size() > 1) {
				for (const auto &want : it_int->second) {
					auto l_want = MapPreferredToJoinSide(hj, JoinSide::LEFT, want);
					auto r_want = MapPreferredToJoinSide(hj, JoinSide::RIGHT, want);
					vector<idx_t> chosen;
					for (idx_t k = 0; k < keys.left.size(); k++) {
						if (ContainsColumn(l_want, keys.left[k]) || ContainsColumn(r_want, keys.right[k])) {
							chosen.push_back(k);
						}
					}
					if (!chosen.empty() && chosen.size() < keys.left.size()) {
						vector<idx_t> l_cols;
						for (const auto k : chosen) {
							l_cols.push_back(keys.left[k]);
						}
						if (!result.AreAllLowCardinality(op.children[0].get(), l_cols) &&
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

					// Option B: Broadcast Right into partitioned Left (enforce MaxBroadcastBytes even for Coordinator
					// RHS when equality keys exist so DP matches Fragmenter and JoinOrder).
					if (lc.prop.IsPartitioned() && CanReplicate(hj.join_type, JoinSide::RIGHT)) {
						const bool coord_right = rc.prop.kind == PhysicalDistKind::SINGLE_COORD;
						if (rc.prop.IsReplicated() || !keys.has_any || cost_model.CanBroadcastBytes(right_bytes)) {
							const double bcost =
							    rc.prop.IsReplicated()
							        ? 0.0
							        : (coord_right ? cost_model.CoordinatorBroadcastCost(right_rows, right_bytes)
							                       : cost_model.WorkerBroadcastCost(right_rows, right_bytes));
							DPCandidate cand;
							cand.prop = {PhysicalDistKind::PARTITIONED,
							             GetJoinedHashColumns(op, JoinSide::LEFT, lc.prop.hash_columns)};
							cand.cost = base_cost + bcost;
							cand.child_indices = {li, ri};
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
							             GetJoinedHashColumns(op, JoinSide::RIGHT, rc.prop.hash_columns)};
							cand.cost = base_cost + bcost;
							cand.child_indices = {li, ri};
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
							auto out_hash = GetJoinedHashColumns(op, JoinSide::LEFT, l_keys);
							if (out_hash.empty()) {
								out_hash = GetJoinedHashColumns(op, JoinSide::RIGHT, r_keys);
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
						const auto r_partner = MapColumns(lc.prop.hash_columns, keys.left, keys.right);
						if (!r_partner.empty()) {
							eval_hash_keys(lc.prop.hash_columns, r_partner, 0.0);
						}
						const auto l_partner = MapColumns(rc.prop.hash_columns, keys.right, keys.left);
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
			vector<vector<idx_t>> candidate_hashes;
			vector<idx_t> coord_indices;
			coord_indices.reserve(op.children.size());
			double coord_cost = 0.0;
			vector<idx_t> repl_indices;
			repl_indices.reserve(op.children.size());
			double repl_cost = 0.0;
			bool all_have_replicated = worker_ok && !op.children.empty();
			vector<idx_t> worker_indices;
			worker_indices.reserve(op.children.size());
			double worker_cost = 0.0;
			bool all_have_worker = worker_ok && !op.children.empty();
			bool any_worker_part = false;

			for (idx_t c = 0; c < op.children.size(); c++) {
				const auto &cands = BuildDP(op.children[c].get());
				child_lists.push_back(&cands);
				const double crows = static_cast<double>(op.children[c].get().estimated_cardinality);
				const double cbytes = result.EstimateOpBytes(op.children[c].get());

				// Best child candidate when gathering UNION onto the Coordinator.
				double best_coord_c = DP_IMPOSSIBLE;
				idx_t best_coord_i = 0;
				double best_repl_c = DP_IMPOSSIBLE;
				idx_t best_repl_i = 0;
				double best_worker_c = DP_IMPOSSIBLE;
				idx_t best_worker_i = 0;
				for (idx_t i = 0; i < cands.size(); i++) {
					const double pull_coord =
					    cands[i].prop.IsPartitioned() ? cost_model.GatherCost(crows, cbytes) : 0.0;
					if (cands[i].cost + pull_coord < best_coord_c) {
						best_coord_c = cands[i].cost + pull_coord;
						best_coord_i = i;
					}
					if (cands[i].prop.IsReplicated() && cands[i].cost < best_repl_c) {
						best_repl_c = cands[i].cost;
						best_repl_i = i;
					}
					if (cands[i].prop.kind != PhysicalDistKind::SINGLE_COORD) {
						const double spread =
						    cands[i].prop.IsPartitioned() ? 0.0 : cost_model.RepartitionCost(crows, cbytes);
						if (cands[i].cost + spread < best_worker_c) {
							best_worker_c = cands[i].cost + spread;
							best_worker_i = i;
						}
					}
					if (cands[i].prop.IsPartitioned() && !cands[i].prop.hash_columns.empty() &&
					    std::find(candidate_hashes.begin(), candidate_hashes.end(), cands[i].prop.hash_columns) ==
					        candidate_hashes.end()) {
						candidate_hashes.push_back(cands[i].prop.hash_columns);
					}
				}
				coord_cost += best_coord_c;
				coord_indices.push_back(best_coord_i);
				if (best_repl_c < DP_IMPOSSIBLE) {
					repl_cost += best_repl_c;
					repl_indices.push_back(best_repl_i);
				} else {
					all_have_replicated = false;
				}
				if (best_worker_c < DP_IMPOSSIBLE) {
					worker_cost += best_worker_c;
					worker_indices.push_back(best_worker_i);
					any_worker_part |= cands[best_worker_i].prop.IsPartitioned();
				} else {
					all_have_worker = false;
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

			// Always emit Coordinator fallback with accurate GatherCost for every PARTITIONED branch.
			{
				DPCandidate cand;
				cand.prop = {PhysicalDistKind::SINGLE_COORD, {}};
				cand.cost = coord_cost;
				cand.child_indices = std::move(coord_indices);
				AddParetoCandidate(candidates, std::move(cand));
			}
			if (all_have_replicated) {
				DPCandidate cand;
				cand.prop = {PhysicalDistKind::REPLICATED, {}};
				cand.cost = repl_cost;
				cand.child_indices = std::move(repl_indices);
				AddParetoCandidate(candidates, std::move(cand));
			}
			if (all_have_worker && any_worker_part) {
				// Unpartitioned Worker union candidate.
				{
					DPCandidate cand;
					cand.prop = {PhysicalDistKind::PARTITIONED, {}};
					cand.cost = worker_cost;
					cand.child_indices = std::move(worker_indices);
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
						const double cbytes = result.EstimateOpBytes(op.children[c].get());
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
			const double child_bytes = result.EstimateOpBytes(op.children[0].get());

			vector<vector<idx_t>> narrow_targets;
			const auto it_int = interesting_keysets.find(&op);
			if (it_int != interesting_keysets.end() && part_cols.size() > 1) {
				for (const auto &want : it_int->second) {
					auto sub = IntersectCols(want, part_cols);
					if (!sub.empty() && sub.size() < part_cols.size() &&
					    !result.AreAllLowCardinality(op.children[0].get(), sub) &&
					    std::find(narrow_targets.begin(), narrow_targets.end(), sub) == narrow_targets.end()) {
						narrow_targets.push_back(std::move(sub));
					}
				}
			}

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
					const double repart_cost = cost_model.RepartitionCost(child_rows, child_bytes);
					{
						DPCandidate cand;
						cand.prop = {PhysicalDistKind::PARTITIONED, part_cols};
						cand.cost = child.cost + repart_cost;
						cand.child_indices = {i};
						cand.decision.preferred_hash_columns = part_cols;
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
			}
			break;
		}
		case PhysicalOperatorType::ORDER_BY: {
			const auto &child_cands = BuildDP(op.children[0].get());
			const double child_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double child_bytes = result.EstimateOpBytes(op.children[0].get());
			for (idx_t i = 0; i < child_cands.size(); i++) {
				const auto &child = child_cands[i];
				DPCandidate cand;
				if (worker_ok && child.prop.IsPartitioned() && cost_model.WorkerCount() > 1) {
					cand.prop = {PhysicalDistKind::PARTITIONED, {}};
					cand.cost = child.cost + cost_model.RepartitionCost(child_rows, child_bytes);
				} else {
					cand.prop = {worker_ok && child.prop.kind != PhysicalDistKind::SINGLE_COORD
					                 ? PhysicalDistKind::SINGLE_WORKER
					                 : PhysicalDistKind::SINGLE_COORD,
					             {}};
					cand.cost =
					    child.cost + (child.prop.IsPartitioned()
					                      ? cost_model.GatherCost(child_rows, child_bytes,
					                                              cand.prop.kind == PhysicalDistKind::SINGLE_COORD)
					                      : 0.0);
				}
				cand.child_indices = {i};
				AddParetoCandidate(candidates, std::move(cand));
			}
			break;
		}
		case PhysicalOperatorType::TOP_N:
		case PhysicalOperatorType::LIMIT:
		case PhysicalOperatorType::STREAMING_LIMIT: {
			const auto &child_cands = BuildDP(op.children[0].get());
			const double child_rows = static_cast<double>(op.children[0].get().estimated_cardinality);
			const double child_bytes = result.EstimateOpBytes(op.children[0].get());
			const double bounded_rows = MinValue(rows, child_rows);
			const double bounded_bytes = MinValue(bytes, child_bytes);
			for (idx_t i = 0; i < child_cands.size(); i++) {
				const auto &child = child_cands[i];
				DPCandidate cand;
				if (!worker_ok || child.prop.kind == PhysicalDistKind::SINGLE_COORD) {
					cand.prop = {PhysicalDistKind::SINGLE_COORD, {}};
					cand.cost = child.cost +
					            (child.prop.IsPartitioned() ? cost_model.GatherCost(child_rows, child_bytes) : 0.0);
				} else if (child.prop.IsPartitioned()) {
					// Partial TOP_N / LIMIT pushdown bounds what each Worker gathers.
					cand.prop = {PhysicalDistKind::SINGLE_WORKER, {}};
					cand.cost =
					    child.cost + cost_model.GatherCost(bounded_rows, bounded_bytes, /*to_coordinator=*/false);
				} else {
					cand.prop = {PhysicalDistKind::SINGLE_WORKER, {}};
					cand.cost = child.cost;
				}
				cand.child_indices = {i};
				AddParetoCandidate(candidates, std::move(cand));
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
			const double child_bytes = result.EstimateOpBytes(op.children[0].get());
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
			// Generic operator: pick cheapest child candidate for each child and charge GatherCost when pulling a
			// PARTITIONED child onto the Coordinator.
			double total = 0.0;
			vector<idx_t> indices;
			vector<const vector<DPCandidate> *> child_lists;
			bool any_coord = !worker_ok;
			bool any_part = false;
			for (auto &child : op.children) {
				const auto &cands = BuildDP(child.get());
				child_lists.push_back(&cands);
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
			if (any_coord) {
				for (idx_t c = 0; c < op.children.size(); c++) {
					if ((*child_lists[c])[indices[c]].prop.IsPartitioned()) {
						total += cost_model.GatherCost(static_cast<double>(op.children[c].get().estimated_cardinality),
						                               result.EstimateOpBytes(op.children[c].get()));
					}
				}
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
		if (!chosen.decision.preferred_hash_columns.empty() || !chosen.decision.union_target_hash.empty()) {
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
		const double root_bytes = result.EstimateOpBytes(root);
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
	ParquetWidthCache local_width_cache;
	ParquetWidthCache &width_cache;
	unordered_map<const PhysicalOperator *, ColumnMeta> op_meta_cache;
	unordered_map<TableIndex, ColumnMeta> cte_meta;
	unordered_map<TableIndex, CTEDemandSummary> cte_demands;
	unordered_map<TableIndex, DistributionProperty> active_cte_props;
	unordered_map<const PhysicalOperator *, vector<vector<idx_t>>> interesting_keysets;
	unordered_map<const PhysicalOperator *, vector<DPCandidate>> dp_table;
};

} // namespace

bool DistributionProperty::SatisfiesSubset(const vector<idx_t> &required) const {
	return kind == PhysicalDistKind::PARTITIONED && IsColumnSubset(hash_columns, required);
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

double PhysicalDPPlan::EstimateRowBytes(const PhysicalOperator &op) const {
	const auto it = op_column_bytes.find(&op);
	if (it != op_column_bytes.end()) {
		double sum = 0.0;
		for (const double b : it->second) {
			sum += b;
		}
		return sum;
	}
	double sum = 0.0;
	for (const auto &type : op.types) {
		sum += EstimateValueBytes(type);
	}
	return sum;
}

double PhysicalDPPlan::EstimateOpBytes(const PhysicalOperator &op) const {
	return static_cast<double>(op.estimated_cardinality) * EstimateRowBytes(op);
}

bool PhysicalDPPlan::AreAllLowCardinality(const PhysicalOperator &op, const vector<idx_t> &cols) const {
	if (cols.empty()) {
		return false;
	}
	const auto it = op_low_card_cols.find(&op);
	if (it == op_low_card_cols.end()) {
		return AreAllBoolean(op.types, cols);
	}
	return std::all_of(cols.begin(), cols.end(),
	                   [&](idx_t col) { return col < it->second.size() && static_cast<bool>(it->second[col]); });
}

PhysicalDPPlan PhysicalDPPlanner::Analyze(ClientContext &context, PhysicalOperator &root,
                                          const DistributedCostModel &cost_model, ParquetWidthCache *width_cache) {
	PhysicalDPAnalyzer analyzer(context, cost_model, width_cache);
	return analyzer.Run(root);
}

} // namespace duckskein
} // namespace duckdb
