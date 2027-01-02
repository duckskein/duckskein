#include "duckskein/planning/join_order.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/optimizer/join_order/query_graph_manager.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"
#include "duckskein/planning/two_stage_aggregate.hpp"
#include "duckskein/planning/zonemap_stats.hpp"

#include <algorithm>
#include <array>
#include <cmath>

namespace duckdb {
namespace duckskein {

namespace {

// What the whole statement tells about the relations. DuckDB has not removed the columns yet that it does not use.
struct StatementInfo {
	struct Column {
		double bytes = 0;
		idx_t uses = 0;
		bool is_low_cardinality = false;
	};
	// Partitioning required by a LogicalAggregate (GROUP BY) or LogicalWindow (PARTITION BY) above a subtree.
	struct RequiredDistribution {
		vector<ColumnBinding> bindings;
		// Table indices belonging to the join block directly below this operator (empty if separated by a barrier).
		unordered_set<TableIndex> direct_tables;
		// True for LogicalWindow PARTITION BY and non-2-stage-splittable LogicalAggregate (full row repartition).
		// False for 2-stage-splittable LogicalAggregate (tie-breaker only so selective join orders are not distorted).
		bool full_repartition = false;
	};
	column_binding_map_t<Column> columns;
	// Tables, and everything made of rows that only the Coordinator can read.
	unordered_set<TableIndex> on_coordinator;
	// Tables / subtrees with selective predicates (used for runtime-filter selectivity credit in join order search).
	unordered_set<TableIndex> filtered_tables;
	// Parquet file-footer zonemap cardinality and domain estimates keyed by base LogicalGet TableIndex.
	unordered_map<TableIndex, ZonemapEstimate> zonemap_estimates;
	// Balanced Hive partition key sets available at zero extra cost for each single-table scan or passthrough view.
	unordered_map<TableIndex, vector<vector<ColumnBinding>>> partition_keys;
	// For single-output-side SEMI/ANTI joins, each kept table index paired with the dropped side's table indices.
	// If none of a dropped side's table indices exist in the current enumerator's relation_mapping, the kept table
	// index represents that opaque composite SEMI/ANTI join and must not be credited as Hive-partitioned.
	unordered_map<TableIndex, vector<vector<TableIndex>>> semi_join_partners;
	// Passthrough column-ref aliases introduced by LogicalProjection operators (projected binding -> source binding).
	column_binding_map_t<ColumnBinding> projection_aliases;
	// Downstream GROUP BY / WINDOW PARTITION BY requirements collected across the statement.
	vector<RequiredDistribution> required_distributions;
};

// Join keys that must have equal values in the result have the same bit.
using KeySet = uint64_t;

// Where the rows of a partial result are.
struct Placement {
	bool on_coordinator = false;
	// If they are divided among the Workers: the keys whose hash selects the Worker, or none if nothing is known.
	KeySet hash_keys = 0;

	bool operator==(const Placement &other) const {
		return on_coordinator == other.on_coordinator && hash_keys == other.hash_keys;
	}
};

// The best way to join a set of relations so that the result has this placement
struct Candidate {
	unique_ptr<DPJoinNode> node;
	Placement placement;
	// The candidates for the inputs
	Placement left;
	Placement right;
};

struct PartialResult {
	double row_bytes = 0;
	vector<Candidate> candidates;
};

// The equality conditions of a join
struct JoinKeys {
	// Whether there are any. Not all of them have a bit.
	bool found = false;
	vector<pair<KeySet, KeySet>> bits;

	KeySet All(JoinSide side) const {
		KeySet result = 0;
		for (const auto &key : bits) {
			result |= side == JoinSide::LEFT ? key.first : key.second;
		}
		return result;
	}
	// Returns the keys of the other side that are equal to `keys` of this side. None if one of them is no join key.
	KeySet GetPartner(JoinSide side, KeySet keys) const {
		KeySet result = 0;
		KeySet known = 0;
		for (const auto &key : bits) {
			const auto own = side == JoinSide::LEFT ? key.first : key.second;
			if (own & keys) {
				known |= own;
				result |= side == JoinSide::LEFT ? key.second : key.first;
			}
		}
		return known == keys ? result : 0;
	}
};

JoinType GetJoinType(const DPJoinNode &node) {
	if (!node.join_operator) {
		return JoinType::INNER;
	}
	switch (node.join_operator->type) {
	case JoinOrderOperatorType::LEFT:
		return JoinType::LEFT;
	case JoinOrderOperatorType::SEMI:
		return JoinType::SEMI;
	case JoinOrderOperatorType::ANTI:
		return JoinType::ANTI;
	default:
		return JoinType::INNER;
	}
}

// DuckDB keeps the cheapest join tree for each set of relations. A more expensive one can be better for the joins above
// it, if it leaves the rows where they need them. So this keeps the cheapest one for every placement of the result.
class ClusterPlanEnumerator : public PlanEnumerator {
public:
	ClusterPlanEnumerator(QueryGraphManager &query_graph_manager, CostModel &cost_model,
	                      const QueryGraphEdges &query_graph, const StatementInfo &statement_p,
	                      const DistributedCostModel &dist_cost_model_p)
	    : PlanEnumerator(query_graph_manager, cost_model, query_graph), statement(statement_p),
	      dist_cost(dist_cost_model_p) {
		CollectColumns();
		for (const auto &equality_class : query_graph_manager.GetPredicateModel().GetEqualityClasses()) {
			const auto bit = NextKeyBit();
			for (const auto &column : equality_class.columns) {
				key_bits.emplace(column, bit);
			}
		}
		CollectInterestingKeySets();
	}

	void InitLeafPlans() override {
		auto relation_stats = query_graph_manager.relation_manager.GetRelationStats();
		unordered_map<idx_t, idx_t> relation_table_counts;
		for (const auto &entry : query_graph_manager.relation_manager.relation_mapping) {
			relation_table_counts[entry.second.index]++;
		}
		// Enrich single-table file scan relations with Parquet footer zonemap estimates BEFORE initializing
		// CardinalityEstimator so join-order DP and join cardinality estimates use exact filtered row counts.
		unordered_set<idx_t> zonemap_filtered_relations;
		column_binding_set_t upgraded_min_max_cols;
		column_binding_map_t<idx_t> normalized_domains;
		column_binding_map_t<ZonemapRange> normalized_ranges;
		for (const auto &entry : query_graph_manager.relation_manager.relation_mapping) {
			if (relation_table_counts[entry.second.index] != 1) {
				continue;
			}
			const auto z_it = statement.zonemap_estimates.find(entry.first);
			if (z_it == statement.zonemap_estimates.end()) {
				continue;
			}
			const auto &zest = z_it->second;
			auto &rstats = relation_stats[entry.second.index];
			const bool has_refined_card =
			    zest.used_zonemap || (zest.base_cardinality > 0 && zest.estimated_cardinality < rstats.cardinality);
			if (!has_refined_card && zest.column_domains.empty()) {
				continue;
			}
			if (has_refined_card) {
				zonemap_filtered_relations.insert(entry.second.index);
				rstats.cardinality = zest.estimated_cardinality;
				rstats.row_retention = zest.row_retention;
			}
			for (auto &col : rstats.columns) {
				ColumnBinding normalized;
				const bool has_norm = TryNormalize(col.binding, normalized);
				const auto dom_it = zest.column_domains.find(col.binding);
				if (dom_it != zest.column_domains.end() && has_norm) {
					normalized_domains.emplace(normalized, dom_it->second);
				}
				const auto rng_it = zest.column_ranges.find(col.binding);
				if (rng_it != zest.column_ranges.end() && has_norm) {
					normalized_ranges.emplace(normalized, rng_it->second);
				}
				// Upgrade low-cardinality foreign keys (strictly < 50% of table rows and >= 64 distinct values so
				// sampled PKs stay exact and small modulo partition buckets do not distort correlated composite joins)
				// as well as any column on a zonemap-filtered scan.
				const bool upgrade_fk_domain =
				    dom_it != zest.column_domains.end() &&
				    col.total_domain.source == DistinctCountSource::CARDINALITY &&
				    (zest.used_zonemap || (dom_it->second >= 64 && dom_it->second * 2 < zest.base_cardinality));
				if (upgrade_fk_domain) {
					col.total_domain = DistinctCount(dom_it->second, DistinctCountSource::MIN_MAX);
					if (has_norm) {
						upgraded_min_max_cols.insert(normalized);
					}
				}
				if (zest.used_zonemap) {
					col.current_domain = RelationStatisticsHelper::EstimateCurrentDomain(
					    col.total_domain, zest.base_cardinality, zest.estimated_cardinality);
					const auto bound = col.semi_anti_join_domain_evidence.GetFilterDomainBound();
					if (bound.IsValid()) {
						col.current_domain =
						    DistinctCount(MinValue(col.current_domain.distinct_count, bound.GetIndex()),
						                  DistinctCountSource::CARDINALITY);
					}
				}
			}
			rstats.CapCurrentDomainsToCardinality();
		}

		// Whenever an equality class has at least one MIN_MAX member (from DuckDB Core's scan statistics or from our
		// zonemap/FK upgrades), DuckDB's SelectTotalDomain prefers MIN_MAX over CARDINALITY. Upgrade every other
		// Parquet member of that equality class using its actual file-footer MIN_MAX domain (never a raw table
		// CARDINALITY) so SelectTotalDomain sees MAX(all real domains) instead of dividing by a narrower FK domain.
		// When at least one member is zonemap-filtered, also tighten superset domains to the active range overlap
		// bounded below by each relation's own cardinality.
		for (const auto &eq_class : query_graph_manager.GetPredicateModel().GetEqualityClasses()) {
			bool has_filtered_member = false;
			bool has_min_max_member = false;
			for (const auto &col_norm : eq_class.columns) {
				const idx_t rel_idx = col_norm.table_index.index;
				if (zonemap_filtered_relations.count(rel_idx) > 0) {
					has_filtered_member = true;
				}
				if (upgraded_min_max_cols.count(col_norm) > 0) {
					has_min_max_member = true;
				}
				if (rel_idx >= relation_stats.size()) {
					continue;
				}
				for (const auto &col : relation_stats[rel_idx].columns) {
					ColumnBinding normalized;
					if (TryNormalize(col.binding, normalized) && normalized == col_norm &&
					    col.total_domain.source == DistinctCountSource::MIN_MAX) {
						has_min_max_member = true;
					}
				}
			}
			if (!has_filtered_member && !has_min_max_member) {
				continue;
			}
			idx_t overlap_domain = 0;
			if (has_filtered_member) {
				double inter_lo = -NumericLimits<double>::Maximum();
				double inter_hi = NumericLimits<double>::Maximum();
				double min_span = NumericLimits<double>::Maximum();
				idx_t range_count = 0;
				bool any_sampled_range = false;
				for (const auto &col : eq_class.columns) {
					const auto rng_it = normalized_ranges.find(col);
					if (rng_it == normalized_ranges.end()) {
						continue;
					}
					inter_lo = MaxValue(inter_lo, rng_it->second.min_val);
					inter_hi = MinValue(inter_hi, rng_it->second.max_val);
					min_span = MinValue(min_span, (rng_it->second.max_val - rng_it->second.min_val) + 1.0);
					any_sampled_range |= rng_it->second.sampled;
					range_count++;
				}
				if (range_count >= 2 && (inter_lo <= inter_hi || !any_sampled_range)) {
					const double span = inter_lo <= inter_hi ? (inter_hi - inter_lo) + 1.0 : min_span;
					if (std::isfinite(span) && span >= 1.0 && span < 18446744073709551616.0) {
						overlap_domain = MaxValue<idx_t>(1, static_cast<idx_t>(std::round(span)));
					}
				}
			}
			for (const auto &col_norm : eq_class.columns) {
				const idx_t rel_idx = col_norm.table_index.index;
				if (rel_idx >= relation_stats.size()) {
					continue;
				}
				auto &rstats = relation_stats[rel_idx];
				const auto dom_it = normalized_domains.find(col_norm);
				for (auto &col : rstats.columns) {
					ColumnBinding normalized;
					if (!TryNormalize(col.binding, normalized) || normalized != col_norm) {
						continue;
					}
					if (dom_it != normalized_domains.end() &&
					    col.total_domain.source == DistinctCountSource::CARDINALITY) {
						col.total_domain = DistinctCount(dom_it->second, DistinctCountSource::MIN_MAX);
					}
					if (overlap_domain > 0) {
						const idx_t tightened = MaxValue(overlap_domain, rstats.cardinality);
						if (col.total_domain.distinct_count > tightened) {
							col.total_domain = DistinctCount(tightened, DistinctCountSource::MIN_MAX);
						}
					}
					if (col.current_domain.distinct_count > col.total_domain.distinct_count) {
						col.current_domain = DistinctCount(col.total_domain.distinct_count, col.current_domain.source);
					}
				}
			}
		}

		const idx_t low_card_threshold = LowCardinalityKeyThreshold(dist_cost.WorkerCount());
		for (const auto &rstats : relation_stats) {
			for (const auto &col : rstats.columns) {
				if (col.total_domain.source == DistinctCountSource::CARDINALITY ||
				    col.total_domain.distinct_count == 0 || col.total_domain.distinct_count > low_card_threshold) {
					continue;
				}
				ColumnBinding normalized;
				if (TryNormalize(col.binding, normalized)) {
					const auto bit_it = key_bits.find(normalized);
					if (bit_it != key_bits.end()) {
						low_cardinality_bits |= bit_it->second;
					}
				}
			}
		}
		if (low_cardinality_bits != 0) {
			interesting_keysets.erase(std::remove_if(interesting_keysets.begin(), interesting_keysets.end(),
			                                         [&](KeySet set) { return (set & ~low_cardinality_bits) == 0; }),
			                          interesting_keysets.end());
			if ((root_required_keys & ~low_cardinality_bits) == 0) {
				root_required_keys = 0;
				root_full_repartition = false;
			}
		}

		auto &estimator = cost_model.GetCardinalityEstimator();
		estimator.Initialize(relation_stats, query_graph_manager.GetJoinOperators());
		for (idx_t i = 0; i < relation_stats.size(); i++) {
			auto &relation_set = query_graph_manager.set_manager.GetJoinRelation(RelationIndex(i));
			auto join_node = make_uniq<DPJoinNode>(relation_set);
			join_node->cost = 0;
			join_node->cardinality = estimator.EstimateCardinality(relation_set);
			plans[relation_set] = std::move(join_node);
		}
		for (const auto &plan : plans) {
			auto &result = results[plan.first];
			result.row_bytes = GetRowBytes(plan.first);
			result.candidates.emplace_back();
			result.candidates[0].node = make_uniq<DPJoinNode>(*plan.second);
		}
		for (const auto &entry : query_graph_manager.relation_manager.relation_mapping) {
			if (statement.filtered_tables.count(entry.first)) {
				filtered_relations.insert(entry.second.index);
			}
			auto &relation = query_graph_manager.set_manager.GetJoinRelation(entry.second);
			auto &result = results.at(relation);
			if (statement.on_coordinator.count(entry.first)) {
				result.candidates[0].placement.on_coordinator = true;
				continue;
			}
			// Composite relations (e.g. non-reorderable ASOF/RIGHT/FULL joins, windows, aggregates, unions) map
			// multiple TableIndexes to the same relation; a bare LogicalGet or surviving single-table
			// LogicalProjection maps exactly one TableIndex.
			if (relation_table_counts[entry.second.index] != 1) {
				continue;
			}
			const auto partner_it = statement.semi_join_partners.find(entry.first);
			if (partner_it != statement.semi_join_partners.end()) {
				const auto &mapping = query_graph_manager.relation_manager.relation_mapping;
				bool opaque_composite = false;
				for (const auto &dropped_tables : partner_it->second) {
					const bool partner_present = std::any_of(dropped_tables.begin(), dropped_tables.end(),
					                                         [&](TableIndex t) { return mapping.count(t) > 0; });
					if (!partner_present) {
						opaque_composite = true;
						break;
					}
				}
				if (opaque_composite) {
					continue;
				}
			}
			const auto part_it = statement.partition_keys.find(entry.first);
			if (part_it == statement.partition_keys.end()) {
				continue;
			}
			for (const auto &bindings : part_it->second) {
				KeySet bits = 0;
				bool all_known = true;
				for (const auto &binding : bindings) {
					ColumnBinding normalized;
					const auto bit_it = query_graph_manager.relation_manager.TryNormalizeBinding(binding, normalized) &&
					                            normalized.table_index.index == entry.second.index
					                        ? key_bits.find(normalized)
					                        : key_bits.end();
					if (bit_it == key_bits.end() || bit_it->second == 0) {
						all_known = false;
						break;
					}
					bits |= bit_it->second;
				}
				if (all_known && bits != 0) {
					const auto &leaf = *result.candidates[0].node;
					AddCandidate(result, leaf, Placement {false, bits}, Placement {}, Placement {});
					if ((bits & ~low_cardinality_bits) != 0) {
						AddInterestingKeySet(bits);
					}
				}
			}
		}
		AddPairwiseIntersections();
	}

	bool SolveJoinOrder() override {
		if (!PlanEnumerator::SolveJoinOrder()) {
			return false;
		}
		unordered_set<RelationIndex> relations;
		for (idx_t i = 0; i < query_graph_manager.relation_manager.NumRelations(); i++) {
			relations.insert(RelationIndex(i));
		}
		auto &all = query_graph_manager.set_manager.GetJoinRelation(relations);
		const auto &all_result = results.at(all);
		const auto candidate_cost = [&](const Candidate &candidate) {
			double cost = candidate.node->cost;
			if (root_required_keys != 0) {
				const bool satisfied =
				    !candidate.placement.on_coordinator && candidate.placement.hash_keys != 0 &&
				    (candidate.placement.hash_keys & root_required_keys) == candidate.placement.hash_keys;
				if (!satisfied) {
					const double all_rows = candidate.node->cardinality.GetDouble();
					cost += root_full_repartition
					            ? dist_cost.RepartitionCost(all_rows, all_rows * all_result.row_bytes) +
					                  TWO_STAGE_AGGREGATE_TIE_BREAKER
					            : TWO_STAGE_AGGREGATE_TIE_BREAKER;
				}
			}
			return cost;
		};
		const auto &best = *std::min_element(all_result.candidates.begin(), all_result.candidates.end(),
		                                     [&](const Candidate &left, const Candidate &right) {
			                                     return candidate_cost(left) < candidate_cost(right);
		                                     });
		Choose(all, best.placement);
		return true;
	}

protected:
	optional_ptr<DPJoinNode> EmitPair(JoinRelationSet &left, JoinRelationSet &right,
	                                  const vector<reference<NeighborInfo>> &info) override {
		auto &set = query_graph_manager.set_manager.Union(left, right);
		const auto &left_plan = *plans.at(left);
		const auto &right_plan = *plans.at(right);
		const auto node = CreateJoinTree(set, info, *plans.at(left), *plans.at(right));
		if (!node) {
			return nullptr;
		}
		const double join_cost = node->cost - left_plan.cost - right_plan.cost;
		const auto &left_result = results.at(left);
		const auto &right_result = results.at(right);
		const auto type = GetJoinType(*node);
		const auto keys = GetJoinKeys(*node);

		auto &result = results[set];
		if (result.candidates.empty()) {
			result.row_bytes = GetRowBytes(set);
		}
		const double left_rows = left_plan.cardinality.GetDouble();
		const double right_rows = right_plan.cardinality.GetDouble();
		const double left_bytes = left_rows * left_result.row_bytes;
		const double right_bytes = right_rows * right_result.row_bytes;
		const auto best_left = FindBestInputs(left_result);
		const auto best_right = FindBestInputs(right_result);

		const auto add = [&](const Candidate &left_input, const Candidate &right_input, double cost,
		                     Placement placement) {
			node->cost = left_input.node->cost + right_input.node->cost + cost;
			AddCandidate(result, *node, placement, left_input.placement, right_input.placement);
		};

		// Coordinator placement depends only on whether each side is already on the Coordinator.
		const auto alone = static_cast<double>(dist_cost.WorkerCount());
		for (const auto left_input : {best_left.worker, best_left.coordinator}) {
			if (!left_input) {
				continue;
			}
			for (const auto right_input : {best_right.worker, best_right.coordinator}) {
				if (!right_input) {
					continue;
				}
				const double gather_cost =
				    (left_input->placement.on_coordinator ? 0.0 : dist_cost.GatherCost(left_rows, left_bytes)) +
				    (right_input->placement.on_coordinator ? 0.0 : dist_cost.GatherCost(right_rows, right_bytes));
				add(*left_input, *right_input, alone * join_cost + gather_cost, Placement {true, 0});
			}
		}

		// DuckDB may still swap the sides of an inner join, so that the Coordinator can send either of them.
		if (CanReplicate(type, JoinSide::RIGHT)) {
			for (const auto right_input : {best_right.worker, best_right.coordinator}) {
				if (!right_input) {
					continue;
				}
				const bool right_on_coord = right_input->placement.on_coordinator;
				if (keys.found && !dist_cost.CanBroadcastBytes(right_bytes)) {
					continue;
				}
				const double bcast_cost = right_on_coord ? dist_cost.CoordinatorBroadcastCost(right_rows, right_bytes)
				                                         : dist_cost.WorkerBroadcastCost(right_rows, right_bytes);
				const double copy_cost = join_cost + bcast_cost;
				for (const auto &left_input : left_result.candidates) {
					if (!left_input.placement.on_coordinator) {
						add(left_input, *right_input, copy_cost, left_input.placement);
					}
				}
			}
		}
		if (CanReplicate(type, JoinSide::LEFT)) {
			for (const auto left_input : {best_left.worker, best_left.coordinator}) {
				if (!left_input) {
					continue;
				}
				const bool left_on_coord = left_input->placement.on_coordinator;
				if (keys.found && !dist_cost.CanBroadcastBytes(left_bytes)) {
					continue;
				}
				const double bcast_cost = left_on_coord ? dist_cost.CoordinatorBroadcastCost(left_rows, left_bytes)
				                                        : dist_cost.WorkerBroadcastCost(left_rows, left_bytes);
				const double copy_cost = join_cost + bcast_cost;
				for (const auto &right_input : right_result.candidates) {
					if (!right_input.placement.on_coordinator) {
						add(*left_input, right_input, copy_cost, right_input.placement);
					}
				}
			}
		}

		// Hash-partitioned options require both sides on Workers and at least one equality join key.
		if (keys.found && best_left.worker && best_right.worker) {
			// Credit distributed runtime filter pruning on the probe side before its network shuffle.
			double rf_left_factor = 1.0;
			double rf_right_factor = 1.0;
			const double out_rows = node->cardinality.GetDouble();
			if (type == JoinType::INNER) {
				if (right_rows <= left_rows) {
					rf_left_factor = dist_cost.RuntimeFilterFactor(right_rows, left_rows, out_rows, IsFiltered(right));
				} else {
					rf_right_factor = dist_cost.RuntimeFilterFactor(left_rows, right_rows, out_rows, IsFiltered(left));
				}
			} else if (type == JoinType::SEMI) {
				if (right_rows <= left_rows) {
					rf_left_factor = dist_cost.RuntimeFilterFactor(right_rows, left_rows, out_rows, IsFiltered(right));
				} else {
					// Physical planning flips SEMI(small_left, large_right) to RIGHT_SEMI(large_right, small_left).
					rf_right_factor = dist_cost.RuntimeFilterFactor(left_rows, right_rows, out_rows, IsFiltered(left));
				}
			}
			const double repart_left =
			    dist_cost.RepartitionCost(left_rows * rf_left_factor, left_bytes * rf_left_factor);
			const double repart_right =
			    dist_cost.RepartitionCost(right_rows * rf_right_factor, right_bytes * rf_right_factor);

			// Repartitioning both sides is independent of input hash keys, so only the cheapest Worker pair can win.
			const auto all_left = keys.All(JoinSide::LEFT);
			const double move_both_cost = join_cost + repart_left + repart_right;
			add(*best_left.worker, *best_right.worker, move_both_cost, Placement {false, all_left});
			if (keys.bits.size() > 1 && all_left != 0) {
				std::array<KeySet, MAX_INTERESTING_KEYSETS> emitted;
				idx_t emitted_count = 0;
				for (const auto target : interesting_keysets) {
					const KeySet sub = target & all_left;
					if (sub == 0 || sub == all_left || (sub & ~low_cardinality_bits) == 0) {
						continue;
					}
					if (std::find(emitted.begin(), emitted.begin() + emitted_count, sub) !=
					    emitted.begin() + emitted_count) {
						continue;
					}
					emitted[emitted_count++] = sub;
					add(*best_left.worker, *best_right.worker, move_both_cost + SUBSET_TIE_BREAKER,
					    Placement {false, sub});
				}
			}
			// Keep a pre-partitioned right side (repartition left, or zero-shuffle if left already matches).
			const double move_left_cost = join_cost + repart_left;
			for (const auto &right_input : right_result.candidates) {
				if (right_input.placement.on_coordinator) {
					continue;
				}
				const auto partner = keys.GetPartner(JoinSide::RIGHT, right_input.placement.hash_keys);
				if (!partner) {
					continue;
				}
				const Placement target {false, partner};
				const bool best_matches = best_left.worker->placement.hash_keys == partner;
				add(*best_left.worker, right_input, best_matches ? join_cost : move_left_cost, target);
				if (!best_matches) {
					const auto match =
					    std::find_if(left_result.candidates.begin(), left_result.candidates.end(),
					                 [&](const Candidate &candidate) { return candidate.placement == target; });
					if (match != left_result.candidates.end()) {
						add(*match, right_input, join_cost, target);
					}
				}
			}
			// Keep a pre-partitioned left side and repartition the cheapest right Worker input.
			const double move_right_cost = join_cost + repart_right;
			for (const auto &left_input : left_result.candidates) {
				if (!left_input.placement.on_coordinator &&
				    keys.GetPartner(JoinSide::LEFT, left_input.placement.hash_keys)) {
					add(left_input, *best_right.worker, move_right_cost, left_input.placement);
				}
			}
		}
		plans[set] = make_uniq<DPJoinNode>(*FindCheapest(result).node);
		return plans[set].get();
	}

private:
	void CollectColumns() {
		column_binding_map_t<idx_t> positions;
		for (const auto &entry : statement.columns) {
			const auto relation = query_graph_manager.relation_manager.relation_mapping.find(entry.first.table_index);
			if (relation != query_graph_manager.relation_manager.relation_mapping.end()) {
				positions.emplace(entry.first, columns.size());
				columns.push_back({query_graph_manager.set_manager.GetJoinRelation(relation->second),
				                   entry.second.bytes,
				                   entry.second.uses,
				                   {}});
			}
		}
		for (const auto &predicate : query_graph_manager.GetPredicateModel().GetPredicates()) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    *predicate.get().GetFilter().filter, [&](const BoundColumnRefExpression &column) {
				    const auto position = positions.find(column.Binding());
				    if (position != positions.end()) {
					    columns[position->second].predicates.push_back(predicate.get().GetSet());
				    }
			    });
		}
	}

	// The size of a row of the joined relations. It has no columns that only the predicates of these joins need.
	double GetRowBytes(const JoinRelationSet &set) const {
		double bytes = 0;
		for (const auto &column : columns) {
			if (!JoinRelationSet::IsSubset(set, column.relation)) {
				continue;
			}
			const auto applied = std::count_if(
			    column.predicates.begin(), column.predicates.end(),
			    [&](const JoinRelationSet &predicate) { return JoinRelationSet::IsSubset(set, predicate); });
			if (static_cast<idx_t>(applied) < column.uses) {
				bytes += column.bytes;
			}
		}
		return bytes;
	}

	struct BestInputs {
		optional_ptr<const Candidate> worker;
		optional_ptr<const Candidate> coordinator;
	};

	static BestInputs FindBestInputs(const PartialResult &result) {
		BestInputs best;
		for (const auto &candidate : result.candidates) {
			auto &slot = candidate.placement.on_coordinator ? best.coordinator : best.worker;
			if (!slot || candidate.node->cost < slot->node->cost) {
				slot = candidate;
			}
		}
		return best;
	}

	static void AddCandidate(PartialResult &result, const DPJoinNode &node, Placement placement, Placement left,
	                         Placement right) {
		auto same_placement =
		    std::find_if(result.candidates.begin(), result.candidates.end(),
		                 [&](const Candidate &candidate) { return candidate.placement == placement; });
		if (same_placement == result.candidates.end()) {
			result.candidates.emplace_back();
			same_placement = result.candidates.end() - 1;
		} else if (same_placement->node->cost <= node.cost) {
			return;
		}
		same_placement->node = make_uniq<DPJoinNode>(node);
		same_placement->placement = placement;
		same_placement->left = left;
		same_placement->right = right;
	}

	static const Candidate &FindCheapest(const PartialResult &result) {
		return *std::min_element(
		    result.candidates.begin(), result.candidates.end(),
		    [](const Candidate &left, const Candidate &right) { return left.node->cost < right.node->cost; });
	}

	// Puts the join tree of a candidate into the plans that DuckDB builds the result from.
	void Choose(JoinRelationSet &set, Placement placement) {
		const auto &candidates = results.at(set).candidates;
		const auto &chosen = *std::find_if(candidates.begin(), candidates.end(), [&](const Candidate &candidate) {
			return candidate.placement == placement;
		});
		plans[set] = make_uniq<DPJoinNode>(*chosen.node);
		if (!chosen.node->is_leaf) {
			Choose(chosen.node->left_set, chosen.left);
			Choose(chosen.node->right_set, chosen.right);
		}
	}

	JoinKeys GetJoinKeys(const DPJoinNode &node) {
		JoinKeys keys;
		for (const auto &predicate : node.predicates) {
			AddJoinKey(node, predicate.get(), keys);
		}
		if (node.join_operator) {
			const auto &model = query_graph_manager.GetPredicateModel();
			for (const auto index : node.join_operator->costing_predicate_indices) {
				if (const auto predicate = model.GetPredicateByFilterIndex(index)) {
					AddJoinKey(node, *predicate, keys);
				}
			}
		}
		return keys;
	}

	void AddJoinKey(const DPJoinNode &node, const JoinPredicate &predicate, JoinKeys &keys) {
		if ((predicate.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
		     predicate.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
		    !predicate.HasValidJoinEndpoints()) {
			return;
		}
		keys.found = true;
		if (!predicate.HasValidEqualityBindings()) {
			return;
		}
		const bool swapped = !JoinRelationSet::IsSubset(node.left_set, predicate.GetLeftSet());
		const auto left = GetKeyBit(predicate.GetEqualityBinding(!swapped));
		const auto right = GetKeyBit(predicate.GetEqualityBinding(swapped));
		if (left && right) {
			keys.bits.emplace_back(left, right);
		}
	}

	KeySet GetKeyBit(const ColumnBinding &column) {
		const auto entry = key_bits.find(column);
		return entry != key_bits.end() ? entry->second : key_bits.emplace(column, NextKeyBit()).first->second;
	}

	// Returns no bit if there are too many keys. It is then not known that rows are partitioned by them.
	KeySet NextKeyBit() {
		const auto bit = next_key_bit;
		next_key_bit <<= 1;
		return bit;
	}

	bool TryNormalize(ColumnBinding binding, ColumnBinding &normalized) const {
		for (idx_t hops = 0; hops < 64; hops++) {
			if (query_graph_manager.relation_manager.TryNormalizeBinding(binding, normalized)) {
				return true;
			}
			const auto it = statement.projection_aliases.find(binding);
			if (it == statement.projection_aliases.end()) {
				return false;
			}
			binding = it->second;
		}
		return false;
	}

	void AddInterestingKeySet(KeySet set) {
		if (interesting_keysets.size() < MAX_INTERESTING_KEYSETS &&
		    std::find(interesting_keysets.begin(), interesting_keysets.end(), set) == interesting_keysets.end()) {
			interesting_keysets.push_back(set);
		}
	}

	bool IsDirectConsumer(const StatementInfo::RequiredDistribution &req) const {
		const auto &mapping = query_graph_manager.relation_manager.relation_mapping;
		if (req.direct_tables.empty() || req.direct_tables.size() != mapping.size()) {
			return false;
		}
		return std::all_of(mapping.begin(), mapping.end(), [&](const pair<const TableIndex, RelationIndex> &entry) {
			return req.direct_tables.count(entry.first) > 0;
		});
	}

	void CollectInterestingKeySets() {
		reference_map_t<JoinRelationSet, unordered_map<idx_t, KeySet>> edge_keys;
		for (const auto &pred_ref : query_graph_manager.GetPredicateModel().GetPredicates()) {
			const auto &predicate = pred_ref.get();
			if ((predicate.GetComparisonType() != ExpressionType::COMPARE_EQUAL &&
			     predicate.GetComparisonType() != ExpressionType::COMPARE_NOT_DISTINCT_FROM) ||
			    !predicate.HasValidJoinEndpoints() || !predicate.HasValidEqualityBindings()) {
				continue;
			}
			const auto &left_binding = predicate.GetEqualityBinding(true);
			const auto &right_binding = predicate.GetEqualityBinding(false);
			const auto left_bit = GetKeyBit(left_binding);
			const auto right_bit = GetKeyBit(right_binding);
			auto &per_relation = edge_keys[predicate.GetSet()];
			if (left_bit) {
				per_relation[left_binding.table_index.index] |= left_bit;
			}
			if (right_bit) {
				per_relation[right_binding.table_index.index] |= right_bit;
			}
		}
		for (const auto &col_entry : statement.columns) {
			if (!col_entry.second.is_low_cardinality) {
				continue;
			}
			ColumnBinding normalized;
			if (TryNormalize(col_entry.first, normalized)) {
				const auto bit_it = key_bits.find(normalized);
				if (bit_it != key_bits.end()) {
					low_cardinality_bits |= bit_it->second;
				}
			}
		}
		for (const auto &edge : edge_keys) {
			for (const auto &rel_entry : edge.second) {
				if ((rel_entry.second & ~low_cardinality_bits) != 0) {
					AddInterestingKeySet(rel_entry.second);
				}
			}
		}
		for (const auto &req : statement.required_distributions) {
			KeySet req_bits = 0;
			bool all_normalized = !req.bindings.empty();
			for (const auto &binding : req.bindings) {
				ColumnBinding normalized;
				if (!TryNormalize(binding, normalized)) {
					all_normalized = false;
					break;
				}
				const auto bit_it = key_bits.find(normalized);
				if (bit_it != key_bits.end()) {
					req_bits |= bit_it->second;
				}
			}
			if (!all_normalized || req_bits == 0 || (req_bits & ~low_cardinality_bits) == 0) {
				continue;
			}
			AddInterestingKeySet(req_bits);
			if (root_required_keys == 0 && IsDirectConsumer(req)) {
				root_required_keys = req_bits;
				root_full_repartition = req.full_repartition;
			}
		}
	}

	void AddPairwiseIntersections() {
		const idx_t base_count = interesting_keysets.size();
		for (idx_t i = 0; i < base_count && interesting_keysets.size() < MAX_INTERESTING_KEYSETS; i++) {
			for (idx_t j = i + 1; j < base_count && interesting_keysets.size() < MAX_INTERESTING_KEYSETS; j++) {
				const KeySet inter = interesting_keysets[i] & interesting_keysets[j];
				if (inter != 0 && (inter & ~low_cardinality_bits) != 0) {
					AddInterestingKeySet(inter);
				}
			}
		}
	}

	bool IsFiltered(const JoinRelationSet &set) const {
		for (idx_t i = 0; i < set.count; i++) {
			if (filtered_relations.count(set.relations[i].index)) {
				return true;
			}
		}
		return false;
	}

	struct Column {
		reference<JoinRelationSet> relation;
		double bytes;
		idx_t uses;
		// The relations of each predicate that uses it, once for each use
		vector<reference<JoinRelationSet>> predicates;
	};

	// Tiny epsilon so full join keys always win when no downstream operator benefits from a strict subset.
	static constexpr double SUBSET_TIE_BREAKER = 1e-6;
	// Small tie-breaker for 2-stage-splittable aggregates: outweighs SUBSET_TIE_BREAKER without distorting join costs.
	static constexpr double TWO_STAGE_AGGREGATE_TIE_BREAKER = 1.0;
	static constexpr idx_t MAX_INTERESTING_KEYSETS = 64;

	const StatementInfo &statement;
	const DistributedCostModel dist_cost;
	unordered_set<idx_t> filtered_relations;
	vector<Column> columns;
	column_binding_map_t<KeySet> key_bits;
	KeySet next_key_bit = 1;
	KeySet low_cardinality_bits = 0;
	vector<KeySet> interesting_keysets;
	KeySet root_required_keys = 0;
	bool root_full_repartition = false;
	reference_map_t<JoinRelationSet, PartialResult> results;
};

class ClusterJoinOrderSearch : public JoinOrderSearch {
public:
	ClusterJoinOrderSearch(ClientContext &context_p, const LogicalOperator &plan,
	                       const DistributedCostModel &dist_cost_p, shared_ptr<ParquetWidthCache> width_cache_p)
	    : context(context_p), dist_cost(dist_cost_p),
	      parquet_width_cache(width_cache_p ? std::move(width_cache_p) : make_shared_ptr<ParquetWidthCache>()) {
		ReadStatement(plan);
		EnrichColumnMetadata();
	}

	unique_ptr<PlanEnumerator> CreateEnumerator(QueryGraphManager &query_graph_manager, CostModel &cost_model,
	                                            const QueryGraphEdges &query_graph) override {
		return make_uniq<ClusterPlanEnumerator>(query_graph_manager, cost_model, query_graph, statement, dist_cost);
	}

private:
	struct SubtreeInfo {
		bool on_coordinator = false;
		bool is_filtered = false;
		vector<vector<ColumnBinding>> partition_keys;
		vector<TableIndex> tables;
		// Table indices that RelationManager registers when this subtree acts as a join relation.
		unordered_set<TableIndex> output_tables;
		// Table indices of the reorderable join block directly below this operator (empty if behind a barrier).
		unordered_set<TableIndex> direct_tables;
	};

	// Probes whether a LogicalAggregate supports 2-stage state splitting without letting user-catalog or non-rebindable
	// aggregates abort logical join-order optimization; Fragmenter still owns Coordinator/local fallback.
	static bool CanSplitAggregate(ClientContext &context, const LogicalAggregate &aggr) {
		try {
			TwoStageAggregate split;
			return TrySplitAggregate(context, aggr.groups, aggr.expressions, {}, split);
		} catch (const std::exception &ex) {
			const ErrorData error(ex);
			if (error.Type() == ExceptionType::INTERRUPT || error.Type() == ExceptionType::INTERNAL ||
			    error.Type() == ExceptionType::FATAL || error.Type() == ExceptionType::OUT_OF_MEMORY) {
				throw;
			}
			return false;
		}
	}

	// Extracts direct BoundColumnRefExpression bindings if every expression is a column reference and not all BOOLEAN.
	static vector<ColumnBinding> ExtractColumnBindings(const vector<unique_ptr<Expression>> &expressions) {
		vector<ColumnBinding> bindings;
		bool any_non_boolean = false;
		for (const auto &expr : expressions) {
			if (expr->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
				return {};
			}
			any_non_boolean |= expr->GetReturnType().id() != LogicalTypeId::BOOLEAN;
			bindings.push_back(expr->Cast<BoundColumnRefExpression>().Binding());
		}
		return any_non_boolean ? bindings : vector<ColumnBinding>();
	}

	static vector<vector<ColumnBinding>> ProjectPartitionKeys(const LogicalProjection &proj,
	                                                          const vector<vector<ColumnBinding>> &child_keys) {
		vector<vector<ColumnBinding>> mapped;
		for (const auto &key_set : child_keys) {
			vector<ColumnBinding> out;
			out.reserve(key_set.size());
			bool all_found = true;
			for (const auto &binding : key_set) {
				optional_idx projected_col;
				for (idx_t i = 0; i < proj.expressions.size(); i++) {
					if (proj.expressions[i]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
					    proj.expressions[i]->Cast<BoundColumnRefExpression>().Binding() == binding) {
						projected_col = i;
						break;
					}
				}
				if (!projected_col.IsValid()) {
					all_found = false;
					break;
				}
				out.emplace_back(proj.table_index, ProjectionIndex(projected_col.GetIndex()));
			}
			if (all_found && !out.empty()) {
				mapped.push_back(std::move(out));
			}
		}
		return mapped;
	}

	void EnrichColumnMetadata() {
		for (auto &entry : statement.columns) {
			ColumnBinding resolved = entry.first;
			for (idx_t hops = 0; hops < 64; hops++) {
				const auto alias_it = statement.projection_aliases.find(resolved);
				if (alias_it == statement.projection_aliases.end()) {
					break;
				}
				resolved = alias_it->second;
			}
			const auto z_it = statement.zonemap_estimates.find(resolved.table_index);
			if (z_it == statement.zonemap_estimates.end()) {
				continue;
			}
			const auto &zest = z_it->second;
			const auto w_it = zest.column_widths.find(resolved);
			if (w_it != zest.column_widths.end()) {
				entry.second.bytes = MaxValue(entry.second.bytes, w_it->second);
			}
			if (zest.low_cardinality_columns.count(resolved) > 0) {
				entry.second.is_low_cardinality = true;
			}
		}
	}

	// Walks the logical plan bottom-up to collect Coordinator-bound tables, column widths, and single-table Hive
	// partition placements (propagated through row-wise filters and views/projections).
	SubtreeInfo ReadStatement(const LogicalOperator &op) {
		SubtreeInfo info;
		if (op.type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE) {
			const auto &cte = op.Cast<LogicalMaterializedCTE>();
			const auto body_info = ReadStatement(*cte.children[0]);
			const auto prev_coord = cte_on_coordinator.find(cte.table_index);
			const bool had_prev_coord = prev_coord != cte_on_coordinator.end();
			const bool prev_coord_val = had_prev_coord ? prev_coord->second : false;
			const auto prev_filt = cte_is_filtered.find(cte.table_index);
			const bool had_prev_filt = prev_filt != cte_is_filtered.end();
			const bool prev_filt_val = had_prev_filt ? prev_filt->second : false;
			cte_on_coordinator[cte.table_index] = body_info.on_coordinator;
			cte_is_filtered[cte.table_index] = body_info.is_filtered;
			const auto consumer_info = ReadStatement(*cte.children[1]);
			if (had_prev_coord) {
				cte_on_coordinator[cte.table_index] = prev_coord_val;
			} else {
				cte_on_coordinator.erase(cte.table_index);
			}
			if (had_prev_filt) {
				cte_is_filtered[cte.table_index] = prev_filt_val;
			} else {
				cte_is_filtered.erase(cte.table_index);
			}
			info.on_coordinator = body_info.on_coordinator || consumer_info.on_coordinator;
			info.is_filtered = consumer_info.is_filtered;
			info.tables.insert(info.tables.end(), body_info.tables.begin(), body_info.tables.end());
			info.tables.insert(info.tables.end(), consumer_info.tables.begin(), consumer_info.tables.end());
			info.output_tables = consumer_info.output_tables;
			info.direct_tables = consumer_info.direct_tables;
		} else {
			vector<SubtreeInfo> child_infos;
			child_infos.reserve(op.children.size());
			for (const auto &child : op.children) {
				child_infos.push_back(ReadStatement(*child));
				info.on_coordinator |= child_infos.back().on_coordinator;
				info.tables.insert(info.tables.end(), child_infos.back().tables.begin(),
				                   child_infos.back().tables.end());
			}
			const auto union_child_output_tables = [&]() {
				for (const auto &child_info : child_infos) {
					info.output_tables.insert(child_info.output_tables.begin(), child_info.output_tables.end());
				}
			};
			switch (op.type) {
			case LogicalOperatorType::LOGICAL_GET: {
				const auto &get = op.Cast<LogicalGet>();
				info.is_filtered = get.table_filters.HasFilters() || get.table_filters.HasMultiColumnFilters();
				info.on_coordinator = !ReadsFiles(op);
				if (!info.on_coordinator) {
					EstimateRowsByFileSize(context, get);
					auto zest = EstimateParquetZonemapScan(context, get, {}, dist_cost.WorkerCount(),
					                                       parquet_width_cache.get());
					if (zest.used_zonemap ||
					    (zest.base_cardinality > 0 && zest.estimated_cardinality < zest.base_cardinality) ||
					    !zest.column_domains.empty() || !zest.column_widths.empty() ||
					    !zest.low_cardinality_columns.empty()) {
						statement.zonemap_estimates[get.table_index] = std::move(zest);
					}
					info.partition_keys =
					    FindBalancedLogicalPartitions(context, get, NumericCast<uint32_t>(dist_cost.WorkerCount()));
					if (!info.partition_keys.empty()) {
						statement.partition_keys.emplace(get.table_index, info.partition_keys);
					}
					info.tables.push_back(get.table_index);
				}
				info.output_tables.insert(get.table_index);
				break;
			}
			case LogicalOperatorType::LOGICAL_FILTER:
				info.is_filtered = true;
				if (!child_infos.empty()) {
					if (op.children.size() == 1 && op.children[0]->type == LogicalOperatorType::LOGICAL_GET &&
					    ReadsFiles(*op.children[0])) {
						const auto &get = op.children[0]->Cast<LogicalGet>();
						const auto &filter = op.Cast<LogicalFilter>();
						vector<const Expression *> extra;
						extra.reserve(filter.expressions.size());
						for (const auto &expr : filter.expressions) {
							extra.push_back(expr.get());
						}
						auto zest = EstimateParquetZonemapScan(context, get, extra, dist_cost.WorkerCount(),
						                                       parquet_width_cache.get());
						if (zest.used_zonemap ||
						    (zest.base_cardinality > 0 && zest.estimated_cardinality < zest.base_cardinality) ||
						    !zest.column_domains.empty() || !zest.column_widths.empty() ||
						    !zest.low_cardinality_columns.empty()) {
							statement.zonemap_estimates[get.table_index] = std::move(zest);
						}
					}
					info.partition_keys = std::move(child_infos[0].partition_keys);
					info.output_tables = std::move(child_infos[0].output_tables);
					info.direct_tables = std::move(child_infos[0].direct_tables);
				}
				break;
			case LogicalOperatorType::LOGICAL_SECURE_VIEW:
				if (!child_infos.empty()) {
					info.is_filtered = child_infos[0].is_filtered;
					info.partition_keys = std::move(child_infos[0].partition_keys);
					info.output_tables = std::move(child_infos[0].output_tables);
					info.direct_tables = std::move(child_infos[0].direct_tables);
				}
				break;
			case LogicalOperatorType::LOGICAL_PROJECTION: {
				const auto &proj = op.Cast<LogicalProjection>();
				for (idx_t i = 0; i < proj.expressions.size(); i++) {
					if (proj.expressions[i]->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
						statement.projection_aliases.emplace(
						    ColumnBinding(proj.table_index, ProjectionIndex(i)),
						    proj.expressions[i]->Cast<BoundColumnRefExpression>().Binding());
					}
				}
				if (child_infos.size() == 1) {
					info.is_filtered = child_infos[0].is_filtered;
					info.direct_tables = std::move(child_infos[0].direct_tables);
					if (!child_infos[0].partition_keys.empty()) {
						info.partition_keys = ProjectPartitionKeys(proj, child_infos[0].partition_keys);
						if (!info.partition_keys.empty()) {
							statement.partition_keys.emplace(proj.table_index, info.partition_keys);
						}
						info.tables.push_back(proj.table_index);
					}
				}
				info.output_tables.insert(proj.table_index);
				break;
			}
			case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY: {
				const auto &aggr = op.Cast<LogicalAggregate>();
				const bool single_grouping_set =
				    aggr.grouping_functions.empty() &&
				    (aggr.grouping_sets.empty() ||
				     (aggr.grouping_sets.size() == 1 && aggr.grouping_sets[0].size() == aggr.groups.size()));
				if (single_grouping_set && !aggr.groups.empty() && child_infos.size() == 1) {
					auto bindings = ExtractColumnBindings(aggr.groups);
					if (!bindings.empty()) {
						const bool full_repartition = !CanSplitAggregate(context, aggr);
						statement.required_distributions.push_back(
						    {std::move(bindings), child_infos[0].direct_tables, full_repartition});
					}
				}
				if (child_infos.size() == 1) {
					info.is_filtered = child_infos[0].is_filtered;
				}
				for (const auto &index : op.GetTableIndex()) {
					info.output_tables.insert(index);
				}
				break;
			}
			case LogicalOperatorType::LOGICAL_WINDOW: {
				if (child_infos.size() == 1) {
					info.is_filtered = child_infos[0].is_filtered;
					bool recorded_direct = false;
					for (const auto &expr : op.expressions) {
						const auto &wexpr = expr->Cast<BoundWindowExpression>();
						if (wexpr.Partitions().empty()) {
							continue;
						}
						auto bindings = ExtractColumnBindings(wexpr.Partitions());
						if (bindings.empty()) {
							continue;
						}
						if (!recorded_direct) {
							statement.required_distributions.push_back(
							    {std::move(bindings), child_infos[0].direct_tables, /*full_repartition=*/true});
							recorded_direct = true;
						} else {
							statement.required_distributions.push_back({std::move(bindings), {}, false});
						}
					}
					info.output_tables = std::move(child_infos[0].output_tables);
				}
				for (const auto &index : op.GetTableIndex()) {
					info.output_tables.insert(index);
				}
				break;
			}
			case LogicalOperatorType::LOGICAL_LIMIT:
			case LogicalOperatorType::LOGICAL_SAMPLE:
			case LogicalOperatorType::LOGICAL_TOP_N:
			case LogicalOperatorType::LOGICAL_ORDER_BY:
			case LogicalOperatorType::LOGICAL_DISTINCT:
				if (op.type == LogicalOperatorType::LOGICAL_LIMIT || op.type == LogicalOperatorType::LOGICAL_SAMPLE ||
				    op.type == LogicalOperatorType::LOGICAL_TOP_N) {
					info.is_filtered = true;
				} else if (child_infos.size() == 1) {
					info.is_filtered = child_infos[0].is_filtered;
				}
				// An ordering, deduplicating, or row-slicing operator directly over a single scan (not over a join)
				// breaks its file partitioning.
				if (child_infos.size() == 1 && !child_infos[0].partition_keys.empty()) {
					for (const auto &table : child_infos[0].tables) {
						statement.partition_keys.erase(table);
					}
				}
				union_child_output_tables();
				break;
			case LogicalOperatorType::LOGICAL_ANY_JOIN:
				// LogicalAnyJoin is always non-reorderable (lowering to BlockwiseNLJoin) and never preserves a direct
				// single-scan child's Hive partitioning, without stripping inner multi-way joins below a child
				// optimizer.
				for (const auto &child_info : child_infos) {
					if (!child_info.partition_keys.empty()) {
						for (const auto &table : child_info.tables) {
							statement.partition_keys.erase(table);
						}
					}
				}
				union_child_output_tables();
				break;
			case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
				union_child_output_tables();
				info.direct_tables = info.output_tables;
				break;
			case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
			case LogicalOperatorType::LOGICAL_DELIM_JOIN:
				if (child_infos.size() == 2) {
					const auto join_type = op.Cast<LogicalJoin>().join_type;
					const bool left_only = join_type == JoinType::SEMI || join_type == JoinType::ANTI;
					const bool right_only = join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI;
					if (left_only || right_only) {
						info.is_filtered = true;
						const idx_t kept = left_only ? 0 : 1;
						const idx_t dropped = left_only ? 1 : 0;
						if (!child_infos[kept].partition_keys.empty() && !child_infos[dropped].tables.empty()) {
							for (const auto &table : child_infos[kept].tables) {
								if (statement.partition_keys.count(table)) {
									statement.semi_join_partners[table].push_back(child_infos[dropped].tables);
								}
							}
						}
					}
					union_child_output_tables();
					for (const auto &index : op.GetTableIndex()) {
						info.output_tables.insert(index);
					}
					const bool reorderable = op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN &&
					                         (join_type == JoinType::INNER || join_type == JoinType::LEFT ||
					                          join_type == JoinType::SEMI || join_type == JoinType::ANTI);
					if (reorderable) {
						info.direct_tables = info.output_tables;
					}
				}
				break;
			case LogicalOperatorType::LOGICAL_CTE_REF: {
				const auto &ref = op.Cast<LogicalCTERef>();
				const auto it = cte_on_coordinator.find(ref.cte_index);
				info.on_coordinator = it == cte_on_coordinator.end() ? true : it->second;
				const auto fit = cte_is_filtered.find(ref.cte_index);
				info.is_filtered = fit != cte_is_filtered.end() && fit->second;
				info.output_tables.insert(ref.table_index);
				break;
			}
			case LogicalOperatorType::LOGICAL_DELIM_GET:
				info.on_coordinator = true;
				for (const auto &index : op.GetTableIndex()) {
					info.output_tables.insert(index);
				}
				break;
			default: {
				const auto own = op.GetTableIndex();
				if (!own.empty()) {
					info.output_tables.insert(own.begin(), own.end());
				} else {
					union_child_output_tables();
				}
				break;
			}
			}
		}
		for (const auto &index : op.GetTableIndex()) {
			info.tables.push_back(index);
		}
		if (info.on_coordinator) {
			for (const auto &index : op.GetTableIndex()) {
				statement.on_coordinator.insert(index);
			}
		}
		if (info.is_filtered) {
			// Record only this operator's own table index (or the sole table below a single-table filter/limit) so
			// binary joins never propagate `filtered` virally to unrelated sibling tables.
			const auto own = op.GetTableIndex();
			for (const auto &index : own) {
				statement.filtered_tables.insert(index);
			}
			if (own.empty() && info.output_tables.size() == 1) {
				statement.filtered_tables.insert(*info.output_tables.begin());
			}
		}
		LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expression) {
			ExpressionIterator::VisitExpression<BoundColumnRefExpression>(
			    **expression, [&](const BoundColumnRefExpression &column) {
				    auto &used = statement.columns[column.Binding()];
				    used.bytes = EstimateValueBytes(column.GetReturnType());
				    used.uses++;
				    used.is_low_cardinality |= column.GetReturnType().id() == LogicalTypeId::BOOLEAN;
			    });
		});
		return info;
	}

	ClientContext &context;
	const DistributedCostModel dist_cost;
	StatementInfo statement;
	shared_ptr<ParquetWidthCache> parquet_width_cache;
	unordered_map<TableIndex, bool> cte_on_coordinator;
	unordered_map<TableIndex, bool> cte_is_filtered;
};

} // namespace

unique_ptr<JoinOrderSearch> MakeJoinOrderSearch(ClientContext &context, const LogicalOperator &statement,
                                                const DistributedCostModel &cost_model,
                                                shared_ptr<ParquetWidthCache> width_cache) {
	return make_uniq<ClusterJoinOrderSearch>(context, statement, cost_model, std::move(width_cache));
}

} // namespace duckskein
} // namespace duckdb
