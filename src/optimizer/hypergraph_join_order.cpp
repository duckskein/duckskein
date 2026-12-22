#include "duckskein/optimizer/hypergraph_join_order.hpp"

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/optimizer/column_binding_replacer.hpp"
#include "duckdb/optimizer/join_order/join_order_optimizer.hpp"
#include "duckdb/optimizer/relation_statistics/relation_statistics_helper.hpp"
#include "duckdb/planner/column_binding_map.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/joinside.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_cte.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_join.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <utility>

namespace duckdb {
namespace duckskein {

namespace {

constexpr double MIN_SELECTIVITY = 1.0e-9;
constexpr double COST_TIE_EPS = 1.0e-12;
constexpr double NET_TIE_EPS = 1.0e-9;
constexpr double DEFAULT_ROW_BYTES = 32.0;

uint64_t AllBitsMask(uint32_t count) {
	if (count == 0) {
		return 0ULL;
	}
	if (count >= MAX_HYPERGRAPH_RELATIONS) {
		return ~0ULL;
	}
	return (1ULL << count) - 1ULL;
}

uint64_t LowestBit(uint64_t mask) {
	return mask & (~mask + 1ULL);
}

// Safe across all 64 bit positions (including bit 63) without shift-by-64 UB.
uint64_t ExclusionUpToBit(uint64_t single_bit) {
	return single_bit | (single_bit - 1ULL);
}

uint32_t Popcount64(uint64_t mask) {
#if defined(__GNUC__) || defined(__clang__)
	return static_cast<uint32_t>(__builtin_popcountll(mask));
#else
	uint32_t count = 0;
	while (mask != 0) {
		mask &= (mask - 1ULL);
		count++;
	}
	return count;
#endif
}

uint32_t HighestBitIndex(uint64_t mask) {
#if defined(__GNUC__) || defined(__clang__)
	return static_cast<uint32_t>(63 - __builtin_clzll(mask));
#else
	uint32_t idx = 0;
	while (mask >>= 1ULL) {
		idx++;
	}
	return idx;
#endif
}

bool IsSupportedJoinType(JoinType join_type) {
	switch (join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::RIGHT:
	case JoinType::OUTER:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		return true;
	default:
		return false;
	}
}

bool IsLeftPreservingJoin(JoinType join_type) {
	switch (join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
		return true;
	default:
		return false;
	}
}

// Moerkotte & Neumann 2013 (SIGMOD) Table 2: (e1 a e2) b e3 == e1 a (e2 b e3).
bool IsAssociative(const JoinOperatorTreeNode &a, const JoinOperatorTreeNode &b) {
	switch (a.join_type) {
	case JoinType::INNER:
		return IsLeftPreservingJoin(b.join_type);
	case JoinType::LEFT:
		return b.join_type == JoinType::LEFT && b.rejects_nulls_left;
	case JoinType::RIGHT:
		if (IsLeftPreservingJoin(b.join_type)) {
			return true;
		}
		return (b.join_type == JoinType::RIGHT || b.join_type == JoinType::OUTER) && a.rejects_nulls_right;
	case JoinType::OUTER:
		if (b.join_type == JoinType::LEFT) {
			return b.rejects_nulls_left;
		}
		return b.join_type == JoinType::OUTER && a.rejects_nulls_right && b.rejects_nulls_left;
	default:
		// SEMI, ANTI, MARK, and SINGLE drop right-hand columns (or break associativity), per Moerkotte & Neumann
		// 2013 Table 2.
		return false;
	}
}

// Moerkotte & Neumann 2013 Table 3 (L-Asscom): (e1 a e2) b e3 == (e1 b e3) a e2.
bool IsLeftAsscom(const JoinOperatorTreeNode &a, const JoinOperatorTreeNode &b) {
	if (IsLeftPreservingJoin(a.join_type) && IsLeftPreservingJoin(b.join_type)) {
		return true;
	}
	if (a.join_type == JoinType::OUTER && b.join_type == JoinType::LEFT) {
		return b.rejects_nulls_left;
	}
	if (a.join_type == JoinType::LEFT && b.join_type == JoinType::OUTER) {
		return a.rejects_nulls_left;
	}
	if (a.join_type == JoinType::OUTER && b.join_type == JoinType::OUTER) {
		return a.rejects_nulls_left && b.rejects_nulls_left;
	}
	return false;
}

// Moerkotte & Neumann 2013 Table 3 (R-Asscom): e1 a (e2 b e3) == e2 b (e1 a e3).
bool IsRightAsscom(const JoinOperatorTreeNode &a, const JoinOperatorTreeNode &b) {
	if (a.join_type == JoinType::INNER && b.join_type == JoinType::INNER) {
		return true;
	}
	if (a.join_type == JoinType::RIGHT && b.join_type == JoinType::RIGHT) {
		return true;
	}
	if (a.join_type == JoinType::RIGHT && b.join_type == JoinType::OUTER) {
		return a.rejects_nulls_right;
	}
	if (a.join_type == JoinType::OUTER && b.join_type == JoinType::RIGHT) {
		return b.rejects_nulls_right;
	}
	if (a.join_type == JoinType::OUTER && b.join_type == JoinType::OUTER) {
		return a.rejects_nulls_right && b.rejects_nulls_right;
	}
	return false;
}

uint64_t IntersectOrFull(uint64_t input_rels, uint64_t ses) {
	const uint64_t inter = input_rels & ses;
	return inter != 0 ? inter : input_rels;
}

void AppendUniqueConflictRule(vector<ConflictRule> &rules, uint64_t trigger, uint64_t requirement) {
	if (trigger == 0 || requirement == 0) {
		return;
	}
	for (const auto &existing : rules) {
		if (existing.trigger == trigger && existing.requirement == requirement) {
			return;
		}
	}
	rules.push_back({trigger, requirement});
}

struct AnalyzedTreeOp {
	const JoinOperatorTreeNode *node = nullptr;
	uint64_t left_rels = 0;
	uint64_t right_rels = 0;
	uint64_t ses = 0;
};

struct TreeSubtreeInfo {
	uint64_t rels = 0;
	vector<AnalyzedTreeOp> ops;
};

TreeSubtreeInfo CollectTreeOperators(const JoinOperatorTreeNode &node, uint64_t all_mask,
                                     vector<Hyperedge> &out_edges) {
	if (node.is_leaf) {
		if (node.rel_id >= MAX_HYPERGRAPH_RELATIONS || ((1ULL << node.rel_id) & all_mask) == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_OPERATOR_TREE_LEAF",
			                    "JoinOperatorTreeNode leaf rel_id is out of range for this hypergraph");
		}
		TreeSubtreeInfo info;
		info.rels = 1ULL << node.rel_id;
		return info;
	}
	if (!node.left || !node.right) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_OPERATOR_TREE_NODE",
		                    "Internal JoinOperatorTreeNode must have non-null left and right children");
	}
	if (!IsSupportedJoinType(node.join_type)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNSUPPORTED_JOIN_TYPE",
		                    "Unsupported JoinType in JoinOperatorTreeNode");
	}

	auto left_info = CollectTreeOperators(*node.left, all_mask, out_edges);
	auto right_info = CollectTreeOperators(*node.right, all_mask, out_edges);
	if ((left_info.rels & right_info.rels) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "OVERLAPPING_OPERATOR_SUBTREES",
		                    "JoinOperatorTreeNode left and right subtrees share relations");
	}

	const uint64_t eff_ses_left = (node.ses_left != 0) ? node.ses_left : left_info.rels;
	const uint64_t eff_ses_right = (node.ses_right != 0) ? node.ses_right : right_info.rels;
	if ((eff_ses_left & ~left_info.rels) != 0 || (eff_ses_right & ~right_info.rels) != 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_OPERATOR_SES",
		                    "JoinOperatorTreeNode SES masks must lie within their respective child subtrees");
	}
	const uint64_t ses = eff_ses_left | eff_ses_right;

	// Algorithm CD-C (Moerkotte & Neumann 2013): derive conflict rules against all descendant operators.
	vector<ConflictRule> rules;
	for (const auto &child : left_info.ops) {
		if (!IsAssociative(*child.node, node)) {
			AppendUniqueConflictRule(rules, child.right_rels, IntersectOrFull(child.left_rels, child.ses));
		}
		if (!IsLeftAsscom(*child.node, node)) {
			AppendUniqueConflictRule(rules, child.left_rels, IntersectOrFull(child.right_rels, child.ses));
		}
	}
	for (const auto &child : right_info.ops) {
		if (!IsAssociative(node, *child.node)) {
			AppendUniqueConflictRule(rules, child.left_rels, IntersectOrFull(child.right_rels, child.ses));
		}
		if (!IsRightAsscom(node, *child.node)) {
			AppendUniqueConflictRule(rules, child.right_rels, IntersectOrFull(child.left_rels, child.ses));
		}
	}

	// Absorb triggered conflict rules into TES until fixpoint.
	uint64_t tes = ses;
	bool changed = true;
	while (changed) {
		changed = false;
		for (const auto &rule : rules) {
			if ((tes & rule.trigger) != 0 && (tes & rule.requirement) != rule.requirement) {
				tes |= rule.requirement;
				changed = true;
			}
		}
	}

	vector<ConflictRule> remaining_rules;
	for (const auto &rule : rules) {
		if ((tes & rule.requirement) != rule.requirement) {
			remaining_rules.push_back(rule);
		}
	}

	Hyperedge edge;
	edge.left_mask = eff_ses_left;
	edge.right_mask = eff_ses_right;
	edge.join_type = node.join_type;
	edge.left_key_id = node.left_key_id;
	edge.right_key_id = node.right_key_id;
	edge.selectivity = node.selectivity;
	edge.has_equality = node.has_equality;
	edge.tes_left = (tes & left_info.rels) != 0 ? (tes & left_info.rels) : left_info.rels;
	edge.tes_right = (tes & right_info.rels) != 0 ? (tes & right_info.rels) : right_info.rels;
	edge.conflict_rules = std::move(remaining_rules);
	edge.rejects_nulls_left = node.rejects_nulls_left;
	edge.rejects_nulls_right = node.rejects_nulls_right;
	out_edges.push_back(std::move(edge));

	TreeSubtreeInfo combined;
	combined.rels = left_info.rels | right_info.rels;
	combined.ops = std::move(left_info.ops);
	combined.ops.insert(combined.ops.end(), right_info.ops.begin(), right_info.ops.end());
	combined.ops.push_back({&node, left_info.rels, right_info.rels, ses});
	return combined;
}

bool IsOperatorConstrained(const Hyperedge &edge) {
	return edge.join_type != JoinType::INNER || edge.tes_left != edge.left_mask || edge.tes_right != edge.right_mask ||
	       !edge.conflict_rules.empty();
}

// Pure-INNER multi-relation hyperedge (e.g. (t0.a + t1.b) = t2.c) with no CD-C TES expansion or conflict rules.
// It applies at the unique join step where its final referenced relation enters the join tree.
bool IsUnconstrainedInnerHyperedge(const Hyperedge &edge) {
	return edge.join_type == JoinType::INNER && edge.conflict_rules.empty() && edge.tes_left == edge.left_mask &&
	       edge.tes_right == edge.right_mask && (Popcount64(edge.left_mask) > 1 || Popcount64(edge.right_mask) > 1);
}

double EstimateJoinRows(JoinType join_type, double left_rows, double right_rows, double selectivity) {
	const double raw_matches = left_rows * right_rows * selectivity;
	switch (join_type) {
	case JoinType::INNER:
		return (left_rows == 0.0 || right_rows == 0.0) ? 0.0 : std::max(1.0, raw_matches);
	case JoinType::LEFT:
		return std::max(left_rows, raw_matches);
	case JoinType::RIGHT:
		return std::max(right_rows, raw_matches);
	case JoinType::OUTER:
		return std::max({left_rows, right_rows, raw_matches});
	case JoinType::SEMI:
		return std::min(left_rows, std::max(0.0, raw_matches));
	case JoinType::ANTI: {
		const double match_prob = std::clamp(right_rows * selectivity, 0.0, 1.0);
		return std::max(0.0, left_rows * (1.0 - match_prob));
	}
	case JoinType::MARK:
	case JoinType::SINGLE:
		return left_rows;
	default:
		return std::max(1.0, raw_matches);
	}
}

double EstimateJoinRowBytes(JoinType join_type, double left_bytes, double right_bytes) {
	switch (join_type) {
	case JoinType::SEMI:
	case JoinType::ANTI:
		return left_bytes;
	case JoinType::MARK:
		return left_bytes + 1.0;
	default:
		return left_bytes + right_bytes;
	}
}

double ComputeLocalJoinCpuCost(double left_rows, double right_rows, double busiest_share,
                               const DistributedJoinOrderConfig &config) {
	const double build_rows = std::min(left_rows, right_rows);
	const double probe_rows = std::max(left_rows, right_rows);
	return (build_rows * config.cpu_build_cost_per_row + probe_rows * config.cpu_probe_cost_per_row) * busiest_share;
}

// Lightweight DP entry using (mask, DistProperty) back-pointers so DP never clones plan trees mid-search.
struct PlanEntry {
	DistProperty prop;
	double estimated_rows = 0.0;
	double avg_row_bytes = 0.0;
	double skew_f_max = 0.0;
	bool skew_uncertain = true;
	double network_bytes = 0.0;
	double step_network_bytes = 0.0;
	double skew_risk_cost = 0.0;
	double total_cost = 0.0;
	uint64_t left_mask = 0;
	uint64_t right_mask = 0;
	DistProperty left_prop;
	DistProperty right_prop;
	JoinType join_type = JoinType::INNER;
	DistributedJoinStrategy strategy = DistributedJoinStrategy::CO_LOCATED;
	vector<uint32_t> applied_edge_ids;
	bool is_leaf = false;
	uint32_t rel_id = 0;
};

using SubsetFrontier = vector<PlanEntry>;

PlanEntry MakeLeafEntry(const RelationNode &rel) {
	PlanEntry entry;
	entry.is_leaf = true;
	entry.rel_id = rel.rel_id;
	entry.estimated_rows = rel.estimated_rows;
	entry.avg_row_bytes = rel.avg_row_bytes;
	entry.skew_f_max = rel.skew_f_max;
	entry.skew_uncertain = rel.skew_uncertain;
	if (rel.is_replicated_source) {
		entry.prop = DistProperty::Replicated();
	} else if (rel.source_hash_key_id != INVALID_JOIN_KEY_ID) {
		entry.prop = DistProperty::HashPartitioned(rel.source_hash_key_id);
	} else {
		entry.prop = DistProperty::Partitioned();
	}
	return entry;
}

bool IsBetterEntry(const PlanEntry &candidate, const PlanEntry &existing) {
	if (candidate.total_cost < existing.total_cost - COST_TIE_EPS) {
		return true;
	}
	if (std::abs(candidate.total_cost - existing.total_cost) <= COST_TIE_EPS &&
	    candidate.network_bytes < existing.network_bytes - NET_TIE_EPS) {
		return true;
	}
	return false;
}

bool UpsertFrontier(SubsetFrontier &frontier, PlanEntry candidate) {
	for (auto &existing : frontier) {
		if (existing.prop == candidate.prop) {
			if (IsBetterEntry(candidate, existing)) {
				existing = std::move(candidate);
				return true;
			}
			return false;
		}
	}
	frontier.push_back(std::move(candidate));
	return true;
}

const PlanEntry &BestEntryInFrontier(const SubsetFrontier &frontier) {
	const PlanEntry *best = &frontier[0];
	for (idx_t i = 1; i < frontier.size(); i++) {
		if (IsBetterEntry(frontier[i], *best)) {
			best = &frontier[i];
		}
	}
	return *best;
}

void EvaluateJoinStep(const DistributedJoinHypergraph &graph, const DistributedJoinOrderConfig &config,
                      uint64_t left_mask, const PlanEntry &left, uint64_t right_mask, const PlanEntry &right,
                      const vector<uint32_t> &edge_ids, vector<PlanEntry> &out_candidates) {
	const JoinType join_type = edge_ids.empty() ? JoinType::INNER : graph.GetHyperedge(edge_ids[0]).join_type;

	double selectivity = 1.0;
	vector<std::pair<uint32_t, uint32_t>> eq_keys;
	for (uint32_t edge_id : edge_ids) {
		const auto &edge = graph.GetHyperedge(edge_id);
		selectivity *= edge.selectivity;
		if (edge.has_equality && edge.left_key_id != INVALID_JOIN_KEY_ID && edge.right_key_id != INVALID_JOIN_KEY_ID) {
			const bool direct =
			    (left_mask & edge.tes_left) == edge.tes_left && (right_mask & edge.tes_right) == edge.tes_right;
			const bool inverted =
			    (left_mask & edge.tes_right) == edge.tes_right && (right_mask & edge.tes_left) == edge.tes_left;
			if (direct || inverted) {
				const uint32_t k_left = direct ? edge.left_key_id : edge.right_key_id;
				const uint32_t k_right = direct ? edge.right_key_id : edge.left_key_id;
				const std::pair<uint32_t, uint32_t> key_pair {k_left, k_right};
				if (std::find(eq_keys.begin(), eq_keys.end(), key_pair) == eq_keys.end()) {
					eq_keys.push_back(key_pair);
				}
			}
		}
	}
	selectivity = std::clamp(selectivity, MIN_SELECTIVITY, 1.0);

	const double out_rows = EstimateJoinRows(join_type, left.estimated_rows, right.estimated_rows, selectivity);
	const double out_avg_bytes = EstimateJoinRowBytes(join_type, left.avg_row_bytes, right.avg_row_bytes);
	const double out_skew_f_max = std::max(left.skew_f_max, right.skew_f_max);
	const bool out_skew_uncertain = left.skew_uncertain || right.skew_uncertain;

	const double l_bytes = left.estimated_rows * left.avg_row_bytes;
	const double r_bytes = right.estimated_rows * right.avg_row_bytes;
	const double w = static_cast<double>(std::max<uint64_t>(1ULL, config.worker_count));
	const double inv_w = 1.0 / w;
	const double shuffle_frac = (w > 1.0) ? ((w - 1.0) / w) : 0.0;
	const double net_unit = config.network_cost_per_byte + config.ser_cost_per_byte;
	const double base_net_bytes = left.network_bytes + right.network_bytes;
	const double base_cost = left.total_cost + right.total_cost;

	auto emit_candidate = [&](DistributedJoinStrategy strategy, const DistProperty &out_prop, double step_net_bytes,
	                          double skew_risk_cost, double step_total_cost) {
		PlanEntry cand;
		cand.prop = out_prop;
		cand.estimated_rows = out_rows;
		cand.avg_row_bytes = out_avg_bytes;
		cand.skew_f_max = out_skew_f_max;
		cand.skew_uncertain = out_skew_uncertain;
		cand.network_bytes = base_net_bytes + step_net_bytes;
		cand.step_network_bytes = step_net_bytes;
		cand.skew_risk_cost = skew_risk_cost;
		cand.total_cost = base_cost + step_total_cost;
		cand.left_mask = left_mask;
		cand.right_mask = right_mask;
		cand.left_prop = left.prop;
		cand.right_prop = right.prop;
		cand.join_type = join_type;
		cand.strategy = strategy;
		cand.applied_edge_ids = edge_ids;
		out_candidates.push_back(std::move(cand));
	};

	const bool both_replicated =
	    left.prop.kind == DistPropertyKind::REPLICATED && right.prop.kind == DistPropertyKind::REPLICATED;

	// 1. Both inputs already replicated on every worker: execute locally with zero network transfer.
	if (both_replicated) {
		const double cpu = ComputeLocalJoinCpuCost(left.estimated_rows, right.estimated_rows, 1.0, config);
		emit_candidate(DistributedJoinStrategy::CO_LOCATED, DistProperty::Replicated(), 0.0, 0.0, cpu);
	}

	// 2. Co-located zero-shuffle hash join and hash-repartition for equality joins.
	// JoinType::MARK is excluded because a single NULL key on the RHS affects unmatched LHS rows across all workers.
	const bool allow_hash_join = !eq_keys.empty() && join_type != JoinType::MARK;
	if (allow_hash_join) {
		for (const auto &kp : eq_keys) {
			const bool l_aligned =
			    left.prop.kind == DistPropertyKind::HASH_PARTITIONED && left.prop.hash_key_id == kp.first;
			const bool r_aligned =
			    right.prop.kind == DistPropertyKind::HASH_PARTITIONED && right.prop.hash_key_id == kp.second;
			const uint32_t out_key = (join_type == JoinType::RIGHT) ? kp.second : kp.first;
			const DistProperty out_prop = DistProperty::HashPartitioned(out_key);

			if (l_aligned && r_aligned) {
				const double busiest_share = std::max(inv_w, out_skew_f_max);
				const double cpu =
				    ComputeLocalJoinCpuCost(left.estimated_rows, right.estimated_rows, busiest_share, config);
				const double skew_risk =
				    (out_skew_f_max > inv_w) ? (config.skew_penalty_weight * (out_skew_f_max - inv_w) * cpu) : 0.0;
				emit_candidate(DistributedJoinStrategy::CO_LOCATED, out_prop, 0.0, skew_risk, cpu + skew_risk);
			} else {
				// 3. Hash-repartition: only non-aligned side(s) are shuffled across workers.
				const double raw_shuffled = (l_aligned ? 0.0 : l_bytes) + (r_aligned ? 0.0 : r_bytes);
				const double step_net = shuffle_frac * raw_shuffled;
				const double net_cost = step_net * net_unit;
				double skew_risk = config.skew_penalty_weight * out_skew_f_max * step_net * net_unit;
				if (out_skew_uncertain && w > 1.0) {
					skew_risk += 0.05 * net_cost;
				}
				const double busiest_share = std::max(inv_w, out_skew_f_max);
				const double cpu =
				    ComputeLocalJoinCpuCost(left.estimated_rows, right.estimated_rows, busiest_share, config);
				emit_candidate(DistributedJoinStrategy::HASH_REPARTITION, out_prop, step_net, skew_risk,
				               net_cost + skew_risk + cpu);
			}
		}
	}

	const double max_broadcast_bytes = static_cast<double>(config.broadcast_threshold_bytes);

	// 4. Broadcast right side (build) to all workers, keeping left probe side in-place and preserving its distribution.
	const bool right_broadcast_allowed =
	    right.prop.kind == DistPropertyKind::REPLICATED || r_bytes <= max_broadcast_bytes;
	if (!both_replicated && DistributedJoinHypergraph::CanBroadcastRight(join_type) && right_broadcast_allowed) {
		const double step_net = (right.prop.kind == DistPropertyKind::REPLICATED || w <= 1.0) ? 0.0 : (w * r_bytes);
		const double net_cost = step_net * net_unit;
		const double l_share = (left.prop.kind == DistPropertyKind::REPLICATED) ? 1.0 : inv_w;
		const double cpu = right.estimated_rows * config.cpu_build_cost_per_row +
		                   (left.estimated_rows * l_share) * config.cpu_probe_cost_per_row;
		emit_candidate(DistributedJoinStrategy::BROADCAST_RIGHT, left.prop, step_net, 0.0, net_cost + cpu);
	}

	// 5. Broadcast left side (build) to all workers, keeping right probe side in-place (INNER and RIGHT only).
	const bool left_broadcast_allowed =
	    left.prop.kind == DistPropertyKind::REPLICATED || l_bytes <= max_broadcast_bytes;
	if (!both_replicated && DistributedJoinHypergraph::CanBroadcastLeft(join_type) && left_broadcast_allowed) {
		const double step_net = (left.prop.kind == DistPropertyKind::REPLICATED || w <= 1.0) ? 0.0 : (w * l_bytes);
		const double net_cost = step_net * net_unit;
		const double r_share = (right.prop.kind == DistPropertyKind::REPLICATED) ? 1.0 : inv_w;
		const double cpu = left.estimated_rows * config.cpu_build_cost_per_row +
		                   (right.estimated_rows * r_share) * config.cpu_probe_cost_per_row;
		emit_candidate(DistributedJoinStrategy::BROADCAST_LEFT, right.prop, step_net, 0.0, net_cost + cpu);
	}

	// 6. Coordinator gather fallback for non-equality, cross, and MARK joins (when broadcast exceeds threshold).
	if (!both_replicated && !allow_hash_join) {
		const double step_net = (left.prop.kind == DistPropertyKind::REPLICATED ? 0.0 : l_bytes) +
		                        (right.prop.kind == DistPropertyKind::REPLICATED ? 0.0 : r_bytes);
		const double net_cost = step_net * net_unit * config.gather_penalty_factor;
		const double cpu = ComputeLocalJoinCpuCost(left.estimated_rows, right.estimated_rows, 1.0, config);
		emit_candidate(DistributedJoinStrategy::COORDINATOR_GATHER, DistProperty::Partitioned(), step_net, 0.0,
		               net_cost + cpu);
	}
}

unique_ptr<DistributedJoinPlanNode> MaterializeFromTable(const unordered_map<uint64_t, SubsetFrontier> &dp_table,
                                                         uint64_t mask, const DistProperty &target_prop) {
	const auto &frontier = dp_table.at(mask);
	const PlanEntry *entry = &frontier[0];
	for (const auto &cand : frontier) {
		if (cand.prop == target_prop) {
			entry = &cand;
			break;
		}
	}

	auto node = make_uniq<DistributedJoinPlanNode>();
	node->is_leaf = entry->is_leaf;
	node->rel_id = entry->rel_id;
	node->subset_mask = mask;
	node->join_type = entry->join_type;
	node->strategy = entry->strategy;
	node->output_distribution = entry->prop;
	node->output_hash_key_id = entry->prop.hash_key_id;
	node->estimated_rows = entry->estimated_rows;
	node->avg_row_bytes = entry->avg_row_bytes;
	node->step_network_bytes = entry->step_network_bytes;
	node->skew_risk_cost = entry->skew_risk_cost;
	node->applied_edge_ids = entry->applied_edge_ids;

	if (entry->is_leaf) {
		node->network_bytes = 0.0;
		node->total_cost = 0.0;
		return node;
	}

	node->left = MaterializeFromTable(dp_table, entry->left_mask, entry->left_prop);
	node->right = MaterializeFromTable(dp_table, entry->right_mask, entry->right_prop);
	node->network_bytes = node->left->network_bytes + node->right->network_bytes + node->step_network_bytes;
	node->total_cost = entry->total_cost;
	return node;
}

bool CrossProductPreservesConstraints(const DistributedJoinHypergraph &graph, uint64_t s1, uint64_t s2,
                                      const vector<uint64_t> &active_components) {
	const uint64_t combined = s1 | s2;

	// Track pending edges touched on exactly one side by `combined` so we do not merge separate edges'
	// endpoints into one component when their opposite sides overlap or share a component (which would later
	// trap two edges, at least one non-INNER, onto the exact same split in FindConnectingEdges).
	struct TouchedPendingEdge {
		bool is_non_inner = false;
		uint64_t touched_side = 0;
		uint64_t other_side = 0;
	};
	vector<TouchedPendingEdge> touched_pending;

	for (const auto &edge : graph.Hyperedges()) {
		const uint64_t full_tes = edge.tes_left | edge.tes_right;
		if ((s1 & full_tes) == full_tes || (s2 & full_tes) == full_tes) {
			continue;
		}
		const bool touches_left = (combined & edge.tes_left) != 0ULL;
		const bool touches_right = (combined & edge.tes_right) != 0ULL;
		if (IsOperatorConstrained(edge) && touches_left && touches_right) {
			return false;
		}
		if (touches_left != touches_right) {
			touched_pending.push_back({edge.join_type != JoinType::INNER, touches_left ? edge.tes_left : edge.tes_right,
			                           touches_left ? edge.tes_right : edge.tes_left});
		}
	}

	for (idx_t a = 0; a < touched_pending.size(); a++) {
		for (idx_t b = a + 1; b < touched_pending.size(); b++) {
			if (!touched_pending[a].is_non_inner && !touched_pending[b].is_non_inner) {
				continue;
			}
			const uint64_t side_a = touched_pending[a].touched_side;
			const uint64_t side_b = touched_pending[b].touched_side;
			const bool cross_sides =
			    ((s1 & side_a) != 0ULL && (s2 & side_b) != 0ULL && (s2 & side_a) == 0ULL && (s1 & side_b) == 0ULL) ||
			    ((s2 & side_a) != 0ULL && (s1 & side_b) != 0ULL && (s1 & side_a) == 0ULL && (s2 & side_b) == 0ULL);
			if (!cross_sides) {
				continue;
			}
			const uint64_t other_a = touched_pending[a].other_side;
			const uint64_t other_b = touched_pending[b].other_side;
			if ((other_a & other_b) != 0ULL) {
				return false;
			}
			for (uint64_t comp : active_components) {
				if ((comp & other_a) != 0ULL && (comp & other_b) != 0ULL) {
					return false;
				}
			}
		}
	}
	return true;
}

// Deterministic greedy hypergraph builder maintaining a full property frontier per component.
DPhypPlanResult SolveGreedy(const DistributedJoinHypergraph &graph, const DistributedJoinOrderConfig &config,
                            bool budget_exceeded, uint64_t prior_pairs, uint64_t prior_transitions) {
	unordered_map<uint64_t, SubsetFrontier> dp_table;
	vector<uint64_t> active_components;
	active_components.reserve(graph.RelationCount());

	for (const auto &rel : graph.Relations()) {
		const uint64_t mask = 1ULL << rel.rel_id;
		dp_table[mask].push_back(MakeLeafEntry(rel));
		active_components.push_back(mask);
	}

	uint64_t pairs_evaluated = prior_pairs;
	uint64_t transitions = prior_transitions;
	vector<PlanEntry> step_candidates;

	while (active_components.size() > 1) {
		bool found_connected = false;
		idx_t best_i = 0;
		idx_t best_j = 0;
		uint64_t best_left_mask = 0;
		uint64_t best_right_mask = 0;
		double best_step_cost = std::numeric_limits<double>::infinity();
		double best_step_net = std::numeric_limits<double>::infinity();
		SubsetFrontier best_frontier;

		auto try_pair = [&](idx_t i, idx_t j, uint64_t l_mask, uint64_t r_mask, const vector<uint32_t> &edges) {
			const auto &l_front = dp_table.at(l_mask);
			const auto &r_front = dp_table.at(r_mask);
			SubsetFrontier merged_frontier;
			double min_inc_cost = std::numeric_limits<double>::infinity();
			double min_inc_net = std::numeric_limits<double>::infinity();

			for (const auto &le : l_front) {
				for (const auto &re : r_front) {
					step_candidates.clear();
					EvaluateJoinStep(graph, config, l_mask, le, r_mask, re, edges, step_candidates);
					for (auto &cand : step_candidates) {
						transitions++;
						const double inc_cost = cand.total_cost - (le.total_cost + re.total_cost);
						if (inc_cost < min_inc_cost - COST_TIE_EPS ||
						    (std::abs(inc_cost - min_inc_cost) <= COST_TIE_EPS &&
						     cand.step_network_bytes < min_inc_net - NET_TIE_EPS)) {
							min_inc_cost = inc_cost;
							min_inc_net = cand.step_network_bytes;
						}
						UpsertFrontier(merged_frontier, std::move(cand));
					}
				}
			}
			if (merged_frontier.empty()) {
				return;
			}
			const uint64_t cand_combined = l_mask | r_mask;
			const uint64_t best_combined = best_left_mask | best_right_mask;
			const bool better =
			    !found_connected || min_inc_cost < best_step_cost - COST_TIE_EPS ||
			    (std::abs(min_inc_cost - best_step_cost) <= COST_TIE_EPS &&
			     (min_inc_net < best_step_net - NET_TIE_EPS ||
			      (std::abs(min_inc_net - best_step_net) <= NET_TIE_EPS && cand_combined < best_combined)));
			if (better) {
				found_connected = true;
				best_i = i;
				best_j = j;
				best_left_mask = l_mask;
				best_right_mask = r_mask;
				best_step_cost = min_inc_cost;
				best_step_net = min_inc_net;
				best_frontier = std::move(merged_frontier);
			}
		};

		for (idx_t i = 0; i < active_components.size(); i++) {
			for (idx_t j = i + 1; j < active_components.size(); j++) {
				const uint64_t m1 = active_components[i];
				const uint64_t m2 = active_components[j];
				auto direct_edges = graph.FindConnectingEdges(m1, m2);
				if (!direct_edges.empty()) {
					pairs_evaluated++;
					try_pair(i, j, m1, m2, direct_edges);
				}
				const bool check_reverse = direct_edges.empty() || !DistributedJoinHypergraph::IsCommutative(
				                                                       graph.GetHyperedge(direct_edges[0]).join_type);
				if (check_reverse) {
					auto reverse_edges = graph.FindConnectingEdges(m2, m1);
					if (!reverse_edges.empty()) {
						pairs_evaluated++;
						try_pair(i, j, m2, m1, reverse_edges);
					}
				}
			}
		}

		// Disconnected graph: join the cheapest TES-compatible cross-product pair.
		if (!found_connected) {
			const vector<uint32_t> no_edges;
			for (idx_t i = 0; i < active_components.size(); i++) {
				for (idx_t j = i + 1; j < active_components.size(); j++) {
					const uint64_t m1 = active_components[i];
					const uint64_t m2 = active_components[j];
					if (CrossProductPreservesConstraints(graph, m1, m2, active_components)) {
						try_pair(i, j, m1, m2, no_edges);
					}
				}
			}
		}

		if (!found_connected) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNSATISFIABLE_HYPERGRAPH_CONSTRAINTS",
			                    "No valid join ordering exists that satisfies all TES and conflict constraints");
		}

		const uint64_t merged_mask = best_left_mask | best_right_mask;
		dp_table[merged_mask] = std::move(best_frontier);
		active_components.erase(active_components.begin() + static_cast<std::ptrdiff_t>(best_j));
		active_components.erase(active_components.begin() + static_cast<std::ptrdiff_t>(best_i));
		active_components.push_back(merged_mask);
	}

	const uint64_t all_mask = graph.AllRelationsMask();
	const auto &root_entry = BestEntryInFrontier(dp_table.at(all_mask));

	DPhypPlanResult result;
	result.search_mode = "GREEDY_FALLBACK";
	result.used_greedy_fallback = true;
	result.budget_exceeded = budget_exceeded;
	result.csg_cmp_pairs_evaluated = pairs_evaluated;
	result.dp_state_transitions = transitions;
	for (const auto &kv : dp_table) {
		result.dp_states_stored += kv.second.size();
	}
	result.root = MaterializeFromTable(dp_table, all_mask, root_entry.prop);
	result.total_network_bytes = result.root->network_bytes;
	result.total_cost = result.root->total_cost;
	return result;
}

// Genuine Moerkotte & Neumann (2008) bitmask DPhyp solver extended with distributed physical properties.
class DistributedDPhypSolver {
public:
	DistributedDPhypSolver(const DistributedJoinHypergraph &graph_p, const DistributedJoinOrderConfig &config_p)
	    : graph(graph_p), config(config_p), num_relations(graph_p.RelationCount()) {
		constexpr uint64_t STEP_MULTIPLIER = 16ULL;
		constexpr uint64_t STEP_SLACK = 64ULL;
		const uint64_t pair_cap = std::min(config.max_csg_cmp_pairs, config.max_dp_pairs);
		const uint64_t safe_cap =
		    std::min(pair_cap, (std::numeric_limits<uint64_t>::max() - STEP_SLACK) / STEP_MULTIPLIER);
		max_enumeration_steps = safe_cap * STEP_MULTIPLIER + STEP_SLACK;
		PrecomputeNeighborhoodEdges();
	}

	bool RunExact() {
		for (const auto &rel : graph.Relations()) {
			const uint64_t mask = 1ULL << rel.rel_id;
			dp_table[mask].push_back(MakeLeafEntry(rel));
		}

		for (uint32_t i = num_relations; i > 0; i--) {
			const uint64_t start = 1ULL << (i - 1);
			if (!EmitCsg(start)) {
				return false;
			}
			const uint64_t b_v = ExclusionUpToBit(start);
			if (!EnumerateCsgRec(start, b_v)) {
				return false;
			}
		}
		return true;
	}

	DPhypPlanResult BuildExactResult() {
		const uint64_t all_mask = graph.AllRelationsMask();
		// If disconnected components exist, combine DP-optimal components greedily via cross-product.
		if (dp_table.find(all_mask) == dp_table.end()) {
			CombineDisconnectedComponents();
		}
		if (dp_table.find(all_mask) == dp_table.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNSATISFIABLE_HYPERGRAPH_CONSTRAINTS",
			                    "No valid join ordering exists that satisfies all TES and conflict constraints");
		}
		const auto &best = BestEntryInFrontier(dp_table.at(all_mask));

		DPhypPlanResult result;
		result.search_mode = "EXACT_DPHYP";
		result.used_greedy_fallback = false;
		result.budget_exceeded = false;
		result.csg_cmp_pairs_evaluated = csg_cmp_pairs_evaluated;
		result.dp_state_transitions = dp_state_transitions;
		for (const auto &kv : dp_table) {
			result.dp_states_stored += kv.second.size();
		}
		result.root = MaterializeFromTable(dp_table, all_mask, best.prop);
		result.total_network_bytes = result.root->network_bytes;
		result.total_cost = result.root->total_cost;
		return result;
	}

	uint64_t PairsEvaluated() const {
		return csg_cmp_pairs_evaluated;
	}

	uint64_t StateTransitions() const {
		return dp_state_transitions;
	}

private:
	struct DirectedNeighborhoodEdge {
		uint64_t source_mask = 0;
		uint64_t target_mask = 0;
		uint64_t target_min_bit = 0;
	};

	void PrecomputeNeighborhoodEdges() {
		// Simple 1-to-1 edges are collapsed into per-vertex adjacency bitmasks for O(|S|) fast lookup;
		// general hyperedges are scanned separately via their minimum target bit (Moerkotte & Neumann 2008
		// section 3.3).
		simple_adj.assign(num_relations, 0ULL);
		key_incident_mask.clear();
		for (const auto &edge : graph.Hyperedges()) {
			const uint64_t u = edge.tes_left;
			const uint64_t v = edge.tes_right;
			if (edge.has_equality) {
				const uint64_t span = u | v;
				if (edge.left_key_id != INVALID_JOIN_KEY_ID) {
					key_incident_mask[edge.left_key_id] |= span;
				}
				if (edge.right_key_id != INVALID_JOIN_KEY_ID) {
					key_incident_mask[edge.right_key_id] |= span;
				}
			}
			if (Popcount64(u) == 1 && Popcount64(v) == 1) {
				const uint32_t u_idx = HighestBitIndex(u);
				const uint32_t v_idx = HighestBitIndex(v);
				simple_adj[u_idx] |= v;
				simple_adj[v_idx] |= u;
			} else if (IsUnconstrainedInnerHyperedge(edge)) {
				unconstrained_inner_hyperedges.push_back(u | v);
			} else {
				complex_edges.push_back({u, v, LowestBit(v)});
				complex_edges.push_back({v, u, LowestBit(u)});
			}
		}
	}

	uint64_t Neighborhood(uint64_t s, uint64_t exclusion) const {
		uint64_t n_mask = 0ULL;
		uint64_t cur = s;
		while (cur != 0) {
			const uint64_t bit = LowestBit(cur);
			const uint32_t idx = HighestBitIndex(bit);
			n_mask |= simple_adj[idx];
			cur ^= bit;
		}
		n_mask &= ~exclusion;

		for (const auto &he : complex_edges) {
			if ((s & he.source_mask) == he.source_mask && (he.target_mask & exclusion) == 0) {
				n_mask |= he.target_min_bit;
			}
		}
		for (uint64_t all_rel : unconstrained_inner_hyperedges) {
			if ((s & all_rel) != 0ULL) {
				const uint64_t rem = all_rel & ~s;
				if (rem != 0ULL && (rem & exclusion) == 0ULL) {
					n_mask |= LowestBit(rem);
				}
			}
		}
		return n_mask;
	}

	bool CheckBudget() const {
		return csg_cmp_pairs_evaluated < config.max_csg_cmp_pairs && dp_state_transitions < config.max_dp_pairs &&
		       enumeration_steps < max_enumeration_steps;
	}

	// Interesting Distributions pruning: an intermediate subset only needs to preserve HASH_PARTITIONED(k) in its
	// DP frontier if at least one hyperedge outside the subset also references key k.
	bool IsInterestingHashKey(uint64_t subset_mask, uint32_t key_id) const {
		if (subset_mask == graph.AllRelationsMask()) {
			return true;
		}
		const auto it = key_incident_mask.find(key_id);
		return it != key_incident_mask.end() && (it->second & ~subset_mask) != 0ULL;
	}

	bool EmitOrientation(uint64_t left_mask, uint64_t right_mask, const vector<uint32_t> &edges) {
		const auto l_it = dp_table.find(left_mask);
		const auto r_it = dp_table.find(right_mask);
		if (l_it == dp_table.end() || r_it == dp_table.end()) {
			return true;
		}
		// Bind references before dp_table[combined], which may rehash and invalidate iterators while preserving
		// std::unordered_map element references.
		const auto &left_frontier = l_it->second;
		const auto &right_frontier = r_it->second;
		const uint64_t combined = left_mask | right_mask;
		auto &target_frontier = dp_table[combined];

		for (const auto &le : left_frontier) {
			for (const auto &re : right_frontier) {
				if (dp_state_transitions >= config.max_dp_pairs) {
					return false;
				}
				step_candidates.clear();
				EvaluateJoinStep(graph, config, left_mask, le, right_mask, re, edges, step_candidates);
				for (auto &cand : step_candidates) {
					dp_state_transitions++;
					if (cand.prop.kind == DistPropertyKind::HASH_PARTITIONED &&
					    !IsInterestingHashKey(combined, cand.prop.hash_key_id)) {
						cand.prop = DistProperty::Partitioned();
					}
					UpsertFrontier(target_frontier, std::move(cand));
					if (dp_state_transitions >= config.max_dp_pairs) {
						return false;
					}
				}
			}
		}
		return true;
	}

	bool TryEmitCsgCmp(uint64_t s1, uint64_t s2) {
		auto direct_edges = graph.FindConnectingEdges(s1, s2);
		const bool check_reverse = direct_edges.empty() || !DistributedJoinHypergraph::IsCommutative(
		                                                       graph.GetHyperedge(direct_edges[0]).join_type);
		vector<uint32_t> reverse_edges;
		if (check_reverse) {
			reverse_edges = graph.FindConnectingEdges(s2, s1);
		}
		if (direct_edges.empty() && reverse_edges.empty()) {
			return true;
		}
		if (csg_cmp_pairs_evaluated >= config.max_csg_cmp_pairs) {
			return false;
		}
		csg_cmp_pairs_evaluated++;

		if (!direct_edges.empty() && !EmitOrientation(s1, s2, direct_edges)) {
			return false;
		}
		if (!reverse_edges.empty() && !EmitOrientation(s2, s1, reverse_edges)) {
			return false;
		}
		return true;
	}

	bool EmitCsg(uint64_t s1) {
		const uint64_t x_base = s1 | ExclusionUpToBit(LowestBit(s1));
		const uint64_t n_mask = Neighborhood(s1, x_base);
		if (n_mask == 0) {
			return true;
		}

		// Maintain x_cmp = x_base | {neighbors <= current v} while iterating neighbors from highest to lowest bit
		// so every connected complement S2 is enumerated uniquely without missing non-neighbor intermediate vertices.
		uint64_t x_cmp = x_base | n_mask;
		uint64_t remaining = n_mask;
		while (remaining != 0) {
			enumeration_steps++;
			if (!CheckBudget()) {
				return false;
			}
			const uint32_t v = HighestBitIndex(remaining);
			const uint64_t v_bit = 1ULL << v;
			remaining ^= v_bit;
			if (!TryEmitCsgCmp(s1, v_bit)) {
				return false;
			}
			if (!EnumerateCmpRec(s1, v_bit, x_cmp)) {
				return false;
			}
			x_cmp &= ~v_bit;
		}
		return true;
	}

	bool EnumerateCmpRec(uint64_t s1, uint64_t s2, uint64_t exclusion) {
		const uint64_t n_mask = Neighborhood(s2, exclusion);
		if (n_mask == 0) {
			return true;
		}

		// Ascending submask order guarantees every proper subset is emitted before its supersets.
		uint64_t sub = 0ULL;
		while (true) {
			sub = (sub - n_mask) & n_mask;
			if (sub == 0ULL) {
				break;
			}
			enumeration_steps++;
			if (!CheckBudget()) {
				return false;
			}
			const uint64_t next_s2 = s2 | sub;
			if (dp_table.find(next_s2) != dp_table.end()) {
				if (!TryEmitCsgCmp(s1, next_s2)) {
					return false;
				}
			}
		}

		const uint64_t next_x = exclusion | n_mask;
		sub = 0ULL;
		while (true) {
			sub = (sub - n_mask) & n_mask;
			if (sub == 0ULL) {
				break;
			}
			enumeration_steps++;
			if (!CheckBudget()) {
				return false;
			}
			if (!EnumerateCmpRec(s1, s2 | sub, next_x)) {
				return false;
			}
		}
		return true;
	}

	bool EnumerateCsgRec(uint64_t s1, uint64_t exclusion) {
		const uint64_t n_mask = Neighborhood(s1, exclusion);
		if (n_mask == 0) {
			return true;
		}

		uint64_t sub = 0ULL;
		while (true) {
			sub = (sub - n_mask) & n_mask;
			if (sub == 0ULL) {
				break;
			}
			enumeration_steps++;
			if (!CheckBudget()) {
				return false;
			}
			const uint64_t next_s1 = s1 | sub;
			if (dp_table.find(next_s1) != dp_table.end()) {
				if (!EmitCsg(next_s1)) {
					return false;
				}
			}
		}

		const uint64_t next_x = exclusion | n_mask;
		sub = 0ULL;
		while (true) {
			sub = (sub - n_mask) & n_mask;
			if (sub == 0ULL) {
				break;
			}
			enumeration_steps++;
			if (!CheckBudget()) {
				return false;
			}
			if (!EnumerateCsgRec(s1 | sub, next_x)) {
				return false;
			}
		}
		return true;
	}

	void CombineDisconnectedComponents() {
		// Find disjoint maximal solved connected components covering all relations.
		vector<uint64_t> solved_masks;
		solved_masks.reserve(dp_table.size());
		for (const auto &kv : dp_table) {
			solved_masks.push_back(kv.first);
		}
		std::sort(solved_masks.begin(), solved_masks.end(), [](uint64_t a, uint64_t b) {
			const uint32_t pa = Popcount64(a);
			const uint32_t pb = Popcount64(b);
			return pa != pb ? pa > pb : a < b;
		});

		vector<uint64_t> components;
		uint64_t covered = 0ULL;
		for (uint64_t mask : solved_masks) {
			if ((mask & covered) == 0) {
				components.push_back(mask);
				covered |= mask;
				if (covered == graph.AllRelationsMask()) {
					break;
				}
			}
		}

		const vector<uint32_t> no_edges;
		while (components.size() > 1) {
			bool found = false;
			idx_t best_i = 0;
			idx_t best_j = 0;
			double best_cost = std::numeric_limits<double>::infinity();
			SubsetFrontier best_frontier;

			auto consider_pair = [&](idx_t i, idx_t j, uint64_t l_mask, uint64_t r_mask,
			                         const vector<uint32_t> &edges) {
				SubsetFrontier merged;
				for (const auto &le : dp_table.at(l_mask)) {
					for (const auto &re : dp_table.at(r_mask)) {
						step_candidates.clear();
						EvaluateJoinStep(graph, config, l_mask, le, r_mask, re, edges, step_candidates);
						for (auto &cand : step_candidates) {
							UpsertFrontier(merged, std::move(cand));
						}
					}
				}
				if (!merged.empty()) {
					const double c = BestEntryInFrontier(merged).total_cost;
					if (!found || c < best_cost) {
						found = true;
						best_i = i;
						best_j = j;
						best_cost = c;
						best_frontier = std::move(merged);
					}
				}
			};

			// First prefer any constrained/regular hyperedges newly unlocked by previously merged cross-products.
			for (idx_t i = 0; i < components.size(); i++) {
				for (idx_t j = i + 1; j < components.size(); j++) {
					const uint64_t m1 = components[i];
					const uint64_t m2 = components[j];
					auto direct = graph.FindConnectingEdges(m1, m2);
					if (!direct.empty()) {
						consider_pair(i, j, m1, m2, direct);
					}
					const bool check_rev = direct.empty() || !DistributedJoinHypergraph::IsCommutative(
					                                             graph.GetHyperedge(direct[0]).join_type);
					if (check_rev) {
						auto rev = graph.FindConnectingEdges(m2, m1);
						if (!rev.empty()) {
							consider_pair(i, j, m2, m1, rev);
						}
					}
				}
			}

			// Otherwise merge the cheapest TES-compatible cross-product pair so downstream outer edges can unlock.
			if (!found) {
				for (idx_t i = 0; i < components.size(); i++) {
					for (idx_t j = i + 1; j < components.size(); j++) {
						const uint64_t m1 = components[i];
						const uint64_t m2 = components[j];
						if (CrossProductPreservesConstraints(graph, m1, m2, components)) {
							consider_pair(i, j, m1, m2, no_edges);
						}
					}
				}
			}
			if (!found) {
				return;
			}
			const uint64_t merged_mask = components[best_i] | components[best_j];
			dp_table[merged_mask] = std::move(best_frontier);
			components.erase(components.begin() + static_cast<std::ptrdiff_t>(best_j));
			components.erase(components.begin() + static_cast<std::ptrdiff_t>(best_i));
			components.push_back(merged_mask);
		}
	}

	const DistributedJoinHypergraph &graph;
	const DistributedJoinOrderConfig &config;
	const uint32_t num_relations;
	vector<uint64_t> simple_adj;
	vector<DirectedNeighborhoodEdge> complex_edges;
	vector<uint64_t> unconstrained_inner_hyperedges;
	unordered_map<uint32_t, uint64_t> key_incident_mask;
	unordered_map<uint64_t, SubsetFrontier> dp_table;
	vector<PlanEntry> step_candidates;
	uint64_t csg_cmp_pairs_evaluated = 0;
	uint64_t dp_state_transitions = 0;
	uint64_t enumeration_steps = 0;
	uint64_t max_enumeration_steps = 0;
};

// Builds a cardinality-only left-deep/greedy single-node join tree (oblivious to distribution, co-partitioning,
// row widths, and skew) and evaluates its exact network cost on the W-worker cluster.
unique_ptr<DistributedJoinPlanNode> BuildAndCostSingleNodeOrder(const DistributedJoinHypergraph &graph,
                                                                const DistributedJoinOrderConfig &config) {
	struct SingleNodeComponent {
		uint64_t mask = 0;
		double rows = 0.0;
		SubsetFrontier dist_frontier;
	};

	unordered_map<uint64_t, SubsetFrontier> dist_table;
	vector<SingleNodeComponent> comps;
	comps.reserve(graph.RelationCount());
	for (const auto &rel : graph.Relations()) {
		const uint64_t mask = 1ULL << rel.rel_id;
		SubsetFrontier front;
		front.push_back(MakeLeafEntry(rel));
		dist_table[mask] = front;
		comps.push_back({mask, rel.estimated_rows, std::move(front)});
	}

	vector<PlanEntry> step_candidates;
	while (comps.size() > 1) {
		bool found = false;
		idx_t best_i = 0;
		idx_t best_j = 0;
		uint64_t best_l = 0;
		uint64_t best_r = 0;
		double best_out_rows = std::numeric_limits<double>::infinity();
		vector<uint32_t> best_edges;

		auto consider = [&](idx_t i, idx_t j, uint64_t l_mask, double l_rows, uint64_t r_mask, double r_rows,
		                    const vector<uint32_t> &edges) {
			const JoinType jt = edges.empty() ? JoinType::INNER : graph.GetHyperedge(edges[0]).join_type;
			double sel = 1.0;
			for (uint32_t eid : edges) {
				sel *= graph.GetHyperedge(eid).selectivity;
			}
			sel = std::clamp(sel, MIN_SELECTIVITY, 1.0);
			const double out_rows = EstimateJoinRows(jt, l_rows, r_rows, sel);
			if (!found || out_rows < best_out_rows - COST_TIE_EPS) {
				found = true;
				best_i = i;
				best_j = j;
				best_l = l_mask;
				best_r = r_mask;
				best_out_rows = out_rows;
				best_edges = edges;
			}
		};

		for (idx_t i = 0; i < comps.size(); i++) {
			for (idx_t j = i + 1; j < comps.size(); j++) {
				auto direct = graph.FindConnectingEdges(comps[i].mask, comps[j].mask);
				if (!direct.empty()) {
					consider(i, j, comps[i].mask, comps[i].rows, comps[j].mask, comps[j].rows, direct);
				}
				if (direct.empty() ||
				    !DistributedJoinHypergraph::IsCommutative(graph.GetHyperedge(direct[0]).join_type)) {
					auto rev = graph.FindConnectingEdges(comps[j].mask, comps[i].mask);
					if (!rev.empty()) {
						consider(i, j, comps[j].mask, comps[j].rows, comps[i].mask, comps[i].rows, rev);
					}
				}
			}
		}

		if (!found) {
			const vector<uint32_t> no_edges;
			vector<uint64_t> comp_masks;
			comp_masks.reserve(comps.size());
			for (const auto &comp : comps) {
				comp_masks.push_back(comp.mask);
			}
			for (idx_t i = 0; i < comps.size(); i++) {
				for (idx_t j = i + 1; j < comps.size(); j++) {
					if (CrossProductPreservesConstraints(graph, comps[i].mask, comps[j].mask, comp_masks)) {
						consider(i, j, comps[i].mask, comps[i].rows, comps[j].mask, comps[j].rows, no_edges);
					}
				}
			}
		}
		if (!found) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNSATISFIABLE_HYPERGRAPH_CONSTRAINTS",
			                    "Cannot build single-node baseline order for unsatisfiable hypergraph");
		}

		// Evaluate minimum distributed exchange cost on this fixed single-node join step.
		SubsetFrontier merged;
		for (const auto &le : dist_table.at(best_l)) {
			for (const auto &re : dist_table.at(best_r)) {
				step_candidates.clear();
				EvaluateJoinStep(graph, config, best_l, le, best_r, re, best_edges, step_candidates);
				for (auto &cand : step_candidates) {
					UpsertFrontier(merged, std::move(cand));
				}
			}
		}

		const uint64_t merged_mask = best_l | best_r;
		dist_table[merged_mask] = merged;
		comps.erase(comps.begin() + static_cast<std::ptrdiff_t>(best_j));
		comps.erase(comps.begin() + static_cast<std::ptrdiff_t>(best_i));
		comps.push_back({merged_mask, best_out_rows, std::move(merged)});
	}

	const uint64_t all_mask = graph.AllRelationsMask();
	const auto &best_root = BestEntryInFrontier(dist_table.at(all_mask));
	return MaterializeFromTable(dist_table, all_mask, best_root.prop);
}

// ============================================================================
// Core Seam #8 Live LogicalOperator Extraction, Reordering, and Reconstruction
// ============================================================================

bool ContainsRecurringCTERef(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CTE_REF && op.Cast<LogicalCTERef>().is_recurring) {
		return true;
	}
	for (const auto &child : op.children) {
		if (child && ContainsRecurringCTERef(*child)) {
			return true;
		}
	}
	return false;
}

bool IsExtractableComparisonJoin(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		return false;
	}
	const auto &join = op.Cast<LogicalComparisonJoin>();
	if (join.HasProjectionMap() || !join.duplicate_eliminated_columns.empty() || join.conditions.empty()) {
		return false;
	}
	if ((join.join_type == JoinType::LEFT || join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI) &&
	    ContainsRecurringCTERef(*join.children[1])) {
		return false;
	}
	if ((join.join_type == JoinType::RIGHT || join.join_type == JoinType::OUTER) &&
	    (ContainsRecurringCTERef(*join.children[0]) || ContainsRecurringCTERef(*join.children[1]))) {
		return false;
	}
	switch (join.join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::RIGHT:
	case JoinType::OUTER:
	case JoinType::SEMI:
	case JoinType::ANTI:
		return true;
	default:
		return false;
	}
}

bool IsPureInnerOrCrossSubtree(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return IsPureInnerOrCrossSubtree(*op.children[0]) && IsPureInnerOrCrossSubtree(*op.children[1]);
	}
	if (IsExtractableComparisonJoin(op)) {
		const auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::INNER) {
			return false;
		}
		return IsPureInnerOrCrossSubtree(*op.children[0]) && IsPureInnerOrCrossSubtree(*op.children[1]);
	}
	return true;
}

bool IsFilterOverPureInnerJoins(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_FILTER || op.HasProjectionMap() || op.children.size() != 1) {
		return false;
	}
	for (const auto &expr : op.expressions) {
		if (expr->IsVolatile()) {
			return false;
		}
	}
	const auto &child = *op.children[0];
	const bool child_is_join =
	    child.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT || IsExtractableComparisonJoin(child);
	return child_is_join && IsPureInnerOrCrossSubtree(child);
}

bool ExtractExpressionRelationMask(const Expression &expr, const unordered_map<TableIndex, uint32_t> &table_to_rel,
                                   uint64_t &out_mask) {
	out_mask = 0ULL;
	bool valid = true;
	ExpressionIterator::VisitExpression<BoundColumnRefExpression>(expr, [&](const BoundColumnRefExpression &colref) {
		if (colref.Depth() != 0) {
			valid = false;
			return;
		}
		const auto it = table_to_rel.find(colref.Binding().table_index);
		if (it == table_to_rel.end()) {
			valid = false;
			return;
		}
		out_mask |= (1ULL << it->second);
	});
	return valid;
}

bool TryGetDirectColumnBinding(const Expression &expr, ColumnBinding &out_binding) {
	if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
		const auto &colref = expr.Cast<BoundColumnRefExpression>();
		if (colref.Depth() == 0) {
			out_binding = colref.Binding();
			return true;
		}
	}
	return false;
}

bool ConditionRejectsNullsOnMask(const vector<JoinCondition> &conditions, uint64_t target_mask,
                                 const unordered_map<TableIndex, uint32_t> &table_to_rel) {
	for (const auto &cond : conditions) {
		if (!cond.IsComparison()) {
			continue;
		}
		const auto cmp = cond.GetComparisonType();
		if (cmp == ExpressionType::COMPARE_DISTINCT_FROM || cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			continue;
		}
		ColumnBinding lhs_b;
		ColumnBinding rhs_b;
		if (TryGetDirectColumnBinding(cond.GetLHS(), lhs_b)) {
			const auto it = table_to_rel.find(lhs_b.table_index);
			if (it != table_to_rel.end() && (target_mask & (1ULL << it->second)) != 0) {
				return true;
			}
		}
		if (TryGetDirectColumnBinding(cond.GetRHS(), rhs_b)) {
			const auto it = table_to_rel.find(rhs_b.table_index);
			if (it != table_to_rel.end() && (target_mask & (1ULL << it->second)) != 0) {
				return true;
			}
		}
	}
	return false;
}

// Disjoint-set union over ColumnBinding to assign canonical equivalence-class key IDs for co-partition tracking.
class ColumnKeyEquivalence {
public:
	void AddEquality(const ColumnBinding &a, const ColumnBinding &b) {
		const uint32_t ia = Intern(a);
		const uint32_t ib = Intern(b);
		const uint32_t ra = Find(ia);
		const uint32_t rb = Find(ib);
		if (ra != rb) {
			parent[rb] = ra;
		}
	}

	uint32_t GetCanonicalKeyId(const ColumnBinding &b) {
		const auto it = binding_to_idx.find(b);
		if (it == binding_to_idx.end()) {
			return INVALID_JOIN_KEY_ID;
		}
		const uint32_t root = Find(it->second);
		auto key_it = root_to_key_id.find(root);
		if (key_it == root_to_key_id.end()) {
			const uint32_t assigned = next_key_id++;
			root_to_key_id[root] = assigned;
			return assigned;
		}
		return key_it->second;
	}

private:
	uint32_t Intern(const ColumnBinding &b) {
		const auto it = binding_to_idx.find(b);
		if (it != binding_to_idx.end()) {
			return it->second;
		}
		const uint32_t id = static_cast<uint32_t>(parent.size());
		parent.push_back(id);
		binding_to_idx.emplace(b, id);
		return id;
	}

	uint32_t Find(uint32_t x) {
		while (parent[x] != x) {
			parent[x] = parent[parent[x]];
			x = parent[x];
		}
		return x;
	}

	column_binding_map_t<uint32_t> binding_to_idx;
	vector<uint32_t> parent;
	unordered_map<uint32_t, uint32_t> root_to_key_id;
	uint32_t next_key_id = 1;
};

double EstimateOperatorRowBytes(LogicalOperator &op) {
	op.ResolveOperatorTypes();
	if (op.types.empty()) {
		return DEFAULT_ROW_BYTES;
	}
	double total = 0.0;
	for (const auto &t : op.types) {
		const auto pt = t.InternalType();
		total += TypeIsConstantSize(pt) ? static_cast<double>(GetTypeIdSize(pt)) : 24.0;
	}
	return std::max(8.0, total);
}

struct ExtractedEdgeSource {
	// Either owned by an original LogicalComparisonJoin (optionally a single condition index)
	// or converted from a top LogicalFilter expression.
	LogicalComparisonJoin *source_join = nullptr;
	idx_t cond_idx = DConstants::INVALID_INDEX;
	idx_t filter_expr_idx = DConstants::INVALID_INDEX;
	vector<JoinCondition> moved_conditions;
	bool consumed = false;
};

struct ExtractedRegion {
	LogicalFilter *top_filter = nullptr;
	vector<LogicalOperator *> leaf_ptrs;
	unordered_map<TableIndex, uint32_t> table_to_rel;
	vector<ExtractedEdgeSource> edge_sources;
	vector<idx_t> residual_filter_indices;
	DistributedJoinHypergraph hypergraph;
};

struct TreeBuildResult {
	unique_ptr<JoinOperatorTreeNode> tree_node;
	vector<LogicalComparisonJoin *> post_order_joins;
};

bool ExtractJoinTreeStructure(LogicalOperator &op, ExtractedRegion &region, bool &has_non_inner,
                              TreeBuildResult &out_result) {
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		TreeBuildResult left_res;
		TreeBuildResult right_res;
		if (!ExtractJoinTreeStructure(*op.children[0], region, has_non_inner, left_res) ||
		    !ExtractJoinTreeStructure(*op.children[1], region, has_non_inner, right_res)) {
			return false;
		}
		out_result.tree_node = JoinOperatorTreeNode::MakeJoin(
		    JoinType::INNER, std::move(left_res.tree_node), std::move(right_res.tree_node), 0ULL, 0ULL,
		    INVALID_JOIN_KEY_ID, INVALID_JOIN_KEY_ID, 1.0, false, false, false);
		out_result.post_order_joins = std::move(left_res.post_order_joins);
		out_result.post_order_joins.insert(out_result.post_order_joins.end(), right_res.post_order_joins.begin(),
		                                   right_res.post_order_joins.end());
		out_result.post_order_joins.push_back(nullptr);
		return true;
	}

	if (IsExtractableComparisonJoin(op)) {
		auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.join_type != JoinType::INNER) {
			has_non_inner = true;
		}
		TreeBuildResult left_res;
		TreeBuildResult right_res;
		if (!ExtractJoinTreeStructure(*op.children[0], region, has_non_inner, left_res) ||
		    !ExtractJoinTreeStructure(*op.children[1], region, has_non_inner, right_res)) {
			return false;
		}
		out_result.tree_node = JoinOperatorTreeNode::MakeJoin(
		    join.join_type, std::move(left_res.tree_node), std::move(right_res.tree_node), 0ULL, 0ULL,
		    INVALID_JOIN_KEY_ID, INVALID_JOIN_KEY_ID, 1.0, false, true, true);
		out_result.post_order_joins = std::move(left_res.post_order_joins);
		out_result.post_order_joins.insert(out_result.post_order_joins.end(), right_res.post_order_joins.begin(),
		                                   right_res.post_order_joins.end());
		out_result.post_order_joins.push_back(&join);
		return true;
	}

	// Base relation / opaque subtree leaf of this join region.
	if (region.leaf_ptrs.size() >= MAX_HYPERGRAPH_RELATIONS) {
		return false;
	}
	const uint32_t rel_id = static_cast<uint32_t>(region.leaf_ptrs.size());
	unordered_set<TableIndex> tables;
	LogicalJoin::GetTableReferences(op, tables);
	if (tables.empty()) {
		return false;
	}
	for (const auto &tbl : tables) {
		if (!region.table_to_rel.emplace(tbl, rel_id).second) {
			return false;
		}
	}
	region.leaf_ptrs.push_back(&op);
	out_result.tree_node = JoinOperatorTreeNode::MakeLeaf(rel_id);
	return true;
}

double EstimateEqualitySelectivity(const ColumnBinding &lhs_b, const ColumnBinding &rhs_b,
                                   const unordered_map<TableIndex, const RelationStats *> &stats_by_table,
                                   const DistributedJoinHypergraph &graph, uint64_t lhs_mask, uint64_t rhs_mask) {
	vector<DistinctCount> domains;
	const auto it_l = stats_by_table.find(lhs_b.table_index);
	if (it_l != stats_by_table.end() && it_l->second) {
		if (auto col = it_l->second->GetColumnStats(lhs_b)) {
			if (col->total_domain.distinct_count > 0) {
				domains.push_back(col->total_domain);
			}
		}
	}
	const auto it_r = stats_by_table.find(rhs_b.table_index);
	if (it_r != stats_by_table.end() && it_r->second) {
		if (auto col = it_r->second->GetColumnStats(rhs_b)) {
			if (col->total_domain.distinct_count > 0) {
				domains.push_back(col->total_domain);
			}
		}
	}
	// Follow DuckDB's SelectTotalDomain semantics: prefer max(HLL/EXACT/MIN_MAX), fall back to min(CARDINALITY)
	// so FK-PK joins on Parquet scans without HLL sketches preserve fact-table cardinality instead of shrinking
	// to the dimension table's row count.
	if (!domains.empty()) {
		if (auto selected = RelationStatisticsHelper::SelectTotalDomain(domains);
		    selected && selected->distinct_count > 0) {
			return std::clamp(1.0 / static_cast<double>(selected->distinct_count), MIN_SELECTIVITY, 1.0);
		}
	}
	double min_rows = std::numeric_limits<double>::infinity();
	if (Popcount64(lhs_mask) == 1) {
		min_rows = std::min(min_rows, graph.GetRelation(HighestBitIndex(lhs_mask)).estimated_rows);
	}
	if (Popcount64(rhs_mask) == 1) {
		min_rows = std::min(min_rows, graph.GetRelation(HighestBitIndex(rhs_mask)).estimated_rows);
	}
	if (!std::isfinite(min_rows) || min_rows < 1.0) {
		min_rows = 1.0;
	}
	return std::clamp(1.0 / min_rows, MIN_SELECTIVITY, 1.0);
}

bool PopulateTreeNodeMetadata(JoinOperatorTreeNode &tree_node, const vector<LogicalComparisonJoin *> &post_order_joins,
                              idx_t &cursor, const ExtractedRegion &region, ColumnKeyEquivalence &key_equiv,
                              const unordered_map<TableIndex, const RelationStats *> &stats_by_table,
                              uint64_t &out_subtree_mask) {
	if (tree_node.is_leaf) {
		out_subtree_mask = 1ULL << tree_node.rel_id;
		return true;
	}
	uint64_t left_sub = 0ULL;
	uint64_t right_sub = 0ULL;
	if (!PopulateTreeNodeMetadata(*tree_node.left, post_order_joins, cursor, region, key_equiv, stats_by_table,
	                              left_sub) ||
	    !PopulateTreeNodeMetadata(*tree_node.right, post_order_joins, cursor, region, key_equiv, stats_by_table,
	                              right_sub)) {
		return false;
	}
	out_subtree_mask = left_sub | right_sub;
	auto *join = post_order_joins[cursor++];
	if (!join) {
		// Cross product: SES left/right remain 0 (handled as cross product).
		return true;
	}

	uint64_t ses_l = 0ULL;
	uint64_t ses_r = 0ULL;
	double sel = 1.0;
	bool has_eq = false;
	uint32_t eq_key = INVALID_JOIN_KEY_ID;
	bool has_comparison = false;

	for (const auto &cond : join->conditions) {
		if (cond.IsComparison()) {
			has_comparison = true;
			uint64_t l_mask = 0ULL;
			uint64_t r_mask = 0ULL;
			if (!ExtractExpressionRelationMask(cond.GetLHS(), region.table_to_rel, l_mask) ||
			    !ExtractExpressionRelationMask(cond.GetRHS(), region.table_to_rel, r_mask)) {
				return false;
			}
			const uint64_t both = l_mask | r_mask;
			ses_l |= (both & left_sub);
			ses_r |= (both & right_sub);
			const auto cmp = cond.GetComparisonType();
			if (cmp == ExpressionType::COMPARE_EQUAL || cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
				has_eq = true;
				ColumnBinding lb;
				ColumnBinding rb;
				if (TryGetDirectColumnBinding(cond.GetLHS(), lb) && TryGetDirectColumnBinding(cond.GetRHS(), rb)) {
					if (eq_key == INVALID_JOIN_KEY_ID) {
						eq_key = key_equiv.GetCanonicalKeyId(lb);
					}
					sel *= EstimateEqualitySelectivity(lb, rb, stats_by_table, region.hypergraph, l_mask, r_mask);
				} else {
					sel *= 0.1;
				}
			} else {
				sel *= 0.25;
			}
		} else {
			uint64_t expr_mask = 0ULL;
			if (!ExtractExpressionRelationMask(cond.GetJoinExpression(), region.table_to_rel, expr_mask)) {
				return false;
			}
			ses_l |= (expr_mask & left_sub);
			ses_r |= (expr_mask & right_sub);
			sel *= 0.25;
		}
	}
	if (!has_comparison) {
		return false;
	}

	tree_node.ses_left = (ses_l != 0ULL) ? ses_l : left_sub;
	tree_node.ses_right = (ses_r != 0ULL) ? ses_r : right_sub;
	tree_node.left_key_id = eq_key;
	tree_node.right_key_id = eq_key;
	tree_node.selectivity = std::clamp(sel, MIN_SELECTIVITY, 1.0);
	tree_node.has_equality = has_eq;
	tree_node.rejects_nulls_left = ConditionRejectsNullsOnMask(join->conditions, left_sub, region.table_to_rel);
	tree_node.rejects_nulls_right = ConditionRejectsNullsOnMask(join->conditions, right_sub, region.table_to_rel);
	return true;
}

void DetachLeavesFromSubtree(unique_ptr<LogicalOperator> &slot,
                             const unordered_map<const LogicalOperator *, uint32_t> &ptr_to_rel,
                             vector<unique_ptr<LogicalOperator>> &owned_leaves) {
	if (!slot) {
		return;
	}
	const auto it = ptr_to_rel.find(slot.get());
	if (it != ptr_to_rel.end()) {
		owned_leaves[it->second] = std::move(slot);
		return;
	}
	for (auto &child : slot->children) {
		DetachLeavesFromSubtree(child, ptr_to_rel, owned_leaves);
	}
}

bool OrientConditionsForSplit(vector<JoinCondition> &conditions, uint64_t left_mask, uint64_t right_mask,
                              const unordered_map<TableIndex, uint32_t> &table_to_rel) {
	bool has_comparison = false;
	for (auto &cond : conditions) {
		if (!cond.IsComparison()) {
			continue;
		}
		uint64_t l_mask = 0ULL;
		uint64_t r_mask = 0ULL;
		if (!ExtractExpressionRelationMask(cond.GetLHS(), table_to_rel, l_mask) ||
		    !ExtractExpressionRelationMask(cond.GetRHS(), table_to_rel, r_mask)) {
			return false;
		}
		const bool direct =
		    l_mask != 0ULL && r_mask != 0ULL && (l_mask & left_mask) == l_mask && (r_mask & right_mask) == r_mask;
		const bool inverted =
		    l_mask != 0ULL && r_mask != 0ULL && (l_mask & right_mask) == l_mask && (r_mask & left_mask) == r_mask;
		if (direct) {
			has_comparison = true;
		} else if (inverted) {
			cond.Swap();
			has_comparison = true;
		} else {
			return false;
		}
	}
	return has_comparison;
}

unique_ptr<LogicalOperator> RebuildLogicalJoinTree(const DistributedJoinPlanNode &plan_node,
                                                   vector<unique_ptr<LogicalOperator>> &owned_leaves,
                                                   vector<ExtractedEdgeSource> &edge_sources,
                                                   const unordered_map<TableIndex, uint32_t> &table_to_rel, bool &ok) {
	if (!ok) {
		return nullptr;
	}
	if (plan_node.is_leaf) {
		if (plan_node.rel_id >= owned_leaves.size() || !owned_leaves[plan_node.rel_id]) {
			ok = false;
			return nullptr;
		}
		return std::move(owned_leaves[plan_node.rel_id]);
	}

	uint64_t left_mask = plan_node.left->subset_mask;
	uint64_t right_mask = plan_node.right->subset_mask;
	auto left_op = RebuildLogicalJoinTree(*plan_node.left, owned_leaves, edge_sources, table_to_rel, ok);
	auto right_op = RebuildLogicalJoinTree(*plan_node.right, owned_leaves, edge_sources, table_to_rel, ok);
	if (!ok || !left_op || !right_op) {
		ok = false;
		return nullptr;
	}

	// For INNER joins where BROADCAST_LEFT won, place the smaller broadcast side on DuckDB's RIGHT build side.
	if (plan_node.join_type == JoinType::INNER && plan_node.strategy == DistributedJoinStrategy::BROADCAST_LEFT) {
		std::swap(left_op, right_op);
		std::swap(left_mask, right_mask);
	}

	vector<JoinCondition> combined_conditions;
	for (uint32_t eid : plan_node.applied_edge_ids) {
		if (eid >= edge_sources.size() || edge_sources[eid].consumed) {
			ok = false;
			return nullptr;
		}
		edge_sources[eid].consumed = true;
		for (auto &cond : edge_sources[eid].moved_conditions) {
			combined_conditions.push_back(std::move(cond));
		}
	}

	unique_ptr<LogicalOperator> result_op;
	vector<unique_ptr<Expression>> post_join_filters;
	if (plan_node.join_type == JoinType::INNER) {
		const uint64_t combined_mask = left_mask | right_mask;
		vector<JoinCondition> oriented_conditions;
		for (auto &cond : combined_conditions) {
			uint64_t l_mask = 0ULL;
			uint64_t r_mask = 0ULL;
			bool cond_valid = false;
			if (cond.IsComparison()) {
				cond_valid = ExtractExpressionRelationMask(cond.GetLHS(), table_to_rel, l_mask) &&
				             ExtractExpressionRelationMask(cond.GetRHS(), table_to_rel, r_mask) &&
				             (((l_mask | r_mask) & ~combined_mask) == 0ULL);
			} else {
				cond_valid = ExtractExpressionRelationMask(cond.GetJoinExpression(), table_to_rel, l_mask) &&
				             ((l_mask & ~combined_mask) == 0ULL);
			}
			if (!cond_valid) {
				ok = false;
				return nullptr;
			}
			if (cond.IsComparison() && l_mask != 0ULL && r_mask != 0ULL && (l_mask & left_mask) == l_mask &&
			    (r_mask & right_mask) == r_mask) {
				oriented_conditions.push_back(std::move(cond));
			} else if (cond.IsComparison() && l_mask != 0ULL && r_mask != 0ULL && (l_mask & right_mask) == l_mask &&
			           (r_mask & left_mask) == r_mask) {
				cond.Swap();
				oriented_conditions.push_back(std::move(cond));
			} else {
				// Pure-INNER multi-relation or non-comparison predicate whose references lie inside combined_mask:
				// lift it to a LogicalFilter directly above this INNER join.
				post_join_filters.push_back(JoinCondition::CreateExpression(std::move(cond)));
			}
		}
		if (oriented_conditions.empty()) {
			result_op = LogicalCrossProduct::Create(std::move(left_op), std::move(right_op));
		} else {
			auto comp_join = make_uniq<LogicalComparisonJoin>(JoinType::INNER);
			comp_join->children.push_back(std::move(left_op));
			comp_join->children.push_back(std::move(right_op));
			comp_join->conditions = std::move(oriented_conditions);
			result_op = std::move(comp_join);
		}
	} else {
		if (combined_conditions.empty() ||
		    !OrientConditionsForSplit(combined_conditions, left_mask, right_mask, table_to_rel)) {
			ok = false;
			return nullptr;
		}
		auto comp_join = make_uniq<LogicalComparisonJoin>(plan_node.join_type);
		comp_join->children.push_back(std::move(left_op));
		comp_join->children.push_back(std::move(right_op));
		comp_join->conditions = std::move(combined_conditions);
		result_op = std::move(comp_join);
	}

	const double clamped_card = std::clamp(plan_node.estimated_rows, 1.0, 1.0e15);
	result_op->SetEstimatedCardinality(static_cast<idx_t>(clamped_card));
	if (!post_join_filters.empty()) {
		auto filter = make_uniq<LogicalFilter>();
		filter->expressions = std::move(post_join_filters);
		filter->children.push_back(std::move(result_op));
		filter->SetEstimatedCardinality(static_cast<idx_t>(clamped_card));
		result_op = std::move(filter);
	}
	return result_op;
}

double DiscountFilteredLeafCardinality(const LogicalOperator &op, double base_card, idx_t depth = 0) {
	if (depth > 8 || base_card <= 1.0) {
		return base_card;
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		const auto &get = op.Cast<LogicalGet>();
		if (get.table_filters.HasFilters()) {
			const idx_t num_filters = MinValue<idx_t>(get.table_filters.FilterCount(), 4);
			double scaled = base_card;
			for (idx_t i = 0; i < num_filters; i++) {
				scaled *= 0.05;
			}
			return std::max(1.0, scaled);
		}
		return base_card;
	}
	if (op.type == LogicalOperatorType::LOGICAL_FILTER && !op.children.empty() && op.children[0]) {
		const double child_card = DiscountFilteredLeafCardinality(*op.children[0], base_card, depth + 1);
		return std::max(1.0, child_card * 0.2);
	}
	if (op.type == LogicalOperatorType::LOGICAL_PROJECTION && !op.children.empty() && op.children[0]) {
		return DiscountFilteredLeafCardinality(*op.children[0], base_card, depth + 1);
	}
	return base_card;
}

using ReorderedRegionsMap = unordered_map<const LogicalOperator *, unordered_set<const LogicalOperator *>>;

bool TryReorderRegionSlot(ClientContext &context, unique_ptr<LogicalOperator> &slot,
                          optional_ptr<unique_ptr<LogicalOperator>> parent_slot, idx_t child_idx,
                          const unordered_map<TableIndex, const RelationStats *> &stats_by_table,
                          const CoreSeam8HookOptions &options, bool &any_reordered,
                          ReorderedRegionsMap &reordered_regions);

void RecurseIntoRebuiltLeaves(ClientContext &context, unique_ptr<LogicalOperator> &cur_slot,
                              const unordered_set<const LogicalOperator *> &leaf_set,
                              const unordered_map<TableIndex, const RelationStats *> &stats_by_table,
                              const CoreSeam8HookOptions &options, bool &any_reordered,
                              ReorderedRegionsMap &reordered_regions) {
	if (leaf_set.find(cur_slot.get()) != leaf_set.end()) {
		for (idx_t c = 0; c < cur_slot->children.size(); c++) {
			if (cur_slot->children[c]) {
				TryReorderRegionSlot(context, cur_slot->children[c], &cur_slot, c, stats_by_table, options,
				                     any_reordered, reordered_regions);
			}
		}
		return;
	}
	for (auto &child : cur_slot->children) {
		if (child) {
			RecurseIntoRebuiltLeaves(context, child, leaf_set, stats_by_table, options, any_reordered,
			                         reordered_regions);
		}
	}
}

bool TryReorderRegionSlot(ClientContext &context, unique_ptr<LogicalOperator> &slot,
                          optional_ptr<unique_ptr<LogicalOperator>> parent_slot, idx_t child_idx,
                          const unordered_map<TableIndex, const RelationStats *> &stats_by_table,
                          const CoreSeam8HookOptions &options, bool &any_reordered,
                          ReorderedRegionsMap &reordered_regions) {
	auto recurse_children = [&]() {
		for (idx_t i = 0; i < slot->children.size(); i++) {
			if (slot->children[i]) {
				TryReorderRegionSlot(context, slot->children[i], &slot, i, stats_by_table, options, any_reordered,
				                     reordered_regions);
			}
		}
	};

	auto decline_and_recurse = [&]() -> bool {
		recurse_children();
		return false;
	};

	const bool is_filter_inner = IsFilterOverPureInnerJoins(*slot);
	const bool is_join_root = is_filter_inner || slot->type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
	                          IsExtractableComparisonJoin(*slot);

	if (!is_join_root) {
		recurse_children();
		return true;
	}

	ExtractedRegion region;
	LogicalOperator *join_root = slot.get();
	if (is_filter_inner) {
		region.top_filter = &slot->Cast<LogicalFilter>();
		region.top_filter->SplitPredicates();
		join_root = region.top_filter->children[0].get();
	}

	bool has_non_inner = false;
	TreeBuildResult tree_build;
	if (!ExtractJoinTreeStructure(*join_root, region, has_non_inner, tree_build)) {
		return decline_and_recurse();
	}

	const uint32_t num_leaves = static_cast<uint32_t>(region.leaf_ptrs.size());
	if (num_leaves < options.min_relations_to_reorder) {
		return decline_and_recurse();
	}

	// Register base relations with exact RelationStats cardinalities from NativeJoinPlanningView.
	for (uint32_t rel_id = 0; rel_id < num_leaves; rel_id++) {
		auto *leaf = region.leaf_ptrs[rel_id];
		RelationNode node;
		const auto tbls = leaf->GetTableIndex();
		if (!tbls.empty()) {
			node.table_binding_idx = tbls[0];
		} else {
			const auto bindings = leaf->GetColumnBindings();
			if (!bindings.empty()) {
				node.table_binding_idx = bindings[0].table_index;
			}
		}

		double card = 0.0;
		bool already_discounted = false;
		const auto stat_it = stats_by_table.find(node.table_binding_idx);
		if (stat_it != stats_by_table.end() && stat_it->second && stat_it->second->stats_initialized) {
			card = static_cast<double>(stat_it->second->cardinality);
			already_discounted = stat_it->second->row_retention < 0.999;
		} else {
			card = static_cast<double>(leaf->EstimateCardinality(context));
		}
		if (!already_discounted) {
			card = DiscountFilteredLeafCardinality(*leaf, card);
		}
		node.estimated_rows = std::max(1.0, card);
		node.avg_row_bytes = EstimateOperatorRowBytes(*leaf);
		region.hypergraph.AddRelation(std::move(node));
	}

	// Build canonical column equality equivalence classes across all equality predicates in this region.
	ColumnKeyEquivalence key_equiv;
	auto register_equality_exprs = [&](ExpressionType cmp, const Expression &lhs, const Expression &rhs) {
		if (cmp != ExpressionType::COMPARE_EQUAL && cmp != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
			return;
		}
		ColumnBinding lb;
		ColumnBinding rb;
		if (TryGetDirectColumnBinding(lhs, lb) && TryGetDirectColumnBinding(rhs, rb)) {
			key_equiv.AddEquality(lb, rb);
		}
	};
	for (auto *join : tree_build.post_order_joins) {
		if (!join) {
			continue;
		}
		for (const auto &cond : join->conditions) {
			if (cond.IsComparison()) {
				register_equality_exprs(cond.GetComparisonType(), cond.GetLHS(), cond.GetRHS());
			}
		}
	}
	if (region.top_filter) {
		for (const auto &expr : region.top_filter->expressions) {
			if (BoundComparisonExpression::IsComparison(*expr)) {
				const auto &cmp = expr->Cast<BoundFunctionExpression>();
				register_equality_exprs(expr->GetExpressionType(), BoundComparisonExpression::Left(cmp),
				                        BoundComparisonExpression::Right(cmp));
			}
		}
	}

	bool all_inner_binary_comparisons = !has_non_inner;
	if (all_inner_binary_comparisons) {
		for (auto *join : tree_build.post_order_joins) {
			if (!join) {
				continue;
			}
			for (const auto &cond : join->conditions) {
				uint64_t lm = 0ULL;
				uint64_t rm = 0ULL;
				if (!cond.IsComparison() || !ExtractExpressionRelationMask(cond.GetLHS(), region.table_to_rel, lm) ||
				    !ExtractExpressionRelationMask(cond.GetRHS(), region.table_to_rel, rm) || lm == 0ULL ||
				    rm == 0ULL || (lm & rm) != 0ULL) {
					all_inner_binary_comparisons = false;
					break;
				}
			}
			if (!all_inner_binary_comparisons) {
				break;
			}
		}
	}

	if (all_inner_binary_comparisons) {
		// Pure INNER/CROSS region with clean binary comparisons: decompose each condition into its own hyperedge
		// so cyclic multi-predicate queries (e.g. TPC-H star/triangle joins) unlock the full join search space.
		auto add_inner_comparison_edge = [&](ExpressionType ctype, const Expression &lhs, const Expression &rhs,
		                                     uint64_t lm, uint64_t rm, LogicalComparisonJoin *src_join, idx_t c_idx,
		                                     idx_t f_idx) {
			const bool is_eq =
			    ctype == ExpressionType::COMPARE_EQUAL || ctype == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
			uint32_t eq_key = INVALID_JOIN_KEY_ID;
			double sel = is_eq ? 0.1 : 0.25;
			if (is_eq) {
				ColumnBinding lb;
				ColumnBinding rb;
				if (TryGetDirectColumnBinding(lhs, lb) && TryGetDirectColumnBinding(rhs, rb)) {
					eq_key = key_equiv.GetCanonicalKeyId(lb);
					sel = EstimateEqualitySelectivity(lb, rb, stats_by_table, region.hypergraph, lm, rm);
				}
			}
			Hyperedge edge;
			edge.left_mask = lm;
			edge.right_mask = rm;
			edge.join_type = JoinType::INNER;
			edge.left_key_id = eq_key;
			edge.right_key_id = eq_key;
			edge.selectivity = std::clamp(sel, MIN_SELECTIVITY, 1.0);
			edge.has_equality = is_eq;
			region.hypergraph.AddHyperedge(std::move(edge));
			ExtractedEdgeSource src;
			src.source_join = src_join;
			src.cond_idx = c_idx;
			src.filter_expr_idx = f_idx;
			region.edge_sources.push_back(std::move(src));
		};

		for (auto *join : tree_build.post_order_joins) {
			if (!join) {
				continue;
			}
			for (idx_t c_idx = 0; c_idx < join->conditions.size(); c_idx++) {
				const auto &cond = join->conditions[c_idx];
				uint64_t lm = 0ULL;
				uint64_t rm = 0ULL;
				ExtractExpressionRelationMask(cond.GetLHS(), region.table_to_rel, lm);
				ExtractExpressionRelationMask(cond.GetRHS(), region.table_to_rel, rm);
				add_inner_comparison_edge(cond.GetComparisonType(), cond.GetLHS(), cond.GetRHS(), lm, rm, join, c_idx,
				                          DConstants::INVALID_INDEX);
			}
		}

		if (region.top_filter) {
			for (idx_t f_idx = 0; f_idx < region.top_filter->expressions.size(); f_idx++) {
				const auto &expr = *region.top_filter->expressions[f_idx];
				if (BoundComparisonExpression::IsComparison(expr)) {
					const auto &cmp = expr.Cast<BoundFunctionExpression>();
					uint64_t lm = 0ULL;
					uint64_t rm = 0ULL;
					if (ExtractExpressionRelationMask(BoundComparisonExpression::Left(cmp), region.table_to_rel, lm) &&
					    ExtractExpressionRelationMask(BoundComparisonExpression::Right(cmp), region.table_to_rel, rm) &&
					    lm != 0ULL && rm != 0ULL && (lm & rm) == 0ULL) {
						add_inner_comparison_edge(expr.GetExpressionType(), BoundComparisonExpression::Left(cmp),
						                          BoundComparisonExpression::Right(cmp), lm, rm, nullptr,
						                          DConstants::INVALID_INDEX, f_idx);
						continue;
					}
				}
				region.residual_filter_indices.push_back(f_idx);
			}
		}
	} else {
		// General join tree (INNER, LEFT, RIGHT, OUTER, SEMI, ANTI): populate metadata and run CD-C SES -> TES.
		idx_t cursor = 0;
		uint64_t full_mask = 0ULL;
		if (region.top_filter != nullptr ||
		    !PopulateTreeNodeMetadata(*tree_build.tree_node, tree_build.post_order_joins, cursor, region, key_equiv,
		                              stats_by_table, full_mask)) {
			return decline_and_recurse();
		}
		vector<Hyperedge> cdc_edges;
		CollectTreeOperators(*tree_build.tree_node, region.hypergraph.AllRelationsMask(), cdc_edges);
		if (cdc_edges.size() != tree_build.post_order_joins.size()) {
			return decline_and_recurse();
		}
		for (idx_t i = 0; i < cdc_edges.size(); i++) {
			// Preserve LOGICAL_CROSS_PRODUCT nodes (join == nullptr) as explicit INNER cross-product hyperedges
			// so outer-join CD-C TES constraints spanning cross-joined leaves remain directly solvable.
			region.hypergraph.AddHyperedge(std::move(cdc_edges[i]));
			ExtractedEdgeSource src;
			src.source_join = tree_build.post_order_joins[i];
			region.edge_sources.push_back(std::move(src));
		}
	}

	DistributedJoinOrderConfig solver_config = options.optimizer_config;
	solver_config.worker_count = options.available_workers;
	auto dphyp_result = DistributedHypergraphJoinOptimizer::Solve(region.hypergraph, solver_config);
	if (!dphyp_result.root || dphyp_result.root->subset_mask != region.hypergraph.AllRelationsMask()) {
		return decline_and_recurse();
	}

	// Phase 2 (transactional): snapshot slot before moving leaves/conditions so any validation failure rolls back
	// without leaving moved-from conditions or nullptr children in the parent plan.
	auto old_bindings = slot->GetColumnBindings();
	auto backup_slot = slot->Copy(context);

	for (auto &src : region.edge_sources) {
		if (src.source_join != nullptr) {
			if (src.cond_idx != DConstants::INVALID_INDEX) {
				src.moved_conditions.push_back(std::move(src.source_join->conditions[src.cond_idx]));
			} else {
				src.moved_conditions = std::move(src.source_join->conditions);
			}
		} else if (region.top_filter && src.filter_expr_idx != DConstants::INVALID_INDEX) {
			auto expr = std::move(region.top_filter->expressions[src.filter_expr_idx]);
			auto &cmp = expr->Cast<BoundFunctionExpression>();
			src.moved_conditions.emplace_back(std::move(BoundComparisonExpression::LeftMutable(cmp)),
			                                  std::move(BoundComparisonExpression::RightMutable(cmp)),
			                                  expr->GetExpressionType());
		}
	}

	vector<unique_ptr<Expression>> residual_exprs;
	if (region.top_filter) {
		for (idx_t f_idx : region.residual_filter_indices) {
			residual_exprs.push_back(std::move(region.top_filter->expressions[f_idx]));
		}
	}

	unordered_map<const LogicalOperator *, uint32_t> ptr_to_rel;
	unordered_set<const LogicalOperator *> leaf_ptr_set;
	for (uint32_t i = 0; i < num_leaves; i++) {
		ptr_to_rel.emplace(region.leaf_ptrs[i], i);
		leaf_ptr_set.insert(region.leaf_ptrs[i]);
	}
	vector<unique_ptr<LogicalOperator>> owned_leaves(num_leaves);
	DetachLeavesFromSubtree(slot, ptr_to_rel, owned_leaves);

	bool phase2_valid = true;
	for (const auto &leaf_op : owned_leaves) {
		phase2_valid = phase2_valid && (leaf_op != nullptr);
	}
	bool rebuild_ok = phase2_valid;
	auto rebuilt =
	    RebuildLogicalJoinTree(*dphyp_result.root, owned_leaves, region.edge_sources, region.table_to_rel, rebuild_ok);
	phase2_valid = rebuild_ok && rebuilt != nullptr;
	if (phase2_valid) {
		for (const auto &src : region.edge_sources) {
			phase2_valid = phase2_valid && src.consumed;
		}
	}
	if (phase2_valid && !residual_exprs.empty()) {
		auto filter = make_uniq<LogicalFilter>();
		filter->expressions = std::move(residual_exprs);
		filter->children.push_back(std::move(rebuilt));
		rebuilt = std::move(filter);
	}
	if (phase2_valid) {
		auto new_bindings = rebuilt->GetColumnBindings();
		column_binding_set_t new_binding_set(new_bindings.begin(), new_bindings.end());
		for (const auto &b : old_bindings) {
			phase2_valid = phase2_valid && (new_binding_set.find(b) != new_binding_set.end());
		}
		if (!parent_slot && new_bindings != old_bindings) {
			phase2_valid = false;
		}
	}
	if (!phase2_valid) {
		slot = std::move(backup_slot);
		return decline_and_recurse();
	}

	slot = std::move(rebuilt);
	backup_slot.reset();
	if (parent_slot) {
		ColumnBindingRewrite::ApplyToChild(*parent_slot, child_idx, std::move(old_bindings), BindingReplacementGraph());
	}
	any_reordered = true;
	reordered_regions[slot.get()] = leaf_ptr_set;
	if (options.on_plan_accepted) {
		options.on_plan_accepted(dphyp_result);
	}
	RecurseIntoRebuiltLeaves(context, slot, leaf_ptr_set, stats_by_table, options, any_reordered, reordered_regions);
	return true;
}

// Context propagated to DuckDB's native JoinOrderOptimizer when optimizing declined sibling/parent regions so
// nested CTE references and DelimGets retain valid statistics.
struct NativeFallbackEnv {
	unordered_map<TableIndex, RelationStats> materialized_cte_stats;
	unordered_set<TableIndex> recursive_cte_indexes;
	optional<RelationStats> delim_scan_stats;
};

bool SubtreeContainsReorderedRegion(const LogicalOperator &op, const ReorderedRegionsMap &reordered_regions) {
	if (reordered_regions.find(&op) != reordered_regions.end()) {
		return true;
	}
	for (const auto &child : op.children) {
		if (child && SubtreeContainsReorderedRegion(*child, reordered_regions)) {
			return true;
		}
	}
	return false;
}

bool SubtreeHasJoinOrCrossProduct(const LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
		return true;
	default:
		break;
	}
	for (const auto &child : op.children) {
		if (child && SubtreeHasJoinOrCrossProduct(*child)) {
			return true;
		}
	}
	return false;
}

bool IsNativeReorderableSkeletonOp(const LogicalOperator &op) {
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT) {
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_FILTER) {
		for (const auto &expr : op.expressions) {
			if (expr && expr->IsVolatile()) {
				return false;
			}
		}
		return true;
	}
	if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		const auto &join = op.Cast<LogicalComparisonJoin>();
		if (join.HasProjectionMap()) {
			return false;
		}
		return join.join_type == JoinType::INNER || join.join_type == JoinType::LEFT ||
		       join.join_type == JoinType::SEMI || join.join_type == JoinType::ANTI;
	}
	return false;
}

void RestoreSavedBoundaries(unique_ptr<LogicalOperator> &cur_slot,
                            unordered_map<const LogicalOperator *, unique_ptr<LogicalOperator>> &saved,
                            idx_t &restored_count) {
	if (!cur_slot) {
		return;
	}
	auto it = saved.find(cur_slot.get());
	if (it != saved.end() && it->second) {
		if (cur_slot->has_estimated_cardinality) {
			it->second->SetEstimatedCardinality(cur_slot->estimated_cardinality);
		}
		cur_slot = std::move(it->second);
		restored_count++;
		return;
	}
	for (auto &child : cur_slot->children) {
		if (child) {
			RestoreSavedBoundaries(child, saved, restored_count);
		}
	}
}

void RunNativeJoinOrderOnSlot(
    ClientContext &context, unique_ptr<LogicalOperator> &slot, optional_ptr<unique_ptr<LogicalOperator>> parent_slot,
    idx_t child_idx, const NativeFallbackEnv &env,
    unordered_map<const LogicalOperator *, unique_ptr<LogicalOperator>> *saved_boundaries = nullptr) {
	auto old_bindings = slot->GetColumnBindings();
	auto backup = slot->Copy(context);
	try {
		JoinOrderOptimizer native_opt(context);
		for (const auto &kv : env.materialized_cte_stats) {
			native_opt.AddMaterializedCTEStats(kv.first, RelationStats(kv.second));
		}
		native_opt.recursive_cte_indexes = env.recursive_cte_indexes;
		RelationStats local_delim_stats;
		if (env.delim_scan_stats.has_value()) {
			local_delim_stats = *env.delim_scan_stats;
			native_opt.AddDelimScanStats(local_delim_stats);
		}
		auto optimized = native_opt.Optimize(std::move(slot));
		if (!optimized || (!parent_slot && optimized->GetColumnBindings() != old_bindings)) {
			slot = std::move(backup);
			return;
		}
		if (saved_boundaries && !saved_boundaries->empty()) {
			idx_t restored_count = 0;
			RestoreSavedBoundaries(optimized, *saved_boundaries, restored_count);
			if (restored_count != saved_boundaries->size()) {
				slot = std::move(backup);
				return;
			}
		}
		slot = std::move(optimized);
		if (parent_slot) {
			ColumnBindingRewrite::ApplyToChild(*parent_slot, child_idx, std::move(old_bindings),
			                                   BindingReplacementGraph());
		}
	} catch (const std::exception &) {
		slot = std::move(backup);
	}
}

void ComputeReadOnlySubtreeStats(ClientContext &context, LogicalOperator &op, const NativeFallbackEnv &env,
                                 RelationStats &out_stats) {
	try {
		auto copy = op.Copy(context);
		JoinOrderOptimizer stats_opt(context);
		for (const auto &kv : env.materialized_cte_stats) {
			stats_opt.AddMaterializedCTEStats(kv.first, RelationStats(kv.second));
		}
		stats_opt.recursive_cte_indexes = env.recursive_cte_indexes;
		RelationStats local_delim_stats;
		if (env.delim_scan_stats.has_value()) {
			local_delim_stats = *env.delim_scan_stats;
			stats_opt.AddDelimScanStats(local_delim_stats);
		}
		(void)stats_opt.Optimize(std::move(copy), &out_stats);
	} catch (const std::exception &) {
		out_stats = RelationStats();
	}
}

void OptimizeDeclinedSubtreesWithNativeJoinOrder(ClientContext &context, unique_ptr<LogicalOperator> &slot,
                                                 optional_ptr<unique_ptr<LogicalOperator>> parent_slot, idx_t child_idx,
                                                 const ReorderedRegionsMap &reordered_regions,
                                                 const NativeFallbackEnv &env);

void WalkReorderedBackboneToLeaves(ClientContext &context, unique_ptr<LogicalOperator> &cur_slot,
                                   optional_ptr<unique_ptr<LogicalOperator>> parent_slot, idx_t child_idx,
                                   const unordered_set<const LogicalOperator *> &leaf_set,
                                   const ReorderedRegionsMap &reordered_regions, const NativeFallbackEnv &env) {
	if (!cur_slot) {
		return;
	}
	if (leaf_set.find(cur_slot.get()) != leaf_set.end()) {
		OptimizeDeclinedSubtreesWithNativeJoinOrder(context, cur_slot, parent_slot, child_idx, reordered_regions, env);
		return;
	}
	for (idx_t c = 0; c < cur_slot->children.size(); c++) {
		if (cur_slot->children[c]) {
			WalkReorderedBackboneToLeaves(context, cur_slot->children[c], &cur_slot, c, leaf_set, reordered_regions,
			                              env);
		}
	}
}

void InspectDeclinedRegionSkeleton(const LogicalOperator &op, const ReorderedRegionsMap &reordered_regions,
                                   bool &saw_join, bool &hit_direct_reordered) {
	if (reordered_regions.find(&op) != reordered_regions.end()) {
		hit_direct_reordered = true;
		return;
	}
	if (!IsNativeReorderableSkeletonOp(op)) {
		return;
	}
	if (op.type == LogicalOperatorType::LOGICAL_CROSS_PRODUCT ||
	    op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
		saw_join = true;
	}
	for (const auto &child : op.children) {
		if (child) {
			InspectDeclinedRegionSkeleton(*child, reordered_regions, saw_join, hit_direct_reordered);
		}
	}
}

void OptimizeAndSaveSkeletonBoundaries(ClientContext &context, unique_ptr<LogicalOperator> &cur_slot,
                                       optional_ptr<unique_ptr<LogicalOperator>> parent_slot, idx_t child_idx,
                                       const ReorderedRegionsMap &reordered_regions, const NativeFallbackEnv &env,
                                       unordered_map<const LogicalOperator *, unique_ptr<LogicalOperator>> &saved) {
	if (!cur_slot) {
		return;
	}
	if (!IsNativeReorderableSkeletonOp(*cur_slot)) {
		OptimizeDeclinedSubtreesWithNativeJoinOrder(context, cur_slot, parent_slot, child_idx, reordered_regions, env);
		if (cur_slot && SubtreeContainsReorderedRegion(*cur_slot, reordered_regions)) {
			saved[cur_slot.get()] = cur_slot->Copy(context);
		}
		return;
	}
	for (idx_t c = 0; c < cur_slot->children.size(); c++) {
		if (cur_slot->children[c]) {
			OptimizeAndSaveSkeletonBoundaries(context, cur_slot->children[c], &cur_slot, c, reordered_regions, env,
			                                  saved);
		}
	}
}

void OptimizeDeclinedSubtreesWithNativeJoinOrder(ClientContext &context, unique_ptr<LogicalOperator> &slot,
                                                 optional_ptr<unique_ptr<LogicalOperator>> parent_slot, idx_t child_idx,
                                                 const ReorderedRegionsMap &reordered_regions,
                                                 const NativeFallbackEnv &env) {
	if (!slot) {
		return;
	}
	if (!SubtreeContainsReorderedRegion(*slot, reordered_regions)) {
		if (SubtreeHasJoinOrCrossProduct(*slot)) {
			RunNativeJoinOrderOnSlot(context, slot, parent_slot, child_idx, env);
		}
		return;
	}

	const auto reg_it = reordered_regions.find(slot.get());
	if (reg_it != reordered_regions.end()) {
		// Preserve DPhyp's reordered join tree; recurse only into its opaque leaf subtrees.
		WalkReorderedBackboneToLeaves(context, slot, parent_slot, child_idx, reg_it->second, reordered_regions, env);
		return;
	}

	if ((slot->type == LogicalOperatorType::LOGICAL_MATERIALIZED_CTE ||
	     slot->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) &&
	    slot->children.size() >= 2) {
		OptimizeDeclinedSubtreesWithNativeJoinOrder(context, slot->children[0], &slot, 0, reordered_regions, env);
		RelationStats lhs_stats;
		ComputeReadOnlySubtreeStats(context, *slot->children[0], env, lhs_stats);
		NativeFallbackEnv rhs_env = env;
		const auto cte_index = slot->Cast<LogicalCTE>().table_index;
		rhs_env.materialized_cte_stats[cte_index] = std::move(lhs_stats);
		if (slot->type == LogicalOperatorType::LOGICAL_RECURSIVE_CTE) {
			rhs_env.recursive_cte_indexes.insert(cte_index);
		}
		OptimizeDeclinedSubtreesWithNativeJoinOrder(context, slot->children[1], &slot, 1, reordered_regions, rhs_env);
		return;
	}

	if (slot->type == LogicalOperatorType::LOGICAL_DELIM_JOIN && slot->children.size() >= 2) {
		OptimizeDeclinedSubtreesWithNativeJoinOrder(context, slot->children[0], &slot, 0, reordered_regions, env);
		RelationStats lhs_stats;
		ComputeReadOnlySubtreeStats(context, *slot->children[0], env, lhs_stats);
		NativeFallbackEnv rhs_env = env;
		if (lhs_stats.stats_initialized) {
			const auto &delim_join = slot->Cast<LogicalComparisonJoin>();
			auto dummy_aggr = make_uniq<LogicalAggregate>(TableIndex(DConstants::INVALID_INDEX - 1), TableIndex(),
			                                              vector<unique_ptr<Expression>>());
			dummy_aggr->grouping_sets.emplace_back();
			for (const auto &delim_col : delim_join.duplicate_eliminated_columns) {
				dummy_aggr->grouping_sets.back().insert(ProjectionIndex(dummy_aggr->groups.size()));
				dummy_aggr->groups.push_back(delim_col->Copy());
			}
			auto lhs_delim_stats = RelationStatisticsHelper::ExtractAggregationStats(*dummy_aggr, lhs_stats, context);
			if (lhs_delim_stats) {
				rhs_env.delim_scan_stats = std::move(*lhs_delim_stats);
			}
		}
		OptimizeDeclinedSubtreesWithNativeJoinOrder(context, slot->children[1], &slot, 1, reordered_regions, rhs_env);
		return;
	}

	if (IsNativeReorderableSkeletonOp(*slot)) {
		bool saw_join = false;
		bool hit_direct_reordered = false;
		InspectDeclinedRegionSkeleton(*slot, reordered_regions, saw_join, hit_direct_reordered);
		if (saw_join && !hit_direct_reordered) {
			unordered_map<const LogicalOperator *, unique_ptr<LogicalOperator>> saved_boundaries;
			OptimizeAndSaveSkeletonBoundaries(context, slot, parent_slot, child_idx, reordered_regions, env,
			                                  saved_boundaries);
			RunNativeJoinOrderOnSlot(context, slot, parent_slot, child_idx, env, &saved_boundaries);
			return;
		}
	}

	for (idx_t c = 0; c < slot->children.size(); c++) {
		if (slot->children[c]) {
			OptimizeDeclinedSubtreesWithNativeJoinOrder(context, slot->children[c], &slot, c, reordered_regions, env);
		}
	}
}

} // namespace

const char *DistPropertyKindToString(DistPropertyKind kind) {
	switch (kind) {
	case DistPropertyKind::REPLICATED:
		return "REPLICATED";
	case DistPropertyKind::HASH_PARTITIONED:
		return "HASH_PARTITIONED";
	case DistPropertyKind::PARTITIONED:
		return "PARTITIONED";
	}
	return "PARTITIONED";
}

bool DistProperty::operator==(const DistProperty &other) const {
	return kind == other.kind && hash_key_id == other.hash_key_id;
}

bool DistProperty::operator!=(const DistProperty &other) const {
	return !(*this == other);
}

DistProperty DistProperty::Replicated() {
	return DistProperty {DistPropertyKind::REPLICATED, INVALID_JOIN_KEY_ID};
}

DistProperty DistProperty::HashPartitioned(uint32_t key_id) {
	if (key_id == INVALID_JOIN_KEY_ID) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_HASH_KEY_ID",
		                    "HASH_PARTITIONED distribution property requires a non-zero canonical key_id");
	}
	return DistProperty {DistPropertyKind::HASH_PARTITIONED, key_id};
}

DistProperty DistProperty::Partitioned() {
	return DistProperty {DistPropertyKind::PARTITIONED, INVALID_JOIN_KEY_ID};
}

const char *DistributedJoinStrategyToString(DistributedJoinStrategy strategy) {
	switch (strategy) {
	case DistributedJoinStrategy::CO_LOCATED:
		return "CO_LOCATED";
	case DistributedJoinStrategy::BROADCAST_RIGHT:
		return "BROADCAST_RIGHT";
	case DistributedJoinStrategy::BROADCAST_LEFT:
		return "BROADCAST_LEFT";
	case DistributedJoinStrategy::HASH_REPARTITION:
		return "HASH_REPARTITION";
	case DistributedJoinStrategy::COORDINATOR_GATHER:
		return "COORDINATOR_GATHER";
	}
	return "CO_LOCATED";
}

double RelationNode::EstimatedBytes() const {
	return estimated_rows * avg_row_bytes;
}

unique_ptr<JoinOperatorTreeNode> JoinOperatorTreeNode::MakeLeaf(uint32_t rel_id) {
	auto node = make_uniq<JoinOperatorTreeNode>();
	node->is_leaf = true;
	node->rel_id = rel_id;
	return node;
}

unique_ptr<JoinOperatorTreeNode>
JoinOperatorTreeNode::MakeJoin(JoinType join_type, unique_ptr<JoinOperatorTreeNode> left,
                               unique_ptr<JoinOperatorTreeNode> right, uint64_t ses_left, uint64_t ses_right,
                               uint32_t left_key_id, uint32_t right_key_id, double selectivity, bool has_equality,
                               bool rejects_nulls_left, bool rejects_nulls_right) {
	auto node = make_uniq<JoinOperatorTreeNode>();
	node->is_leaf = false;
	node->join_type = join_type;
	node->ses_left = ses_left;
	node->ses_right = ses_right;
	node->left_key_id = left_key_id;
	node->right_key_id = right_key_id;
	node->selectivity = selectivity;
	node->has_equality = has_equality;
	node->rejects_nulls_left = rejects_nulls_left;
	node->rejects_nulls_right = rejects_nulls_right;
	node->left = std::move(left);
	node->right = std::move(right);
	return node;
}

uint32_t DistributedJoinHypergraph::AddRelation(RelationNode node) {
	if (relations.size() >= MAX_HYPERGRAPH_RELATIONS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MAX_RELATIONS_EXCEEDED",
		                    "DistributedJoinHypergraph supports at most 64 relations");
	}
	if (!std::isfinite(node.estimated_rows) || node.estimated_rows < 0.0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ESTIMATED_ROWS",
		                    "RelationNode.estimated_rows must be finite and >= 0");
	}
	if (!std::isfinite(node.avg_row_bytes) || node.avg_row_bytes <= 0.0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ROW_BYTES",
		                    "RelationNode.avg_row_bytes must be finite and > 0");
	}
	if (!std::isfinite(node.skew_f_max) || node.skew_f_max < 0.0 || node.skew_f_max > 1.0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_SKEW_F_MAX",
		                    "RelationNode.skew_f_max must be finite and within [0.0, 1.0]");
	}
	node.rel_id = static_cast<uint32_t>(relations.size());
	relations.push_back(std::move(node));
	return relations.back().rel_id;
}

uint32_t DistributedJoinHypergraph::AddHyperedge(Hyperedge edge) {
	const uint64_t all_mask = AllRelationsMask();
	if (!IsSupportedJoinType(edge.join_type)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "UNSUPPORTED_JOIN_TYPE",
		                    "Hyperedge join_type must be one of INNER, LEFT, RIGHT, OUTER, SEMI, ANTI, MARK, SINGLE");
	}
	if (edge.left_mask == 0ULL || edge.right_mask == 0ULL) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_HYPEREDGE_ENDPOINT",
		                    "Hyperedge left_mask and right_mask must be non-empty");
	}
	if ((edge.left_mask & edge.right_mask) != 0ULL) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "OVERLAPPING_HYPEREDGE_ENDPOINTS",
		                    "Hyperedge left_mask and right_mask must be disjoint");
	}
	if (((edge.left_mask | edge.right_mask) & ~all_mask) != 0ULL) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "HYPEREDGE_RELATION_OUT_OF_RANGE",
		                    "Hyperedge references a relation bit outside the hypergraph");
	}
	if (!std::isfinite(edge.selectivity) || edge.selectivity <= 0.0 || edge.selectivity > 1.0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_EDGE_SELECTIVITY",
		                    "Hyperedge selectivity must be finite and in (0.0, 1.0]");
	}

	if (edge.tes_left == 0ULL) {
		edge.tes_left = edge.left_mask;
	}
	if (edge.tes_right == 0ULL) {
		edge.tes_right = edge.right_mask;
	}
	if ((edge.tes_left & edge.tes_right) != 0ULL || ((edge.tes_left | edge.tes_right) & ~all_mask) != 0ULL ||
	    (edge.tes_left & edge.left_mask) != edge.left_mask || (edge.tes_right & edge.right_mask) != edge.right_mask) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_HYPEREDGE_TES",
		                    "Hyperedge TES sets must be disjoint, in-range supersets of left_mask and right_mask");
	}

	edge.edge_id = static_cast<uint32_t>(hyperedges.size());
	hyperedges.push_back(std::move(edge));
	return hyperedges.back().edge_id;
}

vector<uint32_t> DistributedJoinHypergraph::AddEdgesFromOperatorTree(const JoinOperatorTreeNode &root) {
	vector<Hyperedge> derived;
	CollectTreeOperators(root, AllRelationsMask(), derived);
	vector<uint32_t> edge_ids;
	edge_ids.reserve(derived.size());
	for (auto &edge : derived) {
		edge_ids.push_back(AddHyperedge(std::move(edge)));
	}
	return edge_ids;
}

uint32_t DistributedJoinHypergraph::RelationCount() const {
	return static_cast<uint32_t>(relations.size());
}

uint64_t DistributedJoinHypergraph::AllRelationsMask() const {
	return AllBitsMask(RelationCount());
}

const vector<RelationNode> &DistributedJoinHypergraph::Relations() const {
	return relations;
}

const vector<Hyperedge> &DistributedJoinHypergraph::Hyperedges() const {
	return hyperedges;
}

const RelationNode &DistributedJoinHypergraph::GetRelation(uint32_t rel_id) const {
	if (rel_id >= relations.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "RELATION_OUT_OF_RANGE",
		                    "Requested rel_id exceeds hypergraph relation count");
	}
	return relations[rel_id];
}

const Hyperedge &DistributedJoinHypergraph::GetHyperedge(uint32_t edge_id) const {
	if (edge_id >= hyperedges.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "HYPEREDGE_OUT_OF_RANGE",
		                    "Requested edge_id exceeds hypergraph edge count");
	}
	return hyperedges[edge_id];
}

bool DistributedJoinHypergraph::IsConnectedSubset(uint64_t mask) const {
	const uint64_t all_mask = AllRelationsMask();
	if (mask == 0ULL || (mask & ~all_mask) != 0ULL) {
		return false;
	}
	if (Popcount64(mask) == 1) {
		return true;
	}

	// Recursively merge connected components via internal hyperedges whose endpoints each fit inside a component.
	uint64_t components[MAX_HYPERGRAPH_RELATIONS];
	uint32_t num_components = 0;
	uint64_t cur = mask;
	while (cur != 0ULL) {
		const uint64_t bit = LowestBit(cur);
		components[num_components++] = bit;
		cur ^= bit;
	}

	bool merged = true;
	while (merged && num_components > 1) {
		merged = false;
		for (const auto &edge : hyperedges) {
			const uint64_t full = edge.tes_left | edge.tes_right;
			if ((full & mask) != full) {
				continue;
			}
			if (IsUnconstrainedInnerHyperedge(edge)) {
				// Pure-INNER multi-relation hyperedge connects two components iff together they cover all referenced
				// relations (matching CanReorderEdge and binary-join DPhyp connectivity).
				uint32_t first_comp = num_components;
				uint32_t second_comp = num_components;
				uint32_t intersecting_count = 0;
				for (uint32_t c = 0; c < num_components; c++) {
					if ((components[c] & full) != 0ULL) {
						intersecting_count++;
						if (intersecting_count == 1) {
							first_comp = c;
						} else if (intersecting_count == 2) {
							second_comp = c;
						} else {
							break;
						}
					}
				}
				if (intersecting_count == 2) {
					components[first_comp] |= components[second_comp];
					components[second_comp] = components[--num_components];
					merged = true;
					break;
				}
				continue;
			}
			uint32_t left_comp = num_components;
			uint32_t right_comp = num_components;
			for (uint32_t c = 0; c < num_components; c++) {
				if ((components[c] & edge.tes_left) == edge.tes_left) {
					left_comp = c;
				}
				if ((components[c] & edge.tes_right) == edge.tes_right) {
					right_comp = c;
				}
			}
			if (left_comp < num_components && right_comp < num_components && left_comp != right_comp) {
				components[left_comp] |= components[right_comp];
				components[right_comp] = components[--num_components];
				merged = true;
				break;
			}
		}
	}
	return num_components == 1;
}

bool DistributedJoinHypergraph::CanReorderEdge(const Hyperedge &edge, uint64_t s1, uint64_t s2) const {
	const uint64_t all_mask = AllRelationsMask();
	if (s1 == 0ULL || s2 == 0ULL || (s1 & s2) != 0ULL || ((s1 | s2) & ~all_mask) != 0ULL) {
		return false;
	}
	const uint64_t combined = s1 | s2;
	if (IsUnconstrainedInnerHyperedge(edge)) {
		const uint64_t all_rel = edge.left_mask | edge.right_mask;
		return (combined & all_rel) == all_rel && (s1 & all_rel) != 0ULL && (s2 & all_rel) != 0ULL;
	}
	const bool direct = (s1 & edge.tes_left) == edge.tes_left && (s2 & edge.tes_right) == edge.tes_right;
	const bool inverted = IsCommutative(edge.join_type) && (s1 & edge.tes_right) == edge.tes_right &&
	                      (s2 & edge.tes_left) == edge.tes_left;
	if (!direct && !inverted) {
		return false;
	}
	for (const auto &rule : edge.conflict_rules) {
		if ((combined & rule.trigger) != 0ULL && (combined & rule.requirement) != rule.requirement) {
			return false;
		}
	}
	return true;
}

vector<uint32_t> DistributedJoinHypergraph::FindConnectingEdges(uint64_t s1, uint64_t s2) const {
	vector<uint32_t> connecting;
	const uint64_t all_mask = AllRelationsMask();
	if (s1 == 0ULL || s2 == 0ULL || (s1 & s2) != 0ULL || ((s1 | s2) & ~all_mask) != 0ULL) {
		return connecting;
	}

	const uint64_t combined = s1 | s2;
	bool has_non_inner = false;
	for (const auto &edge : hyperedges) {
		const uint64_t full_tes = edge.tes_left | edge.tes_right;
		if ((s1 & full_tes) == full_tes || (s2 & full_tes) == full_tes) {
			continue;
		}
		if (CanReorderEdge(edge, s1, s2)) {
			if (edge.join_type != JoinType::INNER) {
				has_non_inner = true;
			}
			connecting.push_back(edge.edge_id);
		} else if (IsOperatorConstrained(edge) && (combined & edge.tes_left) != 0ULL &&
		           (combined & edge.tes_right) != 0ULL) {
			// Merging s1 and s2 would split an operator-constrained hyperedge before its TES is satisfied.
			return {};
		}
	}

	if (has_non_inner && connecting.size() > 1) {
		return {};
	}
	return connecting;
}

bool DistributedJoinHypergraph::IsCommutative(JoinType join_type) {
	return join_type == JoinType::INNER || join_type == JoinType::OUTER;
}

bool DistributedJoinHypergraph::CanBroadcastRight(JoinType join_type) {
	switch (join_type) {
	case JoinType::INNER:
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		return true;
	default:
		return false;
	}
}

bool DistributedJoinHypergraph::CanBroadcastLeft(JoinType join_type) {
	return join_type == JoinType::INNER || join_type == JoinType::RIGHT;
}

void DistributedJoinOrderConfig::Validate() const {
	if (worker_count == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WORKER_COUNT",
		                    "DistributedJoinOrderConfig.worker_count must be >= 1");
	}
	if (broadcast_threshold_bytes == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_BROADCAST_THRESHOLD",
		                    "DistributedJoinOrderConfig.broadcast_threshold_bytes must be >= 1");
	}
	if (max_dp_relations == 0 || max_dp_relations > MAX_HYPERGRAPH_RELATIONS) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_MAX_DP_RELATIONS",
		                    "DistributedJoinOrderConfig.max_dp_relations must be in [1, 64]");
	}
	if (max_csg_cmp_pairs == 0 || max_dp_pairs == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_DP_BUDGET",
		                    "DistributedJoinOrderConfig max_csg_cmp_pairs and max_dp_pairs must be >= 1");
	}
	if (!std::isfinite(network_cost_per_byte) || network_cost_per_byte < 0.0 || !std::isfinite(ser_cost_per_byte) ||
	    ser_cost_per_byte < 0.0 || !std::isfinite(cpu_build_cost_per_row) || cpu_build_cost_per_row < 0.0 ||
	    !std::isfinite(cpu_probe_cost_per_row) || cpu_probe_cost_per_row < 0.0 || !std::isfinite(skew_penalty_weight) ||
	    skew_penalty_weight < 0.0 || !std::isfinite(gather_penalty_factor) || gather_penalty_factor < 1.0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_COST_WEIGHTS",
		                    "DistributedJoinOrderConfig cost weights must be finite and non-negative");
	}
}

unique_ptr<DistributedJoinPlanNode> DistributedJoinPlanNode::Clone() const {
	auto copy = make_uniq<DistributedJoinPlanNode>();
	copy->is_leaf = is_leaf;
	copy->rel_id = rel_id;
	copy->subset_mask = subset_mask;
	copy->join_type = join_type;
	copy->strategy = strategy;
	copy->output_distribution = output_distribution;
	copy->output_hash_key_id = output_hash_key_id;
	copy->estimated_rows = estimated_rows;
	copy->avg_row_bytes = avg_row_bytes;
	copy->network_bytes = network_bytes;
	copy->step_network_bytes = step_network_bytes;
	copy->skew_risk_cost = skew_risk_cost;
	copy->total_cost = total_cost;
	copy->applied_edge_ids = applied_edge_ids;
	if (left) {
		copy->left = left->Clone();
	}
	if (right) {
		copy->right = right->Clone();
	}
	return copy;
}

DPhypPlanResult DistributedHypergraphJoinOptimizer::Solve(const DistributedJoinHypergraph &graph,
                                                          const DistributedJoinOrderConfig &config) {
	config.Validate();
	if (graph.RelationCount() == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_HYPERGRAPH",
		                    "Cannot solve join order for an empty hypergraph");
	}

	if (graph.RelationCount() == 1) {
		const auto &rel = graph.GetRelation(0);
		auto leaf = make_uniq<DistributedJoinPlanNode>();
		leaf->is_leaf = true;
		leaf->rel_id = rel.rel_id;
		leaf->subset_mask = 1ULL;
		leaf->output_distribution = MakeLeafEntry(rel).prop;
		leaf->output_hash_key_id = leaf->output_distribution.hash_key_id;
		leaf->estimated_rows = rel.estimated_rows;
		leaf->avg_row_bytes = rel.avg_row_bytes;

		DPhypPlanResult res;
		res.root = std::move(leaf);
		res.search_mode = "EXACT_DPHYP";
		res.dp_states_stored = 1;
		return res;
	}

	if (graph.RelationCount() > config.max_dp_relations) {
		return SolveGreedy(graph, config, /*budget_exceeded=*/false, 0ULL, 0ULL);
	}

	DistributedDPhypSolver solver(graph, config);
	if (!solver.RunExact()) {
		return SolveGreedy(graph, config, /*budget_exceeded=*/true, solver.PairsEvaluated(), solver.StateTransitions());
	}
	return solver.BuildExactResult();
}

SingleNodeComparisonResult
DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(const DistributedJoinHypergraph &graph,
                                                               const DistributedJoinOrderConfig &config) {
	SingleNodeComparisonResult comparison;
	comparison.distributed_plan = Solve(graph, config);
	comparison.single_node_plan = BuildAndCostSingleNodeOrder(graph, config);
	comparison.distributed_network_bytes = comparison.distributed_plan.total_network_bytes;
	comparison.single_node_network_bytes = comparison.single_node_plan->network_bytes;
	comparison.network_bytes_saved = comparison.single_node_network_bytes - comparison.distributed_network_bytes;
	if (comparison.single_node_network_bytes > 0.0) {
		comparison.network_reduction_ratio = comparison.network_bytes_saved / comparison.single_node_network_bytes;
	}
	return comparison;
}

join_order_replacement_hook_t BuildCoreSeam8JoinOrderHook(CoreSeam8HookOptions options) {
	options.optimizer_config.Validate();
	return [options = std::move(options)](ClientContext &context, Optimizer &,
	                                      const NativeJoinPlanningView &view) -> JoinOrderReplacementResult {
		try {
			if (!view.root || view.truncated_by_depth_limit) {
				return JoinOrderReplacementResult::Decline();
			}

			CoreSeam8HookOptions effective_options = options;
			if (effective_options.worker_count_provider) {
				const uint64_t live_workers = effective_options.worker_count_provider(context);
				effective_options.available_workers = live_workers;
				if (live_workers >= 2) {
					effective_options.optimizer_config.worker_count = live_workers;
				}
			}
			if (effective_options.available_workers < 2) {
				return JoinOrderReplacementResult::Decline();
			}

			ExecutionMode mode = ExecutionMode::AUTO;
			if (effective_options.execution_mode_override.has_value()) {
				mode = *effective_options.execution_mode_override;
			} else {
				Value val;
				if (context.TryGetCurrentSetting("duckskein_execution", val) && !val.IsNull()) {
					mode = ParseExecutionMode(val.ToString());
				}
			}
			if (mode == ExecutionMode::OFF) {
				return JoinOrderReplacementResult::Decline();
			}

			// Fast-decline queries without any qualifying reorderable region before cloning view.root.
			bool has_qualifying_region = false;
			unordered_map<TableIndex, const RelationStats *> stats_by_table;
			for (const auto &region : view.regions) {
				if (region.is_reorderable && region.relations.size() >= effective_options.min_relations_to_reorder) {
					has_qualifying_region = true;
				}
				for (const auto &rel : region.relations) {
					if (rel.table_index.IsValid() && rel.stats.stats_initialized) {
						stats_by_table[rel.table_index] = &rel.stats;
					}
				}
			}
			if (!has_qualifying_region) {
				return JoinOrderReplacementResult::Decline();
			}

			auto plan_copy = view.root->Copy(context);
			// LogicalExplain::Serialize does not round-trip ProfilerPrintFormat or cached plan strings;
			// preserve them explicitly so EXPLAIN (FORMAT duckskein | duckskein_json) retains its format.
			if (view.root->type == LogicalOperatorType::LOGICAL_EXPLAIN &&
			    plan_copy->type == LogicalOperatorType::LOGICAL_EXPLAIN) {
				const auto &src_ex = view.root->Cast<LogicalExplain>();
				auto &dst_ex = plan_copy->Cast<LogicalExplain>();
				dst_ex.explain_type = src_ex.explain_type;
				dst_ex.format = src_ex.format;
				dst_ex.physical_plan = src_ex.physical_plan;
				dst_ex.logical_plan_unopt = src_ex.logical_plan_unopt;
				dst_ex.logical_plan_opt = src_ex.logical_plan_opt;
				dst_ex.sql_output_names = src_ex.sql_output_names;
				dst_ex.allow_unsupported_sql = src_ex.allow_unsupported_sql;
			}
			bool any_reordered = false;
			ReorderedRegionsMap reordered_regions;
			TryReorderRegionSlot(context, plan_copy, nullptr, 0, stats_by_table, effective_options, any_reordered,
			                     reordered_regions);
			if (!any_reordered) {
				return JoinOrderReplacementResult::Decline();
			}

			// Returning Accept() causes DuckDB Core to skip native JoinOrderOptimizer for the entire query;
			// optimize every declined sibling/parent region natively while preserving all DPhyp-reordered regions.
			OptimizeDeclinedSubtreesWithNativeJoinOrder(context, plan_copy, nullptr, 0, reordered_regions,
			                                            NativeFallbackEnv {});

			plan_copy->ResolveOperatorTypes();
			return JoinOrderReplacementResult::Accept(std::move(plan_copy));
		} catch (const std::exception &) {
			return JoinOrderReplacementResult::Decline();
		}
	};
}

} // namespace duckskein
} // namespace duckdb
