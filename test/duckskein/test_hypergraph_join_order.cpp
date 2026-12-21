#include "catch.hpp"

#include "duckskein/optimizer/distributed_optimizer.hpp"
#include "duckskein/optimizer/hypergraph_join_order.hpp"
#include "duckskein_extension.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"

#include <atomic>
#include <cmath>
#include <functional>
#include <limits>
#include <set>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

uint64_t Bit(uint32_t rel_id) {
	return 1ULL << rel_id;
}

RelationNode MakeRel(double rows, double avg_bytes = 32.0, bool replicated = false, double skew_f_max = 0.0,
                     bool skew_uncertain = false, uint32_t source_hash_key_id = INVALID_JOIN_KEY_ID) {
	RelationNode node;
	node.estimated_rows = rows;
	node.avg_row_bytes = avg_bytes;
	node.is_replicated_source = replicated;
	node.skew_f_max = skew_f_max;
	node.skew_uncertain = skew_uncertain;
	node.source_hash_key_id = source_hash_key_id;
	return node;
}

Hyperedge MakeEdge(uint64_t left_mask, uint64_t right_mask, JoinType join_type = JoinType::INNER,
                   uint32_t left_key_id = 1, uint32_t right_key_id = 1, double selectivity = 0.1,
                   bool has_equality = true, uint64_t tes_left = 0, uint64_t tes_right = 0) {
	Hyperedge edge;
	edge.left_mask = left_mask;
	edge.right_mask = right_mask;
	edge.join_type = join_type;
	edge.left_key_id = left_key_id;
	edge.right_key_id = right_key_id;
	edge.selectivity = selectivity;
	edge.has_equality = has_equality;
	edge.tes_left = tes_left;
	edge.tes_right = tes_right;
	return edge;
}

void CollectLeaves(const DistributedJoinPlanNode &node, vector<uint32_t> &leaves) {
	if (node.is_leaf) {
		leaves.push_back(node.rel_id);
		return;
	}
	REQUIRE(node.left != nullptr);
	REQUIRE(node.right != nullptr);
	REQUIRE((node.left->subset_mask & node.right->subset_mask) == 0ULL);
	REQUIRE((node.left->subset_mask | node.right->subset_mask) == node.subset_mask);
	CollectLeaves(*node.left, leaves);
	CollectLeaves(*node.right, leaves);
}

void RequireValidFullPlan(const DistributedJoinPlanNode &root, uint32_t expected_relations) {
	vector<uint32_t> leaves;
	CollectLeaves(root, leaves);
	REQUIRE(leaves.size() == expected_relations);
	std::set<uint32_t> unique_leaves(leaves.begin(), leaves.end());
	REQUIRE(unique_leaves.size() == expected_relations);
	uint64_t expected_mask = 0ULL;
	for (uint32_t i = 0; i < expected_relations; i++) {
		expected_mask |= Bit(i);
	}
	REQUIRE(root.subset_mask == expected_mask);
	REQUIRE(root.output_hash_key_id == root.output_distribution.hash_key_id);
}

bool ContainsSubset(const DistributedJoinPlanNode &node, uint64_t target_mask) {
	if (node.subset_mask == target_mask) {
		return true;
	}
	if (node.is_leaf) {
		return false;
	}
	return ContainsSubset(*node.left, target_mask) || ContainsSubset(*node.right, target_mask);
}

bool HasStrategy(const DistributedJoinPlanNode &node, DistributedJoinStrategy target) {
	if (!node.is_leaf && node.strategy == target) {
		return true;
	}
	if (node.is_leaf) {
		return false;
	}
	return HasStrategy(*node.left, target) || HasStrategy(*node.right, target);
}

unique_ptr<QueryResult> QueryOk(Connection &con, const string &sql) {
	auto res = con.Query(sql);
	REQUIRE(res != nullptr);
	INFO("SQL: " << sql);
	if (res->HasError()) {
		INFO("Error: " << res->GetError());
	}
	REQUIRE_FALSE(res->HasError());
	return res;
}

void SetupMultiWayTestTables(Connection &con) {
	QueryOk(con, "CREATE TABLE fact AS "
	             "SELECT i::BIGINT AS id, (i % 400)::BIGINT AS b_id, (i % 150)::BIGINT AS m_id, "
	             "(i % 30)::BIGINT AS s_id, (i % 8)::BIGINT AS t_id, (i * 7)::BIGINT AS v, "
	             "repeat('x', 48) AS payload "
	             "FROM range(600) r(i)");
	QueryOk(con, "CREATE TABLE big_dim AS "
	             "SELECT i::BIGINT AS id, (i % 30)::BIGINT AS s_id, (i % 8)::BIGINT AS t_id, "
	             "(i * 3)::BIGINT AS w, repeat('b', 32) AS b_label "
	             "FROM range(400) r(i)");
	QueryOk(con, "CREATE TABLE mid_dim AS "
	             "SELECT i::BIGINT AS id, (i % 30)::BIGINT AS s_id, (i * 5)::BIGINT AS m_val "
	             "FROM range(150) r(i)");
	QueryOk(con, "CREATE TABLE small_dim AS "
	             "SELECT i::BIGINT AS id, (i % 8)::BIGINT AS t_id, (i * 11)::BIGINT AS s_val "
	             "FROM range(30) r(i)");
	QueryOk(con, "CREATE TABLE tiny_dim AS "
	             "SELECT i::BIGINT AS id, (i * 13)::BIGINT AS z "
	             "FROM range(8) r(i) WHERE i < 5");
}

} // namespace

TEST_CASE("DistributedJoinHypergraph validation, connectivity, properties, and helpers",
          "[duckskein][optimizer][hypergraph]") {
	// Validates hypergraph invariants, string formatters, bitmask boundaries, and input error handling.
	SECTION("Distribution property helpers and enum string conversions") {
		REQUIRE(string(DistPropertyKindToString(DistPropertyKind::REPLICATED)) == "REPLICATED");
		REQUIRE(string(DistPropertyKindToString(DistPropertyKind::HASH_PARTITIONED)) == "HASH_PARTITIONED");
		REQUIRE(string(DistPropertyKindToString(DistPropertyKind::PARTITIONED)) == "PARTITIONED");

		REQUIRE(string(DistributedJoinStrategyToString(DistributedJoinStrategy::CO_LOCATED)) == "CO_LOCATED");
		REQUIRE(string(DistributedJoinStrategyToString(DistributedJoinStrategy::BROADCAST_RIGHT)) == "BROADCAST_RIGHT");
		REQUIRE(string(DistributedJoinStrategyToString(DistributedJoinStrategy::BROADCAST_LEFT)) == "BROADCAST_LEFT");
		REQUIRE(string(DistributedJoinStrategyToString(DistributedJoinStrategy::HASH_REPARTITION)) ==
		        "HASH_REPARTITION");
		REQUIRE(string(DistributedJoinStrategyToString(DistributedJoinStrategy::COORDINATOR_GATHER)) ==
		        "COORDINATOR_GATHER");

		const auto rep = DistProperty::Replicated();
		const auto part = DistProperty::Partitioned();
		const auto h1 = DistProperty::HashPartitioned(1);
		const auto h2 = DistProperty::HashPartitioned(2);
		REQUIRE(rep == DistProperty::Replicated());
		REQUIRE(rep != part);
		REQUIRE(h1 != h2);
		REQUIRE(h1 == DistProperty::HashPartitioned(1));
		REQUIRE_THROWS_AS(DistProperty::HashPartitioned(INVALID_JOIN_KEY_ID), InvalidInputException);
	}

	SECTION("RelationNode and Hyperedge validation errors and 64-relation boundary") {
		DistributedJoinHypergraph g;
		REQUIRE(g.RelationCount() == 0);
		REQUIRE(g.AllRelationsMask() == 0ULL);
		REQUIRE(g.Relations().empty());
		REQUIRE(g.Hyperedges().empty());
		REQUIRE_THROWS_AS(g.GetRelation(0), InvalidInputException);
		REQUIRE_THROWS_AS(g.GetHyperedge(0), InvalidInputException);

		// Invalid relation fields.
		REQUIRE_THROWS_AS(g.AddRelation(MakeRel(-1.0)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddRelation(MakeRel(std::numeric_limits<double>::quiet_NaN())), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddRelation(MakeRel(10.0, 0.0)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddRelation(MakeRel(10.0, -4.0)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddRelation(MakeRel(10.0, 32.0, false, -0.1)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddRelation(MakeRel(10.0, 32.0, false, 1.1)), InvalidInputException);

		const uint32_t r0 = g.AddRelation(MakeRel(100.0, 16.0));
		const uint32_t r1 = g.AddRelation(MakeRel(200.0, 24.0));
		REQUIRE(r0 == 0);
		REQUIRE(r1 == 1);
		REQUIRE(g.GetRelation(0).EstimatedBytes() == Approx(1600.0));

		// Invalid hyperedge fields.
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INVALID)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(0ULL, Bit(1))), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), 0ULL)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), Bit(0))), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), Bit(2))), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 0.0)), InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 1.5)), InvalidInputException);
		// Invalid TES (overlapping or not containing SES).
		REQUIRE_THROWS_AS(
		    g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 0.1, true, Bit(0) | Bit(1), Bit(1))),
		    InvalidInputException);
		REQUIRE_THROWS_AS(g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 0.1, true, Bit(1), Bit(0))),
		                  InvalidInputException);

		// 64-relation upper bound succeeds; 65th throws.
		DistributedJoinHypergraph full_g;
		for (uint32_t i = 0; i < MAX_HYPERGRAPH_RELATIONS; i++) {
			REQUIRE(full_g.AddRelation(MakeRel(10.0)) == i);
		}
		REQUIRE(full_g.AllRelationsMask() == ~0ULL);
		REQUIRE_THROWS_AS(full_g.AddRelation(MakeRel(10.0)), InvalidInputException);
	}

	SECTION("IsConnectedSubset on simple graphs and hyperedges") {
		DistributedJoinHypergraph g;
		for (uint32_t i = 0; i < 4; i++) {
			g.AddRelation(MakeRel(100.0));
		}
		g.AddHyperedge(MakeEdge(Bit(0), Bit(1)));
		// Hyperedge requiring {0, 1} together to connect to {2}.
		g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2)));

		REQUIRE_FALSE(g.IsConnectedSubset(0ULL));
		REQUIRE_FALSE(g.IsConnectedSubset(Bit(5)));
		REQUIRE(g.IsConnectedSubset(Bit(0)));
		REQUIRE(g.IsConnectedSubset(Bit(0) | Bit(1)));
		REQUIRE_FALSE(g.IsConnectedSubset(Bit(0) | Bit(2)));
		REQUIRE_FALSE(g.IsConnectedSubset(Bit(1) | Bit(2)));
		REQUIRE(g.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2)));
		REQUIRE_FALSE(g.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2) | Bit(3)));

		// Hyperedge without internal edge between its left endpoints cannot connect them.
		DistributedJoinHypergraph g_unconn;
		for (uint32_t i = 0; i < 3; i++) {
			g_unconn.AddRelation(MakeRel(100.0));
		}
		g_unconn.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2)));
		REQUIRE_FALSE(g_unconn.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2)));
	}

	SECTION("Config validation, empty/singleton solve, and DistributedJoinPlanNode::Clone") {
		DistributedJoinOrderConfig bad;
		bad.worker_count = 0;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);

		bad = DistributedJoinOrderConfig {};
		bad.max_dp_relations = 0;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);
		bad.max_dp_relations = 65;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);

		bad = DistributedJoinOrderConfig {};
		bad.max_csg_cmp_pairs = 0;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);

		bad = DistributedJoinOrderConfig {};
		bad.max_dp_pairs = 0;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);

		bad = DistributedJoinOrderConfig {};
		bad.network_cost_per_byte = -1.0;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);

		bad = DistributedJoinOrderConfig {};
		bad.gather_penalty_factor = 0.5;
		REQUIRE_THROWS_AS(bad.Validate(), InvalidInputException);

		DistributedJoinHypergraph empty_g;
		REQUIRE_THROWS_AS(DistributedHypergraphJoinOptimizer::Solve(empty_g), InvalidInputException);

		// Singleton graphs with REPLICATED, HASH_PARTITIONED, and PARTITIONED base properties.
		for (const auto &rel :
		     {MakeRel(500.0, 16.0, true), MakeRel(500.0, 16.0, false, 0.0, false, 7), MakeRel(500.0, 16.0, false)}) {
			DistributedJoinHypergraph single_g;
			single_g.AddRelation(rel);
			auto res = DistributedHypergraphJoinOptimizer::Solve(single_g);
			REQUIRE(res.search_mode == "EXACT_DPHYP");
			REQUIRE_FALSE(res.used_greedy_fallback);
			REQUIRE(res.root != nullptr);
			REQUIRE(res.root->is_leaf);
			REQUIRE(res.root->total_cost == 0.0);
			REQUIRE(res.root->network_bytes == 0.0);
			auto cloned = res.root->Clone();
			REQUIRE(cloned->is_leaf);
			REQUIRE(cloned->rel_id == res.root->rel_id);
			REQUIRE(cloned->output_distribution == res.root->output_distribution);
		}
	}
}

TEST_CASE("CD-C SES-to-TES conflict rules enforce exact SQL outer, semi, anti, mark, and single join legality",
          "[duckskein][optimizer][hypergraph]") {
	// Validates Moerkotte & Neumann 2013 CD-C conflict detection and broadcast/commutativity legality.
	SECTION("JoinType commutativity and broadcast legality matrix") {
		REQUIRE(DistributedJoinHypergraph::IsCommutative(JoinType::INNER));
		REQUIRE(DistributedJoinHypergraph::IsCommutative(JoinType::OUTER));
		REQUIRE_FALSE(DistributedJoinHypergraph::IsCommutative(JoinType::LEFT));
		REQUIRE_FALSE(DistributedJoinHypergraph::IsCommutative(JoinType::RIGHT));
		REQUIRE_FALSE(DistributedJoinHypergraph::IsCommutative(JoinType::SEMI));
		REQUIRE_FALSE(DistributedJoinHypergraph::IsCommutative(JoinType::ANTI));
		REQUIRE_FALSE(DistributedJoinHypergraph::IsCommutative(JoinType::MARK));
		REQUIRE_FALSE(DistributedJoinHypergraph::IsCommutative(JoinType::SINGLE));

		REQUIRE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::INNER));
		REQUIRE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::LEFT));
		REQUIRE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::SEMI));
		REQUIRE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::ANTI));
		REQUIRE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::MARK));
		REQUIRE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::SINGLE));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::RIGHT));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastRight(JoinType::OUTER));

		REQUIRE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::INNER));
		REQUIRE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::RIGHT));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::LEFT));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::OUTER));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::SEMI));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::ANTI));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::MARK));
		REQUIRE_FALSE(DistributedJoinHypergraph::CanBroadcastLeft(JoinType::SINGLE));
	}

	SECTION("Operator tree validation errors in AddEdgesFromOperatorTree") {
		DistributedJoinHypergraph g;
		g.AddRelation(MakeRel(100.0));
		g.AddRelation(MakeRel(100.0));

		// Out-of-range leaf rel_id.
		auto bad_leaf = JoinOperatorTreeNode::MakeLeaf(5);
		REQUIRE_THROWS_AS(g.AddEdgesFromOperatorTree(*bad_leaf), InvalidInputException);

		// Null child.
		auto null_child = make_uniq<JoinOperatorTreeNode>();
		null_child->is_leaf = false;
		null_child->left = JoinOperatorTreeNode::MakeLeaf(0);
		REQUIRE_THROWS_AS(g.AddEdgesFromOperatorTree(*null_child), InvalidInputException);

		// Unsupported JoinType.
		auto bad_jt = JoinOperatorTreeNode::MakeJoin(JoinType::INVALID, JoinOperatorTreeNode::MakeLeaf(0),
		                                             JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 0.1);
		REQUIRE_THROWS_AS(g.AddEdgesFromOperatorTree(*bad_jt), InvalidInputException);

		// Overlapping subtrees.
		auto overlap = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(0),
		                                              JoinOperatorTreeNode::MakeLeaf(0), Bit(0), Bit(0), 1, 1, 0.1);
		REQUIRE_THROWS_AS(g.AddEdgesFromOperatorTree(*overlap), InvalidInputException);

		// SES outside child subtree.
		auto bad_ses = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(0),
		                                              JoinOperatorTreeNode::MakeLeaf(1), Bit(1), Bit(0), 1, 1, 0.1);
		REQUIRE_THROWS_AS(g.AddEdgesFromOperatorTree(*bad_ses), InvalidInputException);
	}

	SECTION("Illegal reorder rejected: (A LEFT B) INNER C on B.y = C.y") {
		// Even when B and C are tiny and A is huge, B INNER C MUST NOT execute before A LEFT B.
		DistributedJoinHypergraph g;
		g.AddRelation(MakeRel(10000000.0, 64.0)); // 0: A (huge)
		g.AddRelation(MakeRel(1000.0, 32.0));     // 1: B (tiny)
		g.AddRelation(MakeRel(100.0, 32.0));      // 2: C (tiny)

		auto left_ab = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, JoinOperatorTreeNode::MakeLeaf(0),
		                                              JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 0.001,
		                                              true, true, true);
		auto top_inner =
		    JoinOperatorTreeNode::MakeJoin(JoinType::INNER, std::move(left_ab), JoinOperatorTreeNode::MakeLeaf(2),
		                                   Bit(1), Bit(2), 2, 2, 0.01, true, false, false);
		auto edge_ids = g.AddEdgesFromOperatorTree(*top_inner);
		REQUIRE(edge_ids.size() == 2);

		// CD-C expanded top_inner's TES from {B, C} to {A, B} -> {C}.
		const auto &inner_edge = g.GetHyperedge(edge_ids[1]);
		REQUIRE(inner_edge.tes_left == (Bit(0) | Bit(1)));
		REQUIRE(inner_edge.tes_right == Bit(2));
		REQUIRE_FALSE(g.CanReorderEdge(inner_edge, Bit(1), Bit(2)));
		REQUIRE(g.FindConnectingEdges(Bit(1), Bit(2)).empty());
		REQUIRE(g.FindConnectingEdges(Bit(1), Bit(0)).empty()); // LEFT is non-commutative.
		REQUIRE(g.FindConnectingEdges(0ULL, Bit(0)).empty());
		REQUIRE_FALSE(g.CanReorderEdge(inner_edge, Bit(0), Bit(0)));

		auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
		REQUIRE(plan.search_mode == "EXACT_DPHYP");
		RequireValidFullPlan(*plan.root, 3);
		REQUIRE_FALSE(ContainsSubset(*plan.root, Bit(1) | Bit(2)));
		REQUIRE(ContainsSubset(*plan.root, Bit(0) | Bit(1)));
	}

	SECTION("Legal L-Asscom reorder explored: (A LEFT B) INNER C on A.z = C.z reorders to (A INNER C) LEFT B") {
		DistributedJoinHypergraph g;
		g.AddRelation(MakeRel(5000000.0, 64.0)); // 0: A (large fact)
		g.AddRelation(MakeRel(4000000.0, 64.0)); // 1: B (large outer dim)
		g.AddRelation(MakeRel(500.0, 16.0));     // 2: C (tiny selective filter dim)

		auto left_ab = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, JoinOperatorTreeNode::MakeLeaf(0),
		                                              JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-6);
		auto top_inner = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, std::move(left_ab),
		                                                JoinOperatorTreeNode::MakeLeaf(2), Bit(0), Bit(2), 2, 2, 1e-5);
		auto edge_ids = g.AddEdgesFromOperatorTree(*top_inner);

		// L-Asscom(LEFT, INNER) is true: TES of INNER stays {A} -> {C}.
		REQUIRE(g.GetHyperedge(edge_ids[1]).tes_left == Bit(0));
		REQUIRE(g.GetHyperedge(edge_ids[1]).tes_right == Bit(2));

		auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
		REQUIRE(plan.search_mode == "EXACT_DPHYP");
		RequireValidFullPlan(*plan.root, 3);
		// Pushing selective tiny C below LEFT B massively slashes intermediate rows and network bytes.
		REQUIRE(ContainsSubset(*plan.root, Bit(0) | Bit(2)));
		REQUIRE(plan.root->join_type == JoinType::LEFT);
	}

	SECTION("Bushy reorder across LEFT JOIN: (A INNER B) LEFT (C INNER D) explores A INNER (B LEFT (C INNER D))") {
		DistributedJoinHypergraph g;
		g.AddRelation(MakeRel(10000000.0, 64.0)); // 0: A (huge)
		g.AddRelation(MakeRel(1000.0, 32.0));     // 1: B (small)
		g.AddRelation(MakeRel(500.0, 32.0));      // 2: C (small)
		g.AddRelation(MakeRel(500.0, 32.0));      // 3: D (small)

		auto inner_ab = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(0),
		                                               JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3);
		auto inner_cd = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(2),
		                                               JoinOperatorTreeNode::MakeLeaf(3), Bit(2), Bit(3), 2, 2, 2e-3);
		auto top_left = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, std::move(inner_ab), std::move(inner_cd), Bit(1),
		                                               Bit(2), 3, 3, 1e-3);
		auto edge_ids = g.AddEdgesFromOperatorTree(*top_left);
		const auto &left_edge = g.GetHyperedge(edge_ids[2]);

		// RHS of LEFT cannot be split (tes_right must include both C and D), while A can move above LEFT!
		REQUIRE(left_edge.tes_left == Bit(1));
		REQUIRE(left_edge.tes_right == (Bit(2) | Bit(3)));
		REQUIRE(g.FindConnectingEdges(Bit(1), Bit(2)).empty());
		REQUIRE_FALSE(g.FindConnectingEdges(Bit(1), Bit(2) | Bit(3)).empty());

		auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
		REQUIRE(plan.search_mode == "EXACT_DPHYP");
		RequireValidFullPlan(*plan.root, 4);
		REQUIRE(ContainsSubset(*plan.root, Bit(2) | Bit(3)));
		// Bushy plan joins B LEFT (C INNER D) (tiny!) and broadcasts it to huge A instead of shuffling A!
		REQUIRE(ContainsSubset(*plan.root, Bit(1) | Bit(2) | Bit(3)));
	}

	SECTION("Associativity of (A LEFT B) LEFT C depends on null-rejection of predicate") {
		// Null-rejecting: A LEFT (B LEFT C) is legal.
		DistributedJoinHypergraph g_nr;
		g_nr.AddRelation(MakeRel(5000000.0, 64.0)); // 0: A
		g_nr.AddRelation(MakeRel(500.0, 32.0));     // 1: B
		g_nr.AddRelation(MakeRel(500.0, 32.0));     // 2: C
		auto ab_nr = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, JoinOperatorTreeNode::MakeLeaf(0),
		                                            JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3, true,
		                                            true, true);
		auto top_nr =
		    JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, std::move(ab_nr), JoinOperatorTreeNode::MakeLeaf(2), Bit(1),
		                                   Bit(2), 2, 2, 1e-3, true, true, true);
		auto ids_nr = g_nr.AddEdgesFromOperatorTree(*top_nr);
		REQUIRE(g_nr.GetHyperedge(ids_nr[1]).tes_left == Bit(1));
		auto plan_nr = DistributedHypergraphJoinOptimizer::Solve(g_nr);
		REQUIRE(ContainsSubset(*plan_nr.root, Bit(1) | Bit(2)));

		// Non-null-rejecting (IS NOT DISTINCT FROM): A LEFT (B LEFT C) is ILLEGAL.
		DistributedJoinHypergraph g_nnr;
		g_nnr.AddRelation(MakeRel(5000000.0, 64.0));
		g_nnr.AddRelation(MakeRel(500.0, 32.0));
		g_nnr.AddRelation(MakeRel(500.0, 32.0));
		auto ab_nnr = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, JoinOperatorTreeNode::MakeLeaf(0),
		                                             JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3,
		                                             true, true, true);
		auto top_nnr =
		    JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, std::move(ab_nnr), JoinOperatorTreeNode::MakeLeaf(2), Bit(1),
		                                   Bit(2), 2, 2, 1e-3, true, false, false);
		auto ids_nnr = g_nnr.AddEdgesFromOperatorTree(*top_nnr);
		REQUIRE(g_nnr.GetHyperedge(ids_nnr[1]).tes_left == (Bit(0) | Bit(1)));
		auto plan_nnr = DistributedHypergraphJoinOptimizer::Solve(g_nnr);
		REQUIRE_FALSE(ContainsSubset(*plan_nnr.root, Bit(1) | Bit(2)));
		REQUIRE(ContainsSubset(*plan_nnr.root, Bit(0) | Bit(1)));
	}

	SECTION("RIGHT, FULL OUTER, SEMI, ANTI, MARK, and SINGLE join CD-C rules and execution strategies") {
		// 1. RIGHT JOIN: (A RIGHT B) INNER C on B = C allows A RIGHT (B INNER C), while on A = C forbids A INNER C.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(500.0, 32.0));
			g.AddRelation(MakeRel(5000000.0, 64.0));
			g.AddRelation(MakeRel(200.0, 16.0));
			auto rab = JoinOperatorTreeNode::MakeJoin(JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(0),
			                                          JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-4);
			auto top = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, std::move(rab),
			                                          JoinOperatorTreeNode::MakeLeaf(2), Bit(1), Bit(2), 2, 2, 1e-5);
			g.AddEdgesFromOperatorTree(*top);
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
			RequireValidFullPlan(*plan.root, 3);
			REQUIRE(ContainsSubset(*plan.root, Bit(1) | Bit(2)));
			// Small A on left of RIGHT JOIN uses BROADCAST_LEFT.
			REQUIRE(plan.root->join_type == JoinType::RIGHT);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::BROADCAST_LEFT);
		}
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(500.0));
			g.AddRelation(MakeRel(500000.0));
			g.AddRelation(MakeRel(100.0));
			auto rab = JoinOperatorTreeNode::MakeJoin(JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(0),
			                                          JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3);
			auto top = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, std::move(rab),
			                                          JoinOperatorTreeNode::MakeLeaf(2), Bit(0), Bit(2), 2, 2, 1e-3);
			auto ids = g.AddEdgesFromOperatorTree(*top);
			REQUIRE(g.GetHyperedge(ids[1]).tes_left == (Bit(0) | Bit(1)));
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
			REQUIRE_FALSE(ContainsSubset(*plan.root, Bit(0) | Bit(2)));
		}

		// 2. FULL OUTER JOIN: (A OUTER B) INNER C on A = C is forbidden; (A OUTER B) LEFT C and (A OUTER B) OUTER C
		// and RIGHT + OUTER exercise all L-Asscom / R-Asscom / Associativity paths.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(1000.0));
			g.AddRelation(MakeRel(1000.0));
			g.AddRelation(MakeRel(100.0));
			auto oab = JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, JoinOperatorTreeNode::MakeLeaf(0),
			                                          JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3);
			auto top = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, std::move(oab),
			                                          JoinOperatorTreeNode::MakeLeaf(2), Bit(0), Bit(2), 2, 2, 1e-3);
			auto ids = g.AddEdgesFromOperatorTree(*top);
			REQUIRE(g.GetHyperedge(ids[1]).tes_left == (Bit(0) | Bit(1)));
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
			REQUIRE(ContainsSubset(*plan.root, Bit(0) | Bit(1)));
		}
		{
			// Non-equality FULL OUTER must fall back to COORDINATOR_GATHER (broadcast is illegal for FULL OUTER).
			DistributedJoinHypergraph g_neq;
			g_neq.AddRelation(MakeRel(1000.0, 32.0));
			g_neq.AddRelation(MakeRel(100.0, 32.0));
			g_neq.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::OUTER, 0, 0, 0.1, false));
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g_neq);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::COORDINATOR_GATHER);
			REQUIRE(plan.root->step_network_bytes == Approx(1000.0 * 32.0 + 100.0 * 32.0));
		}
		{
			// Exercise (OUTER, LEFT), (LEFT, OUTER), (OUTER, OUTER), (RIGHT, RIGHT), (RIGHT, OUTER), (OUTER, RIGHT).
			DistributedJoinHypergraph g_mix;
			for (uint32_t i = 0; i < 4; i++) {
				g_mix.AddRelation(MakeRel(500.0));
			}
			auto r01 = JoinOperatorTreeNode::MakeJoin(JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(0),
			                                          JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3);
			auto o23 = JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, JoinOperatorTreeNode::MakeLeaf(2),
			                                          JoinOperatorTreeNode::MakeLeaf(3), Bit(2), Bit(3), 2, 2, 1e-3);
			auto top = JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, std::move(r01), std::move(o23), Bit(1), Bit(2),
			                                          3, 3, 1e-3);
			g_mix.AddEdgesFromOperatorTree(*top);
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g_mix);
			RequireValidFullPlan(*plan.root, 4);

			DistributedJoinHypergraph g_lo;
			for (uint32_t i = 0; i < 3; i++) {
				g_lo.AddRelation(MakeRel(500.0));
			}
			auto l01 = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, JoinOperatorTreeNode::MakeLeaf(0),
			                                          JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3);
			auto o_top = JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, std::move(l01),
			                                            JoinOperatorTreeNode::MakeLeaf(2), Bit(0), Bit(2), 2, 2, 1e-3);
			g_lo.AddEdgesFromOperatorTree(*o_top);
			RequireValidFullPlan(*DistributedHypergraphJoinOptimizer::Solve(g_lo).root, 3);

			DistributedJoinHypergraph g_ol;
			for (uint32_t i = 0; i < 3; i++) {
				g_ol.AddRelation(MakeRel(500.0));
			}
			auto o01 = JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, JoinOperatorTreeNode::MakeLeaf(0),
			                                          JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-3);
			auto l_top = JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, std::move(o01),
			                                            JoinOperatorTreeNode::MakeLeaf(2), Bit(1), Bit(2), 2, 2, 1e-3);
			g_ol.AddEdgesFromOperatorTree(*l_top);
			RequireValidFullPlan(*DistributedHypergraphJoinOptimizer::Solve(g_ol).root, 3);

			DistributedJoinHypergraph g_rr;
			for (uint32_t i = 0; i < 3; i++) {
				g_rr.AddRelation(MakeRel(500.0));
			}
			auto r_sub = JoinOperatorTreeNode::MakeJoin(JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(1),
			                                            JoinOperatorTreeNode::MakeLeaf(2), Bit(1), Bit(2), 2, 2, 1e-3);
			auto r_top = JoinOperatorTreeNode::MakeJoin(JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(0),
			                                            std::move(r_sub), Bit(0), Bit(2), 1, 1, 1e-3);
			g_rr.AddEdgesFromOperatorTree(*r_top);
			RequireValidFullPlan(*DistributedHypergraphJoinOptimizer::Solve(g_rr).root, 3);

			DistributedJoinHypergraph g_or;
			for (uint32_t i = 0; i < 3; i++) {
				g_or.AddRelation(MakeRel(500.0));
			}
			auto r_sub2 = JoinOperatorTreeNode::MakeJoin(JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(1),
			                                             JoinOperatorTreeNode::MakeLeaf(2), Bit(1), Bit(2), 2, 2, 1e-3);
			auto o_top2 = JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, JoinOperatorTreeNode::MakeLeaf(0),
			                                             std::move(r_sub2), Bit(0), Bit(2), 1, 1, 1e-3);
			g_or.AddEdgesFromOperatorTree(*o_top2);
			RequireValidFullPlan(*DistributedHypergraphJoinOptimizer::Solve(g_or).root, 3);
		}

		// 3. SEMI / ANTI / MARK / SINGLE joins.
		{
			// (A INNER B) ANTI C on B = C legally reorders to A INNER (B ANTI C)!
			DistributedJoinHypergraph g_anti;
			g_anti.AddRelation(MakeRel(5000000.0, 64.0)); // 0: A (huge)
			g_anti.AddRelation(MakeRel(10000.0, 32.0));   // 1: B
			g_anti.AddRelation(MakeRel(9000.0, 16.0));    // 2: C (filters out 90% of B)
			auto ab = JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(0),
			                                         JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 1e-4);
			auto anti_c = JoinOperatorTreeNode::MakeJoin(JoinType::ANTI, std::move(ab),
			                                             JoinOperatorTreeNode::MakeLeaf(2), Bit(1), Bit(2), 2, 2, 1e-4);
			g_anti.AddEdgesFromOperatorTree(*anti_c);
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g_anti);
			RequireValidFullPlan(*plan.root, 3);
			REQUIRE(ContainsSubset(*plan.root, Bit(1) | Bit(2)));
		}
		{
			// (A SEMI B) SEMI C on B = C, plus MARK and SINGLE row/byte estimation.
			DistributedJoinHypergraph g_semi;
			g_semi.AddRelation(MakeRel(10000.0, 32.0));
			g_semi.AddRelation(MakeRel(2000.0, 24.0));
			g_semi.AddRelation(MakeRel(500.0, 16.0));
			auto s1 = JoinOperatorTreeNode::MakeJoin(JoinType::SEMI, JoinOperatorTreeNode::MakeLeaf(0),
			                                         JoinOperatorTreeNode::MakeLeaf(1), Bit(0), Bit(1), 1, 1, 5e-4);
			auto s2 = JoinOperatorTreeNode::MakeJoin(JoinType::SEMI, std::move(s1), JoinOperatorTreeNode::MakeLeaf(2),
			                                         Bit(1), Bit(2), 2, 2, 2e-3);
			g_semi.AddEdgesFromOperatorTree(*s2);
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g_semi);
			RequireValidFullPlan(*plan.root, 3);
			REQUIRE(plan.root->avg_row_bytes == Approx(32.0));

			DistributedJoinHypergraph g_mark;
			g_mark.AddRelation(MakeRel(10000.0, 32.0));
			g_mark.AddRelation(MakeRel(100.0, 16.0));
			g_mark.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::MARK, 1, 1, 0.01));
			auto mark_plan = DistributedHypergraphJoinOptimizer::Solve(g_mark);
			REQUIRE(mark_plan.root->estimated_rows == Approx(10000.0));
			REQUIRE(mark_plan.root->avg_row_bytes == Approx(33.0));

			DistributedJoinHypergraph g_single;
			g_single.AddRelation(MakeRel(10000.0, 32.0));
			g_single.AddRelation(MakeRel(100.0, 16.0));
			g_single.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::SINGLE, 1, 1, 0.01));
			auto single_plan = DistributedHypergraphJoinOptimizer::Solve(g_single);
			REQUIRE(single_plan.root->estimated_rows == Approx(10000.0));
			REQUIRE(single_plan.root->avg_row_bytes == Approx(48.0));
		}

		// 4. Explicit unabsorbed conflict rule and illegal mixed non-INNER edge split rejection.
		{
			DistributedJoinHypergraph g_cr;
			for (uint32_t i = 0; i < 4; i++) {
				g_cr.AddRelation(MakeRel(100.0));
			}
			Hyperedge e = MakeEdge(Bit(0), Bit(1), JoinType::INNER);
			e.conflict_rules.push_back({Bit(2), Bit(3)});
			g_cr.AddHyperedge(e);
			REQUIRE(g_cr.CanReorderEdge(g_cr.GetHyperedge(0), Bit(0), Bit(1)));
			REQUIRE_FALSE(g_cr.CanReorderEdge(g_cr.GetHyperedge(0), Bit(0) | Bit(2), Bit(1)));
			REQUIRE(g_cr.CanReorderEdge(g_cr.GetHyperedge(0), Bit(0) | Bit(2) | Bit(3), Bit(1)));

			// Two non-INNER edges connecting the exact same split must be rejected by FindConnectingEdges.
			DistributedJoinHypergraph g_dup;
			g_dup.AddRelation(MakeRel(100.0));
			g_dup.AddRelation(MakeRel(100.0));
			g_dup.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::LEFT, 1, 1, 0.1));
			g_dup.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 2, 2, 0.1));
			REQUIRE(g_dup.FindConnectingEdges(Bit(0), Bit(1)).empty());
		}
	}
}

TEST_CASE("Exact Moerkotte-Neumann DPhyp csg-cmp enumeration across chain, star, snowflake, and cyclic graphs",
          "[duckskein][optimizer][hypergraph]") {
	// Proves genuine DPhyp csg-cmp enumeration counts match exact closed-form combinatorics (not O(3^n) brute force).
	SECTION("Exact csg-cmp counts on K3, K4, chains, and stars") {
		// K3 clique: (3^3 - 2^4 + 1) / 2 = 6 pairs.
		{
			DistributedJoinHypergraph k3;
			for (uint32_t i = 0; i < 3; i++) {
				k3.AddRelation(MakeRel(1000.0 * (i + 1)));
			}
			k3.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 0.01));
			k3.AddHyperedge(MakeEdge(Bit(1), Bit(2), JoinType::INNER, 2, 2, 0.01));
			k3.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 3, 3, 0.01));
			auto res = DistributedHypergraphJoinOptimizer::Solve(k3);
			REQUIRE(res.search_mode == "EXACT_DPHYP");
			REQUIRE(res.csg_cmp_pairs_evaluated == 6ULL);
			RequireValidFullPlan(*res.root, 3);
		}

		// K4 clique: (3^4 - 2^5 + 1) / 2 = 25 pairs.
		{
			DistributedJoinHypergraph k4;
			for (uint32_t i = 0; i < 4; i++) {
				k4.AddRelation(MakeRel(1000.0 * (i + 1)));
			}
			for (uint32_t i = 0; i < 4; i++) {
				for (uint32_t j = i + 1; j < 4; j++) {
					k4.AddHyperedge(MakeEdge(Bit(i), Bit(j), JoinType::INNER, i + 1, i + 1, 0.05));
				}
			}
			auto res = DistributedHypergraphJoinOptimizer::Solve(k4);
			REQUIRE(res.search_mode == "EXACT_DPHYP");
			REQUIRE(res.csg_cmp_pairs_evaluated == 25ULL);
			RequireValidFullPlan(*res.root, 4);
		}

		// 5-node chain: n*(n-1)*(n+1)/6 = 5*4*6/6 = 20 pairs.
		{
			DistributedJoinHypergraph chain5;
			for (uint32_t i = 0; i < 5; i++) {
				chain5.AddRelation(MakeRel(1000.0 * (i + 1)));
			}
			for (uint32_t i = 0; i < 4; i++) {
				chain5.AddHyperedge(MakeEdge(Bit(i), Bit(i + 1), JoinType::INNER, i + 1, i + 1, 0.05));
			}
			auto res = DistributedHypergraphJoinOptimizer::Solve(chain5);
			REQUIRE(res.search_mode == "EXACT_DPHYP");
			REQUIRE(res.csg_cmp_pairs_evaluated == 20ULL);
			RequireValidFullPlan(*res.root, 5);
		}

		// 5-node star (TPC-H Q5/Q8/Q9 hub + 4 dims): k * 2^(k-1) = 4 * 8 = 32 pairs.
		{
			DistributedJoinHypergraph star5;
			star5.AddRelation(MakeRel(10000000.0, 64.0)); // hub fact
			star5.AddRelation(MakeRel(2000000.0, 48.0));  // orders
			star5.AddRelation(MakeRel(50000.0, 32.0));    // supplier
			star5.AddRelation(MakeRel(500.0, 24.0));      // nation
			star5.AddRelation(MakeRel(10.0, 16.0));       // region
			for (uint32_t d = 1; d <= 4; d++) {
				star5.AddHyperedge(MakeEdge(Bit(0), Bit(d), JoinType::INNER, d, d, 0.001));
			}
			auto res = DistributedHypergraphJoinOptimizer::Solve(star5);
			REQUIRE(res.search_mode == "EXACT_DPHYP");
			REQUIRE(res.csg_cmp_pairs_evaluated == 32ULL);
			RequireValidFullPlan(*res.root, 5);
		}
	}

	SECTION("Snowflake graph and 24-relation sparse chain stay globally optimal under exact DPhyp") {
		// 6-node snowflake: fact -> dim1 -> sub1, fact -> dim2 -> sub2, fact -> dim3.
		DistributedJoinHypergraph snow;
		snow.AddRelation(MakeRel(5000000.0, 64.0)); // 0: fact
		snow.AddRelation(MakeRel(500000.0, 32.0));  // 1: dim1
		snow.AddRelation(MakeRel(500.0, 16.0));     // 2: sub1
		snow.AddRelation(MakeRel(400000.0, 32.0));  // 3: dim2
		snow.AddRelation(MakeRel(200.0, 16.0));     // 4: sub2
		snow.AddRelation(MakeRel(1000.0, 16.0));    // 5: dim3
		snow.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 1e-6));
		snow.AddHyperedge(MakeEdge(Bit(1), Bit(2), JoinType::INNER, 2, 2, 1e-4));
		snow.AddHyperedge(MakeEdge(Bit(0), Bit(3), JoinType::INNER, 3, 3, 1e-6));
		snow.AddHyperedge(MakeEdge(Bit(3), Bit(4), JoinType::INNER, 4, 4, 1e-4));
		snow.AddHyperedge(MakeEdge(Bit(0), Bit(5), JoinType::INNER, 5, 5, 1e-5));

		auto snow_res = DistributedHypergraphJoinOptimizer::Solve(snow);
		REQUIRE(snow_res.search_mode == "EXACT_DPHYP");
		REQUIRE_FALSE(snow_res.used_greedy_fallback);
		RequireValidFullPlan(*snow_res.root, 6);

		// 24-node sparse chain with max_dp_relations = 60 stays within 10,000 csg-cmp-pair budget!
		DistributedJoinHypergraph chain24;
		for (uint32_t i = 0; i < 24; i++) {
			chain24.AddRelation(MakeRel(10000.0 + i * 500.0, 32.0));
		}
		for (uint32_t i = 0; i < 23; i++) {
			chain24.AddHyperedge(MakeEdge(Bit(i), Bit(i + 1), JoinType::INNER, i + 1, i + 1, 1e-4));
		}
		DistributedJoinOrderConfig sparse_cfg;
		sparse_cfg.max_dp_relations = 60;
		sparse_cfg.max_csg_cmp_pairs = 10000;
		sparse_cfg.max_dp_pairs = 200000;
		auto chain_res = DistributedHypergraphJoinOptimizer::Solve(chain24, sparse_cfg);
		REQUIRE(chain_res.search_mode == "EXACT_DPHYP");
		REQUIRE_FALSE(chain_res.used_greedy_fallback);
		REQUIRE_FALSE(chain_res.budget_exceeded);
		// Exact closed-form count for 24-chain: 24 * 23 * 25 / 6 = 2300.
		REQUIRE(chain_res.csg_cmp_pairs_evaluated == 2300ULL);
		RequireValidFullPlan(*chain_res.root, 24);
	}

	SECTION("Disconnected components are combined cleanly via cross-product in exact DP, greedy, and baseline") {
		DistributedJoinHypergraph disc;
		disc.AddRelation(MakeRel(100000.0, 32.0)); // 0
		disc.AddRelation(MakeRel(500.0, 32.0));    // 1
		disc.AddRelation(MakeRel(200.0, 16.0));    // 2 (disconnected)
		disc.AddRelation(MakeRel(50.0, 16.0));     // 3 (connected to 2)
		disc.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 1e-3));
		disc.AddHyperedge(MakeEdge(Bit(2), Bit(3), JoinType::INNER, 2, 2, 1e-2));

		auto exact = DistributedHypergraphJoinOptimizer::Solve(disc);
		REQUIRE(exact.search_mode == "EXACT_DPHYP");
		RequireValidFullPlan(*exact.root, 4);

		DistributedJoinOrderConfig greedy_cfg;
		greedy_cfg.max_dp_relations = 2;
		auto greedy = DistributedHypergraphJoinOptimizer::Solve(disc, greedy_cfg);
		REQUIRE(greedy.search_mode == "GREEDY_FALLBACK");
		RequireValidFullPlan(*greedy.root, 4);

		auto cmp = DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(disc);
		RequireValidFullPlan(*cmp.single_node_plan, 4);
	}
}

TEST_CASE("Distributed DPhyp eliminates shuffles via broadcast-first, co-partitioning, and skew avoidance",
          "[duckskein][optimizer][hypergraph]") {
	// Validates DSK-OPT-005, DSK-OPT-006, DSK-OPT-009, DSK-OPT-014.
	SECTION("Zero-shuffle co-located hash join and already-replicated sources") {
		// Two pre-aligned HASH(1) tables join with 0 network bytes.
		DistributedJoinHypergraph g_co;
		g_co.AddRelation(MakeRel(5000000.0, 32.0, false, 0.0, false, 1));
		g_co.AddRelation(MakeRel(2000000.0, 32.0, false, 0.0, false, 1));
		g_co.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 5e-7));
		auto co_plan = DistributedHypergraphJoinOptimizer::Solve(g_co);
		REQUIRE(co_plan.root->strategy == DistributedJoinStrategy::CO_LOCATED);
		REQUIRE(co_plan.total_network_bytes == 0.0);
		REQUIRE(co_plan.root->output_distribution == DistProperty::HashPartitioned(1));

		// Two replicated tables join locally with 0 network bytes and REPLICATED output.
		DistributedJoinHypergraph g_rep;
		g_rep.AddRelation(MakeRel(1000.0, 32.0, true));
		g_rep.AddRelation(MakeRel(500.0, 32.0, true));
		g_rep.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 1e-3));
		auto rep_plan = DistributedHypergraphJoinOptimizer::Solve(g_rep);
		REQUIRE(rep_plan.root->strategy == DistributedJoinStrategy::CO_LOCATED);
		REQUIRE(rep_plan.total_network_bytes == 0.0);
		REQUIRE(rep_plan.root->output_distribution == DistProperty::Replicated());

		// Huge partitioned fact + already-replicated small dim broadcasts with 0 bytes!
		DistributedJoinHypergraph g_rep_dim;
		g_rep_dim.AddRelation(MakeRel(5000000.0, 64.0, false, 0.0, false, 1));
		g_rep_dim.AddRelation(MakeRel(500.0, 16.0, true));
		g_rep_dim.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 2, 2, 1e-3));
		auto rep_dim_plan = DistributedHypergraphJoinOptimizer::Solve(g_rep_dim);
		REQUIRE(rep_dim_plan.root->strategy == DistributedJoinStrategy::BROADCAST_RIGHT);
		REQUIRE(rep_dim_plan.total_network_bytes == 0.0);
		// Preserves probe side's HASH(1) property!
		REQUIRE(rep_dim_plan.root->output_distribution == DistProperty::HashPartitioned(1));
	}

	SECTION("CompareWithSingleNodeOrder proves co-partitioning and byte-awareness slash network shuffle bytes") {
		// Case A: Co-partitioned R0(HASH(1)) x R1(HASH(1)) has slightly higher output rows (600K) than
		// R0 x R2(PARTITIONED) (500K). Single-node cardinality ordering joins R0 x R2 first (shuffling R0 & R2 on k2
		// and destroying R0's HASH(1) alignment, then shuffling again on k1), whereas Distributed DPhyp executes
		// co-located R0 x R1 first with ZERO shuffle!
		DistributedJoinHypergraph g;
		g.AddRelation(MakeRel(1000000.0, 100.0, false, 0.0, false, 1)); // 0: 100 MB, HASH(1)
		g.AddRelation(MakeRel(1000000.0, 100.0, false, 0.0, false, 1)); // 1: 100 MB, HASH(1)
		g.AddRelation(MakeRel(900000.0, 100.0, false));                 // 2: 90 MB, PARTITIONED
		g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 6e-7));
		g.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 2, 2, 5.555555e-7));

		DistributedJoinOrderConfig cfg;
		cfg.worker_count = 8;
		auto cmp = DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(g, cfg);
		REQUIRE(cmp.distributed_plan.search_mode == "EXACT_DPHYP");
		REQUIRE(ContainsSubset(*cmp.distributed_plan.root, Bit(0) | Bit(1)));
		REQUIRE(HasStrategy(*cmp.distributed_plan.root, DistributedJoinStrategy::CO_LOCATED));
		REQUIRE(cmp.distributed_network_bytes < cmp.single_node_network_bytes);
		REQUIRE(cmp.network_bytes_saved > 0.0);
		REQUIRE(cmp.network_reduction_ratio > 0.20);

		// Case B: Wide payload table (512B/row) vs narrow filter table (16B/row) with similar intermediate rows.
		DistributedJoinHypergraph g_wide;
		g_wide.AddRelation(MakeRel(2000000.0, 32.0));                                 // 0: hub
		g_wide.AddRelation(MakeRel(500000.0, 512.0));                                 // 1: wide payload (256 MB)
		g_wide.AddRelation(MakeRel(100000.0, 16.0));                                  // 2: narrow small dim (1.6 MB)
		g_wide.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 4.0e-7)); // 400K rows
		g_wide.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 2, 2, 2.5e-6)); // 500K rows

		auto wide_cmp = DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(g_wide, cfg);
		// Single-node picks hub x wide (400K < 500K rows) and shuffles huge wide rows;
		// Distributed DPhyp broadcasts narrow dim (1.6 MB * 8 = 12.8 MB) first!
		REQUIRE(ContainsSubset(*wide_cmp.distributed_plan.root, Bit(0) | Bit(2)));
		REQUIRE(wide_cmp.distributed_network_bytes < wide_cmp.single_node_network_bytes);
		REQUIRE(wide_cmp.network_bytes_saved > 0.0);
	}

	SECTION("Skew risk (f_max) flips HASH_REPARTITION to BROADCAST_RIGHT") {
		DistributedJoinOrderConfig cfg;
		cfg.worker_count = 8;

		// W = 8, fact = 200 MB, dim = 40 MB:
		// Unskewed: HASH_REPARTITION shuffles (7/8)*240 = 210 MB < BROADCAST_RIGHT 8*40 = 320 MB.
		DistributedJoinHypergraph g_unskewed;
		g_unskewed.AddRelation(MakeRel(2000000.0, 100.0, false, 0.0, false));
		g_unskewed.AddRelation(MakeRel(400000.0, 100.0, false, 0.0, false));
		g_unskewed.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 2.5e-6));

		auto unskewed = DistributedHypergraphJoinOptimizer::Solve(g_unskewed, cfg);
		REQUIRE(unskewed.root->strategy == DistributedJoinStrategy::HASH_REPARTITION);
		REQUIRE(unskewed.root->skew_risk_cost == Approx(0.0));

		// Uncertain skew adds a conservative 5% risk penalty on HASH_REPARTITION.
		DistributedJoinHypergraph g_uncertain;
		g_uncertain.AddRelation(MakeRel(2000000.0, 100.0, false, 0.0, true));
		g_uncertain.AddRelation(MakeRel(400000.0, 100.0, false, 0.0, false));
		g_uncertain.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 2.5e-6));
		auto uncertain = DistributedHypergraphJoinOptimizer::Solve(g_uncertain, cfg);
		REQUIRE(uncertain.total_cost > unskewed.total_cost);

		// Heavy skew (f_max = 0.85): HASH_REPARTITION skew risk + hot-worker CPU exceeds BROADCAST_RIGHT (320 MB).
		DistributedJoinHypergraph g_skewed;
		g_skewed.AddRelation(MakeRel(2000000.0, 100.0, false, 0.85, false));
		g_skewed.AddRelation(MakeRel(400000.0, 100.0, false, 0.0, false));
		g_skewed.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 2.5e-6));

		auto skewed = DistributedHypergraphJoinOptimizer::Solve(g_skewed, cfg);
		REQUIRE(skewed.root->strategy == DistributedJoinStrategy::BROADCAST_RIGHT);
		REQUIRE(skewed.root->skew_risk_cost == Approx(0.0));
	}
}

TEST_CASE("DPhyp budget limits and large-query deterministic greedy fallback", "[duckskein][optimizer][hypergraph]") {
	SECTION("18-table star and 20-table chain trigger GREEDY_FALLBACK cleanly when relations > max_dp_relations") {
		DistributedJoinHypergraph star18;
		star18.AddRelation(MakeRel(10000000.0, 64.0));
		for (uint32_t i = 1; i < 18; i++) {
			star18.AddRelation(MakeRel(100.0 * i, 32.0));
			star18.AddHyperedge(MakeEdge(Bit(0), Bit(i), JoinType::INNER, i, i, 1e-3));
		}

		auto star_res = DistributedHypergraphJoinOptimizer::Solve(star18);
		REQUIRE(star_res.search_mode == "GREEDY_FALLBACK");
		REQUIRE(star_res.used_greedy_fallback);
		REQUIRE_FALSE(star_res.budget_exceeded);
		RequireValidFullPlan(*star_res.root, 18);

		DistributedJoinHypergraph chain20;
		for (uint32_t i = 0; i < 20; i++) {
			chain20.AddRelation(MakeRel(1000.0 * (21 - i), 32.0));
		}
		for (uint32_t i = 0; i < 19; i++) {
			chain20.AddHyperedge(MakeEdge(Bit(i), Bit(i + 1), JoinType::INNER, i + 1, i + 1, 1e-3));
		}
		auto chain_res = DistributedHypergraphJoinOptimizer::Solve(chain20);
		REQUIRE(chain_res.search_mode == "GREEDY_FALLBACK");
		REQUIRE(chain_res.used_greedy_fallback);
		REQUIRE_FALSE(chain_res.budget_exceeded);
		RequireValidFullPlan(*chain_res.root, 20);
	}

	SECTION("Dense clique hitting max_csg_cmp_pairs aborts exact DP cleanly and falls back to greedy") {
		// K10 clique has (3^10 - 2^11 + 1) / 2 = 28,501 csg-cmp pairs -> exceeds max_csg_cmp_pairs = 250.
		DistributedJoinHypergraph k10;
		for (uint32_t i = 0; i < 10; i++) {
			k10.AddRelation(MakeRel(5000.0 * (i + 1), 32.0));
		}
		uint32_t key_id = 1;
		for (uint32_t i = 0; i < 10; i++) {
			for (uint32_t j = i + 1; j < 10; j++) {
				k10.AddHyperedge(MakeEdge(Bit(i), Bit(j), JoinType::INNER, key_id, key_id, 0.05));
				key_id++;
			}
		}

		DistributedJoinOrderConfig cfg;
		cfg.max_dp_relations = 16;
		cfg.max_csg_cmp_pairs = 250;
		cfg.max_dp_pairs = 100000;
		auto res = DistributedHypergraphJoinOptimizer::Solve(k10, cfg);
		REQUIRE(res.search_mode == "GREEDY_FALLBACK");
		REQUIRE(res.used_greedy_fallback);
		REQUIRE(res.budget_exceeded);
		REQUIRE(res.csg_cmp_pairs_evaluated >= 250ULL);
		RequireValidFullPlan(*res.root, 10);
	}

	SECTION("Dense graph hitting max_dp_pairs (state transitions budget) aborts DP and falls back to greedy") {
		DistributedJoinHypergraph k8;
		for (uint32_t i = 0; i < 8; i++) {
			k8.AddRelation(MakeRel(2000.0 * (i + 1), 32.0));
		}
		uint32_t key_id = 1;
		for (uint32_t i = 0; i < 8; i++) {
			for (uint32_t j = i + 1; j < 8; j++) {
				k8.AddHyperedge(MakeEdge(Bit(i), Bit(j), JoinType::INNER, key_id, key_id, 0.05));
				key_id++;
			}
		}

		DistributedJoinOrderConfig cfg;
		cfg.max_dp_relations = 16;
		cfg.max_csg_cmp_pairs = 100000;
		cfg.max_dp_pairs = 40;
		auto res = DistributedHypergraphJoinOptimizer::Solve(k8, cfg);
		REQUIRE(res.search_mode == "GREEDY_FALLBACK");
		REQUIRE(res.used_greedy_fallback);
		REQUIRE(res.budget_exceeded);
		REQUIRE(res.dp_state_transitions >= 40ULL);
		RequireValidFullPlan(*res.root, 8);
	}

	SECTION("Unsatisfiable cyclic TES constraints fail loudly in exact DP, greedy fallback, and baseline") {
		// Cyclic mutual TES dependency: edge 0 needs {0,1} -> {2}, edge 1 needs {1,2} -> {0}, with no base edge.
		DistributedJoinHypergraph unsat;
		for (uint32_t i = 0; i < 3; i++) {
			unsat.AddRelation(MakeRel(100.0));
		}
		unsat.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::LEFT, 1, 1, 0.1, true, Bit(0) | Bit(1), Bit(2)));
		unsat.AddHyperedge(MakeEdge(Bit(1), Bit(0), JoinType::LEFT, 2, 2, 0.1, true, Bit(1) | Bit(2), Bit(0)));

		REQUIRE_THROWS_AS(DistributedHypergraphJoinOptimizer::Solve(unsat), InvalidInputException);

		DistributedJoinOrderConfig greedy_cfg;
		greedy_cfg.max_dp_relations = 2;
		REQUIRE_THROWS_AS(DistributedHypergraphJoinOptimizer::Solve(unsat, greedy_cfg), InvalidInputException);
		REQUIRE_THROWS_AS(DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(unsat), InvalidInputException);
	}
}

TEST_CASE("Core Seam #8 live DuckDB integration via BuildCoreSeam8JoinOrderHook",
          "[duckskein][optimizer][hypergraph]") {
	// Validates DSK-OPT-001, DSK-OPT-002, DSK-OPT-019, DSK-DIFF-001:
	// hook fires and reorders >= 3 relation queries, declines cleanly when OFF or < 3 relations or < 2 workers,
	// and produces 100% bit-exact SQL results compared to native DuckDB without the hook.
	DuckDB baseline_db(nullptr);
	Connection baseline_con(baseline_db);
	SetupMultiWayTestTables(baseline_con);

	DuckDB hooked_db(nullptr);
	Connection hooked_con(hooked_db);
	{
		ExtensionLoader loader(*hooked_db.instance, "duckskein");
		DuckskeinExtension ext;
		ext.Load(loader);
	}
	SetupMultiWayTestTables(hooked_con);

	struct HookTelemetry {
		std::atomic<idx_t> accepted_count {0};
		string last_search_mode;
		uint64_t last_csg_cmp_pairs = 0;
		uint64_t last_root_mask = 0;
		bool last_joined_tiny_before_root = false;
		bool last_has_inner_join_child_of_top_join = false;
	};
	auto telemetry = make_shared_ptr<HookTelemetry>();

	CoreSeam8HookOptions opts;
	opts.available_workers = 4;
	opts.min_relations_to_reorder = 3;
	opts.on_plan_accepted = [telemetry](const DPhypPlanResult &plan) {
		telemetry->accepted_count.fetch_add(1);
		telemetry->last_search_mode = plan.search_mode;
		telemetry->last_csg_cmp_pairs = plan.csg_cmp_pairs_evaluated;
		telemetry->last_root_mask = plan.root ? plan.root->subset_mask : 0ULL;
		// Check whether tiny_dim (rel_id 2 in fact JOIN big_dim JOIN tiny_dim) was pushed below the top join.
		telemetry->last_joined_tiny_before_root =
		    plan.root && !plan.root->is_leaf &&
		    (ContainsSubset(*plan.root->left, Bit(0) | Bit(2)) || ContainsSubset(*plan.root->right, Bit(0) | Bit(2)));
	};
	DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
	                                           BuildCoreSeam8JoinOrderHook(opts));

	// Post-optimizer observer verifying live LogicalComparisonJoin tree shape after Core Seam #8 replacement.
	struct PostJoinObserver : public OptimizerExtensionInfo {
		shared_ptr<HookTelemetry> telemetry;
	};
	auto observer = make_shared_ptr<PostJoinObserver>();
	observer->telemetry = telemetry;
	OptimizerExtension post_ext;
	post_ext.optimizer_info = observer;
	post_ext.optimize_function = [](OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
		auto &obs = static_cast<PostJoinObserver &>(*input.info);
		obs.telemetry->last_has_inner_join_child_of_top_join = false;
		std::function<void(const LogicalOperator &)> scan = [&](const LogicalOperator &op) {
			if (op.type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN) {
				const auto &join = op.Cast<LogicalComparisonJoin>();
				if (join.children.size() == 2 &&
				    (join.children[0]->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN ||
				     join.children[1]->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN)) {
					obs.telemetry->last_has_inner_join_child_of_top_join = true;
				}
			}
			for (const auto &child : op.children) {
				if (child) {
					scan(*child);
				}
			}
		};
		if (plan) {
			scan(*plan);
		}
	};
	OptimizerExtension::Register(DBConfig::GetConfig(*hooked_db.instance), std::move(post_ext));

	auto verify_bit_exact = [&](const string &sql, bool expect_accepted) {
		auto expected = QueryOk(baseline_con, sql);
		telemetry->accepted_count.store(0);
		auto actual = QueryOk(hooked_con, sql);
		if (expect_accepted) {
			REQUIRE(telemetry->accepted_count.load() >= 1);
			REQUIRE(telemetry->last_search_mode == "EXACT_DPHYP");
		} else {
			REQUIRE(telemetry->accepted_count.load() == 0);
		}
		REQUIRE(actual->Equals(*expected, true));
	};

	SECTION("Declines cleanly for < 3 relations, duckskein_execution = 'off', and available_workers < 2") {
		verify_bit_exact("SELECT count(*), sum(v) FROM fact WHERE id < 100", false);
		verify_bit_exact("SELECT fact.id, tiny_dim.z FROM fact JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                 "ORDER BY fact.id",
		                 false);

		QueryOk(hooked_con, "SET duckskein_execution = 'off'");
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id ORDER BY fact.id",
		                 false);
		QueryOk(hooked_con, "SET duckskein_execution = 'auto'");

		// Separate DB with available_workers = 1 declines cleanly.
		DuckDB single_worker_db(nullptr);
		auto sw_accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions sw_opts;
		sw_opts.available_workers = 1;
		sw_opts.on_plan_accepted = [sw_accepts](const DPhypPlanResult &) {
			sw_accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*single_worker_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(sw_opts));
		Connection sw_con(single_worker_db);
		SetupMultiWayTestTables(sw_con);
		QueryOk(sw_con, "SELECT count(*) FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		                "JOIN tiny_dim ON fact.t_id = tiny_dim.id");
		REQUIRE(sw_accepts->load() == 0);

		// Separate DB with explicit execution_mode_override = OFF declines cleanly.
		DuckDB override_off_db(nullptr);
		auto off_accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions off_opts;
		off_opts.available_workers = 4;
		off_opts.execution_mode_override = ExecutionMode::OFF;
		off_opts.on_plan_accepted = [off_accepts](const DPhypPlanResult &) {
			off_accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*override_off_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(off_opts));
		Connection off_con(override_off_db);
		SetupMultiWayTestTables(off_con);
		QueryOk(off_con, "SELECT count(*) FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id");
		REQUIRE(off_accepts->load() == 0);
	}

	SECTION("Multi-way 3-way, 4-way, and 5-way inner, star, chain, cyclic, and comma joins execute bit-exactly") {
		// 3-way star where parser puts (fact JOIN big_dim) first and tiny_dim last.
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                 "ORDER BY fact.id",
		                 true);
		REQUIRE(telemetry->last_root_mask == (Bit(0) | Bit(1) | Bit(2)));
		REQUIRE(telemetry->last_joined_tiny_before_root);
		REQUIRE(telemetry->last_has_inner_join_child_of_top_join);

		// 3-way with tiny table on the LEFT (exercises BROADCAST_LEFT build-side swap).
		verify_bit_exact("SELECT tiny_dim.id, fact.id, big_dim.w "
		                 "FROM tiny_dim JOIN fact ON tiny_dim.id = fact.t_id "
		                 "JOIN big_dim ON fact.b_id = big_dim.id "
		                 "ORDER BY fact.id",
		                 true);

		// 4-way star join with GROUP BY and ORDER BY.
		verify_bit_exact("SELECT tiny_dim.id, count(*) AS cnt, sum(fact.v + big_dim.w + mid_dim.m_val) AS total "
		                 "FROM fact "
		                 "JOIN big_dim ON fact.b_id = big_dim.id "
		                 "JOIN mid_dim ON fact.m_id = mid_dim.id "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                 "GROUP BY tiny_dim.id ORDER BY tiny_dim.id",
		                 true);

		// 5-way snowflake/chain join.
		verify_bit_exact("SELECT fact.id, big_dim.w, mid_dim.m_val, small_dim.s_val, tiny_dim.z "
		                 "FROM fact "
		                 "JOIN big_dim ON fact.b_id = big_dim.id "
		                 "JOIN mid_dim ON fact.m_id = mid_dim.id "
		                 "JOIN small_dim ON mid_dim.s_id = small_dim.id "
		                 "JOIN tiny_dim ON small_dim.t_id = tiny_dim.id "
		                 "ORDER BY fact.id",
		                 true);

		// Cyclic multi-predicate triangle join.
		verify_bit_exact("SELECT fact.id, big_dim.w, small_dim.s_val "
		                 "FROM fact "
		                 "JOIN big_dim ON fact.b_id = big_dim.id "
		                 "JOIN small_dim ON fact.s_id = small_dim.id AND big_dim.s_id = small_dim.id "
		                 "ORDER BY fact.id",
		                 true);

		// Comma-join (LogicalFilter over LogicalCrossProduct) plus residual multi-table filter expression.
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact, big_dim, tiny_dim "
		                 "WHERE fact.b_id = big_dim.id AND fact.t_id = tiny_dim.id "
		                 "AND fact.v + big_dim.w > 100 "
		                 "ORDER BY fact.id",
		                 true);

		// 3-way with CROSS JOIN and inequality/expression predicates.
		verify_bit_exact("SELECT fact.id, small_dim.s_val, tiny_dim.z "
		                 "FROM fact JOIN small_dim ON fact.s_id = small_dim.id AND fact.v > small_dim.s_val "
		                 "CROSS JOIN tiny_dim "
		                 "WHERE fact.id < 20 "
		                 "ORDER BY fact.id, tiny_dim.id",
		                 true);

		// Non-column-ref equality (+ 1 resists constant folding) and arbitrary join condition on LEFT JOIN.
		verify_bit_exact("SELECT fact.id, small_dim.s_val, tiny_dim.z "
		                 "FROM fact JOIN small_dim ON fact.s_id + 1 = small_dim.id + 1 "
		                 "LEFT JOIN tiny_dim ON fact.t_id = tiny_dim.id AND (fact.v + tiny_dim.z > 0) "
		                 "ORDER BY fact.id",
		                 true);
	}

	SECTION("LEFT JOIN, IS NOT DISTINCT FROM, nested subqueries, and non-reorderable boundaries execute bit-exactly") {
		// Legal reorder across LEFT JOIN: (fact LEFT JOIN big_dim) INNER JOIN tiny_dim on fact.t_id = tiny_dim.id.
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact "
		                 "LEFT JOIN big_dim ON fact.b_id = big_dim.id AND big_dim.id < 200 "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                 "ORDER BY fact.id",
		                 true);

		// LEFT JOIN with WHERE filter referencing both big_dim and tiny_dim stays above the 3-table join tree.
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact "
		                 "LEFT JOIN big_dim ON fact.b_id = big_dim.id AND big_dim.id < 50 "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                 "WHERE big_dim.w IS NULL OR big_dim.w + tiny_dim.z > 60 "
		                 "ORDER BY fact.id",
		                 true);

		// When DuckDB pushes a single-table WHERE filter between LEFT JOIN and INNER JOIN, the split region has < 3
		// relations and declines cleanly while remaining bit-exact.
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact "
		                 "LEFT JOIN big_dim ON fact.b_id = big_dim.id AND big_dim.id < 50 "
		                 "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                 "WHERE big_dim.w IS NULL OR big_dim.w > 60 "
		                 "ORDER BY fact.id",
		                 false);

		// Chained LEFT JOINs (standard equality and IS NOT DISTINCT FROM with NULL row matching unmatched NULLs).
		verify_bit_exact("SELECT fact.id, small_dim.s_val, tiny_dim.z "
		                 "FROM fact "
		                 "LEFT JOIN small_dim ON fact.s_id = small_dim.id "
		                 "LEFT JOIN tiny_dim ON small_dim.t_id = tiny_dim.id "
		                 "WHERE fact.id < 60 "
		                 "ORDER BY fact.id",
		                 true);
		QueryOk(baseline_con,
		        "CREATE TABLE tiny_null AS SELECT id, z FROM tiny_dim UNION ALL SELECT NULL::BIGINT, 999");
		QueryOk(hooked_con, "CREATE TABLE tiny_null AS SELECT id, z FROM tiny_dim UNION ALL SELECT NULL::BIGINT, 999");
		verify_bit_exact("SELECT fact.id, small_dim.s_val, tiny_null.z "
		                 "FROM fact "
		                 "LEFT JOIN small_dim ON fact.s_id = small_dim.id AND small_dim.id < 10 "
		                 "LEFT JOIN tiny_null ON small_dim.t_id IS NOT DISTINCT FROM tiny_null.id "
		                 "WHERE fact.id < 60 "
		                 "ORDER BY fact.id",
		                 true);

		// Nested 3-way join subquery inside an outer 2-way join AND inside an outer 3-way join.
		verify_bit_exact("SELECT sub.s_id, sub.total_v, small_dim.s_val "
		                 "FROM (SELECT fact.s_id, sum(fact.v + big_dim.w + tiny_dim.z) AS total_v "
		                 "      FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		                 "      JOIN tiny_dim ON fact.t_id = tiny_dim.id GROUP BY fact.s_id) sub "
		                 "JOIN small_dim ON sub.s_id = small_dim.id "
		                 "ORDER BY sub.s_id",
		                 true);
		verify_bit_exact("SELECT sub.s_id, small_dim.s_val, tiny_dim.z "
		                 "FROM (SELECT fact.s_id, sum(fact.v + big_dim.w + mid_dim.m_val) AS total_v "
		                 "      FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		                 "      JOIN mid_dim ON fact.m_id = mid_dim.id GROUP BY fact.s_id) sub "
		                 "JOIN small_dim ON sub.s_id = small_dim.id "
		                 "JOIN tiny_dim ON small_dim.t_id = tiny_dim.id "
		                 "ORDER BY sub.s_id",
		                 true);

		// SEMI/ANTI (EXISTS / NOT EXISTS), volatile filter, and recursive CTE execute bit-exactly.
		auto verify_exact_any_decision = [&](const string &sql) {
			auto expected = QueryOk(baseline_con, sql);
			auto actual = QueryOk(hooked_con, sql);
			REQUIRE(actual->Equals(*expected, true));
		};
		verify_exact_any_decision("SELECT fact.id, tiny_dim.z FROM fact "
		                          "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                          "WHERE EXISTS (SELECT 1 FROM small_dim WHERE small_dim.id = fact.s_id) "
		                          "ORDER BY fact.id");
		verify_exact_any_decision("SELECT fact.id, tiny_dim.z FROM fact "
		                          "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		                          "WHERE NOT EXISTS (SELECT 1 FROM small_dim WHERE small_dim.id = fact.s_id "
		                          "                  AND small_dim.id < 5) "
		                          "ORDER BY fact.id");
		verify_exact_any_decision("SELECT fact.id, big_dim.w, tiny_dim.z "
		                          "FROM fact, big_dim, tiny_dim "
		                          "WHERE fact.b_id = big_dim.id AND fact.t_id = tiny_dim.id "
		                          "AND random() >= 0.0 "
		                          "ORDER BY fact.id");
		verify_exact_any_decision("WITH RECURSIVE r(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM r WHERE x < 3) "
		                          "SELECT r.x, small_dim.s_val, tiny_dim.z "
		                          "FROM r JOIN small_dim ON r.x = small_dim.id "
		                          "JOIN tiny_dim ON r.x = tiny_dim.id ORDER BY r.x");

		// Multi-table residual filter above pure INNER joins + comma-join comparison extraction.
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact, big_dim, tiny_dim "
		                 "WHERE fact.b_id = big_dim.id AND fact.t_id = tiny_dim.id "
		                 "AND fact.v + big_dim.w + tiny_dim.z > 100 "
		                 "ORDER BY fact.id",
		                 true);

		// Mixed LEFT JOIN + CROSS JOIN (cross product node inside non-inner join tree).
		verify_exact_any_decision("SELECT fact.id, big_dim.w, tiny_dim.z "
		                          "FROM fact "
		                          "LEFT JOIN big_dim ON fact.b_id = big_dim.id AND big_dim.id < 5 "
		                          "CROSS JOIN tiny_dim "
		                          "WHERE fact.id < 25 "
		                          "ORDER BY fact.id, tiny_dim.id");

		// Dynamic worker_count_provider path: declines when returning < 2, accepts and updates worker_count when >= 2.
		{
			DuckDB dyn_db(nullptr);
			Connection dyn_con(dyn_db);
			QueryOk(dyn_con, "CREATE TABLE a AS SELECT i::BIGINT AS id, i % 10 AS k FROM range(1, 200) t(i)");
			QueryOk(dyn_con, "CREATE TABLE b AS SELECT i::BIGINT AS id, i % 10 AS k FROM range(1, 100) t(i)");
			QueryOk(dyn_con, "CREATE TABLE c AS SELECT i::BIGINT AS id, i AS v FROM range(1, 15) t(i)");
			std::atomic<uint64_t> dynamic_workers {1};
			std::atomic<uint32_t> dyn_accepts {0};
			CoreSeam8HookOptions dyn_opts;
			dyn_opts.execution_mode_override = ExecutionMode::FORCE;
			dyn_opts.worker_count_provider = [&](ClientContext &) -> uint64_t {
				return dynamic_workers.load();
			};
			dyn_opts.on_plan_accepted = [&](const DPhypPlanResult &) {
				dyn_accepts.fetch_add(1);
			};
			DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*dyn_db.instance),
			                                           BuildCoreSeam8JoinOrderHook(std::move(dyn_opts)));

			const string dyn_sql =
			    "SELECT a.id, b.id, c.v FROM a JOIN b ON a.k = b.k JOIN c ON b.k = c.id ORDER BY a.id, b.id LIMIT 20";
			auto r1 = QueryOk(dyn_con, dyn_sql);
			REQUIRE(dyn_accepts.load() == 0);

			dynamic_workers.store(4);
			auto r2 = QueryOk(dyn_con, dyn_sql);
			REQUIRE(dyn_accepts.load() >= 1);
			REQUIRE(r2->Equals(*r1, true));

			// EXPLAIN (FORMAT json) preserves format across LogicalExplain::Copy inside hook.
			auto ex = QueryOk(dyn_con, "EXPLAIN (FORMAT json) " + dyn_sql);
			REQUIRE(ex->RowCount() >= 1);
			REQUIRE(ex->ToString().find('{') != string::npos);
		}
	}

	SECTION("Top-filter cross-product rewriting, CD-C edge cases, tight budgets, and Clone coverage") {
		// With filter_pushdown disabled, DuckDB hands Core Seam #8 a LogicalFilter directly above LogicalCrossProduct,
		// exercising comma-join comparison extraction and residual multi-table filter preservation.
		QueryOk(hooked_con, "SET disabled_optimizers = 'filter_pushdown'");
		verify_bit_exact("SELECT fact.id, big_dim.w, tiny_dim.z "
		                 "FROM fact, big_dim, tiny_dim "
		                 "WHERE fact.b_id = big_dim.id AND fact.t_id = tiny_dim.id "
		                 "AND fact.v + big_dim.w + tiny_dim.z > 100 "
		                 "ORDER BY fact.id",
		                 true);
		// Volatile filter directly above cross-product must be declined cleanly and still run bit-exactly.
		{
			const string vol_sql = "SELECT fact.id, big_dim.w, tiny_dim.z "
			                       "FROM fact, big_dim, tiny_dim "
			                       "WHERE fact.b_id = big_dim.id AND fact.t_id = tiny_dim.id "
			                       "AND random() >= 0.0 ORDER BY fact.id";
			auto expected = QueryOk(baseline_con, vol_sql);
			auto actual = QueryOk(hooked_con, vol_sql);
			REQUIRE(actual->Equals(*expected, true));
		}
		QueryOk(hooked_con, "RESET disabled_optimizers");

		// Recursive CTE on the RIGHT side of LEFT JOIN must not be reordered into an invalid shape.
		{
			const string rec_left_sql = "WITH RECURSIVE r(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM r WHERE x < 3) "
			                            "SELECT fact.id, tiny_dim.z, r.x "
			                            "FROM fact JOIN tiny_dim ON fact.t_id = tiny_dim.id "
			                            "LEFT JOIN r ON fact.id = r.x WHERE fact.id < 10 ORDER BY fact.id";
			auto expected = QueryOk(baseline_con, rec_left_sql);
			auto actual = QueryOk(hooked_con, rec_left_sql);
			REQUIRE(actual->Equals(*expected, true));
		}

		// Direct Core Seam #8 hook guard for null root and truncated planning view.
		{
			CoreSeam8HookOptions guard_opts;
			guard_opts.available_workers = 4;
			guard_opts.execution_mode_override = ExecutionMode::FORCE;
			auto hook = BuildCoreSeam8JoinOrderHook(guard_opts);
			auto binder = Binder::CreateBinder(*hooked_con.context);
			Optimizer opt(*binder, *hooked_con.context);
			NativeJoinPlanningView empty_view;
			empty_view.root = nullptr;
			auto declined_null = hook(*hooked_con.context, opt, empty_view);
			REQUIRE(!declined_null.accepted);
			empty_view.truncated_by_depth_limit = true;
			auto declined_trunc = hook(*hooked_con.context, opt, empty_view);
			REQUIRE(!declined_trunc.accepted);
		}

		// CD-C rules: OUTER/OUTER L-Asscom, INNER/INNER R-Asscom, RIGHT/OUTER R-Asscom, and non-absorbed rules.
		{
			auto make_graph = [](uint32_t n, const JoinOperatorTreeNode &tree) {
				DistributedJoinHypergraph g;
				for (uint32_t i = 0; i < n; i++) {
					g.AddRelation(MakeRel(500.0 * static_cast<double>(i + 1), 32.0));
				}
				g.AddEdgesFromOperatorTree(tree);
				return g;
			};
			auto t_oo = JoinOperatorTreeNode::MakeJoin(
			    JoinType::OUTER,
			    JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, JoinOperatorTreeNode::MakeLeaf(0),
			                                   JoinOperatorTreeNode::MakeLeaf(1), 1ULL << 0, 1ULL << 1, 1, 1, 0.1, true,
			                                   true, true),
			    JoinOperatorTreeNode::MakeLeaf(2), 1ULL << 0, 1ULL << 2, 2, 2, 0.1, true, true, true);
			auto g_oo = make_graph(3, *t_oo);
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			auto res_oo = DistributedHypergraphJoinOptimizer::Solve(g_oo, cfg);
			REQUIRE(res_oo.root != nullptr);
			REQUIRE(res_oo.root->subset_mask == g_oo.AllRelationsMask());
			// Deep Clone() on a multi-node tree preserves structure and cost exactly.
			auto cloned = res_oo.root->Clone();
			REQUIRE(cloned != nullptr);
			REQUIRE(cloned->subset_mask == res_oo.root->subset_mask);
			REQUIRE(cloned->left != nullptr);
			REQUIRE(cloned->right != nullptr);
			REQUIRE(cloned->total_cost == Approx(res_oo.root->total_cost));

			// R0 INNER (R1 INNER R2) -> exercises IsRightAsscom(INNER, INNER).
			auto t_ii = JoinOperatorTreeNode::MakeJoin(
			    JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(0),
			    JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(1),
			                                   JoinOperatorTreeNode::MakeLeaf(2), 1ULL << 1, 1ULL << 2, 1, 1, 0.1),
			    1ULL << 0, 1ULL << 2, 2, 2, 0.1);
			auto g_ii = make_graph(3, *t_ii);
			REQUIRE(DistributedHypergraphJoinOptimizer::Solve(g_ii, cfg).root->subset_mask == g_ii.AllRelationsMask());

			// R0 RIGHT (R1 FULL OUTER R2) -> exercises IsRightAsscom(RIGHT, OUTER).
			auto t_ro = JoinOperatorTreeNode::MakeJoin(
			    JoinType::RIGHT, JoinOperatorTreeNode::MakeLeaf(0),
			    JoinOperatorTreeNode::MakeJoin(JoinType::OUTER, JoinOperatorTreeNode::MakeLeaf(1),
			                                   JoinOperatorTreeNode::MakeLeaf(2), 1ULL << 1, 1ULL << 2, 1, 1, 0.1, true,
			                                   true, true),
			    1ULL << 0, 1ULL << 2, 2, 2, 0.1, true, true, true);
			auto g_ro = make_graph(3, *t_ro);
			REQUIRE(DistributedHypergraphJoinOptimizer::Solve(g_ro, cfg).root->subset_mask == g_ro.AllRelationsMask());

			// R0 LEFT ((R1 INNER R2) LEFT R3) with top predicate touching only R0 and R3 leaves a conditional
			// conflict rule (trigger on R1/R2 not in top SES) unabsorbed in remaining_rules.
			auto inner12 =
			    JoinOperatorTreeNode::MakeJoin(JoinType::INNER, JoinOperatorTreeNode::MakeLeaf(1),
			                                   JoinOperatorTreeNode::MakeLeaf(2), 1ULL << 1, 1ULL << 2, 1, 1, 0.1);
			auto left12_3 =
			    JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, std::move(inner12), JoinOperatorTreeNode::MakeLeaf(3),
			                                   1ULL << 1, 1ULL << 3, 2, 2, 0.1, true, true, false);
			auto top_left =
			    JoinOperatorTreeNode::MakeJoin(JoinType::LEFT, JoinOperatorTreeNode::MakeLeaf(0), std::move(left12_3),
			                                   1ULL << 0, 1ULL << 3, 3, 3, 0.1, true, true, false);
			auto g_cr = make_graph(4, *top_left);
			REQUIRE(DistributedHypergraphJoinOptimizer::Solve(g_cr, cfg).root->subset_mask == g_cr.AllRelationsMask());
		}

		// Tight csg-cmp and DP transition budgets + reverse non-commutative edge in Greedy and SingleNodeBaseline.
		{
			DistributedJoinHypergraph g_rev;
			for (uint32_t i = 0; i < 5; i++) {
				RelationNode r;
				r.rel_id = i;
				r.estimated_rows = 1000.0 * static_cast<double>(5 - i);
				r.avg_row_bytes = 32.0;
				g_rev.AddRelation(std::move(r));
			}
			// Non-commutative LEFT JOIN directed from higher rel_id -> lower rel_id exercises reverse-edge lookup.
			for (uint32_t i = 0; i < 4; i++) {
				Hyperedge e;
				e.left_mask = 1ULL << (i + 1);
				e.right_mask = 1ULL << i;
				e.join_type = JoinType::LEFT;
				e.left_key_id = i + 1;
				e.right_key_id = i + 1;
				e.selectivity = 0.05;
				e.has_equality = true;
				g_rev.AddHyperedge(std::move(e));
			}
			auto cmp = DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(g_rev, {});
			REQUIRE(cmp.distributed_plan.root != nullptr);
			REQUIRE(cmp.single_node_plan != nullptr);

			// Exhaust both max_csg_cmp_pairs and max_dp_pairs at tight thresholds to cover every budget check branch.
			for (uint64_t csg_lim : {1ULL, 2ULL, 4ULL}) {
				DistributedJoinOrderConfig tight;
				tight.worker_count = 4;
				tight.max_csg_cmp_pairs = csg_lim;
				auto res = DistributedHypergraphJoinOptimizer::Solve(g_rev, tight);
				REQUIRE(res.budget_exceeded);
				REQUIRE(res.search_mode == "GREEDY_FALLBACK");
				REQUIRE(res.root->subset_mask == g_rev.AllRelationsMask());
			}
			for (uint64_t dp_lim : {1ULL, 2ULL, 5ULL}) {
				DistributedJoinOrderConfig tight;
				tight.worker_count = 4;
				tight.max_dp_pairs = dp_lim;
				auto res = DistributedHypergraphJoinOptimizer::Solve(g_rev, tight);
				REQUIRE(res.budget_exceeded);
				REQUIRE(res.search_mode == "GREEDY_FALLBACK");
				REQUIRE(res.root->subset_mask == g_rev.AllRelationsMask());
			}
		}

		// Unsatisfiable conflict constraint throws UNSATISFIABLE_HYPERGRAPH_CONSTRAINTS in CompareWithSingleNodeOrder.
		{
			DistributedJoinHypergraph g_bad;
			for (uint32_t i = 0; i < 3; i++) {
				RelationNode r;
				r.rel_id = i;
				r.estimated_rows = 100.0;
				g_bad.AddRelation(std::move(r));
			}
			Hyperedge e0;
			e0.left_mask = 1ULL << 0;
			e0.right_mask = 1ULL << 1;
			e0.join_type = JoinType::LEFT;
			e0.conflict_rules.push_back({1ULL << 1, (1ULL << 1) | (1ULL << 2)});
			g_bad.AddHyperedge(std::move(e0));
			Hyperedge e1;
			e1.left_mask = 1ULL << 1;
			e1.right_mask = 1ULL << 2;
			e1.join_type = JoinType::LEFT;
			e1.conflict_rules.push_back({1ULL << 1, (1ULL << 0) | (1ULL << 1)});
			g_bad.AddHyperedge(std::move(e1));
			REQUIRE_THROWS_WITH(DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(g_bad, {}),
			                    Catch::Matchers::Contains("UNSATISFIABLE_HYPERGRAPH_CONSTRAINTS"));
		}
	}
}
