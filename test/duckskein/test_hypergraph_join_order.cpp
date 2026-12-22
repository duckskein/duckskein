#include "catch.hpp"

#include "duckskein/optimizer/distributed_optimizer.hpp"
#include "duckskein/optimizer/hypergraph_join_order.hpp"
#include "duckskein_extension.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/planner.hpp"

#include <atomic>
#include <chrono>
#include <cmath>
#include <functional>
#include <limits>
#include <set>
#include <stdexcept>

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

TEST_CASE("DPhyp adversarial hardening regressions (C-2-1 through C-2-6)",
          "[duckskein][optimizer][hypergraph][hardening]") {
	auto collect_applied_edges = [](const DistributedJoinPlanNode &node, vector<uint32_t> &out) {
		std::function<void(const DistributedJoinPlanNode &)> visit = [&](const DistributedJoinPlanNode &cur) {
			if (cur.is_leaf) {
				return;
			}
			for (uint32_t eid : cur.applied_edge_ids) {
				out.push_back(eid);
			}
			visit(*cur.left);
			visit(*cur.right);
		};
		visit(node);
	};

	SECTION("C-2-1: IsAssociative(SEMI, SEMI) is false in direct Solve() and live SQL") {
		// Direct Solve() on R0 SEMI (R1 SEMI R2) with R0/R1 tiny and R2 huge:
		// (R0 SEMI R1) SEMI R2 MUST NEVER be emitted because R0 SEMI R1 drops R1's columns.
		DistributedJoinHypergraph g;
		g.AddRelation(MakeRel(50.0, 32.0));       // 0: R0 (small)
		g.AddRelation(MakeRel(10.0, 32.0));       // 1: R1 (tiny)
		g.AddRelation(MakeRel(10000000.0, 64.0)); // 2: R2 (huge)
		auto r1_semi_r2 = JoinOperatorTreeNode::MakeJoin(JoinType::SEMI, JoinOperatorTreeNode::MakeLeaf(1),
		                                                 JoinOperatorTreeNode::MakeLeaf(2), Bit(1), Bit(2), 2, 2, 1e-4,
		                                                 true, true, true);
		auto root_semi =
		    JoinOperatorTreeNode::MakeJoin(JoinType::SEMI, JoinOperatorTreeNode::MakeLeaf(0), std::move(r1_semi_r2),
		                                   Bit(0), Bit(1), 1, 1, 1e-2, true, true, true);
		auto edge_ids = g.AddEdgesFromOperatorTree(*root_semi);
		REQUIRE(edge_ids.size() == 2);
		const auto &outer_semi = g.GetHyperedge(edge_ids[1]);
		REQUIRE(outer_semi.tes_left == Bit(0));
		REQUIRE(outer_semi.tes_right == (Bit(1) | Bit(2)));
		REQUIRE(g.FindConnectingEdges(Bit(0), Bit(1)).empty());

		auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
		REQUIRE(plan.search_mode == "EXACT_DPHYP");
		RequireValidFullPlan(*plan.root, 3);
		REQUIRE_FALSE(ContainsSubset(*plan.root, Bit(0) | Bit(1)));
		REQUIRE(ContainsSubset(*plan.root, Bit(1) | Bit(2)));
		REQUIRE(plan.root->join_type == JoinType::SEMI);
		REQUIRE(plan.root->left->subset_mask == Bit(0));
		REQUIRE(plan.root->right->subset_mask == (Bit(1) | Bit(2)));

		// Live SQL tests (disabled projection_pullup AND default-optimizer derived-table PullUpNonColrefProjection).
		DuckDB base_db(nullptr);
		Connection base_con(base_db);
		DuckDB hooked_db(nullptr);
		Connection hooked_con(hooked_db);
		{
			ExtensionLoader loader(*hooked_db.instance, "duckskein");
			DuckskeinExtension ext;
			ext.Load(loader);
		}
		auto setup_semi_tables = [](Connection &con) {
			QueryOk(con, "CREATE TABLE r0 AS SELECT i::BIGINT AS a, (i % 20)::BIGINT AS c FROM range(1, 30) t(i)");
			QueryOk(con, "CREATE TABLE r3 AS SELECT i::BIGINT AS c FROM range(0, 25) t(i)");
			QueryOk(con, "CREATE TABLE r1 AS SELECT i::BIGINT AS a, (i * 10)::BIGINT AS b FROM range(1, 12) t(i)");
			QueryOk(con, "CREATE TABLE r2 AS SELECT (CASE WHEN i <= 5 THEN i * 10 ELSE 10000 + i END)::BIGINT AS b "
			             "FROM range(1, 2000) t(i)");
		};
		setup_semi_tables(base_con);
		setup_semi_tables(hooked_con);

		auto accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions opts;
		opts.available_workers = 4;
		opts.execution_mode_override = ExecutionMode::FORCE;
		opts.on_plan_accepted = [accepts](const DPhypPlanResult &) {
			accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(opts));

		// Case 1: disabled projection_pullup exposes SEMI JOIN (r1 SEMI JOIN r2) directly to Core Seam #8.
		const string semi_sql = "SELECT r0.a FROM (r0 JOIN r3 ON r0.c = r3.c) "
		                        "SEMI JOIN (r1 SEMI JOIN r2 ON r1.b = r2.b) ON r0.a = r1.a ORDER BY r0.a";
		auto expected_semi = QueryOk(base_con, semi_sql);
		QueryOk(hooked_con, "SET disabled_optimizers = 'projection_pullup'");
		accepts->store(0);
		auto actual_semi = QueryOk(hooked_con, semi_sql);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual_semi->Equals(*expected_semi, true));
		QueryOk(hooked_con, "RESET disabled_optimizers");

		// Case 2: default optimizers with derived-table non-colref expression (coalesce) wrapping SEMI JOIN
		// (r1 SEMI JOIN r2) inside an outer join: ProjectionPullup::PullUpNonColrefProjection pulls the projection
		// above the outer join without visiting the SEMI JOIN RHS barrier, exposing SEMI(SEMI) directly to Seam #8!
		QueryOk(base_con, "CREATE TABLE r4 AS SELECT i::BIGINT AS a, (i * 3)::BIGINT AS v FROM range(1, 20) t(i)");
		QueryOk(hooked_con, "CREATE TABLE r4 AS SELECT i::BIGINT AS a, (i * 3)::BIGINT AS v FROM range(1, 20) t(i)");
		const string derived_semi_sql = "SELECT sub.a, sub.a_nz, r4.v FROM ("
		                                "  SELECT r0.a, coalesce(r0.a, 0) AS a_nz FROM (r0 JOIN r3 ON r0.c = r3.c) "
		                                "  SEMI JOIN (r1 SEMI JOIN r2 ON r1.b = r2.b) ON r0.a = r1.a"
		                                ") sub JOIN r4 ON sub.a = r4.a ORDER BY sub.a";
		auto expected_derived = QueryOk(base_con, derived_semi_sql);
		accepts->store(0);
		auto actual_derived = QueryOk(hooked_con, derived_semi_sql);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual_derived->Equals(*expected_derived, true));
	}

	SECTION("C-2-2: Cross-product combined with LEFT/RIGHT/FULL OUTER joins solves cleanly and hook catches errors") {
		// Direct Solve() on disconnected relations feeding a constrained LEFT/RIGHT outer hyperedge
		// (exercises CombineDisconnectedComponents retrying FindConnectingEdges after cross-product merge).
		{
			DistributedJoinHypergraph g_left;
			g_left.AddRelation(MakeRel(200.0, 16.0)); // 0
			g_left.AddRelation(MakeRel(100.0, 16.0)); // 1
			g_left.AddRelation(MakeRel(500.0, 16.0)); // 2
			g_left.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::LEFT, 1, 1, 0.1));
			auto plan_left = DistributedHypergraphJoinOptimizer::Solve(g_left);
			REQUIRE(plan_left.search_mode == "EXACT_DPHYP");
			RequireValidFullPlan(*plan_left.root, 3);
			REQUIRE(ContainsSubset(*plan_left.root, Bit(0) | Bit(1)));
			REQUIRE(plan_left.root->join_type == JoinType::LEFT);

			DistributedJoinHypergraph g_right;
			g_right.AddRelation(MakeRel(200.0, 16.0)); // 0
			g_right.AddRelation(MakeRel(100.0, 16.0)); // 1
			g_right.AddRelation(MakeRel(500.0, 16.0)); // 2
			g_right.AddRelation(MakeRel(50.0, 16.0));  // 3
			g_right.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::RIGHT, 1, 1, 0.1));
			g_right.AddHyperedge(MakeEdge(Bit(2), Bit(3), JoinType::INNER, 2, 2, 0.1));
			auto plan_right = DistributedHypergraphJoinOptimizer::Solve(g_right);
			REQUIRE(plan_right.search_mode == "EXACT_DPHYP");
			RequireValidFullPlan(*plan_right.root, 4);
			REQUIRE(ContainsSubset(*plan_right.root, Bit(0) | Bit(1)));
		}

		// All 4 live default-optimizer SQL queries combining CROSS JOIN with LEFT/RIGHT/FULL OUTER JOIN.
		DuckDB base_db(nullptr);
		Connection base_con(base_db);
		DuckDB hooked_db(nullptr);
		Connection hooked_con(hooked_db);
		{
			ExtensionLoader loader(*hooked_db.instance, "duckskein");
			DuckskeinExtension ext;
			ext.Load(loader);
		}
		auto setup_cross_outer = [](Connection &con) {
			QueryOk(con, "CREATE TABLE t0 AS SELECT i::BIGINT AS a FROM range(1, 6) t(i)");
			QueryOk(con, "CREATE TABLE t1 AS SELECT i::BIGINT AS a, (i * 2)::BIGINT AS b FROM range(1, 5) t(i)");
			QueryOk(con, "CREATE TABLE t2 AS SELECT (i % 7)::BIGINT AS a, ((i % 4) * 2)::BIGINT AS b, "
			             "(i * 10)::BIGINT AS c FROM range(1, 9) t(i)");
			QueryOk(con, "CREATE TABLE t3 AS SELECT (i * 10)::BIGINT AS c, (i + 100)::BIGINT AS d "
			             "FROM range(1, 7) t(i)");
			QueryOk(con, "CREATE TABLE t4 AS SELECT (i + 100)::BIGINT AS d, (i * 1000)::BIGINT AS z "
			             "FROM range(1, 6) t(i)");
		};
		setup_cross_outer(base_con);
		setup_cross_outer(hooked_con);

		auto accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions opts;
		opts.available_workers = 4;
		opts.execution_mode_override = ExecutionMode::FORCE;
		opts.on_plan_accepted = [accepts](const DPhypPlanResult &) {
			accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(opts));

		const vector<std::pair<string, bool>> queries = {
		    {"SELECT t0.a, t1.b, t2.c FROM (t0 CROSS JOIN t1) LEFT JOIN t2 ON t0.a = t2.a AND t1.b = t2.b "
		     "ORDER BY ALL",
		     true},
		    // Plain t0 LEFT JOIN (t1 CROSS JOIN t2) splits into two 2-relation regions in NativeJoinPlanningView
		    // (so hook fast-declines at min_relations_to_reorder = 3); verify exact parity AND test with +JOIN t3
		    // so the hook accepts and solves t1 CROSS JOIN t2 on the RHS of LEFT JOIN directly!
		    {"SELECT t0.a, t1.b, t2.c FROM t0 LEFT JOIN (t1 CROSS JOIN t2) ON t0.a = t1.a ORDER BY ALL", false},
		    {"SELECT t0.a, t1.b, t2.c, t3.d FROM t0 LEFT JOIN (t1 CROSS JOIN t2) ON t0.a = t1.a "
		     "JOIN t3 ON t0.a = t3.c ORDER BY ALL",
		     true},
		    {"SELECT t0.a, t1.b, t2.c, t3.d, t4.z FROM (t0 CROSS JOIN t1) "
		     "RIGHT JOIN t2 ON t0.a = t2.a AND t1.b = t2.b "
		     "JOIN t3 ON t2.c = t3.c JOIN t4 ON t3.d = t4.d ORDER BY ALL",
		     true},
		    {"SELECT t0.a, t1.b, t2.c, t3.d, t4.z FROM (t0 CROSS JOIN t1) "
		     "FULL OUTER JOIN t2 ON t0.a = t2.a "
		     "JOIN t3 ON t2.c = t3.c JOIN t4 ON t3.d = t4.d ORDER BY ALL",
		     true},
		};
		for (const auto &entry : queries) {
			INFO("C-2-2 SQL: " << entry.first);
			auto expected = QueryOk(base_con, entry.first);
			accepts->store(0);
			auto actual = QueryOk(hooked_con, entry.first);
			if (entry.second) {
				REQUIRE(accepts->load() >= 1);
			}
			REQUIRE(actual->Equals(*expected, true));
		}

		// Defensive hook catch: an unexpected exception inside the hook declines cleanly without aborting SQL.
		DuckDB err_db(nullptr);
		Connection err_con(err_db);
		setup_cross_outer(err_con);
		CoreSeam8HookOptions err_opts;
		err_opts.execution_mode_override = ExecutionMode::FORCE;
		err_opts.worker_count_provider = [](ClientContext &) -> uint64_t {
			throw std::runtime_error("simulated transient cluster telemetry error");
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*err_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(std::move(err_opts)));
		const string fallback_sql = "SELECT t0.a, t1.b, t2.c FROM t0 JOIN t1 ON t0.a = t1.a "
		                            "JOIN t2 ON t1.b = t2.b ORDER BY ALL";
		auto expected_fb = QueryOk(base_con, fallback_sql);
		auto actual_fb = QueryOk(err_con, fallback_sql);
		REQUIRE(actual_fb->Equals(*expected_fb, true));
	}

	SECTION("C-2-3a: Pure-INNER multi-relation hyperedges are never dropped in Solve(), Greedy, or live SQL") {
		// Direct Solve() on e0={0}-{2}, e1={1}-{2}, e2={0,1}-{2}: all 3 edge IDs MUST appear exactly once.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(10000.0, 32.0)); // 0
			g.AddRelation(MakeRel(5.0, 32.0));     // 1
			g.AddRelation(MakeRel(5.0, 32.0));     // 2
			g.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 1, 1, 0.1));
			g.AddHyperedge(MakeEdge(Bit(1), Bit(2), JoinType::INNER, 2, 2, 0.1));
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::INNER, 3, 3, 0.1));

			auto exact = DistributedHypergraphJoinOptimizer::Solve(g);
			REQUIRE(exact.search_mode == "EXACT_DPHYP");
			RequireValidFullPlan(*exact.root, 3);
			vector<uint32_t> exact_edges;
			collect_applied_edges(*exact.root, exact_edges);
			std::sort(exact_edges.begin(), exact_edges.end());
			REQUIRE(exact_edges == vector<uint32_t> {0, 1, 2});

			DistributedJoinOrderConfig greedy_cfg;
			greedy_cfg.max_dp_relations = 2;
			auto greedy = DistributedHypergraphJoinOptimizer::Solve(g, greedy_cfg);
			REQUIRE(greedy.search_mode == "GREEDY_FALLBACK");
			RequireValidFullPlan(*greedy.root, 3);
			vector<uint32_t> greedy_edges;
			collect_applied_edges(*greedy.root, greedy_edges);
			std::sort(greedy_edges.begin(), greedy_edges.end());
			REQUIRE(greedy_edges == vector<uint32_t> {0, 1, 2});

			// Multi-relation pure-INNER hyperedge without any binary edge on R1: e0={0}-{2}, e1={0,1}-{2}.
			DistributedJoinHypergraph g_only_he;
			g_only_he.AddRelation(MakeRel(1000.0, 32.0)); // 0
			g_only_he.AddRelation(MakeRel(10.0, 32.0));   // 1
			g_only_he.AddRelation(MakeRel(20.0, 32.0));   // 2
			g_only_he.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 1, 1, 0.1));
			g_only_he.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::INNER, 0, 0, 0.1, false));
			auto he_res = DistributedHypergraphJoinOptimizer::Solve(g_only_he);
			REQUIRE(he_res.search_mode == "EXACT_DPHYP");
			RequireValidFullPlan(*he_res.root, 3);
			vector<uint32_t> he_edges;
			collect_applied_edges(*he_res.root, he_edges);
			std::sort(he_edges.begin(), he_edges.end());
			REQUIRE(he_edges == vector<uint32_t> {0, 1});
		}

		// Live SQL: t0(10000) JOIN t1(5) ON t0.k1=t1.k1 JOIN t2(5) ON t1.k2=t2.k2 AND (t0.a+t1.b)=t2.c.
		DuckDB base_db(nullptr);
		Connection base_con(base_db);
		DuckDB hooked_db(nullptr);
		Connection hooked_con(hooked_db);
		{
			ExtensionLoader loader(*hooked_db.instance, "duckskein");
			DuckskeinExtension ext;
			ext.Load(loader);
		}
		auto setup_hyper_tables = [](Connection &con) {
			QueryOk(con, "CREATE TABLE ht0 AS SELECT i::BIGINT AS id, (i % 5)::BIGINT AS k1, "
			             "(i % 7)::BIGINT AS a FROM range(10000) t(i)");
			QueryOk(con, "CREATE TABLE ht1 AS SELECT i::BIGINT AS k1, i::BIGINT AS k2, "
			             "(i * 2)::BIGINT AS b FROM range(5) t(i)");
			QueryOk(con, "CREATE TABLE ht2 AS SELECT i::BIGINT AS k2, (i * 2 + 3)::BIGINT AS c FROM range(5) t(i)");
		};
		setup_hyper_tables(base_con);
		setup_hyper_tables(hooked_con);

		auto accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions opts;
		opts.available_workers = 4;
		opts.execution_mode_override = ExecutionMode::FORCE;
		opts.on_plan_accepted = [accepts](const DPhypPlanResult &) {
			accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(opts));

		const string hyper_sql = "SELECT count(*), sum(ht0.id) FROM ht0 "
		                         "JOIN ht1 ON ht0.k1 = ht1.k1 "
		                         "JOIN ht2 ON ht1.k2 = ht2.k2 AND (ht0.a + ht1.b) = ht2.c";
		auto expected = QueryOk(base_con, hyper_sql);
		accepts->store(0);
		auto actual = QueryOk(hooked_con, hyper_sql);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual->Equals(*expected, true));

		// Pure cross-product + multi-relation predicate (no binary join condition between ht0 and ht1).
		const string cross_hyper_sql = "SELECT count(*), sum(ht0.a) FROM (SELECT * FROM ht0 WHERE id < 200) ht0 "
		                               "CROSS JOIN ht1 JOIN ht2 ON (ht0.a + ht1.b) = ht2.c";
		auto expected_ch = QueryOk(base_con, cross_hyper_sql);
		accepts->store(0);
		auto actual_ch = QueryOk(hooked_con, cross_hyper_sql);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual_ch->Equals(*expected_ch, true));

		// Top LogicalFilter over INNER join with non-comparison condition (exercises decline_and_recurse on
		// region.top_filter != nullptr in general branch, then reorders the inner 3-way join beneath the filter).
		QueryOk(hooked_con, "SET disabled_optimizers = 'filter_pushdown'");
		const string non_cmp_inner_sql = "SELECT count(*) FROM ht0 JOIN ht1 ON ht0.k1 = ht1.k1 AND (ht0.a + ht1.b > 2) "
		                                 "JOIN ht2 ON ht1.k2 = ht2.k2 WHERE ht0.id < 500";
		auto expected_nc = QueryOk(base_con, non_cmp_inner_sql);
		accepts->store(0);
		auto actual_nc = QueryOk(hooked_con, non_cmp_inner_sql);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual_nc->Equals(*expected_nc, true));
		QueryOk(hooked_con, "RESET disabled_optimizers");
	}

	SECTION("C-2-3b: Transactional Phase 2 rollback and missing child recursion") {
		DuckDB base_db(nullptr);
		Connection base_con(base_db);
		DuckDB hooked_db(nullptr);
		Connection hooked_con(hooked_db);
		{
			ExtensionLoader loader(*hooked_db.instance, "duckskein");
			DuckskeinExtension ext;
			ext.Load(loader);
		}
		auto setup_trans_tables = [](Connection &con) {
			QueryOk(con, "CREATE TABLE u0 AS SELECT i::BIGINT AS id, (i % 5)::BIGINT AS k1, "
			             "(i % 7)::BIGINT AS a FROM range(5000) t(i)");
			QueryOk(con, "CREATE TABLE u1 AS SELECT i::BIGINT AS k1, i::BIGINT AS k2, "
			             "(i * 2)::BIGINT AS b FROM range(5) t(i)");
			QueryOk(con, "CREATE TABLE u2 AS SELECT i::BIGINT AS k2, (i * 2 + 3)::BIGINT AS c FROM range(5) t(i)");
			QueryOk(con, "CREATE TABLE tiny1 AS SELECT 1::BIGINT AS id, 10::BIGINT AS v");
		};
		setup_trans_tables(base_con);
		setup_trans_tables(hooked_con);

		auto accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions opts;
		opts.available_workers = 4;
		opts.execution_mode_override = ExecutionMode::FORCE;
		opts.on_plan_accepted = [accepts](const DPhypPlanResult &) {
			accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(opts));

		// Repro 1: UNION ALL of normal 3-way INNER join + 3-way join with (u0.a + u1.b) = u2.c.
		const string union_sql = "SELECT u0.id, u2.c FROM u0 JOIN u1 ON u0.k1 = u1.k1 "
		                         "JOIN u2 ON u1.k2 = u2.k2 WHERE u0.id < 50 "
		                         "UNION ALL "
		                         "SELECT u0.id, u2.c FROM u0 JOIN u1 ON u0.k1 = u1.k1 "
		                         "JOIN u2 ON u1.k2 = u2.k2 AND (u0.a + u1.b) = u2.c WHERE u0.id < 50 "
		                         "ORDER BY ALL";
		auto expected_union = QueryOk(base_con, union_sql);
		accepts->store(0);
		auto actual_union = QueryOk(hooked_con, union_sql);
		REQUIRE(accepts->load() >= 2);
		REQUIRE(actual_union->Equals(*expected_union, true));

		// Repro 2: Nested 3-way subquery leaf under outer (sub.a + u1.b) = u2.c.
		const string nested_sql = "SELECT sub.k1, u2.c, count(*) AS cnt FROM ("
		                          "  SELECT u0.k1, sum(u0.a) % 7 AS a FROM u0 "
		                          "  JOIN u1 ON u0.k1 = u1.k1 JOIN u2 ON u1.k2 = u2.k2 GROUP BY u0.k1"
		                          ") sub "
		                          "JOIN u1 ON sub.k1 = u1.k1 "
		                          "JOIN u2 ON u1.k2 = u2.k2 AND (sub.a + u1.b) = u2.c "
		                          "GROUP BY sub.k1, u2.c ORDER BY ALL";
		auto expected_nested = QueryOk(base_con, nested_sql);
		accepts->store(0);
		auto actual_nested = QueryOk(hooked_con, nested_sql);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual_nested->Equals(*expected_nested, true));

		// Repro 3: 65-way outer join wrapping a 3-way inner subquery (ExtractJoinTreeStructure returns false at >64
		// leaves, MUST still recurse into children so the inner 3-way subquery is reordered!).
		string sql_65 = "SELECT sub.k1, t0.v FROM ("
		                "  SELECT u0.k1, count(*) AS cnt FROM u0 JOIN u1 ON u0.k1 = u1.k1 "
		                "  JOIN u2 ON u1.k2 = u2.k2 GROUP BY u0.k1"
		                ") sub ";
		for (idx_t i = 0; i < 65; i++) {
			sql_65 += "JOIN tiny1 AS t" + std::to_string(i) + " ON sub.k1 = t" + std::to_string(i) + ".id ";
		}
		sql_65 += "ORDER BY sub.k1";
		auto expected_65 = QueryOk(base_con, sql_65);
		accepts->store(0);
		auto actual_65 = QueryOk(hooked_con, sql_65);
		REQUIRE(accepts->load() >= 1);
		REQUIRE(actual_65->Equals(*expected_65, true));

		// Direct transactional rollback test: UNION of a valid 3-way INNER branch + a 3-way LEFT branch whose
		// comparison condition is mutated to have a constant RHS (forcing Phase 2 failure after branch 0 accepted).
		// Without transactional rollback, branch 1 leaves nullptr children in plan_copy and crashes
		// ResolveOperatorTypes.
		QueryOk(hooked_con, "CREATE TABLE u_mid AS SELECT i::BIGINT AS k1, (i * 3)::BIGINT AS m "
		                    "FROM range(1000) t(i)");
		hooked_con.context->RunFunctionInTransaction([&]() {
			Parser parser_ok(*hooked_con.context);
			parser_ok.ParseQuery("SELECT u0.id FROM u0 JOIN u1 ON u0.k1 = u1.k1 JOIN u2 ON u1.k2 = u2.k2");
			Planner p_ok(*hooked_con.context);
			p_ok.CreatePlan(std::move(parser_ok.statements[0]));
			Parser parser_fail(*hooked_con.context);
			parser_fail.ParseQuery("SELECT u0.id FROM u0 LEFT JOIN u1 ON u0.k1 = u1.k1 JOIN u2 ON u0.k1 = u2.k2");
			Planner p_fail(*hooked_con.context);
			p_fail.CreatePlan(std::move(parser_fail.statements[0]));

			// Mutate the top LEFT/INNER join condition in p_fail to a constant RHS so Phase 2 OrientConditionsForSplit
			// fails cleanly while Phase 1 PopulateTreeNodeMetadata succeeds.
			auto *fail_join = p_fail.plan->children[0].get();
			REQUIRE(fail_join->type == LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
			auto &fail_left = fail_join->children[0]->Cast<LogicalComparisonJoin>();
			REQUIRE(fail_left.join_type == JoinType::LEFT);
			REQUIRE(!fail_left.conditions.empty());
			fail_left.conditions[0].RightReference() = make_uniq<BoundConstantExpression>(Value::BIGINT(1));

			auto union_root =
			    make_uniq<LogicalSetOperation>(TableIndex(9999), idx_t(1), std::move(p_ok.plan), std::move(p_fail.plan),
			                                   LogicalOperatorType::LOGICAL_UNION, true, true);
			NativeJoinPlanningView view;
			view.root = union_root.get();
			NativeReorderableRegion dummy_region;
			dummy_region.is_reorderable = true;
			dummy_region.relations.resize(3);
			view.regions.push_back(std::move(dummy_region));

			CoreSeam8HookOptions direct_opts;
			direct_opts.available_workers = 4;
			direct_opts.execution_mode_override = ExecutionMode::FORCE;
			auto hook = BuildCoreSeam8JoinOrderHook(direct_opts);
			auto binder = Binder::CreateBinder(*hooked_con.context);
			Optimizer opt(*binder, *hooked_con.context);
			auto res = hook(*hooked_con.context, opt, view);
			REQUIRE(res.accepted);
			REQUIRE(res.replacement_plan != nullptr);
			// Verify ZERO null child pointers anywhere in the returned plan after branch 1 rolled back.
			std::function<void(const LogicalOperator &)> check_no_nulls = [&](const LogicalOperator &op) {
				for (const auto &ch : op.children) {
					REQUIRE(ch != nullptr);
					check_no_nulls(*ch);
				}
			};
			check_no_nulls(*res.replacement_plan);

			// Also test root LogicalComparisonJoin without parent projection (!parent_slot && new_bindings !=
			// old_bindings), verifying clean rollback + Decline().
			Parser parser_root(*hooked_con.context);
			parser_root.ParseQuery("SELECT u2.c, u_mid.m, u0.id FROM u2 "
			                       "JOIN u_mid ON u2.k2 = u_mid.k1 JOIN u0 ON u_mid.k1 = u0.k1");
			Planner p_root(*hooked_con.context);
			p_root.CreatePlan(std::move(parser_root.statements[0]));
			auto bare_join_root = std::move(p_root.plan->children[0]);
			auto root_view = NativeJoinPlanningView::Build(*hooked_con.context, *bare_join_root);
			auto root_res = hook(*hooked_con.context, opt, root_view);
			REQUIRE_FALSE(root_res.accepted);
			check_no_nulls(*bare_join_root);
		});
	}

	SECTION("C-2-4: JoinType::MARK never selects HASH_REPARTITION or hash-CO_LOCATED") {
		// 32 MB x 32 MB PARTITIONED MARK equality join: must use BROADCAST_RIGHT (or GATHER), never HASH_REPARTITION.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(1000000.0, 32.0)); // 32 MB
			g.AddRelation(MakeRel(1000000.0, 32.0)); // 32 MB
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::MARK, 1, 1, 0.1));
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g, cfg);
			REQUIRE(plan.root->strategy != DistributedJoinStrategy::HASH_REPARTITION);
			REQUIRE(plan.root->strategy != DistributedJoinStrategy::CO_LOCATED);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::BROADCAST_RIGHT);
		}
		// Pre-aligned HASH_PARTITIONED(1) x HASH_PARTITIONED(1) MARK equality join: still must NOT use hash-CO_LOCATED!
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(1000000.0, 32.0, false, 0.0, false, 1));
			g.AddRelation(MakeRel(1000000.0, 32.0, false, 0.0, false, 1));
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::MARK, 1, 1, 0.1));
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g, cfg);
			REQUIRE(plan.root->strategy != DistributedJoinStrategy::CO_LOCATED);
			REQUIRE(plan.root->strategy != DistributedJoinStrategy::HASH_REPARTITION);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::BROADCAST_RIGHT);
		}
		// REPLICATED x REPLICATED MARK join can still execute locally as CO_LOCATED (0 bytes).
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(1000.0, 32.0, true));
			g.AddRelation(MakeRel(1000.0, 32.0, true));
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::MARK, 1, 1, 0.1));
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::CO_LOCATED);
			REQUIRE(plan.total_network_bytes == 0.0);
		}
	}

	SECTION("C-2-5: Constrained FULL OUTER star (N=26) obeys tight DP budget without O(2^d) blowup") {
		// Hub R1 connected to R2..R25 via constrained FULL OUTER edges requiring R0, plus R0 LEFT R1.
		// Before fixing EnumerateCsgRec/EnumerateCmpRec step budgets, EnumerateCsgRec(R1) spins 2^24 iterations
		// with csg_cmp_pairs_evaluated == 0 even when max_csg_cmp_pairs = 1, max_dp_pairs = 1.
		DistributedJoinHypergraph star26;
		for (uint32_t i = 0; i < 26; i++) {
			star26.AddRelation(MakeRel(1000.0 + static_cast<double>(i) * 10.0, 32.0));
		}
		star26.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::LEFT, 1, 1, 0.1));
		for (uint32_t i = 2; i < 26; i++) {
			Hyperedge e = MakeEdge(Bit(1), Bit(i), JoinType::OUTER, i, i, 0.1);
			e.conflict_rules.push_back({Bit(1), Bit(0) | Bit(1)});
			star26.AddHyperedge(std::move(e));
		}

		DistributedJoinOrderConfig cfg;
		cfg.max_dp_relations = 32;
		cfg.max_csg_cmp_pairs = 1;
		cfg.max_dp_pairs = 1;

		const auto t0 = std::chrono::steady_clock::now();
		auto res = DistributedHypergraphJoinOptimizer::Solve(star26, cfg);
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
		REQUIRE(res.search_mode == "GREEDY_FALLBACK");
		REQUIRE(res.used_greedy_fallback);
		REQUIRE(res.budget_exceeded);
		RequireValidFullPlan(*res.root, 26);
		INFO("Constrained N=26 star elapsed_ms = " << elapsed_ms);
		REQUIRE(elapsed_ms < 5);

		// Sweep tight budgets across a 4-clique to exercise budget termination in EmitCsg, EnumerateCmpRec, and
		// EnumerateCsgRec.
		DistributedJoinHypergraph k4_budget;
		for (uint32_t i = 0; i < 4; i++) {
			k4_budget.AddRelation(MakeRel(1000.0 * static_cast<double>(i + 1), 32.0));
		}
		uint32_t k_id = 1;
		for (uint32_t i = 0; i < 4; i++) {
			for (uint32_t j = i + 1; j < 4; j++) {
				k4_budget.AddHyperedge(MakeEdge(Bit(i), Bit(j), JoinType::INNER, k_id, k_id, 0.1));
				k_id++;
			}
		}
		for (uint64_t lim = 1; lim <= 12; lim++) {
			DistributedJoinOrderConfig tight;
			tight.max_csg_cmp_pairs = lim;
			auto r = DistributedHypergraphJoinOptimizer::Solve(k4_budget, tight);
			REQUIRE(r.budget_exceeded);
			REQUIRE(r.search_mode == "GREEDY_FALLBACK");
			RequireValidFullPlan(*r.root, 4);
		}
	}

	SECTION("C-2-6: broadcast_threshold_bytes is validated and enforced in EvaluateJoinStep") {
		DistributedJoinOrderConfig zero_cfg;
		zero_cfg.broadcast_threshold_bytes = 0;
		REQUIRE_THROWS_WITH(zero_cfg.Validate(), Catch::Matchers::Contains("INVALID_BROADCAST_THRESHOLD"));

		// Equi-join 10 GB x 100 MB with broadcast_threshold_bytes = 1024 -> must choose HASH_REPARTITION.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(100000000.0, 100.0)); // 10 GB
			g.AddRelation(MakeRel(1000000.0, 100.0));   // 100 MB
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 1e-6));
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			cfg.broadcast_threshold_bytes = 1024;
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g, cfg);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::HASH_REPARTITION);
		}
		// Symmetric BROADCAST_LEFT gate: 100 MB x 10 GB RIGHT equi-join with broadcast_threshold_bytes = 1024.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(1000000.0, 100.0));   // 100 MB
			g.AddRelation(MakeRel(100000000.0, 100.0)); // 10 GB
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::RIGHT, 1, 1, 1e-6));
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			cfg.broadcast_threshold_bytes = 1024;
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g, cfg);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::HASH_REPARTITION);
		}
		// Non-equi join 10 GB x 100 MB with broadcast_threshold_bytes = 1024 -> must fall back to COORDINATOR_GATHER.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(100000000.0, 100.0)); // 10 GB
			g.AddRelation(MakeRel(1000000.0, 100.0));   // 100 MB
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 0, 0, 1e-3, false));
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			cfg.broadcast_threshold_bytes = 1024;
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g, cfg);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::COORDINATOR_GATHER);
		}
		// MARK join 10 GB x 100 MB with broadcast_threshold_bytes = 1024 -> must fall back to COORDINATOR_GATHER.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(100000000.0, 100.0)); // 10 GB
			g.AddRelation(MakeRel(1000000.0, 100.0));   // 100 MB
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::MARK, 1, 1, 1e-6));
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			cfg.broadcast_threshold_bytes = 1024;
			auto plan = DistributedHypergraphJoinOptimizer::Solve(g, cfg);
			REQUIRE(plan.root->strategy == DistributedJoinStrategy::COORDINATOR_GATHER);
		}
	}
}

TEST_CASE("DPhyp deep review hardening regressions (M3-3 through M3-7)",
          "[duckskein][optimizer][hypergraph][hardening]") {
	SECTION("M3-3: EmitOrientation binds frontier references safely across dp_table rehashes on dense cliques") {
		// K6 and K7 cliques with distinct join keys trigger many unordered_map rehashes inside EmitOrientation.
		for (uint32_t n : {6U, 7U}) {
			DistributedJoinHypergraph clique;
			for (uint32_t i = 0; i < n; i++) {
				clique.AddRelation(MakeRel(10000.0 * static_cast<double>(i + 1), 32.0 + static_cast<double>(i * 8)));
			}
			uint32_t key_id = 1;
			for (uint32_t i = 0; i < n; i++) {
				for (uint32_t j = i + 1; j < n; j++) {
					clique.AddHyperedge(MakeEdge(Bit(i), Bit(j), JoinType::INNER, key_id, key_id, 0.05));
					key_id++;
				}
			}
			DistributedJoinOrderConfig cfg;
			cfg.worker_count = 4;
			cfg.max_csg_cmp_pairs = 50000;
			cfg.max_dp_pairs = 500000;
			auto res = DistributedHypergraphJoinOptimizer::Solve(clique, cfg);
			REQUIRE(res.search_mode == "EXACT_DPHYP");
			REQUIRE_FALSE(res.used_greedy_fallback);
			RequireValidFullPlan(*res.root, n);
			REQUIRE(std::isfinite(res.total_cost));
			if (n == 6U) {
				// Closed-form K6 csg-cmp count: (3^6 - 2^7 + 1) / 2 = 301.
				REQUIRE(res.csg_cmp_pairs_evaluated == 301ULL);
			}
		}
	}

	SECTION("M3-4: CrossProductPreservesConstraints prevents trapping distinct edges onto one split") {
		auto verify_all_solvers = [](const DistributedJoinHypergraph &g, uint32_t n) {
			auto exact = DistributedHypergraphJoinOptimizer::Solve(g);
			REQUIRE(exact.search_mode == "EXACT_DPHYP");
			RequireValidFullPlan(*exact.root, n);

			DistributedJoinOrderConfig greedy_cfg;
			greedy_cfg.max_dp_relations = 2;
			auto greedy = DistributedHypergraphJoinOptimizer::Solve(g, greedy_cfg);
			REQUIRE(greedy.search_mode == "GREEDY_FALLBACK");
			RequireValidFullPlan(*greedy.root, n);

			auto cmp = DistributedHypergraphJoinOptimizer::CompareWithSingleNodeOrder(g);
			RequireValidFullPlan(*cmp.single_node_plan, n);
		};

		// Case 1: {0,1} LEFT {2} and {0,1} LEFT {3} where {2} and {3} are tiny and {0}, {1} are large.
		// Merging {2} x {3} first would trap both LEFT edges into FindConnectingEdges({0,1}, {2,3}).
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(10000.0, 64.0)); // 0 (large)
			g.AddRelation(MakeRel(10000.0, 64.0)); // 1 (large)
			g.AddRelation(MakeRel(2.0, 16.0));     // 2 (tiny)
			g.AddRelation(MakeRel(2.0, 16.0));     // 3 (tiny)
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::LEFT, 1, 1, 0.1));
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(3), JoinType::LEFT, 2, 2, 0.1));
			verify_all_solvers(g, 4);
		}

		// Case 2: Mixed non-INNER + INNER sharing {0,1}: {0,1} LEFT {2} and {0,1} INNER {3}.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(10000.0, 64.0)); // 0
			g.AddRelation(MakeRel(10000.0, 64.0)); // 1
			g.AddRelation(MakeRel(2.0, 16.0));     // 2
			g.AddRelation(MakeRel(2.0, 16.0));     // 3
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::LEFT, 1, 1, 0.1));
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(3), JoinType::INNER, 2, 2, 0.1));
			verify_all_solvers(g, 4);
		}

		// Case 3: Disjoint opposite sides connected via an existing component {0,1}:
		// {0} INNER {1}, {0,4} LEFT {2}, {1,5} LEFT {3} with tiny {2} and {3}.
		{
			DistributedJoinHypergraph g;
			g.AddRelation(MakeRel(5000.0, 32.0)); // 0
			g.AddRelation(MakeRel(5000.0, 32.0)); // 1
			g.AddRelation(MakeRel(2.0, 16.0));    // 2 (tiny)
			g.AddRelation(MakeRel(2.0, 16.0));    // 3 (tiny)
			g.AddRelation(MakeRel(5000.0, 32.0)); // 4
			g.AddRelation(MakeRel(5000.0, 32.0)); // 5
			g.AddHyperedge(MakeEdge(Bit(0), Bit(1), JoinType::INNER, 1, 1, 0.1));
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(4), Bit(2), JoinType::LEFT, 2, 2, 0.1));
			g.AddHyperedge(MakeEdge(Bit(1) | Bit(5), Bit(3), JoinType::LEFT, 3, 3, 0.1));
			verify_all_solvers(g, 6);
		}
	}

	SECTION("M3-5: Declined sibling and parent regions receive native JoinOrderOptimizer when Seam #8 accepts") {
		DuckDB base_db(nullptr);
		Connection base_con(base_db);
		SetupMultiWayTestTables(base_con);

		DuckDB hooked_db(nullptr);
		Connection hooked_con(hooked_db);
		{
			ExtensionLoader loader(*hooked_db.instance, "duckskein");
			DuckskeinExtension ext;
			ext.Load(loader);
		}
		SetupMultiWayTestTables(hooked_con);

		auto accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions opts;
		opts.available_workers = 4;
		opts.min_relations_to_reorder = 3;
		opts.execution_mode_override = ExecutionMode::FORCE;
		opts.on_plan_accepted = [accepts](const DPhypPlanResult &) {
			accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(opts));

		auto has_phys_op = [](const PhysicalOperator &root, PhysicalOperatorType target) {
			std::function<bool(const PhysicalOperator &)> walk = [&](const PhysicalOperator &op) {
				if (op.type == target) {
					return true;
				}
				for (const auto &ch : op.children) {
					if (walk(ch.get())) {
						return true;
					}
				}
				return false;
			};
			return walk(root);
		};

		auto verify_query = [&](const string &sql, bool require_no_cross_product) {
			INFO("M3-5 SQL: " << sql);
			auto expected = QueryOk(base_con, sql);
			accepts->store(0);
			auto actual = QueryOk(hooked_con, sql);
			REQUIRE(accepts->load() >= 1);
			REQUIRE(actual->Equals(*expected, true));

			if (require_no_cross_product) {
				hooked_con.context->RunFunctionInTransaction([&]() {
					Parser parser(*hooked_con.context);
					parser.ParseQuery(sql);
					REQUIRE(parser.statements.size() == 1);
					Planner planner(*hooked_con.context);
					planner.CreatePlan(std::move(parser.statements[0]));
					Optimizer optimizer(*planner.binder, *hooked_con.context);
					auto logical = optimizer.Optimize(std::move(planner.plan));
					PhysicalPlanGenerator generator(*hooked_con.context);
					auto phys = generator.Plan(std::move(logical));
					REQUIRE(phys != nullptr);
					REQUIRE(has_phys_op(phys->Root(), PhysicalOperatorType::HASH_JOIN));
					REQUIRE_FALSE(has_phys_op(phys->Root(), PhysicalOperatorType::CROSS_PRODUCT));
				});
			}
		};

		// 1. Sibling 2-table simplified FULL OUTER JOIN (Filter over CrossProduct) in UNION ALL with a 3-way join:
		//    must be optimized into PhysicalHashJoin (ZERO PhysicalCrossProduct!).
		verify_query("SELECT fact.id, tiny_dim.z FROM fact "
		             "JOIN big_dim ON fact.b_id = big_dim.id "
		             "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		             "UNION ALL "
		             "SELECT small_dim.id, tiny_dim.z FROM small_dim "
		             "FULL OUTER JOIN tiny_dim ON true "
		             "WHERE small_dim.t_id = tiny_dim.id "
		             "ORDER BY ALL",
		             /*require_no_cross_product=*/true);

		// 2. Parent 2-table simplified FULL OUTER JOIN wrapping a subquery containing a 3-way DPhyp join:
		//    both the inner 3-way DPhyp region AND the outer 2-table simplified join become PhysicalHashJoin.
		verify_query("SELECT sub.s_id, small_dim.s_val, sub.total_v FROM ("
		             "  SELECT fact.s_id, sum(fact.v + big_dim.w + tiny_dim.z) AS total_v "
		             "  FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		             "  JOIN tiny_dim ON fact.t_id = tiny_dim.id GROUP BY fact.s_id"
		             ") sub "
		             "FULL OUTER JOIN small_dim ON true "
		             "WHERE sub.s_id = small_dim.id "
		             "ORDER BY ALL",
		             /*require_no_cross_product=*/true);

		// 3. Materialized CTE with 3-way DPhyp join consumed by declined 2-table simplified FULL OUTER JOIN.
		verify_query("WITH cte AS MATERIALIZED ("
		             "  SELECT fact.id, fact.s_id, big_dim.w + tiny_dim.z AS score "
		             "  FROM fact JOIN big_dim ON fact.b_id = big_dim.id "
		             "  JOIN tiny_dim ON fact.t_id = tiny_dim.id"
		             ") "
		             "SELECT cte.id, small_dim.s_val, cte.score FROM cte "
		             "FULL OUTER JOIN small_dim ON true "
		             "WHERE cte.s_id = small_dim.id "
		             "ORDER BY ALL",
		             /*require_no_cross_product=*/true);

		// 4. Materialized CTE with declined 2-table simplified FULL OUTER JOIN consumed by 3-way DPhyp join.
		verify_query("WITH cte AS MATERIALIZED ("
		             "  SELECT small_dim.id, small_dim.s_val, tiny_dim.z "
		             "  FROM small_dim FULL OUTER JOIN tiny_dim ON true "
		             "  WHERE small_dim.t_id = tiny_dim.id"
		             ") "
		             "SELECT fact.id, big_dim.w, cte.s_val FROM fact "
		             "JOIN big_dim ON fact.b_id = big_dim.id "
		             "JOIN cte ON fact.s_id = cte.id "
		             "ORDER BY ALL",
		             /*require_no_cross_product=*/true);

		// 5. Correlated subquery (LOGICAL_DELIM_JOIN) combined with a 3-way DPhyp join and 2-table inner join.
		verify_query("SELECT fact.id, big_dim.w, tiny_dim.z FROM fact "
		             "JOIN big_dim ON fact.b_id = big_dim.id "
		             "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		             "WHERE fact.v > ("
		             "  SELECT coalesce(min(small_dim.s_val), -1) FROM small_dim "
		             "  FULL OUTER JOIN mid_dim ON true "
		             "  WHERE small_dim.id = mid_dim.s_id AND small_dim.t_id = fact.t_id"
		             ") "
		             "ORDER BY ALL",
		             /*require_no_cross_product=*/true);

		// 6. Declined sibling MARK join (OR EXISTS) in UNION ALL with a 3-way DPhyp join.
		verify_query("SELECT fact.id FROM fact "
		             "JOIN big_dim ON fact.b_id = big_dim.id "
		             "JOIN tiny_dim ON fact.t_id = tiny_dim.id "
		             "UNION ALL "
		             "SELECT mid_dim.id FROM mid_dim "
		             "WHERE mid_dim.id < 10 OR EXISTS (SELECT 1 FROM small_dim WHERE small_dim.id = mid_dim.s_id) "
		             "ORDER BY ALL",
		             /*require_no_cross_product=*/false);
	}

	SECTION("M3-6: Recurring CTE references are rejected under RIGHT and FULL OUTER joins on both sides") {
		DuckDB base_db(nullptr);
		Connection base_con(base_db);
		SetupMultiWayTestTables(base_con);

		DuckDB hooked_db(nullptr);
		Connection hooked_con(hooked_db);
		{
			ExtensionLoader loader(*hooked_db.instance, "duckskein");
			DuckskeinExtension ext;
			ext.Load(loader);
		}
		SetupMultiWayTestTables(hooked_con);

		auto accepts = make_shared_ptr<std::atomic<idx_t>>(0);
		CoreSeam8HookOptions opts;
		opts.available_workers = 4;
		opts.min_relations_to_reorder = 3;
		opts.execution_mode_override = ExecutionMode::FORCE;
		opts.on_plan_accepted = [accepts](const DPhypPlanResult &) {
			accepts->fetch_add(1);
		};
		DistributedOptimizer::InstallJoinOrderHook(DBConfig::GetConfig(*hooked_db.instance),
		                                           BuildCoreSeam8JoinOrderHook(opts));

		// Live SQL with WITH RECURSIVE ... USING KEY (which creates is_recurring = true LogicalCTERef) joined via
		// RIGHT JOIN and FULL OUTER JOIN.
		const vector<string> recurring_queries = {
		    "WITH RECURSIVE r(k, v) USING KEY (k) AS ("
		    "  SELECT 0::BIGINT, 1::BIGINT "
		    "  UNION "
		    "  SELECT r.k + 1, coalesce(rec.v, 0) + 1 FROM r "
		    "  RIGHT JOIN recurring.r AS rec ON r.k = rec.k "
		    "  WHERE r.k < 3"
		    ") SELECT k, v FROM r ORDER BY k",
		    "WITH RECURSIVE r(k, v) USING KEY (k) AS ("
		    "  SELECT 0::BIGINT, 1::BIGINT "
		    "  UNION "
		    "  SELECT coalesce(r.k, rec.k) + 1, coalesce(rec.v, 0) + 1 FROM r "
		    "  FULL OUTER JOIN recurring.r AS rec ON r.k = rec.k "
		    "  WHERE coalesce(r.k, rec.k) < 3"
		    ") SELECT k, v FROM r ORDER BY k",
		};
		for (const auto &sql : recurring_queries) {
			INFO("M3-6 SQL: " << sql);
			auto expected = QueryOk(base_con, sql);
			auto actual = QueryOk(hooked_con, sql);
			REQUIRE(actual->Equals(*expected, true));
		}

		// Direct Core Seam #8 test verifying RIGHT and OUTER joins with is_recurring = true on children[0] OR
		// children[1] are never extracted/reordered by DPhyp.
		hooked_con.context->RunFunctionInTransaction([&]() {
			auto hook = BuildCoreSeam8JoinOrderHook(opts);
			auto binder = Binder::CreateBinder(*hooked_con.context);
			Optimizer opt(*binder, *hooked_con.context);

			for (JoinType jt : {JoinType::RIGHT, JoinType::OUTER}) {
				for (bool recurring_on_left : {true, false}) {
					Parser parser(*hooked_con.context);
					parser.ParseQuery("SELECT small_dim.id, tiny_dim.id FROM small_dim "
					                  "JOIN tiny_dim ON small_dim.t_id = tiny_dim.id");
					Planner planner(*hooked_con.context);
					planner.CreatePlan(std::move(parser.statements[0]));
					auto inner_join = std::move(planner.plan->children[0]);
					auto inner_bindings = inner_join->GetColumnBindings();
					REQUIRE(!inner_bindings.empty());

					auto cte_ref = make_uniq<LogicalCTERef>(TableIndex(777), TableIndex(778),
					                                        vector<LogicalType> {LogicalType::BIGINT},
					                                        vector<Identifier> {Identifier("k")},
					                                        /*is_recurring=*/true);
					auto top_join = make_uniq<LogicalComparisonJoin>(jt);
					auto lhs_expr = make_uniq<BoundColumnRefExpression>(
					    LogicalType::BIGINT,
					    recurring_on_left ? ColumnBinding(TableIndex(777), ProjectionIndex(0)) : inner_bindings[0]);
					auto rhs_expr = make_uniq<BoundColumnRefExpression>(
					    LogicalType::BIGINT,
					    recurring_on_left ? inner_bindings[0] : ColumnBinding(TableIndex(777), ProjectionIndex(0)));
					top_join->conditions.emplace_back(std::move(lhs_expr), std::move(rhs_expr),
					                                  ExpressionType::COMPARE_EQUAL);
					if (recurring_on_left) {
						top_join->children.push_back(std::move(cte_ref));
						top_join->children.push_back(std::move(inner_join));
					} else {
						top_join->children.push_back(std::move(inner_join));
						top_join->children.push_back(std::move(cte_ref));
					}

					vector<unique_ptr<Expression>> proj_exprs;
					proj_exprs.push_back(make_uniq<BoundColumnRefExpression>(LogicalType::BIGINT, inner_bindings[0]));
					auto proj = make_uniq<LogicalProjection>(TableIndex(779), std::move(proj_exprs));
					proj->children.push_back(std::move(top_join));

					NativeJoinPlanningView view;
					view.root = proj.get();
					NativeReorderableRegion dummy_region;
					dummy_region.is_reorderable = true;
					dummy_region.relations.resize(3);
					view.regions.push_back(std::move(dummy_region));

					accepts->store(0);
					auto res = hook(*hooked_con.context, opt, view);
					REQUIRE_FALSE(res.accepted);
					REQUIRE(accepts->load() == 0);
				}
			}
		});
	}

	SECTION("M3-7: IsConnectedSubset matches CanReorderEdge for unconstrained pure-INNER multi-relation hyperedges") {
		// 3-relation unconstrained pure-INNER hyperedge {0,1}-{2} + binary edge {0}-{2}:
		// {0,2} and {1} satisfy CanReorderEdge -> {0,1,2} is connected.
		{
			DistributedJoinHypergraph g;
			for (uint32_t i = 0; i < 3; i++) {
				g.AddRelation(MakeRel(100.0));
			}
			g.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 1, 1, 0.1));
			g.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::INNER, 0, 0, 0.1, false));

			REQUIRE(g.IsConnectedSubset(Bit(0) | Bit(2)));
			REQUIRE_FALSE(g.IsConnectedSubset(Bit(0) | Bit(1)));
			REQUIRE_FALSE(g.IsConnectedSubset(Bit(1) | Bit(2)));
			REQUIRE(g.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2)));
		}

		// 4-relation unconstrained pure-INNER hyperedge {0,1}-{2,3} + {0}-{2} + {1}-{3}:
		// components {0,2} and {1,3} together cover {0,1,2,3} -> connected!
		{
			DistributedJoinHypergraph g4;
			for (uint32_t i = 0; i < 4; i++) {
				g4.AddRelation(MakeRel(100.0));
			}
			g4.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 1, 1, 0.1));
			g4.AddHyperedge(MakeEdge(Bit(1), Bit(3), JoinType::INNER, 2, 2, 0.1));
			g4.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2) | Bit(3), JoinType::INNER, 0, 0, 0.1, false));

			REQUIRE(g4.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2) | Bit(3)));
			REQUIRE_FALSE(g4.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2)));
		}

		// Constrained non-INNER hyperedge LEFT {0,1}-{2} + {0}-{2} must remain disconnected (tes_left {0,1} not in
		// one component).
		{
			DistributedJoinHypergraph g_left;
			for (uint32_t i = 0; i < 3; i++) {
				g_left.AddRelation(MakeRel(100.0));
			}
			g_left.AddHyperedge(MakeEdge(Bit(0), Bit(2), JoinType::INNER, 1, 1, 0.1));
			g_left.AddHyperedge(MakeEdge(Bit(0) | Bit(1), Bit(2), JoinType::LEFT, 0, 0, 0.1, false));
			REQUIRE_FALSE(g_left.IsConnectedSubset(Bit(0) | Bit(1) | Bit(2)));
		}
	}
}
