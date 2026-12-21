#pragma once

#include "duckskein/config.hpp"
#include "duckskein/error.hpp"

#include "duckdb/common/enums/join_type.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/optimizer/join_order_replacement.hpp"

#include <functional>

namespace duckdb {
namespace duckskein {

static constexpr uint32_t MAX_HYPERGRAPH_RELATIONS = 64;
static constexpr uint32_t INVALID_JOIN_KEY_ID = 0;

// Physical distribution properties tracked per DP state (subset_mask, DistProperty).
enum class DistPropertyKind : uint8_t {
	REPLICATED = 0,       // Present in full on all W workers.
	HASH_PARTITIONED = 1, // Hash-partitioned on canonical hash_key_id across W workers.
	PARTITIONED = 2       // Arbitrarily partitioned across W workers.
};

const char *DistPropertyKindToString(DistPropertyKind kind);

// Distribution property value attached to a partial join plan in the property-aware DP table.
struct DistProperty {
	DistPropertyKind kind = DistPropertyKind::PARTITIONED;
	uint32_t hash_key_id = INVALID_JOIN_KEY_ID;

	bool operator==(const DistProperty &other) const;
	bool operator!=(const DistProperty &other) const;

	static DistProperty Replicated();
	static DistProperty HashPartitioned(uint32_t key_id);
	static DistProperty Partitioned();
};

// Concrete distributed join strategy evaluated by the property-aware DPhyp solver.
enum class DistributedJoinStrategy : uint8_t {
	CO_LOCATED = 0,
	BROADCAST_RIGHT = 1,
	BROADCAST_LEFT = 2,
	HASH_REPARTITION = 3,
	COORDINATOR_GATHER = 4
};

const char *DistributedJoinStrategyToString(DistributedJoinStrategy strategy);

// Base relation vertex in the distributed join hypergraph (indexed 0..63 in uint64_t bitmasks).
struct RelationNode {
	uint32_t rel_id = 0;
	TableIndex table_binding_idx;
	double estimated_rows = 1.0;
	double avg_row_bytes = 32.0;
	bool is_replicated_source = false;
	double skew_f_max = 0.0;
	bool skew_uncertain = true;
	// Optional pre-existing hash partitioning canonical key ID (0 = not pre-aligned).
	uint32_t source_hash_key_id = INVALID_JOIN_KEY_ID;

	double EstimatedBytes() const;
};

// CD-C conditional conflict rule (Moerkotte & Neumann 2013): touching `trigger` requires including `requirement`.
struct ConflictRule {
	uint64_t trigger = 0;
	uint64_t requirement = 0;
};

// Join hyperedge connecting two disjoint relation sets with SQL TES and CD-C conflict constraints.
struct Hyperedge {
	uint32_t edge_id = 0;
	// Syntactic Eligibility Sets (SES) referenced directly by the join predicate.
	uint64_t left_mask = 0;
	uint64_t right_mask = 0;
	JoinType join_type = JoinType::INNER;
	// Canonical equivalence-class key IDs for co-partition tracking (0 = unkeyed / non-equality).
	uint32_t left_key_id = INVALID_JOIN_KEY_ID;
	uint32_t right_key_id = INVALID_JOIN_KEY_ID;
	double selectivity = 1.0;
	bool has_equality = true;
	// Total Eligibility Sets (TES) enforcing exact SQL non-reorderability constraints.
	uint64_t tes_left = 0;
	uint64_t tes_right = 0;
	// Remaining CD-C conflict rules not absorbed into TES.
	vector<ConflictRule> conflict_rules;
	// Whether the join predicate rejects NULLs on its left/right inputs (for CD-C associativity/asscom rules).
	bool rejects_nulls_left = true;
	bool rejects_nulls_right = true;
};

// Binary join operator tree node consumed by CD-C conflict detection to expand SES -> TES hyperedges.
struct JoinOperatorTreeNode {
	bool is_leaf = false;
	uint32_t rel_id = 0;
	JoinType join_type = JoinType::INNER;
	uint64_t ses_left = 0;
	uint64_t ses_right = 0;
	uint32_t left_key_id = INVALID_JOIN_KEY_ID;
	uint32_t right_key_id = INVALID_JOIN_KEY_ID;
	double selectivity = 1.0;
	bool has_equality = true;
	bool rejects_nulls_left = true;
	bool rejects_nulls_right = true;
	unique_ptr<JoinOperatorTreeNode> left;
	unique_ptr<JoinOperatorTreeNode> right;

	static unique_ptr<JoinOperatorTreeNode> MakeLeaf(uint32_t rel_id);
	static unique_ptr<JoinOperatorTreeNode> MakeJoin(JoinType join_type, unique_ptr<JoinOperatorTreeNode> left,
	                                                 unique_ptr<JoinOperatorTreeNode> right, uint64_t ses_left,
	                                                 uint64_t ses_right, uint32_t left_key_id, uint32_t right_key_id,
	                                                 double selectivity, bool has_equality = true,
	                                                 bool rejects_nulls_left = true, bool rejects_nulls_right = true);
};

// Reusable bitmask join hypergraph with Moerkotte & Neumann 2013 CD-C TES legality checking.
class DistributedJoinHypergraph {
public:
	// Validates and appends a base relation, returning its sequential rel_id in [0, 63].
	uint32_t AddRelation(RelationNode node);

	// Validates and appends a hyperedge (defaulting tes_left/tes_right to left_mask/right_mask when 0).
	uint32_t AddHyperedge(Hyperedge edge);

	// Runs Moerkotte & Neumann 2013 CD-C conflict detection over an operator tree, expanding SES -> TES
	// and appending the resulting hyperedges in post-order.
	vector<uint32_t> AddEdgesFromOperatorTree(const JoinOperatorTreeNode &root);

	uint32_t RelationCount() const;
	uint64_t AllRelationsMask() const;
	const vector<RelationNode> &Relations() const;
	const vector<Hyperedge> &Hyperedges() const;
	const RelationNode &GetRelation(uint32_t rel_id) const;
	const Hyperedge &GetHyperedge(uint32_t edge_id) const;

	// Returns true iff `mask` is non-empty, within bounds, and forms a connected subgraph via internal hyperedges.
	bool IsConnectedSubset(uint64_t mask) const;

	// Returns true iff `edge` can legally join disjoint non-empty subsets (s1 as left, s2 as right).
	bool CanReorderEdge(const Hyperedge &edge, uint64_t s1, uint64_t s2) const;

	// Returns indices of all hyperedges legally connecting (s1 as left, s2 as right).
	// Returns empty if the split violates any operator-constrained hyperedge or mixes non-INNER joins illegally.
	vector<uint32_t> FindConnectingEdges(uint64_t s1, uint64_t s2) const;

	// Returns true iff `join_type` is algebraically commutative (INNER or FULL OUTER).
	static bool IsCommutative(JoinType join_type);
	// Returns true iff broadcasting the right/left side is semantically legal for `join_type`.
	static bool CanBroadcastRight(JoinType join_type);
	static bool CanBroadcastLeft(JoinType join_type);

private:
	vector<RelationNode> relations;
	vector<Hyperedge> hyperedges;
};

// Cost model and search budget configuration for the property-aware distributed DPhyp optimizer.
struct DistributedJoinOrderConfig {
	uint64_t worker_count = 4;
	uint64_t broadcast_threshold_bytes = 64ULL * 1024ULL * 1024ULL;
	// Maximum relations for exact DPhyp (up to MAX_HYPERGRAPH_RELATIONS). Larger queries use greedy fallback.
	uint32_t max_dp_relations = 16;
	// MySQL-style csg-cmp-pair enumeration budget; exceeding aborts DP cleanly and triggers greedy fallback.
	uint64_t max_csg_cmp_pairs = 10000;
	// Maximum DP state transitions (subset x property combinations) before falling back to greedy.
	uint64_t max_dp_pairs = 100000;
	// Cost weights calibrated with DistributedOptimizer (design doc 03 section 9.1).
	double network_cost_per_byte = 1.0e-9;
	double ser_cost_per_byte = 0.5e-9;
	double cpu_build_cost_per_row = 20.0e-9;
	double cpu_probe_cost_per_row = 10.0e-9;
	double skew_penalty_weight = 1.0;
	double gather_penalty_factor = 4.0;

	void Validate() const;
};

// Output join plan tree annotated with physical distribution properties, strategy, network bytes, and cost.
struct DistributedJoinPlanNode {
	bool is_leaf = false;
	uint32_t rel_id = 0;
	uint64_t subset_mask = 0;
	unique_ptr<DistributedJoinPlanNode> left;
	unique_ptr<DistributedJoinPlanNode> right;
	JoinType join_type = JoinType::INNER;
	DistributedJoinStrategy strategy = DistributedJoinStrategy::CO_LOCATED;
	DistProperty output_distribution;
	uint32_t output_hash_key_id = INVALID_JOIN_KEY_ID;
	double estimated_rows = 0.0;
	double avg_row_bytes = 0.0;
	double network_bytes = 0.0;
	double step_network_bytes = 0.0;
	double skew_risk_cost = 0.0;
	double total_cost = 0.0;
	vector<uint32_t> applied_edge_ids;

	unique_ptr<DistributedJoinPlanNode> Clone() const;
};

// Output plan and search telemetry returned by DistributedHypergraphJoinOptimizer::Solve.
struct DPhypPlanResult {
	unique_ptr<DistributedJoinPlanNode> root;
	// Either "EXACT_DPHYP" or "GREEDY_FALLBACK".
	string search_mode = "EXACT_DPHYP";
	bool used_greedy_fallback = false;
	bool budget_exceeded = false;
	uint64_t csg_cmp_pairs_evaluated = 0;
	uint64_t dp_state_transitions = 0;
	uint64_t dp_states_stored = 0;
	double total_network_bytes = 0.0;
	double total_cost = 0.0;
};

// Comparison between property-aware distributed DPhyp and a cardinality-only single-node join order.
struct SingleNodeComparisonResult {
	DPhypPlanResult distributed_plan;
	unique_ptr<DistributedJoinPlanNode> single_node_plan;
	double distributed_network_bytes = 0.0;
	double single_node_network_bytes = 0.0;
	double network_bytes_saved = 0.0;
	double network_reduction_ratio = 0.0;
};

// Property-aware Moerkotte-Neumann DPhyp solver with deterministic distributed greedy fallback.
class DistributedHypergraphJoinOptimizer {
public:
	static DPhypPlanResult Solve(const DistributedJoinHypergraph &graph,
	                             const DistributedJoinOrderConfig &config = DistributedJoinOrderConfig {});

	// Compares distributed DPhyp against a cardinality-only single-node join order costed on the same cluster.
	static SingleNodeComparisonResult
	CompareWithSingleNodeOrder(const DistributedJoinHypergraph &graph,
	                           const DistributedJoinOrderConfig &config = DistributedJoinOrderConfig {});
};

// Configuration for the live DuckDB Core Seam #8 join-order replacement hook.
struct CoreSeam8HookOptions {
	DistributedJoinOrderConfig optimizer_config;
	// Available cluster workers; hook declines cleanly when < 2.
	uint64_t available_workers = 4;
	// Minimum relations in a reorderable region required to invoke distributed reordering (default 3).
	uint32_t min_relations_to_reorder = 3;
	// Optional execution mode override; when unset, reads 'duckskein_execution' from ClientContext (default AUTO).
	optional<ExecutionMode> execution_mode_override;
	// Optional dynamic cluster worker-count provider; when set, overrides available_workers and
	// optimizer_config.worker_count.
	std::function<uint64_t(ClientContext &)> worker_count_provider;
	// Optional telemetry callback invoked whenever a region is accepted and reordered by DPhyp.
	std::function<void(const DPhypPlanResult &)> on_plan_accepted;
};

// Builds a Core Seam #8 (NATIVE_JOIN_ORDER_REPLACEMENT_HOOK) callback backed by DistributedHypergraphJoinOptimizer.
join_order_replacement_hook_t BuildCoreSeam8JoinOrderHook(CoreSeam8HookOptions options = CoreSeam8HookOptions {});

} // namespace duckskein
} // namespace duckdb
