#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/tree_renderer.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/profiler_extension.hpp"
#include "duckskein/config.hpp"
#include "duckskein/error.hpp"

#include <functional>

namespace duckdb {
struct DBConfig;
class ClientContext;
class QueryProfiler;

namespace duckskein {

// Static EXPLAIN snapshot structures matching design doc 12 section 8.3 (strictly <= 40 top-level JSON fields).
struct ComputeBuildInfo {
	string duckdb_commit;
	string patch_set_id;
};

struct ClusterExplainInfo {
	string name;
	uint64_t configured_worker_count = 0;
	uint64_t available_worker_count = 0;
	vector<string> excluded_workers;
};

struct PlanExplainInfo {
	string search_mode = "DP";
	uint64_t region_count = 1;
	uint64_t memo_frontier_max = 1;
	uint64_t sample_rows = 0;
	uint64_t sample_ms = 0;
};

struct StorageLayoutExplainInfo {
	string description = "UNKNOWN";
	bool reused = false;
	string reason = "UNSPECIFIED";
};

struct ScanAssignmentByPosition {
	uint64_t position = 0;
	uint64_t split_count = 0;
	uint64_t estimated_bytes = 0;
};

struct ScanExplainInfo {
	bool has_split_count = false;
	uint64_t split_count = 0;
	string split_assignment_mode;
	vector<ScanAssignmentByPosition> assignment_by_position;
};

struct ReadViewExplainInfo {
	string source;
	string read_view_version;
	string schema_fingerprint;
	string source_placement = "COORDINATOR_ONLY";
	StorageLayoutExplainInfo storage_layout;
	bool has_scan = false;
	ScanExplainInfo scan;
	string statistics_source = "NONE";
	string statistics_confidence = "UNKNOWN";
	bool has_statistics_read_view_match = false;
	bool statistics_read_view_match = false;
	bool has_sampled_rows = false;
	uint64_t sampled_rows = 0;
};

struct AggregateExplainInfo {
	string implementation;
	string strategy;
	string state_type;
	uint64_t estimated_partial_bytes = 0;
	string selection_reason;
};

struct FragmentExplainInfo {
	string fragment_id;
	string placement = "COORDINATOR";
	bool has_cohort_width = false;
	uint64_t cohort_width = 0;
	string physical_root_id;
	string physical_outline;
	bool has_aggregate = false;
	AggregateExplainInfo aggregate;
	uint64_t estimated_rows = 0;
	uint64_t estimated_bytes = 0;
};

struct WorkerPositionExplainInfo {
	uint64_t position = 0;
	string endpoint;
	vector<string> fragment_ids;
	string physical_plan_digest;
	string expected_pipeline_graph_digest;
};

struct SkewExplainInfo {
	double f_max = 1.0;
	bool uncertain = true;
};

struct ExchangeExplainInfo {
	string exchange_id;
	string producer_fragment;
	string consumer_fragment;
	string distribution;
	uint64_t partition_count = 1;
	string mode = "DIRECT_STREAM";
	string materialization_reason;
	bool order_preservation = false;
	uint64_t estimated_bytes = 0;
	SkewExplainInfo skew;
};

struct GlobalOrderExplainInfo {
	string anchor;
	string chosen_path;
	uint64_t single_receiver_estimated_rows = 0;
	string reason;
};

struct CorrelatedSubqueryExplainInfo {
	string occurrence_id;
	string plan_class;
	string domain_route;
	string result_route;
};

struct RecursiveStatementExplainInfo {
	string mode;
	uint64_t partition_count = 1;
	string dedupe_mode;
	string seed_template_ref;
	string round_template_ref;
	string final_template_ref;
};

struct FilterConsumerExplainInfo {
	string fragment_id;
	string wait_policy;
};

struct FilterExplainInfo {
	string filter_id;
	string kind;
	string producer_fragment;
	string applied_side;
	vector<FilterConsumerExplainInfo> consumers;
};

struct CandidateExplainInfo {
	string placement;
	double expected_cost = 0.0;
	double risk = 0.0;
	string rejection;
};

struct WriteTargetExplainInfo {
	string target;
	string writer_placement;
	string layout_description;
	string commit_mode;
};

struct DuckSkeinExplainSnapshot {
	uint32_t schema_version = 1;
	string query_semantic_fingerprint;
	string decision = "LOCAL";
	string decision_reason = "COST_WINNER";
	bool provisional = false;
	ComputeBuildInfo compute_build;
	string execution_profile_id;
	bool has_cluster = false;
	ClusterExplainInfo cluster;
	string frozen_environment_digest;
	PlanExplainInfo plan;
	vector<ReadViewExplainInfo> read_views;
	vector<FragmentExplainInfo> fragments;
	vector<WorkerPositionExplainInfo> worker_positions;
	vector<ExchangeExplainInfo> exchanges;
	vector<GlobalOrderExplainInfo> global_order;
	vector<CorrelatedSubqueryExplainInfo> correlated_subqueries;
	bool has_recursive_statement = false;
	RecursiveStatementExplainInfo recursive_statement;
	vector<FilterExplainInfo> filters;
	vector<CandidateExplainInfo> candidates;
	bool has_write_target = false;
	WriteTargetExplainInfo write_target;
	string snapshot_digest;
};

// Runtime profile overlay rendered on top of the immutable static snapshot for EXPLAIN ANALYZE.
struct WorkerTargetActual {
	uint64_t position = 0;
	string endpoint;
	string start_state;
};

struct FragmentActual {
	string fragment_id;
	uint64_t actual_rows = 0;
	uint64_t actual_bytes = 0;
	double cpu_seconds = 0.0;
	uint64_t spill_bytes = 0;
	double scan_time_variance = 0.0;
};

struct ExchangeActual {
	string exchange_id;
	uint64_t bytes = 0;
	double credit_stall_ms = 0.0;
	uint64_t max_partition_bytes = 0;
};

struct FilterActual {
	string filter_id;
	string state;
	vector<string> consumer_states;
	uint64_t rows_before = 0;
	uint64_t rows_after = 0;
};

struct RecursiveRoundActual {
	uint64_t round_index = 0;
	uint64_t delta_rows = 0;
	uint64_t delta_bytes = 0;
	double elapsed_ms = 0.0;
};

struct RecursiveRoundsActual {
	uint64_t round_count = 0;
	vector<RecursiveRoundActual> rounds;
};

struct ProfileCompletenessEntry {
	string source;
	string status;
};

struct WriteActualInfo {
	string write_request_id;
};

struct DuckSkeinRuntimeProfileOverlay {
	string snapshot_digest;
	string overlay_kind = "ANALYZE_SUCCESS";
	bool runtime_replan = false;
	vector<WorkerTargetActual> worker_targets;
	vector<FragmentActual> fragments_actual;
	vector<ExchangeActual> exchanges_actual;
	vector<FilterActual> filters_actual;
	bool has_recursive_rounds = false;
	RecursiveRoundsActual recursive_rounds;
	vector<ProfileCompletenessEntry> profile_completeness;
	bool has_cancel_drain_ms = false;
	uint64_t cancel_drain_ms = 0;
	string terminal_class = "SUCCEEDED";
	bool has_write = false;
	WriteActualInfo write;
	string overlay_digest;
};

// Computes and seals canonical domain-separated SHA-256 digests (design doc 12 section 8.3).
string ComputeSnapshotDigest(const DuckSkeinExplainSnapshot &snap);
void SealExplainSnapshot(DuckSkeinExplainSnapshot &snap);
string ComputeOverlayDigest(const DuckSkeinRuntimeProfileOverlay &overlay, const string &snapshot_digest);
void SealRuntimeOverlay(DuckSkeinRuntimeProfileOverlay &overlay, const string &snapshot_digest);

// Renders the immutable snapshot (and optional EXPLAIN ANALYZE overlay) as human-readable text or strict JSON.
string RenderDuckSkeinText(const DuckSkeinExplainSnapshot &snap,
                           const DuckSkeinRuntimeProfileOverlay *overlay = nullptr);
string RenderDuckSkeinJson(const DuckSkeinExplainSnapshot &snap,
                           const DuckSkeinRuntimeProfileOverlay *overlay = nullptr);

// Per-ClientContext holder for the sealed EXPLAIN snapshot and finalization lifecycle state.
class DuckSkeinExplainState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "duckskein_explain_state";

	bool has_finalized_plan = false;
	PhysicalPlanFinalizationKind last_finalized_kind = PhysicalPlanFinalizationKind::QUERY;
	string last_explain_format;
	bool explaining_profiling_setting = false;
	shared_ptr<const DuckSkeinExplainSnapshot> pending_custom_snapshot;
	shared_ptr<const DuckSkeinExplainSnapshot> sealed_snapshot;
	shared_ptr<const DuckSkeinRuntimeProfileOverlay> pending_custom_overlay;
	shared_ptr<const DuckSkeinRuntimeProfileOverlay> last_failed_overlay;

	void QueryBegin(ClientContext &) override {
		has_finalized_plan = false;
		last_finalized_kind = PhysicalPlanFinalizationKind::QUERY;
		last_explain_format.clear();
		explaining_profiling_setting = false;
		sealed_snapshot.reset();
	}

	void StatementBegin(ClientContext &) override {
		has_finalized_plan = false;
		last_finalized_kind = PhysicalPlanFinalizationKind::QUERY;
		last_explain_format.clear();
		explaining_profiling_setting = false;
	}

	void QueryEnd(ClientContext &) override {
		has_finalized_plan = false;
		last_finalized_kind = PhysicalPlanFinalizationKind::QUERY;
		last_explain_format.clear();
		explaining_profiling_setting = false;
		pending_custom_snapshot.reset();
		pending_custom_overlay.reset();
	}
};

enum class DuckSkeinExplainFormat : uint8_t { TEXT = 0, JSON = 1 };

// Single-plan TreeRenderer for FORMAT duckskein and FORMAT duckskein_json (Core Seam #12).
class DuckSkeinExplainRenderer : public TreeRenderer {
public:
	DuckSkeinExplainRenderer(ClientContext &context, DuckSkeinExplainFormat format);

	bool RendersSinglePlan() override {
		return true;
	}

	void Finish() override {
	}

	void ToStreamInternal(RenderTree &root, BaseTreeRenderer &ss) override;
	void RenderProfiler(const QueryProfiler &profiler, BaseTreeRenderer &ss) override;

private:
	ClientContext &context;
	DuckSkeinExplainFormat format;
};

using explain_snapshot_enrich_fn_t =
    std::function<void(ClientContext &, const PhysicalPlanFinalizedInfo &, DuckSkeinExplainSnapshot &)>;

// Registers "duckskein" and "duckskein_json" via ProfilerExtension::Register (Core Seam #12).
void RegisterExplainRenderers(DBConfig &config, explain_snapshot_enrich_fn_t enrich_fn = nullptr);

} // namespace duckskein
} // namespace duckdb
