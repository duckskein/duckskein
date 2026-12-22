#include "duckskein/interface/explain_snapshot.hpp"

#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/common/enums/physical_operator_type.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/helper/physical_set.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckskein/core_seam_manifest.hpp"

#include <cmath>
#include <iomanip>
#include <locale>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {
namespace duckskein {

namespace {

string EscapeJsonString(const string &input) {
	string out;
	out.reserve(input.size() + 8);
	out.push_back('"');
	for (unsigned char c : input) {
		switch (c) {
		case '"':
			out += "\\\"";
			break;
		case '\\':
			out += "\\\\";
			break;
		case '\b':
			out += "\\b";
			break;
		case '\f':
			out += "\\f";
			break;
		case '\n':
			out += "\\n";
			break;
		case '\r':
			out += "\\r";
			break;
		case '\t':
			out += "\\t";
			break;
		default:
			if (c < 0x20U) {
				out += StringUtil::Format("\\u%04x", static_cast<unsigned>(c));
			} else {
				out.push_back(static_cast<char>(c));
			}
			break;
		}
	}
	out.push_back('"');
	return out;
}

string FormatJsonDouble(double val) {
	if (!std::isfinite(val)) {
		return "0.0";
	}
	std::ostringstream oss;
	oss.imbue(std::locale::classic());
	oss << std::setprecision(6) << val;
	string s = oss.str();
	if (s.find('.') == string::npos && s.find('e') == string::npos && s.find('E') == string::npos) {
		s += ".0";
	}
	return s;
}

string JsonBool(bool val) {
	return val ? "true" : "false";
}

string FormatStringArrayJson(const vector<string> &items) {
	string out = "[";
	for (idx_t i = 0; i < items.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		out += EscapeJsonString(items[i]);
	}
	out += "]";
	return out;
}

string RenderStaticFieldsJson(const DuckSkeinExplainSnapshot &snap, bool include_digest) {
	string out;
	out.reserve(1024);

	out += "\"schema_version\":" + std::to_string(snap.schema_version);
	out += ",\"query_semantic_fingerprint\":" + EscapeJsonString(snap.query_semantic_fingerprint);
	out += ",\"decision\":" + EscapeJsonString(snap.decision);
	out += ",\"decision_reason\":" + EscapeJsonString(snap.decision_reason);
	out += ",\"provisional\":" + JsonBool(snap.provisional);
	out += ",\"compute_build\":{\"duckdb_commit\":" + EscapeJsonString(snap.compute_build.duckdb_commit) +
	       ",\"patch_set_id\":" + EscapeJsonString(snap.compute_build.patch_set_id) + "}";

	if (!snap.execution_profile_id.empty()) {
		out += ",\"execution_profile_id\":" + EscapeJsonString(snap.execution_profile_id);
	}
	if (snap.has_cluster) {
		out += ",\"cluster\":{\"name\":" + EscapeJsonString(snap.cluster.name) +
		       ",\"configured_worker_count\":" + std::to_string(snap.cluster.configured_worker_count) +
		       ",\"available_worker_count\":" + std::to_string(snap.cluster.available_worker_count) +
		       ",\"excluded_workers\":" + FormatStringArrayJson(snap.cluster.excluded_workers) + "}";
	}
	out += ",\"frozen_environment_digest\":" + EscapeJsonString(snap.frozen_environment_digest);
	out += ",\"plan\":{\"search_mode\":" + EscapeJsonString(snap.plan.search_mode) +
	       ",\"region_count\":" + std::to_string(snap.plan.region_count) +
	       ",\"memo_frontier_max\":" + std::to_string(snap.plan.memo_frontier_max) +
	       ",\"sample_rows\":" + std::to_string(snap.plan.sample_rows) +
	       ",\"sample_ms\":" + std::to_string(snap.plan.sample_ms) + "}";

	out += ",\"read_views\":[";
	for (idx_t i = 0; i < snap.read_views.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &rv = snap.read_views[i];
		out += "{\"source\":" + EscapeJsonString(rv.source);
		if (!rv.read_view_version.empty()) {
			out += ",\"read_view_version\":" + EscapeJsonString(rv.read_view_version);
		}
		if (!rv.schema_fingerprint.empty()) {
			out += ",\"schema_fingerprint\":" + EscapeJsonString(rv.schema_fingerprint);
		}
		out += ",\"source_placement\":" + EscapeJsonString(rv.source_placement);
		out += ",\"storage_layout\":{\"description\":" + EscapeJsonString(rv.storage_layout.description) +
		       ",\"reused\":" + JsonBool(rv.storage_layout.reused) +
		       ",\"reason\":" + EscapeJsonString(rv.storage_layout.reason) + "}";
		if (rv.has_scan) {
			out += ",\"scan\":{";
			bool need_comma = false;
			if (rv.scan.has_split_count) {
				out += "\"split_count\":" + std::to_string(rv.scan.split_count);
				need_comma = true;
			}
			if (!rv.scan.split_assignment_mode.empty()) {
				if (need_comma) {
					out += ",";
				}
				out += "\"split_assignment_mode\":" + EscapeJsonString(rv.scan.split_assignment_mode);
				need_comma = true;
			}
			if (need_comma) {
				out += ",";
			}
			out += "\"assignment_by_position\":[";
			for (idx_t j = 0; j < rv.scan.assignment_by_position.size(); j++) {
				if (j > 0) {
					out += ",";
				}
				const auto &a = rv.scan.assignment_by_position[j];
				out += "{\"position\":" + std::to_string(a.position) +
				       ",\"split_count\":" + std::to_string(a.split_count) +
				       ",\"estimated_bytes\":" + std::to_string(a.estimated_bytes) + "}";
			}
			out += "]}";
		}
		out += ",\"statistics_source\":" + EscapeJsonString(rv.statistics_source);
		out += ",\"statistics_confidence\":" + EscapeJsonString(rv.statistics_confidence);
		if (rv.has_statistics_read_view_match) {
			out += ",\"statistics_read_view_match\":" + JsonBool(rv.statistics_read_view_match);
		}
		if (rv.has_sampled_rows) {
			out += ",\"sampled_rows\":" + std::to_string(rv.sampled_rows);
		}
		out += "}";
	}
	out += "]";

	out += ",\"fragments\":[";
	for (idx_t i = 0; i < snap.fragments.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &f = snap.fragments[i];
		out += "{\"fragment_id\":" + EscapeJsonString(f.fragment_id);
		out += ",\"placement\":" + EscapeJsonString(f.placement);
		if (f.has_cohort_width) {
			out += ",\"cohort_width\":" + std::to_string(f.cohort_width);
		}
		out += ",\"physical_root_id\":" + EscapeJsonString(f.physical_root_id);
		out += ",\"physical_outline\":" + EscapeJsonString(f.physical_outline);
		if (f.has_aggregate) {
			out += ",\"aggregate\":{\"implementation\":" + EscapeJsonString(f.aggregate.implementation) +
			       ",\"strategy\":" + EscapeJsonString(f.aggregate.strategy);
			if (!f.aggregate.state_type.empty()) {
				out += ",\"state_type\":" + EscapeJsonString(f.aggregate.state_type);
				out += ",\"estimated_partial_bytes\":" + std::to_string(f.aggregate.estimated_partial_bytes);
			}
			out += ",\"selection_reason\":" + EscapeJsonString(f.aggregate.selection_reason) + "}";
		}
		out += ",\"estimated_rows\":" + std::to_string(f.estimated_rows);
		out += ",\"estimated_bytes\":" + std::to_string(f.estimated_bytes) + "}";
	}
	out += "]";

	out += ",\"worker_positions\":[";
	for (idx_t i = 0; i < snap.worker_positions.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &wp = snap.worker_positions[i];
		out += "{\"position\":" + std::to_string(wp.position) + ",\"endpoint\":" + EscapeJsonString(wp.endpoint) +
		       ",\"fragment_ids\":" + FormatStringArrayJson(wp.fragment_ids) +
		       ",\"physical_plan_digest\":" + EscapeJsonString(wp.physical_plan_digest) +
		       ",\"expected_pipeline_graph_digest\":" + EscapeJsonString(wp.expected_pipeline_graph_digest) + "}";
	}
	out += "]";

	out += ",\"exchanges\":[";
	for (idx_t i = 0; i < snap.exchanges.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &ex = snap.exchanges[i];
		out += "{\"exchange_id\":" + EscapeJsonString(ex.exchange_id) +
		       ",\"producer_fragment\":" + EscapeJsonString(ex.producer_fragment) +
		       ",\"consumer_fragment\":" + EscapeJsonString(ex.consumer_fragment) +
		       ",\"distribution\":" + EscapeJsonString(ex.distribution) +
		       ",\"partition_count\":" + std::to_string(ex.partition_count) + ",\"mode\":" + EscapeJsonString(ex.mode);
		if (!ex.materialization_reason.empty()) {
			out += ",\"materialization_reason\":" + EscapeJsonString(ex.materialization_reason);
		}
		out += ",\"order_preservation\":" + JsonBool(ex.order_preservation) +
		       ",\"estimated_bytes\":" + std::to_string(ex.estimated_bytes) +
		       ",\"skew\":{\"f_max\":" + FormatJsonDouble(ex.skew.f_max) +
		       ",\"uncertain\":" + JsonBool(ex.skew.uncertain) + "}}";
	}
	out += "]";

	out += ",\"global_order\":[";
	for (idx_t i = 0; i < snap.global_order.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &go = snap.global_order[i];
		out += "{\"anchor\":" + EscapeJsonString(go.anchor) + ",\"chosen_path\":" + EscapeJsonString(go.chosen_path) +
		       ",\"single_receiver_estimated_rows\":" + std::to_string(go.single_receiver_estimated_rows) +
		       ",\"reason\":" + EscapeJsonString(go.reason) + "}";
	}
	out += "]";

	out += ",\"correlated_subqueries\":[";
	for (idx_t i = 0; i < snap.correlated_subqueries.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &cs = snap.correlated_subqueries[i];
		out += "{\"occurrence_id\":" + EscapeJsonString(cs.occurrence_id) +
		       ",\"plan_class\":" + EscapeJsonString(cs.plan_class) +
		       ",\"domain_route\":" + EscapeJsonString(cs.domain_route) +
		       ",\"result_route\":" + EscapeJsonString(cs.result_route) + "}";
	}
	out += "]";

	if (snap.has_recursive_statement) {
		const auto &rs = snap.recursive_statement;
		out += ",\"recursive_statement\":{\"mode\":" + EscapeJsonString(rs.mode) +
		       ",\"partition_count\":" + std::to_string(rs.partition_count) +
		       ",\"dedupe_mode\":" + EscapeJsonString(rs.dedupe_mode);
		if (!rs.seed_template_ref.empty()) {
			out += ",\"seed_template_ref\":" + EscapeJsonString(rs.seed_template_ref);
		}
		if (!rs.round_template_ref.empty()) {
			out += ",\"round_template_ref\":" + EscapeJsonString(rs.round_template_ref);
		}
		if (!rs.final_template_ref.empty()) {
			out += ",\"final_template_ref\":" + EscapeJsonString(rs.final_template_ref);
		}
		out += "}";
	}

	out += ",\"filters\":[";
	for (idx_t i = 0; i < snap.filters.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &flt = snap.filters[i];
		out += "{\"filter_id\":" + EscapeJsonString(flt.filter_id) + ",\"kind\":" + EscapeJsonString(flt.kind) +
		       ",\"producer_fragment\":" + EscapeJsonString(flt.producer_fragment);
		if (!flt.applied_side.empty()) {
			out += ",\"applied_side\":" + EscapeJsonString(flt.applied_side);
		}
		out += ",\"consumers\":[";
		for (idx_t j = 0; j < flt.consumers.size(); j++) {
			if (j > 0) {
				out += ",";
			}
			out += "{\"fragment_id\":" + EscapeJsonString(flt.consumers[j].fragment_id) +
			       ",\"wait_policy\":" + EscapeJsonString(flt.consumers[j].wait_policy) + "}";
		}
		out += "]}";
	}
	out += "]";

	out += ",\"candidates\":[";
	for (idx_t i = 0; i < snap.candidates.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &c = snap.candidates[i];
		out += "{\"placement\":" + EscapeJsonString(c.placement) +
		       ",\"cost\":{\"expected\":" + FormatJsonDouble(c.expected_cost) +
		       ",\"risk\":" + FormatJsonDouble(c.risk) + "}";
		if (!c.rejection.empty()) {
			out += ",\"rejection\":" + EscapeJsonString(c.rejection);
		}
		out += "}";
	}
	out += "]";

	if (snap.has_write_target) {
		const auto &wt = snap.write_target;
		out += ",\"write_target\":{\"target\":" + EscapeJsonString(wt.target) +
		       ",\"writer_placement\":" + EscapeJsonString(wt.writer_placement) +
		       ",\"layout_description\":" + EscapeJsonString(wt.layout_description) +
		       ",\"commit_mode\":" + EscapeJsonString(wt.commit_mode) + "}";
	}

	if (include_digest) {
		out += ",\"snapshot_digest\":" + EscapeJsonString(snap.snapshot_digest);
	}
	return out;
}

string RenderOverlayFieldsJson(const DuckSkeinRuntimeProfileOverlay &overlay, bool include_digest) {
	string out;
	out.reserve(512);
	out += "\"overlay_kind\":" + EscapeJsonString(overlay.overlay_kind);
	out += ",\"runtime_replan\":" + JsonBool(overlay.runtime_replan);

	out += ",\"worker_targets\":[";
	for (idx_t i = 0; i < overlay.worker_targets.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &wt = overlay.worker_targets[i];
		out += "{\"position\":" + std::to_string(wt.position) + ",\"endpoint\":" + EscapeJsonString(wt.endpoint) +
		       ",\"start_state\":" + EscapeJsonString(wt.start_state) + "}";
	}
	out += "]";

	out += ",\"fragments_actual\":[";
	for (idx_t i = 0; i < overlay.fragments_actual.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &fa = overlay.fragments_actual[i];
		out += "{\"fragment_id\":" + EscapeJsonString(fa.fragment_id) +
		       ",\"actual_rows\":" + std::to_string(fa.actual_rows) +
		       ",\"actual_bytes\":" + std::to_string(fa.actual_bytes) +
		       ",\"cpu_seconds\":" + FormatJsonDouble(fa.cpu_seconds) +
		       ",\"spill_bytes\":" + std::to_string(fa.spill_bytes) +
		       ",\"scan\":{\"time_variance\":" + FormatJsonDouble(fa.scan_time_variance) + "}}";
	}
	out += "]";

	out += ",\"exchanges_actual\":[";
	for (idx_t i = 0; i < overlay.exchanges_actual.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &ea = overlay.exchanges_actual[i];
		out += "{\"exchange_id\":" + EscapeJsonString(ea.exchange_id) + ",\"bytes\":" + std::to_string(ea.bytes) +
		       ",\"credit_stall_ms\":" + FormatJsonDouble(ea.credit_stall_ms) +
		       ",\"max_partition_bytes\":" + std::to_string(ea.max_partition_bytes) + "}";
	}
	out += "]";

	out += ",\"filters_actual\":[";
	for (idx_t i = 0; i < overlay.filters_actual.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &fa = overlay.filters_actual[i];
		out += "{\"filter_id\":" + EscapeJsonString(fa.filter_id) + ",\"state\":" + EscapeJsonString(fa.state) +
		       ",\"consumer_states\":" + FormatStringArrayJson(fa.consumer_states) +
		       ",\"rows_before\":" + std::to_string(fa.rows_before) +
		       ",\"rows_after\":" + std::to_string(fa.rows_after) + "}";
	}
	out += "]";

	if (overlay.has_recursive_rounds) {
		out += ",\"recursive_rounds\":{\"round_count\":" + std::to_string(overlay.recursive_rounds.round_count) +
		       ",\"rounds\":[";
		for (idx_t i = 0; i < overlay.recursive_rounds.rounds.size(); i++) {
			if (i > 0) {
				out += ",";
			}
			const auto &r = overlay.recursive_rounds.rounds[i];
			out += "{\"round_index\":" + std::to_string(r.round_index) +
			       ",\"delta_rows\":" + std::to_string(r.delta_rows) +
			       ",\"delta_bytes\":" + std::to_string(r.delta_bytes) +
			       ",\"elapsed_ms\":" + FormatJsonDouble(r.elapsed_ms) + "}";
		}
		out += "]}";
	}

	out += ",\"profile_completeness\":[";
	for (idx_t i = 0; i < overlay.profile_completeness.size(); i++) {
		if (i > 0) {
			out += ",";
		}
		const auto &pc = overlay.profile_completeness[i];
		out += "{\"source\":" + EscapeJsonString(pc.source) + ",\"status\":" + EscapeJsonString(pc.status) + "}";
	}
	out += "]";

	if (overlay.has_cancel_drain_ms) {
		out += ",\"cancel_drain_ms\":" + std::to_string(overlay.cancel_drain_ms);
	}
	out += ",\"terminal_class\":" + EscapeJsonString(overlay.terminal_class);

	if (overlay.has_write) {
		out += ",\"write\":{\"write_request_id\":" + EscapeJsonString(overlay.write.write_request_id) + "}";
	}
	if (include_digest) {
		out += ",\"overlay_digest\":" + EscapeJsonString(overlay.overlay_digest);
	}
	return out;
}

// Collapses SECURE_VIEW subtrees identically to DuckDB Core's QueryProfiler::CollapseSecureViews.
void WalkPhysicalOutline(const PhysicalOperator &op, idx_t depth, vector<string> &lines,
                         vector<ReadViewExplainInfo> &read_views, bool &has_agg, AggregateExplainInfo &agg_info,
                         bool &has_write, WriteTargetExplainInfo &write_info) {
	const string op_name = PhysicalOperatorToString(op.type);
	lines.push_back(string(depth * 2, ' ') + op_name + " (est=" + std::to_string(op.estimated_cardinality) + ")");

	if (op.type == PhysicalOperatorType::SECURE_VIEW) {
		// Stop descending into secure view internals to uphold boundary redaction.
		return;
	}

	if (!has_agg) {
		if (op.type == PhysicalOperatorType::HASH_GROUP_BY) {
			has_agg = true;
			agg_info = {"HASH", "SINGLE_PHASE", "", 0, "LOCAL_PLAN"};
		} else if (op.type == PhysicalOperatorType::PERFECT_HASH_GROUP_BY) {
			has_agg = true;
			agg_info = {"PERFECT_HASH", "SINGLE_PHASE", "", 0, "LOCAL_PLAN"};
		} else if (op.type == PhysicalOperatorType::UNGROUPED_AGGREGATE) {
			has_agg = true;
			agg_info = {"UNGROUPED", "SINGLE_PHASE", "", 0, "LOCAL_PLAN"};
		} else if (op.type == PhysicalOperatorType::PARTITIONED_AGGREGATE) {
			has_agg = true;
			agg_info = {"PARTITIONED", "SINGLE_PHASE", "", 0, "LOCAL_PLAN"};
		}
	}

	if (!has_write &&
	    (op.type == PhysicalOperatorType::INSERT || op.type == PhysicalOperatorType::BATCH_INSERT ||
	     op.type == PhysicalOperatorType::DELETE_OPERATOR || op.type == PhysicalOperatorType::UPDATE ||
	     op.type == PhysicalOperatorType::MERGE_INTO || op.type == PhysicalOperatorType::CREATE_TABLE_AS ||
	     op.type == PhysicalOperatorType::BATCH_CREATE_TABLE_AS)) {
		has_write = true;
		write_info.target = op_name;
		write_info.writer_placement = "COORDINATOR";
		write_info.layout_description = "NATIVE_LOCAL";
		write_info.commit_mode = "NATIVE_LOCAL_COMMIT";
	}

	if (op.type == PhysicalOperatorType::TABLE_SCAN || op.type == PhysicalOperatorType::COLUMN_DATA_SCAN ||
	    op.type == PhysicalOperatorType::DUMMY_SCAN) {
		ReadViewExplainInfo rv;
		rv.source = op_name + "_" + std::to_string(read_views.size());
		rv.source_placement = "COORDINATOR_ONLY";
		rv.storage_layout = {"NATIVE_LOCAL", false, "LOCAL_PLAN"};
		rv.has_scan = false;
		rv.statistics_source = "NATIVE";
		rv.statistics_confidence = "ESTIMATED";
		read_views.push_back(std::move(rv));
	}

	for (const auto &child : op.GetChildren()) {
		WalkPhysicalOutline(child.get(), depth + 1, lines, read_views, has_agg, agg_info, has_write, write_info);
	}
}

string BytesToLowerHex(const string &raw) {
	static constexpr char HEX_DIGITS[] = "0123456789abcdef";
	string hex;
	hex.reserve(raw.size() * 2);
	for (unsigned char byte : raw) {
		hex.push_back(HEX_DIGITS[byte >> 4U]);
		hex.push_back(HEX_DIGITS[byte & 0x0fU]);
	}
	return hex;
}

FrozenQuerySettings ReadQuerySettingsSafe(const ClientContext &context) {
	FrozenQuerySettings settings;
	Value val;
	if (context.TryGetCurrentSetting("duckskein_execution", val) && !val.IsNull()) {
		settings.execution = ParseExecutionMode(val.ToString());
	}
	if (context.TryGetCurrentSetting("duckskein_cluster", val) && !val.IsNull()) {
		settings.cluster = val.ToString();
	}
	if (context.TryGetCurrentSetting("duckskein_max_query_duration", val) && !val.IsNull()) {
		settings.max_query_duration_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_owner_loss_timeout", val) && !val.IsNull()) {
		settings.owner_loss_timeout_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_planning_sample_rows", val) && !val.IsNull()) {
		settings.planning_sample_rows = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_planning_sample_budget_ms", val) && !val.IsNull()) {
		settings.planning_sample_budget_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_partitions_per_worker", val) && !val.IsNull()) {
		settings.partitions_per_worker = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_recursive_cte_mode", val) && !val.IsNull()) {
		settings.recursive_cte_mode = ParseRecursiveCTEMode(val.ToString());
	}
	if (context.TryGetCurrentSetting("duckskein_recursive_assumed_rounds", val) && !val.IsNull()) {
		settings.recursive_assumed_rounds = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_exchange_credit_bytes", val) && !val.IsNull()) {
		settings.exchange_credit_bytes = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_exchange_mode", val) && !val.IsNull()) {
		settings.exchange_mode = ParseExchangeTransportMode(val.ToString());
	}
	if (context.TryGetCurrentSetting("duckskein_exchange_spool_uri", val) && !val.IsNull()) {
		settings.exchange_spool_uri = val.ToString();
	}
	if (context.TryGetCurrentSetting("duckskein_race_delay_ms", val) && !val.IsNull()) {
		settings.race_delay_ms = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_race_min_rows", val) && !val.IsNull()) {
		settings.race_min_rows = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_race_max_rows", val) && !val.IsNull()) {
		settings.race_max_rows = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_query_retries", val) && !val.IsNull()) {
		settings.query_retries = val.GetValue<uint64_t>();
	}
	if (context.TryGetCurrentSetting("duckskein_background_ndv_sketch", val) && !val.IsNull()) {
		settings.background_ndv_sketch = val.GetValue<bool>();
	}
	return settings;
}

void AccumulateProfilerMetrics(const ProfilingNode &node, double &cpu_seconds, uint64_t &spill_bytes,
                               uint64_t &bytes_scanned) {
	const auto &m = node.GetOperatorMetrics();
	cpu_seconds += m.time;
	if (m.system_peak_temp_directory_size > spill_bytes) {
		spill_bytes = static_cast<uint64_t>(m.system_peak_temp_directory_size);
	}
	if (m.operator_type == PhysicalOperatorType::SECURE_VIEW) {
		// Mirror Core CollapseSecureViews boundary: never expose internal scan bytes or child operators.
		return;
	}
	bytes_scanned += static_cast<uint64_t>(m.bytes_scanned);
	for (const auto &child : node.children) {
		if (child) {
			AccumulateProfilerMetrics(*child, cpu_seconds, spill_bytes, bytes_scanned);
		}
	}
}

bool IsExplainFinalizationKind(PhysicalPlanFinalizationKind kind) {
	return kind == PhysicalPlanFinalizationKind::EXPLAIN || kind == PhysicalPlanFinalizationKind::EXPLAIN_ANALYZE;
}

bool IsDuckSkeinExplainFormatName(const string &format_name) {
	return StringUtil::CIEquals(format_name, "duckskein") || StringUtil::CIEquals(format_name, "duckskein_json");
}

vector<vector<string>> ComputeStreamingGroups(const DuckSkeinExplainSnapshot &snap) {
	std::unordered_map<string, vector<string>> adj;
	for (const auto &ex : snap.exchanges) {
		if (ex.mode == "DIRECT_STREAM") {
			adj[ex.producer_fragment].push_back(ex.consumer_fragment);
			adj[ex.consumer_fragment].push_back(ex.producer_fragment);
		}
	}
	vector<vector<string>> groups;
	std::unordered_set<string> visited;
	for (const auto &frag : snap.fragments) {
		if (adj.find(frag.fragment_id) == adj.end() || visited.count(frag.fragment_id) > 0) {
			continue;
		}
		vector<string> component;
		vector<string> stack {frag.fragment_id};
		visited.insert(frag.fragment_id);
		while (!stack.empty()) {
			string cur = std::move(stack.back());
			stack.pop_back();
			component.push_back(cur);
			for (const auto &next : adj[cur]) {
				if (visited.insert(next).second) {
					stack.push_back(next);
				}
			}
		}
		if (component.size() > 1) {
			groups.push_back(std::move(component));
		}
	}
	return groups;
}

DuckSkeinExplainSnapshot BuildDefaultLocalSnapshot(ClientContext &context, const PhysicalPlanFinalizedInfo &info) {
	DuckSkeinExplainSnapshot snap;
	snap.schema_version = 1;
	snap.decision = "LOCAL";
	snap.provisional = false;

	const auto &core = CorePatchSet::Get();
	snap.compute_build.duckdb_commit = core.source_id;
	snap.compute_build.patch_set_id = core.core_patch_set_id;

	const FrozenQuerySettings settings = ReadQuerySettingsSafe(context);
	snap.frozen_environment_digest =
	    ComputeSha256Hex("DUCKSKEIN_FROZEN_ENV", settings.ToCanonicalString() + "|build=" + core.source_id);

	if (settings.execution == ExecutionMode::OFF) {
		snap.decision_reason = "EXECUTION_OFF";
	} else if (context.IsConnected()) {
		snap.decision_reason = "CORE_REMOTE_ROUTING_ACTIVE";
	} else if (DBConfig::GetConfig(context).IsOptimizerDisabled(OptimizerType::JOIN_ORDER)) {
		snap.decision_reason = "OPTIMIZER_DISABLED_BY_SESSION";
	} else {
		snap.decision_reason = "COST_WINNER";
	}

	string raw_plan_fingerprint;
	try {
		raw_plan_fingerprint = BytesToLowerHex(PhysicalPlanCodec::Digest(context, info.root));
	} catch (const Exception &) {
		raw_plan_fingerprint = info.root.ToString();
	}
	snap.query_semantic_fingerprint = ComputeSha256Hex("DUCKSKEIN_QUERY_SEMANTIC", raw_plan_fingerprint);

	snap.plan.search_mode = "DP";
	snap.plan.region_count = 1;
	snap.plan.memo_frontier_max = 1;
	snap.plan.sample_rows = 0;
	snap.plan.sample_ms = 0;

	vector<string> outline_lines;
	bool has_agg = false;
	AggregateExplainInfo agg_info;
	bool has_write = false;
	WriteTargetExplainInfo write_info;
	WalkPhysicalOutline(info.root, 0, outline_lines, snap.read_views, has_agg, agg_info, has_write, write_info);

	FragmentExplainInfo root_frag;
	root_frag.fragment_id = "frag_0";
	root_frag.placement = "COORDINATOR";
	root_frag.physical_root_id = PhysicalOperatorToString(info.root.type) + "_0";
	root_frag.physical_outline = StringUtil::Join(outline_lines, "\n");
	root_frag.has_aggregate = has_agg;
	root_frag.aggregate = std::move(agg_info);
	root_frag.estimated_rows = static_cast<uint64_t>(info.root.estimated_cardinality);
	root_frag.estimated_bytes = root_frag.estimated_rows * 8ULL;
	snap.fragments.push_back(std::move(root_frag));

	if (has_write) {
		snap.has_write_target = true;
		snap.write_target = std::move(write_info);
	}

	CandidateExplainInfo local_cand;
	local_cand.placement = "LOCAL";
	local_cand.expected_cost = static_cast<double>(info.root.estimated_cardinality);
	local_cand.risk = 0.0;
	snap.candidates.push_back(std::move(local_cand));

	return snap;
}

} // namespace

string ComputeSnapshotDigest(const DuckSkeinExplainSnapshot &snap) {
	const string canonical = "{" + RenderStaticFieldsJson(snap, /*include_digest=*/false) + "}";
	return ComputeSha256Hex("DUCKSKEIN_EXPLAIN_STATIC", canonical);
}

void SealExplainSnapshot(DuckSkeinExplainSnapshot &snap) {
	snap.snapshot_digest = ComputeSnapshotDigest(snap);
}

string ComputeOverlayDigest(const DuckSkeinRuntimeProfileOverlay &overlay, const string &snapshot_digest) {
	const string canonical = snapshot_digest + "\n{" + RenderOverlayFieldsJson(overlay, /*include_digest=*/false) + "}";
	return ComputeSha256Hex("DUCKSKEIN_EXPLAIN_RUNTIME_OVERLAY", canonical);
}

void SealRuntimeOverlay(DuckSkeinRuntimeProfileOverlay &overlay, const string &snapshot_digest) {
	overlay.snapshot_digest = snapshot_digest;
	overlay.runtime_replan = false;
	overlay.overlay_digest = ComputeOverlayDigest(overlay, snapshot_digest);
}

string RenderDuckSkeinJson(const DuckSkeinExplainSnapshot &snap, const DuckSkeinRuntimeProfileOverlay *overlay) {
	string out = "{";
	out += RenderStaticFieldsJson(snap, /*include_digest=*/true);
	if (overlay != nullptr) {
		out += ",";
		out += RenderOverlayFieldsJson(*overlay, /*include_digest=*/true);
	}
	out += "}";
	return out;
}

string RenderDuckSkeinText(const DuckSkeinExplainSnapshot &snap, const DuckSkeinRuntimeProfileOverlay *overlay) {
	std::ostringstream out;
	out.imbue(std::locale::classic());
	out << "DuckSkein Plan (schema_version=" << snap.schema_version << ", decision=" << snap.decision
	    << ", decision_reason=" << snap.decision_reason << ", provisional=" << JsonBool(snap.provisional) << ")\n";
	out << "  snapshot_digest: " << snap.snapshot_digest << "\n";
	out << "  query_semantic_fingerprint: " << snap.query_semantic_fingerprint << "\n";
	out << "  frozen_environment_digest: " << snap.frozen_environment_digest << "\n";
	out << "  compute_build: duckdb_commit=" << snap.compute_build.duckdb_commit
	    << ", patch_set_id=" << snap.compute_build.patch_set_id << "\n";
	if (!snap.execution_profile_id.empty()) {
		out << "  execution_profile_id: " << snap.execution_profile_id << "\n";
	}
	if (snap.has_cluster) {
		out << "  cluster: name=" << snap.cluster.name << ", configured=" << snap.cluster.configured_worker_count
		    << ", available=" << snap.cluster.available_worker_count << ", excluded=["
		    << StringUtil::Join(snap.cluster.excluded_workers, ", ") << "]\n";
	}
	out << "  plan: search_mode=" << snap.plan.search_mode << ", region_count=" << snap.plan.region_count
	    << ", memo_frontier_max=" << snap.plan.memo_frontier_max << ", sample_rows=" << snap.plan.sample_rows
	    << ", sample_ms=" << snap.plan.sample_ms << "\n";

	if (!snap.read_views.empty()) {
		out << "Read Views:\n";
		for (const auto &rv : snap.read_views) {
			out << "  - source=" << rv.source << " placement=" << rv.source_placement
			    << " layout=" << rv.storage_layout.description << "(reused=" << JsonBool(rv.storage_layout.reused)
			    << ", reason=" << rv.storage_layout.reason << ")";
			if (rv.has_scan && rv.scan.has_split_count) {
				out << " splits=" << rv.scan.split_count << "(" << rv.scan.split_assignment_mode << ")";
			} else {
				out << " splits=undetermined";
			}
			out << " stats=" << rv.statistics_source << "/" << rv.statistics_confidence << "\n";
		}
	}

	if (!snap.fragments.empty()) {
		out << "Fragments:\n";
		for (const auto &frag : snap.fragments) {
			out << "  - fragment_id=" << frag.fragment_id << " placement=" << frag.placement;
			if (frag.has_cohort_width) {
				out << " cohort_width=" << frag.cohort_width;
			}
			out << " root=" << frag.physical_root_id << " est_rows=" << frag.estimated_rows
			    << " est_bytes=" << frag.estimated_bytes << "\n";
			if (frag.has_aggregate) {
				out << "    aggregate: impl=" << frag.aggregate.implementation
				    << " strategy=" << frag.aggregate.strategy << " reason=" << frag.aggregate.selection_reason << "\n";
			}
			if (!frag.physical_outline.empty()) {
				out << "    outline: " << StringUtil::Replace(frag.physical_outline, "\n", " | ") << "\n";
			}
		}
	}

	const auto streaming_groups = ComputeStreamingGroups(snap);
	if (!streaming_groups.empty()) {
		out << "Streaming Groups:\n";
		for (idx_t i = 0; i < streaming_groups.size(); i++) {
			out << "  - group_" << i << ": [" << StringUtil::Join(streaming_groups[i], ", ") << "]\n";
		}
	}

	if (!snap.worker_positions.empty()) {
		out << "Worker Positions:\n";
		for (const auto &wp : snap.worker_positions) {
			out << "  - position=" << wp.position << " endpoint=" << wp.endpoint << " fragments=["
			    << StringUtil::Join(wp.fragment_ids, ", ") << "] physical_plan_digest=" << wp.physical_plan_digest
			    << " expected_pipeline_graph_digest=" << wp.expected_pipeline_graph_digest << "\n";
		}
	}

	if (!snap.exchanges.empty()) {
		out << "Exchanges:\n";
		for (const auto &ex : snap.exchanges) {
			out << "  - exchange_id=" << ex.exchange_id << " " << ex.producer_fragment << " -> " << ex.consumer_fragment
			    << " dist=" << ex.distribution << " partitions=" << ex.partition_count << " mode=" << ex.mode
			    << " order_preserved=" << JsonBool(ex.order_preservation) << " est_bytes=" << ex.estimated_bytes
			    << " skew_f_max=" << FormatJsonDouble(ex.skew.f_max) << "\n";
		}
	}

	if (!snap.filters.empty()) {
		out << "Runtime Filters:\n";
		for (const auto &flt : snap.filters) {
			out << "  - filter_id=" << flt.filter_id << " kind=" << flt.kind << " producer=" << flt.producer_fragment
			    << " consumers=" << flt.consumers.size() << "\n";
		}
	}

	if (snap.has_recursive_statement) {
		out << "Recursive Statement: mode=" << snap.recursive_statement.mode
		    << " partitions=" << snap.recursive_statement.partition_count
		    << " dedupe=" << snap.recursive_statement.dedupe_mode << "\n";
	}

	if (snap.has_write_target) {
		out << "Write Target: target=" << snap.write_target.target
		    << " placement=" << snap.write_target.writer_placement << " layout=" << snap.write_target.layout_description
		    << " commit_mode=" << snap.write_target.commit_mode << "\n";
	}

	if (overlay != nullptr) {
		out << "Runtime Profile Overlay (kind=" << overlay->overlay_kind
		    << ", terminal_class=" << overlay->terminal_class
		    << ", runtime_replan=" << JsonBool(overlay->runtime_replan)
		    << ", overlay_digest=" << overlay->overlay_digest << ")\n";
		for (const auto &wt : overlay->worker_targets) {
			out << "  - worker_target position=" << wt.position << " endpoint=" << wt.endpoint
			    << " start_state=" << wt.start_state << "\n";
		}
		for (const auto &fa : overlay->fragments_actual) {
			out << "  - fragment_actual fragment_id=" << fa.fragment_id << " rows=" << fa.actual_rows
			    << " bytes=" << fa.actual_bytes << " cpu_s=" << FormatJsonDouble(fa.cpu_seconds)
			    << " spill_bytes=" << fa.spill_bytes
			    << " scan_time_variance=" << FormatJsonDouble(fa.scan_time_variance) << "\n";
		}
		for (const auto &ea : overlay->exchanges_actual) {
			out << "  - exchange_actual exchange_id=" << ea.exchange_id << " bytes=" << ea.bytes
			    << " credit_stall_ms=" << FormatJsonDouble(ea.credit_stall_ms)
			    << " max_partition_bytes=" << ea.max_partition_bytes << "\n";
		}
		for (const auto &fa : overlay->filters_actual) {
			out << "  - filter_actual filter_id=" << fa.filter_id << " state=" << fa.state
			    << " rows_before=" << fa.rows_before << " rows_after=" << fa.rows_after << "\n";
		}
		if (overlay->has_write) {
			out << "  - write_request_id=" << overlay->write.write_request_id << "\n";
		}
	}

	return out.str();
}

DuckSkeinExplainRenderer::DuckSkeinExplainRenderer(ClientContext &context_p, DuckSkeinExplainFormat format_p)
    : context(context_p), format(format_p) {
}

void DuckSkeinExplainRenderer::ToStreamInternal(RenderTree &, BaseTreeRenderer &ss) {
	auto state = context.registered_state->Get<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
	if (!state || !state->sealed_snapshot) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXPLAIN_SNAPSHOT",
		                    "No sealed DuckSkein EXPLAIN snapshot is available for rendering");
	}
	const auto &snap = *state->sealed_snapshot;
	if (format == DuckSkeinExplainFormat::JSON) {
		ss << RenderDuckSkeinJson(snap, nullptr);
	} else {
		ss << RenderDuckSkeinText(snap, nullptr);
	}
}

void DuckSkeinExplainRenderer::RenderProfiler(const QueryProfiler &, BaseTreeRenderer &ss) {
	auto state = context.registered_state->Get<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
	if (!state || state->last_finalized_kind != PhysicalPlanFinalizationKind::EXPLAIN_ANALYZE ||
	    !state->sealed_snapshot) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CONTINUOUS_PROFILING_UNSUPPORTED",
		                    "DuckSkein EXPLAIN formats ('duckskein', 'duckskein_json') cannot be used as continuous "
		                    "profiling output; use EXPLAIN or EXPLAIN ANALYZE instead");
	}
	const auto &snap = *state->sealed_snapshot;
	DuckSkeinRuntimeProfileOverlay overlay;
	if (state->pending_custom_overlay) {
		overlay = *state->pending_custom_overlay;
		state->pending_custom_overlay.reset();
		SealRuntimeOverlay(overlay, snap.snapshot_digest);
	} else {
		overlay.overlay_kind = "ANALYZE_SUCCESS";
		overlay.runtime_replan = false;
		overlay.terminal_class = "SUCCEEDED";

		uint64_t actual_rows = 0;
		double cpu_seconds = 0.0;
		uint64_t spill_bytes = 0;
		uint64_t scanned_bytes = 0;
		// Read bytes_scanned from the collapsed ProfilingNode tree (after Core's CollapseSecureViews) rather than
		// uncollapsed profiler.GetBytesScanned() so SECURE VIEW internals are never leaked (M2-22).
		QueryProfiler::Get(context).GetRootUnderLock([&](optional_ptr<ProfilingNode> root) {
			if (!root) {
				return;
			}
			const ProfilingNode *target_node = root.get();
			if (target_node->GetOperatorMetrics().operator_type == PhysicalOperatorType::EXPLAIN_ANALYZE &&
			    !target_node->children.empty() && target_node->children[0]) {
				target_node = target_node->children[0].get();
			}
			actual_rows = static_cast<uint64_t>(target_node->GetOperatorMetrics().elements_returned);
			AccumulateProfilerMetrics(*target_node, cpu_seconds, spill_bytes, scanned_bytes);
		});

		for (const auto &frag : snap.fragments) {
			FragmentActual fa;
			fa.fragment_id = frag.fragment_id;
			fa.actual_rows = actual_rows;
			fa.actual_bytes = scanned_bytes;
			fa.cpu_seconds = cpu_seconds;
			fa.spill_bytes = spill_bytes;
			fa.scan_time_variance = 0.0;
			overlay.fragments_actual.push_back(std::move(fa));
		}
		overlay.profile_completeness.push_back({"COORDINATOR", "COMPLETE"});
		SealRuntimeOverlay(overlay, snap.snapshot_digest);
	}

	if (format == DuckSkeinExplainFormat::JSON) {
		ss << RenderDuckSkeinJson(snap, &overlay);
	} else {
		ss << RenderDuckSkeinText(snap, &overlay);
	}
}

void RegisterExplainRenderers(DBConfig &config, explain_snapshot_enrich_fn_t enrich_fn) {
	auto make_guarded_renderer = [](ClientContext &context, DuckSkeinExplainFormat format) -> unique_ptr<TreeRenderer> {
		// Reject continuous profiling (SET/PRAGMA enable_profiling, EXPLAIN ANALYZE SET enable_profiling,
		// and direct C++ EnableProfilingSetting::SetLocal outside an EXPLAIN statement) per design doc 12 §8.3.
		// Legitimate EXPLAIN / EXPLAIN ANALYZE invocations call CreateRenderer during Bind/Plan (while an active
		// query runs before physical plan finalization) and again post-finalization with matching EXPLAIN format.
		const char *expected_format = (format == DuckSkeinExplainFormat::JSON) ? "duckskein_json" : "duckskein";
		const bool has_active_query =
		    context.transaction.HasActiveTransaction() &&
		    context.transaction.ActiveTransaction().active_query.load() != NumericLimits<transaction_t>::Maximum();
		if (!has_active_query) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CONTINUOUS_PROFILING_UNSUPPORTED",
			                    "DuckSkein EXPLAIN formats ('duckskein', 'duckskein_json') are only valid for EXPLAIN "
			                    "and EXPLAIN ANALYZE, not continuous profiling");
		}
		auto state = context.registered_state->Get<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
		if (state && state->has_finalized_plan) {
			const bool valid_explain = IsExplainFinalizationKind(state->last_finalized_kind) &&
			                           StringUtil::CIEquals(state->last_explain_format, expected_format) &&
			                           !state->explaining_profiling_setting;
			if (!valid_explain) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CONTINUOUS_PROFILING_UNSUPPORTED",
				                    "DuckSkein EXPLAIN formats ('duckskein', 'duckskein_json') are only valid for "
				                    "EXPLAIN and EXPLAIN ANALYZE, not continuous profiling");
			}
		}
		return make_uniq<DuckSkeinExplainRenderer>(context, format);
	};

	auto text_ext = make_shared_ptr<ProfilerExtension>();
	text_ext->create_renderer = [make_guarded_renderer](ClientContext &context) -> unique_ptr<TreeRenderer> {
		return make_guarded_renderer(context, DuckSkeinExplainFormat::TEXT);
	};
	text_ext->on_physical_plan_finalized = [enrich_fn](ClientContext &context, const PhysicalPlanFinalizedInfo &info) {
		auto state = context.registered_state->GetOrCreate<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
		state->has_finalized_plan = true;
		state->last_finalized_kind = info.kind;
		state->last_explain_format = info.explain_format;
		state->explaining_profiling_setting = false;
		if (info.kind == PhysicalPlanFinalizationKind::EXPLAIN_ANALYZE && info.root.type == PhysicalOperatorType::SET) {
			const string set_name = info.root.Cast<PhysicalSet>().name.ToStdString();
			state->explaining_profiling_setting = StringUtil::CIEquals(set_name, "enable_profiling") ||
			                                      StringUtil::CIEquals(set_name, "profiling_output");
		}

		// Skip snapshot construction, codec digesting, and enrichment on ordinary SQL queries and built-in EXPLAIN
		// formats so regular queries incur zero EXPLAIN snapshot overhead (M2-20).
		if (!IsExplainFinalizationKind(info.kind) || !IsDuckSkeinExplainFormatName(info.explain_format)) {
			state->sealed_snapshot.reset();
			return;
		}

		DuckSkeinExplainSnapshot snap;
		if (state->pending_custom_snapshot) {
			snap = *state->pending_custom_snapshot;
			state->pending_custom_snapshot.reset();
		} else {
			snap = BuildDefaultLocalSnapshot(context, info);
			if (enrich_fn) {
				enrich_fn(context, info, snap);
			}
		}
		if (snap.snapshot_digest.empty()) {
			SealExplainSnapshot(snap);
		}
		state->sealed_snapshot = make_shared_ptr<const DuckSkeinExplainSnapshot>(std::move(snap));
	};
	ProfilerExtension::Register(config, "duckskein", std::move(text_ext));

	auto json_ext = make_shared_ptr<ProfilerExtension>();
	json_ext->create_renderer = [make_guarded_renderer](ClientContext &context) -> unique_ptr<TreeRenderer> {
		return make_guarded_renderer(context, DuckSkeinExplainFormat::JSON);
	};
	ProfilerExtension::Register(config, "duckskein_json", std::move(json_ext));
}

} // namespace duckskein
} // namespace duckdb
