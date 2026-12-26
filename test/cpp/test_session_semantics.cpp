#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckskein/execution/session_semantics.hpp"

#include <algorithm>
#include <functional>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// Settings that a Worker does not need. The binder or the optimizer has already used them for the plan, or they are
// about the resources, files, logs or storage of one process, or about how a client shows results.
const unordered_set<string> &SettingsThatStayLocal() {
	static const unordered_set<string> NAMES = {"access_mode",
	                                            "active_grammar_extensions",
	                                            "allocator_background_threads",
	                                            "allocator_bulk_deallocation_flush_threshold",
	                                            "allocator_flush_threshold",
	                                            "allow_community_extensions",
	                                            "allow_extension_repositories",
	                                            "allow_extensions_metadata_mismatch",
	                                            "allow_parser_override_extension",
	                                            "allow_persistent_secrets",
	                                            "allow_unredacted_secrets",
	                                            "allow_unsigned_extensions",
	                                            "allowed_configs",
	                                            "allowed_directories",
	                                            "allowed_paths",
	                                            "approximate_join_order_threshold",
	                                            "arrow_large_buffer_size",
	                                            "arrow_lossless_conversion",
	                                            "arrow_output_list_view",
	                                            "arrow_output_version",
	                                            "asof_loop_join_threshold",
	                                            "async_threads",
	                                            "auto_checkpoint_skip_wal_threshold",
	                                            "autoinstall_extension_repository",
	                                            "autoinstall_known_extensions",
	                                            "autoload_known_extensions",
	                                            "block_allocator_memory",
	                                            "cache_local_files",
	                                            "catalog_error_max_schemas",
	                                            "checkpoint_on_detach",
	                                            "checkpoint_threshold",
	                                            "current_dialect",
	                                            "current_transaction_invalidation_policy",
	                                            "custom_extension_repository",
	                                            "custom_user_agent",
	                                            "debug_checkpoint_scan_sleep_ms",
	                                            "default_block_size",
	                                            "default_secret_storage",
	                                            "default_transaction_invalidation_policy",
	                                            "delim_join_as_cte",
	                                            "disable_database_invalidation",
	                                            "disable_parquet_prefetching",
	                                            "disabled_compression_methods",
	                                            "disabled_filesystems",
	                                            "disabled_log_types",
	                                            "disabled_optimizers",
	                                            "duckdb_api",
	                                            "dynamic_or_filter_threshold",
	                                            "enable_external_access",
	                                            "enable_external_file_cache",
	                                            "enable_fsst_vectors",
	                                            "enable_http_metadata_cache",
	                                            "enable_logging",
	                                            "enable_macro_dependencies",
	                                            "enable_object_cache",
	                                            "enable_optimistic_write",
	                                            "enable_optimizer",
	                                            "enable_profiling",
	                                            "enable_progress_bar",
	                                            "enable_progress_bar_print",
	                                            "enable_view_dependencies",
	                                            "enabled_log_types",
	                                            "errors_as_json",
	                                            "experimental_metadata_reuse",
	                                            "explain_output",
	                                            "extension_directories",
	                                            "extension_directory",
	                                            "extension_repository_directory",
	                                            "external_file_cache_local_max_block_size",
	                                            "external_file_cache_remote_max_block_size",
	                                            "external_file_cache_remote_min_block_size",
	                                            "external_file_cache_request_sizing",
	                                            "external_file_cache_spill",
	                                            "external_threads",
	                                            "file_search_path",
	                                            "force_column_metadata_reuse",
	                                            "force_compression",
	                                            "fsync_mode",
	                                            "geometry_minimum_shredding_size",
	                                            "home_directory",
	                                            "http_client_pool_capacity",
	                                            "http_proxy",
	                                            "http_proxy_password",
	                                            "http_proxy_username",
	                                            "http_retry_quota_throttled",
	                                            "http_retry_throttled_wait_ms",
	                                            "ignore_unknown_crs",
	                                            "immediate_transaction_mode",
	                                            "index_scan_max_count",
	                                            "index_scan_percentage",
	                                            "initial_column_segment_size",
	                                            "integer_division",
	                                            "lambda_syntax",
	                                            "late_materialization_max_rows",
	                                            "legacy_disable_null_type",
	                                            "legacy_metrics_format",
	                                            "lock_configuration",
	                                            "log_query_path",
	                                            "logging_level",
	                                            "logging_mode",
	                                            "logging_sink",
	                                            "logging_storage",
	                                            "max_expression_depth",
	                                            "max_memory",
	                                            "max_streaming_buffer_size",
	                                            "max_temp_directory_size",
	                                            "max_vacuum_tasks",
	                                            "memory_limit",
	                                            "merge_join_threshold",
	                                            "nested_loop_join_threshold",
	                                            "null_order",
	                                            "operator_memory_limit",
	                                            "order_by_non_integer_literal",
	                                            "ordered_aggregate_threshold",
	                                            "parquet_metadata_cache",
	                                            "parquet_prefetch_column_gap",
	                                            "partitioned_write_flush_threshold",
	                                            "partitioned_write_max_open_files",
	                                            "password",
	                                            "pin_threads",
	                                            "pipeline_dependency_mode",
	                                            "pivot_filter_threshold",
	                                            "pivot_limit",
	                                            "prefer_range_joins",
	                                            "prefetch_all_parquet_files",
	                                            "preserve_identifier_case",
	                                            "produce_arrow_string_view",
	                                            "profile_output",
	                                            "profiling_coverage",
	                                            "profiling_mode",
	                                            "profiling_output",
	                                            "profiling_renderer_settings",
	                                            "progress_bar_time",
	                                            "read_ahead_depth",
	                                            "redact_http_logs",
	                                            "regex_match_operator_semantics",
	                                            "scheduler_process_partial",
	                                            "schema",
	                                            "search_path",
	                                            "secret_directory",
	                                            "show_behavior",
	                                            "standard_vector_size",
	                                            "storage_block_prefetch",
	                                            "storage_compatibility_version",
	                                            "streaming_buffer_size",
	                                            "table_function_identifier_conversion",
	                                            "temp_directory",
	                                            "temp_file_encryption",
	                                            "threads",
	                                            "tracked_metrics",
	                                            "user",
	                                            "username",
	                                            "vacuum_rebuild_indexes",
	                                            "validate_external_file_cache",
	                                            "variant_minimum_shredding_size",
	                                            "wal_autocheckpoint",
	                                            "wal_autocheckpoint_entries",
	                                            "warnings_as_errors",
	                                            "worker_threads",
	                                            "write_buffer_row_group_count",
	                                            "write_buffer_row_group_memory_limit",
	                                            "zstd_min_string_length"};
	return NAMES;
}

string ErrorOf(const std::function<void()> &action) {
	try {
		action();
	} catch (const std::exception &ex) {
		return ErrorData(ex).Message();
	}
	return string();
}

} // namespace

// A new setting in DuckDB fails this test. If it changes results or errors, and DuckDB reads it while it restores or
// runs a plan, add it to SessionSemanticsManifest::SettingNames(). If not, add it to the list above.
TEST_CASE("Every DuckDB setting is either sent to Workers or known to stay local (DSK-IR-008)",
          "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection con(db);
	const auto &sent = SessionSemanticsManifest::SettingNames();
	unordered_set<string> unreviewed;
	auto settings =
	    con.Query("SELECT name FROM duckdb_settings() UNION SELECT name FROM duckdb_settings(deprecated := true)");
	REQUIRE_FALSE(settings->HasError());
	for (auto &row : *settings) {
		const auto name = row.GetValue<string>(0);
		if (StringUtil::StartsWith(name, "duckskein_")) {
			continue;
		}
		const bool is_sent = std::find(sent.begin(), sent.end(), name) != sent.end();
		REQUIRE_FALSE((is_sent && SettingsThatStayLocal().count(name) > 0));
		if (!is_sent && SettingsThatStayLocal().count(name) == 0) {
			unreviewed.insert(name);
		}
	}
	REQUIRE(unreviewed == unordered_set<string>());
}

TEST_CASE("The session semantics manifest makes a Worker session equal to the Coordinator session (DSK-IR-008)",
          "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection coordinator(db);
	Connection worker(db);
	const vector<pair<string, string>> values = {{"default_collation", "NOCASE"},
	                                             {"default_null_order", "NULLS_FIRST"},
	                                             {"default_order", "DESC"},
	                                             {"dialect_compatibility_mode", "SPARK"},
	                                             {"disable_timestamptz_casts", "true"},
	                                             {"error_on_division_by_zero", "false"},
	                                             {"ieee_floating_point_ops", "false"},
	                                             {"max_execution_time", "60000"},
	                                             {"old_implicit_casting", "true"},
	                                             {"perfect_ht_threshold", "20"},
	                                             {"preserve_insertion_order", "false"},
	                                             {"scalar_subquery_error_on_multiple_rows", "false"},
	                                             {"Calendar", "buddhist"},
	                                             {"TimeZone", "America/New_York"},
	                                             {"json_geometry_format", "geojson"},
	                                             {"binary_as_string", "true"},
	                                             {"enable_geoparquet_conversion", "false"},
	                                             {"parquet_can_have_nan", "true"},
	                                             {"parquet_use_page_index", "false"}};
	REQUIRE(values.size() == SessionSemanticsManifest::SettingNames().size());
	for (const auto &setting : values) {
		REQUIRE_FALSE(coordinator.Query("SET SESSION " + setting.first + " = '" + setting.second + "'")->HasError());
	}
	// The Worker may have other values, and may have locked its configuration.
	REQUIRE_FALSE(worker.Query("SET SESSION TimeZone = 'Asia/Tokyo'")->HasError());
	REQUIRE_FALSE(worker.Query("SET GLOBAL lock_configuration = true")->HasError());

	const auto manifest = SessionSemanticsManifest::CaptureFromContext(*coordinator.context);
	REQUIRE(manifest.entries.size() == values.size());
	manifest.Apply(*worker.context);
	for (const auto &setting : values) {
		Value value;
		REQUIRE(static_cast<bool>(worker.context->TryGetCurrentSetting(Identifier(setting.first), value)));
		INFO(setting.first);
		REQUIRE(value.ToString() == setting.second);
	}
}

TEST_CASE("A setting of the Coordinator session can be NULL (DSK-IR-008)", "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection coordinator(db);
	Connection worker(db);
	vector<string> nulls;
	for (const auto &name : SessionSemanticsManifest::SettingNames()) {
		// DuckDB refuses it for some settings.
		coordinator.Query("SET SESSION " + name + " = NULL");
		Value value;
		REQUIRE(static_cast<bool>(coordinator.context->TryGetCurrentSetting(Identifier(name), value)));
		if (value.IsNull()) {
			nulls.push_back(name);
		}
	}
	REQUIRE(nulls.size() >= 8);
	SessionSemanticsManifest::CaptureFromContext(*coordinator.context).Apply(*worker.context);
	for (const auto &name : nulls) {
		INFO(name);
		Value value;
		REQUIRE(static_cast<bool>(worker.context->TryGetCurrentSetting(Identifier(name), value)));
		REQUIRE(value.IsNull());
	}
}

TEST_CASE("A Worker refuses session settings that it cannot apply (DSK-IR-008)", "[duckskein][plan_ir]") {
	DuckDB db(nullptr);
	Connection con(db);
	const auto manifest = SessionSemanticsManifest::CaptureFromContext(*con.context);

	DBConfig config;
	config.options.load_extensions = false;
	DuckDB plain_db(nullptr, &config);
	Connection plain(plain_db);
	const auto plain_manifest = SessionSemanticsManifest::CaptureFromContext(*plain.context);
	REQUIRE(plain_manifest.entries.size() < manifest.entries.size());
	REQUIRE_NOTHROW(plain_manifest.Apply(*plain.context));

	// ICU changes the meaning of casts, so it must be loaded on both sides or on neither.
	REQUIRE(StringUtil::Contains(ErrorOf([&] { manifest.Apply(*plain.context); }),
	                             "[SESSION_SEMANTICS_UNAVAILABLE] this Worker has no setting 'Calendar'"));
	REQUIRE(StringUtil::Contains(ErrorOf([&] { plain_manifest.Apply(*con.context); }),
	                             "[SESSION_SEMANTICS_INCOMPLETE] the Coordinator has no setting 'Calendar'"));

	auto unknown = manifest;
	unknown.entries.push_back({"threads", "1"});
	REQUIRE(StringUtil::Contains(ErrorOf([&] { unknown.Apply(*con.context); }),
	                             "[SESSION_SEMANTICS_MALFORMED] unexpected setting 'threads'"));
}
