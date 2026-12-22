#pragma once

#include "duckskein/error.hpp"
#include "duckskein/provider/write_coordinator.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

#include <functional>
#include <type_traits>

namespace duckdb {
class DatabaseInstance;

namespace duckskein {

// Maximum immutable files permitted in a single distributed write manifest (Design Doc 11 section 6).
static constexpr idx_t MAX_WRITE_MANIFEST_FILES = 65536ULL;

// Single immutable data file written and checksum-sealed by a Worker task.
struct WrittenFileEntry {
	uint32_t file_ordinal = 0;
	uint32_t worker_position = 0;
	string file_path;
	string final_file_name;
	uint64_t row_count = 0;
	uint64_t byte_size = 0;
	string sha256_checksum;
};

// Terminal manifest produced by one Worker writer task after closing and verifying all its files.
struct TaskWriteManifest {
	string write_request_id;
	uint32_t worker_position = 0;
	string staging_namespace;
	vector<WrittenFileEntry> entries;
	uint64_t total_rows = 0;
	uint64_t total_bytes = 0;
	string content_id;
};

// Coordinator-validated, immutable write-set spanning all W expected writer tasks (Design Doc 11 section 7).
struct ValidatedWriteSet {
	string write_request_id;
	string target;
	string staging_namespace;
	uint32_t expected_worker_count = 0;
	vector<WrittenFileEntry> files;
	uint64_t total_rows = 0;
	uint64_t total_bytes = 0;
	string content_id;
};

// Options controlling Worker-side streaming Parquet shard generation via DuckDB's native Parquet CopyFunction.
struct ParquetShardWriteOptions {
	string staging_dir;
	string write_request_id;
	uint32_t worker_position = 0;
	vector<string> column_names;
	vector<LogicalType> column_types;
	string compression = "snappy";
	uint64_t row_group_size = 122880ULL;
	bool write_empty_file = true;
};

// Streaming native Parquet shard writer executed on each Worker without SQL rebind.
class WorkerParquetShardWriter {
public:
	WorkerParquetShardWriter(ClientContext &context, ParquetShardWriteOptions options);
	~WorkerParquetShardWriter();

	WorkerParquetShardWriter(const WorkerParquetShardWriter &) = delete;
	WorkerParquetShardWriter &operator=(const WorkerParquetShardWriter &) = delete;

	// Streams one DataChunk directly into DuckDB's Parquet CopyFunction sink.
	void AppendChunk(DataChunk &chunk);

	// Finalizes and closes the Parquet file, computes its byte size and SHA-256 checksum, and returns the
	// sealed TaskWriteManifest. Safe to call when 0 chunks were appended (honors options.write_empty_file).
	TaskWriteManifest FinalizeAndSeal();

	// Best-effort cleanup of any partially written staging file on Worker error or cancellation.
	void AbortAndCleanup();

private:
	void EnsureWriterInitialized();

	ClientContext &context;
	ParquetShardWriteOptions options;
	string shard_file_name;
	string shard_file_path;
	bool initialized = false;
	bool finalized = false;
	bool aborted = false;
	uint64_t rows_written = 0;

	struct Impl;
	unique_ptr<Impl> impl;
};

// Result returned by a ParallelWriteCommitAdapter::Commit call.
struct ParallelWriteCommitResult {
	WriteOutcomeState outcome = WriteOutcomeState::NOT_COMMITTED;
	string write_request_id;
	string target;
	uint64_t committed_version = 0;
	uint64_t affected_rows = 0;
	uint64_t committed_files = 0;
	uint64_t committed_bytes = 0;
	string safe_error_message;
};

// Provider-agnostic atomic commit adapter interface for parallel multi-Worker writes (Design Doc 11 section 2.2).
class ParallelWriteCommitAdapter {
public:
	virtual ~ParallelWriteCommitAdapter() = default;

	// Prepares and returns the isolated staging namespace for this write_request_id.
	virtual string BeginWrite(FileSystem &fs, const string &write_request_id, const string &target) = 0;

	// Atomically publishes the validated write-set + durable WriteReceipt under write_request_id.
	virtual ParallelWriteCommitResult Commit(FileSystem &fs, const string &write_request_id, const string &target,
	                                         const ValidatedWriteSet &write_set) = 0;

	// Authoritative read-only receipt lookup for UNKNOWN resolution (Design Doc 11 section 9.3).
	virtual WriteOutcomeRecord LookupOutcome(FileSystem &fs, const string &write_request_id, const string &target) = 0;

	// Best-effort cleanup of uncommitted staging files (strictly forbidden when outcome is UNKNOWN).
	virtual void AbortBestEffort(FileSystem &fs, const string &write_request_id, const string &staging_dir) = 0;
};

// Concrete adapter for distributed `COPY (<query>) TO '<dir>/' (FORMAT PARQUET, ...)` directory targets.
// Workers write immutable Parquet shards under `<target>/.duckskein_staging/<write_request_id>/`; Coordinator
// validates all manifests, atomically promotes shards into `<target>/`, and writes a durable receipt under
// `<target>/.duckskein_receipts/<write_request_id>.json`.
class DirectoryParquetCommitAdapter : public ParallelWriteCommitAdapter {
public:
	explicit DirectoryParquetCommitAdapter(
	    CopyOverwriteMode overwrite_mode_p = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);

	string BeginWrite(FileSystem &fs, const string &write_request_id, const string &target) override;
	ParallelWriteCommitResult Commit(FileSystem &fs, const string &write_request_id, const string &target,
	                                 const ValidatedWriteSet &write_set) override;
	WriteOutcomeRecord LookupOutcome(FileSystem &fs, const string &write_request_id, const string &target) override;
	void AbortBestEffort(FileSystem &fs, const string &write_request_id, const string &staging_dir) override;

	static string NormalizeDirectoryTarget(const string &raw_target);
	static string BuildStagingDirectory(const string &normalized_target, const string &write_request_id);
	static string BuildReceiptPath(const string &normalized_target, const string &write_request_id);

	// Configures the bounded timeout (in milliseconds) for acquiring the cross-process directory commit lockfile.
	void SetCommitLockTimeoutMs(uint64_t timeout_ms);

private:
	CopyOverwriteMode overwrite_mode;
	uint64_t commit_lock_timeout_ms = 10000ULL;
};

// Immutable storage coordinates for a LakehouseManifestCommitAdapter table.
struct LakehouseManifestConfig {
	string table_identifier;
	string warehouse_root;
};

// Snapshot metadata published atomically by LakehouseManifestCommitAdapter (DuckLake / Iceberg / Delta model).
struct LakehouseSnapshot {
	uint64_t version = 0;
	string write_request_id;
	string content_id;
	vector<WrittenFileEntry> added_files;
	uint64_t total_rows = 0;
	uint64_t total_bytes = 0;
};

// Fault-injection mode for testing tri-state commit outcomes (COMMITTED / NOT_COMMITTED / UNKNOWN) and Core Seam #13.
enum class LakehouseCommitFaultMode : uint8_t {
	NONE = 0,
	// Rejects before atomic commit boundary -> NOT_COMMITTED.
	PRE_COMMIT_REJECT = 1,
	// Commits atomically to the Catalog, then loses the response -> UNKNOWN (resolves to COMMITTED).
	POST_COMMIT_TIMEOUT_UNKNOWN = 2,
	// Drops the request before reaching the Catalog -> UNKNOWN (resolves to NOT_COMMITTED).
	PRE_COMMIT_TIMEOUT_UNKNOWN = 3
};

// Provider-agnostic Lakehouse manifest commit adapter modeling DuckLake / Iceberg / Delta atomic snapshot commits:
// - Immutable Worker files stay at their written paths (no object-store rename).
// - Optimistic concurrency control (OCC) checks expected_base_version before advancing the snapshot.
// - Atomic WriteReceipt publication and idempotency conflict detection (`IDEMPOTENCY_REQUEST_CONFLICT`).
// - Tri-state commit projection via Core Seam #13 (`CommitOutcome` + `WriteOutcomeContextState`).
class LakehouseManifestCommitAdapter : public ParallelWriteCommitAdapter {
public:
	explicit LakehouseManifestCommitAdapter(string table_identifier_p, string warehouse_root_p,
	                                        uint64_t initial_version_p = 0);

	string BeginWrite(FileSystem &fs, const string &write_request_id, const string &target) override;
	ParallelWriteCommitResult Commit(FileSystem &fs, const string &write_request_id, const string &target,
	                                 const ValidatedWriteSet &write_set) override;
	WriteOutcomeRecord LookupOutcome(FileSystem &fs, const string &write_request_id, const string &target) override;
	void AbortBestEffort(FileSystem &fs, const string &write_request_id, const string &staging_dir) override;

	// Sets expected base version for OCC check on the next Commit call (UINT64_MAX disables OCC check).
	void SetExpectedBaseVersion(uint64_t expected_base_version_p);

	// Injects a one-shot commit fault mode for tri-state commit and UNKNOWN resolution verification.
	void SetNextCommitFaultMode(LakehouseCommitFaultMode mode);

	// Configures the bounded timeout (in milliseconds) for acquiring the cross-process manifest commit lockfile.
	void SetCommitLockTimeoutMs(uint64_t timeout_ms);

	// Translates a ParallelWriteCommitResult into Core Seam #13 CommitOutcome (COMMITTED / NOT_COMMITTED / UNKNOWN).
	static CommitOutcome ToCoreSeam13Outcome(const ParallelWriteCommitResult &result);

	// Registers this adapter's LookupOutcome callback into WriteCoordinator for cross-connection resolution.
	void RegisterWithWriteCoordinator(DatabaseInstance &db, FileSystem &fs);

	uint64_t CurrentVersion() const;
	vector<LakehouseSnapshot> GetSnapshots() const;
	vector<WrittenFileEntry> GetCurrentCommittedFiles() const;

private:
	struct AdapterState {
		LakehouseManifestConfig config;
		mutable mutex lock;
		uint64_t current_version = 0;
		uint64_t expected_base_version = NumericLimits<uint64_t>::Maximum();
		uint64_t commit_lock_timeout_ms = 10000ULL;
		LakehouseCommitFaultMode next_fault_mode = LakehouseCommitFaultMode::NONE;
		vector<LakehouseSnapshot> snapshots;
		unordered_map<string, LakehouseSnapshot> receipts_by_request_id;
		unordered_map<string, string> committed_content_by_request_id;
	};

	shared_ptr<AdapterState> state;
};

// Path hygiene, manifest integrity, and validation helpers.
string ComputeTaskManifestContentId(const TaskWriteManifest &manifest);
string ComputeFileSha256Hex(FileSystem &fs, const string &file_path);
bool IsPathStrictlyInsideNamespace(const string &file_path, const string &namespace_prefix);
ValidatedWriteSet ValidateAndSealWriteSet(const string &write_request_id, const string &target,
                                          const string &staging_namespace, uint32_t expected_worker_count,
                                          const vector<TaskWriteManifest> &manifests);

// Recursively removes a directory tree if present (best-effort staging cleanup) and counts remaining regular files.
void RemoveDirectoryTreeBestEffort(FileSystem &fs, const string &dir_path);
idx_t CountRegularFilesRecursive(FileSystem &fs, const string &dir_path);

// Evaluates whether a COPY TO target path & options qualify for parallel multi-Worker directory Parquet output.
bool ShouldUseParallelParquetDirectoryWrite(const string &format_name, const string &file_path, bool per_thread_output,
                                            bool partition_output, FileSystem &fs);

// Returns true iff overwrite_mode and all COPY options are explicitly supported by DuckSkein parallel Parquet writer.
// Rejects COPY_APPEND and any unsupported Parquet/COPY option (ENCRYPTION_CONFIG, FILENAME_PATTERN, FIELD_IDS,
// KV_METADATA, FILE_EXTENSION, PARQUET_VERSION, COMPRESSION_LEVEL, SHREDDING, WRITE_BLOOM_FILTER, etc.).
bool IsSupportedParallelParquetCopyOptions(CopyOverwriteMode overwrite_mode,
                                           const case_insensitive_map_t<vector<Value>> &options);

// Overload accepting DuckDB CopyInfo::options (identifier_map_t<vector<Value>>) without making {} calls ambiguous.
template <typename MapT,
          typename std::enable_if<std::is_same<MapT, identifier_map_t<vector<Value>>>::value, int>::type = 0>
inline bool IsSupportedParallelParquetCopyOptions(CopyOverwriteMode overwrite_mode, const MapT &options) {
	case_insensitive_map_t<vector<Value>> converted;
	converted.reserve(options.size());
	for (const auto &entry : options) {
		converted.emplace(entry.first.GetIdentifierName(), entry.second);
	}
	return IsSupportedParallelParquetCopyOptions(overwrite_mode, converted);
}

} // namespace duckskein
} // namespace duckdb
