#include "duckskein/execution/coordinator_query.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_result_sink.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_cte.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/buffered_data/buffered_data.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/pipeline_broadcast_exchange.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/coordinator_stage.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/distributed_retry.hpp"
#include "duckskein/execution/worker_connection.hpp"
#include "duckskein/network/peer_multiplexer.hpp"
#include "duckskein/planning/plan_changes.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <chrono>
#include <numeric>
#include <set>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_HALO_BATCH_BYTES = 16ULL * 1024ULL * 1024ULL;

idx_t MaxHaloAccumulatedBytes(DatabaseInstance &db) {
	return MinValue<idx_t>(BufferManager::GetBufferManager(db).GetMaxMemory(), MAX_HALO_TOTAL_BYTES);
}

idx_t SumChunkBytes(const vector<string> &chunks) {
	idx_t total = 0;
	for (const auto &c : chunks) {
		total += c.size();
	}
	return total;
}

void AppendHaloChunk(DataChunk &chunk, const vector<LogicalType> &types, BufferManager &bm,
                     unique_ptr<ColumnDataCollection> &dest, ColumnDataAppendState &append_state) {
	if (chunk.size() == 0) {
		return;
	}
	if (!dest) {
		dest = make_uniq<ColumnDataCollection>(bm, types);
		dest->InitializeAppend(append_state);
	}
	dest->Append(append_state, chunk);
	chunk.Destroy();
}

void SendBatchedHaloDelivery(Link &link, uint32_t stage, vector<string> &leading_chunks,
                             vector<string> &trailing_chunks, Allocator &allocator) {
	WindowHaloDelivery batch;
	idx_t batch_bytes = 0;
	idx_t batch_chunks = 0;
	auto flush = [&](bool has_more) {
		link.Send(MessageType::WINDOW_HALO_DATA,
		          EncodeMessage(WindowHaloDataMessage {stage, std::move(batch), has_more}, allocator));
		batch = WindowHaloDelivery {};
		batch_bytes = 0;
		batch_chunks = 0;
	};
	for (auto &chunk : leading_chunks) {
		if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, chunk.size(), MAX_HALO_BATCH_BYTES)) {
			flush(/*has_more=*/true);
		}
		batch_bytes += chunk.size();
		batch_chunks++;
		batch.leading_chunks.push_back(std::move(chunk));
	}
	for (auto &chunk : trailing_chunks) {
		if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, chunk.size(), MAX_HALO_BATCH_BYTES)) {
			flush(/*has_more=*/true);
		}
		batch_bytes += chunk.size();
		batch_chunks++;
		batch.trailing_chunks.push_back(std::move(chunk));
	}
	flush(/*has_more=*/false);
}

void SendBatchedAllocatedHaloDelivery(Link &link, uint32_t stage, map<idx_t, vector<AllocatedData>> &leading_map,
                                      map<idx_t, vector<AllocatedData>> &trailing_map, Allocator &allocator) {
	WindowHaloDelivery batch;
	idx_t batch_bytes = 0;
	idx_t batch_chunks = 0;
	auto flush = [&](bool has_more) {
		link.Send(MessageType::WINDOW_HALO_DATA,
		          EncodeMessage(WindowHaloDataMessage {stage, std::move(batch), has_more}, allocator));
		batch = WindowHaloDelivery {};
		batch_bytes = 0;
		batch_chunks = 0;
	};
	for (auto &entry : leading_map) {
		for (auto &buf : entry.second) {
			if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, buf.GetSize(), MAX_HALO_BATCH_BYTES)) {
				flush(/*has_more=*/true);
			}
			batch_bytes += buf.GetSize();
			batch_chunks++;
			batch.leading_chunks.emplace_back(const_char_ptr_cast(buf.get()), buf.GetSize());
			buf.Reset();
		}
		entry.second.clear();
	}
	for (auto &entry : trailing_map) {
		for (auto &buf : entry.second) {
			if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, buf.GetSize(), MAX_HALO_BATCH_BYTES)) {
				flush(/*has_more=*/true);
			}
			batch_bytes += buf.GetSize();
			batch_chunks++;
			batch.trailing_chunks.emplace_back(const_char_ptr_cast(buf.get()), buf.GetSize());
			buf.Reset();
		}
		entry.second.clear();
	}
	flush(/*has_more=*/false);
}

bool IsRemotePath(const string &path) {
	return FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal();
}

unique_ptr<QuerySecretSession> MaybeCreateSpoolSession(DatabaseInstance &db, const TransportSettings &settings,
                                                       const string &spool_directory,
                                                       const vector<string> &serialized_secrets) {
	if (spool_directory.empty() || !IsRemotePath(spool_directory) || serialized_secrets.empty()) {
		return nullptr;
	}
	return make_uniq<QuerySecretSession>(db, settings, serialized_secrets);
}

// Runs a FileSystem operation against `target_path`. When `target_path` is remote and the caller's transaction has
// already ended (such as inside TransactionCommit / TransactionRollback callbacks after ClearTransaction()), opens an
// internal transaction with forwarded secrets installed so KeyValueSecretReader never calls ActiveTransaction() on an
// empty TransactionContext.
void RunWithRemoteSecrets(ClientContext &context, const TransportSettings &settings,
                          const vector<string> &serialized_secrets, const string &target_path,
                          const std::function<void(FileSystem &)> &fn) {
	if (!IsRemotePath(target_path) || context.transaction.HasActiveTransaction()) {
		fn(FileSystem::GetFileSystem(context));
		return;
	}
	QuerySecretSession session(*context.db, settings, serialized_secrets);
	fn(session.GetFileSystem());
}

string CreateSpoolDirectory(ClientContext &context, FileSystem &fs, const DistributedPlan &plan,
                            const string &query_id) {
	const bool spooled = std::any_of(plan.exchanges.begin(), plan.exchanges.end(),
	                                 [](const Exchange &exchange) { return exchange.spooled; });
	if (!spooled) {
		return string();
	}
	auto uri = plan.spool_uri;
	if (uri.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_SPOOL_URI",
		                    "spooled exchanges require duckskein_exchange_spool_uri to be set");
	}
	if (!FileSystem::IsRemoteFile(uri) && Path::FromString(uri).IsLocal()) {
		LocalFileSystem local_fs;
		uri = local_fs.MakePathAbsolute(uri, ClientData::Get(context).file_opener);
	}
	auto directory = Spool::QueryDirectory(fs, uri, query_id);
	fs.CreateDirectoriesRecursive(directory);
	return directory;
}

// Rows on their way take memory of the consumer. An exchange must leave most of a small memory limit to the operators.
idx_t GetExchangeCredit(ClientContext &context) {
	constexpr idx_t PART_OF_MEMORY = 16;
	return MinValue(QuerySettings::Read(context).exchange_credit_bytes,
	                BufferManager::GetBufferManager(context).GetMaxMemory() / PART_OF_MEMORY);
}

idx_t SaturatingAdd(idx_t a, idx_t b, bool *overflowed = nullptr) {
	if (b > std::numeric_limits<idx_t>::max() - a) {
		if (overflowed) {
			*overflowed = true;
		}
		return std::numeric_limits<idx_t>::max();
	}
	return a + b;
}

// Overflow-free check for `count * 100 >= total * percent` when `0 < percent <= 100`.
bool MeetsPercentThreshold(idx_t count, idx_t total, idx_t percent) {
	const idx_t q = total / 100;
	const idx_t r = total % 100;
	const idx_t required = q * percent + (r * percent + 99) / 100;
	return count >= required;
}

idx_t Sum(const vector<idx_t> &rows) {
	idx_t total = 0;
	for (const auto count : rows) {
		total = SaturatingAdd(total, count);
	}
	return total;
}

// Lists the files that a COPY with OVERWRITE replaces.
vector<string> ListAllFiles(FileSystem &fs, const string &directory) {
	vector<string> files;
	vector<string> directories {directory};
	while (!directories.empty()) {
		const auto parent = std::move(directories.back());
		directories.pop_back();
		fs.ListFiles(parent, [&](const string &name, bool is_directory) {
			(is_directory ? directories : files).push_back(fs.JoinPath(parent, name));
		});
	}
	return files;
}

pair<string, string> SplitUriPathAndQuery(const string &raw) {
	const auto scheme = raw.find("://");
	if (scheme != string::npos) {
		const auto query = raw.find('?', scheme + 3);
		if (query != string::npos) {
			return {raw.substr(0, query), raw.substr(query)};
		}
	}
	return {raw, string()};
}

string LowercaseUriScheme(const string &raw) {
	const auto scheme = raw.find("://");
	if (scheme == string::npos) {
		return raw;
	}
	string result = raw;
	for (idx_t i = 0; i < scheme; i++) {
		result[i] = StringUtil::CharacterToLower(result[i]);
	}
	return result;
}

bool HasUnsafeRemoteRelativeSegment(const string &rel) {
	if (rel.empty()) {
		return true;
	}
	idx_t start = 0;
	for (idx_t i = 0; i <= rel.size(); i++) {
		if (i == rel.size() || rel[i] == '/') {
			const idx_t len = i - start;
			if (len == 0 || (len == 1 && rel[start] == '.') ||
			    (len == 2 && rel[start] == '.' && rel[start + 1] == '.')) {
				return true;
			}
			start = i + 1;
		}
	}
	return false;
}

bool HasParentTraversalSegment(const string &raw) {
	idx_t start = 0;
	for (idx_t i = 0; i <= raw.size(); i++) {
		if (i == raw.size() || raw[i] == '/' || raw[i] == '\\') {
			if (i - start == 2 && raw[start] == '.' && raw[start + 1] == '.') {
				return true;
			}
			start = i + 1;
		}
	}
	return false;
}

bool IsWindowsDriveOrUncPath(const string &raw) {
	if (raw.size() >= 3 && StringUtil::CharacterIsAlpha(raw[0]) && raw[1] == ':' && (raw[2] == '\\' || raw[2] == '/')) {
		return true;
	}
	return raw.size() >= 2 && raw[0] == '\\' && raw[1] == '\\';
}

// Removes empty subdirectories strictly inside `root_dir` deepest-first (using both ancestors of deleted files and a
// live directory walk so empty partition directories created by later statements in the same transaction are included),
// followed by `root_dir` itself.
void RemoveEmptyDirectoriesBottomUp(FileSystem &fs, const string &root_dir, const vector<string> &deleted_files) {
	if (root_dir.empty()) {
		return;
	}
	const auto split_root = SplitUriPathAndQuery(root_dir);
	std::set<string> subdirs;
	for (const auto &file : deleted_files) {
		if (!IsPathWithinDirectory(file, root_dir)) {
			continue;
		}
		const auto split_file = SplitUriPathAndQuery(file);
		auto dir = StringUtil::GetFilePath(split_file.first);
		while (!dir.empty()) {
			const auto candidate = split_root.second.empty() ? dir : dir + split_root.second;
			if (!IsPathWithinDirectory(candidate, root_dir)) {
				break;
			}
			subdirs.insert(candidate);
			auto parent = StringUtil::GetFilePath(dir);
			if (parent == dir) {
				break;
			}
			dir = std::move(parent);
		}
	}
	vector<string> pending_walk {root_dir};
	while (!pending_walk.empty()) {
		const auto current = std::move(pending_walk.back());
		pending_walk.pop_back();
		const auto split_current = SplitUriPathAndQuery(current);
		try {
			fs.ListFiles(current, [&](const string &name, bool is_directory) {
				if (!is_directory) {
					return;
				}
				const auto joined = fs.JoinPath(split_current.first, name);
				const auto child = split_current.second.empty() ? joined : joined + split_current.second;
				if (IsPathWithinDirectory(child, root_dir) && subdirs.insert(child).second) {
					pending_walk.push_back(child);
				}
			});
		} catch (const std::exception &) {
		}
	}
	vector<string> sorted(subdirs.begin(), subdirs.end());
	std::sort(sorted.begin(), sorted.end(), [](const string &left, const string &right) {
		if (left.size() != right.size()) {
			return left.size() > right.size();
		}
		return left > right;
	});
	for (const auto &subdir : sorted) {
		try {
			fs.RemoveDirectoryExtended(subdir, {RemoveDirectoryMode::SINGLE});
		} catch (const std::exception &) {
		}
	}
	try {
		fs.RemoveDirectoryExtended(root_dir, {RemoveDirectoryMode::SINGLE});
	} catch (const std::exception &) {
	}
}

// Removes files that an aborted COPY created (including those left by a killed Worker), and when `new_directory` is
// non-empty removes empty partition directories up to and including `new_directory`.
void DeleteOrphanedCopyFiles(FileSystem &fs, const string &copy_directory, const string &file_tag,
                             const string &new_directory, const vector<string> &reported_files) {
	if (copy_directory.empty()) {
		return;
	}
	std::set<string> files;
	for (const auto &path : reported_files) {
		if (IsPathWithinDirectory(path, copy_directory) &&
		    (file_tag.empty() ||
		     StringUtil::Contains(StringUtil::GetFileName(SplitUriPathAndQuery(path).first), file_tag))) {
			files.insert(path);
		}
	}
	if (!file_tag.empty()) {
		try {
			if (fs.DirectoryExists(copy_directory)) {
				for (const auto &path : ListAllFiles(fs, copy_directory)) {
					if (StringUtil::Contains(StringUtil::GetFileName(path), file_tag)) {
						files.insert(path);
					}
				}
			}
		} catch (const std::exception &) {
		}
	}
	DeleteCopiedFiles(fs, vector<string>(files.begin(), files.end()), new_directory);
}

bool MatchesCopyTarget(const string &path, const string &directory, const string &file_tag) {
	if (!IsPathWithinDirectory(path, directory)) {
		return false;
	}
	return file_tag.empty() ||
	       StringUtil::Contains(StringUtil::GetFileName(SplitUriPathAndQuery(path).first), file_tag);
}

bool IsFilesystemRoot(const string &dir) {
	return dir.empty() || dir == "/" ||
	       (dir.size() >= 2 && dir.size() <= 3 && StringUtil::CharacterIsAlpha(dir[0]) && dir[1] == ':' &&
	        (dir.size() == 2 || dir[2] == '/' || dir[2] == '\\'));
}

string TrimTrailingSeparators(string dir) {
	while (dir.size() > 1 && (dir.back() == '/' || dir.back() == '\\') &&
	       !(dir.size() == 3 && StringUtil::CharacterIsAlpha(dir[0]) && dir[1] == ':')) {
		dir.pop_back();
	}
	return dir;
}

bool IsEmptyLocalDirectory(FileSystem &fs, const string &dir) {
	if (!fs.DirectoryExists(dir)) {
		return false;
	}
	bool empty = true;
	fs.ListFiles(dir, [&](const string &, bool) { empty = false; });
	return empty;
}

void RemoveEmptyAncestors(FileSystem &fs, const string &start_dir, const string &root_dir) {
	if (start_dir.empty() || root_dir.empty()) {
		return;
	}
	const auto normalized_root = TrimTrailingSeparators(root_dir);
	auto dir = TrimTrailingSeparators(start_dir);
	while (!dir.empty() && !IsFilesystemRoot(dir)) {
		const bool at_root = dir == normalized_root;
		if (!at_root && !IsPathWithinDirectory(dir, normalized_root)) {
			break;
		}
		try {
			fs.RemoveDirectoryExtended(dir, {RemoveDirectoryMode::SINGLE});
		} catch (const std::exception &) {
			break;
		}
		if (at_root) {
			break;
		}
		auto parent = TrimTrailingSeparators(StringUtil::GetFilePath(dir));
		if (parent == dir) {
			break;
		}
		dir = std::move(parent);
	}
}

struct DeferredProbeSkipOpen {};

// Materializes any deferred COPY stages (e.g. CTAS writers that create the catalog table and populate target location,
// field-ID bind data, and per-table secrets inside GetGlobalSinkState) into a fresh immutable DistributedPlan before
// secret collection and START_QUERY dispatch.
shared_ptr<const DistributedPlan> MaterializeDeferredCopies(ClientContext &context,
                                                            const shared_ptr<const DistributedPlan> &plan) {
	auto materialized = make_shared_ptr<DistributedPlan>(*plan);
	LocalFileSystem local_fs;
	auto &fs = FileSystem::GetFileSystem(context);
	vector<string> created_empty_local_dirs;

	try {
		for (const auto &deferred : plan->deferred_copies) {
			auto &orig_copy = deferred->source_copy.get();
			const auto planned_overwrite = orig_copy.overwrite_mode;
			string planned_local_dir;
			if (!orig_copy.file_path.empty() && !IsRemotePath(orig_copy.file_path)) {
				planned_local_dir =
				    local_fs.MakePathAbsolute(orig_copy.file_path, ClientData::Get(context).file_opener);
			}
			const bool existed_before_probe = !planned_local_dir.empty() && fs.DirectoryExists(planned_local_dir);
			{
				// Guard the materialization probe so PhysicalCopyToFile::GetGlobalSinkState can never eagerly open an
				// unfinalized file (even when write_empty_file == true on rotating copies) or delete pre-existing files
				// under COPY_OVERWRITE before BeginCopyLocked snapshots replaced_files. Masking COPY_OVERWRITE to
				// COPY_APPEND (rather than COPY_OVERWRITE_OR_IGNORE) lets the destructor distinguish an untouched mask
				// from an explicit COPY_OVERWRITE_OR_IGNORE set by EnsureTableCreated/ApplyCopyOptions.
				struct ScopedProbeGuard {
					static unique_ptr<GlobalFunctionData> SkipOpen(ClientContext &, FunctionData &, const string &) {
						throw DeferredProbeSkipOpen();
					}
					PhysicalCopyToFile &copy;
					copy_to_initialize_global_t saved_init;
					CopyOverwriteMode saved_overwrite;
					bool masked_overwrite = false;
					explicit ScopedProbeGuard(PhysicalCopyToFile &copy_p)
					    : copy(copy_p), saved_init(copy_p.function.copy_to_initialize_global),
					      saved_overwrite(copy_p.overwrite_mode) {
						copy.function.copy_to_initialize_global = SkipOpen;
						if (copy.overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE) {
							copy.overwrite_mode = CopyOverwriteMode::COPY_APPEND;
							masked_overwrite = true;
						}
					}
					~ScopedProbeGuard() {
						if (copy.function.copy_to_initialize_global == SkipOpen) {
							copy.function.copy_to_initialize_global = saved_init;
						}
						if (masked_overwrite && copy.overwrite_mode == CopyOverwriteMode::COPY_APPEND) {
							copy.overwrite_mode = saved_overwrite;
						}
					}
				};
				ScopedProbeGuard probe_guard(orig_copy);
				try {
					auto sink_state = orig_copy.GetGlobalSinkState(context);
					sink_state.reset();
				} catch (const DeferredProbeSkipOpen &) {
				}
			}

			string materialized_local_dir;
			bool materialized_empty_dir = false;
			if (!orig_copy.file_path.empty() && !IsRemotePath(orig_copy.file_path)) {
				materialized_local_dir =
				    local_fs.MakePathAbsolute(orig_copy.file_path, ClientData::Get(context).file_opener);
				// Only claim directory-removal ownership when DuckSkein proved non-existence of this exact path prior
				// to GetGlobalSinkState (matching CopyOutputLifecycle::PRESERVE).
				if (!planned_local_dir.empty() && planned_local_dir == materialized_local_dir &&
				    !existed_before_probe && IsEmptyLocalDirectory(fs, materialized_local_dir)) {
					materialized_empty_dir = true;
					created_empty_local_dirs.push_back(materialized_local_dir);
				}
			}

			if (orig_copy.file_path.empty() || !orig_copy.bind_data) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY did not materialize a target directory and bind data");
			}
			if (planned_overwrite != CopyOverwriteMode::COPY_OVERWRITE &&
			    orig_copy.overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY cannot switch to COPY_OVERWRITE during materialization");
			}
			if (!IsSupportedCopyOperator(orig_copy)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY materialized an unsupported copy operator configuration");
			}
			if (orig_copy.return_type != deferred->planned_return_type) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY return type changed after table creation");
			}
			const bool is_remote_target = IsRemotePath(orig_copy.file_path);
			if (!is_remote_target && !deferred->reads_local_files) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY target '" + orig_copy.file_path +
				                        "' is a local directory while the query reads no local files");
			}
			if (!CanSplitCopy(orig_copy)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY materialized options that cannot be split across Workers");
			}
			const auto expr_obstacle = FindExpressionObstacle(context, orig_copy);
			if (!expr_obstacle.empty()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY materialized an expression that Workers cannot evaluate: " +
				                        expr_obstacle);
			}
			if (orig_copy.partition_path_expression && orig_copy.partition_path_expression->IsVolatile()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY materialized a volatile partition_path_expression");
			}
			if (!Expression::Equals(orig_copy.partition_path_expression, deferred->planned_partition_path_expression)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY partition_path_expression changed after table creation");
			}
			if (deferred->stage_id >= materialized->stages.size() ||
			    deferred->stage_id >= materialized->exchanges.size() ||
			    deferred->copy_index >= materialized->copy_targets.size()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY stage metadata is out of range");
			}
			if (orig_copy.types != materialized->exchanges[deferred->stage_id].types) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY return schema changed after table creation");
			}
			const idx_t child_col_count = deferred->child_root.get().types.size();
			if (orig_copy.expected_types != deferred->child_root.get().types ||
			    orig_copy.names.size() != orig_copy.expected_types.size()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY input schema changed after table creation");
			}
			if (CopyFunctionReturnsColumnTypes(orig_copy.return_type) &&
			    orig_copy.query_names.size() != orig_copy.query_types.size()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY materialized mismatched query column names and types");
			}
			if (orig_copy.partition_output) {
				for (const auto col : orig_copy.partition_columns) {
					if (col >= child_col_count) {
						ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
						                    "deferred COPY partition column index exceeds child schema");
					}
				}
			}
			if ((!orig_copy.order_columns.empty() || orig_copy.partition_path_expression) &&
			    (!deferred->planned_partition_output || !orig_copy.partition_output ||
			     orig_copy.partition_columns != deferred->planned_partition_columns)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "DEFERRED_COPY_UNSPLITTABLE",
				                    "deferred COPY requires partition alignment matching the planned partition spec");
			}

			const string resolved_path = is_remote_target ? orig_copy.file_path : materialized_local_dir;
			const string file_tag = UUID::ToString(UUID::GenerateRandomUUID());
			auto tagged_pattern = TagCopyFilenamePattern(orig_copy.filename_pattern, file_tag);

			const bool returns_file_stats =
			    GetCopyFunctionBaseReturnType(orig_copy.return_type) == CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
			materialized->copy_targets[deferred->copy_index] = {
			    resolved_path,           orig_copy.overwrite_mode, file_tag, returns_file_stats,
			    /*create_parents=*/true, materialized_empty_dir};
			if (is_remote_target) {
				materialized->secret_targets.push_back({resolved_path, string()});
				const auto dir_probe = DirectorySecretProbeUri(resolved_path);
				if (dir_probe != resolved_path) {
					materialized->secret_targets.push_back({dir_probe, string()});
				}
			}

			PhysicalPlan temp_plan(Allocator::Get(context));
			auto &plain = MakePlainCopyToFile(temp_plan, orig_copy, deferred->child_root.get());
			plain.file_path = resolved_path;
			plain.filename_pattern = std::move(tagged_pattern);
			plain.overwrite_mode = CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE;

			struct ScopedBindDataBorrow {
				unique_ptr<FunctionData> &from;
				unique_ptr<FunctionData> &to;
				ScopedBindDataBorrow(unique_ptr<FunctionData> &from_p, unique_ptr<FunctionData> &to_p)
				    : from(from_p), to(to_p) {
					to = std::move(from);
				}
				~ScopedBindDataBorrow() {
					from = std::move(to);
				}
			};
			ScopedBindDataBorrow borrow(orig_copy.bind_data, plain.bind_data);

			auto &stage = materialized->stages[deferred->stage_id];
			stage.plans.clear();
			stage.plans.reserve(stage.participants.size());
			for (const auto participant : stage.participants) {
				PlanChanges files_of_participant;
				for (const auto &binding : deferred->scan_bindings) {
					const auto &part_list = binding.lists[binding.lists.size() == 1 ? 0 : participant];
					if (binding.frozen) {
						files_of_participant.Set(binding.scan.get().function, binding.frozen->function);
						files_of_participant.Set(binding.scan.get().bind_data,
						                         MakeSnapshotBindData(*binding.frozen, part_list));
						continue;
					}
					auto &data = binding.scan.get().bind_data->Cast<MultiFileBindData>();
					files_of_participant.Set(data.file_list, part_list);
					files_of_participant.Set(data.initial_reader, shared_ptr<BaseFileReader>());
					files_of_participant.Set(data.union_readers, vector<shared_ptr<BaseUnionData>>());
				}
				stage.plans.push_back(EncodePlan(context, plain));
			}
		}
	} catch (...) {
		for (auto it = created_empty_local_dirs.rbegin(); it != created_empty_local_dirs.rend(); ++it) {
			try {
				fs.RemoveDirectoryExtended(*it, {RemoveDirectoryMode::SINGLE});
			} catch (const std::exception &) {
			}
		}
		throw;
	}

	materialized->deferred_copies.clear();
	return materialized;
}

void RecordQueryOutcome(MetricsRegistry &metrics, bool cancelled, optional_ptr<ErrorData> error) {
	if (error && error->HasError()) {
		if (error->Type() == ExceptionType::INTERRUPT) {
			metrics.RecordCoordinatorQueryCancelled();
		} else {
			metrics.RecordCoordinatorQueryFailed();
		}
	} else if (cancelled) {
		metrics.RecordCoordinatorQueryCancelled();
	} else {
		metrics.RecordCoordinatorQuerySucceeded();
	}
}

bool ProducesAtMostOneRow(const PhysicalOperator &root) {
	const PhysicalOperator *op = &root;
	while ((op->type == PhysicalOperatorType::PROJECTION || op->type == PhysicalOperatorType::FILTER) &&
	       op->children.size() == 1) {
		op = &op->children[0].get();
	}
	return op->type == PhysicalOperatorType::UNGROUPED_AGGREGATE;
}

optional_idx ExtractTopLevelConstantLimit(const PhysicalOperator &root) {
	const PhysicalOperator *op = &root;
	while (true) {
		if (dynamic_cast<const CoordinatorStage *>(op) && !op->children.empty()) {
			op = &op->children[0].get();
		} else if (op->type == PhysicalOperatorType::CTE && op->children.size() >= 2) {
			const auto &cte = op->Cast<PhysicalCTE>();
			if (ProducesAtMostOneRow(op->children[0].get())) {
				const PhysicalOperator *rhs = &op->children[1].get();
				while ((rhs->type == PhysicalOperatorType::PROJECTION || rhs->type == PhysicalOperatorType::FILTER) &&
				       rhs->children.size() == 1) {
					rhs = &rhs->children[0].get();
				}
				if (rhs->type == PhysicalOperatorType::CTE_SCAN) {
					const auto *scan = dynamic_cast<const PhysicalColumnDataScan *>(rhs);
					if (scan && scan->cte_index == cte.table_index) {
						return 1;
					}
				}
			}
			op = &op->children[1].get();
		} else if (op->type == PhysicalOperatorType::PROJECTION && op->children.size() == 1) {
			op = &op->children[0].get();
		} else {
			break;
		}
	}
	if (op->type == PhysicalOperatorType::STREAMING_LIMIT) {
		const auto &lim = op->Cast<PhysicalStreamingLimit>();
		if (lim.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			return lim.limit_val.GetConstantValue();
		}
	} else if (op->type == PhysicalOperatorType::LIMIT) {
		const auto &lim = op->Cast<PhysicalLimit>();
		if (lim.limit_val.Type() == LimitNodeType::CONSTANT_VALUE) {
			return lim.limit_val.GetConstantValue();
		}
	} else if (op->type == PhysicalOperatorType::TOP_N) {
		return op->Cast<PhysicalTopN>().limit;
	}
	return optional_idx();
}

// PhysicalHashJoin always registers a child source pipeline for spilled partitions or build-side outer scans.
// For non-spilled joins that do not propagate build rows (INNER, LEFT, SEMI, ANTI, MARK), that pipeline emits 0 rows.
// Callers must invoke this strictly from the probe pipeline's own final Combine() so Finalize() happened-before and
// the dependent spill pipeline cannot have been scheduled yet.
bool IsEmptyHashJoinSpillPipeline(ClientContext &context, PhysicalOperator &source) {
	auto &hj = source.Cast<PhysicalHashJoin>();
	if (PropagatesBuildSide(hj.join_type)) {
		return false;
	}
	{
		std::lock_guard<std::mutex> guard(hj.lock);
		if (!hj.sink_state) {
			return false;
		}
	}
	auto probe_state = source.GetGlobalSourceState(context);
	return source.GetProgress(context, *probe_state).total == 1.0;
}

bool PipelineHasIntermediateOperator(const Pipeline &pipeline, const PhysicalOperator &target) {
	for (const auto &op : pipeline.GetIntermediateOperators()) {
		if (&op.get() == &target) {
			return true;
		}
	}
	return false;
}

bool IsParallelPipeline(Pipeline &pipeline) {
	auto sink = pipeline.GetSink();
	auto source = pipeline.GetSource();
	if (!sink || !sink->ParallelSink() || !source || !source->ParallelSource()) {
		return false;
	}
	for (const auto &op : pipeline.GetIntermediateOperators()) {
		if (!op.get().ParallelOperator()) {
			return false;
		}
	}
	return true;
}

void CollectLeafExternalProducers(const Pipeline &pipeline, vector<weak_ptr<Pipeline>> &out) {
	unordered_set<const Pipeline *> seen;
	for (const auto &weak_producer : pipeline.GetExternalInputProducers()) {
		auto producer = weak_producer.lock();
		if (producer && seen.insert(producer.get()).second) {
			out.push_back(std::move(producer));
		}
	}
}

void WakeWaiters(vector<InterruptState> &waiters) {
	for (auto &waiter : waiters) {
		waiter.Callback();
	}
}

} // namespace

RootPipelineCompletionTracker::RootPipelineCompletionTracker() = default;
RootPipelineCompletionTracker::~RootPipelineCompletionTracker() = default;

optional_idx RootPipelineCompletionTracker::ExtractTopLevelConstantLimit(const PhysicalOperator &root) {
	return duckdb::duckskein::ExtractTopLevelConstantLimit(root);
}

void RootPipelineCompletionTracker::ResetForPipelines(const vector<shared_ptr<Pipeline>> &sink_pipelines,
                                                      const PhysicalOperator &plan) {
	std::lock_guard<std::mutex> guard(track_lock);
	constant_limit = duckdb::duckskein::ExtractTopLevelConstantLimit(plan);
	tracked_pipelines.clear();
	counted_blocked_chunks.clear();
	resolving_producers.clear();
	buffered_cte = BufferedCteTrack {};
	pool_pipeline_count = 0;
	pool_scheduled_pipelines = 0;
	pool_scheduled_tasks = 0;
	pool_combined_tasks = 0;
	emitted_rows = 0;
	for (const auto &pipeline : sink_pipelines) {
		tracked_pipelines[pipeline.get()] = PipelineTrack {};
	}
}

void RootPipelineCompletionTracker::OnGetLocalSinkState(Pipeline &pipeline) const {
	if (pipeline.IsExternalInput()) {
		ResolveExternalInputInLocalSinkState(pipeline);
	} else {
		RecordBufferedCteSource(pipeline);
		if (!IsParallelPipeline(pipeline)) {
			// Pipeline::Schedule always launches 1 sequential task for non-parallel pipelines; parallel non-external
			// pipelines are recorded directly by GlobalSinkState::MaxThreads() during Pipeline::ScheduleParallel()
			// without re-calling Pipeline::GetMaxThreads().
			std::lock_guard<std::mutex> guard(track_lock);
			auto entry = tracked_pipelines.find(&pipeline);
			if (entry != tracked_pipelines.end() && !entry->second.initialized) {
				entry->second.initialized = true;
				entry->second.exact_tasks = true;
				entry->second.expected_tasks = 1;
			}
		}
	}
}

bool RootPipelineCompletionTracker::OnSinkChunk(idx_t chunk_size, const LocalSinkState &local_state, bool blocked,
                                                bool allow_immediate_limit) const {
	std::lock_guard<std::mutex> guard(track_lock);
	bool &counted = counted_blocked_chunks[&local_state];
	if (blocked) {
		if (!counted) {
			emitted_rows += chunk_size;
			counted = true;
		}
	} else if (counted) {
		counted = false;
	} else {
		emitted_rows += chunk_size;
	}
	return allow_immediate_limit && constant_limit.IsValid() && emitted_rows >= constant_limit.GetIndex();
}

bool RootPipelineCompletionTracker::OnCombine(ClientContext &context, Pipeline &pipeline) const {
	bool all_combined = false;
	vector<pair<Pipeline *, PhysicalOperator *>> owned_spill_candidates;
	{
		std::lock_guard<std::mutex> guard(track_lock);
		auto entry = tracked_pipelines.find(&pipeline);
		if (entry != tracked_pipelines.end()) {
			auto &track = entry->second;
			const bool was_complete = IsTrackComplete(track);
			track.combined_tasks++;
			if (track.in_parallel_pool) {
				pool_combined_tasks++;
			}
			const bool current_just_completed = !was_complete && IsTrackComplete(track);
			if (current_just_completed && !track.external_input) {
				// Probe only HASH_JOIN spill pipelines whose probe pipeline is `pipeline` itself. While `pipeline` is
				// still inside its final Combine(), Finalize() already happened-before and its dependent spill
				// pipeline cannot have been scheduled yet, keeping GetProgress() race-free.
				for (const auto &item : tracked_pipelines) {
					if (item.second.initialized || item.second.empty_spill) {
						continue;
					}
					auto src = item.first->GetSource();
					if (src && src->type == PhysicalOperatorType::HASH_JOIN &&
					    PipelineHasIntermediateOperator(pipeline, *src)) {
						owned_spill_candidates.emplace_back(item.first, src.get());
					}
				}
			}
			if (owned_spill_candidates.empty()) {
				all_combined = AllTrackedPipelinesComplete();
			}
		}
	}
	if (!owned_spill_candidates.empty()) {
		vector<Pipeline *> confirmed_empty;
		for (const auto &candidate : owned_spill_candidates) {
			if (IsEmptyHashJoinSpillPipeline(context, *candidate.second)) {
				confirmed_empty.push_back(candidate.first);
			}
		}
		std::lock_guard<std::mutex> guard(track_lock);
		for (auto *empty_pipeline : confirmed_empty) {
			auto it = tracked_pipelines.find(empty_pipeline);
			if (it != tracked_pipelines.end()) {
				it->second.empty_spill = true;
			}
		}
		all_combined = AllTrackedPipelinesComplete();
	}
	return all_combined;
}

void RootPipelineCompletionTracker::RecordBufferedCteSource(Pipeline &pipeline) const {
	{
		std::lock_guard<std::mutex> guard(track_lock);
		if (buffered_cte.checked) {
			return;
		}
		buffered_cte.checked = true;
		if (tracked_pipelines.size() != 1) {
			return;
		}
	}
	auto src = pipeline.GetSource();
	auto *cte_source = dynamic_cast<PhysicalCTEConsumerSource *>(src.get());
	if (!cte_source || !cte_source->exchange) {
		return;
	}
	for (const auto &op : pipeline.GetIntermediateOperators()) {
		if (op.get().type != PhysicalOperatorType::PROJECTION) {
			return;
		}
	}
	auto producers = cte_source->exchange->GetProducerPipelines();
	optional_ptr<PhysicalOperator> spill_join;
	shared_ptr<Pipeline> spill_pipeline;
	if (producers.size() == 2) {
		for (idx_t i = 0; i < 2; i++) {
			auto candidate_src = producers[i].get().GetSource();
			if (candidate_src && candidate_src->type == PhysicalOperatorType::HASH_JOIN &&
			    PipelineHasIntermediateOperator(producers[1 - i].get(), *candidate_src)) {
				spill_join = candidate_src;
				spill_pipeline = producers[i].get().shared_from_this();
				break;
			}
		}
		if (!spill_join) {
			return;
		}
	} else if (producers.size() != 1) {
		return;
	}
	std::lock_guard<std::mutex> guard(track_lock);
	buffered_cte.active = true;
	buffered_cte.exchange = cte_source->exchange;
	buffered_cte.consumer_idx = cte_source->consumer_idx;
	buffered_cte.spill_join = spill_join;
	buffered_cte.spill_pipeline = std::move(spill_pipeline);
}

bool RootPipelineCompletionTracker::IsBufferedCteCompleteOnClose(ClientContext &context, idx_t completed, idx_t total,
                                                                 bool allow_buffered_cte) const {
	shared_ptr<PipelineBroadcastExchange> exchange;
	idx_t consumer_idx = 0;
	optional_ptr<PhysicalOperator> spill_join;
	shared_ptr<Pipeline> spill_pipeline;
	bool spill_scheduled = false;
	idx_t sunk_rows = 0;
	{
		std::lock_guard<std::mutex> guard(track_lock);
		if (!buffered_cte.active || !allow_buffered_cte || emitted_rows == 0) {
			return false;
		}
		exchange = buffered_cte.exchange;
		consumer_idx = buffered_cte.consumer_idx;
		spill_join = buffered_cte.spill_join;
		spill_pipeline = buffered_cte.spill_pipeline;
		spill_scheduled = buffered_cte.spill_scheduled;
		sunk_rows = emitted_rows;
	}
	if (spill_pipeline) {
		// P_spill has a required intra-dependency on P_probe, so P_spill->ResetSource(false) only runs after every
		// P_probe task has finished Combine() and P_probe's PipelineEvent has completed. Because
		// Executor::CancelTasks() has already drained all tasks to zero, HasSourceState() is final.
		const bool has_source_state = spill_pipeline->HasSourceState();
		std::lock_guard<std::mutex> guard(track_lock);
		if (has_source_state) {
			buffered_cte.spill_scheduled = true;
		}
		spill_scheduled = buffered_cte.spill_scheduled;
		buffered_cte.spill_pipeline.reset();
	}
	ProgressData invalid_progress;
	invalid_progress.SetInvalid();
	const auto sink_prog = exchange->SinkProgress(invalid_progress, 0);
	const auto scan_prog = exchange->ScanProgress(consumer_idx, 0);
	if (!sink_prog.IsValid() || !scan_prog.IsValid()) {
		return false;
	}
	if (sink_prog.total > sink_prog.done) {
		// Exchange producer_state is still ACTIVE: PhysicalCTE::Finalize() has not run, so P_spill cannot have
		// completed yet. Require P_spill to have been scheduled (proving P_probe completed) plus completed + 2 ==
		// total (every other MetaPipeline completed) and an empty non-spilled spill pipeline.
		if (!spill_join || !spill_scheduled || total < 2 || completed + 2 != total) {
			return false;
		}
		if (scan_prog.done != sink_prog.done || sunk_rows != static_cast<idx_t>(sink_prog.done)) {
			return false;
		}
		return IsEmptyHashJoinSpillPipeline(context, *spill_join);
	}
	// Exchange producer_state is FINISHED: every CTE producer finished and pushed all rows.
	if (scan_prog.done != scan_prog.total || sunk_rows != static_cast<idx_t>(scan_prog.total)) {
		return false;
	}
	return completed + 1 == total || (spill_join && spill_scheduled && total >= 2 && completed + 2 == total &&
	                                  IsEmptyHashJoinSpillPipeline(context, *spill_join));
}

void RootPipelineCompletionTracker::OnParallelPipelineScheduled(idx_t task_count) const {
	vector<Pipeline *> unscheduled;
	{
		std::lock_guard<std::mutex> guard(track_lock);
		for (const auto &item : tracked_pipelines) {
			if (!item.second.initialized && !item.second.empty_spill) {
				unscheduled.push_back(item.first);
			}
		}
	}
	vector<Pipeline *> ready_candidates;
	for (auto *pipeline : unscheduled) {
		if (!pipeline->IsExternalInput() && IsParallelPipeline(*pipeline) && pipeline->HasSourceState()) {
			ready_candidates.push_back(pipeline);
		}
	}
	std::lock_guard<std::mutex> guard(track_lock);
	vector<Pipeline *> fresh_candidates;
	for (auto *pipeline : ready_candidates) {
		auto it = tracked_pipelines.find(pipeline);
		if (it != tracked_pipelines.end() && !it->second.initialized && !it->second.empty_spill) {
			fresh_candidates.push_back(pipeline);
		}
	}
	if (pool_scheduled_pipelines == pool_pipeline_count && fresh_candidates.size() == 1) {
		auto &track = tracked_pipelines[fresh_candidates[0]];
		track.initialized = true;
		track.exact_tasks = true;
		track.expected_tasks = task_count;
		return;
	}
	for (auto *pipeline : fresh_candidates) {
		auto &track = tracked_pipelines[pipeline];
		track.initialized = true;
		track.in_parallel_pool = true;
		pool_pipeline_count++;
	}
	pool_scheduled_pipelines++;
	pool_scheduled_tasks += task_count;
}

void RootPipelineCompletionTracker::ResolveExternalInputInLocalSinkState(Pipeline &pipeline) const {
	vector<weak_ptr<Pipeline>> external_producers;
	{
		std::lock_guard<std::mutex> guard(track_lock);
		auto entry = tracked_pipelines.find(&pipeline);
		if (entry == tracked_pipelines.end()) {
			return;
		}
		if (entry->second.initialized) {
			external_producers = entry->second.external_producers;
		}
	}
	if (external_producers.empty()) {
		CollectLeafExternalProducers(pipeline, external_producers);
		std::lock_guard<std::mutex> guard(track_lock);
		auto &track = tracked_pipelines.at(&pipeline);
		if (!track.initialized) {
			track.external_input = true;
			track.external_producers = external_producers;
			track.initialized = true;
		} else {
			external_producers = track.external_producers;
		}
	}
	for (const auto &weak_producer : external_producers) {
		auto producer = weak_producer.lock();
		if (!producer || !producer->HasSourceState()) {
			continue;
		}
		std::unique_lock<std::mutex> guard(track_lock);
		auto &track = tracked_pipelines.at(&pipeline);
		if (track.external_producer_tasks.count(producer.get())) {
			continue;
		}
		if (!IsParallelPipeline(*producer)) {
			track.external_producer_tasks.emplace(producer.get(), 1);
			continue;
		}
		// Serialize resolution per leaf external producer so at most one task queries GetMaxThreads(), and sibling
		// tasks wait before scanning so no task can finalize or call SetZero() concurrently with GetMaxThreads().
		if (!resolving_producers.insert(producer.get()).second) {
			resolve_cv.wait(guard, [&]() { return !resolving_producers.count(producer.get()); });
			continue;
		}
		struct ResolveGuard {
			std::unique_lock<std::mutex> &guard;
			unordered_set<const Pipeline *> &resolving;
			std::condition_variable &cv;
			const Pipeline *producer;
			~ResolveGuard() {
				if (!guard.owns_lock()) {
					guard.lock();
				}
				resolving.erase(producer);
				guard.unlock();
				cv.notify_all();
			}
		} resolve_guard {guard, resolving_producers, resolve_cv, producer.get()};
		guard.unlock();
		const idx_t tasks = MaxValue<idx_t>(producer->GetMaxThreads(), 1);
		guard.lock();
		tracked_pipelines.at(&pipeline).external_producer_tasks.emplace(producer.get(), tasks);
	}
}

bool RootPipelineCompletionTracker::AllInitializedPipelinesComplete() const {
	bool any_initialized = false;
	for (const auto &item : tracked_pipelines) {
		if (item.second.initialized) {
			any_initialized = true;
			if (!IsTrackComplete(item.second)) {
				return false;
			}
		}
	}
	return any_initialized;
}

bool RootPipelineCompletionTracker::AllTrackedPipelinesComplete() const {
	if (constant_limit.IsValid() && emitted_rows >= constant_limit.GetIndex() && AllInitializedPipelinesComplete()) {
		return true;
	}
	if (tracked_pipelines.empty()) {
		return false;
	}
	return std::all_of(tracked_pipelines.begin(), tracked_pipelines.end(),
	                   [this](const auto &item) { return IsTrackComplete(item.second); });
}

bool RootPipelineCompletionTracker::IsTrackComplete(const PipelineTrack &track) const {
	if (track.empty_spill) {
		return true;
	}
	if (!track.initialized) {
		return false;
	}
	if (track.in_parallel_pool) {
		return pool_scheduled_pipelines == pool_pipeline_count && pool_combined_tasks >= pool_scheduled_tasks;
	}
	if (!track.external_input) {
		return track.exact_tasks && track.combined_tasks >= track.expected_tasks;
	}
	if (track.external_producers.empty() || track.external_producer_tasks.size() < track.external_producers.size()) {
		return false;
	}
	idx_t expected = 0;
	for (const auto &entry : track.external_producer_tasks) {
		expected += entry.second;
	}
	return track.combined_tasks >= expected;
}

namespace {

// Wraps PhysicalResultSink to detect when all root result work has completed (every root task Combine(), external-input
// CTE producer tasks, or a top-level constant LIMIT delivering all rows). Streaming consumers (e.g. Python fetchone()
// or tiny streaming buffers) can close the result right after popping the final chunk, before PipelineCompleteEvent.
class DistributedResultSink : public PhysicalResultSink {
public:
	DistributedResultSink(PhysicalPlan &physical_plan, PreparedStatementData &data, ResultOrdering ordering)
	    : PhysicalResultSink(physical_plan, data, ordering) {
	}

	~DistributedResultSink() override {
		completion_check.reset();
	}

	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override {
		PhysicalResultSink::BuildPipelines(current, meta_pipeline);
		vector<shared_ptr<Pipeline>> sink_pipelines;
		meta_pipeline.GetChildren().back()->GetPipelines(sink_pipelines, /*recursive=*/false);
		tracker.ResetForPipelines(sink_pipelines, plan);
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		auto buf = Executor::Get(context).GetResultBuffer();
		auto check = make_shared_ptr<CoordinatorState::CompletionCheck>(
		    [this](ClientContext &ctx, idx_t completed, idx_t total) {
			    shared_ptr<BufferedData> current_buf;
			    {
				    std::lock_guard<std::mutex> guard(buf_lock);
				    current_buf = result_buffer_weak.lock();
			    }
			    const bool allow_cte = ordering != ResultOrdering::BATCH_INDEX_ORDERED && current_buf &&
			                           current_buf->Format().Is<ChunkFormat>();
			    return tracker.IsBufferedCteCompleteOnClose(ctx, completed, total, allow_cte);
		    });
		{
			std::lock_guard<std::mutex> guard(buf_lock);
			result_buffer_weak = buf;
			completion_check = check;
		}
		auto state = CoordinatorState::Get(context);
		state->SetResultBuffer(buf);
		state->SetCompletionCheck(check);
		return make_uniq<DistributedGlobalSinkState>(*this, PhysicalResultSink::GetGlobalSinkState(context));
	}

	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override {
		if (context.pipeline) {
			tracker.OnGetLocalSinkState(*context.pipeline);
		}
		return PhysicalResultSink::GetLocalSinkState(context);
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &gstate = input.global_state.Cast<DistributedGlobalSinkState>();
		OperatorSinkInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
		shared_ptr<BufferedData> buf;
		{
			std::lock_guard<std::mutex> guard(buf_lock);
			buf = result_buffer_weak.lock();
		}
		if (buf && buf->Lifetime() == ResultLifetime::UNDECIDED && buf->ParkUndecided(input.interrupt_state)) {
			// Settling undecided parking here eliminates any TOCTOU with Decide(): once past this point,
			// BufferedData::Lifetime() is permanently decided, so a BLOCKED return from PhysicalResultSink::Sink
			// guarantees SinkDraining already appended `chunk`.
			return SinkResultType::BLOCKED;
		}
		const auto result = PhysicalResultSink::Sink(context, chunk, inner_input);
		const bool immediate_chunk_visibility =
		    ordering != ResultOrdering::BATCH_INDEX_ORDERED && buf && buf->Format().Is<ChunkFormat>();
		if (tracker.OnSinkChunk(chunk.size(), input.local_state, result == SinkResultType::BLOCKED,
		                        immediate_chunk_visibility)) {
			CoordinatorState::Get(context.client)->OnRootPipelinesCombined(context.client);
		}
		return result;
	}

	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override {
		auto &gstate = input.global_state.Cast<DistributedGlobalSinkState>();
		OperatorSinkCombineInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
		const auto result = PhysicalResultSink::Combine(context, inner_input);
		if (result != SinkCombineResultType::FINISHED || !context.pipeline) {
			return result;
		}
		if (tracker.OnCombine(context.client, *context.pipeline)) {
			CoordinatorState::Get(context.client)->OnRootPipelinesCombined(context.client);
		}
		return result;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<DistributedGlobalSinkState>();
		OperatorSinkFinalizeInput inner_input {*gstate.inner, input.interrupt_state};
		return PhysicalResultSink::Finalize(pipeline, event, context, inner_input);
	}

	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override {
		auto &gstate = input.global_state.Cast<DistributedGlobalSinkState>();
		OperatorSinkNextBatchInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
		return PhysicalResultSink::NextBatch(context, inner_input);
	}

	SinkNextBatchType UpdateMinBatchIndex(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override {
		auto &gstate = input.global_state.Cast<DistributedGlobalSinkState>();
		OperatorSinkNextBatchInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
		return PhysicalResultSink::UpdateMinBatchIndex(context, inner_input);
	}

	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override {
		return PhysicalResultSink::GetResult(*state.Cast<DistributedGlobalSinkState>().inner);
	}

private:
	class DistributedGlobalSinkState : public GlobalSinkState {
	public:
		DistributedGlobalSinkState(const DistributedResultSink &sink_p, unique_ptr<GlobalSinkState> inner_p)
		    : sink(sink_p), inner(std::move(inner_p)) {
		}

		idx_t MaxThreads(idx_t source_max_threads) override {
			sink.tracker.OnParallelPipelineScheduled(MaxValue<idx_t>(source_max_threads, 1));
			return source_max_threads;
		}

		const DistributedResultSink &sink;
		unique_ptr<GlobalSinkState> inner;
	};

	RootPipelineCompletionTracker tracker;
	mutable std::mutex buf_lock;
	mutable weak_ptr<BufferedData> result_buffer_weak;
	mutable shared_ptr<const CoordinatorState::CompletionCheck> completion_check;
};

unique_ptr<PhysicalOperator> CreateDistributedResultSink(ClientContext &context, PreparedStatementData &data) {
	auto &physical_plan = *data.physical_plan;
	auto &root = physical_plan.Root();
	if (!PhysicalPlanGenerator::PreserveInsertionOrder(context, root)) {
		return make_uniq<DistributedResultSink>(physical_plan, data, ResultOrdering::UNORDERED);
	}
	if (!PhysicalPlanGenerator::UseBatchIndex(context, root)) {
		return make_uniq<DistributedResultSink>(physical_plan, data, ResultOrdering::SOURCE_ORDERED);
	}
	return make_uniq<DistributedResultSink>(physical_plan, data, ResultOrdering::BATCH_INDEX_ORDERED);
}

} // namespace

bool IsRetryableWorkerError(const ErrorData &error) {
	if (!error.HasError()) {
		return false;
	}
	if (error.Type() == ExceptionType::CONNECTION) {
		return true;
	}
	return IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_LOST) ||
	       IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE);
}

bool IsPathWithinDirectory(const string &path, const string &directory) {
	if (directory.empty() || path.empty()) {
		return false;
	}
	try {
		const auto split_path = SplitUriPathAndQuery(path);
		const auto split_dir = SplitUriPathAndQuery(directory);
		if (split_path.second != split_dir.second) {
			return false;
		}
		const bool remote_dir = IsRemotePath(split_dir.first);
		if (remote_dir != IsRemotePath(split_path.first)) {
			return false;
		}
		// Backslashes are literal filename characters on POSIX and in remote URIs, whereas Path::FromString treats
		// them as separators everywhere; reject them unless comparing Windows local paths.
		const bool allow_backslash = !remote_dir &&
#ifdef _WIN32
		                             true;
#else
		                             IsWindowsDriveOrUncPath(split_dir.first);
#endif
		if (!allow_backslash && split_path.first.find('\\') != string::npos) {
			return false;
		}
		auto base = Path::FromString(split_dir.first).ToString();
		auto normalized_path = Path::FromString(split_path.first).ToString();
		if (remote_dir) {
			// Object-store keys are literal strings: never let `/./` or `//` in a Worker-reported URI normalize into
			// the target directory prefix. Accept only a literal prefix matching either the user-supplied target
			// directory or its Path-normalized base (with scheme lowercased) followed by clean relative segments.
			const auto dir_lower = LowercaseUriScheme(split_dir.first);
			const auto path_lower = LowercaseUriScheme(split_path.first);
			const auto dir_scheme = dir_lower.find("://");
			const idx_t min_len = dir_scheme != string::npos ? dir_scheme + 3 : 1;
			string dir_raw = dir_lower;
			while (dir_raw.size() > min_len && dir_raw.back() == '/') {
				dir_raw.pop_back();
			}
			string base_raw = LowercaseUriScheme(base);
			while (base_raw.size() > min_len && base_raw.back() == '/') {
				base_raw.pop_back();
			}
			if (dir_scheme != string::npos && base_raw.size() <= min_len) {
				return false;
			}
			const auto match_prefix = [&](const string &prefix_base, string &tail_out) {
				if (path_lower.size() > prefix_base.size() + 1 && StringUtil::StartsWith(path_lower, prefix_base) &&
				    path_lower[prefix_base.size()] == '/') {
					tail_out = path_lower.substr(prefix_base.size() + 1);
					return true;
				}
				return false;
			};
			string relative_tail;
			if (!match_prefix(dir_raw, relative_tail) && !match_prefix(base_raw, relative_tail)) {
				return false;
			}
			if (HasUnsafeRemoteRelativeSegment(relative_tail)) {
				return false;
			}
			const auto prefix = base_raw + "/";
			return normalized_path.size() > prefix.size() && StringUtil::StartsWith(normalized_path, prefix);
		}
		// Reject parent-directory traversal in the Worker-supplied local path. When the trusted target directory
		// itself was written with un-normalized segments and `path` starts with that exact prefix, validate only the
		// relative tail below `directory` so legitimate rollback cleanup still matches.
		string dir_raw = split_dir.first;
		while (dir_raw.size() > 1 && (dir_raw.back() == '/' || (allow_backslash && dir_raw.back() == '\\'))) {
			dir_raw.pop_back();
		}
		const bool has_literal_dir_prefix =
		    split_path.first.size() > dir_raw.size() + 1 && StringUtil::StartsWith(split_path.first, dir_raw) &&
		    (split_path.first[dir_raw.size()] == '/' || (allow_backslash && split_path.first[dir_raw.size()] == '\\'));
		const auto traversal_check =
		    has_literal_dir_prefix ? split_path.first.substr(dir_raw.size() + 1) : split_path.first;
		if (HasParentTraversalSegment(traversal_check)) {
			return false;
		}
		if (allow_backslash) {
			std::replace(base.begin(), base.end(), '\\', '/');
			std::replace(normalized_path.begin(), normalized_path.end(), '\\', '/');
		}
		while (base.size() > 1 && base.back() == '/') {
			base.pop_back();
		}
		const auto prefix = base.back() == '/' ? base : base + "/";
		return normalized_path.size() > prefix.size() && StringUtil::StartsWith(normalized_path, prefix);
	} catch (const std::exception &) {
		return false;
	}
}

CoordinatorQuery::CoordinatorQuery(ClientContext &context, shared_ptr<const DistributedPlan> plan_p,
                                   string new_directory_p)
    : plan(std::move(plan_p)), query_id(UUID::ToString(UUID::GenerateRandomUUID())),
      settings(TransportSettings::Read(*context.db)), session(SessionSemanticsManifest::CaptureFromContext(context)),
      transaction_start(MetaTransaction::Get(context).start_timestamp),
      exchange_credit_bytes(GetExchangeCredit(context)),
      exchange_compression(QuerySettings::Read(context).exchange_compression),
      runtime_filter_max_wait_ms(QuerySettings::Read(context).runtime_filter_max_wait_ms),
      cost_model(DistributedCostModel::FromContext(context, plan->workers.size())),
      fs(FileSystem::GetFileSystem(*context.db)),
      spool_directory(CreateSpoolDirectory(context, FileSystem::GetFileSystem(context), *plan, query_id)),
      new_directory(std::move(new_directory_p)),
      serialized_secrets(CollectQuerySecrets(context, settings, *plan, spool_directory)),
      spool_session(MaybeCreateSpoolSession(*context.db, settings, spool_directory, serialized_secrets)),
      running_queries(RunningQueries::Get(*context.db)), db(*context.db),
      ready_worker_flags(plan->workers.size(), false), stopped_workers(plan->workers.size(), true),
      link_exited(plan->workers.size(), true), statistics(plan->stages.size()), filters(plan->filters.size()),
      adaptive_pair_states(plan->adaptive_join_pairs.size()), worker_errors(plan->workers.size()),
      failed_workers(plan->workers.size(), false), callback_gate(make_shared_ptr<CallbackGate>()),
      exchanges(*context.db, plan->Coordinator(), plan->Coordinator() + 1, plan->exchanges, exchange_credit_bytes,
                spool_directory, spool_session ? optional_ptr<FileSystem>(spool_session->GetFileSystem()) : nullptr,
                exchange_compression,
                [this](idx_t worker, uint32_t exchange) { SendExchangeClose(worker, exchange); }) {
}

void CoordinatorQuery::SetFailureHook(FailureHook hook) {
	std::lock_guard<std::mutex> guard(lock);
	failure_hook = std::move(hook);
}

void CoordinatorQuery::SuppressOutcomeMetric() {
	std::lock_guard<std::mutex> guard(lock);
	outcome_recorded = true;
}

vector<string> CoordinatorQuery::FailedWorkers() {
	std::lock_guard<std::mutex> guard(lock);
	vector<string> result;
	for (idx_t i = 0; i < failed_workers.size(); i++) {
		if (failed_workers[i]) {
			result.push_back(plan->workers[i]);
		}
	}
	return result;
}

void CoordinatorQuery::Start(ClientContext &context, bool record_started) {
	running_queries->Add(context, query_id, plan->cluster_name);
	if (record_started) {
		MetricsRegistry::Get(db)->RecordCoordinatorQueryStarted();
	}
	try {
		vector<shared_ptr<const MemoryStream>> start_messages;
		start_messages.reserve(plan->workers.size());
		for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
			start_messages.push_back(EncodeMessage(CreateStartMessage(worker)));
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			started = true;
			for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
				stopped_workers[worker] = false;
				link_exited[worker] = false;
			}
		}
		for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
			OpenWorkerMuxStream(worker, /*attempt=*/0, start_messages[worker], ErrorData());
		}
	} catch (const std::exception &ex) {
		ErrorData error(ex);
		Stop();
		RecordEnd(/*interrupted=*/false, &error);
		throw;
	}
}

void CoordinatorQuery::Stop() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (threads_stopped) {
			return;
		}
		threads_stopped = true;
	}
	running_queries->Remove(query_id);
	{
		std::unique_lock<std::mutex> guard(lock);
		stopping = true;
		ready_waiters.clear();
		pending_filters.clear();
		pending_closes.clear();
		StopQueryMessage stop;
		stop.discard_files = discard_files;
		stop.end_session = !failed && !discard_files;
		const auto message = EncodeMessage(stop);
		for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
			exchanges.GetLink(worker).Send(MessageType::STOP_QUERY, message);
		}
		changed.wait_for(guard, std::chrono::milliseconds(STOP_TIMEOUT_MS), [this]() {
			const auto &done = (failed || discard_files) ? stopped_workers : link_exited;
			return std::find(done.begin(), done.end(), false) == done.end();
		});
		// Whoever has not replied by now is busy, not lost.
		std::fill(stopped_workers.begin(), stopped_workers.end(), true);
	}
	for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
		exchanges.GetLink(worker).Close();
	}
	// Fence out all reactor callbacks before Stop() returns so ~CoordinatorQuery() can never race with IoReactor.
	{
		std::unique_lock<std::mutex> gate_guard(callback_gate->lock);
		callback_gate->closed = true;
		callback_gate->cv.wait(gate_guard, [this]() { return callback_gate->in_flight == 0; });
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		std::fill(link_exited.begin(), link_exited.end(), true);
	}
	changed.notify_all();
}

CoordinatorQuery::~CoordinatorQuery() {
	RecordEnd(/*interrupted=*/true, nullptr);
	Stop();
	if (discard_files) {
		// Workers have deleted their files, except for those that are lost. Clean up any partial files reported by
		// Workers or matching each COPY's unique tag in reverse (LIFO) order so nested targets clean up before parents.
		for (auto it = discard_copies.rbegin(); it != discard_copies.rend(); ++it) {
			const auto &copy = *it;
			try {
				if (IsRemotePath(copy.directory) && !serialized_secrets.empty()) {
					QuerySecretSession secret_session(db, settings, serialized_secrets);
					DeleteOrphanedCopyFiles(secret_session.GetFileSystem(), copy.directory, copy.file_tag,
					                        copy.new_directory, created_files);
				} else {
					DeleteOrphanedCopyFiles(fs, copy.directory, copy.file_tag, copy.new_directory, created_files);
				}
			} catch (const std::exception &) {
			}
		}
	}
	if (!spool_directory.empty()) {
		try {
			if (spool_session) {
				spool_session->GetFileSystem().RemoveDirectory(spool_directory);
			} else {
				fs.RemoveDirectory(spool_directory);
			}
		} catch (const std::exception &) {
			// The query has its result. Files that are left over do no harm.
		}
	}
}

StartQueryMessage CoordinatorQuery::CreateStartMessage(idx_t worker) const {
	StartQueryMessage start;
	start.query_id = query_id;
	start.build_id = LocalBuildId();
	start.position = worker;
	start.workers = plan->workers;
	start.session = session;
	start.transaction_start = transaction_start;
	start.exchange_credit_bytes = exchange_credit_bytes;
	start.spool_directory = spool_directory;
	for (const auto &stage : plan->stages) {
		const auto participant = std::find(stage.participants.begin(), stage.participants.end(), worker);
		if (participant == stage.participants.end()) {
			continue;
		}
		StageTask task;
		task.stage = stage.id;
		task.plan = stage.plans[participant - stage.participants.begin()];
		start.tasks.push_back(std::move(task));
	}
	start.exchanges = plan->exchanges;
	start.filters = plan->filters;
	start.new_directory = new_directory;
	start.serialized_secrets = serialized_secrets;
	start.runtime_filter_max_wait_ms = runtime_filter_max_wait_ms;
	start.exchange_compression = exchange_compression;
	return start;
}

void CoordinatorQuery::MarkPipelinesCompleted() {
	std::lock_guard<std::mutex> guard(lock);
	pipelines_completed = true;
}

bool CoordinatorQuery::PipelinesCompleted() {
	std::lock_guard<std::mutex> guard(lock);
	return pipelines_completed;
}

void CoordinatorQuery::RecordEnd(bool interrupted, optional_ptr<ErrorData> error) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!started || outcome_recorded) {
			return;
		}
		outcome_recorded = true;
	}
	RecordQueryOutcome(*MetricsRegistry::Get(db), interrupted, error);
}

void CoordinatorQuery::OpenWorkerMuxStream(idx_t worker, idx_t attempt,
                                           const shared_ptr<const MemoryStream> &start_message,
                                           const ErrorData &retry_lost_error) {
	const string &endpoint = plan->workers[worker];
	auto mux = PeerMultiplexer::Get(db);
	auto metrics = MetricsRegistry::Get(db);
	auto gate = callback_gate;
	auto received_any = make_shared_ptr<std::atomic<bool>>(false);

	struct GateGuard {
		shared_ptr<CallbackGate> gate;
		bool active = false;
		explicit GateGuard(shared_ptr<CallbackGate> gate_p) : gate(std::move(gate_p)) {
			std::lock_guard<std::mutex> g(gate->lock);
			if (!gate->closed) {
				gate->in_flight++;
				active = true;
			}
		}
		~GateGuard() {
			if (!active) {
				return;
			}
			std::lock_guard<std::mutex> g(gate->lock);
			gate->in_flight--;
			if (gate->in_flight == 0 && gate->closed) {
				gate->cv.notify_all();
			}
		}
	};

	try {
		auto stream = mux->OpenStream(
		    endpoint, settings, BufferAllocator::Get(db), Link::DEFAULT_TIMEOUT_MS,
		    [this, gate, worker, received_any](MessageType type, AllocatedData payload) {
			    GateGuard guard(gate);
			    if (!guard.active) {
				    return;
			    }
			    received_any->store(true, std::memory_order_relaxed);
			    try {
				    HandleMessage(worker, type, std::move(payload));
			    } catch (const std::exception &ex) {
				    // The Worker still has to stop, and to report the files that it has written.
				    Fail(ErrorData(ex));
			    }
		    },
		    [this, gate, worker, attempt, start_message, retry_lost_error, endpoint,
		     received_any](const MuxStreamCloseInfo &info) {
			    GateGuard guard(gate);
			    if (!guard.active) {
				    return;
			    }
			    ErrorData error;
			    if (info.error.HasError()) {
				    if (info.error.Type() == ExceptionType::CONNECTION) {
					    if (!info.connected_before_close) {
						    error = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
						                               "cannot reach the Worker " + endpoint + ": " +
						                                   info.error.RawMessage());
					    } else {
						    error = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "",
						                               "the connection to the Worker " + endpoint + " failed (" +
						                                   info.error.RawMessage() + ")");
					    }
				    } else {
					    error = info.error;
				    }
			    }
			    const bool got_any = received_any->load(std::memory_order_relaxed);
			    bool has_worker_error = false;
			    bool stopping_or_failed = false;
			    {
				    std::lock_guard<std::mutex> lguard(lock);
				    has_worker_error = worker_errors[worker].HasError();
				    stopping_or_failed = stopping || failed;
			    }
			    // A reused persistent socket can succeed on local START_QUERY write into the kernel buffer even if
			    // the Worker just closed the idle connection; retry once on a fresh dial if nothing was received and
			    // nothing was enqueued on the Link yet.
			    if (attempt == 0 && info.reused_connection && !got_any && error.HasError() && !has_worker_error &&
			        IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_LOST) && !stopping_or_failed &&
			        exchanges.GetLink(worker).ResetIfUnused()) {
				    bool still_active = false;
				    {
					    std::lock_guard<std::mutex> lguard(lock);
					    still_active = !stopping && !failed;
				    }
				    if (still_active) {
					    OpenWorkerMuxStream(worker, 1, start_message, error);
					    return;
				    }
			    }
			    // If the fresh retry fails with WORKER_UNAVAILABLE (e.g. Connection refused because the Worker crashed
			    // mid-prepare after accepting START_QUERY on the reused socket), keep attempt 0's WORKER_LOST
			    // diagnostic.
			    if (retry_lost_error.HasError() && IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE)) {
				    error = retry_lost_error;
			    }
			    FinishWorkerLink(worker, error);
		    },
		    /*allow_reuse=*/attempt == 0, MessageType::START_QUERY, start_message, /*send_initial=*/true,
		    metrics.get());

		// OpenStream registered `stream` on MuxConnection, so if AttachMux returns false it calls stream->Close(),
		// which delivers `on_closed` -> FinishWorkerLink() exactly once.
		exchanges.GetLink(worker).AttachMux(std::move(stream));
	} catch (const std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() == ExceptionType::CONNECTION) {
			error = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "",
			                           "cannot reach the Worker " + endpoint + ": " + error.RawMessage());
		}
		if (retry_lost_error.HasError() && IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE)) {
			error = retry_lost_error;
		}
		FinishWorkerLink(worker, error);
	}
}

void CoordinatorQuery::FinishWorkerLink(idx_t worker, const ErrorData &error) {
	const auto &endpoint = plan->workers[worker];
	// Decide reachability atomically with recording the first failure so genuine Worker losses still mark the Worker
	// unavailable if Fail() triggers immediate teardown, while teardown-induced resets (stopping == true) or sibling
	// non-transport failures (e.g. RESOURCE_EXHAUSTED) never blacklist a healthy Worker.
	bool mark_unavailable = false;
	bool first_failure = false;
	vector<InterruptState> waiters;
	FailureHook hook;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (error.HasError()) {
			const auto &worker_error = worker_errors[worker];
			if (worker_error.HasError()) {
				mark_unavailable = IsDuckSkeinError(worker_error, DuckSkeinErrorClass::WORKER_UNAVAILABLE);
			} else if (IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE)) {
				mark_unavailable = !stopped_workers[worker];
			} else if (IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_LOST)) {
				const bool non_transport_failure =
				    failed && !IsDuckSkeinError(failure_error, DuckSkeinErrorClass::WORKER_LOST) &&
				    !IsDuckSkeinError(failure_error, DuckSkeinErrorClass::WORKER_UNAVAILABLE);
				// If a sibling Worker reported WORKER_LOST first and Stop() already set stopping=true, this node's own
				// connection drop before QUERY_STOPPED / Stop()'s close timeout still confirms the peer Worker is lost.
				mark_unavailable = (!stopping || failed) && !stopped_workers[worker] && !non_transport_failure;
			}
			if (!failed && !stopping) {
				failed = true;
				failure_error = error;
				first_failure = true;
				hook = failure_hook;
				waiters.swap(ready_waiters);
				pending_filters.clear();
				pending_closes.clear();
			}
		} else if (worker_errors[worker].HasError()) {
			mark_unavailable = IsDuckSkeinError(worker_errors[worker], DuckSkeinErrorClass::WORKER_UNAVAILABLE);
		}
		if (mark_unavailable) {
			failed_workers[worker] = true;
		}
		stopped_workers[worker] = true;
		link_exited[worker] = true;
	}
	if (mark_unavailable) {
		// Only this node's own connection counts. That another Worker has lost this one says nothing about either.
		PeerMultiplexer::Get(db)->Invalidate(endpoint);
		ClusterManager::Get(db)->MarkUnavailable(endpoint);
	}
	if (first_failure) {
		if (hook) {
			hook(error);
		}
		exchanges.Fail(error);
		WakeWaiters(waiters);
	}
	changed.notify_all();
}

void CoordinatorQuery::SetStopped(idx_t worker) {
	{
		std::lock_guard<std::mutex> guard(lock);
		stopped_workers[worker] = true;
	}
	changed.notify_all();
}

void CoordinatorQuery::Fail(const ErrorData &error) {
	vector<InterruptState> waiters;
	FailureHook hook;
	{
		std::lock_guard<std::mutex> guard(lock);
		// Whatever comes later is a consequence of the first error, or of the end of the query.
		if (failed || stopping) {
			return;
		}
		failed = true;
		failure_error = error;
		hook = failure_hook;
		waiters.swap(ready_waiters);
		pending_filters.clear();
		pending_closes.clear();
	}
	if (hook) {
		hook(error);
	}
	exchanges.Fail(error);
	WakeWaiters(waiters);
	changed.notify_all();
}

void CoordinatorQuery::HandleMessage(idx_t worker, MessageType type, AllocatedData payload) {
	switch (type) {
	case MessageType::QUERY_READY: {
		vector<InterruptState> waiters;
		idx_t flushed_filter_count = 0;
		idx_t flushed_filter_bytes = 0;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (failed || stopping) {
				break;
			}
			if (worker >= ready_worker_flags.size() || ready_worker_flags[worker]) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate QUERY_READY from Worker");
			}
			ready_worker_flags[worker] = true;
			ready_workers++;
			if (ready_workers == plan->workers.size()) {
				for (idx_t i = 0; i < plan->workers.size(); i++) {
					exchanges.GetLink(i).Send(MessageType::RUN_QUERY);
				}
				vector<PendingFilter> filters_to_send;
				filters_to_send.swap(pending_filters);
				for (const auto &pending : filters_to_send) {
					const auto sent = SendToWorkers(pending.receivers, MessageType::RUNTIME_FILTER, pending.message);
					flushed_filter_count++;
					flushed_filter_bytes += sent * pending.message->GetPosition();
				}
				vector<PendingClose> closes_to_send;
				closes_to_send.swap(pending_closes);
				for (const auto &pending : closes_to_send) {
					SendExchangeCloseLocked(pending.worker, pending.exchange);
				}
				waiters.swap(ready_waiters);
			}
		}
		if (flushed_filter_count > 0) {
			const auto metrics = MetricsRegistry::Get(db);
			for (idx_t i = 0; i < flushed_filter_count; i++) {
				metrics->RecordRuntimeFilterBuilt();
			}
			metrics->AddRuntimeFilterBytesSent(flushed_filter_bytes);
		}
		WakeWaiters(waiters);
		break;
	}
	case MessageType::RUNTIME_FILTER:
		AddFilterKeys(worker, DecodeMessage<RuntimeFilterMessage>(payload, db));
		break;
	case MessageType::STAGE_FINISHED:
		AddStatistics(worker, DecodeMessage<StageFinishedMessage>(payload));
		break;
	case MessageType::QUERY_FAILED: {
		auto err = DecodeMessage<QueryFailedMessage>(payload).error;
		{
			std::lock_guard<std::mutex> guard(lock);
			worker_errors[worker] = err;
		}
		Fail(err);
		break;
	}
	case MessageType::QUERY_STOPPED: {
		SetStopped(worker);
		bool clean_end = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			clean_end = stopping && !failed && !discard_files && !worker_errors[worker].HasError();
		}
		if (clean_end) {
			exchanges.GetLink(worker).EndSession();
		} else {
			// Ensure neither side stalls waiting for the other when the Worker refused keep-alive due to a concurrent
			// error; stopped_workers[worker] is already true so closing will not blacklist the Worker.
			exchanges.GetLink(worker).Close();
		}
		break;
	}
	case MessageType::FILE_CREATED: {
		if (plan->copy_targets.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected FILE_CREATED for non-COPY query");
		}
		auto created = DecodeMessage<FileCreatedMessage>(payload);
		constexpr idx_t MAX_CREATED_FILES = 65536;
		constexpr idx_t MAX_CREATED_PATH_BYTES = 4096;
		if (created.path.size() > MAX_CREATED_PATH_BYTES) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "reported COPY file path exceeds limit");
		}
		const bool matches_target =
		    std::any_of(plan->copy_targets.begin(), plan->copy_targets.end(), [&](const CopyTarget &target) {
			    return MatchesCopyTarget(created.path, target.directory, target.file_tag);
		    });
		if (!matches_target) {
			break;
		}
		std::lock_guard<std::mutex> guard(lock);
		if (created_files.size() >= MAX_CREATED_FILES) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "too many FILE_CREATED messages");
		}
		created_files.push_back(std::move(created.path));
		break;
	}
	case MessageType::RANGE_SAMPLE:
		HandleRangeSample(worker, DecodeMessage<RangeSampleMessage>(payload, db));
		break;
	case MessageType::WINDOW_SUMMARY:
		HandleWindowSummary(worker, DecodeMessage<WindowSummaryMessage>(payload, db));
		break;
	case MessageType::WINDOW_HALO_INFO: {
		auto info = DecodeMessage<WindowHaloInfoMessage>(payload, db);
		payload.Reset();
		HandleWindowHaloInfo(worker, std::move(info));
		break;
	}
	case MessageType::WINDOW_HALO_SLICE: {
		auto slice = DecodeMessage<WindowHaloSliceMessage>(payload, db);
		payload.Reset();
		HandleWindowHaloSlice(worker, std::move(slice));
		break;
	}
	case MessageType::ADAPTIVE_BUILD_STATS:
		HandleAdaptiveBuildStats(worker, DecodeMessage<AdaptiveBuildStatsMessage>(payload));
		break;
	case MessageType::ADAPTIVE_PROBE_STATS:
		HandleAdaptiveProbeStats(worker, DecodeMessage<AdaptiveProbeStatsMessage>(payload));
		break;
	default:
		exchanges.HandleMessage(worker, type, std::move(payload));
	}
}

void CoordinatorQuery::HandleRangeSample(idx_t worker, RangeSampleMessage sample) {
	if (sample.exchange >= plan->exchanges.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "range sample refers to an unknown exchange");
	}
	const auto &exchange = plan->exchanges[sample.exchange];
	if (exchange.kind != ExchangeKind::RANGE ||
	    std::find(exchange.producers.begin(), exchange.producers.end(), worker) == exchange.producers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected range sample from participant");
	}
	vector<string> splitters;
	bool ready = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &state = range_states[sample.exchange];
		if (!state.contributors.insert(worker).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate range sample from participant");
		}
		if (!sample.keys.empty()) {
			const double weight = static_cast<double>(sample.total_rows) / static_cast<double>(sample.keys.size());
			state.samples.reserve(state.samples.size() + sample.keys.size());
			for (auto &key : sample.keys) {
				state.samples.push_back({std::move(key), weight});
			}
		}
		if (state.contributors.size() == exchange.producers.size()) {
			splitters = ComputeRangeSplitters(state.samples, exchange.consumers.size(), exchange.preserve_peers);
			state.samples.clear();
			ready = true;
		}
	}
	if (ready) {
		const auto message =
		    EncodeMessage(RangeSplittersMessage {sample.exchange, std::move(splitters)}, BufferAllocator::Get(db));
		SendToWorkers(exchange.producers, MessageType::RANGE_SPLITTERS, message);
	}
}

void CoordinatorQuery::HandleWindowSummary(idx_t worker, WindowSummaryMessage msg) {
	if (msg.stage >= plan->exchanges.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "window summary refers to an unknown stage");
	}
	const auto &exchange = plan->exchanges[msg.stage];
	const auto pos = std::find(exchange.producers.begin(), exchange.producers.end(), worker);
	if (!exchange.window_patch.enabled || pos == exchange.producers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected window summary from participant");
	}
	const auto producer_idx = NumericCast<idx_t>(pos - exchange.producers.begin());
	vector<WindowPatchData> patches;
	bool ready = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &state = window_patch_states[msg.stage];
		if (!state.contributors.insert(worker).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate window summary from participant");
		}
		if (state.summaries.empty()) {
			state.summaries.resize(exchange.producers.size());
		}
		state.summaries[producer_idx] = std::move(msg.summary);
		if (state.contributors.size() == exchange.producers.size()) {
			patches = ComputeWindowPatches(exchange.window_patch, state.summaries);
			state.summaries.clear();
			ready = true;
		}
	}
	if (ready) {
		auto &allocator = BufferAllocator::Get(db);
		for (idx_t p = 0; p < exchange.producers.size(); p++) {
			const auto participant = exchange.producers[p];
			if (participant != plan->Coordinator()) {
				exchanges.GetLink(participant)
				    .Send(MessageType::WINDOW_PATCH,
				          EncodeMessage(WindowPatchMessage {msg.stage, std::move(patches[p])}, allocator));
			}
		}
	}
}

void CoordinatorQuery::HandleWindowHaloInfo(idx_t worker, WindowHaloInfoMessage msg) {
	if (msg.stage >= plan->exchanges.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "window halo info refers to an unknown stage");
	}
	const auto &exchange = plan->exchanges[msg.stage];
	const auto pos = std::find(exchange.producers.begin(), exchange.producers.end(), worker);
	if (!exchange.window_halo.enabled || pos == exchange.producers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected window halo info from participant");
	}
	const auto producer_idx = NumericCast<idx_t>(pos - exchange.producers.begin());
	const auto producer_count = exchange.producers.size();
	const idx_t frame_chunks = msg.info.head_chunks.size() + msg.info.tail_chunks.size();
	const idx_t frame_bytes = SumChunkBytes(msg.info.head_chunks) + SumChunkBytes(msg.info.tail_chunks);
	auto &allocator = BufferAllocator::Get(db);

	if (exchange.window_halo.has_range_halo) {
		if (msg.has_more || frame_chunks > 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "range window halo info must not carry row chunks or continuation frames");
		}
		vector<vector<WindowHaloRangeSliceRequest>> requests;
		bool send_requests = false;
		bool send_empty_deliveries = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			auto &state = window_halo_states[msg.stage];
			if (!state.contributors.insert(worker).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo info from participant");
			}
			if (state.infos.empty()) {
				state.infos.resize(producer_count);
			}
			state.infos[producer_idx] = std::move(msg.info);
			if (state.contributors.size() == producer_count) {
				requests = ComputeRangeHaloRequests(exchange.window_halo, state.infos);
				state.infos.clear();
				state.leading_by_target.resize(producer_count);
				state.trailing_by_target.resize(producer_count);
				for (idx_t src = 0; src < producer_count; src++) {
					for (const auto &req : requests[src]) {
						state.expected_slices.insert({src, req.target_producer_idx, req.is_leading});
					}
				}
				send_requests = true;
				send_empty_deliveries = state.expected_slices.empty();
			}
		}
		if (send_requests) {
			for (idx_t p = 0; p < producer_count; p++) {
				const auto participant = exchange.producers[p];
				if (participant != plan->Coordinator()) {
					exchanges.GetLink(participant)
					    .Send(MessageType::WINDOW_HALO_REQUEST,
					          EncodeMessage(WindowHaloRequestMessage {msg.stage, std::move(requests[p])}, allocator));
				}
			}
		}
		if (send_empty_deliveries) {
			for (idx_t p = 0; p < producer_count; p++) {
				const auto participant = exchange.producers[p];
				if (participant != plan->Coordinator()) {
					vector<string> empty_lead;
					vector<string> empty_trail;
					SendBatchedHaloDelivery(exchanges.GetLink(participant), msg.stage, empty_lead, empty_trail,
					                        allocator);
				}
			}
		}
		return;
	}

	// Row-count / global halo info streams in <= 16 MiB batches and accumulates directly into spillable
	// BufferManager-backed ColumnDataCollections. Reserve cumulative quota atomically before decoding.
	const idx_t max_bytes = MaxHaloAccumulatedBytes(db);
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &state = window_halo_states[msg.stage];
		if (state.incoming_infos.empty()) {
			state.incoming_infos.resize(producer_count);
		}
		if (state.incoming_infos[producer_idx].complete) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate window halo info from participant");
		}
		if (ExceedsHaloQuota(state.accumulated_chunks, frame_chunks, state.accumulated_bytes, frame_bytes, max_bytes)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "accumulated window halo info exceeds limit");
		}
		state.accumulated_chunks += frame_chunks;
		state.accumulated_bytes += frame_bytes;
	}
	const idx_t max_head_rows = MaxValue(exchange.window_halo.rows_following, exchange.window_halo.global_first_rows);
	const idx_t max_tail_rows = MaxValue(exchange.window_halo.rows_preceding, exchange.window_halo.global_last_rows);
	auto &bm = BufferManager::GetBufferManager(db);

	// Stream decode and append one chunk at a time so BufferAllocator-accounted decoded string buffers are released
	// immediately instead of keeping all head and tail chunks live across concurrent Worker connections.
	auto stream_append = [&](vector<string> &raw_chunks, bool is_head) {
		const idx_t row_limit = is_head ? max_head_rows : max_tail_rows;
		for (auto &bytes : raw_chunks) {
			DataChunk decoded;
			ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), exchange.window_halo.input_types,
			                       decoded, allocator);
			bytes.clear();
			bytes.shrink_to_fit();
			std::lock_guard<std::mutex> guard(lock);
			auto &state = window_halo_states[msg.stage];
			auto &incoming = state.incoming_infos[producer_idx];
			auto &dest = is_head ? incoming.head : incoming.tail;
			auto &append_state = is_head ? incoming.head_append : incoming.tail_append;
			AppendHaloChunk(decoded, exchange.window_halo.input_types, bm, dest, append_state);
			if (dest && dest->Count() > row_limit) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
				                    "window halo info row count exceeds specification");
			}
		}
	};
	stream_append(msg.info.head_chunks, /*is_head=*/true);
	stream_append(msg.info.tail_chunks, /*is_head=*/false);

	vector<idx_t> ready_row_counts;
	vector<unique_ptr<ColumnDataCollection>> ready_heads;
	vector<unique_ptr<ColumnDataCollection>> ready_tails;
	bool send_deliveries = false;
	if (!msg.has_more) {
		std::lock_guard<std::mutex> guard(lock);
		auto &state = window_halo_states[msg.stage];
		auto &incoming = state.incoming_infos[producer_idx];
		// Release ColumnDataAppendState BufferHandles immediately so finished head/tail blocks can spill and are
		// never kept pinned in window_halo_states after ready_heads/ready_tails are moved out and destroyed.
		incoming.head_append = ColumnDataAppendState {};
		incoming.tail_append = ColumnDataAppendState {};
		incoming.complete = true;
		incoming.row_count = msg.info.row_count;
		state.contributors.insert(worker);
		if (state.contributors.size() == producer_count) {
			ready_row_counts.resize(producer_count);
			ready_heads.resize(producer_count);
			ready_tails.resize(producer_count);
			for (idx_t p = 0; p < producer_count; p++) {
				ready_row_counts[p] = state.incoming_infos[p].row_count;
				ready_heads[p] = std::move(state.incoming_infos[p].head);
				ready_tails[p] = std::move(state.incoming_infos[p].tail);
			}
			send_deliveries = true;
		}
	}
	if (send_deliveries) {
		for (idx_t p = 0; p < producer_count; p++) {
			const auto participant = exchange.producers[p];
			if (participant != plan->Coordinator()) {
				auto delivery = ComputeRowHaloDelivery(exchange.window_halo, p, ready_row_counts, ready_heads,
				                                       ready_tails, allocator, exchange_compression);
				SendBatchedHaloDelivery(exchanges.GetLink(participant), msg.stage, delivery.leading_chunks,
				                        delivery.trailing_chunks, allocator);
			}
		}
		ready_heads.clear();
		ready_tails.clear();
	}
}

void CoordinatorQuery::HandleWindowHaloSlice(idx_t worker, WindowHaloSliceMessage msg) {
	if (msg.stage >= plan->exchanges.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "window halo slice refers to an unknown stage");
	}
	const auto &exchange = plan->exchanges[msg.stage];
	const auto pos = std::find(exchange.producers.begin(), exchange.producers.end(), worker);
	if (!exchange.window_halo.enabled || !exchange.window_halo.has_range_halo || pos == exchange.producers.end() ||
	    msg.target_producer_idx >= exchange.producers.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected window halo slice from participant");
	}
	const auto src_idx = NumericCast<idx_t>(pos - exchange.producers.begin());
	const auto producer_count = exchange.producers.size();
	const idx_t frame_chunks = msg.chunks.size();
	const idx_t frame_bytes = SumChunkBytes(msg.chunks);
	const idx_t max_bytes = MaxHaloAccumulatedBytes(db);
	const WindowHaloSliceKey key {src_idx, msg.target_producer_idx, msg.is_leading};

	// Validate state, expected slice membership, and reserve cumulative quota before allocating BufferManager memory.
	{
		std::lock_guard<std::mutex> guard(lock);
		const auto it = window_halo_states.find(msg.stage);
		if (it == window_halo_states.end()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "window halo slice arrived before halo info");
		}
		auto &state = it->second;
		if (state.expected_slices.count(key) == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected or duplicate window halo slice");
		}
		if (ExceedsHaloQuota(state.accumulated_chunks, frame_chunks, state.accumulated_bytes, frame_bytes, max_bytes)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "accumulated window halo slices exceed limit");
		}
		state.accumulated_chunks += frame_chunks;
		state.accumulated_bytes += frame_bytes;
	}

	auto &allocator = BufferAllocator::Get(db);
	vector<AllocatedData> buffered_chunks;
	buffered_chunks.reserve(msg.chunks.size());
	for (const auto &chunk : msg.chunks) {
		auto buf = allocator.Allocate(chunk.size());
		memcpy(buf.get(), chunk.data(), chunk.size());
		buffered_chunks.push_back(std::move(buf));
	}
	msg.chunks.clear();

	vector<map<idx_t, vector<AllocatedData>>> ready_leading;
	vector<map<idx_t, vector<AllocatedData>>> ready_trailing;
	bool ready = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &state = window_halo_states.at(msg.stage);
		auto &bucket = msg.is_leading ? state.leading_by_target[msg.target_producer_idx]
		                              : state.trailing_by_target[msg.target_producer_idx];
		auto &dest = bucket[src_idx];
		for (auto &buf : buffered_chunks) {
			dest.push_back(std::move(buf));
		}
		if (!msg.has_more) {
			state.expected_slices.erase(key);
		}
		if (state.expected_slices.empty()) {
			ready_leading = std::move(state.leading_by_target);
			ready_trailing = std::move(state.trailing_by_target);
			state.leading_by_target.clear();
			state.trailing_by_target.clear();
			ready = true;
		}
	}
	if (ready) {
		for (idx_t p = 0; p < producer_count; p++) {
			const auto participant = exchange.producers[p];
			if (participant != plan->Coordinator()) {
				SendBatchedAllocatedHaloDelivery(exchanges.GetLink(participant), msg.stage, ready_leading[p],
				                                 ready_trailing[p], allocator);
			}
		}
	}
}

CoordinatorQuery::ReadyState CoordinatorQuery::WaitUntilReady(const InterruptState &interrupt_state) {
	std::lock_guard<std::mutex> guard(lock);
	if (failed || stopping) {
		return ReadyState::FAILED;
	}
	if (ready_workers >= plan->workers.size()) {
		return ReadyState::READY;
	}
	ready_waiters.push_back(interrupt_state);
	return ReadyState::BLOCKED;
}

void CoordinatorQuery::FinishStage(uint32_t stage) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (failed || stopping || ready_workers < plan->workers.size()) {
			return;
		}
	}
	auto &output = *exchanges.GetOutput(stage);
	output.Finish();
	AddStatistics(plan->Coordinator(), {stage, output.RowsSent(), output.BytesSent()});
}

void CoordinatorQuery::MaybeDecideAdaptivePairLocked(uint32_t pair_id,
                                                     vector<pair<vector<idx_t>, AdaptiveRouteMessage>> &to_send) {
	constexpr idx_t AQE_BROADCAST_MAX_ROWS = 16384;
	constexpr idx_t AQE_BROADCAST_MAX_BYTES = 2ULL * 1024ULL * 1024ULL;
	constexpr idx_t AQE_SKEW_MIN_ROWS = 4096;
	constexpr idx_t AQE_SKEW_THRESHOLD_PERCENT = 15;
	constexpr idx_t AQE_MAX_HOT_HASHES = 8;

	const auto &join_pair = plan->adaptive_join_pairs[pair_id];
	auto &state = adaptive_pair_states[pair_id];
	if (state.decided) {
		return;
	}
	const auto &build_ex = plan->exchanges[join_pair.build_stage];
	const auto &probe_ex = plan->exchanges[join_pair.probe_stage];
	const bool build_done = state.build_contributors.size() == build_ex.producers.size();
	const bool probe_done = state.probe_contributors.size() == probe_ex.producers.size();
	if (!build_done) {
		return;
	}

	const auto max_bcast_bytes =
	    MinValue<idx_t>(AQE_BROADCAST_MAX_BYTES, static_cast<idx_t>(MaxValue(0.0, cost_model.MaxBroadcastBytes())));
	const double build_rows = static_cast<double>(state.total_build_rows);
	const double build_bytes = static_cast<double>(state.total_build_bytes);
	const double probe_rows = MaxValue(join_pair.probe_estimated_rows, static_cast<double>(state.total_probe_sampled));
	const double probe_bytes = MaxValue(join_pair.probe_estimated_bytes, probe_rows * 16.0);

	// 1. Dynamic Shuffle->Broadcast: switch immediately when build fits in budget AND either build is empty or actual
	// runtime build shrank significantly below static estimate so broadcast strictly beats double repartition.
	const bool build_shrank =
	    state.total_build_rows == 0 ||
	    (build_rows * 2.0 < join_pair.build_estimated_rows &&
	     cost_model.WorkerBroadcastCost(build_rows, build_bytes) <
	         cost_model.RepartitionCost(build_rows, build_bytes) + cost_model.RepartitionCost(probe_rows, probe_bytes));
	if (!state.any_build_overflow && state.total_build_rows <= AQE_BROADCAST_MAX_ROWS &&
	    state.total_build_bytes <= max_bcast_bytes && build_shrank) {
		state.decided = true;
		state.merged_probe_hashes.clear();
		to_send.push_back({build_ex.producers, AdaptiveRouteMessage {pair_id, AdaptiveRouteMode::BROADCAST_ALL, {}}});
		MetricsRegistry::Get(db)->RecordAqeBroadcastSwitch();
		return;
	}

	// 2. When a runtime filter may delay probe until build completes, never wait for probe stats.
	if (join_pair.probe_waits_for_build) {
		state.decided = true;
		state.merged_probe_hashes.clear();
		to_send.push_back({build_ex.producers, AdaptiveRouteMessage {pair_id, AdaptiveRouteMode::NORMAL, {}}});
		return;
	}

	// 3. Large build: wait for probe heavy-hitter sketch to check for Hybrid Skew Join.
	if (!probe_done) {
		return;
	}
	state.decided = true;
	vector<pair<idx_t, uint64_t>> candidates;
	if (state.total_probe_sampled >= AQE_SKEW_MIN_ROWS) {
		for (const auto &entry : state.merged_probe_hashes) {
			if (MeetsPercentThreshold(entry.second, state.total_probe_sampled, AQE_SKEW_THRESHOLD_PERCENT)) {
				candidates.emplace_back(entry.second, entry.first);
			}
		}
	}
	state.merged_probe_hashes.clear();
	if (!candidates.empty()) {
		std::sort(candidates.begin(), candidates.end(),
		          [](const pair<idx_t, uint64_t> &a, const pair<idx_t, uint64_t> &b) {
			          if (a.first != b.first) {
				          return a.first > b.first;
			          }
			          return a.second < b.second;
		          });
		vector<uint64_t> hot_hashes;
		const idx_t count = MinValue<idx_t>(candidates.size(), AQE_MAX_HOT_HASHES);
		hot_hashes.reserve(count);
		for (idx_t i = 0; i < count; i++) {
			hot_hashes.push_back(candidates[i].second);
		}
		to_send.push_back({build_ex.producers,
		                   AdaptiveRouteMessage {pair_id, AdaptiveRouteMode::HYBRID_SKEW, std::move(hot_hashes)}});
		MetricsRegistry::Get(db)->RecordAqeSkewJoin();
		return;
	}
	to_send.push_back({build_ex.producers, AdaptiveRouteMessage {pair_id, AdaptiveRouteMode::NORMAL, {}}});
}

void CoordinatorQuery::HandleAdaptiveBuildStats(idx_t worker, const AdaptiveBuildStatsMessage &stats) {
	if (stats.pair_id >= plan->adaptive_join_pairs.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "adaptive build stats refer to an unknown join pair");
	}
	const auto &join_pair = plan->adaptive_join_pairs[stats.pair_id];
	const auto &build_ex = plan->exchanges[join_pair.build_stage];
	if (std::find(build_ex.producers.begin(), build_ex.producers.end(), worker) == build_ex.producers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected adaptive build stats from participant");
	}
	vector<pair<vector<idx_t>, AdaptiveRouteMessage>> to_send;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (failed || stopping) {
			return;
		}
		auto &state = adaptive_pair_states[stats.pair_id];
		if (!state.build_contributors.insert(worker).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate adaptive build stats from participant");
		}
		bool added_overflow = false;
		state.total_build_rows = SaturatingAdd(state.total_build_rows, stats.rows, &added_overflow);
		state.total_build_bytes = SaturatingAdd(state.total_build_bytes, stats.bytes, &added_overflow);
		state.any_build_overflow |= stats.overflowed || added_overflow;
		MaybeDecideAdaptivePairLocked(stats.pair_id, to_send);
	}
	for (const auto &entry : to_send) {
		SendToWorkers(entry.first, MessageType::ADAPTIVE_ROUTE, EncodeMessage(entry.second));
	}
}

void CoordinatorQuery::HandleAdaptiveProbeStats(idx_t worker, AdaptiveProbeStatsMessage stats) {
	if (stats.pair_id >= plan->adaptive_join_pairs.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "adaptive probe stats refer to an unknown join pair");
	}
	const auto &join_pair = plan->adaptive_join_pairs[stats.pair_id];
	const auto &probe_ex = plan->exchanges[join_pair.probe_stage];
	if (std::find(probe_ex.producers.begin(), probe_ex.producers.end(), worker) == probe_ex.producers.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected adaptive probe stats from participant");
	}
	vector<pair<vector<idx_t>, AdaptiveRouteMessage>> to_send;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (failed || stopping) {
			return;
		}
		auto &state = adaptive_pair_states[stats.pair_id];
		if (!state.probe_contributors.insert(worker).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate adaptive probe stats from participant");
		}
		if (!state.decided) {
			state.total_probe_sampled = SaturatingAdd(state.total_probe_sampled, stats.sampled_rows);
			for (const auto &hc : stats.top_hashes) {
				auto &slot = state.merged_probe_hashes[hc.hash];
				slot = SaturatingAdd(slot, hc.count);
			}
			MaybeDecideAdaptivePairLocked(stats.pair_id, to_send);
		}
	}
	for (const auto &entry : to_send) {
		SendToWorkers(entry.first, MessageType::ADAPTIVE_ROUTE, EncodeMessage(entry.second));
	}
}

void CoordinatorQuery::AddStatistics(idx_t participant, const StageFinishedMessage &finished) {
	if (finished.stage >= plan->stages.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "STAGE_FINISHED refers to an unknown stage");
	}
	const auto &participants = plan->stages[finished.stage].participants;
	if (std::find(participants.begin(), participants.end(), participant) == participants.end()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected STAGE_FINISHED from non-participant");
	}
	const auto &exchange = plan->exchanges[finished.stage];
	const idx_t max_rows_entries = MaxValue<idx_t>(1, exchange.consumers.size());
	if (finished.rows.size() > max_rows_entries) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
		                    "STAGE_FINISHED row count list exceeds consumer count");
	}
	vector<uint32_t> stages_to_cancel;
	vector<pair<vector<idx_t>, AdaptiveRouteMessage>> adaptive_fallbacks;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &stage = statistics[finished.stage];
		if (!stage.finished_senders.insert(participant).second) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate STAGE_FINISHED from participant");
		}
		stage.finished_participants++;
		stage.rows.resize(MaxValue(stage.rows.size(), finished.rows.size()));
		for (idx_t consumer = 0; consumer < finished.rows.size(); consumer++) {
			stage.rows[consumer] = SaturatingAdd(stage.rows[consumer], finished.rows[consumer]);
		}
		stage.most_rows_sent = MaxValue(stage.most_rows_sent, Sum(finished.rows));
		stage.bytes = SaturatingAdd(stage.bytes, finished.bytes);
		changed.notify_all();
		if (HasFinished(finished.stage)) {
			if (exchange.spooled) {
				// All files are complete now.
				auto end = make_shared_ptr<MemoryStream>();
				end->Write(finished.stage);
				SendToWorkers(exchange.consumers, MessageType::EXCHANGE_END, std::move(end));
			}
			if (!failed && !stopping && Sum(stage.rows) == 0) {
				for (const auto &rule : plan->short_circuit_rules) {
					if (rule.trigger_stage == finished.stage && !HasFinished(rule.target_stage) &&
					    cancelled_stages.insert(rule.target_stage).second) {
						stages_to_cancel.push_back(rule.target_stage);
						// Release any undecided adaptive pair involving the cancelled target stage so neither peer
						// ever waits on stats from a cancelled stage.
						const auto &target_ex = plan->exchanges[rule.target_stage];
						if (target_ex.adaptive_role != AdaptiveRole::NONE &&
						    target_ex.adaptive_pair_id < adaptive_pair_states.size() &&
						    !adaptive_pair_states[target_ex.adaptive_pair_id].decided) {
							adaptive_pair_states[target_ex.adaptive_pair_id].decided = true;
							adaptive_fallbacks.push_back(
							    {target_ex.producers,
							     AdaptiveRouteMessage {target_ex.adaptive_pair_id, AdaptiveRouteMode::NORMAL, {}}});
						}
					}
				}
			}
		}
	}
	for (const auto &fb : adaptive_fallbacks) {
		SendToWorkers(fb.first, MessageType::ADAPTIVE_ROUTE, EncodeMessage(fb.second));
	}
	for (const auto target_stage : stages_to_cancel) {
		SendToWorkers(plan->stages[target_stage].participants, MessageType::CANCEL_STAGE,
		              EncodeMessage(CancelStageMessage {target_stage}));
		MetricsRegistry::Get(db)->RecordAqeStageShortCircuited();
	}
}

// Must hold the lock.
bool CoordinatorQuery::HasFinished(uint32_t stage) const {
	return statistics[stage].finished_participants == plan->stages[stage].participants.size();
}

idx_t CoordinatorQuery::SendToWorkers(const vector<idx_t> &participants, MessageType type,
                                      const shared_ptr<const MemoryStream> &payload) {
	idx_t sent = 0;
	for (const auto participant : participants) {
		if (participant != plan->Coordinator()) {
			exchanges.GetLink(participant).Send(type, payload);
			sent++;
		}
	}
	return sent;
}

void CoordinatorQuery::SendExchangeClose(idx_t worker, uint32_t exchange) {
	std::lock_guard<std::mutex> guard(lock);
	if (failed || stopping) {
		return;
	}
	if (ready_workers < plan->workers.size()) {
		pending_closes.push_back({worker, exchange});
		return;
	}
	SendExchangeCloseLocked(worker, exchange);
}

// Must hold the lock.
void CoordinatorQuery::SendExchangeCloseLocked(idx_t worker, uint32_t exchange) {
	auto close = make_shared_ptr<MemoryStream>();
	close->Write(exchange);
	exchanges.GetLink(worker).Send(MessageType::EXCHANGE_CLOSE, std::move(close));
}

void CoordinatorQuery::AddFilterKeys(idx_t participant, RuntimeFilterMessage contribution) {
	if (contribution.id >= plan->filters.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "runtime filter refers to an unknown filter id");
	}
	const auto &filter = plan->filters[contribution.id];
	const bool valid_contributor =
	    filter.stage.IsValid() ? std::find(plan->stages[filter.stage.GetIndex()].participants.begin(),
	                                       plan->stages[filter.stage.GetIndex()].participants.end(),
	                                       participant) != plan->stages[filter.stage.GetIndex()].participants.end()
	                           : participant == plan->Coordinator();
	if (!valid_contributor) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
		                    "unexpected runtime filter contribution from non-contributor");
	}
	auto &state = filters[contribution.id];
	idx_t merged = 1;
	std::unique_lock<std::mutex> guard(lock);
	if (!state.contributors.insert(participant).second) {
		// Without the keys of the others, the filter would drop too many rows.
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RUNTIME_FILTER_MISMATCH",
		                    "a participant has sent its keys for a runtime filter twice");
	}
	// Filters can have many megabytes, so the lock is free while they are merged. Whoever adds keys in the meantime
	// finds none to merge with, and leaves its own.
	while (state.keys) {
		const auto other = std::move(state.keys);
		merged += state.merged;
		guard.unlock();
		contribution.filter->Merge(*other);
		guard.lock();
	}
	if (merged < plan->CountContributors(filter)) {
		state.keys = std::move(contribution.filter);
		state.merged = merged;
		return;
	}
	guard.unlock();
	contribution.filter->Shrink(/*contributors=*/1);
	auto description = contribution.filter->Describe();
	const auto message = EncodeMessage(contribution, BufferAllocator::Get(db));
	std::set<uint32_t> stages;
	for (const auto &target : filter.targets) {
		stages.insert(target.stage);
	}
	std::set<idx_t> receivers;
	for (const auto stage : stages) {
		receivers.insert(plan->stages[stage].participants.begin(), plan->stages[stage].participants.end());
	}
	vector<idx_t> receiver_list(receivers.begin(), receivers.end());
	guard.lock();
	state.description = std::move(description);
	if (failed || stopping) {
		return;
	}
	if (ready_workers < plan->workers.size()) {
		pending_filters.push_back({std::move(receiver_list), std::move(message)});
		return;
	}
	const auto sent = SendToWorkers(receiver_list, MessageType::RUNTIME_FILTER, message);
	guard.unlock();
	const auto metrics = MetricsRegistry::Get(db);
	metrics->RecordRuntimeFilterBuilt();
	metrics->AddRuntimeFilterBytesSent(sent * message->GetPosition());
}

InsertionOrderPreservingMap<string> CoordinatorQuery::DescribeStages(uint32_t exchange) {
	// Every stage comes after those that it reads from.
	std::set<uint32_t, std::greater<uint32_t>> stages {exchange};
	for (const auto stage : stages) {
		for (const auto input : plan->stages[stage].input_exchanges) {
			if (!plan->stages[input].in_secure_view) {
				stages.insert(input);
			}
		}
	}
	std::unique_lock<std::mutex> guard(lock);
	changed.wait_for(guard, std::chrono::milliseconds(REPORT_TIMEOUT_MS), [&]() {
		return failed ||
		       std::all_of(stages.begin(), stages.end(), [this](uint32_t stage) { return HasFinished(stage); });
	});
	InsertionOrderPreservingMap<string> result;
	for (const auto &filter : plan->filters) {
		if (std::any_of(stages.begin(), stages.end(), [&](uint32_t stage) { return filter.IsFor(stage); })) {
			result[StringUtil::Format("Runtime Filter %u", filter.id)] = filters[filter.id].description;
		}
	}
	for (const auto stage : stages) {
		const auto &reported = statistics[stage];
		const auto most_rows_received =
		    reported.rows.empty() ? 0 : *std::max_element(reported.rows.begin(), reported.rows.end());
		const auto participants = plan->IsRunByCoordinator(stage)
		                              ? "Coordinator"
		                              : StringUtil::Format("%llu Workers", reported.finished_participants);
		result[StringUtil::Format("Stage %u", stage)] = StringUtil::Format(
		    "%s, %llu rows, %s sent, at most %llu rows by one and %llu to one", participants, Sum(reported.rows),
		    StringUtil::BytesToHumanReadableString(reported.bytes), reported.most_rows_sent, most_rows_received);
	}
	return result;
}

//===--------------------------------------------------------------------===//
// CoordinatorState
//===--------------------------------------------------------------------===//

CoordinatorState::CoordinatorState() = default;
CoordinatorState::~CoordinatorState() = default;

shared_ptr<CoordinatorState> CoordinatorState::Get(ClientContext &context) {
	return context.registered_state->GetOrCreate<CoordinatorState>(STATE_KEY);
}

shared_ptr<const DistributedPlan>
CoordinatorState::EnsureMaterializedPlan(ClientContext &context, const shared_ptr<const DistributedPlan> &plan,
                                         std::unique_lock<std::mutex> &guard) {
	if (plan->deferred_copies.empty()) {
		return plan;
	}
	// Single-flight materialization without holding `lock` across orig_copy.GetGlobalSinkState(context), preventing
	// lock inversion/re-entrancy and ensuring concurrent PipelineInitializeTasks never invoke CreateTable twice.
	state_changed.wait(guard, [this]() { return !materializing; });
	if (active_plan_key == plan) {
		if (materialization_error.HasError()) {
			materialization_error.Throw();
		}
		if (materialized_plan) {
			return materialized_plan;
		}
	}
	materialized_plan.reset();
	materialization_error = ErrorData();
	materializing = true;
	guard.unlock();
	shared_ptr<const DistributedPlan> materialized;
	ErrorData error;
	try {
		materialized = MaterializeDeferredCopies(context, plan);
	} catch (const std::exception &ex) {
		error = ErrorData(ex);
	} catch (...) {
		error = ErrorData(ExceptionType::INTERNAL, "unknown error while materializing deferred COPY");
	}
	guard.lock();
	materializing = false;
	active_plan_key = plan;
	if (error.HasError()) {
		materialized_plan.reset();
		materialization_error = error;
		state_changed.notify_all();
		materialization_error.Throw();
	}
	materialization_error = ErrorData();
	materialized_plan = materialized;
	state_changed.notify_all();
	return materialized;
}

shared_ptr<CoordinatorQuery> CoordinatorState::GetQuery(ClientContext &context,
                                                        const shared_ptr<const DistributedPlan> &plan) {
	std::unique_lock<std::mutex> guard(lock);
	while (true) {
		if (query) {
			return query;
		}
		if (query_start_error_plan == plan && query_start_error.HasError()) {
			query_start_error.Throw();
		}
		if (starting_query) {
			state_changed.wait(guard, [this]() { return !starting_query; });
			continue;
		}
		const auto effective_plan = EnsureMaterializedPlan(context, plan, guard);
		if (query) {
			return query;
		}
		if (query_start_error_plan == plan && query_start_error.HasError()) {
			query_start_error.Throw();
		}
		if (starting_query) {
			state_changed.wait(guard, [this]() { return !starting_query; });
			continue;
		}
		starting_query = true;
		string copy_new_dir;
		try {
			for (idx_t idx = 0; idx < effective_plan->copy_targets.size(); idx++) {
				const auto &target = effective_plan->copy_targets[idx];
				if (target.directory.empty()) {
					continue;
				}
				const auto copy_id = BeginCopyLocked(context, target.directory, target.overwrite_mode, target.file_tag,
				                                     target.transactional, /*pre_prepare=*/true, target.create_parents,
				                                     idx, target.materialized_empty_directory);
				if (effective_plan->copy_targets.size() == 1) {
					copy_new_dir = active_copies[copy_id].new_directory;
				}
			}
		} catch (const std::exception &ex) {
			starting_query = false;
			query_start_error_plan = plan;
			query_start_error = ErrorData(ex);
			state_changed.notify_all();
			throw;
		}
		// Release CoordinatorState::lock across spool setup, secret forwarding, and async Worker dispatch so
		// concurrent callbacks and observers never contend on startup I/O.
		guard.unlock();
		shared_ptr<CoordinatorQuery> started;
		ErrorData start_error;
		try {
			started = make_shared_ptr<CoordinatorQuery>(context, effective_plan, std::move(copy_new_dir));
			started->Start(context);
		} catch (const std::exception &ex) {
			start_error = ErrorData(ex);
		} catch (...) {
			start_error = ErrorData(ExceptionType::INTERNAL, "unknown error while starting distributed query");
		}
		if (started && start_error.HasError()) {
			started->Stop();
			started.reset();
		}
		guard.lock();
		starting_query = false;
		if (start_error.HasError()) {
			query_start_error_plan = plan;
			query_start_error = start_error;
			state_changed.notify_all();
			query_start_error.Throw();
		}
		query = std::move(started);
		state_changed.notify_all();
		return query;
	}
}

shared_ptr<CoordinatorQuery>
CoordinatorState::StartRetryableAttempt(ClientContext &context, const shared_ptr<const DistributedPlan> &plan,
                                        CoordinatorQuery::FailureHook on_failure,
                                        std::function<bool(const ErrorData &)> suppress_check, bool is_retry) {
	{
		std::lock_guard<std::mutex> guard(lock);
		attempt_suppress_check = std::move(suppress_check);
	}
	shared_ptr<CoordinatorQuery> started;
	try {
		started = make_shared_ptr<CoordinatorQuery>(context, plan, string());
		started->SetFailureHook(std::move(on_failure));
		started->Start(context, /*record_started=*/!is_retry);
	} catch (...) {
		if (started) {
			started->Stop();
		}
		std::lock_guard<std::mutex> guard(lock);
		attempt_suppress_check = nullptr;
		throw;
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		query = started;
		active_plan_key = plan;
		materialized_plan.reset();
		materialization_error = ErrorData();
		query_start_error_plan.reset();
		query_start_error = ErrorData();
	}
	state_changed.notify_all();
	return started;
}

vector<string> CoordinatorState::ResetAttemptForRetry(ClientContext &, bool suppress_outcome) {
	shared_ptr<CoordinatorQuery> ended;
	{
		std::lock_guard<std::mutex> guard(lock);
		ended = std::move(query);
		query = nullptr;
		attempt_suppress_check = nullptr;
		active_plan_key.reset();
		materialized_plan.reset();
		materialization_error = ErrorData();
		query_start_error_plan.reset();
		query_start_error = ErrorData();
	}
	vector<string> failed;
	if (ended) {
		if (suppress_outcome) {
			ended->SuppressOutcomeMetric();
		}
		ended->Stop();
		failed = ended->FailedWorkers();
		ended.reset();
	}
	return failed;
}

bool CoordinatorState::ShouldSuppressErrorForRetry(ClientContext &, const ErrorData &error) {
	std::function<bool(const ErrorData &)> check;
	{
		std::lock_guard<std::mutex> guard(lock);
		check = attempt_suppress_check;
	}
	return check && check(error);
}

void CoordinatorState::InstallResultCollector(ClientContext &context, bool has_copy) {
	InstallResultCollector(context, has_copy, nullptr);
}

void CoordinatorState::InstallResultCollector(ClientContext &context, bool has_copy,
                                              unique_ptr<RetryExecutionSpec> retry_spec) {
	auto &config = ClientConfig::GetConfig(context);
	std::lock_guard<std::mutex> guard(lock);
	if (pending_retry_spec) {
		pending_retry_spec->KeepChanges();
		pending_retry_spec.reset();
	}
	if (!result_collector_installed && config.get_result_collector) {
		if (retry_spec) {
			retry_spec->KeepChanges();
		}
		return;
	}
	pending_retry_spec = std::move(retry_spec);
	result_collector_installed = true;
	weak_ptr<CoordinatorState> weak_self = context.registered_state->Get<CoordinatorState>(STATE_KEY);
	config.get_result_collector = [weak_self, has_copy](ClientContext &ctx,
	                                                    PreparedStatementData &data) -> unique_ptr<PhysicalOperator> {
		unique_ptr<RetryExecutionSpec> retry_spec_local;
		if (auto self = weak_self.lock()) {
			retry_spec_local = self->TakePendingRetrySpec();
			self->RestoreResultCollector(ctx);
			if ((has_copy || data.statement_type == StatementType::COPY_STATEMENT) && data.properties.IsReadOnly()) {
				// Binder::BindCopyTo leaves modified_databases empty because COPY writes files rather than catalog
				// tables. Registering TEMP_CATALOG marks the statement non-read-only so ClientContext::AbortInternal
				// invalidates an explicit transaction when a streaming COPY is closed without reaching EOF, while
				// remaining permitted inside read-only and single-database transactions.
				auto &temp_catalog = Catalog::GetCatalog(ctx, TEMP_CATALOG);
				StatementProperties::ModificationInfo info;
				info.identity = {temp_catalog.GetOid(), temp_catalog.GetCatalogVersion(ctx)};
				data.properties.modified_databases.emplace(temp_catalog.GetName(), info);
			}
			self->BeginTrackedStatement(!data.properties.IsReadOnly());
		}
		if (retry_spec_local && data.physical_plan && retry_spec_local->physical_plan == data.physical_plan.get() &&
		    retry_spec_local->initial_attempt.root.get() == &data.physical_plan->Root()) {
			return CreateRetryResultCollector(ctx, data, std::move(*retry_spec_local));
		}
		return CreateDistributedResultSink(ctx, data);
	};
}

unique_ptr<RetryExecutionSpec> CoordinatorState::TakePendingRetrySpec() {
	std::lock_guard<std::mutex> guard(lock);
	return std::move(pending_retry_spec);
}

void CoordinatorState::RestoreResultCollector(ClientContext &context) {
	std::lock_guard<std::mutex> guard(lock);
	if (pending_retry_spec) {
		pending_retry_spec->KeepChanges();
		pending_retry_spec.reset();
	}
	if (!result_collector_installed) {
		return;
	}
	result_collector_installed = false;
	ClientConfig::GetConfig(context).get_result_collector = nullptr;
}

void CoordinatorState::BeginTrackedStatement(bool writes) {
	std::lock_guard<std::mutex> guard(lock);
	tracks_pipelines = true;
	statement_writes = writes;
}

void CoordinatorState::SetResultBuffer(weak_ptr<BufferedData> buffer) {
	std::lock_guard<std::mutex> guard(lock);
	result_buffer = std::move(buffer);
}

void CoordinatorState::SetCompletionCheck(weak_ptr<const CompletionCheck> check) {
	std::lock_guard<std::mutex> guard(lock);
	completion_check = std::move(check);
}

void CoordinatorState::OnRootPipelinesCombined(ClientContext &context) {
	auto &executor = Executor::Get(context);
	std::lock_guard<std::mutex> guard(lock);
	if (query && !executor.HasError()) {
		query->MarkPipelinesCompleted();
	}
}

void CoordinatorState::MarkPipelinesCompleted() {
	std::lock_guard<std::mutex> guard(lock);
	if (query) {
		query->MarkPipelinesCompleted();
	}
}

OpenExchange CoordinatorState::Open(ClientContext &context, const ExchangeSourceData &source) {
	return GetQuery(context, source.plan)->OpenInput(source.exchange);
}

void CoordinatorState::OnExchangeClose(ClientContext &context) {
	auto &executor = Executor::Get(context);
	const auto total = executor.GetTotalPipelines();
	const auto completed = executor.GetCompletedPipelines();
	if (total == 0 || executor.HasError()) {
		return;
	}
	shared_ptr<CoordinatorQuery> current_query;
	shared_ptr<const CompletionCheck> check;
	{
		std::lock_guard<std::mutex> guard(lock);
		current_query = query;
		check = completion_check.lock();
	}
	if (!current_query || current_query->PipelinesCompleted()) {
		return;
	}
	if (completed >= total || (!context.IsInterrupted() && check && (*check)(context, completed, total))) {
		current_query->MarkPipelinesCompleted();
	}
}

InsertionOrderPreservingMap<string> CoordinatorState::DescribeStages(uint32_t exchange) {
	shared_ptr<CoordinatorQuery> running;
	{
		std::lock_guard<std::mutex> guard(lock);
		running = query;
	}
	return running ? running->DescribeStages(exchange) : InsertionOrderPreservingMap<string>();
}

idx_t CoordinatorState::BeginCopyLocked(ClientContext &context, const string &directory,
                                        CopyOverwriteMode overwrite_mode, string file_tag, bool transactional,
                                        bool pre_prepare, bool create_parents, optional_idx copy_index,
                                        bool materialized_empty_directory) {
	if (directory.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_COPY_DIRECTORY",
		                    "COPY target directory cannot be empty");
	}
	auto resolved_directory = directory;
	if (!IsRemotePath(resolved_directory)) {
		LocalFileSystem local_fs;
		resolved_directory = local_fs.MakePathAbsolute(resolved_directory, ClientData::Get(context).file_opener);
	}
	for (idx_t i = 0; i < active_copies.size(); i++) {
		auto &existing = active_copies[i];
		const bool matches = (copy_index.IsValid() && existing.copy_index.IsValid())
		                         ? (existing.copy_index == copy_index)
		                         : (existing.directory_path == resolved_directory && existing.file_tag == file_tag);
		if (!matches) {
			continue;
		}
		if (pre_prepare) {
			return i;
		}
		if (existing.pre_prepared) {
			existing.pre_prepared = false;
			return i;
		}
	}
	auto &fs = FileSystem::GetFileSystem(context);
	PendingCopy pending;
	pending.directory_path = resolved_directory;
	pending.file_tag = std::move(file_tag);
	pending.copy_index = copy_index;
	pending.transactional = transactional;
	pending.pre_prepared = pre_prepare;
	pending.settings = TransportSettings::Read(*context.db);
	if (IsRemotePath(resolved_directory)) {
		DistributedPlan target_plan;
		target_plan.secret_targets.push_back({resolved_directory, string()});
		const auto dir_probe = DirectorySecretProbeUri(resolved_directory);
		if (dir_probe != resolved_directory) {
			target_plan.secret_targets.push_back({dir_probe, string()});
		}
		pending.serialized_secrets = CollectQuerySecrets(context, pending.settings, target_plan, string());
	}
	const bool existed_before = fs.DirectoryExists(resolved_directory);
	const bool owns_materialized_dir = existed_before && materialized_empty_directory &&
	                                   !IsRemotePath(resolved_directory) &&
	                                   IsEmptyLocalDirectory(fs, resolved_directory);
	if (overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE && existed_before) {
		// The names that Workers give to files are new, so the old files can stay until the new ones are complete.
		// Concurrent OVERWRITE statements targeting the same directory are not serialized.
		pending.replaced_files = ListAllFiles(fs, resolved_directory);
		overwrite_mode = CopyOverwriteMode::COPY_APPEND;
	}
	pending.created_directory = !existed_before || owns_materialized_dir;
	string created_parent_dir;
	if ((!existed_before || owns_materialized_dir) && !IsRemotePath(resolved_directory)) {
		pending.new_directory = TrimTrailingSeparators(resolved_directory);
		if (!existed_before && create_parents) {
			const auto parent = TrimTrailingSeparators(StringUtil::GetFilePath(pending.new_directory));
			if (!parent.empty() && parent != pending.new_directory && !IsFilesystemRoot(parent) &&
			    !fs.DirectoryExists(parent)) {
				auto highest_new = parent;
				for (auto cursor = TrimTrailingSeparators(StringUtil::GetFilePath(highest_new));
				     !cursor.empty() && cursor != highest_new && !IsFilesystemRoot(cursor) &&
				     !fs.DirectoryExists(cursor);
				     cursor = TrimTrailingSeparators(StringUtil::GetFilePath(highest_new))) {
					highest_new = std::move(cursor);
				}
				created_parent_dir = parent;
				pending.created_root_directory = std::move(highest_new);
			}
		}
	}
	pending.directory = make_uniq<CopyOutputLifecycle>(context);
	try {
		if (!created_parent_dir.empty()) {
			fs.CreateDirectoriesRecursive(created_parent_dir);
		}
		PhysicalCopyToFile::PrepareOutputDirectory(context, resolved_directory, overwrite_mode, *pending.directory);
	} catch (...) {
		if (!created_parent_dir.empty()) {
			RemoveEmptyAncestors(fs, created_parent_dir, pending.created_root_directory);
		}
		throw;
	}
	const idx_t copy_id = active_copies.size();
	active_copies.push_back(std::move(pending));
	return copy_id;
}

idx_t CoordinatorState::BeginCopy(ClientContext &context, const string &directory, CopyOverwriteMode overwrite_mode,
                                  string file_tag, bool transactional) {
	std::lock_guard<std::mutex> guard(lock);
	return BeginCopyLocked(context, directory, overwrite_mode, std::move(file_tag), transactional,
	                       /*pre_prepare=*/false);
}

idx_t CoordinatorState::BeginCopyForPlan(ClientContext &context, const shared_ptr<const DistributedPlan> &plan,
                                         idx_t copy_index) {
	std::unique_lock<std::mutex> guard(lock);
	const auto effective_plan = EnsureMaterializedPlan(context, plan, guard);
	if (query_start_error_plan == plan && query_start_error.HasError()) {
		query_start_error.Throw();
	}
	if (copy_index >= effective_plan->copy_targets.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_COPY_INDEX",
		                    "distributed COPY index is out of range");
	}
	const auto &target = effective_plan->copy_targets[copy_index];
	try {
		return BeginCopyLocked(context, target.directory, target.overwrite_mode, target.file_tag, target.transactional,
		                       /*pre_prepare=*/false, target.create_parents, copy_index,
		                       target.materialized_empty_directory);
	} catch (const std::exception &ex) {
		query_start_error_plan = plan;
		query_start_error = ErrorData(ex);
		throw;
	}
}

void CoordinatorState::ValidateCopyFiles(idx_t copy_id, const vector<string> &written_files) {
	constexpr idx_t MAX_REPORTED_PATH_BYTES = 4096;
	std::lock_guard<std::mutex> guard(lock);
	if (copy_id >= active_copies.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
		                    "worker reported files for an unknown COPY target");
	}
	const auto &copy = active_copies[copy_id];
	for (const auto &path : written_files) {
		if (path.size() > MAX_REPORTED_PATH_BYTES || !MatchesCopyTarget(path, copy.directory_path, copy.file_tag)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "worker reported COPY output '" + path +
			                        "' outside target directory or missing query tag");
		}
	}
}

void CoordinatorState::MarkCopyProduced(idx_t copy_id, vector<string> written_files) {
	std::lock_guard<std::mutex> guard(lock);
	if (copy_id >= active_copies.size()) {
		return;
	}
	auto &copy = active_copies[copy_id];
	copy.produced = true;
	copy.created_files.insert(copy.created_files.end(), written_files.begin(), written_files.end());
}

void CoordinatorState::CommitPending(ClientContext &context, PendingCopy &pending) {
	if (pending.directory) {
		pending.directory->MarkSuccessful();
		pending.directory.reset();
	}
	pending.created_files.clear();
	pending.file_tag.clear();
	if (!pending.replaced_files.empty()) {
		auto to_remove = std::move(pending.replaced_files);
		pending.replaced_files.clear();
		// Post-commit cleanup of replaced OVERWRITE files must never throw out of TransactionCommit/QueryEnd,
		// because the transaction has already committed and throwing would skip remaining hooks and Finalize().
		try {
			RunWithRemoteSecrets(context, pending.settings, pending.serialized_secrets, pending.directory_path,
			                     [&](FileSystem &fs) {
				                     try {
					                     fs.RemoveFiles(to_remove);
				                     } catch (const std::exception &) {
					                     for (const auto &file : to_remove) {
						                     try {
							                     fs.TryRemoveFile(file);
						                     } catch (const std::exception &) {
						                     }
					                     }
				                     }
			                     });
		} catch (const std::exception &) {
		}
	}
}

void CoordinatorState::DiscardPending(ClientContext &context, PendingCopy &pending) {
	const bool remote_dir = IsRemotePath(pending.directory_path);
	try {
		RunWithRemoteSecrets(
		    context, pending.settings, pending.serialized_secrets, pending.directory_path, [&](FileSystem &fs) {
			    DeleteOrphanedCopyFiles(fs, pending.directory_path, pending.file_tag, pending.new_directory,
			                            pending.created_files);
			    if (pending.created_directory) {
				    RemoveEmptyDirectoriesBottomUp(fs, pending.directory_path, pending.created_files);
			    }
			    if (!remote_dir && !pending.created_root_directory.empty()) {
				    RemoveEmptyAncestors(fs, StringUtil::GetFilePath(TrimTrailingSeparators(pending.directory_path)),
				                         pending.created_root_directory);
			    }
		    });
	} catch (const std::exception &) {
	}
	if (remote_dir && pending.directory) {
		// Remote directory cleanup already ran under RunWithRemoteSecrets above; prevent ~CopyOutputLifecycle() from
		// touching FileSystem::GetFileSystem(context) outside an active transaction.
		pending.directory->MarkSuccessful();
	}
	pending.directory.reset();
	pending.replaced_files.clear();
	pending.created_files.clear();
}

void CoordinatorState::CommitAllPending(ClientContext &context, bool include_transactional) {
	vector<PendingCopy> to_commit;
	vector<PendingCopy> remaining;
	for (auto &pending : pending_commits) {
		if (!include_transactional && pending.transactional) {
			remaining.push_back(std::move(pending));
		} else {
			to_commit.push_back(std::move(pending));
		}
	}
	pending_commits = std::move(remaining);
	for (auto &pending : to_commit) {
		CommitPending(context, pending);
	}
}

void CoordinatorState::DiscardAllPending(ClientContext &context) {
	auto to_discard = std::move(pending_commits);
	pending_commits.clear();
	// Discard in reverse (LIFO) order so later statements delete files/subdirectories inside a directory created by
	// an earlier statement before the creator removes that directory.
	for (auto it = to_discard.rbegin(); it != to_discard.rend(); ++it) {
		DiscardPending(context, *it);
	}
}

void CoordinatorState::DiscardCurrentQueryPending(ClientContext &context) {
	vector<PendingCopy> to_discard;
	vector<PendingCopy> remaining;
	for (auto &pending : pending_commits) {
		if (pending.from_current_query) {
			to_discard.push_back(std::move(pending));
		} else {
			remaining.push_back(std::move(pending));
		}
	}
	pending_commits = std::move(remaining);
	for (auto it = to_discard.rbegin(); it != to_discard.rend(); ++it) {
		DiscardPending(context, *it);
	}
}

void CoordinatorState::StatementBegin(ClientContext &context) {
	RestoreResultCollector(context);
	shared_ptr<CoordinatorQuery> previous_query;
	{
		std::lock_guard<std::mutex> guard(lock);
		previous_query = std::move(pending_outcome_query);
		pending_outcome_writes = false;
		tracks_pipelines = false;
		statement_writes = false;
	}
	if (previous_query) {
		previous_query->RecordEnd(/*interrupted=*/false, nullptr);
	}
	// A prior statement in a multi-statement query finished without error; commit its non-transactional COPY outputs.
	CommitAllPending(context, /*include_transactional=*/false);
}

void CoordinatorState::StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	RestoreResultCollector(context);
	shared_ptr<CoordinatorQuery> ended;
	vector<PendingCopy> copies;
	weak_ptr<BufferedData> ended_buffer;
	bool tracked = false;
	bool writes = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		ended = std::move(query);
		query = nullptr;
		attempt_suppress_check = nullptr;
		active_plan_key.reset();
		materialized_plan.reset();
		materialization_error = ErrorData();
		query_start_error_plan.reset();
		query_start_error = ErrorData();
		copies = std::move(active_copies);
		active_copies.clear();
		ended_buffer = std::move(result_buffer);
		result_buffer.reset();
		completion_check.reset();
		tracked = tracks_pipelines;
		tracks_pipelines = false;
		writes = statement_writes;
		statement_writes = false;
	}
	bool interrupted = false;
	if (ended) {
		bool has_unread = false;
		if (auto buf = ended_buffer.lock()) {
			has_unread =
			    buf->Lifetime() == ResultLifetime::DRAINING && (buf->HasObservableUnit() || buf->HasBlockedSink());
		}
		interrupted = context.IsInterrupted() || (tracked && !ended->PipelinesCompleted()) || has_unread;
	}
	const bool discard = (error && error->HasError()) || interrupted;
	if (ended && discard) {
		ended->RecordEnd(interrupted, error);
	}
	bool has_pending_copy = false;
	if (!copies.empty()) {
		vector<string> worker_files;
		vector<string> query_secrets;
		const bool discard_all =
		    discard || std::all_of(copies.begin(), copies.end(), [](const PendingCopy &c) { return !c.produced; });
		if (ended) {
			query_secrets = ended->SerializedSecrets();
			if (discard_all) {
				// Only ask Workers to sweep all their written files when every target in this query is being discarded;
				// on partial discard, the Coordinator removes only the unproduced target(s) below.
				for (const auto &copy : copies) {
					ended->DiscardFiles(copy.directory_path, copy.file_tag, copy.new_directory);
				}
			}
			// Stop Workers and join receiver threads before capturing CreatedFiles() so late FILE_CREATED notices from
			// failing Workers are included before CoordinatorState sweeps stragglers or commits.
			ended->Stop();
			worker_files = ended->CreatedFiles();
		}
		// Assign each Worker-reported path to the single most-specific matching copy target (preferring tagged matches
		// and longest directory prefix) so nested target directories never cross-contaminate created_files.
		for (const auto &path : worker_files) {
			optional_idx best_idx;
			bool best_tagged = false;
			idx_t best_dir_len = 0;
			for (idx_t i = 0; i < copies.size(); i++) {
				const auto &copy = copies[i];
				if (!MatchesCopyTarget(path, copy.directory_path, copy.file_tag)) {
					continue;
				}
				const bool tagged = !copy.file_tag.empty();
				const idx_t dir_len =
				    TrimTrailingSeparators(Path::FromString(SplitUriPathAndQuery(copy.directory_path).first).ToString())
				        .size();
				if (!best_idx.IsValid() || (tagged && !best_tagged) ||
				    (tagged == best_tagged && dir_len > best_dir_len)) {
					best_idx = i;
					best_tagged = tagged;
					best_dir_len = dir_len;
				}
			}
			if (best_idx.IsValid()) {
				copies[best_idx.GetIndex()].created_files.push_back(path);
			}
		}
		vector<PendingCopy> copies_to_discard;
		for (auto &copy : copies) {
			if (copy.serialized_secrets.empty() && !query_secrets.empty()) {
				copy.serialized_secrets = query_secrets;
			}
			if (discard || !copy.produced) {
				copies_to_discard.push_back(std::move(copy));
				continue;
			}
			pending_commits.push_back(std::move(copy));
			has_pending_copy = true;
		}
		// Discard in reverse (LIFO) order so later targets remove subdirectories inside an ancestor created by an
		// earlier target before the earlier target removes that ancestor.
		for (auto it = copies_to_discard.rbegin(); it != copies_to_discard.rend(); ++it) {
			DiscardPending(context, *it);
		}
		if (ended && discard_all) {
			// StatementEnd already swept every COPY target above; skip a redundant sweep inside ~CoordinatorQuery().
			ended->ClearDiscardCopies();
		}
	}
	if (ended) {
		// Release Worker slots and running_queries immediately before autocommit/rollback hooks run.
		ended->Stop();
		if (!discard) {
			// Defer recording success until TransactionRollback/QueryEnd confirms writes were not rolled back or
			// invalidated.
			std::lock_guard<std::mutex> guard(lock);
			pending_outcome_query = std::move(ended);
			pending_outcome_writes = writes || has_pending_copy;
		}
	}
}

void CoordinatorState::QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	shared_ptr<CoordinatorQuery> pending_query;
	{
		std::lock_guard<std::mutex> guard(lock);
		pending_query = std::move(pending_outcome_query);
		pending_outcome_writes = false;
	}
	// An abandoned streaming query inside an explicit transaction invalidates the transaction while passing
	// error == nullptr to QueryEnd; check transaction validity unconditionally before committing.
	const bool has_active_tx = context.transaction.HasActiveTransaction();
	const bool tx_invalidated = has_active_tx && ValidChecker::IsInvalidated(context.transaction.ActiveTransaction());
	if (error || tx_invalidated) {
		// Preserve pending transactional COPYs from earlier statements when the error did not invalidate the active
		// transaction (e.g., SYNTACTIC_ERRORS_DO_NOT_INVALIDATE).
		if (!has_active_tx || tx_invalidated) {
			DiscardAllPending(context);
		} else {
			DiscardCurrentQueryPending(context);
		}
		if (pending_query) {
			pending_query->RecordEnd(/*interrupted=*/tx_invalidated, error);
		}
		return;
	}
	const bool include_transactional = !has_active_tx;
	CommitAllPending(context, include_transactional);
	for (auto &pending : pending_commits) {
		pending.from_current_query = false;
	}
	if (pending_query) {
		pending_query->RecordEnd(/*interrupted=*/false, nullptr);
	}
}

void CoordinatorState::TransactionCommit(MetaTransaction &, ClientContext &context) {
	CommitAllPending(context, /*include_transactional=*/true);
}

void CoordinatorState::TransactionRollback(MetaTransaction &transaction, ClientContext &context,
                                           optional_ptr<ErrorData> error) {
	RestoreResultCollector(context);
	const bool has_error = error && error->HasError();
	const bool discarded_copies = !pending_commits.empty();
	DiscardAllPending(context);
	shared_ptr<CoordinatorQuery> pending_query;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (pending_outcome_query &&
		    (has_error || pending_outcome_writes || discarded_copies || transaction.ModifiedDatabase())) {
			pending_query = std::move(pending_outcome_query);
			pending_outcome_writes = false;
		}
	}
	if (pending_query) {
		pending_query->RecordEnd(/*interrupted=*/!has_error, error);
	}
}

} // namespace duckskein
} // namespace duckdb
