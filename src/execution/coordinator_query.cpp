#include "duckskein/execution/coordinator_query.hpp"

#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/worker_connection.hpp"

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
	auto uri = QuerySettings::Read(context).exchange_spool_uri;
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

idx_t Sum(const vector<idx_t> &rows) {
	return std::accumulate(rows.begin(), rows.end(), idx_t(0));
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
		if (IsPathWithinDirectory(path, copy_directory)) {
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
} // namespace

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
      fs(FileSystem::GetFileSystem(*context.db)),
      spool_directory(CreateSpoolDirectory(context, FileSystem::GetFileSystem(context), *plan, query_id)),
      new_directory(std::move(new_directory_p)),
      serialized_secrets(CollectQuerySecrets(context, settings, *plan, spool_directory)),
      spool_session(MaybeCreateSpoolSession(*context.db, settings, spool_directory, serialized_secrets)),
      exchanges(*context.db, plan->Coordinator(), plan->Coordinator() + 1, plan->exchanges, exchange_credit_bytes,
                spool_directory, spool_session ? optional_ptr<FileSystem>(spool_session->GetFileSystem()) : nullptr,
                exchange_compression),
      running_queries(RunningQueries::Get(*context.db)), db(*context.db), stopped_workers(plan->workers.size(), true),
      statistics(plan->stages.size()), filters(plan->filters.size()) {
}

void CoordinatorQuery::Start(ClientContext &context) {
	running_queries->Add(context, query_id, plan->cluster_name);
	std::lock_guard<std::mutex> guard(lock);
	for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
		threads.emplace_back([this, worker]() { ServeWorker(worker); });
		stopped_workers[worker] = false;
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
		StopQueryMessage stop;
		stop.discard_files = discard_files;
		const auto message = EncodeMessage(stop);
		for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
			exchanges.GetLink(worker).Send(MessageType::STOP_QUERY, message);
		}
		changed.wait_for(guard, std::chrono::milliseconds(STOP_TIMEOUT_MS), [this]() {
			return std::find(stopped_workers.begin(), stopped_workers.end(), false) == stopped_workers.end();
		});
		// Whoever has not replied by now is busy, not lost.
		std::fill(stopped_workers.begin(), stopped_workers.end(), true);
	}
	for (idx_t worker = 0; worker < plan->workers.size(); worker++) {
		exchanges.GetLink(worker).Close();
	}
	for (auto &thread : threads) {
		thread.join();
	}
}

CoordinatorQuery::~CoordinatorQuery() {
	Stop();
	if (discard_files) {
		// Workers have deleted their files, except for those that are lost. Clean up any partial files reported by
		// Workers or matching each COPY's unique tag.
		for (const auto &copy : discard_copies) {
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

void CoordinatorQuery::ServeWorker(idx_t worker) {
	const auto &endpoint = plan->workers[worker];
	ErrorData error;
	try {
		auto connection =
		    ConnectToWorker(endpoint, settings, MessageType::START_QUERY, *EncodeMessage(CreateStartMessage(worker)));
		error = RunWorkerLink(exchanges.GetLink(worker), std::move(connection), endpoint,
		                      [&](MessageType type, AllocatedData payload) {
			                      try {
				                      HandleMessage(worker, type, std::move(payload));
			                      } catch (const std::exception &ex) {
				                      // The Worker still has to stop, and to report the files that it has written.
				                      Fail(ErrorData(ex));
			                      }
		                      });
	} catch (const std::exception &ex) {
		error = ErrorData(ex);
	}
	Fail(error);
	const bool unreachable = IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_LOST) ||
	                         IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE);
	if (unreachable && !HasStopped(worker)) {
		// Only this node's own connection counts. That another Worker has lost this one says nothing about either.
		ClusterManager::Get(db)->MarkUnavailable(endpoint);
	}
	SetStopped(worker);
}

bool CoordinatorQuery::HasStopped(idx_t worker) {
	std::lock_guard<std::mutex> guard(lock);
	return stopped_workers[worker];
}

void CoordinatorQuery::SetStopped(idx_t worker) {
	{
		std::lock_guard<std::mutex> guard(lock);
		stopped_workers[worker] = true;
	}
	changed.notify_all();
}

void CoordinatorQuery::Fail(const ErrorData &error) {
	{
		std::lock_guard<std::mutex> guard(lock);
		// Whatever comes later is a consequence of the first error, or of the end of the query.
		if (failed || stopping) {
			return;
		}
		failed = true;
	}
	exchanges.Fail(error);
	changed.notify_all();
}

void CoordinatorQuery::HandleMessage(idx_t worker, MessageType type, AllocatedData payload) {
	switch (type) {
	case MessageType::QUERY_READY: {
		std::lock_guard<std::mutex> guard(lock);
		ready_workers++;
		if (ready_workers == plan->workers.size()) {
			for (idx_t i = 0; i < plan->workers.size(); i++) {
				exchanges.GetLink(i).Send(MessageType::RUN_QUERY);
			}
		}
		break;
	}
	case MessageType::RUNTIME_FILTER:
		AddFilterKeys(worker, DecodeMessage<RuntimeFilterMessage>(payload, db));
		break;
	case MessageType::STAGE_FINISHED:
		AddStatistics(DecodeMessage<StageFinishedMessage>(payload));
		break;
	case MessageType::QUERY_FAILED:
		Fail(DecodeMessage<QueryFailedMessage>(payload).error);
		break;
	case MessageType::QUERY_STOPPED:
		SetStopped(worker);
		break;
	case MessageType::FILE_CREATED: {
		auto created = DecodeMessage<FileCreatedMessage>(payload);
		std::lock_guard<std::mutex> guard(lock);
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

void CoordinatorQuery::FinishStage(uint32_t stage) {
	auto &output = *exchanges.GetOutput(stage);
	output.Finish();
	AddStatistics({stage, output.RowsSent(), output.BytesSent()});
}

void CoordinatorQuery::AddStatistics(const StageFinishedMessage &finished) {
	std::lock_guard<std::mutex> guard(lock);
	auto &stage = statistics.at(finished.stage);
	stage.finished_participants++;
	stage.rows.resize(MaxValue(stage.rows.size(), finished.rows.size()));
	for (idx_t consumer = 0; consumer < finished.rows.size(); consumer++) {
		stage.rows[consumer] += finished.rows[consumer];
	}
	stage.most_rows_sent = MaxValue(stage.most_rows_sent, Sum(finished.rows));
	stage.bytes += finished.bytes;
	changed.notify_all();
	const auto &exchange = plan->exchanges[finished.stage];
	if (exchange.spooled && HasFinished(finished.stage)) {
		// All files are complete now.
		auto end = make_shared_ptr<MemoryStream>();
		end->Write(finished.stage);
		SendToWorkers(exchange.consumers, MessageType::EXCHANGE_END, std::move(end));
	}
}

// Must hold the lock.
bool CoordinatorQuery::HasFinished(uint32_t stage) const {
	return statistics[stage].finished_participants == plan->stages[stage].participants.size();
}

void CoordinatorQuery::SendToWorkers(const vector<idx_t> &participants, MessageType type,
                                     const shared_ptr<const MemoryStream> &payload) {
	for (const auto participant : participants) {
		if (participant != plan->Coordinator()) {
			exchanges.GetLink(participant).Send(type, payload);
		}
	}
}

void CoordinatorQuery::AddFilterKeys(idx_t participant, RuntimeFilterMessage contribution) {
	const auto &filter = plan->filters.at(contribution.id);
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
	guard.lock();
	state.description = std::move(description);
	guard.unlock();
	const auto message = EncodeMessage(contribution, BufferAllocator::Get(db));
	std::set<uint32_t> stages;
	for (const auto &target : filter.targets) {
		stages.insert(target.stage);
	}
	std::set<idx_t> receivers;
	for (const auto stage : stages) {
		receivers.insert(plan->stages[stage].participants.begin(), plan->stages[stage].participants.end());
	}
	SendToWorkers(vector<idx_t>(receivers.begin(), receivers.end()), MessageType::RUNTIME_FILTER, message);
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

shared_ptr<CoordinatorState> CoordinatorState::Get(ClientContext &context) {
	return context.registered_state->GetOrCreate<CoordinatorState>(STATE_KEY);
}

shared_ptr<CoordinatorQuery> CoordinatorState::GetQuery(ClientContext &context,
                                                        const shared_ptr<const DistributedPlan> &plan) {
	std::lock_guard<std::mutex> guard(lock);
	if (!query) {
		string copy_new_dir;
		if (!plan->copy_directory.empty()) {
			const auto copy_id = BeginCopyLocked(context, plan->copy_directory, plan->copy_overwrite_mode,
			                                     plan->copy_file_tag, plan->copy_transactional, /*pre_prepare=*/true);
			copy_new_dir = active_copies[copy_id].new_directory;
		}
		// If it cannot start, its end stops the Workers that it has reached.
		const auto started = make_shared_ptr<CoordinatorQuery>(context, plan, std::move(copy_new_dir));
		started->Start(context);
		query = started;
	}
	return query;
}

OpenExchange CoordinatorState::Open(ClientContext &context, const ExchangeSourceData &source) {
	return GetQuery(context, source.plan)->OpenInput(source.exchange);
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
                                        bool pre_prepare) {
	auto resolved_directory = directory;
	if (!IsRemotePath(resolved_directory)) {
		LocalFileSystem local_fs;
		resolved_directory = local_fs.MakePathAbsolute(resolved_directory, ClientData::Get(context).file_opener);
	}
	for (idx_t i = 0; i < active_copies.size(); i++) {
		auto &existing = active_copies[i];
		if (existing.directory_path != resolved_directory || existing.file_tag != file_tag) {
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
	if (overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE && existed_before) {
		// The names that Workers give to files are new, so the old files can stay until the new ones are complete.
		// Concurrent OVERWRITE statements targeting the same directory are not serialized.
		pending.replaced_files = ListAllFiles(fs, resolved_directory);
		overwrite_mode = CopyOverwriteMode::COPY_APPEND;
	}
	pending.created_directory = !existed_before;
	if (!existed_before && !IsRemotePath(resolved_directory)) {
		pending.new_directory = resolved_directory;
		while (pending.new_directory.size() > 1 &&
		       (pending.new_directory.back() == '/' || pending.new_directory.back() == '\\')) {
			pending.new_directory.pop_back();
		}
	}
	pending.directory = make_uniq<CopyOutputLifecycle>(context);
	PhysicalCopyToFile::PrepareOutputDirectory(context, resolved_directory, overwrite_mode, *pending.directory);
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
		RunWithRemoteSecrets(context, pending.settings, pending.serialized_secrets, pending.directory_path,
		                     [&](FileSystem &fs) {
			                     DeleteOrphanedCopyFiles(fs, pending.directory_path, pending.file_tag,
			                                             pending.new_directory, pending.created_files);
			                     if (pending.created_directory) {
				                     RemoveEmptyDirectoriesBottomUp(fs, pending.directory_path, pending.created_files);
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
	// A prior statement in a multi-statement query finished without error; commit its non-transactional COPY outputs.
	CommitAllPending(context, /*include_transactional=*/false);
}

void CoordinatorState::StatementEnd(ClientContext &context, optional_ptr<ErrorData> error) {
	shared_ptr<CoordinatorQuery> ended;
	vector<PendingCopy> copies;
	{
		std::lock_guard<std::mutex> guard(lock);
		ended = std::move(query);
		query = nullptr;
		copies = std::move(active_copies);
		active_copies.clear();
	}
	if (copies.empty()) {
		ended.reset();
		return;
	}
	vector<string> worker_files;
	vector<string> query_secrets;
	if (ended) {
		query_secrets = ended->SerializedSecrets();
		for (const auto &copy : copies) {
			if (error || !copy.produced) {
				ended->DiscardFiles(copy.directory_path, copy.file_tag, copy.new_directory);
			}
		}
		// Stop Workers and join receiver threads before capturing CreatedFiles() so late FILE_CREATED notices from
		// failing Workers are included before CoordinatorState sweeps stragglers or commits.
		ended->Stop();
		worker_files = ended->CreatedFiles();
	}
	ended.reset();
	for (auto &copy : copies) {
		if (copy.serialized_secrets.empty() && !query_secrets.empty()) {
			copy.serialized_secrets = query_secrets;
		}
		for (const auto &path : worker_files) {
			if (IsPathWithinDirectory(path, copy.directory_path)) {
				copy.created_files.push_back(path);
			}
		}
		if (error || !copy.produced) {
			DiscardPending(context, copy);
			continue;
		}
		pending_commits.push_back(std::move(copy));
	}
}

void CoordinatorState::QueryEnd(ClientContext &context, optional_ptr<ErrorData> error) {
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
		return;
	}
	const bool include_transactional = !has_active_tx;
	CommitAllPending(context, include_transactional);
	for (auto &pending : pending_commits) {
		pending.from_current_query = false;
	}
}

void CoordinatorState::TransactionCommit(MetaTransaction &, ClientContext &context) {
	CommitAllPending(context, /*include_transactional=*/true);
}

void CoordinatorState::TransactionRollback(MetaTransaction &, ClientContext &context, optional_ptr<ErrorData>) {
	DiscardAllPending(context);
}

} // namespace duckskein
} // namespace duckdb
