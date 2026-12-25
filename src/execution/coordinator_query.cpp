#include "duckskein/execution/coordinator_query.hpp"

#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database.hpp"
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
constexpr idx_t MAX_HALO_TOTAL_CHUNKS = 65536;
constexpr idx_t MAX_HALO_TOTAL_BYTES = 2ULL * 1024ULL * 1024ULL * 1024ULL;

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

vector<unique_ptr<DataChunk>> DecodeHaloChunks(const vector<string> &chunks, const vector<LogicalType> &types,
                                               Allocator &allocator) {
	vector<unique_ptr<DataChunk>> out;
	out.reserve(chunks.size());
	for (const auto &bytes : chunks) {
		auto decoded = make_uniq<DataChunk>();
		ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(), types, *decoded, allocator);
		if (decoded->size() > 0) {
			out.push_back(std::move(decoded));
		}
	}
	return out;
}

void AppendHaloChunks(vector<unique_ptr<DataChunk>> &chunks, const vector<LogicalType> &types, BufferManager &bm,
                      unique_ptr<ColumnDataCollection> &dest, ColumnDataAppendState &append_state) {
	if (chunks.empty()) {
		return;
	}
	if (!dest) {
		dest = make_uniq<ColumnDataCollection>(bm, types);
		dest->InitializeAppend(append_state);
	}
	for (auto &chunk : chunks) {
		dest->Append(append_state, *chunk);
	}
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

} // namespace

CoordinatorQuery::CoordinatorQuery(ClientContext &context, shared_ptr<const DistributedPlan> plan_p,
                                   string new_directory_p)
    : plan(std::move(plan_p)), query_id(UUID::ToString(UUID::GenerateRandomUUID())),
      settings(TransportSettings::Read(*context.db)), session(SessionSemanticsManifest::CaptureFromContext(context)),
      transaction_start(MetaTransaction::Get(context).start_timestamp),
      exchange_credit_bytes(GetExchangeCredit(context)), fs(FileSystem::GetFileSystem(*context.db)),
      spool_directory(CreateSpoolDirectory(context, fs, *plan, query_id)), new_directory(std::move(new_directory_p)),
      exchanges(*context.db, plan->Coordinator(), plan->Coordinator() + 1, plan->exchanges, exchange_credit_bytes,
                spool_directory),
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

CoordinatorQuery::~CoordinatorQuery() {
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
	if (discard_files) {
		// Workers have deleted their files, except for those that are lost.
		DeleteCopiedFiles(fs, created_files, new_directory);
	}
	if (!spool_directory.empty()) {
		try {
			fs.RemoveDirectory(spool_directory);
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
	case MessageType::WINDOW_HALO_INFO:
		HandleWindowHaloInfo(worker, DecodeMessage<WindowHaloInfoMessage>(payload, db));
		break;
	case MessageType::WINDOW_HALO_SLICE:
		HandleWindowHaloSlice(worker, DecodeMessage<WindowHaloSliceMessage>(payload, db));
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
		if (frame_chunks > MAX_HALO_TOTAL_CHUNKS - state.accumulated_chunks ||
		    frame_bytes > max_bytes - state.accumulated_bytes) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "accumulated window halo info exceeds limit");
		}
		state.accumulated_chunks += frame_chunks;
		state.accumulated_bytes += frame_bytes;
	}
	auto decoded_head = DecodeHaloChunks(msg.info.head_chunks, exchange.window_halo.input_types, allocator);
	auto decoded_tail = DecodeHaloChunks(msg.info.tail_chunks, exchange.window_halo.input_types, allocator);
	msg.info.head_chunks.clear();
	msg.info.tail_chunks.clear();

	const idx_t max_head_rows = MaxValue(exchange.window_halo.rows_following, exchange.window_halo.global_first_rows);
	const idx_t max_tail_rows = MaxValue(exchange.window_halo.rows_preceding, exchange.window_halo.global_last_rows);
	auto &bm = BufferManager::GetBufferManager(db);

	vector<idx_t> ready_row_counts;
	vector<unique_ptr<ColumnDataCollection>> ready_heads;
	vector<unique_ptr<ColumnDataCollection>> ready_tails;
	bool send_deliveries = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		auto &state = window_halo_states[msg.stage];
		auto &incoming = state.incoming_infos[producer_idx];
		AppendHaloChunks(decoded_head, exchange.window_halo.input_types, bm, incoming.head, incoming.head_append);
		AppendHaloChunks(decoded_tail, exchange.window_halo.input_types, bm, incoming.tail, incoming.tail_append);
		if ((incoming.head && incoming.head->Count() > max_head_rows) ||
		    (incoming.tail && incoming.tail->Count() > max_tail_rows)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "window halo info row count exceeds specification");
		}
		if (!msg.has_more) {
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
	}
	decoded_head.clear();
	decoded_tail.clear();
	if (send_deliveries) {
		for (idx_t p = 0; p < producer_count; p++) {
			const auto participant = exchange.producers[p];
			if (participant != plan->Coordinator()) {
				auto delivery = ComputeRowHaloDelivery(exchange.window_halo, p, ready_row_counts, ready_heads,
				                                       ready_tails, allocator);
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
		if (frame_chunks > MAX_HALO_TOTAL_CHUNKS - state.accumulated_chunks ||
		    frame_bytes > max_bytes - state.accumulated_bytes) {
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
		if (!plan->copy_directory.empty()) {
			BeginCopyLocked(context, plan->copy_directory, plan->copy_overwrite_mode);
		}
		// If it cannot start, its end stops the Workers that it has reached.
		const auto started = make_shared_ptr<CoordinatorQuery>(context, plan, new_directory);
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

void CoordinatorState::BeginCopyLocked(ClientContext &context, const string &directory,
                                       CopyOverwriteMode overwrite_mode) {
	if (copy_output) {
		return;
	}
	auto &fs = FileSystem::GetFileSystem(context);
	replaced_files.clear();
	const bool exists = fs.DirectoryExists(directory);
	if (overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE && exists) {
		// The names that Workers give to files are new, so the old files can stay until the new ones are complete.
		// Concurrent OVERWRITE statements targeting the same directory are not serialized.
		replaced_files = ListAllFiles(fs, directory);
		overwrite_mode = CopyOverwriteMode::COPY_APPEND;
	}
	new_directory = exists ? string() : directory;
	while (new_directory.size() > 1 && (new_directory.back() == '/' || new_directory.back() == '\\')) {
		new_directory.pop_back();
	}
	auto lifecycle = make_uniq<CopyOutputLifecycle>(context);
	PhysicalCopyToFile::PrepareOutputDirectory(context, directory, overwrite_mode, *lifecycle);
	copy_output = std::move(lifecycle);
}

void CoordinatorState::BeginCopy(ClientContext &context, const string &directory, CopyOverwriteMode overwrite_mode) {
	std::lock_guard<std::mutex> guard(lock);
	BeginCopyLocked(context, directory, overwrite_mode);
}

void CoordinatorState::CommitCopy(ClientContext &context) {
	vector<string> to_remove;
	{
		std::lock_guard<std::mutex> guard(lock);
		copy_output->MarkSuccessful();
		copy_output.reset();
		to_remove = std::move(replaced_files);
		replaced_files.clear();
	}
	FileSystem::GetFileSystem(context).RemoveFiles(to_remove);
}

void CoordinatorState::StatementEnd(ClientContext &) {
	shared_ptr<CoordinatorQuery> ended;
	unique_ptr<CopyOutputLifecycle> uncommitted;
	{
		std::lock_guard<std::mutex> guard(lock);
		ended = std::move(query);
		query = nullptr;
		uncommitted = std::move(copy_output);
		new_directory.clear();
		replaced_files.clear();
	}
	if (ended && uncommitted) {
		ended->DiscardFiles();
	}
	// The files are deleted before the directory goes.
	ended.reset();
	uncommitted.reset();
}

} // namespace duckskein
} // namespace duckdb
