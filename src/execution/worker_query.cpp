#include "duckskein/execution/worker_query.hpp"

#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/parser/statement/logical_plan_statement.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_sink.hpp"
#include "duckskein/exchange/join_key_tap.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/execution/adaptive_partial_aggregate.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/execution/worker_connection.hpp"
#include "duckskein/network/connection_pool.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"

#include <chrono>

namespace duckdb {
namespace duckskein {

namespace {

// Gives the exchange sources of a stage their rows.
class WorkerExchangeProvider : public ExchangeProvider {
public:
	explicit WorkerExchangeProvider(const QueryExchanges &exchanges_p) : exchanges(exchanges_p) {
	}
	OpenExchange Open(ClientContext &, const ExchangeSourceData &source) override {
		const auto &exchange = exchanges.Get(source.exchange);
		if (source.types != exchange.types) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "exchange source column types do not match exchange descriptor");
		}
		return exchanges.OpenInput(source.exchange);
	}

private:
	const QueryExchanges &exchanges;
};

constexpr idx_t MAX_HALO_SLICE_BATCH_BYTES = 16ULL * 1024ULL * 1024ULL;

idx_t SumHaloChunkBytes(const vector<string> &chunks) {
	idx_t total = 0;
	for (const auto &c : chunks) {
		total += c.size();
	}
	return total;
}

void AppendHaloChunk(DataChunk &chunk, const vector<LogicalType> &types, BufferManager &buffer_manager,
                     unique_ptr<ColumnDataCollection> &out, ColumnDataAppendState &append_state) {
	if (chunk.size() == 0) {
		return;
	}
	if (!out) {
		out = make_uniq<ColumnDataCollection>(buffer_manager, types);
		out->InitializeAppend(append_state);
	}
	out->Append(append_state, chunk);
	chunk.Destroy();
}

// Stands for a stage while DuckDB plans a statement. Instead of having a physical plan created, it restores the one
// that the Coordinator has sent.
class LogicalStage : public LogicalExtensionOperator {
public:
	using restore_plan_t = std::function<PhysicalOperator &(PhysicalPlan &plan)>;

	LogicalStage(vector<LogicalType> stage_types_p, restore_plan_t restore_plan_p)
	    : stage_types(std::move(stage_types_p)), restore_plan(std::move(restore_plan_p)) {
		ResolveOperatorTypes();
	}

	string GetName() const override {
		return "DUCKSKEIN_STAGE";
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(TableIndex(0), stage_types.size());
	}
	bool SupportSerialization() const override {
		return false;
	}

	PhysicalOperator &CreatePlan(ClientContext &, PhysicalPlanGenerator &planner) override {
		auto &root = restore_plan(planner.PlanRef());
		// The planner gives the estimate of the logical operator to the physical one.
		estimated_cardinality = root.estimated_cardinality;
		return root;
	}

protected:
	void ResolveTypes() override {
		types = stage_types;
	}

private:
	const vector<LogicalType> stage_types;
	const restore_plan_t restore_plan;
};

// Reports every file that a COPY is about to create.
class CopyListener : public ClientContextState {
public:
	using listener_t = std::function<void(const string &path)>;

	static void Attach(ClientContext &context, PhysicalCopyToFile &copy, listener_t on_create) {
		auto listener = make_shared_ptr<CopyListener>();
		listener->create_file = copy.function.copy_to_initialize_global;
		listener->on_create = std::move(on_create);
		context.registered_state->Insert(STATE_KEY, std::move(listener));
		copy.function.copy_to_initialize_global = CreateFile;
	}

private:
	static constexpr const char *STATE_KEY = "duckskein_copy_listener";

	// The callback of a copy function has no state of its own, so it finds the listener through the connection.
	static unique_ptr<GlobalFunctionData> CreateFile(ClientContext &context, FunctionData &data, const string &path) {
		const auto listener = context.registered_state->Get<CopyListener>(STATE_KEY);
		listener->on_create(path);
		return listener->create_file(context, data, path);
	}

	copy_to_initialize_global_t create_file = nullptr;
	listener_t on_create;
};

// Throws the error of a session with the setting errors_as_json, where the message is the whole error as JSON. DuckDB
// leaves an error as it is if its own text looks like JSON.
template <class RESULT>
void ThrowIfFailed(const RESULT &result) {
	if (result.HasError()) {
		const auto &error = result.GetErrorObject();
		(StringUtil::StartsWith(error.Message(), "{") ? ErrorData(error.Message()) : error).Throw();
	}
}

// Sends the rows in their order to all consumers (the single consumer for GATHER, or every Worker for BROADCAST).
// Only this thread sends, so it may wait for the consumer(s).
void SendInOrder(ClientContext &context, unique_ptr<QueryResult> result, const vector<LogicalType> &types,
                 ExchangeOutput &output) {
	QueryResultStream<ChunkFormat> stream(std::move(result));
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	const auto send = [&](unique_ptr<DataChunk> &rows) {
		while (!output.CanSend(InterruptState(signal))) {
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
			signal->Await();
		}
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
		output.SendToAll(rows);
	};
	RowBatch batch(BufferAllocator::Get(context), types);
	while (!output.IsClosed()) {
		const auto chunk = stream.Fetch();
		if (!chunk) {
			ThrowIfFailed(stream);
			batch.Flush(send);
			break;
		}
		batch.Append(*chunk, *FlatVector::IncrementalSelectionVector(), chunk->size(), send);
	}
	output.Finish();
}

bool IsRemotePath(const string &path) {
	return FileSystem::IsRemoteFile(path) || !Path::FromString(path).IsLocal();
}

unique_ptr<QuerySecretSession> MaybeCreateWorkerSpoolSession(DatabaseInstance &db, const TransportSettings &settings,
                                                             const StartQueryMessage &message) {
	if (message.spool_directory.empty() || !IsRemotePath(message.spool_directory) ||
	    message.serialized_secrets.empty()) {
		return nullptr;
	}
	return make_uniq<QuerySecretSession>(db, settings, message.serialized_secrets);
}

} // namespace

WorkerQuery::WorkerQuery(DatabaseInstance &db_p, const TransportSettings &settings_p, StartQueryMessage message_p)
    : db(db_p), settings(settings_p), message(std::move(message_p)),
      spool_session(MaybeCreateWorkerSpoolSession(db, settings, message)),
      exchanges(db, message.position, message.workers.size() + 1, message.exchanges, message.exchange_credit_bytes,
                message.spool_directory,
                spool_session ? optional_ptr<FileSystem>(spool_session->GetFileSystem()) : nullptr,
                message.exchange_compression) {
	for (const auto &filter : message.filters) {
		if (std::any_of(message.tasks.begin(), message.tasks.end(),
		                [&](const StageTask &task) { return filter.IsFor(task.stage); })) {
			expected_filter_ids.insert(filter.id);
		}
	}
}

unique_ptr<TcpStream> WorkerQuery::ServeCoordinator(unique_ptr<TcpStream> connection) {
	if (message.tasks.empty()) {
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_READY);
	}
	for (const auto &task : message.tasks) {
		StartThread([this, &task]() { RunStage(task); });
	}
	for (const auto &exchange : message.exchanges) {
		if (exchange.kind == ExchangeKind::MATERIALIZED && exchange.replicated &&
		    std::find(exchange.consumers.begin(), exchange.consumers.end(), message.position) !=
		        exchange.consumers.end()) {
			StartThread([this, id = exchange.id]() { DrainReplicatedMaterialized(id); });
		}
	}
	auto &link = exchanges.GetLink(Coordinator());
	unique_ptr<TcpStream> reusable;
	try {
		link.Run(
		    std::move(connection),
		    [this](MessageType type, AllocatedData payload) {
			    try {
				    HandleCoordinatorMessage(type, std::move(payload));
			    } catch (const std::exception &ex) {
				    // Stays until the Coordinator stops the query. Otherwise the other Workers would report that they
				    // have lost this one, maybe before its error arrives.
				    ReportError(ErrorData(ex));
			    }
		    },
		    &reusable);
	} catch (const std::exception &ex) {
		reusable.reset();
		const ErrorData error(ex);
		// Without a connection, there is nobody to tell. If STOP_QUERY already ran, its discard_files decision and
		// QUERY_STOPPED reply are final, so only flush the already-queued QUERY_STOPPED before returning.
		if (error.Type() != ExceptionType::CONNECTION) {
			if (received_stop_query) {
				link.Flush();
			} else {
				// The Coordinator would take a Worker that just leaves for lost, and not use it for the next queries.
				ReportError(error);
				link.Flush();
				Stop();
				link.Flush();
				if (HasIncompleteCopy(link)) {
					DiscardFiles();
				}
				stopped = true;
				link.Send(MessageType::QUERY_STOPPED);
				link.Flush();
			}
		}
	}
	if (!received_stop_query) {
		reusable.reset();
		// Close the Coordinator link and wait for any in-flight write to settle before Stop(), so racing
		// ExchangeOutput::Finish() calls cannot enqueue EXCHANGE_END onto a dead link and written_seq is final.
		link.CloseAndWait();
	}
	Stop();
	// If the connection broke without STOP_QUERY, the statement may have succeeded only if every COPY report finished
	// and its EXCHANGE_END frame was written to the Coordinator link.
	if (!received_stop_query && HasIncompleteCopy(link)) {
		DiscardFiles();
	}
	stopped = true;
	return reusable;
}

void WorkerQuery::StartThread(std::function<void()> run) {
	try {
		threads.emplace_back(std::move(run));
	} catch (const std::exception &ex) {
		ReportError(ErrorData(ex));
	}
}

void WorkerQuery::HandleCoordinatorMessage(MessageType type, AllocatedData payload) {
	if (received_stop_query) {
		return;
	}
	switch (type) {
	case MessageType::RUN_QUERY:
		ConnectToWorkers();
		{
			std::lock_guard<std::mutex> guard(lock);
			running = true;
		}
		changed.notify_all();
		break;
	case MessageType::RUNTIME_FILTER: {
		auto received = DecodeMessage<RuntimeFilterMessage>(payload, db);
		if (expected_filter_ids.count(received.id) == 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected runtime filter id");
		}
		shared_ptr<const JoinKeyFilter> keys = std::move(received.filter);
		vector<shared_ptr<LateJoinKeyFilter>> to_activate;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!filters.emplace(received.id, keys).second) {
				break;
			}
			const auto late = late_filters.find(received.id);
			if (late != late_filters.end()) {
				to_activate = std::move(late->second);
				late_filters.erase(late);
			}
		}
		changed.notify_all();
		for (const auto &slot : to_activate) {
			slot->Activate(keys);
		}
		break;
	}
	case MessageType::RANGE_SPLITTERS: {
		auto received = DecodeMessage<RangeSplittersMessage>(payload, db);
		const auto &exchange = exchanges.Get(received.exchange);
		if (exchange.kind != ExchangeKind::RANGE ||
		    !AreValidRangeSplitters(received.splitters, exchange.consumers.size(), exchange.preserve_peers)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "invalid range splitters for exchange");
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!range_splitters.emplace(received.exchange, std::move(received.splitters)).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate range splitters for exchange");
			}
		}
		changed.notify_all();
		break;
	}
	case MessageType::WINDOW_PATCH: {
		auto received = DecodeMessage<WindowPatchMessage>(payload, db);
		const auto &exchange = exchanges.Get(received.stage);
		if (!exchange.window_patch.enabled) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected window patch for stage");
		}
		try {
			received.patch.Validate(exchange.window_patch);
		} catch (const std::exception &ex) {
			ThrowMalformedMessage(ex);
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!window_patches.emplace(received.stage, std::move(received.patch)).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window patch for stage");
			}
		}
		changed.notify_all();
		break;
	}
	case MessageType::WINDOW_HALO_REQUEST: {
		auto received = DecodeMessage<WindowHaloRequestMessage>(payload, db);
		const auto &exchange = exchanges.Get(received.stage);
		if (!exchange.window_halo.enabled || !exchange.window_halo.has_range_halo) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected window halo request for stage");
		}
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!window_halo_requests.emplace(received.stage, std::move(received.requests)).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo request for stage");
			}
		}
		changed.notify_all();
		break;
	}
	case MessageType::WINDOW_HALO_DATA: {
		auto received = DecodeMessage<WindowHaloDataMessage>(payload, db);
		payload.Reset();
		const auto &exchange = exchanges.Get(received.stage);
		if (!exchange.window_halo.enabled) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected window halo data for stage");
		}
		auto &bm = BufferManager::GetBufferManager(db);
		const idx_t frame_chunks = received.delivery.leading_chunks.size() + received.delivery.trailing_chunks.size();
		const idx_t frame_bytes =
		    SumHaloChunkBytes(received.delivery.leading_chunks) + SumHaloChunkBytes(received.delivery.trailing_chunks);
		const idx_t max_bytes = MinValue<idx_t>(bm.GetMaxMemory(), MAX_HALO_TOTAL_BYTES);
		{
			std::lock_guard<std::mutex> guard(lock);
			if (completed_window_halos.count(received.stage) > 0) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo data for stage");
			}
			auto &entry = window_halo_data[received.stage];
			if (entry.complete) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
				                    "duplicate window halo data for stage");
			}
			if (ExceedsHaloQuota(entry.received_chunks, frame_chunks, entry.received_bytes, frame_bytes, max_bytes)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
				                    "accumulated window halo data exceeds limit");
			}
			entry.received_chunks += frame_chunks;
			entry.received_bytes += frame_bytes;
		}
		auto &allocator = bm.GetBufferAllocator();
		// Stream decode and append one halo chunk at a time so decoded string buffers and raw wire payloads are
		// released immediately instead of holding all leading and trailing chunks simultaneously under tight memory.
		auto stream_append = [&](vector<string> &raw_chunks, bool is_leading) {
			for (auto &bytes : raw_chunks) {
				DataChunk decoded;
				ChunkCodec::DecodeRows(const_data_ptr_cast(bytes.data()), bytes.size(),
				                       exchange.window_halo.input_types, decoded, allocator);
				bytes.clear();
				bytes.shrink_to_fit();
				std::lock_guard<std::mutex> guard(lock);
				auto &entry = window_halo_data[received.stage];
				AppendHaloChunk(decoded, exchange.window_halo.input_types, bm,
				                is_leading ? entry.leading : entry.trailing,
				                is_leading ? entry.leading_append : entry.trailing_append);
			}
		};
		stream_append(received.delivery.leading_chunks, /*is_leading=*/true);
		stream_append(received.delivery.trailing_chunks, /*is_leading=*/false);
		bool notify = false;
		if (!received.has_more) {
			std::lock_guard<std::mutex> guard(lock);
			auto &entry = window_halo_data[received.stage];
			// Release ColumnDataAppendState BufferHandles immediately so BufferManager can spill completed halo
			// collections before ExecuteStage consumes them.
			entry.leading_append = ColumnDataAppendState {};
			entry.trailing_append = ColumnDataAppendState {};
			if (!entry.leading) {
				entry.leading = make_uniq<ColumnDataCollection>(bm, exchange.window_halo.input_types);
			}
			if (!entry.trailing) {
				entry.trailing = make_uniq<ColumnDataCollection>(bm, exchange.window_halo.input_types);
			}
			entry.complete = true;
			notify = true;
		}
		if (notify) {
			changed.notify_all();
		}
		break;
	}
	case MessageType::CANCEL_STAGE: {
		const auto cancel = DecodeMessage<CancelStageMessage>(payload);
		const auto &exchange = exchanges.Get(cancel.stage);
		const bool assigned_task = std::any_of(message.tasks.begin(), message.tasks.end(),
		                                       [&](const StageTask &task) { return task.stage == cancel.stage; });
		if (!assigned_task || (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated)) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected CANCEL_STAGE for non-cancellable or unassigned stage");
		}
		shared_ptr<ClientContext> ctx_to_interrupt;
		shared_ptr<AdaptiveRouteGate> gate_to_cancel;
		{
			std::lock_guard<std::mutex> guard(lock);
			cancelled_stages.insert(cancel.stage);
			const auto ctx_it = stage_contexts.find(cancel.stage);
			if (ctx_it != stage_contexts.end()) {
				ctx_to_interrupt = ctx_it->second;
			}
			if (exchange.adaptive_role != AdaptiveRole::NONE) {
				const auto gate_it = adaptive_gates.find(exchange.adaptive_pair_id);
				if (gate_it != adaptive_gates.end()) {
					gate_to_cancel = gate_it->second;
				}
			}
		}
		changed.notify_all();
		if (ctx_to_interrupt) {
			ctx_to_interrupt->Interrupt();
		}
		if (gate_to_cancel) {
			gate_to_cancel->Cancel();
		}
		if (exchange.kind != ExchangeKind::MATERIALIZED || exchange.replicated) {
			exchanges.GetOutput(cancel.stage)->WakeBlockedProducers();
		}
		break;
	}
	case MessageType::ADAPTIVE_ROUTE: {
		auto route = DecodeMessage<AdaptiveRouteMessage>(payload);
		const bool valid_pair =
		    std::any_of(message.exchanges.begin(), message.exchanges.end(), [&](const Exchange &ex) {
			    return ex.adaptive_role != AdaptiveRole::NONE && ex.adaptive_pair_id == route.pair_id &&
			           std::find(ex.producers.begin(), ex.producers.end(), message.position) != ex.producers.end();
		    });
		if (!valid_pair) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "unexpected ADAPTIVE_ROUTE for unknown or unowned join pair");
		}
		const auto gate = GetOrCreateAdaptiveGate(route.pair_id);
		if (!gate->SetDecision(route.mode, std::move(route.hot_hashes))) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE",
			                    "duplicate ADAPTIVE_ROUTE for join pair");
		}
		break;
	}
	case MessageType::STOP_QUERY: {
		const auto stop = DecodeMessage<StopQueryMessage>(payload);
		received_stop_query = true;
		Stop(/*allow_peer_end_session=*/stop.end_session && !stop.discard_files);
		if (stop.discard_files) {
			DiscardFiles();
		}
		stopped = true;
		auto &coord_link = exchanges.GetLink(Coordinator());
		coord_link.Send(MessageType::QUERY_STOPPED);
		bool clean = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			clean = !failed;
		}
		if (clean && !stop.discard_files && stop.end_session) {
			coord_link.EndSession();
		}
		break;
	}
	default:
		exchanges.HandleMessage(Coordinator(), type, std::move(payload));
	}
}

bool WorkerQuery::IsStopping() const {
	std::lock_guard<std::mutex> guard(lock);
	return stopping;
}

bool WorkerQuery::IsStageCancelled(uint32_t stage) const {
	std::lock_guard<std::mutex> guard(lock);
	return cancelled_stages.count(stage) > 0;
}

shared_ptr<AdaptiveRouteGate> WorkerQuery::GetOrCreateAdaptiveGate(uint32_t pair_id) {
	std::lock_guard<std::mutex> guard(lock);
	auto &slot = adaptive_gates[pair_id];
	if (!slot) {
		slot = make_shared_ptr<AdaptiveRouteGate>();
		if (stopping) {
			slot->Cancel();
		}
	}
	return slot;
}

void WorkerQuery::ConnectToWorkers() {
	// If the statement is cancelled while it starts, STOP_QUERY can come before RUN_QUERY. Nobody would wait for
	// threads that start after that.
	if (connected || IsStopping()) {
		return;
	}
	connected = true;
	// Of two Workers, the one with the lower position connects to the other one.
	for (idx_t worker = message.position + 1; worker < Coordinator(); worker++) {
		if (!exchanges.ExchangesRowsWith(worker)) {
			continue;
		}
		StartThread([this, worker]() {
			shared_ptr<ConnectionPool> pool;
			shared_ptr<MetricsRegistry> metrics;
			shared_ptr<const MemoryStream> join_msg;
			ErrorData retry_lost_error;
			bool allow_pool = true;
			for (idx_t attempt = 0; attempt < 2; attempt++) {
				bool reused = false;
				bool received_any = false;
				unique_ptr<TcpStream> reusable;
				ErrorData error;
				{
					std::lock_guard<std::mutex> guard(lock);
					if (stopping || (attempt == 0 && !joined_workers.insert(worker).second)) {
						return;
					}
					connected_workers++;
				}
				try {
					if (!pool) {
						pool = ConnectionPool::Get(db);
						metrics = MetricsRegistry::Get(db);
						join_msg = EncodeMessage(JoinQueryMessage {message.query_id, message.position});
					}
					auto connection =
					    ConnectToWorker(message.workers[worker], settings, MessageType::JOIN_QUERY, *join_msg,
					                    allow_pool ? pool.get() : nullptr, metrics.get(), &reused);
					constexpr uint32_t PEER_END_GRACE_MS = 1000;
					error = RunWorkerLink(
					    exchanges.GetLink(worker), std::move(connection), message.workers[worker],
					    [&](MessageType type, AllocatedData payload) {
						    received_any = true;
						    exchanges.HandleMessage(worker, type, std::move(payload));
					    },
					    &reusable, PEER_END_GRACE_MS);
				} catch (const std::exception &ex) {
					error = ErrorData(ex);
				}
				{
					std::lock_guard<std::mutex> guard(lock);
					connected_workers--;
				}
				changed.notify_all();
				// If a reused keep-alive socket hit a peer idle-close race before any frame arrived and no outgoing
				// messages were enqueued on the link yet, retry once on a fresh TCP/mTLS connection.
				if (attempt == 0 && reused && !received_any && error.HasError() &&
				    IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_LOST) && !IsStopping() &&
				    exchanges.GetLink(worker).ResetIfUnused() && !IsStopping()) {
					retry_lost_error = error;
					allow_pool = false;
					continue;
				}
				if (error.HasError()) {
					if (retry_lost_error.HasError() &&
					    IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE)) {
						error = retry_lost_error;
					} else if (IsDuckSkeinError(error, DuckSkeinErrorClass::WORKER_UNAVAILABLE)) {
						// ConnectToWorkers runs strictly after RUN_QUERY (every peer already admitted START_QUERY and
						// replied QUERY_READY), so a peer refusing JOIN_QUERY died mid-query: report WORKER_LOST so
						// the Coordinator neither misclassifies the loss nor blacklists this healthy reporting Worker.
						error = MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "",
						                           "the connection to " + message.workers[worker] +
						                               " failed while joining the query");
					}
					const bool query_stopping = IsStopping();
					ReportError(error);
					if (!query_stopping && pool) {
						pool->Invalidate(message.workers[worker]);
					}
				} else if (reusable && pool) {
					pool->Release(message.workers[worker], settings, std::move(reusable));
				}
				return;
			}
		});
	}
}

unique_ptr<TcpStream> WorkerQuery::ServeWorker(idx_t worker, unique_ptr<TcpStream> connection) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (stopping || worker >= Coordinator() || worker == message.position ||
		    !joined_workers.insert(worker).second) {
			return nullptr;
		}
		connected_workers++;
	}
	// Always decrement `connected_workers` and wake Stop(), even if ReportError() throws under memory pressure.
	struct ConnectedWorkerGuard {
		WorkerQuery &query;
		~ConnectedWorkerGuard() {
			{
				std::lock_guard<std::mutex> guard(query.lock);
				query.connected_workers--;
			}
			query.changed.notify_all();
		}
	} connected_guard {*this};
	constexpr uint32_t PEER_END_GRACE_MS = 1000;
	unique_ptr<TcpStream> reusable;
	const auto error = RunWorkerLink(
	    exchanges.GetLink(worker), std::move(connection), message.workers[worker],
	    [&](MessageType type, AllocatedData payload) { exchanges.HandleMessage(worker, type, std::move(payload)); },
	    &reusable, PEER_END_GRACE_MS);
	if (error.HasError()) {
		ReportError(error);
	}
	return reusable;
}

void WorkerQuery::ReportError(const ErrorData &error) {
	// Encode and enqueue QUERY_FAILED before setting `failed = true` so an allocation failure cannot leave `failed`
	// true without notifying the Coordinator (which would stall keep-alive teardown).
	const auto encoded = EncodeMessage(QueryFailedMessage {error});
	{
		std::lock_guard<std::mutex> guard(lock);
		// The other errors are consequences of the first one, or of the end of the query.
		if (failed || stopping) {
			return;
		}
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_FAILED, encoded);
		failed = true;
	}
	changed.notify_all();
}

void WorkerQuery::Abort() {
	exchanges.GetLink(Coordinator()).Close();
}

void WorkerQuery::Stop(bool allow_peer_end_session) {
	vector<shared_ptr<ClientContext>> to_interrupt;
	vector<shared_ptr<AdaptiveRouteGate>> gates_to_cancel;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (stopping) {
			return;
		}
		stopping = true;
		to_interrupt = contexts;
		for (const auto &entry : adaptive_gates) {
			gates_to_cancel.push_back(entry.second);
		}
	}
	changed.notify_all();
	for (const auto &gate : gates_to_cancel) {
		gate->Cancel();
	}
	// Fail exchanges before interrupting contexts so unwinding ExchangeSourceLocalState sees the error
	// and does not emit spurious EXCHANGE_CLOSE frames while stopping.
	exchanges.Fail(ErrorData(InterruptException()));
	for (const auto &context : to_interrupt) {
		context->Interrupt();
	}
	bool clean_peer_end = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		clean_peer_end = allow_peer_end_session && !failed && received_stop_query;
	}
	if (clean_peer_end) {
		constexpr uint32_t PEER_SESSION_END_TIMEOUT_MS = 200;
		for (idx_t worker = 0; worker < Coordinator(); worker++) {
			if (worker != message.position) {
				exchanges.GetLink(worker).EndSession();
			}
		}
		std::unique_lock<std::mutex> guard(lock);
		changed.wait_for(guard, std::chrono::milliseconds(PEER_SESSION_END_TIMEOUT_MS),
		                 [this]() { return connected_workers == 0; });
	}
	for (idx_t worker = 0; worker < Coordinator(); worker++) {
		if (worker != message.position) {
			exchanges.GetLink(worker).Close();
		}
	}
	for (auto &thread : threads) {
		thread.join();
	}
	vector<shared_ptr<ClientContext>> old_contexts;
	{
		std::unique_lock<std::mutex> guard(lock);
		changed.wait(guard, [this]() { return connected_workers == 0; });
		window_halo_data.clear();
		completed_window_halos.clear();
		adaptive_gates.clear();
		stage_contexts.clear();
		old_contexts = std::move(contexts);
		contexts.clear();
	}
	// Destroy ClientContexts outside WorkerQuery::lock so ~ClientContext() (which locks ClientContext::context_lock)
	// cannot invert lock order against stage threads calling WaitForStart() under ClientContext::context_lock.
	old_contexts.clear();
	to_interrupt.clear();
}

bool WorkerQuery::HasIncompleteCopy(const Link &link) const {
	std::lock_guard<std::mutex> guard(lock);
	return !copy_reports.empty() &&
	       std::any_of(copy_reports.begin(), copy_reports.end(),
	                   [&](const shared_ptr<ExchangeOutput> &report) { return !report->HasWrittenEndTo(link); });
}

void WorkerQuery::DiscardFiles() {
	vector<string> files;
	{
		std::lock_guard<std::mutex> guard(lock);
		files = std::move(written_files);
		written_files.clear();
	}
	if (files.empty()) {
		return;
	}
	const bool has_remote =
	    std::any_of(files.begin(), files.end(), [](const string &path) { return IsRemotePath(path); });
	if (has_remote && !message.serialized_secrets.empty()) {
		try {
			QuerySecretSession secret_session(db, settings, message.serialized_secrets);
			DeleteCopiedFiles(secret_session.GetFileSystem(), files, message.new_directory);
		} catch (const std::exception &) {
		}
		return;
	}
	DeleteCopiedFiles(FileSystem::GetFileSystem(db), files, message.new_directory);
}

void WorkerQuery::DrainReplicatedMaterialized(uint32_t exchange_id) {
	shared_ptr<MaterializedExchange> materialized;
	try {
		materialized = exchanges.GetMaterialized(exchange_id);
		{
			std::unique_lock<std::mutex> guard(lock);
			changed.wait(guard, [this]() { return stopping || running; });
			if (stopping) {
				return;
			}
		}
		const auto &exchange = exchanges.Get(exchange_id);
		auto source = exchanges.OpenReplicatedSource(exchange_id);
		auto &bm = BufferManager::GetBufferManager(db);
		auto &allocator = BufferAllocator::Get(db);
		const auto metrics = MetricsRegistry::Get(db);
		auto collection = make_uniq<ColumnDataCollection>(bm, exchange.types);
		ColumnDataAppendState append_state;
		collection->InitializeAppend(append_state);

		ExchangeReader reader;
		struct ReaderGuard {
			shared_ptr<ExchangeInput> input;
			ExchangeReader &reader;
			~ReaderGuard() {
				if (input) {
					input->Close(reader);
				}
			}
		} reader_guard {source.input, reader};

		auto signal = make_shared_ptr<InterruptDoneSignalState>();
		DataChunk decoded;
		while (!IsStopping()) {
			ExchangeRows rows;
			const auto pop = source.input->Pop(reader, rows, InterruptState(signal));
			if (pop == ExchangePopResult::BLOCKED) {
				signal->Await();
				continue;
			}
			if (pop == ExchangePopResult::FINISHED) {
				if (source.spool) {
					SpoolInput::Position spool_pos;
					while (!IsStopping() && source.spool->Read(spool_pos, exchange.types, decoded)) {
						if (decoded.size() > 0) {
							collection->Append(append_state, decoded);
							metrics->AddExchangeRowsReceived(decoded.size());
						}
					}
				}
				break;
			}
			if (rows.chunk) {
				if (rows.chunk->size() > 0) {
					collection->Append(append_state, *rows.chunk);
					metrics->AddExchangeRowsReceived(rows.chunk->size());
				}
			} else {
				ChunkCodec::DecodeRows(rows.message.get(), rows.message.GetSize(), exchange.types, decoded, allocator);
				if (decoded.size() > 0) {
					collection->Append(append_state, decoded);
					metrics->AddExchangeRowsReceived(decoded.size());
				}
			}
		}
		append_state = ColumnDataAppendState {};
		if (!IsStopping()) {
			materialized->Publish(std::move(collection));
		}
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		if (materialized) {
			materialized->Fail(error);
		}
		ReportError(error);
	}
}

void WorkerQuery::RunStage(const StageTask &task) {
	const auto metrics = MetricsRegistry::Get(db);
	bool stage_started = false;
	// Keep the internal Connection registered until after error/metric recording completes.
	unique_ptr<Connection> connection;
	try {
		connection = make_uniq<Connection>(Connection::CreateInternal(db));
		{
			std::lock_guard<std::mutex> guard(lock);
			if (stopping) {
				return;
			}
			contexts.push_back(connection->context);
			stage_contexts[task.stage] = connection->context;
		}
		stage_started = true;
		metrics->RecordWorkerStageStarted();
		if (ExecuteStage(*connection->context, task)) {
			metrics->RecordWorkerStageCompleted();
		}
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		if (error.Type() == ExceptionType::INTERRUPT && IsStageCancelled(task.stage) && !IsStopping()) {
			// Empty-build short-circuit cancelled this stage cleanly: close its ExchangeOutput if not already finished
			// so downstream joins receive EXCHANGE_END, and report STAGE_FINISHED so EXPLAIN ANALYZE does not stall.
			try {
				const auto &exchange = exchanges.Get(task.stage);
				if (exchange.kind != ExchangeKind::MATERIALIZED || exchange.replicated) {
					const auto &output = exchanges.GetOutput(task.stage);
					if (!output->HasFinished()) {
						output->Finish();
					}
					exchanges.GetLink(Coordinator())
					    .Send(MessageType::STAGE_FINISHED, EncodeMessage(StageFinishedMessage {
					                                           task.stage, output->RowsSent(), output->BytesSent()}));
				}
				if (stage_started) {
					metrics->RecordWorkerStageCompleted();
				}
			} catch (const std::exception &cleanup_ex) {
				if (stage_started) {
					metrics->RecordWorkerStageFailed();
				}
				ReportError(ErrorData(cleanup_ex));
			}
			return;
		}
		bool expected_stop = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			// Coordination waits (RANGE_SPLITTERS, WINDOW_*) wake on failed and throw InterruptException;
			// treat those as expected aborts rather than a second stage failure.
			expected_stop = stopping || (failed && error.Type() == ExceptionType::INTERRUPT);
		}
		if (stage_started && !expected_stop) {
			metrics->RecordWorkerStageFailed();
		}
		ReportError(error);
	}
}

bool WorkerQuery::ExecuteStage(ClientContext &context, const StageTask &task) {
	context.registered_state->Insert(ExchangeProvider::STATE_KEY, make_shared_ptr<WorkerExchangeProvider>(exchanges));
	message.session.Apply(context);
	// The position of an error refers to the statement, which this session does not know. As JSON, the error keeps it.
	// See ThrowIfFailed.
	Settings::Set<ErrorsAsJSONSetting>(context, SetScope::SESSION, Value::BOOLEAN(true));

	const auto &exchange = exchanges.Get(task.stage);
	const auto &stage_types = exchange.window_patch.enabled  ? exchange.window_patch.stage_types
	                          : exchange.window_halo.enabled ? exchange.window_halo.input_types
	                                                         : exchange.types;

	auto statement = make_uniq<LogicalPlanStatement>(make_uniq<LogicalStage>(
	    stage_types, [&](PhysicalPlan &plan) -> PhysicalOperator & { return RestorePlan(context, task, plan); }));
	statement->query = StringUtil::Format("stage %u of query %s", task.stage, message.query_id);

	auto &allocator = BufferAllocator::Get(db);
	if (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated) {
		const auto &materialized = exchanges.GetMaterialized(task.stage);
		const bool keep_order = exchange.ordered || exchange.window_patch.enabled || exchange.window_halo.enabled;
		Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(keep_order));
		auto result = context.RunInternalStatement(std::move(statement), QueryParameters(ChunkFormat::BufferManaged()));
		ThrowIfFailed(*result);
		auto collection = result->TakeCollection();
		if (exchange.window_patch.enabled) {
			auto summary = ExtractWindowSummary(*collection, exchange.window_patch);
			exchanges.GetLink(Coordinator())
			    .Send(MessageType::WINDOW_SUMMARY,
			          EncodeMessage(WindowSummaryMessage {task.stage, std::move(summary)}, allocator));
			WindowPatchData patch;
			{
				std::unique_lock<std::mutex> guard(lock);
				changed.wait(guard, [&]() { return stopping || failed || window_patches.count(task.stage) > 0; });
				if (stopping || failed) {
					throw InterruptException();
				}
				patch = std::move(window_patches.at(task.stage));
				window_patches.erase(task.stage);
			}
			collection = ApplyWindowPatch(*collection, exchange.types, exchange.window_patch, patch,
			                              BufferManager::GetBufferManager(db));
		} else if (exchange.window_halo.enabled) {
			auto info = ExtractWindowHaloInfo(context, *collection, exchange.window_halo, allocator,
			                                  message.exchange_compression);
			// Stream head/tail chunks in <= 16 MiB batches so wide-row halos never exceed the 64 MiB frame cap.
			{
				auto head_chunks = std::move(info.head_chunks);
				auto tail_chunks = std::move(info.tail_chunks);
				info.head_chunks.clear();
				info.tail_chunks.clear();
				WindowHaloInfoData batch;
				idx_t batch_bytes = 0;
				idx_t batch_chunks = 0;
				auto flush_continuation = [&]() {
					exchanges.GetLink(Coordinator())
					    .Send(MessageType::WINDOW_HALO_INFO,
					          EncodeMessage(WindowHaloInfoMessage {task.stage, std::move(batch), /*has_more=*/true},
					                        allocator));
					batch = WindowHaloInfoData {};
					batch_bytes = 0;
					batch_chunks = 0;
				};
				for (auto &chunk : head_chunks) {
					if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, chunk.size(), MAX_HALO_SLICE_BATCH_BYTES)) {
						flush_continuation();
					}
					batch_bytes += chunk.size();
					batch_chunks++;
					batch.head_chunks.push_back(std::move(chunk));
				}
				for (auto &chunk : tail_chunks) {
					if (ShouldFlushHaloBatch(batch_chunks, batch_bytes, chunk.size(), MAX_HALO_SLICE_BATCH_BYTES)) {
						flush_continuation();
					}
					batch_bytes += chunk.size();
					batch_chunks++;
					batch.tail_chunks.push_back(std::move(chunk));
				}
				info.head_chunks = std::move(batch.head_chunks);
				info.tail_chunks = std::move(batch.tail_chunks);
				exchanges.GetLink(Coordinator())
				    .Send(MessageType::WINDOW_HALO_INFO,
				          EncodeMessage(WindowHaloInfoMessage {task.stage, std::move(info), /*has_more=*/false},
				                        allocator));
			}
			if (exchange.window_halo.has_range_halo) {
				vector<WindowHaloRangeSliceRequest> requests;
				{
					std::unique_lock<std::mutex> guard(lock);
					changed.wait(guard,
					             [&]() { return stopping || failed || window_halo_requests.count(task.stage) > 0; });
					if (stopping || failed) {
						throw InterruptException();
					}
					requests = std::move(window_halo_requests.at(task.stage));
					window_halo_requests.erase(task.stage);
				}
				auto slices = ExtractRangeHaloSlices(context, *collection, exchange.window_halo, requests, allocator,
				                                     message.exchange_compression);
				for (idx_t req_idx = 0; req_idx < requests.size(); req_idx++) {
					const auto &req = requests[req_idx];
					auto &chunks = slices[req_idx];
					vector<string> batch;
					idx_t batch_bytes = 0;
					for (auto &chunk : chunks) {
						if (ShouldFlushHaloBatch(batch.size(), batch_bytes, chunk.size(), MAX_HALO_SLICE_BATCH_BYTES)) {
							exchanges.GetLink(Coordinator())
							    .Send(MessageType::WINDOW_HALO_SLICE,
							          EncodeMessage(WindowHaloSliceMessage {task.stage, req.target_producer_idx,
							                                                req.is_leading, std::move(batch),
							                                                /*has_more=*/true},
							                        allocator));
							batch.clear();
							batch_bytes = 0;
						}
						batch_bytes += chunk.size();
						batch.push_back(std::move(chunk));
					}
					exchanges.GetLink(Coordinator())
					    .Send(MessageType::WINDOW_HALO_SLICE,
					          EncodeMessage(WindowHaloSliceMessage {task.stage, req.target_producer_idx, req.is_leading,
					                                                std::move(batch), /*has_more=*/false},
					                        allocator));
				}
			}
			IncomingWindowHalo halo;
			{
				std::unique_lock<std::mutex> guard(lock);
				changed.wait(guard, [&]() {
					if (stopping || failed) {
						return true;
					}
					const auto it = window_halo_data.find(task.stage);
					return it != window_halo_data.end() && it->second.complete;
				});
				if (stopping || failed) {
					throw InterruptException();
				}
				halo = std::move(window_halo_data.at(task.stage));
				window_halo_data.erase(task.stage);
				completed_window_halos.insert(task.stage);
			}
			collection = AssembleWindowHaloCollection(*collection, *halo.leading, *halo.trailing, exchange.types,
			                                          BufferManager::GetBufferManager(db));
		}
		const idx_t rows_materialized = collection->Count();
		if (!materialized->Publish(std::move(collection)) || IsStopping()) {
			return false;
		}
		exchanges.GetLink(Coordinator())
		    .Send(MessageType::STAGE_FINISHED,
		          EncodeMessage(StageFinishedMessage {task.stage, {rows_materialized}, 0}));
		return true;
	}

	const auto &output = exchanges.GetOutput(task.stage);
	if (exchange.kind == ExchangeKind::RANGE) {
		Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(false));
		auto result = context.RunInternalStatement(std::move(statement), QueryParameters(ChunkFormat::BufferManaged()));
		ThrowIfFailed(*result);
		auto collection = result->TakeCollection();
		const idx_t total_rows = collection->Count();
		const uint64_t seed = 0x9E3779B97F4A7C15ULL ^ (static_cast<uint64_t>(task.stage) << 32) ^ message.position;
		auto sample_keys =
		    SampleRangeKeys(*collection, exchange.range_keys, exchange.consumers.size(), seed, allocator);
		exchanges.GetLink(Coordinator())
		    .Send(MessageType::RANGE_SAMPLE,
		          EncodeMessage(RangeSampleMessage {task.stage, total_rows, std::move(sample_keys)}, allocator));
		vector<string> splitters;
		{
			std::unique_lock<std::mutex> guard(lock);
			changed.wait(guard, [&]() {
				return stopping || failed || cancelled_stages.count(task.stage) > 0 ||
				       range_splitters.count(task.stage) > 0;
			});
			if (stopping || failed || cancelled_stages.count(task.stage) > 0) {
				throw InterruptException();
			}
			splitters = std::move(range_splitters.at(task.stage));
			range_splitters.erase(task.stage);
		}
		RouteRangeCollection(*collection, exchange.range_keys, splitters, exchange.preserve_peers, *output, allocator,
		                     [&context]() { return context.IsInterrupted(); });
		collection.reset();
	} else if (exchange.ordered) {
		if (exchange.fixed_order) {
			Settings::Set<PreserveInsertionOrderSetting>(context, SetScope::SESSION, Value::BOOLEAN(true));
		}
		// DuckDB collects the result as it does for a local query, in the order that the plan defines.
		auto result = context.SubmitInternalStatement(std::move(statement), QueryParameters());
		ThrowIfFailed(*result);
		SendInOrder(context, std::move(result), exchange.types, *output);
	} else {
		AdaptiveSinkConfig adaptive_cfg;
		if (exchange.adaptive_role != AdaptiveRole::NONE) {
			const auto self_it = std::find(exchange.consumers.begin(), exchange.consumers.end(), message.position);
			if (self_it != exchange.consumers.end()) {
				adaptive_cfg.role = exchange.adaptive_role;
				adaptive_cfg.pair_id = exchange.adaptive_pair_id;
				adaptive_cfg.self_consumer = NumericCast<idx_t>(self_it - exchange.consumers.begin());
				adaptive_cfg.buffer_budget_bytes =
				    MinValue<idx_t>(AdaptiveSinkConfig::DEFAULT_BUFFER_BUDGET_BYTES,
				                    MaxValue<idx_t>(64ULL * 1024ULL, message.exchange_credit_bytes));
				adaptive_cfg.route = GetOrCreateAdaptiveGate(exchange.adaptive_pair_id);
				adaptive_cfg.send_build_stats = [this](const AdaptiveBuildStatsMessage &msg) {
					exchanges.GetLink(Coordinator()).Send(MessageType::ADAPTIVE_BUILD_STATS, EncodeMessage(msg));
				};
				adaptive_cfg.send_probe_stats = [this](const AdaptiveProbeStatsMessage &msg) {
					exchanges.GetLink(Coordinator()).Send(MessageType::ADAPTIVE_PROBE_STATS, EncodeMessage(msg));
				};
			}
		}
		ClientConfig::GetConfig(context).get_result_collector = [&](ClientContext &, PreparedStatementData &prepared) {
			return unique_ptr<PhysicalOperator>(make_uniq<ExchangeSink>(prepared, exchange, output, adaptive_cfg));
		};
		ThrowIfFailed(*context.RunInternalStatement(std::move(statement), QueryParameters()));
	}
	if (!output->HasFinished() || IsStopping()) {
		return false;
	}
	exchanges.GetLink(Coordinator())
	    .Send(MessageType::STAGE_FINISHED,
	          EncodeMessage(StageFinishedMessage {task.stage, output->RowsSent(), output->BytesSent()}));
	return true;
}

PhysicalOperator &WorkerQuery::RestorePlan(ClientContext &context, const StageTask &task, PhysicalPlan &plan) {
	// before functions such as now() are bound again
	MetaTransaction::Get(context).start_timestamp = message.transaction_start;
	InstallQuerySecrets(context, settings, message.serialized_secrets);
	optional_ptr<PhysicalOperator> root;
	try {
		root = DecodePlan(context, task.plan, plan);
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		if (error.Type() != ExceptionType::CATALOG) {
			throw;
		}
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "MISSING_ON_WORKER",
		    "the Worker " + message.workers[message.position] +
		        " lacks something that the statement uses, such as an extension: " + error.RawMessage());
	}
	const auto &exchange = exchanges.Get(task.stage);
	const auto &expected_types = exchange.window_patch.enabled  ? exchange.window_patch.stage_types
	                             : exchange.window_halo.enabled ? exchange.window_halo.input_types
	                                                            : exchange.types;
	const bool types_match =
	    exchange.kind == ExchangeKind::REPARTITION
	        ? std::all_of(exchange.hash_columns.begin(), exchange.hash_columns.end(),
	                      [&](idx_t col) { return col < root->types.size(); }) &&
	              (exchange.ordered ? root->types == expected_types
	                                : root->types.size() >= expected_types.size() &&
	                                      std::equal(expected_types.begin(), expected_types.end(), root->types.begin()))
	        : root->types == expected_types;
	if (!types_match) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
		                    "restored stage root types do not match exchange descriptor");
	}
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(*root, scans);
	for (auto &scan : scans) {
		if (const auto files = dynamic_cast<const MultiFileBindData *>(scan.get().bind_data.get())) {
			VerifyScanFiles(context, *files);
		}
	}
	if (root->type == PhysicalOperatorType::COPY_TO_FILE) {
		auto report = exchanges.GetOutput(task.stage);
		{
			std::lock_guard<std::mutex> guard(lock);
			copy_reports.push_back(std::move(report));
		}
		CopyListener::Attach(context, root->Cast<PhysicalCopyToFile>(), [this](const string &path) {
			// Should this process die, the Coordinator deletes the file. Flush the notice to the socket before creating
			// the file so an abrupt Abort() cannot drop it from outbox, and refuse to create the file if the notice was
			// not written.
			auto &coord_link = exchanges.GetLink(Coordinator());
			const auto seq = coord_link.Send(MessageType::FILE_CREATED, EncodeMessage(FileCreatedMessage {path}));
			coord_link.Flush();
			if (!coord_link.HasWritten(seq)) {
				throw InterruptException();
			}
			std::lock_guard<std::mutex> guard(lock);
			written_files.push_back(path);
		});
	}
	WaitForStart(task.stage);
	auto &filtered = ApplyRuntimeFilters(context, plan, *root, task.stage);
	if (exchange.adaptive_partial_agg && AdaptivePartialAggregate::CanWrap(filtered)) {
		return plan.Make<AdaptivePartialAggregate>(context, filtered.Cast<PhysicalHashAggregate>());
	}
	return filtered;
}

void WorkerQuery::WaitForStart(uint32_t stage) {
	std::unique_lock<std::mutex> guard(lock);
	ready_stages++;
	if (ready_stages == message.tasks.size()) {
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_READY);
	}
	changed.wait(guard, [this, stage]() { return stopping || running || cancelled_stages.count(stage) > 0; });
	if (stopping || cancelled_stages.count(stage) > 0) {
		throw InterruptException();
	}
	const bool has_target = std::any_of(message.filters.begin(), message.filters.end(),
	                                    [stage](const RuntimeFilter &filter) { return filter.IsFor(stage); });
	if (!has_target || message.runtime_filter_max_wait_ms == 0) {
		return;
	}
	const auto all_eager_only_arrived = [&]() {
		return std::all_of(message.filters.begin(), message.filters.end(), [&](const RuntimeFilter &filter) {
			const bool has_eager_only =
			    std::any_of(filter.targets.begin(), filter.targets.end(), [stage](const RuntimeFilter::Target &target) {
				    return target.stage == stage && !target.allow_late;
			    });
			return !has_eager_only || filters.count(filter.id) > 0;
		});
	};
	const auto all_arrived = [&]() {
		return std::all_of(message.filters.begin(), message.filters.end(), [&](const RuntimeFilter &filter) {
			return !filter.IsFor(stage) || filters.count(filter.id) > 0;
		});
	};
	const auto deadline =
	    std::chrono::steady_clock::now() + std::chrono::milliseconds(message.runtime_filter_max_wait_ms);
	// Eager-only targets (allow_late == false) require cluster-wide agreement: wait unconditionally when
	// runtime_filter_max_wait_ms > 0 so every Worker, stage, and scan applies them all-on.
	changed.wait(guard, [&]() { return stopping || cancelled_stages.count(stage) > 0 || all_eager_only_arrived(); });
	if (stopping || cancelled_stages.count(stage) > 0) {
		throw InterruptException();
	}
	changed.wait_until(guard, deadline,
	                   [&]() { return stopping || cancelled_stages.count(stage) > 0 || all_arrived(); });
	if (stopping || cancelled_stages.count(stage) > 0) {
		throw InterruptException();
	}
}

PhysicalOperator &WorkerQuery::ApplyRuntimeFilters(ClientContext &context, PhysicalPlan &plan,
                                                   PhysicalOperator &stage_root, uint32_t stage) {
	reference<PhysicalOperator> root = stage_root;
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(root, scans);
	const auto get_or_register = [&](uint32_t filter_id, const LogicalType &column_type, bool allow_late,
	                                 shared_ptr<const JoinKeyFilter> &keys, shared_ptr<LateJoinKeyFilter> &late) {
		// Enforce cluster-wide all-off for eager-only targets when runtime_filter_max_wait_ms == 0, even if a
		// RUNTIME_FILTER already arrived on this Worker before ApplyRuntimeFilters runs.
		if (!allow_late && message.runtime_filter_max_wait_ms == 0) {
			return;
		}
		std::lock_guard<std::mutex> guard(lock);
		const auto entry = filters.find(filter_id);
		if (entry != filters.end()) {
			keys = entry->second;
		} else if (allow_late) {
			late = make_shared_ptr<LateJoinKeyFilter>(column_type);
			late_filters[filter_id].push_back(late);
		}
	};
	for (const auto &filter : message.filters) {
		if (filter.stage == stage) {
			JoinKeyTap::Insert(plan, root, filter, [this, id = filter.id, stage](ClientContext &, auto keys) {
				keys->Shrink(/*contributors=*/exchanges.Get(stage).producers.size());
				auto &allocator = BufferAllocator::Get(db);
				exchanges.GetLink(Coordinator())
				    .Send(MessageType::RUNTIME_FILTER, EncodeMessage(RuntimeFilterMessage {id, keys}, allocator));
			});
		}
		for (const auto &target : filter.targets) {
			if (target.stage != stage) {
				continue;
			}
			shared_ptr<const JoinKeyFilter> keys;
			shared_ptr<LateJoinKeyFilter> late;
			if (!target.scan.IsValid()) {
				if (target.column >= root.get().types.size()) {
					throw SerializationException("a runtime filter targets a column that the stage does not have");
				}
				get_or_register(filter.id, root.get().types[target.column], target.allow_late, keys, late);
				if (keys) {
					root = JoinKeyFilter::PutAbove(keys, plan, root, target.column);
				} else if (late) {
					root = JoinKeyFilter::PutLateAbove(late, plan, root, target.column);
				}
			} else if (target.scan.GetIndex() < scans.size()) {
				auto &scan = scans[target.scan.GetIndex()].get();
				const auto &column_type = JoinKeyFilter::FilterColumnType(scan, target.column);
				get_or_register(filter.id, column_type, target.allow_late, keys, late);
				if (keys) {
					// Validate key compatibility and push the filter first so malformed filters never mutate file_list
					// or pollute dpp_files_pruned before throwing RUNTIME_FILTER_MISMATCH.
					JoinKeyFilter::PushInto(keys, scan, target.column);
					// Dynamic Partition Pruning (DPP): prune scan files before opening any Parquet footers when the
					// eager runtime filter is empty or filters a Hive partition column.
					if (auto *mf = dynamic_cast<MultiFileBindData *>(scan.bind_data.get()); mf && mf->file_list) {
						const auto all_files = mf->file_list->GetAllFiles();
						if (!all_files.empty()) {
							if (keys->IsEmpty()) {
								mf->file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {});
								MultiFileReader::PruneReaders(*mf, *mf->file_list);
								MetricsRegistry::Get(db)->AddDppFilesPruned(all_files.size());
							} else {
								const auto &col_index = scan.column_ids[target.column];
								const column_t base_col = col_index.GetPrimaryIndex();
								const auto &hive = mf->reader_bind.hive_partitioning_indexes;
								const auto hp =
								    std::find_if(hive.begin(), hive.end(), [base_col](const HivePartitioningIndex &e) {
									    return e.index == base_col;
								    });
								if (hp != hive.end()) {
									vector<OpenFileInfo> kept;
									kept.reserve(all_files.size());
									for (idx_t file_idx = 0; file_idx < all_files.size(); file_idx++) {
										auto file = all_files[file_idx];
										if (!file.file_index.IsValid()) {
											file.file_index = file_idx;
										}
										const auto parsed = HivePartitioning::Parse(file.path);
										const auto it = parsed.find(hp->value);
										if (it == parsed.end()) {
											kept.push_back(std::move(file));
											continue;
										}
										Value val;
										try {
											val =
											    mf->file_options.GetHivePartitionValue(it->second, hp->value, context);
										} catch (const std::exception &ex) {
											if (ErrorData(ex).Type() == ExceptionType::INTERRUPT) {
												throw;
											}
											// Defer uncastable partition paths to scan time so LIMIT parity holds.
											kept.push_back(std::move(file));
											continue;
										}
										if (keys->MayMatchValue(val)) {
											kept.push_back(std::move(file));
										}
									}
									if (kept.size() < all_files.size()) {
										const idx_t pruned = all_files.size() - kept.size();
										mf->file_list = make_shared_ptr<SimpleMultiFileList>(std::move(kept));
										MultiFileReader::PruneReaders(*mf, *mf->file_list);
										MetricsRegistry::Get(db)->AddDppFilesPruned(pruned);
									}
								}
							}
						}
					}
				} else if (late) {
					JoinKeyFilter::PushLateInto(late, scan, target.column);
				}
			} else {
				throw SerializationException("a runtime filter is for a scan that the stage does not have");
			}
		}
	}
	return root;
}

} // namespace duckskein
} // namespace duckdb
