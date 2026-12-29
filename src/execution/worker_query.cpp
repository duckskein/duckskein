#include "duckskein/execution/worker_query.hpp"

#include "duckdb/common/multi_file/multi_file_function.hpp"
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
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/execution/worker_connection.hpp"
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
			signal->Await();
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
}

void WorkerQuery::ServeCoordinator(unique_ptr<TcpStream> connection) {
	if (message.tasks.empty()) {
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_READY);
	}
	for (const auto &task : message.tasks) {
		StartThread([this, &task]() { RunStage(task); });
	}
	auto &link = exchanges.GetLink(Coordinator());
	try {
		link.Run(std::move(connection), [this](MessageType type, AllocatedData payload) {
			try {
				HandleCoordinatorMessage(type, std::move(payload));
			} catch (const std::exception &ex) {
				// Stays until the Coordinator stops the query. Otherwise the other Workers would report that they have
				// lost this one, maybe before its error arrives.
				ReportError(ErrorData(ex));
			}
		});
	} catch (const std::exception &ex) {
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
}

void WorkerQuery::StartThread(std::function<void()> run) {
	try {
		threads.emplace_back(std::move(run));
	} catch (const std::exception &ex) {
		ReportError(ErrorData(ex));
	}
}

void WorkerQuery::HandleCoordinatorMessage(MessageType type, AllocatedData payload) {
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
	case MessageType::STOP_QUERY: {
		const auto stop = DecodeMessage<StopQueryMessage>(payload);
		received_stop_query = true;
		Stop();
		if (stop.discard_files) {
			DiscardFiles();
		}
		stopped = true;
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_STOPPED);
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
			try {
				const JoinQueryMessage join {message.query_id, message.position};
				ServeWorker(worker, ConnectToWorker(message.workers[worker], settings, MessageType::JOIN_QUERY,
				                                    *EncodeMessage(join)));
			} catch (const std::exception &ex) {
				ReportError(ErrorData(ex));
			}
		});
	}
}

void WorkerQuery::ServeWorker(idx_t worker, unique_ptr<TcpStream> connection) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (stopping || worker >= Coordinator() || worker == message.position ||
		    !joined_workers.insert(worker).second) {
			return;
		}
		connected_workers++;
	}
	ReportError(RunWorkerLink(
	    exchanges.GetLink(worker), std::move(connection), message.workers[worker],
	    [&](MessageType type, AllocatedData payload) { exchanges.HandleMessage(worker, type, std::move(payload)); }));
	{
		std::lock_guard<std::mutex> guard(lock);
		connected_workers--;
	}
	changed.notify_all();
}

void WorkerQuery::ReportError(const ErrorData &error) {
	{
		std::lock_guard<std::mutex> guard(lock);
		// The other errors are consequences of the first one, or of the end of the query.
		if (failed || stopping) {
			return;
		}
		failed = true;
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_FAILED, EncodeMessage(QueryFailedMessage {error}));
	}
	changed.notify_all();
}

void WorkerQuery::Abort() {
	exchanges.GetLink(Coordinator()).Close();
}

void WorkerQuery::Stop() {
	vector<shared_ptr<ClientContext>> to_interrupt;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (stopping) {
			return;
		}
		stopping = true;
		to_interrupt = contexts;
	}
	changed.notify_all();
	// Fail exchanges before interrupting contexts so unwinding ExchangeSourceLocalState sees the error
	// and does not emit spurious EXCHANGE_CLOSE frames while stopping.
	exchanges.Fail(ErrorData(InterruptException()));
	for (const auto &context : to_interrupt) {
		context->Interrupt();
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
		}
		stage_started = true;
		metrics->RecordWorkerStageStarted();
		if (ExecuteStage(*connection->context, task)) {
			metrics->RecordWorkerStageCompleted();
		}
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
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

bool WorkerQuery::IsStopping() {
	std::lock_guard<std::mutex> guard(lock);
	return stopping;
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
	if (exchange.kind == ExchangeKind::MATERIALIZED) {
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
			changed.wait(guard, [&]() { return stopping || failed || range_splitters.count(task.stage) > 0; });
			if (stopping || failed) {
				throw InterruptException();
			}
			splitters = std::move(range_splitters.at(task.stage));
			range_splitters.erase(task.stage);
		}
		RouteRangeCollection(*collection, exchange.range_keys, splitters, exchange.preserve_peers, *output, allocator);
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
		ClientConfig::GetConfig(context).get_result_collector = [&](ClientContext &, PreparedStatementData &prepared) {
			return unique_ptr<PhysicalOperator>(make_uniq<ExchangeSink>(prepared, exchange, output));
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
	return ApplyRuntimeFilters(plan, *root, task.stage);
}

void WorkerQuery::WaitForStart(uint32_t stage) {
	std::unique_lock<std::mutex> guard(lock);
	ready_stages++;
	if (ready_stages == message.tasks.size()) {
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_READY);
	}
	changed.wait(guard, [this]() { return stopping || running; });
	if (stopping) {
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
	changed.wait(guard, [&]() { return stopping || all_eager_only_arrived(); });
	if (stopping) {
		throw InterruptException();
	}
	changed.wait_until(guard, deadline, [&]() { return stopping || all_arrived(); });
	if (stopping) {
		throw InterruptException();
	}
}

PhysicalOperator &WorkerQuery::ApplyRuntimeFilters(PhysicalPlan &plan, PhysicalOperator &stage_root, uint32_t stage) {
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
					JoinKeyFilter::PushInto(keys, scan, target.column);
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
