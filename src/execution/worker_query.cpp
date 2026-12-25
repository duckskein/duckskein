#include "duckskein/execution/worker_query.hpp"

#include "duckdb/common/multi_file/multi_file_function.hpp"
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
#include "duckskein/exchange/exchange_sink.hpp"
#include "duckskein/exchange/join_key_tap.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/execution/worker_connection.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// Gives the exchange sources of a stage their rows.
class WorkerExchangeProvider : public ExchangeProvider {
public:
	explicit WorkerExchangeProvider(const QueryExchanges &exchanges_p) : exchanges(exchanges_p) {
	}
	OpenExchange Open(ClientContext &, const ExchangeSourceData &source) override {
		return exchanges.OpenInput(source.exchange);
	}

private:
	const QueryExchanges &exchanges;
};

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

// Sends the rows in their order. Only this thread sends, so it may wait for the consumer.
void SendInOrder(ClientContext &context, unique_ptr<QueryResult> result, const vector<LogicalType> &types,
                 ExchangeOutput &output) {
	QueryResultStream<ChunkFormat> stream(std::move(result));
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	const auto send = [&](unique_ptr<DataChunk> &rows) {
		while (!output.CanSend(InterruptState(signal))) {
			signal->Await();
		}
		output.Send(0, rows);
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

} // namespace

WorkerQuery::WorkerQuery(DatabaseInstance &db_p, const TransportSettings &settings_p, StartQueryMessage message_p)
    : db(db_p), settings(settings_p), message(std::move(message_p)),
      exchanges(db, message.position, message.workers.size() + 1, message.exchanges, message.exchange_credit_bytes,
                message.spool_directory) {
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
		// Without a connection, there is nobody to tell.
		if (error.Type() != ExceptionType::CONNECTION) {
			// The Coordinator would take a Worker that just leaves for lost, and not use it for the next queries.
			ReportError(error);
			link.Flush();
			Stop();
			link.Send(MessageType::QUERY_STOPPED);
			link.Flush();
		}
	}
	Stop();
	// If the connection has broken, the statement may have succeeded, but not without the report of this Worker.
	if (copy_report && copy_report->RowsSent()[0] == 0) {
		DiscardFiles();
	}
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
		{
			std::lock_guard<std::mutex> guard(lock);
			filters[received.id] = std::move(received.filter);
		}
		changed.notify_all();
		break;
	}
	case MessageType::STOP_QUERY: {
		Stop();
		if (DecodeMessage<StopQueryMessage>(payload).discard_files) {
			DiscardFiles();
		}
		exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_STOPPED);
		break;
	}
	default:
		exchanges.HandleMessage(Coordinator(), type, std::move(payload));
	}
}

void WorkerQuery::ConnectToWorkers() {
	// If the statement is cancelled while it starts, STOP_QUERY can come before RUN_QUERY. Nobody would wait for
	// threads that start after that.
	if (connected || stopped) {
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
	}
	exchanges.GetLink(Coordinator()).Send(MessageType::QUERY_FAILED, EncodeMessage(QueryFailedMessage {error}));
}

void WorkerQuery::Abort() {
	exchanges.GetLink(Coordinator()).Close();
}

void WorkerQuery::Stop() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (stopping) {
			return;
		}
		stopping = true;
		for (const auto &context : contexts) {
			context->Interrupt();
		}
	}
	changed.notify_all();
	// wakes the stages that wait for rows or for credit
	exchanges.Fail(ErrorData(InterruptException()));
	for (idx_t worker = 0; worker < Coordinator(); worker++) {
		if (worker != message.position) {
			exchanges.GetLink(worker).Close();
		}
	}
	for (auto &thread : threads) {
		thread.join();
	}
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return connected_workers == 0; });
	contexts.clear();
	stopped = true;
}

void WorkerQuery::DiscardFiles() {
	DeleteCopiedFiles(FileSystem::GetFileSystem(db), written_files, message.new_directory);
	written_files.clear();
}

void WorkerQuery::RunStage(const StageTask &task) {
	try {
		auto connection = Connection::CreateInternal(db);
		{
			std::lock_guard<std::mutex> guard(lock);
			if (stopping) {
				return;
			}
			contexts.push_back(connection.context);
		}
		ExecuteStage(*connection.context, task);
	} catch (const std::exception &ex) {
		ReportError(ErrorData(ex));
	}
}

void WorkerQuery::ExecuteStage(ClientContext &context, const StageTask &task) {
	context.registered_state->Insert(ExchangeProvider::STATE_KEY, make_shared_ptr<WorkerExchangeProvider>(exchanges));
	message.session.Apply(context);
	// The position of an error refers to the statement, which this session does not know. As JSON, the error keeps it.
	// See ThrowIfFailed.
	Settings::Set<ErrorsAsJSONSetting>(context, SetScope::SESSION, Value::BOOLEAN(true));

	const auto &exchange = exchanges.Get(task.stage);
	const auto &output = exchanges.GetOutput(task.stage);

	auto statement = make_uniq<LogicalPlanStatement>(make_uniq<LogicalStage>(
	    exchange.types, [&](PhysicalPlan &plan) -> PhysicalOperator & { return RestorePlan(context, task, plan); }));
	statement->query = StringUtil::Format("stage %u of query %s", task.stage, message.query_id);
	if (exchange.ordered) {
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
	exchanges.GetLink(Coordinator())
	    .Send(MessageType::STAGE_FINISHED,
	          EncodeMessage(StageFinishedMessage {task.stage, output->RowsSent(), output->BytesSent()}));
}

PhysicalOperator &WorkerQuery::RestorePlan(ClientContext &context, const StageTask &task, PhysicalPlan &plan) {
	// before functions such as now() are bound again
	MetaTransaction::Get(context).start_timestamp = message.transaction_start;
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
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(*root, scans);
	for (auto &scan : scans) {
		if (const auto files = dynamic_cast<const MultiFileBindData *>(scan.get().bind_data.get())) {
			VerifyScanFiles(context, *files);
		}
	}
	if (root->type == PhysicalOperatorType::COPY_TO_FILE) {
		copy_report = exchanges.GetOutput(task.stage);
		CopyListener::Attach(context, root->Cast<PhysicalCopyToFile>(), [this](const string &path) {
			{
				std::lock_guard<std::mutex> guard(lock);
				written_files.push_back(path);
			}
			// Should this process die, the Coordinator deletes the file.
			exchanges.GetLink(Coordinator()).Send(MessageType::FILE_CREATED, EncodeMessage(FileCreatedMessage {path}));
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
	const auto has_arrived = [&](const RuntimeFilter &filter) {
		return !filter.IsFor(stage) || filters.count(filter.id) > 0;
	};
	changed.wait(guard, [&]() {
		return stopping || (running && std::all_of(message.filters.begin(), message.filters.end(), has_arrived));
	});
	if (stopping) {
		throw InterruptException();
	}
}

PhysicalOperator &WorkerQuery::ApplyRuntimeFilters(PhysicalPlan &plan, PhysicalOperator &stage_root, uint32_t stage) {
	reference<PhysicalOperator> root = stage_root;
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(root, scans);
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
			{
				std::lock_guard<std::mutex> guard(lock);
				keys = filters.at(filter.id);
			}
			if (!target.scan.IsValid()) {
				if (target.column >= root.get().types.size()) {
					throw SerializationException("a runtime filter targets a column that the stage does not have");
				}
				root = JoinKeyFilter::PutAbove(keys, plan, root, target.column);
			} else if (target.scan.GetIndex() < scans.size()) {
				auto &scan = scans[target.scan.GetIndex()].get();
				if (target.column >= scan.column_ids.size()) {
					throw SerializationException("a runtime filter targets a column that the scan does not have");
				}
				JoinKeyFilter::PushInto(keys, scan, target.column);
			} else {
				throw SerializationException("a runtime filter is for a scan that the stage does not have");
			}
		}
	}
	return root;
}

} // namespace duckskein
} // namespace duckdb
