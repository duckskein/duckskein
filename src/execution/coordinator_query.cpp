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
	default:
		exchanges.HandleMessage(worker, type, std::move(payload));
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
