#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/persistent/copy_output_lifecycle.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/running_queries.hpp"

#include <condition_variable>
#include <mutex>
#include <thread>

namespace duckdb {
class ClientContext;
class FileSystem;

namespace duckskein {

// A distributed query while it runs, on its Coordinator. Every Worker has a thread that talks to it.
class CoordinatorQuery {
public:
	CoordinatorQuery(ClientContext &context, shared_ptr<const DistributedPlan> plan);
	// Returns when no Worker works on the query any more, or cannot be reached.
	~CoordinatorQuery();

	CoordinatorQuery(const CoordinatorQuery &) = delete;
	CoordinatorQuery &operator=(const CoordinatorQuery &) = delete;

	void Start(ClientContext &context);

	OpenExchange OpenInput(uint32_t exchange) const {
		return exchanges.OpenInput(exchange);
	}

	const shared_ptr<ExchangeOutput> &GetOutput(uint32_t exchange) const {
		return exchanges.GetOutput(exchange);
	}
	// Must be called when the Coordinator has sent all rows of a stage that it runs itself.
	void FinishStage(uint32_t stage);
	// Adds the keys that a participant has for a runtime filter. The filter goes to the Workers when it is complete.
	void AddFilterKeys(idx_t participant, RuntimeFilterMessage contribution);

	// Makes the Workers and Coordinator delete the files that a COPY has written when the query ends.
	void DiscardFiles(string directory, string file_tag) {
		std::lock_guard<std::mutex> guard(lock);
		discard_files = true;
		copy_directory_path = std::move(directory);
		copy_file_tag = std::move(file_tag);
	}

	// Describes the stages that the rows of an exchange went through, once the last row has arrived.
	InsertionOrderPreservingMap<string> DescribeStages(uint32_t exchange);

private:
	// How long to wait for the Workers at the end of the query
	static constexpr idx_t STOP_TIMEOUT_MS = 5000;
	// How long to wait for the reports of stages whose rows have arrived
	static constexpr idx_t REPORT_TIMEOUT_MS = 1000;

	// What the participants of a stage have reported about it
	struct StageStatistics {
		idx_t finished_participants = 0;
		// Of the participant that has sent the most
		idx_t most_rows_sent = 0;
		// Of each consumer
		vector<idx_t> rows;
		idx_t bytes = 0;
	};

	void ServeWorker(idx_t worker);
	StartQueryMessage CreateStartMessage(idx_t worker) const;
	void HandleMessage(idx_t worker, MessageType type, AllocatedData payload);
	void AddStatistics(const StageFinishedMessage &finished);
	bool HasFinished(uint32_t stage) const;
	void SendToWorkers(const vector<idx_t> &participants, MessageType type,
	                   const shared_ptr<const MemoryStream> &payload = nullptr);
	void SetStopped(idx_t worker);
	void Fail(const ErrorData &error, optional_idx worker = optional_idx());

	const shared_ptr<const DistributedPlan> plan;
	const string query_id;
	const TransportSettings settings;
	const SessionSemanticsManifest session;
	const timestamp_t transaction_start;
	const idx_t exchange_credit_bytes;
	FileSystem &fs;
	// Empty if no exchange goes through files
	const string spool_directory;
	QueryExchanges exchanges;
	const shared_ptr<RunningQueries> running_queries;
	DatabaseInstance &db;

	struct FilterState {
		// Until it is complete
		shared_ptr<JoinKeyFilter> keys;
		unordered_set<idx_t> contributors;
		// For EXPLAIN ANALYZE
		string description;
	};

	std::mutex lock;
	std::condition_variable changed;
	idx_t ready_workers = 0;
	// Whether nothing has to be awaited from the Worker any more: it has stopped the query, or is gone, or has never
	// been asked
	vector<bool> stopped_workers;
	vector<StageStatistics> statistics;
	vector<FilterState> filters;
	bool failed = false;
	bool stopping = false;
	bool discard_files = false;
	string copy_directory_path;
	string copy_file_tag;
	vector<string> created_files;

	vector<std::thread> threads;
};

// Runs the distributed queries of a connection. A query starts when the first operator needs it, and ends with the
// statement.
class CoordinatorState : public ExchangeProvider {
public:
	static shared_ptr<CoordinatorState> Get(ClientContext &context);

	// Returns the running query of the statement, which has this plan.
	shared_ptr<CoordinatorQuery> GetQuery(ClientContext &context, const shared_ptr<const DistributedPlan> &plan);
	OpenExchange Open(ClientContext &context, const ExchangeSourceData &source) override;
	InsertionOrderPreservingMap<string> DescribeStages(uint32_t exchange) override;

	// Prepares the directory that the Workers copy to. Unless the COPY is committed, the end of the statement deletes
	// what the statement has written, and the files that it would have replaced stay.
	void BeginCopy(ClientContext &context, const string &directory, CopyOverwriteMode overwrite_mode, string file_tag);
	void CommitCopy(ClientContext &context);

	void StatementEnd(ClientContext &context) override;

private:
	std::mutex lock;
	shared_ptr<CoordinatorQuery> query;
	// Until the COPY is committed
	unique_ptr<CopyOutputLifecycle> copy_directory;
	string copy_directory_path;
	string copy_file_tag;
	vector<string> replaced_files;
};

} // namespace duckskein
} // namespace duckdb
