#pragma once

#include "duckdb/common/enums/result_ordering.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/helper/physical_result_sink.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/execution/query_messages.hpp"

#include <functional>
#include <mutex>

namespace duckdb {
namespace duckskein {

// Non-blocking coordination gate shared between WorkerQuery (network receiver) and ExchangeSink (executor threads)
// for a single adaptive REPARTITION exchange. Never blocks DuckDB executor threads: callers receive BLOCKED and are
// woken via InterruptState::Callback when ADAPTIVE_ROUTE arrives or the stage/query stops.
class AdaptiveRouteGate {
public:
	// Sets the Coordinator route decision. Returns false if a decision was already recorded (duplicate message);
	// returns true if recorded or if the gate was already cancelled during teardown.
	bool SetDecision(AdaptiveRouteMode mode, vector<uint64_t> hot_hashes);
	void Cancel();
	bool TryGetDecision(AdaptiveRouteMode &mode_out, const InterruptState &interrupt_state, bool &cancelled_out);
	// Safe to call without locking once TryGetDecision() returned true and !cancelled_out.
	bool IsHotHash(uint64_t hash) const {
		return hot_hashes.count(hash) > 0;
	}

private:
	std::mutex lock;
	bool decided = false;
	bool cancelled = false;
	AdaptiveRouteMode mode = AdaptiveRouteMode::NORMAL;
	unordered_set<uint64_t> hot_hashes;
	vector<InterruptState> waiters;
};

// Optional stage-boundary adaptive routing configuration attached to a REPARTITION ExchangeSink.
struct AdaptiveSinkConfig {
	static constexpr idx_t DEFAULT_BUFFER_BUDGET_BYTES = 2ULL * 1024ULL * 1024ULL;
	static constexpr idx_t DEFAULT_PROBE_SAMPLE_ROWS = 32768;

	AdaptiveRole role = AdaptiveRole::NONE;
	uint32_t pair_id = 0;
	idx_t self_consumer = 0;
	idx_t buffer_budget_bytes = DEFAULT_BUFFER_BUDGET_BYTES;
	idx_t probe_sample_rows = DEFAULT_PROBE_SAMPLE_ROWS;
	shared_ptr<AdaptiveRouteGate> route;
	std::function<void(const AdaptiveBuildStatsMessage &)> send_build_stats;
	std::function<void(const AdaptiveProbeStatsMessage &)> send_probe_stats;
};

// Coordinates error-wakeup registration between a stage's root sink GlobalSinkState and StageRunner so that if
// Pipeline::PreventSinkBlocking() drains blocked_tasks early during normal execution (e.g. LIMIT or empty hash-join
// probe), StageRunner re-arms `on_done` before parking and never misses a subsequent pipeline error.
class StageWakeHandle {
public:
	explicit StageWakeHandle(InterruptState on_done = InterruptState()) : on_done(std::move(on_done)) {
	}

	const InterruptState &CallbackState() const {
		return on_done;
	}
	void Attach(ClientContext &context, GlobalSinkState &state);
	void Detach();
	void Rearm(ClientContext &context);

private:
	std::mutex lock;
	optional_ptr<GlobalSinkState> gstate;
	bool detached = false;
	InterruptState on_done;
};

// Stands at the end of an unordered stage and streams rows directly through an ExchangeOutput on DuckDB's native
// TaskScheduler. Inherits PhysicalResultSink (BuildsOwnResult() == false) so SubmitInternalStatement schedules all
// pipelines asynchronously without blocking a caller thread, and wakes `on_done` when pipelines finish or fail.
class ExchangeSink : public PhysicalResultSink {
public:
	ExchangeSink(PreparedStatementData &statement, const Exchange &exchange, shared_ptr<ExchangeOutput> output,
	             AdaptiveSinkConfig adaptive = {}, shared_ptr<StageWakeHandle> wake_handle = nullptr,
	             std::function<void()> on_stage_finished = nullptr);

	string GetName() const override {
		return "DUCKSKEIN_EXCHANGE_SINK";
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override;
	SinkNextBatchType UpdateMinBatchIndex(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override;
	// The rows are streamed through the exchange, so the local QueryResult carries an empty collection.
	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override;

	bool ParallelSink() const override {
		return true;
	}
	bool SinkOrderDependent() const override {
		return false;
	}

private:
	void Send(idx_t destination, unique_ptr<DataChunk> &rows) const;
	void SendBroadcast(unique_ptr<DataChunk> &rows) const;
	void ComputeHashesAndNulls(DataChunk &chunk, LocalSinkState &local_state) const;
	void RouteChunk(DataChunk &chunk, LocalSinkState &local_state, AdaptiveRouteMode mode) const;
	SinkResultType RoutePacedChunk(DataChunk &src, idx_t &offset, LocalSinkState &local_state, AdaptiveRouteMode mode,
	                               const InterruptState &interrupt_state) const;

	const ExchangeKind kind;
	const vector<idx_t> hash_columns;
	const NullKeys null_keys;
	// Of the hash columns, those with integers that are hashed as BIGINT, so that keys of different types meet
	vector<bool> widened;
	const shared_ptr<ExchangeOutput> output;
	const AdaptiveSinkConfig adaptive;
	const shared_ptr<StageWakeHandle> wake_handle;
	const std::function<void()> on_stage_finished;
};

// Native order-preserving exchange sink running directly on DuckDB's TaskScheduler pipelines.
// Supports both BATCH_INDEX_ORDERED (parallel batch-indexed streaming) and SOURCE_ORDERED (single-threaded ordered
// streaming), honoring ExchangeOutput credit via BLOCKED / InterruptState::Callback and waking `on_done` on completion
// or error.
class OrderedExchangeSink : public PhysicalResultSink {
public:
	OrderedExchangeSink(PreparedStatementData &statement, ResultOrdering ordering, shared_ptr<ExchangeOutput> output,
	                    shared_ptr<StageWakeHandle> wake_handle = nullptr,
	                    std::function<void()> on_stage_finished = nullptr);

	string GetName() const override {
		return "DUCKSKEIN_ORDERED_EXCHANGE_SINK";
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override;
	SinkNextBatchType UpdateMinBatchIndex(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override;
	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override;

private:
	const shared_ptr<ExchangeOutput> output;
	const shared_ptr<StageWakeHandle> wake_handle;
	const std::function<void()> on_stage_finished;
};

// Wraps PhysicalResultSink for MATERIALIZED and RANGE stages so SubmitInternalStatement executes completely on
// DuckDB's TaskScheduler and wakes `on_done` immediately upon pipeline completion or error.
class StageCollectSink : public PhysicalResultSink {
public:
	StageCollectSink(PreparedStatementData &statement, ResultOrdering ordering,
	                 shared_ptr<StageWakeHandle> wake_handle);

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	SinkNextBatchType NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override;
	SinkNextBatchType UpdateMinBatchIndex(ExecutionContext &context, OperatorSinkNextBatchInput &input) const override;
	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override;

private:
	const shared_ptr<StageWakeHandle> wake_handle;
};

} // namespace duckskein
} // namespace duckdb
