#include "duckskein/execution/distributed_retry.hpp"

#include "duckdb/common/deque.hpp"
#include "duckdb/common/enums/result_ordering.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/execution/operator/helper/physical_result_sink.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/buffered_data/buffered_data.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/execution/worker_query.hpp"

#include <condition_variable>
#include <mutex>

namespace duckdb {
namespace duckskein {

namespace {

enum class PopStatus : uint8_t { CHUNK, RETRY, FATAL_ERROR, FINISHED, BLOCKED };

// Coordinates one execution attempt between the inner Executor's RetryAttemptSink, CoordinatorQuery's failure hook,
// the outer DistributedRetrySource consumer, and RetryResultCollector's streaming completion tracking.
struct AttemptChannel : public enable_shared_from_this<AttemptChannel> {
	static constexpr idx_t MAX_BUFFERED_CHUNKS = 4;

	AttemptChannel(bool batch_ordered_p, bool can_retry_p, bool local_fallback_p, optional_idx constant_limit_p,
	               idx_t max_buffered_chunks_p, ClientContext &context_p)
	    : batch_ordered(batch_ordered_p), can_retry(can_retry_p), local_fallback(local_fallback_p),
	      constant_limit(constant_limit_p), max_buffered_chunks(MaxValue<idx_t>(max_buffered_chunks_p, 1)),
	      context(context_p) {
	}

	// Called by CoordinatorQuery strictly before exchanges.Fail(error), guaranteeing that any ExchangeSource
	// subsequently awakened observes `coordinator_failed == true` and parks without polluting context.interrupt_state.
	void OnCoordinatorFailure(const ErrorData &error) {
		InterruptState wake_consumer;
		bool do_wake_consumer = false;
		vector<InterruptState> wake_sinks;
		{
			std::lock_guard<std::mutex> guard(lock);
			// Ignore late Worker failures arriving after the attempt has already produced all required rows (e.g.
			// LIMIT 1 closed exchanges while slow Workers later failed with a SQL error).
			if (inner_completed || producer_finished || coordinator_failed || consumer_closed) {
				return;
			}
			coordinator_failed = true;
			if (can_retry && !first_row_yielded && !context.IsInterrupted() && IsRetryableWorkerError(error)) {
				retry_triggered = true;
				fifo_chunks.clear();
				pending_batches.clear();
				total_buffered_chunks = 0;
			} else if (!fatal_error.HasError()) {
				fatal_error = error;
			}
			WakeConsumerLocked(wake_consumer, do_wake_consumer);
			wake_sinks.swap(sink_waiters);
		}
		cv.notify_all();
		for (auto &waiter : wake_sinks) {
			waiter.Callback();
		}
		if (do_wake_consumer) {
			wake_consumer.Callback();
		}
	}

	void OnInnerExecutorError(const ErrorData &error) {
		InterruptState wake_consumer;
		bool do_wake_consumer = false;
		vector<InterruptState> wake_sinks;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (inner_completed || producer_finished || retry_triggered || consumer_closed) {
				return;
			}
			if (!fatal_error.HasError()) {
				fatal_error = error;
			}
			WakeConsumerLocked(wake_consumer, do_wake_consumer);
			wake_sinks.swap(sink_waiters);
		}
		cv.notify_all();
		for (auto &waiter : wake_sinks) {
			waiter.Callback();
		}
		if (do_wake_consumer) {
			wake_consumer.Callback();
		}
	}

	bool ShouldSuppressExchangeError() const {
		std::lock_guard<std::mutex> guard(lock);
		return coordinator_failed || consumer_closed || inner_completed || producer_finished;
	}

	bool IsRetryTriggered() const {
		std::lock_guard<std::mutex> guard(lock);
		return retry_triggered;
	}

	bool IsConsumerClosed() const {
		std::lock_guard<std::mutex> guard(lock);
		return consumer_closed;
	}

	bool IsInnerCompleted() const {
		std::lock_guard<std::mutex> guard(lock);
		return inner_completed || producer_finished;
	}

	bool HasFatalError() const {
		std::lock_guard<std::mutex> guard(lock);
		return fatal_error.HasError();
	}

	ErrorData GetFatalError() const {
		std::lock_guard<std::mutex> guard(lock);
		return fatal_error;
	}

	bool AllProducedDelivered() const {
		std::lock_guard<std::mutex> guard(lock);
		return !had_unconsumed_chunks && !dropped_after_close && sunk_chunks == produced_chunks;
	}

	SinkResultType CheckCanAccept(optional_idx batch_idx, optional_idx min_batch_idx,
	                              const InterruptState &interrupt_state) {
		InterruptState wake_consumer;
		bool do_wake_consumer = false;
		vector<InterruptState> wake_sinks;
		SinkResultType result = SinkResultType::NEED_MORE_INPUT;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (consumer_closed) {
				dropped_after_close = true;
				return SinkResultType::FINISHED;
			}
			if (IsAbortedLocked()) {
				return SinkResultType::FINISHED;
			}
			if (batch_ordered && min_batch_idx.IsValid()) {
				AdvanceMinBatchLocked(min_batch_idx.GetIndex(), wake_consumer, do_wake_consumer, wake_sinks);
			}
			const bool full =
			    batch_ordered
			        ? (fifo_chunks.size() >= max_buffered_chunks ||
			           (batch_idx.GetIndex() > min_active_batch && total_buffered_chunks >= max_buffered_chunks))
			        : (fifo_chunks.size() >= max_buffered_chunks);
			if (full) {
				sink_waiters.push_back(interrupt_state);
				result = SinkResultType::BLOCKED;
			}
		}
		if (do_wake_consumer) {
			cv.notify_all();
			wake_consumer.Callback();
		}
		for (auto &waiter : wake_sinks) {
			waiter.Callback();
		}
		return result;
	}

	SinkResultType AppendChunk(unique_ptr<DataChunk> chunk, optional_idx batch_idx) {
		InterruptState wake_consumer;
		bool do_wake_consumer = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (consumer_closed) {
				dropped_after_close = true;
				return SinkResultType::FINISHED;
			}
			if (IsAbortedLocked()) {
				return SinkResultType::FINISHED;
			}
			produced_chunks++;
			if (batch_ordered && batch_idx.GetIndex() > min_active_batch) {
				pending_batches[batch_idx.GetIndex()].push_back(std::move(chunk));
				total_buffered_chunks++;
			} else {
				if (batch_ordered) {
					FlushReadyBatchesLocked(wake_consumer, do_wake_consumer);
				}
				flushed_rows += chunk->size();
				fifo_chunks.push_back(std::move(chunk));
				total_buffered_chunks++;
				if (constant_limit.IsValid() && flushed_rows >= constant_limit.GetIndex()) {
					inner_completed = true;
				}
				WakeConsumerLocked(wake_consumer, do_wake_consumer);
			}
		}
		if (do_wake_consumer) {
			cv.notify_all();
			wake_consumer.Callback();
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	void UpdateMinBatch(idx_t min_batch_index) {
		InterruptState wake_consumer;
		bool do_wake_consumer = false;
		vector<InterruptState> wake_sinks;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!batch_ordered || IsAbortedLocked()) {
				return;
			}
			AdvanceMinBatchLocked(min_batch_index, wake_consumer, do_wake_consumer, wake_sinks);
		}
		if (do_wake_consumer) {
			cv.notify_all();
			wake_consumer.Callback();
		}
		for (auto &waiter : wake_sinks) {
			waiter.Callback();
		}
	}

	// Marks inner root pipelines complete (via Combine or top-level constant LIMIT). Returns true iff every produced
	// chunk has already been sunk into the outer BufferedData.
	bool MarkInnerCompleted() {
		std::lock_guard<std::mutex> guard(lock);
		if (IsAbortedLocked()) {
			return false;
		}
		inner_completed = true;
		return !consumer_closed && !had_unconsumed_chunks && !dropped_after_close && sunk_chunks == produced_chunks;
	}

	// Called by RetryAttemptSink::Finalize() once all inner pipelines finished. Returns true iff every produced chunk
	// has already been sunk into the outer BufferedData.
	bool FinishProducer() {
		InterruptState wake_consumer;
		bool do_wake_consumer = false;
		bool all_sunk = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (IsAbortedLocked()) {
				return false;
			}
			if (batch_ordered) {
				min_active_batch = NumericLimits<idx_t>::Maximum();
				FlushReadyBatchesLocked(wake_consumer, do_wake_consumer);
			}
			producer_finished = true;
			inner_completed = true;
			all_sunk =
			    !consumer_closed && !had_unconsumed_chunks && !dropped_after_close && sunk_chunks == produced_chunks;
			WakeConsumerLocked(wake_consumer, do_wake_consumer);
		}
		cv.notify_all();
		if (do_wake_consumer) {
			wake_consumer.Callback();
		}
		return all_sunk;
	}

	// Called by RetryResultCollector::Sink() once a chunk has been appended to the outer BufferedData. Returns true
	// when the query's full required output is now present in BufferedData.
	bool OnOuterChunkSunk(idx_t chunk_size, bool allow_chunk_format) {
		std::lock_guard<std::mutex> guard(lock);
		sunk_chunks++;
		sunk_rows += chunk_size;
		if (!allow_chunk_format || retry_triggered || fatal_error.HasError()) {
			return false;
		}
		if (constant_limit.IsValid() && sunk_rows >= constant_limit.GetIndex()) {
			inner_completed = true;
			return true;
		}
		return (inner_completed || producer_finished) && !had_unconsumed_chunks && !dropped_after_close &&
		       sunk_chunks == produced_chunks;
	}

	PopStatus PopForConsumer(unique_ptr<DataChunk> &out_chunk, ErrorData &out_error,
	                         const InterruptState &interrupt_state, bool can_park) {
		vector<InterruptState> wake_sinks;
		PopStatus status = PopStatus::BLOCKED;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (retry_triggered) {
				return PopStatus::RETRY;
			}
			if (!inner_completed && !producer_finished && fatal_error.HasError()) {
				out_error = fatal_error;
				return PopStatus::FATAL_ERROR;
			}
			if (!fifo_chunks.empty()) {
				out_chunk = std::move(fifo_chunks.front());
				fifo_chunks.pop_front();
				total_buffered_chunks--;
				if (out_chunk->size() > 0) {
					// Atomic point of no return: once any row leaves to the outer pipeline, retries are disabled.
					first_row_yielded = true;
				}
				wake_sinks.swap(sink_waiters);
				status = PopStatus::CHUNK;
			} else if (producer_finished) {
				status = PopStatus::FINISHED;
			} else if (can_park) {
				consumer_waiter = interrupt_state;
				has_consumer_waiter = true;
				status = PopStatus::BLOCKED;
			}
		}
		for (auto &waiter : wake_sinks) {
			waiter.Callback();
		}
		return status;
	}

	void CloseConsumer() {
		vector<InterruptState> wake_sinks;
		{
			std::lock_guard<std::mutex> guard(lock);
			consumer_closed = true;
			if (!fifo_chunks.empty() || !pending_batches.empty() || sunk_chunks < produced_chunks) {
				had_unconsumed_chunks = true;
			}
			has_consumer_waiter = false;
			fifo_chunks.clear();
			pending_batches.clear();
			total_buffered_chunks = 0;
			wake_sinks.swap(sink_waiters);
		}
		cv.notify_all();
		for (auto &waiter : wake_sinks) {
			waiter.Callback();
		}
	}

	const bool batch_ordered;
	const bool can_retry;
	const bool local_fallback;
	const optional_idx constant_limit;
	const idx_t max_buffered_chunks;
	ClientContext &context;

	mutable std::mutex lock;
	std::condition_variable cv;

	bool first_row_yielded = false;
	bool coordinator_failed = false;
	bool retry_triggered = false;
	ErrorData fatal_error;
	bool inner_completed = false;
	bool producer_finished = false;
	bool consumer_closed = false;
	bool had_unconsumed_chunks = false;
	bool dropped_after_close = false;

	idx_t produced_chunks = 0;
	idx_t sunk_chunks = 0;
	idx_t sunk_rows = 0;
	idx_t flushed_rows = 0;

	deque<unique_ptr<DataChunk>> fifo_chunks;
	map<idx_t, vector<unique_ptr<DataChunk>>> pending_batches;
	idx_t min_active_batch = 0;
	idx_t total_buffered_chunks = 0;

	bool has_consumer_waiter = false;
	InterruptState consumer_waiter;
	vector<InterruptState> sink_waiters;

private:
	bool IsAbortedLocked() const {
		return retry_triggered || coordinator_failed || fatal_error.HasError() || consumer_closed;
	}

	void WakeConsumerLocked(InterruptState &out, bool &do_wake) {
		if (has_consumer_waiter) {
			out = std::move(consumer_waiter);
			has_consumer_waiter = false;
			do_wake = true;
		}
	}

	void AdvanceMinBatchLocked(idx_t new_min, InterruptState &wake_consumer, bool &do_wake,
	                           vector<InterruptState> &wake_sinks) {
		if (new_min > min_active_batch) {
			min_active_batch = new_min;
			// A parked higher-batch producer may now own `min_active_batch` and must resume to make forward progress.
			wake_sinks.insert(wake_sinks.end(), std::make_move_iterator(sink_waiters.begin()),
			                  std::make_move_iterator(sink_waiters.end()));
			sink_waiters.clear();
		}
		FlushReadyBatchesLocked(wake_consumer, do_wake);
	}

	void FlushReadyBatchesLocked(InterruptState &wake_consumer, bool &do_wake) {
		bool flushed_any = false;
		while (!pending_batches.empty() && pending_batches.begin()->first <= min_active_batch) {
			for (auto &chunk : pending_batches.begin()->second) {
				flushed_rows += chunk->size();
				fifo_chunks.push_back(std::move(chunk));
				flushed_any = true;
			}
			pending_batches.erase(pending_batches.begin());
		}
		if (constant_limit.IsValid() && flushed_rows >= constant_limit.GetIndex()) {
			inner_completed = true;
		}
		if (flushed_any) {
			WakeConsumerLocked(wake_consumer, do_wake);
		}
	}
};

// Guards access to `outer_executor` from background callbacks (WorkerTaskPump::on_idle_poll and
// RetryErrorRelayTask::Reschedule). Detach() acquires `lock` and clears `outer` strictly inside
// ~DistributedRetryLocalState() before Executor::CancelTasks() / FinishExecution() clears `pipelines`.
struct OuterExecutorGate {
	std::mutex lock;
	Executor *outer = nullptr;

	void Attach(Executor *exec) {
		std::lock_guard<std::mutex> guard(lock);
		outer = exec;
	}

	Executor *Detach() {
		std::lock_guard<std::mutex> guard(lock);
		Executor *prev = outer;
		outer = nullptr;
		return prev;
	}

	void PushErrorIfAlive(ErrorData err) {
		std::lock_guard<std::mutex> guard(lock);
		if (outer) {
			outer->PushError(std::move(err));
		}
	}
};

bool IsNonRetryableInnerError(const ErrorData &error) {
	return error.HasError() && error.Type() != ExceptionType::INTERRUPT && !IsRetryableWorkerError(error);
}

// Relays any error from `inner_executor` to `outer_gate` BEFORE waking the outer consumer via `channel`, preventing
// ClientContext::ExecuteTaskInternal() from observing context.interrupt_state before outer_executor->HasError().
// Non-retryable SQL/data/OOM errors always relay through `outer_gate` regardless of channel retry/completion flags.
bool RelayInnerErrorIfPresent(Executor &inner_executor, OuterExecutorGate &outer_gate, AttemptChannel &channel) {
	if (!inner_executor.HasError()) {
		return false;
	}
	auto err = inner_executor.GetError();
	const bool non_retryable = IsNonRetryableInnerError(err);
	if (!non_retryable && (channel.IsRetryTriggered() || channel.IsConsumerClosed() || channel.IsInnerCompleted())) {
		return true;
	}
	outer_gate.PushErrorIfAlive(err);
	channel.OnInnerExecutorError(err);
	return true;
}

// Attached to RetryAttemptGlobalSinkState's blocked_tasks so inner_executor->InterruptPipelines() (triggered on a
// Coordinator-side SQL error or user interrupt inside the inner Executor) synchronously relays the exact error to the
// outer Executor before context.interrupt_state can mask it as InterruptException.
class RetryErrorRelayTask : public Task {
public:
	RetryErrorRelayTask(shared_ptr<OuterExecutorGate> outer_gate_p, Executor &inner_executor_p,
	                    weak_ptr<AttemptChannel> channel_p)
	    : outer_gate(std::move(outer_gate_p)), inner_executor(inner_executor_p), weak_channel(std::move(channel_p)) {
	}

	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}

	void Reschedule() override {
		auto channel = weak_channel.lock();
		if (!channel) {
			return;
		}
		RelayInnerErrorIfPresent(inner_executor, *outer_gate, *channel);
	}

private:
	const shared_ptr<OuterExecutorGate> outer_gate;
	Executor &inner_executor;
	const weak_ptr<AttemptChannel> weak_channel;
};

class RetryAttemptGlobalSinkState : public GlobalSinkState {
public:
	RetryAttemptGlobalSinkState(shared_ptr<AttemptChannel> channel_p,
	                            shared_ptr<RootPipelineCompletionTracker> tracker_p, shared_ptr<Task> relay_task_p)
	    : channel(std::move(channel_p)), tracker(std::move(tracker_p)), relay_task(std::move(relay_task_p)) {
		if (relay_task) {
			annotated_lock_guard<annotated_mutex> guard(lock);
			BlockTask(InterruptState(weak_ptr<Task>(relay_task)));
		}
	}

	idx_t MaxThreads(idx_t source_max_threads) override {
		if (tracker) {
			tracker->OnParallelPipelineScheduled(MaxValue<idx_t>(source_max_threads, 1));
		}
		return source_max_threads;
	}

	shared_ptr<AttemptChannel> channel;
	shared_ptr<RootPipelineCompletionTracker> tracker;
	shared_ptr<Task> relay_task;
};

class RetryAttemptLocalSinkState : public LocalSinkState {
public:
	idx_t current_batch = 0;
};

// Root sink for the inner Executor of each attempt, mirroring DistributedResultSink's ordering and completion tracking.
class RetryAttemptSink : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	RetryAttemptSink(PhysicalPlan &physical_plan, PhysicalOperator &plan_p, ResultOrdering ordering_p,
	                 shared_ptr<AttemptChannel> channel_p, shared_ptr<RootPipelineCompletionTracker> tracker_p,
	                 shared_ptr<Task> relay_task_p, bool outer_is_chunk_format_p)
	    : PhysicalOperator(physical_plan, TYPE, plan_p.types, plan_p.estimated_cardinality), plan(plan_p),
	      ordering(ordering_p), channel(std::move(channel_p)), tracker(std::move(tracker_p)),
	      relay_task(std::move(relay_task_p)), outer_is_chunk_format(outer_is_chunk_format_p) {
	}

	bool IsSink() const override {
		return true;
	}
	bool ParallelSink() const override {
		return ordering != ResultOrdering::SOURCE_ORDERED;
	}
	bool SinkOrderDependent() const override {
		return !BatchOrdered();
	}
	OperatorPartitionInfo RequiredPartitionInfo() const override {
		if (BatchOrdered()) {
			return OperatorPartitionInfo::BatchIndex();
		}
		return PhysicalOperator::RequiredPartitionInfo();
	}
	PipelineExternalInputSupport GetExternalInputSupport() const override {
		if (BatchOrdered()) {
			return PipelineExternalInputSupport::SUPPORTED;
		}
		return PhysicalOperator::GetExternalInputSupport();
	}

	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override {
		// Eagerly install sink_state (with RetryErrorRelayTask parked in blocked_tasks) before any child pipeline runs
		// so inner_executor->InterruptPipelines() synchronously relays child-pipeline SQL/data/OOM errors to
		// outer_executor before ClientContext::ExecuteTaskInternal() can observe context.interrupt_state.
		sink_state = GetGlobalSinkState(current.GetClientContext());
		auto &state = meta_pipeline.GetState();
		state.SetPipelineSource(current, *this);
		auto &child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(current, *this);
		child_meta_pipeline.Build(plan);
		vector<shared_ptr<Pipeline>> sink_pipelines;
		meta_pipeline.GetChildren().back()->GetPipelines(sink_pipelines, /*recursive=*/false);
		tracker->ResetForPipelines(sink_pipelines, plan);
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &) const override {
		return make_uniq<RetryAttemptGlobalSinkState>(channel, tracker, relay_task);
	}
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override {
		if (context.pipeline) {
			tracker->OnGetLocalSinkState(*context.pipeline);
		}
		return make_uniq<RetryAttemptLocalSinkState>();
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		if (chunk.size() == 0) {
			return SinkResultType::NEED_MORE_INPUT;
		}
		auto &gstate = input.global_state.Cast<RetryAttemptGlobalSinkState>();
		auto &lstate = input.local_state.Cast<RetryAttemptLocalSinkState>();
		optional_idx batch_idx;
		optional_idx min_batch_idx;
		if (BatchOrdered()) {
			batch_idx = lstate.partition_info.batch_index.GetIndex();
			min_batch_idx = lstate.partition_info.min_batch_index.GetIndex();
			lstate.current_batch = batch_idx.GetIndex();
		}
		const auto can_accept = gstate.channel->CheckCanAccept(batch_idx, min_batch_idx, input.interrupt_state);
		if (can_accept != SinkResultType::NEED_MORE_INPUT) {
			return can_accept;
		}
		auto copy = make_uniq<DataChunk>();
		copy->Initialize(BufferAllocator::Get(context.client), types, chunk.size());
		chunk.Copy(*copy);
		const auto appended = gstate.channel->AppendChunk(std::move(copy), batch_idx);
		if (appended == SinkResultType::FINISHED) {
			return appended;
		}
		if (tracker->OnSinkChunk(chunk.size(), input.local_state, /*blocked=*/false,
		                         /*allow_immediate_limit=*/!BatchOrdered())) {
			MaybeMarkCompleted(context.client, gstate.channel->MarkInnerCompleted());
		}
		return appended;
	}

	SinkNextBatchType NextBatch(ExecutionContext &, OperatorSinkNextBatchInput &input) const override {
		if (BatchOrdered()) {
			auto &gstate = input.global_state.Cast<RetryAttemptGlobalSinkState>();
			auto &lstate = input.local_state.Cast<RetryAttemptLocalSinkState>();
			lstate.current_batch = lstate.partition_info.batch_index.GetIndex();
			gstate.channel->UpdateMinBatch(lstate.partition_info.min_batch_index.GetIndex());
		}
		return SinkNextBatchType::READY;
	}

	SinkNextBatchType UpdateMinBatchIndex(ExecutionContext &, OperatorSinkNextBatchInput &input) const override {
		if (BatchOrdered()) {
			auto &gstate = input.global_state.Cast<RetryAttemptGlobalSinkState>();
			gstate.channel->UpdateMinBatch(input.local_state.partition_info.min_batch_index.GetIndex());
		}
		return SinkNextBatchType::READY;
	}

	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override {
		auto &gstate = input.global_state.Cast<RetryAttemptGlobalSinkState>();
		if (BatchOrdered()) {
			gstate.channel->UpdateMinBatch(input.local_state.partition_info.min_batch_index.GetIndex());
		}
		if (context.pipeline && tracker->OnCombine(context.client, *context.pipeline)) {
			MaybeMarkCompleted(context.client, gstate.channel->MarkInnerCompleted());
		}
		return SinkCombineResultType::FINISHED;
	}

	SinkFinalizeType Finalize(Pipeline &, Event &, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<RetryAttemptGlobalSinkState>();
		MaybeMarkCompleted(context, gstate.channel->FinishProducer());
		return SinkFinalizeType::READY;
	}

private:
	bool BatchOrdered() const {
		return ordering == ResultOrdering::BATCH_INDEX_ORDERED;
	}

	void MaybeMarkCompleted(ClientContext &context, bool all_sunk) const {
		if (!all_sunk || channel->local_fallback || !outer_is_chunk_format) {
			return;
		}
		CoordinatorState::Get(context)->OnRootPipelinesCombined(context);
	}

	PhysicalOperator &plan;
	const ResultOrdering ordering;
	shared_ptr<AttemptChannel> channel;
	shared_ptr<RootPipelineCompletionTracker> tracker;
	shared_ptr<Task> relay_task;
	const bool outer_is_chunk_format;
};

ResultOrdering ChooseOrdering(ClientContext &context, PhysicalOperator &root) {
	if (!PhysicalPlanGenerator::PreserveInsertionOrder(context, root)) {
		return ResultOrdering::UNORDERED;
	}
	if (!PhysicalPlanGenerator::UseBatchIndex(context, root)) {
		return ResultOrdering::SOURCE_ORDERED;
	}
	return ResultOrdering::BATCH_INDEX_ORDERED;
}

PlacementRecord MakeLocalFallbackPlacement(const string &cluster_name, const string &reason) {
	PlacementRecord record;
	record.execution_mode = "local";
	record.reason = reason;
	record.cluster_name = cluster_name;
	return record;
}

// Owns the active attempt lifecycle across DistributedRetrySource and RetryResultCollector.
class AttemptController {
public:
	explicit AttemptController(RetryExecutionSpec spec_p)
	    : physical_plan(*spec_p.physical_plan), native(*spec_p.native), cluster_name(std::move(spec_p.cluster_name)),
	      execution_mode(spec_p.execution_mode), retries_remaining(spec_p.max_retries),
	      replan(std::move(spec_p.replan)), pending_initial(std::move(spec_p.initial_attempt)),
	      outer_gate(make_shared_ptr<OuterExecutorGate>()) {
	}

	~AttemptController() {
		ShutDown();
		if (pending_initial.changes) {
			pending_initial.changes->Keep();
			pending_initial.changes.reset();
		}
	}

	void SetOuterBuffer(shared_ptr<BufferedData> buf) {
		std::lock_guard<std::mutex> guard(state_lock);
		outer_is_chunk_format = buf && buf->Format().Is<ChunkFormat>();
		outer_buffer = std::move(buf);
	}

	void EnsureStarted(ClientContext &ctx) {
		if (started) {
			return;
		}
		started = true;
		context = &ctx;
		outer_gate->Attach(&Executor::Get(ctx));
		auto initial = std::move(pending_initial);
		LaunchAttempt(std::move(initial), /*is_retry=*/false);
	}

	// Non-blocking fence called from ~DistributedRetryLocalState() strictly before outer_executor->pipelines.clear().
	// Never calls inner_executor->CancelTasks() here because an inner PipelineTask waking the outer task via
	// InterruptState::Callback() can drop the last shared_ptr to the outer PipelineTask on its own stack.
	void OnOuterLocalStateDestroyed() {
		Executor *saved_outer = outer_gate->Detach();
		shared_ptr<AttemptChannel> ch;
		ErrorData pending_error;
		{
			std::lock_guard<std::mutex> guard(state_lock);
			ch = active_channel;
			if (inner_executor && inner_executor->HasError()) {
				pending_error = inner_executor->GetError();
			}
		}
		if (ch) {
			if (!pending_error.HasError()) {
				pending_error = ch->GetFatalError();
			}
			ch->CloseConsumer();
		}
		if (saved_outer) {
			if (pending_error.HasError() && !saved_outer->HasError()) {
				saved_outer->PushError(pending_error);
			}
			outer_had_error = saved_outer->HasError();
		}
	}

	void ShutDown() {
		// Fence outer_executor if OnOuterLocalStateDestroyed() did not run (e.g., cancelled before LocalState).
		if (Executor *saved_outer = outer_gate->Detach()) {
			outer_had_error = saved_outer->HasError();
		}
		if (!context) {
			return;
		}
		TearDownAttempt(/*for_retry=*/false);
		if (attempt_changes) {
			attempt_changes->Keep();
			attempt_changes.reset();
		}
		if (local_fallback_active && !fallback_outcome_recorded) {
			fallback_outcome_recorded = true;
			MetricsRegistry::Get(*context->db)->RecordCoordinatorQueryCancelled();
		}
		context = nullptr;
	}

	void OnOuterChunkSunk(ClientContext &client, idx_t chunk_size, bool allow_chunk_format) {
		shared_ptr<AttemptChannel> channel;
		{
			std::lock_guard<std::mutex> guard(state_lock);
			channel = active_channel;
		}
		if (channel && channel->OnOuterChunkSunk(chunk_size, allow_chunk_format) && !channel->local_fallback) {
			CoordinatorState::Get(client)->OnRootPipelinesCombined(client);
		}
	}

	bool IsAttemptCompleteOnClose(ClientContext &client) {
		shared_ptr<AttemptChannel> channel;
		shared_ptr<RootPipelineCompletionTracker> tracker;
		bool chunk_format = false;
		ResultOrdering ordering = ResultOrdering::UNORDERED;
		idx_t completed = 0;
		idx_t total = 0;
		bool inner_has_error = false;
		{
			std::lock_guard<std::mutex> guard(state_lock);
			channel = active_channel;
			tracker = active_tracker;
			chunk_format = outer_is_chunk_format;
			ordering = inner_ordering;
			if (inner_executor) {
				completed = inner_executor->GetCompletedPipelines();
				total = inner_executor->GetTotalPipelines();
				inner_has_error = inner_executor->HasError();
			}
		}
		if (!channel || client.IsInterrupted() || inner_has_error || channel->IsRetryTriggered() ||
		    channel->HasFatalError() || !channel->AllProducedDelivered()) {
			return false;
		}
		if (channel->IsInnerCompleted() || (total > 0 && completed >= total)) {
			return true;
		}
		const bool allow_cte = ordering != ResultOrdering::BATCH_INDEX_ORDERED && chunk_format;
		return tracker && tracker->IsBufferedCteCompleteOnClose(client, completed, total, allow_cte);
	}

	SourceResultType GetData(ClientContext &client, DataChunk &output, const InterruptState &interrupt_state) {
		EnsureStarted(client);
		auto &scheduler = TaskScheduler::GetScheduler(client);
		const bool single_threaded = scheduler.NumberOfThreads() <= 1;

		while (true) {
			// Check inner_executor errors BEFORE client.IsInterrupted(): a Coordinator-side SQL/data/OOM error inside
			// inner_executor sets context.interrupt_state = INTERRUPTED via Executor::InterruptPipelines(), which must
			// never mask the real error as InterruptException or misrecord local fallback metrics as cancelled.
			CheckAndThrowInnerError();
			unique_ptr<DataChunk> ready_chunk;
			ErrorData fatal_error;
			const bool can_park = !single_threaded && !HasRunnableInnerTask(scheduler);
			const auto status = active_channel->PopForConsumer(ready_chunk, fatal_error, interrupt_state, can_park);

			switch (status) {
			case PopStatus::CHUNK:
				output.Reference(*ready_chunk);
				held_chunk = std::move(ready_chunk);
				return SourceResultType::HAVE_MORE_OUTPUT;

			case PopStatus::FINISHED:
				held_chunk.reset();
				outer_gate->Detach();
				RecordFallbackOutcome(/*failed=*/false, /*interrupted=*/false);
				return SourceResultType::FINISHED;

			case PopStatus::FATAL_ERROR:
				ThrowFatalError(std::move(fatal_error));

			case PopStatus::RETRY:
				held_chunk.reset();
				RetryAfterFailure(client);
				continue;

			case PopStatus::BLOCKED:
				if (client.IsInterrupted()) {
					CheckAndThrowInnerError();
					RecordFallbackOutcome(/*failed=*/false, /*interrupted=*/true);
					throw InterruptException();
				}
				try {
					client.BlockingInterruptCheck();
				} catch (...) {
					RecordFallbackOutcome(/*failed=*/false, /*interrupted=*/true);
					throw;
				}
				if (!single_threaded && can_park) {
					return SourceResultType::BLOCKED;
				}
				PumpInnerExecutor(client, single_threaded);
				break;
			}
		}
	}

private:
	void CheckAndThrowInnerError() {
		if (!inner_executor || !inner_executor->HasError()) {
			return;
		}
		auto err = inner_executor->GetError();
		if (IsNonRetryableInnerError(err) || !active_channel->IsRetryTriggered()) {
			ThrowFatalError(std::move(err));
		}
	}
	[[noreturn]] void ThrowFatalError(ErrorData error) {
		held_chunk.reset();
		outer_gate->Detach();
		outer_had_error = true;
		TearDownAttempt(/*for_retry=*/false);
		const bool is_interrupt = error.Type() == ExceptionType::INTERRUPT;
		RecordFallbackOutcome(/*failed=*/!is_interrupt, /*interrupted=*/is_interrupt);
		error.Throw();
	}
	bool HasRunnableInnerTask(TaskScheduler &scheduler) const {
		return inner_executor && scheduler.GetTaskCountForProducer(inner_executor->GetToken()) > 0;
	}

	void RecordFallbackOutcome(bool failed, bool interrupted) {
		if (!local_fallback_active || fallback_outcome_recorded || !context) {
			return;
		}
		fallback_outcome_recorded = true;
		auto metrics = MetricsRegistry::Get(*context->db);
		if (interrupted) {
			metrics->RecordCoordinatorQueryCancelled();
		} else if (failed) {
			metrics->RecordCoordinatorQueryFailed();
		} else {
			metrics->RecordCoordinatorQuerySucceeded();
		}
	}

	void LaunchAttempt(DistributedAttemptPlan attempt, bool is_retry) {
		attempt_changes = std::move(attempt.changes);
		local_fallback_active = attempt.is_local_fallback;
		auto &attempt_root = attempt.is_local_fallback ? native : *attempt.root;
		const auto ordering = ChooseOrdering(*context, attempt_root);
		const bool batch_ordered = ordering == ResultOrdering::BATCH_INDEX_ORDERED;
		const bool can_retry = !attempt.is_local_fallback && retries_remaining > 0;
		const auto constant_limit = RootPipelineCompletionTracker::ExtractTopLevelConstantLimit(attempt_root);

		auto tracker = make_shared_ptr<RootPipelineCompletionTracker>();
		auto &scheduler = TaskScheduler::GetScheduler(*context);
		const idx_t max_buffered = scheduler.NumberOfThreads() <= 1 ? 1 : AttemptChannel::MAX_BUFFERED_CHUNKS;
		auto channel = make_shared_ptr<AttemptChannel>(batch_ordered, can_retry, attempt.is_local_fallback,
		                                               constant_limit, max_buffered, *context);
		bool chunk_format = false;
		{
			std::lock_guard<std::mutex> guard(state_lock);
			active_tracker = tracker;
			active_channel = channel;
			inner_ordering = ordering;
			chunk_format = outer_is_chunk_format;
		}

		if (!attempt.is_local_fallback) {
			auto channel_ref = channel;
			try {
				CoordinatorState::Get(*context)->StartRetryableAttempt(
				    *context, attempt.plan,
				    [channel_ref](const ErrorData &err) { channel_ref->OnCoordinatorFailure(err); },
				    [channel_ref](const ErrorData &) { return channel_ref->ShouldSuppressExchangeError(); }, is_retry);
			} catch (...) {
				if (is_retry) {
					MetricsRegistry::Get(*context->db)->RecordCoordinatorQueryFailed();
				}
				throw;
			}
		}

		auto exec = make_uniq<Executor>(*context);
		auto relay_task = make_shared_ptr<RetryErrorRelayTask>(outer_gate, *exec, channel);
		auto sink = make_uniq<RetryAttemptSink>(physical_plan, attempt_root, ordering, channel, tracker,
		                                        std::move(relay_task), chunk_format);
		exec->Initialize(std::move(sink));
		{
			std::lock_guard<std::mutex> guard(state_lock);
			inner_executor = std::move(exec);
		}

		// Register on WorkerTaskPump for multi-threaded queries so child-pipeline errors before
		// RetryAttemptGlobalSinkState exists and query deadlines while parked wake the outer Executor immediately.
		if (scheduler.NumberOfThreads() > 1) {
			task_pump = WorkerTaskPump::Get(*context->db);
			Executor *inner_ptr = inner_executor.get();
			auto gate_ref = outer_gate;
			auto channel_ref = channel;
			ClientContext &ctx = *context;
			pump_id = task_pump->RegisterProducer(
			    inner_ptr->GetToken(), /*is_stage=*/true, [inner_ptr, gate_ref, channel_ref, &ctx]() {
				    if (RelayInnerErrorIfPresent(*inner_ptr, *gate_ref, *channel_ref)) {
					    return;
				    }
				    if (channel_ref->IsConsumerClosed() || channel_ref->IsRetryTriggered() ||
				        channel_ref->IsInnerCompleted()) {
					    return;
				    }
				    try {
					    ctx.BlockingInterruptCheck();
				    } catch (const std::exception &ex) {
					    auto err = ErrorData(ex);
					    gate_ref->PushErrorIfAlive(err);
					    channel_ref->OnInnerExecutorError(err);
				    }
			    });
			task_pump->WakeIfNeeded();
		}
	}

	vector<string> TearDownAttempt(bool for_retry, ErrorData *out_inner_error = nullptr) {
		// Mark consumer closed FIRST so racing WorkerTaskPump::on_idle_poll and RetryErrorRelayTask callbacks
		// early-out, then unregister from WorkerTaskPump (waiting for any in-flight poll) before cancelling
		// inner_executor tasks.
		if (active_channel) {
			active_channel->CloseConsumer();
		}
		if (pump_id != 0 && task_pump) {
			task_pump->UnregisterProducer(pump_id);
			pump_id = 0;
		}
		if (inner_executor) {
			inner_executor->CancelTasks();
		}
		if (for_retry && out_inner_error && inner_executor && inner_executor->HasError()) {
			*out_inner_error = inner_executor->GetError();
		}
		if (!for_retry && context && inner_executor && active_channel) {
			ErrorData pending_error =
			    inner_executor->HasError() ? inner_executor->GetError() : active_channel->GetFatalError();
			if (pending_error.HasError()) {
				if (local_fallback_active && !fallback_outcome_recorded) {
					const bool is_interrupt = pending_error.Type() == ExceptionType::INTERRUPT;
					RecordFallbackOutcome(/*failed=*/!is_interrupt, /*interrupted=*/is_interrupt);
				}
			} else if (!outer_had_error && IsAttemptCompleteOnClose(*context)) {
				if (!local_fallback_active) {
					CoordinatorState::Get(*context)->MarkPipelinesCompleted();
				} else if (!fallback_outcome_recorded) {
					bool has_unread = false;
					if (auto buf = outer_buffer.lock()) {
						has_unread = buf->Lifetime() == ResultLifetime::DRAINING &&
						             (buf->HasObservableUnit() || buf->HasBlockedSink());
					}
					RecordFallbackOutcome(/*failed=*/false, /*interrupted=*/has_unread);
				}
			}
		}
		unique_ptr<Executor> old_executor;
		shared_ptr<RootPipelineCompletionTracker> old_tracker;
		shared_ptr<AttemptChannel> old_channel;
		{
			std::lock_guard<std::mutex> guard(state_lock);
			old_executor = std::move(inner_executor);
			old_tracker = std::move(active_tracker);
			old_channel = std::move(active_channel);
		}
		old_executor.reset();
		old_tracker.reset();
		old_channel.reset();
		if (for_retry && context) {
			return CoordinatorState::Get(*context)->ResetAttemptForRetry(*context, /*suppress_outcome=*/true);
		}
		return {};
	}

	void PumpInnerExecutor(ClientContext &, bool single_threaded) {
		D_ASSERT(inner_executor);
		try {
			const auto state = inner_executor->ExecuteTask();
			if (single_threaded &&
			    (state == QueryResultState::BLOCKED || state == QueryResultState::NO_TASKS_AVAILABLE)) {
				inner_executor->WaitForTask();
			}
		} catch (const std::exception &ex) {
			active_channel->OnInnerExecutorError(ErrorData(ex));
		}
		if (inner_executor->HasError() && !active_channel->IsRetryTriggered()) {
			active_channel->OnInnerExecutorError(inner_executor->GetError());
		}
	}

	void CheckRetryInterrupted(ClientContext &client) {
		if (client.IsInterrupted()) {
			MetricsRegistry::Get(*client.db)->RecordCoordinatorQueryCancelled();
			throw InterruptException();
		}
	}

	void LaunchLocalFallback(ClientContext &client, const string &reason) {
		RecordLastPlacement(client, MakeLocalFallbackPlacement(cluster_name, reason));
		DUCKDB_LOG_WARNING(client, "DuckSkein retries the statement locally after Worker failure: %s", reason);
		DistributedAttemptPlan local_attempt;
		local_attempt.is_local_fallback = true;
		LaunchAttempt(std::move(local_attempt), /*is_retry=*/true);
	}

	void RetryAfterFailure(ClientContext &client) {
		ErrorData inner_error;
		auto failed_workers = TearDownAttempt(/*for_retry=*/true, &inner_error);
		// Undo all Fragmenter, JoinKeyTap, and CoordinatorStage mutations so `native` returns to its pristine state.
		attempt_changes.reset();
		if (IsNonRetryableInnerError(inner_error)) {
			// A Coordinator-side SQL/data/OOM error raced with a retryable Worker failure on the same attempt;
			// surface the real error rather than letting inner_executor's interrupt_state mask it as
			// InterruptException.
			MetricsRegistry::Get(*client.db)->RecordCoordinatorQueryFailed();
			outer_gate->Detach();
			inner_error.Throw();
		}
		CheckRetryInterrupted(client);
		retries_remaining--;

		const auto clusters = ClusterManager::Get(*client.db);
		for (const auto &ep : failed_workers) {
			clusters->MarkUnavailable(ep);
			excluded_workers.insert(ep);
		}

		vector<string> healthy_workers;
		try {
			const auto cluster = clusters->GetCluster(cluster_name);
			Cluster probe_cluster {cluster.name, {}};
			for (const auto &worker : cluster.workers) {
				if (excluded_workers.count(worker) == 0) {
					probe_cluster.workers.push_back(worker);
				}
			}
			if (!probe_cluster.workers.empty()) {
				for (const auto &status : clusters->AskWorkers(probe_cluster)) {
					if (status.problem.empty()) {
						healthy_workers.push_back(status.endpoint);
					} else {
						excluded_workers.insert(status.endpoint);
					}
				}
			}
		} catch (const std::exception &) {
			healthy_workers.clear();
		}

		CheckRetryInterrupted(client);

		auto metrics = MetricsRegistry::Get(*client.db);
		if (healthy_workers.size() < 2) {
			if (execution_mode == ExecutionMode::FORCE) {
				metrics->RecordCoordinatorQueryFailed();
				ThrowDuckSkeinError(DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "",
				                    "fewer than 2 healthy Workers remain in cluster '" + cluster_name +
				                        "' after failover retry");
			}
			metrics->RecordQueryRetried();
			const string reason =
			    healthy_workers.empty() ? "no Worker is available after failover" : "fewer than 2 Workers remain";
			if (healthy_workers.empty()) {
				metrics->RecordCoordinatorLocalFallbackNoWorkers();
			} else {
				metrics->RecordCoordinatorLocalFallbackSingleWorker();
			}
			LaunchLocalFallback(client, reason);
			return;
		}

		metrics->RecordQueryRetried();
		DistributedAttemptPlan next_attempt;
		try {
			next_attempt = replan(client, physical_plan, native, healthy_workers);
		} catch (...) {
			metrics->RecordCoordinatorQueryFailed();
			throw;
		}
		if (!next_attempt.refusal.empty()) {
			if (execution_mode == ExecutionMode::FORCE) {
				metrics->RecordCoordinatorQueryFailed();
				ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "NO_DISTRIBUTED_PLAN",
				                    next_attempt.refusal);
			}
			metrics->RecordCoordinatorLocalFallbackUnsupported();
			LaunchLocalFallback(client, next_attempt.refusal);
			return;
		}
		RecordLastPlacement(client, next_attempt.placement_record);
		LaunchAttempt(std::move(next_attempt), /*is_retry=*/true);
	}

	PhysicalPlan &physical_plan;
	PhysicalOperator &native;
	const string cluster_name;
	const ExecutionMode execution_mode;
	uint32_t retries_remaining;
	const DistributedReplanCallback replan;
	DistributedAttemptPlan pending_initial;

	ClientContext *context = nullptr;
	const shared_ptr<OuterExecutorGate> outer_gate;
	bool started = false;
	bool outer_had_error = false;
	shared_ptr<WorkerTaskPump> task_pump;
	uint64_t pump_id = 0;

	mutable std::mutex state_lock;
	weak_ptr<BufferedData> outer_buffer;
	bool outer_is_chunk_format = false;
	ResultOrdering inner_ordering = ResultOrdering::UNORDERED;
	shared_ptr<RootPipelineCompletionTracker> active_tracker;
	shared_ptr<AttemptChannel> active_channel;
	unique_ptr<Executor> inner_executor;

	unordered_set<string> excluded_workers;
	unique_ptr<PlanChanges> attempt_changes;
	// Keeps the most recently yielded DataChunk alive while the outer pipeline references its vectors.
	unique_ptr<DataChunk> held_chunk;
	bool local_fallback_active = false;
	bool fallback_outcome_recorded = false;
};

class DistributedRetryGlobalState : public GlobalSourceState {
public:
	explicit DistributedRetryGlobalState(shared_ptr<AttemptController> controller_p)
	    : controller(std::move(controller_p)) {
	}

	~DistributedRetryGlobalState() override {
		controller->ShutDown();
	}

	shared_ptr<AttemptController> controller;
};

// Fences `outer_executor` and closes the attempt channel strictly before Executor::CancelTasks() or FinishExecution()
// clears `outer_executor->pipelines`, without blocking on inner_executor (avoiding self-deadlock if an inner task
// drops the last shared_ptr to the outer PipelineTask via InterruptState::Callback()).
class DistributedRetryLocalState : public LocalSourceState {
public:
	explicit DistributedRetryLocalState(shared_ptr<AttemptController> controller_p)
	    : controller(std::move(controller_p)) {
	}

	~DistributedRetryLocalState() override {
		controller->OnOuterLocalStateDestroyed();
	}

	shared_ptr<AttemptController> controller;
};

class DistributedRetrySource : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;

	DistributedRetrySource(PhysicalPlan &physical_plan, vector<LogicalType> types_p, idx_t estimated_cardinality_p,
	                       shared_ptr<AttemptController> controller_p)
	    : PhysicalOperator(physical_plan, TYPE, std::move(types_p), estimated_cardinality_p),
	      controller(std::move(controller_p)) {
	}

	bool IsSource() const override {
		return true;
	}
	bool ParallelSource() const override {
		return false;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &) const override {
		return make_uniq<DistributedRetryGlobalState>(controller);
	}

	unique_ptr<LocalSourceState> GetLocalSourceState(ExecutionContext &, GlobalSourceState &) const override {
		return make_uniq<DistributedRetryLocalState>(controller);
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &gstate = input.global_state.Cast<DistributedRetryGlobalState>();
		return gstate.controller->GetData(context.client, chunk, input.interrupt_state);
	}

private:
	shared_ptr<AttemptController> controller;
};

// Outer PhysicalResultSink driving DistributedRetrySource while forwarding streaming completion signals and unread
// buffer accounting to CoordinatorState.
class RetryResultCollector : public PhysicalResultSink {
public:
	RetryResultCollector(PhysicalPlan &physical_plan, PreparedStatementData &data, ResultOrdering ordering_p,
	                     DistributedRetrySource &source_p, shared_ptr<AttemptController> controller_p)
	    : PhysicalResultSink(physical_plan, data, ordering_p), retry_source(source_p),
	      controller(std::move(controller_p)) {
	}

	~RetryResultCollector() override {
		completion_check.reset();
	}

	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override {
		sink_state.reset();
		auto &state = meta_pipeline.GetState();
		state.SetPipelineSource(current, *this);
		auto &child_meta_pipeline = meta_pipeline.CreateChildMetaPipeline(current, *this);
		child_meta_pipeline.Build(retry_source);
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		auto buf = Executor::Get(context).GetResultBuffer();
		controller->SetOuterBuffer(buf);
		auto weak_ctrl = weak_ptr<AttemptController>(controller);
		auto check = make_shared_ptr<CoordinatorState::CompletionCheck>([weak_ctrl](ClientContext &ctx, idx_t, idx_t) {
			auto ctrl = weak_ctrl.lock();
			return ctrl && ctrl->IsAttemptCompleteOnClose(ctx);
		});
		{
			std::lock_guard<std::mutex> guard(sink_lock);
			result_buffer_weak = buf;
			completion_check = check;
			counted_blocked_chunks.clear();
		}
		auto state = CoordinatorState::Get(context);
		state->SetResultBuffer(buf);
		state->SetCompletionCheck(check);
		return make_uniq<RetryResultGlobalSinkState>(PhysicalResultSink::GetGlobalSinkState(context));
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &gstate = input.global_state.Cast<RetryResultGlobalSinkState>();
		OperatorSinkInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
		shared_ptr<BufferedData> buf;
		{
			std::lock_guard<std::mutex> guard(sink_lock);
			buf = result_buffer_weak.lock();
		}
		if (buf && buf->Lifetime() == ResultLifetime::UNDECIDED && buf->ParkUndecided(input.interrupt_state)) {
			return SinkResultType::BLOCKED;
		}
		const auto result = PhysicalResultSink::Sink(context, chunk, inner_input);
		bool report_chunk = false;
		{
			std::lock_guard<std::mutex> guard(sink_lock);
			bool &counted = counted_blocked_chunks[&input.local_state];
			if (result == SinkResultType::BLOCKED) {
				if (!counted) {
					report_chunk = true;
					counted = true;
				}
			} else if (counted) {
				counted = false;
			} else {
				report_chunk = true;
			}
		}
		if (report_chunk) {
			const bool allow_chunk_format = buf && buf->Format().Is<ChunkFormat>();
			controller->OnOuterChunkSunk(context.client, chunk.size(), allow_chunk_format);
		}
		return result;
	}

	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override {
		auto &gstate = input.global_state.Cast<RetryResultGlobalSinkState>();
		OperatorSinkCombineInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
		const auto result = PhysicalResultSink::Combine(context, inner_input);
		if (result == SinkCombineResultType::FINISHED) {
			CoordinatorState::Get(context.client)->OnRootPipelinesCombined(context.client);
		}
		return result;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<RetryResultGlobalSinkState>();
		OperatorSinkFinalizeInput inner_input {*gstate.inner, input.interrupt_state};
		return PhysicalResultSink::Finalize(pipeline, event, context, inner_input);
	}

	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override {
		return PhysicalResultSink::GetResult(*state.Cast<RetryResultGlobalSinkState>().inner);
	}

private:
	class RetryResultGlobalSinkState : public GlobalSinkState {
	public:
		explicit RetryResultGlobalSinkState(unique_ptr<GlobalSinkState> inner_p) : inner(std::move(inner_p)) {
		}
		unique_ptr<GlobalSinkState> inner;
	};

	DistributedRetrySource &retry_source;
	shared_ptr<AttemptController> controller;
	mutable std::mutex sink_lock;
	mutable weak_ptr<BufferedData> result_buffer_weak;
	mutable shared_ptr<const CoordinatorState::CompletionCheck> completion_check;
	mutable unordered_map<const LocalSinkState *, bool> counted_blocked_chunks;
};

} // namespace

unique_ptr<PhysicalOperator> CreateRetryResultCollector(ClientContext &context, PreparedStatementData &data,
                                                        RetryExecutionSpec spec) {
	auto &physical_plan = *data.physical_plan;
	auto &root = physical_plan.Root();
	const auto preserves = PhysicalPlanGenerator::PreserveInsertionOrder(context, root);
	const auto outer_ordering = preserves ? ResultOrdering::SOURCE_ORDERED : ResultOrdering::UNORDERED;

	auto controller = make_shared_ptr<AttemptController>(std::move(spec));
	auto &source = physical_plan.Make<DistributedRetrySource>(root.types, root.estimated_cardinality, controller)
	                   .Cast<DistributedRetrySource>();
	return make_uniq<RetryResultCollector>(physical_plan, data, outer_ordering, source, std::move(controller));
}

} // namespace duckskein
} // namespace duckdb
