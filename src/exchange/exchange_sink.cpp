#include "duckskein/exchange/exchange_sink.hpp"

#include "duckdb/common/map.hpp"
#include "duckdb/common/set.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/parallel/event.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <atomic>

namespace duckdb {
namespace duckskein {

bool AdaptiveRouteGate::SetDecision(AdaptiveRouteMode mode_p, vector<uint64_t> hot_hashes_p) {
	vector<InterruptState> to_wake;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (decided) {
			return false;
		}
		if (cancelled) {
			return true;
		}
		mode = mode_p;
		hot_hashes.clear();
		for (const auto h : hot_hashes_p) {
			hot_hashes.insert(h);
		}
		decided = true;
		to_wake.swap(waiters);
	}
	for (auto &w : to_wake) {
		w.Callback();
	}
	return true;
}

void AdaptiveRouteGate::Cancel() {
	vector<InterruptState> to_wake;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (cancelled) {
			return;
		}
		cancelled = true;
		to_wake.swap(waiters);
	}
	for (auto &w : to_wake) {
		w.Callback();
	}
}

bool AdaptiveRouteGate::TryGetDecision(AdaptiveRouteMode &mode_out, const InterruptState &interrupt_state,
                                       bool &cancelled_out) {
	std::lock_guard<std::mutex> guard(lock);
	if (cancelled) {
		cancelled_out = true;
		return true;
	}
	if (decided) {
		mode_out = mode;
		cancelled_out = false;
		return true;
	}
	waiters.push_back(interrupt_state);
	return false;
}

namespace {

constexpr idx_t SPACE_SAVING_K = 32;
constexpr idx_t ORDERED_MAX_BUFFER_BYTES = 32ULL * 1024ULL * 1024ULL;
constexpr idx_t ORDERED_MIN_BUFFER_BYTES = 1ULL * 1024ULL * 1024ULL;

// Inserted after the root PipelineFinishEvent so FinalizeFinish() runs strictly AFTER PipelineCompleteEvent has
// incremented Executor::completed_pipelines, guaranteeing zero-race completion notification to StageRunner.
class StageCompletionEvent : public Event {
public:
	StageCompletionEvent(Executor &executor_p, InterruptState on_done_p)
	    : Event(executor_p), on_done(std::move(on_done_p)) {
	}

	void Schedule() override {
	}
	void FinalizeFinish() override {
		if (on_done.CanCallback()) {
			on_done.Callback();
		}
	}

private:
	InterruptState on_done;
};

} // namespace

void StageWakeHandle::Attach(ClientContext &context, GlobalSinkState &state) {
	if (!on_done.CanCallback()) {
		return;
	}
	std::lock_guard<std::mutex> hguard(lock);
	if (detached) {
		return;
	}
	gstate = &state;
	// ResetSink() holds sink->lock around GetGlobalSinkState() and Pipeline::PreventSinkBlocking() holds sink->lock
	// before calling gstate.UnblockTasks(). Checking IsInterrupted()/HasError() here closes the window where an
	// upstream pipeline failed before sink->sink_state was published.
	if (context.IsInterrupted() || Executor::Get(context).HasError()) {
		on_done.Callback();
		return;
	}
	annotated_lock_guard<annotated_mutex> sguard(state.lock);
	state.BlockTask(on_done);
}

void StageWakeHandle::Detach() {
	std::lock_guard<std::mutex> hguard(lock);
	gstate = nullptr;
	detached = true;
}

void StageWakeHandle::Rearm(ClientContext &context) {
	if (!on_done.CanCallback()) {
		return;
	}
	std::lock_guard<std::mutex> hguard(lock);
	if (detached || !gstate) {
		return;
	}
	if (context.IsInterrupted() || Executor::Get(context).HasError()) {
		on_done.Callback();
		return;
	}
	// If Pipeline::PreventSinkBlocking() fired early (e.g. LIMIT or empty hash join probe), re-enable blocking and
	// re-register `on_done` so any subsequent pipeline exception still wakes StageRunner.
	annotated_lock_guard<annotated_mutex> sguard(gstate->lock);
	gstate->ResetBlocking();
	gstate->BlockTask(on_done);
}

namespace {

void ScheduleStageCompletionCallback(Event &event, ClientContext &context,
                                     const shared_ptr<StageWakeHandle> &wake_handle) {
	if (!wake_handle || !wake_handle->CallbackState().CanCallback()) {
		return;
	}
	event.InsertEvent(make_shared_ptr<StageCompletionEvent>(Executor::Get(context), wake_handle->CallbackState()));
}

class ExchangeSinkLocalState : public LocalSinkState {
public:
	ExchangeSinkLocalState(ClientContext &context, const vector<LogicalType> &types, idx_t destinations)
	    : hashes(LogicalType::HASH), broadcast_batch(BufferAllocator::Get(context), types),
	      broadcast_rows(STANDARD_VECTOR_SIZE), rows(destinations), counts(destinations) {
		sent.InitializeEmpty(types);
		widened.Initialize(BufferAllocator::Get(context), {LogicalType::BIGINT});
		for (auto &selection : rows) {
			selection.Initialize(STANDARD_VECTOR_SIZE);
			batches.emplace_back(BufferAllocator::Get(context), types);
		}
	}

	// The columns of a chunk that are sent
	DataChunk sent;
	Vector hashes;
	// Hash columns with integers, as BIGINT
	DataChunk widened;
	// Broadcast buffer used by adaptive BUILD stages under BROADCAST_ALL or HYBRID_SKEW.
	RowBatch broadcast_batch;
	SelectionVector broadcast_rows;
	// By destination
	vector<RowBatch> batches;
	// The rows of the current chunk that go to each destination.
	vector<SelectionVector> rows;
	vector<idx_t> counts;
	// Of the hash columns, those that contain NULL
	vector<UnifiedVectorFormat> nullable_keys;
	// Where the next rows go that can go anywhere
	idx_t next_consumer = 0;
	// Resume offset inside an oversized wide input chunk across SinkResultType::BLOCKED re-entries.
	idx_t pending_chunk_offset = 0;
	// Buffered adaptive chunk + resume offset across SinkResultType::BLOCKED re-entries during adaptive flush.
	DataChunk pending_adaptive_chunk;
	idx_t pending_adaptive_offset = 0;
	bool has_pending_adaptive = false;
};

class ExchangeSinkGlobalState : public GlobalSinkState {
public:
	explicit ExchangeSinkGlobalState(shared_ptr<StageWakeHandle> wake_handle_p)
	    : wake_handle(std::move(wake_handle_p)) {
	}
	~ExchangeSinkGlobalState() override {
		if (wake_handle) {
			wake_handle->Detach();
		}
	}

	shared_ptr<StageWakeHandle> wake_handle;
	std::mutex state_lock;
	std::atomic<bool> streaming_ready {false};
	std::atomic<AdaptiveRouteMode> decided_mode {AdaptiveRouteMode::NORMAL};

	shared_ptr<ColumnDataCollection> buffered;
	ColumnDataAppendState buffered_append;
	ColumnDataScanState flush_scan;
	idx_t buffered_rows = 0;
	idx_t buffered_bytes = 0;
	bool stats_sent = false;
	bool flush_initialized = false;
	bool buffer_flushed = false;

	// Space-Saving heavy-hitter frequency sketch on 64-bit key hashes (PROBE adaptive stages only).
	unordered_map<uint64_t, idx_t> space_saving;

	// Persistent scratch state across BLOCKED Finalize() re-entries.
	unique_ptr<ExchangeSinkLocalState> finalize_local;
	DataChunk finalize_pending_chunk;
	idx_t finalize_pending_offset = 0;
	bool finalize_has_pending = false;
	bool finalize_flushed = false;
};

// Shared RowBatch::ChooseCreditStepRows replaces local allocation-only step sizing.

void UpdateSpaceSaving(unordered_map<uint64_t, idx_t> &sketch, uint64_t hash) {
	const auto it = sketch.find(hash);
	if (it != sketch.end()) {
		it->second++;
		return;
	}
	if (sketch.size() < SPACE_SAVING_K) {
		sketch.emplace(hash, 1);
		return;
	}
	auto min_it = sketch.begin();
	for (auto cur = sketch.begin(); cur != sketch.end(); ++cur) {
		if (cur->second < min_it->second) {
			min_it = cur;
		}
	}
	const idx_t next_count = min_it->second + 1;
	sketch.erase(min_it);
	sketch.emplace(hash, next_count);
}

vector<AdaptiveHashCount> ExtractTopHashes(const unordered_map<uint64_t, idx_t> &sketch) {
	vector<AdaptiveHashCount> out;
	out.reserve(sketch.size());
	for (const auto &entry : sketch) {
		out.push_back({entry.first, entry.second});
	}
	std::sort(out.begin(), out.end(), [](const AdaptiveHashCount &a, const AdaptiveHashCount &b) {
		if (a.count != b.count) {
			return a.count > b.count;
		}
		return a.hash < b.hash;
	});
	return out;
}

//===--------------------------------------------------------------------===//
// OrderedExchangeSink states
//===--------------------------------------------------------------------===//

struct OrderedBatch {
	deque<unique_ptr<DataChunk>> chunks;
	idx_t bytes = 0;
	unique_ptr<ColumnDataCollection> spilled;
	ColumnDataAppendState spill_append;
};

struct OrderedReadySource {
	unique_ptr<DataChunk> chunk;
	unique_ptr<ColumnDataCollection> spilled;
	ColumnDataScanState scan_state;
	bool scan_initialized = false;
	unique_ptr<DataChunk> pending_spilled;
	idx_t pending_spilled_offset = 0;
};

class OrderedExchangeSinkLocalState : public LocalSinkState {
public:
	OrderedExchangeSinkLocalState(ClientContext &context, const vector<LogicalType> &types)
	    : batch(BufferAllocator::Get(context), types), slice_sel(STANDARD_VECTOR_SIZE) {
	}

	RowBatch batch;
	SelectionVector slice_sel;
	idx_t pending_offset = 0;
	idx_t current_batch = 0;
	bool has_batch = false;
	bool chunk_appended = false;
	bool next_batch_flushed = false;
};

class OrderedExchangeSinkGlobalState : public GlobalSinkState {
public:
	OrderedExchangeSinkGlobalState(BufferManager &buffer_manager_p, vector<LogicalType> types_p,
	                               idx_t max_buffered_bytes_p, shared_ptr<StageWakeHandle> wake_handle_p)
	    : buffer_manager(buffer_manager_p), types(std::move(types_p)), wake_handle(std::move(wake_handle_p)),
	      max_buffered_bytes(max_buffered_bytes_p) {
	}
	~OrderedExchangeSinkGlobalState() override {
		if (wake_handle) {
			wake_handle->Detach();
		}
	}

	BufferManager &buffer_manager;
	const vector<LogicalType> types;
	shared_ptr<StageWakeHandle> wake_handle;
	const idx_t max_buffered_bytes;
	std::mutex state_lock;
	idx_t min_batch = 0;
	// Batches whose producer has finished NextBatch()/Combine(), allowing `min_batch` to advance immediately even when
	// PipelineExecutor calls NextBatch() before Pipeline::UpdateBatchIndex().
	set<idx_t> completed_batches;
	map<idx_t, OrderedBatch> out_of_order;
	idx_t buffered_bytes = 0;
	deque<OrderedReadySource> ready_to_send;
	// Serializes ExchangeOutput::SendToAll() so chunks from `ready_to_send` never overtake each other on the wire.
	bool sending = false;
	// Threads waiting while another thread holds `sending`.
	vector<InterruptState> send_waiters;
};

void WakeAllNoThrow(vector<InterruptState> &waiters) noexcept {
	for (auto &w : waiters) {
		try {
			w.Callback();
		} catch (...) {
		}
	}
}

void ClearAndWakeOnClosed(OrderedExchangeSinkGlobalState &gstate) noexcept {
	vector<InterruptState> to_wake;
	{
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		gstate.ready_to_send.clear();
		gstate.out_of_order.clear();
		gstate.completed_batches.clear();
		gstate.buffered_bytes = 0;
		to_wake.swap(gstate.send_waiters);
	}
	WakeAllNoThrow(to_wake);
}

void AppendOrderedChunkLocked(OrderedExchangeSinkGlobalState &gstate, idx_t batch_idx, unique_ptr<DataChunk> rows) {
	if (!rows || rows->size() == 0) {
		return;
	}
	if (batch_idx <= gstate.min_batch) {
		OrderedReadySource src;
		src.chunk = std::move(rows);
		gstate.ready_to_send.push_back(std::move(src));
		return;
	}
	auto &bucket = gstate.out_of_order[batch_idx];
	const idx_t chunk_bytes = rows->GetAllocationSize();
	if (!bucket.spilled && gstate.buffered_bytes + chunk_bytes <= gstate.max_buffered_bytes) {
		bucket.chunks.push_back(std::move(rows));
		bucket.bytes += chunk_bytes;
		gstate.buffered_bytes += chunk_bytes;
		return;
	}
	// Spill higher-batch rows to a BufferManager-backed ColumnDataCollection instead of blocking the producer thread,
	// so multi-threaded ordered consumers above a shared streaming producer can never deadlock on upstream credit.
	// Build into locals first so an OOM mid-migration never leaves rows duplicated across `chunks` and `spilled`.
	if (!bucket.spilled) {
		auto spilled_local = make_uniq<ColumnDataCollection>(gstate.buffer_manager, gstate.types);
		ColumnDataAppendState append_local;
		spilled_local->InitializeAppend(append_local);
		for (auto &existing : bucket.chunks) {
			spilled_local->Append(append_local, *existing);
		}
		spilled_local->Append(append_local, *rows);
		bucket.spilled = std::move(spilled_local);
		bucket.spill_append = std::move(append_local);
		bucket.chunks.clear();
		gstate.buffered_bytes -= MinValue(gstate.buffered_bytes, bucket.bytes);
		bucket.bytes = 0;
		return;
	}
	bucket.spilled->Append(bucket.spill_append, *rows);
}

void MoveBucketToReadyLocked(OrderedExchangeSinkGlobalState &gstate, OrderedBatch &bucket) {
	for (auto &chunk : bucket.chunks) {
		OrderedReadySource src;
		src.chunk = std::move(chunk);
		gstate.ready_to_send.push_back(std::move(src));
	}
	gstate.buffered_bytes -= MinValue(gstate.buffered_bytes, bucket.bytes);
	bucket.bytes = 0;
	bucket.spill_append = ColumnDataAppendState {};
	if (bucket.spilled && bucket.spilled->Count() > 0) {
		OrderedReadySource src;
		src.spilled = std::move(bucket.spilled);
		gstate.ready_to_send.push_back(std::move(src));
	}
}

void AdvanceMinBatchLocked(OrderedExchangeSinkGlobalState &gstate, idx_t new_min_batch) {
	const idx_t prev_min = gstate.min_batch;
	if (new_min_batch > gstate.min_batch) {
		gstate.min_batch = new_min_batch;
	}
	while (!gstate.completed_batches.empty() && *gstate.completed_batches.begin() < gstate.min_batch) {
		gstate.completed_batches.erase(gstate.completed_batches.begin());
	}
	while (gstate.completed_batches.erase(gstate.min_batch) > 0) {
		gstate.min_batch++;
	}
	if (gstate.min_batch <= prev_min) {
		return;
	}
	for (auto it = gstate.out_of_order.begin(); it != gstate.out_of_order.end() && it->first <= gstate.min_batch;) {
		MoveBucketToReadyLocked(gstate, it->second);
		it = gstate.out_of_order.erase(it);
	}
}

// Drains `ready_to_send` in strict FIFO order to `output`. Returns true if blocked waiting for credit or another
// concurrent sender, false once `ready_to_send` is empty (or `output->IsClosed()`).
bool DrainReadyToSend(OrderedExchangeSinkGlobalState &gstate, ExchangeOutput &output,
                      const InterruptState &interrupt_state) {
	while (true) {
		if (output.IsClosed()) {
			ClearAndWakeOnClosed(gstate);
			return false;
		}
		OrderedReadySource next_src;
		{
			std::lock_guard<std::mutex> guard(gstate.state_lock);
			if (gstate.ready_to_send.empty()) {
				return false;
			}
			if (gstate.sending) {
				gstate.send_waiters.push_back(interrupt_state);
				return true;
			}
			// Check credit BEFORE popping so a blocked item stays at the head of `ready_to_send`.
			if (!output.CanSend(interrupt_state)) {
				return true;
			}
			next_src = std::move(gstate.ready_to_send.front());
			gstate.ready_to_send.pop_front();
			gstate.sending = true;
		}
		struct SendReleaseGuard {
			OrderedExchangeSinkGlobalState &gstate;
			~SendReleaseGuard() noexcept {
				vector<InterruptState> to_wake;
				{
					std::lock_guard<std::mutex> guard(gstate.state_lock);
					gstate.sending = false;
					to_wake.swap(gstate.send_waiters);
				}
				WakeAllNoThrow(to_wake);
			}
		} send_guard {gstate};
		if (next_src.chunk) {
			output.SendToAll(next_src.chunk);
			continue;
		}
		if (next_src.spilled) {
			if (!next_src.scan_initialized) {
				next_src.spilled->InitializeScan(next_src.scan_state, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
				next_src.scan_initialized = true;
			}
			bool need_credit = false;
			while (true) {
				if (!next_src.pending_spilled) {
					auto scanned = make_uniq<DataChunk>();
					scanned->Initialize(gstate.buffer_manager.GetBufferAllocator(), gstate.types);
					if (!next_src.spilled->Scan(next_src.scan_state, *scanned)) {
						break;
					}
					if (scanned->size() == 0) {
						continue;
					}
					next_src.pending_spilled = std::move(scanned);
					next_src.pending_spilled_offset = 0;
				}
				const auto &src_chunk = *next_src.pending_spilled;
				const idx_t step =
				    RowBatch::ChooseCreditStepRows(src_chunk, next_src.pending_spilled_offset, RowBatch::MAX_BYTES);
				unique_ptr<DataChunk> to_send;
				if (next_src.pending_spilled_offset == 0 && step == src_chunk.size()) {
					to_send = std::move(next_src.pending_spilled);
					next_src.pending_spilled_offset = 0;
				} else {
					SelectionVector slice_sel(step);
					for (idx_t i = 0; i < step; i++) {
						slice_sel.set_index(i, next_src.pending_spilled_offset + i);
					}
					to_send = make_uniq<DataChunk>();
					to_send->Initialize(gstate.buffer_manager.GetBufferAllocator(), gstate.types, step);
					to_send->Append(src_chunk, slice_sel, step);
					next_src.pending_spilled_offset += step;
					if (next_src.pending_spilled_offset >= src_chunk.size()) {
						next_src.pending_spilled.reset();
						next_src.pending_spilled_offset = 0;
					}
				}
				output.SendToAll(to_send);
				if (output.IsClosed()) {
					next_src.pending_spilled.reset();
					next_src.spilled.reset();
					break;
				}
				// Re-install `next_src` at `ready_to_send.front()` BEFORE calling `output.CanSend(interrupt_state)`
				// (holding `state_lock` to preserve `state_lock -> output.lock` lock ordering) so any `std::bad_alloc`
				// precedes waiter registration and a `false` return ALWAYS yields BLOCKED -> Deschedule().
				std::lock_guard<std::mutex> guard(gstate.state_lock);
				gstate.ready_to_send.push_front(std::move(next_src));
				if (!output.CanSend(interrupt_state)) {
					need_credit = true;
					break;
				}
				next_src = std::move(gstate.ready_to_send.front());
				gstate.ready_to_send.pop_front();
			}
			if (need_credit) {
				return true;
			}
		}
	}
}

//===--------------------------------------------------------------------===//
// StageCollectSink global state
//===--------------------------------------------------------------------===//

class StageCollectGlobalState : public GlobalSinkState {
public:
	StageCollectGlobalState(unique_ptr<GlobalSinkState> inner_p, shared_ptr<StageWakeHandle> wake_handle_p)
	    : wake_handle(std::move(wake_handle_p)), inner(std::move(inner_p)) {
	}
	~StageCollectGlobalState() override {
		if (wake_handle) {
			wake_handle->Detach();
		}
	}

	shared_ptr<StageWakeHandle> wake_handle;
	unique_ptr<GlobalSinkState> inner;
};

} // namespace

//===--------------------------------------------------------------------===//
// ExchangeSink
//===--------------------------------------------------------------------===//

ExchangeSink::ExchangeSink(PreparedStatementData &statement, const Exchange &exchange,
                           shared_ptr<ExchangeOutput> output_p, AdaptiveSinkConfig adaptive_p,
                           shared_ptr<StageWakeHandle> wake_handle_p, std::function<void()> on_stage_finished_p)
    : PhysicalResultSink(*statement.physical_plan, statement, ResultOrdering::UNORDERED), kind(exchange.kind),
      hash_columns(exchange.hash_columns), null_keys(exchange.null_keys), output(std::move(output_p)),
      adaptive(std::move(adaptive_p)), wake_handle(std::move(wake_handle_p)),
      on_stage_finished(std::move(on_stage_finished_p)) {
	for (const auto column : hash_columns) {
		widened.push_back(NeedsWidenedHash(plan.types[column]));
	}
}

unique_ptr<GlobalSinkState> ExchangeSink::GetGlobalSinkState(ClientContext &context) const {
	auto gstate = make_uniq<ExchangeSinkGlobalState>(wake_handle);
	if (adaptive.role == AdaptiveRole::NONE) {
		gstate->streaming_ready.store(true, std::memory_order_relaxed);
	}
	if (wake_handle) {
		wake_handle->Attach(context, *gstate);
	}
	return gstate;
}

unique_ptr<LocalSinkState> ExchangeSink::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<ExchangeSinkLocalState>(context.client, types,
	                                         kind == ExchangeKind::REPARTITION ? output->ConsumerCount() : 1);
}

void ExchangeSink::Send(idx_t destination, unique_ptr<DataChunk> &rows) const {
	if (kind == ExchangeKind::REPARTITION) {
		output->Send(destination, rows);
	} else {
		output->SendToAll(rows);
	}
}

void ExchangeSink::SendBroadcast(unique_ptr<DataChunk> &rows) const {
	output->SendToAll(rows);
}

void ExchangeSink::ComputeHashesAndNulls(DataChunk &chunk, LocalSinkState &local_state) const {
	auto &state = local_state.Cast<ExchangeSinkLocalState>();
	for (idx_t i = 0; i < hash_columns.size(); i++) {
		if (widened[i]) {
			state.widened.Reset();
			VectorOperations::DefaultCast(chunk.data[hash_columns[i]], state.widened.data[0], chunk.size());
		}
		const auto &keys = widened[i] ? state.widened.data[0] : chunk.data[hash_columns[i]];
		if (i == 0) {
			VectorOperations::Hash(keys, state.hashes, chunk.size());
		} else {
			VectorOperations::CombineHash(state.hashes, keys, chunk.size());
		}
	}
	state.nullable_keys.clear();
	if (null_keys != NullKeys::TOGETHER) {
		for (const auto column : hash_columns) {
			UnifiedVectorFormat key;
			chunk.data[column].ToUnifiedFormat(key);
			if (key.validity.CanHaveNull()) {
				state.nullable_keys.push_back(std::move(key));
			}
		}
	}
}

void ExchangeSink::RouteChunk(DataChunk &chunk, LocalSinkState &local_state, AdaptiveRouteMode mode) const {
	if (chunk.size() == 0) {
		return;
	}
	auto &state = local_state.Cast<ExchangeSinkLocalState>();
	for (idx_t column = 0; column < types.size(); column++) {
		state.sent.data[column].Reference(chunk.data[column]);
	}
	state.sent.SetChildCardinality(chunk.size());
	const auto append = [&](idx_t destination, const SelectionVector &rows, idx_t count) {
		state.batches[destination].Append(state.sent, rows, count,
		                                  [&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
	};
	const auto append_broadcast = [&](const SelectionVector &rows, idx_t count) {
		state.broadcast_batch.Append(state.sent, rows, count,
		                             [&](unique_ptr<DataChunk> &batch) { SendBroadcast(batch); });
	};
	const auto take_turns = [&]() {
		const auto consumer = state.next_consumer;
		state.next_consumer = (consumer + 1) % state.batches.size();
		return consumer;
	};

	if (hash_columns.empty()) {
		append(take_turns(), *FlatVector::IncrementalSelectionVector(), chunk.size());
		return;
	}

	ComputeHashesAndNulls(chunk, state);
	const auto has_null_key = [&](idx_t row) {
		return std::any_of(state.nullable_keys.begin(), state.nullable_keys.end(), [&](const UnifiedVectorFormat &key) {
			return !key.validity.RowIsValid(key.sel->get_index(row));
		});
	};

	// Dynamic Shuffle->Broadcast routing: BUILD broadcasts every non-dropped row to all consumers; PROBE keeps every
	// non-dropped row on `self_consumer` (zero network bytes).
	if (mode == AdaptiveRouteMode::BROADCAST_ALL && adaptive.role != AdaptiveRole::NONE) {
		if (null_keys == NullKeys::NOWHERE && !state.nullable_keys.empty()) {
			idx_t keep_count = 0;
			for (idx_t row = 0; row < chunk.size(); row++) {
				if (!has_null_key(row)) {
					state.broadcast_rows.set_index(keep_count++, row);
				}
			}
			if (keep_count > 0) {
				if (adaptive.role == AdaptiveRole::BUILD) {
					append_broadcast(state.broadcast_rows, keep_count);
				} else {
					append(adaptive.self_consumer, state.broadcast_rows, keep_count);
				}
			}
		} else {
			if (adaptive.role == AdaptiveRole::BUILD) {
				append_broadcast(*FlatVector::IncrementalSelectionVector(), chunk.size());
			} else {
				append(adaptive.self_consumer, *FlatVector::IncrementalSelectionVector(), chunk.size());
			}
		}
		return;
	}

	UnifiedVectorFormat format;
	state.hashes.ToUnifiedFormat(format);
	const auto hashes = UnifiedVectorFormat::GetData<hash_t>(format);
	auto &counts = state.counts;
	std::fill(counts.begin(), counts.end(), 0);
	idx_t broadcast_count = 0;

	const bool hybrid_skew =
	    mode == AdaptiveRouteMode::HYBRID_SKEW && adaptive.role != AdaptiveRole::NONE && adaptive.route != nullptr;
	for (idx_t row = 0; row < chunk.size(); row++) {
		if (has_null_key(row)) {
			if (null_keys == NullKeys::NOWHERE) {
				continue;
			}
			const idx_t consumer =
			    (hybrid_skew && adaptive.role == AdaptiveRole::PROBE) ? adaptive.self_consumer : take_turns();
			state.rows[consumer].set_index(counts[consumer]++, row);
			continue;
		}
		const hash_t h = hashes[format.sel->get_index(row)];
		if (hybrid_skew && adaptive.route->IsHotHash(static_cast<uint64_t>(h))) {
			if (adaptive.role == AdaptiveRole::BUILD) {
				state.broadcast_rows.set_index(broadcast_count++, row);
			} else {
				state.rows[adaptive.self_consumer].set_index(counts[adaptive.self_consumer]++, row);
			}
			continue;
		}
		const idx_t consumer = SelectPartitionConsumer(h, counts.size());
		state.rows[consumer].set_index(counts[consumer]++, row);
	}
	if (broadcast_count > 0) {
		append_broadcast(state.broadcast_rows, broadcast_count);
	}
	for (idx_t consumer = 0; consumer < counts.size(); consumer++) {
		if (counts[consumer] > 0) {
			append(consumer, state.rows[consumer], counts[consumer]);
		}
	}
}

SinkResultType ExchangeSink::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &state = input.local_state.Cast<ExchangeSinkLocalState>();
	auto &gstate = input.global_state.Cast<ExchangeSinkGlobalState>();
	if (output->IsClosed()) {
		state.pending_chunk_offset = 0;
		state.has_pending_adaptive = false;
		state.pending_adaptive_offset = 0;
		return SinkResultType::FINISHED;
	}

	const auto route_paced = [&](DataChunk &src, idx_t &offset, AdaptiveRouteMode route_mode) -> SinkResultType {
		while (offset < src.size()) {
			if (output->IsClosed()) {
				offset = 0;
				return SinkResultType::FINISHED;
			}
			const idx_t step = RowBatch::ChooseCreditStepRows(src, offset, RowBatch::MAX_BYTES);
			auto permit = output->TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
			if (!permit) {
				return SinkResultType::BLOCKED;
			}
			if (offset == 0 && step == src.size()) {
				RouteChunk(src, state, route_mode);
			} else {
				DataChunk slice;
				slice.InitializeEmpty(src.GetTypes());
				SelectionVector sel(step);
				for (idx_t i = 0; i < step; i++) {
					sel.set_index(i, offset + i);
				}
				slice.Slice(src, sel, step);
				RouteChunk(slice, state, route_mode);
			}
			offset += step;
		}
		offset = 0;
		return SinkResultType::NEED_MORE_INPUT;
	};

	// Steady-state fast path (non-adaptive exchanges, or adaptive exchanges after route decision + buffer flush).
	if (gstate.streaming_ready.load(std::memory_order_acquire)) {
		if (state.has_pending_adaptive) {
			const auto res = route_paced(state.pending_adaptive_chunk, state.pending_adaptive_offset,
			                             gstate.decided_mode.load(std::memory_order_relaxed));
			if (res != SinkResultType::NEED_MORE_INPUT) {
				return res;
			}
			state.has_pending_adaptive = false;
		}
		return route_paced(chunk, state.pending_chunk_offset, gstate.decided_mode.load(std::memory_order_relaxed));
	}

	// Adaptive buffering / sampling phase.
	AdaptiveBuildStatsMessage build_msg;
	AdaptiveProbeStatsMessage probe_msg;
	bool send_build = false;
	bool send_probe = false;
	bool already_sent_stats = false;
	{
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		already_sent_stats = gstate.stats_sent;
		if (!already_sent_stats) {
			if (chunk.size() > 0) {
				if (!gstate.buffered) {
					gstate.buffered = make_shared_ptr<ColumnDataCollection>(
					    BufferManager::GetBufferManager(context.client), plan.types);
					gstate.buffered->InitializeAppend(gstate.buffered_append);
				}
				gstate.buffered->Append(gstate.buffered_append, chunk);
				gstate.buffered_rows += chunk.size();
				gstate.buffered_bytes = gstate.buffered->SizeInBytes();
				if (adaptive.role == AdaptiveRole::PROBE && !hash_columns.empty()) {
					ComputeHashesAndNulls(chunk, state);
					const auto has_null_key = [&](idx_t row) {
						return std::any_of(state.nullable_keys.begin(), state.nullable_keys.end(),
						                   [&](const UnifiedVectorFormat &key) {
							                   return !key.validity.RowIsValid(key.sel->get_index(row));
						                   });
					};
					UnifiedVectorFormat format;
					state.hashes.ToUnifiedFormat(format);
					const auto hashes = UnifiedVectorFormat::GetData<hash_t>(format);
					for (idx_t row = 0; row < chunk.size(); row++) {
						if (has_null_key(row)) {
							continue;
						}
						UpdateSpaceSaving(gstate.space_saving,
						                  static_cast<uint64_t>(hashes[format.sel->get_index(row)]));
					}
				}
			}
			if (adaptive.role == AdaptiveRole::BUILD && gstate.buffered_bytes >= adaptive.buffer_budget_bytes) {
				gstate.stats_sent = true;
				build_msg = {adaptive.pair_id, gstate.buffered_rows, gstate.buffered_bytes, /*overflowed=*/true};
				send_build = true;
			} else if (adaptive.role == AdaptiveRole::PROBE &&
			           (gstate.buffered_rows >= adaptive.probe_sample_rows ||
			            gstate.buffered_bytes >= adaptive.buffer_budget_bytes)) {
				gstate.stats_sent = true;
				probe_msg = {adaptive.pair_id, gstate.buffered_rows, ExtractTopHashes(gstate.space_saving)};
				gstate.space_saving.clear();
				send_probe = true;
			}
		}
	}
	if (send_build && adaptive.send_build_stats) {
		adaptive.send_build_stats(build_msg);
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (send_probe && adaptive.send_probe_stats) {
		adaptive.send_probe_stats(probe_msg);
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (!already_sent_stats) {
		return SinkResultType::NEED_MORE_INPUT;
	}

	// Stats have been reported: wait non-blockingly for Coordinator's ADAPTIVE_ROUTE decision, then flush buffer.
	AdaptiveRouteMode mode = AdaptiveRouteMode::NORMAL;
	bool cancelled = false;
	if (!adaptive.route->TryGetDecision(mode, input.interrupt_state, cancelled)) {
		return SinkResultType::BLOCKED;
	}
	if (cancelled) {
		return SinkResultType::FINISHED;
	}

	while (state.has_pending_adaptive || !gstate.streaming_ready.load(std::memory_order_acquire)) {
		if (state.has_pending_adaptive) {
			const auto res = route_paced(state.pending_adaptive_chunk, state.pending_adaptive_offset, mode);
			if (res != SinkResultType::NEED_MORE_INPUT) {
				return res;
			}
			state.has_pending_adaptive = false;
			continue;
		}
		if (output->IsClosed()) {
			return SinkResultType::FINISHED;
		}
		if (!output->CanSend(input.interrupt_state)) {
			return SinkResultType::BLOCKED;
		}
		shared_ptr<ColumnDataCollection> keep_alive;
		{
			std::lock_guard<std::mutex> guard(gstate.state_lock);
			if (gstate.buffer_flushed) {
				break;
			}
			gstate.decided_mode.store(mode, std::memory_order_relaxed);
			if (!gstate.buffered || gstate.buffered->Count() == 0) {
				gstate.buffered.reset();
				gstate.buffer_flushed = true;
				gstate.streaming_ready.store(true, std::memory_order_release);
				break;
			}
			keep_alive = gstate.buffered;
			if (!gstate.flush_initialized) {
				gstate.buffered_append = ColumnDataAppendState {};
				// DISALLOW_ZERO_COPY ensures `pending_adaptive_chunk` owns independent copies of vector data and string
				// buffers so parallel flush threads scanning `gstate.flush_scan` cannot unpin or unswizzle another
				// thread's block.
				keep_alive->InitializeScan(gstate.flush_scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
				gstate.flush_initialized = true;
			}
			state.pending_adaptive_chunk.Destroy();
			state.pending_adaptive_chunk.Initialize(BufferAllocator::Get(context.client), plan.types);
			if (!keep_alive->Scan(gstate.flush_scan, state.pending_adaptive_chunk) ||
			    state.pending_adaptive_chunk.size() == 0) {
				gstate.buffered.reset();
				gstate.buffer_flushed = true;
				gstate.streaming_ready.store(true, std::memory_order_release);
				break;
			}
			state.pending_adaptive_offset = 0;
			state.has_pending_adaptive = true;
		}
	}

	return route_paced(chunk, state.pending_chunk_offset, mode);
}

SinkCombineResultType ExchangeSink::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &state = input.local_state.Cast<ExchangeSinkLocalState>();
	if (output->IsClosed()) {
		return SinkCombineResultType::FINISHED;
	}
	if (state.broadcast_batch.HasPending()) {
		auto permit = output->TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
		if (!permit) {
			return SinkCombineResultType::BLOCKED;
		}
		state.broadcast_batch.Flush([&](unique_ptr<DataChunk> &batch) { SendBroadcast(batch); });
	}
	for (idx_t destination = 0; destination < state.batches.size(); destination++) {
		if (!state.batches[destination].HasPending()) {
			continue;
		}
		if (output->IsClosed()) {
			return SinkCombineResultType::FINISHED;
		}
		auto permit = output->TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
		if (!permit) {
			return SinkCombineResultType::BLOCKED;
		}
		state.batches[destination].Flush([&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
	}
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType ExchangeSink::Finalize(Pipeline &, Event &event, ClientContext &context,
                                        OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<ExchangeSinkGlobalState>();
	if (adaptive.role != AdaptiveRole::NONE && !gstate.finalize_flushed) {
		AdaptiveBuildStatsMessage build_msg;
		AdaptiveProbeStatsMessage probe_msg;
		bool send_build = false;
		bool send_probe = false;
		{
			std::lock_guard<std::mutex> guard(gstate.state_lock);
			if (!gstate.stats_sent) {
				gstate.stats_sent = true;
				if (adaptive.role == AdaptiveRole::BUILD) {
					build_msg = {adaptive.pair_id, gstate.buffered_rows, gstate.buffered_bytes, /*overflowed=*/false};
					send_build = true;
				} else {
					probe_msg = {adaptive.pair_id, gstate.buffered_rows, ExtractTopHashes(gstate.space_saving)};
					gstate.space_saving.clear();
					send_probe = true;
				}
			}
		}
		if (send_build && adaptive.send_build_stats) {
			adaptive.send_build_stats(build_msg);
		}
		if (send_probe && adaptive.send_probe_stats) {
			adaptive.send_probe_stats(probe_msg);
		}

		AdaptiveRouteMode mode = AdaptiveRouteMode::NORMAL;
		bool cancelled = false;
		if (!adaptive.route->TryGetDecision(mode, input.interrupt_state, cancelled)) {
			return SinkFinalizeType::BLOCKED;
		}
		if (cancelled || output->IsClosed()) {
			{
				std::lock_guard<std::mutex> guard(gstate.state_lock);
				gstate.buffered.reset();
				gstate.finalize_local.reset();
				gstate.finalize_flushed = true;
			}
			output->Finish();
			if (on_stage_finished && output->HasFinished()) {
				on_stage_finished();
			}
			ScheduleStageCompletionCallback(event, context, wake_handle);
			return SinkFinalizeType::READY;
		}

		if (!gstate.finalize_local) {
			gstate.finalize_local = make_uniq<ExchangeSinkLocalState>(
			    context, types, kind == ExchangeKind::REPARTITION ? output->ConsumerCount() : 1);
		}
		while (gstate.finalize_has_pending || !gstate.buffer_flushed) {
			if (output->IsClosed()) {
				gstate.buffered.reset();
				gstate.finalize_local.reset();
				gstate.finalize_has_pending = false;
				gstate.finalize_pending_offset = 0;
				gstate.finalize_flushed = true;
				output->Finish();
				if (on_stage_finished && output->HasFinished()) {
					on_stage_finished();
				}
				ScheduleStageCompletionCallback(event, context, wake_handle);
				return SinkFinalizeType::READY;
			}
			if (gstate.finalize_has_pending) {
				while (gstate.finalize_pending_offset < gstate.finalize_pending_chunk.size()) {
					if (output->IsClosed()) {
						break;
					}
					const idx_t step = RowBatch::ChooseCreditStepRows(
					    gstate.finalize_pending_chunk, gstate.finalize_pending_offset, RowBatch::MAX_BYTES);
					auto permit = output->TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
					if (!permit) {
						return SinkFinalizeType::BLOCKED;
					}
					if (gstate.finalize_pending_offset == 0 && step == gstate.finalize_pending_chunk.size()) {
						RouteChunk(gstate.finalize_pending_chunk, *gstate.finalize_local, mode);
					} else {
						DataChunk slice;
						slice.InitializeEmpty(gstate.finalize_pending_chunk.GetTypes());
						SelectionVector sel(step);
						for (idx_t i = 0; i < step; i++) {
							sel.set_index(i, gstate.finalize_pending_offset + i);
						}
						slice.Slice(gstate.finalize_pending_chunk, sel, step);
						RouteChunk(slice, *gstate.finalize_local, mode);
					}
					gstate.finalize_pending_offset += step;
				}
				gstate.finalize_pending_offset = 0;
				gstate.finalize_has_pending = false;
				continue;
			}
			if (!output->CanSend(input.interrupt_state)) {
				return SinkFinalizeType::BLOCKED;
			}
			shared_ptr<ColumnDataCollection> keep_alive;
			{
				std::lock_guard<std::mutex> guard(gstate.state_lock);
				gstate.decided_mode.store(mode, std::memory_order_relaxed);
				if (!gstate.buffered || gstate.buffered->Count() == 0) {
					gstate.buffered.reset();
					gstate.buffer_flushed = true;
					gstate.streaming_ready.store(true, std::memory_order_release);
					break;
				}
				keep_alive = gstate.buffered;
				if (!gstate.flush_initialized) {
					gstate.buffered_append = ColumnDataAppendState {};
					keep_alive->InitializeScan(gstate.flush_scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
					gstate.flush_initialized = true;
				}
				gstate.finalize_pending_chunk.Destroy();
				gstate.finalize_pending_chunk.Initialize(BufferAllocator::Get(context), plan.types);
				if (!keep_alive->Scan(gstate.flush_scan, gstate.finalize_pending_chunk) ||
				    gstate.finalize_pending_chunk.size() == 0) {
					gstate.buffered.reset();
					gstate.buffer_flushed = true;
					gstate.streaming_ready.store(true, std::memory_order_release);
					break;
				}
				gstate.finalize_pending_offset = 0;
				gstate.finalize_has_pending = true;
			}
		}
		if (!output->IsClosed() && gstate.finalize_local->broadcast_batch.HasPending()) {
			auto permit = output->TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
			if (!permit) {
				return SinkFinalizeType::BLOCKED;
			}
			gstate.finalize_local->broadcast_batch.Flush([&](unique_ptr<DataChunk> &batch) { SendBroadcast(batch); });
		}
		for (idx_t destination = 0; destination < gstate.finalize_local->batches.size(); destination++) {
			if (!gstate.finalize_local->batches[destination].HasPending()) {
				continue;
			}
			if (output->IsClosed()) {
				break;
			}
			auto permit = output->TryAcquireSendPermit(RowBatch::MAX_BYTES, input.interrupt_state);
			if (!permit) {
				return SinkFinalizeType::BLOCKED;
			}
			gstate.finalize_local->batches[destination].Flush(
			    [&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
		}
		gstate.finalize_local.reset();
		gstate.finalize_flushed = true;
	}
	output->Finish();
	if (on_stage_finished && output->HasFinished()) {
		on_stage_finished();
	}
	ScheduleStageCompletionCallback(event, context, wake_handle);
	return SinkFinalizeType::READY;
}

SinkNextBatchType ExchangeSink::NextBatch(ExecutionContext &, OperatorSinkNextBatchInput &) const {
	return SinkNextBatchType::READY;
}

SinkNextBatchType ExchangeSink::UpdateMinBatchIndex(ExecutionContext &, OperatorSinkNextBatchInput &) const {
	return SinkNextBatchType::READY;
}

unique_ptr<QueryResult> ExchangeSink::GetResult(GlobalSinkState &) const {
	return make_uniq<QueryResult>(statement_type, properties, names,
	                              make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), types),
	                              ClientProperties());
}

//===--------------------------------------------------------------------===//
// OrderedExchangeSink
//===--------------------------------------------------------------------===//

OrderedExchangeSink::OrderedExchangeSink(PreparedStatementData &statement, ResultOrdering ordering_p,
                                         shared_ptr<ExchangeOutput> output_p, shared_ptr<StageWakeHandle> wake_handle_p,
                                         std::function<void()> on_stage_finished_p)
    : PhysicalResultSink(*statement.physical_plan, statement, ordering_p), output(std::move(output_p)),
      wake_handle(std::move(wake_handle_p)), on_stage_finished(std::move(on_stage_finished_p)) {
}

unique_ptr<GlobalSinkState> OrderedExchangeSink::GetGlobalSinkState(ClientContext &context) const {
	auto &bm = BufferManager::GetBufferManager(context);
	const idx_t max_mem = bm.GetMaxMemory();
	const idx_t budget =
	    MinValue<idx_t>(ORDERED_MAX_BUFFER_BYTES, MaxValue<idx_t>(ORDERED_MIN_BUFFER_BYTES, max_mem / 16));
	auto gstate = make_uniq<OrderedExchangeSinkGlobalState>(bm, types, budget, wake_handle);
	if (wake_handle) {
		wake_handle->Attach(context, *gstate);
	}
	return gstate;
}

unique_ptr<LocalSinkState> OrderedExchangeSink::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<OrderedExchangeSinkLocalState>(context.client, types);
}

SinkResultType OrderedExchangeSink::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<OrderedExchangeSinkGlobalState>();
	auto &lstate = input.local_state.Cast<OrderedExchangeSinkLocalState>();
	if (output->IsClosed()) {
		ClearAndWakeOnClosed(gstate);
		return SinkResultType::FINISHED;
	}

	const bool batch_ordered = ordering == ResultOrdering::BATCH_INDEX_ORDERED;
	if (!batch_ordered) {
		while (lstate.pending_offset < chunk.size()) {
			if (output->IsClosed()) {
				lstate.pending_offset = 0;
				return SinkResultType::FINISHED;
			}
			if (!output->CanSend(input.interrupt_state)) {
				return SinkResultType::BLOCKED;
			}
			const idx_t step = RowBatch::ChooseCreditStepRows(chunk, lstate.pending_offset, RowBatch::MAX_BYTES);
			for (idx_t i = 0; i < step; i++) {
				lstate.slice_sel.set_index(i, lstate.pending_offset + i);
			}
			lstate.batch.Append(chunk, lstate.slice_sel, step,
			                    [&](unique_ptr<DataChunk> &rows) { output->SendToAll(rows); });
			lstate.pending_offset += step;
		}
		lstate.pending_offset = 0;
		return SinkResultType::NEED_MORE_INPUT;
	}

	const idx_t batch_idx = lstate.partition_info.batch_index.GetIndex();
	const idx_t new_min = lstate.partition_info.min_batch_index.GetIndex();
	lstate.current_batch = batch_idx;
	lstate.has_batch = true;

	{
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		AdvanceMinBatchLocked(gstate, new_min);
	}

	auto hand_over = [&](unique_ptr<DataChunk> &rows) {
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		AppendOrderedChunkLocked(gstate, batch_idx, std::move(rows));
	};

	if (!lstate.chunk_appended) {
		if (chunk.size() > 0) {
			lstate.batch.Append(chunk, *FlatVector::IncrementalSelectionVector(), chunk.size(), hand_over);
		}
		lstate.chunk_appended = true;
	}

	if (DrainReadyToSend(gstate, *output, input.interrupt_state)) {
		return SinkResultType::BLOCKED;
	}
	lstate.chunk_appended = false;
	if (output->IsClosed()) {
		ClearAndWakeOnClosed(gstate);
		return SinkResultType::FINISHED;
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkNextBatchType OrderedExchangeSink::NextBatch(ExecutionContext &, OperatorSinkNextBatchInput &input) const {
	if (ordering != ResultOrdering::BATCH_INDEX_ORDERED) {
		return SinkNextBatchType::READY;
	}
	auto &gstate = input.global_state.Cast<OrderedExchangeSinkGlobalState>();
	auto &lstate = input.local_state.Cast<OrderedExchangeSinkLocalState>();
	if (output->IsClosed()) {
		ClearAndWakeOnClosed(gstate);
		return SinkNextBatchType::READY;
	}
	if (!lstate.next_batch_flushed) {
		// Flush the finishing batch before advancing `current_batch`, so no RowBatch ever spans two batch indices.
		const bool had_prior_batch = lstate.has_batch;
		const idx_t finished_batch =
		    had_prior_batch ? lstate.current_batch : lstate.partition_info.batch_index.GetIndex();
		lstate.batch.Flush([&](unique_ptr<DataChunk> &rows) {
			std::lock_guard<std::mutex> guard(gstate.state_lock);
			AppendOrderedChunkLocked(gstate, finished_batch, std::move(rows));
		});
		const idx_t new_min = lstate.partition_info.min_batch_index.GetIndex();
		{
			std::lock_guard<std::mutex> guard(gstate.state_lock);
			if (had_prior_batch) {
				gstate.completed_batches.insert(finished_batch);
			}
			AdvanceMinBatchLocked(gstate, new_min);
		}
		lstate.next_batch_flushed = true;
	}
	if (DrainReadyToSend(gstate, *output, input.interrupt_state)) {
		return SinkNextBatchType::BLOCKED;
	}
	lstate.next_batch_flushed = false;
	lstate.current_batch = lstate.partition_info.batch_index.GetIndex();
	lstate.has_batch = true;
	return SinkNextBatchType::READY;
}

SinkNextBatchType OrderedExchangeSink::UpdateMinBatchIndex(ExecutionContext &,
                                                           OperatorSinkNextBatchInput &input) const {
	if (ordering != ResultOrdering::BATCH_INDEX_ORDERED) {
		return SinkNextBatchType::READY;
	}
	auto &gstate = input.global_state.Cast<OrderedExchangeSinkGlobalState>();
	if (output->IsClosed()) {
		ClearAndWakeOnClosed(gstate);
		return SinkNextBatchType::READY;
	}
	const idx_t new_min = input.local_state.partition_info.min_batch_index.GetIndex();
	{
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		AdvanceMinBatchLocked(gstate, new_min);
	}
	if (DrainReadyToSend(gstate, *output, input.interrupt_state)) {
		return SinkNextBatchType::BLOCKED;
	}
	return SinkNextBatchType::READY;
}

SinkCombineResultType OrderedExchangeSink::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<OrderedExchangeSinkGlobalState>();
	auto &lstate = input.local_state.Cast<OrderedExchangeSinkLocalState>();
	if (output->IsClosed()) {
		ClearAndWakeOnClosed(gstate);
		return SinkCombineResultType::FINISHED;
	}
	if (ordering != ResultOrdering::BATCH_INDEX_ORDERED) {
		if (!output->CanSend(input.interrupt_state)) {
			return SinkCombineResultType::BLOCKED;
		}
		lstate.batch.Flush([&](unique_ptr<DataChunk> &rows) { output->SendToAll(rows); });
		return SinkCombineResultType::FINISHED;
	}

	const bool had_batch = lstate.has_batch;
	const idx_t batch_idx = had_batch ? lstate.current_batch : 0;
	lstate.batch.Flush([&](unique_ptr<DataChunk> &rows) {
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		AppendOrderedChunkLocked(gstate, batch_idx, std::move(rows));
	});
	lstate.has_batch = false;
	const idx_t new_min = lstate.partition_info.min_batch_index.GetIndex();
	{
		std::lock_guard<std::mutex> guard(gstate.state_lock);
		if (had_batch) {
			gstate.completed_batches.insert(batch_idx);
		}
		AdvanceMinBatchLocked(gstate, new_min);
	}
	if (DrainReadyToSend(gstate, *output, input.interrupt_state)) {
		return SinkCombineResultType::BLOCKED;
	}
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType OrderedExchangeSink::Finalize(Pipeline &, Event &event, ClientContext &context,
                                               OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<OrderedExchangeSinkGlobalState>();
	if (!output->IsClosed()) {
		{
			std::lock_guard<std::mutex> guard(gstate.state_lock);
			for (auto &kv : gstate.out_of_order) {
				MoveBucketToReadyLocked(gstate, kv.second);
			}
			gstate.out_of_order.clear();
			gstate.completed_batches.clear();
			gstate.buffered_bytes = 0;
		}
		if (DrainReadyToSend(gstate, *output, input.interrupt_state)) {
			return SinkFinalizeType::BLOCKED;
		}
	} else {
		ClearAndWakeOnClosed(gstate);
	}
	output->Finish();
	if (on_stage_finished && output->HasFinished()) {
		on_stage_finished();
	}
	ScheduleStageCompletionCallback(event, context, wake_handle);
	return SinkFinalizeType::READY;
}

unique_ptr<QueryResult> OrderedExchangeSink::GetResult(GlobalSinkState &) const {
	return make_uniq<QueryResult>(statement_type, properties, names,
	                              make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), types),
	                              ClientProperties());
}

//===--------------------------------------------------------------------===//
// StageCollectSink
//===--------------------------------------------------------------------===//

StageCollectSink::StageCollectSink(PreparedStatementData &statement, ResultOrdering ordering_p,
                                   shared_ptr<StageWakeHandle> wake_handle_p)
    : PhysicalResultSink(*statement.physical_plan, statement, ordering_p), wake_handle(std::move(wake_handle_p)) {
}

unique_ptr<GlobalSinkState> StageCollectSink::GetGlobalSinkState(ClientContext &context) const {
	auto gstate = make_uniq<StageCollectGlobalState>(PhysicalResultSink::GetGlobalSinkState(context), wake_handle);
	if (wake_handle) {
		wake_handle->Attach(context, *gstate);
	}
	return gstate;
}

SinkResultType StageCollectSink::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<StageCollectGlobalState>();
	OperatorSinkInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
	return PhysicalResultSink::Sink(context, chunk, inner_input);
}

SinkCombineResultType StageCollectSink::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<StageCollectGlobalState>();
	OperatorSinkCombineInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
	return PhysicalResultSink::Combine(context, inner_input);
}

SinkFinalizeType StageCollectSink::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<StageCollectGlobalState>();
	OperatorSinkFinalizeInput inner_input {*gstate.inner, input.interrupt_state};
	const auto res = PhysicalResultSink::Finalize(pipeline, event, context, inner_input);
	if (res == SinkFinalizeType::READY) {
		ScheduleStageCompletionCallback(event, context, wake_handle);
	}
	return res;
}

SinkNextBatchType StageCollectSink::NextBatch(ExecutionContext &context, OperatorSinkNextBatchInput &input) const {
	auto &gstate = input.global_state.Cast<StageCollectGlobalState>();
	OperatorSinkNextBatchInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
	return PhysicalResultSink::NextBatch(context, inner_input);
}

SinkNextBatchType StageCollectSink::UpdateMinBatchIndex(ExecutionContext &context,
                                                        OperatorSinkNextBatchInput &input) const {
	auto &gstate = input.global_state.Cast<StageCollectGlobalState>();
	OperatorSinkNextBatchInput inner_input {*gstate.inner, input.local_state, input.interrupt_state};
	return PhysicalResultSink::UpdateMinBatchIndex(context, inner_input);
}

unique_ptr<QueryResult> StageCollectSink::GetResult(GlobalSinkState &state) const {
	return PhysicalResultSink::GetResult(*state.Cast<StageCollectGlobalState>().inner);
}

} // namespace duckskein
} // namespace duckdb
