#include "duckskein/exchange/exchange_sink.hpp"

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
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
};

class ExchangeSinkGlobalState : public GlobalSinkState {
public:
	std::mutex lock;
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
	bool finalize_flushed = false;
};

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

} // namespace

ExchangeSink::ExchangeSink(PreparedStatementData &statement, const Exchange &exchange,
                           shared_ptr<ExchangeOutput> output_p, AdaptiveSinkConfig adaptive_p)
    : PhysicalResultCollector(*statement.physical_plan, statement), kind(exchange.kind),
      hash_columns(exchange.hash_columns), null_keys(exchange.null_keys), output(std::move(output_p)),
      adaptive(std::move(adaptive_p)) {
	for (const auto column : hash_columns) {
		widened.push_back(NeedsWidenedHash(plan.types[column]));
	}
}

unique_ptr<GlobalSinkState> ExchangeSink::GetGlobalSinkState(ClientContext &) const {
	auto gstate = make_uniq<ExchangeSinkGlobalState>();
	if (adaptive.role == AdaptiveRole::NONE) {
		gstate->streaming_ready.store(true, std::memory_order_relaxed);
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
		return SinkResultType::FINISHED;
	}

	// Steady-state fast path (non-adaptive exchanges, or adaptive exchanges after route decision + buffer flush).
	if (gstate.streaming_ready.load(std::memory_order_acquire)) {
		if (!output->CanSend(input.interrupt_state)) {
			return SinkResultType::BLOCKED;
		}
		RouteChunk(chunk, state, gstate.decided_mode.load(std::memory_order_relaxed));
		return SinkResultType::NEED_MORE_INPUT;
	}

	// Adaptive buffering / sampling phase.
	AdaptiveBuildStatsMessage build_msg;
	AdaptiveProbeStatsMessage probe_msg;
	bool send_build = false;
	bool send_probe = false;
	bool already_sent_stats = false;
	{
		std::lock_guard<std::mutex> guard(gstate.lock);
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

	while (!gstate.streaming_ready.load(std::memory_order_acquire)) {
		if (!output->CanSend(input.interrupt_state)) {
			return SinkResultType::BLOCKED;
		}
		if (output->IsClosed()) {
			return SinkResultType::FINISHED;
		}
		shared_ptr<ColumnDataCollection> keep_alive;
		DataChunk to_route;
		{
			std::lock_guard<std::mutex> guard(gstate.lock);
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
				// DISALLOW_ZERO_COPY ensures `to_route` owns independent copies of vector data and string buffers so
				// parallel flush threads scanning `gstate.flush_scan` cannot unpin or unswizzle another thread's block.
				keep_alive->InitializeScan(gstate.flush_scan, ColumnDataScanProperties::DISALLOW_ZERO_COPY);
				gstate.flush_initialized = true;
			}
			to_route.Initialize(BufferAllocator::Get(context.client), plan.types);
			if (!keep_alive->Scan(gstate.flush_scan, to_route) || to_route.size() == 0) {
				gstate.buffered.reset();
				gstate.buffer_flushed = true;
				gstate.streaming_ready.store(true, std::memory_order_release);
				break;
			}
		}
		RouteChunk(to_route, state, mode);
	}

	if (!output->CanSend(input.interrupt_state)) {
		return SinkResultType::BLOCKED;
	}
	RouteChunk(chunk, state, mode);
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType ExchangeSink::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &state = input.local_state.Cast<ExchangeSinkLocalState>();
	state.broadcast_batch.Flush([&](unique_ptr<DataChunk> &batch) { SendBroadcast(batch); });
	for (idx_t destination = 0; destination < state.batches.size(); destination++) {
		state.batches[destination].Flush([&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
	}
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType ExchangeSink::Finalize(Pipeline &, Event &, ClientContext &context,
                                        OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<ExchangeSinkGlobalState>();
	if (adaptive.role != AdaptiveRole::NONE && !gstate.finalize_flushed) {
		AdaptiveBuildStatsMessage build_msg;
		AdaptiveProbeStatsMessage probe_msg;
		bool send_build = false;
		bool send_probe = false;
		{
			std::lock_guard<std::mutex> guard(gstate.lock);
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
			std::lock_guard<std::mutex> guard(gstate.lock);
			gstate.buffered.reset();
			gstate.finalize_local.reset();
			gstate.finalize_flushed = true;
			output->Finish();
			return SinkFinalizeType::READY;
		}

		if (!gstate.finalize_local) {
			gstate.finalize_local = make_uniq<ExchangeSinkLocalState>(
			    context, types, kind == ExchangeKind::REPARTITION ? output->ConsumerCount() : 1);
		}
		while (!gstate.buffer_flushed) {
			if (!output->CanSend(input.interrupt_state)) {
				return SinkFinalizeType::BLOCKED;
			}
			if (output->IsClosed()) {
				gstate.buffered.reset();
				gstate.finalize_local.reset();
				gstate.finalize_flushed = true;
				output->Finish();
				return SinkFinalizeType::READY;
			}
			shared_ptr<ColumnDataCollection> keep_alive;
			DataChunk to_route;
			{
				std::lock_guard<std::mutex> guard(gstate.lock);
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
				to_route.Initialize(BufferAllocator::Get(context), plan.types);
				if (!keep_alive->Scan(gstate.flush_scan, to_route) || to_route.size() == 0) {
					gstate.buffered.reset();
					gstate.buffer_flushed = true;
					gstate.streaming_ready.store(true, std::memory_order_release);
					break;
				}
			}
			RouteChunk(to_route, *gstate.finalize_local, mode);
		}
		gstate.finalize_local->broadcast_batch.Flush([&](unique_ptr<DataChunk> &batch) { SendBroadcast(batch); });
		for (idx_t destination = 0; destination < gstate.finalize_local->batches.size(); destination++) {
			gstate.finalize_local->batches[destination].Flush(
			    [&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
		}
		gstate.finalize_local.reset();
		gstate.finalize_flushed = true;
	}
	output->Finish();
	return SinkFinalizeType::READY;
}

unique_ptr<QueryResult> ExchangeSink::GetResult(GlobalSinkState &) const {
	return make_uniq<QueryResult>(statement_type, properties, names,
	                              make_uniq<ColumnDataCollection>(Allocator::DefaultAllocator(), types),
	                              ClientProperties());
}

} // namespace duckskein
} // namespace duckdb
