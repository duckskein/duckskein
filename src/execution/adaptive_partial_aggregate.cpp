#include "duckskein/execution/adaptive_partial_aggregate.hpp"

#include "duckdb/common/row_operations/row_operations.hpp"
#include "duckdb/common/types/row/partitioned_tuple_data.hpp"
#include "duckdb/common/types/row/tuple_data_collection.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/metrics.hpp"

#include <mutex>

namespace duckdb {
namespace duckskein {

namespace {

enum class AdaptiveAggMode : uint8_t {
	AGGREGATING = 0,
	FLUSHING_FOR_BYPASS = 1,
	PASSTHROUGH = 2,
	DRAINING_FINAL = 3,
	FLUSHING_AND_RESET = 4
};

class AdaptivePartialAggGlobalState : public GlobalOperatorState {
public:
	std::mutex lock;
	idx_t active_workers = 0;
	idx_t pending_groups = 0;
	idx_t pending_bytes = 0;
	vector<unique_ptr<GroupedAggregateHashTable>> pending_hts;
};

class AdaptivePartialAggState : public OperatorState {
public:
	AdaptivePartialAggState(ClientContext &context, const vector<LogicalType> &group_types,
	                        const vector<LogicalType> &payload_types, const vector<AggregateObject> &aggregate_objects,
	                        const TupleDataLayout &state_layout)
	    : arena(BufferAllocator::Get(context)), addresses(LogicalType::POINTER), update_addresses(LogicalType::POINTER),
	      layout(state_layout.Copy()) {
		if (!group_types.empty()) {
			group_chunk.InitializeEmpty(group_types);
			scan_groups.Initialize(BufferAllocator::Get(context), group_types);
			group_scan_ids.reserve(group_types.size());
			for (idx_t i = 0; i < group_types.size(); i++) {
				group_scan_ids.push_back(i);
			}
		}
		if (!payload_types.empty()) {
			payload_chunk.InitializeEmpty(payload_types);
		}
		if (!aggregate_objects.empty()) {
			filter_set.Initialize(context, aggregate_objects, payload_types);
		}
	}

	~AdaptivePartialAggState() override {
		// If destroyed mid-drain (e.g. early LIMIT / cancellation), destroy any remaining non-trivial aggregate
		// states inside `drain_data` before releasing the tuple blocks and `ht`'s aggregate allocators.
		if (scan_initialized && drain_data && drain_layout && drain_layout->HasDestructor()) {
			try {
				RowOperationsState row_state(arena);
				while (drain_data->Scan(tuple_scan_state, scan_groups)) {
					RowOperations::DestroyStates(row_state, *drain_layout, tuple_scan_state.chunk_state.row_locations);
				}
			} catch (const std::exception &) {
			}
		}
		drain_data.reset();
		drain_layout.reset();
		ht.reset();
	}

	void BeginDrainFromHT() {
		if (!ht) {
			return;
		}
		// Release the hash pointer table immediately before scanning so over-budget flushes shed RAM right away and
		// never trigger FindOrCreateGroups / Resize(2x) or FetchAggregates type assertions.
		ht->ClearPointerTable();
		drain_layout = ht->GetLayoutPtr();
		auto parted = ht->AcquirePartitionedData();
		drain_data = parted->GetUnpartitioned();
		if (!drain_data || drain_data->Count() == 0) {
			drain_data.reset();
			drain_layout.reset();
			ht.reset();
			return;
		}
		drain_data->InitializeScan(tuple_scan_state, group_scan_ids, TupleDataPinProperties::DESTROY_AFTER_DONE);
		scan_initialized = true;
	}

	void FinishDrain() {
		drain_data.reset();
		drain_layout.reset();
		ht.reset();
		arena.Reset();
		scan_initialized = false;
	}

	bool ScanNextFromDrain(DataChunk &chunk, idx_t group_count, bool has_aggregates) {
		if (!drain_data) {
			return false;
		}
		arena.Reset();
		scan_groups.Reset();
		if (drain_data->Scan(tuple_scan_state, scan_groups)) {
			const idx_t scanned = scan_groups.size();
			for (idx_t g = 0; g < group_count; g++) {
				chunk.data[g].Reference(scan_groups.data[g]);
			}
			chunk.SetChildCardinality(scanned);
			if (has_aggregates) {
				RowOperationsState row_state(arena);
				struct DrainRowGuard {
					AdaptivePartialAggState &state;
					RowOperationsState &row_state;
					~DrainRowGuard() {
						if (state.drain_layout && state.drain_layout->HasDestructor()) {
							RowOperations::DestroyStates(row_state, *state.drain_layout,
							                             state.tuple_scan_state.chunk_state.row_locations);
						}
					}
				} row_guard {*this, row_state};
				RowOperations::FinalizeStates(row_state, *drain_layout, tuple_scan_state.chunk_state.row_locations,
				                              chunk, group_count);
			}
			return true;
		}
		FinishDrain();
		return false;
	}

	AdaptiveAggMode mode = AdaptiveAggMode::AGGREGATING;
	unique_ptr<GroupedAggregateHashTable> ht;
	shared_ptr<TupleDataLayout> drain_layout;
	unique_ptr<TupleDataCollection> drain_data;
	TupleDataScanState tuple_scan_state;
	vector<column_t> group_scan_ids;
	bool scan_initialized = false;
	bool registered = false;
	idx_t input_rows = 0;
	idx_t next_check_rows = AdaptivePartialAggregate::SAMPLE_ROWS;

	DataChunk group_chunk;
	DataChunk payload_chunk;
	DataChunk scan_groups;

	ArenaAllocator arena;
	AllocatedData scratch_states;
	idx_t scratch_capacity = 0;
	Vector addresses;
	Vector update_addresses;
	TupleDataLayout layout;
	AggregateFilterDataSet filter_set;
};

} // namespace

bool AdaptivePartialAggregate::CanWrap(const PhysicalOperator &op) {
	if (op.type != PhysicalOperatorType::HASH_GROUP_BY || op.children.size() != 1) {
		return false;
	}
	const auto &agg = op.Cast<PhysicalHashAggregate>();
	const auto &data = agg.grouped_aggregate_data;
	if (data.groups.empty() || agg.distinct_collection_info || agg.grouping_sets.size() != 1 ||
	    agg.grouping_sets[0].size() != data.groups.size() || !data.grouping_functions.empty()) {
		return false;
	}
	if (op.types.size() != data.groups.size() + data.aggregates.size()) {
		return false;
	}
	for (const auto &group : data.groups) {
		if (group->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return false;
		}
	}
	for (const auto &expr : data.aggregates) {
		if (expr->GetExpressionClass() != ExpressionClass::BOUND_AGGREGATE) {
			return false;
		}
		const auto &aggr = expr->Cast<BoundAggregateExpression>();
		if (aggr.IsDistinct() || aggr.GetOrderBys()) {
			return false;
		}
		for (const auto &child : aggr.GetChildren()) {
			if (child->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				return false;
			}
		}
		if (aggr.GetFilter() && agg.filter_indexes.find(*aggr.GetFilter()) == agg.filter_indexes.end()) {
			return false;
		}
	}
	return true;
}

AdaptivePartialAggregate::AdaptivePartialAggregate(PhysicalPlan &physical_plan, ClientContext &,
                                                   const PhysicalHashAggregate &source)
    : PhysicalOperator(physical_plan, TYPE, source.types, source.estimated_cardinality),
      group_validity(source.groupings.empty() ? TupleDataValidityType::CAN_HAVE_NULL_VALUES
                                              : source.groupings[0].table_data.group_validity) {
	const auto &data = source.grouped_aggregate_data;
	group_types = data.group_types;
	payload_types = data.payload_types;
	for (const auto &group : data.groups) {
		group_indices.push_back(group->Cast<BoundReferenceExpression>().Index());
	}
	for (const auto &expr : data.aggregates) {
		auto copy = expr->Copy();
		auto &aggr = copy->Cast<BoundAggregateExpression>();
		for (const auto &child : aggr.GetChildren()) {
			payload_arg_indices.push_back(child->Cast<BoundReferenceExpression>().Index());
		}
		aggregate_bindings.push_back(&aggr);
		aggregates.push_back(std::move(copy));
	}
	for (const auto &expr : data.aggregates) {
		const auto &aggr = expr->Cast<BoundAggregateExpression>();
		if (aggr.GetFilter()) {
			filter_input_indices.push_back(source.filter_indexes.at(*aggr.GetFilter()));
		}
	}
	aggregate_objects = AggregateObject::CreateAggregateObjects(aggregate_bindings);
	if (!aggregate_objects.empty()) {
		state_layout.Initialize(aggregate_objects);
	}
	children.push_back(source.children[0]);
}

unique_ptr<GlobalOperatorState> AdaptivePartialAggregate::GetGlobalOperatorState(ClientContext &) const {
	return make_uniq<AdaptivePartialAggGlobalState>();
}

unique_ptr<OperatorState> AdaptivePartialAggregate::GetOperatorState(ExecutionContext &context) const {
	return make_uniq<AdaptivePartialAggState>(context.client, group_types, payload_types, aggregate_objects,
	                                          state_layout);
}

void AdaptivePartialAggregate::BuildInputChunks(DataChunk &input, DataChunk &group_chunk,
                                                DataChunk &payload_chunk) const {
	const idx_t count = input.size();
	for (idx_t i = 0; i < group_indices.size(); i++) {
		group_chunk.data[i].Reference(input.data[group_indices[i]]);
	}
	group_chunk.SetChildCardinality(count);

	idx_t payload_pos = 0;
	for (const auto col : payload_arg_indices) {
		payload_chunk.data[payload_pos++].Reference(input.data[col]);
	}
	for (const auto col : filter_input_indices) {
		payload_chunk.data[payload_pos++].Reference(input.data[col]);
	}
	if (!payload_types.empty()) {
		payload_chunk.SetChildCardinality(count);
	}
}

void AdaptivePartialAggregate::EmitPassthrough(ExecutionContext &context, DataChunk &input, DataChunk &output,
                                               OperatorState &state_p) const {
	const idx_t count = input.size();
	if (count == 0) {
		output.SetChildCardinality(0);
		return;
	}
	const idx_t group_count = group_indices.size();
	for (idx_t g = 0; g < group_count; g++) {
		output.data[g].Reference(input.data[group_indices[g]]);
	}
	if (aggregate_objects.empty()) {
		output.SetChildCardinality(count);
		return;
	}

	auto &state = state_p.Cast<AdaptivePartialAggState>();
	state.arena.Reset();
	BuildInputChunks(input, state.group_chunk, state.payload_chunk);

	const idx_t row_width = state.layout.GetRowWidth();
	const idx_t required_bytes = count * row_width;
	if (required_bytes > state.scratch_capacity) {
		state.scratch_states = BufferAllocator::Get(context.client).Allocate(required_bytes);
		state.scratch_capacity = required_bytes;
	}

	state.addresses.SetVectorType(VectorType::FLAT_VECTOR);
	auto *addr_ptr = FlatVector::GetDataMutable<data_ptr_t>(state.addresses);
	data_ptr_t base = state.scratch_states.get();
	for (idx_t i = 0; i < count; i++) {
		addr_ptr[i] = base + i * row_width;
	}
	FlatVector::SetSize(state.addresses, count_t(count));

	RowOperations::InitializeStates(state.layout, state.addresses, *FlatVector::IncrementalSelectionVector(), count);

	RowOperationsState row_state(state.arena);
	// Always destroy initialized non-trivial aggregate states, even if UpdateStates or FinalizeStates throws
	// mid-chunk. `state.arena` is reset at the start of the next chunk (or on state destruction) so it outlives
	// downstream consumption of `output`.
	struct ScratchStatesGuard {
		AdaptivePartialAggState &state;
		RowOperationsState &row_state;
		~ScratchStatesGuard() {
			if (state.layout.HasDestructor()) {
				RowOperations::DestroyStates(row_state, state.layout, state.addresses);
			}
		}
	} scratch_guard {state, row_state};

	// Copy row-start addresses into scratch vector for UpdateStates, which advances addresses per aggregate.
	VectorOperations::Copy(state.addresses, state.update_addresses, count, 0, 0);
	FlatVector::SetSize(state.update_addresses, count_t(count));
	VectorOperations::AddInPlace(state.update_addresses, UnsafeNumericCast<int64_t>(state.layout.GetAggrOffset()));

	auto &layout_aggrs = state.layout.GetAggregates();
	idx_t payload_idx = 0;
	for (idx_t a = 0; a < layout_aggrs.size(); a++) {
		auto &aggr = layout_aggrs[a];
		if (aggr.filter) {
			RowOperations::UpdateFilteredStates(row_state, state.filter_set.GetFilterData(a), aggr,
			                                    state.update_addresses, state.payload_chunk, payload_idx);
		} else {
			RowOperations::UpdateStates(row_state, aggr, state.update_addresses, state.payload_chunk, payload_idx);
		}
		payload_idx += aggr.child_count;
		VectorOperations::AddInPlace(state.update_addresses, UnsafeNumericCast<int64_t>(aggr.payload_size));
	}

	output.SetChildCardinality(count);
	RowOperations::FinalizeStates(row_state, state.layout, state.addresses, output, group_count);
}

OperatorResultType AdaptivePartialAggregate::Execute(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                     GlobalOperatorState &gstate_p, OperatorState &state_p) const {
	auto &gstate = gstate_p.Cast<AdaptivePartialAggGlobalState>();
	auto &state = state_p.Cast<AdaptivePartialAggState>();
	const idx_t group_count = group_indices.size();

	if (!state.registered && input.size() > 0) {
		std::lock_guard<std::mutex> guard(gstate.lock);
		gstate.active_workers++;
		state.registered = true;
	}

	const bool has_aggregates = !aggregate_objects.empty();
	if (state.mode == AdaptiveAggMode::FLUSHING_FOR_BYPASS || state.mode == AdaptiveAggMode::FLUSHING_AND_RESET) {
		if (state.ScanNextFromDrain(chunk, group_count, has_aggregates)) {
			return OperatorResultType::HAVE_MORE_OUTPUT;
		}
		const bool was_bypass = state.mode == AdaptiveAggMode::FLUSHING_FOR_BYPASS;
		if (was_bypass) {
			state.mode = AdaptiveAggMode::PASSTHROUGH;
		} else {
			state.input_rows = 0;
			state.next_check_rows = SAMPLE_ROWS;
			state.mode = AdaptiveAggMode::AGGREGATING;
		}
	}

	if (state.mode == AdaptiveAggMode::PASSTHROUGH) {
		EmitPassthrough(context, input, chunk, state);
		return OperatorResultType::NEED_MORE_INPUT;
	}

	// AGGREGATING mode: insert into thread-local hash table and evaluate reduction ratio and memory budget.
	if (input.size() == 0) {
		chunk.SetChildCardinality(0);
		return OperatorResultType::NEED_MORE_INPUT;
	}
	if (!state.ht) {
		state.ht = make_uniq<GroupedAggregateHashTable>(
		    context.client, BufferAllocator::Get(context.client), group_types, payload_types, aggregate_bindings,
		    GroupedAggregateHashTable::InitialCapacity(), /*radix_bits=*/0, group_validity);
	}
	BuildInputChunks(input, state.group_chunk, state.payload_chunk);
	state.ht->AddChunk(state.group_chunk, state.payload_chunk, AggregateType::NON_DISTINCT);
	state.input_rows += input.size();

	auto &bm = BufferManager::GetBufferManager(context.client);
	const idx_t max_mem = bm.GetMaxMemory();
	const idx_t max_ht_bytes = MinValue<idx_t>(MAX_LOCAL_HT_BYTES, MaxValue<idx_t>(MIN_LOCAL_HT_BYTES, max_mem / 32));
	const bool external_pressure = bm.GetUsedMemory() >= max_mem - max_mem / 4;
	const bool over_budget = state.ht->GetSizeInBytes() >= max_ht_bytes || external_pressure;
	if (over_budget) {
		// Under external BufferManager pressure, switch directly to passthrough bypass so we do not thrash
		// allocate/flush cycles on every chunk while other operators hold memory.
		if (external_pressure || state.ht->Count() * 100 > state.input_rows * MAX_DISTINCT_PERCENT) {
			MetricsRegistry::Get(*context.client.db)->RecordAdaptiveAggBypass();
			state.mode = AdaptiveAggMode::FLUSHING_FOR_BYPASS;
		} else {
			state.mode = AdaptiveAggMode::FLUSHING_AND_RESET;
		}
		state.BeginDrainFromHT();
		// Return NEED_MORE_INPUT because `input` is already absorbed in `state.ht`; the flush drains on the next
		// Execute() call (before processing that next input) or in FinalExecute() if `input` was the last chunk.
		chunk.SetChildCardinality(0);
		return OperatorResultType::NEED_MORE_INPUT;
	}
	if (state.input_rows >= state.next_check_rows) {
		if (state.ht->Count() * 100 > state.input_rows * MAX_DISTINCT_PERCENT) {
			MetricsRegistry::Get(*context.client.db)->RecordAdaptiveAggBypass();
			state.BeginDrainFromHT();
			state.mode = AdaptiveAggMode::FLUSHING_FOR_BYPASS;
		} else {
			state.next_check_rows = state.input_rows + RECHECK_INTERVAL;
		}
	}
	chunk.SetChildCardinality(0);
	return OperatorResultType::NEED_MORE_INPUT;
}

OperatorFinalizeResultType AdaptivePartialAggregate::FinalExecute(ExecutionContext &context, DataChunk &chunk,
                                                                  GlobalOperatorState &gstate_p,
                                                                  OperatorState &state_p) const {
	auto &gstate = gstate_p.Cast<AdaptivePartialAggGlobalState>();
	auto &state = state_p.Cast<AdaptivePartialAggState>();
	const idx_t group_count = group_indices.size();

	const bool has_aggregates = !aggregate_objects.empty();
	const auto scan_next_from_drain = [&]() -> bool {
		if (!state.drain_data && state.ht) {
			state.BeginDrainFromHT();
		}
		return state.ScanNextFromDrain(chunk, group_count, has_aggregates);
	};

	// Finish draining any already-started flush before handing off / combining worker-local tables.
	if (state.mode == AdaptiveAggMode::FLUSHING_FOR_BYPASS || state.mode == AdaptiveAggMode::FLUSHING_AND_RESET) {
		if (scan_next_from_drain()) {
			return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
		}
		state.mode = AdaptiveAggMode::PASSTHROUGH;
	}

	if (state.mode != AdaptiveAggMode::DRAINING_FINAL) {
		auto &bm = BufferManager::GetBufferManager(context.client);
		const idx_t max_mem = bm.GetMaxMemory();
		const idx_t max_ht_bytes =
		    MinValue<idx_t>(MAX_LOCAL_HT_BYTES, MaxValue<idx_t>(MIN_LOCAL_HT_BYTES, max_mem / 32));
		const idx_t max_pending_bytes = max_ht_bytes * 2;
		const bool under_memory_headroom = bm.GetUsedMemory() < max_mem - max_mem / 4;
		vector<unique_ptr<GroupedAggregateHashTable>> to_combine;
		if (state.registered) {
			std::lock_guard<std::mutex> guard(gstate.lock);
			state.registered = false;
			D_ASSERT(gstate.active_workers > 0);
			gstate.active_workers--;
			// Park non-empty partial hash tables on non-final concurrent threads so the last thread merges all
			// threads' partial groups into a single Worker-level hash table before network transmission.
			const idx_t ht_bytes = state.ht ? state.ht->GetSizeInBytes() : 0;
			if (state.mode == AdaptiveAggMode::AGGREGATING && state.ht && state.ht->Count() > 0 &&
			    gstate.active_workers > 0 && under_memory_headroom && ht_bytes < max_ht_bytes &&
			    gstate.pending_groups + state.ht->Count() <= MAX_PENDING_MERGE_GROUPS &&
			    gstate.pending_bytes + ht_bytes <= max_pending_bytes) {
				gstate.pending_groups += state.ht->Count();
				gstate.pending_bytes += ht_bytes;
				gstate.pending_hts.push_back(std::move(state.ht));
				chunk.SetChildCardinality(0);
				return OperatorFinalizeResultType::FINISHED;
			}
			if (gstate.active_workers == 0 && !gstate.pending_hts.empty()) {
				to_combine = std::move(gstate.pending_hts);
				gstate.pending_hts.clear();
				gstate.pending_groups = 0;
				gstate.pending_bytes = 0;
			}
		}
		for (auto &other : to_combine) {
			if (!other || other->Count() == 0) {
				other.reset();
				continue;
			}
			if (!state.ht) {
				state.ht = std::move(other);
			} else {
				state.ht->Combine(*other);
				other.reset();
			}
		}
		state.mode = AdaptiveAggMode::DRAINING_FINAL;
	}

	if (scan_next_from_drain()) {
		return OperatorFinalizeResultType::HAVE_MORE_OUTPUT;
	}
	chunk.SetChildCardinality(0);
	return OperatorFinalizeResultType::FINISHED;
}

} // namespace duckskein
} // namespace duckdb
