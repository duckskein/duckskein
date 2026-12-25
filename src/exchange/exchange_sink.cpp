#include "duckskein/exchange/exchange_sink.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/planning/plan_operators.hpp"

namespace duckdb {
namespace duckskein {

namespace {

class ExchangeSinkLocalState : public LocalSinkState {
public:
	ExchangeSinkLocalState(ClientContext &context, const vector<LogicalType> &types, idx_t destinations)
	    : hashes(LogicalType::HASH), rows(destinations), counts(destinations) {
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

// The hash tables of the consumer use the low and the high bits of the same hash. If the rows of a consumer agreed on
// some of these bits, they would collide there.
idx_t SelectConsumer(hash_t hash, idx_t consumer_count) {
	return ((hash * 0x9E3779B97F4A7C15ULL) >> 32) % consumer_count;
}

} // namespace

ExchangeSink::ExchangeSink(PreparedStatementData &statement, const Exchange &exchange,
                           shared_ptr<ExchangeOutput> output_p)
    : PhysicalResultCollector(*statement.physical_plan, statement), kind(exchange.kind),
      hash_columns(exchange.hash_columns), null_keys(exchange.null_keys), output(std::move(output_p)) {
	for (const auto column : hash_columns) {
		const auto &type = plan.types[column];
		widened.push_back(type != LogicalType::BIGINT && HashAlike(type, LogicalType::BIGINT));
	}
}

unique_ptr<GlobalSinkState> ExchangeSink::GetGlobalSinkState(ClientContext &) const {
	return make_uniq<GlobalSinkState>();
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

SinkResultType ExchangeSink::Sink(ExecutionContext &, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &state = input.local_state.Cast<ExchangeSinkLocalState>();
	if (!output->CanSend(input.interrupt_state)) {
		return SinkResultType::BLOCKED;
	}
	if (output->IsClosed()) {
		return SinkResultType::FINISHED;
	}

	for (idx_t column = 0; column < types.size(); column++) {
		state.sent.data[column].Reference(chunk.data[column]);
	}
	state.sent.SetChildCardinality(chunk.size());
	const auto append = [&](idx_t destination, const SelectionVector &rows, idx_t count) {
		state.batches[destination].Append(state.sent, rows, count,
		                                  [&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
	};

	const auto take_turns = [&]() {
		const auto consumer = state.next_consumer;
		state.next_consumer = (consumer + 1) % state.batches.size();
		return consumer;
	};

	if (hash_columns.empty()) {
		append(take_turns(), *FlatVector::IncrementalSelectionVector(), chunk.size());
		return SinkResultType::NEED_MORE_INPUT;
	}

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
	const auto has_null_key = [&](idx_t row) {
		return std::any_of(state.nullable_keys.begin(), state.nullable_keys.end(), [&](const UnifiedVectorFormat &key) {
			return !key.validity.RowIsValid(key.sel->get_index(row));
		});
	};
	UnifiedVectorFormat format;
	state.hashes.ToUnifiedFormat(format);
	const auto hashes = UnifiedVectorFormat::GetData<hash_t>(format);
	auto &counts = state.counts;
	std::fill(counts.begin(), counts.end(), 0);
	for (idx_t row = 0; row < chunk.size(); row++) {
		idx_t consumer;
		if (!has_null_key(row)) {
			consumer = SelectConsumer(hashes[format.sel->get_index(row)], counts.size());
		} else if (null_keys == NullKeys::NOWHERE) {
			continue;
		} else {
			consumer = take_turns();
		}
		state.rows[consumer].set_index(counts[consumer]++, row);
	}
	for (idx_t consumer = 0; consumer < counts.size(); consumer++) {
		if (counts[consumer] > 0) {
			append(consumer, state.rows[consumer], counts[consumer]);
		}
	}
	return SinkResultType::NEED_MORE_INPUT;
}

SinkCombineResultType ExchangeSink::Combine(ExecutionContext &, OperatorSinkCombineInput &input) const {
	auto &state = input.local_state.Cast<ExchangeSinkLocalState>();
	for (idx_t destination = 0; destination < state.batches.size(); destination++) {
		state.batches[destination].Flush([&](unique_ptr<DataChunk> &batch) { Send(destination, batch); });
	}
	return SinkCombineResultType::FINISHED;
}

SinkFinalizeType ExchangeSink::Finalize(Pipeline &, Event &, ClientContext &, OperatorSinkFinalizeInput &) const {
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
