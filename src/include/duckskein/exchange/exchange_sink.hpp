#pragma once

#include "duckdb/execution/operator/helper/physical_result_collector.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange.hpp"

namespace duckdb {
namespace duckskein {

// Stands at the end of a stage, where DuckDB would collect the result, and sends the rows through an exchange. All
// threads of the stage send at once, so the order of the rows is lost.
class ExchangeSink : public PhysicalResultCollector {
public:
	ExchangeSink(PreparedStatementData &statement, const Exchange &exchange, shared_ptr<ExchangeOutput> output);

	string GetName() const override {
		return "DUCKSKEIN_EXCHANGE_SINK";
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	unique_ptr<LocalSinkState> GetLocalSinkState(ExecutionContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkCombineResultType Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;
	// The rows are not here any more, so the result is empty.
	unique_ptr<QueryResult> GetResult(GlobalSinkState &state) const override;

	bool ParallelSink() const override {
		return true;
	}
	bool SinkOrderDependent() const override {
		return false;
	}

private:
	void Send(idx_t destination, unique_ptr<DataChunk> &rows) const;

	const ExchangeKind kind;
	const vector<idx_t> hash_columns;
	const NullKeys null_keys;
	// Of the hash columns, those with integers that are hashed as BIGINT, so that keys of different types meet
	vector<bool> widened;
	const shared_ptr<ExchangeOutput> output;
};

} // namespace duckskein
} // namespace duckdb
