#pragma once

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/materialized_exchange.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/planning/distributed_plan.hpp"

namespace duckdb {
class ExtensionLoader;
class PhysicalPlan;
class PhysicalTableScan;

namespace duckskein {

struct ExchangeSourceData : public TableFunctionData {
	uint32_t exchange = 0;
	ExchangeKind kind = ExchangeKind::GATHER;
	bool ordered = false;
	bool fixed_order = false;
	// True when this exchange spools via shared storage; used for EXPLAIN display.
	bool spooled = false;
	vector<LogicalType> types;
	// The query that produces the rows. Only set in the part of a plan that the Coordinator runs.
	shared_ptr<const DistributedPlan> plan;
};

// Where the rows of an exchange arrive
struct OpenExchange {
	shared_ptr<ExchangeInput> input;
	// If the exchange goes through files, it has the rows, once the end of `input` tells that the files are complete.
	unique_ptr<SpoolInput> spool;
	// If the exchange is MATERIALIZED, each ExchangeSource gets an independent local reader cursor.
	shared_ptr<MaterializedReader> materialized;
};

// Lets the exchange sources of a connection find their rows.
class ExchangeProvider : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "duckskein_exchange_provider";

	virtual OpenExchange Open(ClientContext &context, const ExchangeSourceData &source) = 0;
	// Called when an exchange source global state is torn down at pipeline completion or cancellation.
	virtual void OnExchangeClose(ClientContext &) {
	}
	// Returns true when an enclosing retry controller has captured the attempt's Coordinator failure so the inner
	// pipeline parks cleanly instead of pushing the error into the inner Executor.
	virtual bool ShouldSuppressErrorForRetry(ClientContext &, const ErrorData &) {
		return false;
	}
	// What EXPLAIN ANALYZE tells about the stages behind an exchange, once its last row has arrived
	virtual InsertionOrderPreservingMap<string> DescribeStages(uint32_t exchange) {
		return InsertionOrderPreservingMap<string>();
	}
};

// Creates the operator that reads an exchange. DuckDB sees the scan of a table function.
PhysicalTableScan &CreateExchangeSource(PhysicalPlan &plan, const Exchange &exchange, idx_t estimated_rows);

// Returns the exchange that a scan reads, or nullptr if it scans something else.
optional_ptr<ExchangeSourceData> TryGetExchangeSource(const PhysicalTableScan &scan);

void RegisterExchangeSource(ExtensionLoader &loader);

} // namespace duckskein
} // namespace duckdb
