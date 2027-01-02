#include "duckskein/exchange/exchange_source.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/profiler/profiling_node.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"

namespace duckdb {
namespace duckskein {

namespace {

struct ExchangeSourceGlobalState : public GlobalTableFunctionState {
	ExchangeSourceGlobalState(ClientContext &context_p, shared_ptr<ExchangeProvider> provider_p,
	                          OpenExchange exchange_p, idx_t threads)
	    : context(context_p), provider(std::move(provider_p)), exchange(std::move(exchange_p)),
	      max_threads(exchange.input ? MinValue(threads, exchange.input->MaxReaders()) : threads) {
	}
	~ExchangeSourceGlobalState() override {
		if (exchange.input) {
			exchange.input->CloseAll();
		}
		if (exchange.materialized) {
			exchange.materialized->Close();
		}
		provider->OnExchangeClose(context);
	}
	idx_t MaxThreads() const override {
		return max_threads;
	}

	ClientContext &context;
	const shared_ptr<ExchangeProvider> provider;
	const OpenExchange exchange;
	const idx_t max_threads;
};

struct ExchangeSourceLocalState : public LocalTableFunctionState {
	explicit ExchangeSourceLocalState(shared_ptr<ExchangeInput> input_p) : input(std::move(input_p)) {
	}
	// A thread of DuckDB only ends when there are no rows any more, or when nobody needs those that are left, for
	// example because the other side of a join is empty. The state of the scan would live until the end of the stage.
	// Until then, the producers would wait for credit, and could not send rows to the other consumers either.
	~ExchangeSourceLocalState() override {
		if (input) {
			input->Close(reader);
		}
	}

	const shared_ptr<ExchangeInput> input;
	ExchangeReader reader;
	SpoolInput::Position spool_position;
	ColumnDataLocalScanState materialized_scan;
	shared_ptr<ColumnDataCollection> pinned_materialized;
	// Whether this thread has seen the end of the exchange
	bool finished = false;
};

unique_ptr<FunctionData> BindExchangeSource(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                            vector<Identifier> &) {
	throw BinderException("this function is part of distributed plans and cannot be called");
}

unique_ptr<GlobalTableFunctionState> InitExchangeSource(ClientContext &context, TableFunctionInitInput &input) {
	auto provider = context.registered_state->Get<ExchangeProvider>(ExchangeProvider::STATE_KEY);
	if (!provider) {
		throw InternalException("an exchange source needs a distributed query");
	}
	auto opened = provider->Open(context, input.bind_data->Cast<ExchangeSourceData>());
	return make_uniq<ExchangeSourceGlobalState>(context, std::move(provider), std::move(opened),
	                                            TaskScheduler::GetScheduler(context).NumberOfThreads());
}

unique_ptr<LocalTableFunctionState> InitExchangeSourceThread(ExecutionContext &, TableFunctionInitInput &,
                                                             GlobalTableFunctionState *global) {
	return make_uniq<ExchangeSourceLocalState>(global->Cast<ExchangeSourceGlobalState>().exchange.input);
}

void ScanExchange(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &global = data.global_state->Cast<ExchangeSourceGlobalState>();
	auto &local = data.local_state->Cast<ExchangeSourceLocalState>();
	const auto &types = data.bind_data->Cast<ExchangeSourceData>().types;
	if (!data.interrupt_state) {
		throw InternalException("an exchange source has to wait for rows without a callback");
	}
	if (global.exchange.materialized) {
		const auto result = global.exchange.materialized->Pop(local.materialized_scan, local.pinned_materialized,
		                                                      output, local.reader.batch_index, *data.interrupt_state);
		if (result == ExchangePopResult::BLOCKED) {
			data.async_result = AsyncResultType::BLOCKED;
			return;
		}
		if (result == ExchangePopResult::FINISHED) {
			local.pinned_materialized.reset();
			local.finished = true;
			return;
		}
		return;
	}
	DataChunk decoded;
	ExchangeRows rows;
	const auto result = local.input->Pop(local.reader, rows, *data.interrupt_state);
	if (result == ExchangePopResult::BLOCKED) {
		data.async_result = AsyncResultType::BLOCKED;
		return;
	}
	if (result == ExchangePopResult::FINISHED) {
		const auto &spool = global.exchange.spool;
		if (!spool || !spool->Read(local.spool_position, types, decoded)) {
			local.finished = true;
			return;
		}
		local.reader.batch_index = local.spool_position.batch_index;
	} else if (!rows.chunk) {
		ChunkCodec::DecodeRows(rows.message.get(), rows.message.GetSize(), types, decoded,
		                       BufferAllocator::Get(context));
	}
	auto &chunk = rows.chunk ? *rows.chunk : decoded;
	if (chunk.size() == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_ROWS",
		                    "exchange received an empty row chunk");
	}
	output.Reference(chunk);
	MetricsRegistry::Get(*context.db)->AddExchangeRowsReceived(output.size());
}

OperatorPartitionData GetBatchIndex(ClientContext &, TableFunctionGetPartitionInput &input) {
	return OperatorPartitionData(input.local_state->Cast<ExchangeSourceLocalState>().reader.batch_index);
}

InsertionOrderPreservingMap<string> DescribeExchangeSource(TableFunctionToStringInput &input) {
	const auto &source = input.bind_data->Cast<ExchangeSourceData>();
	InsertionOrderPreservingMap<string> result;
	result["Exchange"] = to_string(source.exchange);
	if (source.kind != ExchangeKind::GATHER) {
		result["Kind"] = ExchangeKindName(source.kind);
	}
	if (source.plan && !source.plan->IsRunByCoordinator(source.exchange)) {
		result["Workers"] = to_string(source.plan->exchanges[source.exchange].producers.size());
	}
	if (source.spooled) {
		result["Transport"] = "spooled";
	}
	return result;
}

void DescribeStages(TableFunctionGetMetricsInput &input) {
	// A thread that has stopped early, for example below a LIMIT, does not wait until the stages have ended.
	if (!input.local_state->Cast<ExchangeSourceLocalState>().finished) {
		return;
	}
	auto provider = input.context.registered_state->Get<ExchangeProvider>(ExchangeProvider::STATE_KEY);
	const auto exchange = input.bind_data->Cast<ExchangeSourceData>().exchange;
	for (const auto &stage : provider->DescribeStages(exchange)) {
		input.operator_metrics.AddExtraInfo(stage.first, stage.second);
	}
}

OrderPreservationType OrderPreservationOf(bool ordered, bool fixed_order) {
	if (fixed_order) {
		return OrderPreservationType::FIXED_ORDER;
	}
	return ordered ? OrderPreservationType::INSERTION_ORDER : OrderPreservationType::NO_ORDER;
}

void SerializeExchangeSource(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                             const BoundTableFunction &) {
	const auto &source = bind_data->Cast<ExchangeSourceData>();
	serializer.WriteProperty(100, "exchange", source.exchange);
	serializer.WriteProperty(101, "ordered", source.ordered);
	serializer.WriteProperty(102, "types", source.types);
	serializer.WriteProperty(103, "fixed_order", source.fixed_order);
	serializer.WriteProperty(104, "kind", static_cast<uint8_t>(source.kind));
}

unique_ptr<FunctionData> DeserializeExchangeSource(Deserializer &deserializer, BoundTableFunction &function) {
	auto source = make_uniq<ExchangeSourceData>();
	deserializer.ReadProperty(100, "exchange", source->exchange);
	deserializer.ReadProperty(101, "ordered", source->ordered);
	source->types = ReadCheckedWireTypes(deserializer, 102, "types");
	ValidateWireTypes(source->types);
	deserializer.ReadPropertyWithDefault(103, "fixed_order", source->fixed_order);
	uint8_t raw_kind = static_cast<uint8_t>(ExchangeKind::GATHER);
	deserializer.ReadPropertyWithDefault(104, "kind", raw_kind);
	if (raw_kind > static_cast<uint8_t>(ExchangeKind::RANGE)) {
		throw SerializationException("unknown exchange source kind");
	}
	source->kind = static_cast<ExchangeKind>(raw_kind);
	function.order_preservation_type = OrderPreservationOf(source->ordered, source->fixed_order);
	return std::move(source);
}

TableFunction ExchangeSourceFunction(bool ordered, bool fixed_order) {
	TableFunction function("duckskein_exchange", {}, ScanExchange, BindExchangeSource, InitExchangeSource,
	                       InitExchangeSourceThread);
	function.get_partition_data = GetBatchIndex;
	function.to_string = DescribeExchangeSource;
	function.get_metrics = DescribeStages;
	function.order_preservation_type = OrderPreservationOf(ordered, fixed_order);
	function.SetSerializeCallback(SerializeExchangeSource);
	function.SetDeserializeCallback(DeserializeExchangeSource);
	return function;
}

} // namespace

PhysicalTableScan &CreateExchangeSource(PhysicalPlan &plan, const Exchange &exchange, idx_t estimated_rows) {
	auto source = make_uniq<ExchangeSourceData>();
	source->exchange = exchange.id;
	source->kind = exchange.kind;
	source->ordered = exchange.ordered;
	source->fixed_order = exchange.fixed_order;
	source->types = exchange.types;
	vector<ColumnIndex> column_ids;
	vector<string> names;
	for (idx_t i = 0; i < exchange.types.size(); i++) {
		column_ids.emplace_back(i);
		names.push_back(StringUtil::Format("column%llu", i));
	}
	return plan
	    .Make<PhysicalTableScan>(
	        exchange.types, BoundTableFunction(ExchangeSourceFunction(exchange.ordered, exchange.fixed_order)),
	        std::move(source), exchange.types, std::move(column_ids), vector<idx_t>(), std::move(names), nullptr,
	        estimated_rows, ExtraOperatorInfo(), vector<Value>(), virtual_column_map_t())
	    .Cast<PhysicalTableScan>();
}

optional_ptr<ExchangeSourceData> TryGetExchangeSource(const PhysicalTableScan &scan) {
	return dynamic_cast<ExchangeSourceData *>(scan.bind_data.get());
}

void RegisterExchangeSource(ExtensionLoader &loader) {
	loader.RegisterFunction(ExchangeSourceFunction(/*ordered=*/false, /*fixed_order=*/false));
}

} // namespace duckskein
} // namespace duckdb
