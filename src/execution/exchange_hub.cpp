#include "duckskein/execution/exchange_hub.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/datetime.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/timestamp_base.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckskein/common/wire_utils.hpp"
#include "duckskein/error.hpp"
#include "utf8proc_wrapper.hpp"

#include <algorithm>
#include <chrono>
#include <functional>
#include <limits>

namespace duckdb {
namespace duckskein {

namespace {

// Encodes (target_partition_id, producer_partition) into a unique SharedSpoolExchange segment key.
static constexpr uint32_t SPOOL_PARTITION_STRIDE = 100000U;
static constexpr uint64_t DEFAULT_MAX_BLOOM_NDV = 500000ULL;
static constexpr uint32_t DEFAULT_BLOOM_BLOCKS = 1024U;
static constexpr uint32_t MAX_WIRE_STRING_KEYS = 4096U;
static constexpr idx_t MAX_WIRE_STRING_KEY_LEN = 4096;
static constexpr uint32_t MAX_WIRE_INT_KEYS = 1048576U;
static constexpr idx_t MAX_TABLESCAN_IN_FILTER_KEYS = 512;

uint32_t ResolveAccumulatorBloomBlocks(uint32_t requested) {
	if (requested >= SplitBlockBloomFilter::MIN_BLOCKS && requested <= SplitBlockBloomFilter::MAX_BLOCKS &&
	    (requested & (requested - 1U)) == 0U) {
		return requested;
	}
	return DEFAULT_BLOOM_BLOCKS;
}

template <class T>
struct Int64KeyAdapter {
	static inline int64_t ToInt64(const T &v) {
		return static_cast<int64_t>(v);
	}
};

template <>
struct Int64KeyAdapter<date_t> {
	static inline int64_t ToInt64(const date_t &v) {
		return static_cast<int64_t>(v.days);
	}
};

template <>
struct Int64KeyAdapter<dtime_t> {
	static inline int64_t ToInt64(const dtime_t &v) {
		return v.value;
	}
};

template <int64_t P, bool Z>
struct Int64KeyAdapter<timestamp_base_t<P, Z>> {
	static inline int64_t ToInt64(const timestamp_base_t<P, Z> &v) {
		return v.value;
	}
};

uint32_t MakeSpoolSegmentPartitionKey(uint32_t target_partition_id, uint32_t producer_partition) {
	return target_partition_id * SPOOL_PARTITION_STRIDE + producer_partition;
}

void ValidateChunkSchema(const DataChunk &chunk, const vector<LogicalType> &expected_types, uint32_t exchange_id,
                         uint32_t partition_id) {
	if (chunk.ColumnCount() != expected_types.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SCHEMA_COLUMN_COUNT_MISMATCH",
		                    StringUtil::Format("Exchange %u partition %u expected %llu columns but received %llu",
		                                       exchange_id, partition_id, static_cast<uint64_t>(expected_types.size()),
		                                       static_cast<uint64_t>(chunk.ColumnCount())));
	}
	for (idx_t col = 0; col < expected_types.size(); col++) {
		if (chunk.data[col].GetType() != expected_types[col]) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::EXCHANGE_FAILED, "SCHEMA_TYPE_MISMATCH",
			    StringUtil::Format("Exchange %u partition %u column %llu expected type %s but received %s", exchange_id,
			                       partition_id, static_cast<uint64_t>(col), expected_types[col].ToString(),
			                       chunk.data[col].GetType().ToString()));
		}
	}
}

unique_ptr<FunctionData> ExchangeSourceBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                            vector<Identifier> &) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INTERNAL_EXCHANGE_SOURCE",
	                    "duckskein_exchange_source is an internal distributed exchange operator and cannot be invoked "
	                    "directly from SQL");
}

void SerializeExchangeSourceBindData(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
                                     const BoundTableFunction &) {
	if (!bind_data_p) {
		throw SerializationException("duckskein_exchange_source cannot serialize null bind_data");
	}
	const auto &bind_data = bind_data_p->Cast<ExchangeSourceBindData>();
	serializer.WriteProperty(100, "query_id", bind_data.query_id);
	serializer.WriteProperty(101, "exchange_id", bind_data.exchange_id);
	serializer.WriteProperty(102, "partition_id", bind_data.partition_id);
	serializer.WriteProperty(103, "column_names", bind_data.column_names);
	serializer.WriteProperty(104, "column_types", bind_data.column_types);
	serializer.WriteProperty(105, "use_shared_spool", bind_data.use_shared_spool);
	serializer.WriteProperty(106, "spool_uri", bind_data.spool_uri);
	serializer.WriteProperty(107, "producer_count", bind_data.producer_count);
	serializer.WriteProperty(108, "ordered", bind_data.ordered);
}

unique_ptr<FunctionData> DeserializeExchangeSourceBindData(Deserializer &deserializer, BoundTableFunction &function) {
	auto result = make_uniq<ExchangeSourceBindData>();
	result->query_id = deserializer.ReadProperty<string>(100, "query_id");
	result->exchange_id = deserializer.ReadProperty<uint32_t>(101, "exchange_id");
	result->partition_id = deserializer.ReadProperty<uint32_t>(102, "partition_id");
	result->column_names = deserializer.ReadProperty<vector<string>>(103, "column_names");
	result->column_types = deserializer.ReadProperty<vector<LogicalType>>(104, "column_types");
	result->use_shared_spool = deserializer.ReadProperty<bool>(105, "use_shared_spool");
	result->spool_uri = deserializer.ReadProperty<string>(106, "spool_uri");
	result->producer_count = deserializer.ReadProperty<uint32_t>(107, "producer_count");
	result->ordered = deserializer.ReadProperty<bool>(108, "ordered");
	function.order_preservation_type = result->OrderPreservation();

	if (result->query_id.empty()) {
		throw SerializationException("duckskein_exchange_source deserialized empty query_id");
	}
	if (result->column_names.size() != result->column_types.size()) {
		throw SerializationException("duckskein_exchange_source column_names and column_types size mismatch");
	}
	if (result->use_shared_spool) {
		if (result->spool_uri.empty()) {
			throw SerializationException("duckskein_exchange_source shared spool mode requires non-empty spool_uri");
		}
		SharedSpoolExchange::ValidateQueryId(result->query_id);
	}
	return std::move(result);
}

struct SpoolSegmentTarget {
	string segment_path;
	uint32_t segment_key = 0;
};

struct ExchangeSourceGlobalState : public GlobalTableFunctionState {
	bool use_shared_spool = false;
	shared_ptr<MultiProducerExchangeChannel> channel;
	vector<SpoolSegmentTarget> spool_segments;
	idx_t current_segment_idx = 0;
	unique_ptr<SharedSpoolSegmentReader> current_reader;
	atomic<idx_t> emitted_batches {0};

	idx_t MaxThreads() const override {
		return 1;
	}
};

OperatorPartitionData ExchangeSourceGetPartitionData(ClientContext &, TableFunctionGetPartitionInput &input) {
	if (!input.global_state) {
		return OperatorPartitionData(0);
	}
	const auto &state = input.global_state->Cast<ExchangeSourceGlobalState>();
	const idx_t count = state.emitted_batches.load(std::memory_order_acquire);
	return OperatorPartitionData(count > 0 ? count - 1 : 0);
}

unique_ptr<GlobalTableFunctionState> ExchangeSourceInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	if (!input.bind_data) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MISSING_EXCHANGE_BIND_DATA",
		                    "duckskein_exchange_source initialized without bind_data");
	}
	const auto &bind_data = input.bind_data->Cast<ExchangeSourceBindData>();
	auto state = make_uniq<ExchangeSourceGlobalState>();
	state->use_shared_spool = bind_data.use_shared_spool;

	if (bind_data.use_shared_spool) {
		if (bind_data.spool_uri.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_EXCHANGE_SPOOL_URI",
			                    "duckskein_exchange_source shared spool mode requires non-empty spool_uri");
		}
		SharedSpoolExchange::ValidateQueryId(bind_data.query_id);
		state->spool_segments.reserve(bind_data.producer_count);
		for (uint32_t producer = 0; producer < bind_data.producer_count; producer++) {
			const uint32_t segment_key = MakeSpoolSegmentPartitionKey(bind_data.partition_id, producer);
			SpoolSegmentTarget target;
			target.segment_key = segment_key;
			target.segment_path = SharedSpoolExchange::BuildSegmentPath(bind_data.spool_uri, bind_data.query_id,
			                                                            bind_data.exchange_id, segment_key);
			state->spool_segments.push_back(std::move(target));
		}
		return std::move(state);
	}

	auto hub = QueryExchangeHub::Get(context);
	state->channel = hub->GetChannel(bind_data.query_id, bind_data.exchange_id, bind_data.partition_id);
	if (!state->channel) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "EXCHANGE_CHANNEL_NOT_FOUND",
		                    StringUtil::Format("Exchange channel (%s, ex=%u, part=%u) is not prepared",
		                                       bind_data.query_id, bind_data.exchange_id, bind_data.partition_id));
	}
	return std::move(state);
}

void ExchangeSourceScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	const auto &bind_data = data.bind_data->Cast<ExchangeSourceBindData>();
	auto &state = data.global_state->Cast<ExchangeSourceGlobalState>();

	if (state.use_shared_spool) {
		auto &fs = FileSystem::GetFileSystem(context);
		auto &allocator = Allocator::Get(context);
		while (true) {
			if (context.IsInterrupted()) {
				throw InterruptException();
			}
			if (!state.current_reader) {
				if (state.current_segment_idx >= state.spool_segments.size()) {
					output.Reset();
					data.async_result = AsyncResultType::FINISHED;
					return;
				}
				const auto &seg = state.spool_segments[state.current_segment_idx];
				state.current_reader =
				    make_uniq<SharedSpoolSegmentReader>(fs, seg.segment_path, bind_data.exchange_id, seg.segment_key);
			}
			DataChunk decoded;
			if (!state.current_reader->NextChunk(allocator, decoded)) {
				state.current_reader.reset();
				state.current_segment_idx++;
				continue;
			}
			if (decoded.size() == 0) {
				continue;
			}
			ValidateChunkSchema(decoded, bind_data.column_types, bind_data.exchange_id, bind_data.partition_id);
			output.Move(decoded);
			state.emitted_batches.fetch_add(1, std::memory_order_acq_rel);
			data.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
			return;
		}
	}

	auto &allocator = Allocator::Get(context);
	const bool can_park_async =
	    (data.interrupt_state != nullptr && data.results_execution_mode != AsyncResultsExecutionMode::SYNCHRONOUS);

	while (true) {
		DataChunkFrameHeader header;
		PopStatus status = PopStatus::FINISHED;
		if (can_park_async) {
			status = state.channel->PopChunkAsync(allocator, output, header, *data.interrupt_state);
		} else {
			status = state.channel->PopChunkBlocking(allocator, output, header, context);
		}

		switch (status) {
		case PopStatus::CHUNK:
			if (output.size() == 0) {
				continue;
			}
			ValidateChunkSchema(output, bind_data.column_types, bind_data.exchange_id, bind_data.partition_id);
			state.emitted_batches.fetch_add(1, std::memory_order_acq_rel);
			data.async_result = AsyncResultType::HAVE_MORE_OUTPUT;
			return;
		case PopStatus::BLOCKED:
			output.Reset();
			data.async_result = AsyncResultType::BLOCKED;
			return;
		case PopStatus::FINISHED:
			output.Reset();
			data.async_result = AsyncResultType::FINISHED;
			return;
		case PopStatus::FAILED:
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "EXCHANGE_CHANNEL_FAILED",
			                    StringUtil::Format("Exchange channel (%s, ex=%u, part=%u) failed", bind_data.query_id,
			                                       bind_data.exchange_id, bind_data.partition_id));
		}
	}
}

template <class T>
void ExtractTypedFilterKeys(const Vector &key_vec, idx_t row_count, uint64_t max_bloom_entries,
                            RuntimeFilterContributionWire &in_out_contrib, unordered_set<int64_t> &seen_keys) {
	if (row_count == 0) {
		return;
	}
	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	const auto *values = UnifiedVectorFormat::GetData<T>(vdata);
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		const int64_t val = Int64KeyAdapter<T>::ToInt64(values[idx]);
		if (in_out_contrib.empty) {
			in_out_contrib.min_val = val;
			in_out_contrib.max_val = val;
			in_out_contrib.empty = false;
			in_out_contrib.has_bounds = true;
		} else {
			in_out_contrib.min_val = std::min(in_out_contrib.min_val, val);
			in_out_contrib.max_val = std::max(in_out_contrib.max_val, val);
		}

		if (!in_out_contrib.overflowed && max_bloom_entries > 0) {
			const auto inserted = seen_keys.insert(val);
			if (inserted.second) {
				if (static_cast<uint64_t>(seen_keys.size()) > max_bloom_entries) {
					in_out_contrib.overflowed = true;
					in_out_contrib.keys.clear();
					seen_keys.clear();
				} else {
					in_out_contrib.keys.push_back(val);
				}
			}
		}
	}
	if (!in_out_contrib.overflowed && max_bloom_entries > 0) {
		in_out_contrib.distinct_count = static_cast<uint64_t>(seen_keys.size());
	}
}

template <class T>
void AccumulateInt64LikeKeys(const Vector &key_vec, idx_t row_count, RuntimeFilterBuildAccumulator &acc) {
	if (row_count == 0) {
		return;
	}
	const uint32_t bloom_blocks = ResolveAccumulatorBloomBlocks(acc.spec.bloom_num_blocks);
	const uint64_t max_bloom_ndv = acc.spec.max_bloom_entries > 0 ? acc.spec.max_bloom_entries : DEFAULT_MAX_BLOOM_NDV;
	const uint32_t effective_in_set_limit = static_cast<uint32_t>(
	    std::min<uint64_t>(std::min<uint64_t>(acc.spec.in_set_limit, MAX_WIRE_INT_KEYS), max_bloom_ndv));
	const bool min_max_only = (acc.spec.filter_kind == 0);

	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	const auto *values = UnifiedVectorFormat::GetData<T>(vdata);
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		const int64_t val = Int64KeyAdapter<T>::ToInt64(values[idx]);
		// Always maintain exact [min_val, max_val] even after saturation so Coordinator can degrade to MIN_MAX.
		if (acc.contrib.empty) {
			acc.contrib.min_val = val;
			acc.contrib.max_val = val;
			acc.contrib.empty = false;
			acc.contrib.has_bounds = true;
		} else {
			acc.contrib.min_val = std::min(acc.contrib.min_val, val);
			acc.contrib.max_val = std::max(acc.contrib.max_val, val);
		}

		if (min_max_only || acc.contrib.overflowed) {
			continue;
		}

		if (!acc.promoted_to_bloom) {
			const auto inserted = acc.seen_int_keys.insert(val);
			if (inserted.second) {
				const uint64_t distinct = static_cast<uint64_t>(acc.seen_int_keys.size());
				acc.contrib.distinct_count = distinct;
				if (distinct > max_bloom_ndv) {
					acc.contrib.overflowed = true;
					acc.seen_int_keys.clear();
					acc.contrib.keys.clear();
					acc.local_bloom.Reset();
					acc.promoted_to_bloom = false;
				} else if (distinct > static_cast<uint64_t>(effective_in_set_limit)) {
					acc.local_bloom.Initialize(bloom_blocks);
					for (int64_t existing : acc.seen_int_keys) {
						acc.local_bloom.InsertHash64(RuntimeFilterHashInt64(existing));
					}
					acc.seen_int_keys.clear();
					acc.contrib.keys.clear();
					acc.promoted_to_bloom = true;
					if (acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO) {
						acc.contrib.overflowed = true;
						acc.local_bloom.Reset();
						acc.promoted_to_bloom = false;
					}
				} else {
					acc.contrib.keys.push_back(val);
				}
			}
		} else {
			const uint64_t h = RuntimeFilterHashInt64(val);
			if (!acc.local_bloom.TestHash64(h)) {
				acc.local_bloom.InsertHash64(h);
				acc.contrib.distinct_count++;
				if (acc.contrib.distinct_count > max_bloom_ndv ||
				    ((acc.contrib.distinct_count & 1023ULL) == 0ULL &&
				     acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO)) {
					acc.contrib.overflowed = true;
					acc.local_bloom.Reset();
					acc.promoted_to_bloom = false;
				}
			}
		}
	}
}

void AccumulateUInt64Keys(const Vector &key_vec, idx_t row_count, RuntimeFilterBuildAccumulator &acc) {
	if (row_count == 0) {
		return;
	}
	if (acc.spec.filter_kind == 0) {
		acc.contrib.overflowed = true;
		acc.contrib.has_bounds = false;
		return;
	}
	const uint32_t bloom_blocks = ResolveAccumulatorBloomBlocks(acc.spec.bloom_num_blocks);
	const uint64_t max_bloom_ndv = acc.spec.max_bloom_entries > 0 ? acc.spec.max_bloom_entries : DEFAULT_MAX_BLOOM_NDV;

	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	const auto *values = UnifiedVectorFormat::GetData<uint64_t>(vdata);
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		acc.contrib.empty = false;
		acc.contrib.has_bounds = false;
		if (acc.contrib.overflowed) {
			break;
		}
		if (!acc.promoted_to_bloom) {
			acc.local_bloom.Initialize(bloom_blocks);
			acc.promoted_to_bloom = true;
		}
		const uint64_t h = RuntimeFilterHashUInt64(values[idx]);
		if (!acc.local_bloom.TestHash64(h)) {
			acc.local_bloom.InsertHash64(h);
			acc.contrib.distinct_count++;
			if (acc.contrib.distinct_count > max_bloom_ndv ||
			    ((acc.contrib.distinct_count & 1023ULL) == 0ULL &&
			     acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO)) {
				acc.contrib.overflowed = true;
				acc.local_bloom.Reset();
				acc.promoted_to_bloom = false;
				break;
			}
		}
	}
}

void AccumulateHugeintKeys(const Vector &key_vec, idx_t row_count, RuntimeFilterBuildAccumulator &acc) {
	if (row_count == 0) {
		return;
	}
	if (acc.spec.filter_kind == 0) {
		acc.contrib.overflowed = true;
		acc.contrib.has_bounds = false;
		return;
	}
	const uint32_t bloom_blocks = ResolveAccumulatorBloomBlocks(acc.spec.bloom_num_blocks);
	const uint64_t max_bloom_ndv = acc.spec.max_bloom_entries > 0 ? acc.spec.max_bloom_entries : DEFAULT_MAX_BLOOM_NDV;

	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	const auto *values = UnifiedVectorFormat::GetData<hugeint_t>(vdata);
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		acc.contrib.empty = false;
		acc.contrib.has_bounds = false;
		if (acc.contrib.overflowed) {
			break;
		}
		if (!acc.promoted_to_bloom) {
			acc.local_bloom.Initialize(bloom_blocks);
			acc.promoted_to_bloom = true;
		}
		const hugeint_t val = values[idx];
		const uint64_t h = RuntimeFilterHashHugeint(val.upper, val.lower);
		if (!acc.local_bloom.TestHash64(h)) {
			acc.local_bloom.InsertHash64(h);
			acc.contrib.distinct_count++;
			if (acc.contrib.distinct_count > max_bloom_ndv ||
			    ((acc.contrib.distinct_count & 1023ULL) == 0ULL &&
			     acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO)) {
				acc.contrib.overflowed = true;
				acc.local_bloom.Reset();
				acc.promoted_to_bloom = false;
				break;
			}
		}
	}
}

void AccumulateStringKeys(const Vector &key_vec, idx_t row_count, RuntimeFilterBuildAccumulator &acc) {
	acc.contrib.is_string_key = true;
	acc.contrib.has_bounds = false;
	if (row_count == 0) {
		return;
	}
	if (acc.spec.filter_kind == 0) {
		acc.contrib.overflowed = true;
		return;
	}
	const uint32_t bloom_blocks = ResolveAccumulatorBloomBlocks(acc.spec.bloom_num_blocks);
	const uint64_t max_bloom_ndv = acc.spec.max_bloom_entries > 0 ? acc.spec.max_bloom_entries : DEFAULT_MAX_BLOOM_NDV;
	const uint32_t effective_in_set_limit = static_cast<uint32_t>(
	    std::min<uint64_t>(std::min<uint64_t>(acc.spec.in_set_limit, MAX_WIRE_STRING_KEYS), max_bloom_ndv));

	auto promote_strings_to_bloom = [&]() {
		acc.local_bloom.Initialize(bloom_blocks);
		for (const auto &existing : acc.seen_string_keys) {
			acc.local_bloom.InsertHash64(RuntimeFilterHashBytes(existing.data(), existing.size()));
		}
		acc.seen_string_keys.clear();
		acc.contrib.string_keys.clear();
		acc.promoted_to_bloom = true;
	};

	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	const auto *values = UnifiedVectorFormat::GetData<string_t>(vdata);
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		acc.contrib.empty = false;
		if (acc.contrib.overflowed) {
			break;
		}
		const string_t sv = values[idx];
		if (!acc.promoted_to_bloom) {
			if (sv.GetSize() > MAX_WIRE_STRING_KEY_LEN) {
				// Promote oversized string directly to SplitBlockBloomFilter so wire payload stays bounded.
				promote_strings_to_bloom();
			} else {
				string key(sv.GetData(), sv.GetSize());
				const auto inserted = acc.seen_string_keys.insert(key);
				if (inserted.second) {
					const uint64_t distinct = static_cast<uint64_t>(acc.seen_string_keys.size());
					acc.contrib.distinct_count = distinct;
					if (distinct > max_bloom_ndv) {
						acc.contrib.overflowed = true;
						acc.seen_string_keys.clear();
						acc.contrib.string_keys.clear();
						break;
					}
					if (distinct > static_cast<uint64_t>(effective_in_set_limit)) {
						promote_strings_to_bloom();
						if (acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO) {
							acc.contrib.overflowed = true;
							acc.local_bloom.Reset();
							acc.promoted_to_bloom = false;
							break;
						}
					} else {
						acc.contrib.string_keys.push_back(std::move(key));
					}
				}
				continue;
			}
		}

		// Promoted SplitBlockBloomFilter path (reached either directly or after oversized-string promotion above).
		const uint64_t h = RuntimeFilterHashBytes(sv.GetData(), sv.GetSize());
		if (!acc.local_bloom.TestHash64(h)) {
			acc.local_bloom.InsertHash64(h);
			acc.contrib.distinct_count++;
			if (acc.contrib.distinct_count > max_bloom_ndv ||
			    ((acc.contrib.distinct_count & 1023ULL) == 0ULL &&
			     acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO)) {
				acc.contrib.overflowed = true;
				acc.local_bloom.Reset();
				acc.promoted_to_bloom = false;
				break;
			}
		}
	}
}

template <class T>
idx_t BuildFilterSelection(const Vector &key_vec, idx_t row_count, const PublishedRuntimeFilter &filter,
                           SelectionVector &sel) {
	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	sel.Initialize(row_count);
	const auto *values = UnifiedVectorFormat::GetData<T>(vdata);
	idx_t surviving = 0;
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		if (filter.Matches(Int64KeyAdapter<T>::ToInt64(values[idx]))) {
			sel.set_index(surviving++, r);
		}
	}
	return surviving;
}

idx_t BuildUInt64FilterSelection(const Vector &key_vec, idx_t row_count, const PublishedRuntimeFilter &filter,
                                 SelectionVector &sel) {
	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	sel.Initialize(row_count);
	const auto *values = UnifiedVectorFormat::GetData<uint64_t>(vdata);
	idx_t surviving = 0;
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		if (filter.MatchesUInt64(values[idx])) {
			sel.set_index(surviving++, r);
		}
	}
	return surviving;
}

idx_t BuildHugeintFilterSelection(const Vector &key_vec, idx_t row_count, const PublishedRuntimeFilter &filter,
                                  SelectionVector &sel) {
	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	sel.Initialize(row_count);
	const auto *values = UnifiedVectorFormat::GetData<hugeint_t>(vdata);
	idx_t surviving = 0;
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		if (filter.MatchesHugeint(values[idx])) {
			sel.set_index(surviving++, r);
		}
	}
	return surviving;
}

idx_t BuildStringFilterSelection(const Vector &key_vec, idx_t row_count, const PublishedRuntimeFilter &filter,
                                 SelectionVector &sel) {
	UnifiedVectorFormat vdata;
	key_vec.ToUnifiedFormat(vdata);
	sel.Initialize(row_count);
	const auto *values = UnifiedVectorFormat::GetData<string_t>(vdata);
	idx_t surviving = 0;
	for (idx_t r = 0; r < row_count; r++) {
		const idx_t idx = vdata.sel->get_index(r);
		if (!vdata.validity.RowIsValid(idx)) {
			continue;
		}
		if (filter.MatchesString(values[idx])) {
			sel.set_index(surviving++, r);
		}
	}
	return surviving;
}

bool TryMakeTypedNumericValue(const LogicalType &col_type, int64_t raw_val, Value &out_val) {
	switch (col_type.id()) {
	case LogicalTypeId::TINYINT:
		if (raw_val < std::numeric_limits<int8_t>::min() || raw_val > std::numeric_limits<int8_t>::max()) {
			return false;
		}
		out_val = Value::TINYINT(static_cast<int8_t>(raw_val));
		return true;
	case LogicalTypeId::SMALLINT:
		if (raw_val < std::numeric_limits<int16_t>::min() || raw_val > std::numeric_limits<int16_t>::max()) {
			return false;
		}
		out_val = Value::SMALLINT(static_cast<int16_t>(raw_val));
		return true;
	case LogicalTypeId::INTEGER:
		if (raw_val < std::numeric_limits<int32_t>::min() || raw_val > std::numeric_limits<int32_t>::max()) {
			return false;
		}
		out_val = Value::INTEGER(static_cast<int32_t>(raw_val));
		return true;
	case LogicalTypeId::BIGINT:
		out_val = Value::BIGINT(raw_val);
		return true;
	case LogicalTypeId::UTINYINT:
		if (raw_val < 0 || raw_val > static_cast<int64_t>(std::numeric_limits<uint8_t>::max())) {
			return false;
		}
		out_val = Value::UTINYINT(static_cast<uint8_t>(raw_val));
		return true;
	case LogicalTypeId::USMALLINT:
		if (raw_val < 0 || raw_val > static_cast<int64_t>(std::numeric_limits<uint16_t>::max())) {
			return false;
		}
		out_val = Value::USMALLINT(static_cast<uint16_t>(raw_val));
		return true;
	case LogicalTypeId::UINTEGER:
		if (raw_val < 0 || raw_val > static_cast<int64_t>(std::numeric_limits<uint32_t>::max())) {
			return false;
		}
		out_val = Value::UINTEGER(static_cast<uint32_t>(raw_val));
		return true;
	case LogicalTypeId::DATE:
		if (raw_val < std::numeric_limits<int32_t>::min() || raw_val > std::numeric_limits<int32_t>::max()) {
			return false;
		}
		out_val = Value::DATE(date_t(static_cast<int32_t>(raw_val)));
		return true;
	case LogicalTypeId::TIME:
		out_val = Value::TIME(dtime_t(raw_val));
		return true;
	case LogicalTypeId::TIMESTAMP:
		out_val = Value::TIMESTAMP(timestamp_t(raw_val));
		return true;
	case LogicalTypeId::TIMESTAMP_SEC:
		out_val = Value::TIMESTAMPSEC(timestamp_sec_t(raw_val));
		return true;
	case LogicalTypeId::TIMESTAMP_MS:
		out_val = Value::TIMESTAMPMS(timestamp_ms_t(raw_val));
		return true;
	case LogicalTypeId::TIMESTAMP_NS:
		out_val = Value::TIMESTAMPNS(timestamp_ns_t(raw_val));
		return true;
	case LogicalTypeId::TIMESTAMP_TZ:
		out_val = Value::TIMESTAMPTZ(timestamp_tz_t(raw_val));
		return true;
	case LogicalTypeId::DECIMAL: {
		const uint8_t width = DecimalType::GetWidth(col_type);
		const uint8_t scale = DecimalType::GetScale(col_type);
		switch (col_type.InternalType()) {
		case PhysicalType::INT16:
			if (raw_val < std::numeric_limits<int16_t>::min() || raw_val > std::numeric_limits<int16_t>::max()) {
				return false;
			}
			out_val = Value::DECIMAL(static_cast<int16_t>(raw_val), width, scale);
			return true;
		case PhysicalType::INT32:
			if (raw_val < std::numeric_limits<int32_t>::min() || raw_val > std::numeric_limits<int32_t>::max()) {
				return false;
			}
			out_val = Value::DECIMAL(static_cast<int32_t>(raw_val), width, scale);
			return true;
		case PhysicalType::INT64:
			out_val = Value::DECIMAL(raw_val, width, scale);
			return true;
		default:
			return false;
		}
	}
	default:
		return false;
	}
}

// Unconditionally destroys and re-initializes `dst` on `allocator` so aliased buffers from
// InitializeEmpty()+Reference() chunks are never overwritten in-place.
void PrepareOutputChunk(const DataChunk &src, DataChunk &dst, idx_t min_capacity, Allocator &allocator) {
	const auto types = src.GetTypes();
	dst.Destroy();
	dst.Initialize(allocator, types, MaxValue<idx_t>(min_capacity, STANDARD_VECTOR_SIZE));
}

} // namespace

//===--------------------------------------------------------------------===//
// ExchangeKeyHash
//===--------------------------------------------------------------------===//

std::size_t ExchangeKeyHash::operator()(const ExchangeKey &key) const noexcept {
	std::size_t h = std::hash<string> {}(key.query_id);
	const auto combine = [&h](std::size_t v) {
		h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6U) + (h >> 2U);
	};
	combine(std::hash<uint32_t> {}(key.exchange_id));
	combine(std::hash<uint32_t> {}(key.partition_id));
	return h;
}

//===--------------------------------------------------------------------===//
// MultiProducerExchangeChannel
//===--------------------------------------------------------------------===//

MultiProducerExchangeChannel::MultiProducerExchangeChannel(uint32_t expected_producers_p, uint64_t credit_limit_bytes_p,
                                                           optional_ptr<BufferManager> buffer_manager_p, bool ordered)
    : expected_producers(expected_producers_p) {
	const idx_t lane_count = ordered ? MaxValue<idx_t>(1, expected_producers) : 1;
	lanes.reserve(lane_count);
	for (idx_t i = 0; i < lane_count; i++) {
		lanes.push_back(make_uniq<Lane>(credit_limit_bytes_p, buffer_manager_p));
	}
	if (expected_producers == 0) {
		lanes[0]->channel.FinishProducer();
	}
}

void MultiProducerExchangeChannel::ValidateProducer(uint32_t producer_partition) const {
	if (producer_partition >= expected_producers) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "INVALID_PRODUCER_PARTITION",
		                    StringUtil::Format("Producer partition %u is out of range for expected_producers=%u",
		                                       producer_partition, expected_producers));
	}
}

uint64_t MultiProducerExchangeChannel::TotalBytesExchanged() const {
	uint64_t total = 0;
	for (auto &lane : lanes) {
		total += lane->channel.TotalBytesExchanged();
	}
	return total;
}

bool MultiProducerExchangeChannel::IsProducerFinished() const {
	return std::all_of(lanes.begin(), lanes.end(),
	                   [](const unique_ptr<Lane> &lane) { return lane->channel.IsProducerFinished(); });
}

ExchangePushResult MultiProducerExchangeChannel::PushFrameBlocking(uint32_t producer_partition,
                                                                   vector<data_t> frame_bytes, uint32_t timeout_ms,
                                                                   const std::function<void()> &on_backpressure) {
	ValidateProducer(producer_partition);
	auto &lane = *lanes[IsOrdered() ? producer_partition : 0];
	auto &channel = lane.channel;
	// Lock ordering invariant: `state_mutex` is strictly outer to `channel.mutex` and is NEVER held while calling
	// `channel.PushFrame` or `on_backpressure`, preventing lock-order inversions with TaskScheduler or
	// QueryExchangeHub.
	const uint64_t frame_size = static_cast<uint64_t>(frame_bytes.size());
	const uint64_t credit_limit = channel.CreditLimitBytes();
	const auto has_credit_or_terminal = [&]() {
		// No wait helps a frame that exceeds the limit on its own; PushFrame refuses it.
		if (channel.IsFailed() || channel.IsClosed() || frame_size > credit_limit) {
			return true;
		}
		const uint64_t committed = channel.InFlightBytes() + lane.pending_push_bytes;
		return committed == 0 || (committed <= credit_limit && frame_size <= credit_limit - committed);
	};

	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	{
		std::unique_lock<std::mutex> lock(state_mutex);
		// A failed channel reports its failure below, even to a producer that has finished.
		if (!channel.IsFailed() && finished_producers.count(producer_partition) > 0) {
			ThrowDuckSkeinError(
			    DuckSkeinErrorClass::EXCHANGE_FAILED, "FRAME_AFTER_END_OF_STREAM",
			    StringUtil::Format("Producer partition %u sent a frame after its end of stream", producer_partition));
		}
		if (!has_credit_or_terminal() && on_backpressure) {
			lock.unlock();
			on_backpressure();
			lock.lock();
		}
		if (!producer_cv.wait_until(lock, deadline, has_credit_or_terminal)) {
			return ExchangePushResult::NO_CREDIT;
		}
		// Reserve credit across the unlocked PushFrame call so concurrent producers cannot oversubscribe credit.
		lane.pending_push_bytes += frame_size;
	}

	PushStatus status;
	{
		ScopeExit release_pending([&]() {
			{
				std::lock_guard<std::mutex> lock(state_mutex);
				lane.pending_push_bytes -= frame_size;
			}
			// Wake producers that may have waited on our transient pending_push_bytes reservation.
			producer_cv.notify_all();
		});
		status = channel.PushFrame(std::move(frame_bytes), InterruptState());
	}
	switch (status) {
	case PushStatus::ACCEPTED:
		consumer_cv.notify_all();
		return ExchangePushResult::ACCEPTED;
	case PushStatus::BLOCKED:
		return ExchangePushResult::NO_CREDIT;
	case PushStatus::CLOSED:
		return ExchangePushResult::CONSUMER_FINISHED;
	default:
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "CHANNEL_FAILED", channel.FailureReason());
	}
}

void MultiProducerExchangeChannel::MarkProducerEos(uint32_t producer_partition) {
	ValidateProducer(producer_partition);
	bool all_finished = false;
	{
		std::lock_guard<std::mutex> lock(state_mutex);
		finished_producers.insert(producer_partition);
		all_finished = finished_producers.size() >= static_cast<idx_t>(expected_producers);
	}
	if (IsOrdered()) {
		lanes[producer_partition]->channel.FinishProducer();
	} else if (all_finished) {
		lanes[0]->channel.FinishProducer();
	} else {
		return;
	}
	// Acquire/release state_mutex around notification to prevent missed CV wakeups.
	{
		std::lock_guard<std::mutex> lock(state_mutex);
	}
	consumer_cv.notify_all();
	producer_cv.notify_all();
}

void MultiProducerExchangeChannel::Fail(const string &reason) {
	for (auto &lane : lanes) {
		lane->channel.Fail(reason);
	}
	{
		std::lock_guard<std::mutex> lock(state_mutex);
	}
	producer_cv.notify_all();
	consumer_cv.notify_all();
}

void MultiProducerExchangeChannel::Close() {
	for (auto &lane : lanes) {
		lane->channel.Close();
	}
	{
		std::lock_guard<std::mutex> lock(state_mutex);
	}
	producer_cv.notify_all();
	consumer_cv.notify_all();
}

PopStatus MultiProducerExchangeChannel::PopFromLanes(Allocator &allocator, DataChunk &out_chunk,
                                                     DataChunkFrameHeader &out_header,
                                                     const InterruptState &consumer_interrupt) {
	while (true) {
		const idx_t lane_idx = current_lane.load();
		// Deserialize into a fresh DataChunk because DataChunk::Deserialize requires an uninitialized chunk.
		DataChunk decoded;
		const PopStatus status = lanes[lane_idx]->channel.PopChunk(allocator, decoded, out_header, consumer_interrupt);
		if (status == PopStatus::CHUNK) {
			out_chunk.Move(decoded);
			{
				std::lock_guard<std::mutex> lock(state_mutex);
			}
			producer_cv.notify_all();
			return status;
		}
		if (status != PopStatus::FINISHED || lane_idx + 1 == lanes.size()) {
			return status;
		}
		current_lane.store(lane_idx + 1);
	}
}

PopStatus MultiProducerExchangeChannel::PopChunkAsync(Allocator &allocator, DataChunk &out_chunk,
                                                      DataChunkFrameHeader &out_header,
                                                      const InterruptState &consumer_interrupt) {
	return PopFromLanes(allocator, out_chunk, out_header, consumer_interrupt);
}

PopStatus MultiProducerExchangeChannel::PopChunkBlocking(Allocator &allocator, DataChunk &out_chunk,
                                                         DataChunkFrameHeader &out_header,
                                                         const ClientContext &context) {
	while (true) {
		if (context.IsInterrupted()) {
			throw InterruptException();
		}
		const PopStatus status = PopFromLanes(allocator, out_chunk, out_header, InterruptState());
		if (status != PopStatus::BLOCKED) {
			return status;
		}

		const auto &channel = lanes[current_lane.load()]->channel;
		std::unique_lock<std::mutex> lock(state_mutex);
		// Wake immediately on push/EOS/fail/close; periodic 50ms timeout solely re-checks ClientContext::IsInterrupted.
		consumer_cv.wait_for(lock, std::chrono::milliseconds(50), [&]() {
			return channel.InFlightBytes() > 0 || channel.IsFailed() || channel.IsClosed() ||
			       channel.IsProducerFinished() || context.IsInterrupted();
		});
	}
}

//===--------------------------------------------------------------------===//
// PublishedRuntimeFilter & RuntimeFilterKeyHash
//===--------------------------------------------------------------------===//

AdaptiveFilterMode PublishedRuntimeFilter::ResolveEffectiveMode() const {
	if (state != FilterPublishState::PUBLISHED) {
		return AdaptiveFilterMode::DISABLED;
	}
	if (complete_empty || effective_mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return AdaptiveFilterMode::COMPLETE_EMPTY;
	}
	if (effective_mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM) {
		if (bloom_filter.IsInitialized()) {
			return AdaptiveFilterMode::SPLIT_BLOCK_BLOOM;
		}
		return has_bounds ? AdaptiveFilterMode::MIN_MAX : AdaptiveFilterMode::DISABLED;
	}
	if (effective_mode == AdaptiveFilterMode::EXACT_IN_SET) {
		return AdaptiveFilterMode::EXACT_IN_SET;
	}
	if (effective_mode == AdaptiveFilterMode::MIN_MAX) {
		return AdaptiveFilterMode::MIN_MAX;
	}
	// Backwards-compatible resolution for legacy callers constructing PublishedRuntimeFilter directly.
	if (bloom_filter.IsInitialized()) {
		return AdaptiveFilterMode::SPLIT_BLOCK_BLOOM;
	}
	if (!string_keys.empty() || kind == RuntimeFilterKind::BLOOM_SET) {
		return AdaptiveFilterMode::EXACT_IN_SET;
	}
	return AdaptiveFilterMode::MIN_MAX;
}

bool PublishedRuntimeFilter::Matches(int64_t value) const {
	const auto mode = ResolveEffectiveMode();
	if (mode == AdaptiveFilterMode::DISABLED) {
		return true;
	}
	if (mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return false;
	}
	if (has_bounds && (value < min_val || value > max_val)) {
		return false;
	}
	if (mode == AdaptiveFilterMode::MIN_MAX) {
		return true;
	}
	if (mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM) {
		return bloom_filter.TestHash64(RuntimeFilterHashInt64(value));
	}
	// EXACT_IN_SET mode.
	if (bloom_keys.empty() && !string_keys.empty()) {
		// String-only filter applied to numeric key: fail open.
		return true;
	}
	return bloom_keys.find(value) != bloom_keys.end();
}

bool PublishedRuntimeFilter::MatchesUInt64(uint64_t value) const {
	const auto mode = ResolveEffectiveMode();
	if (mode == AdaptiveFilterMode::DISABLED || mode == AdaptiveFilterMode::MIN_MAX) {
		return true;
	}
	if (mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return false;
	}
	if (mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM) {
		return bloom_filter.TestHash64(RuntimeFilterHashUInt64(value));
	}
	if (bloom_keys.empty()) {
		return !string_keys.empty();
	}
	if (value > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
		return false;
	}
	return bloom_keys.find(static_cast<int64_t>(value)) != bloom_keys.end();
}

bool PublishedRuntimeFilter::MatchesHugeint(hugeint_t value) const {
	const auto mode = ResolveEffectiveMode();
	if (mode == AdaptiveFilterMode::DISABLED || mode == AdaptiveFilterMode::MIN_MAX) {
		return true;
	}
	if (mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return false;
	}
	if (mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM) {
		return bloom_filter.TestHash64(RuntimeFilterHashHugeint(value.upper, value.lower));
	}
	if (bloom_keys.empty()) {
		return !string_keys.empty();
	}
	int64_t narrowed = 0;
	if (!Hugeint::TryCast<int64_t>(value, narrowed)) {
		return false;
	}
	return bloom_keys.find(narrowed) != bloom_keys.end();
}

bool PublishedRuntimeFilter::MatchesString(string_t value) const {
	const auto mode = ResolveEffectiveMode();
	if (mode == AdaptiveFilterMode::DISABLED || mode == AdaptiveFilterMode::MIN_MAX) {
		return true;
	}
	if (mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		return false;
	}
	if (mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM) {
		return bloom_filter.TestHash64(RuntimeFilterHashBytes(value.GetData(), value.GetSize()));
	}
	if (string_keys.empty() && !bloom_keys.empty()) {
		// Numeric-only exact set applied to string key: fail open.
		return true;
	}
	return string_keys.find(value.GetString()) != string_keys.end();
}

std::size_t RuntimeFilterKeyHash::operator()(const RuntimeFilterKey &key) const noexcept {
	std::size_t h = std::hash<string> {}(key.query_id);
	const std::size_t id_hash = std::hash<uint32_t> {}(key.filter_id);
	h ^= id_hash + 0x9e3779b97f4a7c15ULL + (h << 6U) + (h >> 2U);
	return h;
}

//===--------------------------------------------------------------------===//
// QueryExchangeHub
//===--------------------------------------------------------------------===//

shared_ptr<QueryExchangeHub> QueryExchangeHub::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<QueryExchangeHub>(CACHE_KEY);
}

shared_ptr<QueryExchangeHub> QueryExchangeHub::Get(ClientContext &context) {
	return Get(*context.db);
}

shared_ptr<MultiProducerExchangeChannel>
QueryExchangeHub::PrepareChannel(const string &query_id, uint32_t exchange_id, uint32_t partition_id,
                                 uint32_t expected_producers, uint64_t credit_limit_bytes,
                                 optional_ptr<BufferManager> buffer_manager, bool ordered) {
	if (query_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_QUERY_ID",
		                    "PrepareChannel requires a non-empty query_id");
	}
	ExchangeKey key {query_id, exchange_id, partition_id};
	std::lock_guard<std::mutex> guard(lock);
	auto it = channels.find(key);
	if (it != channels.end()) {
		return it->second;
	}
	auto channel =
	    make_shared_ptr<MultiProducerExchangeChannel>(expected_producers, credit_limit_bytes, buffer_manager, ordered);
	channels.emplace(std::move(key), channel);
	return channel;
}

shared_ptr<MultiProducerExchangeChannel> QueryExchangeHub::GetChannel(const string &query_id, uint32_t exchange_id,
                                                                      uint32_t partition_id) const {
	const ExchangeKey key {query_id, exchange_id, partition_id};
	std::lock_guard<std::mutex> guard(lock);
	auto it = channels.find(key);
	return it != channels.end() ? it->second : nullptr;
}

ExchangePushResult QueryExchangeHub::PushFrame(const string &query_id, uint32_t exchange_id, uint32_t partition_id,
                                               uint32_t producer_partition, vector<data_t> frame_bytes) {
	auto channel = GetChannel(query_id, exchange_id, partition_id);
	if (!channel) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "CHANNEL_NOT_PREPARED",
		    StringUtil::Format("Exchange channel (%s, ex=%u, part=%u) was not prepared or was cleaned up", query_id,
		                       exchange_id, partition_id));
	}
	return channel->PushFrameBlocking(producer_partition, std::move(frame_bytes), PUSH_CREDIT_WAIT_MS,
	                                  [this, &query_id]() { NotifyExchangeBackpressure(query_id); });
}

void QueryExchangeHub::FinishConsumer(const string &query_id, uint32_t exchange_id, uint32_t partition_id) {
	auto channel = GetChannel(query_id, exchange_id, partition_id);
	if (channel) {
		channel->Close();
	}
}

void QueryExchangeHub::MarkProducerEos(const string &query_id, uint32_t exchange_id, uint32_t partition_id,
                                       uint32_t producer_partition) {
	auto channel = GetChannel(query_id, exchange_id, partition_id);
	if (channel) {
		channel->MarkProducerEos(producer_partition);
	}
}

void QueryExchangeHub::FailChannel(const string &query_id, uint32_t exchange_id, uint32_t partition_id,
                                   const string &reason) {
	auto channel = GetChannel(query_id, exchange_id, partition_id);
	if (channel) {
		channel->Fail(reason);
	}
}

void QueryExchangeHub::PublishRuntimeFilter(const PublishRuntimeFilterRequest &req) {
	if (req.query_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_QUERY_ID",
		                    "PublishRuntimeFilter requires a non-empty query_id");
	}
	if (req.filter_kind > static_cast<uint8_t>(RuntimeFilterKind::BLOOM_SET)) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RUNTIME_FILTER_KIND",
		    StringUtil::Format("Invalid runtime filter kind %u", static_cast<uint32_t>(req.filter_kind)));
	}
	if (req.effective_mode > static_cast<uint8_t>(AdaptiveFilterMode::DISABLED)) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RUNTIME_FILTER_MODE",
		    StringUtil::Format("Invalid adaptive filter mode %u", static_cast<uint32_t>(req.effective_mode)));
	}
	if (req.has_bounds && req.min_val > req.max_val) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_RUNTIME_FILTER_BOUNDS",
		    StringUtil::Format("PublishRuntimeFilter min_val (%lld) exceeds max_val (%lld)", req.min_val, req.max_val));
	}

	auto filter = make_shared_ptr<PublishedRuntimeFilter>();
	filter->filter_id = req.filter_id;
	filter->kind = static_cast<RuntimeFilterKind>(req.filter_kind);

	const auto req_mode = static_cast<AdaptiveFilterMode>(req.effective_mode);
	if (!req.disabled && !req.complete_empty && req_mode == AdaptiveFilterMode::EXACT_IN_SET &&
	    req.bloom_keys.empty() && req.string_keys.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_EXACT_RUNTIME_FILTER",
		                    "PublishRuntimeFilter EXACT_IN_SET requires non-empty bloom_keys or string_keys");
	}
	if (req.disabled || req_mode == AdaptiveFilterMode::DISABLED) {
		filter->state = FilterPublishState::DISABLED;
		filter->effective_mode = AdaptiveFilterMode::DISABLED;
	} else if (req.complete_empty || req_mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		filter->state = FilterPublishState::PUBLISHED;
		filter->complete_empty = true;
		filter->effective_mode = AdaptiveFilterMode::COMPLETE_EMPTY;
	} else if (req_mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM || !req.bloom_bytes.empty()) {
		filter->state = FilterPublishState::PUBLISHED;
		filter->has_bounds = req.has_bounds;
		filter->min_val = req.min_val;
		filter->max_val = req.max_val;
		if (!req.bloom_bytes.empty()) {
			if (!SplitBlockBloomFilter::DeserializeBytes(req.bloom_bytes, filter->bloom_filter)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_BLOOM_FILTER",
				                    "PublishRuntimeFilter received malformed SplitBlockBloomFilter payload");
			}
			filter->effective_mode = AdaptiveFilterMode::SPLIT_BLOCK_BLOOM;
		} else if (req.has_bounds) {
			filter->effective_mode = AdaptiveFilterMode::MIN_MAX;
		} else {
			filter->state = FilterPublishState::DISABLED;
			filter->effective_mode = AdaptiveFilterMode::DISABLED;
		}
	} else if (req_mode == AdaptiveFilterMode::EXACT_IN_SET || !req.string_keys.empty() ||
	           (filter->kind == RuntimeFilterKind::BLOOM_SET && !req.bloom_keys.empty())) {
		filter->state = FilterPublishState::PUBLISHED;
		filter->effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		filter->has_bounds = req.has_bounds;
		filter->min_val = req.min_val;
		filter->max_val = req.max_val;
		filter->bloom_keys.reserve(req.bloom_keys.size());
		for (int64_t key : req.bloom_keys) {
			filter->bloom_keys.insert(key);
		}
		filter->string_keys.reserve(req.string_keys.size());
		for (const auto &key : req.string_keys) {
			filter->string_keys.insert(key);
		}
	} else {
		filter->state = FilterPublishState::PUBLISHED;
		filter->effective_mode = AdaptiveFilterMode::MIN_MAX;
		filter->has_bounds = req.has_bounds;
		filter->min_val = req.min_val;
		filter->max_val = req.max_val;
	}

	{
		std::lock_guard<std::mutex> guard(lock);
		runtime_filters[RuntimeFilterKey {req.query_id, req.filter_id}] = std::move(filter);
	}
	filter_cv.notify_all();
}

void QueryExchangeHub::NotifyExchangeBackpressure(const string &query_id) {
	if (query_id.empty()) {
		return;
	}
	bool newly_marked = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		newly_marked = backpressure_bypassed_queries.insert(query_id).second;
	}
	if (newly_marked) {
		filter_cv.notify_all();
	}
}

bool QueryExchangeHub::IsQueryBackpressureBypassed(const string &query_id) const {
	std::lock_guard<std::mutex> guard(lock);
	return backpressure_bypassed_queries.find(query_id) != backpressure_bypassed_queries.end();
}

shared_ptr<const PublishedRuntimeFilter>
QueryExchangeHub::WaitForRuntimeFilter(const string &query_id, uint32_t filter_id,
                                       std::chrono::steady_clock::time_point deadline) {
	const RuntimeFilterKey key {query_id, filter_id};
	std::unique_lock<std::mutex> guard(lock);

	auto is_ready_or_woken = [&]() {
		if (cancelled_queries.find(query_id) != cancelled_queries.end()) {
			return true;
		}
		auto it = runtime_filters.find(key);
		if (it != runtime_filters.end() && it->second && it->second->state != FilterPublishState::NOT_READY) {
			return true;
		}
		return backpressure_bypassed_queries.find(query_id) != backpressure_bypassed_queries.end();
	};

	filter_cv.wait_until(guard, deadline, is_ready_or_woken);

	if (cancelled_queries.find(query_id) != cancelled_queries.end()) {
		return nullptr;
	}
	auto it = runtime_filters.find(key);
	if (it != runtime_filters.end() && it->second && it->second->state != FilterPublishState::NOT_READY) {
		return it->second;
	}
	return nullptr;
}

uint64_t QueryExchangeHub::RegisterCancelCallback(const string &query_id, std::function<void()> callback) {
	if (query_id.empty() || !callback) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_CANCEL_CALLBACK",
		                    "RegisterCancelCallback requires non-empty query_id and callable callback");
	}
	const uint64_t handle = next_cancel_handle.fetch_add(1, std::memory_order_relaxed);
	bool already_cancelled = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (cancelled_queries.find(query_id) != cancelled_queries.end()) {
			already_cancelled = true;
		} else {
			cancel_callbacks[query_id].emplace(handle, std::move(callback));
		}
	}
	// If CancelQuery arrived before registration, fire immediately outside lock rather than storing an orphan.
	if (already_cancelled) {
		try {
			callback();
		} catch (...) {
			// Best-effort cancellation mirrors CancelQuery exception isolation.
		}
	}
	return handle;
}

void QueryExchangeHub::UnregisterCancelCallback(const string &query_id, uint64_t handle) {
	std::lock_guard<std::mutex> guard(lock);
	auto it = cancel_callbacks.find(query_id);
	if (it == cancel_callbacks.end()) {
		return;
	}
	it->second.erase(handle);
	if (it->second.empty()) {
		cancel_callbacks.erase(it);
	}
}

void QueryExchangeHub::CancelQuery(const string &query_id, const string &reason) {
	vector<shared_ptr<MultiProducerExchangeChannel>> matching_channels;
	vector<std::function<void()>> callbacks_to_invoke;
	{
		std::lock_guard<std::mutex> guard(lock);
		cancelled_queries.insert(query_id);
		for (auto &entry : channels) {
			if (entry.first.query_id == query_id) {
				matching_channels.push_back(entry.second);
			}
		}
		auto cb_it = cancel_callbacks.find(query_id);
		if (cb_it != cancel_callbacks.end()) {
			for (auto &cb_entry : cb_it->second) {
				if (cb_entry.second) {
					callbacks_to_invoke.push_back(std::move(cb_entry.second));
				}
			}
			cancel_callbacks.erase(cb_it);
		}
	}
	filter_cv.notify_all();

	for (auto &ch : matching_channels) {
		ch->Fail(reason);
	}
	for (auto &cb : callbacks_to_invoke) {
		try {
			cb();
		} catch (...) {
			// Best-effort cancellation must trigger every remaining callback for this query.
		}
	}
}

bool QueryExchangeHub::IsQueryCancelled(const string &query_id) const {
	std::lock_guard<std::mutex> guard(lock);
	return cancelled_queries.find(query_id) != cancelled_queries.end();
}

void QueryExchangeHub::CleanupQuery(const string &query_id) {
	vector<shared_ptr<MultiProducerExchangeChannel>> removed_channels;
	{
		std::lock_guard<std::mutex> guard(lock);
		for (auto it = channels.begin(); it != channels.end();) {
			if (it->first.query_id == query_id) {
				removed_channels.push_back(std::move(it->second));
				it = channels.erase(it);
			} else {
				++it;
			}
		}
		for (auto it = runtime_filters.begin(); it != runtime_filters.end();) {
			if (it->first.query_id == query_id) {
				it = runtime_filters.erase(it);
			} else {
				++it;
			}
		}
		cancelled_queries.erase(query_id);
		backpressure_bypassed_queries.erase(query_id);
		cancel_callbacks.erase(query_id);
	}
	for (auto &ch : removed_channels) {
		ch->Close();
	}
}

idx_t QueryExchangeHub::ActiveChannelCount() const {
	std::lock_guard<std::mutex> guard(lock);
	return channels.size();
}

idx_t QueryExchangeHub::ActiveRuntimeFilterCount() const {
	std::lock_guard<std::mutex> guard(lock);
	return runtime_filters.size();
}

idx_t QueryExchangeHub::CancelledQueryCount() const {
	std::lock_guard<std::mutex> guard(lock);
	return cancelled_queries.size();
}

idx_t QueryExchangeHub::ActiveCancelCallbackCount() const {
	std::lock_guard<std::mutex> guard(lock);
	idx_t total = 0;
	for (const auto &entry : cancel_callbacks) {
		total += entry.second.size();
	}
	return total;
}

//===--------------------------------------------------------------------===//
// ExchangeSourceBindData & TableFunction
//===--------------------------------------------------------------------===//

unique_ptr<FunctionData> ExchangeSourceBindData::Copy() const {
	auto copy = make_uniq<ExchangeSourceBindData>();
	copy->query_id = query_id;
	copy->exchange_id = exchange_id;
	copy->partition_id = partition_id;
	copy->column_names = column_names;
	copy->column_types = column_types;
	copy->use_shared_spool = use_shared_spool;
	copy->spool_uri = spool_uri;
	copy->producer_count = producer_count;
	copy->ordered = ordered;
	return std::move(copy);
}

bool ExchangeSourceBindData::Equals(const FunctionData &other_p) const {
	const auto *other = dynamic_cast<const ExchangeSourceBindData *>(&other_p);
	if (!other) {
		return false;
	}
	return query_id == other->query_id && exchange_id == other->exchange_id && partition_id == other->partition_id &&
	       column_names == other->column_names && column_types == other->column_types &&
	       use_shared_spool == other->use_shared_spool && spool_uri == other->spool_uri &&
	       producer_count == other->producer_count && ordered == other->ordered;
}

TableFunction CreateExchangeSourceTableFunction() {
	TableFunction fn(Identifier("__duckskein_exchange_source"), {}, ExchangeSourceScan, ExchangeSourceBind,
	                 ExchangeSourceInitGlobal);
	fn.SetSerializeCallback(SerializeExchangeSourceBindData);
	fn.SetDeserializeCallback(DeserializeExchangeSourceBindData);
	fn.projection_pushdown = false;
	fn.filter_pushdown = false;
	fn.filter_prune = false;
	fn.sampling_pushdown = false;
	fn.late_materialization = false;
	fn.order_preservation_type = OrderPreservationType::NO_ORDER;
	fn.get_partition_data = ExchangeSourceGetPartitionData;
	// Defer InitGlobal until execution so OnPipelinesBuilt(STOP) validation never touches live channels or spool files.
	fn.global_initialization = TableFunctionInitialization::INITIALIZE_ON_EXECUTE;
	return fn;
}

void RegisterExchangeSourceFunction(ExtensionLoader &loader) {
	loader.RegisterFunction(CreateExchangeSourceTableFunction());
}

//===--------------------------------------------------------------------===//
// HashPartitionChunk
//===--------------------------------------------------------------------===//

vector<unique_ptr<DataChunk>> HashPartitionChunk(const DataChunk &input, const vector<uint32_t> &hash_key_columns,
                                                 uint32_t num_partitions, Allocator &allocator) {
	if (num_partitions == 0) {
		return {};
	}
	vector<unique_ptr<DataChunk>> result(num_partitions);
	const idx_t row_count = input.size();
	if (row_count == 0) {
		return result;
	}

	const idx_t col_count = input.ColumnCount();
	if (col_count == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_CHUNK_SCHEMA",
		                    "HashPartitionChunk requires a DataChunk with at least one column");
	}
	for (uint32_t key_col : hash_key_columns) {
		if (static_cast<idx_t>(key_col) >= col_count) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "HASH_KEY_OUT_OF_RANGE",
			                    StringUtil::Format("Hash key column %u exceeds chunk column count %llu", key_col,
			                                       static_cast<uint64_t>(col_count)));
		}
	}

	const auto types = input.GetTypes();
	if (num_partitions == 1) {
		auto out = make_uniq<DataChunk>();
		out->Initialize(allocator, types, row_count);
		input.Copy(*out);
		result[0] = std::move(out);
		return result;
	}

	if (hash_key_columns.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_HASH_KEY_COLUMNS",
		                    "HashPartitionChunk requires at least one hash key column when num_partitions > 1");
	}

	Vector hashes(LogicalType::HASH, row_count);
	VectorOperations::Hash(input.data[hash_key_columns[0]], hashes, row_count);
	for (idx_t k = 1; k < hash_key_columns.size(); k++) {
		VectorOperations::CombineHash(hashes, input.data[hash_key_columns[k]], row_count);
	}

	if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
		const hash_t h = ConstantVector::GetData<hash_t>(hashes)[0];
		const uint32_t bucket = static_cast<uint32_t>(h % static_cast<hash_t>(num_partitions));
		auto out = make_uniq<DataChunk>();
		out->Initialize(allocator, types, row_count);
		input.Copy(*out);
		result[bucket] = std::move(out);
		return result;
	}

	if (hashes.GetVectorType() != VectorType::FLAT_VECTOR) {
		hashes.Flatten();
	}
	const auto *hash_data = FlatVector::GetData<hash_t>(hashes);

	vector<idx_t> bucket_counts(num_partitions, 0);
	for (idx_t r = 0; r < row_count; r++) {
		const uint32_t bucket = static_cast<uint32_t>(hash_data[r] % static_cast<hash_t>(num_partitions));
		bucket_counts[bucket]++;
	}

	vector<SelectionVector> bucket_sels(num_partitions);
	vector<idx_t> bucket_offsets(num_partitions, 0);
	for (uint32_t p = 0; p < num_partitions; p++) {
		if (bucket_counts[p] > 0) {
			bucket_sels[p].Initialize(bucket_counts[p]);
		}
	}

	for (idx_t r = 0; r < row_count; r++) {
		const uint32_t bucket = static_cast<uint32_t>(hash_data[r] % static_cast<hash_t>(num_partitions));
		bucket_sels[bucket].set_index(bucket_offsets[bucket]++, r);
	}

	for (uint32_t p = 0; p < num_partitions; p++) {
		if (bucket_counts[p] == 0) {
			continue;
		}
		auto out = make_uniq<DataChunk>();
		out->Initialize(allocator, types, bucket_counts[p]);
		input.Copy(*out, bucket_sels[p], bucket_counts[p], 0);
		result[p] = std::move(out);
	}

	return result;
}

//===--------------------------------------------------------------------===//
// Runtime Filter Type Support, Build Extraction, Probe Pruning & Scan Pushdown
//===--------------------------------------------------------------------===//

bool IsRuntimeFilterTypeSupported(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
		return true;
	case LogicalTypeId::DECIMAL: {
		const auto phys = type.InternalType();
		return phys == PhysicalType::INT16 || phys == PhysicalType::INT32 || phys == PhysicalType::INT64 ||
		       phys == PhysicalType::INT128;
	}
	case LogicalTypeId::VARCHAR:
		// Restrict VARCHAR runtime filters to default binary collation so byte hashing matches SQL equality.
		return StringType::GetCollation(type).empty();
	default:
		return false;
	}
}

bool RuntimeFilterTypeSupportsMinMax(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
		return true;
	case LogicalTypeId::DECIMAL: {
		const auto phys = type.InternalType();
		return phys == PhysicalType::INT16 || phys == PhysicalType::INT32 || phys == PhysicalType::INT64;
	}
	default:
		return false;
	}
}

void AccumulateRuntimeFilterChunk(const DataChunk &chunk, idx_t key_col_idx, RuntimeFilterBuildAccumulator &acc) {
	if (key_col_idx >= chunk.ColumnCount()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "FILTER_KEY_OUT_OF_RANGE",
		                    StringUtil::Format("Runtime filter key column %llu exceeds chunk column count %llu",
		                                       static_cast<uint64_t>(key_col_idx),
		                                       static_cast<uint64_t>(chunk.ColumnCount())));
	}

	const Vector &key_vec = chunk.data[key_col_idx];
	const LogicalType &col_type = key_vec.GetType();
	if (!IsRuntimeFilterTypeSupported(col_type)) {
		acc.contrib.overflowed = true;
		acc.contrib.has_bounds = false;
		acc.contrib.keys.clear();
		acc.contrib.string_keys.clear();
		acc.contrib.bloom_bytes.clear();
		acc.seen_int_keys.clear();
		acc.seen_string_keys.clear();
		acc.local_bloom.Reset();
		acc.promoted_to_bloom = false;
		return;
	}

	const idx_t row_count = chunk.size();
	switch (col_type.id()) {
	case LogicalTypeId::TINYINT:
		AccumulateInt64LikeKeys<int8_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::SMALLINT:
		AccumulateInt64LikeKeys<int16_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::INTEGER:
		AccumulateInt64LikeKeys<int32_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::BIGINT:
		AccumulateInt64LikeKeys<int64_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::UTINYINT:
		AccumulateInt64LikeKeys<uint8_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::USMALLINT:
		AccumulateInt64LikeKeys<uint16_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::UINTEGER:
		AccumulateInt64LikeKeys<uint32_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::UBIGINT:
		AccumulateUInt64Keys(key_vec, row_count, acc);
		return;
	case LogicalTypeId::HUGEINT:
		AccumulateHugeintKeys(key_vec, row_count, acc);
		return;
	case LogicalTypeId::DATE:
		AccumulateInt64LikeKeys<date_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::TIME:
		AccumulateInt64LikeKeys<dtime_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::TIMESTAMP:
		AccumulateInt64LikeKeys<timestamp_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::TIMESTAMP_SEC:
		AccumulateInt64LikeKeys<timestamp_sec_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::TIMESTAMP_MS:
		AccumulateInt64LikeKeys<timestamp_ms_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::TIMESTAMP_NS:
		AccumulateInt64LikeKeys<timestamp_ns_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::TIMESTAMP_TZ:
		AccumulateInt64LikeKeys<timestamp_tz_t>(key_vec, row_count, acc);
		return;
	case LogicalTypeId::DECIMAL:
		switch (col_type.InternalType()) {
		case PhysicalType::INT16:
			AccumulateInt64LikeKeys<int16_t>(key_vec, row_count, acc);
			return;
		case PhysicalType::INT32:
			AccumulateInt64LikeKeys<int32_t>(key_vec, row_count, acc);
			return;
		case PhysicalType::INT64:
			AccumulateInt64LikeKeys<int64_t>(key_vec, row_count, acc);
			return;
		case PhysicalType::INT128:
			AccumulateHugeintKeys(key_vec, row_count, acc);
			return;
		default:
			acc.contrib.overflowed = true;
			acc.contrib.has_bounds = false;
			return;
		}
	case LogicalTypeId::VARCHAR:
		AccumulateStringKeys(key_vec, row_count, acc);
		return;
	default:
		acc.contrib.overflowed = true;
		acc.contrib.has_bounds = false;
		return;
	}
}

void FinalizeRuntimeFilterAccumulator(RuntimeFilterBuildAccumulator &acc) {
	if (acc.contrib.empty) {
		acc.contrib.has_bounds = false;
		acc.contrib.distinct_count = 0;
		acc.contrib.keys.clear();
		acc.contrib.string_keys.clear();
		acc.contrib.bloom_bytes.clear();
		return;
	}
	if (acc.contrib.overflowed) {
		acc.contrib.keys.clear();
		acc.contrib.string_keys.clear();
		acc.contrib.bloom_bytes.clear();
		return;
	}
	if (acc.promoted_to_bloom && acc.local_bloom.IsInitialized()) {
		if (acc.local_bloom.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO) {
			acc.contrib.overflowed = true;
			acc.contrib.keys.clear();
			acc.contrib.string_keys.clear();
			acc.contrib.bloom_bytes.clear();
			acc.local_bloom.Reset();
			acc.promoted_to_bloom = false;
			return;
		}
		acc.contrib.bloom_bytes = acc.local_bloom.SerializeBytes();
		acc.contrib.keys.clear();
		acc.contrib.string_keys.clear();
		return;
	}
	acc.contrib.bloom_bytes.clear();
	if (acc.spec.filter_kind == 0) {
		acc.contrib.keys.clear();
		acc.contrib.string_keys.clear();
		return;
	}
	if (acc.contrib.is_string_key) {
		acc.contrib.distinct_count = static_cast<uint64_t>(acc.contrib.string_keys.size());
	} else {
		acc.contrib.distinct_count = static_cast<uint64_t>(acc.contrib.keys.size());
	}
}

void ExtractRuntimeFilterContribution(const DataChunk &chunk, uint32_t key_column_idx, uint64_t max_bloom_entries,
                                      RuntimeFilterContributionWire &in_out_contrib,
                                      unordered_set<int64_t> &seen_keys) {
	if (static_cast<idx_t>(key_column_idx) >= chunk.ColumnCount()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "FILTER_KEY_OUT_OF_RANGE",
		                    StringUtil::Format("Runtime filter key column %u exceeds chunk column count %llu",
		                                       key_column_idx, static_cast<uint64_t>(chunk.ColumnCount())));
	}

	const Vector &key_vec = chunk.data[key_column_idx];
	const idx_t row_count = chunk.size();
	switch (key_vec.GetType().id()) {
	case LogicalTypeId::TINYINT:
		ExtractTypedFilterKeys<int8_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::SMALLINT:
		ExtractTypedFilterKeys<int16_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::INTEGER:
		ExtractTypedFilterKeys<int32_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::DATE:
		ExtractTypedFilterKeys<date_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::BIGINT:
		ExtractTypedFilterKeys<int64_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::UTINYINT:
		ExtractTypedFilterKeys<uint8_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::USMALLINT:
		ExtractTypedFilterKeys<uint16_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	case LogicalTypeId::UINTEGER:
		ExtractTypedFilterKeys<uint32_t>(key_vec, row_count, max_bloom_entries, in_out_contrib, seen_keys);
		return;
	default:
		// Unsupported key type disables the runtime filter safely instead of emitting incomplete bounds.
		in_out_contrib.overflowed = true;
		in_out_contrib.keys.clear();
		seen_keys.clear();
		return;
	}
}

idx_t ApplyRuntimeFilterToChunk(const DataChunk &chunk, uint32_t key_column_idx, const PublishedRuntimeFilter &filter,
                                DataChunk &out_chunk, Allocator &allocator) {
	if (static_cast<idx_t>(key_column_idx) >= chunk.ColumnCount()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "FILTER_KEY_OUT_OF_RANGE",
		                    StringUtil::Format("Runtime filter key column %u exceeds chunk column count %llu",
		                                       key_column_idx, static_cast<uint64_t>(chunk.ColumnCount())));
	}

	const idx_t row_count = chunk.size();
	if (row_count == 0) {
		out_chunk.Reset();
		return 0;
	}

	const auto mode = filter.ResolveEffectiveMode();
	if (mode == AdaptiveFilterMode::DISABLED) {
		PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
		chunk.Copy(out_chunk);
		return row_count;
	}

	if (mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		out_chunk.Reset();
		return 0;
	}

	const Vector &key_vec = chunk.data[key_column_idx];
	const LogicalType &col_type = key_vec.GetType();
	if (!IsRuntimeFilterTypeSupported(col_type)) {
		// Fail open (PASS_ALL) on unsupported or non-binary-collated key types.
		PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
		chunk.Copy(out_chunk);
		return row_count;
	}

	// MIN_MAX carries int64_t bounds only; fail open for types without int64_t bounds (VARCHAR, UBIGINT, HUGEINT,
	// INT128 DECIMAL).
	if (mode == AdaptiveFilterMode::MIN_MAX && !RuntimeFilterTypeSupportsMinMax(col_type)) {
		PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
		chunk.Copy(out_chunk);
		return row_count;
	}

	if (mode == AdaptiveFilterMode::EXACT_IN_SET) {
		const bool col_is_varchar = (col_type.id() == LogicalTypeId::VARCHAR);
		if (col_is_varchar && filter.string_keys.empty() && !filter.bloom_keys.empty()) {
			PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
			chunk.Copy(out_chunk);
			return row_count;
		}
		if (!col_is_varchar && filter.bloom_keys.empty() && !filter.string_keys.empty()) {
			PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
			chunk.Copy(out_chunk);
			return row_count;
		}
	}

	SelectionVector sel;
	idx_t surviving = 0;

	switch (col_type.id()) {
	case LogicalTypeId::TINYINT:
		surviving = BuildFilterSelection<int8_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::SMALLINT:
		surviving = BuildFilterSelection<int16_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::INTEGER:
		surviving = BuildFilterSelection<int32_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::BIGINT:
		surviving = BuildFilterSelection<int64_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::UTINYINT:
		surviving = BuildFilterSelection<uint8_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::USMALLINT:
		surviving = BuildFilterSelection<uint16_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::UINTEGER:
		surviving = BuildFilterSelection<uint32_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::UBIGINT:
		surviving = BuildUInt64FilterSelection(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::HUGEINT:
		surviving = BuildHugeintFilterSelection(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::DATE:
		surviving = BuildFilterSelection<date_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::TIME:
		surviving = BuildFilterSelection<dtime_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::TIMESTAMP:
		surviving = BuildFilterSelection<timestamp_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::TIMESTAMP_SEC:
		surviving = BuildFilterSelection<timestamp_sec_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::TIMESTAMP_MS:
		surviving = BuildFilterSelection<timestamp_ms_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::TIMESTAMP_NS:
		surviving = BuildFilterSelection<timestamp_ns_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::TIMESTAMP_TZ:
		surviving = BuildFilterSelection<timestamp_tz_t>(key_vec, row_count, filter, sel);
		break;
	case LogicalTypeId::DECIMAL:
		switch (col_type.InternalType()) {
		case PhysicalType::INT16:
			surviving = BuildFilterSelection<int16_t>(key_vec, row_count, filter, sel);
			break;
		case PhysicalType::INT32:
			surviving = BuildFilterSelection<int32_t>(key_vec, row_count, filter, sel);
			break;
		case PhysicalType::INT64:
			surviving = BuildFilterSelection<int64_t>(key_vec, row_count, filter, sel);
			break;
		case PhysicalType::INT128:
			surviving = BuildHugeintFilterSelection(key_vec, row_count, filter, sel);
			break;
		default:
			PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
			chunk.Copy(out_chunk);
			return row_count;
		}
		break;
	case LogicalTypeId::VARCHAR:
		surviving = BuildStringFilterSelection(key_vec, row_count, filter, sel);
		break;
	default:
		PrepareOutputChunk(chunk, out_chunk, row_count, allocator);
		chunk.Copy(out_chunk);
		return row_count;
	}

	if (surviving == 0) {
		out_chunk.Reset();
		return 0;
	}

	PrepareOutputChunk(chunk, out_chunk, surviving, allocator);
	if (surviving == row_count) {
		chunk.Copy(out_chunk);
		return surviving;
	}
	chunk.Copy(out_chunk, sel, surviving, 0);
	return surviving;
}

bool TryPushRuntimeFilterToTableScan(PhysicalTableScan &scan, idx_t scan_output_col_idx,
                                     const PublishedRuntimeFilter &filter) {
	const auto mode = filter.ResolveEffectiveMode();
	if (mode == AdaptiveFilterMode::DISABLED) {
		return false;
	}
	if (!scan.function.filter_pushdown) {
		return false;
	}
	if (scan_output_col_idx >= scan.types.size()) {
		return false;
	}

	// Map scan output column position -> TableFilterSet column index (position inside scan.column_ids).
	idx_t table_filter_col_idx = DConstants::INVALID_INDEX;
	if (!scan.function.projection_pushdown) {
		for (idx_t i = 0; i < scan.column_ids.size(); i++) {
			const auto &cid = scan.column_ids[i];
			if (cid.HasPrimaryIndex() && !cid.IsVirtualColumn() && !cid.HasChildren() && !cid.IsPushdownExtract() &&
			    cid.GetPrimaryIndex() == scan_output_col_idx) {
				table_filter_col_idx = i;
				break;
			}
		}
	} else if (!scan.projection_ids.empty()) {
		if (scan_output_col_idx >= scan.projection_ids.size()) {
			return false;
		}
		table_filter_col_idx = scan.projection_ids[scan_output_col_idx];
	} else {
		table_filter_col_idx = scan_output_col_idx;
	}

	if (table_filter_col_idx == DConstants::INVALID_INDEX || table_filter_col_idx >= scan.column_ids.size()) {
		return false;
	}

	const auto &col_index = scan.column_ids[table_filter_col_idx];
	if (!col_index.HasPrimaryIndex() || col_index.IsVirtualColumn() || col_index.HasChildren() ||
	    col_index.IsPushdownExtract()) {
		return false;
	}
	const idx_t base_col_id = col_index.GetPrimaryIndex();
	if (IsVirtualColumn(base_col_id) || base_col_id >= scan.returned_types.size()) {
		return false;
	}
	if (scan.function.supports_pushdown_type && scan.bind_data &&
	    !scan.function.supports_pushdown_type(*scan.bind_data, base_col_id)) {
		return false;
	}

	const LogicalType &col_type = scan.returned_types[base_col_id];
	if (col_type != scan.types[scan_output_col_idx] || !IsRuntimeFilterTypeSupported(col_type)) {
		return false;
	}

	// Construct all native DuckDB ExpressionFilters before mutating scan.table_filters so fail-open is atomic.
	vector<unique_ptr<TableFilter>> to_push;

	if (mode == AdaptiveFilterMode::COMPLETE_EMPTY) {
		// IS NULL AND IS NOT NULL is type-agnostic, prunes non-null & all-null RowGroups, and emits 0 rows.
		auto is_null = ExpressionFilter::CreateNullCheckExpression(make_uniq<BoundReferenceExpression>(col_type, 0ULL),
		                                                           ExpressionType::OPERATOR_IS_NULL);
		auto is_not_null = ExpressionFilter::CreateNullCheckExpression(
		    make_uniq<BoundReferenceExpression>(col_type, 0ULL), ExpressionType::OPERATOR_IS_NOT_NULL);
		auto always_false = make_uniq<BoundConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(is_null),
		                                                          std::move(is_not_null));
		to_push.push_back(make_uniq<ExpressionFilter>(std::move(always_false)));
	} else if (mode == AdaptiveFilterMode::EXACT_IN_SET) {
		if (col_type.id() == LogicalTypeId::VARCHAR) {
			if (!filter.string_keys.empty() && filter.string_keys.size() <= MAX_TABLESCAN_IN_FILTER_KEYS) {
				vector<string> sorted_keys(filter.string_keys.begin(), filter.string_keys.end());
				std::sort(sorted_keys.begin(), sorted_keys.end());
				vector<Value> in_values;
				in_values.reserve(sorted_keys.size());
				bool all_valid_utf8 = true;
				for (const auto &s : sorted_keys) {
					if (!Utf8Proc::IsValid(s.data(), s.size())) {
						all_valid_utf8 = false;
						break;
					}
					in_values.emplace_back(s);
				}
				if (all_valid_utf8) {
					auto in_expr = ExpressionFilter::CreateInExpression(
					    make_uniq<BoundReferenceExpression>(col_type, 0ULL), std::move(in_values));
					to_push.push_back(make_uniq<ExpressionFilter>(std::move(in_expr)));
				}
			}
		} else if (RuntimeFilterTypeSupportsMinMax(col_type)) {
			if (filter.has_bounds) {
				Value min_v;
				Value max_v;
				if (TryMakeTypedNumericValue(col_type, filter.min_val, min_v) &&
				    TryMakeTypedNumericValue(col_type, filter.max_val, max_v)) {
					to_push.push_back(
					    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, min_v));
					to_push.push_back(
					    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO, max_v));
				}
			}
			if (!filter.bloom_keys.empty() && filter.bloom_keys.size() <= MAX_TABLESCAN_IN_FILTER_KEYS) {
				vector<int64_t> sorted_keys(filter.bloom_keys.begin(), filter.bloom_keys.end());
				std::sort(sorted_keys.begin(), sorted_keys.end());
				vector<Value> in_values;
				in_values.reserve(sorted_keys.size());
				bool all_converted = true;
				for (int64_t k : sorted_keys) {
					Value v;
					if (!TryMakeTypedNumericValue(col_type, k, v)) {
						all_converted = false;
						break;
					}
					in_values.push_back(std::move(v));
				}
				if (all_converted) {
					auto in_expr = ExpressionFilter::CreateInExpression(
					    make_uniq<BoundReferenceExpression>(col_type, 0ULL), std::move(in_values));
					to_push.push_back(make_uniq<ExpressionFilter>(std::move(in_expr)));
				}
			}
		}
	} else if (mode == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM || mode == AdaptiveFilterMode::MIN_MAX) {
		if (filter.has_bounds && RuntimeFilterTypeSupportsMinMax(col_type)) {
			Value min_v;
			Value max_v;
			if (TryMakeTypedNumericValue(col_type, filter.min_val, min_v) &&
			    TryMakeTypedNumericValue(col_type, filter.max_val, max_v)) {
				to_push.push_back(
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_GREATERTHANOREQUALTO, min_v));
				to_push.push_back(
				    ExpressionFilter::CreateComparisonFilter(ExpressionType::COMPARE_LESSTHANOREQUALTO, max_v));
			}
		}
	}

	if (to_push.empty()) {
		return false;
	}

	if (!scan.table_filters) {
		scan.table_filters = make_uniq<TableFilterSet>();
	}
	const ProjectionIndex filter_col_idx(table_filter_col_idx);
	for (auto &tf : to_push) {
		scan.table_filters->PushFilter(filter_col_idx, std::move(tf));
	}
	return true;
}

} // namespace duckskein
} // namespace duckdb
