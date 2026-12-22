#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"
#include "duckskein/filter/runtime_filter.hpp"
#include "duckskein/network/worker_rpc.hpp"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class ExtensionLoader;
class PhysicalTableScan;

namespace duckskein {

// Composite identifier for one receiving Exchange partition stream inside a query.
struct ExchangeKey {
	string query_id;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;

	bool operator==(const ExchangeKey &other) const {
		return exchange_id == other.exchange_id && partition_id == other.partition_id && query_id == other.query_id;
	}
};

struct ExchangeKeyHash {
	std::size_t operator()(const ExchangeKey &key) const noexcept;
};

// Multi-producer Exchange receiver built on ExchangeChannel (Core Seam #6) with credit backpressure,
// non-blocking InterruptState::Callback wakeups, and synchronous CV fallback.
//
// The producers share one queue, whose chunks the consumer gets as they arrive. An ordered channel has one queue with
// its own credit per producer and delivers all chunks of producer k before those of producer k + 1. Producers do not
// share credit there, because the later ones would use it up while the consumer waits for the first.
class MultiProducerExchangeChannel {
public:
	MultiProducerExchangeChannel(uint32_t expected_producers_p, uint64_t credit_limit_bytes_p,
	                             optional_ptr<BufferManager> buffer_manager_p = nullptr, bool ordered = false);

	// Pushes one framed DataChunk into the channel and waits up to `timeout_ms` for credit if it is full.
	// When `on_backpressure` is provided and the channel lacks immediate credit, invokes `on_backpressure`
	// outside `state_mutex` before waiting so callers can wake pre-start Runtime Filter waits fail-open.
	ExchangePushResult PushFrameBlocking(uint32_t producer_partition, vector<data_t> frame_bytes, uint32_t timeout_ms,
	                                     const std::function<void()> &on_backpressure = nullptr);

	// Records end-of-stream from one upstream producer partition (idempotent). Transitions channel to
	// finished once all expected producers have reported EOS.
	void MarkProducerEos(uint32_t producer_partition);

	// Transitions channel to FAILED, drops queued bytes, and wakes all blocked producers and consumers.
	void Fail(const string &reason);

	// Records that the consumer needs no more chunks and wakes all blocked producers, which then stop without an error.
	void Close();

	// Non-blocking consumer pop integrating directly with DuckDB's BLOCKED scheduler + InterruptState::Callback.
	PopStatus PopChunkAsync(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader &out_header,
	                        const InterruptState &consumer_interrupt);

	// Synchronous fallback pop used when DuckDB runs a TableFunction in SYNCHRONOUS execution mode.
	PopStatus PopChunkBlocking(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader &out_header,
	                           const ClientContext &context);

	uint32_t ExpectedProducers() const {
		return expected_producers;
	}
	uint64_t TotalBytesExchanged() const;
	// Fail and Close reach every lane, so any lane tells the state of the channel.
	bool IsFailed() const {
		return lanes[0]->channel.IsFailed();
	}
	bool IsClosed() const {
		return lanes[0]->channel.IsClosed();
	}
	bool IsProducerFinished() const;

private:
	struct Lane {
		Lane(uint64_t credit_limit_bytes, optional_ptr<BufferManager> buffer_manager)
		    : channel(credit_limit_bytes, buffer_manager) {
		}

		ExchangeChannel channel;
		// Credit reserved by producers currently executing channel.PushFrame outside state_mutex.
		uint64_t pending_push_bytes = 0;
	};

	bool IsOrdered() const {
		return lanes.size() > 1;
	}
	void ValidateProducer(uint32_t producer_partition) const;
	// Pops from the current lane and moves on to the next one when it is drained. Only one consumer thread may call it.
	PopStatus PopFromLanes(Allocator &allocator, DataChunk &out_chunk, DataChunkFrameHeader &out_header,
	                       const InterruptState &consumer_interrupt);

private:
	const uint32_t expected_producers;
	// One lane for all producers, or one per producer if the channel is ordered.
	vector<unique_ptr<Lane>> lanes;
	atomic<idx_t> current_lane {0};

	mutable std::mutex state_mutex;
	std::condition_variable producer_cv;
	std::condition_variable consumer_cv;
	unordered_set<uint32_t> finished_producers;
};

// Published immutable distributed Runtime Filter stored per (query_id, filter_id) on a Worker.
struct PublishedRuntimeFilter {
	uint32_t filter_id = 0;
	RuntimeFilterKind kind = RuntimeFilterKind::BLOOM_SET;
	FilterPublishState state = FilterPublishState::NOT_READY;
	bool complete_empty = false;
	bool has_bounds = false;
	int64_t min_val = 0;
	int64_t max_val = 0;
	unordered_set<int64_t> bloom_keys;
	AdaptiveFilterMode effective_mode = AdaptiveFilterMode::DISABLED;
	SplitBlockBloomFilter bloom_filter;
	unordered_set<string> string_keys;

	// Resolves effective mode for both adaptive runtime filter artifacts and legacy direct-field structs.
	AdaptiveFilterMode ResolveEffectiveMode() const;

	// Evaluates a single typed key against this filter (always returns true when NOT_READY or DISABLED).
	bool Matches(int64_t value) const;
	bool MatchesUInt64(uint64_t value) const;
	bool MatchesHugeint(hugeint_t value) const;
	bool MatchesString(string_t value) const;
};

// Composite identifier for one distributed Runtime Filter inside a query.
struct RuntimeFilterKey {
	string query_id;
	uint32_t filter_id = 0;

	bool operator==(const RuntimeFilterKey &other) const {
		return filter_id == other.filter_id && query_id == other.query_id;
	}
};

struct RuntimeFilterKeyHash {
	std::size_t operator()(const RuntimeFilterKey &key) const noexcept;
};

// Per-DatabaseInstance hub managing incoming Exchange channels, published Runtime Filters, and cancel callbacks.
class QueryExchangeHub : public ObjectCacheEntry {
public:
	static constexpr const char *CACHE_KEY = "duckskein_query_exchange_hub";

	static string ObjectType() {
		return "duckskein_query_exchange_hub";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

	static shared_ptr<QueryExchangeHub> Get(DatabaseInstance &db);
	static shared_ptr<QueryExchangeHub> Get(ClientContext &context);

	// Idempotently prepares a receiving channel for (query_id, exchange_id, partition_id).
	shared_ptr<MultiProducerExchangeChannel> PrepareChannel(const string &query_id, uint32_t exchange_id,
	                                                        uint32_t partition_id, uint32_t expected_producers,
	                                                        uint64_t credit_limit_bytes,
	                                                        optional_ptr<BufferManager> buffer_manager = nullptr,
	                                                        bool ordered = false);

	// Returns an existing channel, or nullptr if not yet prepared.
	shared_ptr<MultiProducerExchangeChannel> GetChannel(const string &query_id, uint32_t exchange_id,
	                                                    uint32_t partition_id) const;

	// A push waits this long for credit before the producer gets NO_CREDIT and sends the frame again. The wait must
	// stay below the RPC timeout of the producer, which takes a longer silence for a lost peer.
	static constexpr uint32_t PUSH_CREDIT_WAIT_MS = 5000;

	// Routes incoming RPC data/EOS/error messages to the prepared channel.
	ExchangePushResult PushFrame(const string &query_id, uint32_t exchange_id, uint32_t partition_id,
	                             uint32_t producer_partition, vector<data_t> frame_bytes);
	void MarkProducerEos(const string &query_id, uint32_t exchange_id, uint32_t partition_id,
	                     uint32_t producer_partition);
	void FailChannel(const string &query_id, uint32_t exchange_id, uint32_t partition_id, const string &reason);
	// Tells the producers of a channel that its consumer needs no more chunks.
	void FinishConsumer(const string &query_id, uint32_t exchange_id, uint32_t partition_id);

	// Publishes a merged Runtime Filter artifact and wakes any waiting probe stages (Design Doc 05).
	void PublishRuntimeFilter(const PublishRuntimeFilterRequest &req);

	// Marks `query_id` as experiencing exchange credit backpressure and wakes any pre-start Runtime Filter waiters
	// on this Worker fail-open immediately to break Broadcast-to-Scan circular credit waits.
	void NotifyExchangeBackpressure(const string &query_id);
	bool IsQueryBackpressureBypassed(const string &query_id) const;

	// Waits until `deadline` for (query_id, filter_id) to transition to PUBLISHED or DISABLED (or query cancel /
	// exchange backpressure bypass). Returns nullptr on timeout or bypass (caller proceeds safely in PASS_ALL mode).
	// Takes an absolute deadline so callers sharing one budget never lose its sub-millisecond remainder to rounding.
	shared_ptr<const PublishedRuntimeFilter> WaitForRuntimeFilter(const string &query_id, uint32_t filter_id,
	                                                              std::chrono::steady_clock::time_point deadline);

	// Registers a query-scoped cancellation callback (e.g. ClientContext::Interrupt) returning a token handle.
	uint64_t RegisterCancelCallback(const string &query_id, std::function<void()> callback);
	void UnregisterCancelCallback(const string &query_id, uint64_t handle);

	// Fails every channel and triggers every cancel callback registered for `query_id`.
	void CancelQuery(const string &query_id, const string &reason);
	bool IsQueryCancelled(const string &query_id) const;

	// Releases all channels and cancellation callbacks belonging to `query_id`.
	void CleanupQuery(const string &query_id);

	idx_t ActiveChannelCount() const;
	idx_t ActiveRuntimeFilterCount() const;
	idx_t CancelledQueryCount() const;
	idx_t ActiveCancelCallbackCount() const;

private:
	mutable std::mutex lock;
	std::condition_variable filter_cv;
	unordered_map<ExchangeKey, shared_ptr<MultiProducerExchangeChannel>, ExchangeKeyHash> channels;
	unordered_map<RuntimeFilterKey, shared_ptr<PublishedRuntimeFilter>, RuntimeFilterKeyHash> runtime_filters;
	unordered_set<string> cancelled_queries;
	unordered_set<string> backpressure_bypassed_queries;
	unordered_map<string, unordered_map<uint64_t, std::function<void()>>> cancel_callbacks;
	atomic<uint64_t> next_cancel_handle {1};
};

// Serializable TableFunctionData backing `duckskein_exchange_source` inside PhysicalTableScan (Core Seam #4).
struct ExchangeSourceBindData : public TableFunctionData {
	string query_id;
	uint32_t exchange_id = 0;
	uint32_t partition_id = 0;
	vector<string> column_names;
	vector<LogicalType> column_types;
	bool use_shared_spool = false;
	string spool_uri;
	uint32_t producer_count = 1;
	// The chunks arrive in the order of the rows in a local run, producer after producer.
	bool ordered = false;

	OrderPreservationType OrderPreservation() const {
		return ordered ? OrderPreservationType::INSERTION_ORDER : OrderPreservationType::NO_ORDER;
	}

	unique_ptr<FunctionData> Copy() const override;
	bool Equals(const FunctionData &other_p) const override;
};

// Returns the BoundTableFunction prototype for `duckskein_exchange_source` (with serialize/deserialize callbacks).
TableFunction CreateExchangeSourceTableFunction();

// Registers `duckskein_exchange_source` into DuckDB's catalog so PhysicalPlanCodec can restore it on Workers.
void RegisterExchangeSourceFunction(ExtensionLoader &loader);

// Partitions `input` into `num_partitions` DataChunks using DuckDB VectorOperations::Hash on `hash_key_columns`.
// Entries with zero matching rows are returned as nullptr.
vector<unique_ptr<DataChunk>> HashPartitionChunk(const DataChunk &input, const vector<uint32_t> &hash_key_columns,
                                                 uint32_t num_partitions,
                                                 Allocator &allocator = Allocator::DefaultAllocator());

// Returns true if `type` is supported for adaptive distributed Runtime Filters (including binary VARCHAR).
bool IsRuntimeFilterTypeSupported(const LogicalType &type);

// Returns true if `type` supports lossless int64_t [min_val, max_val] bounds for ZoneMap pushdown & degradation.
bool RuntimeFilterTypeSupportsMinMax(const LogicalType &type);

// Worker-side adaptive build accumulator supporting EXACT_IN_SET -> local SplitBlockBloomFilter -> saturated fallback.
struct RuntimeFilterBuildAccumulator {
	BuildRuntimeFilterSpec spec;
	RuntimeFilterContributionWire contrib;
	unordered_set<int64_t> seen_int_keys;
	unordered_set<string> seen_string_keys;
	SplitBlockBloomFilter local_bloom;
	bool promoted_to_bloom = false;
};

// Accumulates build-side keys from `chunk.data[key_col_idx]` into `acc` across all supported SQL types.
void AccumulateRuntimeFilterChunk(const DataChunk &chunk, idx_t key_col_idx, RuntimeFilterBuildAccumulator &acc);

// Finalizes `acc.contrib` for wire transmission (serializing `local_bloom` and clearing exact sets when promoted).
void FinalizeRuntimeFilterAccumulator(RuntimeFilterBuildAccumulator &acc);

// Legacy integer/date key extractor kept for backwards compatibility with existing callers and tests.
void ExtractRuntimeFilterContribution(const DataChunk &chunk, uint32_t key_column_idx, uint64_t max_bloom_entries,
                                      RuntimeFilterContributionWire &in_out_contrib, unordered_set<int64_t> &seen_keys);

// Prunes rows of `chunk` whose `key_column_idx` value does not satisfy `filter`, writing surviving rows to `out_chunk`.
// Supports all types in IsRuntimeFilterTypeSupported(). NULL keys are pruned for INNER/SEMI equality joins.
idx_t ApplyRuntimeFilterToChunk(const DataChunk &chunk, uint32_t key_column_idx, const PublishedRuntimeFilter &filter,
                                DataChunk &out_chunk, Allocator &allocator = Allocator::DefaultAllocator());

// Pushes a published Runtime Filter down into a DuckDB PhysicalTableScan's TableFilterSet for RowGroup ZoneMap
// pruning and scan-level IN/range filtering. Always fail-open (returns false without mutating `scan.table_filters`).
bool TryPushRuntimeFilterToTableScan(PhysicalTableScan &scan, idx_t scan_output_col_idx,
                                     const PublishedRuntimeFilter &filter);

} // namespace duckskein
} // namespace duckdb
