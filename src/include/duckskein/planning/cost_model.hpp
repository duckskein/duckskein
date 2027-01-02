#pragma once

#include "duckdb/common/typedefs.hpp"

namespace duckdb {
class ClientContext;

namespace duckskein {

// Calibrated configuration parameters for the unified distributed cost model shared by logical join-order DPhyp
// enumeration and physical distribution DP planning.
struct DistributedCostConfig {
	idx_t worker_count = 1;
	double max_broadcast_bytes = 256.0 * 1024.0 * 1024.0;
	// Cumulative broadcast memory cap across all joins/replicated CTEs in a single statement (0 => 2x per-join cap).
	double max_query_broadcast_bytes = 0.0;
	// Adaptive LZ4 compression enabled (matches duckskein_exchange_compression = 'auto').
	bool compression_enabled = true;
	// True when duckskein_exchange_mode forces shared-storage spooling (OBJECT_STORE).
	bool spooled = false;
	// True when duckskein_exchange_mode == AUTO and duckskein_exchange_spool_uri is set.
	bool auto_spool_enabled = false;
};

// Analytical distributed cost model in parallel row-equivalent units (W * wall_time), matching DuckDB's
// CostModel::ComputeCost scale so local operator work and inter-node exchange costs combine directly.
class DistributedCostModel {
public:
	static constexpr double BUILD_COST_PER_ROW = 1.0;
	static constexpr double SERDE_COST_PER_BYTE = 0.03;
	static constexpr double NET_COST_PER_BYTE = 0.12;
	static constexpr double LZ4_WIRE_RATIO = 0.45;
	static constexpr double SPOOL_NET_MULTIPLIER = 1.6;
	static constexpr double LOCAL_MEM_COST_PER_BYTE = 0.01;
	static constexpr double STAGE_STARTUP_COST = 64.0;
	// Thresholds for duckskein_exchange_mode = 'auto' when duckskein_exchange_spool_uri is set.
	static constexpr idx_t AUTO_SPOOL_MIN_BYTES = 64ULL << 20;
	static constexpr idx_t AUTO_SPOOL_MIN_FANOUT = 64;
	static constexpr idx_t AUTO_SPOOL_FANOUT_MIN_BYTES = 4ULL << 20;
	// Maximum build-side key count before JoinKeyFilter drops its Bloom filter (MAX_WORDS * 64 / MIN_BITS_PER_KEY).
	static constexpr idx_t MAX_RUNTIME_FILTER_BLOOM_KEYS = 33554432;
	// Minimum probe-to-build cardinality ratio for an unfiltered build side to justify a runtime filter.
	static constexpr idx_t UNFILTERED_RF_MIN_RATIO = 10;

	// Unified AUTO-spool predicate shared by cost modeling and exchange placement: spool large exchanges (>= 64 MiB),
	// or high-fanout exchanges (producers * consumers >= 64) that also carry meaningful volume (>= 4 MiB).
	static bool ShouldAutoSpool(double estimated_bytes, idx_t producers, idx_t consumers);

	static DistributedCostModel FromContext(ClientContext &context, idx_t worker_count);

	explicit DistributedCostModel(DistributedCostConfig config_p);

	idx_t WorkerCount() const {
		return config.worker_count;
	}
	double MaxBroadcastBytes() const {
		return config.max_broadcast_bytes;
	}
	double MaxQueryBroadcastBytes() const {
		return config.max_query_broadcast_bytes;
	}
	bool CompressionEnabled() const {
		return config.compression_enabled;
	}
	bool IsSpooled() const {
		return config.spooled;
	}
	bool IsAutoSpoolEnabled() const {
		return config.auto_spool_enabled;
	}
	bool WillSpool(double exchange_bytes, idx_t producers, idx_t consumers) const;
	bool CanBroadcastBytes(double bytes) const {
		return bytes <= config.max_broadcast_bytes;
	}
	bool CanBroadcastWithinBudget(double bytes, double used_budget_bytes) const;

	// Direct TCP network cost per logical input byte after adaptive compression (used for Coordinator-involved
	// exchanges, which never spool to shared storage).
	double DirectNetCostPerByte() const;
	// Effective network cost per logical input byte after adaptive compression and optional shared-storage spooling.
	double EffectiveNetCostPerByte() const;
	double EffectiveNetCostPerByte(double exchange_bytes, idx_t producers, idx_t consumers) const;

	// Hash-repartitioning `bytes` across all W Workers: parallel per-Worker bottleneck ((W - 1) / W) plus serde and
	// stage startup overhead.
	double RepartitionCost(double rows, double bytes) const;

	// Broadcasting `rows` / `bytes` from Workers to every Worker: every consumer receives (W - 1) / W of the data and
	// builds a full copy of the build table instead of its 1 / W share.
	double WorkerBroadcastCost(double rows, double bytes) const;

	// Broadcasting `rows` / `bytes` from the Coordinator to every Worker: W sequential copies out of the Coordinator's
	// single NIC (W^2 * bytes * net in parallel row-equivalent units), plus serde and replicated Worker build work.
	double CoordinatorBroadcastCost(double rows, double bytes) const;

	// Gathering `bytes` from Workers onto a single participant (Coordinator by default; Worker-to-Coordinator exchanges
	// never spool, whereas Worker-to-single-Worker gathers apply the configured spooling policy).
	double GatherCost(double rows, double bytes, bool to_coordinator = true) const;

	// Materializing a Worker-local partition in BufferManager without network movement.
	double MaterializeLocalCost(double rows, double bytes) const;

	// Broadcasting once and materializing locally on every Worker for multi-consumer reuse.
	double ReplicatedMaterializeCost(double rows, double bytes, bool from_coordinator) const;

	// Conservative probe-side row survival factor when a distributed runtime filter is pushed from a selective build
	// side before the probe side shuffles rows across the network.
	double RuntimeFilterFactor(double build_rows, double probe_rows, double output_rows, bool build_is_filtered) const;

private:
	DistributedCostConfig config;
};

} // namespace duckskein
} // namespace duckdb
