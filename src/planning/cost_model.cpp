#include "duckskein/planning/cost_model.hpp"

#include "duckdb/common/helper.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <cmath>

namespace duckdb {
namespace duckskein {

namespace {

double SanitizeNonNegative(double value) {
	return (std::isfinite(value) && value > 0.0) ? value : 0.0;
}

} // namespace

bool DistributedCostModel::ShouldAutoSpool(double estimated_bytes, idx_t producers, idx_t consumers) {
	const double safe_bytes = SanitizeNonNegative(estimated_bytes);
	if (safe_bytes >= static_cast<double>(AUTO_SPOOL_MIN_BYTES)) {
		return true;
	}
	if (safe_bytes < static_cast<double>(AUTO_SPOOL_FANOUT_MIN_BYTES) || producers == 0 || consumers == 0) {
		return false;
	}
	return producers >= AUTO_SPOOL_MIN_FANOUT || consumers >= AUTO_SPOOL_MIN_FANOUT ||
	       producers >= (AUTO_SPOOL_MIN_FANOUT + consumers - 1) / consumers;
}

DistributedCostModel DistributedCostModel::FromContext(ClientContext &context, idx_t worker_count) {
	const auto settings = QuerySettings::Read(context);
	DistributedCostConfig cfg;
	cfg.worker_count = worker_count;
	cfg.max_broadcast_bytes = duckskein::MaxBroadcastBytes(context);
	cfg.max_query_broadcast_bytes = duckskein::MaxQueryBroadcastBytes(context);
	cfg.compression_enabled = settings.exchange_compression;
	cfg.spooled = settings.exchange_mode == ExchangeMode::OBJECT_STORE;
	cfg.auto_spool_enabled = settings.exchange_mode == ExchangeMode::AUTO && !settings.exchange_spool_uri.empty();
	return DistributedCostModel(cfg);
}

DistributedCostModel::DistributedCostModel(DistributedCostConfig config_p) : config(config_p) {
	if (config.worker_count == 0) {
		config.worker_count = 1;
	}
	config.max_broadcast_bytes = SanitizeNonNegative(config.max_broadcast_bytes);
	config.max_query_broadcast_bytes = config.max_query_broadcast_bytes > 0.0
	                                       ? SanitizeNonNegative(config.max_query_broadcast_bytes)
	                                       : 2.0 * config.max_broadcast_bytes;
}

bool DistributedCostModel::WillSpool(double exchange_bytes, idx_t producers, idx_t consumers) const {
	return config.spooled || (config.auto_spool_enabled && ShouldAutoSpool(exchange_bytes, producers, consumers));
}

bool DistributedCostModel::CanBroadcastWithinBudget(double bytes, double used_budget_bytes) const {
	if (!CanBroadcastBytes(bytes)) {
		return false;
	}
	return SanitizeNonNegative(used_budget_bytes) + SanitizeNonNegative(bytes) <= config.max_query_broadcast_bytes;
}

double DistributedCostModel::DirectNetCostPerByte() const {
	const double wire_ratio = config.compression_enabled ? LZ4_WIRE_RATIO : 1.0;
	return NET_COST_PER_BYTE * wire_ratio;
}

double DistributedCostModel::EffectiveNetCostPerByte() const {
	const double spool_factor = config.spooled ? SPOOL_NET_MULTIPLIER : 1.0;
	return DirectNetCostPerByte() * spool_factor;
}

double DistributedCostModel::EffectiveNetCostPerByte(double exchange_bytes, idx_t producers, idx_t consumers) const {
	const double spool_factor = WillSpool(exchange_bytes, producers, consumers) ? SPOOL_NET_MULTIPLIER : 1.0;
	return DirectNetCostPerByte() * spool_factor;
}

double DistributedCostModel::RepartitionCost(double rows, double bytes) const {
	if (config.worker_count <= 1) {
		return 0.0;
	}
	(void)rows;
	const double w = static_cast<double>(config.worker_count);
	const double safe_bytes = SanitizeNonNegative(bytes);
	const double remote_fraction = (w - 1.0) / w;
	const double net_per_byte = EffectiveNetCostPerByte(safe_bytes, config.worker_count, config.worker_count);
	return STAGE_STARTUP_COST + safe_bytes * (SERDE_COST_PER_BYTE + remote_fraction * net_per_byte);
}

double DistributedCostModel::WorkerBroadcastCost(double rows, double bytes) const {
	if (config.worker_count <= 1) {
		return 0.0;
	}
	const double w = static_cast<double>(config.worker_count);
	const double safe_rows = SanitizeNonNegative(rows);
	const double safe_bytes = SanitizeNonNegative(bytes);
	const double net_per_byte = EffectiveNetCostPerByte(w * safe_bytes, config.worker_count, config.worker_count);
	// In parallel row-equivalent units (W * wall_time): each Worker encodes its 1/W share and decodes (W - 1)/W
	// remote shares (total W * serde), transmits/receives (W - 1)/W over the network (total (W - 1) * net), and
	// builds a full copy of the build side instead of its 1/W partition (extra (W - 1) * build).
	return STAGE_STARTUP_COST + (w - 1.0) * BUILD_COST_PER_ROW * safe_rows +
	       safe_bytes * (w * SERDE_COST_PER_BYTE + (w - 1.0) * net_per_byte);
}

double DistributedCostModel::CoordinatorBroadcastCost(double rows, double bytes) const {
	const double w = static_cast<double>(config.worker_count);
	const double safe_rows = SanitizeNonNegative(rows);
	const double safe_bytes = SanitizeNonNegative(bytes);
	// Coordinator-sourced broadcasts never spool to shared storage (see IsSpoolEligibleExchange).
	const double net_per_byte = DirectNetCostPerByte();
	// Single-NIC Coordinator egress transmits W * bytes sequentially (W * bytes * net wall time => W^2 * bytes * net
	// in parallel row-equivalent units W * wall_time), plus W * serde and replicated Worker build work.
	return STAGE_STARTUP_COST + w * safe_bytes * (SERDE_COST_PER_BYTE + w * net_per_byte) +
	       (w - 1.0) * BUILD_COST_PER_ROW * safe_rows;
}

double DistributedCostModel::GatherCost(double rows, double bytes, bool to_coordinator) const {
	(void)rows;
	const double w = static_cast<double>(config.worker_count);
	const double safe_bytes = SanitizeNonNegative(bytes);
	const double net_per_byte =
	    to_coordinator ? DirectNetCostPerByte() : EffectiveNetCostPerByte(safe_bytes, config.worker_count, 1);
	const double per_byte = SERDE_COST_PER_BYTE + net_per_byte;
	return STAGE_STARTUP_COST + w * safe_bytes * per_byte;
}

double DistributedCostModel::MaterializeLocalCost(double rows, double bytes) const {
	(void)rows;
	return 0.5 * STAGE_STARTUP_COST + SanitizeNonNegative(bytes) * LOCAL_MEM_COST_PER_BYTE;
}

double DistributedCostModel::ReplicatedMaterializeCost(double rows, double bytes, bool from_coordinator) const {
	const double broadcast =
	    from_coordinator ? CoordinatorBroadcastCost(rows, bytes) : WorkerBroadcastCost(rows, bytes);
	return broadcast + SanitizeNonNegative(bytes) * LOCAL_MEM_COST_PER_BYTE;
}

double DistributedCostModel::RuntimeFilterFactor(double build_rows, double probe_rows, double output_rows,
                                                 bool build_is_filtered) const {
	const double safe_build = SanitizeNonNegative(build_rows);
	const double safe_probe = SanitizeNonNegative(probe_rows);
	const double safe_out = SanitizeNonNegative(output_rows);
	if (safe_probe <= 0.0 || safe_build > static_cast<double>(MAX_RUNTIME_FILTER_BLOOM_KEYS)) {
		return 1.0;
	}
	// Matches RuntimeFilterPlanner::IsWorthwhile threshold so join-order costing only credits filters that will be
	// planned at execution time.
	const double ratio = build_is_filtered ? 1.0 : static_cast<double>(UNFILTERED_RF_MIN_RATIO);
	if (safe_build * ratio >= safe_probe) {
		return 1.0;
	}
	// Conservative dampening preserves stability under Bloom false positives or late-arriving filters.
	constexpr double MIN_EFFECTIVE_FACTOR = 0.15;
	const double raw_selectivity = MinValue(1.0, safe_out / safe_probe);
	return MaxValue(MIN_EFFECTIVE_FACTOR, MIN_EFFECTIVE_FACTOR + (1.0 - MIN_EFFECTIVE_FACTOR) * raw_selectivity);
}

} // namespace duckskein
} // namespace duckdb
