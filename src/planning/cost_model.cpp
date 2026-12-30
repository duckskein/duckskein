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

DistributedCostModel DistributedCostModel::FromContext(ClientContext &context, idx_t worker_count) {
	const auto settings = QuerySettings::Read(context);
	DistributedCostConfig cfg;
	cfg.worker_count = worker_count;
	cfg.max_broadcast_bytes = duckskein::MaxBroadcastBytes(context);
	cfg.compression_enabled = settings.exchange_compression;
	cfg.spooled = (settings.exchange_mode == ExchangeMode::OBJECT_STORE) ||
	              (settings.exchange_mode == ExchangeMode::AUTO && !settings.exchange_spool_uri.empty() &&
	               (worker_count >= AUTO_SPOOL_MIN_FANOUT || worker_count * worker_count >= AUTO_SPOOL_MIN_FANOUT));
	return DistributedCostModel(cfg);
}

DistributedCostModel::DistributedCostModel(DistributedCostConfig config_p) : config(config_p) {
	if (config.worker_count == 0) {
		config.worker_count = 1;
	}
	config.max_broadcast_bytes = SanitizeNonNegative(config.max_broadcast_bytes);
}

double DistributedCostModel::EffectiveNetCostPerByte() const {
	const double wire_ratio = config.compression_enabled ? LZ4_WIRE_RATIO : 1.0;
	const double spool_factor = config.spooled ? SPOOL_NET_MULTIPLIER : 1.0;
	return NET_COST_PER_BYTE * wire_ratio * spool_factor;
}

double DistributedCostModel::RepartitionCost(double rows, double bytes) const {
	if (config.worker_count <= 1) {
		return 0.0;
	}
	(void)rows;
	const double w = static_cast<double>(config.worker_count);
	const double safe_bytes = SanitizeNonNegative(bytes);
	const double remote_fraction = (w - 1.0) / w;
	return STAGE_STARTUP_COST + safe_bytes * (SERDE_COST_PER_BYTE + remote_fraction * EffectiveNetCostPerByte());
}

double DistributedCostModel::WorkerBroadcastCost(double rows, double bytes) const {
	if (config.worker_count <= 1) {
		return 0.0;
	}
	const double w = static_cast<double>(config.worker_count);
	const double safe_rows = SanitizeNonNegative(rows);
	const double safe_bytes = SanitizeNonNegative(bytes);
	// In parallel row-equivalent units (W * wall_time): each Worker encodes its 1/W share and decodes (W - 1)/W
	// remote shares (total W * serde), transmits/receives (W - 1)/W over the network (total (W - 1) * net), and
	// builds a full copy of the build side instead of its 1/W partition (extra (W - 1) * build).
	return STAGE_STARTUP_COST + (w - 1.0) * BUILD_COST_PER_ROW * safe_rows +
	       safe_bytes * (w * SERDE_COST_PER_BYTE + (w - 1.0) * EffectiveNetCostPerByte());
}

double DistributedCostModel::CoordinatorBroadcastCost(double rows, double bytes) const {
	const double w = static_cast<double>(config.worker_count);
	const double safe_rows = SanitizeNonNegative(rows);
	const double safe_bytes = SanitizeNonNegative(bytes);
	const double per_byte = SERDE_COST_PER_BYTE + EffectiveNetCostPerByte();
	return STAGE_STARTUP_COST + w * safe_bytes * per_byte + (w - 1.0) * BUILD_COST_PER_ROW * safe_rows;
}

double DistributedCostModel::GatherCost(double rows, double bytes) const {
	(void)rows;
	const double w = static_cast<double>(config.worker_count);
	const double safe_bytes = SanitizeNonNegative(bytes);
	const double per_byte = SERDE_COST_PER_BYTE + EffectiveNetCostPerByte();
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
	if (safe_probe <= 0.0) {
		return 1.0;
	}
	// Matches RuntimeFilterPlanner::IsWorthwhile threshold so join-order costing only credits filters that will be
	// planned at execution time.
	constexpr double UNFILTERED_MIN_RATIO = 10.0;
	if (safe_build * (build_is_filtered ? 1.0 : UNFILTERED_MIN_RATIO) >= safe_probe) {
		return 1.0;
	}
	// Conservative dampening preserves stability under Bloom false positives or late-arriving filters.
	constexpr double MIN_EFFECTIVE_FACTOR = 0.15;
	const double raw_selectivity = MinValue(1.0, safe_out / safe_probe);
	return MaxValue(MIN_EFFECTIVE_FACTOR, MIN_EFFECTIVE_FACTOR + (1.0 - MIN_EFFECTIVE_FACTOR) * raw_selectivity);
}

} // namespace duckskein
} // namespace duckdb
