#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {
class ClientContext;
class Expression;
class LogicalGet;
class LogicalOperator;

namespace duckskein {

// Discrete numeric/date [min, max] range from file-footer zonemaps (`sampled` is true when inferred from file 0 of a
// multi-file glob rather than exact union across every file).
struct ZonemapRange {
	double min_val = 0.0;
	double max_val = 0.0;
	bool sampled = false;
};

// Filtered scan cardinality and column domain estimates derived from file-footer zonemaps (no data-page I/O).
struct ZonemapEstimate {
	bool used_zonemap = false;
	idx_t base_cardinality = 0;
	idx_t estimated_cardinality = 0;
	double row_retention = 1.0;
	// MIN_MAX distinct-count domains (exact for single-file/union scans; conservatively filtered for multi-file
	// samples).
	column_binding_map_t<idx_t> column_domains;
	// Discrete [min, max] ranges for join-class overlap domain tightening.
	column_binding_map_t<ZonemapRange> column_ranges;
};

// Evaluates table filters on `get` plus optional enclosing single-table filter expressions against file-footer
// statistics (numeric/temporal ranges, BETWEEN, IN, OR, IS [NOT] NULL, and string zonemaps).
ZonemapEstimate EstimateParquetZonemapScan(ClientContext &context, const LogicalGet &get,
                                           const vector<const Expression *> &extra_filters = {});

// Refines estimated cardinalities on file scans and directly enclosing filters/projections across a logical plan so
// physical planning, DP distribution selection, and runtime-filter costing see accurate zonemap-filtered row counts.
void RefineLogicalPlanCardinalities(ClientContext &context, LogicalOperator &root);

} // namespace duckskein
} // namespace duckdb
