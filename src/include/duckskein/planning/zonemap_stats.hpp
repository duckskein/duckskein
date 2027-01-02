#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/planner/column_binding_map.hpp"

namespace duckdb {
class ClientContext;
class Expression;
class LogicalGet;
class LogicalOperator;
class PhysicalTableScan;

namespace duckskein {

// Per-file cache mapping file path -> (lowercased Parquet root column name -> avg uncompressed bytes per row).
using ParquetWidthCache = unordered_map<string, unordered_map<string, double>>;

// Discrete numeric/date [min, max] range from file-footer zonemaps (`sampled` is true when inferred from a
// multi-file sample rather than exact union across every file).
struct ZonemapRange {
	double min_val = 0.0;
	double max_val = 0.0;
	bool sampled = false;
};

// Filtered scan cardinality, column domain, width, and low-cardinality estimates derived from file-footer metadata.
struct ZonemapEstimate {
	bool used_zonemap = false;
	idx_t base_cardinality = 0;
	idx_t estimated_cardinality = 0;
	double row_retention = 1.0;
	// MIN_MAX distinct-count domains (exact when all files are covered; filtered for shifting multi-file samples).
	column_binding_map_t<idx_t> column_domains;
	// Discrete [min, max] ranges for join-class overlap domain tightening (omitted when sampled ranges shift).
	column_binding_map_t<ZonemapRange> column_ranges;
	// Parquet-measured average column widths (bytes/row) for variable-length columns, floored at EstimateValueBytes.
	column_binding_map_t<double> column_widths;
	// Columns with verified small distinct domain (<= LowCardinalityKeyThreshold) safe to guard against hash skew.
	column_binding_set_t low_cardinality_columns;
};

// Per-output-column byte widths and low-cardinality flags extracted from a physical file scan's footer metadata.
struct PhysicalScanColumnMetadata {
	vector<double> column_bytes;
	vector<bool> low_cardinality_columns;
};

// Evaluates table filters on `get` plus optional enclosing single-table filter expressions against file-footer
// statistics (numeric/temporal ranges, BETWEEN, IN, OR, IS [NOT] NULL, and string zonemaps). When `width_cache`
// is provided, variable-length Parquet column widths are also populated from footer column-chunk metadata.
ZonemapEstimate EstimateParquetZonemapScan(ClientContext &context, const LogicalGet &get,
                                           const vector<const Expression *> &extra_filters = {}, idx_t worker_count = 1,
                                           ParquetWidthCache *width_cache = nullptr);

// Extracts Parquet-measured column byte widths and verified low-cardinality key flags for a PhysicalTableScan.
PhysicalScanColumnMetadata InspectPhysicalScanColumnMetadata(ClientContext &context, const PhysicalTableScan &scan,
                                                             idx_t worker_count, ParquetWidthCache &width_cache);

// Refines estimated cardinalities on file scans and directly enclosing filters/projections across a logical plan so
// physical planning, DP distribution selection, and runtime-filter costing see accurate zonemap-filtered row counts.
void RefineLogicalPlanCardinalities(ClientContext &context, LogicalOperator &root);

} // namespace duckskein
} // namespace duckdb
