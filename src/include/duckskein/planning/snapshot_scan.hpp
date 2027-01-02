#pragma once

#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/multi_file/multi_file_data.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_options.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/open_file_info.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckskein/planning/scan_files.hpp"

namespace duckdb {
class ClientContext;
class DatabaseInstance;
class ExtensionLoader;
class PhysicalTableScan;
struct DynamicFilterData;

namespace duckskein {

// Maximum total frozen positional delete offsets permitted in a single distributed snapshot scan.
constexpr idx_t MAX_FROZEN_DELETED_ROWS = 262144;

// Parquet's built-in file_row_group_number virtual column ID (ParquetReader::COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER).
constexpr column_t COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER = UINT64_C(9223372036854775820);

// Per-file snapshot metadata captured on the Coordinator so Workers can read lakehouse Parquet files without a catalog.
struct SnapshotFileEntry {
	OpenFileInfo file;
	// Strictly increasing row offsets within `file` that must be skipped during scanning.
	vector<idx_t> deleted_rows;
	// Per-file constant column overrides keyed by position in `PhysicalTableScan::column_ids`.
	vector<pair<idx_t, Value>> constant_columns;
	// Lazily populated cumulative row offsets per row group (`size() == row_group_count + 1`) for boundary files that
	// SplitScanFiles splits across Workers; used to slice `deleted_rows` per assigned row-group range.
	vector<idx_t> row_group_offsets;
};

// Stateless snapshot of a custom MultiFileReader scan over Parquet files, ready to split across Workers.
struct FrozenSnapshotScan {
	BoundTableFunction function;
	vector<SnapshotFileEntry> entries;
	vector<ScanFile> files;
	// Maps resolved file path to its index in `entries` and `files`.
	unordered_map<string, idx_t> path_to_entry;
	MultiFileOptions file_options;
	MultiFileReaderBindData reader_bind;
	vector<MultiFileColumnDefinition> columns;
	vector<LogicalType> types;
	vector<Identifier> names;
	virtual_column_map_t virtual_columns;
	vector<string> table_columns;
	named_argument_map_t named_parameters;
	bool multi_file_scan = false;
	bool has_volatile_expression = false;
};

// Registers the internal `duckskein_snapshot_scan` table function used to run frozen lakehouse scans on Workers.
void RegisterSnapshotScan(ExtensionLoader &loader);

// Lazily registers `duckskein_snapshot_scan` if `parquet_scan` was loaded after `duckskein`.
bool EnsureSnapshotScanRegistered(DatabaseInstance &db);

// Validates a decoded PhysicalTableScan when it references `duckskein_snapshot_scan` (column_ids and projection_ids
// bounds against the deserialized MultiFileBindData). Throws SerializationException on invalid plans.
void ValidateDecodedSnapshotScan(ClientContext &context, const PhysicalTableScan &scan);

// Validates all MultiFileColumnDefinition::default_expression trees across all schema containers of a non-snapshot
// multi-file PhysicalTableScan under the strict wire-default allowlist and per-container intermediate-chunk budget.
// Used identically on Coordinator (PlaceFileScan) and Worker (DecodePlan). Throws SerializationException on failure.
void ValidateMultiFileScanDefaultExpressions(ClientContext &context, const PhysicalTableScan &scan);

// Returns true iff `type` is one of the six comparison operators supported by DynamicFilterData.
bool IsSupportedDynamicFilterComparison(ExpressionType type);

// Returns true iff a DynamicFilterData constant of type `const_type` is compatible with a sort-key or scan
// expression of type `value_type`. Before initialization, TopN seeds SQLNULL filters with INTEGER and aliased
// types (including JSON) with the unaliased base type; once initialized, exact LogicalType equality is required.
bool IsCompatibleDynamicFilterConstantType(const LogicalType &const_type, const LogicalType &value_type,
                                           bool initialized);

// Validates that a deserialized LogicalType is concrete, well-formed, and within nesting/array bounds.
// Throws SerializationException on malformed wire types.
void ValidateSnapshotType(const LogicalType &type, idx_t depth = 0);
// Validates that a deserialized Value matches its declared LogicalType and satisfies wire invariants.
void ValidateSnapshotValue(const Value &value, idx_t depth = 0);

// Validates that built-in virtual column IDs carry their canonical DuckDB LogicalType. Multi-file/Parquet IDs
// (starting at VIRTUAL_COLUMN_START) are checked when `multi_file` is true. Throws SerializationException on mismatch.
void ValidateCanonicalVirtualColumnType(column_t col_id, const LogicalType &type, bool multi_file = true);

// Validates a DynamicFilterData's comparison operator, constant type/value, and compatibility with `value_type`.
// Throws SerializationException on invalid or mismatched filter state.
void ValidateDynamicFilterData(const DynamicFilterData &filter_data, const LogicalType &value_type, idx_t depth = 0);

// Attempts to flatten a custom MultiFileReader scan (e.g. DuckLake, Iceberg, Delta) into a stateless Parquet snapshot.
// Returns false and populates `obstacle` if the scan requires catalog-dependent transforms or non-Parquet readers.
bool TryFreezeSnapshotScan(ClientContext &context, const PhysicalTableScan &scan, FrozenSnapshotScan &result,
                           string &obstacle);

// Lazily counts row groups for a boundary file of `frozen` that SplitScanFiles needs to split across Workers, and
// caches its cumulative row-group row offsets for delete slicing.
idx_t CountSnapshotFileRowGroups(ClientContext &context, FrozenSnapshotScan &frozen, const OpenFileInfo &file);

// Builds Worker-side `MultiFileBindData` for a single participant's slice of `frozen`.
unique_ptr<FunctionData> MakeSnapshotBindData(const FrozenSnapshotScan &frozen,
                                              const shared_ptr<MultiFileList> &part_files);

} // namespace duckskein
} // namespace duckdb
