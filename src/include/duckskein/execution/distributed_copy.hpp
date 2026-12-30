#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/filename_pattern.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckskein/planning/snapshot_scan.hpp"

namespace duckdb {
class FileSystem;
class PhysicalCopyToFile;
class PhysicalTableScan;

namespace duckskein {

struct DistributedPlan;

// Whether every Worker can write its share of the rows to files of its own. If not, the Coordinator writes all rows.
bool CanSplitCopy(const PhysicalCopyToFile &copy);

// Whether a PhysicalCopyToFile (or a vetted lakehouse subclass with base Sink/Finalize/GetData semantics) can be
// mirrored into a plain PhysicalCopyToFile for Worker-side execution without altering Core's exact-type codec.
bool IsSupportedCopyOperator(const PhysicalCopyToFile &copy);

// Whether `copy` is a deferred lakehouse CTAS copy operator whose catalog table creation, target directory, and
// per-table credentials are materialized at execution start inside GetGlobalSinkState().
bool IsDeferredCopy(const PhysicalCopyToFile &copy);

// Unified splittability predicate shared by PhysicalDPPlanner and Fragmenter::PlaceCopy.
bool CanDistributeCopy(ClientContext &context, const PhysicalCopyToFile &copy);

// Returns the child output column indices to hash-partition by so each output partition lands on a single Worker
// (preventing W*P small-file explosion and enabling exact per-partition sorting), or empty if alignment should be
// skipped (unpartitioned copy, partition_path_expression handled separately, or narrow constant/boolean-only keys
// without sort order).
vector<idx_t> GetCopyPartitionAlignmentColumns(const PhysicalCopyToFile &copy, const PhysicalOperator &child);

// Clones `copy.partition_path_expression` and remaps its BoundReferenceExpression indices from partition-column order
// (`0..partition_columns.size()-1`) to `child`'s output column indices, so Workers hash-repartition by the computed
// relative directory and preserve cross-partition collision detection. Returns nullptr if any reference is out of
// range.
unique_ptr<Expression> RemapPartitionPathExpression(const PhysicalCopyToFile &copy, const PhysicalOperator &child);

// Injects a query-unique `tag` into `pattern` (preserving literal prefixes/suffixes and UUIDv4/UUIDv7 segments) so
// failure cleanup and FILE_CREATED validation can identify files created by this statement without trusting arbitrary
// Worker-reported paths in shared table directories.
FilenamePattern TagCopyFilenamePattern(const FilenamePattern &pattern, const string &tag);

// Constructs a plain PhysicalCopyToFile inside `plan` mirroring all serializable options of `source` (excluding
// `bind_data`, which callers borrow safely during EncodePlan) and attaches `child` as its sole input.
PhysicalCopyToFile &MakePlainCopyToFile(PhysicalPlan &plan, const PhysicalCopyToFile &source, PhysicalOperator &child);

// Per-scan file split captured on the Coordinator so a deferred COPY stage can be encoded lazily after execution-time
// table creation populates the target path and final schema/field-ID bind data.
struct DeferredCopyScanBinding {
	reference<PhysicalTableScan> scan;
	vector<shared_ptr<MultiFileList>> lists;
	unique_ptr<FrozenSnapshotScan> frozen;
};

// Coordinator-only recipe for materializing a deferred COPY stage once the enclosing transaction begins execution.
struct DeferredCopyPlan {
	DeferredCopyPlan(uint32_t stage_id_p, idx_t copy_index_p, PhysicalCopyToFile &source_copy_p,
	                 PhysicalOperator &child_root_p, vector<idx_t> planned_partition_columns_p,
	                 bool planned_partition_output_p, CopyFunctionReturnType planned_return_type_p,
	                 unique_ptr<Expression> planned_partition_path_expression_p, bool reads_local_files_p,
	                 vector<DeferredCopyScanBinding> scan_bindings_p)
	    : stage_id(stage_id_p), copy_index(copy_index_p), source_copy(source_copy_p), child_root(child_root_p),
	      planned_partition_columns(std::move(planned_partition_columns_p)),
	      planned_partition_output(planned_partition_output_p), planned_return_type(planned_return_type_p),
	      planned_partition_path_expression(std::move(planned_partition_path_expression_p)),
	      reads_local_files(reads_local_files_p), scan_bindings(std::move(scan_bindings_p)) {
	}

	uint32_t stage_id = 0;
	idx_t copy_index = 0;
	reference<PhysicalCopyToFile> source_copy;
	reference<PhysicalOperator> child_root;
	vector<idx_t> planned_partition_columns;
	bool planned_partition_output = false;
	CopyFunctionReturnType planned_return_type = CopyFunctionReturnType::WRITTEN_FILE_STATISTICS;
	unique_ptr<Expression> planned_partition_path_expression;
	bool reads_local_files = false;
	vector<DeferredCopyScanBinding> scan_bindings;
};

// Deletes the files that a failed COPY has written. If the statement has created `new_directory` for them, it goes with
// its partitions, unless other nodes still have files there, which do the same when they have stopped. The empty
// partitions of an older directory can belong to somebody else. The statement has its error already, so whatever cannot
// be deleted stays.
void DeleteCopiedFiles(FileSystem &fs, const vector<string> &files, const string &new_directory);

// Stands on the Coordinator above a COPY that the Workers run. Prepares the directory before they start, gathers the
// rows/files/statistics that they report, and coordinates commit/cleanup with the enclosing statement and transaction.
class DistributedCopy : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;
	// What each Worker reports for count/file-list COPY modes: the number of rows, and the files.
	static vector<LogicalType> ReportTypes();

	DistributedCopy(PhysicalPlan &plan, const PhysicalCopyToFile &copy, string file_tag = string(),
	                optional_idx copy_index = optional_idx(), bool deferred = false);

	void SetPlan(shared_ptr<const DistributedPlan> plan_p) {
		distributed_plan = std::move(plan_p);
	}

	string GetName() const override {
		return "DISTRIBUTED_COPY_TO_FILE";
	}
	InsertionOrderPreservingMap<string> ParamsToString() const override;

	bool IsSink() const override {
		return true;
	}
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override;
	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override;
	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override;

	bool IsSource() const override {
		return true;
	}
	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override;
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

private:
	CopyFunctionReturnType EffectiveReturnType() const;
	const vector<Identifier> &EffectiveQueryNames() const;
	const vector<LogicalType> &EffectiveQueryTypes() const;

	const string directory;
	const CopyOverwriteMode overwrite_mode;
	const CopyFunctionReturnType return_type;
	const vector<Identifier> query_names;
	const vector<LogicalType> query_types;
	const string file_tag;
	const optional_idx copy_index;
	const bool deferred = false;
	const optional_ptr<const PhysicalCopyToFile> source_copy;
	shared_ptr<const DistributedPlan> distributed_plan;
};

} // namespace duckskein
} // namespace duckdb
