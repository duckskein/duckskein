#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/execution/physical_operator.hpp"

namespace duckdb {
class FileSystem;
class PhysicalCopyToFile;

namespace duckskein {

// Whether every Worker can write its share of the rows to files of its own. If not, the Coordinator writes all rows.
bool CanSplitCopy(const PhysicalCopyToFile &copy);

// Deletes the files that a failed COPY has written. If the statement has created `new_directory` for them, it goes with
// its partitions, unless other nodes still have files there, which do the same when they have stopped. The empty
// partitions of an older directory can belong to somebody else. The statement has its error already, so whatever cannot
// be deleted stays.
void DeleteCopiedFiles(FileSystem &fs, const vector<string> &files, const string &new_directory);

// Stands on the Coordinator above a COPY that the Workers run. Prepares the directory before they start, and adds up
// the rows and files that they report.
class DistributedCopy : public PhysicalOperator {
public:
	static constexpr const PhysicalOperatorType TYPE = PhysicalOperatorType::EXTENSION;
	// What each Worker reports: the number of rows, and the files
	static vector<LogicalType> ReportTypes();

	DistributedCopy(PhysicalPlan &plan, const PhysicalCopyToFile &copy);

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
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

private:
	const string directory;
	const CopyOverwriteMode overwrite_mode;
};

} // namespace duckskein
} // namespace duckdb
