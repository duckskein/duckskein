#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include <mutex>

namespace duckdb {
namespace duckskein {

class MetricsRegistry;

// Exchanges can go through files on storage that all Workers share. Each producer writes one file per consumer. The
// consumers read them once all producers have finished.
//
// A file is a list of blocks, each behind its size and checksum. The size 0 marks the end. It is followed by the number
// of blocks, so that a file that was cut off cannot be mistaken for a complete one. A block is a list of messages (see
// ChunkCodec), each behind its size.
struct Spool {
	static string QueryDirectory(FileSystem &fs, const string &uri, const string &query_id);
	static string FilePath(FileSystem &fs, const string &query_directory, idx_t exchange, idx_t producer,
	                       idx_t consumer);
};

class SpoolWriter {
public:
	// Creates the file when it writes to it for the first time. A stage may start long after the query.
	SpoolWriter(FileSystem &fs, Allocator &allocator, string path);

	// Can be called by several threads at once.
	void Append(const MemoryStream &message);
	void Finish();

private:
	// Must hold the lock.
	void WriteBlock();

	FileSystem &fs;
	const string path;
	std::mutex lock;
	unique_ptr<FileHandle> file;
	MemoryStream block;
	uint64_t block_count = 0;
};

// Several threads can read a file at once. Each block goes to one of them.
class SpoolReader {
public:
	// Opens the file when somebody reads it for the first time.
	SpoolReader(FileSystem &fs, string path);

	// Returns the number of the block in the file, or nothing at the end of the file.
	optional_idx ReadBlock(Allocator &allocator, AllocatedData &block);

private:
	// Returns false at the end of the file. Must hold the lock.
	bool ReadBlock(Allocator &allocator, AllocatedData &block, uint64_t &checksum);
	void Read(data_ptr_t target, idx_t size);
	[[noreturn]] void ThrowDamaged() const;

	FileSystem &fs;
	const string path;
	std::mutex lock;
	unique_ptr<FileHandle> file;
	bool finished = false;
	idx_t file_size = 0;
	idx_t offset = 0;
	uint64_t block_count = 0;
};

// Reads the files of all producers of an exchange. Threads read different files at once as long as there are enough,
// and otherwise share them.
class SpoolInput {
public:
	// Where a thread is
	struct Position {
		optional_idx file;
		AllocatedData block;
		idx_t offset = 0;
		// See ExchangeReader. No other thread gets the same block.
		idx_t batch_index = 0;
	};

	SpoolInput(FileSystem &fs, Allocator &allocator, vector<string> paths,
	           shared_ptr<MetricsRegistry> metrics = nullptr);

	// Returns false when nothing is left.
	bool Read(Position &position, const vector<LogicalType> &types, DataChunk &rows);

private:
	struct File {
		unique_ptr<SpoolReader> reader;
		idx_t thread_count = 0;
	};

	// Both return false when nothing is left.
	bool ReadBlock(Position &position);
	bool SelectFile(Position &position);

	Allocator &allocator;
	const shared_ptr<MetricsRegistry> metrics;
	std::mutex lock;
	vector<File> files;
};

} // namespace duckskein
} // namespace duckdb
