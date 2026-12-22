#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include <mutex>

namespace duckdb {
namespace duckskein {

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

class SpoolReader {
public:
	SpoolReader(FileSystem &fs, const string &path);

	// Reads the next block, but does not verify its checksum. Returns false at the end of the file.
	bool ReadBlock(Allocator &allocator, AllocatedData &block, uint64_t &checksum);
	[[noreturn]] void ThrowDamaged() const;

private:
	void Read(data_ptr_t target, idx_t size);

	const string path;
	unique_ptr<FileHandle> file;
	const idx_t file_size;
	idx_t offset = 0;
	uint64_t block_count = 0;
};

// Reads the files of all producers of an exchange, one after the other. Threads share the files, and every row goes to
// one of them.
class SpoolInput {
public:
	// Where a thread is
	struct Position {
		AllocatedData block;
		idx_t offset = 0;
		// The number of the block among those of all files. No other thread gets the same block.
		idx_t sequence = 0;
	};

	// Opens a file when it is the next one to read.
	SpoolInput(FileSystem &fs, Allocator &allocator, vector<string> paths);

	// Returns false when nothing is left.
	bool Read(Position &position, const vector<LogicalType> &types, DataChunk &rows);

private:
	// Returns false when nothing is left.
	bool ReadBlock(Position &position);

	FileSystem &fs;
	Allocator &allocator;
	const vector<string> paths;
	std::mutex lock;
	shared_ptr<SpoolReader> file;
	idx_t next_file = 0;
	idx_t next_sequence = 0;
};

} // namespace duckskein
} // namespace duckdb
