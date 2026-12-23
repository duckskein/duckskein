#include "duckskein/exchange/spool.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/exchange/chunk_codec.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// Large writes and reads are several times faster than one for each message, on object storage even more so.
constexpr idx_t BLOCK_BYTES = 1024ULL * 1024ULL;

// In front of each block: its size and its checksum. At the end of the file: 0 and the number of blocks.
constexpr idx_t HEADER_BYTES = 2 * sizeof(uint64_t);

} // namespace

string Spool::QueryDirectory(FileSystem &fs, const string &uri, const string &query_id) {
	return fs.JoinPath(uri, query_id);
}

string Spool::FilePath(FileSystem &fs, const string &query_directory, idx_t exchange, idx_t producer, idx_t consumer) {
	return fs.JoinPath(query_directory,
	                   StringUtil::Format("exchange_%llu_from_%llu_to_%llu", exchange, producer, consumer));
}

//===--------------------------------------------------------------------===//
// SpoolWriter
//===--------------------------------------------------------------------===//

SpoolWriter::SpoolWriter(FileSystem &fs_p, Allocator &allocator, string path_p)
    : fs(fs_p), path(std::move(path_p)), block(allocator) {
	// room for the header
	block.Write<uint64_t>(0);
	block.Write<uint64_t>(0);
}

void SpoolWriter::WriteBlock() {
	if (!file) {
		file = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
	}
	const auto size = block.GetPosition() - HEADER_BYTES;
	Store<uint64_t>(size, block.GetData());
	Store<uint64_t>(size == 0 ? block_count : Checksum(block.GetData() + HEADER_BYTES, size),
	                block.GetData() + sizeof(uint64_t));
	file->Write(QueryContext(), block.GetData(), block.GetPosition());
	block.SetPosition(HEADER_BYTES);
	block_count++;
}

void SpoolWriter::Append(const MemoryStream &message) {
	std::lock_guard<std::mutex> guard(lock);
	block.Write<uint64_t>(message.GetPosition());
	block.WriteData(message.GetData(), message.GetPosition());
	if (block.GetPosition() >= BLOCK_BYTES) {
		WriteBlock();
	}
}

void SpoolWriter::Finish() {
	std::lock_guard<std::mutex> guard(lock);
	if (block.GetPosition() > HEADER_BYTES) {
		WriteBlock();
	}
	WriteBlock();
	file->Close();
}

//===--------------------------------------------------------------------===//
// SpoolReader
//===--------------------------------------------------------------------===//

SpoolReader::SpoolReader(FileSystem &fs, const string &path_p)
    : path(path_p), file(fs.OpenFile(path, FileFlags::FILE_FLAGS_READ)), file_size(file->GetFileSize()) {
}

void SpoolReader::ThrowDamaged() const {
	ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FILE_DAMAGED",
	                    "the exchange file '" + path + "' is not complete");
}

void SpoolReader::Read(data_ptr_t target, idx_t size) {
	file->Read(QueryContext(), target, size, offset);
	offset += size;
}

bool SpoolReader::ReadBlock(Allocator &allocator, AllocatedData &block, uint64_t &checksum) {
	if (file_size - offset < HEADER_BYTES) {
		ThrowDamaged();
	}
	data_t header[HEADER_BYTES];
	Read(header, HEADER_BYTES);
	const auto size = Load<uint64_t>(header);
	checksum = Load<uint64_t>(header + sizeof(uint64_t));
	if (size == 0) {
		if (checksum != block_count || offset != file_size) {
			ThrowDamaged();
		}
		return false;
	}
	if (file_size - offset < size) {
		ThrowDamaged();
	}
	block = allocator.Allocate(size);
	Read(block.get(), size);
	block_count++;
	return true;
}

//===--------------------------------------------------------------------===//
// SpoolInput
//===--------------------------------------------------------------------===//

SpoolInput::SpoolInput(FileSystem &fs_p, Allocator &allocator_p, vector<string> paths_p)
    : fs(fs_p), allocator(allocator_p), paths(std::move(paths_p)) {
}

bool SpoolInput::ReadBlock(Position &position) {
	shared_ptr<const SpoolReader> source;
	uint64_t checksum;
	{
		std::lock_guard<std::mutex> guard(lock);
		while (!file || !file->ReadBlock(allocator, position.block, checksum)) {
			file.reset();
			if (next_file == paths.size()) {
				return false;
			}
			file = make_shared_ptr<SpoolReader>(fs, paths[next_file++]);
		}
		source = file;
		position.sequence = next_sequence++;
	}
	if (Checksum(position.block.get(), position.block.GetSize()) != checksum) {
		source->ThrowDamaged();
	}
	return true;
}

bool SpoolInput::Read(Position &position, const vector<LogicalType> &types, DataChunk &rows) {
	if (position.offset == position.block.GetSize()) {
		position.block.Reset();
		position.offset = 0;
		if (!ReadBlock(position)) {
			return false;
		}
	}
	const auto remaining = position.block.GetSize() - position.offset;
	if (remaining < sizeof(uint64_t)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FILE_DAMAGED",
		                    "a message header in an exchange file is truncated");
	}
	const auto message = position.block.get() + position.offset;
	const auto size = Load<uint64_t>(message);
	if (size > remaining - sizeof(uint64_t)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "SPOOL_FILE_DAMAGED",
		                    "a message in an exchange file exceeds the block size");
	}
	ChunkCodec::DecodeRows(message + sizeof(uint64_t), size, types, rows, allocator);
	position.offset += sizeof(uint64_t) + size;
	return true;
}

} // namespace duckskein
} // namespace duckdb
