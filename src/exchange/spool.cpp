#include "duckskein/exchange/spool.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"

namespace duckdb {
namespace duckskein {

namespace {

// Large writes and reads are several times faster than one for each message, on object storage even more so.
constexpr idx_t BLOCK_BYTES = 1024ULL * 1024ULL;

// In front of each block: its size and its checksum. At the end of the file: 0 and the number of blocks.
constexpr idx_t HEADER_BYTES = 2 * sizeof(uint64_t);

// Upper bound on a single spool block: at most BLOCK_BYTES accumulated before the final message (up to one max chunk).
constexpr idx_t MAX_BLOCK_BYTES = BLOCK_BYTES + sizeof(uint64_t) + ChunkCodec::HEADER_BYTES + sizeof(uint8_t) +
                                  sizeof(uint32_t) + ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES;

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
	file->Sync();
	file->Close();
	file.reset();
	block = MemoryStream(nullptr, 0);
}

//===--------------------------------------------------------------------===//
// SpoolReader
//===--------------------------------------------------------------------===//

SpoolReader::SpoolReader(FileSystem &fs_p, string path_p) : fs(fs_p), path(std::move(path_p)) {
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
	if (!file) {
		file = fs.OpenFile(path, FileFlags::FILE_FLAGS_READ);
		const auto raw_size = fs.GetFileSize(*file);
		if (raw_size < 0) {
			ThrowDamaged();
		}
		file_size = NumericCast<idx_t>(raw_size);
	}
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
	if (size > MAX_BLOCK_BYTES || file_size - offset < size) {
		ThrowDamaged();
	}
	block = allocator.Allocate(size);
	Read(block.get(), size);
	return true;
}

optional_idx SpoolReader::ReadBlock(Allocator &allocator, AllocatedData &block) {
	idx_t number;
	uint64_t checksum;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (finished) {
			return optional_idx();
		}
		if (!ReadBlock(allocator, block, checksum)) {
			finished = true;
			file.reset();
			return optional_idx();
		}
		number = block_count++;
	}
	if (Checksum(block.get(), block.GetSize()) != checksum) {
		ThrowDamaged();
	}
	return number;
}

//===--------------------------------------------------------------------===//
// SpoolInput
//===--------------------------------------------------------------------===//

SpoolInput::SpoolInput(FileSystem &fs, Allocator &allocator_p, vector<string> paths,
                       shared_ptr<MetricsRegistry> metrics_p)
    : allocator(allocator_p), metrics(std::move(metrics_p)), files(paths.size()) {
	for (idx_t i = 0; i < files.size(); i++) {
		files[i].reader = make_uniq<SpoolReader>(fs, std::move(paths[i]));
	}
}

bool SpoolInput::SelectFile(Position &position) {
	// The batch index of a thread must not become smaller, so it never goes back. A file that nobody reads is always
	// selected before the files behind it.
	optional_idx selected;
	std::lock_guard<std::mutex> guard(lock);
	for (idx_t i = position.file.IsValid() ? position.file.GetIndex() + 1 : 0; i < files.size(); i++) {
		if (!selected.IsValid() || files[i].thread_count < files[selected.GetIndex()].thread_count) {
			selected = i;
		}
	}
	if (!selected.IsValid()) {
		return false;
	}
	files[selected.GetIndex()].thread_count++;
	position.file = selected;
	return true;
}

bool SpoolInput::ReadBlock(Position &position) {
	for (bool selected = position.file.IsValid() || SelectFile(position); selected; selected = SelectFile(position)) {
		const auto file = position.file.GetIndex();
		const auto number = files[file].reader->ReadBlock(allocator, position.block);
		if (number.IsValid()) {
			position.batch_index = Exchange::GetBatchIndex(file, files.size(), number.GetIndex());
			return true;
		}
	}
	return false;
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
	if (metrics) {
		metrics->AddExchangeBytesReceived(size);
	}
	position.offset += sizeof(uint64_t) + size;
	return true;
}

} // namespace duckskein
} // namespace duckdb
