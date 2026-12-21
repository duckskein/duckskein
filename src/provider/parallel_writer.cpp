#include "duckskein/provider/parallel_writer.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckskein/error.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "mbedtls_wrapper.hpp"

#include <algorithm>
#include <cctype>
#include <utility>

namespace duckdb {
namespace duckskein {

namespace {

static constexpr idx_t FILE_HASH_BUFFER_BYTES = 65536ULL;
static constexpr idx_t MAX_RECEIPT_FILE_BYTES = 16ULL * 1024ULL * 1024ULL;

void AppendU32Le(string &buf, uint32_t value) {
	buf.push_back(static_cast<char>(value & 0xFFU));
	buf.push_back(static_cast<char>((value >> 8U) & 0xFFU));
	buf.push_back(static_cast<char>((value >> 16U) & 0xFFU));
	buf.push_back(static_cast<char>((value >> 24U) & 0xFFU));
}

void AppendU64Le(string &buf, uint64_t value) {
	for (idx_t i = 0; i < 8; i++) {
		buf.push_back(static_cast<char>((value >> (i * 8U)) & 0xFFU));
	}
}

void AppendLengthPrefixedString(string &buf, const string &value) {
	AppendU64Le(buf, static_cast<uint64_t>(value.size()));
	buf.append(value);
}

void AppendWrittenFileEntryCanonical(string &buf, const WrittenFileEntry &entry) {
	AppendU32Le(buf, entry.file_ordinal);
	AppendU32Le(buf, entry.worker_position);
	AppendLengthPrefixedString(buf, entry.file_path);
	AppendLengthPrefixedString(buf, entry.final_file_name);
	AppendU64Le(buf, entry.row_count);
	AppendU64Le(buf, entry.byte_size);
	AppendLengthPrefixedString(buf, entry.sha256_checksum);
}

bool ContainsNullByte(const string &value) {
	return value.find('\0') != string::npos;
}

// Normalizes separators to '/' while preserving any leading URI scheme ("scheme://"), and detects ".." traversal.
bool NormalizePathAndCheckTraversal(const string &raw_path, string &out_normalized) {
	if (raw_path.empty() || ContainsNullByte(raw_path)) {
		return false;
	}

	string converted = raw_path;
	for (char &ch : converted) {
		if (ch == '\\') {
			ch = '/';
		}
	}

	idx_t start = 0;
	string prefix;
	const auto scheme_pos = converted.find("://");
	if (scheme_pos != string::npos) {
		prefix = converted.substr(0, scheme_pos + 3);
		start = scheme_pos + 3;
	}

	string collapsed;
	collapsed.reserve(converted.size());
	collapsed.append(prefix);
	bool prev_slash = false;
	for (idx_t i = start; i < converted.size(); i++) {
		const char ch = converted[i];
		if (ch == '/') {
			if (!prev_slash) {
				collapsed.push_back('/');
				prev_slash = true;
			}
		} else {
			collapsed.push_back(ch);
			prev_slash = false;
		}
	}

	// Reject any ".." traversal segment in the path portion after any URI scheme.
	idx_t seg_start = prefix.size();
	while (seg_start <= collapsed.size()) {
		idx_t seg_end = collapsed.find('/', seg_start);
		if (seg_end == string::npos) {
			seg_end = collapsed.size();
		}
		if (seg_end - seg_start == 2 && collapsed[seg_start] == '.' && collapsed[seg_start + 1] == '.') {
			return false;
		}
		if (seg_end == collapsed.size()) {
			break;
		}
		seg_start = seg_end + 1;
	}

	out_normalized = std::move(collapsed);
	return true;
}

string TrimTrailingSlashes(string normalized) {
	const auto scheme_pos = normalized.find("://");
	const idx_t min_len = (scheme_pos != string::npos) ? (scheme_pos + 3) : 1;
	while (normalized.size() > min_len && normalized.back() == '/') {
		normalized.pop_back();
	}
	return normalized;
}

bool IsSafeSingleFileName(const string &name) {
	if (name.empty() || ContainsNullByte(name)) {
		return false;
	}
	if (name == "." || name == "..") {
		return false;
	}
	if (name.find('/') != string::npos || name.find('\\') != string::npos || name.find("..") != string::npos) {
		return false;
	}
	return true;
}

void ValidateWriteRequestIdForPath(const string &write_request_id) {
	if (!IsSafeSingleFileName(write_request_id)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WRITE_REQUEST_ID",
		                    "write_request_id must be a non-empty path-safe identifier");
	}
}

void AddCheckedU64(uint64_t &accumulator, uint64_t delta, const char *sub_code, const char *label) {
	if (delta > NumericLimits<uint64_t>::Maximum() - accumulator) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, sub_code,
		                    string("Integer overflow while summing ") + label + " across write manifests");
	}
	accumulator += delta;
}

string JsonEscape(const string &input) {
	string out;
	out.reserve(input.size() + 8);
	for (unsigned char ch : input) {
		switch (ch) {
		case '"':
			out.append("\\\"");
			break;
		case '\\':
			out.append("\\\\");
			break;
		case '\b':
			out.append("\\b");
			break;
		case '\f':
			out.append("\\f");
			break;
		case '\n':
			out.append("\\n");
			break;
		case '\r':
			out.append("\\r");
			break;
		case '\t':
			out.append("\\t");
			break;
		default:
			if (ch < 0x20U) {
				out.append(StringUtil::Format("\\u%04x", static_cast<unsigned int>(ch)));
			} else {
				out.push_back(static_cast<char>(ch));
			}
			break;
		}
	}
	return out;
}

string FormatWrittenFilesJsonArray(const vector<WrittenFileEntry> &files) {
	string out = "[";
	for (idx_t i = 0; i < files.size(); i++) {
		if (i > 0) {
			out.append(",");
		}
		const auto &f = files[i];
		out.append("{\"file_ordinal\":");
		out.append(std::to_string(f.file_ordinal));
		out.append(",\"worker_position\":");
		out.append(std::to_string(f.worker_position));
		out.append(",\"file_path\":\"");
		out.append(JsonEscape(f.file_path));
		out.append("\",\"final_file_name\":\"");
		out.append(JsonEscape(f.final_file_name));
		out.append("\",\"row_count\":");
		out.append(std::to_string(f.row_count));
		out.append(",\"byte_size\":");
		out.append(std::to_string(f.byte_size));
		out.append(",\"sha256_checksum\":\"");
		out.append(JsonEscape(f.sha256_checksum));
		out.append("\"}");
	}
	out.append("]");
	return out;
}

string FormatDirectoryReceiptJson(const string &write_request_id, const string &target,
                                  const ValidatedWriteSet &write_set) {
	string out;
	out.reserve(512);
	out.append("{\"write_request_id\":\"");
	out.append(JsonEscape(write_request_id));
	out.append("\",\"target\":\"");
	out.append(JsonEscape(target));
	out.append("\",\"outcome\":\"COMMITTED\",\"content_id\":\"");
	out.append(JsonEscape(write_set.content_id));
	out.append("\",\"affected_rows\":");
	out.append(std::to_string(write_set.total_rows));
	out.append(",\"committed_files\":");
	out.append(std::to_string(write_set.files.size()));
	out.append(",\"committed_bytes\":");
	out.append(std::to_string(write_set.total_bytes));
	out.append(",\"files\":");
	out.append(FormatWrittenFilesJsonArray(write_set.files));
	out.append("}\n");
	return out;
}

string FormatLakehouseSnapshotJson(const string &table_identifier, const LakehouseSnapshot &snap) {
	string out;
	out.reserve(512);
	out.append("{\"table_identifier\":\"");
	out.append(JsonEscape(table_identifier));
	out.append("\",\"version\":");
	out.append(std::to_string(snap.version));
	out.append(",\"write_request_id\":\"");
	out.append(JsonEscape(snap.write_request_id));
	out.append("\",\"outcome\":\"COMMITTED\",\"content_id\":\"");
	out.append(JsonEscape(snap.content_id));
	out.append("\",\"total_rows\":");
	out.append(std::to_string(snap.total_rows));
	out.append(",\"total_bytes\":");
	out.append(std::to_string(snap.total_bytes));
	out.append(",\"added_files\":");
	out.append(FormatWrittenFilesJsonArray(snap.added_files));
	out.append("}\n");
	return out;
}

// Writes content via a sibling ".tmp" file + fsync + atomic MoveFile so readers never observe partial receipts.
void WriteFileAtomically(FileSystem &fs, const string &target_path, string content) {
	const string tmp_path = target_path + ".tmp";
	try {
		{
			auto handle = fs.OpenFile(tmp_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW);
			idx_t offset = 0;
			while (offset < content.size()) {
				const int64_t written =
				    handle->Write(content.data() + offset, static_cast<idx_t>(content.size() - offset));
				if (written <= 0) {
					ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RECEIPT_WRITE_FAILED",
					                    "Short write while writing atomic metadata file '" + tmp_path + "'");
				}
				offset += static_cast<idx_t>(written);
			}
			handle->Sync();
			handle->Close();
		}
		fs.MoveFile(tmp_path, target_path);
	} catch (...) {
		try {
			fs.TryRemoveFile(tmp_path);
		} catch (...) {
		}
		throw;
	}
}

string ReadSmallTextFile(FileSystem &fs, const string &file_path) {
	auto handle = fs.OpenFile(file_path, FileFlags::FILE_FLAGS_READ);
	string out;
	vector<data_t> buffer(FILE_HASH_BUFFER_BYTES);
	while (true) {
		const int64_t n = handle->Read(buffer.data(), FILE_HASH_BUFFER_BYTES);
		if (n < 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RECEIPT_READ_FAILED",
			                    "Failed to read receipt file '" + file_path + "'");
		}
		if (n == 0) {
			break;
		}
		if (out.size() + static_cast<idx_t>(n) > MAX_RECEIPT_FILE_BYTES) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RECEIPT_TOO_LARGE",
			                    "Receipt file '" + file_path + "' exceeds maximum supported size");
		}
		out.append(reinterpret_cast<const char *>(buffer.data()), static_cast<idx_t>(n));
	}
	return out;
}

bool ExtractJsonStringField(const string &json, const string &field_name, string &out_value) {
	const string needle = "\"" + field_name + "\":\"";
	const auto pos = json.find(needle);
	if (pos == string::npos) {
		return false;
	}
	idx_t idx = pos + needle.size();
	string value;
	while (idx < json.size()) {
		const char ch = json[idx++];
		if (ch == '\\' && idx < json.size()) {
			value.push_back(json[idx++]);
			continue;
		}
		if (ch == '"') {
			out_value = std::move(value);
			return true;
		}
		value.push_back(ch);
	}
	return false;
}

bool ExtractJsonU64Field(const string &json, const string &field_name, uint64_t &out_value) {
	const string needle = "\"" + field_name + "\":";
	const auto pos = json.find(needle);
	if (pos == string::npos) {
		return false;
	}
	idx_t idx = pos + needle.size();
	if (idx >= json.size() || !std::isdigit(static_cast<unsigned char>(json[idx]))) {
		return false;
	}
	uint64_t parsed = 0;
	while (idx < json.size() && std::isdigit(static_cast<unsigned char>(json[idx]))) {
		const uint64_t digit = static_cast<uint64_t>(json[idx] - '0');
		if (parsed > (NumericLimits<uint64_t>::Maximum() - digit) / 10ULL) {
			return false;
		}
		parsed = parsed * 10ULL + digit;
		idx++;
	}
	out_value = parsed;
	return true;
}

void TryRemoveEmptyParentStagingDir(FileSystem &fs, const string &staging_dir) {
	string normalized;
	if (!NormalizePathAndCheckTraversal(staging_dir, normalized)) {
		return;
	}
	normalized = TrimTrailingSlashes(std::move(normalized));
	const auto slash = normalized.rfind('/');
	if (slash == string::npos || slash == 0) {
		return;
	}
	const string parent_dir = normalized.substr(0, slash);
	const auto parent_slash = parent_dir.rfind('/');
	const string parent_name = (parent_slash == string::npos) ? parent_dir : parent_dir.substr(parent_slash + 1);
	if (parent_name != ".duckskein_staging") {
		return;
	}
	try {
		fs.RemoveDirectoryExtended(parent_dir, {RemoveDirectoryMode::SINGLE});
	} catch (...) {
	}
}

string JoinDirectoryPath(const string &base, const string &child) {
	if (base == "/") {
		return "/" + child;
	}
	return base + "/" + child;
}

} // namespace

//===--------------------------------------------------------------------===//
// WorkerParquetShardWriter
//===--------------------------------------------------------------------===//

struct WorkerParquetShardWriter::Impl {
	// Destruction order matters: local_state -> exec_context -> thread_context -> global_state -> bind_data.
	CopyFunction copy_function;
	unique_ptr<FunctionData> bind_data;
	unique_ptr<GlobalFunctionData> global_state;
	unique_ptr<ThreadContext> thread_context;
	unique_ptr<ExecutionContext> exec_context;
	unique_ptr<LocalFunctionData> local_state;

	explicit Impl(CopyFunction copy_function_p) : copy_function(std::move(copy_function_p)) {
	}
};

WorkerParquetShardWriter::WorkerParquetShardWriter(ClientContext &context_p, ParquetShardWriteOptions options_p)
    : context(context_p), options(std::move(options_p)) {
	string normalized_staging;
	if (!NormalizePathAndCheckTraversal(options.staging_dir, normalized_staging)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_STAGING_DIR",
		                    "WorkerParquetShardWriter requires a non-empty traversal-free staging_dir");
	}
	options.staging_dir = TrimTrailingSlashes(std::move(normalized_staging));
	ValidateWriteRequestIdForPath(options.write_request_id);

	if (options.column_types.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_WRITE_SCHEMA",
		                    "WorkerParquetShardWriter requires at least one output column");
	}
	if (options.column_names.empty()) {
		options.column_names.reserve(options.column_types.size());
		for (idx_t i = 0; i < options.column_types.size(); i++) {
			options.column_names.push_back("col_" + std::to_string(i));
		}
	} else if (options.column_names.size() != options.column_types.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "SCHEMA_COLUMN_COUNT_MISMATCH",
		                    "column_names count (" + std::to_string(options.column_names.size()) +
		                        ") does not match column_types count (" + std::to_string(options.column_types.size()) +
		                        ")");
	} else {
		for (idx_t i = 0; i < options.column_names.size(); i++) {
			if (options.column_names[i].empty()) {
				options.column_names[i] = "col_" + std::to_string(i);
			}
		}
	}

	shard_file_name = StringUtil::Format("part_%u_0.parquet", options.worker_position);
	auto &fs = FileSystem::GetFileSystem(context);
	shard_file_path = fs.JoinPath(options.staging_dir, shard_file_name);
}

WorkerParquetShardWriter::~WorkerParquetShardWriter() {
	if (!finalized && !aborted && impl) {
		AbortAndCleanup();
	}
}

void WorkerParquetShardWriter::EnsureWriterInitialized() {
	if (initialized) {
		return;
	}

	auto &fs = FileSystem::GetFileSystem(context);
	fs.CreateDirectoriesRecursive(options.staging_dir);

	auto &db = DatabaseInstance::GetDatabase(context);
	auto &sys_catalog = Catalog::GetSystemCatalog(db);
	auto sys_tx = CatalogTransaction::GetSystemTransaction(db);
	auto &default_schema = sys_catalog.GetSchema(sys_tx, Identifier::DefaultSchema());
	auto entry = default_schema.GetEntry(sys_tx, CatalogType::COPY_FUNCTION_ENTRY, Identifier("parquet"));
	if (!entry && Catalog::TryAutoLoad(context, "parquet")) {
		entry = default_schema.GetEntry(sys_tx, CatalogType::COPY_FUNCTION_ENTRY, Identifier("parquet"));
	}
	if (!entry) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "PARQUET_COPY_FUNCTION_MISSING",
		                    "DuckDB built-in 'parquet' CopyFunction is not loaded");
	}
	auto copy_function = entry->Cast<CopyFunctionCatalogEntry>().function;
	if (!copy_function.copy_to_bind || !copy_function.copy_to_initialize_global ||
	    !copy_function.copy_to_initialize_local || !copy_function.copy_to_sink || !copy_function.copy_to_finalize) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "PARQUET_COPY_FUNCTION_INCOMPLETE",
		                    "DuckDB 'parquet' CopyFunction does not expose required streaming sink callbacks");
	}

	CopyInfo copy_info;
	copy_info.is_from = false;
	copy_info.format = "parquet";
	copy_info.is_format_auto_detected = false;
	copy_info.file_path = shard_file_path;
	if (!options.compression.empty()) {
		copy_info.options[Identifier("compression")] = {Value(options.compression)};
	}
	if (options.row_group_size > 0) {
		copy_info.options[Identifier("row_group_size")] = {Value::UBIGINT(options.row_group_size)};
	}

	CopyFunctionBindInput bind_input(copy_info, copy_function.function_info);
	bind_input.file_extension = "parquet";
	const vector<Identifier> column_identifiers = StringsToIdentifiers(options.column_names);

	auto new_impl = make_uniq<Impl>(std::move(copy_function));
	try {
		new_impl->bind_data =
		    new_impl->copy_function.copy_to_bind(context, bind_input, column_identifiers, options.column_types);
		new_impl->global_state =
		    new_impl->copy_function.copy_to_initialize_global(context, *new_impl->bind_data, shard_file_path);
		new_impl->thread_context = make_uniq<ThreadContext>(context);
		new_impl->exec_context = make_uniq<ExecutionContext>(context, *new_impl->thread_context, nullptr);
		new_impl->local_state =
		    new_impl->copy_function.copy_to_initialize_local(*new_impl->exec_context, *new_impl->bind_data);
	} catch (...) {
		new_impl.reset();
		try {
			fs.TryRemoveFile(shard_file_path);
		} catch (...) {
		}
		throw;
	}

	impl = std::move(new_impl);
	initialized = true;
}

void WorkerParquetShardWriter::AppendChunk(DataChunk &chunk) {
	if (finalized) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITER_ALREADY_FINALIZED",
		                    "Cannot append DataChunk after WorkerParquetShardWriter::FinalizeAndSeal()");
	}
	if (aborted) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITER_ALREADY_ABORTED",
		                    "Cannot append DataChunk after WorkerParquetShardWriter::AbortAndCleanup()");
	}
	if (chunk.ColumnCount() > 0 && chunk.ColumnCount() != options.column_types.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CHUNK_SCHEMA_MISMATCH",
		                    "DataChunk column count (" + std::to_string(chunk.ColumnCount()) +
		                        ") does not match Parquet writer schema (" +
		                        std::to_string(options.column_types.size()) + ")");
	}
	if (chunk.size() == 0) {
		return;
	}
	if (chunk.ColumnCount() != options.column_types.size()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CHUNK_SCHEMA_MISMATCH",
		                    "Non-empty DataChunk has incompatible column count");
	}
	for (idx_t col_idx = 0; col_idx < options.column_types.size(); col_idx++) {
		if (chunk.data[col_idx].GetType() != options.column_types[col_idx]) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "CHUNK_SCHEMA_MISMATCH",
			                    "DataChunk column " + std::to_string(col_idx) + " type '" +
			                        chunk.data[col_idx].GetType().ToString() + "' does not match expected type '" +
			                        options.column_types[col_idx].ToString() + "'");
		}
	}

	EnsureWriterInitialized();
	impl->copy_function.copy_to_sink(*impl->exec_context, *impl->bind_data, *impl->global_state, *impl->local_state,
	                                 chunk);
	rows_written += static_cast<uint64_t>(chunk.size());
}

TaskWriteManifest WorkerParquetShardWriter::FinalizeAndSeal() {
	if (finalized) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITER_ALREADY_FINALIZED",
		                    "WorkerParquetShardWriter::FinalizeAndSeal() has already been called");
	}
	if (aborted) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITER_ALREADY_ABORTED",
		                    "Cannot finalize WorkerParquetShardWriter after AbortAndCleanup()");
	}

	TaskWriteManifest manifest;
	manifest.write_request_id = options.write_request_id;
	manifest.worker_position = options.worker_position;
	manifest.staging_namespace = options.staging_dir;

	if (rows_written == 0 && !options.write_empty_file && !initialized) {
		finalized = true;
		manifest.total_rows = 0;
		manifest.total_bytes = 0;
		manifest.content_id = ComputeTaskManifestContentId(manifest);
		return manifest;
	}

	EnsureWriterInitialized();
	if (impl->copy_function.copy_to_combine) {
		impl->copy_function.copy_to_combine(*impl->exec_context, *impl->bind_data, *impl->global_state,
		                                    *impl->local_state);
	}
	impl->copy_function.copy_to_finalize(context, *impl->bind_data, *impl->global_state);

	// Destroy Impl before hashing so the Parquet writer closes and flushes the file handle completely.
	impl.reset();
	finalized = true;

	auto &fs = FileSystem::GetFileSystem(context);
	uint64_t byte_size = 0;
	{
		auto fh = fs.OpenFile(shard_file_path, FileFlags::FILE_FLAGS_READ);
		const int64_t raw_size = fh->GetFileSize();
		if (raw_size < 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "FILE_STAT_FAILED",
			                    "Unable to read byte size of finalized Parquet shard '" + shard_file_path + "'");
		}
		byte_size = static_cast<uint64_t>(raw_size);
	}
	const string sha256_hex = ComputeFileSha256Hex(fs, shard_file_path);

	WrittenFileEntry entry;
	entry.file_ordinal = 0;
	entry.worker_position = options.worker_position;
	entry.file_path = shard_file_path;
	entry.final_file_name = shard_file_name;
	entry.row_count = rows_written;
	entry.byte_size = byte_size;
	entry.sha256_checksum = sha256_hex;

	manifest.entries.push_back(std::move(entry));
	manifest.total_rows = rows_written;
	manifest.total_bytes = byte_size;
	manifest.content_id = ComputeTaskManifestContentId(manifest);
	return manifest;
}

void WorkerParquetShardWriter::AbortAndCleanup() {
	aborted = true;
	// Release Impl before removing the staging file so the underlying OS file handle is closed first.
	impl.reset();
	if (!shard_file_path.empty()) {
		try {
			FileSystem::GetFileSystem(context).TryRemoveFile(shard_file_path);
		} catch (...) {
		}
	}
}

//===--------------------------------------------------------------------===//
// Path Hygiene, Checksum, Manifest Integrity, and Write-Set Validation
//===--------------------------------------------------------------------===//

string ComputeFileSha256Hex(FileSystem &fs, const string &file_path) {
	if (file_path.empty() || ContainsNullByte(file_path)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_FILE_PATH",
		                    "file_path must be a non-empty valid path");
	}
	auto handle = fs.OpenFile(file_path, FileFlags::FILE_FLAGS_READ);
	duckdb_mbedtls::MbedTlsWrapper::SHA256State sha;
	vector<data_t> buffer(FILE_HASH_BUFFER_BYTES);
	while (true) {
		const int64_t bytes_read = handle->Read(buffer.data(), FILE_HASH_BUFFER_BYTES);
		if (bytes_read < 0) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "FILE_READ_FAILED",
			                    "Failed to read file '" + file_path + "' while computing SHA-256 checksum");
		}
		if (bytes_read == 0) {
			break;
		}
		sha.AddBytes(buffer.data(), static_cast<idx_t>(bytes_read));
	}
	char hex_out[duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT];
	sha.FinishHex(hex_out);
	return StringUtil::Lower(string(hex_out, duckdb_mbedtls::MbedTlsWrapper::SHA256_HASH_LENGTH_TEXT));
}

string ComputeTaskManifestContentId(const TaskWriteManifest &manifest) {
	string payload;
	payload.reserve(256 + manifest.entries.size() * 192);
	AppendLengthPrefixedString(payload, manifest.write_request_id);
	AppendU32Le(payload, manifest.worker_position);
	AppendLengthPrefixedString(payload, manifest.staging_namespace);
	AppendU64Le(payload, manifest.total_rows);
	AppendU64Le(payload, manifest.total_bytes);
	AppendU64Le(payload, static_cast<uint64_t>(manifest.entries.size()));
	for (const auto &entry : manifest.entries) {
		AppendWrittenFileEntryCanonical(payload, entry);
	}
	return ComputeSha256Hex("duckskein.task_write_manifest", payload);
}

bool IsPathStrictlyInsideNamespace(const string &file_path, const string &namespace_prefix) {
	string norm_file;
	string norm_ns;
	if (!NormalizePathAndCheckTraversal(file_path, norm_file) ||
	    !NormalizePathAndCheckTraversal(namespace_prefix, norm_ns)) {
		return false;
	}
	if (norm_file.back() == '/') {
		return false;
	}

	norm_ns = TrimTrailingSlashes(std::move(norm_ns));
	const string required_prefix = (norm_ns == "/") ? string("/") : (norm_ns + "/");
	if (norm_file.size() <= required_prefix.size()) {
		return false;
	}
	return StringUtil::StartsWith(norm_file, required_prefix);
}

ValidatedWriteSet ValidateAndSealWriteSet(const string &write_request_id, const string &target,
                                          const string &staging_namespace, uint32_t expected_worker_count,
                                          const vector<TaskWriteManifest> &manifests) {
	ValidateWriteRequestIdForPath(write_request_id);
	if (target.empty() || ContainsNullByte(target)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WRITE_TARGET",
		                    "target must be a non-empty string");
	}
	string norm_expected_ns;
	if (!NormalizePathAndCheckTraversal(staging_namespace, norm_expected_ns)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_STAGING_NAMESPACE",
		                    "staging_namespace must be a non-empty traversal-free path");
	}
	norm_expected_ns = TrimTrailingSlashes(std::move(norm_expected_ns));

	if (expected_worker_count == 0) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WORKER_COUNT",
		                    "expected_worker_count must be > 0");
	}
	if (manifests.size() != static_cast<idx_t>(expected_worker_count)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MANIFEST_COUNT_MISMATCH",
		                    "Expected " + std::to_string(expected_worker_count) + " task write manifests, received " +
		                        std::to_string(manifests.size()));
	}

	vector<bool> seen_workers(expected_worker_count, false);
	unordered_set<string> seen_file_paths;
	unordered_set<string> seen_final_names;
	vector<WrittenFileEntry> all_files;
	uint64_t grand_total_rows = 0;
	uint64_t grand_total_bytes = 0;

	for (const auto &manifest : manifests) {
		if (manifest.worker_position >= expected_worker_count) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WORKER_POSITION",
			                    "TaskWriteManifest worker_position " + std::to_string(manifest.worker_position) +
			                        " is out of range [0, " + std::to_string(expected_worker_count) + ")");
		}
		if (seen_workers[manifest.worker_position]) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_WORKER_MANIFEST",
			                    "Duplicate TaskWriteManifest received for worker_position " +
			                        std::to_string(manifest.worker_position));
		}
		seen_workers[manifest.worker_position] = true;

		if (manifest.write_request_id != write_request_id) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITE_REQUEST_ID_MISMATCH",
			                    "TaskWriteManifest write_request_id '" + manifest.write_request_id +
			                        "' does not match expected '" + write_request_id + "'");
		}
		string norm_manifest_ns;
		if (!NormalizePathAndCheckTraversal(manifest.staging_namespace, norm_manifest_ns) ||
		    TrimTrailingSlashes(std::move(norm_manifest_ns)) != norm_expected_ns) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "STAGING_NAMESPACE_MISMATCH",
			                    "TaskWriteManifest staging_namespace '" + manifest.staging_namespace +
			                        "' does not match expected '" + staging_namespace + "'");
		}
		const string recomputed_id = ComputeTaskManifestContentId(manifest);
		if (manifest.content_id.empty() || manifest.content_id != recomputed_id) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MANIFEST_CONTENT_ID_MISMATCH",
			                    "TaskWriteManifest content_id verification failed for worker_position " +
			                        std::to_string(manifest.worker_position));
		}

		uint64_t manifest_rows = 0;
		uint64_t manifest_bytes = 0;
		for (idx_t i = 0; i < manifest.entries.size(); i++) {
			if (all_files.size() >= MAX_WRITE_MANIFEST_FILES) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MANIFEST_FILE_LIMIT_EXCEEDED",
				                    "Distributed write-set exceeds maximum allowed file count (" +
				                        std::to_string(MAX_WRITE_MANIFEST_FILES) + ")");
			}
			const auto &entry = manifest.entries[i];
			if (entry.file_ordinal != static_cast<uint32_t>(i)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_FILE_ORDINAL",
				                    "WrittenFileEntry file_ordinal " + std::to_string(entry.file_ordinal) +
				                        " does not match contiguous ordinal " + std::to_string(i));
			}
			if (entry.worker_position != manifest.worker_position) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "ENTRY_WORKER_POSITION_MISMATCH",
				                    "WrittenFileEntry worker_position " + std::to_string(entry.worker_position) +
				                        " does not match manifest worker_position " +
				                        std::to_string(manifest.worker_position));
			}
			if (!IsPathStrictlyInsideNamespace(entry.file_path, staging_namespace)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "FILE_OUTSIDE_STAGING_NAMESPACE",
				                    "WrittenFileEntry path '" + entry.file_path +
				                        "' escapes authorized staging namespace '" + staging_namespace + "'");
			}
			if (!IsSafeSingleFileName(entry.final_file_name)) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_FINAL_FILE_NAME",
				                    "WrittenFileEntry final_file_name '" + entry.final_file_name + "' is not valid");
			}
			if (entry.sha256_checksum.empty()) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_FILE_CHECKSUM",
				                    "WrittenFileEntry '" + entry.final_file_name + "' is missing sha256_checksum");
			}

			string norm_entry_path;
			NormalizePathAndCheckTraversal(entry.file_path, norm_entry_path);
			if (!seen_file_paths.insert(norm_entry_path).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_STAGED_FILE_PATH",
				                    "Duplicate staged file path '" + entry.file_path + "' in write-set");
			}
			if (!seen_final_names.insert(entry.final_file_name).second) {
				ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "DUPLICATE_FINAL_FILE_NAME",
				                    "Duplicate final_file_name '" + entry.final_file_name + "' in write-set");
			}

			AddCheckedU64(manifest_rows, entry.row_count, "ROW_COUNT_OVERFLOW", "row_count");
			AddCheckedU64(manifest_bytes, entry.byte_size, "BYTE_SIZE_OVERFLOW", "byte_size");
			AddCheckedU64(grand_total_rows, entry.row_count, "ROW_COUNT_OVERFLOW", "row_count");
			AddCheckedU64(grand_total_bytes, entry.byte_size, "BYTE_SIZE_OVERFLOW", "byte_size");
			all_files.push_back(entry);
		}

		if (manifest_rows != manifest.total_rows || manifest_bytes != manifest.total_bytes) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MANIFEST_TOTALS_MISMATCH",
			                    "TaskWriteManifest totals do not equal the sum of its entries for worker_position " +
			                        std::to_string(manifest.worker_position));
		}
	}

	std::sort(all_files.begin(), all_files.end(), [](const WrittenFileEntry &a, const WrittenFileEntry &b) {
		if (a.worker_position != b.worker_position) {
			return a.worker_position < b.worker_position;
		}
		return a.file_ordinal < b.file_ordinal;
	});

	ValidatedWriteSet sealed;
	sealed.write_request_id = write_request_id;
	sealed.target = target;
	sealed.staging_namespace = norm_expected_ns;
	sealed.expected_worker_count = expected_worker_count;
	sealed.files = std::move(all_files);
	sealed.total_rows = grand_total_rows;
	sealed.total_bytes = grand_total_bytes;

	string canonical;
	canonical.reserve(256 + sealed.files.size() * 192);
	AppendLengthPrefixedString(canonical, sealed.write_request_id);
	AppendLengthPrefixedString(canonical, sealed.target);
	AppendLengthPrefixedString(canonical, sealed.staging_namespace);
	AppendU32Le(canonical, sealed.expected_worker_count);
	AppendU64Le(canonical, sealed.total_rows);
	AppendU64Le(canonical, sealed.total_bytes);
	AppendU64Le(canonical, static_cast<uint64_t>(sealed.files.size()));
	for (const auto &entry : sealed.files) {
		AppendWrittenFileEntryCanonical(canonical, entry);
	}
	sealed.content_id = ComputeSha256Hex("duckskein.validated_write_set", canonical);
	return sealed;
}

//===--------------------------------------------------------------------===//
// DirectoryParquetCommitAdapter
//===--------------------------------------------------------------------===//

DirectoryParquetCommitAdapter::DirectoryParquetCommitAdapter(CopyOverwriteMode overwrite_mode_p)
    : overwrite_mode(overwrite_mode_p) {
}

string DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(const string &raw_target) {
	string normalized;
	if (!NormalizePathAndCheckTraversal(raw_target, normalized)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WRITE_TARGET",
		                    "Directory target path must be non-empty and free of traversal segments");
	}
	return TrimTrailingSlashes(std::move(normalized));
}

string DirectoryParquetCommitAdapter::BuildStagingDirectory(const string &normalized_target,
                                                            const string &write_request_id) {
	const string norm = NormalizeDirectoryTarget(normalized_target);
	ValidateWriteRequestIdForPath(write_request_id);
	return JoinDirectoryPath(JoinDirectoryPath(norm, ".duckskein_staging"), write_request_id);
}

string DirectoryParquetCommitAdapter::BuildReceiptPath(const string &normalized_target,
                                                       const string &write_request_id) {
	const string norm = NormalizeDirectoryTarget(normalized_target);
	ValidateWriteRequestIdForPath(write_request_id);
	return JoinDirectoryPath(JoinDirectoryPath(norm, ".duckskein_receipts"), write_request_id + ".json");
}

string DirectoryParquetCommitAdapter::BeginWrite(FileSystem &fs, const string &write_request_id, const string &target) {
	const string norm_target = NormalizeDirectoryTarget(target);
	const string staging_dir = BuildStagingDirectory(norm_target, write_request_id);
	fs.CreateDirectoriesRecursive(staging_dir);
	return staging_dir;
}

ParallelWriteCommitResult DirectoryParquetCommitAdapter::Commit(FileSystem &fs, const string &write_request_id,
                                                                const string &target,
                                                                const ValidatedWriteSet &write_set) {
	const string norm_target = NormalizeDirectoryTarget(target);
	ValidateWriteRequestIdForPath(write_request_id);
	if (write_set.write_request_id != write_request_id) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITE_REQUEST_ID_MISMATCH",
		                    "ValidatedWriteSet write_request_id does not match Commit write_request_id");
	}

	const string receipt_path = BuildReceiptPath(norm_target, write_request_id);
	if (fs.FileExists(receipt_path)) {
		const string receipt_json = ReadSmallTextFile(fs, receipt_path);
		string existing_content_id;
		ParallelWriteCommitResult idempotent_res;
		idempotent_res.write_request_id = write_request_id;
		idempotent_res.target = norm_target;
		if (ExtractJsonStringField(receipt_json, "content_id", existing_content_id) &&
		    existing_content_id == write_set.content_id) {
			idempotent_res.outcome = WriteOutcomeState::COMMITTED;
			idempotent_res.affected_rows = write_set.total_rows;
			idempotent_res.committed_files = static_cast<uint64_t>(write_set.files.size());
			idempotent_res.committed_bytes = write_set.total_bytes;
			(void)ExtractJsonU64Field(receipt_json, "affected_rows", idempotent_res.affected_rows);
			(void)ExtractJsonU64Field(receipt_json, "committed_files", idempotent_res.committed_files);
			(void)ExtractJsonU64Field(receipt_json, "committed_bytes", idempotent_res.committed_bytes);
			return idempotent_res;
		}
		idempotent_res.outcome = WriteOutcomeState::NOT_COMMITTED;
		idempotent_res.safe_error_message = "[IDEMPOTENCY_REQUEST_CONFLICT] write_request_id '" + write_request_id +
		                                    "' was already committed with a different write-set content_id";
		return idempotent_res;
	}

	// Verify all staged files exist before mutating the target directory.
	for (const auto &entry : write_set.files) {
		if (!IsSafeSingleFileName(entry.final_file_name)) {
			ParallelWriteCommitResult res;
			res.outcome = WriteOutcomeState::NOT_COMMITTED;
			res.write_request_id = write_request_id;
			res.target = norm_target;
			res.safe_error_message = "Invalid final shard file name: " + entry.final_file_name;
			return res;
		}
		if (!fs.FileExists(entry.file_path)) {
			ParallelWriteCommitResult res;
			res.outcome = WriteOutcomeState::NOT_COMMITTED;
			res.write_request_id = write_request_id;
			res.target = norm_target;
			res.safe_error_message = "Staged Parquet shard missing before commit: " + entry.final_file_name;
			return res;
		}
	}

	fs.CreateDirectoriesRecursive(norm_target);

	if (overwrite_mode == CopyOverwriteMode::COPY_ERROR_ON_CONFLICT) {
		bool conflict = false;
		fs.ListFiles(norm_target, [&](const string &name, bool is_dir) {
			if (!is_dir && StringUtil::EndsWith(StringUtil::Lower(name), ".parquet")) {
				conflict = true;
			}
		});
		if (!conflict) {
			for (const auto &entry : write_set.files) {
				if (fs.FileExists(fs.JoinPath(norm_target, entry.final_file_name))) {
					conflict = true;
					break;
				}
			}
		}
		if (conflict) {
			ParallelWriteCommitResult res;
			res.outcome = WriteOutcomeState::NOT_COMMITTED;
			res.write_request_id = write_request_id;
			res.target = norm_target;
			res.safe_error_message = "Target directory already contains conflicting Parquet files";
			return res;
		}
	} else if (overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE) {
		vector<string> existing_parquet_files;
		fs.ListFiles(norm_target, [&](const string &name, bool is_dir) {
			if (!is_dir && StringUtil::EndsWith(StringUtil::Lower(name), ".parquet")) {
				existing_parquet_files.push_back(fs.IsPathAbsolute(name) ? name : fs.JoinPath(norm_target, name));
			}
		});
		for (const auto &old_file : existing_parquet_files) {
			fs.TryRemoveFile(old_file);
		}
	}

	vector<std::pair<string, string>> moved_files;
	moved_files.reserve(write_set.files.size());
	try {
		for (const auto &entry : write_set.files) {
			const string dest_path = fs.JoinPath(norm_target, entry.final_file_name);
			if (fs.FileExists(dest_path)) {
				fs.TryRemoveFile(dest_path);
			}
			fs.MoveFile(entry.file_path, dest_path);
			moved_files.emplace_back(entry.file_path, dest_path);
		}

		const string receipts_dir = JoinDirectoryPath(norm_target, ".duckskein_receipts");
		fs.CreateDirectoriesRecursive(receipts_dir);
		WriteFileAtomically(fs, receipt_path, FormatDirectoryReceiptJson(write_request_id, norm_target, write_set));
	} catch (const std::exception &ex) {
		for (auto it = moved_files.rbegin(); it != moved_files.rend(); ++it) {
			try {
				fs.MoveFile(it->second, it->first);
			} catch (...) {
			}
		}
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.write_request_id = write_request_id;
		res.target = norm_target;
		res.safe_error_message = WriteCoordinator::SanitizeErrorMessage(ex.what());
		return res;
	}

	const string staging_dir = BuildStagingDirectory(norm_target, write_request_id);
	RemoveDirectoryTreeBestEffort(fs, staging_dir);
	TryRemoveEmptyParentStagingDir(fs, staging_dir);

	ParallelWriteCommitResult committed;
	committed.outcome = WriteOutcomeState::COMMITTED;
	committed.write_request_id = write_request_id;
	committed.target = norm_target;
	committed.committed_version = 0;
	committed.affected_rows = write_set.total_rows;
	committed.committed_files = static_cast<uint64_t>(write_set.files.size());
	committed.committed_bytes = write_set.total_bytes;
	return committed;
}

WriteOutcomeRecord DirectoryParquetCommitAdapter::LookupOutcome(FileSystem &fs, const string &write_request_id,
                                                                const string &target) {
	const string norm_target = NormalizeDirectoryTarget(target);
	ValidateWriteRequestIdForPath(write_request_id);
	const string receipt_path = BuildReceiptPath(norm_target, write_request_id);

	WriteOutcomeRecord rec;
	rec.write_request_id = write_request_id;
	rec.target = norm_target;
	if (fs.FileExists(receipt_path)) {
		rec.outcome = WriteOutcomeState::COMMITTED;
		rec.terminal = true;
		return rec;
	}
	rec.outcome = WriteOutcomeState::NOT_COMMITTED;
	rec.terminal = true;
	rec.safe_error_message = "No commit receipt found for write_request_id";
	return rec;
}

void DirectoryParquetCommitAdapter::AbortBestEffort(FileSystem &fs, const string &, const string &staging_dir) {
	if (staging_dir.empty()) {
		return;
	}
	RemoveDirectoryTreeBestEffort(fs, staging_dir);
	TryRemoveEmptyParentStagingDir(fs, staging_dir);
}

//===--------------------------------------------------------------------===//
// LakehouseManifestCommitAdapter
//===--------------------------------------------------------------------===//

LakehouseManifestCommitAdapter::LakehouseManifestCommitAdapter(string table_identifier_p, string warehouse_root_p,
                                                               uint64_t initial_version_p)
    : table_identifier(std::move(table_identifier_p)),
      warehouse_root(DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(warehouse_root_p)),
      current_version(initial_version_p) {
	if (table_identifier.empty() || ContainsNullByte(table_identifier)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_TABLE_IDENTIFIER",
		                    "LakehouseManifestCommitAdapter requires a non-empty table_identifier");
	}
}

string LakehouseManifestCommitAdapter::BeginWrite(FileSystem &fs, const string &write_request_id, const string &) {
	ValidateWriteRequestIdForPath(write_request_id);
	const string data_dir = JoinDirectoryPath(JoinDirectoryPath(warehouse_root, "data"), write_request_id);
	fs.CreateDirectoriesRecursive(data_dir);
	return data_dir;
}

ParallelWriteCommitResult LakehouseManifestCommitAdapter::Commit(FileSystem &fs, const string &write_request_id,
                                                                 const string &target,
                                                                 const ValidatedWriteSet &write_set) {
	ValidateWriteRequestIdForPath(write_request_id);
	if (write_set.write_request_id != write_request_id) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITE_REQUEST_ID_MISMATCH",
		                    "ValidatedWriteSet write_request_id does not match Commit write_request_id");
	}
	const string effective_target = target.empty() ? table_identifier : target;

	lock_guard<mutex> guard(lock);
	const LakehouseCommitFaultMode fault_mode = next_fault_mode;
	next_fault_mode = LakehouseCommitFaultMode::NONE;

	// 1. Check idempotency receipt before OCC or fault injection so duplicate replays never double-commit.
	const auto receipt_it = receipts_by_request_id.find(write_request_id);
	if (receipt_it != receipts_by_request_id.end()) {
		const auto &existing_snap = receipt_it->second;
		const auto content_it = committed_content_by_request_id.find(write_request_id);
		const string &existing_content =
		    (content_it != committed_content_by_request_id.end()) ? content_it->second : existing_snap.content_id;
		ParallelWriteCommitResult res;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		if (existing_content == write_set.content_id) {
			res.outcome = WriteOutcomeState::COMMITTED;
			res.committed_version = existing_snap.version;
			res.affected_rows = existing_snap.total_rows;
			res.committed_files = static_cast<uint64_t>(existing_snap.added_files.size());
			res.committed_bytes = existing_snap.total_bytes;
			return res;
		}
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.safe_error_message = "[IDEMPOTENCY_REQUEST_CONFLICT] write_request_id '" + write_request_id +
		                         "' was already committed with a different write-set content_id";
		return res;
	}

	// 2. Optimistic concurrency control check against expected_base_version when enabled.
	if (expected_base_version != NumericLimits<uint64_t>::Maximum() && expected_base_version != current_version) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		res.safe_error_message = "[OCC_VERSION_CONFLICT] Expected base version " +
		                         std::to_string(expected_base_version) + " does not match current version " +
		                         std::to_string(current_version);
		return res;
	}

	// 3. Pre-commit fault injection (before atomic catalog publish).
	if (fault_mode == LakehouseCommitFaultMode::PRE_COMMIT_REJECT) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		res.safe_error_message = "[PRE_COMMIT_REJECT] Catalog rejected commit before atomic publish boundary";
		return res;
	}
	if (fault_mode == LakehouseCommitFaultMode::PRE_COMMIT_TIMEOUT_UNKNOWN) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::UNKNOWN;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		res.safe_error_message =
		    "[COMMIT_STATE_UNKNOWN] Commit request timed out before confirmation for write_request_id=" +
		    write_request_id;
		return res;
	}

	// 4. Atomic metadata snapshot + receipt publication (immutable data files stay in place with zero rename).
	const uint64_t next_version = current_version + 1;
	LakehouseSnapshot snap;
	snap.version = next_version;
	snap.write_request_id = write_request_id;
	snap.content_id = write_set.content_id;
	snap.added_files = write_set.files;
	snap.total_rows = write_set.total_rows;
	snap.total_bytes = write_set.total_bytes;

	const string metadata_dir = JoinDirectoryPath(warehouse_root, "metadata");
	fs.CreateDirectoriesRecursive(metadata_dir);
	const string snapshot_json = FormatLakehouseSnapshotJson(table_identifier, snap);
	const string snapshot_path = JoinDirectoryPath(metadata_dir, "v" + std::to_string(next_version) + ".json");
	const string receipt_path = JoinDirectoryPath(metadata_dir, "receipt_" + write_request_id + ".json");
	WriteFileAtomically(fs, snapshot_path, snapshot_json);
	WriteFileAtomically(fs, receipt_path, snapshot_json);

	current_version = next_version;
	snapshots.push_back(snap);
	receipts_by_request_id[write_request_id] = snap;
	committed_content_by_request_id[write_request_id] = write_set.content_id;

	// 5. Post-commit response-loss fault: catalog commit succeeded durably, caller receives UNKNOWN.
	if (fault_mode == LakehouseCommitFaultMode::POST_COMMIT_TIMEOUT_UNKNOWN) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::UNKNOWN;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		res.safe_error_message =
		    "[COMMIT_STATE_UNKNOWN] Commit response lost after atomic publish for write_request_id=" + write_request_id;
		return res;
	}

	ParallelWriteCommitResult committed;
	committed.outcome = WriteOutcomeState::COMMITTED;
	committed.write_request_id = write_request_id;
	committed.target = effective_target;
	committed.committed_version = current_version;
	committed.affected_rows = snap.total_rows;
	committed.committed_files = static_cast<uint64_t>(snap.added_files.size());
	committed.committed_bytes = snap.total_bytes;
	return committed;
}

WriteOutcomeRecord LakehouseManifestCommitAdapter::LookupOutcome(FileSystem &fs, const string &write_request_id,
                                                                 const string &target) {
	ValidateWriteRequestIdForPath(write_request_id);
	const string effective_target = target.empty() ? table_identifier : target;

	WriteOutcomeRecord rec;
	rec.write_request_id = write_request_id;
	rec.target = effective_target;
	{
		lock_guard<mutex> guard(lock);
		if (receipts_by_request_id.find(write_request_id) != receipts_by_request_id.end()) {
			rec.outcome = WriteOutcomeState::COMMITTED;
			rec.terminal = true;
			return rec;
		}
	}

	const string receipt_path =
	    JoinDirectoryPath(JoinDirectoryPath(warehouse_root, "metadata"), "receipt_" + write_request_id + ".json");
	if (fs.FileExists(receipt_path)) {
		rec.outcome = WriteOutcomeState::COMMITTED;
		rec.terminal = true;
		return rec;
	}

	rec.outcome = WriteOutcomeState::NOT_COMMITTED;
	rec.terminal = true;
	rec.safe_error_message = "No commit receipt found for write_request_id";
	return rec;
}

void LakehouseManifestCommitAdapter::AbortBestEffort(FileSystem &fs, const string &, const string &staging_dir) {
	RemoveDirectoryTreeBestEffort(fs, staging_dir);
}

void LakehouseManifestCommitAdapter::SetExpectedBaseVersion(uint64_t expected_base_version_p) {
	lock_guard<mutex> guard(lock);
	expected_base_version = expected_base_version_p;
}

void LakehouseManifestCommitAdapter::SetNextCommitFaultMode(LakehouseCommitFaultMode mode) {
	lock_guard<mutex> guard(lock);
	next_fault_mode = mode;
}

CommitOutcome LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(const ParallelWriteCommitResult &result) {
	switch (result.outcome) {
	case WriteOutcomeState::COMMITTED:
	case WriteOutcomeState::NATIVE_LOCAL_COMMIT:
		return CommitOutcome::Committed(result.write_request_id);
	case WriteOutcomeState::NOT_COMMITTED: {
		const string msg = result.safe_error_message.empty()
		                       ? string("Lakehouse commit returned NOT_COMMITTED")
		                       : WriteCoordinator::SanitizeErrorMessage(result.safe_error_message);
		return CommitOutcome::NotCommitted(ErrorData(TransactionException("%s", msg)), result.write_request_id);
	}
	case WriteOutcomeState::UNKNOWN: {
		const string msg =
		    result.safe_error_message.empty()
		        ? FormatDuckSkeinError(DuckSkeinErrorClass::COMMIT_STATE_UNKNOWN, "COMMIT_STATE_UNKNOWN",
		                               "Commit outcome is UNKNOWN for write_request_id=" + result.write_request_id)
		        : WriteCoordinator::SanitizeErrorMessage(result.safe_error_message);
		return CommitOutcome::Unknown(ErrorData(TransactionException("%s", msg)), result.write_request_id);
	}
	}
	return CommitOutcome::Unknown(ErrorData(TransactionException("Commit outcome is UNKNOWN")),
	                              result.write_request_id);
}

void LakehouseManifestCommitAdapter::RegisterWithWriteCoordinator(DatabaseInstance &db, FileSystem &fs) {
	auto coordinator = WriteCoordinator::Get(db);
	FileSystem *fs_ptr = &fs;
	const string target_id = table_identifier;
	auto lookup_cb = [this, fs_ptr, target_id](const string &req_id) {
		return this->LookupOutcome(*fs_ptr, req_id, target_id);
	};
	coordinator->RegisterResolver(table_identifier, lookup_cb);
	if (warehouse_root != table_identifier) {
		coordinator->RegisterResolver(warehouse_root, lookup_cb);
	}

	// Bridge durable committed receipts into DuckSkeinDatabaseState for cross-instance lookup.
	auto db_state = GetDatabaseState(db);
	db_state->SetWriteResolver([this, fs_ptr, target_id](const string &req_id, WriteOutcomeRow &out) {
		if (!IsSafeSingleFileName(req_id)) {
			return false;
		}
		auto rec = this->LookupOutcome(*fs_ptr, req_id, target_id);
		if (rec.outcome != WriteOutcomeState::COMMITTED) {
			return false;
		}
		out.write_request_id = rec.write_request_id;
		out.target = rec.target;
		out.outcome = WriteOutcomeStateToString(rec.outcome);
		out.terminal = rec.terminal;
		out.safe_error_message = rec.safe_error_message;
		return true;
	});
}

uint64_t LakehouseManifestCommitAdapter::CurrentVersion() const {
	lock_guard<mutex> guard(lock);
	return current_version;
}

vector<LakehouseSnapshot> LakehouseManifestCommitAdapter::GetSnapshots() const {
	lock_guard<mutex> guard(lock);
	return snapshots;
}

vector<WrittenFileEntry> LakehouseManifestCommitAdapter::GetCurrentCommittedFiles() const {
	lock_guard<mutex> guard(lock);
	vector<WrittenFileEntry> result;
	for (const auto &snap : snapshots) {
		result.insert(result.end(), snap.added_files.begin(), snap.added_files.end());
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Filesystem Cleanup & Parallel Directory Qualification Helpers
//===--------------------------------------------------------------------===//

void RemoveDirectoryTreeBestEffort(FileSystem &fs, const string &dir_path) {
	if (dir_path.empty()) {
		return;
	}
	try {
		if (!fs.DirectoryExists(dir_path)) {
			return;
		}
		fs.RemoveDirectoryExtended(dir_path, {RemoveDirectoryMode::RECURSIVE});
	} catch (...) {
	}
}

idx_t CountRegularFilesRecursive(FileSystem &fs, const string &dir_path) {
	if (dir_path.empty() || !fs.DirectoryExists(dir_path)) {
		return 0;
	}
	idx_t file_count = 0;
	vector<string> pending_dirs;
	pending_dirs.push_back(dir_path);
	while (!pending_dirs.empty()) {
		const string current_dir = std::move(pending_dirs.back());
		pending_dirs.pop_back();
		fs.ListFiles(current_dir, [&](const string &name, bool is_dir) {
			if (name.empty() || name == "." || name == "..") {
				return;
			}
			const string full_path = fs.IsPathAbsolute(name) ? name : fs.JoinPath(current_dir, name);
			if (is_dir) {
				pending_dirs.push_back(full_path);
			} else {
				file_count++;
			}
		});
	}
	return file_count;
}

bool ShouldUseParallelParquetDirectoryWrite(const string &format_name, const string &file_path, bool per_thread_output,
                                            bool partition_output, FileSystem &fs) {
	if (!StringUtil::CIEquals(format_name, "parquet")) {
		return false;
	}
	if (partition_output || file_path.empty()) {
		return false;
	}
	if (per_thread_output) {
		return true;
	}
	if (file_path.back() == '/' || file_path.back() == '\\') {
		return true;
	}
	return fs.DirectoryExists(file_path);
}

} // namespace duckskein
} // namespace duckdb
