#include "duckskein/provider/parallel_writer.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/copy_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/file_open_flags.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/process_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckskein/error.hpp"
#include "mbedtls_wrapper.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <thread>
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

// Normalizes separators to '/', strips empty and "." segments while preserving URI schemes and leading/trailing '/',
// and rejects any ".." traversal segment.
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

	const bool has_leading_slash = (start < converted.size() && converted[start] == '/');
	const bool had_trailing_slash = (start < converted.size() && converted.back() == '/');

	vector<string> segments;
	idx_t seg_start = start;
	while (seg_start <= converted.size()) {
		idx_t seg_end = converted.find('/', seg_start);
		if (seg_end == string::npos) {
			seg_end = converted.size();
		}
		const idx_t seg_len = seg_end - seg_start;
		if (seg_len == 2 && converted[seg_start] == '.' && converted[seg_start + 1] == '.') {
			return false;
		}
		if (seg_len > 0 && !(seg_len == 1 && converted[seg_start] == '.')) {
			segments.push_back(converted.substr(seg_start, seg_len));
		}
		if (seg_end == converted.size()) {
			break;
		}
		seg_start = seg_end + 1;
	}

	string canonical;
	canonical.reserve(converted.size());
	canonical.append(prefix);
	if (has_leading_slash) {
		canonical.push_back('/');
	}
	for (idx_t i = 0; i < segments.size(); i++) {
		if (i > 0) {
			canonical.push_back('/');
		}
		canonical.append(segments[i]);
	}
	if (segments.empty() && !has_leading_slash && prefix.empty()) {
		canonical.push_back('.');
	}
	if (had_trailing_slash && !canonical.empty() && canonical.back() != '/') {
		canonical.push_back('/');
	}

	out_normalized = std::move(canonical);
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

string FormatLakehouseManifestJson(const string &table_identifier, const LakehouseSnapshot &snap) {
	string out;
	out.reserve(512);
	out.append("{\"table_identifier\":\"");
	out.append(JsonEscape(table_identifier));
	out.append("\",\"version\":");
	out.append(std::to_string(snap.version));
	out.append(",\"snapshot_version\":");
	out.append(std::to_string(snap.version));
	out.append(",\"write_request_id\":\"");
	out.append(JsonEscape(snap.write_request_id));
	out.append("\",\"outcome\":\"COMMITTED\",\"content_id\":\"");
	out.append(JsonEscape(snap.content_id));
	out.append("\",\"affected_rows\":");
	out.append(std::to_string(snap.total_rows));
	out.append(",\"committed_files\":");
	out.append(std::to_string(snap.added_files.size()));
	out.append(",\"committed_bytes\":");
	out.append(std::to_string(snap.total_bytes));
	out.append(",\"total_rows\":");
	out.append(std::to_string(snap.total_rows));
	out.append(",\"total_bytes\":");
	out.append(std::to_string(snap.total_bytes));
	out.append(",\"added_files\":");
	out.append(FormatWrittenFilesJsonArray(snap.added_files));
	out.append("}\n");
	return out;
}

// Cross-process / cross-instance advisory commit lockfile acquired atomically via O_CREAT | O_EXCL and
// released unconditionally via RAII unlink.
class ScopedCommitLockFile {
public:
	ScopedCommitLockFile() = default;
	~ScopedCommitLockFile() {
		Release();
	}

	ScopedCommitLockFile(const ScopedCommitLockFile &) = delete;
	ScopedCommitLockFile &operator=(const ScopedCommitLockFile &) = delete;

	bool TryAcquire(FileSystem &fs_p, string lock_path_p, uint64_t timeout_ms) {
		const FileOpenFlags lock_flags = FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
		                                 FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE | FileFlags::FILE_FLAGS_NULL_IF_EXISTS;
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		uint64_t attempts = 0;
		uint64_t backoff_us = 100ULL;
		while (true) {
			auto handle = fs_p.OpenFile(lock_path_p, lock_flags);
			if (handle) {
				try {
					string owner = std::to_string(ProcessUtil::CurrentProcessId()) + "\n";
					(void)handle->Write(owner.data(), static_cast<idx_t>(owner.size()));
				} catch (...) {
				}
				handle->Close();
				fs = &fs_p;
				lock_path = std::move(lock_path_p);
				return true;
			}
			if (std::chrono::steady_clock::now() >= deadline) {
				return false;
			}
			attempts++;
			if (attempts <= 64ULL) {
				std::this_thread::yield();
			} else {
				std::this_thread::sleep_for(std::chrono::microseconds(backoff_us));
				backoff_us = std::min<uint64_t>(backoff_us * 2ULL, 2000ULL);
			}
		}
	}

	void Release() {
		if (fs && !lock_path.empty()) {
			try {
				fs->TryRemoveFile(lock_path);
			} catch (...) {
			}
			fs = nullptr;
			lock_path.clear();
		}
	}

private:
	optional_ptr<FileSystem> fs;
	string lock_path;
};

// Writes content via a unique exclusive-create sibling ".tmp.<pid>.<seq>" file + fsync + atomic MoveFile
// so concurrent writers never collide on a shared temp inode and readers never observe partial receipts.
void WriteFileAtomically(FileSystem &fs, const string &target_path, string content) {
	static atomic<uint64_t> tmp_seq {0};
	const uint64_t seq = tmp_seq.fetch_add(1ULL) + 1ULL;
	const int64_t pid = ProcessUtil::CurrentProcessId();
	const string tmp_path = target_path + ".tmp." + std::to_string(pid) + "." + std::to_string(seq);
	try {
		{
			auto handle = fs.OpenFile(tmp_path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE |
			                                        FileFlags::FILE_FLAGS_EXCLUSIVE_CREATE);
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

bool IsJsonWhitespace(char ch) {
	return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
}

bool FindJsonFieldValueStart(const string &json, const string &field_name, idx_t &out_idx) {
	const string key_token = "\"" + field_name + "\"";
	idx_t search_pos = 0;
	while (search_pos < json.size()) {
		const auto pos = json.find(key_token, search_pos);
		if (pos == string::npos) {
			return false;
		}
		// Skip occurrences whose opening quote is escaped inside a string value.
		idx_t backslashes = 0;
		idx_t back = pos;
		while (back > 0 && json[back - 1] == '\\') {
			backslashes++;
			back--;
		}
		if ((backslashes % 2) == 0) {
			idx_t idx = pos + key_token.size();
			while (idx < json.size() && IsJsonWhitespace(json[idx])) {
				idx++;
			}
			if (idx < json.size() && json[idx] == ':') {
				idx++;
				while (idx < json.size() && IsJsonWhitespace(json[idx])) {
					idx++;
				}
				out_idx = idx;
				return true;
			}
		}
		search_pos = pos + 1;
	}
	return false;
}

bool ParseHexDigit(char ch, uint32_t &out_nibble) {
	if (ch >= '0' && ch <= '9') {
		out_nibble = static_cast<uint32_t>(ch - '0');
		return true;
	}
	if (ch >= 'a' && ch <= 'f') {
		out_nibble = static_cast<uint32_t>(ch - 'a' + 10);
		return true;
	}
	if (ch >= 'A' && ch <= 'F') {
		out_nibble = static_cast<uint32_t>(ch - 'A' + 10);
		return true;
	}
	return false;
}

bool ExtractJsonStringField(const string &json, const string &field_name, string &out_value) {
	idx_t idx = 0;
	if (!FindJsonFieldValueStart(json, field_name, idx) || idx >= json.size() || json[idx] != '"') {
		return false;
	}
	idx++;
	string value;
	while (idx < json.size()) {
		const unsigned char raw = static_cast<unsigned char>(json[idx++]);
		if (raw == '"') {
			out_value = std::move(value);
			return true;
		}
		if (raw < 0x20U) {
			return false;
		}
		if (raw == '\\') {
			if (idx >= json.size()) {
				return false;
			}
			const char esc = json[idx++];
			switch (esc) {
			case '"':
				value.push_back('"');
				break;
			case '\\':
				value.push_back('\\');
				break;
			case '/':
				value.push_back('/');
				break;
			case 'b':
				value.push_back('\b');
				break;
			case 'f':
				value.push_back('\f');
				break;
			case 'n':
				value.push_back('\n');
				break;
			case 'r':
				value.push_back('\r');
				break;
			case 't':
				value.push_back('\t');
				break;
			case 'u': {
				if (idx + 4 > json.size()) {
					return false;
				}
				uint32_t cp = 0;
				for (idx_t k = 0; k < 4; k++) {
					uint32_t nibble = 0;
					if (!ParseHexDigit(json[idx++], nibble)) {
						return false;
					}
					cp = (cp << 4U) | nibble;
				}
				if (cp >= 0xD800U && cp <= 0xDFFFU) {
					return false;
				}
				if (cp <= 0x7FU) {
					value.push_back(static_cast<char>(cp));
				} else if (cp <= 0x7FFU) {
					value.push_back(static_cast<char>(0xC0U | (cp >> 6U)));
					value.push_back(static_cast<char>(0x80U | (cp & 0x3FU)));
				} else {
					value.push_back(static_cast<char>(0xE0U | (cp >> 12U)));
					value.push_back(static_cast<char>(0x80U | ((cp >> 6U) & 0x3FU)));
					value.push_back(static_cast<char>(0x80U | (cp & 0x3FU)));
				}
				break;
			}
			default:
				return false;
			}
			continue;
		}
		value.push_back(static_cast<char>(raw));
	}
	return false;
}

bool ExtractJsonU64Field(const string &json, const string &field_name, uint64_t &out_value) {
	idx_t idx = 0;
	if (!FindJsonFieldValueStart(json, field_name, idx) || idx >= json.size() ||
	    !std::isdigit(static_cast<unsigned char>(json[idx]))) {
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
	if (idx < json.size()) {
		const char next = json[idx];
		if (next != ',' && next != '}' && next != ']' && !IsJsonWhitespace(next)) {
			return false;
		}
	}
	out_value = parsed;
	return true;
}

bool TryParseManifestFileNameVersion(const string &file_name, uint64_t &out_version) {
	if (file_name.size() <= 6 || file_name.front() != 'v' || !StringUtil::EndsWith(file_name, ".json")) {
		return false;
	}
	const idx_t digits_end = file_name.size() - 5;
	uint64_t parsed = 0;
	for (idx_t i = 1; i < digits_end; i++) {
		const unsigned char ch = static_cast<unsigned char>(file_name[i]);
		if (!std::isdigit(ch)) {
			return false;
		}
		const uint64_t digit = static_cast<uint64_t>(ch - '0');
		if (parsed > (NumericLimits<uint64_t>::Maximum() - digit) / 10ULL) {
			return false;
		}
		parsed = parsed * 10ULL + digit;
	}
	if (parsed == NumericLimits<uint64_t>::Maximum()) {
		return false;
	}
	out_version = parsed;
	return true;
}

struct LakehouseStoredCommitInfo {
	bool found = false;
	bool from_receipt = false;
	uint64_t snapshot_version = 0;
	uint64_t affected_rows = 0;
	uint64_t committed_files = 0;
	uint64_t committed_bytes = 0;
	string content_id;
};

void ParseLakehouseCommitCounts(const string &json, uint64_t fallback_version, LakehouseStoredCommitInfo &info) {
	info.snapshot_version = fallback_version;
	if (!ExtractJsonU64Field(json, "snapshot_version", info.snapshot_version)) {
		(void)ExtractJsonU64Field(json, "version", info.snapshot_version);
	}
	if (!ExtractJsonU64Field(json, "affected_rows", info.affected_rows)) {
		(void)ExtractJsonU64Field(json, "total_rows", info.affected_rows);
	}
	(void)ExtractJsonU64Field(json, "committed_files", info.committed_files);
	if (!ExtractJsonU64Field(json, "committed_bytes", info.committed_bytes)) {
		(void)ExtractJsonU64Field(json, "total_bytes", info.committed_bytes);
	}
	(void)ExtractJsonStringField(json, "content_id", info.content_id);
}

uint64_t DiscoverHighestManifestVersion(FileSystem &fs, const string &metadata_dir) {
	if (metadata_dir.empty() || !fs.DirectoryExists(metadata_dir)) {
		return 0;
	}
	uint64_t highest = 0;
	fs.ListFiles(metadata_dir, [&](const string &name, bool is_dir) {
		if (is_dir) {
			return;
		}
		uint64_t ver = 0;
		if (TryParseManifestFileNameVersion(fs.ExtractName(name), ver)) {
			highest = std::max(highest, ver);
		}
	});
	return highest;
}

string JoinDirectoryPath(const string &base, const string &child);

WriteOutcomeRecord LookupOutcomeFromStorage(FileSystem &fs, const LakehouseManifestConfig &config,
                                            const string &write_request_id,
                                            LakehouseStoredCommitInfo *out_info = nullptr) {
	ValidateWriteRequestIdForPath(write_request_id);
	const string metadata_dir = JoinDirectoryPath(config.warehouse_root, "metadata");
	const string receipt_path = JoinDirectoryPath(metadata_dir, "receipt_" + write_request_id + ".json");

	WriteOutcomeRecord rec;
	rec.write_request_id = write_request_id;
	rec.target = config.table_identifier;

	if (fs.FileExists(receipt_path)) {
		try {
			const string receipt_json = ReadSmallTextFile(fs, receipt_path);
			string stored_req_id;
			string stored_outcome;
			const bool has_req_id = ExtractJsonStringField(receipt_json, "write_request_id", stored_req_id);
			const bool has_outcome = ExtractJsonStringField(receipt_json, "outcome", stored_outcome);
			if (has_req_id && stored_req_id == write_request_id && has_outcome && stored_outcome == "COMMITTED") {
				if (out_info) {
					out_info->found = true;
					out_info->from_receipt = true;
					ParseLakehouseCommitCounts(receipt_json, 0, *out_info);
				}
				rec.outcome = WriteOutcomeState::COMMITTED;
				rec.terminal = true;
				return rec;
			}
		} catch (...) {
			// Corrupt or unreadable receipt cache: fall through to authoritative metadata/v*.json manifests.
		}
	}

	// Receipt absent or invalid: scan durable atomic v*.json manifests in version order to recover after a crash
	// between publishing v{N}.json and writing receipt_<id>.json.
	if (fs.DirectoryExists(metadata_dir)) {
		vector<std::pair<uint64_t, string>> manifests;
		fs.ListFiles(metadata_dir, [&](const string &name, bool is_dir) {
			if (is_dir) {
				return;
			}
			uint64_t ver = 0;
			if (TryParseManifestFileNameVersion(fs.ExtractName(name), ver)) {
				const string full_path = fs.IsPathAbsolute(name) ? name : fs.JoinPath(metadata_dir, name);
				manifests.emplace_back(ver, full_path);
			}
		});
		std::sort(manifests.begin(), manifests.end(), [](const auto &a, const auto &b) { return a.first < b.first; });
		for (const auto &entry : manifests) {
			const string manifest_json = ReadSmallTextFile(fs, entry.second);
			string manifest_req_id;
			string manifest_outcome;
			if (ExtractJsonStringField(manifest_json, "write_request_id", manifest_req_id) &&
			    manifest_req_id == write_request_id &&
			    ExtractJsonStringField(manifest_json, "outcome", manifest_outcome) && manifest_outcome == "COMMITTED") {
				if (out_info) {
					out_info->found = true;
					out_info->from_receipt = false;
					ParseLakehouseCommitCounts(manifest_json, entry.first, *out_info);
				}
				rec.outcome = WriteOutcomeState::COMMITTED;
				rec.terminal = true;
				return rec;
			}
		}
	}

	rec.outcome = WriteOutcomeState::NOT_COMMITTED;
	rec.terminal = true;
	rec.safe_error_message = "No commit receipt found for write_request_id";
	return rec;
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
	if (!finalized && !aborted) {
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
	if (!impl) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITER_ALREADY_ABORTED",
		                    "WorkerParquetShardWriter internal state was already released after a prior error");
	}
	if (impl->copy_function.copy_to_combine) {
		impl->copy_function.copy_to_combine(*impl->exec_context, *impl->bind_data, *impl->global_state,
		                                    *impl->local_state);
	}
	impl->copy_function.copy_to_finalize(context, *impl->bind_data, *impl->global_state);

	// Destroy Impl before hashing so the Parquet writer closes and flushes the file handle completely.
	// Keep finalized = false until stat and SHA-256 succeed so any failure triggers destructor cleanup.
	impl.reset();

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
	finalized = true;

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
	if (norm_ns == ".") {
		return norm_file != "." && norm_file.front() != '/' && norm_file.find("://") == string::npos;
	}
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

void DirectoryParquetCommitAdapter::SetCommitLockTimeoutMs(uint64_t timeout_ms) {
	commit_lock_timeout_ms = timeout_ms;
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

	for (const auto &entry : write_set.files) {
		if (!IsSafeSingleFileName(entry.final_file_name)) {
			ParallelWriteCommitResult res;
			res.outcome = WriteOutcomeState::NOT_COMMITTED;
			res.write_request_id = write_request_id;
			res.target = norm_target;
			res.safe_error_message = "Invalid final shard file name: " + entry.final_file_name;
			return res;
		}
	}

	fs.CreateDirectoriesRecursive(norm_target);

	// Serialize concurrent writers targeting the same directory across threads, instances, and OS processes.
	ScopedCommitLockFile commit_lock;
	const string lock_path = JoinDirectoryPath(norm_target, ".duckskein_commit.lock");
	if (!commit_lock.TryAcquire(fs, lock_path, commit_lock_timeout_ms)) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.write_request_id = write_request_id;
		res.target = norm_target;
		res.safe_error_message =
		    "[COMMIT_LOCK_TIMEOUT] Timed out waiting for directory commit lock on '" + norm_target + "'";
		return res;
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
		if (!fs.FileExists(entry.file_path)) {
			ParallelWriteCommitResult res;
			res.outcome = WriteOutcomeState::NOT_COMMITTED;
			res.write_request_id = write_request_id;
			res.target = norm_target;
			res.safe_error_message = "Staged Parquet shard missing before commit: " + entry.final_file_name;
			return res;
		}
	}

	vector<std::pair<string, string>> files_to_backup;
	unordered_set<string> backup_paths_seen;
	auto add_backup_candidate = [&](const string &orig_path) {
		if (backup_paths_seen.insert(orig_path).second) {
			files_to_backup.emplace_back(orig_path, fs.ExtractName(orig_path));
		}
	};

	if (overwrite_mode == CopyOverwriteMode::COPY_ERROR_ON_CONFLICT) {
		bool conflict = false;
		fs.ListFiles(norm_target, [&](const string &name, bool is_dir) {
			if (!is_dir && StringUtil::EndsWith(StringUtil::Lower(name), ".parquet")) {
				conflict = true;
			}
		});
		if (!conflict) {
			for (const auto &entry : write_set.files) {
				const string dest_path = fs.JoinPath(norm_target, entry.final_file_name);
				if (fs.FileExists(dest_path) || fs.DirectoryExists(dest_path)) {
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
	} else if (overwrite_mode == CopyOverwriteMode::COPY_APPEND) {
		for (const auto &entry : write_set.files) {
			const string dest_path = fs.JoinPath(norm_target, entry.final_file_name);
			if (fs.FileExists(dest_path) || fs.DirectoryExists(dest_path)) {
				ParallelWriteCommitResult res;
				res.outcome = WriteOutcomeState::NOT_COMMITTED;
				res.write_request_id = write_request_id;
				res.target = norm_target;
				res.safe_error_message = "[COPY_APPEND_CONFLICT] Destination file '" + entry.final_file_name +
				                         "' already exists in target directory";
				return res;
			}
		}
	} else if (overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE) {
		fs.ListFiles(norm_target, [&](const string &name, bool is_dir) {
			if (!is_dir && StringUtil::EndsWith(StringUtil::Lower(name), ".parquet")) {
				const string full_path = fs.IsPathAbsolute(name) ? name : fs.JoinPath(norm_target, name);
				add_backup_candidate(full_path);
			}
		});
		for (const auto &entry : write_set.files) {
			const string dest_path = fs.JoinPath(norm_target, entry.final_file_name);
			if (fs.FileExists(dest_path)) {
				add_backup_candidate(dest_path);
			}
		}
	} else if (overwrite_mode == CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE) {
		for (const auto &entry : write_set.files) {
			const string dest_path = fs.JoinPath(norm_target, entry.final_file_name);
			if (fs.FileExists(dest_path)) {
				add_backup_candidate(dest_path);
			}
		}
	}

	const string backup_dir = JoinDirectoryPath(norm_target, ".duckskein_backup_" + write_request_id);
	vector<std::pair<string, string>> backed_up_files;
	vector<std::pair<string, string>> promoted_files;
	promoted_files.reserve(write_set.files.size());
	try {
		if (!files_to_backup.empty()) {
			fs.CreateDirectoriesRecursive(backup_dir);
			backed_up_files.reserve(files_to_backup.size());
			for (const auto &item : files_to_backup) {
				const string backup_path = fs.JoinPath(backup_dir, item.second);
				fs.MoveFile(item.first, backup_path);
				backed_up_files.emplace_back(backup_path, item.first);
			}
		}

		for (const auto &entry : write_set.files) {
			const string dest_path = fs.JoinPath(norm_target, entry.final_file_name);
			fs.MoveFile(entry.file_path, dest_path);
			promoted_files.emplace_back(entry.file_path, dest_path);
		}

		const string receipts_dir = JoinDirectoryPath(norm_target, ".duckskein_receipts");
		fs.CreateDirectoriesRecursive(receipts_dir);
		WriteFileAtomically(fs, receipt_path, FormatDirectoryReceiptJson(write_request_id, norm_target, write_set));
	} catch (const std::exception &ex) {
		bool rollback_ok = true;
		for (auto it = promoted_files.rbegin(); it != promoted_files.rend(); ++it) {
			try {
				fs.MoveFile(it->second, it->first);
			} catch (...) {
				rollback_ok = false;
			}
		}
		for (auto it = backed_up_files.rbegin(); it != backed_up_files.rend(); ++it) {
			try {
				fs.MoveFile(it->first, it->second);
			} catch (...) {
				rollback_ok = false;
			}
		}
		ParallelWriteCommitResult res;
		res.write_request_id = write_request_id;
		res.target = norm_target;
		const string sanitized_err = WriteCoordinator::SanitizeErrorMessage(ex.what());
		if (rollback_ok) {
			if (!files_to_backup.empty()) {
				RemoveDirectoryTreeBestEffort(fs, backup_dir);
			}
			res.outcome = WriteOutcomeState::NOT_COMMITTED;
			res.safe_error_message = sanitized_err;
		} else {
			try {
				fs.CreateDirectoriesRecursive(backup_dir);
			} catch (...) {
			}
			res.outcome = WriteOutcomeState::UNKNOWN;
			res.safe_error_message = "[COMMIT_ROLLBACK_INCOMPLETE] Directory commit failed (" + sanitized_err +
			                         ") and rollback could not restore target cleanly; staging preserved at '" +
			                         write_set.staging_namespace + "', backup at '" + backup_dir + "'";
		}
		return res;
	}

	if (!backed_up_files.empty()) {
		for (const auto &item : backed_up_files) {
			try {
				fs.TryRemoveFile(item.first);
			} catch (...) {
			}
		}
		RemoveDirectoryTreeBestEffort(fs, backup_dir);
	}
	commit_lock.Release();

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
		try {
			const string receipt_json = ReadSmallTextFile(fs, receipt_path);
			string stored_req_id;
			string stored_outcome;
			if (ExtractJsonStringField(receipt_json, "write_request_id", stored_req_id) &&
			    stored_req_id == write_request_id && ExtractJsonStringField(receipt_json, "outcome", stored_outcome) &&
			    stored_outcome == "COMMITTED") {
				rec.outcome = WriteOutcomeState::COMMITTED;
				rec.terminal = true;
				return rec;
			}
		} catch (...) {
			// Corrupt or unreadable receipt is never trusted as COMMITTED.
		}
	}

	const string backup_dir = JoinDirectoryPath(norm_target, ".duckskein_backup_" + write_request_id);
	if (fs.DirectoryExists(backup_dir)) {
		rec.outcome = WriteOutcomeState::UNKNOWN;
		rec.terminal = false;
		rec.safe_error_message = "[COMMIT_ROLLBACK_INCOMPLETE] Unresolved backup directory found at '" + backup_dir +
		                         "' without a valid commit receipt for write_request_id '" + write_request_id + "'";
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
    : state(make_shared_ptr<AdapterState>()) {
	if (table_identifier_p.empty() || ContainsNullByte(table_identifier_p)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_TABLE_IDENTIFIER",
		                    "LakehouseManifestCommitAdapter requires a non-empty table_identifier");
	}
	if (initial_version_p == NumericLimits<uint64_t>::Maximum()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_INITIAL_VERSION",
		                    "LakehouseManifestCommitAdapter initial_version cannot be UINT64_MAX");
	}
	state->config.table_identifier = std::move(table_identifier_p);
	state->config.warehouse_root = DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(warehouse_root_p);
	state->current_version = initial_version_p;
}

string LakehouseManifestCommitAdapter::BeginWrite(FileSystem &fs, const string &write_request_id, const string &) {
	ValidateWriteRequestIdForPath(write_request_id);
	const string data_dir =
	    JoinDirectoryPath(JoinDirectoryPath(state->config.warehouse_root, "data"), write_request_id);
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
	const string effective_target = target.empty() ? state->config.table_identifier : target;

	lock_guard<mutex> guard(state->lock);
	const string metadata_dir = JoinDirectoryPath(state->config.warehouse_root, "metadata");
	const string receipt_path = JoinDirectoryPath(metadata_dir, "receipt_" + write_request_id + ".json");
	fs.CreateDirectoriesRecursive(metadata_dir);

	// Serialize concurrent commits across adapter instances and OS processes via an exclusive lockfile.
	ScopedCommitLockFile commit_lock;
	const string lock_path = JoinDirectoryPath(metadata_dir, ".commit.lock");
	if (!commit_lock.TryAcquire(fs, lock_path, state->commit_lock_timeout_ms)) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		res.safe_error_message =
		    "[COMMIT_LOCK_TIMEOUT] Timed out waiting for Lakehouse manifest commit lock on '" + metadata_dir + "'";
		return res;
	}

	const LakehouseCommitFaultMode fault_mode = state->next_fault_mode;
	state->next_fault_mode = LakehouseCommitFaultMode::NONE;

	// 1. Check in-memory and durable on-disk idempotency records before OCC or fault injection so duplicate replays
	//    (including cold restarts after a crash between v{N}.json and receipt_<id>.json) never double-commit.
	const auto receipt_it = state->receipts_by_request_id.find(write_request_id);
	if (receipt_it != state->receipts_by_request_id.end()) {
		const auto &existing_snap = receipt_it->second;
		const auto content_it = state->committed_content_by_request_id.find(write_request_id);
		const string &existing_content = (content_it != state->committed_content_by_request_id.end())
		                                     ? content_it->second
		                                     : existing_snap.content_id;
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

	LakehouseStoredCommitInfo stored_info;
	const auto stored_rec = LookupOutcomeFromStorage(fs, state->config, write_request_id, &stored_info);
	if (stored_rec.outcome == WriteOutcomeState::COMMITTED && stored_info.found) {
		ParallelWriteCommitResult res;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		if (!stored_info.content_id.empty() && stored_info.content_id == write_set.content_id) {
			LakehouseSnapshot cached_snap;
			cached_snap.version = stored_info.snapshot_version;
			cached_snap.write_request_id = write_request_id;
			cached_snap.content_id = stored_info.content_id;
			cached_snap.added_files = write_set.files;
			cached_snap.total_rows = stored_info.affected_rows;
			cached_snap.total_bytes = stored_info.committed_bytes;

			state->current_version = std::max(state->current_version, stored_info.snapshot_version);
			state->receipts_by_request_id[write_request_id] = cached_snap;
			state->committed_content_by_request_id[write_request_id] = stored_info.content_id;

			if (!stored_info.from_receipt) {
				try {
					fs.CreateDirectoriesRecursive(metadata_dir);
					WriteFileAtomically(fs, receipt_path,
					                    FormatLakehouseManifestJson(state->config.table_identifier, cached_snap));
				} catch (...) {
				}
			}

			res.outcome = WriteOutcomeState::COMMITTED;
			res.committed_version = stored_info.snapshot_version;
			res.affected_rows = stored_info.affected_rows;
			res.committed_files = stored_info.committed_files > 0 ? stored_info.committed_files
			                                                      : static_cast<uint64_t>(write_set.files.size());
			res.committed_bytes = stored_info.committed_bytes;
			return res;
		}
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.safe_error_message = "[IDEMPOTENCY_REQUEST_CONFLICT] write_request_id '" + write_request_id +
		                         "' was already committed with a different write-set content_id";
		return res;
	}

	// 2. Sync current_version from durable metadata before OCC check so cold-restarted adapters never overwrite
	// v1.json.
	state->current_version = std::max(state->current_version, DiscoverHighestManifestVersion(fs, metadata_dir));

	// 3. Optimistic concurrency control check against expected_base_version when enabled.
	if (state->expected_base_version != NumericLimits<uint64_t>::Maximum() &&
	    state->expected_base_version != state->current_version) {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::NOT_COMMITTED;
		res.write_request_id = write_request_id;
		res.target = effective_target;
		res.safe_error_message = "[OCC_VERSION_CONFLICT] Expected base version " +
		                         std::to_string(state->expected_base_version) + " does not match current version " +
		                         std::to_string(state->current_version);
		return res;
	}

	// 4. Pre-commit fault injection (before atomic catalog publish).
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

	// 5. Single atomic commit point: publish metadata/v{N+1}.json first, then best-effort cache receipt_<id>.json.
	if (state->current_version >= NumericLimits<uint64_t>::Maximum() - 1ULL) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MANIFEST_VERSION_OVERFLOW",
		                    "Lakehouse manifest version has reached maximum representable snapshot version");
	}
	const uint64_t next_version = state->current_version + 1ULL;
	LakehouseSnapshot snap;
	snap.version = next_version;
	snap.write_request_id = write_request_id;
	snap.content_id = write_set.content_id;
	snap.added_files = write_set.files;
	snap.total_rows = write_set.total_rows;
	snap.total_bytes = write_set.total_bytes;

	const string manifest_json = FormatLakehouseManifestJson(state->config.table_identifier, snap);
	const string snapshot_path = JoinDirectoryPath(metadata_dir, "v" + std::to_string(next_version) + ".json");
	WriteFileAtomically(fs, snapshot_path, manifest_json);

	state->current_version = next_version;
	state->snapshots.push_back(snap);
	state->receipts_by_request_id[write_request_id] = snap;
	state->committed_content_by_request_id[write_request_id] = write_set.content_id;

	try {
		WriteFileAtomically(fs, receipt_path, manifest_json);
	} catch (...) {
		// v{N+1}.json is already durably committed; LookupOutcomeFromStorage recovers via metadata/v*.json.
	}
	commit_lock.Release();

	// 6. Post-commit response-loss fault: catalog commit succeeded durably, caller receives UNKNOWN.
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
	committed.committed_version = state->current_version;
	committed.affected_rows = snap.total_rows;
	committed.committed_files = static_cast<uint64_t>(snap.added_files.size());
	committed.committed_bytes = snap.total_bytes;
	return committed;
}

WriteOutcomeRecord LakehouseManifestCommitAdapter::LookupOutcome(FileSystem &fs, const string &write_request_id,
                                                                 const string &target) {
	ValidateWriteRequestIdForPath(write_request_id);
	const string effective_target = target.empty() ? state->config.table_identifier : target;

	{
		lock_guard<mutex> guard(state->lock);
		if (state->receipts_by_request_id.find(write_request_id) != state->receipts_by_request_id.end()) {
			WriteOutcomeRecord rec;
			rec.write_request_id = write_request_id;
			rec.target = effective_target;
			rec.outcome = WriteOutcomeState::COMMITTED;
			rec.terminal = true;
			return rec;
		}
	}

	auto rec = LookupOutcomeFromStorage(fs, state->config, write_request_id);
	rec.target = effective_target;
	return rec;
}

void LakehouseManifestCommitAdapter::AbortBestEffort(FileSystem &fs, const string &, const string &staging_dir) {
	RemoveDirectoryTreeBestEffort(fs, staging_dir);
}

void LakehouseManifestCommitAdapter::SetExpectedBaseVersion(uint64_t expected_base_version_p) {
	lock_guard<mutex> guard(state->lock);
	state->expected_base_version = expected_base_version_p;
}

void LakehouseManifestCommitAdapter::SetNextCommitFaultMode(LakehouseCommitFaultMode mode) {
	lock_guard<mutex> guard(state->lock);
	state->next_fault_mode = mode;
}

void LakehouseManifestCommitAdapter::SetCommitLockTimeoutMs(uint64_t timeout_ms) {
	lock_guard<mutex> guard(state->lock);
	state->commit_lock_timeout_ms = timeout_ms;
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

void LakehouseManifestCommitAdapter::RegisterWithWriteCoordinator(DatabaseInstance &db, FileSystem &) {
	auto coordinator = WriteCoordinator::Get(db);
	// DatabaseInstance owns WriteCoordinator and therefore always outlives registered callbacks; obtain the
	// database-scoped FileSystem on demand and hold AdapterState weakly so adapter destruction never dangles.
	DatabaseInstance *db_ptr = &db;
	const LakehouseManifestConfig config_copy = state->config;
	weak_ptr<AdapterState> weak_state = state;
	auto lookup_cb = [db_ptr, config_copy, weak_state](const string &req_id) {
		ValidateWriteRequestIdForPath(req_id);
		if (auto st = weak_state.lock()) {
			lock_guard<mutex> guard(st->lock);
			if (st->receipts_by_request_id.find(req_id) != st->receipts_by_request_id.end()) {
				WriteOutcomeRecord rec;
				rec.write_request_id = req_id;
				rec.target = config_copy.table_identifier;
				rec.outcome = WriteOutcomeState::COMMITTED;
				rec.terminal = true;
				return rec;
			}
		}
		auto &resolve_fs = FileSystem::GetFileSystem(*db_ptr);
		return LookupOutcomeFromStorage(resolve_fs, config_copy, req_id);
	};
	coordinator->RegisterResolver(config_copy.table_identifier, lookup_cb);
	if (config_copy.warehouse_root != config_copy.table_identifier) {
		coordinator->RegisterResolver(config_copy.warehouse_root, lookup_cb);
	}
}

uint64_t LakehouseManifestCommitAdapter::CurrentVersion() const {
	lock_guard<mutex> guard(state->lock);
	return state->current_version;
}

vector<LakehouseSnapshot> LakehouseManifestCommitAdapter::GetSnapshots() const {
	lock_guard<mutex> guard(state->lock);
	return state->snapshots;
}

vector<WrittenFileEntry> LakehouseManifestCommitAdapter::GetCurrentCommittedFiles() const {
	lock_guard<mutex> guard(state->lock);
	vector<WrittenFileEntry> result;
	for (const auto &snap : state->snapshots) {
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

bool IsSupportedParallelParquetCopyOptions(CopyOverwriteMode overwrite_mode,
                                           const case_insensitive_map_t<vector<Value>> &options) {
	switch (overwrite_mode) {
	case CopyOverwriteMode::COPY_ERROR_ON_CONFLICT:
	case CopyOverwriteMode::COPY_OVERWRITE:
	case CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE:
		break;
	default:
		return false;
	}

	for (const auto &entry : options) {
		const string &key = entry.first;
		const bool supported = StringUtil::CIEquals(key, "compression") || StringUtil::CIEquals(key, "codec") ||
		                       StringUtil::CIEquals(key, "row_group_size") || StringUtil::CIEquals(key, "format") ||
		                       StringUtil::CIEquals(key, "per_thread_output") ||
		                       StringUtil::CIEquals(key, "overwrite") ||
		                       StringUtil::CIEquals(key, "overwrite_or_ignore");
		if (!supported) {
			return false;
		}
	}
	return true;
}

} // namespace duckskein
} // namespace duckdb
