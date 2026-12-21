#include "duckskein/provider/write_coordinator.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <utility>

namespace duckdb {
namespace duckskein {

namespace {

bool IsWordChar(char c) {
	return StringUtil::CharacterIsAlphaNumeric(c) || c == '_' || c == '-';
}

bool IsValueStopChar(char c) {
	return StringUtil::CharacterIsSpace(c) || c == '&' || c == ';' || c == ',' || c == ')' || c == ']' || c == '}' ||
	       c == '"' || c == '\'';
}

bool MatchesCaseInsensitiveAt(const string &text, idx_t pos, const char *needle, idx_t needle_len) {
	if (pos + needle_len > text.size()) {
		return false;
	}
	for (idx_t i = 0; i < needle_len; i++) {
		if (StringUtil::CharacterToLower(text[pos + i]) != needle[i]) {
			return false;
		}
	}
	return true;
}

} // namespace

const char *WriteOutcomeStateToString(WriteOutcomeState state) {
	switch (state) {
	case WriteOutcomeState::COMMITTED:
		return "COMMITTED";
	case WriteOutcomeState::NOT_COMMITTED:
		return "NOT_COMMITTED";
	case WriteOutcomeState::UNKNOWN:
		return "UNKNOWN";
	case WriteOutcomeState::NATIVE_LOCAL_COMMIT:
		return "NATIVE_LOCAL_COMMIT";
	}
	return "UNKNOWN";
}

shared_ptr<WriteCoordinator> WriteCoordinator::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<WriteCoordinator>(ObjectType());
}

shared_ptr<WriteCoordinator> WriteCoordinator::Get(ClientContext &context) {
	return Get(DatabaseInstance::GetDatabase(context));
}

string WriteCoordinator::GenerateWriteRequestId() {
	const uint64_t seq = next_request_seq.fetch_add(1ULL);
	const auto now_ns = static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
	const string seed = StringUtil::Format("%llu:%llu:%llu", seq, now_ns, cast_pointer_to_uint64(this));
	const string digest = ComputeSha256Hex("duckskein.write_request_id", seed);
	return StringUtil::Format("dsk-wr-%llu-%s", seq, digest.substr(0, 16));
}

void WriteCoordinator::RegisterResolver(const string &target_prefix, write_outcome_resolver_t resolver) {
	if (target_prefix.empty() || !resolver) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_WRITE_RESOLVER",
		                    "target_prefix and resolver callback must both be non-empty");
	}
	lock_guard<mutex> guard(lock);
	resolvers[target_prefix] = std::move(resolver);
}

uint64_t WriteCoordinator::AllocateOutcomeSequence() {
	return next_outcome_seq.fetch_add(1ULL);
}

void WriteCoordinator::RecordWriteOutcome(connection_t connection_id, const WriteOutcomeRecord &record,
                                          uint64_t *out_seq) {
	if (record.outcome != WriteOutcomeState::NATIVE_LOCAL_COMMIT && record.write_request_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_WRITE_REQUEST_ID",
		                    "write_request_id must be non-empty for distributed write outcomes");
	}
	WriteOutcomeRecord sanitized = record;
	sanitized.safe_error_message = SanitizeErrorMessage(record.safe_error_message);
	const uint64_t seq = AllocateOutcomeSequence();

	{
		lock_guard<mutex> guard(lock);
		last_outcome_by_connection[connection_id] = SequencedWriteOutcome {seq, sanitized};
		if (!sanitized.write_request_id.empty()) {
			records_by_request_id[sanitized.write_request_id] = std::move(sanitized);
		}
	}
	if (out_seq) {
		*out_seq = seq;
	}
}

bool WriteCoordinator::GetLastWriteOutcome(connection_t connection_id, WriteOutcomeRecord &out_record) const {
	uint64_t unused_seq = 0;
	return GetLastWriteOutcomeWithSeq(connection_id, out_record, unused_seq);
}

bool WriteCoordinator::GetLastWriteOutcomeWithSeq(connection_t connection_id, WriteOutcomeRecord &out_record,
                                                  uint64_t &out_seq) const {
	lock_guard<mutex> guard(lock);
	const auto it = last_outcome_by_connection.find(connection_id);
	if (it == last_outcome_by_connection.end()) {
		return false;
	}
	out_seq = it->second.seq;
	out_record = it->second.record;
	return true;
}

write_outcome_resolver_t WriteCoordinator::FindMatchingResolverLocked(const string &key) const {
	write_outcome_resolver_t best_resolver;
	idx_t best_len = 0;
	write_outcome_resolver_t wildcard_resolver;

	for (const auto &entry : resolvers) {
		if (entry.first == "*") {
			wildcard_resolver = entry.second;
			continue;
		}
		if (!key.empty() && StringUtil::StartsWith(key, entry.first) && entry.first.size() > best_len) {
			best_len = entry.first.size();
			best_resolver = entry.second;
		}
	}
	if (best_resolver) {
		return best_resolver;
	}
	return wildcard_resolver;
}

WriteOutcomeRecord WriteCoordinator::ResolveWrite(const string &write_request_id) const {
	if (write_request_id.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "EMPTY_WRITE_REQUEST_ID",
		                    "write_request_id must be non-empty");
	}

	write_outcome_resolver_t resolver;
	vector<std::pair<string, write_outcome_resolver_t>> probed_resolvers;
	string fallback_target;
	{
		lock_guard<mutex> guard(lock);
		const auto it = records_by_request_id.find(write_request_id);
		if (it != records_by_request_id.end()) {
			if (it->second.terminal) {
				return it->second;
			}
			fallback_target = it->second.target;
			resolver = FindMatchingResolverLocked(fallback_target);
		} else {
			resolver = FindMatchingResolverLocked(write_request_id);
			if (!resolver && !resolvers.empty()) {
				probed_resolvers.reserve(resolvers.size());
				for (const auto &entry : resolvers) {
					probed_resolvers.emplace_back(entry.first, entry.second);
				}
				std::sort(probed_resolvers.begin(), probed_resolvers.end(),
				          [](const auto &a, const auto &b) { return a.first < b.first; });
			}
		}
	}

	if (resolver) {
		// Invoke resolver outside lock to prevent lock inversion if the provider callback re-enters.
		WriteOutcomeRecord resolved = resolver(write_request_id);
		if (resolved.write_request_id.empty()) {
			resolved.write_request_id = write_request_id;
		}
		if (resolved.target.empty()) {
			resolved.target = fallback_target;
		}
		resolved.safe_error_message = SanitizeErrorMessage(resolved.safe_error_message);
		return resolved;
	}

	if (!probed_resolvers.empty()) {
		bool any_succeeded = false;
		WriteOutcomeRecord not_committed_fallback;
		for (const auto &entry : probed_resolvers) {
			WriteOutcomeRecord candidate;
			try {
				candidate = entry.second(write_request_id);
			} catch (...) {
				continue;
			}
			if (candidate.write_request_id.empty()) {
				candidate.write_request_id = write_request_id;
			}
			if (candidate.target.empty()) {
				candidate.target = entry.first;
			}
			candidate.safe_error_message = SanitizeErrorMessage(candidate.safe_error_message);
			if (candidate.outcome == WriteOutcomeState::COMMITTED || candidate.outcome == WriteOutcomeState::UNKNOWN) {
				lock_guard<mutex> guard(lock);
				records_by_request_id[write_request_id] = candidate;
				return candidate;
			}
			if (!any_succeeded) {
				not_committed_fallback = std::move(candidate);
				any_succeeded = true;
			}
		}
		if (any_succeeded) {
			return not_committed_fallback;
		}
	}

	ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "WRITE_RESOLVER_NOT_FOUND",
	                    "no write outcome resolver registered for write_request_id '" + write_request_id + "'");
}

string WriteCoordinator::SanitizeErrorMessage(const string &raw_message) {
	if (raw_message.empty()) {
		return string();
	}

	static constexpr const char *SENSITIVE_KEYS[] = {"aws_secret_access_key",
	                                                 "x-amz-security-token",
	                                                 "x-amz-credential",
	                                                 "x-amz-signature",
	                                                 "resolution_token",
	                                                 "provider_token",
	                                                 "session_token",
	                                                 "refresh_token",
	                                                 "access_token",
	                                                 "authorization",
	                                                 "auth_token",
	                                                 "secret_key",
	                                                 "signature",
	                                                 "id_token",
	                                                 "password",
	                                                 "api_key",
	                                                 "apikey",
	                                                 "passwd",
	                                                 "secret",
	                                                 "token"};
	static constexpr const char *AUTH_SCHEMES[] = {"bearer ", "basic "};

	string out;
	out.reserve(raw_message.size());
	idx_t i = 0;
	const idx_t n = raw_message.size();

	while (i < n) {
		// Redact query parameters on URLs/signed URIs (e.g., https://...?, s3://...?).
		if (i + 3 <= n && raw_message[i] == ':' && raw_message[i + 1] == '/' && raw_message[i + 2] == '/') {
			idx_t j = i + 3;
			idx_t query_pos = string::npos;
			while (j < n && !StringUtil::CharacterIsSpace(raw_message[j]) && raw_message[j] != '"' &&
			       raw_message[j] != '\'' && raw_message[j] != ')' && raw_message[j] != ']' && raw_message[j] != '}' &&
			       raw_message[j] != ',' && raw_message[j] != ';') {
				if (raw_message[j] == '?' && query_pos == string::npos) {
					query_pos = j;
				}
				j++;
			}
			if (query_pos != string::npos) {
				out.append(raw_message, i, query_pos - i + 1);
				out.append("[REDACTED]");
				i = j;
				continue;
			}
		}

		const bool at_word_start = (i == 0 || !IsWordChar(raw_message[i - 1]));
		if (at_word_start) {
			bool matched = false;
			for (const char *scheme : AUTH_SCHEMES) {
				const idx_t slen = std::strlen(scheme);
				if (MatchesCaseInsensitiveAt(raw_message, i, scheme, slen)) {
					out.append(raw_message, i, slen);
					idx_t j = i + slen;
					while (j < n && StringUtil::CharacterIsSpace(raw_message[j])) {
						out.push_back(raw_message[j++]);
					}
					while (j < n && !IsValueStopChar(raw_message[j])) {
						j++;
					}
					out.append("[REDACTED]");
					i = j;
					matched = true;
					break;
				}
			}
			if (matched) {
				continue;
			}

			for (const char *key : SENSITIVE_KEYS) {
				const idx_t klen = std::strlen(key);
				if (!MatchesCaseInsensitiveAt(raw_message, i, key, klen)) {
					continue;
				}
				idx_t j = i + klen;
				while (j < n && (raw_message[j] == ' ' || raw_message[j] == '\t')) {
					j++;
				}
				if (j >= n || (raw_message[j] != '=' && raw_message[j] != ':')) {
					continue;
				}
				j++;
				while (j < n && (raw_message[j] == ' ' || raw_message[j] == '\t')) {
					j++;
				}
				out.append(raw_message, i, j - i);
				if (j < n && (raw_message[j] == '"' || raw_message[j] == '\'')) {
					const char quote = raw_message[j++];
					out.push_back(quote);
					while (j < n && raw_message[j] != quote) {
						j++;
					}
					out.append("[REDACTED]");
					if (j < n && raw_message[j] == quote) {
						out.push_back(quote);
						j++;
					}
				} else {
					// Consume two-token Authorization schemes (e.g., "Authorization: Bearer <secret>").
					for (const char *scheme : AUTH_SCHEMES) {
						const idx_t slen = std::strlen(scheme);
						if (MatchesCaseInsensitiveAt(raw_message, j, scheme, slen)) {
							j += slen;
							while (j < n && StringUtil::CharacterIsSpace(raw_message[j])) {
								j++;
							}
							break;
						}
					}
					while (j < n && !IsValueStopChar(raw_message[j])) {
						j++;
					}
					out.append("[REDACTED]");
				}
				i = j;
				matched = true;
				break;
			}
			if (matched) {
				continue;
			}
		}

		out.push_back(raw_message[i++]);
	}

	return out;
}

WriteOutcomeContextState::WriteOutcomeContextState(shared_ptr<WriteCoordinator> coordinator_p)
    : coordinator(std::move(coordinator_p)) {
	if (!coordinator) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "NULL_WRITE_COORDINATOR",
		                    "WriteOutcomeContextState requires a non-null WriteCoordinator");
	}
}

shared_ptr<WriteOutcomeContextState>
WriteOutcomeContextState::AttachToContext(ClientContext &context, shared_ptr<WriteCoordinator> coordinator_p) {
	auto coord = coordinator_p ? std::move(coordinator_p) : WriteCoordinator::Get(context);
	return context.registered_state->GetOrCreate<WriteOutcomeContextState>(STATE_KEY, std::move(coord));
}

void WriteOutcomeContextState::TransactionOutcomeUnknown(MetaTransaction &, ClientContext &context,
                                                         AttachedDatabase &db, const string &write_request_id,
                                                         const ErrorData &error) {
	WriteOutcomeRecord record;
	record.write_request_id = write_request_id.empty() ? coordinator->GenerateWriteRequestId() : write_request_id;
	record.target = db.GetName().GetIdentifierName();
	record.outcome = WriteOutcomeState::UNKNOWN;
	record.terminal = false;
	record.safe_error_message = WriteCoordinator::SanitizeErrorMessage(
	    error.HasError() ? error.RawMessage() : string("commit outcome unknown"));
	coordinator->RecordWriteOutcome(context.GetConnectionId(), record);
}

} // namespace duckskein
} // namespace duckdb
