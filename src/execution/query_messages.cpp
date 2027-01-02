#include "duckskein/execution/query_messages.hpp"

#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/logical_type_info.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/secret/default_secrets.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/path_util.hpp"

#include <map>
#include <set>
#include <tuple>

namespace duckdb {
namespace duckskein {

string LocalBuildId() {
	string version;
#ifdef EXT_VERSION_DUCKSKEIN
	version = EXT_VERSION_DUCKSKEIN;
#endif
	return string(DuckDB::SourceID()) + "/" + version;
}

void StopQueryMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "discard_files", discard_files);
	serializer.WriteProperty(101, "end_session", end_session);
}

StopQueryMessage StopQueryMessage::Deserialize(Deserializer &deserializer) {
	StopQueryMessage result;
	deserializer.ReadProperty(100, "discard_files", result.discard_files);
	deserializer.ReadPropertyWithDefault(101, "end_session", result.end_session);
	return result;
}

void FileCreatedMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "path", path);
}

FileCreatedMessage FileCreatedMessage::Deserialize(Deserializer &deserializer) {
	FileCreatedMessage result;
	deserializer.ReadProperty(100, "path", result.path);
	return result;
}

namespace {

constexpr idx_t MAX_RANGE_SAMPLE_COUNT = 4096;
constexpr idx_t MAX_RANGE_SPLITTER_COUNT = 65536;
constexpr idx_t MAX_RANGE_PAYLOAD_BYTES = 16ULL * 1024ULL * 1024ULL;
constexpr idx_t MAX_HALO_REQUEST_COUNT = 65536;
constexpr idx_t MAX_ADAPTIVE_HASHES = 64;
constexpr idx_t MAX_QUERY_WORKERS = 1024;
constexpr idx_t MAX_QUERY_SETTINGS = 256;
constexpr idx_t MAX_QUERY_TASKS = 512;
constexpr idx_t MAX_QUERY_EXCHANGES = 1024;
constexpr idx_t MAX_QUERY_FILTERS = 1024;
constexpr idx_t MAX_QUERY_SECRETS = 256;
constexpr idx_t MAX_SECRET_ENTRIES = 256;

template <class T>
vector<T> ReadBoundedList(Deserializer &deserializer, field_id_t field_id, const char *tag, idx_t max_count,
                          const char *label, bool optional = false) {
	vector<T> result;
	const auto read_elem = [&](Deserializer::List &list, idx_t i) {
		if (i >= max_count) {
			throw SerializationException("too many %s", label);
		}
		result.push_back(list.ReadElement<T>());
	};
	if (optional) {
		deserializer.ReadOptionalList(field_id, tag, read_elem);
	} else {
		deserializer.ReadList(field_id, tag, read_elem);
	}
	return result;
}

vector<string> ReadBoundedStrings(Deserializer &deserializer, field_id_t field_id, const char *tag, idx_t max_count,
                                  idx_t max_bytes, const char *label, bool optional = false) {
	vector<string> result;
	idx_t total_bytes = 0;
	const auto read_elem = [&](Deserializer::List &list, idx_t i) {
		if (i >= max_count) {
			throw SerializationException("too many %s", label);
		}
		auto item = list.ReadElement<string>();
		if (item.size() > max_bytes - total_bytes) {
			throw SerializationException("%s exceed maximum byte size", label);
		}
		total_bytes += item.size();
		result.push_back(std::move(item));
	};
	if (optional) {
		deserializer.ReadOptionalList(field_id, tag, read_elem);
	} else {
		deserializer.ReadList(field_id, tag, read_elem);
	}
	return result;
}

} // namespace

void RangeSampleMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "exchange", exchange);
	serializer.WriteProperty(101, "total_rows", total_rows);
	serializer.WriteProperty(102, "keys", keys);
}

RangeSampleMessage RangeSampleMessage::Deserialize(Deserializer &deserializer) {
	RangeSampleMessage result;
	deserializer.ReadProperty(100, "exchange", result.exchange);
	deserializer.ReadProperty(101, "total_rows", result.total_rows);
	result.keys = ReadBoundedStrings(deserializer, 102, "keys", MAX_RANGE_SAMPLE_COUNT, MAX_RANGE_PAYLOAD_BYTES,
	                                 "range sample keys");
	if (result.total_rows == 0 && !result.keys.empty()) {
		throw SerializationException("range sample row count and key list are inconsistent");
	}
	return result;
}

void RangeSplittersMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "exchange", exchange);
	serializer.WriteProperty(101, "splitters", splitters);
}

RangeSplittersMessage RangeSplittersMessage::Deserialize(Deserializer &deserializer) {
	RangeSplittersMessage result;
	deserializer.ReadProperty(100, "exchange", result.exchange);
	result.splitters = ReadBoundedStrings(deserializer, 101, "splitters", MAX_RANGE_SPLITTER_COUNT,
	                                      MAX_RANGE_PAYLOAD_BYTES, "range splitters");
	for (idx_t i = 1; i < result.splitters.size(); i++) {
		if (UnsignedByteLess(result.splitters[i], result.splitters[i - 1])) {
			throw SerializationException("range splitters are not monotonic");
		}
	}
	return result;
}

void WindowSummaryMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteObject(101, "summary", [&](Serializer &object) { summary.Serialize(object); });
}

WindowSummaryMessage WindowSummaryMessage::Deserialize(Deserializer &deserializer) {
	WindowSummaryMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadObject(101, "summary",
	                        [&](Deserializer &object) { result.summary = WindowSummaryData::Deserialize(object); });
	return result;
}

void WindowPatchMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteObject(101, "patch", [&](Serializer &object) { patch.Serialize(object); });
}

WindowPatchMessage WindowPatchMessage::Deserialize(Deserializer &deserializer) {
	WindowPatchMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadObject(101, "patch",
	                        [&](Deserializer &object) { result.patch = WindowPatchData::Deserialize(object); });
	return result;
}

void WindowHaloInfoMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteObject(101, "info", [&](Serializer &object) { info.Serialize(object); });
	serializer.WriteProperty(102, "has_more", has_more);
}

WindowHaloInfoMessage WindowHaloInfoMessage::Deserialize(Deserializer &deserializer) {
	WindowHaloInfoMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadObject(101, "info",
	                        [&](Deserializer &object) { result.info = WindowHaloInfoData::Deserialize(object); });
	deserializer.ReadPropertyWithDefault(102, "has_more", result.has_more);
	if (result.has_more && result.info.head_chunks.empty() && result.info.tail_chunks.empty()) {
		throw SerializationException("empty continuation window halo info frame");
	}
	return result;
}

void WindowHaloRequestMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteProperty(101, "requests", requests);
}

WindowHaloRequestMessage WindowHaloRequestMessage::Deserialize(Deserializer &deserializer) {
	WindowHaloRequestMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	result.requests = ReadBoundedList<WindowHaloRangeSliceRequest>(
	    deserializer, 101, "requests", MAX_HALO_REQUEST_COUNT, "window halo range requests");
	return result;
}

void WindowHaloSliceMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteProperty(101, "target_producer_idx", target_producer_idx);
	serializer.WriteProperty(102, "is_leading", is_leading);
	serializer.WriteProperty(103, "chunks", chunks);
	serializer.WriteProperty(104, "has_more", has_more);
}

WindowHaloSliceMessage WindowHaloSliceMessage::Deserialize(Deserializer &deserializer) {
	WindowHaloSliceMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadProperty(101, "target_producer_idx", result.target_producer_idx);
	deserializer.ReadProperty(102, "is_leading", result.is_leading);
	result.chunks = ReadBoundedStrings(deserializer, 103, "chunks", MAX_HALO_FRAME_CHUNKS, MAX_HALO_TOTAL_BYTES,
	                                   "window halo slice chunks");
	deserializer.ReadPropertyWithDefault(104, "has_more", result.has_more);
	ValidateHaloFrameChunks(result.chunks, {}, "slice");
	if (result.has_more && result.chunks.empty()) {
		throw SerializationException("empty continuation window halo slice frame");
	}
	return result;
}

void WindowHaloDataMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteObject(101, "delivery", [&](Serializer &object) { delivery.Serialize(object); });
	serializer.WriteProperty(102, "has_more", has_more);
}

WindowHaloDataMessage WindowHaloDataMessage::Deserialize(Deserializer &deserializer) {
	WindowHaloDataMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadObject(101, "delivery",
	                        [&](Deserializer &object) { result.delivery = WindowHaloDelivery::Deserialize(object); });
	deserializer.ReadPropertyWithDefault(102, "has_more", result.has_more);
	if (result.has_more && result.delivery.leading_chunks.empty() && result.delivery.trailing_chunks.empty()) {
		throw SerializationException("empty continuation window halo data frame");
	}
	return result;
}

void CancelStageMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
}

CancelStageMessage CancelStageMessage::Deserialize(Deserializer &deserializer) {
	CancelStageMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	return result;
}

void AdaptiveBuildStatsMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "pair_id", pair_id);
	serializer.WriteProperty(101, "rows", rows);
	serializer.WriteProperty(102, "bytes", bytes);
	serializer.WriteProperty(103, "overflowed", overflowed);
}

AdaptiveBuildStatsMessage AdaptiveBuildStatsMessage::Deserialize(Deserializer &deserializer) {
	AdaptiveBuildStatsMessage result;
	deserializer.ReadProperty(100, "pair_id", result.pair_id);
	deserializer.ReadProperty(101, "rows", result.rows);
	deserializer.ReadProperty(102, "bytes", result.bytes);
	deserializer.ReadProperty(103, "overflowed", result.overflowed);
	return result;
}

void AdaptiveHashCount::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "hash", hash);
	serializer.WriteProperty(101, "count", count);
}

AdaptiveHashCount AdaptiveHashCount::Deserialize(Deserializer &deserializer) {
	AdaptiveHashCount result;
	deserializer.ReadProperty(100, "hash", result.hash);
	deserializer.ReadProperty(101, "count", result.count);
	return result;
}

void AdaptiveProbeStatsMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "pair_id", pair_id);
	serializer.WriteProperty(101, "sampled_rows", sampled_rows);
	serializer.WriteProperty(102, "top_hashes", top_hashes);
}

AdaptiveProbeStatsMessage AdaptiveProbeStatsMessage::Deserialize(Deserializer &deserializer) {
	AdaptiveProbeStatsMessage result;
	deserializer.ReadProperty(100, "pair_id", result.pair_id);
	deserializer.ReadProperty(101, "sampled_rows", result.sampled_rows);
	result.top_hashes = ReadBoundedList<AdaptiveHashCount>(deserializer, 102, "top_hashes", MAX_ADAPTIVE_HASHES,
	                                                       "adaptive probe heavy-hitter hashes");
	if (result.sampled_rows == 0 && !result.top_hashes.empty()) {
		throw SerializationException("adaptive probe stats row count and heavy-hitter list are inconsistent");
	}
	unordered_set<uint64_t> seen;
	idx_t count_sum = 0;
	for (const auto &hc : result.top_hashes) {
		if (hc.count == 0 || hc.count > result.sampled_rows || !seen.insert(hc.hash).second ||
		    hc.count > result.sampled_rows - count_sum) {
			throw SerializationException("malformed adaptive probe heavy-hitter counts");
		}
		count_sum += hc.count;
	}
	return result;
}

void AdaptiveRouteMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "pair_id", pair_id);
	serializer.WriteProperty<uint8_t>(101, "mode", static_cast<uint8_t>(mode));
	serializer.WriteProperty(102, "hot_hashes", hot_hashes);
}

AdaptiveRouteMessage AdaptiveRouteMessage::Deserialize(Deserializer &deserializer) {
	AdaptiveRouteMessage result;
	deserializer.ReadProperty(100, "pair_id", result.pair_id);
	const auto raw_mode = deserializer.ReadProperty<uint8_t>(101, "mode");
	if (raw_mode > static_cast<uint8_t>(AdaptiveRouteMode::HYBRID_SKEW)) {
		throw SerializationException("unknown adaptive route mode");
	}
	result.mode = static_cast<AdaptiveRouteMode>(raw_mode);
	result.hot_hashes =
	    ReadBoundedList<uint64_t>(deserializer, 102, "hot_hashes", MAX_ADAPTIVE_HASHES, "adaptive hot hashes");
	if (result.mode != AdaptiveRouteMode::HYBRID_SKEW && !result.hot_hashes.empty()) {
		throw SerializationException("hot hashes are only valid for HYBRID_SKEW adaptive routing");
	}
	if (result.mode == AdaptiveRouteMode::HYBRID_SKEW && result.hot_hashes.empty()) {
		throw SerializationException("HYBRID_SKEW adaptive routing requires at least one hot hash");
	}
	unordered_set<uint64_t> seen;
	for (const auto h : result.hot_hashes) {
		if (!seen.insert(h).second) {
			throw SerializationException("duplicate hot hash in adaptive route message");
		}
	}
	return result;
}

void ThrowMalformedMessage(const std::exception &error) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE", ErrorData(error).RawMessage());
}

void HelloReply::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "build_id", build_id);
	serializer.WriteProperty(101, "active_queries", active_queries);
	serializer.WriteProperty(102, "problem", problem);
}

HelloReply HelloReply::Deserialize(Deserializer &deserializer) {
	HelloReply result;
	deserializer.ReadProperty(100, "build_id", result.build_id);
	deserializer.ReadProperty(101, "active_queries", result.active_queries);
	deserializer.ReadProperty(102, "problem", result.problem);
	return result;
}

void StageTask::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteProperty(101, "plan", plan);
}

StageTask StageTask::Deserialize(Deserializer &deserializer) {
	StageTask result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadProperty(101, "plan", result.plan);
	return result;
}

void StartQueryMessage::Serialize(Serializer &serializer) const {
	// All versions must begin with this field. See CheckBuild.
	serializer.WriteProperty(100, "build_id", build_id);
	serializer.WriteProperty(101, "query_id", query_id);
	serializer.WriteProperty(102, "position", position);
	serializer.WriteProperty(103, "workers", workers);
	serializer.WriteList(104, "settings", session.entries.size(), [&](Serializer::List &list, idx_t i) {
		list.WriteObject([&](Serializer &object) {
			object.WriteProperty(100, "name", session.entries[i].name);
			object.WriteProperty(101, "value", session.entries[i].value);
		});
	});
	serializer.WriteProperty(105, "transaction_start", transaction_start.value);
	serializer.WriteProperty(106, "exchange_credit_bytes", exchange_credit_bytes);
	serializer.WriteProperty(107, "spool_directory", spool_directory);
	serializer.WriteProperty(108, "tasks", tasks);
	serializer.WriteProperty(109, "exchanges", exchanges);
	serializer.WriteProperty(110, "filters", filters);
	serializer.WriteProperty(111, "new_directory", new_directory);
	serializer.WritePropertyWithDefault(112, "serialized_secrets", serialized_secrets);
	serializer.WriteProperty(113, "runtime_filter_max_wait_ms", runtime_filter_max_wait_ms);
	serializer.WriteProperty(114, "exchange_compression", exchange_compression);
}

StartQueryMessage StartQueryMessage::Deserialize(Deserializer &deserializer) {
	StartQueryMessage result;
	deserializer.ReadProperty(100, "build_id", result.build_id);
	deserializer.ReadProperty(101, "query_id", result.query_id);
	deserializer.ReadProperty(102, "position", result.position);
	result.workers = ReadBoundedList<string>(deserializer, 103, "workers", MAX_QUERY_WORKERS, "query workers");
	deserializer.ReadList(104, "settings", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_QUERY_SETTINGS) {
			throw SerializationException("too many query session settings");
		}
		list.ReadObject([&](Deserializer &object) {
			SessionSemanticsEntry entry;
			object.ReadProperty(100, "name", entry.name);
			entry.value = object.ReadProperty<CheckedWireScalarValue>(101, "value").value;
			result.session.entries.push_back(std::move(entry));
		});
	});
	result.transaction_start = timestamp_t(deserializer.ReadProperty<int64_t>(105, "transaction_start"));
	deserializer.ReadProperty(106, "exchange_credit_bytes", result.exchange_credit_bytes);
	deserializer.ReadProperty(107, "spool_directory", result.spool_directory);
	result.tasks = ReadBoundedList<StageTask>(deserializer, 108, "tasks", MAX_QUERY_TASKS, "query stage tasks");
	result.exchanges =
	    ReadBoundedList<Exchange>(deserializer, 109, "exchanges", MAX_QUERY_EXCHANGES, "query exchanges");
	result.filters =
	    ReadBoundedList<RuntimeFilter>(deserializer, 110, "filters", MAX_QUERY_FILTERS, "query runtime filters");
	deserializer.ReadProperty(111, "new_directory", result.new_directory);
	result.serialized_secrets = ReadBoundedList<string>(deserializer, 112, "serialized_secrets", MAX_QUERY_SECRETS,
	                                                    "query secrets", /*optional=*/true);
	deserializer.ReadProperty(113, "runtime_filter_max_wait_ms", result.runtime_filter_max_wait_ms);
	if (result.runtime_filter_max_wait_ms > MAX_RUNTIME_FILTER_MAX_WAIT_MS) {
		throw SerializationException("runtime filter wait limit is out of range");
	}
	deserializer.ReadProperty(114, "exchange_compression", result.exchange_compression);
	if (result.workers.empty() || result.position >= result.workers.size()) {
		throw SerializationException("worker position is out of range");
	}
	unordered_set<uint32_t> seen_stages;
	for (const auto &task : result.tasks) {
		if (task.stage >= result.exchanges.size()) {
			throw SerializationException("stage task refers to an unknown exchange");
		}
		if (!seen_stages.insert(task.stage).second) {
			throw SerializationException("duplicate stage task");
		}
		const auto &producers = result.exchanges[task.stage].producers;
		if (std::find(producers.begin(), producers.end(), result.position) == producers.end()) {
			throw SerializationException("stage task worker is not a producer of its exchange");
		}
	}
	for (const auto &filter : result.filters) {
		if (filter.stage.IsValid() && filter.stage.GetIndex() >= result.exchanges.size()) {
			throw SerializationException("runtime filter refers to an unknown stage");
		}
		for (const auto &target : filter.targets) {
			if (target.stage >= result.exchanges.size()) {
				throw SerializationException("runtime filter target refers to an unknown stage");
			}
		}
	}
	return result;
}

void StartQueryMessage::CheckBuild(const AllocatedData &payload) {
	string build_id;
	try {
		BytesReadStream stream(payload.get(), payload.GetSize());
		BinaryDeserializer deserializer(stream);
		WireLimitsGuard limits(deserializer, stream);
		deserializer.Begin();
		deserializer.ReadProperty(100, "build_id", build_id);
	} catch (const std::exception &ex) {
		ThrowMalformedMessage(ex);
	}
	if (build_id != LocalBuildId()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "BUILD_MISMATCH",
		                    "the Coordinator runs the build '" + build_id + "' and this Worker the build '" +
		                        LocalBuildId() + "'");
	}
}

void JoinQueryMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "query_id", query_id);
	serializer.WriteProperty(101, "position", position);
}

JoinQueryMessage JoinQueryMessage::Deserialize(Deserializer &deserializer) {
	JoinQueryMessage result;
	deserializer.ReadProperty(100, "query_id", result.query_id);
	deserializer.ReadProperty(101, "position", result.position);
	return result;
}

void RuntimeFilterMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "id", id);
	serializer.WriteObject(101, "filter", [&](Serializer &object) { filter->Serialize(object); });
}

RuntimeFilterMessage RuntimeFilterMessage::Deserialize(Deserializer &deserializer) {
	RuntimeFilterMessage result;
	deserializer.ReadProperty(100, "id", result.id);
	deserializer.ReadObject(101, "filter",
	                        [&](Deserializer &object) { result.filter = JoinKeyFilter::Deserialize(object); });
	return result;
}

void StageFinishedMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteProperty(101, "rows", rows);
	serializer.WriteProperty(102, "bytes", bytes);
}

StageFinishedMessage StageFinishedMessage::Deserialize(Deserializer &deserializer) {
	StageFinishedMessage result;
	deserializer.ReadProperty(100, "stage", result.stage);
	result.rows = ReadBoundedList<idx_t>(deserializer, 101, "rows", MAX_QUERY_EXCHANGES, "too many stage row counters");
	deserializer.ReadProperty(102, "bytes", result.bytes);
	return result;
}

void QueryFailedMessage::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "error", Exception::ToJSON(error.ExtraInfo(), error.Type(), error.RawMessage()));
}

QueryFailedMessage QueryFailedMessage::Deserialize(Deserializer &deserializer) {
	ErrorData error(deserializer.ReadProperty<string>(100, "error"));
	switch (error.Type()) {
	case ExceptionType::INVALID:
		// not an exception of DuckDB
	case ExceptionType::INTERNAL:
	case ExceptionType::FATAL:
		return {MakeDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "WORKER_FAILED", error.RawMessage())};
	default:
		return {std::move(error)};
	}
}

namespace {

const vector<string> &StorageSecretTypes() {
	static const vector<string> TYPES = {"s3", "gcs", "r2", "aws", "azure", "http", "huggingface"};
	return TYPES;
}

// Maps a remote URI scheme to the exact storage secret type(s) that may authenticate it so unrelated default secrets
// (such as empty-scope `TYPE http` bearer tokens) are never forwarded on `s3://` or other schemes.
vector<string> SecretTypesForPath(const string &path) {
	const auto pos = path.find("://");
	if (pos == string::npos) {
		return {};
	}
	const auto scheme = StringUtil::Lower(path.substr(0, pos));
	if (scheme == "s3" || scheme == "s3a" || scheme == "s3n") {
		return {"s3", "aws"};
	}
	if (scheme == "gs" || scheme == "gcs") {
		return {"gcs"};
	}
	if (scheme == "r2") {
		return {"r2"};
	}
	if (scheme == "az" || scheme == "abfs" || scheme == "abfss" || scheme == "azure") {
		return {"azure"};
	}
	if (scheme == "http" || scheme == "https") {
		return {"http"};
	}
	if (scheme == "hf") {
		return {"huggingface"};
	}
	return {};
}

bool IsAllowedStorageSecretType(const Identifier &type) {
	const auto lower = StringUtil::Lower(type.GetIdentifierName());
	for (const auto &allowed : StorageSecretTypes()) {
		if (lower == allowed) {
			return true;
		}
	}
	return false;
}

string SerializeSecretBlob(const BaseSecret &secret) {
	MemoryStream stream;
	BinarySerializer serializer(stream);
	serializer.Begin();
	secret.Serialize(serializer);
	serializer.End();
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

constexpr idx_t MAX_SECRET_STRUCT_FIELDS = 256;

struct StrictSecretType {
	LogicalType type;

	static StrictSecretType Deserialize(Deserializer &deserializer);
};

// Strict LogicalTypeInfo wire parser for forwarded KEY_VALUE_SECRET payloads. Only STRING, DECIMAL, LIST, and STRUCT
// type infos are accepted; deleted tag 102 (modifiers) and tag 103 (extension_info) are never read so
// BinaryDeserializer's OnObjectEnd() rejects any payload carrying them.
struct StrictSecretTypeInfo {
	unique_ptr<LogicalTypeInfo> info;

	static unique_ptr<StrictSecretTypeInfo> Deserialize(Deserializer &deserializer) {
		const auto info_type = deserializer.ReadProperty<LogicalTypeInfoType>(100, "type");
		const auto alias = deserializer.ReadPropertyWithDefault<string>(101, "alias");
		if (!alias.empty()) {
			throw SerializationException("secret type aliases are not allowed");
		}
		auto wrapper = make_uniq<StrictSecretTypeInfo>();
		switch (info_type) {
		case LogicalTypeInfoType::STRING_TYPE_INFO: {
			auto collation = deserializer.ReadPropertyWithDefault<string>(200, "collation");
			if (!Value::StringIsValid(collation)) {
				throw SerializationException("secret VARCHAR collation contains invalid UTF-8");
			}
			wrapper->info = make_uniq<StringTypeInfo>(std::move(collation));
			return wrapper;
		}
		case LogicalTypeInfoType::DECIMAL_TYPE_INFO: {
			const auto width = deserializer.ReadPropertyWithDefault<uint8_t>(200, "width");
			const auto scale = deserializer.ReadPropertyWithDefault<uint8_t>(201, "scale");
			if (!Decimal::IsValidWidthScale(width, scale)) {
				throw SerializationException("invalid DECIMAL width/scale in secret");
			}
			wrapper->info = make_uniq<DecimalTypeInfo>(width, scale);
			return wrapper;
		}
		case LogicalTypeInfoType::LIST_TYPE_INFO: {
			auto child = deserializer.ReadProperty<StrictSecretType>(200, "child_type");
			wrapper->info = make_uniq<ListTypeInfo>(std::move(child.type));
			return wrapper;
		}
		case LogicalTypeInfoType::STRUCT_TYPE_INFO: {
			child_list_t<LogicalType> child_types;
			case_insensitive_set_t seen_names;
			deserializer.ReadOptionalList(200, "child_types", [&](Deserializer::List &list, idx_t i) {
				if (i >= MAX_SECRET_STRUCT_FIELDS) {
					throw SerializationException("secret STRUCT exceeds maximum field count");
				}
				list.ReadObject([&](Deserializer &elem) {
					auto field_name = elem.ReadProperty<string>(0, "first");
					auto field_type = elem.ReadProperty<StrictSecretType>(1, "second");
					if (field_name.empty() || !Value::StringIsValid(field_name) ||
					    !seen_names.insert(field_name).second) {
						throw SerializationException("invalid secret STRUCT field name");
					}
					child_types.emplace_back(std::move(field_name), std::move(field_type.type));
				});
			});
			if (child_types.empty()) {
				throw SerializationException("secret STRUCT must have at least one field");
			}
			wrapper->info = make_uniq<StructTypeInfo>(std::move(child_types));
			return wrapper;
		}
		default:
			throw SerializationException("disallowed LogicalTypeInfo in secret");
		}
	}
};

StrictSecretType StrictSecretType::Deserialize(Deserializer &deserializer) {
	const auto id = deserializer.ReadProperty<LogicalTypeId>(100, "id");
	auto type_info_wrapper = deserializer.ReadPropertyWithDefault<unique_ptr<StrictSecretTypeInfo>>(101, "type_info");
	auto type_info = type_info_wrapper ? std::move(type_info_wrapper->info) : nullptr;
	switch (id) {
	case LogicalTypeId::SQLNULL:
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::UHUGEINT:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::BLOB:
	case LogicalTypeId::BIT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::INTERVAL:
	case LogicalTypeId::UUID:
	case LogicalTypeId::ANY:
		if (type_info) {
			throw SerializationException("unexpected type_info on scalar secret type");
		}
		return StrictSecretType {LogicalType(id)};
	case LogicalTypeId::VARCHAR:
		if (type_info && type_info->type != LogicalTypeInfoType::STRING_TYPE_INFO) {
			throw SerializationException("secret VARCHAR only allows STRING_TYPE_INFO");
		}
		return StrictSecretType {type_info ? LogicalType(id, std::move(type_info)) : LogicalType::VARCHAR};
	case LogicalTypeId::DECIMAL:
		if (!type_info || type_info->type != LogicalTypeInfoType::DECIMAL_TYPE_INFO) {
			throw SerializationException("secret DECIMAL requires DECIMAL_TYPE_INFO");
		}
		return StrictSecretType {LogicalType(id, std::move(type_info))};
	case LogicalTypeId::LIST:
		if (!type_info || type_info->type != LogicalTypeInfoType::LIST_TYPE_INFO) {
			throw SerializationException("secret LIST requires LIST_TYPE_INFO");
		}
		return StrictSecretType {LogicalType(id, std::move(type_info))};
	case LogicalTypeId::STRUCT:
		if (!type_info || type_info->type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("secret STRUCT requires STRUCT_TYPE_INFO");
		}
		return StrictSecretType {LogicalType(id, std::move(type_info))};
	case LogicalTypeId::MAP: {
		if (!type_info || type_info->type != LogicalTypeInfoType::LIST_TYPE_INFO) {
			throw SerializationException("secret MAP requires LIST_TYPE_INFO");
		}
		const auto &child = type_info->Cast<ListTypeInfo>().child_type;
		if (child.id() != LogicalTypeId::STRUCT || child.GetTypeInfo().type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
			throw SerializationException("secret MAP child must be STRUCT");
		}
		const auto &fields = StructType::GetChildTypes(child);
		if (fields.size() != 2 || fields[0].first != "key" || fields[1].first != "value") {
			throw SerializationException("secret MAP child STRUCT must have 'key' and 'value' fields");
		}
		return StrictSecretType {LogicalType(id, std::move(type_info))};
	}
	default:
		throw SerializationException("disallowed secret value logical type");
	}
}

bool ContainsAny(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::ANY:
		return true;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP:
		return ContainsAny(ListType::GetChildType(type));
	case LogicalTypeId::STRUCT:
		for (const auto &child : StructType::GetChildTypes(type)) {
			if (ContainsAny(child.second)) {
				return true;
			}
		}
		return false;
	default:
		return false;
	}
}

constexpr idx_t MAX_SECRET_VALUE_NODES = 65536;

Value ReadSecretValue(Deserializer &deserializer, const LogicalType &expected_type, idx_t &remaining_nodes) {
	if (remaining_nodes == 0) {
		throw SerializationException("secret value exceeds maximum node count");
	}
	remaining_nodes--;
	auto parsed_type = deserializer.ReadPropertyWithExplicitDefault<StrictSecretType>(
	    100, "type", StrictSecretType {LogicalType::INVALID});
	const bool has_explicit_type = parsed_type.type.id() != LogicalTypeId::INVALID;
	const LogicalType &type = has_explicit_type ? parsed_type.type : expected_type;
	if (has_explicit_type) {
		if (ContainsAny(type)) {
			throw SerializationException("secret value has invalid or ANY type");
		}
		if (expected_type.id() != LogicalTypeId::ANY && type != expected_type) {
			throw SerializationException("secret value type does not match schema");
		}
	} else if (type.id() == LogicalTypeId::INVALID || type.id() == LogicalTypeId::ANY) {
		throw SerializationException("secret value requires a concrete type");
	}
	if (deserializer.ReadProperty<bool>(101, "is_null")) {
		return Value(type);
	}
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return Value::BOOLEAN(deserializer.ReadProperty<bool>(102, "value"));
	case LogicalTypeId::TINYINT:
		return Value::TINYINT(deserializer.ReadProperty<int8_t>(102, "value"));
	case LogicalTypeId::SMALLINT:
		return Value::SMALLINT(deserializer.ReadProperty<int16_t>(102, "value"));
	case LogicalTypeId::INTEGER:
		return Value::INTEGER(deserializer.ReadProperty<int32_t>(102, "value"));
	case LogicalTypeId::BIGINT:
		return Value::BIGINT(deserializer.ReadProperty<int64_t>(102, "value"));
	case LogicalTypeId::HUGEINT:
		return Value::HUGEINT(deserializer.ReadProperty<hugeint_t>(102, "value"));
	case LogicalTypeId::UTINYINT:
		return Value::UTINYINT(deserializer.ReadProperty<uint8_t>(102, "value"));
	case LogicalTypeId::USMALLINT:
		return Value::USMALLINT(deserializer.ReadProperty<uint16_t>(102, "value"));
	case LogicalTypeId::UINTEGER:
		return Value::UINTEGER(deserializer.ReadProperty<uint32_t>(102, "value"));
	case LogicalTypeId::UBIGINT:
		return Value::UBIGINT(deserializer.ReadProperty<uint64_t>(102, "value"));
	case LogicalTypeId::UHUGEINT:
		return Value::UHUGEINT(deserializer.ReadProperty<uhugeint_t>(102, "value"));
	case LogicalTypeId::FLOAT:
		return Value::FLOAT(deserializer.ReadProperty<float>(102, "value"));
	case LogicalTypeId::DOUBLE:
		return Value::DOUBLE(deserializer.ReadProperty<double>(102, "value"));
	case LogicalTypeId::VARCHAR: {
		auto val = Value(deserializer.ReadProperty<string>(102, "value"));
		return type.HasParameters() ? val.WithType(type) : std::move(val);
	}
	case LogicalTypeId::BLOB:
		return Value::BLOB(deserializer.ReadProperty<string>(102, "value"));
	case LogicalTypeId::BIT: {
		const auto bits = deserializer.ReadProperty<string>(102, "value");
		return Value::BIT(const_data_ptr_cast(bits.data()), bits.size());
	}
	case LogicalTypeId::DATE:
		return Value::DATE(date_t(deserializer.ReadProperty<int32_t>(102, "value")));
	case LogicalTypeId::TIME:
		return Value::TIME(dtime_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIME_NS:
		return Value::TIME_NS(dtime_ns_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIME_TZ: {
		dtime_tz_t raw;
		raw.bits = static_cast<uint64_t>(deserializer.ReadProperty<int64_t>(102, "value"));
		return Value::TIMETZ(raw);
	}
	case LogicalTypeId::TIMESTAMP:
		return Value::TIMESTAMP(timestamp_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIMESTAMP_SEC:
		return Value::TIMESTAMPSEC(timestamp_sec_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIMESTAMP_MS:
		return Value::TIMESTAMPMS(timestamp_ms_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIMESTAMP_NS:
		return Value::TIMESTAMPNS(timestamp_ns_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIMESTAMP_TZ:
		return Value::TIMESTAMPTZ(timestamp_tz_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return Value::TIMESTAMPTZNS(timestamp_tz_ns_t(deserializer.ReadProperty<int64_t>(102, "value")));
	case LogicalTypeId::INTERVAL:
		return Value::INTERVAL(deserializer.ReadProperty<interval_t>(102, "value"));
	case LogicalTypeId::UUID:
		return Value::UUID(deserializer.ReadProperty<hugeint_t>(102, "value"));
	case LogicalTypeId::DECIMAL: {
		const auto width = DecimalType::GetWidth(type);
		const auto scale = DecimalType::GetScale(type);
		switch (type.InternalType()) {
		case PhysicalType::INT16:
			return Value::DECIMAL(deserializer.ReadProperty<int16_t>(102, "value"), width, scale);
		case PhysicalType::INT32:
			return Value::DECIMAL(deserializer.ReadProperty<int32_t>(102, "value"), width, scale);
		case PhysicalType::INT64:
			return Value::DECIMAL(deserializer.ReadProperty<int64_t>(102, "value"), width, scale);
		default:
			return Value::DECIMAL(deserializer.ReadProperty<hugeint_t>(102, "value"), width, scale);
		}
	}
	case LogicalTypeId::LIST: {
		const auto &child_type = ListType::GetChildType(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t) {
				list.ReadObject([&](Deserializer &elem) {
					children.push_back(ReadSecretValue(elem, child_type, remaining_nodes));
				});
			});
		});
		return Value::LIST(child_type, std::move(children));
	}
	case LogicalTypeId::STRUCT: {
		const auto &child_types = StructType::GetChildTypes(type);
		vector<Value> children;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t i) {
				if (i >= child_types.size()) {
					throw SerializationException("too many children for secret STRUCT value");
				}
				list.ReadObject([&](Deserializer &elem) {
					children.push_back(ReadSecretValue(elem, child_types[i].second, remaining_nodes));
				});
			});
		});
		if (children.size() != child_types.size()) {
			throw SerializationException("wrong child count for secret STRUCT value");
		}
		return Value::STRUCT(type, std::move(children));
	}
	case LogicalTypeId::MAP: {
		const auto &entry_type = ListType::GetChildType(type);
		const auto &key_type = MapType::KeyType(type);
		const auto &val_type = MapType::ValueType(type);
		vector<Value> keys;
		vector<Value> vals;
		deserializer.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t) {
				list.ReadObject([&](Deserializer &elem) {
					auto entry = ReadSecretValue(elem, entry_type, remaining_nodes);
					if (entry.IsNull()) {
						throw SerializationException("secret MAP entry cannot be NULL");
					}
					const auto &fields = StructValue::GetChildren(entry);
					keys.push_back(fields[0]);
					vals.push_back(fields[1]);
				});
			});
		});
		return Value::MAP(key_type, val_type, std::move(keys), std::move(vals));
	}
	default:
		throw SerializationException("disallowed non-NULL secret value type");
	}
}

void ValidateSecretMapEntrySchema(const LogicalType &entry_type) {
	if (entry_type.id() != LogicalTypeId::STRUCT ||
	    entry_type.GetTypeInfo().type != LogicalTypeInfoType::STRUCT_TYPE_INFO) {
		throw SerializationException("secret map entry type must be STRUCT");
	}
	const auto &child_types = StructType::GetChildTypes(entry_type);
	if (child_types.size() != 2 || child_types[0].first != "key" || child_types[0].second != LogicalType::VARCHAR ||
	    child_types[1].first != "value") {
		throw SerializationException("secret map entry must have VARCHAR key and value fields");
	}
	if (child_types[1].second.id() != LogicalTypeId::ANY && ContainsAny(child_types[1].second)) {
		throw SerializationException("secret map value type cannot contain nested ANY");
	}
}

// Single-pass strict deserializer for forwarded KEY_VALUE_SECRET payloads. Never invokes Core LogicalType::Deserialize,
// Value::Deserialize, or SecretManager::DeserializeSecret on untrusted wire bytes.
unique_ptr<KeyValueSecret> DeserializeValidatedKeyValueSecret(const string &blob) {
	BytesReadStream stream(const_data_ptr_cast(blob.data()), blob.size());
	BinaryDeserializer deserializer(stream);
	WireLimitsGuard limits(deserializer, stream);
	deserializer.Begin();
	const auto secret_type = deserializer.ReadProperty<Identifier>(100, "type");
	const auto provider = deserializer.ReadProperty<Identifier>(101, "provider");
	const auto secret_name = deserializer.ReadProperty<Identifier>(102, "name");
	vector<string> scope;
	deserializer.ReadList(103, "scope", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_SECRET_ENTRIES) {
			throw SerializationException("secret scope exceeds maximum entry count");
		}
		auto prefix = list.ReadElement<string>();
		if (!Value::StringIsValid(prefix)) {
			throw SerializationException("secret scope contains invalid UTF-8");
		}
		scope.push_back(std::move(prefix));
	});
	const auto serialization_type = deserializer.ReadPropertyWithExplicitDefault(
	    104, "serialization_type", SecretSerializationType::KEY_VALUE_SECRET);
	if (secret_type.empty() || secret_name.empty() || !Value::StringIsValid(secret_type.GetIdentifierName()) ||
	    !Value::StringIsValid(provider.GetIdentifierName()) || !Value::StringIsValid(secret_name.GetIdentifierName()) ||
	    !IsAllowedStorageSecretType(secret_type) || serialization_type != SecretSerializationType::KEY_VALUE_SECRET) {
		throw SerializationException("disallowed forwarded secret");
	}

	auto secret = make_uniq<KeyValueSecret>(scope, secret_type, provider, secret_name);
	idx_t remaining_secret_nodes = MAX_SECRET_VALUE_NODES;

	deserializer.ReadObject(201, "secret_map", [&](Deserializer &map) {
		const auto stored_type = map.ReadProperty<StrictSecretType>(100, "type").type;
		if (stored_type.id() != LogicalTypeId::MAP) {
			throw SerializationException("secret map type must be MAP");
		}
		const auto &entry_schema = ListType::GetChildType(stored_type);
		ValidateSecretMapEntrySchema(entry_schema);
		if (map.ReadProperty<bool>(101, "is_null")) {
			throw SerializationException("secret map cannot be NULL");
		}
		map.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t i) {
				if (i >= MAX_SECRET_ENTRIES) {
					throw SerializationException("secret map exceeds maximum entry count");
				}
				list.ReadObject([&](Deserializer &entry) {
					auto parsed_entry_type = entry.ReadPropertyWithExplicitDefault<StrictSecretType>(
					    100, "type", StrictSecretType {LogicalType::INVALID});
					const bool has_explicit_entry_type = parsed_entry_type.type.id() != LogicalTypeId::INVALID;
					const LogicalType &entry_type = has_explicit_entry_type ? parsed_entry_type.type : entry_schema;
					if (has_explicit_entry_type) {
						ValidateSecretMapEntrySchema(entry_type);
					}
					if (entry.ReadProperty<bool>(101, "is_null")) {
						throw SerializationException("secret map entry cannot be NULL");
					}
					const auto &entry_fields = StructType::GetChildTypes(entry_type);
					entry.ReadObject(102, "value", [&](Deserializer &eobj) {
						Value key_val;
						Value entry_val;
						idx_t field_count = 0;
						eobj.ReadList(100, "children", [&](Deserializer::List &fields, idx_t i) {
							if (i >= 2) {
								throw SerializationException("secret map entry must have two fields");
							}
							fields.ReadObject([&](Deserializer &field) {
								if (i == 0) {
									key_val = ReadSecretValue(field, LogicalType::VARCHAR, remaining_secret_nodes);
									if (key_val.IsNull()) {
										throw SerializationException("secret map key cannot be NULL");
									}
								} else {
									entry_val = ReadSecretValue(field, entry_fields[1].second, remaining_secret_nodes);
									if (!entry_val.IsValid()) {
										throw SerializationException("secret map value is invalid for its type");
									}
								}
							});
							field_count++;
						});
						if (field_count != 2) {
							throw SerializationException("secret map entry must have two fields");
						}
						secret->secret_map[Identifier(StringValue::Get(key_val))] = std::move(entry_val);
					});
				});
			});
		});
	});

	deserializer.ReadObject(202, "redact_keys", [&](Deserializer &redact) {
		const auto redact_type = redact.ReadProperty<StrictSecretType>(100, "type").type;
		if (redact_type.id() != LogicalTypeId::LIST || ListType::GetChildType(redact_type) != LogicalType::VARCHAR) {
			throw SerializationException("secret redact_keys must be LIST(VARCHAR)");
		}
		if (redact.ReadProperty<bool>(101, "is_null")) {
			throw SerializationException("secret redact_keys cannot be NULL");
		}
		redact.ReadObject(102, "value", [&](Deserializer &obj) {
			obj.ReadList(100, "children", [&](Deserializer::List &list, idx_t i) {
				if (i >= MAX_SECRET_ENTRIES) {
					throw SerializationException("secret redact_keys exceeds maximum entry count");
				}
				list.ReadObject([&](Deserializer &elem) {
					auto key_val = ReadSecretValue(elem, LogicalType::VARCHAR, remaining_secret_nodes);
					if (key_val.IsNull()) {
						throw SerializationException("secret redact_keys entry cannot be NULL");
					}
					secret->redact_keys.insert(Identifier(StringValue::Get(key_val)));
				});
			});
		});
	});

	deserializer.End();
	if (stream.Remaining() != 0) {
		throw SerializationException("unexpected bytes after forwarded secret");
	}
	if (secret_type == "http") {
		const auto keys = CreateHTTPSecretFunctions::GetRedactedKeys();
		secret->redact_keys.insert(keys.begin(), keys.end());
	}
	return secret;
}

} // namespace

vector<string> CollectQuerySecrets(ClientContext &context, const TransportSettings &settings,
                                   const DistributedPlan &plan, const string &spool_directory) {
	if (!settings.HasTls()) {
		return {};
	}
	vector<SecretTarget> targets = plan.secret_targets;
	if (!spool_directory.empty() && IsRemotePath(spool_directory)) {
		targets.push_back({spool_directory, string()});
		const auto dir_probe = DirectorySecretProbeUri(spool_directory);
		if (dir_probe != spool_directory) {
			targets.push_back({dir_probe, string()});
		}
	}
	if (targets.empty()) {
		return {};
	}

	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	const auto all_secrets = secret_manager.AllSecrets(transaction);
	// Include all allowed-type secrets (even non-serializable or non-KV ones) in `by_type` so Pass 2's cache key
	// reflects shadowing by non-serializable secrets on narrower scopes.
	unordered_map<string, vector<const SecretEntry *>> by_type;
	bool has_serializable_kv = false;
	for (const auto &entry : all_secrets) {
		if (!entry.secret || !IsAllowedStorageSecretType(entry.secret->GetType())) {
			continue;
		}
		by_type[StringUtil::Lower(entry.secret->GetType().GetIdentifierName())].push_back(&entry);
		if (entry.secret->IsSerializable() && dynamic_cast<const KeyValueSecret *>(entry.secret.get())) {
			has_serializable_kv = true;
		}
	}
	if (!has_serializable_kv) {
		return {};
	}

	std::set<std::tuple<string, string, string>> seen_named_entries;
	std::set<std::tuple<string, string, string>> seen_path_entries;
	vector<string> blobs;

	const auto maybe_add = [&](const SecretEntry &entry, bool is_path_match, int64_t tie_break_offset) {
		if (!entry.secret || !entry.secret->IsSerializable() || !IsAllowedStorageSecretType(entry.secret->GetType())) {
			return;
		}
		const auto *kv = dynamic_cast<const KeyValueSecret *>(entry.secret.get());
		if (!kv) {
			return;
		}
		const auto entry_key =
		    std::make_tuple(StringUtil::Lower(entry.storage_mode), StringUtil::Lower(kv->GetType().GetIdentifierName()),
		                    StringUtil::Lower(kv->GetName().GetIdentifierName()));
		auto &seen = is_path_match ? seen_path_entries : seen_named_entries;
		if (!seen.insert(entry_key).second) {
			return;
		}
		if (!is_path_match) {
			blobs.push_back(SerializeSecretBlob(*kv));
			return;
		}
		// Workers install all forwarded secrets into a single TransactionSecretStorage, which breaks equal-prefix ties
		// by case-insensitive secret name. Prefixing Pass 2 secrets with SOH + monotonic storage tie-break offset
		// preserves Coordinator storage precedence across storages and avoids same-name collisions.
		const uint64_t sort_key = static_cast<uint64_t>(tie_break_offset) ^ (uint64_t(1) << 63);
		const auto ranked_name = StringUtil::Format("\x01%020llu_%s", sort_key, kv->GetName().GetIdentifierName());
		KeyValueSecret ranked(kv->GetScope(), kv->GetType(), kv->GetProvider(), Identifier(ranked_name));
		ranked.secret_map = kv->secret_map;
		ranked.redact_keys = kv->redact_keys;
		blobs.push_back(SerializeSecretBlob(ranked));
	};

	// Pass 1: collect explicit named secrets under their exact names so OpenFileInfo["secret"] lookups resolve them.
	for (const auto &target : targets) {
		if (target.secret_name.empty()) {
			continue;
		}
		auto entry = secret_manager.GetSecretByName(transaction, target.secret_name);
		if (entry && entry->secret && entry->secret->MatchScore(target.path) != NumericLimits<int64_t>::Minimum()) {
			maybe_add(*entry, /*is_path_match=*/false, 0);
		}
	}

	// Pass 2: collect scheme-matched secrets, caching LookupSecret per unique (type, MatchScore vector) signature to
	// avoid O(types * files) locked lookups on large tables.
	std::map<pair<string, vector<int64_t>>, bool> lookup_cache;
	for (const auto &target : targets) {
		if (!target.secret_name.empty()) {
			continue;
		}
		for (const auto &type : SecretTypesForPath(target.path)) {
			const auto type_it = by_type.find(type);
			if (type_it == by_type.end()) {
				continue;
			}
			vector<int64_t> scores;
			scores.reserve(type_it->second.size());
			bool any_match = false;
			for (const auto *candidate : type_it->second) {
				const auto score = candidate->secret->MatchScore(target.path);
				if (score != NumericLimits<int64_t>::Minimum()) {
					any_match = true;
				}
				scores.push_back(score);
			}
			if (!any_match || !lookup_cache.emplace(make_pair(type, std::move(scores)), true).second) {
				continue;
			}
			auto match = secret_manager.LookupSecret(transaction, target.path, type);
			if (match.HasMatch()) {
				const int64_t raw_score = match.GetSecret().MatchScore(target.path);
				const int64_t tie_break_offset = 100 * raw_score - match.score;
				maybe_add(*match.secret_entry, /*is_path_match=*/true, tie_break_offset);
			}
		}
	}
	return blobs;
}

void InstallQuerySecrets(ClientContext &context, const TransportSettings &settings,
                         const vector<string> &serialized_secrets) {
	if (serialized_secrets.empty()) {
		return;
	}
	if (!settings.HasTls()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "TLS_REQUIRED_FOR_SECRETS",
		                    "forwarded storage secrets require TLS");
	}
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	for (const auto &blob : serialized_secrets) {
		unique_ptr<KeyValueSecret> secret;
		try {
			secret = DeserializeValidatedKeyValueSecret(blob);
		} catch (const std::exception &) {
			// Never include raw payload bytes or secret fields in diagnostics.
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_SECRET",
			                    "forwarded storage secret payload is malformed");
		}
		const auto secret_type = secret->GetType();
		try {
			(void)secret_manager.LookupType(secret_type.GetIdentifierName());
		} catch (const std::exception &) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, "MISSING_ON_WORKER",
			                    "this Worker lacks the storage secret type '" + secret_type.GetIdentifierName() +
			                        "' required by the query");
		}
		secret_manager.RegisterSecret(transaction, std::move(secret), OnCreateConflict::REPLACE_ON_CONFLICT,
		                              SecretPersistType::TRANSACTION);
	}
}

QuerySecretSession::QuerySecretSession(DatabaseInstance &db, const TransportSettings &settings,
                                       const vector<string> &serialized_secrets)
    : connection(Connection::CreateInternal(db)) {
	connection.BeginTransaction();
	in_transaction = true;
	try {
		InstallQuerySecrets(*connection.context, settings, serialized_secrets);
	} catch (...) {
		try {
			connection.Rollback();
		} catch (const std::exception &) {
		}
		in_transaction = false;
		throw;
	}
}

QuerySecretSession::~QuerySecretSession() {
	if (in_transaction) {
		try {
			connection.Rollback();
		} catch (const std::exception &) {
		}
	}
}

FileSystem &QuerySecretSession::GetFileSystem() {
	return FileSystem::GetFileSystem(*connection.context);
}

unique_ptr<QuerySecretSession> MaybeCreateSpoolSession(DatabaseInstance &db, const TransportSettings &settings,
                                                       const string &spool_directory,
                                                       const vector<string> &serialized_secrets) {
	if (spool_directory.empty() || !IsRemotePath(spool_directory) || serialized_secrets.empty()) {
		return nullptr;
	}
	return make_uniq<QuerySecretSession>(db, settings, serialized_secrets);
}

} // namespace duckskein
} // namespace duckdb
