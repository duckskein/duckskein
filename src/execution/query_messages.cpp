#include "duckskein/execution/query_messages.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/main/database.hpp"
#include "duckskein/common/error.hpp"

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
}

StopQueryMessage StopQueryMessage::Deserialize(Deserializer &deserializer) {
	StopQueryMessage result;
	deserializer.ReadProperty(100, "discard_files", result.discard_files);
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
constexpr idx_t MAX_HALO_SLICE_BYTES = 64ULL * 1024ULL * 1024ULL;

void CheckBoundedStrings(const vector<string> &items, idx_t max_count, idx_t max_bytes, const char *label,
                         bool reject_empty = false) {
	if (items.size() > max_count) {
		throw SerializationException("too many %s", label);
	}
	idx_t total_bytes = 0;
	for (const auto &item : items) {
		if (reject_empty && item.empty()) {
			throw SerializationException("empty %s entry", label);
		}
		if (item.size() > max_bytes - total_bytes) {
			throw SerializationException("%s exceed maximum byte size", label);
		}
		total_bytes += item.size();
	}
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
	deserializer.ReadProperty(102, "keys", result.keys);
	CheckBoundedStrings(result.keys, MAX_RANGE_SAMPLE_COUNT, MAX_RANGE_PAYLOAD_BYTES, "range sample keys");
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
	deserializer.ReadProperty(101, "splitters", result.splitters);
	CheckBoundedStrings(result.splitters, MAX_RANGE_SPLITTER_COUNT, MAX_RANGE_PAYLOAD_BYTES, "range splitters");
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
	deserializer.ReadProperty(101, "requests", result.requests);
	if (result.requests.size() > MAX_HALO_REQUEST_COUNT) {
		throw SerializationException("too many window halo range requests");
	}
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
	deserializer.ReadProperty(103, "chunks", result.chunks);
	deserializer.ReadPropertyWithDefault(104, "has_more", result.has_more);
	CheckBoundedStrings(result.chunks, MAX_HALO_FRAME_CHUNKS, MAX_HALO_SLICE_BYTES, "window halo slice chunks",
	                    /*reject_empty=*/true);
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
}

StartQueryMessage StartQueryMessage::Deserialize(Deserializer &deserializer) {
	StartQueryMessage result;
	deserializer.ReadProperty(100, "build_id", result.build_id);
	deserializer.ReadProperty(101, "query_id", result.query_id);
	deserializer.ReadProperty(102, "position", result.position);
	deserializer.ReadProperty(103, "workers", result.workers);
	deserializer.ReadList(104, "settings", [&](Deserializer::List &list, idx_t) {
		list.ReadObject([&](Deserializer &object) {
			SessionSemanticsEntry entry;
			object.ReadProperty(100, "name", entry.name);
			object.ReadProperty(101, "value", entry.value);
			result.session.entries.push_back(std::move(entry));
		});
	});
	result.transaction_start = timestamp_t(deserializer.ReadProperty<int64_t>(105, "transaction_start"));
	deserializer.ReadProperty(106, "exchange_credit_bytes", result.exchange_credit_bytes);
	deserializer.ReadProperty(107, "spool_directory", result.spool_directory);
	deserializer.ReadProperty(108, "tasks", result.tasks);
	deserializer.ReadProperty(109, "exchanges", result.exchanges);
	deserializer.ReadProperty(110, "filters", result.filters);
	deserializer.ReadProperty(111, "new_directory", result.new_directory);
	if (result.workers.empty() || result.position >= result.workers.size()) {
		throw SerializationException("worker position is out of range");
	}
	for (const auto &task : result.tasks) {
		if (task.stage >= result.exchanges.size()) {
			throw SerializationException("stage task refers to an unknown exchange");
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
	deserializer.ReadProperty(101, "rows", result.rows);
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

} // namespace duckskein
} // namespace duckdb
