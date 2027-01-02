#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/main/connection.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/execution/session_semantics.hpp"
#include "duckskein/planning/distributed_plan.hpp"

namespace duckdb {
namespace duckskein {

// The payloads of the messages that control a query. See MessageType.

// What the processes of a cluster must have in common: a physical plan only means the same to the same build.
string LocalBuildId();

struct HelloReply {
	string build_id;
	idx_t active_queries = 0;
	// Why the Worker accepts no queries, or an empty string if it does
	string problem;
	// Endpoint advertised by this Worker (may differ from its bind address).
	string advertise_endpoint;

	void Serialize(Serializer &serializer) const;
	static HelloReply Deserialize(Deserializer &deserializer);
};

// The part of one participant in a stage.
struct StageTask {
	uint32_t stage = 0;
	string plan;

	void Serialize(Serializer &serializer) const;
	static StageTask Deserialize(Deserializer &deserializer);
};

struct StartQueryMessage {
	string query_id;
	string build_id;
	// Of the Worker that gets this message
	idx_t position = 0;
	vector<string> workers;
	SessionSemanticsManifest session;
	// What now() returns
	timestamp_t transaction_start;
	idx_t exchange_credit_bytes = 0;
	string spool_directory;
	vector<StageTask> tasks;
	vector<Exchange> exchanges;
	vector<RuntimeFilter> filters;
	// The directory of a COPY if the statement has created it. If it fails, the directory is deleted, too.
	string new_directory;
	// Matching cloud storage secrets serialized for TLS-protected Worker stages (empty unless TLS is enabled).
	vector<string> serialized_secrets;
	uint32_t runtime_filter_max_wait_ms = DEFAULT_RUNTIME_FILTER_MAX_WAIT_MS;
	bool exchange_compression = true;

	void Serialize(Serializer &serializer) const;
	static StartQueryMessage Deserialize(Deserializer &deserializer);
	// Fails if the message comes from another build, which may have given it another form.
	static void CheckBuild(const AllocatedData &payload);
};

struct JoinQueryMessage {
	string query_id;
	idx_t position = 0;

	void Serialize(Serializer &serializer) const;
	static JoinQueryMessage Deserialize(Deserializer &deserializer);
};

struct RuntimeFilterMessage {
	uint32_t id = 0;
	shared_ptr<JoinKeyFilter> filter;

	void Serialize(Serializer &serializer) const;
	static RuntimeFilterMessage Deserialize(Deserializer &deserializer);
};

struct StageFinishedMessage {
	uint32_t stage = 0;
	// See ExchangeOutput
	vector<idx_t> rows;
	idx_t bytes = 0;

	void Serialize(Serializer &serializer) const;
	static StageFinishedMessage Deserialize(Deserializer &deserializer);
};

struct QueryFailedMessage {
	// An error of the query, such as a failed cast, arrives as it was. An internal error says that the sender is
	// broken, not the receiver, which must not close its database because of it. So it arrives as EXCHANGE_FAILED.
	ErrorData error;

	void Serialize(Serializer &serializer) const;
	static QueryFailedMessage Deserialize(Deserializer &deserializer);
};

struct StopQueryMessage {
	// Whether to delete the files that a COPY has written, because the statement has failed
	bool discard_files = false;
	// Whether both sides may complete a clean two-way SESSION_END to return TCP/mTLS streams to keep-alive pooling.
	bool end_session = false;

	void Serialize(Serializer &serializer) const;
	static StopQueryMessage Deserialize(Deserializer &deserializer);
};

struct FileCreatedMessage {
	// A file that a COPY is about to create
	string path;

	void Serialize(Serializer &serializer) const;
	static FileCreatedMessage Deserialize(Deserializer &deserializer);
};

struct RangeSampleMessage {
	uint32_t exchange = 0;
	idx_t total_rows = 0;
	vector<string> keys;

	void Serialize(Serializer &serializer) const;
	static RangeSampleMessage Deserialize(Deserializer &deserializer);
};

struct RangeSplittersMessage {
	uint32_t exchange = 0;
	vector<string> splitters;

	void Serialize(Serializer &serializer) const;
	static RangeSplittersMessage Deserialize(Deserializer &deserializer);
};

struct WindowSummaryMessage {
	uint32_t stage = 0;
	WindowSummaryData summary;

	void Serialize(Serializer &serializer) const;
	static WindowSummaryMessage Deserialize(Deserializer &deserializer);
};

struct WindowPatchMessage {
	uint32_t stage = 0;
	WindowPatchData patch;

	void Serialize(Serializer &serializer) const;
	static WindowPatchMessage Deserialize(Deserializer &deserializer);
};

struct WindowHaloInfoMessage {
	uint32_t stage = 0;
	WindowHaloInfoData info;
	bool has_more = false;

	void Serialize(Serializer &serializer) const;
	static WindowHaloInfoMessage Deserialize(Deserializer &deserializer);
};

struct WindowHaloRequestMessage {
	uint32_t stage = 0;
	vector<WindowHaloRangeSliceRequest> requests;

	void Serialize(Serializer &serializer) const;
	static WindowHaloRequestMessage Deserialize(Deserializer &deserializer);
};

struct WindowHaloSliceMessage {
	uint32_t stage = 0;
	idx_t target_producer_idx = 0;
	bool is_leading = false;
	vector<string> chunks;
	bool has_more = false;

	void Serialize(Serializer &serializer) const;
	static WindowHaloSliceMessage Deserialize(Deserializer &deserializer);
};

struct WindowHaloDataMessage {
	uint32_t stage = 0;
	WindowHaloDelivery delivery;
	bool has_more = false;

	void Serialize(Serializer &serializer) const;
	static WindowHaloDataMessage Deserialize(Deserializer &deserializer);
};

// Cancels a single Worker stage whose output is guaranteed redundant (e.g. sibling join side finished with 0 rows).
struct CancelStageMessage {
	uint32_t stage = 0;

	void Serialize(Serializer &serializer) const;
	static CancelStageMessage Deserialize(Deserializer &deserializer);
};

// Build-side runtime size report from one Worker for an adaptive REPARTITION join pair.
struct AdaptiveBuildStatsMessage {
	uint32_t pair_id = 0;
	idx_t rows = 0;
	idx_t bytes = 0;
	bool overflowed = false;

	void Serialize(Serializer &serializer) const;
	static AdaptiveBuildStatsMessage Deserialize(Deserializer &deserializer);
};

struct AdaptiveHashCount {
	uint64_t hash = 0;
	idx_t count = 0;

	void Serialize(Serializer &serializer) const;
	static AdaptiveHashCount Deserialize(Deserializer &deserializer);
};

// Probe-side heavy-hitter hash sketch report from one Worker for an adaptive REPARTITION join pair.
struct AdaptiveProbeStatsMessage {
	uint32_t pair_id = 0;
	idx_t sampled_rows = 0;
	vector<AdaptiveHashCount> top_hashes;

	void Serialize(Serializer &serializer) const;
	static AdaptiveProbeStatsMessage Deserialize(Deserializer &deserializer);
};

enum class AdaptiveRouteMode : uint8_t { NORMAL = 0, BROADCAST_ALL = 1, HYBRID_SKEW = 2 };

// Coordinator decision sent to both build and probe Workers of an adaptive join pair.
struct AdaptiveRouteMessage {
	uint32_t pair_id = 0;
	AdaptiveRouteMode mode = AdaptiveRouteMode::NORMAL;
	vector<uint64_t> hot_hashes;

	void Serialize(Serializer &serializer) const;
	static AdaptiveRouteMessage Deserialize(Deserializer &deserializer);
};

[[noreturn]] void ThrowMalformedMessage(const std::exception &error);

// Collects and serializes matching cloud storage secrets for `plan` and `spool_directory`. Returns empty unless TLS is
// enabled; never forwards unrelated secrets, database passwords, or file encryption keys.
vector<string> CollectQuerySecrets(ClientContext &context, const TransportSettings &settings,
                                   const DistributedPlan &plan, const string &spool_directory);

// Deserializes forwarded secrets and installs them into the active transaction's transaction-scoped secret storage.
// Rejects non-empty secrets when TLS is not enabled.
void InstallQuerySecrets(ClientContext &context, const TransportSettings &settings,
                         const vector<string> &serialized_secrets);

// Holds an internal Connection with an active transaction and forwarded transaction-scoped secrets installed,
// providing a FileSystem for remote I/O independent of any caller's transaction lifecycle.
class QuerySecretSession {
public:
	QuerySecretSession(DatabaseInstance &db, const TransportSettings &settings,
	                   const vector<string> &serialized_secrets);
	~QuerySecretSession();

	QuerySecretSession(const QuerySecretSession &) = delete;
	QuerySecretSession &operator=(const QuerySecretSession &) = delete;

	FileSystem &GetFileSystem();

private:
	Connection connection;
	bool in_transaction = false;
};

template <class T>
shared_ptr<const MemoryStream> EncodeMessage(const T &message, Allocator &allocator = Allocator::DefaultAllocator()) {
	auto stream = make_shared_ptr<MemoryStream>(allocator);
	BinarySerializer::Serialize(message, *stream);
	return stream;
}

// Writes a message to a connection that has no link.
template <class T>
void WriteMessage(TcpStream &stream, MessageType type, const T &message, uint64_t stream_id = 0) {
	const auto payload = EncodeMessage(message);
	stream.WriteFrame(static_cast<uint16_t>(type), payload->GetData(), payload->GetPosition(), Link::DEFAULT_TIMEOUT_MS,
	                  stream_id);
}

// A message with large parts needs the database, which accounts for their memory.
template <class T>
T DecodeMessage(const AllocatedData &payload, optional_ptr<DatabaseInstance> db = nullptr) {
	try {
		BytesReadStream stream(payload.get(), payload.GetSize());
		BinaryDeserializer deserializer(stream);
		deserializer.SetMaxNestingLevel(MAX_WIRE_NESTING_LEVEL);
		if (db) {
			deserializer.Set<DatabaseInstance &>(*db);
		}
		deserializer.Begin();
		auto result = T::Deserialize(deserializer);
		deserializer.End();
		if (stream.Remaining() != 0) {
			throw SerializationException("unexpected bytes after the message");
		}
		return result;
	} catch (const std::exception &ex) {
		ThrowMalformedMessage(ex);
	}
}

} // namespace duckskein
} // namespace duckdb
