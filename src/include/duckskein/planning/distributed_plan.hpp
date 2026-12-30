#pragma once

#include "duckdb/common/enums/copy_overwrite_mode.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/vector.hpp"
#include "duckskein/exchange/exchange.hpp"

#include <algorithm>

namespace duckdb {
class ClientContext;
class Deserializer;
class PhysicalOperator;
class PhysicalPlan;
class Serializer;

namespace duckskein {

struct DeferredCopyPlan;

// A distributed COPY output target prepared on the Coordinator before Workers start and committed/discarded
// atomically with the enclosing statement or transaction.
struct CopyTarget {
	string directory;
	CopyOverwriteMode overwrite_mode = CopyOverwriteMode::COPY_ERROR_ON_CONFLICT;
	string file_tag;
	bool transactional = false;
	// True for lakehouse writer subclasses that expect missing local parent directories to be created recursively.
	bool create_parents = false;
	// True when deferred materialization pre-created an empty local directory before BeginCopyLocked ran.
	bool materialized_empty_directory = false;
};

// Lets stages drop rows that match nothing on the build side of a hash join in a later stage, or on the Coordinator.
struct RuntimeFilter {
	// Where rows are dropped
	struct Target {
		uint32_t stage = 0;
		// The scan that drops them, by its number among the table scans of the stage in depth-first order. If no scan
		// can do it, the stage drops them before it sends them.
		optional_idx scan;
		// The position of the key in the column ids of the scan, or among the columns of the stage
		idx_t column = 0;
		// Whether a filter arriving after the scan starts may activate mid-scan. False below grouping or window
		// operators, where partial filtering could synthesize partial groups or partitions; such targets run all-off
		// when runtime_filter_max_wait_ms == 0 and wait eagerly all-on when runtime_filter_max_wait_ms > 0.
		bool allow_late = true;

		void Serialize(Serializer &serializer) const;
		static Target Deserialize(Deserializer &deserializer);
	};

	uint32_t id = 0;
	// The join, by its number among the hash joins of its stage in depth-first order, and the number of the condition
	// that compares the keys. The part of the plan that the Coordinator runs itself is no stage.
	optional_idx stage;
	idx_t join = 0;
	idx_t condition = 0;
	idx_t estimated_keys = 0;
	vector<Target> targets;

	// Whether a stage has to wait for the filter
	bool IsFor(uint32_t stage) const {
		return std::any_of(targets.begin(), targets.end(),
		                   [stage](const Target &target) { return target.stage == stage; });
	}

	void Serialize(Serializer &serializer) const;
	static RuntimeFilter Deserialize(Deserializer &deserializer);
};

// A part of a physical plan. Several Workers run it at the same time, each on its share of the rows, or one Worker
// does, or the Coordinator, if no Worker can.
struct Stage {
	// The rows of the stage go to the exchange with the same id.
	uint32_t id = 0;
	vector<uint32_t> input_exchanges;
	vector<idx_t> participants;
	// The encoded physical plan for each Worker. They differ in the files to scan.
	vector<string> plans;
	// Whether it is inside of a secure view. Then EXPLAIN ANALYZE does not tell how many rows it has sent.
	bool in_secure_view = false;
	// True when this stage is the partial-aggregate half of a 2-stage split aggregate feeding a combine stage.
	bool is_partial_aggregate = false;
};

// A remote file path or explicit named secret referenced by a distributed stage, used on the Coordinator to select
// only the matching cloud storage secrets for TLS-protected forwarding to Workers.
struct SecretTarget {
	string path;
	// Empty unless OpenFileInfo::extended_info explicitly named a secret.
	string secret_name;
};

// Coordinator-side short-circuit rule: when every participant of `trigger_stage` finishes with 0 rows, `target_stage`
// cannot affect the query result (nor throw or execute volatile side effects) and can be cancelled cleanly.
struct EmptyShortCircuitRule {
	uint32_t trigger_stage = 0;
	uint32_t target_stage = 0;
};

// Coordinator-side metadata for a paired build/probe adaptive REPARTITION join.
struct AdaptiveJoinPair {
	uint32_t pair_id = 0;
	uint32_t build_stage = 0;
	uint32_t probe_stage = 0;
	// True when a runtime filter may delay `probe_stage` until `build_stage` completes: only build-side dynamic
	// shuffle-to-broadcast is evaluated so build never waits for probe statistics.
	bool probe_waits_for_build = false;
	// Static estimates used to verify that runtime build shrinkage makes dynamic broadcast strictly cheaper.
	double build_estimated_rows = 0.0;
	double probe_estimated_rows = 0.0;
	double probe_estimated_bytes = 0.0;
};

// How a statement runs. The Coordinator runs what is in no stage: the root of the physical plan, which reads the rows
// of the last stages through exchange sources.
struct DistributedPlan {
	string cluster_name;
	// Their endpoints
	vector<string> workers;
	// Both by their ids. Every stage comes after those that it reads from.
	vector<Stage> stages;
	vector<Exchange> exchanges;
	vector<RuntimeFilter> filters;
	vector<EmptyShortCircuitRule> short_circuit_rules;
	vector<AdaptiveJoinPair> adaptive_join_pairs;
	// Non-empty when at least one exchange is spooled; snapshotted at plan time to avoid TOCTOU setting races.
	string spool_uri;
	// Distributed COPY targets prepared before Workers start and tracked for FILE_CREATED validation and cleanup.
	vector<CopyTarget> copy_targets;
	// Coordinator-only deferred COPY stages (e.g., CTAS writers that create the table and resolve output paths and
	// per-table credentials inside GetGlobalSinkState at execution start). Never serialized over the wire.
	vector<shared_ptr<DeferredCopyPlan>> deferred_copies;
	vector<SecretTarget> secret_targets;

	bool HasCopy() const {
		return !copy_targets.empty() || !deferred_copies.empty();
	}

	idx_t Coordinator() const {
		return workers.size();
	}
	bool IsRunByCoordinator(uint32_t stage) const {
		return stages[stage].participants[0] == Coordinator();
	}
	// The number of nodes that have a part of the keys of a filter, or all of them
	idx_t CountContributors(const RuntimeFilter &filter) const {
		return filter.stage.IsValid() ? stages[filter.stage.GetIndex()].participants.size() : 1;
	}
};

// Plans on their way to a Worker. Whatever is wrong with the bytes, decoding them gives no internal error, which would
// close the database.
string EncodePlan(ClientContext &context, PhysicalOperator &root);
// Adds the operators to the plan and returns the last one.
PhysicalOperator &DecodePlan(ClientContext &context, const string &bytes, PhysicalPlan &plan);
// Appends a trailing slash before any URI query suffix so secrets scoped to a directory prefix (e.g. 's3://b/out/')
// match remote directory targets written without a trailing slash ('s3://b/out').
string DirectorySecretProbeUri(const string &uri);

} // namespace duckskein
} // namespace duckdb
