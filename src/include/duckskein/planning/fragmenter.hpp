#pragma once

#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckdb/common/table_index.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/physical_dp.hpp"
#include "duckskein/planning/plan_changes.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"
#include "duckskein/planning/snapshot_scan.hpp"
#include "duckskein/planning/zonemap_stats.hpp"

namespace duckdb {
struct BoundOrderByNode;
class ClientContext;
class PhysicalCTE;
class PhysicalColumnDataScan;
class PhysicalCopyToFile;
class PhysicalLimitedDistinct;
class PhysicalOrder;
class PhysicalPartitionedAggregate;
class PhysicalPlan;
class PhysicalStreamingWindow;
class PhysicalTopN;
class PhysicalWindow;
struct BoundLimitNode;

namespace duckskein {

class DistributedCopy;

enum class Distribution : uint8_t {
	// One participant has all rows.
	SINGLE,
	// Every Worker has some of the rows.
	PARTITIONED,
	// Every Worker has all rows.
	REPLICATED
};

// A Hive-partitioned file scan whose files can still be reassigned by a subset of its partition columns before a stage
// is cut.
struct DeferredPartitionScan {
	reference<PhysicalTableScan> scan;
	vector<ScanFile> files;
	// Maps each current output column of the fragment to its Hive partition column on `scan`.
	vector<pair<idx_t, HivePartitionColumn>> columns;
};

// A part of the plan that is in no stage yet.
struct Fragment {
	explicit Fragment(PhysicalOperator &root_p, Distribution distribution_p = Distribution::SINGLE)
	    : root(root_p), distribution(distribution_p) {
	}

	reference<PhysicalOperator> root;
	Distribution distribution;
	// If PARTITIONED: the hash of these columns, in this order, selects the Worker that has a row. Empty if that is not
	// known. Rows with NULL in one of them can be anywhere, see KeepNullKeysTogether.
	vector<idx_t> hash_columns;
	// Hive-partitioned file scans below `root` that have not been cut into a stage yet and can still switch from
	// byte-balanced splitting to partition-aligned splitting.
	vector<DeferredPartitionScan> deferred_scans;
	// The exchanges that the fragment reads
	vector<uint32_t> inputs;
	// Why no Worker can run the fragment. Then it is SINGLE. Empty if a Worker can run it.
	string coordinator_only;
	// Whether rows are globally ordered across Workers (0 < 1 < ... < W-1) and must keep FIXED_ORDER when gathered.
	bool fixed_order = false;
	// Whether rows keep logical INSERTION_ORDER even when `root` was rewritten to a NO_ORDER operator (such as
	// PhysicalPartitionedAggregate -> PhysicalHashAggregate).
	bool preserves_insertion_order = false;
};

// Cuts a physical plan into stages for the Workers, from the scans up to the root. The Coordinator runs what is left:
// the fragment with the root of the plan.
class Fragmenter {
public:
	// Adds the stages to `plan`, which has the Workers already.
	Fragmenter(ClientContext &context, PhysicalPlan &physical_plan, DistributedPlan &plan,
	           ParquetWidthCache *width_cache = nullptr);

	// Returns the operator that the Coordinator runs in place of `root`. The end of the Fragmenter takes the changes to
	// the plan back unless they are kept.
	PhysicalOperator &Cut(PhysicalOperator &root);
	// Why there are no stages, or an empty string
	const string &Refusal() const {
		return refusal;
	}
	const vector<reference<PhysicalOperator>> &StageRoots() const {
		return stage_roots;
	}
	// Parquet-aware estimated output bytes for `stage_id` (preserves footer-measured variable-length widths across
	// cuts).
	double EstimateStageBytes(idx_t stage_id) const;

	void KeepChanges() {
		changes.Keep();
	}
	// Tells the exchange sources of the Coordinator which query they read.
	void SetPlan(const shared_ptr<const DistributedPlan> &plan);
	// Makes the Coordinator run its own stages. Returns the operator that it runs in place of `root`. Cannot be undone.
	PhysicalOperator &AddCoordinatorStages(PhysicalOperator &root, const shared_ptr<const DistributedPlan> &plan);
	// Puts every stage below the exchange source that reads it, so that EXPLAIN shows them. The plan cannot run then.
	void ShowStages();

private:
	struct MaterializedCTEInfo {
		uint32_t exchange_id = 0;
		Distribution distribution = Distribution::PARTITIONED;
		vector<idx_t> hash_columns;
		bool fixed_order = false;
	};

	Fragment Place(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred = {});
	Fragment PlaceChild(PhysicalOperator &op, idx_t child, bool order_matters, const vector<idx_t> &preferred = {});
	Fragment PlaceFileScan(PhysicalTableScan &scan, bool order_matters);
	Fragment PlaceCTE(PhysicalCTE &op, bool order_matters, const vector<idx_t> &preferred);
	Fragment PlaceCTEScan(PhysicalColumnDataScan &op, bool order_matters);
	Fragment PlaceRowWise(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred);
	Fragment PlaceJoin(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred);
	Fragment PlaceUnion(PhysicalOperator &op, bool order_matters, const vector<idx_t> &preferred);
	Fragment PlaceAggregate(PhysicalOperator &op, const vector<idx_t> &preferred);
	Fragment PlaceAggregate(PhysicalOperator &op, Fragment child, const vector<idx_t> &preferred_groups,
	                        const vector<idx_t> &preferred_out);
	Fragment PlaceLimitedDistinct(PhysicalLimitedDistinct &op);
	Fragment PlaceOrder(PhysicalOrder &op);
	Fragment PlaceTopN(PhysicalTopN &op);
	Fragment PlaceLimit(PhysicalOperator &op, const BoundLimitNode &limit, const BoundLimitNode &offset,
	                    bool order_matters);
	Fragment PlaceWindow(PhysicalWindow &op, const vector<idx_t> &preferred);
	Fragment PlaceStreamingWindow(PhysicalStreamingWindow &op);
	Fragment PlaceCopy(PhysicalCopyToFile &copy);
	// One participant runs `op`, and gets all rows of its children.
	Fragment PlaceOnOne(PhysicalOperator &op, bool order_matters);
	Fragment PlaceOnOne(PhysicalOperator &op, vector<Fragment> children, bool order_matters);

	// Unpartitioned window placement (implemented in window_placement.cpp).
	bool TryPlaceUnpartitionedWindow(PhysicalOperator &op, const vector<unique_ptr<Expression>> &select_list,
	                                 bool is_streaming, Fragment &child, Fragment &result);
	Fragment PlaceClassAWindow(const vector<unique_ptr<Expression>> &select_list,
	                           const vector<LogicalType> &output_types, idx_t estimated_cardinality, Fragment child);
	Fragment PlaceClassBWindow(const vector<unique_ptr<Expression>> &select_list,
	                           const vector<LogicalType> &output_types, idx_t estimated_cardinality, bool is_streaming,
	                           Fragment child);
	Fragment PlaceClassCWindow(const vector<unique_ptr<Expression>> &select_list,
	                           const vector<LogicalType> &output_types, idx_t estimated_cardinality,
	                           const WindowHaloSpec &halo_spec, Fragment child);

	// A PARTITIONED_AGGREGATE gets the values of its groups from the files that the scan reads. This one computes the
	// same from the rows of any input.
	PhysicalOperator &MakeHashAggregate(const PhysicalPartitionedAggregate &op);

	// Moves the rows of the sides of a join, as few as possible, so that the Workers can join their shares of them.
	// Returns false if one participant has to run the join.
	bool CollocateJoinSides(const PhysicalOperator &join, Fragment &left, Fragment &right,
	                        const PhysicalOperator *orig_left_op, const PhysicalOperator *orig_right_op,
	                        bool preserve_left, bool preserve_right, const vector<idx_t> &preferred);
	// Infers a strict subset of `candidate_cols` that `op` naturally produces (e.g. narrower child join or CTE).
	vector<idx_t> InferNarrowKeys(const PhysicalOperator &op, const vector<idx_t> &candidate_cols) const;

	struct DeferredPlan {
		vector<vector<shared_ptr<MultiFileList>>> splits;
		vector<idx_t> hash_columns;
	};
	// Computes partition-aligned file splits for every deferred scan in `fragment` on `columns`. Returns true only when
	// every scan covers all `columns` and the combined byte assignment stays balanced across Workers.
	bool PlanDeferred(const Fragment &fragment, const vector<idx_t> &columns, DeferredPlan &plan_out) const;
	// Applies a validated DeferredPlan to `scan_files` and marks `fragment` as hashed by `plan.hash_columns`.
	void CommitDeferred(Fragment &fragment, DeferredPlan &deferred_plan);
	// Commits `fragment` to a balanced subset of `columns` if all deferred scans cover it, trying `preferred` first.
	bool TryCommitDeferredSubset(Fragment &fragment, const vector<idx_t> &columns, const vector<idx_t> &preferred = {});

	void AddConsumers(uint32_t exchange_id, const vector<idx_t> &participants);
	vector<uint32_t> RegisterInputExchanges(const vector<uint32_t> &inputs, const vector<idx_t> &participants);

	// Makes `fragment` a stage and returns the fragment that reads its rows. `exchange` says how they are sent. If it
	// has no types, all columns are.
	Fragment CutStage(const Fragment &fragment, Exchange exchange);
	Fragment CutStage(const Fragment &fragment, ExchangeKind kind);
	// Cuts a Worker-local MATERIALIZED stage (optionally with Class B WindowPatch or Class C WindowHalo).
	uint32_t CutMaterializedStage(const Fragment &fragment, bool ordered, bool fixed_order,
	                              const vector<LogicalType> *override_types = nullptr,
	                              WindowPatchSpec window_patch = {}, WindowHaloSpec window_halo = {});
	// Cuts a replicated MATERIALIZED stage that broadcasts once and materializes locally on every consumer Worker.
	uint32_t CutReplicatedMaterializedStage(const Fragment &fragment, bool ordered, bool fixed_order);
	// Creates a fresh ExchangeSource reading a MATERIALIZED exchange.
	Fragment CreateMaterializedSource(uint32_t exchange_id, Distribution distribution, vector<idx_t> hash_columns,
	                                  bool fixed_order, idx_t estimated_rows);
	// Cuts a RANGE stage for `orders`, inserting a projection below RANGE when any order key is computed.
	Fragment CutRangeStage(Fragment fragment, const vector<BoundOrderByNode> &orders, bool preserve_peers,
	                       vector<BoundOrderByNode> &rewritten_orders, bool &added_key_columns);
	Fragment Repartition(const Fragment &fragment, vector<idx_t> hash_columns, NullKeys null_keys = NullKeys::TOGETHER);
	Fragment Repartition(Fragment fragment, const vector<unique_ptr<Expression>> &keys, NullKeys null_keys);
	// Must be called before something relies on `fragment.hash_columns` for rows with NULL.
	void KeepNullKeysTogether(const Fragment &fragment);
	// Whether `root` or `fragment` must preserve insertion order in the current placement context.
	bool ShouldPreserveOrder(PhysicalOperator &root) const;
	bool ShouldPreserveOrder(const Fragment &fragment) const;
	// Brings all rows to one participant, in the order of a local run if `ordered`.
	void Gather(Fragment &fragment, bool ordered);
	vector<string> EncodePlans(PhysicalOperator &root, const vector<idx_t> &participants);
	// Lets `op` work without the partitions of the files that it was planned with, which an exchange does not keep.
	void ForgetFilePartitions(PhysicalOperator &op);
	// Marks the stages that `op` and the operators below it read, if they are inside of a secure view.
	void MarkSecureStages(const PhysicalOperator &op, bool in_secure_view, vector<uint8_t> &visited_mask);
	// Replaces the child of an operator with the root of the fragment that was made from it.
	void Attach(reference<PhysicalOperator> &child, const Fragment &fragment);
	// Records a remote file path or explicit named secret so CoordinatorQuery can forward matching secrets over TLS.
	void RecordSecretTarget(const OpenFileInfo &file);

	ClientContext &context;
	PhysicalPlan &physical_plan;
	DistributedPlan &plan;
	const idx_t worker_count;
	const DistributedCostModel cost_model;
	ParquetWidthCache *shared_width_cache = nullptr;
	PhysicalDPPlan dp_plan;
	PlanChanges changes;
	string refusal;
	// Parquet-aware row/operator size and verified low-cardinality key helpers (propagated across ExchangeSources).
	double EstimateRowBytes(const PhysicalOperator &op) const;
	double EstimateOpBytes(const PhysicalOperator &op) const;
	vector<bool> GetLowCardinalityColumns(const PhysicalOperator &op) const;
	bool AreAllLowCardinality(const PhysicalOperator &op, const vector<idx_t> &columns) const;
	void RecordStageMetadata(const PhysicalOperator &root, const PhysicalOperator *source = nullptr);

	// The root operators of the stages, and all exchange sources that read each stage's exchange
	vector<reference<PhysicalOperator>> stage_roots;
	vector<double> stage_row_bytes;
	vector<vector<bool>> stage_low_card_cols;
	unordered_map<const PhysicalOperator *, double> operator_row_bytes;
	unordered_map<const PhysicalOperator *, vector<bool>> operator_low_card_cols;
	double used_broadcast_bytes = 0.0;
	vector<vector<reference<PhysicalTableScan>>> sources;
	vector<reference<DistributedCopy>> distributed_copies;
	// Scoped map of active Worker-materialized CTEs while placing PhysicalCTE::children[1].
	unordered_map<TableIndex, MaterializedCTEInfo> materialized_ctes;
	// Shared replicated MATERIALIZED exchanges keyed by structural EncodePlan fingerprint for repeated small
	// broadcasts.
	unordered_map<string, uint32_t> shared_broadcasts;
	// The files that each Worker scans; one list if they all scan the same.
	reference_map_t<const PhysicalOperator, vector<shared_ptr<MultiFileList>>> scan_files;
	// Custom lakehouse scans frozen into stateless Parquet snapshots on the Coordinator.
	reference_map_t<const PhysicalOperator, FrozenSnapshotScan> frozen_scans;
	bool reads_local_files = false;
	// True while placing UNION branches strictly before the first FIXED_ORDER branch so their INSERTION_ORDER is not
	// downgraded to NO_ORDER under preserve_insertion_order = false.
	bool require_insertion_order = false;
};

} // namespace duckskein
} // namespace duckdb
