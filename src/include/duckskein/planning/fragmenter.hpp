#pragma once

#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/reference_map.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/plan_changes.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/scan_files.hpp"

namespace duckdb {
class ClientContext;
class PhysicalCopyToFile;
class PhysicalLimitedDistinct;
class PhysicalPartitionedAggregate;
class PhysicalPlan;
class PhysicalTopN;
class PhysicalWindow;
struct BoundLimitNode;

namespace duckskein {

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
};

// Cuts a physical plan into stages for the Workers, from the scans up to the root. The Coordinator runs what is left:
// the fragment with the root of the plan.
class Fragmenter {
public:
	// Adds the stages to `plan`, which has the Workers already.
	Fragmenter(ClientContext &context, PhysicalPlan &physical_plan, DistributedPlan &plan);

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
	Fragment Place(PhysicalOperator &op, bool order_matters);
	Fragment PlaceChild(PhysicalOperator &op, idx_t child, bool order_matters);
	Fragment PlaceFileScan(PhysicalTableScan &scan, bool order_matters);
	Fragment PlaceRowWise(PhysicalOperator &op, bool order_matters);
	Fragment PlaceJoin(PhysicalOperator &op, bool order_matters);
	Fragment PlaceUnion(PhysicalOperator &op, bool order_matters);
	Fragment PlaceAggregate(PhysicalOperator &op);
	Fragment PlaceAggregate(PhysicalOperator &op, Fragment child);
	Fragment PlaceLimitedDistinct(PhysicalLimitedDistinct &op);
	Fragment PlaceTopN(PhysicalTopN &op);
	Fragment PlaceLimit(PhysicalOperator &op, const BoundLimitNode &limit, const BoundLimitNode &offset,
	                    bool order_matters);
	Fragment PlaceWindow(PhysicalWindow &op);
	Fragment PlaceCopy(PhysicalCopyToFile &copy);
	// One participant runs `op`, and gets all rows of its children.
	Fragment PlaceOnOne(PhysicalOperator &op, bool order_matters);
	Fragment PlaceOnOne(PhysicalOperator &op, vector<Fragment> children, bool order_matters);

	// A PARTITIONED_AGGREGATE gets the values of its groups from the files that the scan reads. This one computes the
	// same from the rows of any input.
	PhysicalOperator &MakeHashAggregate(const PhysicalPartitionedAggregate &op);

	// Moves the rows of the sides of a join, as few as possible, so that the Workers can join their shares of them.
	// Returns false if one participant has to run the join.
	bool CollocateJoinSides(const PhysicalOperator &join, Fragment &left, Fragment &right);

	struct DeferredPlan {
		vector<vector<shared_ptr<MultiFileList>>> splits;
		vector<idx_t> hash_columns;
	};
	// Computes partition-aligned file splits for every deferred scan in `fragment` on `columns`. Returns true only when
	// every scan covers all `columns` and the combined byte assignment stays balanced across Workers.
	bool PlanDeferred(const Fragment &fragment, const vector<idx_t> &columns, DeferredPlan &plan_out) const;
	// Applies a validated DeferredPlan to `scan_files` and marks `fragment` as hashed by `plan.hash_columns`.
	void CommitDeferred(Fragment &fragment, DeferredPlan &deferred_plan);
	// Commits `fragment` to a balanced subset of `columns` if all deferred scans cover it.
	bool TryCommitDeferredSubset(Fragment &fragment, const vector<idx_t> &columns);

	// Makes `fragment` a stage and returns the fragment that reads its rows. `exchange` says how they are sent. If it
	// has no types, all columns are.
	Fragment CutStage(const Fragment &fragment, Exchange exchange);
	Fragment CutStage(const Fragment &fragment, ExchangeKind kind);
	Fragment Repartition(const Fragment &fragment, vector<idx_t> hash_columns, NullKeys null_keys = NullKeys::TOGETHER);
	Fragment Repartition(Fragment fragment, const vector<unique_ptr<Expression>> &keys, NullKeys null_keys);
	// Must be called before something relies on `fragment.hash_columns` for rows with NULL.
	void KeepNullKeysTogether(const Fragment &fragment);
	// Brings all rows to one participant, in the order of a local run if `ordered`.
	void Gather(Fragment &fragment, bool ordered);
	vector<string> EncodePlans(PhysicalOperator &root, const vector<idx_t> &participants);
	// Lets `op` work without the partitions of the files that it was planned with, which an exchange does not keep.
	void ForgetFilePartitions(PhysicalOperator &op);
	// Marks the stages that `op` and the operators below it read, if they are inside of a secure view.
	void MarkSecureStages(const PhysicalOperator &op, bool in_secure_view);
	// Replaces the child of an operator with the root of the fragment that was made from it.
	void Attach(reference<PhysicalOperator> &child, const Fragment &fragment);

	ClientContext &context;
	PhysicalPlan &physical_plan;
	DistributedPlan &plan;
	const idx_t worker_count;
	const double max_broadcast_bytes;
	PlanChanges changes;
	string refusal;
	// The root operators of the stages, and the exchange sources that read their rows
	vector<reference<PhysicalOperator>> stage_roots;
	vector<reference<PhysicalTableScan>> sources;
	// The files that each Worker scans; one list if they all scan the same.
	reference_map_t<const PhysicalOperator, vector<shared_ptr<MultiFileList>>> scan_files;
	bool reads_local_files = false;
};

} // namespace duckskein
} // namespace duckdb
