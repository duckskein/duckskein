#include "duckskein/planning/fragmenter.hpp"

#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "duckdb/execution/operator/aggregate/physical_partitioned_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/physical_asof_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/execution/coordinator_stage.hpp"
#include "duckskein/execution/distributed_copy.hpp"
#include "duckskein/planning/two_stage_aggregate.hpp"
#include "duckskein/planning/scan_files.hpp"

#include <limits>

namespace duckdb {
namespace duckskein {

namespace {

// Every Worker reads such a file itself, which is cheaper than an exchange.
constexpr idx_t MAX_REPLICATED_ROWS = 1000;

constexpr double IMPOSSIBLE = std::numeric_limits<double>::infinity();

// Returns the columns that `expressions` refer to. Empty if one is not a column.
vector<idx_t> GetColumns(const vector<unique_ptr<Expression>> &expressions) {
	vector<idx_t> columns;
	for (const auto &expression : expressions) {
		if (expression->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return {};
		}
		columns.push_back(expression->Cast<BoundReferenceExpression>().Index());
	}
	return columns;
}

// Returns where `columns` are after an operator that puts column from[i] at to[i]. Empty if one is missing.
vector<idx_t> MapColumns(const vector<idx_t> &columns, const vector<idx_t> &from, const vector<idx_t> &to) {
	vector<idx_t> result;
	for (const auto column : columns) {
		const auto entry = std::find(from.begin(), from.end(), column);
		if (entry == from.end()) {
			return {};
		}
		result.push_back(to[NumericCast<idx_t>(entry - from.begin())]);
	}
	return result;
}

// Whether rows that agree in all `columns` are on the same Worker.
bool IsPartitionedBy(const Fragment &fragment, const vector<idx_t> &columns) {
	const auto &hashed = fragment.hash_columns;
	return !hashed.empty() && std::all_of(hashed.begin(), hashed.end(), [&](idx_t column) {
		return std::find(columns.begin(), columns.end(), column) != columns.end();
	});
}

vector<idx_t> Range(idx_t count) {
	vector<idx_t> result;
	for (idx_t i = 0; i < count; i++) {
		result.push_back(i);
	}
	return result;
}

vector<unique_ptr<Expression>> CopyAll(const vector<unique_ptr<Expression>> &expressions) {
	vector<unique_ptr<Expression>> result;
	for (const auto &expression : expressions) {
		result.push_back(expression->Copy());
	}
	return result;
}

idx_t EstimateRowsBeforeFilters(ClientContext &context, const PhysicalTableScan &scan) {
	const auto statistics =
	    scan.function.cardinality ? scan.function.cardinality(context, scan.bind_data.get()) : nullptr;
	return statistics && statistics->has_estimated_cardinality ? statistics->estimated_cardinality
	                                                           : scan.estimated_cardinality;
}

JoinType GetJoinType(const PhysicalOperator &join) {
	return join.type == PhysicalOperatorType::CROSS_PRODUCT ? JoinType::INNER
	                                                        : static_cast<const PhysicalJoin &>(join).join_type;
}

// What rows can be partitioned by on both sides so that all matches meet
struct JoinKeys {
	vector<idx_t> left;
	vector<idx_t> right;
	// Only if there are no such columns
	vector<unique_ptr<Expression>> left_expressions;
	vector<unique_ptr<Expression>> right_expressions;
	// Whether NULL on one side can match NULL on the other
	bool null_matches = false;

	bool Exist() const {
		return !left.empty() || !left_expressions.empty();
	}
};

// Returns `expression` for the hash of a row. If it fails, a join might not even need the value, for example because
// the other side is empty. So such a row is sent with NULL as its key, and the operator that needs the value reports
// the error.
unique_ptr<Expression> MakeHashKey(const Expression &expression) {
	if (!expression.CanThrow()) {
		return expression.Copy();
	}
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_TRY, expression.GetReturnType());
	result->GetChildrenMutable().push_back(expression.Copy());
	return std::move(result);
}

JoinKeys GetJoinKeys(const PhysicalOperator &op) {
	JoinKeys keys;
	if (op.type != PhysicalOperatorType::HASH_JOIN && op.type != PhysicalOperatorType::ASOF_JOIN) {
		return keys;
	}
	// One NULL on the right side of a MARK join changes the result for all rows on the left side.
	if (GetJoinType(op) == JoinType::MARK) {
		return keys;
	}
	const auto &conditions = static_cast<const PhysicalComparisonJoin &>(op).conditions;
	const auto is_equality = [](const JoinCondition &condition) {
		return condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL ||
		       condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
	};
	for (const auto &condition : conditions) {
		if (!is_equality(condition)) {
			continue;
		}
		const auto left = GetSourceColumn(condition.GetLHS());
		const auto right = GetSourceColumn(condition.GetRHS());
		if (left.IsValid() && right.IsValid() &&
		    HashAlike(op.children[0].get().types[left.GetIndex()], op.children[1].get().types[right.GetIndex()])) {
			keys.left.push_back(left.GetIndex());
			keys.right.push_back(right.GetIndex());
			keys.null_matches |= condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		}
	}
	if (!keys.left.empty()) {
		return keys;
	}
	for (const auto &condition : conditions) {
		if (is_equality(condition) && !condition.GetLHS().IsVolatile() && !condition.GetRHS().IsVolatile()) {
			keys.left_expressions.push_back(MakeHashKey(condition.GetLHS()));
			keys.right_expressions.push_back(MakeHashKey(condition.GetRHS()));
			keys.null_matches |= condition.GetComparisonType() == ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		}
	}
	return keys;
}

// Returns the output columns by which the rows of a join are partitioned if those of `side` are partitioned by
// `columns`.
vector<idx_t> GetJoinedHashColumns(const PhysicalOperator &op, JoinSide side, const vector<idx_t> &columns) {
	const auto other_side = side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
	if (op.type != PhysicalOperatorType::HASH_JOIN || !CanReplicate(GetJoinType(op), other_side)) {
		return {};
	}
	vector<idx_t> from;
	vector<idx_t> to;
	for (idx_t i = 0; i < op.types.size(); i++) {
		const auto source = GetJoinColumn(op.Cast<PhysicalHashJoin>(), i);
		if (source.side == side && source.column.IsValid()) {
			from.push_back(source.column.GetIndex());
			to.push_back(i);
		}
	}
	return MapColumns(columns, from, to);
}

// Returns whether every deferred scan in `fragment` exposes `column` as a Hive partition column.
bool HasDeferredColumn(const Fragment &fragment, idx_t column) {
	return !fragment.deferred_scans.empty() &&
	       std::all_of(fragment.deferred_scans.begin(), fragment.deferred_scans.end(),
	                   [column](const DeferredPartitionScan &ds) {
		                   return std::any_of(ds.columns.begin(), ds.columns.end(),
		                                      [column](const pair<idx_t, HivePartitionColumn> &entry) {
			                                      return entry.first == column;
		                                      });
	                   });
}

// Tries `try_fn` with the full set of `indices`; if that is unbalanced and there are several, tries each single key.
template <class FN>
bool TryKeyCombinations(const vector<idx_t> &indices, const FN &try_fn) {
	if (indices.empty()) {
		return false;
	}
	if (try_fn(indices)) {
		return true;
	}
	return indices.size() > 1 &&
	       std::any_of(indices.begin(), indices.end(), [&](idx_t idx) { return try_fn(vector<idx_t> {idx}); });
}

// Remaps fragment output column indices of deferred scans according to (from -> to) pairs. Returns empty if any scan
// loses all partition columns.
vector<DeferredPartitionScan> RemapDeferredScans(const vector<DeferredPartitionScan> &scans,
                                                 const vector<pair<idx_t, idx_t>> &mapping) {
	vector<DeferredPartitionScan> result;
	result.reserve(scans.size());
	for (const auto &ds : scans) {
		DeferredPartitionScan remapped {ds.scan, ds.files, {}};
		for (const auto &entry : ds.columns) {
			for (const auto &map_entry : mapping) {
				if (map_entry.first == entry.first) {
					remapped.columns.emplace_back(map_entry.second, entry.second);
				}
			}
		}
		if (remapped.columns.empty()) {
			return {};
		}
		result.push_back(std::move(remapped));
	}
	return result;
}

// What the aggregate operators of DuckDB have in common
struct Aggregation {
	const vector<unique_ptr<Expression>> &groups;
	const vector<unique_ptr<Expression>> &aggregates;
	reference_map_t<const Expression, size_t> filter_columns;
	TupleDataValidityType group_validity = TupleDataValidityType::CAN_HAVE_NULL_VALUES;
	// Empty if there is only one, with all groups
	vector<GroupingSet> grouping_sets;
	vector<unsafe_vector<ProjectionIndex>> grouping_functions;
};

Aggregation DescribeAggregation(const PhysicalOperator &op) {
	static const vector<unique_ptr<Expression>> NO_GROUPS;
	switch (op.type) {
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		return {NO_GROUPS, op.Cast<PhysicalUngroupedAggregate>().aggregates};
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &aggregate = op.Cast<PhysicalPerfectHashAggregate>();
		return {aggregate.groups, aggregate.aggregates, aggregate.filter_indexes};
	}
	default: {
		const auto &aggregate = op.Cast<PhysicalHashAggregate>();
		const auto &data = aggregate.grouped_aggregate_data;
		Aggregation result {data.groups, data.aggregates, aggregate.filter_indexes, aggregate.group_validity};
		const auto &sets = aggregate.grouping_sets;
		if (sets.size() != 1 || sets[0].size() != data.groups.size() || !data.grouping_functions.empty()) {
			result.grouping_sets = sets;
			for (const auto &function : data.grouping_functions) {
				result.grouping_functions.emplace_back(function.begin(), function.end());
			}
		}
		return result;
	}
	}
}

} // namespace

Fragmenter::Fragmenter(ClientContext &context_p, PhysicalPlan &physical_plan_p, DistributedPlan &plan_p)
    : context(context_p), physical_plan(physical_plan_p), plan(plan_p), worker_count(plan.workers.size()),
      max_broadcast_bytes(MaxBroadcastBytes(context_p)) {
}

PhysicalOperator &Fragmenter::Cut(PhysicalOperator &root) {
	auto rest = Place(root, /*order_matters=*/true);
	Gather(rest, /*ordered=*/true);
	if (plan.stages.empty()) {
		refusal = rest.coordinator_only;
		if (refusal.empty()) {
			Exchange exchange;
			exchange.ordered = PhysicalPlanGenerator::PreserveInsertionOrder(context, root);
			rest = CutStage(rest, std::move(exchange));
		}
	}
	for (const auto input : rest.inputs) {
		plan.exchanges[input].consumers = {plan.Coordinator()};
	}
	MarkSecureStages(rest.root, /*in_secure_view=*/false);
	return rest.root;
}

void Fragmenter::MarkSecureStages(const PhysicalOperator &op, bool in_secure_view) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		if (const auto source = TryGetExchangeSource(op.Cast<PhysicalTableScan>())) {
			plan.stages[source->exchange].in_secure_view = in_secure_view;
			MarkSecureStages(stage_roots[source->exchange], in_secure_view);
		}
	}
	for (const auto &child : op.children) {
		MarkSecureStages(child.get(), in_secure_view || op.type == PhysicalOperatorType::SECURE_VIEW);
	}
}

void Fragmenter::SetPlan(const shared_ptr<const DistributedPlan> &shared_plan) {
	for (const auto &exchange : plan.exchanges) {
		if (exchange.consumers[0] == plan.Coordinator()) {
			TryGetExchangeSource(sources[exchange.id])->plan = shared_plan;
		}
	}
}

PhysicalOperator &Fragmenter::AddCoordinatorStages(PhysicalOperator &root,
                                                   const shared_ptr<const DistributedPlan> &shared_plan) {
	// By stage: the exchange through which the Coordinator gets what becomes of its rows. A stage has a higher number
	// than those that it reads from.
	vector<uint32_t> received_through;
	for (const auto &stage : plan.stages) {
		received_through.push_back(stage.id);
	}
	vector<vector<uint32_t>> needed_by(plan.stages.size());
	for (auto stage = plan.stages.rbegin(); stage != plan.stages.rend(); ++stage) {
		const bool is_own = plan.IsRunByCoordinator(stage->id);
		for (const auto input : stage->input_exchanges) {
			received_through[input] = is_own ? input : received_through[stage->id];
		}
		if (is_own) {
			needed_by[received_through[stage->id]].push_back(stage->id);
		}
	}

	const std::function<void(reference<PhysicalOperator> &)> visit = [&](reference<PhysicalOperator> &op) {
		for (auto &child : op.get().children) {
			visit(child);
		}
		const auto source = op.get().type == PhysicalOperatorType::TABLE_SCAN
		                        ? TryGetExchangeSource(op.get().Cast<PhysicalTableScan>())
		                        : nullptr;
		if (!source) {
			return;
		}
		for (const auto stage : needed_by[source->exchange]) {
			visit(stage_roots[stage]);
			op = physical_plan.Make<CoordinatorStage>(op.get(), stage_roots[stage].get(), shared_plan, stage);
		}
	};
	reference<PhysicalOperator> result(root);
	visit(result);
	return result;
}

void Fragmenter::ShowStages() {
	for (idx_t stage = 0; stage < sources.size(); stage++) {
		sources[stage].get().children.push_back(stage_roots[stage]);
	}
}

Fragment Fragmenter::Place(PhysicalOperator &op, bool order_matters) {
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN:
		return PlaceFileScan(op.Cast<PhysicalTableScan>(), order_matters);
	case PhysicalOperatorType::COLUMN_DATA_SCAN:
	case PhysicalOperatorType::DUMMY_SCAN:
	case PhysicalOperatorType::EMPTY_RESULT: {
		auto result = PlaceOnOne(op, order_matters);
		if (result.coordinator_only.empty()) {
			result.distribution = Distribution::REPLICATED;
		}
		return result;
	}
	case PhysicalOperatorType::EXPRESSION_SCAN:
	case PhysicalOperatorType::FILTER:
	case PhysicalOperatorType::PROJECTION:
	case PhysicalOperatorType::SECURE_VIEW:
	case PhysicalOperatorType::UNNEST:
		return PlaceRowWise(op, order_matters);
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN:
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
	case PhysicalOperatorType::CROSS_PRODUCT:
		return PlaceJoin(op, order_matters);
	case PhysicalOperatorType::UNION:
		return PlaceUnion(op, order_matters);
	case PhysicalOperatorType::HASH_GROUP_BY:
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
	case PhysicalOperatorType::PARTITIONED_AGGREGATE:
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		return PlaceAggregate(op);
	case PhysicalOperatorType::LIMITED_DISTINCT:
		return PlaceLimitedDistinct(op.Cast<PhysicalLimitedDistinct>());
	case PhysicalOperatorType::TOP_N:
		return PlaceTopN(op.Cast<PhysicalTopN>());
	case PhysicalOperatorType::LIMIT: {
		const auto &limit = op.Cast<PhysicalLimit>();
		return PlaceLimit(op, limit.limit_val, limit.offset_val, order_matters);
	}
	case PhysicalOperatorType::STREAMING_LIMIT: {
		const auto &limit = op.Cast<PhysicalStreamingLimit>();
		return PlaceLimit(op, limit.limit_val, limit.offset_val, order_matters);
	}
	case PhysicalOperatorType::WINDOW:
		return PlaceWindow(op.Cast<PhysicalWindow>());
	case PhysicalOperatorType::COPY_TO_FILE:
		return PlaceCopy(op.Cast<PhysicalCopyToFile>());
	default:
		return PlaceOnOne(op, order_matters);
	}
}

Fragment Fragmenter::PlaceChild(PhysicalOperator &op, idx_t child, bool order_matters) {
	return Place(op.children[child].get(), NeedsOrderedInput(op, child, order_matters));
}

Fragment Fragmenter::PlaceOnOne(PhysicalOperator &op, bool order_matters) {
	idx_t child_count = op.children.size();
	if (op.type == PhysicalOperatorType::RECURSIVE_CTE || op.type == PhysicalOperatorType::RECURSIVE_KEY_CTE) {
		// The recursive member runs many times, but an exchange can only be read once.
		child_count = 1;
	}
	vector<Fragment> children;
	for (idx_t i = 0; i < child_count; i++) {
		children.push_back(PlaceChild(op, i, order_matters));
	}
	return PlaceOnOne(op, std::move(children), order_matters);
}

Fragment Fragmenter::PlaceOnOne(PhysicalOperator &op, vector<Fragment> children, bool order_matters) {
	Fragment result(op);
	for (idx_t i = 0; i < children.size(); i++) {
		auto &child = children[i];
		Gather(child, NeedsOrderedInput(op, i, order_matters));
		Attach(op.children[i], child);
		result.inputs.insert(result.inputs.end(), child.inputs.begin(), child.inputs.end());
		if (result.coordinator_only.empty()) {
			result.coordinator_only = child.coordinator_only;
		}
	}
	if (!result.inputs.empty()) {
		ForgetFilePartitions(op);
	}
	if (result.coordinator_only.empty()) {
		result.coordinator_only = FindWorkerObstacle(context, op);
	}
	return result;
}

Fragment Fragmenter::PlaceFileScan(PhysicalTableScan &scan, bool order_matters) {
	Fragment result(scan);
	result.coordinator_only = FindWorkerObstacle(context, scan);
	if (!result.coordinator_only.empty()) {
		return result;
	}
	vector<ScanFile> files;
	if (!ResolveScanFiles(context, scan, scan.bind_data->Cast<MultiFileBindData>(), files)) {
		result.coordinator_only = "Workers cannot open the files of a scan under the names that the statement uses";
		return result;
	}
	unordered_set<string> paths;
	for (const auto &file : files) {
		if (!paths.insert(file.file.path).second) {
			result.coordinator_only = "a scan reads the same file more than once";
			return result;
		}
		reads_local_files = reads_local_files || !FileSystem::IsRemoteFile(file.file.path);
	}
	const auto read_all = [&](Distribution distribution) {
		vector<OpenFileInfo> all;
		all.reserve(files.size());
		for (const auto &file : files) {
			all.push_back(file.file);
		}
		scan_files[scan] = {make_shared_ptr<SimpleMultiFileList>(std::move(all))};
		result.distribution = distribution;
		return result;
	};
	if (files.size() <= 1 && EstimateRowsBeforeFilters(context, scan) <= MAX_REPLICATED_ROWS) {
		return read_all(Distribution::REPLICATED);
	}
	const bool ordered = order_matters && PhysicalPlanGenerator::PreserveInsertionOrder(context, scan);
	auto split = SplitScanFiles(files, NumericCast<uint32_t>(worker_count), ordered,
	                            [&](const vector<OpenFileInfo> &cut) { return CountRowGroups(context, scan, cut); });
	const auto active_parts = std::count_if(split.begin(), split.end(),
	                                        [](const shared_ptr<MultiFileList> &part) { return !part->IsEmpty(); });
	if (active_parts <= 1) {
		// Only one Worker would read anything (e.g., a single CSV or single-row-group Parquet file).
		return read_all(Distribution::SINGLE);
	}
	result.distribution = Distribution::PARTITIONED;
	scan_files[scan] = std::move(split);
	if (!ordered) {
		auto hive_columns = FindHivePartitionColumns(context, scan, scan.bind_data->Cast<MultiFileBindData>());
		if (!hive_columns.empty()) {
			DeferredPartitionScan deferred {scan, std::move(files), {}};
			for (auto &col : hive_columns) {
				const idx_t out_col = col.output_column;
				deferred.columns.emplace_back(out_col, std::move(col));
			}
			result.deferred_scans.push_back(std::move(deferred));
		}
	}
	return result;
}

Fragment Fragmenter::PlaceRowWise(PhysicalOperator &op, bool order_matters) {
	auto child = PlaceChild(op, 0, order_matters);
	if (child.distribution == Distribution::SINGLE || !FindWorkerObstacle(context, op).empty() ||
	    (child.distribution == Distribution::REPLICATED && IsVolatile(op))) {
		return PlaceOnOne(op, {child}, order_matters);
	}
	Attach(op.children[0], child);
	if (op.type == PhysicalOperatorType::PROJECTION) {
		vector<idx_t> from;
		vector<idx_t> to;
		vector<pair<idx_t, idx_t>> deferred_mapping;
		const auto &select_list = op.Cast<PhysicalProjection>().select_list;
		const auto &child_types = child.root.get().types;
		for (idx_t i = 0; i < select_list.size(); i++) {
			if (select_list[i]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
				const idx_t idx = select_list[i]->Cast<BoundReferenceExpression>().Index();
				from.push_back(idx);
				to.push_back(i);
				deferred_mapping.emplace_back(idx, i);
			} else if (!child.deferred_scans.empty()) {
				const auto src = GetSourceColumn(*select_list[i]);
				if (src.IsValid() && HashAlike(child_types[src.GetIndex()], select_list[i]->GetReturnType())) {
					deferred_mapping.emplace_back(src.GetIndex(), i);
				}
			}
		}
		child.hash_columns = MapColumns(child.hash_columns, from, to);
		if (!child.deferred_scans.empty()) {
			child.deferred_scans = RemapDeferredScans(child.deferred_scans, deferred_mapping);
		}
	} else if (op.type == PhysicalOperatorType::EXPRESSION_SCAN) {
		// Its columns are not those of its input.
		child.hash_columns.clear();
		child.deferred_scans.clear();
	}
	child.root = op;
	return child;
}

Fragment Fragmenter::PlaceJoin(PhysicalOperator &op, bool order_matters) {
	auto left = PlaceChild(op, 0, order_matters);
	auto right = PlaceChild(op, 1, order_matters);
	if (!FindWorkerObstacle(context, op).empty() || !left.coordinator_only.empty() ||
	    !CollocateJoinSides(op, left, right)) {
		return PlaceOnOne(op, {left, right}, order_matters);
	}
	Attach(op.children[0], left);
	Attach(op.children[1], right);
	if (!left.inputs.empty() || !right.inputs.empty()) {
		ForgetFilePartitions(op);
	}
	Fragment result(op, left.distribution == Distribution::PARTITIONED ? left.distribution : right.distribution);
	result.inputs = left.inputs;
	result.inputs.insert(result.inputs.end(), right.inputs.begin(), right.inputs.end());
	result.hash_columns = GetJoinedHashColumns(op, JoinSide::LEFT, left.hash_columns);
	if (result.hash_columns.empty()) {
		result.hash_columns = GetJoinedHashColumns(op, JoinSide::RIGHT, right.hash_columns);
	}
	const auto propagate_deferred = [&](const Fragment &side_fragment, JoinSide side) {
		const auto other_side = side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
		if (!result.hash_columns.empty() || !result.deferred_scans.empty() || side_fragment.deferred_scans.empty() ||
		    !side_fragment.hash_columns.empty() || op.type != PhysicalOperatorType::HASH_JOIN ||
		    !CanReplicate(GetJoinType(op), other_side)) {
			return;
		}
		vector<pair<idx_t, idx_t>> mapping;
		for (idx_t i = 0; i < op.types.size(); i++) {
			const auto source = GetJoinColumn(op.Cast<PhysicalHashJoin>(), i);
			if (source.side == side && source.column.IsValid()) {
				mapping.emplace_back(source.column.GetIndex(), i);
			}
		}
		result.deferred_scans = RemapDeferredScans(side_fragment.deferred_scans, mapping);
	};
	propagate_deferred(left, JoinSide::LEFT);
	propagate_deferred(right, JoinSide::RIGHT);
	return result;
}

bool Fragmenter::PlanDeferred(const Fragment &fragment, const vector<idx_t> &columns, DeferredPlan &plan_out) const {
	if (columns.empty() || fragment.distribution != Distribution::PARTITIONED || !fragment.hash_columns.empty() ||
	    fragment.deferred_scans.empty()) {
		return false;
	}
	vector<vector<shared_ptr<MultiFileList>>> splits;
	splits.reserve(fragment.deferred_scans.size());
	vector<uint64_t> worker_bytes(worker_count, 0);
	for (const auto &ds : fragment.deferred_scans) {
		vector<HivePartitionColumn> scan_cols;
		scan_cols.reserve(columns.size());
		for (const auto col : columns) {
			const auto entry =
			    std::find_if(ds.columns.begin(), ds.columns.end(),
			                 [col](const pair<idx_t, HivePartitionColumn> &e) { return e.first == col; });
			if (entry == ds.columns.end()) {
				return false;
			}
			scan_cols.push_back(entry->second);
		}
		vector<shared_ptr<MultiFileList>> split;
		const auto &bind_data = ds.scan.get().bind_data->Cast<MultiFileBindData>();
		if (!SplitScanFilesByPartition(context, bind_data, ds.files, scan_cols, NumericCast<uint32_t>(worker_count),
		                               split, worker_bytes)) {
			return false;
		}
		splits.push_back(std::move(split));
	}
	if (!IsPartitionSplitBalanced(worker_bytes)) {
		return false;
	}
	plan_out.splits = std::move(splits);
	plan_out.hash_columns = columns;
	return true;
}

void Fragmenter::CommitDeferred(Fragment &fragment, DeferredPlan &deferred_plan) {
	D_ASSERT(deferred_plan.splits.size() == fragment.deferred_scans.size());
	for (idx_t i = 0; i < fragment.deferred_scans.size(); i++) {
		scan_files[fragment.deferred_scans[i].scan] = std::move(deferred_plan.splits[i]);
	}
	fragment.hash_columns = std::move(deferred_plan.hash_columns);
	fragment.deferred_scans.clear();
}

bool Fragmenter::TryCommitDeferredSubset(Fragment &fragment, const vector<idx_t> &columns) {
	if (fragment.deferred_scans.empty() || !fragment.hash_columns.empty()) {
		return false;
	}
	vector<idx_t> subset;
	for (const auto col : columns) {
		if (HasDeferredColumn(fragment, col) && std::find(subset.begin(), subset.end(), col) == subset.end()) {
			subset.push_back(col);
		}
	}
	if (subset.empty()) {
		return false;
	}
	DeferredPlan deferred_plan;
	const bool ok = TryKeyCombinations(
	    subset, [&](const vector<idx_t> &cols) { return PlanDeferred(fragment, cols, deferred_plan); });
	if (ok) {
		CommitDeferred(fragment, deferred_plan);
	}
	return ok;
}

bool Fragmenter::CollocateJoinSides(const PhysicalOperator &join, Fragment &left, Fragment &right) {
	if (left.distribution != Distribution::PARTITIONED && right.distribution != Distribution::PARTITIONED) {
		return left.distribution == Distribution::REPLICATED && right.distribution == Distribution::REPLICATED &&
		       !IsVolatile(join);
	}
	const auto type = GetJoinType(join);
	const bool is_asof = join.type == PhysicalOperatorType::ASOF_JOIN;
	if (is_asof && !CanReplicate(type, JoinSide::RIGHT)) {
		// With few keys on each side, DuckDB 2.0.1 loses rows of the right side that match nothing. A Worker would have
		// fewer keys than a local run.
		return false;
	}
	const double left_bytes = EstimateBytes(left.root);
	const double right_bytes = EstimateBytes(right.root);
	if (!right.coordinator_only.empty()) {
		// Otherwise, the Coordinator gets the rows of the left side and joins them itself. It cannot send a left side,
		// which the Workers would read only while somebody takes their rows. See CoordinatorStage.
		if (left.distribution != Distribution::PARTITIONED || !CanReplicate(type, JoinSide::RIGHT) ||
		    right_bytes * static_cast<double>(worker_count) >= left_bytes) {
			return false;
		}
		right = CutStage(right, ExchangeKind::BROADCAST);
		return true;
	}
	const auto keys = GetJoinKeys(join);
	const bool has_keys = keys.Exist();
	const auto cost_of_copying = [&](const Fragment &copied, JoinSide side, double bytes, const Fragment &other) {
		if (other.distribution != Distribution::PARTITIONED || !CanReplicate(type, side)) {
			return IMPOSSIBLE;
		}
		if (copied.distribution == Distribution::REPLICATED) {
			return 0.0;
		}
		if (has_keys && bytes > max_broadcast_bytes) {
			return IMPOSSIBLE;
		}
		const auto rows = static_cast<double>(copied.root.get().estimated_cardinality);
		return CostOfCopying(rows, bytes, worker_count);
	};
	// An AsOf join finds the best match of a row on the left, so it needs all candidates in one place.
	const double copy_left = is_asof ? IMPOSSIBLE : cost_of_copying(left, JoinSide::LEFT, left_bytes, right);
	const double copy_right = cost_of_copying(right, JoinSide::RIGHT, right_bytes, left);

	const double move_both = has_keys ? CostOfMoving(left_bytes + right_bytes) : IMPOSSIBLE;
	// A side that is partitioned by some of the keys can stay where it is.
	const auto left_partner = MapColumns(right.hash_columns, keys.right, keys.left);
	const auto right_partner = MapColumns(left.hash_columns, keys.left, keys.right);
	DeferredPlan left_partner_plan;
	const bool left_matches_right_deferred =
	    !left_partner.empty() && left.hash_columns.empty() && PlanDeferred(left, left_partner, left_partner_plan);
	DeferredPlan right_partner_plan;
	const bool right_matches_left_deferred =
	    !right_partner.empty() && right.hash_columns.empty() && PlanDeferred(right, right_partner, right_partner_plan);

	// Check if both sides can commit deferred Hive scans on a shared subset of join keys for zero network movement.
	DeferredPlan both_left_plan;
	DeferredPlan both_right_plan;
	bool can_colocate_both = false;
	if (!keys.left.empty() && left.hash_columns.empty() && right.hash_columns.empty() && !left.deferred_scans.empty() &&
	    !right.deferred_scans.empty()) {
		vector<idx_t> shared;
		for (idx_t i = 0; i < keys.left.size(); i++) {
			if (HasDeferredColumn(left, keys.left[i]) && HasDeferredColumn(right, keys.right[i])) {
				shared.push_back(i);
			}
		}
		const auto try_shared = [&](const vector<idx_t> &indices) {
			vector<idx_t> lcols;
			vector<idx_t> rcols;
			for (const auto idx : indices) {
				lcols.push_back(keys.left[idx]);
				rcols.push_back(keys.right[idx]);
			}
			return PlanDeferred(left, lcols, both_left_plan) && PlanDeferred(right, rcols, both_right_plan);
		};
		can_colocate_both = TryKeyCombinations(shared, try_shared);
	}

	// Check one-sided deferred Hive scans: keep the Hive side local and repartition only the other side.
	const auto plan_one_sided = [&](const Fragment &hive_side, const vector<idx_t> &hive_keys,
	                                const vector<idx_t> &other_keys, DeferredPlan &plan_out,
	                                vector<idx_t> &other_cols_out) {
		if (hive_keys.empty() || !hive_side.hash_columns.empty() || hive_side.deferred_scans.empty()) {
			return;
		}
		vector<idx_t> avail;
		for (idx_t i = 0; i < hive_keys.size(); i++) {
			if (HasDeferredColumn(hive_side, hive_keys[i])) {
				avail.push_back(i);
			}
		}
		TryKeyCombinations(avail, [&](const vector<idx_t> &indices) {
			vector<idx_t> hcols;
			vector<idx_t> ocols;
			for (const auto idx : indices) {
				hcols.push_back(hive_keys[idx]);
				ocols.push_back(other_keys[idx]);
			}
			if (PlanDeferred(hive_side, hcols, plan_out)) {
				other_cols_out = std::move(ocols);
				return true;
			}
			return false;
		});
	};
	DeferredPlan one_left_plan;
	vector<idx_t> one_left_right_cols;
	if (!can_colocate_both && right_partner.empty()) {
		plan_one_sided(left, keys.left, keys.right, one_left_plan, one_left_right_cols);
	}
	DeferredPlan one_right_plan;
	vector<idx_t> one_right_left_cols;
	if (!can_colocate_both && left_partner.empty()) {
		plan_one_sided(right, keys.right, keys.left, one_right_plan, one_right_left_cols);
	}

	const double colocate_both = can_colocate_both ? 0.0 : IMPOSSIBLE;
	double move_left = IMPOSSIBLE;
	if (!left_partner.empty()) {
		move_left = (left.hash_columns == left_partner || left_matches_right_deferred) ? 0.0 : CostOfMoving(left_bytes);
	} else if (!one_right_left_cols.empty()) {
		move_left = CostOfMoving(left_bytes);
	}
	double move_right = IMPOSSIBLE;
	if (!right_partner.empty()) {
		move_right =
		    (right.hash_columns == right_partner || right_matches_left_deferred) ? 0.0 : CostOfMoving(right_bytes);
	} else if (!one_left_right_cols.empty()) {
		move_right = CostOfMoving(right_bytes);
	}

	const auto null_keys = [&](JoinSide side) {
		if (keys.null_matches) {
			return NullKeys::TOGETHER;
		}
		// See MakeHashKey for the NULL of an expression.
		return keys.left.empty() || KeepsUnmatchedRows(type, side) ? NullKeys::ANYWHERE : NullKeys::NOWHERE;
	};
	if (keys.null_matches) {
		// One of the sides may stay where it is.
		KeepNullKeysTogether(left);
		KeepNullKeysTogether(right);
	}
	const double best = std::min({copy_right, copy_left, colocate_both, move_right, move_left, move_both});
	if (best == IMPOSSIBLE) {
		return false;
	}
	if (best == copy_right) {
		if (right.distribution != Distribution::REPLICATED) {
			right = CutStage(right, ExchangeKind::BROADCAST);
		}
	} else if (best == copy_left) {
		if (left.distribution != Distribution::REPLICATED) {
			left = CutStage(left, ExchangeKind::BROADCAST);
		}
	} else if (best == colocate_both) {
		CommitDeferred(left, both_left_plan);
		CommitDeferred(right, both_right_plan);
	} else if (best == move_right) {
		if (right_matches_left_deferred) {
			CommitDeferred(right, right_partner_plan);
		} else if (!right_partner.empty()) {
			if (right.hash_columns != right_partner) {
				right = Repartition(right, right_partner, null_keys(JoinSide::RIGHT));
			}
		} else {
			CommitDeferred(left, one_left_plan);
			right = Repartition(right, one_left_right_cols, null_keys(JoinSide::RIGHT));
		}
	} else if (best == move_left) {
		if (left_matches_right_deferred) {
			CommitDeferred(left, left_partner_plan);
		} else if (!left_partner.empty()) {
			if (left.hash_columns != left_partner) {
				left = Repartition(left, left_partner, null_keys(JoinSide::LEFT));
			}
		} else {
			CommitDeferred(right, one_right_plan);
			left = Repartition(left, one_right_left_cols, null_keys(JoinSide::LEFT));
		}
	} else if (!keys.left.empty()) {
		left = Repartition(left, keys.left, null_keys(JoinSide::LEFT));
		right = Repartition(right, keys.right, null_keys(JoinSide::RIGHT));
	} else {
		left = Repartition(left, keys.left_expressions, null_keys(JoinSide::LEFT));
		right = Repartition(right, keys.right_expressions, null_keys(JoinSide::RIGHT));
	}
	return true;
}

Fragment Fragmenter::PlaceUnion(PhysicalOperator &op, bool order_matters) {
	// Every Worker has a part of each input, so that together they do not have the rows in the order of the inputs.
	const bool ordered = order_matters && PhysicalPlanGenerator::PreserveInsertionOrder(context, op);
	vector<Fragment> children;
	for (idx_t i = 0; i < op.children.size(); i++) {
		children.push_back(PlaceChild(op, i, order_matters));
	}
	const auto have = [&](Distribution distribution) {
		return std::any_of(children.begin(), children.end(),
		                   [&](const Fragment &child) { return child.distribution == distribution; });
	};
	const bool runs_on_workers = std::all_of(children.begin(), children.end(),
	                                         [](const Fragment &child) { return child.coordinator_only.empty(); });
	const bool partitioned = have(Distribution::PARTITIONED);
	if (partitioned ? ordered || !runs_on_workers : have(Distribution::SINGLE)) {
		return PlaceOnOne(op, std::move(children), order_matters);
	}
	if (partitioned) {
		for (idx_t i = 0; i < children.size(); i++) {
			auto &child = children[i];
			// One Worker has the rows, or adds them. The others can do their part of the work on them.
			const bool spread = child.distribution != Distribution::PARTITIONED;
			// DuckDB may start an input only when the ones before it have ended, and these may wait until somebody
			// reads their rows. A stage of its own reads the rows of the Coordinator without waiting for that.
			const bool reads_from_coordinator =
			    i > 0 && std::any_of(child.inputs.begin(), child.inputs.end(),
			                         [&](uint32_t input) { return plan.IsRunByCoordinator(input); });
			if (spread || reads_from_coordinator) {
				child = Repartition(child, vector<idx_t>());
			}
		}
	}
	const auto &first = children[0];
	Fragment result(op, first.distribution);
	result.hash_columns = first.hash_columns;
	for (idx_t i = 0; i < children.size(); i++) {
		Attach(op.children[i], children[i]);
		result.inputs.insert(result.inputs.end(), children[i].inputs.begin(), children[i].inputs.end());
		if (children[i].hash_columns != result.hash_columns) {
			result.hash_columns.clear();
		}
	}
	// If every child is an uncut deferred Hive scan (or union of them) with common partition columns, combine them so
	// an operator above the UNION ALL can partition all scans together.
	if (partitioned && result.hash_columns.empty() &&
	    std::all_of(children.begin(), children.end(), [](const Fragment &child) {
		    return child.hash_columns.empty() && !child.deferred_scans.empty();
	    })) {
		vector<pair<idx_t, idx_t>> common_cols;
		for (idx_t col = 0; col < op.types.size(); col++) {
			if (std::all_of(children.begin(), children.end(),
			                [col](const Fragment &child) { return HasDeferredColumn(child, col); })) {
				common_cols.emplace_back(col, col);
			}
		}
		if (!common_cols.empty()) {
			for (const auto &child : children) {
				auto filtered = RemapDeferredScans(child.deferred_scans, common_cols);
				result.deferred_scans.insert(result.deferred_scans.end(), std::make_move_iterator(filtered.begin()),
				                             std::make_move_iterator(filtered.end()));
			}
		}
	}
	return result;
}

Fragment Fragmenter::PlaceAggregate(PhysicalOperator &op) {
	bool order_matters = NeedsOrderedInput(op, 0, false);
	if (order_matters) {
		// DuckDB says so for most aggregates without groups, if only because of the last digits of a sum. Its threads
		// do not keep the order either. So it counts if the rows have to move in any case, as for list, but does not
		// keep the Workers from aggregating them.
		const auto aggregation = DescribeAggregation(op);
		TwoStageAggregate split;
		order_matters =
		    !TrySplitAggregate(context, aggregation.groups, aggregation.aggregates, aggregation.filter_columns, split);
	}
	auto child = Place(op.children[0].get(), order_matters);
	const bool reads_scan_directly = child.distribution == Distribution::SINGLE && child.inputs.empty();
	if (op.type == PhysicalOperatorType::PARTITIONED_AGGREGATE && !reads_scan_directly) {
		return PlaceAggregate(MakeHashAggregate(op.Cast<PhysicalPartitionedAggregate>()), std::move(child));
	}
	return PlaceAggregate(op, std::move(child));
}

PhysicalOperator &Fragmenter::MakeHashAggregate(const PhysicalPartitionedAggregate &op) {
	auto &result = physical_plan.Make<PhysicalHashAggregate>(
	    context, op.types, CopyAll(op.aggregates), CopyAll(op.groups), vector<GroupingSet>(),
	    vector<unsafe_vector<ProjectionIndex>>(), op.estimated_cardinality, TupleDataValidityType::CAN_HAVE_NULL_VALUES,
	    TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	result.children.push_back(op.children[0]);
	return result;
}

Fragment Fragmenter::PlaceAggregate(PhysicalOperator &op, Fragment child) {
	if (child.distribution != Distribution::PARTITIONED || !FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	const auto aggregation = DescribeAggregation(op);
	const auto group_columns = aggregation.grouping_sets.empty() ? GetColumns(aggregation.groups) : vector<idx_t>();
	const auto groups = Range(aggregation.groups.size());
	const auto make_aggregate = [&](const vector<LogicalType> &types, vector<unique_ptr<Expression>> aggregates,
	                                vector<unique_ptr<Expression>> group_expressions, bool with_grouping_sets,
	                                const Fragment &input) -> PhysicalOperator & {
		auto &result =
		    aggregation.groups.empty() && aggregation.grouping_sets.empty()
		        ? physical_plan.Make<PhysicalUngroupedAggregate>(types, std::move(aggregates), op.estimated_cardinality,
		                                                         TupleDataValidityType::CAN_HAVE_NULL_VALUES)
		        : physical_plan.Make<PhysicalHashAggregate>(
		              context, types, std::move(aggregates), std::move(group_expressions),
		              with_grouping_sets ? aggregation.grouping_sets : vector<GroupingSet>(),
		              with_grouping_sets ? aggregation.grouping_functions : vector<unsafe_vector<ProjectionIndex>>(),
		              op.estimated_cardinality, aggregation.group_validity,
		              TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		result.children.push_back(input.root);
		return result;
	};

	// All rows of a group are on one Worker already if the input is partitioned by some of the groups, or its
	// Hive-partitioned file scan(s) can divide cleanly by some of them.
	auto partitioned_groups = MapColumns(child.hash_columns, group_columns, groups);
	if (partitioned_groups.empty() && !group_columns.empty() && TryCommitDeferredSubset(child, group_columns)) {
		partitioned_groups = MapColumns(child.hash_columns, group_columns, groups);
	}
	TwoStageAggregate split;
	if (partitioned_groups.empty() &&
	    TrySplitAggregate(context, aggregation.groups, aggregation.aggregates, aggregation.filter_columns, split)) {
		// Does not look at the estimated number of groups: files have no distinct counts, so it is often the number of
		// rows. A first stage that reduces nothing is cheap compared with a needless exchange of all rows.
		child.root =
		    make_aggregate(split.types, std::move(split.export_states), CopyAll(aggregation.groups), false, child);
		child.hash_columns.clear();
		auto states = group_columns.empty() ? CutStage(child, ExchangeKind::GATHER) : Repartition(child, groups);
		for (idx_t i = 0; i < aggregation.grouping_functions.size(); i++) {
			split.results.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, split.types.size()));
			split.types.push_back(LogicalType::BIGINT);
		}
		states.root =
		    make_aggregate(split.types, std::move(split.combine_states), std::move(split.groups), true, states);
		auto &results =
		    physical_plan.Make<PhysicalProjection>(op.types, std::move(split.results), op.estimated_cardinality);
		results.children.push_back(states.root);
		states.root = results;
		return states;
	}
	if (group_columns.empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	if (partitioned_groups.empty()) {
		child = Repartition(child, group_columns);
	}
	KeepNullKeysTogether(child);
	Attach(op.children[0], child);
	child.root = op;
	child.hash_columns = partitioned_groups.empty() ? groups : partitioned_groups;
	return child;
}

Fragment Fragmenter::PlaceLimitedDistinct(PhysicalLimitedDistinct &op) {
	auto child = PlaceChild(op, 0, false);
	if (child.distribution != Distribution::PARTITIONED || !op.aggregates.empty() ||
	    !FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	// Every Worker sends as many groups as the result needs, or all that it has.
	Attach(op.children[0], child);
	vector<unique_ptr<Expression>> groups;
	for (const auto &type : op.types) {
		groups.push_back(make_uniq<BoundReferenceExpression>(type, groups.size()));
	}
	auto &result = physical_plan.Make<PhysicalLimitedDistinct>(
	    op.types, std::move(groups), vector<unique_ptr<Expression>>(), op.limit, op.estimated_cardinality);
	result.children.push_back(op);
	child.root = op;
	return PlaceOnOne(result, {child}, false);
}

Fragment Fragmenter::PlaceTopN(PhysicalTopN &op) {
	auto child = PlaceChild(op, 0, false);
	if (child.distribution == Distribution::PARTITIONED && FindWorkerObstacle(context, op).empty() &&
	    op.limit <= NumericLimits<idx_t>::Maximum() - op.offset) {
		// Every Worker sends only the rows that can be in the result.
		const idx_t limit = op.limit + op.offset;
		vector<BoundOrderByNode> orders;
		for (const auto &order : op.orders) {
			orders.push_back(order.Copy());
		}
		auto &first = physical_plan.Make<PhysicalTopN>(op.types, std::move(orders), limit, idx_t(0), op.dynamic_filter,
		                                               MinValue(limit, child.root.get().estimated_cardinality));
		first.children.push_back(child.root);
		child.root = first;
	}
	return PlaceOnOne(op, {child}, false);
}

Fragment Fragmenter::PlaceLimit(PhysicalOperator &op, const BoundLimitNode &limit, const BoundLimitNode &offset,
                                bool order_matters) {
	// Each thread keeps this many rows if their order counts. DuckDB has the same limit.
	constexpr idx_t MAX_ORDERED_ROWS = 10000;
	auto child = PlaceChild(op, 0, order_matters);
	const bool has_offset = offset.Type() != LimitNodeType::UNSET;
	if (child.distribution != Distribution::PARTITIONED || limit.Type() != LimitNodeType::CONSTANT_VALUE ||
	    (has_offset && offset.Type() != LimitNodeType::CONSTANT_VALUE)) {
		return PlaceOnOne(op, {child}, order_matters);
	}
	const auto rows = limit.GetConstantValue() + (has_offset ? offset.GetConstantValue() : 0);
	const bool ordered =
	    NeedsOrderedInput(op, 0, order_matters) && PhysicalPlanGenerator::PreserveInsertionOrder(context, child.root);
	if (rows <= (ordered ? MAX_ORDERED_ROWS : PhysicalLimit::MAX_LIMIT_VALUE)) {
		// Every Worker sends only rows that can be in the result.
		auto first_rows = BoundLimitNode::ConstantValue(NumericCast<int64_t>(rows));
		const auto cardinality = MinValue(rows, child.root.get().estimated_cardinality);
		auto &first = ordered ? static_cast<PhysicalOperator &>(physical_plan.Make<PhysicalLimit>(
		                            op.types, std::move(first_rows), BoundLimitNode(), cardinality))
		                      : physical_plan.Make<PhysicalStreamingLimit>(op.types, std::move(first_rows),
		                                                                   BoundLimitNode(), cardinality, true);
		first.children.push_back(child.root);
		child.root = first;
	}
	return PlaceOnOne(op, {child}, order_matters);
}

Fragment Fragmenter::PlaceWindow(PhysicalWindow &op) {
	auto child = PlaceChild(op, 0, false);
	if (child.distribution != Distribution::PARTITIONED || op.is_order_dependent ||
	    !FindWorkerObstacle(context, op).empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	// DuckDB only puts windows with the same partitions into one operator.
	const auto &partitions = op.select_list[0]->Cast<BoundWindowExpression>().Partitions();
	if (partitions.empty()) {
		return PlaceOnOne(op, {child}, false);
	}
	const auto partition_columns = GetColumns(partitions);
	if (partition_columns.empty()) {
		vector<unique_ptr<Expression>> keys;
		for (const auto &partition : partitions) {
			keys.push_back(MakeHashKey(*partition));
		}
		child = Repartition(child, keys, NullKeys::TOGETHER);
	} else if (!IsPartitionedBy(child, partition_columns) && !TryCommitDeferredSubset(child, partition_columns)) {
		child = Repartition(child, partition_columns);
	}
	KeepNullKeysTogether(child);
	Attach(op.children[0], child);
	if (!child.inputs.empty()) {
		ForgetFilePartitions(op);
	}
	child.root = op;
	return child;
}

Fragment Fragmenter::PlaceCopy(PhysicalCopyToFile &copy) {
	auto child = PlaceChild(copy, 0, false);
	// Local files that the statement reads are on storage that all Workers share. Then the directory may be too.
	const bool is_shared = FileSystem::IsRemoteFile(copy.file_path) || reads_local_files;
	if (child.distribution != Distribution::PARTITIONED || !is_shared || !CanSplitCopy(copy)) {
		return PlaceOnOne(copy, {child}, false);
	}
	Attach(copy.children[0], child);
	LocalFileSystem local_fs;
	if (!FileSystem::IsRemoteFile(copy.file_path)) {
		changes.Set(copy.file_path, local_fs.MakePathAbsolute(copy.file_path, ClientData::Get(context).file_opener));
	}
	auto &result = physical_plan.Make<DistributedCopy>(copy);
	plan.copy_directory = copy.file_path;
	plan.copy_overwrite_mode = copy.overwrite_mode;
	if (!copy.filename_pattern.HasUUID()) {
		FilenamePattern unique_names;
		unique_names.SetFilenamePattern("data_{uuid}");
		changes.Set(copy.filename_pattern, std::move(unique_names));
	}
	// The Coordinator has checked the directory, and other Workers may already have written to it.
	changes.Set(copy.overwrite_mode, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
	changes.Set(copy.return_type, CopyFunctionReturnType::CHANGED_ROWS_AND_FILE_LIST);
	// one report from each Worker
	changes.Set(copy.types, DistributedCopy::ReportTypes());
	changes.Set(copy.estimated_cardinality, worker_count);
	child.root = copy;
	const auto reports = CutStage(child, ExchangeKind::GATHER);
	result.children.push_back(reports.root);
	Fragment rest(result);
	rest.inputs = reports.inputs;
	rest.coordinator_only = "only the Coordinator can finish a COPY";
	return rest;
}

void Fragmenter::Gather(Fragment &fragment, bool ordered) {
	if (fragment.distribution == Distribution::PARTITIONED) {
		Exchange exchange;
		exchange.ordered = ordered && PhysicalPlanGenerator::PreserveInsertionOrder(context, fragment.root);
		fragment = CutStage(fragment, std::move(exchange));
	}
	// Any participant has all rows of a REPLICATED fragment.
	fragment.distribution = Distribution::SINGLE;
}

void Fragmenter::KeepNullKeysTogether(const Fragment &fragment) {
	for (const auto input : fragment.inputs) {
		auto &null_keys = plan.exchanges[input].null_keys;
		if (null_keys == NullKeys::ANYWHERE) {
			null_keys = NullKeys::TOGETHER;
		}
	}
}

Fragment Fragmenter::Repartition(const Fragment &fragment, vector<idx_t> hash_columns, NullKeys null_keys) {
	Exchange exchange;
	exchange.kind = ExchangeKind::REPARTITION;
	exchange.hash_columns = std::move(hash_columns);
	exchange.null_keys = null_keys;
	return CutStage(fragment, std::move(exchange));
}

Fragment Fragmenter::Repartition(Fragment fragment, const vector<unique_ptr<Expression>> &keys, NullKeys null_keys) {
	auto &root = fragment.root.get();
	Exchange exchange;
	exchange.kind = ExchangeKind::REPARTITION;
	exchange.null_keys = null_keys;
	exchange.types = root.types;

	auto types = root.types;
	vector<unique_ptr<Expression>> columns;
	for (const auto &type : root.types) {
		columns.push_back(make_uniq<BoundReferenceExpression>(type, columns.size()));
	}
	for (const auto &key : keys) {
		exchange.hash_columns.push_back(columns.size());
		types.push_back(key->GetReturnType());
		columns.push_back(key->Copy());
	}
	auto &projection =
	    physical_plan.Make<PhysicalProjection>(std::move(types), std::move(columns), root.estimated_cardinality);
	projection.children.push_back(root);
	fragment.root = projection;
	auto result = CutStage(fragment, std::move(exchange));
	// The rows do not contain what they are partitioned by.
	result.hash_columns.clear();
	return result;
}

Fragment Fragmenter::CutStage(const Fragment &fragment, ExchangeKind kind) {
	Exchange exchange;
	exchange.kind = kind;
	return CutStage(fragment, std::move(exchange));
}

Fragment Fragmenter::CutStage(const Fragment &fragment, Exchange exchange) {
	auto &root = fragment.root.get();
	Stage stage;
	stage.id = NumericCast<uint32_t>(plan.stages.size());
	stage.input_exchanges = fragment.inputs;
	if (!fragment.coordinator_only.empty()) {
		stage.participants = {plan.Coordinator()};
	} else if (fragment.distribution == Distribution::PARTITIONED) {
		stage.participants = Range(worker_count);
	} else {
		// The Workers take turns.
		stage.participants = {stage.id % worker_count};
	}
	for (const auto input : stage.input_exchanges) {
		plan.exchanges[input].consumers = stage.participants;
	}
	if (fragment.coordinator_only.empty()) {
		stage.plans = EncodePlans(root, stage.participants);
	}

	exchange.id = stage.id;
	exchange.producers = stage.participants;
	if (exchange.types.empty()) {
		exchange.types = root.types;
	}

	auto distribution = Distribution::SINGLE;
	if (exchange.kind != ExchangeKind::GATHER) {
		distribution = exchange.kind == ExchangeKind::BROADCAST ? Distribution::REPLICATED : Distribution::PARTITIONED;
	}
	auto &source = CreateExchangeSource(physical_plan, exchange, root.estimated_cardinality);
	Fragment result(source, distribution);
	result.hash_columns = exchange.hash_columns;
	result.inputs = {exchange.id};
	plan.stages.push_back(std::move(stage));
	plan.exchanges.push_back(std::move(exchange));
	stage_roots.push_back(root);
	sources.push_back(source);
	return result;
}

vector<string> Fragmenter::EncodePlans(PhysicalOperator &root, const vector<idx_t> &participants) {
	vector<reference<PhysicalTableScan>> scans;
	CollectTableScans(root, scans);
	vector<string> plans;
	for (const auto participant : participants) {
		// Until the plan of this participant is encoded
		PlanChanges files_of_participant;
		for (auto &scan : scans) {
			const auto entry = scan_files.find(scan.get());
			if (entry == scan_files.end()) {
				continue;
			}
			const auto &lists = entry->second;
			auto &data = scan.get().bind_data->Cast<MultiFileBindData>();
			files_of_participant.Set(data.file_list, lists[lists.size() == 1 ? 0 : participant]);
			files_of_participant.Set(data.initial_reader, shared_ptr<BaseFileReader>());
			files_of_participant.Set(data.union_readers, vector<shared_ptr<BaseUnionData>>());
		}
		plans.push_back(EncodePlan(context, root));
	}
	return plans;
}

void Fragmenter::ForgetFilePartitions(PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::WINDOW) {
		changes.Set(op.Cast<PhysicalWindow>().partition_info.partition_columns, {});
	} else if (op.type == PhysicalOperatorType::ASOF_JOIN) {
		changes.Set(op.Cast<PhysicalAsOfJoin>().partition_infos, {});
	}
}

void Fragmenter::Attach(reference<PhysicalOperator> &child, const Fragment &fragment) {
	if (!RefersToSameObject(child.get(), fragment.root.get())) {
		changes.Set(child, reference<PhysicalOperator>(fragment.root));
	}
}

} // namespace duckskein
} // namespace duckdb
