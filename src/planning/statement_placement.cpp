#include "duckskein/planning/statement_placement.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/physical_table_scan_enum.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/function/window_function.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_sample.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/join_key_tap.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/execution/distributed_retry.hpp"
#include "duckskein/planning/aqe_planner.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/fragmenter.hpp"
#include "duckskein/planning/join_order.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/runtime_filter_planner.hpp"
#include "duckskein/planning/zonemap_stats.hpp"

#include <cmath>
#include <mutex>

namespace duckdb {
namespace duckskein {

namespace {

template <class PREDICATE>
bool AnyOperator(const LogicalOperator &op, const PREDICATE &matches) {
	return matches(op) ||
	       std::any_of(op.children.begin(), op.children.end(),
	                   [&](const unique_ptr<LogicalOperator> &child) { return AnyOperator(*child, matches); });
}

bool ReadsTable(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_GET && op.Cast<LogicalGet>().GetTable();
}

// Returns the options that the user has given to a scan of files that Workers can read. Those of COPY FROM are only in
// its bind data.
optional_ptr<const named_argument_map_t> GetFileOptions(const LogicalOperator &op) {
	if (op.type != LogicalOperatorType::LOGICAL_GET) {
		return nullptr;
	}
	// The bind data of read_text, read_duckdb and others has another class.
	const auto bind_data = op.Cast<LogicalGet>().bind_data.get();
	if (!TableFunctionMultiFileWrapper::CanSerializeBindData(bind_data)) {
		return nullptr;
	}
	return bind_data->Cast<MultiFileBindData>().bind_data->Cast<TableFunctionMultiFileData>().options.named_parameters;
}

// Whether a scan stores the rows that it rejects in temporary tables, which the client could not see on a Worker
bool StoresRejects(const LogicalOperator &op) {
	const auto options = GetFileOptions(op);
	if (!options) {
		return false;
	}
	const auto store_rejects = options->find("store_rejects");
	if (store_rejects != options->end()) {
		return BooleanValue::Get(store_rejects->second);
	}
	// naming one of the tables turns the option on
	return options->contains("rejects_table") || options->contains("rejects_scan");
}

// Whether a file is encrypted. Its key is not sent over the network.
bool IsEncrypted(const LogicalOperator &op) {
	static const Identifier OPTION("encryption_config");
	if (op.type == LogicalOperatorType::LOGICAL_COPY_TO_FILE) {
		const auto &copy_info = op.Cast<LogicalCopyToFile>().copy_info;
		return copy_info && copy_info->options.count(OPTION) > 0;
	}
	const auto options = GetFileOptions(op);
	return options && options->contains(OPTION);
}

// Returns why Workers cannot run any part of a statement, or an empty string if nothing in its logical plan tells so.
string FindRefusal(const LogicalOperator &statement) {
	if (!AnyOperator(statement, ReadsFiles)) {
		return "the statement reads no files";
	}
	if (AnyOperator(statement, StoresRejects)) {
		return "read_csv stores rejected rows in temporary tables";
	}
	if (AnyOperator(statement, IsEncrypted)) {
		return "the keys of an encrypted file are only known to the Coordinator";
	}
	return string();
}

struct StatementPlacement {
	QuerySettings settings;
	string cluster_name;
	vector<string> workers;
	bool only_explain = false;
	bool is_explain = false;
};

enum class FallbackCategory : uint8_t { NO_WORKERS, SINGLE_WORKER, UNSUPPORTED };

// Stores the most recent statement placement decision on a ClientContext.
class LastPlacementState : public ClientContextState {
public:
	static constexpr const char *STATE_KEY = "duckskein_last_placement";

	void Set(PlacementRecord record_p) {
		std::lock_guard<std::mutex> guard(lock);
		record = std::move(record_p);
		has_record = true;
	}

	bool Get(PlacementRecord &out) const {
		std::lock_guard<std::mutex> guard(lock);
		if (!has_record) {
			return false;
		}
		out = record;
		return true;
	}

private:
	mutable std::mutex lock;
	bool has_record = false;
	PlacementRecord record;
};

PlacementRecord MakeLocalPlacement(const string &cluster_name, const string &reason) {
	PlacementRecord record;
	record.execution_mode = "local";
	record.reason = reason;
	record.cluster_name = cluster_name;
	return record;
}

bool IsSpoolEligibleExchange(const Exchange &exchange, idx_t coordinator) {
	if (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated) {
		return false;
	}
	if (exchange.consumers.empty() || exchange.producers.empty()) {
		return false;
	}
	const auto has_coordinator = [coordinator](const vector<idx_t> &participants) {
		return std::find(participants.begin(), participants.end(), coordinator) != participants.end();
	};
	return !has_coordinator(exchange.consumers) && !has_coordinator(exchange.producers);
}

idx_t EstimateExchangeBytes(const Exchange &exchange, const PhysicalOperator &stage_root) {
	double bytes = EstimateBytes(stage_root);
	if (exchange.kind == ExchangeKind::BROADCAST ||
	    (exchange.kind == ExchangeKind::MATERIALIZED && exchange.replicated)) {
		bytes *= static_cast<double>(exchange.consumers.size());
	}
	if (!std::isfinite(bytes) || bytes <= 0.0) {
		return 0;
	}
	const double max_bytes = static_cast<double>(NumericLimits<idx_t>::Maximum() / 2);
	if (bytes >= max_bytes) {
		return NumericLimits<idx_t>::Maximum() / 2;
	}
	return static_cast<idx_t>(bytes);
}

// Leaves a statement to DuckDB. The user asked for the cluster in `force` mode, so there it is an error.
void RunLocally(ClientContext &context, const StatementPlacement &placement, const string &refusal,
                FallbackCategory category, bool degraded = false) {
	if (placement.settings.execution == ExecutionMode::FORCE) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "NO_DISTRIBUTED_PLAN", refusal);
	}
	if (!placement.only_explain) {
		const auto metrics = MetricsRegistry::Get(*context.db);
		switch (category) {
		case FallbackCategory::NO_WORKERS:
			metrics->RecordCoordinatorLocalFallbackNoWorkers();
			break;
		case FallbackCategory::SINGLE_WORKER:
			metrics->RecordCoordinatorLocalFallbackSingleWorker();
			break;
		case FallbackCategory::UNSUPPORTED:
			metrics->RecordCoordinatorLocalFallbackUnsupported();
			break;
		}
	}
	RecordLastPlacement(context, MakeLocalPlacement(placement.cluster_name, refusal));
	if (degraded) {
		DUCKDB_LOG_WARNING(context, "DuckSkein runs the statement locally: %s", refusal);
	} else {
		DUCKDB_LOG_INFO(context, "DuckSkein runs the statement locally: %s", refusal);
	}
}

bool UsesSeveralWorkers(const DistributedPlan &plan) {
	return std::any_of(plan.stages.begin(), plan.stages.end(),
	                   [](const Stage &stage) { return stage.participants.size() > 1; });
}

// Collects the keys of the runtime filters whose joins the Coordinator runs itself.
void CollectFilterKeys(PhysicalPlan &physical_plan, PhysicalOperator &root,
                       const vector<reference<PhysicalOperator>> &stage_roots,
                       const shared_ptr<const DistributedPlan> &plan, optional_ptr<PlanChanges> changes = nullptr) {
	for (const auto &filter : plan->filters) {
		if (filter.stage.IsValid() && !plan->IsRunByCoordinator(filter.stage.GetIndex())) {
			continue;
		}
		auto &join_root = filter.stage.IsValid() ? stage_roots[filter.stage.GetIndex()].get() : root;
		JoinKeyTap::Insert(
		    physical_plan, join_root, filter,
		    [plan, id = filter.id](ClientContext &context, auto keys) {
			    const auto query = CoordinatorState::Get(context)->GetQuery(context, plan);
			    query->AddFilterKeys(plan->Coordinator(), RuntimeFilterMessage {id, keys});
		    },
		    changes);
	}
}

bool IsReadOnlyLogicalOperatorType(LogicalOperatorType type) {
	switch (type) {
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_FILTER:
	case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
	case LogicalOperatorType::LOGICAL_WINDOW:
	case LogicalOperatorType::LOGICAL_UNNEST:
	case LogicalOperatorType::LOGICAL_LIMIT:
	case LogicalOperatorType::LOGICAL_ORDER_BY:
	case LogicalOperatorType::LOGICAL_TOP_N:
	case LogicalOperatorType::LOGICAL_DISTINCT:
	case LogicalOperatorType::LOGICAL_SAMPLE:
	case LogicalOperatorType::LOGICAL_PIVOT:
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
	case LogicalOperatorType::LOGICAL_GET:
	case LogicalOperatorType::LOGICAL_CHUNK_GET:
	case LogicalOperatorType::LOGICAL_DELIM_GET:
	case LogicalOperatorType::LOGICAL_EXPRESSION_GET:
	case LogicalOperatorType::LOGICAL_DUMMY_SCAN:
	case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
	case LogicalOperatorType::LOGICAL_CTE_REF:
	case LogicalOperatorType::LOGICAL_JOIN:
	case LogicalOperatorType::LOGICAL_DELIM_JOIN:
	case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
	case LogicalOperatorType::LOGICAL_ANY_JOIN:
	case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
	case LogicalOperatorType::LOGICAL_POSITIONAL_JOIN:
	case LogicalOperatorType::LOGICAL_ASOF_JOIN:
	case LogicalOperatorType::LOGICAL_DEPENDENT_JOIN:
	case LogicalOperatorType::LOGICAL_UNION:
	case LogicalOperatorType::LOGICAL_EXCEPT:
	case LogicalOperatorType::LOGICAL_INTERSECT:
	case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
		return true;
	default:
		return false;
	}
}

bool ExpressionIsRetrySafe(const Expression &expr) {
	if (expr.IsVolatile()) {
		return false;
	}
	bool safe = true;
	ExpressionIterator::VisitExpression<BoundAggregateExpression>(expr, [&](const auto &aggregate) {
		safe = safe && aggregate.Function().GetStability() != FunctionStability::VOLATILE;
	});
	ExpressionIterator::VisitExpression<BoundWindowExpression>(expr, [&](const auto &window) {
		safe = safe &&
		       (!window.AggregateFunction() ||
		        window.AggregateFunction()->GetStability() != FunctionStability::VOLATILE) &&
		       (!window.WindowFunction() || window.WindowFunction()->GetStability() != FunctionStability::VOLATILE);
	});
	return safe;
}

bool IsLogicalPlanRetryable(const LogicalOperator &op) {
	if (op.HasSideEffects() || !IsReadOnlyLogicalOperatorType(op.type)) {
		return false;
	}
	if (op.type == LogicalOperatorType::LOGICAL_SAMPLE) {
		const auto &sample = op.Cast<LogicalSample>();
		if (sample.sample_options && !sample.sample_options->repeatable) {
			return false;
		}
	}
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		const auto &get = op.Cast<LogicalGet>();
		if (get.extra_info.sample_options && !get.extra_info.sample_options->repeatable) {
			return false;
		}
		const auto fn_name = StringUtil::Lower(get.function.GetName().GetIdentifierName());
		if (StringUtil::StartsWith(fn_name, "duckskein_")) {
			return false;
		}
		for (const auto &entry : get.table_filters) {
			const auto &filter = entry.Filter();
			if (filter.filter_type == TableFilterType::EXPRESSION_FILTER &&
			    !ExpressionIsRetrySafe(*filter.Cast<ExpressionFilter>().expr)) {
				return false;
			}
		}
		for (const auto &filter : get.table_filters.GetMultiColumnFilters()) {
			if (filter->filter_type == TableFilterType::EXPRESSION_FILTER &&
			    !ExpressionIsRetrySafe(*filter->Cast<ExpressionFilter>().expr)) {
				return false;
			}
		}
	}
	bool has_unsafe_expr = false;
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](const unique_ptr<Expression> *expr) {
		if (!has_unsafe_expr && expr && *expr && !ExpressionIsRetrySafe(**expr)) {
			has_unsafe_expr = true;
		}
	});
	if (has_unsafe_expr) {
		return false;
	}
	for (const auto &child : op.children) {
		if (!IsLogicalPlanRetryable(*child)) {
			return false;
		}
	}
	return true;
}

string TryCutFragmenter(Fragmenter &fragmenter, PhysicalOperator &native, optional_ptr<PhysicalOperator> &root) {
	try {
		root = fragmenter.Cut(native);
	} catch (const std::exception &ex) {
		// The Fragmenter checks what Workers can run. Whatever it misses fails while a stage is encoded, and DuckDB
		// can still run the statement.
		const ErrorData error(ex);
		if (error.Type() == ExceptionType::INTERRUPT || error.Type() == ExceptionType::INTERNAL ||
		    error.Type() == ExceptionType::FATAL) {
			throw;
		}
		return error.RawMessage();
	}
	return fragmenter.Refusal();
}

DistributedAttemptPlan BuildDistributedAttempt(ClientContext &context, PhysicalPlan &physical_plan,
                                               PhysicalOperator &native, const StatementPlacement &placement,
                                               const vector<string> &workers, FallbackCategory &fallback_category,
                                               bool for_explain, bool record_undo) {
	DistributedAttemptPlan built;
	auto plan = make_shared_ptr<DistributedPlan>();
	plan->cluster_name = placement.cluster_name;
	plan->workers = workers;

	Fragmenter fragmenter(context, physical_plan, *plan);
	optional_ptr<PhysicalOperator> root;
	built.refusal = TryCutFragmenter(fragmenter, native, root);
	fallback_category = FallbackCategory::UNSUPPORTED;
	if (built.refusal.empty() && placement.settings.execution != ExecutionMode::FORCE && !UsesSeveralWorkers(*plan)) {
		built.refusal = "no part of it would run on several Workers";
		fallback_category = FallbackCategory::SINGLE_WORKER;
	}
	if (!built.refusal.empty()) {
		return built;
	}
	if (placement.settings.exchange_mode == ExchangeMode::OBJECT_STORE &&
	    placement.settings.exchange_spool_uri.empty()) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_SPOOL_URI",
		                    "duckskein_exchange_mode = 'object_store' requires duckskein_exchange_spool_uri to be "
		                    "set");
	}
	const auto coordinator = plan->Coordinator();
	const auto &stage_roots = fragmenter.StageRoots();
	idx_t direct_exchanges = 0;
	idx_t spooled_exchanges = 0;
	for (idx_t i = 0; i < plan->exchanges.size(); i++) {
		auto &exchange = plan->exchanges[i];
		const idx_t estimated_bytes =
		    i < stage_roots.size() ? EstimateExchangeBytes(exchange, stage_roots[i].get()) : 0;
		bool auto_selected = false;
		exchange.spooled = ShouldSpoolExchange(exchange, estimated_bytes, placement.settings.exchange_mode,
		                                       placement.settings.exchange_spool_uri, coordinator, auto_selected);
		if (auto_selected && !for_explain) {
			MetricsRegistry::Get(*context.db)->RecordExchangeAutoSpooled();
		}
		if (exchange.spooled) {
			spooled_exchanges++;
		} else if (exchange.kind != ExchangeKind::MATERIALIZED || exchange.replicated) {
			direct_exchanges++;
		}
	}
	if (spooled_exchanges > 0) {
		plan->spool_uri = placement.settings.exchange_spool_uri;
	}
	plan->filters = PlanRuntimeFilters(*plan, stage_roots, *root, placement.settings.runtime_filter_max_wait_ms > 0,
	                                   Settings::Get<DefaultCollationSetting>(context));
	PlanAQE(*plan, stage_roots, *root);
	fragmenter.SetPlan(plan);
	unordered_set<idx_t> worker_ids;
	for (const auto &stage : plan->stages) {
		for (const auto participant : stage.participants) {
			if (participant != coordinator) {
				worker_ids.insert(participant);
			}
		}
	}
	built.placement_record.execution_mode = "distributed";
	built.placement_record.cluster_name = plan->cluster_name;
	built.placement_record.workers_used = worker_ids.size();
	built.placement_record.stages = plan->stages.size();
	built.placement_record.direct_exchanges = direct_exchanges;
	built.placement_record.spooled_exchanges = spooled_exchanges;
	built.plan = plan;
	if (for_explain) {
		fragmenter.KeepChanges();
		fragmenter.ShowStages();
		built.root = root;
		return built;
	}
	CollectFilterKeys(physical_plan, *root, stage_roots, plan, record_undo ? &fragmenter.Changes() : nullptr);
	built.root = fragmenter.AddCoordinatorStages(*root, plan);
	if (record_undo) {
		built.changes = fragmenter.TakeChanges();
	} else {
		fragmenter.KeepChanges();
	}
	return built;
}

// Stands above a statement that Workers may be able to run parts of. DuckDB plans the statement as always. Then its
// physical plan is cut into stages, or runs locally as it is if that is not possible.
class LogicalDistributedStatement : public LogicalExtensionOperator {
public:
	LogicalDistributedStatement(unique_ptr<LogicalOperator> statement, StatementPlacement placement_p)
	    : placement(std::move(placement_p)) {
		children.push_back(std::move(statement));
	}

	string GetName() const override {
		return "DUCKSKEIN_DISTRIBUTED_STATEMENT";
	}
	optional_ptr<const string> GetTypeBindingVerificationIdentifier() const noexcept override {
		static const string IDENTIFIER = "DUCKSKEIN_DISTRIBUTED_STATEMENT";
		return IDENTIFIER;
	}
	vector<ColumnBinding> GetColumnBindings() override {
		return children[0]->GetColumnBindings();
	}
	bool SupportSerialization() const override {
		return false;
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		// Check logical plan retryability BEFORE planner.CreatePlan() moves table_filters out of LogicalGet nodes.
		const bool eligible_for_retry =
		    !placement.is_explain && !placement.only_explain && placement.settings.query_retry_count > 0 &&
		    !QueryProfiler::Get(context).IsEnabled() && IsLogicalPlanRetryable(*children[0]);
		auto &native = planner.CreatePlan(*children[0]);

		FallbackCategory fallback_category = FallbackCategory::UNSUPPORTED;
		auto attempt =
		    BuildDistributedAttempt(context, planner.PlanRef(), native, placement, placement.workers, fallback_category,
		                            /*for_explain=*/placement.only_explain, /*record_undo=*/eligible_for_retry);
		if (!attempt.refusal.empty()) {
			RunLocally(context, placement, attempt.refusal, fallback_category);
			return native;
		}
		RecordLastPlacement(context, attempt.placement_record);
		if (placement.only_explain) {
			return *attempt.root;
		}
		const bool has_copy = attempt.plan->HasCopy();
		unique_ptr<RetryExecutionSpec> retry_spec;
		if (eligible_for_retry) {
			D_ASSERT(!has_copy);
			retry_spec = make_uniq<RetryExecutionSpec>();
			retry_spec->physical_plan = &planner.PlanRef();
			retry_spec->native = &native;
			retry_spec->cluster_name = placement.cluster_name;
			retry_spec->execution_mode = placement.settings.execution;
			retry_spec->max_retries = placement.settings.query_retry_count;
			retry_spec->initial_attempt = std::move(attempt);
			StatementPlacement replan_placement = placement;
			retry_spec->replan = [replan_placement](ClientContext &ctx, PhysicalPlan &plan_ref,
			                                        PhysicalOperator &native_ref,
			                                        const vector<string> &healthy_workers) {
				FallbackCategory category = FallbackCategory::UNSUPPORTED;
				return BuildDistributedAttempt(ctx, plan_ref, native_ref, replan_placement, healthy_workers, category,
				                               /*for_explain=*/false, /*record_undo=*/true);
			};
			auto &attempt_root = *retry_spec->initial_attempt.root;
			CoordinatorState::Get(context)->InstallResultCollector(context, has_copy, std::move(retry_spec));
			return attempt_root;
		}
		CoordinatorState::Get(context)->InstallResultCollector(context, has_copy);
		return *attempt.root;
	}

protected:
	void ResolveTypes() override {
		types = children[0]->types;
	}

private:
	const StatementPlacement placement;
};

// Selects the Workers for a statement. Returns why there are none, or an empty string.
string SelectWorkers(ClientContext &context, StatementPlacement &placement, FallbackCategory &category,
                     bool &degraded) {
	degraded = false;
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		category = FallbackCategory::UNSUPPORTED;
		return "external access is disabled by configuration";
	}
	if (Settings::Get<DebugPhysicalTableScanExecutionStrategySetting>(context) ==
	    PhysicalTableScanExecutionStrategy::SYNCHRONOUS) {
		// A thread that waits for the rows of one stage may be the one that another stage needs.
		category = FallbackCategory::UNSUPPORTED;
		return "the scans are synchronous, so that they cannot wait for Workers";
	}
	const auto clusters = ClusterManager::Get(*context.db);
	const bool force = placement.settings.execution == ExecutionMode::FORCE;
	if (!force && placement.settings.cluster.empty() && clusters->ListClusters().empty()) {
		category = FallbackCategory::NO_WORKERS;
		return "there is no cluster";
	}
	const auto cluster = clusters->GetCluster(placement.settings.cluster);
	placement.cluster_name = cluster.name;
	placement.workers = clusters->FindAvailableWorkers(cluster);
	if (!placement.workers.empty()) {
		return string();
	}
	if (force) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::NO_AVAILABLE_WORKERS, "",
		                    "no Worker of the cluster '" + cluster.name + "' is available; duckskein_workers('" +
		                        cluster.name + "') tells why");
	}
	category = FallbackCategory::NO_WORKERS;
	degraded = true;
	return "no Worker is available";
}

// Whether DuckDB makes a physical plan of `plan` to run or to explain it.
bool HasPhysicalPlan(const LogicalOperator &plan) {
	reference<const LogicalOperator> cursor(plan);
	while (true) {
		const auto &op = cursor.get();
		if (op.type == LogicalOperatorType::LOGICAL_PREPARE) {
			// DuckDB plans a prepared statement that reads files again in every EXECUTE.
			return false;
		}
		if (op.type == LogicalOperatorType::LOGICAL_EXPLAIN) {
			// DuckDB turns the logical plan into SQL.
			if (op.Cast<LogicalExplain>().explain_type == ExplainType::EXPLAIN_SQL || op.children.empty()) {
				return false;
			}
			cursor = *op.children[0];
		} else if (op.type == LogicalOperatorType::LOGICAL_EXECUTE && !op.children.empty()) {
			cursor = *op.children[0];
		} else {
			return true;
		}
	}
}

unique_ptr<JoinOrderSearch> SearchJoinOrder(OptimizerExtensionInput &input, const LogicalOperator &plan) {
	StatementPlacement placement;
	if (!HasPhysicalPlan(plan) || !FindRefusal(plan).empty()) {
		return nullptr;
	}
	placement.settings = QuerySettings::Read(input.context);
	FallbackCategory category = FallbackCategory::UNSUPPORTED;
	bool degraded = false;
	if (placement.settings.execution == ExecutionMode::OFF ||
	    !SelectWorkers(input.context, placement, category, degraded).empty() || placement.workers.size() < 2) {
		return nullptr;
	}
	return MakeJoinOrderSearch(input.context, plan,
	                           DistributedCostModel::FromContext(input.context, placement.workers.size()));
}

void PlaceStatement(OptimizerExtensionInput &input, unique_ptr<LogicalOperator> &plan) {
	if (!HasPhysicalPlan(*plan)) {
		return;
	}
	auto &context = input.context;
	reference<unique_ptr<LogicalOperator>> statement(plan);
	reference<unique_ptr<LogicalOperator>> cursor(plan);
	StatementPlacement placement;
	while (true) {
		if (cursor.get()->type == LogicalOperatorType::LOGICAL_EXPLAIN && !cursor.get()->children.empty()) {
			placement.is_explain = true;
			placement.only_explain = placement.only_explain ||
			                         cursor.get()->Cast<LogicalExplain>().explain_type == ExplainType::EXPLAIN_STANDARD;
			cursor = cursor.get()->children[0];
			statement = cursor;
		} else if (cursor.get()->type == LogicalOperatorType::LOGICAL_EXECUTE && !cursor.get()->children.empty()) {
			cursor = cursor.get()->children[0];
		} else {
			break;
		}
	}
	auto &root = *cursor.get();
	if (!AnyOperator(root, ReadsFiles) && !AnyOperator(root, ReadsTable)) {
		return;
	}
	placement.settings = QuerySettings::Read(context);
	if (placement.settings.execution == ExecutionMode::OFF) {
		RecordLastPlacement(context, MakeLocalPlacement(string(), "duckskein_execution is 'off'"));
		return;
	}
	FallbackCategory category = FallbackCategory::UNSUPPORTED;
	bool degraded = false;
	auto refusal = FindRefusal(root);
	if (refusal.empty()) {
		refusal = SelectWorkers(context, placement, category, degraded);
	}
	if (!refusal.empty()) {
		RunLocally(context, placement, refusal, category, degraded);
		return;
	}
	// Unwrap rebound LogicalExecute wrappers so PhysicalExecute does not sit above the distributed root:
	// PhysicalExecute keeps its child outside `children` and does not override GetSources(), so DuckDB's result
	// collector misses FIXED_ORDER and BatchIndex support on the underlying ExchangeSource (scrambling rows when
	// preserve_insertion_order = false).
	auto inner = std::move(cursor.get());
	RefineLogicalPlanCardinalities(context, *inner);
	statement.get() = make_uniq<LogicalDistributedStatement>(std::move(inner), std::move(placement));
}

} // namespace

void RecordLastPlacement(ClientContext &context, PlacementRecord record) {
	context.registered_state->GetOrCreate<LastPlacementState>(LastPlacementState::STATE_KEY)->Set(std::move(record));
}

bool TryGetLastPlacement(ClientContext &context, PlacementRecord &out) {
	const auto state = context.registered_state->Get<LastPlacementState>(LastPlacementState::STATE_KEY);
	return state && state->Get(out);
}

bool ShouldSpoolExchange(const Exchange &exchange, idx_t estimated_bytes, ExchangeMode mode, const string &spool_uri,
                         idx_t coordinator, bool &auto_selected) {
	auto_selected = false;
	if (!IsSpoolEligibleExchange(exchange, coordinator)) {
		return false;
	}
	if (mode == ExchangeMode::DIRECT) {
		return false;
	}
	if (mode == ExchangeMode::OBJECT_STORE) {
		if (spool_uri.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "MISSING_SPOOL_URI",
			                    "duckskein_exchange_mode = 'object_store' requires duckskein_exchange_spool_uri to be "
			                    "set");
		}
		return true;
	}
	if (spool_uri.empty()) {
		return false;
	}
	const idx_t producers = exchange.producers.size();
	const idx_t consumers = exchange.consumers.size();
	const bool high_fanout = producers >= DistributedCostModel::AUTO_SPOOL_MIN_FANOUT ||
	                         consumers >= DistributedCostModel::AUTO_SPOOL_MIN_FANOUT ||
	                         producers * consumers >= DistributedCostModel::AUTO_SPOOL_MIN_FANOUT;
	if (estimated_bytes >= DistributedCostModel::AUTO_SPOOL_MIN_BYTES || high_fanout) {
		auto_selected = true;
		return true;
	}
	return false;
}

void RegisterStatementPlacement(ExtensionLoader &loader) {
	OptimizerExtension extension;
	extension.join_order_search = SearchJoinOrder;
	extension.optimize_function = PlaceStatement;
	OptimizerExtension::Register(DBConfig::GetConfig(loader.GetDatabaseInstance()), std::move(extension));
}

} // namespace duckskein
} // namespace duckdb
