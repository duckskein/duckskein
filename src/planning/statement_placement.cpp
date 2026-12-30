#include "duckskein/planning/statement_placement.hpp"

#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/execution/physical_table_scan_enum.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/planner/operator/logical_copy_to_file.hpp"
#include "duckdb/planner/operator/logical_explain.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/exchange/join_key_tap.hpp"
#include "duckskein/execution/coordinator_query.hpp"
#include "duckskein/planning/aqe_planner.hpp"
#include "duckskein/planning/cost_model.hpp"
#include "duckskein/planning/fragmenter.hpp"
#include "duckskein/planning/join_order.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/runtime_filter_planner.hpp"
#include "duckskein/planning/zonemap_stats.hpp"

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
};

// Leaves a statement to DuckDB. The user asked for the cluster in `force` mode, so there it is an error.
void RunLocally(ClientContext &context, const StatementPlacement &placement, const string &refusal) {
	if (placement.settings.execution == ExecutionMode::FORCE) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::UNSUPPORTED_STATEMENT, "NO_DISTRIBUTED_PLAN", refusal);
	}
	if (!placement.only_explain) {
		MetricsRegistry::Get(*context.db)->RecordCoordinatorLocalFallback();
	}
	DUCKDB_LOG_INFO(context, "DuckSkein runs the statement locally: %s", refusal);
}

bool UsesSeveralWorkers(const DistributedPlan &plan) {
	return std::any_of(plan.stages.begin(), plan.stages.end(),
	                   [](const Stage &stage) { return stage.participants.size() > 1; });
}

// Collects the keys of the runtime filters whose joins the Coordinator runs itself.
void CollectFilterKeys(PhysicalPlan &physical_plan, PhysicalOperator &root,
                       const vector<reference<PhysicalOperator>> &stage_roots,
                       const shared_ptr<const DistributedPlan> &plan) {
	for (const auto &filter : plan->filters) {
		if (filter.stage.IsValid() && !plan->IsRunByCoordinator(filter.stage.GetIndex())) {
			continue;
		}
		auto &join_root = filter.stage.IsValid() ? stage_roots[filter.stage.GetIndex()].get() : root;
		JoinKeyTap::Insert(physical_plan, join_root, filter, [plan, id = filter.id](ClientContext &context, auto keys) {
			const auto query = CoordinatorState::Get(context)->GetQuery(context, plan);
			query->AddFilterKeys(plan->Coordinator(), RuntimeFilterMessage {id, keys});
		});
	}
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
		auto &native = planner.CreatePlan(*children[0]);
		auto plan = make_shared_ptr<DistributedPlan>();
		plan->cluster_name = placement.cluster_name;
		plan->workers = placement.workers;

		Fragmenter fragmenter(context, planner.PlanRef(), *plan);
		optional_ptr<PhysicalOperator> root;
		auto refusal = TryCut(fragmenter, native, root);
		if (refusal.empty() && placement.settings.execution != ExecutionMode::FORCE && !UsesSeveralWorkers(*plan)) {
			refusal = "no part of it would run on several Workers";
		}
		if (!refusal.empty()) {
			RunLocally(context, placement, refusal);
			return native;
		}
		const auto coordinator = plan->Coordinator();
		const auto has_coordinator = [coordinator](const vector<idx_t> &participants) {
			return std::find(participants.begin(), participants.end(), coordinator) != participants.end();
		};
		for (auto &exchange : plan->exchanges) {
			exchange.spooled = !placement.settings.exchange_spool_uri.empty() &&
			                   (exchange.kind != ExchangeKind::MATERIALIZED || exchange.replicated) &&
			                   !exchange.consumers.empty() && !has_coordinator(exchange.consumers) &&
			                   !has_coordinator(exchange.producers);
		}
		plan->filters =
		    PlanRuntimeFilters(*plan, fragmenter.StageRoots(), *root, placement.settings.runtime_filter_max_wait_ms > 0,
		                       Settings::Get<DefaultCollationSetting>(context));
		PlanAQE(*plan, fragmenter.StageRoots(), *root);
		fragmenter.KeepChanges();
		fragmenter.SetPlan(plan);
		if (placement.only_explain) {
			fragmenter.ShowStages();
			return *root;
		}
		CoordinatorState::Get(context)->InstallResultCollector(context, !plan->copy_directory.empty());
		CollectFilterKeys(planner.PlanRef(), *root, fragmenter.StageRoots(), plan);
		return fragmenter.AddCoordinatorStages(*root, plan);
	}

protected:
	void ResolveTypes() override {
		types = children[0]->types;
	}

private:
	// Returns why it is not possible, or an empty string.
	string TryCut(Fragmenter &fragmenter, PhysicalOperator &native, optional_ptr<PhysicalOperator> &root) const {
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

	const StatementPlacement placement;
};

// Selects the Workers for a statement. Returns why there are none, or an empty string.
string SelectWorkers(ClientContext &context, StatementPlacement &placement) {
	if (!Settings::Get<EnableExternalAccessSetting>(context)) {
		return "external access is disabled by configuration";
	}
	if (Settings::Get<DebugPhysicalTableScanExecutionStrategySetting>(context) ==
	    PhysicalTableScanExecutionStrategy::SYNCHRONOUS) {
		// A thread that waits for the rows of one stage may be the one that another stage needs.
		return "the scans are synchronous, so that they cannot wait for Workers";
	}
	const auto clusters = ClusterManager::Get(*context.db);
	const bool force = placement.settings.execution == ExecutionMode::FORCE;
	if (!force && placement.settings.cluster.empty() && clusters->ListClusters().empty()) {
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
	if (placement.settings.execution == ExecutionMode::OFF || !SelectWorkers(input.context, placement).empty() ||
	    placement.workers.size() < 2) {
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
		return;
	}
	auto refusal = FindRefusal(root);
	if (refusal.empty()) {
		refusal = SelectWorkers(context, placement);
	}
	if (!refusal.empty()) {
		RunLocally(context, placement, refusal);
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

void RegisterStatementPlacement(ExtensionLoader &loader) {
	OptimizerExtension extension;
	extension.join_order_search = SearchJoinOrder;
	extension.optimize_function = PlaceStatement;
	OptimizerExtension::Register(DBConfig::GetConfig(loader.GetDatabaseInstance()), std::move(extension));
}

} // namespace duckskein
} // namespace duckdb
