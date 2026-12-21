#include "catch.hpp"

#include "duckskein/filter/runtime_filter.hpp"
#include "duckskein/optimizer/distributed_optimizer.hpp"
#include "duckskein/provider/split_planner.hpp"
#include "duckskein/provider/write_coordinator.hpp"

#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/valid_checker.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckdb/transaction/transaction_manager.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <set>
#include <thread>
#include <unordered_map>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

void RequireQuerySuccess(const unique_ptr<QueryResult> &result) {
	REQUIRE(result != nullptr);
	INFO(result->GetError());
	REQUIRE_FALSE(result->HasError());
}

unique_ptr<LogicalOperator> BuildOptimizedLogicalPlan(ClientContext &context, const string &sql) {
	Parser parser(context);
	parser.ParseQuery(sql);
	REQUIRE(parser.statements.size() == 1);
	Planner planner(context);
	planner.CreatePlan(std::move(parser.statements[0]));
	Optimizer optimizer(*planner.binder, context);
	return optimizer.Optimize(std::move(planner.plan));
}

template <class T>
optional_ptr<T> FindLogicalOperator(LogicalOperator &root, LogicalOperatorType target_type) {
	if (root.type == target_type) {
		return &root.Cast<T>();
	}
	for (auto &child : root.children) {
		if (child) {
			auto found = FindLogicalOperator<T>(*child, target_type);
			if (found) {
				return found;
			}
		}
	}
	return nullptr;
}

bool HasPhysicalOperatorType(const PhysicalOperator &root, PhysicalOperatorType target_type) {
	if (root.type == target_type) {
		return true;
	}
	for (const auto &child : root.children) {
		if (HasPhysicalOperatorType(child.get(), target_type)) {
			return true;
		}
	}
	return false;
}

// Reusable deterministic barrier (no sleep loops) for concurrent RuntimeFilterCoordinator tests.
class TestBarrier {
public:
	explicit TestBarrier(idx_t count_p) : threshold(count_p), remaining(count_p) {
	}

	void ArriveAndWait() {
		std::unique_lock<std::mutex> guard(lock);
		const idx_t current_generation = generation;
		if (--remaining == 0) {
			generation++;
			remaining = threshold;
			cv.notify_all();
		} else {
			cv.wait(guard, [&]() { return generation != current_generation; });
		}
	}

private:
	std::mutex lock;
	std::condition_variable cv;
	idx_t threshold;
	idx_t remaining;
	idx_t generation = 0;
};

// Minimal Core Seam #13 test StorageExtension/TransactionManager injecting CommitOutcome::Unknown.
struct WriteTestController {
	bool inject_unknown = false;
	string write_request_id;
	string error_message = "timeout; resolution_token=tok_secret_live_999";
	idx_t commit_calls = 0;
	idx_t rollback_calls = 0;
};

struct WriteTestStorageInfo : public StorageExtensionInfo {
	case_insensitive_map_t<shared_ptr<WriteTestController>> controllers;

	shared_ptr<WriteTestController> GetOrCreateController(const string &db_name) {
		auto it = controllers.find(db_name);
		if (it != controllers.end()) {
			return it->second;
		}
		auto ctrl = make_shared_ptr<WriteTestController>();
		controllers[db_name] = ctrl;
		return ctrl;
	}
};

class WriteTestTransactionManager : public DuckTransactionManager {
public:
	WriteTestTransactionManager(AttachedDatabase &db, shared_ptr<WriteTestController> controller_p)
	    : DuckTransactionManager(db), controller(std::move(controller_p)) {
	}

	CommitOutcome CommitTransactionWithOutcome(ClientContext &context, Transaction &transaction) override {
		controller->commit_calls++;
		if (controller->inject_unknown) {
			auto err = DuckTransactionManager::CommitTransaction(context, transaction);
			REQUIRE_FALSE(err.HasError());
			return CommitOutcome::Unknown(ErrorData(TransactionException("%s", controller->error_message)),
			                              controller->write_request_id);
		}
		return TransactionManager::CommitTransactionWithOutcome(context, transaction);
	}

	void RollbackTransaction(Transaction &transaction) override {
		controller->rollback_calls++;
		DuckTransactionManager::RollbackTransaction(transaction);
	}

private:
	shared_ptr<WriteTestController> controller;
};

struct WriteTestStorageExtension : public StorageExtension {
	explicit WriteTestStorageExtension(shared_ptr<WriteTestStorageInfo> info_p) {
		storage_info = std::move(info_p);
		attach = [](optional_ptr<StorageExtensionInfo>, ClientContext &, AttachedDatabase &db, const string &,
		            AttachInfo &, AttachOptions &) -> unique_ptr<Catalog> {
			return make_uniq_base<Catalog, DuckCatalog>(db);
		};
		create_transaction_manager = [](optional_ptr<StorageExtensionInfo> info, AttachedDatabase &db,
		                                Catalog &) -> unique_ptr<TransactionManager> {
			auto &ext_info = static_cast<WriteTestStorageInfo &>(*info);
			auto ctrl = ext_info.GetOrCreateController(db.GetName().GetIdentifierName());
			return make_uniq<WriteTestTransactionManager>(db, std::move(ctrl));
		};
	}
};

} // namespace

//===--------------------------------------------------------------------===//
// DistributedOptimizer Tests (DSK-OPT-001..022, DSK-COVERAGE-001..003)
//===--------------------------------------------------------------------===//

TEST_CASE("DistributedOptimizer cohort width ladder and partition sizing", "[duckskein][optimizer]") {
	// Validates DSK-OPT-007, DSK-OPT-008, DSK-OPT-020.
	REQUIRE(DistributedOptimizer::SelectCohortWidth(0, 10000000ULL) == 0ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(1, 0ULL) == 1ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(1, 50000000ULL) == 1ULL);

	// For W = 16, ladder is strictly {1, 4, 8, 16}.
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 0ULL) == 1ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 250000ULL) == 1ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 250001ULL) == 4ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 1000000ULL) == 4ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 1000001ULL) == 8ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 2000000ULL) == 8ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 2000001ULL) == 16ULL);
	REQUIRE(DistributedOptimizer::SelectCohortWidth(16, 100000000ULL) == 16ULL);

	// Odd worker counts strictly select from {1, ceil(W/4), ceil(W/2), W}.
	for (uint64_t w : {uint64_t(3), uint64_t(5), uint64_t(7), uint64_t(9), uint64_t(13)}) {
		const std::set<uint64_t> allowed = {1ULL, (w + 3ULL) / 4ULL, (w + 1ULL) / 2ULL, w};
		for (uint64_t rows :
		     {uint64_t(0), uint64_t(10000), uint64_t(300000), uint64_t(900000), uint64_t(1500000), uint64_t(5000000)}) {
			const uint64_t chosen = DistributedOptimizer::SelectCohortWidth(w, rows);
			REQUIRE(allowed.count(chosen) == 1);
		}
	}

	// Partition count uses explicit partitions_per_worker or falls back to threads_per_worker (>= 1).
	DistributedPlanRequest req;
	req.settings.execution = ExecutionMode::FORCE;
	req.available_workers = 8;
	req.threads_per_worker = 6;
	req.estimated_input_rows = 10000000ULL;
	req.estimated_input_bytes = 320000000ULL;

	auto d_inherited = DistributedOptimizer::Plan(req);
	REQUIRE(d_inherited.decision == PlacementDecision::REMOTE);
	REQUIRE(d_inherited.cohort_width == 8ULL);
	REQUIRE(d_inherited.partition_count == 48ULL);

	req.settings.partitions_per_worker = 3;
	auto d_explicit = DistributedOptimizer::Plan(req);
	REQUIRE(d_explicit.partition_count == 24ULL);

	req.settings.partitions_per_worker = 0;
	req.threads_per_worker = 0;
	auto d_zero_threads = DistributedOptimizer::Plan(req);
	REQUIRE(d_zero_threads.partition_count == 8ULL);
}

TEST_CASE("DistributedOptimizer aggregate strategy cost model", "[duckskein][optimizer]") {
	// Validates DSK-OPT-013, DSK-OPT-017.
	// Trivial single-worker, empty input, or non-decomposable aggregates always pick SINGLE_STAGE.
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 1000000, 10, 32, 1) ==
	        AggregateStrategy::SINGLE_STAGE);
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 0, 10, 32, 4) == AggregateStrategy::SINGLE_STAGE);
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, false, 1000000, 10, 32, 4) ==
	        AggregateStrategy::SINGLE_STAGE);

	// Low-cardinality aggregate with algebraic value decomposition chooses VALUE_PARTIAL_FINAL.
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 1000000, 100, 64, 4) ==
	        AggregateStrategy::VALUE_PARTIAL_FINAL);

	// Low-cardinality non-algebraic aggregate with compact sketch state chooses STATE_PARTIAL_FINAL.
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, true, 1000000, 100, 64, 4) ==
	        AggregateStrategy::STATE_PARTIAL_FINAL);

	// Scalar aggregate (estimated_groups = 0 clamped to 1) with state combine chooses STATE_PARTIAL_FINAL.
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, true, 1000000, 0, 64, 4) ==
	        AggregateStrategy::STATE_PARTIAL_FINAL);

	// Unknown state width (avg_state_bytes = 0) uses conservative prior + uncertainty penalty rather than zero cost.
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, true, 1000000, 50, 0, 4) ==
	        AggregateStrategy::STATE_PARTIAL_FINAL);

	// Identical G/N with narrow vs wide states flips strategy (DSK-OPT-013).
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, true, 1000000, 50000, 16, 4) ==
	        AggregateStrategy::STATE_PARTIAL_FINAL);
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, true, 1000000, 50000, 8192, 4) ==
	        AggregateStrategy::SINGLE_STAGE);

	// Very high cardinality (G ~ N) provides insufficient reduction so SINGLE_STAGE wins.
	REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 1000000, 990000, 64, 4) ==
	        AggregateStrategy::SINGLE_STAGE);
}

TEST_CASE("DistributedOptimizer exchange transport mode and wait-cycle materialization", "[duckskein][optimizer]") {
	// Validates DSK-OPT-004, DSK-EXCHANGE-018.
	FrozenQuerySettings settings;
	string reason;

	// Default direct streaming mode.
	settings.exchange_mode = ExchangeTransportMode::DIRECT;
	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, 1024ULL * 1024ULL * 1024ULL, false, true, reason) ==
	        ResolvedExchangeMode::DIRECT_STREAM);
	REQUIRE(reason.empty());

	// Explicit object_store mode requires duckskein_exchange_spool_uri.
	settings.exchange_mode = ExchangeTransportMode::OBJECT_STORE;
	settings.exchange_spool_uri.clear();
	try {
		DistributedOptimizer::SelectExchangeMode(settings, 1024ULL, false, false, reason);
		FAIL("Expected InvalidInputException when exchange_spool_uri is empty under object_store mode");
	} catch (const InvalidInputException &ex) {
		REQUIRE(string(ex.what()).find("DuckSkein INVALID_ARGUMENT:") != string::npos);
		REQUIRE(string(ex.what()).find("MISSING_EXCHANGE_SPOOL_URI") != string::npos);
	}

	// Explicit object_store with valid URI selects SHARED_SPOOL.
	settings.exchange_spool_uri = "s3://analytics-spool/duckskein/";
	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, 1024ULL, false, false, reason) ==
	        ResolvedExchangeMode::SHARED_SPOOL);
	REQUIRE(reason == "explicit");

	// Wait-cycle materialization breaks cycles using LOCAL_WORKER.
	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, 1024ULL, true, false, reason) ==
	        ResolvedExchangeMode::LOCAL_WORKER);
	REQUIRE(reason == "break a wait cycle");

	// Auto mode without spool URI always stays DIRECT_STREAM.
	settings.exchange_mode = ExchangeTransportMode::AUTO;
	settings.exchange_spool_uri.clear();
	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, 1024ULL * 1024ULL * 1024ULL, false, true, reason) ==
	        ResolvedExchangeMode::DIRECT_STREAM);
	REQUIRE(reason.empty());

	// Auto mode with spool URI switches to SHARED_SPOOL on large shuffle or cross-AZ topology.
	settings.exchange_spool_uri = "s3://analytics-spool/duckskein/";
	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, 16ULL * 1024ULL * 1024ULL, false, false, reason) ==
	        ResolvedExchangeMode::DIRECT_STREAM);
	REQUIRE(reason.empty());

	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, DistributedOptimizer::AUTO_SPOOL_SHUFFLE_THRESHOLD_BYTES,
	                                                 false, false, reason) == ResolvedExchangeMode::SHARED_SPOOL);
	REQUIRE(reason == "auto_large_shuffle");

	REQUIRE(DistributedOptimizer::SelectExchangeMode(settings, 1024ULL, false, true, reason) ==
	        ResolvedExchangeMode::SHARED_SPOOL);
	REQUIRE(reason == "auto_cross_az");
}

TEST_CASE("DistributedOptimizer placement decisions, skew mitigation, alignment, racing, and rejections",
          "[duckskein][optimizer]") {
	// Validates DSK-OPT-003..006, DSK-OPT-009..011, DSK-OPT-014..015, DSK-OPT-021..022.
	SECTION("ExecutionMode::OFF returns LOCAL with EXECUTION_OFF") {
		DistributedPlanRequest req;
		req.settings.execution = ExecutionMode::OFF;
		req.available_workers = 8;
		req.estimated_input_rows = 20000000ULL;

		auto d = DistributedOptimizer::Plan(req);
		REQUIRE(d.decision == PlacementDecision::LOCAL);
		REQUIRE(d.decision_reason == "EXECUTION_OFF");
		REQUIRE(d.cohort_width == 0ULL);
		REQUIRE(d.partition_count == 0ULL);
		REQUIRE_FALSE(d.eligible_for_speculative_race);
		REQUIRE(d.candidates.size() == 1);
		REQUIRE(d.candidates[0].placement == "LOCAL");
	}

	SECTION("NO_CLUSTER, OPTIMIZER_DISABLED_BY_SESSION, CORE_REMOTE_ROUTING_ACTIVE, and RECURSIVE_ROUNDS_ILLEGAL") {
		struct RejectionCase {
			string expected_reason;
			string expected_error_prefix;
			std::function<void(DistributedPlanRequest &)> configure;
		};
		const vector<RejectionCase> cases = {
		    {"NO_CLUSTER", "DuckSkein NO_AVAILABLE_WORKERS:",
		     [](DistributedPlanRequest &r) {
			     r.available_workers = 0;
		     }},
		    {"OPTIMIZER_DISABLED_BY_SESSION", "DuckSkein UNSUPPORTED_STATEMENT:",
		     [](DistributedPlanRequest &r) {
			     r.optimizer_disabled_by_session = true;
		     }},
		    {"CORE_REMOTE_ROUTING_ACTIVE", "DuckSkein UNSUPPORTED_STATEMENT:",
		     [](DistributedPlanRequest &r) {
			     r.core_remote_routing_active = true;
		     }},
		    {"RECURSIVE_ROUNDS_ILLEGAL", "DuckSkein UNSUPPORTED_STATEMENT:",
		     [](DistributedPlanRequest &r) {
			     r.has_recursive_cte = true;
			     r.settings.recursive_cte_mode = RecursiveCTEMode::ROUNDS;
			     r.recursive_rounds_legal = false;
		     }},
		};

		for (const auto &tc : cases) {
			// AUTO falls back to LOCAL with stable reason.
			DistributedPlanRequest auto_req;
			auto_req.settings.execution = ExecutionMode::AUTO;
			auto_req.available_workers = 4;
			auto_req.estimated_input_rows = 10000000ULL;
			tc.configure(auto_req);

			auto auto_dec = DistributedOptimizer::Plan(auto_req);
			REQUIRE(auto_dec.decision == PlacementDecision::LOCAL);
			REQUIRE(auto_dec.decision_reason == tc.expected_reason);
			REQUIRE(auto_dec.cohort_width == 0ULL);
			REQUIRE_FALSE(auto_dec.eligible_for_speculative_race);

			// FORCE throws unless allow_explain_rejection = true.
			DistributedPlanRequest force_req = auto_req;
			force_req.settings.execution = ExecutionMode::FORCE;
			try {
				DistributedOptimizer::Plan(force_req);
				FAIL("Expected exception in FORCE mode for " << tc.expected_reason);
			} catch (const InvalidInputException &ex) {
				const string msg(ex.what());
				REQUIRE(msg.find(tc.expected_error_prefix) != string::npos);
				REQUIRE(msg.find(tc.expected_reason) != string::npos);
			}

			// FORCE with allow_explain_rejection returns REJECTED without throwing.
			force_req.allow_explain_rejection = true;
			auto explain_dec = DistributedOptimizer::Plan(force_req);
			REQUIRE(explain_dec.decision == PlacementDecision::REJECTED);
			REQUIRE(explain_dec.decision_reason == tc.expected_reason);
		}
	}

	SECTION("Coordinator-only operators: HYBRID boundary vs non-hybridizable REJECTED") {
		// Non-hybridizable cases (both explicit reason and has_distributable_subtree = false).
		for (const string &reason :
		     {string(""), string("NON_PINNABLE_SOURCE"), string("STRICT_WRITER_CAPABILITY_ABSENT"),
		      string("CAPTURE_HARD_LIMIT_REQUIRED"), string("UNSUPPORTED_OPERATOR")}) {
			DistributedPlanRequest req;
			req.settings.execution = ExecutionMode::AUTO;
			req.available_workers = 4;
			req.estimated_input_rows = 10000000ULL;
			req.has_coordinator_only_operator = true;
			req.coordinator_only_reason = reason;
			req.has_distributable_subtree = !reason.empty();

			auto auto_dec = DistributedOptimizer::Plan(req);
			REQUIRE(auto_dec.decision == PlacementDecision::LOCAL);
			REQUIRE(auto_dec.decision_reason == "COORDINATOR_ONLY_OPERATOR");

			req.settings.execution = ExecutionMode::FORCE;
			REQUIRE_THROWS_AS(DistributedOptimizer::Plan(req), InvalidInputException);

			req.allow_explain_rejection = true;
			auto rej_dec = DistributedOptimizer::Plan(req);
			REQUIRE(rej_dec.decision == PlacementDecision::REJECTED);
			REQUIRE(rej_dec.decision_reason == "COORDINATOR_ONLY_OPERATOR");
		}

		// Hybridizable coordinator-only operator (e.g., Python UDF over remote subtree).
		DistributedPlanRequest hybrid_req;
		hybrid_req.settings.execution = ExecutionMode::AUTO;
		hybrid_req.available_workers = 4;
		hybrid_req.estimated_input_rows = 10000000ULL;
		hybrid_req.estimated_input_bytes = 320000000ULL;
		hybrid_req.has_coordinator_only_operator = true;
		hybrid_req.coordinator_only_reason = "PYTHON_UDF";
		hybrid_req.has_distributable_subtree = true;

		auto hybrid_auto = DistributedOptimizer::Plan(hybrid_req);
		REQUIRE(hybrid_auto.decision == PlacementDecision::HYBRID);
		REQUIRE(hybrid_auto.decision_reason == "HYBRID_COORDINATOR_BOUNDARY");
		REQUIRE(hybrid_auto.cohort_width == 4ULL);

		// Tiny query in AUTO stays LOCAL; in FORCE uses HYBRID.
		hybrid_req.estimated_input_rows = 1000ULL;
		hybrid_req.estimated_input_bytes = 0ULL;
		auto tiny_auto = DistributedOptimizer::Plan(hybrid_req);
		REQUIRE(tiny_auto.decision == PlacementDecision::LOCAL);
		REQUIRE(tiny_auto.decision_reason == "COST_WINNER");

		hybrid_req.settings.execution = ExecutionMode::FORCE;
		auto tiny_force = DistributedOptimizer::Plan(hybrid_req);
		REQUIRE(tiny_force.decision == PlacementDecision::HYBRID);
		REQUIRE(tiny_force.decision_reason == "HYBRID_COORDINATOR_BOUNDARY");
		REQUIRE(tiny_force.cohort_width == 1ULL);
	}

	SECTION("Cost comparison, FORCE_DISTRIBUTED, SOURCE_PARTITION_ALIGNED, skew mitigation, and exchange modes") {
		// Tiny query stays LOCAL in AUTO and becomes REMOTE with FORCE_DISTRIBUTED in FORCE.
		DistributedPlanRequest tiny_req;
		tiny_req.settings.execution = ExecutionMode::AUTO;
		tiny_req.available_workers = 4;
		tiny_req.estimated_input_rows = 1000ULL;
		tiny_req.estimated_input_bytes = 32000ULL;

		auto local_win = DistributedOptimizer::Plan(tiny_req);
		REQUIRE(local_win.decision == PlacementDecision::LOCAL);
		REQUIRE(local_win.decision_reason == "COST_WINNER");
		REQUIRE(local_win.candidates.size() == 2);
		REQUIRE(local_win.candidates[0].cost.Total() < local_win.candidates[1].cost.Total());

		tiny_req.settings.execution = ExecutionMode::FORCE;
		auto forced_remote = DistributedOptimizer::Plan(tiny_req);
		REQUIRE(forced_remote.decision == PlacementDecision::REMOTE);
		REQUIRE(forced_remote.decision_reason == "FORCE_DISTRIBUTED");
		REQUIRE(forced_remote.cohort_width == 1ULL);

		// Large query wins REMOTE on cost in AUTO.
		DistributedPlanRequest large_req;
		large_req.settings.execution = ExecutionMode::AUTO;
		large_req.available_workers = 4;
		large_req.estimated_input_rows = 10000000ULL;
		large_req.estimated_input_bytes = 320000000ULL;

		auto remote_win = DistributedOptimizer::Plan(large_req);
		REQUIRE(remote_win.decision == PlacementDecision::REMOTE);
		REQUIRE(remote_win.decision_reason == "COST_WINNER");
		REQUIRE(remote_win.cohort_width == 4ULL);
		REQUIRE(remote_win.candidates[1].cost.risk_penalty >= 0.0);
		REQUIRE(remote_win.candidates[1].cost.Total() ==
		        Approx(remote_win.candidates[1].cost.expected_cost + remote_win.candidates[1].cost.risk_penalty));

		// SOURCE_PARTITION_ALIGNED eliminates cross-node shuffle cost and reports stable reason.
		DistributedPlanRequest aligned_req = large_req;
		aligned_req.has_clustered_aligned_sources = true;
		auto aligned_dec = DistributedOptimizer::Plan(aligned_req);
		REQUIRE(aligned_dec.decision == PlacementDecision::REMOTE);
		REQUIRE(aligned_dec.decision_reason == "SOURCE_PARTITION_ALIGNED");
		REQUIRE(aligned_dec.source_partition_aligned);
		REQUIRE(aligned_dec.candidates[1].cost.expected_cost < remote_win.candidates[1].cost.expected_cost);

		// Heavy skew degrades unmitigated REMOTE so LOCAL wins; enabling heavy-hitter broadcast flips back to REMOTE.
		DistributedPlanRequest skewed_req;
		skewed_req.settings.execution = ExecutionMode::AUTO;
		skewed_req.available_workers = 8;
		skewed_req.estimated_input_rows = 10000000ULL;
		skewed_req.estimated_input_bytes = 320000000ULL;
		skewed_req.skew.f_max = 0.85;
		skewed_req.skew.uncertain = false;
		skewed_req.skew.enable_heavy_hitter_broadcast = false;

		auto unmitigated = DistributedOptimizer::Plan(skewed_req);
		REQUIRE_FALSE(unmitigated.skew_mitigation_active);
		REQUIRE(unmitigated.decision == PlacementDecision::LOCAL);

		skewed_req.skew.enable_heavy_hitter_broadcast = true;
		auto mitigated = DistributedOptimizer::Plan(skewed_req);
		REQUIRE(mitigated.skew_mitigation_active);
		REQUIRE(mitigated.decision == PlacementDecision::REMOTE);
		REQUIRE(mitigated.candidates[1].cost.Total() < unmitigated.candidates[1].cost.Total());

		// Wait cycle and object_store spool exchange modes propagate into DistributedPlanDecision.
		DistributedPlanRequest spool_req = large_req;
		spool_req.settings.exchange_mode = ExchangeTransportMode::OBJECT_STORE;
		spool_req.settings.exchange_spool_uri = "s3://bucket/spool";
		auto spool_dec = DistributedOptimizer::Plan(spool_req);
		REQUIRE(spool_dec.exchange_mode == ResolvedExchangeMode::SHARED_SPOOL);
		REQUIRE(spool_dec.materialization_reason == "explicit");

		DistributedPlanRequest cycle_req = large_req;
		cycle_req.has_exchange_wait_cycle = true;
		auto cycle_dec = DistributedOptimizer::Plan(cycle_req);
		REQUIRE(cycle_dec.exchange_mode == ResolvedExchangeMode::LOCAL_WORKER);
		REQUIRE(cycle_dec.materialization_reason == "break a wait cycle");
	}

	SECTION("Speculative local-vs-cluster racing eligibility bounds") {
		DistributedPlanRequest req;
		req.settings.execution = ExecutionMode::AUTO;
		req.is_read_only = true;
		req.available_workers = 4;
		req.settings.race_delay_ms = 500;
		req.settings.race_min_rows = 100000ULL;
		req.settings.race_max_rows = 50000000ULL;

		// Lower and upper inclusive boundaries are eligible.
		req.estimated_input_rows = 100000ULL;
		REQUIRE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);
		req.estimated_input_rows = 50000000ULL;
		REQUIRE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);

		// Out of bounds: ineligible.
		req.estimated_input_rows = 99999ULL;
		REQUIRE_FALSE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);
		req.estimated_input_rows = 50000001ULL;
		REQUIRE_FALSE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);

		// Reset inside band and test every disabling flag individually.
		req.estimated_input_rows = 500000ULL;
		req.is_read_only = false;
		REQUIRE_FALSE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);

		req.is_read_only = true;
		req.settings.race_delay_ms = 0;
		REQUIRE_FALSE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);

		req.settings.race_delay_ms = 500;
		req.available_workers = 1;
		REQUIRE_FALSE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);

		req.available_workers = 4;
		req.settings.execution = ExecutionMode::FORCE;
		REQUIRE_FALSE(DistributedOptimizer::Plan(req).eligible_for_speculative_race);
	}
}

TEST_CASE("DistributedOptimizer Core Seams #8, #9, and #10 live DuckDB integration", "[duckskein][optimizer]") {
	// Validates DSK-OPT-001, DSK-OPT-002, DSK-OPT-012, DSK-OPT-016, DSK-OPT-019, DSK-COVERAGE-001..003, DSK-FILTER-008.
	SECTION("Seam #8: InstallJoinOrderHook rejects empty hook and intercepts live join queries") {
		DuckDB db(nullptr);
		auto &config = DBConfig::GetConfig(*db.instance);
		REQUIRE_THROWS_AS(DistributedOptimizer::InstallJoinOrderHook(config, nullptr), InvalidInputException);

		auto invocations = make_shared_ptr<std::atomic<idx_t>>(0);
		auto observed_regions = make_shared_ptr<std::atomic<idx_t>>(0);
		DistributedOptimizer::InstallJoinOrderHook(
		    config, [invocations, observed_regions](ClientContext &, Optimizer &, const NativeJoinPlanningView &view) {
			    invocations->fetch_add(1);
			    observed_regions->store(view.regions.size());
			    return JoinOrderReplacementResult::Decline();
		    });

		Connection con(db);
		RequireQuerySuccess(con.Query("CREATE TABLE t1 AS SELECT i::BIGINT AS k, i * 2 AS v FROM range(100) r(i)"));
		RequireQuerySuccess(con.Query("CREATE TABLE t2 AS SELECT i::BIGINT AS k, i * 3 AS w FROM range(30) r(i)"));

		invocations->store(0);
		auto res = con.Query("SELECT count(*), sum(t1.v + t2.w) FROM t1 JOIN t2 ON t1.k = t2.k");
		RequireQuerySuccess(res);
		REQUIRE(invocations->load() == 1);
		REQUIRE(observed_regions->load() >= 1);
		auto chunk = res->FetchRaw();
		REQUIRE(chunk != nullptr);
		REQUIRE(chunk->size() == 1);
		REQUIRE(chunk->GetValue(0, 0).GetValue<int64_t>() == 30);
	}

	SECTION("Seam #9: BuildDefaultPassDispositionPolicy verifies exhaustive inventory and scope classes") {
		auto policy = DistributedOptimizer::BuildDefaultPassDispositionPolicy(
		    [](const LogicalOperator &op) { return op.type == LogicalOperatorType::LOGICAL_EXTENSION_OPERATOR; });
		REQUIRE(policy.active);
		REQUIRE(policy.is_boundary_operator != nullptr);
		REQUIRE(policy.GetEffectiveScope(OptimizerType::EXPRESSION_REWRITER) == OptimizerPassScopeClass::PRE_MEMO);
		REQUIRE(policy.GetEffectiveScope(OptimizerType::JOIN_FILTER_PUSHDOWN) == OptimizerPassScopeClass::NATIVE_LOCAL);
		REQUIRE(policy.GetEffectiveScope(OptimizerType::TOP_N) == OptimizerPassScopeClass::NATIVE_LOCAL);
		REQUIRE(policy.GetEffectiveScope(OptimizerType::JOIN_ORDER) == OptimizerPassScopeClass::MPP_CONTROLLED);
		REQUIRE(policy.GetEffectiveScope(OptimizerType::BUILD_SIDE_PROBE_SIDE) ==
		        OptimizerPassScopeClass::MPP_CONTROLLED);
		REQUIRE(policy.GetEffectiveScope(OptimizerType::MATERIALIZED_CTE) == OptimizerPassScopeClass::NOT_SCHEDULED);
		REQUIRE(policy.GetEffectiveInlinedScope(InlinedOptimizerSite::MULTI_STAGE_AGGREGATE_COST_BASED) ==
		        OptimizerPassScopeClass::MPP_CONTROLLED);
	}

	SECTION("Seam #10: BuildSelectionConstraints pins join, aggregate, order, and top-N on real plans") {
		DuckDB db(nullptr);
		Connection con(db);
		RequireQuerySuccess(con.Query(
		    "CREATE TABLE big_t AS SELECT i::INTEGER AS k, (i % 7)::INTEGER AS g, i AS v FROM range(500) r(i)"));
		RequireQuerySuccess(
		    con.Query("CREATE TABLE small_u AS SELECT i::INTEGER AS k, i * 10 AS w FROM range(20) r(i)"));

		DistributedPlanDecision local_dec;
		local_dec.decision = PlacementDecision::LOCAL;
		DistributedPlanDecision rejected_dec;
		rejected_dec.decision = PlacementDecision::REJECTED;
		DistributedPlanDecision remote_dec;
		remote_dec.decision = PlacementDecision::REMOTE;

		// 1. INNER JOIN with right smaller -> RIGHT build; left smaller -> LEFT build; LOCAL/REJECTED -> empty.
		con.context->RunFunctionInTransaction([&]() {
			auto join_plan = BuildOptimizedLogicalPlan(
			    *con.context, "SELECT big_t.k, small_u.w FROM big_t JOIN small_u ON big_t.k = small_u.k");
			REQUIRE(DistributedOptimizer::BuildSelectionConstraints(*join_plan, local_dec).Empty());
			REQUIRE(DistributedOptimizer::BuildSelectionConstraints(*join_plan, rejected_dec).Empty());

			auto join_op =
			    FindLogicalOperator<LogicalComparisonJoin>(*join_plan, LogicalOperatorType::LOGICAL_COMPARISON_JOIN);
			REQUIRE(join_op != nullptr);
			// Force explicit child cardinalities to exercise both LEFT and RIGHT build side selection
			// deterministically.
			join_op->children[0]->has_estimated_cardinality = true;
			join_op->children[0]->estimated_cardinality = 500;
			join_op->children[1]->has_estimated_cardinality = true;
			join_op->children[1]->estimated_cardinality = 20;

			auto right_constraints = DistributedOptimizer::BuildSelectionConstraints(*join_plan, remote_dec);
			auto rc = right_constraints.FindJoinConstraint(*join_op);
			REQUIRE(rc != nullptr);
			REQUIRE(rc->algorithm == SelectedJoinAlgorithm::HASH_JOIN);
			REQUIRE(rc->build_side == SelectedBuildSide::RIGHT);

			join_op->children[0]->estimated_cardinality = 10;
			join_op->children[1]->estimated_cardinality = 500;
			auto left_constraints = DistributedOptimizer::BuildSelectionConstraints(*join_plan, remote_dec);
			auto lc = left_constraints.FindJoinConstraint(*join_op);
			REQUIRE(lc != nullptr);
			REQUIRE(lc->algorithm == SelectedJoinAlgorithm::HASH_JOIN);
			REQUIRE(lc->build_side == SelectedBuildSide::LEFT);

			PhysicalPlanGenerator generator(*con.context);
			generator.SetSelectionConstraints(left_constraints);
			auto phys = generator.Plan(std::move(join_plan));
			REQUIRE(phys != nullptr);
			REQUIRE(HasPhysicalOperatorType(phys->Root(), PhysicalOperatorType::HASH_JOIN));
		});

		// 2. Grouped aggregate -> HASH_AGGREGATE (overrides PERFECT_HASH_GROUP_BY).
		con.context->RunFunctionInTransaction([&]() {
			auto agg_plan = BuildOptimizedLogicalPlan(*con.context, "SELECT g, count(*), sum(v) FROM big_t GROUP BY g");
			auto agg_op =
			    FindLogicalOperator<LogicalAggregate>(*agg_plan, LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
			REQUIRE(agg_op != nullptr);
			auto constraints = DistributedOptimizer::BuildSelectionConstraints(*agg_plan, remote_dec);
			auto ac = constraints.FindAggregateConstraint(*agg_op);
			REQUIRE(ac != nullptr);
			REQUIRE(ac->algorithm == SelectedAggregateAlgorithm::HASH_AGGREGATE);

			PhysicalPlanGenerator generator(*con.context);
			generator.SetSelectionConstraints(constraints);
			auto phys = generator.Plan(std::move(agg_plan));
			REQUIRE(HasPhysicalOperatorType(phys->Root(), PhysicalOperatorType::HASH_GROUP_BY));
		});

		// 3. Ungrouped scalar aggregate -> UNGROUPED_AGGREGATE.
		con.context->RunFunctionInTransaction([&]() {
			auto ungrouped_plan = BuildOptimizedLogicalPlan(*con.context, "SELECT count(*), sum(v) FROM big_t");
			auto agg_op = FindLogicalOperator<LogicalAggregate>(*ungrouped_plan,
			                                                    LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY);
			REQUIRE(agg_op != nullptr);
			auto constraints = DistributedOptimizer::BuildSelectionConstraints(*ungrouped_plan, remote_dec);
			auto ac = constraints.FindAggregateConstraint(*agg_op);
			REQUIRE(ac != nullptr);
			REQUIRE(ac->algorithm == SelectedAggregateAlgorithm::UNGROUPED_AGGREGATE);

			PhysicalPlanGenerator generator(*con.context);
			generator.SetSelectionConstraints(constraints);
			auto phys = generator.Plan(std::move(ungrouped_plan));
			REQUIRE(HasPhysicalOperatorType(phys->Root(), PhysicalOperatorType::UNGROUPED_AGGREGATE));
		});

		// 4. ORDER BY -> ORDER, ORDER BY ... LIMIT -> TOP_N.
		con.context->RunFunctionInTransaction([&]() {
			auto order_plan = BuildOptimizedLogicalPlan(*con.context, "SELECT k, v FROM big_t ORDER BY v DESC");
			auto order_op = FindLogicalOperator<LogicalOrder>(*order_plan, LogicalOperatorType::LOGICAL_ORDER_BY);
			REQUIRE(order_op != nullptr);
			auto constraints = DistributedOptimizer::BuildSelectionConstraints(*order_plan, remote_dec);
			auto oc = constraints.FindOrderConstraint(*order_op);
			REQUIRE(oc != nullptr);
			REQUIRE(oc->algorithm == SelectedOrderAlgorithm::ORDER);

			PhysicalPlanGenerator generator(*con.context);
			generator.SetSelectionConstraints(constraints);
			auto phys = generator.Plan(std::move(order_plan));
			REQUIRE(HasPhysicalOperatorType(phys->Root(), PhysicalOperatorType::ORDER_BY));
		});

		con.context->RunFunctionInTransaction([&]() {
			auto top_n_plan = BuildOptimizedLogicalPlan(*con.context, "SELECT k, v FROM big_t ORDER BY v DESC LIMIT 5");
			auto top_n_op = FindLogicalOperator<LogicalTopN>(*top_n_plan, LogicalOperatorType::LOGICAL_TOP_N);
			REQUIRE(top_n_op != nullptr);
			auto constraints = DistributedOptimizer::BuildSelectionConstraints(*top_n_plan, remote_dec);
			auto oc = constraints.FindOrderConstraint(*top_n_op);
			REQUIRE(oc != nullptr);
			REQUIRE(oc->algorithm == SelectedOrderAlgorithm::TOP_N);

			PhysicalPlanGenerator generator(*con.context);
			generator.SetSelectionConstraints(constraints);
			auto phys = generator.Plan(std::move(top_n_plan));
			REQUIRE(HasPhysicalOperatorType(phys->Root(), PhysicalOperatorType::TOP_N));
		});
	}
}

//===--------------------------------------------------------------------===//
// RuntimeFilterCoordinator Tests (DSK-FILTER-004, 008, 011, 013)
//===--------------------------------------------------------------------===//

TEST_CASE("RuntimeFilterCoordinator MinMax and BloomSet merging, pruning, and Seam #7 gating", "[duckskein][filter]") {
	// Validates DSK-FILTER-004, DSK-FILTER-011, DSK-FILTER-013.
	SECTION("Constructor and contribution validation errors") {
		REQUIRE_THROWS_AS(RuntimeFilterCoordinator(RuntimeFilterKind::MIN_MAX, 0, 1024, FilterWaitPolicy::NO_WAIT),
		                  InvalidInputException);
		REQUIRE_THROWS_AS(RuntimeFilterCoordinator(RuntimeFilterKind::BLOOM_SET, 2, 0, FilterWaitPolicy::BARRIER),
		                  InvalidInputException);

		RuntimeFilterCoordinator mm_filter(RuntimeFilterKind::MIN_MAX, 2, 0, FilterWaitPolicy::NO_WAIT);
		RuntimeFilterContribution bad_part;
		bad_part.producer_partition = 2;
		REQUIRE_THROWS_AS(mm_filter.SubmitContribution(bad_part), InvalidInputException);

		RuntimeFilterContribution bad_range;
		bad_range.producer_partition = 0;
		bad_range.empty = false;
		bad_range.min_val = 50;
		bad_range.max_val = 10;
		REQUIRE_THROWS_AS(mm_filter.SubmitContribution(bad_range), InvalidInputException);

		RuntimeFilterCoordinator bloom_filter(RuntimeFilterKind::BLOOM_SET, 2, 16, FilterWaitPolicy::WAIT_UP_TO);
		RuntimeFilterContribution empty_keys;
		empty_keys.producer_partition = 0;
		empty_keys.empty = false;
		REQUIRE_THROWS_AS(bloom_filter.SubmitContribution(empty_keys), InvalidInputException);

		REQUIRE_THROWS_AS(mm_filter.EvaluateRangeOverlap(20, 10), InvalidInputException);
	}

	SECTION("MIN_MAX merge across multiple producers releases ExternalInputGate on completion") {
		auto gate = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator filter(RuntimeFilterKind::MIN_MAX, 2, 0, FilterWaitPolicy::BARRIER, gate);

		REQUIRE(filter.GetKind() == RuntimeFilterKind::MIN_MAX);
		REQUIRE(filter.GetWaitPolicy() == FilterWaitPolicy::BARRIER);
		REQUIRE(filter.GetExpectedProducers() == 2U);
		REQUIRE(filter.GetReceivedProducers() == 0U);
		REQUIRE(filter.GetMaxBloomEntries() == 0ULL);
		REQUIRE(filter.GetPreInitGate().get() == gate.get());
		REQUIRE(filter.GetState() == FilterPublishState::NOT_READY);
		REQUIRE_FALSE(filter.IsCompleteEmptySet());

		// While NOT_READY, PASS_ALL holds for both values and row groups.
		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE_FALSE(filter.GetMinMaxBounds(bmin, bmax));
		REQUIRE(filter.EvaluateValue(-999999));
		REQUIRE(filter.EvaluateRangeOverlap(-100, -50));
		REQUIRE(gate->IsPending());

		RuntimeFilterContribution c0;
		c0.producer_partition = 0;
		c0.empty = false;
		c0.min_val = 10;
		c0.max_val = 50;
		filter.SubmitContribution(c0);

		// Duplicate submission is rejected even before publication.
		REQUIRE_THROWS_AS(filter.SubmitContribution(c0), InvalidInputException);

		REQUIRE(filter.GetState() == FilterPublishState::NOT_READY);
		REQUIRE(filter.GetReceivedProducers() == 1U);
		REQUIRE(gate->IsPending());
		REQUIRE(filter.EvaluateValue(-10));

		RuntimeFilterContribution c1;
		c1.producer_partition = 1;
		c1.empty = false;
		c1.min_val = 30;
		c1.max_val = 100;
		filter.SubmitContribution(c1);

		REQUIRE(filter.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(filter.GetReceivedProducers() == 2U);
		REQUIRE(gate->IsCompleted());
		REQUIRE_FALSE(filter.IsCompleteEmptySet());
		REQUIRE(filter.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 10);
		REQUIRE(bmax == 100);

		// Value pruning and row-group range overlap pruning.
		REQUIRE_FALSE(filter.EvaluateValue(9));
		REQUIRE(filter.EvaluateValue(10));
		REQUIRE(filter.EvaluateValue(55));
		REQUIRE(filter.EvaluateValue(100));
		REQUIRE_FALSE(filter.EvaluateValue(101));

		REQUIRE_FALSE(filter.EvaluateRangeOverlap(-100, 9));
		REQUIRE(filter.EvaluateRangeOverlap(0, 10));
		REQUIRE(filter.EvaluateRangeOverlap(40, 60));
		REQUIRE(filter.EvaluateRangeOverlap(100, 200));
		REQUIRE_FALSE(filter.EvaluateRangeOverlap(101, 500));
	}

	SECTION("BLOOM_SET merges deduplicated keys and prunes absent in-range keys") {
		auto gate = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator filter(RuntimeFilterKind::BLOOM_SET, 2, 16, FilterWaitPolicy::WAIT_UP_TO, gate);

		RuntimeFilterContribution c0;
		c0.producer_partition = 0;
		c0.empty = false;
		c0.keys = {10, 20, 30};
		filter.SubmitContribution(c0);

		RuntimeFilterContribution c1;
		c1.producer_partition = 1;
		c1.empty = false;
		c1.keys = {20, 40};
		filter.SubmitContribution(c1);

		REQUIRE(filter.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(gate->IsCompleted());
		REQUIRE(filter.GetMergedKeyCount() == 4);

		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE(filter.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 10);
		REQUIRE(bmax == 40);

		REQUIRE(filter.EvaluateValue(10));
		REQUIRE(filter.EvaluateValue(20));
		REQUIRE(filter.EvaluateValue(30));
		REQUIRE(filter.EvaluateValue(40));
		REQUIRE_FALSE(filter.EvaluateValue(25));
		REQUIRE_FALSE(filter.EvaluateValue(5));
		REQUIRE_FALSE(filter.EvaluateRangeOverlap(1, 9));
		REQUIRE(filter.EvaluateRangeOverlap(15, 25));
	}

	SECTION("Complete empty build publishes empty filter pruning all rows and row groups") {
		auto gate = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator filter(RuntimeFilterKind::BLOOM_SET, 2, 16, FilterWaitPolicy::BARRIER, gate);

		RuntimeFilterContribution c0;
		c0.producer_partition = 0;
		c0.empty = true;
		filter.SubmitContribution(c0);
		REQUIRE(filter.GetState() == FilterPublishState::NOT_READY);
		REQUIRE(filter.EvaluateValue(42));
		REQUIRE(filter.EvaluateRangeOverlap(0, 100));

		RuntimeFilterContribution c1;
		c1.producer_partition = 1;
		c1.empty = true;
		filter.SubmitContribution(c1);

		REQUIRE(filter.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(filter.IsCompleteEmptySet());
		REQUIRE(gate->IsCompleted());
		REQUIRE_FALSE(filter.EvaluateValue(42));
		REQUIRE_FALSE(filter.EvaluateRangeOverlap(0, 100));
	}

	SECTION("Overflow (explicit flag or exceeding max_bloom_entries) disables filter and completes gate") {
		// Explicit producer overflow flag.
		auto gate_a = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator filter_a(RuntimeFilterKind::BLOOM_SET, 2, 16, FilterWaitPolicy::BARRIER, gate_a);
		RuntimeFilterContribution ov;
		ov.producer_partition = 0;
		ov.overflowed = true;
		filter_a.SubmitContribution(ov);

		REQUIRE(filter_a.GetState() == FilterPublishState::DISABLED);
		REQUIRE(gate_a->IsCompleted());
		REQUIRE(filter_a.EvaluateValue(12345));
		REQUIRE(filter_a.EvaluateRangeOverlap(0, 10));

		// Late contribution from remaining producer stays DISABLED without throwing.
		RuntimeFilterContribution late;
		late.producer_partition = 1;
		late.empty = false;
		late.keys = {1, 2};
		REQUIRE_NOTHROW(filter_a.SubmitContribution(late));
		REQUIRE(filter_a.GetState() == FilterPublishState::DISABLED);

		// Cross-producer distinct count exceeding max_bloom_entries.
		auto gate_b = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator filter_b(RuntimeFilterKind::BLOOM_SET, 2, 3, FilterWaitPolicy::BARRIER, gate_b);
		RuntimeFilterContribution b0;
		b0.producer_partition = 0;
		b0.empty = false;
		b0.keys = {1, 2};
		filter_b.SubmitContribution(b0);
		REQUIRE(filter_b.GetState() == FilterPublishState::NOT_READY);

		RuntimeFilterContribution b1;
		b1.producer_partition = 1;
		b1.empty = false;
		b1.keys = {3, 4};
		filter_b.SubmitContribution(b1);
		REQUIRE(filter_b.GetState() == FilterPublishState::DISABLED);
		REQUIRE(filter_b.GetMergedKeyCount() == 0);
		REQUIRE(gate_b->IsCompleted());
		REQUIRE(filter_b.EvaluateValue(999));
	}

	SECTION("DisableFilter completes gate for PASS_ALL; CancelFilter cancels gate cleanly") {
		// Artifact-level DisableFilter (e.g., WAIT_UP_TO timeout): completes gate so scan proceeds PASS_ALL.
		auto disable_gate = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator disable_filter(RuntimeFilterKind::MIN_MAX, 2, 0, FilterWaitPolicy::WAIT_UP_TO,
		                                        disable_gate);
		disable_filter.DisableFilter();
		REQUIRE(disable_filter.GetState() == FilterPublishState::DISABLED);
		REQUIRE(disable_gate->IsCompleted());
		REQUIRE(disable_filter.EvaluateValue(7));
		// Repeated DisableFilter is an idempotent no-op.
		disable_filter.DisableFilter();
		REQUIRE(disable_gate->IsCompleted());

		// Query-level CancelFilter (DSK-FILTER-004 / DSK-FILTER-011): cancels gate so scan never initializes.
		auto cancel_gate = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator cancel_filter(RuntimeFilterKind::MIN_MAX, 2, 0, FilterWaitPolicy::BARRIER,
		                                       cancel_gate);
		cancel_filter.CancelFilter();
		REQUIRE(cancel_filter.GetState() == FilterPublishState::DISABLED);
		REQUIRE(cancel_gate->IsCancelled());
		REQUIRE(cancel_filter.EvaluateValue(7));
	}

	SECTION("Concurrent producer submissions publish deterministically with zero lost wakeups") {
		constexpr uint32_t PRODUCERS = 4;
		auto gate = make_shared_ptr<ExternalInputGate>();
		RuntimeFilterCoordinator filter(RuntimeFilterKind::BLOOM_SET, PRODUCERS, 128, FilterWaitPolicy::BARRIER, gate);
		TestBarrier barrier(PRODUCERS);

		vector<std::thread> workers;
		workers.reserve(PRODUCERS);
		for (uint32_t p = 0; p < PRODUCERS; p++) {
			workers.emplace_back([&, p]() {
				barrier.ArriveAndWait();
				RuntimeFilterContribution c;
				c.producer_partition = p;
				c.empty = false;
				c.keys = {static_cast<int64_t>(p * 10), static_cast<int64_t>(p * 10 + 5)};
				filter.SubmitContribution(c);
			});
		}
		for (auto &t : workers) {
			t.join();
		}

		REQUIRE(filter.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(gate->IsCompleted());
		REQUIRE(filter.GetMergedKeyCount() == 8);
		for (uint32_t p = 0; p < PRODUCERS; p++) {
			REQUIRE(filter.EvaluateValue(static_cast<int64_t>(p * 10)));
			REQUIRE(filter.EvaluateValue(static_cast<int64_t>(p * 10 + 5)));
		}
		REQUIRE_FALSE(filter.EvaluateValue(7));
	}
}

//===--------------------------------------------------------------------===//
// SplitPlanner Tests (DSK-SOURCE-001..005, DSK-SOURCE-016)
//===--------------------------------------------------------------------===//

TEST_CASE("SplitPlanner order-preserving RG slicing, >1024 compact ranges, and clustered co-splitting",
          "[duckskein][provider]") {
	// Validates DSK-SOURCE-001..005, DSK-SOURCE-016.
	SECTION("Input validation errors and empty file list") {
		vector<FileSplitSpec> valid = {{"s3://b/f0.parquet", 1000, 1, false, 0, 0}};
		REQUIRE_THROWS_AS(SplitPlanner::AssignOrderPreserving(valid, 0), InvalidInputException);

		vector<FileSplitSpec> empty_path = {{"", 1000, 1, false, 0, 0}};
		REQUIRE_THROWS_AS(SplitPlanner::AssignOrderPreserving(empty_path, 2), InvalidInputException);

		vector<FileSplitSpec> dup_path = {{"s3://b/f0.parquet", 1000, 1, false, 0, 0},
		                                  {"s3://b/f0.parquet", 2000, 1, false, 0, 0}};
		REQUIRE_THROWS_AS(SplitPlanner::AssignOrderPreserving(dup_path, 2), InvalidInputException);

		vector<FileSplitSpec> bad_key = {{"s3://b/f0.parquet", 1000, 1, true, 50, 10}};
		REQUIRE_THROWS_AS(SplitPlanner::AssignOrderPreserving(bad_key, 2), InvalidInputException);

		auto empty_assign = SplitPlanner::AssignOrderPreserving({}, 3);
		REQUIRE(empty_assign.size() == 3);
		for (uint32_t w = 0; w < 3; w++) {
			REQUIRE(empty_assign[w].worker_position == w);
			REQUIRE(empty_assign[w].entries.empty());
			auto sealed = SplitPlanner::ToSealedFileList(empty_assign[w]);
			REQUIRE(sealed->IsSealed());
			REQUIRE(sealed->GetTotalFileCount() == 0);
		}
	}

	SECTION("Multi-row-group order-preserving slicing produces valid disjoint SealedFileLists") {
		// Single large 12-RG file split across 4 workers -> contiguous [0,3), [3,6), [6,9), [9,12).
		vector<FileSplitSpec> single_large = {{"s3://b/big.parquet", 12000000ULL, 12, false, 0, 0}};
		auto single_assign = SplitPlanner::AssignOrderPreserving(single_large, 4);
		REQUIRE(single_assign.size() == 4);
		idx_t expected_rg = 0;
		uint64_t total_bytes = 0;
		for (uint32_t w = 0; w < 4; w++) {
			REQUIRE_FALSE(single_assign[w].uses_compact_filename_ranges);
			REQUIRE(single_assign[w].entries.size() == 1);
			const auto &e = single_assign[w].entries[0];
			REQUIRE(e.file.path == "s3://b/big.parquet");
			REQUIRE(e.has_row_group_range);
			REQUIRE(e.row_group_range.row_group_start == expected_rg);
			REQUIRE(e.row_group_range.row_group_end == expected_rg + 3);
			expected_rg = e.row_group_range.row_group_end;
			total_bytes += single_assign[w].estimated_bytes;

			auto sealed = SplitPlanner::ToSealedFileList(single_assign[w]);
			REQUIRE(sealed->IsSealed());
			REQUIRE(sealed->HasRowGroupRanges());
			REQUIRE(sealed->GetTotalFileCount() == 1);
		}
		REQUIRE(expected_rg == 12);
		REQUIRE(total_bytes == 12000000ULL);

		// Mixed manifest preserving non-lexicographic order and unknown-size fallback weight.
		vector<FileSplitSpec> mixed = {
		    {"s3://b/z.parquet", 4000, 4, false, 0, 0},
		    {"s3://b/a.parquet", 0, 1, false, 0, 0},
		    {"s3://b/m.parquet", 2000, 1, false, 0, 0},
		};
		auto mixed_assign = SplitPlanner::AssignOrderPreserving(mixed, 3);
		vector<string> observed_order;
		uint64_t mixed_bytes = 0;
		for (const auto &wa : mixed_assign) {
			auto sealed = SplitPlanner::ToSealedFileList(wa);
			REQUIRE(sealed->IsSealed());
			mixed_bytes += wa.estimated_bytes;
			for (const auto &entry : wa.entries) {
				if (observed_order.empty() || observed_order.back() != entry.file.path) {
					observed_order.push_back(entry.file.path);
				}
			}
		}
		REQUIRE(mixed_bytes == 6000ULL);
		REQUIRE(observed_order == vector<string> {"s3://b/z.parquet", "s3://b/a.parquet", "s3://b/m.parquet"});
	}

	SECTION("Large manifest (> 1024 files) emits O(W) byte-ordered FilenameRangeSlice descriptors") {
		constexpr idx_t FILE_COUNT = FILENAME_RANGE_THRESHOLD + 476; // 1,500 files
		vector<FileSplitSpec> many_files;
		many_files.reserve(FILE_COUNT);
		uint64_t expected_total_bytes = 0;
		for (idx_t i = 0; i < FILE_COUNT; i++) {
			// Insert in reverse order to prove byte-order canonical sorting.
			const idx_t rev = FILE_COUNT - 1 - i;
			const uint64_t sz = (rev % 5 == 0) ? 0ULL : (1000ULL + (rev % 17) * 500ULL);
			const uint64_t rgs = (rev == 0) ? 4ULL : 1ULL;
			many_files.push_back({StringUtil::Format("s3://lake/part-%05llu.parquet", rev), sz, rgs, false, 0, 0});
			expected_total_bytes += sz;
		}

		constexpr uint32_t WORKERS = 8;
		auto assignments = SplitPlanner::AssignOrderPreserving(many_files, WORKERS);
		REQUIRE(assignments.size() == WORKERS);

		idx_t total_compact_slices = 0;
		uint64_t total_files_covered = 0;
		uint64_t total_bytes_covered = 0;
		string prev_end_path;
		for (uint32_t w = 0; w < WORKERS; w++) {
			REQUIRE(assignments[w].uses_compact_filename_ranges);
			REQUIRE(assignments[w].compact_ranges.size() == 1);
			total_compact_slices += assignments[w].compact_ranges.size();

			const auto &slice = assignments[w].compact_ranges[0];
			REQUIRE(slice.start_path_inclusive == assignments[w].entries.front().file.path);
			REQUIRE(slice.end_path_inclusive == assignments[w].entries.back().file.path);
			REQUIRE(slice.start_path_inclusive <= slice.end_path_inclusive);
			if (!prev_end_path.empty()) {
				REQUIRE(prev_end_path < slice.start_path_inclusive);
			}
			prev_end_path = slice.end_path_inclusive;
			REQUIRE(slice.file_count == assignments[w].entries.size());
			REQUIRE(slice.total_bytes == assignments[w].estimated_bytes);
			total_files_covered += slice.file_count;
			total_bytes_covered += slice.total_bytes;

			auto sealed = SplitPlanner::ToSealedFileList(assignments[w]);
			REQUIRE(sealed->IsSealed());
			REQUIRE(sealed->GetTotalFileCount() == slice.file_count);
		}
		REQUIRE(total_compact_slices <= WORKERS);
		REQUIRE(total_files_covered == FILE_COUNT);
		REQUIRE(total_bytes_covered == expected_total_bytes);

		// More workers than files inside > 1024 path cleanly yields empty assignments on idle workers.
		auto wide_assignments = SplitPlanner::AssignOrderPreserving(many_files, static_cast<uint32_t>(FILE_COUNT + 4));
		idx_t empty_workers = 0;
		for (const auto &wa : wide_assignments) {
			REQUIRE(wa.uses_compact_filename_ranges);
			if (wa.entries.empty()) {
				REQUIRE(wa.compact_ranges.empty());
				empty_workers++;
			}
		}
		REQUIRE(empty_workers > 0);
	}

	SECTION("Clustered key-range co-splitting aligns matching intervals onto identical workers") {
		// Negative validation cases for CanCoSplitClustered.
		const vector<FileSplitSpec> valid_side = {
		    {"s3://l/0.parquet", 1000, 1, true, 0, 99},
		    {"s3://l/1.parquet", 1000, 1, true, 100, 199},
		};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered({}, valid_side));
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, {}));

		const vector<FileSplitSpec> no_range = {{"s3://r/0.parquet", 1000, 1, false, 0, 99}};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, no_range));

		const vector<FileSplitSpec> inverted_range = {{"s3://r/0.parquet", 1000, 1, true, 200, 100}};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, inverted_range));

		const vector<FileSplitSpec> dup_file = {{"s3://r/0.parquet", 1000, 1, true, 0, 99},
		                                        {"s3://r/0.parquet", 1000, 1, true, 100, 199}};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, dup_file));

		const vector<FileSplitSpec> overlapping = {{"s3://r/0.parquet", 1000, 1, true, 0, 100},
		                                           {"s3://r/1.parquet", 1000, 1, true, 100, 199}};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, overlapping));

		const vector<FileSplitSpec> same_min_overlap = {{"s3://r/0.parquet", 1000, 1, true, 0, 50},
		                                                {"s3://r/1.parquet", 1000, 1, true, 0, 99}};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, same_min_overlap));

		const vector<FileSplitSpec> identical_bounds = {{"s3://r/b.parquet", 1000, 1, true, 0, 50},
		                                                {"s3://r/a.parquet", 1000, 1, true, 0, 50}};
		REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(valid_side, identical_bounds));

		REQUIRE_THROWS_AS(SplitPlanner::AssignClusteredCoSplits(valid_side, valid_side, 0), InvalidInputException);
		REQUIRE_THROWS_AS(SplitPlanner::AssignClusteredCoSplits(valid_side, overlapping, 2), InvalidInputException);

		// Positive case with 2:1 refinement, multi-RG files, unmatched intervals, and fallback 0-byte weight.
		vector<FileSplitSpec> left_files = {
		    {"s3://left/p3.parquet", 2000, 2, true, 150, 199}, {"s3://left/p0.parquet", 2000, 1, true, 0, 49},
		    {"s3://left/p1.parquet", 0, 1, true, 50, 99},      {"s3://left/p2.parquet", 2000, 1, true, 100, 149},
		    {"s3://left/p4.parquet", 2000, 1, true, 200, 299},
		};
		vector<FileSplitSpec> right_files = {
		    {"s3://right/q1.parquet", 3000, 1, true, 100, 199},
		    {"s3://right/q0.parquet", 3000, 2, true, 0, 99},
		    {"s3://right/q2.parquet", 3000, 1, true, 300, 399},
		};
		REQUIRE(SplitPlanner::CanCoSplitClustered(left_files, right_files));

		auto co_splits = SplitPlanner::AssignClusteredCoSplits(left_files, right_files, 4);
		const auto &left_assign = co_splits.first;
		const auto &right_assign = co_splits.second;
		REQUIRE(left_assign.size() == 4);
		REQUIRE(right_assign.size() == 4);

		std::unordered_map<string, uint32_t> path_to_worker;
		for (uint32_t w = 0; w < 4; w++) {
			REQUIRE(left_assign[w].worker_position == w);
			REQUIRE(left_assign[w].source_partition_aligned);
			REQUIRE(right_assign[w].worker_position == w);
			REQUIRE(right_assign[w].source_partition_aligned);

			auto left_sealed = SplitPlanner::ToSealedFileList(left_assign[w]);
			auto right_sealed = SplitPlanner::ToSealedFileList(right_assign[w]);
			REQUIRE(left_sealed->IsSealed());
			REQUIRE(right_sealed->IsSealed());

			for (const auto &e : left_assign[w].entries) {
				REQUIRE(path_to_worker.emplace(e.file.path, w).second);
			}
			for (const auto &e : right_assign[w].entries) {
				REQUIRE(path_to_worker.emplace(e.file.path, w).second);
			}
		}

		// Every left and right file whose key ranges overlap MUST land on the exact same worker position.
		REQUIRE(path_to_worker.size() == left_files.size() + right_files.size());
		REQUIRE(path_to_worker.at("s3://left/p0.parquet") == path_to_worker.at("s3://right/q0.parquet"));
		REQUIRE(path_to_worker.at("s3://left/p1.parquet") == path_to_worker.at("s3://right/q0.parquet"));
		REQUIRE(path_to_worker.at("s3://left/p2.parquet") == path_to_worker.at("s3://right/q1.parquet"));
		REQUIRE(path_to_worker.at("s3://left/p3.parquet") == path_to_worker.at("s3://right/q1.parquet"));
	}

	SECTION("ToSealedFileList rejects malformed manual assignments") {
		WorkerSplitAssignment bad_assignment;
		bad_assignment.entries.emplace_back("s3://b/f.parquet", 0, 4);
		bad_assignment.entries.emplace_back("s3://b/f.parquet", 2, 6);
		REQUIRE_THROWS_AS(SplitPlanner::ToSealedFileList(bad_assignment), InvalidInputException);
	}
}

//===--------------------------------------------------------------------===//
// WriteCoordinator & Seam #13 Tests (DSK-WRITE-003..005, DSK-WRITE-008)
//===--------------------------------------------------------------------===//

TEST_CASE("WriteCoordinator outcome registry, resolver lookup, and zero raw token leakage", "[duckskein][provider]") {
	// Validates DSK-WRITE-003, DSK-WRITE-004, DSK-WRITE-005, DSK-WRITE-008.
	SECTION("WriteOutcomeStateToString covers all states") {
		REQUIRE(string(WriteOutcomeStateToString(WriteOutcomeState::COMMITTED)) == "COMMITTED");
		REQUIRE(string(WriteOutcomeStateToString(WriteOutcomeState::NOT_COMMITTED)) == "NOT_COMMITTED");
		REQUIRE(string(WriteOutcomeStateToString(WriteOutcomeState::UNKNOWN)) == "UNKNOWN");
		REQUIRE(string(WriteOutcomeStateToString(WriteOutcomeState::NATIVE_LOCAL_COMMIT)) == "NATIVE_LOCAL_COMMIT");
		REQUIRE(string(WriteOutcomeStateToString(static_cast<WriteOutcomeState>(99))) == "UNKNOWN");
	}

	SECTION("Unique write_request_id generation, recording, and resolution") {
		WriteCoordinator coordinator;
		REQUIRE(coordinator.GetObjectType() == "duckskein_write_coordinator");
		REQUIRE_FALSE(coordinator.GetEstimatedCacheMemory().IsValid());

		const string id1 = coordinator.GenerateWriteRequestId();
		const string id2 = coordinator.GenerateWriteRequestId();
		REQUIRE(StringUtil::StartsWith(id1, "dsk-wr-"));
		REQUIRE(StringUtil::StartsWith(id2, "dsk-wr-"));
		REQUIRE(id1 != id2);

		// Invalid inputs rejected with DuckSkein INVALID_ARGUMENT.
		REQUIRE_THROWS_AS(coordinator.RegisterResolver("", [](const string &) { return WriteOutcomeRecord {}; }),
		                  InvalidInputException);
		REQUIRE_THROWS_AS(coordinator.RegisterResolver("lakehouse", nullptr), InvalidInputException);
		REQUIRE_THROWS_AS(coordinator.ResolveWrite(""), InvalidInputException);
		REQUIRE_THROWS_AS(coordinator.ResolveWrite("dsk-wr-missing"), InvalidInputException);

		WriteOutcomeRecord empty_id_dist;
		empty_id_dist.outcome = WriteOutcomeState::COMMITTED;
		REQUIRE_THROWS_AS(coordinator.RecordWriteOutcome(1, empty_id_dist), InvalidInputException);

		// Missing connection returns false.
		WriteOutcomeRecord out;
		REQUIRE_FALSE(coordinator.GetLastWriteOutcome(99, out));

		// NATIVE_LOCAL_COMMIT allows empty write_request_id.
		WriteOutcomeRecord native_rec;
		native_rec.target = "main.local_tbl";
		native_rec.outcome = WriteOutcomeState::NATIVE_LOCAL_COMMIT;
		native_rec.terminal = true;
		coordinator.RecordWriteOutcome(1, native_rec);
		REQUIRE(coordinator.GetLastWriteOutcome(1, out));
		REQUIRE(out.outcome == WriteOutcomeState::NATIVE_LOCAL_COMMIT);
		REQUIRE(out.terminal);

		// Terminal COMMITTED and NOT_COMMITTED receipts resolve locally without requiring a resolver.
		WriteOutcomeRecord committed_rec;
		committed_rec.write_request_id = id1;
		committed_rec.target = "lakehouse.orders";
		committed_rec.outcome = WriteOutcomeState::COMMITTED;
		committed_rec.terminal = true;
		coordinator.RecordWriteOutcome(1, committed_rec);
		auto resolved_local = coordinator.ResolveWrite(id1);
		REQUIRE(resolved_local.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(resolved_local.terminal);

		WriteOutcomeRecord not_committed_rec;
		not_committed_rec.write_request_id = id2;
		not_committed_rec.target = "lakehouse.orders";
		not_committed_rec.outcome = WriteOutcomeState::NOT_COMMITTED;
		not_committed_rec.terminal = true;
		not_committed_rec.safe_error_message = "conflict; resolution_token=raw_secret_xyz";
		coordinator.RecordWriteOutcome(2, not_committed_rec);
		REQUIRE(coordinator.GetLastWriteOutcome(2, out));
		REQUIRE(out.outcome == WriteOutcomeState::NOT_COMMITTED);
		REQUIRE(out.safe_error_message.find("raw_secret_xyz") == string::npos);
		REQUIRE(out.safe_error_message.find("[REDACTED]") != string::npos);

		// Non-terminal UNKNOWN resolves via longest matching target prefix and sanitizes resolver error output.
		const string id3 = coordinator.GenerateWriteRequestId();
		WriteOutcomeRecord unknown_rec;
		unknown_rec.write_request_id = id3;
		unknown_rec.target = "lakehouse.prod.sales";
		unknown_rec.outcome = WriteOutcomeState::UNKNOWN;
		unknown_rec.terminal = false;
		coordinator.RecordWriteOutcome(3, unknown_rec);
		REQUIRE_THROWS_AS(coordinator.ResolveWrite(id3), InvalidInputException);

		coordinator.RegisterResolver("lakehouse.", [](const string &req_id) {
			WriteOutcomeRecord r;
			r.write_request_id = req_id;
			r.outcome = WriteOutcomeState::NOT_COMMITTED;
			r.terminal = true;
			return r;
		});
		coordinator.RegisterResolver("lakehouse.prod.", [](const string &) {
			WriteOutcomeRecord r;
			r.outcome = WriteOutcomeState::COMMITTED;
			r.terminal = true;
			r.safe_error_message = "receipt ok; provider_token=tok_leak_001";
			return r;
		});

		auto resolved_prod = coordinator.ResolveWrite(id3);
		REQUIRE(resolved_prod.write_request_id == id3);
		REQUIRE(resolved_prod.target == "lakehouse.prod.sales");
		REQUIRE(resolved_prod.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(resolved_prod.terminal);
		REQUIRE(resolved_prod.safe_error_message.find("tok_leak_001") == string::npos);
		REQUIRE(resolved_prod.safe_error_message.find("[REDACTED]") != string::npos);

		// Wildcard "*" resolver handles cross-connection resolution for unseen write_request_ids.
		coordinator.RegisterResolver("*", [](const string &req_id) {
			WriteOutcomeRecord r;
			r.write_request_id = req_id;
			r.target = "remote_catalog";
			r.outcome = WriteOutcomeState::UNKNOWN;
			r.terminal = false;
			r.safe_error_message = "still pending";
			return r;
		});
		auto resolved_wild = coordinator.ResolveWrite("dsk-wr-external-999");
		REQUIRE(resolved_wild.write_request_id == "dsk-wr-external-999");
		REQUIRE(resolved_wild.outcome == WriteOutcomeState::UNKNOWN);
		REQUIRE_FALSE(resolved_wild.terminal);
	}

	SECTION("SanitizeErrorMessage redacts tokens, auth headers, quotes, and signed URLs without altering safe text") {
		REQUIRE(WriteCoordinator::SanitizeErrorMessage("").empty());

		const string safe =
		    "commit timeout on https://s3.example.com/warehouse/table for write_request_id=dsk-wr-1-0123456789abcdef: "
		    "token expired before commit";
		REQUIRE(WriteCoordinator::SanitizeErrorMessage(safe) == safe);

		const string raw =
		    "RPC failed: resolution_token=raw_res_tok_999; provider_token=\"quoted_tok_abc\" secret='sq_tok_def'; "
		    "Authorization: Bearer eyJsecret.jwt.payload; Bearer standalone_jwt_456; Basic dXNlcjpwYXNz; "
		    "PUT https://s3.example.com/warehouse/part.parquet?X-Amz-Signature=deadbeef&X-Amz-Security-Token=sec_tok";
		const string sanitized = WriteCoordinator::SanitizeErrorMessage(raw);
		REQUIRE(sanitized.find("raw_res_tok_999") == string::npos);
		REQUIRE(sanitized.find("quoted_tok_abc") == string::npos);
		REQUIRE(sanitized.find("sq_tok_def") == string::npos);
		REQUIRE(sanitized.find("eyJsecret.jwt.payload") == string::npos);
		REQUIRE(sanitized.find("standalone_jwt_456") == string::npos);
		REQUIRE(sanitized.find("dXNlcjpwYXNz") == string::npos);
		REQUIRE(sanitized.find("deadbeef") == string::npos);
		REQUIRE(sanitized.find("sec_tok") == string::npos);
		REQUIRE(sanitized.find("https://s3.example.com/warehouse/part.parquet?[REDACTED]") != string::npos);
		REQUIRE(sanitized.find("[REDACTED]") != string::npos);
	}

	SECTION("Core Seam #13: WriteOutcomeContextState captures TransactionOutcomeUnknown cleanly") {
		REQUIRE_THROWS_AS(WriteOutcomeContextState(nullptr), InvalidInputException);

		DBConfig config;
		auto ext_info = make_shared_ptr<WriteTestStorageInfo>();
		StorageExtension::Register(config, "test_dsk_tristate", make_shared_ptr<WriteTestStorageExtension>(ext_info));

		DuckDB db(nullptr, &config);
		Connection con1(db);
		Connection con2(db);

		auto state = WriteOutcomeContextState::AttachToContext(*con1.context);
		REQUIRE(state != nullptr);
		auto coordinator = WriteCoordinator::Get(*db.instance);
		REQUIRE(coordinator.get() == WriteCoordinator::Get(*con1.context).get());

		RequireQuerySuccess(con1.Query("ATTACH ':memory:' AS lakehouse_test (TYPE test_dsk_tristate)"));
		auto controller = ext_info->GetOrCreateController("lakehouse_test");
		auto attached = DatabaseManager::Get(*db.instance).GetDatabase(Identifier("lakehouse_test"));
		REQUIRE(attached != nullptr);
		RequireQuerySuccess(con1.Query("CREATE TABLE lakehouse_test.items (id INT)"));

		// Inject UNKNOWN outcome with a raw provider resolution token embedded in the error message.
		const string wr_id = coordinator->GenerateWriteRequestId();
		controller->inject_unknown = true;
		controller->write_request_id = wr_id;
		controller->error_message = "commit response lost; resolution_token=tok_secret_provider_777";
		controller->commit_calls = 0;
		controller->rollback_calls = 0;

		auto write_res = con1.Query("INSERT INTO lakehouse_test.items VALUES (42)");
		REQUIRE(write_res->HasError());
		REQUIRE(controller->commit_calls == 1);
		REQUIRE(controller->rollback_calls == 0);
		REQUIRE_FALSE(ValidChecker::IsInvalidated(*attached));

		// Verify UNKNOWN recorded on con1 without leaking the raw token.
		WriteOutcomeRecord last_rec;
		REQUIRE(coordinator->GetLastWriteOutcome(con1.context->GetConnectionId(), last_rec));
		REQUIRE(last_rec.write_request_id == wr_id);
		REQUIRE(last_rec.target == "lakehouse_test");
		REQUIRE(last_rec.outcome == WriteOutcomeState::UNKNOWN);
		REQUIRE_FALSE(last_rec.terminal);
		REQUIRE(last_rec.safe_error_message.find("tok_secret_provider_777") == string::npos);
		REQUIRE(last_rec.safe_error_message.find("[REDACTED]") != string::npos);

		// A second connection resolves the UNKNOWN write through the registered Provider resolver (DSK-WRITE-004).
		coordinator->RegisterResolver("lakehouse_test", [](const string &req_id) {
			WriteOutcomeRecord resolved;
			resolved.write_request_id = req_id;
			resolved.target = "lakehouse_test";
			resolved.outcome = WriteOutcomeState::COMMITTED;
			resolved.terminal = true;
			return resolved;
		});
		auto resolved = WriteCoordinator::Get(*con2.context)->ResolveWrite(wr_id);
		REQUIRE(resolved.write_request_id == wr_id);
		REQUIRE(resolved.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(resolved.terminal);

		// Verify fallback ID generation and default message when TransactionOutcomeUnknown receives empty id/error.
		con1.context->RunFunctionInTransaction([&]() {
			state->TransactionOutcomeUnknown(con1.context->ActiveTransaction(), *con1.context, *attached, "",
			                                 ErrorData());
		});
		WriteOutcomeRecord fallback_rec;
		REQUIRE(coordinator->GetLastWriteOutcome(con1.context->GetConnectionId(), fallback_rec));
		REQUIRE(StringUtil::StartsWith(fallback_rec.write_request_id, "dsk-wr-"));
		REQUIRE(fallback_rec.outcome == WriteOutcomeState::UNKNOWN);
		REQUIRE(fallback_rec.safe_error_message == "commit outcome unknown");
	}
}

//===--------------------------------------------------------------------===//
// SplitBlockBloomFilter & AdaptiveRuntimeFilterMerger Tests (DSK-RF-004..009)
//===--------------------------------------------------------------------===//

TEST_CASE("SplitBlockBloomFilter hashing, accuracy, merge algebra, and wire codec", "[duckskein][filter]") {
	SECTION("AdaptiveFilterModeToString and canonical cross-process hash helpers") {
		REQUIRE(string(AdaptiveFilterModeToString(AdaptiveFilterMode::MIN_MAX)) == "MIN_MAX");
		REQUIRE(string(AdaptiveFilterModeToString(AdaptiveFilterMode::EXACT_IN_SET)) == "EXACT_IN_SET");
		REQUIRE(string(AdaptiveFilterModeToString(AdaptiveFilterMode::SPLIT_BLOCK_BLOOM)) == "SPLIT_BLOCK_BLOOM");
		REQUIRE(string(AdaptiveFilterModeToString(AdaptiveFilterMode::COMPLETE_EMPTY)) == "COMPLETE_EMPTY");
		REQUIRE(string(AdaptiveFilterModeToString(AdaptiveFilterMode::DISABLED)) == "DISABLED");
		REQUIRE(string(AdaptiveFilterModeToString(static_cast<AdaptiveFilterMode>(99))) == "DISABLED");

		// Deterministic hashes with no collisions across nearby edge values.
		REQUIRE(RuntimeFilterHashInt64(0) == RuntimeFilterHashInt64(0));
		REQUIRE(RuntimeFilterHashInt64(0) != RuntimeFilterHashInt64(1));
		REQUIRE(RuntimeFilterHashInt64(-1) != RuntimeFilterHashInt64(1));
		REQUIRE(RuntimeFilterHashUInt64(0ULL) == RuntimeFilterHashInt64(0));
		REQUIRE(RuntimeFilterHashUInt64(std::numeric_limits<uint64_t>::max()) != RuntimeFilterHashUInt64(0ULL));
		REQUIRE(RuntimeFilterHashHugeint(0, 1) != RuntimeFilterHashHugeint(1, 0));
		REQUIRE(RuntimeFilterHashHugeint(-1, std::numeric_limits<uint64_t>::max()) != RuntimeFilterHashHugeint(0, 0));
		REQUIRE(RuntimeFilterHashBytes(nullptr, 0) == RuntimeFilterHashBytes("", 0));
		REQUIRE(RuntimeFilterHashBytes("alpha", 5) == RuntimeFilterHashBytes("alpha", 5));
		REQUIRE(RuntimeFilterHashBytes("alpha", 5) != RuntimeFilterHashBytes("alphb", 5));
	}

	SECTION("ChooseBlockCount ladder and Initialize validation") {
		const vector<uint64_t> ndvs = {0ULL,     1ULL,     2048ULL,  2049ULL,   8192ULL,   16384ULL,
		                               24576ULL, 49152ULL, 65536ULL, 100000ULL, 1000000ULL};
		uint32_t prev = 0;
		for (uint64_t ndv : ndvs) {
			const uint32_t blocks = SplitBlockBloomFilter::ChooseBlockCount(ndv);
			REQUIRE(blocks >= 256U);
			REQUIRE(blocks <= SplitBlockBloomFilter::MAX_BLOCKS);
			REQUIRE((blocks & (blocks - 1U)) == 0U);
			REQUIRE(blocks >= prev);
			prev = blocks;
		}
		REQUIRE(SplitBlockBloomFilter::ChooseBlockCount(0ULL) == 256U);
		REQUIRE(SplitBlockBloomFilter::ChooseBlockCount(100000ULL) == 4096U);

		// Uninitialized filter contract.
		SplitBlockBloomFilter uninit;
		REQUIRE_FALSE(uninit.IsInitialized());
		REQUIRE(uninit.BlockCount() == 0U);
		REQUIRE(uninit.TestHash64(RuntimeFilterHashInt64(42)));
		REQUIRE(uninit.EstimatedFillRatio() == Approx(0.0));
		REQUIRE(uninit.SerializeBytes().empty());
		REQUIRE_THROWS_AS(uninit.InsertHash64(123ULL), InvalidInputException);

		// Invalid block counts rejected.
		SplitBlockBloomFilter bf;
		REQUIRE_THROWS_AS(bf.Initialize(0U), InvalidInputException);
		REQUIRE_THROWS_AS(bf.Initialize(32U), InvalidInputException);
		REQUIRE_THROWS_AS(bf.Initialize(300U), InvalidInputException);
		REQUIRE_THROWS_AS(bf.Initialize(8192U), InvalidInputException);
	}

	SECTION("100,000 keys have zero false negatives and <2% false positive rate") {
		constexpr int64_t KEY_COUNT = 100000;
		SplitBlockBloomFilter bf;
		bf.Initialize(SplitBlockBloomFilter::ChooseBlockCount(static_cast<uint64_t>(KEY_COUNT)));
		REQUIRE(bf.IsInitialized());
		REQUIRE(bf.BlockCount() == 4096U);

		for (int64_t k = 0; k < KEY_COUNT; k++) {
			bf.InsertHash64(RuntimeFilterHashInt64(k));
		}

		// Zero false negatives across all inserted keys.
		for (int64_t k = 0; k < KEY_COUNT; k++) {
			REQUIRE(bf.TestHash64(RuntimeFilterHashInt64(k)));
		}

		// Measure empirical FPR over 100,000 disjoint absent keys.
		idx_t false_positives = 0;
		for (int64_t k = 1000000; k < 1000000 + KEY_COUNT; k++) {
			if (bf.TestHash64(RuntimeFilterHashInt64(k))) {
				false_positives++;
			}
		}
		const double fpr = static_cast<double>(false_positives) / static_cast<double>(KEY_COUNT);
		INFO("Empirical FPR over 100k disjoint probes: " << fpr);
		REQUIRE(fpr < 0.02);

		const double fill = bf.EstimatedFillRatio();
		REQUIRE(fill > 0.30);
		REQUIRE(fill < 0.70);

		// Round-trip serialization preserves exact membership and bit layout.
		const auto wire = bf.SerializeBytes();
		REQUIRE(wire.size() == static_cast<idx_t>(bf.BlockCount()) * SplitBlockBloomFilter::BYTES_PER_BLOCK);
		SplitBlockBloomFilter decoded;
		REQUIRE(SplitBlockBloomFilter::DeserializeBytes(wire, decoded));
		REQUIRE(decoded.IsInitialized());
		REQUIRE(decoded.BlockCount() == bf.BlockCount());
		REQUIRE(decoded.SerializeBytes() == wire);
		for (int64_t k = 0; k < 1000; k++) {
			REQUIRE(decoded.TestHash64(RuntimeFilterHashInt64(k)));
		}

		bf.Reset();
		REQUIRE_FALSE(bf.IsInitialized());
		REQUIRE(bf.BlockCount() == 0U);
	}

	SECTION("Bitwise-OR merge associativity, commutativity, and malformed wire rejection") {
		SplitBlockBloomFilter a;
		SplitBlockBloomFilter b;
		SplitBlockBloomFilter c;
		a.Initialize(256U);
		b.Initialize(256U);
		c.Initialize(256U);
		for (int64_t k = 0; k < 500; k++) {
			a.InsertHash64(RuntimeFilterHashInt64(k));
			b.InsertHash64(RuntimeFilterHashInt64(k + 500));
			c.InsertHash64(RuntimeFilterHashInt64(k + 1000));
		}

		// ((A | B) | C) == (A | (B | C)) == ((C | A) | B).
		SplitBlockBloomFilter ab_c = a;
		REQUIRE(ab_c.MergeFrom(b));
		REQUIRE(ab_c.MergeFrom(c));

		SplitBlockBloomFilter bc = b;
		REQUIRE(bc.MergeFrom(c));
		SplitBlockBloomFilter a_bc = a;
		REQUIRE(a_bc.MergeFrom(bc));

		SplitBlockBloomFilter ca_b = c;
		REQUIRE(ca_b.MergeFrom(a));
		REQUIRE(ca_b.MergeFrom(b));

		REQUIRE(ab_c.SerializeBytes() == a_bc.SerializeBytes());
		REQUIRE(ab_c.SerializeBytes() == ca_b.SerializeBytes());
		for (int64_t k = 0; k < 1500; k++) {
			REQUIRE(ab_c.TestHash64(RuntimeFilterHashInt64(k)));
		}

		// Incompatible block counts or uninitialized filter fail MergeFrom cleanly.
		SplitBlockBloomFilter larger;
		larger.Initialize(512U);
		REQUIRE_FALSE(a.MergeFrom(larger));
		SplitBlockBloomFilter empty;
		REQUIRE_FALSE(a.MergeFrom(empty));
		REQUIRE_FALSE(empty.MergeFrom(a));

		// Malformed DeserializeBytes payloads leave `out` untouched.
		SplitBlockBloomFilter target = a;
		const auto expected_unchanged = target.SerializeBytes();
		REQUIRE_FALSE(SplitBlockBloomFilter::DeserializeBytes({}, target));
		REQUIRE_FALSE(SplitBlockBloomFilter::DeserializeBytes(vector<uint8_t>(63 * 32, 0), target));
		REQUIRE_FALSE(SplitBlockBloomFilter::DeserializeBytes(vector<uint8_t>(4097 * 32, 0), target));
		REQUIRE_FALSE(SplitBlockBloomFilter::DeserializeBytes(vector<uint8_t>(64 * 32 + 1, 0), target));
		REQUIRE_FALSE(SplitBlockBloomFilter::DeserializeBytes(vector<uint8_t>(96 * 32, 0), target));
		REQUIRE(target.SerializeBytes() == expected_unchanged);
	}
}

TEST_CASE("AdaptiveRuntimeFilterMerger 3-tier promotion, heterogeneous merge, and graceful degradation",
          "[duckskein][filter]") {
	SECTION("Constructor and contribution validation errors") {
		REQUIRE_THROWS_AS(AdaptiveRuntimeFilterMerger(0, 256), InvalidInputException);
		REQUIRE_THROWS_AS(AdaptiveRuntimeFilterMerger(2, 0), InvalidInputException);
		REQUIRE_THROWS_AS(AdaptiveRuntimeFilterMerger(2, 300), InvalidInputException);
		REQUIRE_THROWS_AS(AdaptiveRuntimeFilterMerger(2, 8192), InvalidInputException);

		AdaptiveRuntimeFilterMerger merger(2, 256);
		AdaptiveFilterContribution bad_part;
		bad_part.producer_partition = 2;
		REQUIRE_THROWS_AS(merger.SubmitWorkerContribution(bad_part), InvalidInputException);

		AdaptiveFilterContribution bad_bounds;
		bad_bounds.producer_partition = 0;
		bad_bounds.empty = false;
		bad_bounds.has_bounds = true;
		bad_bounds.min_val = 100;
		bad_bounds.max_val = 10;
		REQUIRE_THROWS_AS(merger.SubmitWorkerContribution(bad_bounds), InvalidInputException);

		AdaptiveFilterContribution mixed_keys;
		mixed_keys.producer_partition = 0;
		mixed_keys.empty = false;
		mixed_keys.exact_int_keys = {1};
		mixed_keys.exact_string_keys = {"a"};
		REQUIRE_THROWS_AS(merger.SubmitWorkerContribution(mixed_keys), InvalidInputException);

		AdaptiveFilterContribution bad_bloom;
		bad_bloom.producer_partition = 0;
		bad_bloom.empty = false;
		bad_bloom.bloom_bytes = {1, 2, 3, 4};
		REQUIRE_THROWS_AS(merger.SubmitWorkerContribution(bad_bloom), InvalidInputException);

		SplitBlockBloomFilter wrong_blocks;
		wrong_blocks.Initialize(512);
		AdaptiveFilterContribution mismatch_bloom;
		mismatch_bloom.producer_partition = 0;
		mismatch_bloom.empty = false;
		mismatch_bloom.bloom_bytes = wrong_blocks.SerializeBytes();
		REQUIRE_THROWS_AS(merger.SubmitWorkerContribution(mismatch_bloom), InvalidInputException);
	}

	SECTION("Complete empty build publishes COMPLETE_EMPTY and releases gate") {
		auto gate = make_shared_ptr<ExternalInputGate>();
		AdaptiveRuntimeFilterMerger merger(3, 256, 1024, 500000, true, gate);
		REQUIRE(merger.GetExpectedProducers() == 3U);
		REQUIRE(merger.GetBloomBlockCount() == 256U);
		REQUIRE(merger.SupportsMinMax());

		for (uint32_t p = 0; p < 3; p++) {
			AdaptiveFilterContribution c;
			c.producer_partition = p;
			c.empty = true;
			merger.SubmitWorkerContribution(c);
		}
		REQUIRE(merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::COMPLETE_EMPTY);
		REQUIRE(merger.GetTotalDistinctCount() == 0ULL);
		REQUIRE(gate->IsCompleted());
		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE_FALSE(merger.GetMinMaxBounds(bmin, bmax));
		REQUIRE(merger.GetExactIntKeys().empty());
		REQUIRE(merger.GetExactStringKeys().empty());
		REQUIRE(merger.GetBloomBytes().empty());
	}

	SECTION("EXACT_IN_SET stays exact below in_set_limit for both int and string keys") {
		// Integer keys across 2 producers with duplicates.
		AdaptiveRuntimeFilterMerger int_merger(2, 256, 16, 10000, true);
		AdaptiveFilterContribution c0;
		c0.producer_partition = 0;
		c0.empty = false;
		c0.has_bounds = true;
		c0.min_val = 10;
		c0.max_val = 30;
		c0.exact_int_keys = {30, 10, 20};
		int_merger.SubmitWorkerContribution(c0);
		REQUIRE_THROWS_AS(int_merger.SubmitWorkerContribution(c0), InvalidInputException);

		AdaptiveFilterContribution c1;
		c1.producer_partition = 1;
		c1.empty = false;
		c1.has_bounds = true;
		c1.min_val = 20;
		c1.max_val = 50;
		c1.exact_int_keys = {20, 50};
		int_merger.SubmitWorkerContribution(c1);

		REQUIRE(int_merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(int_merger.GetEffectiveMode() == AdaptiveFilterMode::EXACT_IN_SET);
		REQUIRE_FALSE(int_merger.IsStringKey());
		REQUIRE(int_merger.GetExactIntKeys() == vector<int64_t> {10, 20, 30, 50});
		REQUIRE(int_merger.GetTotalDistinctCount() == 4ULL);
		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE(int_merger.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 10);
		REQUIRE(bmax == 50);

		// String keys with supports_min_max = false.
		AdaptiveRuntimeFilterMerger str_merger(2, 256, 8, 10000, false);
		AdaptiveFilterContribution s0;
		s0.producer_partition = 0;
		s0.empty = false;
		s0.is_string_key = true;
		s0.exact_string_keys = {"charlie", "alpha"};
		str_merger.SubmitWorkerContribution(s0);

		AdaptiveFilterContribution s1;
		s1.producer_partition = 1;
		s1.empty = false;
		s1.is_string_key = true;
		s1.exact_string_keys = {"alpha", "bravo"};
		str_merger.SubmitWorkerContribution(s1);

		REQUIRE(str_merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(str_merger.GetEffectiveMode() == AdaptiveFilterMode::EXACT_IN_SET);
		REQUIRE(str_merger.IsStringKey());
		REQUIRE(str_merger.GetExactStringKeys() == vector<string> {"alpha", "bravo", "charlie"});
		REQUIRE_FALSE(str_merger.GetMinMaxBounds(bmin, bmax));
	}

	SECTION("Automatic EXACT_IN_SET -> SPLIT_BLOCK_BLOOM promotion and heterogeneous Worker merge") {
		// 1. Two EXACT_IN_SET producers whose combined distinct keys exceed in_set_limit = 6.
		AdaptiveRuntimeFilterMerger promo_merger(2, 256, 6, 10000, true);
		AdaptiveFilterContribution p0;
		p0.producer_partition = 0;
		p0.empty = false;
		p0.has_bounds = true;
		p0.min_val = 1;
		p0.max_val = 5;
		p0.exact_int_keys = {1, 2, 3, 4, 5};
		promo_merger.SubmitWorkerContribution(p0);

		AdaptiveFilterContribution p1;
		p1.producer_partition = 1;
		p1.empty = false;
		p1.has_bounds = true;
		p1.min_val = 6;
		p1.max_val = 10;
		p1.exact_int_keys = {6, 7, 8, 9, 10};
		promo_merger.SubmitWorkerContribution(p1);

		REQUIRE(promo_merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(promo_merger.GetEffectiveMode() == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		REQUIRE(promo_merger.GetExactIntKeys().empty());
		SplitBlockBloomFilter decoded_promo;
		REQUIRE(SplitBlockBloomFilter::DeserializeBytes(promo_merger.GetBloomBytes(), decoded_promo));
		for (int64_t k = 1; k <= 10; k++) {
			REQUIRE(decoded_promo.TestHash64(RuntimeFilterHashInt64(k)));
		}
		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE(promo_merger.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 1);
		REQUIRE(bmax == 10);

		// 2. Heterogeneous merge: Worker 0 sends EXACT_IN_SET, Worker 1 sends SplitBlockBloomFilter, Worker 2 is empty.
		SplitBlockBloomFilter w1_bloom;
		w1_bloom.Initialize(256);
		for (int64_t k = 1000; k < 1200; k++) {
			w1_bloom.InsertHash64(RuntimeFilterHashInt64(k));
		}

		AdaptiveRuntimeFilterMerger hetero(3, 256, 1024, 500000, true);
		AdaptiveFilterContribution h0;
		h0.producer_partition = 0;
		h0.empty = false;
		h0.has_bounds = true;
		h0.min_val = 5;
		h0.max_val = 15;
		h0.exact_int_keys = {5, 10, 15};
		hetero.SubmitWorkerContribution(h0);

		AdaptiveFilterContribution h1;
		h1.producer_partition = 1;
		h1.empty = false;
		h1.has_bounds = true;
		h1.min_val = 1000;
		h1.max_val = 1199;
		h1.distinct_count = 200;
		h1.bloom_bytes = w1_bloom.SerializeBytes();
		hetero.SubmitWorkerContribution(h1);

		AdaptiveFilterContribution h2;
		h2.producer_partition = 2;
		h2.empty = true;
		hetero.SubmitWorkerContribution(h2);

		REQUIRE(hetero.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(hetero.GetEffectiveMode() == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		SplitBlockBloomFilter merged_hetero;
		REQUIRE(SplitBlockBloomFilter::DeserializeBytes(hetero.GetBloomBytes(), merged_hetero));
		REQUIRE(merged_hetero.TestHash64(RuntimeFilterHashInt64(5)));
		REQUIRE(merged_hetero.TestHash64(RuntimeFilterHashInt64(10)));
		REQUIRE(merged_hetero.TestHash64(RuntimeFilterHashInt64(15)));
		for (int64_t k = 1000; k < 1200; k++) {
			REQUIRE(merged_hetero.TestHash64(RuntimeFilterHashInt64(k)));
		}
		REQUIRE(hetero.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 5);
		REQUIRE(bmax == 1199);

		// 3. String automatic promotion from EXACT_IN_SET -> SPLIT_BLOCK_BLOOM.
		AdaptiveRuntimeFilterMerger str_promo(2, 256, 3, 10000, false);
		AdaptiveFilterContribution sp0;
		sp0.producer_partition = 0;
		sp0.empty = false;
		sp0.is_string_key = true;
		sp0.exact_string_keys = {"k0", "k1"};
		str_promo.SubmitWorkerContribution(sp0);

		AdaptiveFilterContribution sp1;
		sp1.producer_partition = 1;
		sp1.empty = false;
		sp1.is_string_key = true;
		sp1.exact_string_keys = {"k2", "k3"};
		str_promo.SubmitWorkerContribution(sp1);

		REQUIRE(str_promo.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(str_promo.GetEffectiveMode() == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		SplitBlockBloomFilter decoded_str_bloom;
		REQUIRE(SplitBlockBloomFilter::DeserializeBytes(str_promo.GetBloomBytes(), decoded_str_bloom));
		for (const string &s : vector<string> {"k0", "k1", "k2", "k3"}) {
			REQUIRE(decoded_str_bloom.TestHash64(RuntimeFilterHashBytes(s.data(), s.size())));
		}
	}

	SECTION("Saturation gracefully degrades to PUBLISHED MIN_MAX when bounds are complete, or DISABLED for VARCHAR") {
		// 1. Explicit saturation waits for remaining producers so global [min, max] is complete.
		auto gate = make_shared_ptr<ExternalInputGate>();
		AdaptiveRuntimeFilterMerger sat_merger(2, 256, 16, 1000, true, gate);

		AdaptiveFilterContribution w0;
		w0.producer_partition = 0;
		w0.empty = false;
		w0.has_bounds = true;
		w0.min_val = 100;
		w0.max_val = 500;
		w0.distinct_count = 2000;
		w0.saturated = true;
		sat_merger.SubmitWorkerContribution(w0);
		REQUIRE(sat_merger.GetState() == FilterPublishState::NOT_READY);
		REQUIRE(gate->IsPending());

		AdaptiveFilterContribution w1;
		w1.producer_partition = 1;
		w1.empty = false;
		w1.has_bounds = true;
		w1.min_val = 50;
		w1.max_val = 900;
		w1.exact_int_keys = {50, 900};
		sat_merger.SubmitWorkerContribution(w1);

		REQUIRE(sat_merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(sat_merger.GetEffectiveMode() == AdaptiveFilterMode::MIN_MAX);
		REQUIRE(gate->IsCompleted());
		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE(sat_merger.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 50);
		REQUIRE(bmax == 900);
		REQUIRE(sat_merger.GetBloomBytes().empty());

		// 2. High Bloom fill ratio (> 0.85) degrades to PUBLISHED MIN_MAX.
		SplitBlockBloomFilter stuffed;
		stuffed.Initialize(64);
		for (int64_t k = 0; k < 20000; k++) {
			stuffed.InsertHash64(RuntimeFilterHashInt64(k));
		}
		REQUIRE(stuffed.EstimatedFillRatio() > AdaptiveRuntimeFilterMerger::MAX_BLOOM_FILL_RATIO);

		AdaptiveRuntimeFilterMerger fill_merger(1, 64, 16, 500000, true);
		AdaptiveFilterContribution fc;
		fc.producer_partition = 0;
		fc.empty = false;
		fc.has_bounds = true;
		fc.min_val = 0;
		fc.max_val = 19999;
		fc.distinct_count = 20000;
		fc.bloom_bytes = stuffed.SerializeBytes();
		fill_merger.SubmitWorkerContribution(fc);
		REQUIRE(fill_merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(fill_merger.GetEffectiveMode() == AdaptiveFilterMode::MIN_MAX);
		REQUIRE(fill_merger.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 0);
		REQUIRE(bmax == 19999);

		// 3. Saturated VARCHAR (supports_min_max = false) transitions IMMEDIATELY to DISABLED.
		auto str_gate = make_shared_ptr<ExternalInputGate>();
		AdaptiveRuntimeFilterMerger str_sat(2, 256, 16, 1000, false, str_gate);
		AdaptiveFilterContribution sw0;
		sw0.producer_partition = 0;
		sw0.empty = false;
		sw0.is_string_key = true;
		sw0.saturated = true;
		str_sat.SubmitWorkerContribution(sw0);
		REQUIRE(str_sat.GetState() == FilterPublishState::DISABLED);
		REQUIRE(str_sat.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);
		REQUIRE(str_gate->IsCompleted());

		// Late producer submission stays DISABLED cleanly.
		AdaptiveFilterContribution sw1;
		sw1.producer_partition = 1;
		sw1.empty = false;
		sw1.is_string_key = true;
		sw1.exact_string_keys = {"late"};
		REQUIRE_NOTHROW(str_sat.SubmitWorkerContribution(sw1));
		REQUIRE(str_sat.GetState() == FilterPublishState::DISABLED);
	}

	SECTION("Disable, Cancel, and concurrent multi-producer submissions") {
		auto dis_gate = make_shared_ptr<ExternalInputGate>();
		AdaptiveRuntimeFilterMerger dis_merger(2, 256, 16, 1000, true, dis_gate);
		dis_merger.Disable();
		REQUIRE(dis_merger.GetState() == FilterPublishState::DISABLED);
		REQUIRE(dis_merger.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);
		REQUIRE(dis_gate->IsCompleted());
		dis_merger.Disable(); // Idempotent.

		auto can_gate = make_shared_ptr<ExternalInputGate>();
		AdaptiveRuntimeFilterMerger can_merger(2, 256, 16, 1000, true, can_gate);
		can_merger.Cancel();
		REQUIRE(can_merger.GetState() == FilterPublishState::DISABLED);
		REQUIRE(can_gate->IsCancelled());

		constexpr uint32_t PRODUCERS = 4;
		auto conc_gate = make_shared_ptr<ExternalInputGate>();
		AdaptiveRuntimeFilterMerger conc_merger(PRODUCERS, 256, 8, 50000, true, conc_gate);
		TestBarrier barrier(PRODUCERS);
		vector<std::thread> threads;
		threads.reserve(PRODUCERS);
		for (uint32_t p = 0; p < PRODUCERS; p++) {
			threads.emplace_back([&, p]() {
				barrier.ArriveAndWait();
				AdaptiveFilterContribution c;
				c.producer_partition = p;
				c.empty = false;
				c.has_bounds = true;
				c.min_val = static_cast<int64_t>(p * 100);
				c.max_val = static_cast<int64_t>(p * 100 + 9);
				for (int64_t i = 0; i < 10; i++) {
					c.exact_int_keys.push_back(static_cast<int64_t>(p * 100 + i));
				}
				conc_merger.SubmitWorkerContribution(c);
			});
		}
		for (auto &t : threads) {
			t.join();
		}
		REQUIRE(conc_merger.GetState() == FilterPublishState::PUBLISHED);
		REQUIRE(conc_merger.GetEffectiveMode() == AdaptiveFilterMode::SPLIT_BLOCK_BLOOM);
		REQUIRE(conc_merger.GetReceivedProducers() == PRODUCERS);
		REQUIRE(conc_gate->IsCompleted());
		int64_t bmin = 0;
		int64_t bmax = 0;
		REQUIRE(conc_merger.GetMinMaxBounds(bmin, bmax));
		REQUIRE(bmin == 0);
		REQUIRE(bmax == 309);
		SplitBlockBloomFilter conc_bloom;
		REQUIRE(SplitBlockBloomFilter::DeserializeBytes(conc_merger.GetBloomBytes(), conc_bloom));
		for (uint32_t p = 0; p < PRODUCERS; p++) {
			for (int64_t i = 0; i < 10; i++) {
				REQUIRE(conc_bloom.TestHash64(RuntimeFilterHashInt64(static_cast<int64_t>(p * 100 + i))));
			}
		}
	}

	SECTION(
	    "C-1-3 fail-open: {empty=true, saturated=true} -> DISABLED and mixed bounds-only + exact/Bloom -> MIN_MAX") {
		// 1. {empty=true, saturated=true} MUST publish DISABLED (never COMPLETE_EMPTY!), regardless of
		// supports_min_max.
		for (bool supports_mm : {true, false}) {
			auto gate = make_shared_ptr<ExternalInputGate>();
			AdaptiveRuntimeFilterMerger merger(1, 256, 16, 1000, supports_mm, gate);
			AdaptiveFilterContribution c;
			c.producer_partition = 0;
			c.empty = true;
			c.saturated = true;
			merger.SubmitWorkerContribution(c);
			REQUIRE(merger.GetState() == FilterPublishState::DISABLED);
			REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);
			REQUIRE(gate->IsCompleted());
		}

		// 2. Multi-producer: producer 0 sends {empty=true, saturated=true}, producer 1 sends valid keys -> DISABLED.
		{
			auto gate = make_shared_ptr<ExternalInputGate>();
			AdaptiveRuntimeFilterMerger merger(2, 256, 16, 1000, true, gate);
			AdaptiveFilterContribution c0;
			c0.producer_partition = 0;
			c0.empty = true;
			c0.saturated = true;
			merger.SubmitWorkerContribution(c0);
			REQUIRE(merger.GetState() == FilterPublishState::DISABLED);
			REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);
			REQUIRE(gate->IsCompleted());

			AdaptiveFilterContribution c1;
			c1.producer_partition = 1;
			c1.empty = false;
			c1.has_bounds = true;
			c1.min_val = 1;
			c1.max_val = 10;
			c1.exact_int_keys = {1, 5, 10};
			REQUIRE_NOTHROW(merger.SubmitWorkerContribution(c1));
			REQUIRE(merger.GetState() == FilterPublishState::DISABLED);
			REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);
		}

		// 3. Mixed bounds-only producer + EXACT_IN_SET producer (both submission orders) MUST degrade safely to
		//    MIN_MAX covering the union of bounds instead of dropping the bounds-only producer's keys.
		for (bool bounds_first : {true, false}) {
			AdaptiveRuntimeFilterMerger merger(2, 256, 16, 1000, true);
			AdaptiveFilterContribution bounds_only;
			bounds_only.producer_partition = bounds_first ? 0U : 1U;
			bounds_only.empty = false;
			bounds_only.has_bounds = true;
			bounds_only.min_val = 1;
			bounds_only.max_val = 50;

			AdaptiveFilterContribution exact_peer;
			exact_peer.producer_partition = bounds_first ? 1U : 0U;
			exact_peer.empty = false;
			exact_peer.has_bounds = true;
			exact_peer.min_val = 100;
			exact_peer.max_val = 200;
			exact_peer.exact_int_keys = {100, 150, 200};

			if (bounds_first) {
				merger.SubmitWorkerContribution(bounds_only);
				merger.SubmitWorkerContribution(exact_peer);
			} else {
				merger.SubmitWorkerContribution(exact_peer);
				merger.SubmitWorkerContribution(bounds_only);
			}

			REQUIRE(merger.GetState() == FilterPublishState::PUBLISHED);
			REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::MIN_MAX);
			REQUIRE(merger.GetExactIntKeys().empty());
			int64_t bmin = 0;
			int64_t bmax = 0;
			REQUIRE(merger.GetMinMaxBounds(bmin, bmax));
			REQUIRE(bmin == 1);
			REQUIRE(bmax == 200);
		}

		// 4. Mixed SplitBlockBloomFilter producer + bounds-only producer degrades safely to MIN_MAX.
		{
			SplitBlockBloomFilter bf;
			bf.Initialize(256);
			bf.InsertHash64(RuntimeFilterHashInt64(100));
			AdaptiveRuntimeFilterMerger merger(2, 256, 16, 1000, true);

			AdaptiveFilterContribution bloom_peer;
			bloom_peer.producer_partition = 0;
			bloom_peer.empty = false;
			bloom_peer.has_bounds = true;
			bloom_peer.min_val = 100;
			bloom_peer.max_val = 120;
			bloom_peer.distinct_count = 1;
			bloom_peer.bloom_bytes = bf.SerializeBytes();

			AdaptiveFilterContribution bounds_only;
			bounds_only.producer_partition = 1;
			bounds_only.empty = false;
			bounds_only.has_bounds = true;
			bounds_only.min_val = 10;
			bounds_only.max_val = 30;

			merger.SubmitWorkerContribution(bloom_peer);
			merger.SubmitWorkerContribution(bounds_only);
			REQUIRE(merger.GetState() == FilterPublishState::PUBLISHED);
			REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::MIN_MAX);
			REQUIRE(merger.GetBloomBytes().empty());
			int64_t bmin = 0;
			int64_t bmax = 0;
			REQUIRE(merger.GetMinMaxBounds(bmin, bmax));
			REQUIRE(bmin == 10);
			REQUIRE(bmax == 120);
		}

		// 5. Bounds-only with supports_min_max=false and non-empty without bounds/keys/Bloom -> DISABLED.
		{
			AdaptiveRuntimeFilterMerger no_mm_merger(1, 256, 16, 1000, false);
			AdaptiveFilterContribution bounds_only;
			bounds_only.producer_partition = 0;
			bounds_only.empty = false;
			bounds_only.has_bounds = true;
			bounds_only.min_val = 1;
			bounds_only.max_val = 10;
			no_mm_merger.SubmitWorkerContribution(bounds_only);
			REQUIRE(no_mm_merger.GetState() == FilterPublishState::DISABLED);
			REQUIRE(no_mm_merger.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);

			AdaptiveRuntimeFilterMerger empty_payload_merger(2, 256, 16, 1000, true);
			AdaptiveFilterContribution missing_all;
			missing_all.producer_partition = 0;
			missing_all.empty = false;
			missing_all.has_bounds = false;
			empty_payload_merger.SubmitWorkerContribution(missing_all);
			REQUIRE(empty_payload_merger.GetState() == FilterPublishState::DISABLED);
			REQUIRE(empty_payload_merger.GetEffectiveMode() == AdaptiveFilterMode::DISABLED);
		}

		// 6. Saturated with valid bounds + genuinely empty peer ({empty=true, saturated=false}) -> MIN_MAX.
		{
			AdaptiveRuntimeFilterMerger merger(2, 256, 16, 1000, true);
			AdaptiveFilterContribution sat;
			sat.producer_partition = 0;
			sat.empty = false;
			sat.has_bounds = true;
			sat.min_val = 100;
			sat.max_val = 500;
			sat.saturated = true;
			merger.SubmitWorkerContribution(sat);
			REQUIRE(merger.GetState() == FilterPublishState::NOT_READY);

			AdaptiveFilterContribution empty_peer;
			empty_peer.producer_partition = 1;
			empty_peer.empty = true;
			empty_peer.saturated = false;
			merger.SubmitWorkerContribution(empty_peer);
			REQUIRE(merger.GetState() == FilterPublishState::PUBLISHED);
			REQUIRE(merger.GetEffectiveMode() == AdaptiveFilterMode::MIN_MAX);
			int64_t bmin = 0;
			int64_t bmax = 0;
			REQUIRE(merger.GetMinMaxBounds(bmin, bmax));
			REQUIRE(bmin == 100);
			REQUIRE(bmax == 500);
		}
	}
}
