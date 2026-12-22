#include "catch.hpp"

#include "duckskein/filter/runtime_filter.hpp"
#include "duckskein/optimizer/distributed_optimizer.hpp"
#include "duckskein/provider/parallel_writer.hpp"
#include "duckskein/provider/split_planner.hpp"
#include "duckskein/provider/write_coordinator.hpp"

#include "duckdb/catalog/duck_catalog.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/constants.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/process_util.hpp"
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
#include <filesystem>
#include <fstream>
#include <future>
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

//===--------------------------------------------------------------------===//
// Deep Review Hardening Regressions (M3-1, M3-2, M3-8..M3-22)
//===--------------------------------------------------------------------===//

namespace {

struct ScopedProviderTempDir {
	std::filesystem::path dir;

	explicit ScopedProviderTempDir(const string &prefix) {
		static std::atomic<uint64_t> seq {0};
		const uint64_t id = seq.fetch_add(1) + 1;
		dir = std::filesystem::temp_directory_path() /
		      (prefix + "_" + std::to_string(ProcessUtil::CurrentProcessId()) + "_" + std::to_string(id));
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
		std::filesystem::create_directories(dir);
	}

	~ScopedProviderTempDir() {
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
	}

	ScopedProviderTempDir(const ScopedProviderTempDir &) = delete;
	ScopedProviderTempDir &operator=(const ScopedProviderTempDir &) = delete;
};

void WriteRawFile(const std::filesystem::path &path, const string &content) {
	std::filesystem::create_directories(path.parent_path());
	std::ofstream out(path, std::ios::binary | std::ios::trunc);
	REQUIRE(out.good());
	out.write(content.data(), static_cast<std::streamsize>(content.size()));
	out.close();
}

TaskWriteManifest MakeSignedManifestForTest(const string &req_id, uint32_t worker_pos, const string &staging_ns,
                                            vector<WrittenFileEntry> entries) {
	TaskWriteManifest manifest;
	manifest.write_request_id = req_id;
	manifest.worker_position = worker_pos;
	manifest.staging_namespace = staging_ns;
	for (const auto &e : entries) {
		manifest.total_rows += e.row_count;
		manifest.total_bytes += e.byte_size;
	}
	manifest.entries = std::move(entries);
	manifest.content_id = ComputeTaskManifestContentId(manifest);
	return manifest;
}

class ReadFailLocalFileSystem : public LocalFileSystem {
public:
	explicit ReadFailLocalFileSystem(string prefix_p) : prefix(std::move(prefix_p)) {
	}

	bool CanHandleFile(const string &fpath) override {
		return StringUtil::StartsWith(fpath, prefix);
	}

	string GetName() const override {
		return "ReadFailLocalFileSystem";
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
	                                optional_ptr<FileOpener> opener = nullptr) override {
		if (fail_reads.load() && flags.OpenForReading() && !flags.OpenForWriting()) {
			throw IOException("Injected post-finalize read failure on '%s'", path);
		}
		return LocalFileSystem::OpenFile(path, flags, opener);
	}

	string prefix;
	std::atomic<bool> fail_reads {true};
};

class MoveFailLocalFileSystem : public LocalFileSystem {
public:
	std::function<void(const string &source, const string &target)> on_move;

	void MoveFile(const string &source, const string &target, optional_ptr<FileOpener> opener = nullptr) override {
		if (on_move) {
			on_move(source, target);
		}
		LocalFileSystem::MoveFile(source, target, opener);
	}
};

} // namespace

TEST_CASE("Deep review hardening: optimizer overflow/clamp, filter key types, split planner, and write coordinator",
          "[duckskein][optimizer][filter][provider][hardening]") {
	SECTION("M3-1: ChooseAggregateStrategy has zero std::clamp UB when input_rows < worker_count") {
		// Previously std::clamp(..., 1.0, min(g, n_per_worker)) had hi < lo whenever n_per_worker < 1.0 and g > 1.
		REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 2, 2, 32, 8) ==
		        AggregateStrategy::SINGLE_STAGE);
		REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(false, true, 3, 3, 64, 16) ==
		        AggregateStrategy::SINGLE_STAGE);
		REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 1, 1, 32, 4) ==
		        AggregateStrategy::SINGLE_STAGE);
		REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 4, 4, 32, 4) ==
		        AggregateStrategy::SINGLE_STAGE);
		REQUIRE(DistributedOptimizer::ChooseAggregateStrategy(true, true, 5, 5, 32, 4) ==
		        AggregateStrategy::SINGLE_STAGE);
	}

	SECTION("M3-2: SelectCohortWidth and Plan avoid uint64 overflow and zero wraparound") {
		const uint64_t umax = std::numeric_limits<uint64_t>::max();
		const uint64_t expected_q = umax / 4ULL + (umax % 4ULL != 0ULL ? 1ULL : 0ULL);
		const uint64_t expected_h = umax / 2ULL + (umax % 2ULL != 0ULL ? 1ULL : 0ULL);
		REQUIRE(DistributedOptimizer::SelectCohortWidth(umax, 1ULL) == 1ULL);
		REQUIRE(DistributedOptimizer::SelectCohortWidth(umax, 250001ULL) == expected_q);
		REQUIRE(DistributedOptimizer::SelectCohortWidth(umax - 3ULL, 250001ULL) == (umax - 3ULL) / 4ULL);
		REQUIRE(DistributedOptimizer::SelectCohortWidth(umax - 1ULL, 250001ULL) == (umax - 1ULL) / 4ULL + 1ULL);
		// Verify w_half branch without overflow on large worker count.
		const uint64_t large_w = (1ULL << 62) + 3ULL;
		const uint64_t large_q = large_w / 4ULL + 1ULL;
		const uint64_t large_h = large_w / 2ULL + 1ULL;
		REQUIRE(DistributedOptimizer::SelectCohortWidth(large_w, 250001ULL) == large_q);
		REQUIRE(expected_h > expected_q);
		REQUIRE(large_h > large_q);

		// Saturating multiplication for estimated_input_rows * 32 and cohort_width * effective_ppw.
		DistributedPlanRequest req;
		req.settings.execution = ExecutionMode::FORCE;
		req.available_workers = (1ULL << 62);
		req.settings.partitions_per_worker = 16ULL;
		req.estimated_input_rows = umax / 8ULL; // rows * 32 would overflow without saturation.
		req.estimated_input_bytes = 0ULL;
		const auto dec = DistributedOptimizer::Plan(req);
		REQUIRE(dec.decision == PlacementDecision::REMOTE);
		REQUIRE(dec.cohort_width > 0ULL);
		REQUIRE(dec.partition_count == umax);
	}

	SECTION("M3-8: AdaptiveRuntimeFilterMerger strictly rejects mixed int and string key types") {
		AdaptiveRuntimeFilterMerger single_err_merger(2, 256, 16, 10000, false);

		// Single contribution: is_string_key = true with exact_int_keys.
		AdaptiveFilterContribution bad_str_flag;
		bad_str_flag.producer_partition = 0;
		bad_str_flag.empty = false;
		bad_str_flag.is_string_key = true;
		bad_str_flag.exact_int_keys = {1, 2};
		REQUIRE_THROWS_WITH(single_err_merger.SubmitWorkerContribution(bad_str_flag),
		                    Catch::Matchers::Contains("MIXED_RUNTIME_FILTER_KEY_TYPE"));

		// Single contribution: is_string_key = false with exact_string_keys.
		AdaptiveFilterContribution bad_int_flag;
		bad_int_flag.producer_partition = 0;
		bad_int_flag.empty = false;
		bad_int_flag.is_string_key = false;
		bad_int_flag.exact_string_keys = {"alpha"};
		REQUIRE_THROWS_WITH(single_err_merger.SubmitWorkerContribution(bad_int_flag),
		                    Catch::Matchers::Contains("MIXED_RUNTIME_FILTER_KEY_TYPE"));

		// Cross-producer: int first, then string -> rejected without poisoning producer slot.
		{
			AdaptiveRuntimeFilterMerger m(2, 256, 16, 10000, true);
			AdaptiveFilterContribution p0;
			p0.producer_partition = 0;
			p0.empty = false;
			p0.is_string_key = false;
			p0.exact_int_keys = {10, 20};
			m.SubmitWorkerContribution(p0);

			AdaptiveFilterContribution p1_bad;
			p1_bad.producer_partition = 1;
			p1_bad.empty = false;
			p1_bad.is_string_key = true;
			p1_bad.exact_string_keys = {"oops"};
			REQUIRE_THROWS_WITH(m.SubmitWorkerContribution(p1_bad),
			                    Catch::Matchers::Contains("MIXED_RUNTIME_FILTER_KEY_TYPE"));
			REQUIRE(m.GetReceivedProducers() == 1U);

			AdaptiveFilterContribution p1_ok;
			p1_ok.producer_partition = 1;
			p1_ok.empty = false;
			p1_ok.is_string_key = false;
			p1_ok.exact_int_keys = {30};
			m.SubmitWorkerContribution(p1_ok);
			REQUIRE(m.GetState() == FilterPublishState::PUBLISHED);
			REQUIRE(m.GetEffectiveMode() == AdaptiveFilterMode::EXACT_IN_SET);
			REQUIRE_FALSE(m.IsStringKey());
			REQUIRE(m.GetExactIntKeys() == vector<int64_t> {10, 20, 30});
		}

		// Cross-producer: string first, then int -> rejected; default empty peer is still accepted cleanly.
		{
			AdaptiveRuntimeFilterMerger m(2, 256, 16, 10000, false);
			AdaptiveFilterContribution s0;
			s0.producer_partition = 0;
			s0.empty = false;
			s0.is_string_key = true;
			s0.exact_string_keys = {"a", "b"};
			m.SubmitWorkerContribution(s0);

			AdaptiveFilterContribution int_peer;
			int_peer.producer_partition = 1;
			int_peer.empty = false;
			int_peer.is_string_key = false;
			int_peer.exact_int_keys = {42};
			REQUIRE_THROWS_WITH(m.SubmitWorkerContribution(int_peer),
			                    Catch::Matchers::Contains("MIXED_RUNTIME_FILTER_KEY_TYPE"));

			AdaptiveFilterContribution empty_peer;
			empty_peer.producer_partition = 1;
			empty_peer.empty = true;
			m.SubmitWorkerContribution(empty_peer);
			REQUIRE(m.GetState() == FilterPublishState::PUBLISHED);
			REQUIRE(m.GetEffectiveMode() == AdaptiveFilterMode::EXACT_IN_SET);
			REQUIRE(m.IsStringKey());
			REQUIRE(m.GetExactStringKeys() == vector<string> {"a", "b"});
		}
	}

	SECTION("M3-9 & M3-10: SplitPlanner 128-bit prefix cuts, saturating byte sums, and row_group_count limits") {
		const uint64_t half_u64 = (1ULL << 63);
		const uint64_t umax = std::numeric_limits<uint64_t>::max();

		// M3-9: Two 2^63-byte files across 2 workers must split 1/1 (not wrap prefix sum to 0 and dump all on w=1).
		{
			vector<FileSplitSpec> huge_files = {
			    {"s3://b/h0.parquet", half_u64, 1, false, 0, 0},
			    {"s3://b/h1.parquet", half_u64, 1, false, 0, 0},
			};
			auto assigns = SplitPlanner::AssignOrderPreserving(huge_files, 2);
			REQUIRE(assigns[0].entries.size() == 1);
			REQUIRE(assigns[1].entries.size() == 1);
			REQUIRE(assigns[0].estimated_bytes == half_u64);
			REQUIRE(assigns[1].estimated_bytes == half_u64);

			// Three huge files across 2 workers saturate estimated_bytes to UINT64_MAX instead of wrapping.
			vector<FileSplitSpec> three_huge = {
			    {"s3://b/a.parquet", umax / 2ULL + 100ULL, 1, false, 0, 0},
			    {"s3://b/b.parquet", umax / 2ULL + 100ULL, 1, false, 0, 0},
			    {"s3://b/c.parquet", umax / 2ULL + 100ULL, 1, false, 0, 0},
			};
			auto assigns3 = SplitPlanner::AssignOrderPreserving(three_huge, 2);
			REQUIRE(assigns3[0].entries.size() >= 1);
			REQUIRE(assigns3[1].entries.size() >= 1);
			REQUIRE((assigns3[0].estimated_bytes == umax || assigns3[1].estimated_bytes == umax));
		}

		// M3-9: >1024 compact filename range path with overflowing sum saturates cleanly and balances across workers.
		{
			vector<FileSplitSpec> many_huge;
			many_huge.reserve(FILENAME_RANGE_THRESHOLD + 4);
			for (idx_t i = 0; i < FILENAME_RANGE_THRESHOLD + 4; i++) {
				many_huge.push_back({StringUtil::Format("s3://b/f-%04llu.parquet", i), umax / 20ULL, 1, false, 0, 0});
			}
			auto assigns = SplitPlanner::AssignOrderPreserving(many_huge, 4);
			for (uint32_t w = 0; w < 4; w++) {
				REQUIRE(assigns[w].entries.size() > 200);
				REQUIRE(assigns[w].estimated_bytes == umax);
				REQUIRE(assigns[w].compact_ranges.size() == 1);
				REQUIRE(assigns[w].compact_ranges[0].total_bytes == umax);
			}
		}

		// M3-9: Clustered co-split saturates group weight and estimated_bytes without wraparound.
		{
			vector<FileSplitSpec> left_huge = {
			    {"s3://l/0.parquet", half_u64, 1, true, 0, 49},
			    {"s3://l/1.parquet", half_u64, 1, true, 50, 99},
			    {"s3://l/2.parquet", half_u64, 1, true, 100, 199},
			};
			vector<FileSplitSpec> right_huge = {
			    {"s3://r/0.parquet", half_u64, 1, true, 0, 99},
			    {"s3://r/1.parquet", half_u64, 1, true, 100, 199},
			};
			auto co = SplitPlanner::AssignClusteredCoSplits(left_huge, right_huge, 2);
			REQUIRE(co.first[0].entries.size() + co.first[1].entries.size() == 3);
			REQUIRE((co.first[0].estimated_bytes == umax || co.first[1].estimated_bytes == umax));
		}

		// M3-10: Invalid row_group_count (INVALID_INDEX and > MAX_SPLIT_ROW_GROUPS_PER_FILE) rejected everywhere.
		{
			vector<FileSplitSpec> invalid_idx_spec = {
			    {"s3://b/bad1.parquet", 1000, DConstants::INVALID_INDEX, true, 0, 10}};
			vector<FileSplitSpec> over_cap_spec = {
			    {"s3://b/bad2.parquet", 1000, MAX_SPLIT_ROW_GROUPS_PER_FILE + 1ULL, true, 0, 10}};
			vector<FileSplitSpec> ok_spec = {{"s3://b/ok.parquet", 1000, 2, true, 0, 10}};

			REQUIRE_THROWS_WITH(SplitPlanner::AssignOrderPreserving(invalid_idx_spec, 2),
			                    Catch::Matchers::Contains("INVALID_ROW_GROUP_COUNT"));
			REQUIRE_THROWS_WITH(SplitPlanner::AssignOrderPreserving(over_cap_spec, 2),
			                    Catch::Matchers::Contains("INVALID_ROW_GROUP_COUNT"));
			REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(invalid_idx_spec, ok_spec));
			REQUIRE_FALSE(SplitPlanner::CanCoSplitClustered(ok_spec, over_cap_spec));
			REQUIRE_THROWS_WITH(SplitPlanner::AssignClusteredCoSplits(invalid_idx_spec, ok_spec, 2),
			                    Catch::Matchers::Contains("INVALID_ROW_GROUP_COUNT"));
			REQUIRE_THROWS_WITH(SplitPlanner::AssignClusteredCoSplits(ok_spec, over_cap_spec, 2),
			                    Catch::Matchers::Contains("INVALID_ROW_GROUP_COUNT"));
		}
	}

	SECTION("M3-11: WriteCoordinator::SanitizeErrorMessage closes JSON-quoted, escaped-quote, and URL userinfo leaks") {
		// (a) JSON-quoted and single-quoted keys (including multiline pretty JSON and unquoted JSON values).
		const string json_raw = "{\"aws_secret_access_key\": \"AKIA_LEAK_999\", \"token\" : \"tok_json_1\", "
		                        "\"password\":\n  \"multiline_pw_2\", 'api_key': 'sq_api_3', \"session_token\":987654, "
		                        "\"token_expired\": \"safe_flag\"}";
		const string json_san = WriteCoordinator::SanitizeErrorMessage(json_raw);
		REQUIRE(json_san.find("AKIA_LEAK_999") == string::npos);
		REQUIRE(json_san.find("tok_json_1") == string::npos);
		REQUIRE(json_san.find("multiline_pw_2") == string::npos);
		REQUIRE(json_san.find("sq_api_3") == string::npos);
		REQUIRE(json_san.find("987654") == string::npos);
		REQUIRE(json_san.find("\"token_expired\": \"safe_flag\"") != string::npos);

		// (b) Escaped quotes and escaped backslashes inside quoted values.
		const string esc_raw =
		    "secret=\"abc\\\"def_leaked\" tail1; {\"password\": \"p\\\"w\\\\\\\"still_secret\\\\\"} tail2; "
		    "token='it\\'s_still_secret' tail3; secret=\"unterminated\\";
		const string esc_san = WriteCoordinator::SanitizeErrorMessage(esc_raw);
		REQUIRE(esc_san.find("def_leaked") == string::npos);
		REQUIRE(esc_san.find("still_secret") == string::npos);
		REQUIRE(esc_san.find("unterminated") == string::npos);
		REQUIRE(esc_san.find("tail1") != string::npos);
		REQUIRE(esc_san.find("tail2") != string::npos);
		REQUIRE(esc_san.find("tail3") != string::npos);

		// (c) URL userinfo credentials with and without query strings, '@' inside password, and safe '@' in path.
		const string url_raw = "failed on https://admin:s3cr3t@s3.example.com/bucket/key and "
		                       "s3://AKIA:p@ssword@bucket/obj?X-Amz-Signature=deadbeef and "
		                       "abfss://user:pw@acct.dfs.core.windows.net/fs and "
		                       "https://safe.example.com/users/alice@example.com/profile";
		const string url_san = WriteCoordinator::SanitizeErrorMessage(url_raw);
		REQUIRE(url_san.find("admin:s3cr3t") == string::npos);
		REQUIRE(url_san.find("AKIA") == string::npos);
		REQUIRE(url_san.find("ssword") == string::npos);
		REQUIRE(url_san.find("deadbeef") == string::npos);
		REQUIRE(url_san.find("user:pw") == string::npos);
		REQUIRE(url_san.find("https://[REDACTED]@s3.example.com/bucket/key") != string::npos);
		REQUIRE(url_san.find("s3://[REDACTED]@bucket/obj?[REDACTED]") != string::npos);
		REQUIRE(url_san.find("abfss://[REDACTED]@acct.dfs.core.windows.net/fs") != string::npos);
		REQUIRE(url_san.find("https://safe.example.com/users/alice@example.com/profile") != string::npos);
	}

	SECTION("M3-12, M3-13, M3-14, M3-15: WriteCoordinator monotonicity, prefix probing, UNKNOWN non-pinning, and "
	        "terminal protection") {
		// M3-14: Concurrent RecordWriteOutcome on the same connection keeps sequence strictly monotonic.
		{
			WriteCoordinator coord;
			constexpr idx_t THREADS = 4;
			constexpr idx_t ITERS = 50;
			TestBarrier barrier(THREADS);
			std::atomic<uint64_t> max_seq {0};
			vector<std::thread> workers;
			workers.reserve(THREADS);
			for (idx_t t = 0; t < THREADS; t++) {
				workers.emplace_back([&, t]() {
					barrier.ArriveAndWait();
					for (idx_t k = 0; k < ITERS; k++) {
						WriteOutcomeRecord rec;
						rec.write_request_id = "dsk-wr-seq-" + std::to_string(t) + "-" + std::to_string(k);
						rec.target = "tbl";
						rec.outcome = WriteOutcomeState::COMMITTED;
						rec.terminal = true;
						uint64_t seq = 0;
						coord.RecordWriteOutcome(42, rec, &seq);
						uint64_t cur = max_seq.load();
						while (seq > cur && !max_seq.compare_exchange_weak(cur, seq)) {
						}
					}
				});
			}
			for (auto &w : workers) {
				w.join();
			}
			WriteOutcomeRecord last_rec;
			uint64_t last_seq = 0;
			REQUIRE(coord.GetLastWriteOutcomeWithSeq(42, last_rec, last_seq));
			REQUIRE(last_seq == max_seq.load());
		}

		// M3-15: Non-terminal UNKNOWN with db-name target ("lakehouse") probes child resolvers ("lakehouse.orders")
		// first instead of throwing WRITE_RESOLVER_NOT_FOUND.
		{
			WriteCoordinator coord;
			WriteOutcomeRecord unk;
			unk.write_request_id = "dsk-wr-seam13-1";
			unk.target = "lakehouse";
			unk.outcome = WriteOutcomeState::UNKNOWN;
			unk.terminal = false;
			coord.RecordWriteOutcome(1, unk);

			vector<string> probe_order;
			coord.RegisterResolver("aaa_other.tbl", [&](const string &id) {
				probe_order.push_back("aaa_other.tbl");
				WriteOutcomeRecord r;
				r.write_request_id = id;
				r.outcome = WriteOutcomeState::NOT_COMMITTED;
				r.terminal = true;
				return r;
			});
			coord.RegisterResolver("lakehouse.orders", [&](const string &id) {
				probe_order.push_back("lakehouse.orders");
				WriteOutcomeRecord r;
				r.write_request_id = id;
				r.target = "lakehouse.orders";
				r.outcome = WriteOutcomeState::COMMITTED;
				r.terminal = true;
				return r;
			});

			auto resolved = coord.ResolveWrite("dsk-wr-seam13-1");
			REQUIRE(resolved.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(resolved.terminal);
			REQUIRE(resolved.target == "lakehouse.orders");
			REQUIRE(probe_order == vector<string> {"lakehouse.orders"});
		}

		// M3-12: Probing continues past UNKNOWN to find COMMITTED, and never pins target on non-terminal UNKNOWN.
		{
			WriteCoordinator coord;
			std::atomic<bool> second_committed {false};
			coord.RegisterResolver("a.first", [](const string &id) {
				WriteOutcomeRecord r;
				r.write_request_id = id;
				r.outcome = WriteOutcomeState::UNKNOWN;
				r.terminal = false;
				return r;
			});
			coord.RegisterResolver("b.second", [&](const string &id) {
				WriteOutcomeRecord r;
				r.write_request_id = id;
				if (second_committed.load()) {
					r.outcome = WriteOutcomeState::COMMITTED;
					r.terminal = true;
				} else {
					r.outcome = WriteOutcomeState::NOT_COMMITTED;
					r.terminal = true;
				}
				return r;
			});

			// First probe: a.first returns UNKNOWN, b.second returns NOT_COMMITTED -> returns UNKNOWN without pinning!
			auto first_res = coord.ResolveWrite("dsk-wr-m312-1");
			REQUIRE(first_res.outcome == WriteOutcomeState::UNKNOWN);
			REQUIRE_FALSE(first_res.terminal);

			// Now b.second becomes COMMITTED: next ResolveWrite MUST still probe b.second and return COMMITTED!
			second_committed.store(true);
			auto second_res = coord.ResolveWrite("dsk-wr-m312-1");
			REQUIRE(second_res.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(second_res.terminal);
			REQUIRE(second_res.target == "b.second");
		}

		// M3-13: Terminal record in records_by_request_id is NEVER overwritten by a concurrent UNKNOWN resolution.
		{
			WriteCoordinator coord;
			std::promise<void> in_resolver;
			std::promise<void> allow_finish;
			auto in_resolver_fut = in_resolver.get_future();
			auto allow_finish_fut = allow_finish.get_future();

			coord.RegisterResolver("slow.tbl", [&](const string &id) {
				in_resolver.set_value();
				allow_finish_fut.wait();
				WriteOutcomeRecord r;
				r.write_request_id = id;
				r.outcome = WriteOutcomeState::UNKNOWN;
				r.terminal = false;
				return r;
			});

			WriteOutcomeRecord slow_res;
			std::thread resolver_t([&]() { slow_res = coord.ResolveWrite("dsk-wr-m313-race"); });
			in_resolver_fut.wait();

			WriteOutcomeRecord terminal_rec;
			terminal_rec.write_request_id = "dsk-wr-m313-race";
			terminal_rec.target = "slow.tbl";
			terminal_rec.outcome = WriteOutcomeState::COMMITTED;
			terminal_rec.terminal = true;
			coord.RecordWriteOutcome(7, terminal_rec);

			allow_finish.set_value();
			resolver_t.join();
			REQUIRE(slow_res.outcome == WriteOutcomeState::UNKNOWN);

			// Subsequent ResolveWrite MUST return the terminal COMMITTED record without invoking slow.tbl again.
			auto after_res = coord.ResolveWrite("dsk-wr-m313-race");
			REQUIRE(after_res.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(after_res.terminal);
		}
	}
}

TEST_CASE("Parallel writer deep review hardening regressions (M3-16 through M3-22)",
          "[duckskein][provider][parallel_writer][hardening]") {
	DuckDB db(nullptr);
	Connection con(db);
	if (!db.ExtensionIsLoaded("parquet")) {
		(void)con.Query("LOAD parquet");
	}
	auto &ctx = *con.context;
	auto &fs = FileSystem::GetFileSystem(ctx);
	ScopedProviderTempDir tmp("duckskein_m3_pw_hardening");

	SECTION("M3-16 & M3-19: Strict receipt validation and incomplete-rollback UNKNOWN detection") {
		// 1. Lakehouse: empty, corrupt, wrong-id, or non-COMMITTED receipt is NEVER trusted as COMMITTED;
		//    falls through to authoritative metadata/v*.json when valid manifest exists.
		const string lh_wh = (tmp.dir / "lh_m316").string();
		LakehouseManifestCommitAdapter lh("lakehouse.strict_tbl", lh_wh, 0);

		const vector<std::pair<string, string>> bad_receipts = {
		    {"dsk-wr-empty", ""},
		    {"dsk-wr-braces", "{}"},
		    {"dsk-wr-wrongid", "{\"write_request_id\":\"other\",\"outcome\":\"COMMITTED\"}"},
		    {"dsk-wr-badout", "{\"write_request_id\":\"dsk-wr-badout\",\"outcome\":\"NOT_COMMITTED\"}"},
		    {"dsk-wr-missingout", "{\"write_request_id\":\"dsk-wr-missingout\"}"},
		};
		for (const auto &item : bad_receipts) {
			WriteRawFile(std::filesystem::path(lh_wh) / "metadata" / ("receipt_" + item.first + ".json"), item.second);
			auto rec = lh.LookupOutcome(fs, item.first, "lakehouse.strict_tbl");
			REQUIRE(rec.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(rec.terminal);
		}

		// Commit valid v1, then corrupt its cached receipt -> cold lookup falls through to v1.json -> COMMITTED!
		const string lh_stage = lh.BeginWrite(fs, "dsk-wr-lh-fallthrough", "lakehouse.strict_tbl");
		const string lh_f0 = fs.JoinPath(lh_stage, "part_0_0.parquet");
		WriteRawFile(lh_f0, "lh_body");
		WrittenFileEntry lh_e0 {0, 0, lh_f0, "part_0_0.parquet", 5, 7, ComputeFileSha256Hex(fs, lh_f0)};
		const auto lh_ws =
		    ValidateAndSealWriteSet("dsk-wr-lh-fallthrough", "lakehouse.strict_tbl", lh_stage, 1,
		                            {MakeSignedManifestForTest("dsk-wr-lh-fallthrough", 0, lh_stage, {lh_e0})});
		REQUIRE(lh.Commit(fs, "dsk-wr-lh-fallthrough", "lakehouse.strict_tbl", lh_ws).outcome ==
		        WriteOutcomeState::COMMITTED);
		WriteRawFile(std::filesystem::path(lh_wh) / "metadata" / "receipt_dsk-wr-lh-fallthrough.json", "{corrupt");
		LakehouseManifestCommitAdapter cold_lh("lakehouse.strict_tbl", lh_wh, 0);
		auto recovered = cold_lh.LookupOutcome(fs, "dsk-wr-lh-fallthrough", "lakehouse.strict_tbl");
		REQUIRE(recovered.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(recovered.terminal);

		// 2. Directory adapter: corrupt/mismatched receipts rejected; backup dir without valid receipt -> UNKNOWN!
		const string dir_target = (tmp.dir / "dir_m316_m319").string();
		DirectoryParquetCommitAdapter dir_ad(CopyOverwriteMode::COPY_OVERWRITE);
		for (const auto &item : bad_receipts) {
			WriteRawFile(DirectoryParquetCommitAdapter::BuildReceiptPath(dir_target, item.first), item.second);
			auto rec = dir_ad.LookupOutcome(fs, item.first, dir_target);
			REQUIRE(rec.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(rec.terminal);
		}

		// Simulate incomplete rollback leaving .duckskein_backup_<id> without a valid COMMITTED receipt.
		const string rb_id = "dsk-wr-m319-rb";
		std::filesystem::create_directories(std::filesystem::path(dir_target) / (".duckskein_backup_" + rb_id));
		auto rb_lookup = dir_ad.LookupOutcome(fs, rb_id, dir_target);
		REQUIRE(rb_lookup.outcome == WriteOutcomeState::UNKNOWN);
		REQUIRE_FALSE(rb_lookup.terminal);
		REQUIRE(rb_lookup.safe_error_message.find("COMMIT_ROLLBACK_INCOMPLETE") != string::npos);

		// Forced rollback failure on a fresh target with 0 pre-existing files also leaves backup marker for
		// LookupOutcome.
		{
			const string fresh_target = (tmp.dir / "dir_m319_fresh").string();
			const string req_id = "dsk-wr-m319-fresh";
			const string stg = dir_ad.BeginWrite(fs, req_id, fresh_target);
			const string s0 = fs.JoinPath(stg, "part_0_0.parquet");
			const string s1 = fs.JoinPath(stg, "part_1_0.parquet");
			WriteRawFile(s0, "shard0");
			WriteRawFile(s1, "shard1");
			WrittenFileEntry e0 {0, 0, s0, "part_0_0.parquet", 2, 6, ComputeFileSha256Hex(fs, s0)};
			WrittenFileEntry e1 {0, 1, s1, "part_1_0.parquet", 2, 6, ComputeFileSha256Hex(fs, s1)};
			const auto ws = ValidateAndSealWriteSet(
			    req_id, fresh_target, stg, 2,
			    {MakeSignedManifestForTest(req_id, 0, stg, {e0}), MakeSignedManifestForTest(req_id, 1, stg, {e1})});

			MoveFailLocalFileSystem mfs;
			mfs.on_move = [&](const string &src, const string &dst) {
				if (src == s1) {
					throw IOException("Injected promote failure");
				}
				if (dst == s0) {
					throw IOException("Injected rollback failure");
				}
			};
			auto res = dir_ad.Commit(mfs, req_id, fresh_target, ws);
			REQUIRE(res.outcome == WriteOutcomeState::UNKNOWN);
			auto lk = dir_ad.LookupOutcome(fs, req_id, fresh_target);
			REQUIRE(lk.outcome == WriteOutcomeState::UNKNOWN);
			REQUIRE_FALSE(lk.terminal);
			REQUIRE(lk.safe_error_message.find("COMMIT_ROLLBACK_INCOMPLETE") != string::npos);
		}
	}

	SECTION("M3-17 & M3-18: Cross-instance Lakehouse lockfile serialization, OCC, timeout, and version overflow") {
		const uint64_t umax = NumericLimits<uint64_t>::Maximum();
		const string wh_ovf = (tmp.dir / "lh_m318_ovf").string();

		// M3-18: Reject UINT64_MAX initial version in ctor.
		REQUIRE_THROWS_WITH(LakehouseManifestCommitAdapter("lh.ovf", wh_ovf, umax),
		                    Catch::Matchers::Contains("INVALID_INITIAL_VERSION"));

		// M3-18: Advance UINT64_MAX - 2 -> UINT64_MAX - 1 cleanly, then reject next commit with
		// MANIFEST_VERSION_OVERFLOW.
		{
			LakehouseManifestCommitAdapter ad("lh.ovf", wh_ovf, umax - 2ULL);
			const string stg1 = ad.BeginWrite(fs, "dsk-wr-ovf-1", "lh.ovf");
			const string f1 = fs.JoinPath(stg1, "part_0_0.parquet");
			WriteRawFile(f1, "v_max_minus_1");
			WrittenFileEntry e1 {0, 0, f1, "part_0_0.parquet", 1, 13, ComputeFileSha256Hex(fs, f1)};
			const auto ws1 = ValidateAndSealWriteSet("dsk-wr-ovf-1", "lh.ovf", stg1, 1,
			                                         {MakeSignedManifestForTest("dsk-wr-ovf-1", 0, stg1, {e1})});
			auto r1 = ad.Commit(fs, "dsk-wr-ovf-1", "lh.ovf", ws1);
			REQUIRE(r1.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(r1.committed_version == umax - 1ULL);

			const string stg2 = ad.BeginWrite(fs, "dsk-wr-ovf-2", "lh.ovf");
			const string f2 = fs.JoinPath(stg2, "part_0_0.parquet");
			WriteRawFile(f2, "v_overflow");
			WrittenFileEntry e2 {0, 0, f2, "part_0_0.parquet", 1, 10, ComputeFileSha256Hex(fs, f2)};
			const auto ws2 = ValidateAndSealWriteSet("dsk-wr-ovf-2", "lh.ovf", stg2, 1,
			                                         {MakeSignedManifestForTest("dsk-wr-ovf-2", 0, stg2, {e2})});
			REQUIRE_THROWS_WITH(ad.Commit(fs, "dsk-wr-ovf-2", "lh.ovf", ws2),
			                    Catch::Matchers::Contains("MANIFEST_VERSION_OVERFLOW"));
		}

		// M3-18: Rogue v<UINT64_MAX>.json on disk is ignored by TryParseManifestFileNameVersion.
		{
			const string wh_rogue = (tmp.dir / "lh_m318_rogue").string();
			WriteRawFile(std::filesystem::path(wh_rogue) / "metadata" / ("v" + std::to_string(umax) + ".json"), "{}");
			LakehouseManifestCommitAdapter ad("lh.rogue", wh_rogue, 0);
			const string stg = ad.BeginWrite(fs, "dsk-wr-rogue-1", "lh.rogue");
			const string f0 = fs.JoinPath(stg, "part_0_0.parquet");
			WriteRawFile(f0, "ok");
			WrittenFileEntry e0 {0, 0, f0, "part_0_0.parquet", 1, 2, ComputeFileSha256Hex(fs, f0)};
			const auto ws = ValidateAndSealWriteSet("dsk-wr-rogue-1", "lh.rogue", stg, 1,
			                                        {MakeSignedManifestForTest("dsk-wr-rogue-1", 0, stg, {e0})});
			auto r = ad.Commit(fs, "dsk-wr-rogue-1", "lh.rogue", ws);
			REQUIRE(r.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(r.committed_version == 1ULL);
		}

		// M3-17: Concurrent commits from 2 independent LakehouseManifestCommitAdapter instances on the same warehouse
		//        (1) without OCC -> serialize cleanly to v1 and v2; (2) with OCC base=0 -> 1 COMMITTED + 1
		//        OCC_VERSION_CONFLICT.
		auto make_lh_ws = [&](LakehouseManifestCommitAdapter &ad, const string &req_id, const string &body) {
			const string stg = ad.BeginWrite(fs, req_id, "lakehouse.conc");
			const string fp = fs.JoinPath(stg, "part_0_0.parquet");
			WriteRawFile(fp, body);
			WrittenFileEntry e0 {0, 0, fp, "part_0_0.parquet", 10, body.size(), ComputeFileSha256Hex(fs, fp)};
			return ValidateAndSealWriteSet(req_id, "lakehouse.conc", stg, 1,
			                               {MakeSignedManifestForTest(req_id, 0, stg, {e0})});
		};

		{
			const string wh_conc = (tmp.dir / "lh_m317_conc").string();
			LakehouseManifestCommitAdapter ad_a("lakehouse.conc", wh_conc, 0);
			LakehouseManifestCommitAdapter ad_b("lakehouse.conc", wh_conc, 0);
			const auto ws_a = make_lh_ws(ad_a, "dsk-wr-conc-a", "payload_a");
			const auto ws_b = make_lh_ws(ad_b, "dsk-wr-conc-b", "payload_b");

			TestBarrier barrier(2);
			ParallelWriteCommitResult res_a;
			ParallelWriteCommitResult res_b;
			std::thread t_a([&]() {
				barrier.ArriveAndWait();
				res_a = ad_a.Commit(fs, "dsk-wr-conc-a", "lakehouse.conc", ws_a);
			});
			std::thread t_b([&]() {
				barrier.ArriveAndWait();
				res_b = ad_b.Commit(fs, "dsk-wr-conc-b", "lakehouse.conc", ws_b);
			});
			t_a.join();
			t_b.join();

			REQUIRE(res_a.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(res_b.outcome == WriteOutcomeState::COMMITTED);
			std::set<uint64_t> versions = {res_a.committed_version, res_b.committed_version};
			REQUIRE(versions == std::set<uint64_t> {1ULL, 2ULL});
			REQUIRE(fs.FileExists(wh_conc + "/metadata/v1.json"));
			REQUIRE(fs.FileExists(wh_conc + "/metadata/v2.json"));
			REQUIRE_FALSE(fs.FileExists(wh_conc + "/metadata/.commit.lock"));
		}

		{
			const string wh_occ = (tmp.dir / "lh_m317_occ").string();
			LakehouseManifestCommitAdapter ad_a("lakehouse.conc", wh_occ, 0);
			LakehouseManifestCommitAdapter ad_b("lakehouse.conc", wh_occ, 0);
			ad_a.SetExpectedBaseVersion(0);
			ad_b.SetExpectedBaseVersion(0);
			const auto ws_a = make_lh_ws(ad_a, "dsk-wr-occ-a", "occ_a");
			const auto ws_b = make_lh_ws(ad_b, "dsk-wr-occ-b", "occ_b");

			TestBarrier barrier(2);
			ParallelWriteCommitResult res_a;
			ParallelWriteCommitResult res_b;
			std::thread t_a([&]() {
				barrier.ArriveAndWait();
				res_a = ad_a.Commit(fs, "dsk-wr-occ-a", "lakehouse.conc", ws_a);
			});
			std::thread t_b([&]() {
				barrier.ArriveAndWait();
				res_b = ad_b.Commit(fs, "dsk-wr-occ-b", "lakehouse.conc", ws_b);
			});
			t_a.join();
			t_b.join();

			const int committed_cnt = (res_a.outcome == WriteOutcomeState::COMMITTED ? 1 : 0) +
			                          (res_b.outcome == WriteOutcomeState::COMMITTED ? 1 : 0);
			REQUIRE(committed_cnt == 1);
			const auto &loser = (res_a.outcome == WriteOutcomeState::COMMITTED) ? res_b : res_a;
			REQUIRE(loser.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(loser.safe_error_message.find("OCC_VERSION_CONFLICT") != string::npos);
			REQUIRE(fs.FileExists(wh_occ + "/metadata/v1.json"));
			REQUIRE_FALSE(fs.FileExists(wh_occ + "/metadata/v2.json"));
			REQUIRE_FALSE(fs.FileExists(wh_occ + "/metadata/.commit.lock"));

			// Lock timeout returns NOT_COMMITTED [COMMIT_LOCK_TIMEOUT] cleanly.
			WriteRawFile(std::filesystem::path(wh_occ) / "metadata" / ".commit.lock", "99999\n");
			ad_a.SetExpectedBaseVersion(NumericLimits<uint64_t>::Maximum());
			ad_a.SetCommitLockTimeoutMs(5);
			const auto ws_to = make_lh_ws(ad_a, "dsk-wr-lock-to", "to");
			auto r_to = ad_a.Commit(fs, "dsk-wr-lock-to", "lakehouse.conc", ws_to);
			REQUIRE(r_to.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(r_to.safe_error_message.find("COMMIT_LOCK_TIMEOUT") != string::npos);
			fs.TryRemoveFile(wh_occ + "/metadata/.commit.lock");
		}
	}

	SECTION("M3-20: Concurrent DirectoryParquetCommitAdapter commits serialize via cross-process lockfile") {
		auto make_dir_ws = [&](DirectoryParquetCommitAdapter &ad, const string &target_dir, const string &req_id,
		                       const string &fname, const string &body) {
			const string stg = ad.BeginWrite(fs, req_id, target_dir);
			const string fp = fs.JoinPath(stg, fname);
			WriteRawFile(fp, body);
			WrittenFileEntry e0 {0, 0, fp, fname, 5, body.size(), ComputeFileSha256Hex(fs, fp)};
			return ValidateAndSealWriteSet(req_id, DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(target_dir),
			                               stg, 1, {MakeSignedManifestForTest(req_id, 0, stg, {e0})});
		};

		// 1. COPY_ERROR_ON_CONFLICT: exactly one succeeds, one fails NOT_COMMITTED, zero mixed shards.
		{
			const string target = (tmp.dir / "dir_m320_err").string();
			DirectoryParquetCommitAdapter ad_a(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT);
			DirectoryParquetCommitAdapter ad_b(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT);
			const auto ws_a = make_dir_ws(ad_a, target, "dsk-wr-d20-a", "part_a.parquet", "aaa");
			const auto ws_b = make_dir_ws(ad_b, target, "dsk-wr-d20-b", "part_b.parquet", "bbb");

			TestBarrier barrier(2);
			ParallelWriteCommitResult res_a;
			ParallelWriteCommitResult res_b;
			std::thread t_a([&]() {
				barrier.ArriveAndWait();
				res_a = ad_a.Commit(fs, "dsk-wr-d20-a", target, ws_a);
			});
			std::thread t_b([&]() {
				barrier.ArriveAndWait();
				res_b = ad_b.Commit(fs, "dsk-wr-d20-b", target, ws_b);
			});
			t_a.join();
			t_b.join();

			const int committed_cnt = (res_a.outcome == WriteOutcomeState::COMMITTED ? 1 : 0) +
			                          (res_b.outcome == WriteOutcomeState::COMMITTED ? 1 : 0);
			REQUIRE(committed_cnt == 1);
			REQUIRE((fs.FileExists(target + "/part_a.parquet") != fs.FileExists(target + "/part_b.parquet")));
			REQUIRE_FALSE(fs.FileExists(target + "/.duckskein_commit.lock"));
		}

		// 2. COPY_APPEND with colliding shard filename: exactly one succeeds, one fails COPY_APPEND_CONFLICT.
		{
			const string target = (tmp.dir / "dir_m320_append").string();
			DirectoryParquetCommitAdapter ad_a(CopyOverwriteMode::COPY_APPEND);
			DirectoryParquetCommitAdapter ad_b(CopyOverwriteMode::COPY_APPEND);
			const auto ws_a = make_dir_ws(ad_a, target, "dsk-wr-app-a", "part_0_0.parquet", "winner_a");
			const auto ws_b = make_dir_ws(ad_b, target, "dsk-wr-app-b", "part_0_0.parquet", "winner_b");

			TestBarrier barrier(2);
			ParallelWriteCommitResult res_a;
			ParallelWriteCommitResult res_b;
			std::thread t_a([&]() {
				barrier.ArriveAndWait();
				res_a = ad_a.Commit(fs, "dsk-wr-app-a", target, ws_a);
			});
			std::thread t_b([&]() {
				barrier.ArriveAndWait();
				res_b = ad_b.Commit(fs, "dsk-wr-app-b", target, ws_b);
			});
			t_a.join();
			t_b.join();

			const int committed_cnt = (res_a.outcome == WriteOutcomeState::COMMITTED ? 1 : 0) +
			                          (res_b.outcome == WriteOutcomeState::COMMITTED ? 1 : 0);
			REQUIRE(committed_cnt == 1);
			const auto &loser = (res_a.outcome == WriteOutcomeState::COMMITTED) ? res_b : res_a;
			REQUIRE(loser.safe_error_message.find("COPY_APPEND_CONFLICT") != string::npos);
			REQUIRE_FALSE(fs.FileExists(target + "/.duckskein_commit.lock"));
		}

		// 3. COPY_OVERWRITE: both serialize cleanly and final directory contains exclusively ONE complete batch.
		{
			const string target = (tmp.dir / "dir_m320_ovw").string();
			DirectoryParquetCommitAdapter ad_a(CopyOverwriteMode::COPY_OVERWRITE);
			DirectoryParquetCommitAdapter ad_b(CopyOverwriteMode::COPY_OVERWRITE);
			const auto ws_a = make_dir_ws(ad_a, target, "dsk-wr-ovw-a", "batch_a.parquet", "aaa");
			const auto ws_b = make_dir_ws(ad_b, target, "dsk-wr-ovw-b", "batch_b.parquet", "bbb");

			TestBarrier barrier(2);
			ParallelWriteCommitResult res_a;
			ParallelWriteCommitResult res_b;
			std::thread t_a([&]() {
				barrier.ArriveAndWait();
				res_a = ad_a.Commit(fs, "dsk-wr-ovw-a", target, ws_a);
			});
			std::thread t_b([&]() {
				barrier.ArriveAndWait();
				res_b = ad_b.Commit(fs, "dsk-wr-ovw-b", target, ws_b);
			});
			t_a.join();
			t_b.join();

			REQUIRE(res_a.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(res_b.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE((fs.FileExists(target + "/batch_a.parquet") != fs.FileExists(target + "/batch_b.parquet")));
			REQUIRE_FALSE(fs.FileExists(target + "/.duckskein_commit.lock"));

			// Pre-held lockfile triggers COMMIT_LOCK_TIMEOUT cleanly.
			WriteRawFile(std::filesystem::path(target) / ".duckskein_commit.lock", "99999\n");
			ad_a.SetCommitLockTimeoutMs(5);
			const auto ws_to = make_dir_ws(ad_a, target, "dsk-wr-dir-to", "batch_c.parquet", "ccc");
			auto r_to = ad_a.Commit(fs, "dsk-wr-dir-to", target, ws_to);
			REQUIRE(r_to.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(r_to.safe_error_message.find("COMMIT_LOCK_TIMEOUT") != string::npos);
			fs.TryRemoveFile(target + "/.duckskein_commit.lock");
		}
	}

	SECTION("M3-21: IsPathStrictlyInsideNamespace handles '.' relative namespace cleanly") {
		REQUIRE(IsPathStrictlyInsideNamespace("part_0_0.parquet", "."));
		REQUIRE(IsPathStrictlyInsideNamespace("./sub/part_0_0.parquet", "./"));
		REQUIRE(IsPathStrictlyInsideNamespace("nested/part_0_0.parquet", "./."));
		REQUIRE_FALSE(IsPathStrictlyInsideNamespace(".", "."));
		REQUIRE_FALSE(IsPathStrictlyInsideNamespace("./", "."));
		REQUIRE_FALSE(IsPathStrictlyInsideNamespace("/abs/part_0_0.parquet", "."));
		REQUIRE_FALSE(IsPathStrictlyInsideNamespace("s3://bucket/part_0_0.parquet", "."));
		REQUIRE_FALSE(IsPathStrictlyInsideNamespace("../escape.parquet", "."));
	}

	SECTION("M3-22: WorkerParquetShardWriter cleans up orphan shard when stat/SHA-256 fails after impl.reset()") {
		DuckDB fail_db(nullptr);
		Connection fail_con(fail_db);
		if (!fail_db.ExtensionIsLoaded("parquet")) {
			(void)fail_con.Query("LOAD parquet");
		}
		const string stage_dir = (tmp.dir / "m322_stage").string();
		auto read_fail_fs = make_uniq<ReadFailLocalFileSystem>(stage_dir);
		FileSystem::GetFileSystem(*fail_db.instance).RegisterSubSystem(std::move(read_fail_fs));

		ParquetShardWriteOptions opts;
		opts.staging_dir = stage_dir;
		opts.write_request_id = "dsk-wr-m322";
		opts.worker_position = 0;
		opts.column_names = {"k"};
		opts.column_types = {LogicalType::INTEGER};

		const std::filesystem::path expected_shard = std::filesystem::path(stage_dir) / "part_0_0.parquet";
		{
			WorkerParquetShardWriter writer(*fail_con.context, opts);
			DataChunk chunk;
			chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
			chunk.data[0].Append(Value::INTEGER(42));
			chunk.CheckCardinality(1);
			writer.AppendChunk(chunk);

			// FinalizeAndSeal closes impl, then OpenFile(READ) throws via ReadFailLocalFileSystem.
			REQUIRE_THROWS_AS(writer.FinalizeAndSeal(), IOException);
			// Calling FinalizeAndSeal again after impl.reset() throws cleanly instead of dereferencing null impl.
			REQUIRE_THROWS_WITH(writer.FinalizeAndSeal(), Catch::Matchers::Contains("WRITER_ALREADY_ABORTED"));
			// Shard still exists until destructor unwinds (proving destructor itself performs the cleanup).
			REQUIRE(std::filesystem::exists(expected_shard));
		}
		// Destructor ran with !finalized && !aborted (even though impl == nullptr) and removed the orphan shard!
		REQUIRE_FALSE(std::filesystem::exists(expected_shard));
	}
}
