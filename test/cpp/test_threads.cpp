#include "test_cluster.hpp"

#include "duckskein_extension.hpp"

#include <atomic>
#include <dlfcn.h>
#include <pthread.h>

// Sanitizers replace pthread_create themselves.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define DUCKSKEIN_HAS_SANITIZER
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer)
#define DUCKSKEIN_HAS_SANITIZER
#endif
#endif

#ifndef DUCKSKEIN_HAS_SANITIZER

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

// How many threads this process can still create. Any number if it is negative.
std::atomic<int64_t> threads_left {-1};

} // namespace

// Takes the place of the function of the system in this program.
extern "C" int pthread_create(pthread_t *thread, const pthread_attr_t *attributes, void *(*run)(void *),
                              void *argument) {
	static const auto CREATE = reinterpret_cast<decltype(&pthread_create)>(dlsym(RTLD_NEXT, "pthread_create"));
	auto left = threads_left.load();
	while (left > 0 && !threads_left.compare_exchange_weak(left, left - 1)) {
	}
	return left == 0 ? EAGAIN : CREATE(thread, attributes, run, argument);
}

TEST_CASE(
    "Distributed queries run without spawning OS threads and fail cleanly when reactor/pool thread creation fails "
    "(DSK-START-012)",
    "[workers]") {
	TestCluster cluster(2);
	auto &coordinator = cluster.Coordinator();
	TestDirectory directory;
	for (const string file : {"a", "b"}) {
		Run(coordinator, "COPY (SELECT range AS i FROM range(1000)) TO '" + directory.Path(file + ".parquet") + "'");
	}
	const auto query = "SELECT i % 10, count(*) FROM '" + directory.Path("*.parquet") + "' GROUP BY ALL ORDER BY ALL";
	const auto expected = Rows(*Run(coordinator, query));
	Run(coordinator, "SET duckskein_execution = 'force'");

	// Warm up persistent IoReactor, PeerMultiplexer, and WorkerTaskPump once.
	REQUIRE(Rows(*coordinator.Query(query)) == expected);

	// With native TaskScheduler stage execution + IoReactor + PeerMultiplexer, steady-state distributed queries must
	// execute to completion with zero pthread_create calls allowed.
	threads_left = 0;
	for (idx_t round = 0; round < 3; round++) {
		const auto result = coordinator.Query(query);
		REQUIRE_FALSE(result->HasError());
		REQUIRE(Rows(*result) == expected);
	}
	threads_left = -1;
	REQUIRE(GetText(coordinator, "SELECT count(*) FROM duckskein_queries()") == "0");

	// When OS thread creation fails during cold cluster/worker startup, failure is reported promptly without leaks.
	{
		DuckDB cold_db(nullptr);
		cold_db.LoadStaticExtension<DuckskeinExtension>();
		Connection cold_con(cold_db);
		threads_left = 0;
		const auto failed = cold_con.Query("CALL duckskein_start_worker('127.0.0.1:0')");
		threads_left = -1;
		REQUIRE(failed->HasError());
		REQUIRE_THAT(failed->GetError(), !Contains("no progress"));
	}
}

#endif
