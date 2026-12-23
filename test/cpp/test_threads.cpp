#include "test_cluster.hpp"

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

TEST_CASE("A statement fails if a node cannot create a thread for it (DSK-START-012)", "[workers]") {
	TestCluster cluster(2);
	auto &coordinator = cluster.Coordinator();
	TestDirectory directory;
	for (const string file : {"a", "b"}) {
		Run(coordinator, "COPY (SELECT range AS i FROM range(1000)) TO '" + directory.Path(file + ".parquet") + "'");
	}
	const auto query = "SELECT i % 10, count(*) FROM '" + directory.Path("*.parquet") + "' GROUP BY ALL ORDER BY ALL";
	const auto expected = Rows(*Run(coordinator, query));
	Run(coordinator, "SET duckskein_execution = 'force'");

	idx_t failures = 0;
	while (true) {
		INFO(failures);
		// Refreshes what the Coordinator knows about the Workers.
		REQUIRE(GetText(coordinator, "SELECT count(*) FROM duckskein_workers() WHERE available") == "2");
		threads_left = static_cast<int64_t>(failures);
		const auto result = coordinator.Query(query);
		threads_left = -1;
		REQUIRE(GetText(coordinator, "SELECT count(*) FROM duckskein_queries()") == "0");
		if (!result->HasError()) {
			REQUIRE(Rows(*result) == expected);
			break;
		}
		// The nodes tell each other, instead of waiting until one seems to be lost.
		REQUIRE_THAT(result->GetError(), !Contains("no progress"));
		failures++;
	}
	// Each node has a thread for every connection and every stage.
	REQUIRE(failures > 10);
}

#endif
