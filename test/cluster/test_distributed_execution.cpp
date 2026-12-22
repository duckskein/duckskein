#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/read_stream.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/join/physical_left_delim_join.hpp"
#include "duckdb/execution/operator/join/physical_right_delim_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/operator/set/physical_union.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/physical_plan_start.hpp"
#include "duckdb/main/query_result_stream.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/task.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "duckskein/cluster/cluster_manager.hpp"
#include "duckskein/exchange/native_chunk_exchange.hpp"
#include "duckskein/execution/distributed_executor.hpp"
#include "duckskein/execution/exchange_hub.hpp"
#include "duckskein/filter/runtime_filter.hpp"
#include "duckskein/interface/explain_snapshot.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "duckskein/network/worker_rpc.hpp"
#include "duckskein/plan_ir/plan_envelope.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <netinet/in.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// Absolute deadline `ms` milliseconds from now, for deadline-based waits.
std::chrono::steady_clock::time_point DeadlineAfterMs(uint32_t ms) {
	return std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
}

struct ScopedTempDir {
	std::filesystem::path dir;

	explicit ScopedTempDir(const string &prefix) {
		static std::atomic<uint64_t> seq {0};
		const uint64_t id = seq.fetch_add(1) + 1;
		dir = std::filesystem::temp_directory_path() /
		      (prefix + "_" + std::to_string(::getpid()) + "_" + std::to_string(id));
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
		std::filesystem::create_directories(dir);
	}

	~ScopedTempDir() {
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
	}
};

// Allocates `count` distinct ephemeral loopback TCP ports without port collisions.
vector<uint16_t> PickFreeLoopbackPorts(size_t count) {
	vector<int> fds;
	vector<uint16_t> ports;
	fds.reserve(count);
	ports.reserve(count);

	for (size_t i = 0; i < count; i++) {
		const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
		REQUIRE(fd >= 0);
		int opt = 1;
		(void)::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

		sockaddr_in addr {};
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		addr.sin_port = 0;
		REQUIRE(::bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == 0);

		socklen_t len = sizeof(addr);
		REQUIRE(::getsockname(fd, reinterpret_cast<sockaddr *>(&addr), &len) == 0);
		ports.push_back(ntohs(addr.sin_port));
		fds.push_back(fd);
	}

	for (int fd : fds) {
		::close(fd);
	}
	return ports;
}

void LoadDuckSkeinFull(DuckDB &db) {
	ExtensionLoader loader(*db.instance, "duckskein");
	DuckskeinExtension ext;
	ext.Load(loader);
	RegisterDistributedExecution(loader);
	if (!db.ExtensionIsLoaded("parquet")) {
		Connection con(db);
		(void)con.Query("LOAD parquet");
	}
}

// The start time of the statement, as the functions that depend on it read it.
void StatementStart(DataChunk &args, ExpressionState &state, Vector &result) {
	result.Reference(Value::TIMESTAMP(MetaTransaction::Get(state.GetContext()).start_timestamp), count_t(args.size()));
}

// A distributed plan reads the start time of the transaction that it runs in.
vector<unique_ptr<DataChunk>> ExecutePlan(Connection &con, const DistributedQueryPlan &plan, const string &endpoint,
                                          uint64_t *bytes_exchanged = nullptr,
                                          uint64_t *optimizer_invocations = nullptr) {
	vector<unique_ptr<DataChunk>> chunks;
	con.context->RunFunctionInTransaction([&]() {
		chunks = DistributedQueryCoordinator::ExecuteDistributedPlan(*con.context, plan, endpoint, bytes_exchanged,
		                                                             optimizer_invocations);
	});
	return chunks;
}

unique_ptr<QueryResult> QueryOk(Connection &con, const string &sql) {
	auto res = con.Query(sql);
	INFO("SQL: " << sql);
	const string err_msg = res->HasError() ? res->GetError() : string();
	INFO("Error: " << err_msg);
	REQUIRE(!res->HasError());
	return res;
}

void QueryExpectError(Connection &con, const string &sql, const string &expected_substr) {
	auto res = con.Query(sql);
	INFO("SQL: " << sql);
	REQUIRE(res->HasError());
	INFO("Actual error: " << res->GetError());
	REQUIRE(res->GetError().find(expected_substr) != string::npos);
}

template <class FN>
void ExpectThrowsContaining(FN &&fn, const string &expected_substr) {
	bool threw = false;
	try {
		fn();
	} catch (const std::exception &ex) {
		threw = true;
		const string msg = ex.what();
		INFO("Actual exception: " << msg);
		REQUIRE(msg.find(expected_substr) != string::npos);
	}
	REQUIRE(threw);
}

Value Cell(QueryResult &res, idx_t col, idx_t row) {
	return res.Collection().GetValue(col, row);
}

string FormatRowKey(const vector<Value> &row) {
	string key;
	for (idx_t c = 0; c < row.size(); c++) {
		if (c > 0) {
			key.push_back('\x1f');
		}
		if (row[c].IsNull()) {
			key += "<NULL>";
		} else {
			key += row[c].ToString();
		}
	}
	return key;
}

vector<vector<Value>> MaterializeRows(QueryResult &res) {
	auto &col = res.Collection();
	const idx_t nrows = col.Count();
	const idx_t ncols = col.ColumnCount();
	vector<vector<Value>> rows;
	rows.reserve(nrows);
	for (idx_t r = 0; r < nrows; r++) {
		vector<Value> row;
		row.reserve(ncols);
		for (idx_t c = 0; c < ncols; c++) {
			row.push_back(col.GetValue(c, r));
		}
		rows.push_back(std::move(row));
	}
	return rows;
}

void AssertResultsEqual(QueryResult &expected, QueryResult &actual, bool ordered, const string &label) {
	INFO("Query: " << label);
	REQUIRE(actual.ColumnCount() == expected.ColumnCount());
	auto exp_rows = MaterializeRows(expected);
	auto act_rows = MaterializeRows(actual);
	REQUIRE(act_rows.size() == exp_rows.size());

	if (!ordered) {
		auto cmp = [](const vector<Value> &a, const vector<Value> &b) {
			return FormatRowKey(a) < FormatRowKey(b);
		};
		std::sort(exp_rows.begin(), exp_rows.end(), cmp);
		std::sort(act_rows.begin(), act_rows.end(), cmp);
	}

	for (idx_t r = 0; r < exp_rows.size(); r++) {
		for (idx_t c = 0; c < exp_rows[r].size(); c++) {
			INFO("Row " << r << " Col " << c << " expected=" << exp_rows[r][c].ToString()
			            << " actual=" << act_rows[r][c].ToString());
			REQUIRE(act_rows[r][c].IsNull() == exp_rows[r][c].IsNull());
			REQUIRE(ValueOperations::NotDistinctFrom(exp_rows[r][c], act_rows[r][c]));
		}
	}
}

// For a statement that only the Coordinator can run: `force` says why, and `auto` returns the same rows as `off`.
unique_ptr<QueryResult> RequireRunsLocally(Connection &con, const string &sql, const string &refusal,
                                           const string &label) {
	QueryOk(con, "SET duckskein_execution = 'force'");
	QueryExpectError(con, sql, "UNSUPPORTED_STATEMENT: [NO_DISTRIBUTED_PLAN] " + refusal);
	QueryExpectError(con, "EXPLAIN (ANALYZE, FORMAT duckskein) " + sql,
	                 "UNSUPPORTED_STATEMENT: [NO_DISTRIBUTED_PLAN] " + refusal);
	QueryOk(con, "EXPLAIN (FORMAT duckskein) " + sql);
	QueryOk(con, "SET duckskein_execution = 'off'");
	auto expected = QueryOk(con, sql);
	QueryOk(con, "SET duckskein_execution = 'auto'");
	auto actual = QueryOk(con, sql);
	AssertResultsEqual(*expected, *actual, true, label);
	return actual;
}

const string READS_FILE_INDEX = "a scan reads file_index, the position of a file in the list of all files";

unique_ptr<DataChunk> MakeIntStringChunk(int64_t start_id, idx_t row_count, bool with_nulls = true) {
	auto chunk = make_uniq<DataChunk>();
	chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::VARCHAR}, row_count);
	auto *ids = FlatVector::GetDataMutable<int64_t>(chunk->data[0]);
	auto *strs = FlatVector::GetDataMutable<string_t>(chunk->data[1]);
	for (idx_t r = 0; r < row_count; r++) {
		if (with_nulls && r % 4 == 0) {
			FlatVector::SetNull(chunk->data[0], r, true);
			FlatVector::SetNull(chunk->data[1], r, true);
		} else {
			const int64_t val = start_id + static_cast<int64_t>(r);
			ids[r] = val;
			const string label = "row_val_" + std::to_string(val);
			strs[r] = StringVector::AddString(chunk->data[1], label);
		}
	}
	chunk->SetChildCardinality(row_count);
	return chunk;
}

class CountingWakeTask : public Task {
public:
	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Reschedule() override {
		{
			std::lock_guard<std::mutex> guard(mu);
			wake_count++;
		}
		cv.notify_all();
	}

	void WaitForWakes(uint64_t target) {
		std::unique_lock<std::mutex> lock(mu);
		cv.wait(lock, [&]() { return wake_count >= target; });
	}

	uint64_t WakeCount() const {
		std::lock_guard<std::mutex> guard(mu);
		return wake_count;
	}

private:
	mutable std::mutex mu;
	std::condition_variable cv;
	uint64_t wake_count = 0;
};

class ConstBytesReadStream : public ReadStream {
public:
	ConstBytesReadStream(const_data_ptr_t data_p, idx_t size_p) : data(data_p), size(size_p), pos(0) {
	}
	void ReadData(data_ptr_t buffer, idx_t read_size) override {
		ReadData(QueryContext(), buffer, read_size);
	}
	void ReadData(QueryContext, data_ptr_t buffer, idx_t read_size) override {
		REQUIRE(read_size <= size - pos);
		if (read_size > 0) {
			std::memcpy(buffer, data + pos, read_size);
			pos += read_size;
		}
	}

private:
	const_data_ptr_t data;
	idx_t size;
	idx_t pos;
};

bool IsLowerHex64(const string &s) {
	if (s.size() != 64) {
		return false;
	}
	for (char c : s) {
		if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
			return false;
		}
	}
	return true;
}

size_t CountFilesRecursive(const std::filesystem::path &root_dir) {
	std::error_code ec;
	if (!std::filesystem::exists(root_dir, ec)) {
		return 0;
	}
	size_t count = 0;
	for (const auto &entry : std::filesystem::recursive_directory_iterator(root_dir, ec)) {
		if (!ec && entry.is_regular_file(ec)) {
			count++;
		}
	}
	return count;
}

string EscapeSqlPath(const std::filesystem::path &p) {
	return StringUtil::Replace(std::filesystem::absolute(p).string(), "'", "''");
}

} // namespace

//===--------------------------------------------------------------------===//
// Unit Tests: MultiProducerExchangeChannel
//===--------------------------------------------------------------------===//

TEST_CASE("MultiProducerExchangeChannel async wakeups, sync blocking, backpressure, and multi-producer EOS",
          "[duckskein][execution][cluster]") {
	SECTION("Zero-producer channel immediately reports FINISHED") {
		MultiProducerExchangeChannel ch(0, 1024ULL * 1024ULL);
		REQUIRE(ch.ExpectedProducers() == 0);
		DataChunk out;
		DataChunkFrameHeader hdr;
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, InterruptState()) == PopStatus::FINISHED);
	}

	SECTION("Async BLOCKED + InterruptState::Callback wakeup and multi-producer idempotent EOS") {
		MultiProducerExchangeChannel ch(3, 1024ULL * 1024ULL);
		REQUIRE(ch.ExpectedProducers() == 3);
		REQUIRE(!ch.IsFailed());
		REQUIRE(!ch.IsClosed());

		auto task = make_shared_ptr<CountingWakeTask>();
		InterruptState interrupt_state {weak_ptr<Task>(task)};

		DataChunk out;
		DataChunkFrameHeader hdr;
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, interrupt_state) == PopStatus::BLOCKED);

		auto chunk0 = MakeIntStringChunk(10, 5);
		auto frame0 = DataChunkWireCodec::EncodeChunk(*chunk0, 7, 0, 0, optional_idx(), false);
		REQUIRE(ch.PushFrameBlocking(0, frame0, 5000) == ExchangePushResult::ACCEPTED);
		task->WaitForWakes(1);
		REQUIRE(ch.TotalBytesExchanged() == frame0.size());

		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, interrupt_state) == PopStatus::CHUNK);
		REQUIRE(out.size() == 5);
		REQUIRE(hdr.exchange_id == 7);

		// Producer 0 and 1 EOS (plus duplicate EOS on producer 0) must keep channel BLOCKED until producer 2 reports.
		ch.MarkProducerEos(0);
		ch.MarkProducerEos(0);
		ch.MarkProducerEos(1);
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, interrupt_state) == PopStatus::BLOCKED);

		ch.MarkProducerEos(2);
		task->WaitForWakes(2);
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, interrupt_state) == PopStatus::FINISHED);
	}

	SECTION("Credit backpressure blocks producer until consumer pops, plus timeout and frames above the credit") {
		auto chunk = MakeIntStringChunk(100, 8);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 1, 0, 0, optional_idx(), false);
		// Credit limit fits exactly 1 frame.
		MultiProducerExchangeChannel ch(1, frame.size());

		REQUIRE(ch.PushFrameBlocking(0, frame, 5000) == ExchangePushResult::ACCEPTED);
		// A second frame gets no credit while the channel is full.
		REQUIRE(ch.PushFrameBlocking(0, frame, 5) == ExchangePushResult::NO_CREDIT);

		// A frame larger than the credit waits until the channel is empty.
		auto big_chunk = MakeIntStringChunk(200, 64);
		auto big_frame = DataChunkWireCodec::EncodeChunk(*big_chunk, 1, 0, 1, optional_idx(), false);
		REQUIRE(big_frame.size() > frame.size());
		REQUIRE(ch.PushFrameBlocking(0, big_frame, 5) == ExchangePushResult::NO_CREDIT);
		{
			MultiProducerExchangeChannel empty(1, frame.size());
			REQUIRE(empty.PushFrameBlocking(0, big_frame, 5000) == ExchangePushResult::ACCEPTED);
			REQUIRE(empty.PushFrameBlocking(0, frame, 5) == ExchangePushResult::NO_CREDIT);
		}

		// Blocking push unblocks immediately once consumer pops.
		std::mutex mu;
		std::condition_variable cv;
		bool producer_started = false;
		auto push_result = ExchangePushResult::NO_CREDIT;
		std::thread producer([&]() {
			{
				std::lock_guard<std::mutex> lock(mu);
				producer_started = true;
			}
			cv.notify_one();
			push_result = ch.PushFrameBlocking(0, frame, 5000);
		});

		{
			std::unique_lock<std::mutex> lock(mu);
			cv.wait(lock, [&]() { return producer_started; });
		}
		DataChunk popped;
		DataChunkFrameHeader hdr;
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), popped, hdr, InterruptState()) == PopStatus::CHUNK);
		producer.join();
		REQUIRE(push_result == ExchangePushResult::ACCEPTED);
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), popped, hdr, InterruptState()) == PopStatus::CHUNK);
		ch.MarkProducerEos(0);
		REQUIRE(ch.PopChunkAsync(Allocator::DefaultAllocator(), popped, hdr, InterruptState()) == PopStatus::FINISHED);
	}

	SECTION("An ordered channel delivers producer after producer, and a full later one does not block an earlier one") {
		auto chunk0 = MakeIntStringChunk(0, 8, false);
		auto chunk1 = MakeIntStringChunk(100, 8, false);
		const auto frame0 = DataChunkWireCodec::EncodeChunk(*chunk0, 1, 0, 0, optional_idx(), false);
		const auto frame1 = DataChunkWireCodec::EncodeChunk(*chunk1, 1, 0, 0, optional_idx(), false);
		// Each producer has credit for one frame.
		MultiProducerExchangeChannel ch(2, MaxValue(frame0.size(), frame1.size()), nullptr, /*ordered=*/true);

		auto task = make_shared_ptr<CountingWakeTask>();
		InterruptState interrupt_state {weak_ptr<Task>(task)};
		DataChunk out;
		DataChunkFrameHeader hdr;
		const auto pop = [&]() {
			return ch.PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, interrupt_state);
		};

		// Producer 1 is first, uses up its credit and ends, but its rows wait for those of producer 0.
		REQUIRE(ch.PushFrameBlocking(1, frame1, 5000) == ExchangePushResult::ACCEPTED);
		REQUIRE(ch.PushFrameBlocking(1, frame1, 5) == ExchangePushResult::NO_CREDIT);
		ch.MarkProducerEos(1);
		REQUIRE(pop() == PopStatus::BLOCKED);
		REQUIRE(!ch.IsProducerFinished());

		REQUIRE(ch.PushFrameBlocking(0, frame0, 5000) == ExchangePushResult::ACCEPTED);
		task->WaitForWakes(1);
		REQUIRE(pop() == PopStatus::CHUNK);
		REQUIRE(out.GetValue(0, 0) == Value::BIGINT(0));
		REQUIRE(ch.PushFrameBlocking(0, frame0, 5000) == ExchangePushResult::ACCEPTED);
		ch.MarkProducerEos(0);
		REQUIRE(ch.IsProducerFinished());
		REQUIRE(pop() == PopStatus::CHUNK);
		REQUIRE(out.GetValue(0, 0) == Value::BIGINT(0));
		REQUIRE(pop() == PopStatus::CHUNK);
		REQUIRE(out.GetValue(0, 0) == Value::BIGINT(100));
		REQUIRE(pop() == PopStatus::FINISHED);
		REQUIRE(ch.TotalBytesExchanged() == 2 * frame0.size() + frame1.size());

		ExpectThrowsContaining([&]() { (void)ch.PushFrameBlocking(0, frame0, 5000); }, "FRAME_AFTER_END_OF_STREAM");
		ExpectThrowsContaining([&]() { (void)ch.PushFrameBlocking(2, frame0, 5000); }, "INVALID_PRODUCER_PARTITION");
	}

	SECTION("Synchronous PopChunkBlocking wakes on push, observes ClientContext::Interrupt, Fail, and Close") {
		DuckDB db(nullptr);
		Connection con(db);
		MultiProducerExchangeChannel ch(1, 1024ULL * 1024ULL);

		auto chunk = MakeIntStringChunk(1, 4);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 2, 0, 0, optional_idx(), false);

		std::mutex mu;
		std::condition_variable cv;
		bool consumer_ready = false;
		DataChunk received;
		DataChunkFrameHeader hdr;
		PopStatus pop_status = PopStatus::FINISHED;

		std::thread consumer([&]() {
			{
				std::lock_guard<std::mutex> lock(mu);
				consumer_ready = true;
			}
			cv.notify_one();
			pop_status = ch.PopChunkBlocking(Allocator::DefaultAllocator(), received, hdr, *con.context);
		});

		{
			std::unique_lock<std::mutex> lock(mu);
			cv.wait(lock, [&]() { return consumer_ready; });
		}
		REQUIRE(ch.PushFrameBlocking(0, frame, 5000) == ExchangePushResult::ACCEPTED);
		consumer.join();
		REQUIRE(pop_status == PopStatus::CHUNK);
		REQUIRE(received.size() == 4);

		// Interrupted ClientContext throws InterruptException cleanly.
		con.context->Interrupt();
		bool interrupted = false;
		try {
			(void)ch.PopChunkBlocking(Allocator::DefaultAllocator(), received, hdr, *con.context);
		} catch (const InterruptException &) {
			interrupted = true;
		}
		REQUIRE(interrupted);
		con.context->ClearInterrupt();

		// Fail transitions channel and throws on consumer pop.
		ch.Fail("simulated upstream failure");
		REQUIRE(ch.IsFailed());
		ExpectThrowsContaining([&]() { (void)ch.PushFrameBlocking(0, frame, 5000); }, "simulated upstream failure");
		ExpectThrowsContaining(
		    [&]() { (void)ch.PopChunkBlocking(Allocator::DefaultAllocator(), received, hdr, *con.context); },
		    "simulated upstream failure");

		// Close transitions channel cleanly.
		MultiProducerExchangeChannel ch2(1, 1024ULL * 1024ULL);
		ch2.Close();
		REQUIRE(ch2.IsClosed());
		REQUIRE(ch2.PushFrameBlocking(0, frame, 5000) == ExchangePushResult::CONSUMER_FINISHED);
		REQUIRE(ch2.PopChunkBlocking(Allocator::DefaultAllocator(), received, hdr, *con.context) ==
		        PopStatus::FINISHED);
	}
}

//===--------------------------------------------------------------------===//
// Unit Tests: QueryExchangeHub
//===--------------------------------------------------------------------===//

TEST_CASE("QueryExchangeHub preparation, frame routing, cancellation, and cleanup", "[duckskein][execution][cluster]") {
	DuckDB db(nullptr);
	auto hub = QueryExchangeHub::Get(*db.instance);
	REQUIRE(hub->ActiveChannelCount() == 0);

	// Empty query_id rejected.
	ExpectThrowsContaining([&]() { (void)hub->PrepareChannel("", 0, 0, 1, 1024ULL * 1024ULL); }, "EMPTY_QUERY_ID");
	ExpectThrowsContaining([&]() { (void)hub->RegisterCancelCallback("", []() {}); }, "INVALID_CANCEL_CALLBACK");
	ExpectThrowsContaining([&]() { (void)hub->RegisterCancelCallback("q1", nullptr); }, "INVALID_CANCEL_CALLBACK");

	// PrepareChannel is idempotent.
	auto ch1 = hub->PrepareChannel("q1", 1, 0, 2, 1024ULL * 1024ULL);
	auto ch1_dup = hub->PrepareChannel("q1", 1, 0, 2, 1024ULL * 1024ULL);
	REQUIRE(ch1.get() == ch1_dup.get());
	REQUIRE(hub->GetChannel("q1", 1, 0).get() == ch1.get());
	REQUIRE(hub->GetChannel("q1", 99, 0) == nullptr);
	REQUIRE(hub->ActiveChannelCount() == 1);

	auto ch2 = hub->PrepareChannel("q2", 1, 0, 1, 1024ULL * 1024ULL);
	REQUIRE(hub->ActiveChannelCount() == 2);

	// Push to unprepared channel throws CHANNEL_NOT_PREPARED.
	auto chunk = MakeIntStringChunk(1, 3);
	auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 1, 0, 0, optional_idx(), false);
	ExpectThrowsContaining([&]() { hub->PushFrame("missing_q", 1, 0, 0, frame); }, "CHANNEL_NOT_PREPARED");

	// MarkProducerEos and FailChannel on missing channel are graceful no-ops.
	hub->MarkProducerEos("missing_q", 1, 0, 0);
	hub->FailChannel("missing_q", 1, 0, "ignored");

	// Valid PushFrame + MarkProducerEos route to ch1.
	hub->PushFrame("q1", 1, 0, 0, frame);
	hub->MarkProducerEos("q1", 1, 0, 0);
	hub->MarkProducerEos("q1", 1, 0, 1);

	DataChunk out;
	DataChunkFrameHeader hdr;
	REQUIRE(ch1->PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, InterruptState()) == PopStatus::CHUNK);
	REQUIRE(out.size() == 3);
	REQUIRE(ch1->PopChunkAsync(Allocator::DefaultAllocator(), out, hdr, InterruptState()) == PopStatus::FINISHED);

	// Cancel callbacks: unregister one, throw in one, ensure remaining still fire; q2 stays untouched.
	int cb_a_calls = 0;
	int cb_b_calls = 0;
	const uint64_t h_unreg = hub->RegisterCancelCallback("q1", [&]() { cb_a_calls += 100; });
	hub->UnregisterCancelCallback("q1", h_unreg);
	hub->UnregisterCancelCallback("nonexistent_q", h_unreg);
	(void)hub->RegisterCancelCallback("q1", []() { throw std::runtime_error("cb error ignored"); });
	(void)hub->RegisterCancelCallback("q1", [&]() { cb_b_calls++; });

	hub->CancelQuery("q1", "cancelled in unit test");
	REQUIRE(cb_a_calls == 0);
	REQUIRE(cb_b_calls == 1);
	REQUIRE(ch1->IsFailed());
	REQUIRE(!ch2->IsFailed());

	// A push into a failed channel reports why it failed.
	ExpectThrowsContaining([&]() { hub->PushFrame("q1", 1, 0, 0, frame); }, "cancelled in unit test");

	// FailChannel on q2 fails q2.
	hub->FailChannel("q2", 1, 0, "explicit fail");
	REQUIRE(ch2->IsFailed());

	// CleanupQuery removes only target query's channels.
	hub->CleanupQuery("q1");
	REQUIRE(hub->ActiveChannelCount() == 1);
	REQUIRE(hub->GetChannel("q1", 1, 0) == nullptr);
	REQUIRE(hub->GetChannel("q2", 1, 0) != nullptr);

	hub->CleanupQuery("q2");
	REQUIRE(hub->ActiveChannelCount() == 0);
}

//===--------------------------------------------------------------------===//
// Unit Tests: HashPartitionChunk
//===--------------------------------------------------------------------===//

TEST_CASE("HashPartitionChunk deterministic partitioning, NULLs, composite keys, and edge cases",
          "[duckskein][execution][cluster]") {
	auto chunk = MakeIntStringChunk(1, 20, /*with_nulls=*/true);

	SECTION("Zero partitions and empty chunk edge cases") {
		REQUIRE(HashPartitionChunk(*chunk, {0}, 0).empty());

		DataChunk empty;
		empty.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::VARCHAR}, 4);
		auto empty_parts = HashPartitionChunk(empty, {0}, 3);
		REQUIRE(empty_parts.size() == 3);
		for (const auto &p : empty_parts) {
			REQUIRE(p == nullptr);
		}
	}

	SECTION("Invalid inputs throw INVALID_ARGUMENT") {
		ExpectThrowsContaining([&]() { (void)HashPartitionChunk(*chunk, {}, 3); }, "EMPTY_HASH_KEY_COLUMNS");
		ExpectThrowsContaining([&]() { (void)HashPartitionChunk(*chunk, {5}, 3); }, "HASH_KEY_OUT_OF_RANGE");
		DataChunk no_cols;
		no_cols.SetCardinalityUnsafe(2);
		ExpectThrowsContaining([&]() { (void)HashPartitionChunk(no_cols, {0}, 2); }, "EMPTY_CHUNK_SCHEMA");
	}

	SECTION("Single partition fast path copies all rows flat") {
		auto parts = HashPartitionChunk(*chunk, {0}, 1);
		REQUIRE(parts.size() == 1);
		REQUIRE(parts[0] != nullptr);
		REQUIRE(parts[0]->size() == chunk->size());
		for (idx_t r = 0; r < chunk->size(); r++) {
			REQUIRE(ValueOperations::NotDistinctFrom(chunk->GetValue(0, r), parts[0]->GetValue(0, r)));
			REQUIRE(ValueOperations::NotDistinctFrom(chunk->GetValue(1, r), parts[0]->GetValue(1, r)));
		}
	}

	SECTION("Constant key vector routes entire chunk to one deterministic bucket") {
		DataChunk const_chunk;
		const_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT, LogicalType::VARCHAR}, 6);
		const_chunk.data[0].Reference(Value::BIGINT(42), count_t(6));
		const_chunk.data[1].Reference(Value("const_key"), count_t(6));
		const_chunk.SetCardinalityUnsafe(6);

		auto parts = HashPartitionChunk(const_chunk, {0, 1}, 3);
		REQUIRE(parts.size() == 3);
		uint32_t non_empty_buckets = 0;
		idx_t total_rows = 0;
		for (const auto &p : parts) {
			if (p) {
				non_empty_buckets++;
				total_rows += p->size();
			}
		}
		REQUIRE(non_empty_buckets == 1);
		REQUIRE(total_rows == 6);
	}

	SECTION("Multi-partition composite keys with NULLs are deterministic and lossless") {
		auto parts_a = HashPartitionChunk(*chunk, {0, 1}, 3);
		auto parts_b = HashPartitionChunk(*chunk, {0, 1}, 3);
		REQUIRE(parts_a.size() == 3);

		idx_t total_rows = 0;
		uint32_t null_bucket = UINT32_MAX;
		for (uint32_t p = 0; p < 3; p++) {
			REQUIRE((parts_a[p] == nullptr) == (parts_b[p] == nullptr));
			if (!parts_a[p]) {
				continue;
			}
			REQUIRE(parts_a[p]->size() == parts_b[p]->size());
			total_rows += parts_a[p]->size();
			for (idx_t r = 0; r < parts_a[p]->size(); r++) {
				REQUIRE(ValueOperations::NotDistinctFrom(parts_a[p]->GetValue(0, r), parts_b[p]->GetValue(0, r)));
				if (parts_a[p]->GetValue(0, r).IsNull()) {
					if (null_bucket == UINT32_MAX) {
						null_bucket = p;
					} else {
						// Every NULL key must hash to the same partition bucket.
						REQUIRE(null_bucket == p);
					}
				}
			}
		}
		REQUIRE(total_rows == chunk->size());
		REQUIRE(null_bucket != UINT32_MAX);
	}
}

//===--------------------------------------------------------------------===//
// Unit Tests: duckskein_exchange_source Codec, DIRECT_STREAM & SHARED_SPOOL
//===--------------------------------------------------------------------===//

TEST_CASE("duckskein_exchange_source PhysicalPlanCodec round-trip, DIRECT_STREAM, and SHARED_SPOOL",
          "[duckskein][execution][cluster]") {
	DuckDB db(nullptr);
	LoadDuckSkeinFull(db);
	Connection con(db);

	SECTION("Direct SQL invocation of internal table functions is rejected") {
		QueryExpectError(con, "SELECT * FROM __duckskein_exchange_source()", "INTERNAL_EXCHANGE_SOURCE");
	}

	SECTION("ExchangeSourceBindData Copy and Equals") {
		ExchangeSourceBindData bd1;
		bd1.query_id = "q_eq";
		bd1.exchange_id = 3;
		bd1.partition_id = 1;
		bd1.column_names = {"a", "b"};
		bd1.column_types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		bd1.use_shared_spool = true;
		bd1.spool_uri = "/tmp/spool";
		bd1.producer_count = 3;

		auto copy = bd1.Copy();
		REQUIRE(bd1.Equals(*copy));
		auto &bd2 = copy->Cast<ExchangeSourceBindData>();
		bd2.partition_id = 2;
		REQUIRE(!bd1.Equals(bd2));

		TableFunctionData other_type;
		REQUIRE(!bd1.Equals(other_type));
	}

	SECTION("PhysicalPlanCodec round-trip and DIRECT_STREAM execution") {
		const vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		const vector<string> names = {"id", "label"};

		PhysicalPlan plan(Allocator::Get(*con.context));
		auto bd = make_uniq<ExchangeSourceBindData>();
		bd->query_id = "q_direct_rt";
		bd->exchange_id = 4;
		bd->partition_id = 0;
		bd->column_names = names;
		bd->column_types = types;
		bd->use_shared_spool = false;
		bd->producer_count = 2;

		vector<ColumnIndex> col_ids = {ColumnIndex(0), ColumnIndex(1)};
		BoundTableFunction bfn(CreateExchangeSourceTableFunction());
		auto &scan =
		    plan.Make<PhysicalTableScan>(types, bfn, std::move(bd), types, col_ids, vector<idx_t> {}, names, nullptr,
		                                 10, ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		plan.SetRoot(scan);

		MemoryStream write_stream;
		string digest_before;
		con.context->RunFunctionInTransaction([&]() {
			PhysicalPlanCodec::Serialize(*con.context, plan.Root(), write_stream);
			digest_before = PhysicalPlanCodec::Digest(*con.context, plan.Root());
		});
		vector<data_t> bytes(write_stream.GetData(), write_stream.GetData() + write_stream.GetPosition());

		// Prepare exchange channel and push from two producer threads.
		auto hub = QueryExchangeHub::Get(*db.instance);
		hub->PrepareChannel("q_direct_rt", 4, 0, 2, 4ULL * 1024ULL * 1024ULL);

		auto chunk0 = MakeIntStringChunk(1, 5, false);
		auto chunk1 = MakeIntStringChunk(100, 4, false);
		auto frame0 = DataChunkWireCodec::EncodeChunk(*chunk0, 4, 0, 0, optional_idx(), false);
		auto frame1 = DataChunkWireCodec::EncodeChunk(*chunk1, 4, 0, 0, optional_idx(), false);

		std::thread feeder([&]() {
			hub->PushFrame("q_direct_rt", 4, 0, 0, frame0);
			hub->MarkProducerEos("q_direct_rt", 4, 0, 0);
			hub->PushFrame("q_direct_rt", 4, 0, 1, frame1);
			hub->MarkProducerEos("q_direct_rt", 4, 0, 1);
		});

		PhysicalPlanStartRequest req;
		req.metadata.query_label = "test_direct_exchange_source";
		req.metadata.types = types;
		req.metadata.names = names;
		req.plan_factory = [&](ClientContext &ctx) {
			ConstBytesReadStream read_stream(bytes.data(), bytes.size());
			bound_parameter_map_t params;
			auto restored = PhysicalPlanCodec::Deserialize(ctx, read_stream, params);
			REQUIRE(PhysicalPlanCodec::Digest(ctx, restored->Root()) == digest_before);
			return restored;
		};

		auto res = con.context->ExecutePhysicalPlan(std::move(req));
		feeder.join();
		REQUIRE(!res->HasError());
		REQUIRE(res->RowCount() == 9);
		hub->CleanupQuery("q_direct_rt");

		// Executing again after cleanup fails cleanly with EXCHANGE_CHANNEL_NOT_FOUND.
		PhysicalPlanStartRequest missing_req;
		missing_req.metadata.query_label = "test_missing_channel";
		missing_req.metadata.types = types;
		missing_req.metadata.names = names;
		missing_req.plan_factory = [&](ClientContext &ctx) {
			ConstBytesReadStream read_stream(bytes.data(), bytes.size());
			bound_parameter_map_t params;
			return PhysicalPlanCodec::Deserialize(ctx, read_stream, params);
		};
		auto err_res = con.context->ExecutePhysicalPlan(std::move(missing_req));
		REQUIRE(err_res->HasError());
		REQUIRE(err_res->GetError().find("EXCHANGE_CHANNEL_NOT_FOUND") != string::npos);
	}

	SECTION("SHARED_SPOOL multi-producer segment reading via PhysicalPlanCodec") {
		ScopedTempDir spool_dir("duckskein_ex_src_spool");
		LocalFileSystem fs;
		const string spool_uri = std::filesystem::absolute(spool_dir.dir).string();
		const string qid = "q_spool_rt";
		const uint32_t ex_id = 9;
		const uint32_t target_part = 1;

		auto c0 = MakeIntStringChunk(10, 3, false);
		auto c1 = MakeIntStringChunk(50, 4, false);
		{
			auto w0 = SharedSpoolExchange::CreateWriter(fs, spool_uri, qid, ex_id, target_part * 100000U + 0, false);
			w0->AppendChunk(*c0);
			(void)w0->SealSegment();

			auto w1 = SharedSpoolExchange::CreateWriter(fs, spool_uri, qid, ex_id, target_part * 100000U + 1, false);
			w1->AppendChunk(*c1);
			(void)w1->SealSegment();
		}

		const vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		const vector<string> names = {"id", "label"};

		PhysicalPlan plan(Allocator::Get(*con.context));
		auto bd = make_uniq<ExchangeSourceBindData>();
		bd->query_id = qid;
		bd->exchange_id = ex_id;
		bd->partition_id = target_part;
		bd->column_names = names;
		bd->column_types = types;
		bd->use_shared_spool = true;
		bd->spool_uri = spool_uri;
		bd->producer_count = 2;

		vector<ColumnIndex> col_ids = {ColumnIndex(0), ColumnIndex(1)};
		BoundTableFunction bfn(CreateExchangeSourceTableFunction());
		auto &scan =
		    plan.Make<PhysicalTableScan>(types, bfn, std::move(bd), types, col_ids, vector<idx_t> {}, names, nullptr, 7,
		                                 ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
		plan.SetRoot(scan);

		MemoryStream write_stream;
		con.context->RunFunctionInTransaction(
		    [&]() { PhysicalPlanCodec::Serialize(*con.context, plan.Root(), write_stream); });
		vector<data_t> bytes(write_stream.GetData(), write_stream.GetData() + write_stream.GetPosition());

		PhysicalPlanStartRequest req;
		req.metadata.query_label = "test_spool_exchange_source";
		req.metadata.types = types;
		req.metadata.names = names;
		req.plan_factory = [&](ClientContext &ctx) {
			ConstBytesReadStream read_stream(bytes.data(), bytes.size());
			bound_parameter_map_t params;
			return PhysicalPlanCodec::Deserialize(ctx, read_stream, params);
		};

		auto res = con.context->ExecutePhysicalPlan(std::move(req));
		REQUIRE(!res->HasError());
		REQUIRE(res->RowCount() == 7);
	}
}

//===--------------------------------------------------------------------===//
// End-to-End 3-Worker Real TCP Distributed Execution Tests
//===--------------------------------------------------------------------===//

TEST_CASE("End-to-end 3-worker real TCP distributed execution, SHARED_SPOOL, EXPLAIN, and failure handling",
          "[duckskein][execution][cluster]") {
	ScopedTempDir data_dir("duckskein_dist_exec_data");
	ScopedTempDir spool_dir("duckskein_dist_exec_spool");

	// Write multi-file Parquet datasets (6 files each for large tables, 1 small file for replicated dimension).
	{
		DuckDB gen_db(nullptr);
		Connection gen_con(gen_db);
		if (!gen_db.ExtensionIsLoaded("parquet")) {
			(void)gen_con.Query("LOAD parquet");
		}
		std::filesystem::create_directories(data_dir.dir / "orders");
		std::filesystem::create_directories(data_dir.dir / "lineitem");
		std::filesystem::create_directories(data_dir.dir / "customers");
		std::filesystem::create_directories(data_dir.dir / "nations");

		for (int p = 0; p < 6; p++) {
			const int start_id = p * 50 + 1;
			const int end_id = (p + 1) * 50;
			const string orders_path =
			    EscapeSqlPath(data_dir.dir / "orders" / ("part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format(
			                     "COPY (SELECT i AS o_orderkey, "
			                     "CASE WHEN i %% 17 = 0 THEN NULL ELSE (i %% 60) + 1 END AS o_custkey, "
			                     "CASE WHEN i %% 3 = 0 THEN 'F' WHEN i %% 3 = 1 THEN 'O' ELSE 'P' END AS o_status, "
			                     "CAST((i * 13 %% 500) + 10 AS DOUBLE) AS o_totalprice "
			                     "FROM range(%d, %d) t(i)) TO '%s' (FORMAT PARQUET)",
			                     start_id, end_id + 1, orders_path));

			const string li_path =
			    EscapeSqlPath(data_dir.dir / "lineitem" / ("part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY (SELECT ((i %% 300) + 1) AS l_orderkey, "
			                                    "(i %% 5) + 1 AS l_linenumber, "
			                                    "CASE WHEN i %% 23 = 0 THEN NULL ELSE (i %% 10) + 1 END AS l_suppkey, "
			                                    "CAST((i %% 40) + 1 AS BIGINT) AS l_qty, "
			                                    "CAST(((i * 7) %% 200) + 5 AS DOUBLE) AS l_price, "
			                                    "CASE WHEN i %% 2 = 0 THEN 'A' ELSE 'R' END AS l_flag "
			                                    "FROM range(%d, %d) t(i)) TO '%s' (FORMAT PARQUET)",
			                                    p * 120 + 1, (p + 1) * 120 + 1, li_path));

			const string cust_path =
			    EscapeSqlPath(data_dir.dir / "customers" / ("part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY (SELECT i AS c_custkey, "
			                                    "(i %% 10) + 1 AS c_nationkey, "
			                                    "'cust_' || CAST(i AS VARCHAR) AS c_name, "
			                                    "CAST((i * 19 %% 300) - 50 AS DOUBLE) AS c_acctbal "
			                                    "FROM range(%d, %d) t(i)) TO '%s' (FORMAT PARQUET)",
			                                    p * 12 + 1, (p + 1) * 12 + 1, cust_path));
		}

		// Small single-file table (10 rows <= 1000) exercises REPLICATED in-place join with zero shuffle.
		const string nations_path = EscapeSqlPath(data_dir.dir / "nations" / "nations.parquet");
		QueryOk(gen_con, StringUtil::Format("COPY (SELECT i AS n_nationkey, 'NATION_' || CAST(i AS VARCHAR) AS n_name, "
		                                    "(i %% 3) AS n_regionkey FROM range(1, 11) t(i)) TO '%s' (FORMAT PARQUET)",
		                                    nations_path));
	}

	// Spin up 3 separate DuckDB instances over real loopback TCP sockets.
	const auto ports = PickFreeLoopbackPorts(3);
	const string ep0 = "127.0.0.1:" + std::to_string(ports[0]);
	const string ep1 = "127.0.0.1:" + std::to_string(ports[1]);
	const string ep2 = "127.0.0.1:" + std::to_string(ports[2]);

	DuckDB worker1_db(nullptr);
	DuckDB worker2_db(nullptr);
	DuckDB coord_db(nullptr);
	LoadDuckSkeinFull(worker1_db);
	LoadDuckSkeinFull(worker2_db);
	LoadDuckSkeinFull(coord_db);

	Connection w1_con(worker1_db);
	Connection w2_con(worker2_db);
	Connection con(coord_db);

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + ep1 + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w2_con, "CALL duckskein_start_worker('" + ep2 + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_start_worker('" + ep0 + "')"), 0, 0).ToString() == "READY");

	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_create_cluster('exec3')"), 2, 0).GetValue<uint64_t>() == 1);
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_add_worker('exec3', '" + ep1 + "')"), 2, 0).GetValue<uint64_t>() == 2);
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_add_worker('exec3', '" + ep2 + "')"), 2, 0).GetValue<uint64_t>() == 3);

	auto check_res = QueryOk(con, "SELECT * FROM duckskein_cluster_check('exec3')");
	REQUIRE(check_res->RowCount() == 3);
	for (idx_t r = 0; r < 3; r++) {
		REQUIRE(Cell(*check_res, 2, r).ToString() == "OK");
	}

	// Attach views over the Parquet datasets and a small local DuckDB table for hybrid execution.
	const string orders_glob = EscapeSqlPath(data_dir.dir / "orders" / "*.parquet");
	const string li_glob = EscapeSqlPath(data_dir.dir / "lineitem" / "*.parquet");
	const string cust_glob = EscapeSqlPath(data_dir.dir / "customers" / "*.parquet");
	const string nations_file = EscapeSqlPath(data_dir.dir / "nations" / "nations.parquet");

	QueryOk(con, "CREATE VIEW orders AS SELECT * FROM read_parquet('" + orders_glob + "')");
	QueryOk(con, "CREATE VIEW lineitem AS SELECT * FROM read_parquet('" + li_glob + "')");
	QueryOk(con, "CREATE VIEW customers AS SELECT * FROM read_parquet('" + cust_glob + "')");
	QueryOk(con, "CREATE VIEW nations AS SELECT * FROM read_parquet('" + nations_file + "')");
	QueryOk(con, "CREATE TABLE local_regions AS SELECT 0 AS r_key, 'AMER' AS r_name "
	             "UNION ALL SELECT 1, 'EMEA' UNION ALL SELECT 2, 'APAC'");

	struct TestQuerySpec {
		string name;
		string sql;
		bool ordered;
	};

	const vector<TestQuerySpec> queries = {
	    {"filtered_groupby_orderby",
	     "SELECT l_flag, COUNT(*) AS cnt, SUM(l_qty) AS sum_qty, ROUND(AVG(l_price), 4) AS avg_p "
	     "FROM lineitem WHERE l_qty >= 5 GROUP BY l_flag ORDER BY l_flag",
	     true},
	    {"direct_gather_no_coord_root",
	     "SELECT o_orderkey, o_status, o_totalprice FROM orders WHERE o_totalprice > 400", true},
	    {"replicated_only_query", "SELECT n_nationkey, n_name FROM nations WHERE n_regionkey >= 1 ORDER BY n_nationkey",
	     true},
	    {"multiway_inner_join_with_replicated_dim",
	     "SELECT n.n_name, COUNT(*) AS order_cnt, ROUND(SUM(o.o_totalprice), 2) AS rev "
	     "FROM orders o JOIN customers c ON o.o_custkey = c.c_custkey "
	     "JOIN nations n ON c.c_nationkey = n.n_nationkey "
	     "WHERE o.o_status <> 'P' GROUP BY n.n_name ORDER BY n.n_name",
	     true},
	    {"left_outer_join_with_null_keys",
	     "SELECT o.o_orderkey, c.c_name FROM orders o LEFT JOIN customers c ON o.o_custkey = c.c_custkey "
	     "WHERE o.o_orderkey <= 40 ORDER BY o.o_orderkey",
	     true},
	    {"right_and_full_outer_join",
	     "SELECT COALESCE(o.o_custkey, c.c_custkey) AS ck, COUNT(o.o_orderkey) AS ocnt "
	     "FROM orders o FULL OUTER JOIN customers c ON o.o_custkey = c.c_custkey "
	     "GROUP BY 1 ORDER BY 1 NULLS LAST",
	     true},
	    {"semi_join_exists",
	     "SELECT o.o_status, COUNT(*) AS cnt FROM orders o "
	     "WHERE EXISTS (SELECT 1 FROM lineitem l WHERE l.l_orderkey = o.o_orderkey AND l.l_qty > 30) "
	     "GROUP BY o.o_status ORDER BY o.o_status",
	     true},
	    {"anti_join_not_exists_with_residual",
	     "SELECT l1.l_orderkey, COUNT(*) AS cnt FROM lineitem l1 "
	     "WHERE l1.l_orderkey <= 50 AND NOT EXISTS ("
	     "  SELECT 1 FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey"
	     ") GROUP BY l1.l_orderkey ORDER BY l1.l_orderkey",
	     true},
	    {"mark_join_in_and_not_in_with_nulls",
	     "SELECT o.o_orderkey, (o.o_custkey IN (SELECT l_suppkey FROM lineitem WHERE l_orderkey <= 30)) AS in_flag "
	     "FROM orders o WHERE o.o_orderkey <= 35 ORDER BY o.o_orderkey",
	     true},
	    {"ungrouped_aggregate",
	     "SELECT COUNT(*) AS cnt, SUM(l_qty) AS sq, MIN(l_price) AS mp, MAX(l_price) AS xp "
	     "FROM lineitem WHERE l_flag = 'A'",
	     false},
	    {"count_distinct_grouped",
	     "SELECT l_flag, COUNT(DISTINCT l_orderkey) AS distinct_orders, COUNT(DISTINCT l_suppkey) AS distinct_supps "
	     "FROM lineitem GROUP BY l_flag ORDER BY l_flag",
	     true},
	    {"top_n_query",
	     "SELECT o_orderkey, o_totalprice FROM orders ORDER BY o_totalprice DESC, o_orderkey ASC LIMIT 12", true},
	    {"window_function",
	     "SELECT o_orderkey, o_status, ROW_NUMBER() OVER (PARTITION BY o_status ORDER BY o_orderkey) AS rn "
	     "FROM orders WHERE o_orderkey <= 30 ORDER BY o_status, o_orderkey",
	     true},
	    {"cte_query",
	     "WITH order_totals AS (SELECT l_orderkey, SUM(l_qty) AS total_qty FROM lineitem GROUP BY l_orderkey) "
	     "SELECT o.o_status, COUNT(*) AS cnt, SUM(t.total_qty) AS sq "
	     "FROM orders o JOIN order_totals t ON o.o_orderkey = t.l_orderkey "
	     "GROUP BY o.o_status ORDER BY o.o_status",
	     true},
	    {"correlated_scalar_subquery_delim_join",
	     "SELECT o.o_orderkey, o.o_totalprice FROM orders o "
	     "WHERE o.o_orderkey <= 60 AND o.o_totalprice > ("
	     "  SELECT AVG(o2.o_totalprice) FROM orders o2 WHERE o2.o_status = o.o_status"
	     ") ORDER BY o.o_orderkey",
	     true},
	    {"union_all_distributed",
	     "SELECT o_orderkey AS k FROM orders WHERE o_orderkey <= 15 "
	     "UNION ALL SELECT c_custkey AS k FROM customers WHERE c_custkey <= 15 ORDER BY k",
	     true},
	    {"hybrid_parquet_with_local_table",
	     "SELECT r.r_name, COUNT(*) AS cust_cnt FROM customers c "
	     "JOIN nations n ON c.c_nationkey = n.n_nationkey "
	     "JOIN local_regions r ON n.n_regionkey = r.r_key "
	     "GROUP BY r.r_name ORDER BY r.r_name",
	     true},
	    // Without ORDER BY, the rows of a scan keep the order of the files.
	    {"limit_offset_in_scan_order",
	     "SELECT l_orderkey, l_linenumber, l_price FROM lineitem WHERE l_qty > 10 LIMIT 70 OFFSET 200", true},
	    {"limit_after_single_row", "SELECT 1 AS k UNION ALL SELECT o_orderkey FROM orders LIMIT 60", true},
	    // The stages come from the plan of DuckDB itself, with all that its functions were bound to.
	    {"aggregate_that_needs_statistics",
	     "SELECT n_regionkey, bitstring_agg(n_nationkey) FROM nations GROUP BY n_regionkey ORDER BY n_regionkey", true},
	    {"exported_aggregate_state",
	     "SELECT l_flag, finalize(sum(l_qty) EXPORT_STATE) FROM lineitem GROUP BY l_flag ORDER BY l_flag", true},
	    {"function_with_template_types", "SELECT list_value(o_orderkey, o_custkey) FROM orders ORDER BY o_orderkey",
	     true},
	    {"functions_without_codec",
	     "SELECT o_orderkey, round(o_totalprice, 1), ceil(o_totalprice), len([o_custkey, 7]), "
	     "concat_ws('-', o_status, o_custkey), ('{\"k\": [' || o_custkey || ']}')::JSON -> 'k' ->> 0 "
	     "FROM orders WHERE json_extract_string('{\"s\": \"' || o_status || '\"}', '$.s') <> 'O' ORDER BY o_orderkey",
	     true},
	};

	// 1. DIRECT_STREAM mode across all queries (bit-exact vs single-node DuckDB).
	for (const auto &q : queries) {
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, q.sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'exec3'");
		auto actual = QueryOk(con, q.sql);
		AssertResultsEqual(*expected, *actual, q.ordered, "DIRECT:" + q.name);
	}

	// No Worker holds a contiguous part of a UNION ALL, so only the Coordinator can return its rows in order.
	RequireRunsLocally(con, "SELECT o_orderkey FROM orders UNION ALL SELECT c_custkey FROM customers",
	                   "the Workers cannot deliver the rows in the order of a local run", "union_all_in_scan_order");

	// Workers compute with the settings of the Coordinator session.
	for (const string &setting : {"dialect_compatibility_mode = 'SPARK'", "default_collation = 'NOCASE'",
	                              "default_order = 'DESC'", "TimeZone = 'America/New_York'"}) {
		const string sql = "SELECT o_orderkey, list_transform([o_custkey, 7], lambda x, i: x * 10 + i), "
		                   "list_sort(['b', 'A', o_status]), o_totalprice / (o_orderkey % 5), "
		                   "(to_timestamp(o_orderkey * 3600))::VARCHAR, count(DISTINCT lower(o_status)) "
		                   "FROM orders GROUP BY ALL ORDER BY o_orderkey ASC";
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto unset = QueryOk(con, sql);
		QueryOk(con, "SET SESSION " + setting);
		auto expected = QueryOk(con, sql);
		REQUIRE(FormatRowKey(MaterializeRows(*unset)[4]) != FormatRowKey(MaterializeRows(*expected)[4]));
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'exec3'");
		auto actual = QueryOk(con, sql);
		AssertResultsEqual(*expected, *actual, true, setting);
		QueryOk(con, "RESET SESSION " + setting.substr(0, setting.find(' ')));
	}
	// Like age(timestamp), this function reads when the transaction started, on a Worker and on the Coordinator.
	for (auto *db : {&coord_db, &worker1_db, &worker2_db}) {
		ExtensionLoader loader(*db->instance, "duckskein_test");
		loader.RegisterFunction(
		    ScalarFunction("statement_start", {LogicalType::BIGINT}, LogicalType::TIMESTAMP, StatementStart));
	}
	for (const string rows : {"orders", "(SELECT count(*) AS o_orderkey FROM orders)"}) {
		auto starts =
		    QueryOk(con, "SELECT DISTINCT epoch_us(statement_start(o_orderkey)) - epoch_us(now()) FROM " + rows);
		REQUIRE(starts->RowCount() == 1);
		REQUIRE(Cell(*starts, 0, 0) == Value::BIGINT(0));
	}
	// A Worker opens the files itself, with the settings of the client.
	const string binary_file = EscapeSqlPath(data_dir.dir / "binary.parquet");
	QueryOk(con, "COPY (SELECT ('v' || range)::BLOB AS b FROM range(10)) TO '" + binary_file + "'");
	QueryOk(con, "SET SESSION binary_as_string = true");
	REQUIRE(Cell(*QueryOk(con, "SELECT max(upper(b)) FROM read_parquet('" + binary_file + "')"), 0, 0) == Value("V9"));
	QueryOk(con, "RESET SESSION binary_as_string");
	// The keys of PRAGMA add_parquet_key are not sent to the Workers.
	const string encrypted = EscapeSqlPath(data_dir.dir / "encrypted.parquet");
	QueryOk(con, "SET GLOBAL force_mbedtls_unsafe = 'true'");
	QueryOk(con, "PRAGMA add_parquet_key('key', '0123456789112345')");
	QueryOk(con,
	        "COPY (SELECT range AS i FROM range(10)) TO '" + encrypted + "' (ENCRYPTION_CONFIG {footer_key: 'key'})");
	RequireRunsLocally(con,
	                   "SELECT sum(i) FROM read_parquet('" + encrypted + "', encryption_config = {footer_key: 'key'})",
	                   "the keys of an encrypted file are only known to the Coordinator", "encrypted_file");
	// A row of more than 64 MiB does not fit the credit of an exchange.
	QueryOk(con, "SET SESSION duckskein_exchange_credit_bytes = 1048576");
	REQUIRE(Cell(*QueryOk(con, "SELECT sum(len(names)) FROM (SELECT list(repeat('x', 250000) || o_orderkey) AS names "
	                           "FROM orders)"),
	             0, 0) == Value::HUGEINT(300));
	QueryOk(con, "RESET SESSION duckskein_exchange_credit_bytes");
	// If the Coordinator fails while the Workers still send, the client sees its error, not that of a stopped Worker.
	for (idx_t i = 0; i < 20; i++) {
		QueryExpectError(
		    con,
		    "SELECT sum(l_orderkey) FROM lineitem JOIN (SELECT list(o_orderkey) AS keys FROM orders) ON "
		    "CASE WHEN l_orderkey = 1 THEN error('the join fails') ELSE list_contains(keys, l_orderkey) END",
		    "the join fails");
	}
	// A statement that runs out of its time gets the error of DuckDB, not that of a stopped Worker.
	QueryOk(con, "SET GLOBAL debug_local_file_system_delay_ms = 50");
	QueryOk(con, "SET SESSION max_execution_time = 20");
	QueryExpectError(con, "SELECT sum(l_orderkey) FROM lineitem", "Query exceeded maximum execution time");
	QueryOk(con, "RESET SESSION max_execution_time");
	QueryOk(con, "RESET GLOBAL debug_local_file_system_delay_ms");
	// DuckDB computes the minimum of a collation with another function, and that one cannot be sent to a Worker.
	RequireRunsLocally(con, "SELECT min(o_status COLLATE NOCASE) FROM orders",
	                   "Function \"arg_min\" has no catalog overload", "collated_min");
	// The client sees an error of a Worker as DuckDB reports it locally, with its place in the statement.
	QueryOk(con, "SET SESSION ieee_floating_point_ops = false");
	const string divide = "SELECT o_totalprice / (o_orderkey % 5) FROM orders";
	QueryOk(con, "SET duckskein_execution = 'off'");
	const auto local_error = con.Query(divide)->GetError();
	REQUIRE(StringUtil::StartsWith(local_error, "Invalid Input Error: Division by zero"));
	QueryOk(con, "SET duckskein_execution = 'force'");
	REQUIRE(con.Query(divide)->GetError() == local_error);
	QueryOk(con, "SET SESSION error_on_division_by_zero = false");
	REQUIRE(QueryOk(con, divide)->RowCount() == 300);
	QueryOk(con, "RESET SESSION error_on_division_by_zero");
	QueryOk(con, "RESET SESSION ieee_floating_point_ops");

	// Early-stop plain LIMIT query completes cleanly without deadlocking upstream Workers.
	{
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'exec3'");
		auto lim_res = QueryOk(con, "SELECT l_orderkey, l_qty FROM lineitem LIMIT 5");
		REQUIRE(lim_res->RowCount() == 5);
	}

	// 2. SHARED_SPOOL (object_store) mode across representative queries + spool cleanup verification.
	const string spool_uri = std::filesystem::absolute(spool_dir.dir).string();
	QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlPath(spool_dir.dir) + "'");
	QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");
	for (idx_t idx : {0, 1, 3, 9, 13, 14, 17, 18}) {
		const auto &q = queries[idx];
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, q.sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'exec3'");
		auto actual = QueryOk(con, q.sql);
		AssertResultsEqual(*expected, *actual, q.ordered, "SPOOL:" + q.name);
		REQUIRE(CountFilesRecursive(spool_dir.dir) == 0);
	}
	QueryOk(con, "SET duckskein_exchange_mode = 'direct'");

	// 3. EXPLAIN (FORMAT duckskein), EXPLAIN (FORMAT duckskein_json), and EXPLAIN ANALYZE.
	{
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'exec3'");
		const string explain_sql = queries[3].sql;

		auto ex_json1 = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) " + explain_sql);
		auto ex_json2 = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) " + explain_sql);
		REQUIRE(ex_json1->RowCount() == 1);
		const string payload1 = Cell(*ex_json1, 1, 0).ToString();
		const string payload2 = Cell(*ex_json2, 1, 0).ToString();

		JSONParseError err;
		auto doc1 = JSONDocument::TryParse(payload1.data(), payload1.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(doc1 != nullptr);
		auto root1 = doc1->GetRoot();
		REQUIRE(root1.IsObject());
		const string digest1 = root1.GetMember("snapshot_digest").GetString();
		REQUIRE(IsLowerHex64(digest1));
		REQUIRE(root1.GetMember("decision").GetString() != "LOCAL");
		REQUIRE(root1.GetMember("cluster").GetMember("name").GetString() == "exec3");
		REQUIRE(root1.GetMember("cluster").GetMember("configured_worker_count").GetUnsignedInteger() == 3);
		REQUIRE(root1.GetMember("cluster").GetMember("available_worker_count").GetUnsignedInteger() == 3);

		idx_t worker_frags = 0;
		root1.GetMember("fragments").IterateArray([&](JSONValue f) {
			if (f.GetMember("placement").GetString() == "WORKER_COHORT") {
				worker_frags++;
			}
		});
		REQUIRE(worker_frags >= 1);

		idx_t wp_count = 0;
		root1.GetMember("worker_positions").IterateArray([&](JSONValue) { wp_count++; });
		REQUIRE(wp_count == 3);

		// Identical EXPLAIN calls produce identical deterministic snapshot_digest.
		auto doc2 = JSONDocument::TryParse(payload2.data(), payload2.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(doc2->GetRoot().GetMember("snapshot_digest").GetString() == digest1);

		auto ex_text = QueryOk(con, "EXPLAIN (FORMAT duckskein) " + explain_sql);
		REQUIRE(ex_text->RowCount() == 1);
		const string text_out = Cell(*ex_text, 1, 0).ToString();
		REQUIRE(text_out.find("exec3") != string::npos);
		REQUIRE(text_out.find("WORKER_COHORT") != string::npos);

		// EXPLAIN ANALYZE (FORMAT duckskein_json) executes distributedly and emits runtime overlay.
		auto ex_analyze = QueryOk(con, "EXPLAIN ANALYZE (FORMAT duckskein_json) " + queries[0].sql);
		REQUIRE(ex_analyze->RowCount() == 1);
		const string analyze_payload = Cell(*ex_analyze, 1, 0).ToString();
		REQUIRE(analyze_payload.find("ANALYZE_SUCCESS") != string::npos);
	}

	// 4. Standalone 4th Coordinator instance (no local Worker) verifying ephemeral Coordinator RPC server,
	//    non-zero exchanged bytes, and strictly ZERO Worker optimizer invocations.
	{
		DuckDB standalone_coord_db(nullptr);
		LoadDuckSkeinFull(standalone_coord_db);
		Connection coord_con(standalone_coord_db);
		QueryOk(coord_con, "SET duckskein_execution = 'off'");
		QueryOk(coord_con, "CREATE VIEW lineitem AS SELECT * FROM read_parquet('" + li_glob + "')");

		auto &cm = GetDatabaseState(*coord_db.instance)->GetClusterManager();
		auto sel = cm.SelectCluster(ExecutionMode::FORCE, "exec3", GlobalWorkerSettings(), false);
		REQUIRE(sel.available_workers.size() == 3);

		FrozenQuerySettings frozen;
		frozen.execution = ExecutionMode::FORCE;
		frozen.cluster = "exec3";
		GlobalWorkerSettings wsettings;

		unique_ptr<DistributedQueryPlan> dist_plan;
		coord_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*coord_con.context);
			parser.ParseQuery("SELECT l_flag, SUM(l_qty) FROM lineitem GROUP BY l_flag ORDER BY l_flag");
			REQUIRE(parser.statements.size() == 1);
			Planner planner(*coord_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *coord_con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			auto phys_plan = PhysicalPlanGenerator(*coord_con.context).Plan(std::move(logical));
			dist_plan =
			    PhysicalPlanFragmenter::Fragment(*coord_con.context, *phys_plan, {"l_flag", "s"}, "q_standalone_coord",
			                                     "exec3", sel.available_workers, frozen, wsettings);
		});
		REQUIRE(dist_plan != nullptr);
		REQUIRE(dist_plan->stages.size() >= 2);

		uint64_t total_bytes = 0;
		uint64_t worker_opt_invocations = 999;
		auto chunks = ExecutePlan(coord_con, *dist_plan, "", &total_bytes, &worker_opt_invocations);
		REQUIRE(total_bytes > 0);
		REQUIRE(worker_opt_invocations == 0);

		idx_t total_rows = 0;
		for (const auto &c : chunks) {
			total_rows += c->size();
		}
		REQUIRE(total_rows == 2);

		// Also verify BuildExplainSnapshot for a direct-gather (has_coordinator_root_plan == false) plan.
		unique_ptr<DistributedQueryPlan> gather_plan;
		DuckSkeinExplainSnapshot gather_snap;
		coord_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*coord_con.context);
			parser.ParseQuery("SELECT l_orderkey, l_qty FROM lineitem WHERE l_qty > 35");
			REQUIRE(parser.statements.size() == 1);
			Planner planner(*coord_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *coord_con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			auto gather_phys = PhysicalPlanGenerator(*coord_con.context).Plan(std::move(logical));
			gather_plan = PhysicalPlanFragmenter::Fragment(*coord_con.context, *gather_phys, {"l_orderkey", "l_qty"},
			                                               "q_direct_gather_snap", "exec3", sel.available_workers,
			                                               frozen, wsettings);
			REQUIRE(gather_plan != nullptr);
			REQUIRE(!gather_plan->has_coordinator_root_plan);
			gather_snap = DistributedQueryCoordinator::BuildExplainSnapshot(*coord_con.context, *gather_plan);
		});
		REQUIRE(gather_snap.decision == "REMOTE");
		REQUIRE(IsLowerHex64(gather_snap.snapshot_digest));
	}

	// 5. Direct ExecuteStageTaskOnWorker validation, digest mismatch, and SHARED_SPOOL routing coverage.
	{
		StartStageRequest empty_req;
		auto empty_resp = DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*worker1_db.instance,
		                                                                        GlobalWorkerSettings(), empty_req);
		REQUIRE(!empty_resp.ok);
		REQUIRE(empty_resp.optimizer_invocations == 0);
		REQUIRE(empty_resp.error_message.find("INVALID_START_STAGE_REQUEST") != string::npos);

		// Build a valid PlanEnvelope with a tampered expected_pipeline_graph_digest to verify Core Seam #2 rejection.
		PhysicalPlanStartMetadata meta;
		meta.query_label = "tampered_digest_stage";
		meta.types = {LogicalType::INTEGER};
		meta.names = {"v"};

		FrozenQuerySettings frozen;
		const string w1_session =
		    GetDatabaseState(*worker1_db.instance)->GetClusterManager().GetWorkerStatus().worker_session_id;
		PlanEnvelope env;
		PlanEnvelope good_env;
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT 42 AS v");
			REQUIRE(parser.statements.size() == 1);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			auto pp = PhysicalPlanGenerator(*con.context).Plan(std::move(logical));
			env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, "q_tamper", w1_session, 0, pp->Root(), meta,
			                                              frozen, 60000);
			good_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, "q_direct_spool", w1_session, 0,
			                                                   pp->Root(), meta, frozen, 60000);
		});
		env.expected_pipeline_graph_digest = string(64, '0');
		env.envelope_checksum = env.ComputeEnvelopeChecksum();

		StartStageRequest bad_digest_req;
		bad_digest_req.query_id = "q_tamper";
		bad_digest_req.worker_session_id = w1_session;
		bad_digest_req.stage_id = 0;
		bad_digest_req.worker_position = 0;
		bad_digest_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(env);
		bad_digest_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		bad_digest_req.output_routing.exchange_id = 1;
		bad_digest_req.output_routing.spool_uri = spool_uri;

		auto bad_resp = DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*worker1_db.instance,
		                                                                      GlobalWorkerSettings(), bad_digest_req);
		REQUIRE(!bad_resp.ok);
		REQUIRE(bad_resp.optimizer_invocations == 0);
		REQUIRE(bad_resp.error_message.find("PIPELINE_GRAPH_DIGEST_MISMATCH") != string::npos);

		// Valid direct SHARED_SPOOL stage execution produces a sealed segment and 0 optimizer invocations.
		StartStageRequest good_req;
		good_req.query_id = "q_direct_spool";
		good_req.worker_session_id = w1_session;
		good_req.stage_id = 0;
		good_req.worker_position = 0;
		good_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(good_env);
		good_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		good_req.output_routing.exchange_id = 2;
		good_req.output_routing.producer_partition = 0;
		good_req.output_routing.spool_uri = spool_uri;

		auto good_resp = DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*worker1_db.instance,
		                                                                       GlobalWorkerSettings(), good_req);
		REQUIRE(good_resp.ok);
		REQUIRE(good_resp.rows_produced == 1);
		REQUIRE(good_resp.bytes_sent > 0);
		REQUIRE(good_resp.optimizer_invocations == 0);

		LocalFileSystem fs;
		SharedSpoolExchange::CleanupQuerySpool(fs, spool_uri, "q_direct_spool");
	}

	// 6. Clean worker drain & stop + failure propagation when a worker is unreachable.
	REQUIRE(Cell(*QueryOk(w2_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");

	// Running with cached cluster info against stopped Worker 2 fails cleanly without hanging.
	QueryOk(con, "SET duckskein_execution = 'force'");
	QueryOk(con, "SET duckskein_cluster = 'exec3'");
	QueryExpectError(con, "SELECT COUNT(*) FROM lineitem", "DuckSkein");

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}

TEST_CASE("Runtime Filter extraction, chunk pruning, and QueryExchangeHub publication (DSK-RF-001)",
          "[duckskein][cluster][runtime_filter]") {
	// 1. PublishedRuntimeFilter::Matches contract across states and filter kinds.
	{
		PublishedRuntimeFilter not_ready;
		not_ready.state = FilterPublishState::NOT_READY;
		not_ready.complete_empty = true;
		REQUIRE(not_ready.Matches(-999999));
		REQUIRE(not_ready.Matches(0));

		PublishedRuntimeFilter disabled;
		disabled.state = FilterPublishState::DISABLED;
		disabled.complete_empty = true;
		REQUIRE(disabled.Matches(42));

		PublishedRuntimeFilter empty_filter;
		empty_filter.state = FilterPublishState::PUBLISHED;
		empty_filter.complete_empty = true;
		REQUIRE(!empty_filter.Matches(0));
		REQUIRE(!empty_filter.Matches(42));

		PublishedRuntimeFilter min_max;
		min_max.state = FilterPublishState::PUBLISHED;
		min_max.kind = RuntimeFilterKind::MIN_MAX;
		min_max.has_bounds = true;
		min_max.min_val = 10;
		min_max.max_val = 50;
		REQUIRE(!min_max.Matches(9));
		REQUIRE(min_max.Matches(10));
		REQUIRE(min_max.Matches(30));
		REQUIRE(min_max.Matches(50));
		REQUIRE(!min_max.Matches(51));

		PublishedRuntimeFilter bloom;
		bloom.state = FilterPublishState::PUBLISHED;
		bloom.kind = RuntimeFilterKind::BLOOM_SET;
		bloom.has_bounds = true;
		bloom.min_val = 10;
		bloom.max_val = 50;
		bloom.bloom_keys = {10, 30, 50};
		REQUIRE(bloom.Matches(10));
		REQUIRE(bloom.Matches(30));
		REQUIRE(bloom.Matches(50));
		REQUIRE(!bloom.Matches(20));
		REQUIRE(!bloom.Matches(9));
		REQUIRE(!bloom.Matches(51));
	}

	// 2. All 8 supported integral/date types + NULL handling + empty chunks.
	auto verify_typed_roundtrip = [](const LogicalType &col_type, const vector<int64_t> &build_vals,
	                                 const vector<int64_t> &probe_vals, idx_t expected_surviving) {
		DataChunk build_chunk;
		build_chunk.Initialize(Allocator::DefaultAllocator(), {col_type, LogicalType::INTEGER}, build_vals.size() + 1);
		for (idx_t i = 0; i < build_vals.size(); i++) {
			if (col_type.id() == LogicalTypeId::DATE) {
				build_chunk.data[0].SetValue(i, Value::DATE(date_t(static_cast<int32_t>(build_vals[i]))));
			} else {
				build_chunk.data[0].SetValue(i, Value::Numeric(col_type, hugeint_t(build_vals[i])));
			}
			build_chunk.data[1].SetValue(i, Value::INTEGER(static_cast<int32_t>(i)));
		}
		// Append a NULL row to confirm build extraction ignores NULL keys cleanly.
		build_chunk.data[0].SetValue(build_vals.size(), Value(col_type));
		build_chunk.data[1].SetValue(build_vals.size(), Value::INTEGER(-1));
		build_chunk.SetChildCardinality(build_vals.size() + 1);

		RuntimeFilterContributionWire contrib;
		contrib.filter_id = 7;
		contrib.producer_partition = 0;
		unordered_set<int64_t> seen;
		ExtractRuntimeFilterContribution(build_chunk, 0, 64, contrib, seen);
		REQUIRE(!contrib.empty);
		REQUIRE(!contrib.overflowed);
		REQUIRE(contrib.min_val == *std::min_element(build_vals.begin(), build_vals.end()));
		REQUIRE(contrib.max_val == *std::max_element(build_vals.begin(), build_vals.end()));
		REQUIRE(seen.size() == contrib.keys.size());

		PublishedRuntimeFilter pub;
		pub.filter_id = 7;
		pub.kind = RuntimeFilterKind::BLOOM_SET;
		pub.state = FilterPublishState::PUBLISHED;
		pub.complete_empty = false;
		pub.has_bounds = true;
		pub.min_val = contrib.min_val;
		pub.max_val = contrib.max_val;
		pub.bloom_keys = seen;

		DataChunk probe_chunk;
		probe_chunk.Initialize(Allocator::DefaultAllocator(), {col_type, LogicalType::INTEGER}, probe_vals.size() + 1);
		for (idx_t i = 0; i < probe_vals.size(); i++) {
			if (col_type.id() == LogicalTypeId::DATE) {
				probe_chunk.data[0].SetValue(i, Value::DATE(date_t(static_cast<int32_t>(probe_vals[i]))));
			} else {
				probe_chunk.data[0].SetValue(i, Value::Numeric(col_type, hugeint_t(probe_vals[i])));
			}
			probe_chunk.data[1].SetValue(i, Value::INTEGER(static_cast<int32_t>(i)));
		}
		// Append a NULL row to confirm probe pruning drops NULL equality keys.
		probe_chunk.data[0].SetValue(probe_vals.size(), Value(col_type));
		probe_chunk.data[1].SetValue(probe_vals.size(), Value::INTEGER(999));
		probe_chunk.SetChildCardinality(probe_vals.size() + 1);

		DataChunk out_chunk;
		const idx_t surviving = ApplyRuntimeFilterToChunk(probe_chunk, 0, pub, out_chunk);
		REQUIRE(surviving == expected_surviving);
		REQUIRE(out_chunk.size() == expected_surviving);
		for (idx_t r = 0; r < surviving; r++) {
			REQUIRE(!out_chunk.GetValue(0, r).IsNull());
		}
	};

	verify_typed_roundtrip(LogicalType::TINYINT, {-10, 5, 20}, {-10, 0, 5, 19, 20, 25}, 3);
	verify_typed_roundtrip(LogicalType::SMALLINT, {-300, 100, 400}, {-300, 50, 100, 401}, 2);
	verify_typed_roundtrip(LogicalType::INTEGER, {10, 30, 50}, {5, 10, 20, 30, 40, 50, 60}, 3);
	verify_typed_roundtrip(LogicalType::BIGINT, {10000000000LL, 20000000000LL}, {10000000000LL, 15000000000LL}, 1);
	verify_typed_roundtrip(LogicalType::UTINYINT, {1, 200}, {0, 1, 100, 200, 255}, 2);
	verify_typed_roundtrip(LogicalType::USMALLINT, {10, 60000}, {10, 30000, 60000}, 2);
	verify_typed_roundtrip(LogicalType::UINTEGER, {100, 3000000000LL}, {99, 100, 3000000000LL}, 2);
	verify_typed_roundtrip(LogicalType::DATE, {10000, 10050}, {9999, 10000, 10025, 10050, 10051}, 2);

	// 3. Overflow, MIN_MAX mode, complete_empty, DISABLED/NOT_READY PASS_ALL, out-of-range, unsupported type.
	{
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER, LogicalType::VARCHAR}, 5);
		for (idx_t i = 0; i < 4; i++) {
			chunk.data[0].SetValue(i, Value::INTEGER(static_cast<int32_t>((i + 1) * 10)));
			chunk.data[1].SetValue(i, Value("s" + std::to_string(i)));
		}
		chunk.data[0].SetValue(4, Value(LogicalType::INTEGER));
		chunk.data[1].SetValue(4, Value("null_row"));
		chunk.SetChildCardinality(5);

		// Empty chunk does not alter contribution and produces 0 surviving rows.
		DataChunk empty_chunk;
		empty_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER}, 1);
		empty_chunk.SetChildCardinality(0);
		RuntimeFilterContributionWire empty_contrib;
		unordered_set<int64_t> empty_seen;
		ExtractRuntimeFilterContribution(empty_chunk, 0, 16, empty_contrib, empty_seen);
		REQUIRE(empty_contrib.empty);
		REQUIRE(!empty_contrib.overflowed);
		PublishedRuntimeFilter any_pub;
		any_pub.state = FilterPublishState::PUBLISHED;
		any_pub.kind = RuntimeFilterKind::MIN_MAX;
		any_pub.has_bounds = true;
		any_pub.min_val = 0;
		any_pub.max_val = 100;
		DataChunk empty_out;
		REQUIRE(ApplyRuntimeFilterToChunk(empty_chunk, 0, any_pub, empty_out) == 0);

		// BLOOM_SET overflow when distinct keys exceed max_bloom_entries = 2.
		RuntimeFilterContributionWire ovf_contrib;
		unordered_set<int64_t> ovf_seen;
		ExtractRuntimeFilterContribution(chunk, 0, 2, ovf_contrib, ovf_seen);
		REQUIRE(!ovf_contrib.empty);
		REQUIRE(ovf_contrib.overflowed);
		REQUIRE(ovf_contrib.keys.empty());
		REQUIRE(ovf_seen.empty());
		REQUIRE(ovf_contrib.min_val == 10);
		REQUIRE(ovf_contrib.max_val == 40);

		// MIN_MAX mode (max_bloom_entries == 0): collects bounds only, never overflows.
		RuntimeFilterContributionWire mm_contrib;
		unordered_set<int64_t> mm_seen;
		ExtractRuntimeFilterContribution(chunk, 0, 0, mm_contrib, mm_seen);
		REQUIRE(!mm_contrib.empty);
		REQUIRE(!mm_contrib.overflowed);
		REQUIRE(mm_contrib.keys.empty());
		REQUIRE(mm_contrib.min_val == 10);
		REQUIRE(mm_contrib.max_val == 40);

		PublishedRuntimeFilter mm_pub;
		mm_pub.state = FilterPublishState::PUBLISHED;
		mm_pub.kind = RuntimeFilterKind::MIN_MAX;
		mm_pub.has_bounds = true;
		mm_pub.min_val = 20;
		mm_pub.max_val = 30;
		DataChunk mm_out;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, mm_pub, mm_out) == 2);

		// complete_empty prunes 100% of rows.
		PublishedRuntimeFilter ce_pub;
		ce_pub.state = FilterPublishState::PUBLISHED;
		ce_pub.complete_empty = true;
		DataChunk ce_out;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, ce_pub, ce_out) == 0);

		// DISABLED passes all 5 rows including NULL untouched.
		PublishedRuntimeFilter dis_pub;
		dis_pub.state = FilterPublishState::DISABLED;
		DataChunk dis_out;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 0, dis_pub, dis_out) == 5);

		// Unsupported VARCHAR type sets overflowed on extract and fails open (PASS_ALL) on apply.
		RuntimeFilterContributionWire str_contrib;
		unordered_set<int64_t> str_seen;
		ExtractRuntimeFilterContribution(chunk, 1, 64, str_contrib, str_seen);
		REQUIRE(str_contrib.overflowed);
		REQUIRE(str_contrib.keys.empty());
		DataChunk str_out;
		REQUIRE(ApplyRuntimeFilterToChunk(chunk, 1, mm_pub, str_out) == 5);

		// Out-of-range key_column_idx throws DuckSkein error.
		REQUIRE_THROWS_WITH(ExtractRuntimeFilterContribution(chunk, 9, 64, str_contrib, str_seen),
		                    Catch::Contains("FILTER_KEY_OUT_OF_RANGE"));
		REQUIRE_THROWS_WITH(ApplyRuntimeFilterToChunk(chunk, 9, mm_pub, str_out),
		                    Catch::Contains("FILTER_KEY_OUT_OF_RANGE"));
	}

	// 4. QueryExchangeHub PublishRuntimeFilter / WaitForRuntimeFilter / CancelQuery synchronization (zero sleep).
	{
		DuckDB db(nullptr);
		auto hub = QueryExchangeHub::Get(*db.instance);

		// Timeout without publication returns nullptr cleanly.
		REQUIRE(hub->WaitForRuntimeFilter("q_rf_timeout", 0, DeadlineAfterMs(1)) == nullptr);

		// Waiter thread blocked in WaitForRuntimeFilter wakes cleanly on PublishRuntimeFilter.
		std::mutex sync_mu;
		std::condition_variable sync_cv;
		bool waiter_started = false;
		shared_ptr<const PublishedRuntimeFilter> received_rf;
		std::thread waiter([&]() {
			{
				std::lock_guard<std::mutex> guard(sync_mu);
				waiter_started = true;
			}
			sync_cv.notify_all();
			received_rf = hub->WaitForRuntimeFilter("q_rf_wake", 3, DeadlineAfterMs(5000));
		});
		{
			std::unique_lock<std::mutex> lk(sync_mu);
			sync_cv.wait(lk, [&]() { return waiter_started; });
		}
		PublishRuntimeFilterRequest pub_req;
		pub_req.query_id = "q_rf_wake";
		pub_req.filter_id = 3;
		pub_req.filter_kind = 1;
		pub_req.disabled = false;
		pub_req.complete_empty = false;
		pub_req.has_bounds = true;
		pub_req.min_val = 10;
		pub_req.max_val = 20;
		pub_req.bloom_keys = {10, 20};
		hub->PublishRuntimeFilter(pub_req);
		waiter.join();
		REQUIRE(received_rf != nullptr);
		REQUIRE(received_rf->state == FilterPublishState::PUBLISHED);
		REQUIRE(received_rf->Matches(10));
		REQUIRE(!received_rf->Matches(15));
		REQUIRE(received_rf->Matches(20));
		hub->CleanupQuery("q_rf_wake");

		// Disabled publication returns DISABLED state immediately.
		PublishRuntimeFilterRequest dis_req;
		dis_req.query_id = "q_rf_disabled";
		dis_req.filter_id = 1;
		dis_req.disabled = true;
		hub->PublishRuntimeFilter(dis_req);
		auto dis_res = hub->WaitForRuntimeFilter("q_rf_disabled", 1, DeadlineAfterMs(5000));
		REQUIRE(dis_res != nullptr);
		REQUIRE(dis_res->state == FilterPublishState::DISABLED);
		hub->CleanupQuery("q_rf_disabled");

		// CancelQuery wakes waiter cleanly with nullptr.
		bool cancel_waiter_started = false;
		shared_ptr<const PublishedRuntimeFilter> cancel_rf;
		std::thread cancel_waiter([&]() {
			{
				std::lock_guard<std::mutex> guard(sync_mu);
				cancel_waiter_started = true;
			}
			sync_cv.notify_all();
			cancel_rf = hub->WaitForRuntimeFilter("q_rf_cancel", 2, DeadlineAfterMs(5000));
		});
		{
			std::unique_lock<std::mutex> lk(sync_mu);
			sync_cv.wait(lk, [&]() { return cancel_waiter_started; });
		}
		hub->CancelQuery("q_rf_cancel", "test cancellation");
		cancel_waiter.join();
		REQUIRE(cancel_rf == nullptr);
		hub->CleanupQuery("q_rf_cancel");
	}
}

TEST_CASE("Distributed optimizer upgrades: Runtime Filters, Partial-Final Agg, Local TopN, Co-Partitioned "
          "Elimination, Telemetry & EXPLAIN ANALYZE (DSK-RF-002, DSK-AGG-001, DSK-OPT-001)",
          "[duckskein][cluster][distributed_execution][optimizer]") {
	ScopedTempDir data_dir("duckskein_opt_data");
	ScopedTempDir spool_dir("duckskein_opt_spool");

	// Generate 6-part Parquet tables sized so HASH_REPARTITION, BROADCAST-to-scan, VARCHAR, and high-NDV
	// SPLIT_BLOCK_BLOOM Runtime Filters all trigger deterministically:
	// - dim_keys: 60,000 rows (single selective predicate estimates 12,000 > 10,000 BROADCAST threshold)
	// - small_dim: 2,400 rows (<= 10,000 BROADCAST threshold) for in-stage BROADCAST-to-scan pushdown
	// - fact_events: 36,000 rows across 6 Parquet files with periodic NULLs, DECIMAL(10, 2), and VARCHAR keys.
	{
		DuckDB gen_db(nullptr);
		Connection gen_con(gen_db);
		if (!gen_db.ExtensionIsLoaded("parquet")) {
			(void)gen_con.Query("LOAD parquet");
		}
		for (int p = 0; p < 6; p++) {
			const int64_t f_lo = static_cast<int64_t>(p) * 6000 + 1;
			const int64_t f_hi = static_cast<int64_t>(p + 1) * 6000;
			const string f_path = EscapeSqlPath(data_dir.dir / ("fact_events_part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con,
			        StringUtil::Format("COPY ("
			                           "  SELECT i::BIGINT AS e_id,"
			                           "         ((i %% 12000) + 1)::INTEGER AS e_key,"
			                           "         ('k_' || CAST(((i %% 12000) + 1) AS VARCHAR)) AS e_str_key,"
			                           "         (i %% 8)::INTEGER AS e_group,"
			                           "         CASE WHEN i %% 10 = 0 THEN NULL ELSE (i %% 100)::INTEGER END AS e_val,"
			                           "         CAST((i %% 50) + 0.25 AS DECIMAL(10, 2)) AS e_price,"
			                           "         (DATE '2024-01-01' + CAST(i %% 365 AS INTEGER)) AS e_date"
			                           "  FROM range(%lld, %lld) t(i)"
			                           ") TO '%s' (FORMAT PARQUET)",
			                           f_lo, f_hi + 1, f_path.c_str()));

			const int64_t d_lo = static_cast<int64_t>(p) * 10000 + 1;
			const int64_t d_hi = static_cast<int64_t>(p + 1) * 10000;
			const string d_path = EscapeSqlPath(data_dir.dir / ("dim_keys_part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY ("
			                                    "  SELECT ((i %% 12000) + 1)::INTEGER AS d_key,"
			                                    "         ('k_' || CAST(((i %% 12000) + 1) AS VARCHAR)) AS d_str_key,"
			                                    "         (i %% 500)::INTEGER AS d_score"
			                                    "  FROM range(%lld, %lld) t(i)"
			                                    ") TO '%s' (FORMAT PARQUET)",
			                                    d_lo, d_hi + 1, d_path.c_str()));

			const int64_t s_lo = static_cast<int64_t>(p) * 400 + 1;
			const int64_t s_hi = static_cast<int64_t>(p + 1) * 400;
			const string s_path = EscapeSqlPath(data_dir.dir / ("small_dim_part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY ("
			                                    "  SELECT i::INTEGER AS s_key,"
			                                    "         (i %% 100)::INTEGER AS s_tag"
			                                    "  FROM range(%lld, %lld) t(i)"
			                                    ") TO '%s' (FORMAT PARQUET)",
			                                    s_lo, s_hi + 1, s_path.c_str()));
		}
	}

	const auto ports = PickFreeLoopbackPorts(3);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	const string w1_ep = "127.0.0.1:" + std::to_string(ports[1]);
	const string w2_ep = "127.0.0.1:" + std::to_string(ports[2]);

	DuckDB coord_db(nullptr);
	DuckDB worker1_db(nullptr);
	DuckDB worker2_db(nullptr);
	LoadDuckSkeinFull(coord_db);
	LoadDuckSkeinFull(worker1_db);
	LoadDuckSkeinFull(worker2_db);

	Connection con(coord_db);
	Connection w1_con(worker1_db);
	Connection w2_con(worker2_db);

	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_start_worker('" + coord_ep + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + w1_ep + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w2_con, "CALL duckskein_start_worker('" + w2_ep + "')"), 0, 0).ToString() == "READY");

	QueryOk(con, "CALL duckskein_create_cluster('opt3')");
	QueryOk(con, "CALL duckskein_add_worker('opt3', '" + w1_ep + "')");
	QueryOk(con, "CALL duckskein_add_worker('opt3', '" + w2_ep + "')");

	const string fact_glob = EscapeSqlPath(data_dir.dir / "fact_events_part_*.parquet");
	const string dim_glob = EscapeSqlPath(data_dir.dir / "dim_keys_part_*.parquet");
	const string small_dim_glob = EscapeSqlPath(data_dir.dir / "small_dim_part_*.parquet");
	QueryOk(con, "CREATE VIEW fact_events AS SELECT * FROM read_parquet('" + fact_glob + "')");
	QueryOk(con, "CREATE VIEW dim_keys AS SELECT * FROM read_parquet('" + dim_glob + "')");
	QueryOk(con, "CREATE VIEW small_dim AS SELECT * FROM read_parquet('" + small_dim_glob + "')");

	auto run_and_compare = [&](const string &sql, bool ordered, const string &label,
	                           DistributedQueryExecutionSummary &out_summary) {
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'opt3'");
		auto actual = QueryOk(con, sql);
		AssertResultsEqual(*expected, *actual, ordered, label);

		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, out_summary));
		REQUIRE(out_summary.per_worker.size() == 3);
		REQUIRE(out_summary.total_worker_optimizer_invocations == 0);
		return actual;
	};

	auto fetch_explain_root = [&](const string &sql) -> unique_ptr<JSONDocument> {
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'opt3'");
		auto ex = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) " + sql);
		REQUIRE(ex->RowCount() == 1);
		const string payload = Cell(*ex, 1, 0).ToString();
		JSONParseError err;
		auto doc = JSONDocument::TryParse(payload.data(), payload.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(doc != nullptr);
		return doc;
	};

	// 1. End-to-End Distributed Runtime Filter pruning (DIRECT_STREAM + EXPLAIN + EXPLAIN ANALYZE + SHARED_SPOOL).
	{
		// Filter on non-join column d_score so DuckDB cannot statically push it onto fact_events;
		// only the Distributed Runtime Filter prunes ~96% (34,560 / 36,000) of probe rows before shuffle.
		const string rf_sql = "SELECT COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		                      "FROM fact_events e JOIN dim_keys d ON e.e_key = d.d_key "
		                      "WHERE d.d_score < 20";

		auto doc = fetch_explain_root(rf_sql);
		auto root = doc->GetRoot();
		idx_t filter_count = 0;
		root.GetMember("filters").IterateArray([&](JSONValue f) {
			filter_count++;
			REQUIRE(f.GetMember("applied_side").GetString() == "PROBE");
			REQUIRE(!f.GetMember("producer_fragment").GetString().empty());
			idx_t consumer_cnt = 0;
			f.GetMember("consumers").IterateArray([&](JSONValue c) {
				consumer_cnt++;
				REQUIRE(c.GetMember("wait_policy").GetString() == "WAIT_UP_TO");
			});
			REQUIRE(consumer_cnt == 1);
		});
		REQUIRE(filter_count >= 1);

		DistributedQueryExecutionSummary summary;
		run_and_compare(rf_sql, false, "rf_direct_stream", summary);
		uint64_t total_worker_rows = 0;
		for (const auto &ws : summary.per_worker) {
			REQUIRE(ws.stages_executed >= 1);
			REQUIRE(ws.rows_produced > 0);
			REQUIRE(ws.bytes_sent > 0);
			total_worker_rows += ws.rows_produced;
		}
		// Build emits 2,400 rows + probe emits ~1,440 (vs 36,000 unpruned) + partial agg emits 3 rows.
		REQUIRE(total_worker_rows < 5000);
		REQUIRE(summary.per_filter.size() == filter_count);
		for (const auto &rf : summary.per_filter) {
			REQUIRE(rf.state == "PUBLISHED");
			REQUIRE(!rf.effective_mode.empty());
			REQUIRE(rf.effective_mode != "DISABLED");
			REQUIRE((rf.pruned_rows > 0 || rf.scan_pushed));
			REQUIRE(rf.rows_after < 5000);
		}

		// EXPLAIN ANALYZE overlay reports worker_targets, fragments_actual, exchanges_actual, and filters_actual.
		auto analyze_res = QueryOk(con, "EXPLAIN ANALYZE (FORMAT duckskein_json) " + rf_sql);
		REQUIRE(analyze_res->RowCount() == 1);
		const string analyze_payload = Cell(*analyze_res, 1, 0).ToString();
		JSONParseError err;
		auto analyze_doc = JSONDocument::TryParse(analyze_payload.data(), analyze_payload.size(), err);
		REQUIRE(!err.HasError());
		REQUIRE(analyze_doc != nullptr);
		auto aroot = analyze_doc->GetRoot();
		REQUIRE(aroot.IsObject());
		REQUIRE(aroot.GetMember("overlay_kind").GetString() == "ANALYZE_SUCCESS");
		REQUIRE(IsLowerHex64(aroot.GetMember("overlay_digest").GetString()));

		idx_t started_workers = 0;
		aroot.GetMember("worker_targets").IterateArray([&](JSONValue wt) {
			if (wt.GetMember("start_state").GetString() == "STARTED") {
				started_workers++;
			}
		});
		REQUIRE(started_workers == 3);

		idx_t actual_frags = 0;
		aroot.GetMember("fragments_actual").IterateArray([&](JSONValue) { actual_frags++; });
		REQUIRE(actual_frags >= 3);

		idx_t actual_exchanges = 0;
		aroot.GetMember("exchanges_actual").IterateArray([&](JSONValue) { actual_exchanges++; });
		REQUIRE(actual_exchanges >= 2);

		idx_t actual_filters = 0;
		aroot.GetMember("filters_actual").IterateArray([&](JSONValue fa) {
			actual_filters++;
			REQUIRE(fa.GetMember("state").GetString() == "PUBLISHED");
			REQUIRE(fa.GetMember("rows_before").GetUnsignedInteger() >=
			        fa.GetMember("rows_after").GetUnsignedInteger());
			REQUIRE(fa.GetMember("rows_after").GetUnsignedInteger() < 5000);
		});
		REQUIRE(actual_filters >= 1);

		// SHARED_SPOOL mode executes wave-ordered (build before probe) with active Dual-Layer RF pruning & cleanup.
		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlPath(spool_dir.dir) + "'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");
		DistributedQueryExecutionSummary spool_summary;
		run_and_compare(rf_sql, false, "rf_shared_spool", spool_summary);
		uint64_t spool_worker_rows = 0;
		for (const auto &ws : spool_summary.per_worker) {
			spool_worker_rows += ws.rows_produced;
		}
		REQUIRE(spool_worker_rows < 5000);
		REQUIRE(spool_summary.per_filter.size() >= 1);
		REQUIRE(spool_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE((spool_summary.per_filter[0].pruned_rows > 0 || spool_summary.per_filter[0].scan_pushed));
		REQUIRE(CountFilesRecursive(spool_dir.dir) == 0);
		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");

		// Empty build side produces COMPLETE_EMPTY filter pruning 100% of probe rows at storage or pre-shuffle layer.
		const string empty_rf_sql = "SELECT COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		                            "FROM fact_events e JOIN dim_keys d ON e.e_key = d.d_key "
		                            "WHERE d.d_key = d.d_score - 99999";
		DistributedQueryExecutionSummary empty_rf_summary;
		auto empty_rf_res = run_and_compare(empty_rf_sql, false, "rf_complete_empty", empty_rf_summary);
		REQUIRE(empty_rf_res->RowCount() == 1);
		REQUIRE(Cell(*empty_rf_res, 0, 0).GetValue<int64_t>() == 0);
		REQUIRE(Cell(*empty_rf_res, 1, 0).IsNull());
		REQUIRE(empty_rf_summary.per_filter.size() >= 1);
		REQUIRE(empty_rf_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE(empty_rf_summary.per_filter[0].effective_mode == "COMPLETE_EMPTY");
		REQUIRE((empty_rf_summary.per_filter[0].scan_pushed || empty_rf_summary.per_filter[0].rows_before == 36000));
		REQUIRE(empty_rf_summary.per_filter[0].rows_after == 0);

		// VARCHAR join key Runtime Filter (binary collation) actively prunes probe rows bit-exact.
		const string varchar_rf_sql = "SELECT COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		                              "FROM fact_events e JOIN dim_keys d ON e.e_str_key = d.d_str_key "
		                              "WHERE d.d_score < 20";
		DistributedQueryExecutionSummary varchar_rf_summary;
		run_and_compare(varchar_rf_sql, false, "rf_varchar_key", varchar_rf_summary);
		uint64_t varchar_worker_rows = 0;
		for (const auto &ws : varchar_rf_summary.per_worker) {
			varchar_worker_rows += ws.rows_produced;
		}
		REQUIRE(varchar_worker_rows < 5000);
		REQUIRE(varchar_rf_summary.per_filter.size() >= 1);
		REQUIRE(varchar_rf_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE(varchar_rf_summary.per_filter[0].effective_mode == "EXACT_IN_SET");
		REQUIRE((varchar_rf_summary.per_filter[0].pruned_rows > 0 || varchar_rf_summary.per_filter[0].scan_pushed));

		// Adaptive broadcast-to-scan Runtime Filter pushdown: small_dim broadcasts and pushes RF into fact_events scan.
		const string bc_rf_sql = "SELECT COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		                         "FROM fact_events e JOIN small_dim s ON e.e_key = s.s_key "
		                         "WHERE s.s_tag < 5";
		auto bc_doc = fetch_explain_root(bc_rf_sql);
		bool bc_has_broadcast = false;
		bc_doc->GetRoot().GetMember("exchanges").IterateArray([&](JSONValue ex) {
			if (ex.GetMember("distribution").GetString() == "BROADCAST") {
				bc_has_broadcast = true;
			}
		});
		REQUIRE(bc_has_broadcast);
		idx_t bc_filter_count = 0;
		bc_doc->GetRoot().GetMember("filters").IterateArray([&](JSONValue) { bc_filter_count++; });
		REQUIRE(bc_filter_count >= 1);
		DistributedQueryExecutionSummary bc_rf_summary;
		run_and_compare(bc_rf_sql, false, "rf_broadcast_to_scan", bc_rf_summary);
		REQUIRE(bc_rf_summary.per_filter.size() == bc_filter_count);
		REQUIRE(bc_rf_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE(bc_rf_summary.per_filter[0].scan_pushed);

		// High-cardinality (> 5,000 distinct build keys) over HASH_REPARTITION promotes to SPLIT_BLOCK_BLOOM
		// and prunes > 15,000 probe rows before network shuffle (UNION ALL keeps build > BROADCAST threshold).
		const string bloom_rf_sql =
		    "SELECT COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		    "FROM fact_events e JOIN ("
		    "  SELECT d_key, d_score FROM dim_keys UNION ALL SELECT d_key, d_score FROM dim_keys"
		    ") d ON e.e_key = d.d_key "
		    "WHERE (d.d_score % 500) < 220";
		DistributedQueryExecutionSummary bloom_rf_summary;
		run_and_compare(bloom_rf_sql, false, "rf_high_ndv_split_block_bloom", bloom_rf_summary);
		REQUIRE(bloom_rf_summary.per_filter.size() >= 1);
		REQUIRE(bloom_rf_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE(bloom_rf_summary.per_filter[0].effective_mode == "SPLIT_BLOCK_BLOOM");
		REQUIRE(bloom_rf_summary.per_filter[0].pruned_rows > 15000);
		REQUIRE(!bloom_rf_summary.per_filter[0].bypassed);

		// True PhysicalHashJoin(LEFT) (large probe fact_events LEFT OUTER JOIN selective build dim_keys) must NEVER
		// attach a Runtime Filter because unmatched probe rows must be preserved.
		const string loj_sql = "SELECT COUNT(*) AS cnt, COUNT(d.d_score) AS matched "
		                       "FROM fact_events e LEFT OUTER JOIN (SELECT * FROM dim_keys WHERE d_score < 20) d "
		                       "ON e.e_key = d.d_key";
		auto loj_doc = fetch_explain_root(loj_sql);
		idx_t loj_filters = 0;
		loj_doc->GetRoot().GetMember("filters").IterateArray([&](JSONValue) { loj_filters++; });
		REQUIRE(loj_filters == 0);
		DistributedQueryExecutionSummary loj_summary;
		run_and_compare(loj_sql, false, "left_outer_join_no_rf", loj_summary);

		// When DuckDB flips a selective LEFT OUTER JOIN into PhysicalHashJoin(RIGHT) (build=preserved fact_events,
		// probe=non-preserved dim_keys), adaptive RF legally filters the non-preserved probe side bit-exact.
		const string roj_sql = "SELECT COUNT(*) AS cnt, COUNT(d.d_score) AS matched "
		                       "FROM fact_events e LEFT OUTER JOIN dim_keys d ON e.e_key = d.d_key "
		                       "WHERE e.e_key <= 1000";
		DistributedQueryExecutionSummary roj_summary;
		run_and_compare(roj_sql, false, "right_outer_join_flipped_rf", roj_summary);
	}

	// 2. Two-Stage Partial-Final Aggregation (Ungrouped, Empty-Table COUNT(*) == 0, and Grouped with AVG/NULLs).
	{
		const string ungrouped_sql = "SELECT COUNT(*) AS c_all, COUNT(e_val) AS c_nn, SUM(e_val) AS s_val, "
		                             "SUM(e_price) AS s_dec, MIN(e_val) AS mn, MAX(e_val) AS mx, "
		                             "AVG(e_val) AS avg_i, AVG(e_price) AS avg_d FROM fact_events";
		auto ug_doc = fetch_explain_root(ungrouped_sql);
		bool worker_has_ug_agg = false;
		ug_doc->GetRoot().GetMember("fragments").IterateArray([&](JSONValue f) {
			if (f.GetMember("placement").GetString() == "WORKER_COHORT" &&
			    f.GetMember("physical_outline").GetString().find("UNGROUPED_AGGREGATE") != string::npos) {
				worker_has_ug_agg = true;
			}
		});
		REQUIRE(worker_has_ug_agg);

		DistributedQueryExecutionSummary ug_summary;
		run_and_compare(ungrouped_sql, false, "partial_final_ungrouped", ug_summary);
		REQUIRE(ug_summary.total_bytes_exchanged < 16384);
		for (const auto &ws : ug_summary.per_worker) {
			REQUIRE(ws.stages_executed >= 1);
			REQUIRE(ws.rows_produced == 1);
			REQUIRE(ws.bytes_sent > 0);
		}

		// Empty-table ungrouped aggregate MUST return COUNT(*) == 0, COUNT(col) == 0, SUM/MIN/MAX/AVG == NULL.
		const string empty_ug_sql = "SELECT COUNT(*) AS c_all, COUNT(e_val) AS c_nn, SUM(e_val) AS s_val, "
		                            "MIN(e_val) AS mn, MAX(e_val) AS mx, AVG(e_val) AS avg_i "
		                            "FROM fact_events WHERE e_id = e_key - 99999";
		DistributedQueryExecutionSummary empty_ug_summary;
		auto empty_ug_res = run_and_compare(empty_ug_sql, false, "partial_final_ungrouped_empty", empty_ug_summary);
		REQUIRE(empty_ug_res->RowCount() == 1);
		REQUIRE(Cell(*empty_ug_res, 0, 0).GetValue<int64_t>() == 0);
		REQUIRE(Cell(*empty_ug_res, 1, 0).GetValue<int64_t>() == 0);
		REQUIRE(Cell(*empty_ug_res, 2, 0).IsNull());
		REQUIRE(Cell(*empty_ug_res, 3, 0).IsNull());
		REQUIRE(Cell(*empty_ug_res, 4, 0).IsNull());
		REQUIRE(Cell(*empty_ug_res, 5, 0).IsNull());

		// Grouped Partial-Final Aggregation over 36,000 rows -> 8 groups (tiny partial shuffle across 3 Workers).
		const string grouped_sql = "SELECT e_group, COUNT(*) AS c_all, COUNT(e_val) AS c_nn, SUM(e_val) AS s_val, "
		                           "SUM(e_price) AS s_dec, MIN(e_val) AS mn, MAX(e_val) AS mx, "
		                           "AVG(e_val) AS avg_i, AVG(e_price) AS avg_d "
		                           "FROM fact_events GROUP BY e_group ORDER BY e_group";
		auto grp_doc = fetch_explain_root(grouped_sql);
		idx_t worker_hash_agg_frags = 0;
		grp_doc->GetRoot().GetMember("fragments").IterateArray([&](JSONValue f) {
			if (f.GetMember("placement").GetString() == "WORKER_COHORT" &&
			    f.GetMember("physical_outline").GetString().find("HASH_GROUP_BY") != string::npos) {
				worker_hash_agg_frags++;
			}
		});
		REQUIRE(worker_hash_agg_frags >= 2);

		DistributedQueryExecutionSummary grp_summary;
		auto grp_res = run_and_compare(grouped_sql, true, "partial_final_grouped", grp_summary);
		REQUIRE(grp_res->RowCount() == 8);
		REQUIRE(grp_summary.total_bytes_exchanged < 65536);
		for (const auto &ws : grp_summary.per_worker) {
			REQUIRE(ws.stages_executed >= 2);
			REQUIRE(ws.rows_produced > 0);
			REQUIRE(ws.bytes_sent > 0);
		}

		// Files have no distinct counts: DuckDB expects almost as many groups as rows here, but there are 24.
		const string few_groups = EscapeSqlPath(data_dir.dir / "few_groups.parquet");
		QueryOk(con, "COPY (SELECT 'g' || (range % 8) AS g, 'h' || (range % 3) AS h, range AS v FROM range(300000)) "
		             "TO '" +
		                 few_groups + "' (ROW_GROUP_SIZE 50000)");
		DistributedQueryExecutionSummary few_groups_summary;
		auto few_groups_res =
		    run_and_compare("SELECT g, h, sum(v) FROM read_parquet('" + few_groups + "') GROUP BY g, h", false,
		                    "partial_final_few_groups", few_groups_summary);
		REQUIRE(few_groups_res->RowCount() == 24);
		REQUIRE(few_groups_summary.total_bytes_exchanged < 65536);

		// The Workers aggregate first with every function that has a small state, and the results have the same bits as
		// those of a local run.
		const string small_states = "avg((v * 0.37)::DECIMAL(12, 2)), round(stddev(v), 6), bool_and(v > 7), "
		                            "avg(v) FILTER (v % 5 = 1), max(g || v), count(*)";
		for (const string groups : {"", " GROUP BY g, h"}) {
			DistributedQueryExecutionSummary summary;
			run_and_compare("SELECT " + small_states + " FROM read_parquet('" + few_groups + "')" + groups, false,
			                "small_states" + groups, summary);
			REQUIRE(summary.total_bytes_exchanged < 65536);

			// These states hold all values of a group, so the rows are sent.
			for (const string function : {"median(v)", "len(string_agg(g))"}) {
				run_and_compare("SELECT " + function + " FROM read_parquet('" + few_groups + "')" + groups, false,
				                function + groups, summary);
				REQUIRE(summary.total_bytes_exchanged > 300000);
			}
		}
	}

	// 3. Worker-Local PhysicalTopN Pushdown (LIMIT and LIMIT + OFFSET).
	{
		const string topn_sql = "SELECT e_id, e_val, e_price FROM fact_events ORDER BY e_price DESC, e_id ASC LIMIT 10";
		const string topn_off_sql =
		    "SELECT e_id, e_val, e_price FROM fact_events ORDER BY e_price DESC, e_id ASC LIMIT 10 OFFSET 7";

		for (const auto &sql : {topn_sql, topn_off_sql}) {
			auto doc = fetch_explain_root(sql);
			bool worker_has_topn = false;
			doc->GetRoot().GetMember("fragments").IterateArray([&](JSONValue f) {
				if (f.GetMember("placement").GetString() == "WORKER_COHORT" &&
				    f.GetMember("physical_outline").GetString().find("TOP_N") != string::npos) {
					worker_has_topn = true;
				}
			});
			REQUIRE(worker_has_topn);

			DistributedQueryExecutionSummary topn_summary;
			auto res = run_and_compare(sql, true, "worker_local_topn", topn_summary);
			REQUIRE(res->RowCount() == 10);
			REQUIRE(topn_summary.total_bytes_exchanged < 32768);
			for (const auto &ws : topn_summary.per_worker) {
				REQUIRE(ws.stages_executed >= 1);
				REQUIRE(ws.rows_produced > 0);
				REQUIRE(ws.bytes_sent > 0);
			}
		}
	}

	// 4. Co-Partitioned Shuffle Elimination + Runtime Filter + Local TopN all fused in one query.
	{
		const string copart_sql = "SELECT e.e_key, COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		                          "FROM fact_events e JOIN ("
		                          "  SELECT d_key, d_score FROM dim_keys UNION ALL SELECT d_key, d_score FROM dim_keys"
		                          ") d ON e.e_key = d.d_key "
		                          "WHERE (d.d_score % 500) < 20 "
		                          "GROUP BY e.e_key ORDER BY sv DESC, e.e_key ASC LIMIT 20";
		auto doc = fetch_explain_root(copart_sql);
		bool has_fused_join_agg_topn = false;
		doc->GetRoot().GetMember("fragments").IterateArray([&](JSONValue f) {
			if (f.GetMember("placement").GetString() != "WORKER_COHORT") {
				return;
			}
			const string outline = f.GetMember("physical_outline").GetString();
			const bool has_join = outline.find("HASH_JOIN") != string::npos;
			const bool has_agg = (outline.find("HASH_GROUP_BY") != string::npos) ||
			                     (outline.find("PERFECT_HASH_GROUP_BY") != string::npos);
			const bool has_topn = outline.find("TOP_N") != string::npos;
			if (has_join && has_agg && has_topn) {
				has_fused_join_agg_topn = true;
			}
		});
		REQUIRE(has_fused_join_agg_topn);

		// Only 2 HASH exchanges (for the join inputs) + 1 GATHER exchange; ZERO extra HASH exchange for GROUP BY!
		idx_t hash_exchanges = 0;
		doc->GetRoot().GetMember("exchanges").IterateArray([&](JSONValue ex) {
			if (ex.GetMember("distribution").GetString() == "HASH") {
				hash_exchanges++;
			}
		});
		REQUIRE(hash_exchanges == 2);

		DistributedQueryExecutionSummary copart_summary;
		auto res = run_and_compare(copart_sql, true, "copart_join_agg_topn", copart_summary);
		REQUIRE(res->RowCount() == 20);
		REQUIRE(copart_summary.per_filter.size() >= 1);
		REQUIRE(copart_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE((copart_summary.per_filter[0].pruned_rows > 0 || copart_summary.per_filter[0].scan_pushed));
		uint64_t copart_worker_rows = 0;
		for (const auto &ws : copart_summary.per_worker) {
			REQUIRE(ws.stages_executed >= 1);
			REQUIRE(ws.rows_produced > 0);
			REQUIRE(ws.bytes_sent > 0);
			copart_worker_rows += ws.rows_produced;
		}
		// 2x UNION ALL dim_keys contributes 4,800 rows + 1,440 surviving fact_events + 60 local top-20 = ~6,300
		// vs ~40,860 unpruned, proving >34,000 probe rows were pruned before shuffle.
		REQUIRE(copart_worker_rows < 10000);
	}

	REQUIRE(Cell(*QueryOk(w2_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}

//===--------------------------------------------------------------------===//
// Comprehensive Coverage: Joins, Aggregations, Windows, Delim/Recursive CTE,
// LateMaterialization, Adaptive RF Bypass, EXPLAIN, and Error Propagation
//===--------------------------------------------------------------------===//

TEST_CASE("Distributed execution operator, aggregation, adaptive RF bypass, and error coverage",
          "[duckskein][cluster][distributed_execution][coverage]") {
	ScopedTempDir data_dir("duckskein_cov_data");
	ScopedTempDir spool_dir("duckskein_cov_spool");

	// Generate 6-file partitioned Parquet tables (fact_events: 36,000 rows, dim_keys: 60,000 rows,
	// small_dim: 2,400 rows) and 1-file replicated Parquet tables (small_rep: 50 rows, small_rep2: 40 rows).
	{
		DuckDB gen_db(nullptr);
		Connection gen_con(gen_db);
		if (!gen_db.ExtensionIsLoaded("parquet")) {
			(void)gen_con.Query("LOAD parquet");
		}
		for (int p = 0; p < 6; p++) {
			const int64_t f_lo = static_cast<int64_t>(p) * 6000 + 1;
			const int64_t f_hi = static_cast<int64_t>(p + 1) * 6000;
			const string f_path = EscapeSqlPath(data_dir.dir / ("fact_events_part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format(
			                     "COPY ("
			                     "  SELECT i::BIGINT AS e_id,"
			                     "         ((i %% 12000) + 1)::INTEGER AS e_key,"
			                     "         ('k_' || CAST(((i %% 12000) + 1) AS VARCHAR)) AS e_str_key,"
			                     "         (i %% 8)::INTEGER AS e_group,"
			                     "         (i %% 8)::UTINYINT AS e_tiny,"
			                     "         (i %% 20)::SMALLINT AS e_small,"
			                     "         CASE WHEN i %% 10 = 0 THEN NULL ELSE (i %% 100)::INTEGER END AS e_val,"
			                     "         CAST((i %% 50) + 0.25 AS DECIMAL(10, 2)) AS e_price,"
			                     "         CAST((i %% 25) + 0.5 AS DOUBLE) AS e_dbl,"
			                     "         (DATE '2024-01-01' + CAST(i %% 365 AS INTEGER)) AS e_date,"
			                     "         CAST(DATE '2024-01-01' + CAST(i %% 365 AS INTEGER) AS TIMESTAMP) AS e_ts"
			                     "  FROM range(%lld, %lld) t(i)"
			                     ") TO '%s' (FORMAT PARQUET)",
			                     f_lo, f_hi + 1, f_path.c_str()));

			const int64_t d_lo = static_cast<int64_t>(p) * 10000 + 1;
			const int64_t d_hi = static_cast<int64_t>(p + 1) * 10000;
			const string d_path = EscapeSqlPath(data_dir.dir / ("dim_keys_part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY ("
			                                    "  SELECT ((i %% 12000) + 1)::INTEGER AS d_key,"
			                                    "         ('k_' || CAST(((i %% 12000) + 1) AS VARCHAR)) AS d_str_key,"
			                                    "         (i %% 8)::UTINYINT AS d_tiny,"
			                                    "         (i %% 500)::INTEGER AS d_score,"
			                                    "         CAST((i %% 25) + 0.5 AS DOUBLE) AS d_dbl"
			                                    "  FROM range(%lld, %lld) t(i)"
			                                    ") TO '%s' (FORMAT PARQUET)",
			                                    d_lo, d_hi + 1, d_path.c_str()));

			const int64_t s_lo = static_cast<int64_t>(p) * 400 + 1;
			const int64_t s_hi = static_cast<int64_t>(p + 1) * 400;
			const string s_path = EscapeSqlPath(data_dir.dir / ("small_dim_part_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY ("
			                                    "  SELECT i::INTEGER AS s_key,"
			                                    "         (i %% 8)::UTINYINT AS s_tiny,"
			                                    "         (i %% 100)::INTEGER AS s_tag,"
			                                    "         CAST((i %% 25) + 0.5 AS DOUBLE) AS s_dbl"
			                                    "  FROM range(%lld, %lld) t(i)"
			                                    ") TO '%s' (FORMAT PARQUET)",
			                                    s_lo, s_hi + 1, s_path.c_str()));
		}

		const string rep1_path = EscapeSqlPath(data_dir.dir / "small_rep.parquet");
		QueryOk(gen_con, StringUtil::Format("COPY ("
		                                    "  SELECT i::INTEGER AS r_key,"
		                                    "         (i %% 8)::UTINYINT AS r_tiny,"
		                                    "         (i * 3)::INTEGER AS r_val,"
		                                    "         ('r_' || CAST(i AS VARCHAR)) AS r_str,"
		                                    "         (DATE '2024-01-01' + CAST(i AS INTEGER)) AS r_date"
		                                    "  FROM range(1, 51) t(i)"
		                                    ") TO '%s' (FORMAT PARQUET)",
		                                    rep1_path.c_str()));

		const string rep2_path = EscapeSqlPath(data_dir.dir / "small_rep2.parquet");
		QueryOk(gen_con, StringUtil::Format("COPY ("
		                                    "  SELECT i::INTEGER AS r2_key,"
		                                    "         (i * 5)::INTEGER AS r2_val"
		                                    "  FROM range(1, 41) t(i)"
		                                    ") TO '%s' (FORMAT PARQUET)",
		                                    rep2_path.c_str()));
	}

	const auto ports = PickFreeLoopbackPorts(3);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	const string w1_ep = "127.0.0.1:" + std::to_string(ports[1]);
	const string w2_ep = "127.0.0.1:" + std::to_string(ports[2]);

	DuckDB coord_db(nullptr);
	DuckDB worker1_db(nullptr);
	DuckDB worker2_db(nullptr);
	LoadDuckSkeinFull(coord_db);
	LoadDuckSkeinFull(worker1_db);
	LoadDuckSkeinFull(worker2_db);

	Connection con(coord_db);
	Connection w1_con(worker1_db);
	Connection w2_con(worker2_db);

	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_start_worker('" + coord_ep + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + w1_ep + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w2_con, "CALL duckskein_start_worker('" + w2_ep + "')"), 0, 0).ToString() == "READY");

	QueryOk(con, "CALL duckskein_create_cluster('cov3')");
	QueryOk(con, "CALL duckskein_add_worker('cov3', '" + w1_ep + "')");
	QueryOk(con, "CALL duckskein_add_worker('cov3', '" + w2_ep + "')");

	const string fact_glob = EscapeSqlPath(data_dir.dir / "fact_events_part_*.parquet");
	const string dim_glob = EscapeSqlPath(data_dir.dir / "dim_keys_part_*.parquet");
	const string small_dim_glob = EscapeSqlPath(data_dir.dir / "small_dim_part_*.parquet");
	const string rep1_file = EscapeSqlPath(data_dir.dir / "small_rep.parquet");
	const string rep2_file = EscapeSqlPath(data_dir.dir / "small_rep2.parquet");
	const string fact_part0 = EscapeSqlPath(data_dir.dir / "fact_events_part_0.parquet");

	QueryOk(con, "CREATE VIEW fact_events AS SELECT * FROM read_parquet('" + fact_glob + "')");
	QueryOk(con, "CREATE VIEW dim_keys AS SELECT * FROM read_parquet('" + dim_glob + "')");
	QueryOk(con, "CREATE VIEW small_dim AS SELECT * FROM read_parquet('" + small_dim_glob + "')");
	QueryOk(con, "CREATE VIEW small_rep AS SELECT * FROM read_parquet('" + rep1_file + "')");
	QueryOk(con, "CREATE VIEW small_rep2 AS SELECT * FROM read_parquet('" + rep2_file + "')");
	QueryOk(con, "CREATE TABLE local_keys AS SELECT i::INTEGER AS k FROM range(1, 11) t(i)");
	QueryOk(con, "CREATE TABLE local_tiny AS SELECT i::UTINYINT AS t_tiny FROM range(0, 8) t(i)");

	auto run_and_compare_exact = [&](const string &sql, bool ordered, const string &label) {
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'cov3'");
		auto actual = QueryOk(con, sql);
		AssertResultsEqual(*expected, *actual, ordered, label);
		return actual;
	};

	auto run_and_compare_dist = [&](const string &sql, bool ordered, const string &label,
	                                DistributedQueryExecutionSummary &out_summary) {
		DistributedQueryExecutionSummary before_summary;
		const bool had_before =
		    DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, before_summary);

		auto actual = run_and_compare_exact(sql, ordered, label);

		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, out_summary));
		if (had_before) {
			REQUIRE(out_summary.query_id != before_summary.query_id);
		}
		REQUIRE(out_summary.per_worker.size() == 3);
		REQUIRE(out_summary.total_worker_optimizer_invocations == 0);
		return actual;
	};

	// 1. Join & Fragmenter Coverage Suite.
	{
		DistributedQueryExecutionSummary summary;

		// MARK join with OR predicate and MARK join on a HASH_PARTITIONED LHS.
		run_and_compare_dist("SELECT COUNT(*) FROM fact_events e "
		                     "WHERE e.e_key IN (SELECT d_key FROM dim_keys WHERE d_score < 20) OR e.e_val > 90",
		                     false, "mark_join_or", summary);
		run_and_compare_dist("SELECT g.e_key, (g.e_key IN (SELECT d_key FROM dim_keys WHERE d_score < 20)) AS mk "
		                     "FROM (SELECT e_key, SUM(e_val) AS sv FROM fact_events GROUP BY e_key) g "
		                     "WHERE g.e_key <= 40 ORDER BY g.e_key",
		                     true, "mark_join_hash_partitioned_lhs", summary);

		// RIGHT_SEMI, RIGHT_ANTI, RIGHT OUTER, FULL OUTER, REPLICATED+REPLICATED, and LEFT_BROADCAST joins.
		run_and_compare_dist("SELECT COUNT(*) FROM small_dim s "
		                     "WHERE EXISTS (SELECT 1 FROM fact_events e WHERE e.e_key = s.s_key)",
		                     false, "right_semi_join", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM small_dim s "
		                     "WHERE NOT EXISTS (SELECT 1 FROM fact_events e WHERE e.e_key = s.s_key)",
		                     false, "right_anti_join", summary);
		run_and_compare_dist("SELECT COUNT(*), COUNT(s.s_tag) FROM small_dim s "
		                     "RIGHT OUTER JOIN fact_events e ON s.s_key = e.e_key WHERE e.e_id <= 5000",
		                     false, "right_outer_join", summary);
		run_and_compare_dist("SELECT COUNT(*), COUNT(e.e_val), COUNT(d.d_score) "
		                     "FROM (SELECT e_key, e_val FROM fact_events WHERE e_id <= 3000) e "
		                     "FULL OUTER JOIN (SELECT d_key, d_score FROM dim_keys WHERE d_score < 25) d "
		                     "ON e.e_key = d.d_key",
		                     false, "full_outer_join", summary);
		run_and_compare_dist("SELECT r1.r_key, r2.r2_val FROM small_rep r1 "
		                     "JOIN small_rep2 r2 ON r1.r_key = r2.r2_key ORDER BY r1.r_key",
		                     true, "replicated_replicated_join", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM small_dim s JOIN fact_events e ON s.s_key = e.e_key "
		                     "WHERE s.s_tag < 10",
		                     false, "small_dim_fact_join", summary);

		// Controlled join build/probe orientations for REPLICATED(LHS)+PARTITIONED/HASH_PARTITIONED(RHS),
		// LEFT_BROADCAST (INNER & RIGHT), and right_co_part (orig_left * 2 < orig_right).
		QueryOk(con, "SET disabled_optimizers = 'build_side_probe_side'");
		run_and_compare_dist("SELECT COUNT(*), SUM(e.e_val) FROM small_rep r "
		                     "JOIN fact_events e ON r.r_key = e.e_key",
		                     false, "replicated_lhs_partitioned_rhs", summary);
		run_and_compare_dist("SELECT r.r_key, g.sv FROM small_rep r "
		                     "JOIN (SELECT e_key, SUM(e_val) AS sv FROM fact_events GROUP BY e_key) g "
		                     "ON r.r_key = g.e_key ORDER BY r.r_key",
		                     true, "replicated_lhs_hash_partitioned_rhs", summary);
		run_and_compare_dist("SELECT COUNT(*), SUM(e.e_val) FROM small_dim s "
		                     "JOIN fact_events e ON s.s_key = e.e_key WHERE s.s_tag < 10",
		                     false, "left_broadcast_inner", summary);
		run_and_compare_dist("SELECT COUNT(*), COUNT(s.s_tag) FROM small_dim s "
		                     "RIGHT OUTER JOIN fact_events e ON s.s_key = e.e_key WHERE e.e_id <= 5000",
		                     false, "left_broadcast_right_outer", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM fact_events e "
		                     "JOIN (SELECT d_key, BIT_XOR(d_score) AS bx FROM ("
		                     "  SELECT d_key, d_score FROM dim_keys UNION ALL SELECT d_key, d_score FROM dim_keys"
		                     ") GROUP BY d_key) d ON e.e_key = d.d_key",
		                     false, "right_co_part_lhs_rf", summary);
		QueryOk(con, "RESET disabled_optimizers");

		// TraceColumnDownToSource: PROJECTION expression, HASH_GROUP_BY agg output, PERFECT_HASH_GROUP_BY
		// group & agg outputs, and outer-join LHS/RHS padding guards.
		run_and_compare_dist("SELECT COUNT(*) FROM (SELECT e_key + 1 AS k, e_val FROM fact_events) e "
		                     "JOIN small_dim s ON e.k = s.s_key",
		                     false, "trace_projection_non_bound_ref", summary);
		run_and_compare_dist(
		    "SELECT COUNT(*) FROM (SELECT e_key, BIT_XOR(e_val) AS bx FROM fact_events GROUP BY e_key) g "
		    "JOIN small_dim s ON g.bx = s.s_key",
		    false, "trace_hash_group_by_agg_col", summary);
		run_and_compare_dist("SELECT g.e_tiny, g.bx, COUNT(*) AS cnt "
		                     "FROM (SELECT e_tiny, BIT_XOR(e_val) AS bx FROM fact_events GROUP BY e_tiny) g "
		                     "JOIN small_dim s ON g.e_tiny = s.s_tiny GROUP BY g.e_tiny, g.bx ORDER BY g.e_tiny",
		                     true, "trace_perfect_hash_group_by_group_col", summary);
		run_and_compare_dist("SELECT COUNT(*) "
		                     "FROM (SELECT e_tiny, BIT_XOR(e_val) AS bx FROM fact_events GROUP BY e_tiny) g "
		                     "JOIN small_dim s ON g.bx = s.s_key",
		                     false, "trace_perfect_hash_group_by_agg_col", summary);

		QueryOk(con, "SET disabled_optimizers = 'outer_join_simplification,filter_pushdown'");
		run_and_compare_dist("SELECT COUNT(*) FROM ("
		                     "  SELECT e.e_key, d.d_key FROM (SELECT e_key FROM fact_events WHERE e_id <= 3000) e "
		                     "  FULL OUTER JOIN (SELECT d_key FROM dim_keys WHERE d_score < 20) d ON e.e_key = d.d_key"
		                     ") t JOIN small_dim s ON t.e_key = s.s_key",
		                     false, "trace_full_outer_lhs_guard", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM ("
		                     "  SELECT e.e_key, d.d_key FROM (SELECT e_key FROM fact_events WHERE e_id <= 3000) e "
		                     "  LEFT OUTER JOIN (SELECT d_key FROM dim_keys WHERE d_score < 20) d ON e.e_key = d.d_key"
		                     ") t JOIN small_dim s ON t.d_key = s.s_key",
		                     false, "trace_left_outer_rhs_guard", summary);
		QueryOk(con, "RESET disabled_optimizers");

		// Expression join condition + non-comparison residual, non-binary collation fallback, unsupported RF DOUBLE
		// keys (both HASH_REPARTITION and BROADCAST), and multi-way join RF hopping/dedup.
		run_and_compare_dist(
		    "SELECT COUNT(*) FROM fact_events e "
		    "JOIN (SELECT d_key, d_score FROM dim_keys UNION ALL SELECT d_key, d_score FROM dim_keys) d "
		    "ON e.e_key = d.d_key AND (e.e_val + 1) = (d.d_score + 1) AND (e.e_val + d.d_score) % 2 = 0 "
		    "WHERE d.d_score < 50",
		    false, "hash_join_expr_and_residual", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM fact_events e JOIN dim_keys d "
		                     "ON (e.e_str_key COLLATE NOCASE) = (d.d_str_key COLLATE NOCASE) "
		                     "WHERE e.e_id <= 200 AND d.d_score < 5",
		                     false, "hash_join_non_binary_collation_fallback", summary);
		run_and_compare_dist(
		    "SELECT COUNT(*) FROM fact_events e "
		    "JOIN (SELECT d_dbl, d_score FROM dim_keys UNION ALL SELECT d_dbl, d_score FROM dim_keys) d "
		    "ON e.e_dbl = d.d_dbl WHERE e.e_id <= 50",
		    false, "hash_join_double_unsupported_rf", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM fact_events e JOIN small_dim s "
		                     "ON e.e_dbl = s.s_dbl WHERE e.e_id <= 200",
		                     false, "broadcast_join_double_unsupported_rf", summary);
		run_and_compare_dist("SELECT COUNT(*) FROM fact_events e "
		                     "JOIN dim_keys d1 ON e.e_key = d1.d_key AND e.e_key = d1.d_key "
		                     "JOIN dim_keys d2 ON d1.d_key = d2.d_key "
		                     "WHERE d1.d_score < 10 AND d2.d_score < 10",
		                     false, "multiway_join_rf_hop_and_dedup", summary);

		// LEFT_DELIM_JOIN & RIGHT_DELIM_JOIN (both distributed and local outer inputs; disable delim_join_as_cte
		// so DuckDB materializes PhysicalLeftDelimJoin and PhysicalRightDelimJoin instead of CTE rewrites).
		QueryOk(con, "SET delim_join_as_cte = false");
		run_and_compare_dist("SELECT e.e_id, ("
		                     "  SELECT MAX(d.d_score) FROM dim_keys d WHERE d.d_key = e.e_key AND d.d_score < e.e_val"
		                     ") AS top_s FROM fact_events e WHERE e.e_id <= 25 ORDER BY e.e_id",
		                     true, "left_delim_join_parquet_lhs", summary);
		run_and_compare_dist("SELECT l.k, ("
		                     "  SELECT MAX(d.d_score) FROM dim_keys d WHERE d.d_key = l.k AND d.d_score < l.k * 20"
		                     ") AS top_s FROM local_keys l ORDER BY l.k",
		                     true, "left_delim_join_local_lhs", summary);
		run_and_compare_dist(
		    "SELECT s.s_key, lat.e_id FROM small_dim s, "
		    "LATERAL (SELECT e.e_id FROM fact_events e WHERE e.e_key = s.s_key AND e.e_val > s.s_tag) lat "
		    "WHERE s.s_key <= 5 ORDER BY s.s_key, lat.e_id",
		    true, "right_delim_join_parquet_lhs", summary);
		run_and_compare_dist("SELECT l.k, lat.e_id FROM local_keys l, "
		                     "LATERAL (SELECT e.e_id FROM fact_events e WHERE e.e_key = l.k AND e.e_val > l.k * 5) lat "
		                     "WHERE l.k <= 5 ORDER BY l.k, lat.e_id",
		                     true, "right_delim_join_local_lhs", summary);
		QueryOk(con, "RESET delim_join_as_cte");

		// WITH RECURSIVE (Parquet anchor, local anchor + Parquet join, and USING KEY RECURSIVE_KEY_CTE).
		run_and_compare_dist("WITH RECURSIVE r(k, depth) AS ("
		                     "  SELECT e_key, 1 FROM fact_events WHERE e_id <= 10 "
		                     "  UNION ALL "
		                     "  SELECT k + 1, depth + 1 FROM r WHERE depth < 3"
		                     ") SELECT k, depth FROM r ORDER BY depth, k",
		                     true, "recursive_cte_parquet_anchor", summary);
		run_and_compare_dist("WITH RECURSIVE r(k, depth) AS ("
		                     "  SELECT k, 1 FROM local_keys WHERE k <= 5 "
		                     "  UNION ALL "
		                     "  SELECT k + 1, depth + 1 FROM r WHERE depth < 3"
		                     ") SELECT r.k, r.depth, COUNT(e.e_id) AS cnt "
		                     "FROM r JOIN fact_events e ON r.k = e.e_key "
		                     "GROUP BY r.k, r.depth ORDER BY r.depth, r.k",
		                     true, "recursive_cte_local_anchor", summary);
		run_and_compare_exact("WITH RECURSIVE r(k, depth) USING KEY (k) AS ("
		                      "  SELECT e_key, 1 FROM fact_events WHERE e_id <= 5 "
		                      "  UNION "
		                      "  SELECT k + 100000, depth + 1 FROM r WHERE depth < 3"
		                      ") SELECT k, depth FROM r ORDER BY k",
		                      true, "recursive_key_cte_using_key");

		// UNION ALL (all-REPLICATED, PARTITIONED+LOCAL, PARTITIONED+DUMMY/VALUES), UNNEST, and non-serializable scan.
		run_and_compare_dist("SELECT r_key AS k FROM small_rep UNION ALL SELECT r2_key AS k FROM small_rep2 ORDER BY k",
		                     true, "union_all_replicated", summary);
		run_and_compare_dist("SELECT e_id AS k FROM fact_events WHERE e_id <= 10 "
		                     "UNION ALL SELECT k FROM local_keys ORDER BY k",
		                     true, "union_all_mixed_local", summary);
		run_and_compare_dist("SELECT e_id AS k FROM fact_events WHERE e_id <= 10 "
		                     "UNION ALL SELECT 99999 AS k "
		                     "UNION ALL SELECT x FROM (VALUES (100001), (100002)) t(x) ORDER BY k",
		                     true, "union_all_dummy_and_values", summary);
		run_and_compare_dist("SELECT g.e_key, UNNEST([g.cnt, g.cnt + 1]) AS u "
		                     "FROM (SELECT e_key, COUNT(*) AS cnt FROM fact_events GROUP BY e_key) g "
		                     "WHERE g.e_key <= 20 ORDER BY g.e_key, u",
		                     true, "unnest_over_hash_partitioned", summary);
		RequireRunsLocally(
		    con, "SELECT COUNT(*) FROM fact_events e CROSS JOIN duckskein_clusters() c WHERE e.e_id <= 10",
		    "table function \"duckskein_clusters\" cannot be sent to a Worker", "function_without_codec");

		// A filter on a struct field travels in the scan, with the struct type of its function.
		const string struct_path = EscapeSqlPath(data_dir.dir / "struct_rows.parquet");
		QueryOk(con, "SET duckskein_execution = 'off'");
		QueryOk(con, "COPY (SELECT i AS id, {'a': i % 50, 'b': 21} AS s FROM range(100) t(i)) TO '" + struct_path +
		                 "' (FORMAT PARQUET)");
		run_and_compare_dist("SELECT * FROM read_parquet('" + struct_path + "') WHERE s.a = 42 ORDER BY id", true,
		                     "struct_field_filter", summary);

		// WINDOW: REPLICATED, co-partitioned 0-shuffle, hash-repartitioned, global fallback, expression PARTITION BY,
		// non-binary collation PARTITION BY, and multi-window with different PARTITION BY keys.
		run_and_compare_dist("SELECT r_key, ROW_NUMBER() OVER (PARTITION BY r_tiny ORDER BY r_key) AS rn "
		                     "FROM small_rep ORDER BY r_key",
		                     true, "window_replicated", summary);
		run_and_compare_dist("SELECT g.e_key, g.sv, ROW_NUMBER() OVER (PARTITION BY g.e_key ORDER BY g.sv DESC) AS rn "
		                     "FROM (SELECT e_key, SUM(e_val) AS sv FROM fact_events GROUP BY e_key) g "
		                     "WHERE g.e_key <= 40 ORDER BY g.e_key",
		                     true, "window_copartitioned_zero_shuffle", summary);
		run_and_compare_dist("SELECT e_id, e_group, SUM(e_val) OVER (PARTITION BY e_group) AS gs "
		                     "FROM fact_events WHERE e_id <= 100 ORDER BY e_id",
		                     true, "window_hash_repartitioned", summary);
		run_and_compare_dist("SELECT e_id, ROW_NUMBER() OVER (ORDER BY e_id) AS rn "
		                     "FROM fact_events WHERE e_id <= 30 ORDER BY e_id",
		                     true, "window_global_coordinator_fallback", summary);
		run_and_compare_dist("SELECT e_id, ROW_NUMBER() OVER (PARTITION BY e_group + 1 ORDER BY e_id) AS rn "
		                     "FROM fact_events WHERE e_id <= 30 ORDER BY e_id",
		                     true, "window_expr_partition_fallback", summary);
		run_and_compare_dist(
		    "SELECT e_id, ROW_NUMBER() OVER (PARTITION BY e_str_key COLLATE NOCASE ORDER BY e_id) AS rn "
		    "FROM fact_events WHERE e_id <= 30 ORDER BY e_id",
		    true, "window_collation_partition_fallback", summary);
		run_and_compare_dist("SELECT e_id, SUM(e_val) OVER (PARTITION BY e_group) AS s1, "
		                     "COUNT(*) OVER (PARTITION BY e_key) AS c2 "
		                     "FROM fact_events WHERE e_id <= 40 ORDER BY e_id",
		                     true, "window_different_partition_keys", summary);

		// LateMaterialization ORDER BY (non-identity reordered projections + filter + OFFSET, SELECT *, 1-file rep,
		// REPLICATED TopN, LIMIT 0, plain SELECT * LIMIT 5 hitting file_index, duplicate path, and SEMI-TopN guards).
		run_and_compare_dist("SELECT e_date, e_str_key, e_val, e_id FROM fact_events "
		                     "WHERE e_val > 20 AND (e_id % 7) <> 0 "
		                     "ORDER BY e_price DESC, e_id ASC LIMIT 10 OFFSET 3",
		                     true, "late_mat_reordered_proj_filter_offset", summary);
		run_and_compare_dist("SELECT * FROM fact_events ORDER BY e_price DESC, e_id ASC LIMIT 10", true,
		                     "late_mat_select_star", summary);
		run_and_compare_dist("SELECT * FROM small_rep ORDER BY r_val DESC, r_key ASC LIMIT 5", true,
		                     "late_mat_single_file_replicated", summary);
		run_and_compare_dist("SELECT r_key, r_val FROM small_rep ORDER BY r_val DESC, r_key ASC LIMIT 3", true,
		                     "topn_replicated", summary);
		auto lim0_res =
		    run_and_compare_exact("SELECT e_id, e_val FROM fact_events ORDER BY e_id LIMIT 0", true, "topn_limit_zero");
		REQUIRE(lim0_res->RowCount() == 0);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'cov3'");
		auto star_lim_res = QueryOk(con, "SELECT * FROM fact_events LIMIT 5");
		REQUIRE(star_lim_res->RowCount() == 5);

		RequireRunsLocally(con, "SELECT COUNT(e_id) FROM read_parquet(['" + fact_part0 + "', '" + fact_part0 + "'])",
		                   "a scan reads the same file more than once", "duplicate_file_path");
		run_and_compare_dist("SELECT a.e_id, a.e_val FROM fact_events a "
		                     "SEMI JOIN (SELECT e_id FROM fact_events ORDER BY e_id LIMIT 5) b "
		                     "ON a.e_id = b.e_id ORDER BY a.e_id, a.e_val",
		                     true, "order_semi_topn_order_count_mismatch", summary);
		run_and_compare_dist("SELECT a.e_id, a.e_val FROM fact_events a "
		                     "SEMI JOIN (SELECT e_id FROM fact_events ORDER BY e_id DESC LIMIT 5) b "
		                     "ON a.e_id = b.e_id ORDER BY a.e_id ASC",
		                     true, "order_semi_topn_order_dir_mismatch", summary);
		run_and_compare_dist("SELECT a.e_id, a.e_val FROM fact_events a "
		                     "SEMI JOIN (SELECT e.e_key FROM fact_events e JOIN small_dim s ON e.e_key = s.s_key "
		                     "ORDER BY e.e_key LIMIT 5) b ON a.e_key = b.e_key ORDER BY a.e_key, a.e_id",
		                     true, "order_semi_topn_non_leaf_key_scan", summary);
		run_and_compare_dist("SELECT a.e_id, a.e_val, a.e_str_key FROM fact_events a "
		                     "SEMI JOIN (SELECT e_id FROM fact_events ORDER BY e_id LIMIT 5) b "
		                     "ON a.e_id = b.e_id ORDER BY a.e_id",
		                     true, "order_semi_topn_without_file_index", summary);
	}

	// 2. Aggregation, PerfectHashAggregate, Collation, & Adaptive Low-Selectivity Bypass Suite.
	{
		DistributedQueryExecutionSummary summary;

		// Ungrouped filtered AVG/SUM/COUNT + VARCHAR/DATE MIN/MAX (hits TrySplitPartialFinalUngroupedAggregate avg).
		run_and_compare_dist("SELECT AVG(e_val) FILTER (WHERE e_group < 4) AS a_i,"
		                     "       AVG(e_price) FILTER (WHERE e_group >= 4) AS a_d,"
		                     "       AVG(e_small) FILTER (WHERE e_group < 4) AS a_s,"
		                     "       AVG(e_tiny) FILTER (WHERE e_group < 4) AS a_t,"
		                     "       SUM(e_val) FILTER (WHERE e_group < 4) AS s_i,"
		                     "       COUNT(e_val) FILTER (WHERE e_group >= 4) AS c_i,"
		                     "       MIN(e_str_key) AS mn_s, MAX(e_str_key) AS mx_s,"
		                     "       MIN(e_date) AS mn_dt, MAX(e_date) AS mx_dt "
		                     "FROM fact_events",
		                     false, "ungrouped_filtered_avg_and_types", summary);

		// Ungrouped fallbacks: COUNT(DISTINCT), AVG(TIMESTAMP), ordered STRING_AGG, and MEDIAN.
		run_and_compare_dist("SELECT COUNT(DISTINCT e_key) AS dc FROM fact_events", false, "ungrouped_count_distinct",
		                     summary);
		run_and_compare_dist("SELECT AVG(e_ts) FILTER (WHERE e_group < 4) AS avg_ts FROM fact_events", false,
		                     "ungrouped_avg_timestamp_fallback", summary);
		run_and_compare_dist(
		    "SELECT STRING_AGG(CAST(e_group AS VARCHAR), ',' ORDER BY e_id) AS sa, MEDIAN(e_val) AS md "
		    "FROM fact_events WHERE e_id <= 50",
		    false, "ungrouped_string_agg_median_fallback", summary);

		// Grouped filtered aggregates (hits clone_restored_filter across SUM/COUNT/MIN/MAX/AVG).
		run_and_compare_dist("SELECT e_group,"
		                     "       SUM(e_val) FILTER (WHERE e_key <= 6000) AS s_f,"
		                     "       COUNT(e_val) FILTER (WHERE e_key > 6000) AS c_f,"
		                     "       MIN(e_val) FILTER (WHERE e_key <= 6000) AS mn_f,"
		                     "       MAX(e_val) FILTER (WHERE e_key > 6000) AS mx_f,"
		                     "       AVG(e_val) FILTER (WHERE e_key <= 6000) AS a_f,"
		                     "       MIN(e_str_key) AS mn_s, MAX(e_date) AS mx_dt "
		                     "FROM fact_events GROUP BY e_group ORDER BY e_group",
		                     true, "grouped_filtered_partial_final", summary);

		// Grouped fallbacks: AVG(TIMESTAMP), cast-wrapped SUM/AVG children, COUNT(DISTINCT), STRING_AGG, ROLLUP,
		// expression group key, REPLICATED HASH_GROUP_BY, and LIST/ARRAY/STRUCT/NOCASE collation checks.
		run_and_compare_dist("SELECT e_group, AVG(e_ts) AS avg_ts FROM fact_events GROUP BY e_group ORDER BY e_group",
		                     true, "grouped_avg_timestamp_fallback", summary);
		run_and_compare_dist("SELECT e_group, SUM(e_tiny) AS s_t, ROUND(AVG(e_val::FLOAT), 4) AS a_f "
		                     "FROM fact_events GROUP BY e_group ORDER BY e_group",
		                     true, "grouped_cast_wrapped_agg_children", summary);
		run_and_compare_dist("SELECT e_group, COUNT(DISTINCT e_key) AS dc, MEDIAN(e_val) AS md "
		                     "FROM fact_events GROUP BY e_group ORDER BY e_group",
		                     true, "grouped_distinct_and_median_fallback", summary);
		run_and_compare_dist("SELECT e_group, STRING_AGG(CAST(e_tiny AS VARCHAR), ',' ORDER BY e_id) AS sa "
		                     "FROM fact_events WHERE e_id <= 80 GROUP BY e_group ORDER BY e_group",
		                     true, "grouped_string_agg_fallback", summary);
		run_and_compare_dist("SELECT e_group, e_key % 3 AS k3, COUNT(*) AS cnt "
		                     "FROM fact_events GROUP BY ROLLUP(e_group, e_key % 3) "
		                     "ORDER BY 1 NULLS LAST, 2 NULLS LAST",
		                     true, "grouped_rollup_fallback", summary);
		run_and_compare_dist("SELECT e_group + 1 AS gp1, COUNT(*) AS cnt "
		                     "FROM fact_events GROUP BY e_group + 1 ORDER BY gp1",
		                     true, "grouped_expr_key", summary);
		run_and_compare_dist("SELECT r_str, COUNT(*) AS cnt FROM small_rep GROUP BY r_str ORDER BY r_str", true,
		                     "grouped_replicated_hash_agg", summary);
		run_and_compare_dist("SELECT e_str_key COLLATE NOCASE AS sk, COUNT(*) AS cnt "
		                     "FROM fact_events WHERE e_id <= 120 GROUP BY sk ORDER BY sk",
		                     true, "grouped_non_binary_collation", summary);
		run_and_compare_dist("SELECT [e_str_key] AS lk, COUNT(*) AS cnt "
		                     "FROM fact_events WHERE e_id <= 60 GROUP BY lk ORDER BY lk",
		                     true, "grouped_list_key", summary);
		run_and_compare_dist("SELECT [e_str_key]::VARCHAR[1] AS ak, COUNT(*) AS cnt "
		                     "FROM fact_events WHERE e_id <= 60 GROUP BY ak ORDER BY ak",
		                     true, "grouped_array_key", summary);
		run_and_compare_dist("SELECT {'a': e_str_key, 'b': e_group} AS sk_bin, COUNT(*) AS cnt "
		                     "FROM fact_events WHERE e_id <= 60 GROUP BY sk_bin ORDER BY sk_bin",
		                     true, "grouped_struct_binary_key", summary);
		run_and_compare_dist("SELECT {'a': e_str_key, 'b': e_str_key COLLATE NOCASE} AS sk_nc, COUNT(*) AS cnt "
		                     "FROM fact_events WHERE e_id <= 60 GROUP BY sk_nc ORDER BY sk_nc",
		                     true, "grouped_struct_non_binary_key", summary);

		// PhysicalPerfectHashAggregate (UTINYINT group): partial-final, REPLICATED, LOCAL_ONLY, co-partitioned
		// 0-shuffle, and non-splittable HASH_REPARTITION fallback.
		run_and_compare_dist("SELECT e_tiny, COUNT(*) AS cnt, SUM(e_val) AS sv, AVG(e_price) AS ap "
		                     "FROM fact_events GROUP BY e_tiny ORDER BY e_tiny",
		                     true, "perfect_hash_agg_partial_final", summary);
		run_and_compare_dist("SELECT r_tiny, COUNT(*) AS cnt, SUM(r_val) AS sv "
		                     "FROM small_rep GROUP BY r_tiny ORDER BY r_tiny",
		                     true, "perfect_hash_agg_replicated", summary);
		run_and_compare_dist("SELECT t_tiny, COUNT(*) AS cnt FROM local_tiny GROUP BY t_tiny "
		                     "UNION ALL SELECT e_tiny, COUNT(*) FROM fact_events GROUP BY e_tiny ORDER BY 1, 2",
		                     true, "perfect_hash_agg_local_only_branch", summary);
		run_and_compare_dist("SELECT e.e_tiny, COUNT(*) AS cnt "
		                     "FROM (SELECT e_tiny, COUNT(*) AS c1 FROM fact_events GROUP BY e_tiny) e "
		                     "JOIN (SELECT d_tiny, COUNT(*) AS c2 FROM dim_keys GROUP BY d_tiny) d "
		                     "ON e.e_tiny = d.d_tiny GROUP BY e.e_tiny ORDER BY e.e_tiny",
		                     true, "perfect_hash_agg_copartitioned", summary);
		run_and_compare_dist("SELECT e_tiny, BIT_XOR(e_val) AS bx FROM fact_events GROUP BY e_tiny ORDER BY e_tiny",
		                     true, "perfect_hash_agg_direct_repartition", summary);

		// Adaptive Low-Selectivity SPLIT_BLOCK_BLOOM Bypass:
		// 72,000 probe rows (24,000/worker >= 16,384) against ~11,880 / 12,000 build keys (~1% pruned < 5%).
		const string bypass_sql =
		    "SELECT COUNT(*) AS cnt, SUM(e.e_val) AS sv "
		    "FROM (SELECT e_key, e_val FROM fact_events UNION ALL SELECT e_key, e_val FROM fact_events) e "
		    "JOIN (SELECT d_key, d_score FROM dim_keys UNION ALL SELECT d_key, d_score FROM dim_keys) d "
		    "ON e.e_key = d.d_key WHERE (d.d_score % 500) < 495";
		DistributedQueryExecutionSummary bypass_summary;
		run_and_compare_dist(bypass_sql, false, "rf_adaptive_low_selectivity_bypass", bypass_summary);
		REQUIRE(bypass_summary.per_filter.size() >= 1);
		REQUIRE(bypass_summary.per_filter[0].state == "PUBLISHED");
		REQUIRE(bypass_summary.per_filter[0].effective_mode == "SPLIT_BLOCK_BLOOM");
		REQUIRE(bypass_summary.per_filter[0].bypassed);
	}

	// 3. Early-Stop, EXPLAIN (Text / SPOOL / Direct-Gather ANALYZE), Optimizer Guards, Errors, & Heartbeat.
	{
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'cov3'");

		// Early-stop LIMIT without ORDER BY triggers clean cancellation.
		auto early_res = QueryOk(con, "SELECT e_id, e_val FROM fact_events LIMIT 5");
		REQUIRE(early_res->RowCount() == 5);

		// EXPLAIN (FORMAT duckskein) text format and EXPLAIN ANALYZE (FORMAT duckskein / duckskein_json) on a
		// direct-gather plan (has_coordinator_root_plan == false).
		const string direct_gather_sql = "SELECT e_id, e_val FROM fact_events WHERE e_val > 95";
		auto ex_text = QueryOk(con, "EXPLAIN (FORMAT duckskein) " + direct_gather_sql);
		REQUIRE(ex_text->RowCount() == 1);
		REQUIRE(Cell(*ex_text, 1, 0).ToString().find("COORDINATOR_GATHER") != string::npos);

		auto ex_analyze_text = QueryOk(con, "EXPLAIN ANALYZE (FORMAT duckskein) " + direct_gather_sql);
		REQUIRE(ex_analyze_text->RowCount() == 1);
		const string analyze_txt = Cell(*ex_analyze_text, 1, 0).ToString();
		REQUIRE(analyze_txt.find("ANALYZE_SUCCESS") != string::npos);
		REQUIRE(analyze_txt.find("fragment_actual") != string::npos);

		auto ex_analyze_json = QueryOk(con, "EXPLAIN ANALYZE (FORMAT duckskein_json) " + direct_gather_sql);
		REQUIRE(ex_analyze_json->RowCount() == 1);
		REQUIRE(Cell(*ex_analyze_json, 1, 0).ToString().find("ANALYZE_SUCCESS") != string::npos);

		// Non-duckskein EXPLAIN format passes through to native DuckDB.
		auto native_ex = QueryOk(con, "EXPLAIN (FORMAT text) SELECT COUNT(*) FROM fact_events");
		REQUIRE(native_ex->RowCount() >= 1);

		// object_store mode without duckskein_exchange_spool_uri fails loudly with MISSING_EXCHANGE_SPOOL_URI.
		QueryOk(con, "SET duckskein_exchange_spool_uri = ''");
		QueryExpectError(con, "SET duckskein_exchange_mode = 'object_store'", "MISSING_EXCHANGE_SPOOL_URI");

		// EXPLAIN (FORMAT duckskein_json) in SHARED_SPOOL mode + 100%-pruned chunk in SHARED_SPOOL mode.
		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlPath(spool_dir.dir) + "'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");
		auto spool_ex = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) SELECT COUNT(*) FROM fact_events");
		REQUIRE(spool_ex->RowCount() == 1);
		REQUIRE(Cell(*spool_ex, 1, 0).ToString().find("SHARED_SPOOL") != string::npos);

		DistributedQueryExecutionSummary spool_empty_summary;
		auto spool_empty_res =
		    run_and_compare_dist("SELECT COUNT(*) FROM (SELECT e_key, e_val FROM fact_events UNION ALL SELECT e_key, "
		                         "e_val FROM fact_events) e "
		                         "JOIN dim_keys d ON e.e_key = d.d_key WHERE d.d_key = d.d_score - 99999",
		                         false, "spool_complete_empty_stage_filter", spool_empty_summary);
		REQUIRE(Cell(*spool_empty_res, 0, 0).GetValue<int64_t>() == 0);
		REQUIRE(CountFilesRecursive(spool_dir.dir) == 0);

		// Worker stage runtime error in SHARED_SPOOL mode disables unpublished filters and cleans spool.
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'cov3'");
		QueryExpectError(con,
		                 "SELECT COUNT(*) FROM fact_events e JOIN dim_keys d ON e.e_key = d.d_key "
		                 "WHERE CAST(d.d_str_key AS INTEGER) > 0",
		                 "Conversion Error: Could not convert string 'k_");
		REQUIRE(CountFilesRecursive(spool_dir.dir) == 0);

		// Worker stage runtime error in DIRECT_STREAM mode (single-RF and multi-RF partial producer disable).
		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");
		QueryExpectError(con,
		                 "SELECT COUNT(*) FROM fact_events e JOIN dim_keys d ON e.e_key = d.d_key "
		                 "WHERE CAST(d.d_str_key AS INTEGER) > 0",
		                 "Conversion Error: Could not convert string 'k_");
		QueryExpectError(con,
		                 "SELECT COUNT(*) FROM fact_events e "
		                 "JOIN dim_keys d1 ON e.e_key = d1.d_key "
		                 "JOIN dim_keys d2 ON e.e_key = d2.d_key "
		                 "WHERE d1.d_score < 20 AND CAST(d2.d_str_key AS INTEGER) > 0",
		                 "Conversion Error: Could not convert string 'k_");

		// Each EXECUTE plans the statement again, with its own list of files, and runs it on the cluster.
		const auto last_query_id = [&]() {
			DistributedQueryExecutionSummary summary;
			REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, summary));
			return summary.query_id;
		};
		QueryOk(con, "PREPARE by_key AS SELECT COUNT(*) FROM fact_events WHERE e_key <= $1");
		QueryOk(con, "PREPARE first_rows AS SELECT e_key FROM fact_events WHERE e_val >= 0 LIMIT 3");
		for (int64_t bound : {10, 500}) {
			const string plain = "SELECT COUNT(*) FROM fact_events WHERE e_key <= " + std::to_string(bound);
			const auto before = last_query_id();
			const auto count = Cell(*QueryOk(con, "EXECUTE by_key(" + std::to_string(bound) + ")"), 0, 0);
			REQUIRE(last_query_id() != before);
			QueryOk(con, "SET duckskein_execution = 'off'");
			REQUIRE(count == Cell(*QueryOk(con, plain), 0, 0));
			QueryOk(con, "SET duckskein_execution = 'force'");
			const auto by_key_id = last_query_id();
			REQUIRE(QueryOk(con, "EXECUTE first_rows")->RowCount() == 3);
			REQUIRE(last_query_id() != by_key_id);
		}

		// The failed pipeline interrupts the stage while it still sends rows, and the coordinator cancels the other
		// stages. None of this may hide the error of the statement.
		const string bad_csv = EscapeSqlPath(data_dir.dir / "late_error.csv");
		QueryOk(con, "SET duckskein_execution = 'off'");
		QueryOk(con, "COPY (SELECT CASE WHEN i = 2900 THEN 'bad' ELSE '2024-01-01' END, i FROM range(3000) r(i)) TO '" +
		                 bad_csv + "' (HEADER false)");
		QueryOk(con, "SET duckskein_execution = 'force'");
		for (idx_t run = 0; run < 40; run++) {
			auto result = con.Query("SELECT * FROM read_csv('" + bad_csv +
			                        "', columns = {'d': 'DATE', 'i': 'INTEGER'}, header = false, buffer_size = 100)");
			REQUIRE(result->HasError());
			INFO("run " << run << ": " << result->GetError());
			REQUIRE(StringUtil::StartsWith(result->GetError(), "Conversion Error: CSV Error on Line: 2901"));
		}

		const string read_bad_csv = "SELECT * FROM read_csv('" + bad_csv +
		                            "', header = false, columns = "
		                            "{'d': 'DATE', 'i': 'INTEGER'}, ";
		REQUIRE(RequireRunsLocally(con, read_bad_csv + "store_rejects = true)", "read_csv stores rejected rows",
		                           "store_rejects")
		            ->RowCount() == 2999);
		REQUIRE(QueryOk(con, read_bad_csv + "store_rejects = false, ignore_errors = true)")->RowCount() == 2999);
		QueryOk(con, "SET duckskein_execution = 'force'");
		for (const string option : {"rejects_table = 'csv_errors'", "rejects_scan = 'csv_scans'"}) {
			QueryExpectError(con, read_bad_csv + option + ")", "read_csv stores rejected rows");
		}
		RequireRunsLocally(con, "SELECT COUNT(e_key), COUNT(d_key) FROM fact_events POSITIONAL JOIN dim_keys",
		                   "no scan of the physical plan can run on a Worker", "positional_join");
		RequireRunsLocally(con, "SELECT in_search_path('memory', e_str_key) FROM fact_events",
		                   "Function \"in_search_path\" reads the session, which a plan does not hold",
		                   "function_without_codec");
		const auto relative_path = std::filesystem::relative(data_dir.dir / "fact_events_part_0.parquet").string();
		RequireRunsLocally(con, "SELECT DISTINCT filename FROM '" + relative_path + "'",
		                   "Workers cannot open the files of a scan under the names that the statement uses",
		                   "relative_filename");

		// Optimizer guards: AUTO with 1-worker cluster falls back locally for both EXPLAIN and SELECT;
		// OFF mode, DML/DDL, local-only SELECT, and duplicate-path EXPLAIN fall back cleanly.
		QueryOk(con, "CALL duckskein_create_cluster('single1')");
		QueryOk(con, "SET duckskein_execution = 'auto'");
		QueryOk(con, "SET duckskein_cluster = 'single1'");
		auto auto_ex = QueryOk(con, "EXPLAIN (FORMAT duckskein) SELECT COUNT(*) FROM fact_events");
		REQUIRE(auto_ex->RowCount() == 1);
		REQUIRE(Cell(*auto_ex, 1, 0).ToString().find("LOCAL") != string::npos);
		auto auto_res = QueryOk(con, "SELECT COUNT(*) FROM fact_events");
		REQUIRE(Cell(*auto_res, 0, 0).GetValue<int64_t>() == 36000);
		QueryOk(con, "CALL duckskein_drop_cluster('single1')");

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'cov3'");
		const string create_table = "CREATE TEMP TABLE tmp_cov_dml AS SELECT e_id FROM fact_events WHERE e_id <= 5";
		QueryExpectError(con, create_table, "the statement changes data, metadata or the state of the session");
		QueryOk(con, "SET duckskein_execution = 'auto'");
		QueryOk(con, create_table);
		QueryOk(con, "INSERT INTO tmp_cov_dml SELECT e_id FROM fact_events WHERE e_id = 6");
		REQUIRE(Cell(*QueryOk(con, "SELECT COUNT(*) FROM tmp_cov_dml"), 0, 0).GetValue<int64_t>() == 6);
		RequireRunsLocally(con, "SELECT COUNT(k) FROM local_keys WHERE k <> 3",
		                   "the statement reads no files that Workers can read", "local_table");
		// Statements without any data to read are not refused.
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SELECT 1");
		QueryOk(con, "SELECT COUNT(*) FROM duckdb_tables()");
		auto dup_ex = QueryOk(con, "EXPLAIN (FORMAT duckskein) SELECT COUNT(*) FROM read_parquet(['" + fact_part0 +
		                               "', '" + fact_part0 + "'])");
		REQUIRE(dup_ex->RowCount() == 1);

		// WorkerRpcClient::Heartbeat exercises BuildWorkerRpcHandlers::on_heartbeat.
		HeartbeatRequest hb_req;
		hb_req.query_id = "q_hb_check";
		hb_req.coordinator_time_ms = 12345;
		const auto hb_resp =
		    WorkerRpcClient::Heartbeat(ParseAndNormalizeEndpoint(w1_ep), GlobalWorkerSettings(), hb_req);
		REQUIRE(hb_resp.ok);
		REQUIRE(hb_resp.worker_active_queries == 0);
	}

	// Stop worker 2, verify RF broadcast failure tolerance and unreachable probe via duckskein_cluster_check.
	REQUIRE(Cell(*QueryOk(w2_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");

	QueryOk(con, "SET duckskein_execution = 'force'");
	QueryOk(con, "SET duckskein_cluster = 'cov3'");
	QueryExpectError(con,
	                 "SELECT COUNT(*) FROM fact_events e JOIN dim_keys d ON e.e_key = d.d_key WHERE d.d_score < 20",
	                 "DuckSkein");

	auto check_after_stop = QueryOk(con, "SELECT * FROM duckskein_cluster_check('cov3')");
	REQUIRE(check_after_stop->RowCount() == 3);
	idx_t unreachable_cnt = 0;
	for (idx_t r = 0; r < 3; r++) {
		if (Cell(*check_after_stop, 2, r).ToString() == "UNREACHABLE") {
			unreachable_cnt++;
		}
	}
	REQUIRE(unreachable_cnt == 1);

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}

//===--------------------------------------------------------------------===//
// Direct Unit Tests: Fragmenter Edge Branches & Coordinator Error Paths
//===--------------------------------------------------------------------===//

TEST_CASE("PhysicalPlanFragmenter and DistributedQueryCoordinator edge-case and error-path unit tests",
          "[duckskein][cluster][distributed_execution][unit]") {
	ScopedTempDir data_dir("duckskein_unit_data");
	ScopedTempDir spool_dir("duckskein_unit_spool");

	{
		DuckDB gen_db(nullptr);
		Connection gen_con(gen_db);
		if (!gen_db.ExtensionIsLoaded("parquet")) {
			(void)gen_con.Query("LOAD parquet");
		}
		for (int p = 0; p < 2; p++) {
			const int64_t lo = static_cast<int64_t>(p) * 2000 + 1;
			const int64_t hi = static_cast<int64_t>(p + 1) * 2000;
			const string f_path = EscapeSqlPath(data_dir.dir / ("u_fact_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY ("
			                                    "  SELECT i::BIGINT AS e_id,"
			                                    "         ((i %% 500) + 1)::INTEGER AS e_key,"
			                                    "         (i %% 8)::INTEGER AS e_group,"
			                                    "         (i %% 8)::UTINYINT AS e_tiny,"
			                                    "         (i %% 100)::INTEGER AS e_val,"
			                                    "         CAST((i %% 25) + 0.5 AS DOUBLE) AS e_dbl,"
			                                    "         ('s_' || CAST(i AS VARCHAR)) AS e_str"
			                                    "  FROM range(%lld, %lld) t(i)"
			                                    ") TO '%s' (FORMAT PARQUET)",
			                                    lo, hi + 1, f_path.c_str()));

			const string d_path = EscapeSqlPath(data_dir.dir / ("u_dim_" + std::to_string(p) + ".parquet"));
			QueryOk(gen_con, StringUtil::Format("COPY ("
			                                    "  SELECT ((i %% 500) + 1)::INTEGER AS d_key,"
			                                    "         i::BIGINT AS d_big,"
			                                    "         (i %% 500)::INTEGER AS d_score"
			                                    "  FROM range(%lld, %lld) t(i)"
			                                    ") TO '%s' (FORMAT PARQUET)",
			                                    lo, hi + 1, d_path.c_str()));
		}
	}

	const auto ports = PickFreeLoopbackPorts(3);
	const string ep0 = "127.0.0.1:" + std::to_string(ports[0]);
	const string ep1 = "127.0.0.1:" + std::to_string(ports[1]);
	const string unused_ep = "127.0.0.1:" + std::to_string(ports[2]);

	DuckDB db0(nullptr);
	DuckDB db1(nullptr);
	LoadDuckSkeinFull(db0);
	LoadDuckSkeinFull(db1);

	// Fresh instance reports no prior execution summary.
	DistributedQueryExecutionSummary initial_summary;
	REQUIRE(!DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, initial_summary));

	Connection con(db0);
	Connection w1_con(db1);
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_start_worker('" + ep0 + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + ep1 + "')"), 0, 0).ToString() == "READY");
	QueryOk(con, "CALL duckskein_create_cluster('unit2')");
	QueryOk(con, "CALL duckskein_add_worker('unit2', '" + ep1 + "')");

	const string u_fact_glob = EscapeSqlPath(data_dir.dir / "u_fact_*.parquet");
	const string u_dim_glob = EscapeSqlPath(data_dir.dir / "u_dim_*.parquet");
	QueryOk(con, "CREATE VIEW u_fact AS SELECT * FROM read_parquet('" + u_fact_glob + "')");
	QueryOk(con, "CREATE VIEW u_dim AS SELECT * FROM read_parquet('" + u_dim_glob + "')");

	auto &cm = GetDatabaseState(*db0.instance)->GetClusterManager();
	auto sel = cm.SelectCluster(ExecutionMode::FORCE, "unit2", GlobalWorkerSettings(), false);
	REQUIRE(sel.available_workers.size() == 2);

	FrozenQuerySettings frozen;
	frozen.execution = ExecutionMode::FORCE;
	frozen.cluster = "unit2";
	GlobalWorkerSettings wsettings;

	std::function<PhysicalOperator *(PhysicalOperator &, PhysicalOperatorType)> find_op =
	    [&](PhysicalOperator &op, PhysicalOperatorType target) -> PhysicalOperator * {
		if (op.type == target) {
			return &op;
		}
		if (op.type == PhysicalOperatorType::LEFT_DELIM_JOIN || op.type == PhysicalOperatorType::RIGHT_DELIM_JOIN) {
			auto &delim = op.Cast<PhysicalDelimJoin>();
			if (auto *hit = find_op(delim.join, target)) {
				return hit;
			}
			if (auto *hit = find_op(delim.distinct, target)) {
				return hit;
			}
		}
		for (auto &child : op.children) {
			if (auto *hit = find_op(child.get(), target)) {
				return hit;
			}
		}
		return nullptr;
	};

	auto build_phys_plan = [&](const string &sql) -> unique_ptr<PhysicalPlan> {
		QueryOk(con, "SET duckskein_execution = 'off'");
		unique_ptr<PhysicalPlan> phys;
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery(sql);
			REQUIRE(parser.statements.size() == 1);
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			phys = PhysicalPlanGenerator(*con.context).Plan(std::move(logical));
		});
		REQUIRE(phys != nullptr);
		return phys;
	};

	auto make_unserializable_scan = [](PhysicalPlan &plan) -> PhysicalOperator & {
		TableFunction dummy_fn(Identifier("dummy_unserializable"), {}, nullptr, nullptr, nullptr);
		BoundTableFunction bound_fn(dummy_fn);
		return plan.Make<PhysicalTableScan>(
		    vector<LogicalType> {LogicalType::INTEGER}, std::move(bound_fn), nullptr,
		    vector<LogicalType> {LogicalType::INTEGER}, vector<ColumnIndex> {ColumnIndex(0)}, vector<idx_t> {},
		    vector<string> {"x"}, nullptr, 1, ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
	};

	auto wrap_unserializable_union = [&](PhysicalPlan &plan, PhysicalOperator &child) {
		ArenaLinkedList<reference<PhysicalOperator>> children_list(plan.ArenaRef());
		children_list.push_back(child);
		children_list.push_back(make_unserializable_scan(plan));
		auto &u = plan.Make<PhysicalUnion>(vector<LogicalType> {LogicalType::INTEGER}, children_list, 1, true);
		plan.SetRoot(u);
	};

	// 1. PhysicalPlanFragmenter input validation & SanitizeDynamicFiltersForFragment on live JoinFilterPushdown plans.
	{
		auto local_phys = build_phys_plan("SELECT 1 AS v");
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *local_phys, {"v"}, "", "unit2",
			                                         sel.available_workers, frozen, wsettings) == nullptr);
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *local_phys, {"v"}, "q_empty_w", "unit2", {}, frozen,
			                                         wsettings) == nullptr);
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *local_phys, {"v"}, "q_local_only", "unit2",
			                                         sel.available_workers, frozen, wsettings) == nullptr);
		});

		// DuckDB runs its plan itself if the Workers cannot, so nothing of it may be lost.
		auto refused = build_phys_plan(
		    "SELECT in_search_path('memory', (e_id + d_key)::VARCHAR) FROM (SELECT * FROM u_fact JOIN u_dim "
		    "ON e_key = d_key ORDER BY e_id, d_key LIMIT 5)");
		const auto get_filters = [&]() {
			const auto &join = find_op(refused->Root(), PhysicalOperatorType::HASH_JOIN)->Cast<PhysicalHashJoin>();
			const auto &top_n = find_op(refused->Root(), PhysicalOperatorType::TOP_N)->Cast<PhysicalTopN>();
			REQUIRE(join.filter_pushdown);
			REQUIRE(join.filter_pushdown->probe_info.size() == 1);
			REQUIRE(top_n.dynamic_filter);
			return std::make_tuple(join.filter_pushdown->probe_info[0].dynamic_filters, top_n.dynamic_filter,
			                       refused->Root().ToString());
		};
		const auto before = get_filters();
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_WITH(PhysicalPlanFragmenter::Fragment(*con.context, *refused, {"n"}, "q_refused", "unit2",
			                                                     sel.available_workers, frozen, wsettings),
			                    Catch::Contains("in_search_path"));
		});
		REQUIRE(get_filters() == before);

		// Direct Optimizer -> PhysicalPlanGenerator preserves JoinFilterPushdownInfo + DynamicTableFilterSet so
		// SanitizeDynamicFiltersForFragment strips cross-fragment links cleanly for two-cut joins (> 10,000 build
		// rows) and preserves in-stage links for broadcast joins (<= 10,000 build rows).
		auto hash_join_phys = build_phys_plan(
		    "SELECT COUNT(*) FROM ("
		    "  SELECT e_key FROM u_fact UNION ALL SELECT e_key FROM u_fact UNION ALL SELECT e_key FROM u_fact"
		    ") e JOIN ("
		    "  SELECT d_key FROM u_dim UNION ALL SELECT d_key FROM u_dim UNION ALL SELECT d_key FROM u_dim"
		    ") d ON e.e_key = d.d_key");
		con.context->RunFunctionInTransaction([&]() {
			auto dist = PhysicalPlanFragmenter::Fragment(*con.context, *hash_join_phys, {"cnt"}, "q_sanitize_hash",
			                                             "unit2", sel.available_workers, frozen, wsettings);
			REQUIRE(dist != nullptr);
			REQUIRE(dist->stages.size() >= 3);
		});

		auto bc_join_phys = build_phys_plan(
		    "SELECT COUNT(*) FROM u_fact e JOIN (SELECT d_key FROM u_dim WHERE d_score < 5) d ON e.e_key = d.d_key");
		con.context->RunFunctionInTransaction([&]() {
			auto dist = PhysicalPlanFragmenter::Fragment(*con.context, *bc_join_phys, {"cnt"}, "q_sanitize_bc", "unit2",
			                                             sel.available_workers, frozen, wsettings);
			REQUIRE(dist != nullptr);
			REQUIRE(dist->stages.size() >= 2);
		});
	}

	// 3. Controlled Fragmenter edge-case trees (empty children, non-cuttable unary/proj, TopN overflow,
	//    Order projection validation, PerfectHash/Hash/Ungrouped agg casts & missing filter_indexes,
	//    Window non-BOUND_WINDOW, DelimJoin distributed correlated child, deep filter chain, join type mismatch).
	{
		// 3a. Empty-children guards on Filter, Projection, UngroupedAgg, TopN, Order, Union, Window +
		//     non-cuttable Filter & Projection (empty types) above a real Parquet scan.
		auto phys = build_phys_plan("SELECT e_id FROM u_fact");
		auto *scan = find_op(phys->Root(), PhysicalOperatorType::TABLE_SCAN);
		REQUIRE(scan != nullptr);

		vector<unique_ptr<Expression>> empty_f_exprs;
		empty_f_exprs.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		auto &empty_filter =
		    phys->Make<PhysicalFilter>(vector<LogicalType> {LogicalType::INTEGER}, std::move(empty_f_exprs), 1);
		auto &empty_proj = phys->Make<PhysicalProjection>(vector<LogicalType> {LogicalType::INTEGER},
		                                                  vector<unique_ptr<Expression>> {}, 1);
		auto &empty_ug = phys->Make<PhysicalUngroupedAggregate>(
		    vector<LogicalType> {}, vector<unique_ptr<Expression>> {}, 1, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
		auto &empty_topn = phys->Make<PhysicalTopN>(vector<LogicalType> {}, vector<BoundOrderByNode> {}, 5, 0,
		                                            shared_ptr<DynamicFilterData>(), 1);
		auto &empty_order =
		    phys->Make<PhysicalOrder>(vector<LogicalType> {}, vector<BoundOrderByNode> {}, vector<idx_t> {}, 1);
		ArenaLinkedList<reference<PhysicalOperator>> no_children(phys->ArenaRef());
		auto &empty_union = phys->Make<PhysicalUnion>(vector<LogicalType> {}, no_children, 1, true);
		auto &empty_win = phys->Make<PhysicalWindow>(vector<LogicalType> {}, vector<unique_ptr<Expression>> {}, 1);

		vector<unique_ptr<Expression>> nocut_f_exprs;
		nocut_f_exprs.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
		auto &nocut_filter = phys->Make<PhysicalFilter>(vector<LogicalType> {}, std::move(nocut_f_exprs), 1);
		nocut_filter.children.push_back(*scan);

		auto &nocut_proj = phys->Make<PhysicalProjection>(vector<LogicalType> {}, vector<unique_ptr<Expression>> {}, 1);
		nocut_proj.children.push_back(*scan);

		ArenaLinkedList<reference<PhysicalOperator>> root_children(phys->ArenaRef());
		root_children.push_back(empty_filter);
		root_children.push_back(empty_proj);
		root_children.push_back(empty_ug);
		root_children.push_back(empty_topn);
		root_children.push_back(empty_order);
		root_children.push_back(empty_union);
		root_children.push_back(empty_win);
		root_children.push_back(nocut_filter);
		root_children.push_back(nocut_proj);
		root_children.push_back(make_unserializable_scan(*phys));
		auto &root_u = phys->Make<PhysicalUnion>(vector<LogicalType> {LogicalType::INTEGER}, root_children, 1, true);
		phys->SetRoot(root_u);

		con.context->RunFunctionInTransaction([&]() {
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *phys, {"x"}, "q_empty_children", "unit2",
			                                         sel.available_workers, frozen, wsettings) == nullptr);
		});

		// 3b. PhysicalTopN fallback when limit == MAX (cannot push local TopN).
		auto topn_phys = build_phys_plan("SELECT e_id, e_val FROM u_fact ORDER BY e_val DESC, e_id ASC LIMIT 5");
		auto *topn_op = find_op(topn_phys->Root(), PhysicalOperatorType::TOP_N);
		REQUIRE(topn_op != nullptr);
		topn_op->Cast<PhysicalTopN>().limit = NumericLimits<idx_t>::Maximum();
		wrap_unserializable_union(*topn_phys, topn_phys->Root());
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *topn_phys, {"x"}, "q_topn_max", "unit2",
			                                         sel.available_workers, frozen, wsettings) == nullptr);
		});

		// 3c. HandleOrder LateMaterialization projection validation guards (empty-proj type mismatch,
		//     projection size mismatch, out-of-range src_col).
		for (int mode = 0; mode < 3; mode++) {
			auto ord_phys = build_phys_plan("SELECT * FROM u_fact ORDER BY e_val DESC, e_id ASC LIMIT 5");
			auto *ord_op = find_op(ord_phys->Root(), PhysicalOperatorType::ORDER_BY);
			REQUIRE(ord_op != nullptr);
			auto &order = ord_op->Cast<PhysicalOrder>();
			if (mode == 0) {
				order.projections.clear();
				order.types.pop_back();
			} else if (mode == 1) {
				order.projections.assign(order.types.size() + 1, 0);
			} else {
				order.projections.assign(order.types.size(), 999);
			}
			wrap_unserializable_union(*ord_phys, ord_phys->Root());
			con.context->RunFunctionInTransaction([&]() {
				REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *ord_phys, {"x"},
				                                         "q_ord_guard_" + std::to_string(mode), "unit2",
				                                         sel.available_workers, frozen, wsettings) == nullptr);
			});
		}

		// 3d. PhysicalPerfectHashAggregate with non-BOUND_REF group falls back to Coordinator GATHER.
		auto ph_phys = build_phys_plan("SELECT e_tiny, COUNT(*) FROM u_fact GROUP BY e_tiny");
		auto *ph_op = find_op(ph_phys->Root(), PhysicalOperatorType::PERFECT_HASH_GROUP_BY);
		REQUIRE(ph_op != nullptr);
		ph_op->Cast<PhysicalPerfectHashAggregate>().groups[0] = make_uniq<BoundConstantExpression>(Value::UTINYINT(0));
		wrap_unserializable_union(*ph_phys, ph_phys->Root());
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *ph_phys, {"x"}, "q_ph_nonref", "unit2",
			                                         sel.available_workers, frozen, wsettings) == nullptr);
		});

		{
			// Direct Fragment() check for OBJECT_STORE exchange mode without spool URI.
			{
				auto sp = build_phys_plan("SELECT COUNT(*) FROM u_fact");
				FrozenQuerySettings obj_frozen = frozen;
				obj_frozen.exchange_mode = ExchangeTransportMode::OBJECT_STORE;
				obj_frozen.exchange_spool_uri.clear();
				GlobalWorkerSettings obj_wsettings = wsettings;
				obj_wsettings.spool_directory.clear();
				con.context->RunFunctionInTransaction([&]() {
					REQUIRE_THROWS_WITH(PhysicalPlanFragmenter::Fragment(*con.context, *sp, {"c"}, "q_no_spool",
					                                                     "unit2", sel.available_workers, obj_frozen,
					                                                     obj_wsettings),
					                    Catch::Contains("MISSING_EXCHANGE_SPOOL_URI"));
				});
			}

			// Grouped filtered aggregates with missing filter_indexes entries across SUM, COUNT, MIN, AVG.
			const vector<string> filtered_sqls = {
			    "SELECT e_group, SUM(e_val) FILTER (WHERE e_key <= 100) FROM u_fact GROUP BY e_group",
			    "SELECT e_group, COUNT(e_val) FILTER (WHERE e_key <= 100) FROM u_fact GROUP BY e_group",
			    "SELECT e_group, MIN(e_val) FILTER (WHERE e_key <= 100) FROM u_fact GROUP BY e_group",
			    "SELECT e_group, AVG(e_val) FILTER (WHERE e_key <= 100) FROM u_fact GROUP BY e_group",
			};
			for (idx_t i = 0; i < filtered_sqls.size(); i++) {
				auto fp = build_phys_plan(filtered_sqls[i]);
				auto *fop = find_op(fp->Root(), PhysicalOperatorType::HASH_GROUP_BY);
				REQUIRE(fop != nullptr);
				auto &fagg = fop->Cast<PhysicalHashAggregate>();
				fagg.filter_indexes.clear();
				fagg.grouped_aggregate_data.groups[0] = make_uniq<BoundConstantExpression>(Value::INTEGER(1));
				wrap_unserializable_union(*fp, fp->Root());
				con.context->RunFunctionInTransaction([&]() {
					REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *fp, {"x"},
					                                         "q_flt_miss_" + std::to_string(i), "unit2",
					                                         sel.available_workers, frozen, wsettings) == nullptr);
				});
			}
		}

		// 3f. PhysicalWindow with non-BOUND_WINDOW expression in select_list falls back cleanly.
		auto win_phys =
		    build_phys_plan("SELECT e_id, ROW_NUMBER() OVER (PARTITION BY e_group ORDER BY e_id) FROM u_fact");
		auto *win_op = find_op(win_phys->Root(), PhysicalOperatorType::WINDOW);
		REQUIRE(win_op != nullptr);
		win_op->Cast<PhysicalWindow>().select_list[0] = make_uniq<BoundConstantExpression>(Value::INTEGER(1));
		wrap_unserializable_union(*win_phys, win_phys->Root());
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *win_phys, {"x"}, "q_win_nonbw", "unit2",
			                                         sel.available_workers, frozen, wsettings) == nullptr);
		});

		// 3g. LeftDelimJoin & RightDelimJoin distributed correlated child cut branches.
		{
			QueryOk(con, "SET delim_join_as_cte = false");
			auto ldelim_phys = build_phys_plan(
			    "SELECT e.e_id, (SELECT MAX(d.d_score) FROM u_dim d WHERE d.d_key = e.e_key AND d.d_score < e.e_val) "
			    "FROM u_fact e WHERE e.e_id <= 20");
			auto *ld_op = find_op(ldelim_phys->Root(), PhysicalOperatorType::LEFT_DELIM_JOIN);
			REQUIRE(ld_op != nullptr);
			auto &ld = ld_op->Cast<PhysicalLeftDelimJoin>();
			REQUIRE(!ld.children.empty());
			REQUIRE(ld.join.children.size() >= 2);
			ld.join.children[1] = ld.children[0];
			wrap_unserializable_union(*ldelim_phys, ldelim_phys->Root());
			con.context->RunFunctionInTransaction([&]() {
				REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *ldelim_phys, {"x"}, "q_ldelim_rhs", "unit2",
				                                         sel.available_workers, frozen, wsettings) == nullptr);
			});

			auto rdelim_phys = build_phys_plan("SELECT d.d_key, lat.e_id FROM u_dim d, "
			                                   "LATERAL ("
			                                   "  SELECT e.e_id FROM ("
			                                   "    SELECT e_id, e_key, e_val FROM u_fact UNION ALL "
			                                   "    SELECT e_id, e_key, e_val FROM u_fact UNION ALL "
			                                   "    SELECT e_id, e_key, e_val FROM u_fact"
			                                   "  ) e WHERE e.e_key = d.d_key AND e.e_val > d.d_score"
			                                   ") lat WHERE d.d_score < 2 AND d.d_key < 10");
			auto *rd_op = find_op(rdelim_phys->Root(), PhysicalOperatorType::RIGHT_DELIM_JOIN);
			REQUIRE(rd_op != nullptr);
			auto &rd = rd_op->Cast<PhysicalRightDelimJoin>();
			REQUIRE(!rd.children.empty());
			REQUIRE(!rd.join.children.empty());
			rd.join.children[0] = rd.children[0];
			wrap_unserializable_union(*rdelim_phys, rdelim_phys->Root());
			con.context->RunFunctionInTransaction([&]() {
				REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *rdelim_phys, {"x"}, "q_rdelim_lhs", "unit2",
				                                         sel.available_workers, frozen, wsettings) == nullptr);
			});
			QueryOk(con, "RESET delim_join_as_cte");
		}

		// 3h. EstimatePostFilterCardinality depth > 8 and HashJoin mismatched key types (L1035).
		{
			auto deep_phys = build_phys_plan("SELECT e.e_id, d.d_big FROM u_fact e JOIN u_dim d ON e.e_key = d.d_key");
			auto *hj_op = find_op(deep_phys->Root(), PhysicalOperatorType::HASH_JOIN);
			REQUIRE(hj_op != nullptr);
			auto &hj = hj_op->Cast<PhysicalHashJoin>();
			// Wrap LHS in 10 nested PhysicalFilters to exercise EstimatePostFilterCardinality depth > 8.
			PhysicalOperator *chain = &hj.children[0].get();
			for (int d = 0; d < 10; d++) {
				vector<unique_ptr<Expression>> flist;
				flist.push_back(make_uniq<BoundConstantExpression>(Value::BOOLEAN(true)));
				auto &f = deep_phys->Make<PhysicalFilter>(chain->types, std::move(flist), chain->estimated_cardinality);
				f.children.push_back(*chain);
				chain = &f;
			}
			hj.children[0] = *chain;
			// Point RHS equality key at d_big (BIGINT) while LHS is e_key (INTEGER) to trigger L1035.
			idx_t bigint_col = DConstants::INVALID_INDEX;
			for (idx_t c = 0; c < hj.children[1].get().types.size(); c++) {
				if (hj.children[1].get().types[c].id() == LogicalTypeId::BIGINT) {
					bigint_col = c;
					break;
				}
			}
			REQUIRE(bigint_col != DConstants::INVALID_INDEX);
			REQUIRE(!hj.conditions.empty());
			REQUIRE(hj.conditions[0].IsComparison());
			hj.conditions[0].RightReference() =
			    make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, static_cast<storage_t>(bigint_col));
			wrap_unserializable_union(*deep_phys, deep_phys->Root());
			con.context->RunFunctionInTransaction([&]() {
				REQUIRE(PhysicalPlanFragmenter::Fragment(*con.context, *deep_phys, {"x"}, "q_deep_mismatch", "unit2",
				                                         sel.available_workers, frozen, wsettings) == nullptr);
			});
		}
	}

	// 4. DistributedQueryCoordinator::ExecuteDistributedPlan & ExecuteStageTaskOnWorker error and RF edge paths.
	{
		// Empty plan rejected with EMPTY_DISTRIBUTED_PLAN.
		DistributedQueryPlan empty_plan;
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, empty_plan, ""); }, "EMPTY_DISTRIBUTED_PLAN");

		// SHARED_SPOOL stage dependency cycle rejected with STAGE_DEPENDENCY_CYCLE.
		DistributedQueryPlan cyclic_plan;
		cyclic_plan.query_id = "q_cycle";
		cyclic_plan.cluster_name = "unit2";
		cyclic_plan.workers = sel.available_workers;
		cyclic_plan.use_shared_spool = true;
		cyclic_plan.spool_uri = std::filesystem::absolute(spool_dir.dir).string();
		DistributedStageDescriptor s0;
		s0.stage_id = 0;
		s0.worker_count = 1;
		s0.input_exchange_ids = {1};
		DistributedStageDescriptor s1;
		s1.stage_id = 1;
		s1.worker_count = 1;
		s1.input_exchange_ids = {0};
		cyclic_plan.stages = {s0, s1};
		DistributedExchangeDescriptor ex0;
		ex0.exchange_id = 0;
		ex0.producer_stage_id = 0;
		ex0.consumer_stage_id = 1;
		DistributedExchangeDescriptor ex1;
		ex1.exchange_id = 1;
		ex1.producer_stage_id = 1;
		ex1.consumer_stage_id = 0;
		cyclic_plan.exchanges = {ex0, ex1};
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, cyclic_plan, ""); }, "STAGE_DEPENDENCY_CYCLE");

		// Build a valid SHARED_SPOOL plan for runtime-filter NOT_READY / DISABLED / unknown-id / out-of-range tests
		// and truncated coordinator_root_plan_bytes deserialization error (BytesReadStream L135 + L4173).
		FrozenQuerySettings spool_frozen = frozen;
		spool_frozen.exchange_mode = ExchangeTransportMode::OBJECT_STORE;
		spool_frozen.exchange_spool_uri = std::filesystem::absolute(spool_dir.dir).string();

		auto spool_phys = build_phys_plan("SELECT e_id, e_str FROM u_fact WHERE e_id <= 20");
		unique_ptr<DistributedQueryPlan> spool_plan;
		con.context->RunFunctionInTransaction([&]() {
			spool_plan = PhysicalPlanFragmenter::Fragment(*con.context, *spool_phys, {"e_id", "e_str"}, "q_rf_states",
			                                              "unit2", sel.available_workers, spool_frozen, wsettings);
		});
		REQUIRE(spool_plan != nullptr);
		REQUIRE(!spool_plan->has_coordinator_root_plan);
		REQUIRE(spool_plan->stages.size() == 1);

		// Add: (1) out-of-range producer_stage_id RF (skipped at L3827), (2) RF without build spec (stays NOT_READY),
		// (3) VARCHAR RF whose distinct count (20) exceeds max_bloom_entries (5) with supports_min_max=false
		//     (saturates -> DISABLED), (4) orphan build_filter id (L3992).
		DistributedRuntimeFilterDescriptor rf_oob;
		rf_oob.filter_id = 90;
		rf_oob.producer_stage_id = 999;
		rf_oob.consumer_stage_id = 0;
		spool_plan->runtime_filters.push_back(rf_oob);

		DistributedRuntimeFilterDescriptor rf_not_ready;
		rf_not_ready.filter_id = 91;
		rf_not_ready.producer_stage_id = 0;
		rf_not_ready.consumer_stage_id = 0;
		spool_plan->runtime_filters.push_back(rf_not_ready);

		DistributedRuntimeFilterDescriptor rf_disabled;
		rf_disabled.filter_id = 92;
		rf_disabled.producer_stage_id = 0;
		rf_disabled.consumer_stage_id = 0;
		rf_disabled.build_key_col = 1;
		rf_disabled.supports_min_max = false;
		spool_plan->runtime_filters.push_back(rf_disabled);

		BuildRuntimeFilterSpec bf_disabled;
		bf_disabled.filter_id = 92;
		bf_disabled.key_column_idx = 1; // VARCHAR column `e_str` (20 distinct strings > max_bloom_entries = 5)
		bf_disabled.max_bloom_entries = 5;
		bf_disabled.in_set_limit = 2;
		spool_plan->stages[0].build_filters.push_back(bf_disabled);

		BuildRuntimeFilterSpec bf_unknown;
		bf_unknown.filter_id = 777;
		bf_unknown.key_column_idx = 0;
		spool_plan->stages[0].build_filters.push_back(bf_unknown);

		auto rf_chunks = ExecutePlan(con, *spool_plan, "");
		idx_t rf_rows = 0;
		for (const auto &c : rf_chunks) {
			rf_rows += c->size();
		}
		REQUIRE(rf_rows == 20);
		DistributedQueryExecutionSummary rf_state_summary;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, rf_state_summary));
		bool saw_not_ready = false;
		bool saw_disabled = false;
		for (const auto &rfs : rf_state_summary.per_filter) {
			if (rfs.filter_id == 91 && rfs.state == "NOT_READY") {
				saw_not_ready = true;
			}
			if (rfs.filter_id == 92 && rfs.state == "DISABLED") {
				saw_disabled = true;
			}
		}
		REQUIRE(saw_not_ready);
		REQUIRE(saw_disabled);

		// Truncated coordinator_root_plan_bytes triggers ConstBytesReadStream::ReadData EOF SerializationException.
		DistributedQueryPlan trunc_plan = *spool_plan;
		trunc_plan.query_id = "q_trunc_root";
		trunc_plan.runtime_filters.clear();
		trunc_plan.stages[0].build_filters.clear();
		trunc_plan.has_coordinator_root_plan = true;
		trunc_plan.coordinator_root_plan_bytes = {0x64};
		trunc_plan.coordinator_root_metadata = spool_plan->stages[0].metadata;
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, trunc_plan, ""); }, "not enough data in buffer");

		// Missing root gather exchange channel in DIRECT_STREAM mode throws MISSING_ROOT_GATHER_CHANNEL.
		auto direct_phys = build_phys_plan("SELECT e_id FROM u_fact WHERE e_id <= 5");
		unique_ptr<DistributedQueryPlan> direct_plan;
		con.context->RunFunctionInTransaction([&]() {
			direct_plan = PhysicalPlanFragmenter::Fragment(*con.context, *direct_phys, {"e_id"}, "q_missing_gather",
			                                               "unit2", sel.available_workers, frozen, wsettings);
		});
		REQUIRE(direct_plan != nullptr);
		DistributedQueryPlan missing_ch_plan = *direct_plan;
		missing_ch_plan.exchanges.clear();
		missing_ch_plan.stages[0].is_coordinator_root = true;
		missing_ch_plan.has_coordinator_root_plan = false;
		missing_ch_plan.root_gather_exchange_id = 999;
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, missing_ch_plan, ""); }, "MISSING_ROOT_GATHER_CHANNEL");

		// A Worker fails after the plan of the Coordinator has already returned its rows.
		auto scalar_phys = build_phys_plan("SELECT 42 AS v");
		MemoryStream scalar_stream;
		con.context->RunFunctionInTransaction(
		    [&]() { PhysicalPlanCodec::Serialize(*con.context, scalar_phys->Root(), scalar_stream); });
		DistributedQueryPlan worker_fail_plan = *direct_plan;
		worker_fail_plan.query_id = "q_worker_fail_after_root";
		worker_fail_plan.exchanges.clear();
		worker_fail_plan.has_coordinator_root_plan = true;
		worker_fail_plan.coordinator_root_plan_bytes.assign(scalar_stream.GetData(),
		                                                    scalar_stream.GetData() + scalar_stream.GetPosition());
		worker_fail_plan.coordinator_root_metadata.query_label = "scalar_root";
		worker_fail_plan.coordinator_root_metadata.types = {LogicalType::INTEGER};
		worker_fail_plan.coordinator_root_metadata.names = {"v"};
		worker_fail_plan.stages[0].per_worker_pipeline_digests[0] = string(64, '0');
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, worker_fail_plan, ""); },
		                       "PIPELINE_GRAPH_DIGEST_MISMATCH");

		// ExecuteStageTaskOnWorker: MISSING_TARGET_ENDPOINTS, unreachable notify_downstream_error catch, and
		// ProbeRuntimeFilterSpec DISABLED / out-of-range target_scan_ordinal handling.
		PhysicalPlanStartMetadata meta;
		meta.query_label = "unit_worker_stage";
		meta.types = {LogicalType::INTEGER};
		meta.names = {"v"};
		const string w1_session =
		    GetDatabaseState(*db1.instance)->GetClusterManager().GetWorkerStatus().worker_session_id;
		PlanEnvelope good_env;
		PlanEnvelope bad_env;
		con.context->RunFunctionInTransaction([&]() {
			good_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, "q_w_edge", w1_session, 0,
			                                                   scalar_phys->Root(), meta, frozen, 60000);
			bad_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, "q_w_err_notify", w1_session, 0,
			                                                  scalar_phys->Root(), meta, frozen, 60000);
		});
		bad_env.expected_pipeline_graph_digest = string(64, '0');
		bad_env.envelope_checksum = bad_env.ComputeEnvelopeChecksum();

		StartStageRequest no_targets_req;
		no_targets_req.query_id = "q_w_edge";
		no_targets_req.worker_session_id = w1_session;
		no_targets_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(good_env);
		no_targets_req.output_routing.kind = StageOutputRoutingKind::GATHER;
		auto no_targets_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*db1.instance, wsettings, no_targets_req);
		REQUIRE(!no_targets_resp.ok);
		REQUIRE(no_targets_resp.error_message.find("MISSING_TARGET_ENDPOINTS") != string::npos);

		StartStageRequest unreachable_notify_req;
		unreachable_notify_req.query_id = "q_w_err_notify";
		unreachable_notify_req.worker_session_id = w1_session;
		unreachable_notify_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(bad_env);
		unreachable_notify_req.output_routing.kind = StageOutputRoutingKind::GATHER;
		unreachable_notify_req.output_routing.target_endpoints = {unused_ep};
		auto unreachable_notify_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*db1.instance, wsettings, unreachable_notify_req);
		REQUIRE(!unreachable_notify_resp.ok);
		REQUIRE(unreachable_notify_resp.error_message.find("PIPELINE_GRAPH_DIGEST_MISMATCH") != string::npos);

		// ProbeRuntimeFilterSpec: DISABLED filter (L4488) and PUBLISHED filter with out-of-range scan_ordinal (L4495).
		auto w1_hub = QueryExchangeHub::Get(*db1.instance);
		PublishRuntimeFilterRequest pub_disabled;
		pub_disabled.query_id = "q_w_edge";
		pub_disabled.filter_id = 501;
		pub_disabled.disabled = true;
		w1_hub->PublishRuntimeFilter(pub_disabled);

		PublishRuntimeFilterRequest pub_valid;
		pub_valid.query_id = "q_w_edge";
		pub_valid.filter_id = 502;
		pub_valid.filter_kind = 1;
		pub_valid.has_bounds = true;
		pub_valid.min_val = 1;
		pub_valid.max_val = 100;
		pub_valid.bloom_keys = {42};
		w1_hub->PublishRuntimeFilter(pub_valid);

		StartStageRequest rf_probe_req;
		rf_probe_req.query_id = "q_w_edge";
		rf_probe_req.worker_session_id = w1_session;
		rf_probe_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(good_env);
		rf_probe_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		rf_probe_req.output_routing.exchange_id = 1;
		rf_probe_req.output_routing.spool_uri = std::filesystem::absolute(spool_dir.dir).string();

		ProbeRuntimeFilterSpec pf_dis;
		pf_dis.filter_id = 501;
		pf_dis.key_column_idx = 0;
		pf_dis.allow_scan_pushdown = true;
		pf_dis.target_scan_ordinal = 0;
		rf_probe_req.probe_filters.push_back(pf_dis);

		ProbeRuntimeFilterSpec pf_oob;
		pf_oob.filter_id = 502;
		pf_oob.key_column_idx = 0;
		pf_oob.allow_scan_pushdown = true;
		pf_oob.target_scan_ordinal = 999;
		rf_probe_req.probe_filters.push_back(pf_oob);

		auto rf_probe_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*db1.instance, wsettings, rf_probe_req);
		REQUIRE(rf_probe_resp.ok);
		REQUIRE(rf_probe_resp.rows_produced == 1);
		w1_hub->CleanupQuery("q_w_edge");
		LocalFileSystem fs;
		SharedSpoolExchange::CleanupQuerySpool(fs, std::filesystem::absolute(spool_dir.dir).string(), "q_w_edge");
	}

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}

TEST_CASE("Adversarial review regressions: drain self-join, Hive partition_info, LateMaterialization, remote cleanup, "
          "and pre-start cancellation",
          "[duckskein][distributed][cluster][regression]") {
	ScopedTempDir data_dir("duckskein_l3_data");
	ScopedTempDir spool_dir("duckskein_l3_spool");

	const auto ports = PickFreeLoopbackPorts(2);
	const string ep0 = "127.0.0.1:" + std::to_string(ports[0]);
	const string ep1 = "127.0.0.1:" + std::to_string(ports[1]);

	DuckDB db0(nullptr);
	DuckDB db1(nullptr);
	LoadDuckSkeinFull(db0);
	LoadDuckSkeinFull(db1);

	Connection con(db0);
	Connection w1_con(db1);
	Connection w1_stop_con(db1);

	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_start_worker('" + ep0 + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + ep1 + "')"), 0, 0).ToString() == "READY");

	QueryOk(con, "CALL duckskein_create_cluster('reg2')");
	QueryOk(con, "CALL duckskein_add_worker('reg2', '" + ep1 + "')");

	auto &w1_mgr = GetDatabaseState(*db1.instance)->GetClusterManager();
	auto coord_hub = QueryExchangeHub::Get(*db0.instance);
	auto w1_hub = QueryExchangeHub::Get(*db1.instance);

	const auto frozen = ReadFrozenQuerySettings(*con.context);
	const auto wsettings = ReadGlobalWorkerSettings(*con.context);
	const string abs_spool = std::filesystem::absolute(spool_dir.dir).string();

	auto make_blocking_exchange_stage_req = [&](const string &query_id, const string &worker_session_id) {
		const vector<LogicalType> types = {LogicalType::BIGINT};
		const vector<string> names = {"id"};

		PhysicalPlan phys_plan(Allocator::Get(*con.context));
		auto bd = make_uniq<ExchangeSourceBindData>();
		bd->query_id = query_id;
		bd->exchange_id = 1;
		bd->partition_id = 0;
		bd->column_names = names;
		bd->column_types = types;
		bd->use_shared_spool = false;
		bd->producer_count = 1;

		vector<ColumnIndex> col_ids = {ColumnIndex(0)};
		BoundTableFunction bfn(CreateExchangeSourceTableFunction());
		auto &scan = phys_plan.Make<PhysicalTableScan>(types, bfn, std::move(bd), types, col_ids, vector<idx_t> {},
		                                               names, nullptr, 1, ExtraOperatorInfo {}, vector<Value> {},
		                                               virtual_column_map_t {});
		phys_plan.SetRoot(scan);

		PhysicalPlanStartMetadata meta;
		meta.query_label = "blocking_exchange_stage:" + query_id;
		meta.types = types;
		meta.names = names;

		PlanEnvelope env;
		con.context->RunFunctionInTransaction([&]() {
			env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, query_id, worker_session_id, 0,
			                                              phys_plan.Root(), meta, frozen, 60000);
		});

		StartStageRequest req;
		req.query_id = query_id;
		req.worker_session_id = worker_session_id;
		req.stage_id = 0;
		req.worker_position = 0;
		req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(env);
		req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		req.output_routing.exchange_id = 2;
		req.output_routing.producer_partition = 0;
		req.output_routing.spool_uri = abs_spool;
		return req;
	};

	auto run_and_compare_exact = [&](const string &sql, bool ordered, const string &label,
	                                 DistributedQueryExecutionSummary *out_summary = nullptr) {
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'reg2'");
		auto actual = QueryOk(con, sql);
		AssertResultsEqual(*expected, *actual, ordered, label);
		if (out_summary) {
			REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, *out_summary));
		}
		QueryOk(con, "SET duckskein_execution = 'off'");
		return actual;
	};

	// 1. C-1-1: duckskein_stop_worker(drain := true, wait_ms := 0) AND wait_ms := 5000 while a stage is actively
	//    executing over TCP must drain cleanly with zero self-join std::terminate().
	{
		LocalFileSystem fs;

		// 1a. wait_ms := 0 triggers StopServer() from inside the HandleConnection worker thread on stage release.
		const string qid0 = "q_c11_drain_zero";
		fs.CreateDirectoriesRecursive(SharedSpoolExchange::BuildQueryDirectoryPath(abs_spool, qid0));
		w1_hub->PrepareChannel(qid0, 1, 0, 1, 1024ULL * 1024ULL);
		const string w1_session0 = w1_mgr.GetWorkerStatus().worker_session_id;
		auto req0 = make_blocking_exchange_stage_req(qid0, w1_session0);

		std::thread client_t0([&]() {
			try {
				(void)WorkerRpcClient::StartStageTask(ParseAndNormalizeEndpoint(ep1), wsettings, req0, 15000);
			} catch (const std::exception &) {
				// Acceptable if deferred server Stop() closes socket right after stage completes.
			}
		});

		while (w1_mgr.GetWorkerStatus().active_query_count == 0) {
			std::this_thread::yield();
		}

		auto drain0 = QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 0)");
		REQUIRE(Cell(*drain0, 0, 0).ToString() == "DRAINING");
		REQUIRE(Cell(*drain0, 2, 0).GetValue<uint64_t>() == 1);

		// Deterministic unblock: release the active stage on the HandleConnection worker thread.
		w1_hub->MarkProducerEos(qid0, 1, 0, 0);
		client_t0.join();

		while (w1_mgr.GetWorkerStatus().worker_state != WorkerServiceState::STOPPED) {
			std::this_thread::yield();
		}
		REQUIRE(w1_mgr.GetWorkerStatus().active_query_count == 0);
		w1_hub->CleanupQuery(qid0);
		SharedSpoolExchange::CleanupQuerySpool(fs, abs_spool, qid0);

		// Immediate restart on the same endpoint must reap retired stoppers and rebind cleanly.
		REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + ep1 + "')"), 0, 0).ToString() == "READY");

		// 1b. wait_ms := 5000 waits until the active stage finishes and stops cleanly on the caller thread.
		const string qid5 = "q_c11_drain_5000";
		fs.CreateDirectoriesRecursive(SharedSpoolExchange::BuildQueryDirectoryPath(abs_spool, qid5));
		w1_hub->PrepareChannel(qid5, 1, 0, 1, 1024ULL * 1024ULL);
		const string w1_session5 = w1_mgr.GetWorkerStatus().worker_session_id;
		auto req5 = make_blocking_exchange_stage_req(qid5, w1_session5);

		std::thread client_t5([&]() {
			try {
				(void)WorkerRpcClient::StartStageTask(ParseAndNormalizeEndpoint(ep1), wsettings, req5, 15000);
			} catch (const std::exception &) {
				// Acceptable if Stop() closes idle/finishing socket concurrently with response flush.
			}
		});

		while (w1_mgr.GetWorkerStatus().active_query_count == 0) {
			std::this_thread::yield();
		}

		string stop5_state;
		uint64_t stop5_active = 999;
		std::thread stop_t5([&]() {
			auto res = QueryOk(w1_stop_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
			stop5_state = Cell(*res, 0, 0).ToString();
			stop5_active = Cell(*res, 2, 0).GetValue<uint64_t>();
		});

		while (w1_mgr.GetWorkerStatus().worker_state != WorkerServiceState::DRAINING) {
			std::this_thread::yield();
		}

		w1_hub->MarkProducerEos(qid5, 1, 0, 0);
		stop_t5.join();
		client_t5.join();

		REQUIRE(stop5_state == "STOPPED");
		REQUIRE(stop5_active == 0);
		w1_hub->CleanupQuery(qid5);
		SharedSpoolExchange::CleanupQuerySpool(fs, abs_spool, qid5);

		// Restart Worker 1 for the remaining regression tests.
		REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + ep1 + "')"), 0, 0).ToString() == "READY");
		// Invalidate cached health probe from before restart so reg2 observes the new worker_session_id immediately.
		GetDatabaseState(*db0.instance)->GetClusterManager().ClearHealthCache();
		(void)QueryOk(con, "SELECT * FROM duckskein_cluster_check('reg2')");
	}

	// 2. C-1-4: Hive-partitioned Parquet PhysicalWindow, PhysicalAsOfJoin, and PhysicalPartitionedAggregate.
	{
		const auto hive_l_root = std::filesystem::absolute(data_dir.dir / "hive_l");
		const auto hive_r_root = std::filesystem::absolute(data_dir.dir / "hive_r");
		const vector<string> parts = {"a", "b", "c", "d"};
		for (idx_t p = 0; p < parts.size(); p++) {
			const auto l_dir = hive_l_root / ("part=" + parts[p]);
			const auto r_dir = hive_r_root / ("part=" + parts[p]);
			std::filesystem::create_directories(l_dir);
			std::filesystem::create_directories(r_dir);
			const int64_t base_id = static_cast<int64_t>(p * 50);
			QueryOk(con, "COPY (SELECT (i + " + std::to_string(base_id) +
			                 ") AS id, (i * 10)::BIGINT AS ts, "
			                 "((i * 7 + " +
			                 std::to_string(p) +
			                 ") % 100)::BIGINT AS val, "
			                 "CASE WHEN (i % 2) = 0 THEN 'TagA' ELSE 'taga' END AS tag "
			                 "FROM range(1, 51) t(i)) TO '" +
			                 (l_dir / "data.parquet").string() + "' (FORMAT PARQUET)");
			QueryOk(con, "COPY (SELECT (i * 15)::BIGINT AS ts, (i * 100 + " + std::to_string(p) +
			                 ")::BIGINT AS rval FROM range(1, 35) t(i)) TO '" + (r_dir / "data.parquet").string() +
			                 "' (FORMAT PARQUET)");
		}

		const string hive_l_glob = (hive_l_root / "*" / "*.parquet").string();
		const string hive_r_glob = (hive_r_root / "*" / "*.parquet").string();

		// 2a. Hive-partitioned PhysicalWindow (HASH_REPARTITION path) clears partition_info.partition_columns.
		DistributedQueryExecutionSummary win_hash_summary;
		run_and_compare_exact("SELECT part, id, SUM(val) OVER (PARTITION BY part ORDER BY id) AS run_sum "
		                      "FROM read_parquet('" +
		                          hive_l_glob + "', hive_partitioning = true) ORDER BY part, id",
		                      true, "c14_hive_window_hash_repartition", &win_hash_summary);
		REQUIRE(win_hash_summary.total_stages >= 2);
		REQUIRE(win_hash_summary.total_worker_optimizer_invocations == 0);

		// 2b. Hive-partitioned PhysicalWindow (GATHER fallback due to non-binary collation on secondary key).
		DistributedQueryExecutionSummary win_gather_summary;
		run_and_compare_exact("SELECT part, id, SUM(val) OVER (PARTITION BY part, tag COLLATE NOCASE ORDER BY id) "
		                      "AS run_sum FROM read_parquet('" +
		                          hive_l_glob + "', hive_partitioning = true) ORDER BY part, id",
		                      true, "c14_hive_window_gather", &win_gather_summary);
		REQUIRE(win_gather_summary.total_stages >= 2);
		REQUIRE(win_gather_summary.total_worker_optimizer_invocations == 0);

		// 2c. Hive-partitioned PhysicalAsOfJoin clears partition_infos when children are cut to exchanges.
		DistributedQueryExecutionSummary asof_summary;
		run_and_compare_exact("SELECT l.part, l.id, l.ts, r.rval "
		                      "FROM read_parquet('" +
		                          hive_l_glob +
		                          "', hive_partitioning = true) l "
		                          "ASOF JOIN read_parquet('" +
		                          hive_r_glob +
		                          "', hive_partitioning = true) r "
		                          "ON l.part = r.part AND l.ts >= r.ts ORDER BY l.part, l.id",
		                      true, "c14_hive_asof_join", &asof_summary);
		REQUIRE(asof_summary.total_stages >= 2);

		// 2d. An aggregate over the hive partitions needs the partition of every batch, which no exchange carries.
		RequireRunsLocally(con,
		                   "SELECT part, SUM(val) AS s, COUNT(*) AS c FROM read_parquet('" + hive_l_glob +
		                       "', hive_partitioning = true) GROUP BY part ORDER BY part",
		                   "operator PARTITIONED_AGGREGATE has no distributed algorithm",
		                   "c14_hive_partitioned_aggregate");
	}

	// 3. C-1-5: HandleOrder LateMaterialization false-match rejection vs genuine LateMaterialization TopN.
	{
		const string w0_path = std::filesystem::absolute(data_dir.dir / "lm_w0.parquet").string();
		const string w1_path = std::filesystem::absolute(data_dir.dir / "lm_w1.parquet").string();
		QueryOk(con, "COPY (SELECT i::BIGINT AS id, i::BIGINT AS col_a, (1001 - i)::BIGINT AS col_b, "
		             "'p1_' || i AS pad1, 'p2_' || i AS pad2, 'p3_' || i AS pad3, 'p4_' || i AS pad4, "
		             "(i * 3)::BIGINT AS pad5, (i * 5)::BIGINT AS pad6 "
		             "FROM range(1, 501) t(i)) TO '" +
		                 w0_path + "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::BIGINT AS id, i::BIGINT AS col_a, (1001 - i)::BIGINT AS col_b, "
		             "'p1_' || i AS pad1, 'p2_' || i AS pad2, 'p3_' || i AS pad3, 'p4_' || i AS pad4, "
		             "(i * 3)::BIGINT AS pad5, (i * 5)::BIGINT AS pad6 "
		             "FROM range(501, 1001) t(i)) TO '" +
		                 w1_path + "' (FORMAT PARQUET)");
		const string file_list = "['" + w0_path + "', '" + w1_path + "']";

		// 3a. Single file_index SEMI JOIN + mismatched ORDER BY must return all 1000 rows (NOT truncated to 600).
		auto res_1000 = RequireRunsLocally(con,
		                                   "SELECT p.id, p.col_b FROM read_parquet(" + file_list +
		                                       ") p "
		                                       "SEMI JOIN (SELECT file_index FROM read_parquet(" +
		                                       file_list +
		                                       ") ORDER BY file_index LIMIT 600) k "
		                                       "ON p.file_index = k.file_index ORDER BY p.col_b, p.id",
		                                   READS_FILE_INDEX, "c15_file_index_semi_join_1000_rows");
		REQUIRE(res_1000->RowCount() == 1000);

		// 3b. Single file_index SEMI JOIN with LIMIT 100 must return all 500 rows of file 0 (NOT truncated to 100).
		auto res_500 = RequireRunsLocally(con,
		                                  "SELECT p.id, p.col_b FROM read_parquet(" + file_list +
		                                      ") p "
		                                      "SEMI JOIN (SELECT file_index FROM read_parquet(" +
		                                      file_list +
		                                      ") ORDER BY file_index LIMIT 100) k "
		                                      "ON p.file_index = k.file_index ORDER BY p.col_b",
		                                  READS_FILE_INDEX, "c15_file_index_semi_join_500_rows");
		REQUIRE(res_500->RowCount() == 500);

		// 3c. Two-key SEMI JOINs that do NOT match LateMaterialization's exact (file_index, file_row_number)
		//     equality keys must reject LateMaterialization cleanly (project only join keys on RHS so TOP_N sits
		//     directly under the SEMI HASH_JOIN with no intervening PROJECTION).
		auto res_wrong_pair =
		    RequireRunsLocally(con,
		                       "SELECT p.id, p.col_a, p.col_b FROM read_parquet(" + file_list +
		                           ") p "
		                           "SEMI JOIN (SELECT file_index, col_a FROM read_parquet(" +
		                           file_list +
		                           ") ORDER BY col_a ASC LIMIT 100) k "
		                           "ON p.file_index = k.file_index AND p.col_a = k.col_a ORDER BY p.col_a ASC",
		                       READS_FILE_INDEX, "c15_wrong_two_key_semi_join");
		REQUIRE(res_wrong_pair->RowCount() == 100);

		auto res_non_eq =
		    RequireRunsLocally(con,
		                       "SELECT p.id, p.col_a, p.col_b FROM read_parquet(" + file_list +
		                           ") p "
		                           "SEMI JOIN (SELECT file_index, file_row_number FROM read_parquet(" +
		                           file_list +
		                           ") ORDER BY file_index ASC LIMIT 100) k "
		                           "ON p.file_index = k.file_index AND p.file_row_number <= k.file_row_number "
		                           "ORDER BY p.col_a ASC",
		                       READS_FILE_INDEX, "c15_non_eq_two_key_semi_join");
		REQUIRE(res_non_eq->RowCount() >= 100);

		auto res_swapped =
		    RequireRunsLocally(con,
		                       "SELECT p.id, p.col_a, p.col_b FROM read_parquet(" + file_list +
		                           ") p "
		                           "SEMI JOIN (SELECT file_index, file_row_number FROM read_parquet(" +
		                           file_list +
		                           ") ORDER BY file_index ASC LIMIT 100) k "
		                           "ON p.file_index = k.file_row_number AND p.file_row_number = k.file_index "
		                           "ORDER BY p.col_a ASC",
		                       READS_FILE_INDEX, "c15_swapped_row_id_semi_join");
		REQUIRE(res_swapped->RowCount() <= 4);

		// 3d. Explicit (file_index, file_row_number) SEMI JOIN with mismatched ORDER BY keys (col_b vs file_index)
		//     must fall back safely instead of selecting top-K by col_b instead of global top-K by file_index.
		auto res_mismatch =
		    RequireRunsLocally(con,
		                       "SELECT p.id, p.col_a, p.col_b FROM read_parquet(" + file_list +
		                           ") p "
		                           "SEMI JOIN (SELECT file_index, file_row_number FROM read_parquet(" +
		                           file_list +
		                           ") "
		                           "ORDER BY file_index ASC LIMIT 100) k "
		                           "ON p.file_index = k.file_index AND p.file_row_number = k.file_row_number "
		                           "ORDER BY p.col_b ASC",
		                       READS_FILE_INDEX, "c15_row_id_semi_join_order_key_mismatch");
		REQUIRE(res_mismatch->RowCount() == 100);

		QueryOk(con, "SET duckskein_execution = 'off'");

		// 3e. Genuine DuckDB LateMaterialization TopN (both simple and expression ORDER BY) still optimizes cleanly.
		DistributedQueryExecutionSummary lm_simple_summary;
		auto res_lm =
		    run_and_compare_exact("SELECT * FROM read_parquet(" + file_list + ") ORDER BY col_b DESC, id ASC LIMIT 10",
		                          true, "c15_genuine_late_mat_simple", &lm_simple_summary);
		REQUIRE(res_lm->RowCount() == 10);
		REQUIRE(lm_simple_summary.total_stages >= 2);
		REQUIRE(lm_simple_summary.total_worker_optimizer_invocations == 0);

		DistributedQueryExecutionSummary lm_expr_summary;
		auto res_lm_expr = run_and_compare_exact("SELECT * FROM read_parquet(" + file_list +
		                                             ") ORDER BY (col_a * 2 + col_b) DESC, id ASC LIMIT 10",
		                                         true, "c15_genuine_late_mat_expr", &lm_expr_summary);
		REQUIRE(res_lm_expr->RowCount() == 10);
		REQUIRE(lm_expr_summary.total_stages >= 2);
		REQUIRE(lm_expr_summary.total_worker_optimizer_invocations == 0);
	}

	// 4. C-1-7 & C-1-8c: Multi-stage distributed join and early-stop LIMIT clean up remote worker QueryExchangeHub.
	{
		const string lhs0 = std::filesystem::absolute(data_dir.dir / "join_l0.parquet").string();
		const string lhs1 = std::filesystem::absolute(data_dir.dir / "join_l1.parquet").string();
		const string rhs0 = std::filesystem::absolute(data_dir.dir / "join_r0.parquet").string();
		const string rhs1 = std::filesystem::absolute(data_dir.dir / "join_r1.parquet").string();
		QueryOk(con, "COPY (SELECT i::BIGINT AS k, (i * 10)::BIGINT AS lv FROM range(1, 2001) t(i)) TO '" + lhs0 +
		                 "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::BIGINT AS k, (i * 10)::BIGINT AS lv FROM range(2001, 4001) t(i)) TO '" + lhs1 +
		                 "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::BIGINT AS k, (i * 3)::BIGINT AS rv FROM range(1, 1501) t(i)) TO '" + rhs0 +
		                 "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::BIGINT AS k, (i * 3)::BIGINT AS rv FROM range(1501, 3001) t(i)) TO '" + rhs1 +
		                 "' (FORMAT PARQUET)");

		const string l_glob = "['" + lhs0 + "', '" + lhs1 + "']";
		const string r_glob = "['" + rhs0 + "', '" + rhs1 + "']";

		// Multi-stage hash join across 2 workers: triggers PrepareExchange + RuntimeFilter on remote Worker 1, then
		// CLEANUP_QUERY_REQ must release all remote QueryExchangeHub state on completion.
		DistributedQueryExecutionSummary join_summary;
		run_and_compare_exact("SELECT COUNT(*) AS cnt, SUM(l.lv + r.rv) AS total "
		                      "FROM read_parquet(" +
		                          l_glob + ") l JOIN read_parquet(" + r_glob + ") r ON l.k = r.k",
		                      true, "c17_remote_hub_cleanup_join", &join_summary);
		REQUIRE(join_summary.total_stages >= 3);
		REQUIRE(join_summary.total_worker_optimizer_invocations == 0);

		REQUIRE(w1_hub->ActiveChannelCount() == 0);
		REQUIRE(w1_hub->ActiveRuntimeFilterCount() == 0);
		REQUIRE(w1_hub->CancelledQueryCount() == 0);
		REQUIRE(w1_hub->ActiveCancelCallbackCount() == 0);
		REQUIRE(coord_hub->ActiveChannelCount() == 0);
		REQUIRE(coord_hub->ActiveRuntimeFilterCount() == 0);
		REQUIRE(coord_hub->CancelledQueryCount() == 0);
		REQUIRE(coord_hub->ActiveCancelCallbackCount() == 0);

		// Early-stop LIMIT (C-1-8c): Coordinator cancels workers without prematurely ripping out hub state before
		// worker threads join, then cleanup_guard cleans both local and remote hubs.
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'reg2'");
		auto lim_res = QueryOk(con, "SELECT k, lv FROM read_parquet(" + l_glob + ") LIMIT 5");
		REQUIRE(lim_res->RowCount() == 5);
		QueryOk(con, "SET duckskein_execution = 'off'");

		REQUIRE(w1_hub->ActiveChannelCount() == 0);
		REQUIRE(w1_hub->CancelledQueryCount() == 0);
		REQUIRE(w1_hub->ActiveCancelCallbackCount() == 0);
		REQUIRE(coord_hub->ActiveChannelCount() == 0);
		REQUIRE(coord_hub->CancelledQueryCount() == 0);
		REQUIRE(coord_hub->ActiveCancelCallbackCount() == 0);
	}

	// 5. C-1-8b: Early cancellation before stage registration or during RF wait prevents stage execution.
	{
		// Build a trivial 1-row scalar stage plan for Worker 1.
		unique_ptr<PhysicalPlan> scalar_phys;
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT 42 AS v");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			PhysicalPlanGenerator gen(*con.context);
			scalar_phys = gen.Plan(std::move(logical));
		});
		REQUIRE(scalar_phys != nullptr);

		const string w1_session = w1_mgr.GetWorkerStatus().worker_session_id;
		PhysicalPlanStartMetadata meta;
		meta.query_label = "c18b_scalar_stage";
		meta.types = {LogicalType::INTEGER};
		meta.names = {"v"};

		// 5a. Cancel arrives BEFORE ExecuteStageTaskOnWorker registers its cancel callback.
		const string pre_qid = "q_c18b_pre_cancelled";
		PlanEnvelope pre_env;
		con.context->RunFunctionInTransaction([&]() {
			pre_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, pre_qid, w1_session, 0, scalar_phys->Root(),
			                                                  meta, frozen, 60000);
		});
		StartStageRequest pre_req;
		pre_req.query_id = pre_qid;
		pre_req.worker_session_id = w1_session;
		pre_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(pre_env);
		pre_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		pre_req.output_routing.exchange_id = 1;
		pre_req.output_routing.spool_uri = abs_spool;

		w1_hub->CancelQuery(pre_qid, "cancelled before stage start");
		REQUIRE(w1_hub->IsQueryCancelled(pre_qid));

		auto pre_resp = DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*db1.instance, wsettings, pre_req);
		REQUIRE(!pre_resp.ok);
		REQUIRE(pre_resp.error_message.find("QUERY_CANCELLED") != string::npos);
		REQUIRE(pre_resp.rows_produced == 0);
		REQUIRE(pre_resp.bytes_sent == 0);
		REQUIRE(w1_hub->ActiveCancelCallbackCount() == 0);
		w1_hub->CleanupQuery(pre_qid);
		REQUIRE(!w1_hub->IsQueryCancelled(pre_qid));

		// 5b. Cancel arrives AFTER RegisterCancelCallback while blocked in WaitForRuntimeFilter.
		const string rf_qid = "q_c18b_rf_wait_cancelled";
		PlanEnvelope rf_env;
		con.context->RunFunctionInTransaction([&]() {
			rf_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*con.context, rf_qid, w1_session, 0, scalar_phys->Root(),
			                                                 meta, frozen, 60000);
		});
		StartStageRequest rf_req;
		rf_req.query_id = rf_qid;
		rf_req.worker_session_id = w1_session;
		rf_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(rf_env);
		rf_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		rf_req.output_routing.exchange_id = 1;
		rf_req.output_routing.spool_uri = abs_spool;
		ProbeRuntimeFilterSpec pf;
		pf.filter_id = 888;
		pf.key_column_idx = 0;
		pf.wait_timeout_ms = 5000;
		rf_req.probe_filters.push_back(pf);

		StartStageResponse rf_resp;
		std::thread worker_t([&]() {
			rf_resp = DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*db1.instance, wsettings, rf_req);
		});
		while (w1_hub->ActiveCancelCallbackCount() == 0) {
			std::this_thread::yield();
		}
		w1_hub->CancelQuery(rf_qid, "cancelled during runtime filter wait");
		worker_t.join();

		REQUIRE(!rf_resp.ok);
		REQUIRE(rf_resp.error_message.find("QUERY_CANCELLED") != string::npos);
		REQUIRE(rf_resp.rows_produced == 0);
		REQUIRE(rf_resp.bytes_sent == 0);
		REQUIRE(w1_hub->ActiveCancelCallbackCount() == 0);
		w1_hub->CleanupQuery(rf_qid);

		// 5c. C-1-2: Live duckskein_cancel_query exercises weak_ptr<ClientContext> cancel callback in
		//     DistributedPlanInitGlobal without raw-reference UAF even under concurrent execution teardown.
		{
			const string cancel_f0 = std::filesystem::absolute(data_dir.dir / "cancel_f0.parquet").string();
			const string cancel_f1 = std::filesystem::absolute(data_dir.dir / "cancel_f1.parquet").string();
			QueryOk(con, "COPY (SELECT i::BIGINT AS k, (i * 2)::BIGINT AS v FROM range(1, 50001) t(i)) TO '" +
			                 cancel_f0 + "' (FORMAT PARQUET)");
			QueryOk(con, "COPY (SELECT i::BIGINT AS k, (i * 2)::BIGINT AS v FROM range(50001, 100001) t(i)) TO '" +
			                 cancel_f1 + "' (FORMAT PARQUET)");
			const string c_glob = "['" + cancel_f0 + "', '" + cancel_f1 + "']";

			Connection query_con(db0);
			Connection cancel_con(db0);
			QueryOk(query_con, "SET duckskein_execution = 'force'");
			QueryOk(query_con, "SET duckskein_cluster = 'reg2'");
			auto db_state = GetDatabaseState(*db0.instance);

			std::atomic<bool> query_done {false};
			std::atomic<bool> cancel_invoked {false};
			std::thread cancel_watcher([&]() {
				while (!query_done.load(std::memory_order_acquire)) {
					const auto active = db_state->ListQueries();
					for (const auto &entry : active) {
						if (entry.state == "RUNNING") {
							auto cres = cancel_con.Query("CALL duckskein_cancel_query('" + entry.query_id + "')");
							if (cres && !cres->HasError()) {
								cancel_invoked.store(true, std::memory_order_release);
								return;
							}
						}
					}
					std::this_thread::yield();
				}
			});

			// Heavy self-join ensures RUNNING registration stays active long enough for duckskein_cancel_query to fire.
			auto heavy_res = query_con.Query("SELECT COUNT(*) FROM read_parquet(" + c_glob + ") a JOIN read_parquet(" +
			                                 c_glob + ") b ON (a.k % 50) = (b.k % 50)");
			query_done.store(true, std::memory_order_release);
			cancel_watcher.join();
			REQUIRE(cancel_invoked.load(std::memory_order_acquire));
			REQUIRE(heavy_res != nullptr);
			REQUIRE(heavy_res->HasError());
		}
	}

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}

//===--------------------------------------------------------------------===//
// Module 5 Deep Review Hardening Regressions (M5-1 through M5-11)
//===--------------------------------------------------------------------===//

TEST_CASE("Module 5 deep review hardening regressions (M5-1 through M5-11)",
          "[duckskein][execution][distributed_execution][cluster]") {
	ScopedTempDir data_dir("duckskein_m5_data");
	ScopedTempDir spool_dir("duckskein_m5_spool");
	const string abs_spool = std::filesystem::absolute(spool_dir.dir).string();
	const auto ports = PickFreeLoopbackPorts(2);
	const string ep0 = "127.0.0.1:" + std::to_string(ports[0]);
	const string ep1 = "127.0.0.1:" + std::to_string(ports[1]);

	// 1. M5-11 & M5-10: PrepareOutputChunk aliasing safety + tracked Allocator on ApplyRuntimeFilterToChunk and
	//    HashPartitionChunk.
	{
		DuckDB alloc_db(nullptr);
		Connection alloc_con(alloc_db);
		auto &tracked_alloc = Allocator::Get(*alloc_con.context);

		const vector<LogicalType> types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		auto aliased_src = MakeIntStringChunk(1, 8, false);
		auto input_chunk = MakeIntStringChunk(101, 8, false);

		DataChunk dst;
		dst.InitializeEmpty(types);
		dst.Reference(*aliased_src);

		PublishedRuntimeFilter rf;
		rf.filter_id = 1;
		rf.kind = RuntimeFilterKind::BLOOM_SET;
		rf.state = FilterPublishState::PUBLISHED;
		rf.effective_mode = AdaptiveFilterMode::EXACT_IN_SET;
		rf.bloom_keys = {102, 105, 107};

		REQUIRE(ApplyRuntimeFilterToChunk(*input_chunk, 0, rf, dst, tracked_alloc) == 3);
		REQUIRE(dst.size() == 3);
		REQUIRE(dst.GetValue(0, 0).GetValue<int64_t>() == 102);
		REQUIRE(dst.GetValue(0, 1).GetValue<int64_t>() == 105);
		REQUIRE(dst.GetValue(0, 2).GetValue<int64_t>() == 107);
		// Original aliased_src buffers MUST be completely untouched.
		REQUIRE(aliased_src->size() == 8);
		for (idx_t r = 0; r < 8; r++) {
			REQUIRE(aliased_src->GetValue(0, r).GetValue<int64_t>() == static_cast<int64_t>(r + 1));
			REQUIRE(aliased_src->GetValue(1, r).ToString() == "row_val_" + std::to_string(r + 1));
		}

		// HashPartitionChunk accepts a tracked Allocator and leaves input buffers completely untouched.
		auto part_outs = HashPartitionChunk(*input_chunk, {0}, 2, tracked_alloc);
		REQUIRE(part_outs.size() == 2);
		const idx_t total_part_rows =
		    (part_outs[0] ? part_outs[0]->size() : 0) + (part_outs[1] ? part_outs[1]->size() : 0);
		REQUIRE(total_part_rows == 8);
		for (idx_t r = 0; r < 8; r++) {
			REQUIRE(aliased_src->GetValue(0, r).GetValue<int64_t>() == static_cast<int64_t>(r + 1));
			REQUIRE(aliased_src->GetValue(1, r).ToString() == "row_val_" + std::to_string(r + 1));
		}

		// Unsupported key type (DOUBLE) fails open via PrepareOutputChunk without touching input.
		DataChunk dbl_chunk;
		dbl_chunk.Initialize(tracked_alloc, {LogicalType::DOUBLE});
		dbl_chunk.data[0].Append(Value::DOUBLE(1.5));
		dbl_chunk.data[0].Append(Value::DOUBLE(2.5));
		dbl_chunk.CheckCardinality(2);
		DataChunk dbl_out;
		REQUIRE(ApplyRuntimeFilterToChunk(dbl_chunk, 0, rf, dbl_out, tracked_alloc) == 2);
		REQUIRE(dbl_out.size() == 2);
	}

	// 2. M5-7 + M2-2 + M5-2 backpressure wakeup unit test in MultiProducerExchangeChannel & QueryExchangeHub.
	{
		DuckDB hub_db(nullptr);
		LoadDuckSkeinFull(hub_db);
		Connection hub_con(hub_db);
		auto hub = QueryExchangeHub::Get(*hub_db.instance);

		auto chunk = MakeIntStringChunk(1, 16, false);
		auto frame = DataChunkWireCodec::EncodeChunk(*chunk, 1, 0, 0, optional_idx(), false);
		const uint64_t tight_credit = static_cast<uint64_t>(frame.size()) + 16ULL;

		// 2a. Out-of-range producer_partition rejected loudly with INVALID_PRODUCER_PARTITION.
		auto ch_eos = hub->PrepareChannel("q_m5_7_eos", 1, 0, 2, 1024ULL * 1024ULL);
		ExpectThrowsContaining([&]() { ch_eos->MarkProducerEos(2); }, "INVALID_PRODUCER_PARTITION");
		ExpectThrowsContaining([&]() { ch_eos->MarkProducerEos(999); }, "INVALID_PRODUCER_PARTITION");

		// 2b. PushFrameBlocking & QueryExchangeHub::PushFrame wake immediately after all producers EOS (no 30s stall).
		auto ch_full = hub->PrepareChannel("q_m5_7_full", 1, 0, 1, tight_credit);
		REQUIRE(ch_full->PushFrameBlocking(0, frame, 5000) == ExchangePushResult::ACCEPTED);
		ch_full->MarkProducerEos(0);
		REQUIRE(ch_full->IsProducerFinished());

		const auto t0 = std::chrono::steady_clock::now();
		ExpectThrowsContaining([&]() { (void)ch_full->PushFrameBlocking(0, frame, 30000); },
		                       "FRAME_AFTER_END_OF_STREAM");
		ExpectThrowsContaining([&]() { hub->PushFrame("q_m5_7_full", 1, 0, 0, frame); }, "FRAME_AFTER_END_OF_STREAM");
		const auto eos_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
		REQUIRE(eos_ms < 1000);
		hub->CleanupQuery("q_m5_7_eos");
		hub->CleanupQuery("q_m5_7_full");

		// 2c. M5-2 backpressure-triggered WaitForRuntimeFilter wakeup (< 1s despite 5000ms RF timeout).
		hub->NotifyExchangeBackpressure("");
		const string bp_qid = "q_m5_2_bp_wake";
		auto ch_bp = hub->PrepareChannel(bp_qid, 7, 0, 1, tight_credit);
		hub->PushFrame(bp_qid, 7, 0, 0, frame);
		REQUIRE(!hub->IsQueryBackpressureBypassed(bp_qid));

		std::atomic<bool> waiter_started {false};
		shared_ptr<const PublishedRuntimeFilter> wait_res;
		std::thread rf_waiter([&]() {
			waiter_started.store(true, std::memory_order_release);
			wait_res = hub->WaitForRuntimeFilter(bp_qid, 42, DeadlineAfterMs(5000));
		});
		while (!waiter_started.load(std::memory_order_acquire)) {
			std::this_thread::yield();
		}

		// Second push hits credit backpressure, calls NotifyExchangeBackpressure(bp_qid), waking rf_waiter immediately.
		std::atomic<bool> push_done {false};
		const auto bp_start = std::chrono::steady_clock::now();
		std::thread pusher([&]() {
			hub->PushFrame(bp_qid, 7, 0, 0, frame);
			push_done.store(true, std::memory_order_release);
		});
		rf_waiter.join();
		const auto bp_wake_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - bp_start).count();
		REQUIRE(wait_res == nullptr);
		REQUIRE(hub->IsQueryBackpressureBypassed(bp_qid));
		REQUIRE(bp_wake_ms < 1000);

		// Drain first frame so pusher completes cleanly.
		DataChunk popped;
		DataChunkFrameHeader popped_hdr;
		REQUIRE(ch_bp->PopChunkBlocking(Allocator::DefaultAllocator(), popped, popped_hdr, *hub_con.context) ==
		        PopStatus::CHUNK);
		pusher.join();
		REQUIRE(push_done.load(std::memory_order_acquire));

		hub->CleanupQuery(bp_qid);
		REQUIRE(!hub->IsQueryBackpressureBypassed(bp_qid));

		// 2d. M2-2: ExchangeSourceDeserialize and ExchangeSourceInitGlobal reject path-traversal spool query_id.
		{
			const vector<LogicalType> k_types = {LogicalType::BIGINT};
			const vector<string> k_names = {"k"};
			PhysicalPlan bad_plan(Allocator::Get(*hub_con.context));
			auto bad_bd = make_uniq<ExchangeSourceBindData>();
			bad_bd->query_id = "../escape_spool";
			bad_bd->exchange_id = 1;
			bad_bd->partition_id = 0;
			bad_bd->column_names = k_names;
			bad_bd->column_types = k_types;
			bad_bd->use_shared_spool = true;
			bad_bd->spool_uri = abs_spool;
			bad_bd->producer_count = 1;

			auto bad_bd_copy = bad_bd->Copy();
			vector<ColumnIndex> col_ids = {ColumnIndex(0)};
			BoundTableFunction bfn(CreateExchangeSourceTableFunction());
			auto &bad_scan = bad_plan.Make<PhysicalTableScan>(
			    k_types, bfn, std::move(bad_bd), k_types, col_ids, vector<idx_t> {}, k_names, nullptr, 1,
			    ExtraOperatorInfo {}, vector<Value> {}, virtual_column_map_t {});
			bad_plan.SetRoot(bad_scan);

			MemoryStream out_stream;
			hub_con.context->RunFunctionInTransaction(
			    [&]() { PhysicalPlanCodec::Serialize(*hub_con.context, bad_plan.Root(), out_stream); });
			vector<data_t> wire_bytes(out_stream.GetData(), out_stream.GetData() + out_stream.GetPosition());

			ExpectThrowsContaining(
			    [&]() {
				    hub_con.context->RunFunctionInTransaction([&]() {
					    ConstBytesReadStream in_stream(wire_bytes.data(), wire_bytes.size());
					    bound_parameter_map_t params;
					    (void)PhysicalPlanCodec::Deserialize(*hub_con.context, in_stream, params);
				    });
			    },
			    "INVALID_SPOOL_QUERY_ID");

			auto fn = CreateExchangeSourceTableFunction();
			TableFunctionInitInput init_input(bad_bd_copy.get(), vector<column_t> {0}, vector<idx_t> {}, nullptr);
			ExpectThrowsContaining([&]() { (void)fn.init_global(*hub_con.context, init_input); },
			                       "INVALID_SPOOL_QUERY_ID");

			auto empty_uri_bd = make_uniq<ExchangeSourceBindData>();
			empty_uri_bd->query_id = "q_m5_empty_uri";
			empty_uri_bd->exchange_id = 1;
			empty_uri_bd->partition_id = 0;
			empty_uri_bd->column_names = k_names;
			empty_uri_bd->column_types = k_types;
			empty_uri_bd->use_shared_spool = true;
			empty_uri_bd->spool_uri = "";
			empty_uri_bd->producer_count = 1;
			TableFunctionInitInput empty_uri_in(empty_uri_bd.get(), vector<column_t> {0}, vector<idx_t> {}, nullptr);
			ExpectThrowsContaining([&]() { (void)fn.init_global(*hub_con.context, empty_uri_in); },
			                       "MISSING_EXCHANGE_SPOOL_URI");
		}

		// 2e. M5-10: Incremental SHARED_SPOOL streaming across multiple producer segments (including 0-row chunks and
		//     an empty segment) via ExchangeSourceInitGlobal + ExchangeSourceScan.
		{
			auto &fs = FileSystem::GetFileSystem(*hub_con.context);
			const string sp_qid = "q_m5_10_spool_stream";
			const vector<LogicalType> sp_types = {LogicalType::BIGINT, LogicalType::VARCHAR};
			auto c0 = MakeIntStringChunk(1, 100, false);
			auto c1 = make_uniq<DataChunk>();
			c1->Initialize(Allocator::DefaultAllocator(), sp_types);
			c1->Reset();
			auto c2 = MakeIntStringChunk(101, 150, false);
			auto c3 = MakeIntStringChunk(251, 80, false);

			{
				auto w0 = SharedSpoolExchange::CreateWriter(fs, abs_spool, sp_qid, 3, 0, false);
				w0->AppendChunk(*c0);
				w0->AppendChunk(*c1);
				w0->AppendChunk(*c2);
				(void)w0->SealSegment();

				auto w1 = SharedSpoolExchange::CreateWriter(fs, abs_spool, sp_qid, 3, 1, false);
				(void)w1->SealSegment();

				auto w2 = SharedSpoolExchange::CreateWriter(fs, abs_spool, sp_qid, 3, 2, false);
				w2->AppendChunk(*c3);
				(void)w2->SealSegment();
			}

			auto sp_bd = make_uniq<ExchangeSourceBindData>();
			sp_bd->query_id = sp_qid;
			sp_bd->exchange_id = 3;
			sp_bd->partition_id = 0;
			sp_bd->column_names = {"k", "s"};
			sp_bd->column_types = sp_types;
			sp_bd->use_shared_spool = true;
			sp_bd->spool_uri = abs_spool;
			sp_bd->producer_count = 3;

			auto fn = CreateExchangeSourceTableFunction();
			TableFunctionInitInput init_input(sp_bd.get(), vector<column_t> {0, 1}, vector<idx_t> {}, nullptr);
			auto gstate = fn.init_global(*hub_con.context, init_input);
			REQUIRE(gstate != nullptr);

			TableFunctionInput tf_input(sp_bd.get(), nullptr, gstate.get());
			vector<idx_t> chunk_sizes;
			idx_t total_rows = 0;
			while (true) {
				DataChunk out;
				out.Initialize(Allocator::Get(*hub_con.context), sp_types);
				fn.function(*hub_con.context, tf_input, out);
				if (out.size() == 0) {
					break;
				}
				chunk_sizes.push_back(out.size());
				total_rows += out.size();
			}
			REQUIRE(chunk_sizes == vector<idx_t> {100, 150, 80});
			REQUIRE(total_rows == 330);

			// Interrupted ClientContext during spool scan throws InterruptException cleanly.
			auto gstate_int = fn.init_global(*hub_con.context, init_input);
			TableFunctionInput tf_int(sp_bd.get(), nullptr, gstate_int.get());
			hub_con.context->Interrupt();
			bool saw_spool_interrupt = false;
			try {
				DataChunk out_int;
				out_int.Initialize(Allocator::Get(*hub_con.context), sp_types);
				fn.function(*hub_con.context, tf_int, out_int);
			} catch (const InterruptException &) {
				saw_spool_interrupt = true;
			}
			hub_con.context->ClearInterrupt();
			REQUIRE(saw_spool_interrupt);

			SharedSpoolExchange::CleanupQuerySpool(fs, abs_spool, sp_qid);
		}
	}

	// 3. M5-9: BuildWorkerRpcHandlers captures weak_ptr<DatabaseInstance>; every single RPC callback throws
	//    WORKER_SHUTTING_DOWN cleanly after DatabaseInstance destruction (zero UAF).
	{
		WorkerRpcHandlers handlers;
		{
			DuckDB temp_db(nullptr);
			LoadDuckSkeinFull(temp_db);
			handlers = DistributedQueryCoordinator::BuildWorkerRpcHandlers(*temp_db.instance, GlobalWorkerSettings(),
			                                                               "127.0.0.1:19999", "sess-m5-9-shutdown");
		}
		ExpectThrowsContaining([&]() { (void)handlers.on_hello(HelloRequest {}); }, "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { (void)handlers.on_prepare_exchange(PrepareExchangeRequest {}); },
		                       "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { (void)handlers.on_start_stage(StartStageRequest {}); }, "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { handlers.on_exchange_data(ExchangeDataRequest {}); }, "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { handlers.on_exchange_eos(ExchangeEosRequest {}); }, "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { handlers.on_exchange_error(ExchangeErrorRequest {}); }, "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { (void)handlers.on_cancel_query(CancelQueryRequest {}); },
		                       "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { (void)handlers.on_heartbeat(HeartbeatRequest {}); }, "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { (void)handlers.on_publish_runtime_filter(PublishRuntimeFilterRequest {}); },
		                       "WORKER_SHUTTING_DOWN");
		ExpectThrowsContaining([&]() { (void)handlers.on_cleanup_query(CleanupQueryRequest {}); },
		                       "WORKER_SHUTTING_DOWN");
	}

	// Start a live 2-worker cluster for M5-5, M5-1 (+ M2-24), M5-3, M5-6, M5-2, M5-8, M5-10 end-to-end regressions.
	DuckDB db0(nullptr);
	DuckDB db1(nullptr);
	LoadDuckSkeinFull(db0);
	LoadDuckSkeinFull(db1);
	Connection con(db0);
	Connection w1_con(db1);

	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_start_worker('" + ep0 + "')"), 0, 0).ToString() == "READY");
	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_start_worker('" + ep1 + "')"), 0, 0).ToString() == "READY");
	QueryOk(con, "CALL duckskein_create_cluster('m5_2node')");
	QueryOk(con, "CALL duckskein_add_worker('m5_2node', '" + ep1 + "')");

	auto coord_hub = QueryExchangeHub::Get(*db0.instance);
	auto w1_hub = QueryExchangeHub::Get(*db1.instance);
	const auto wsettings = ReadGlobalWorkerSettings(*con.context);
	const auto frozen = ReadFrozenQuerySettings(*con.context);

	// 4. M5-5 & M5-2 shared deadline: Draining Worker on_hello/admission/session fencing + shared pre-start RF wait.
	{
		DuckDB drain_db(nullptr);
		LoadDuckSkeinFull(drain_db);
		Connection drain_con(drain_db);
		const auto drain_port = PickFreeLoopbackPorts(1)[0];
		const string drain_ep = "127.0.0.1:" + std::to_string(drain_port);
		REQUIRE(Cell(*QueryOk(drain_con, "CALL duckskein_start_worker('" + drain_ep + "')"), 0, 0).ToString() ==
		        "READY");

		auto &drain_mgr = GetDatabaseState(*drain_db.instance)->GetClusterManager();
		const string live_sess = drain_mgr.GetWorkerStatus().worker_session_id;
		REQUIRE(!live_sess.empty());
		auto handlers =
		    DistributedQueryCoordinator::BuildWorkerRpcHandlers(*drain_db.instance, wsettings, drain_ep, live_sess);

		// READY -> reachable == true, detail == "Ready".
		const auto ready_hello = handlers.on_hello(HelloRequest {});
		REQUIRE(ready_hello.reachable);
		REQUIRE(ready_hello.detail == "Ready");

		// Build a valid trivial scalar plan envelope for drain_db.
		unique_ptr<PhysicalPlan> scalar_phys;
		drain_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*drain_con.context);
			parser.ParseQuery("SELECT 7 AS v");
			Planner planner(*drain_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *drain_con.context);
			auto logical = optimizer.Optimize(std::move(planner.plan));
			PhysicalPlanGenerator gen(*drain_con.context);
			scalar_phys = gen.Plan(std::move(logical));
		});
		PhysicalPlanStartMetadata meta;
		meta.query_label = "m5_5_scalar";
		meta.types = {LogicalType::INTEGER};
		meta.names = {"v"};

		// Session fencing: FORGED-SESSION-ID rejected while READY.
		PlanEnvelope forged_env;
		drain_con.context->RunFunctionInTransaction([&]() {
			forged_env = PlanEnvelopeCodec::SealFromPhysicalPlan(
			    *drain_con.context, "q_m5_5_forged", "FORGED-SESSION-ID", 0, scalar_phys->Root(), meta, frozen, 60000);
		});
		StartStageRequest forged_req;
		forged_req.query_id = "q_m5_5_forged";
		forged_req.worker_session_id = "FORGED-SESSION-ID";
		forged_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(forged_env);
		forged_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		forged_req.output_routing.exchange_id = 1;
		forged_req.output_routing.spool_uri = abs_spool;
		const auto forged_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*drain_db.instance, wsettings, forged_req);
		REQUIRE(!forged_resp.ok);
		REQUIRE(forged_resp.error_message.find("SESSION") != string::npos);

		// M5-2 shared single pre-start RF wait deadline: 4 unpublished filters with wait_timeout_ms=100 wait ~100ms
		// total (NOT 400ms sequential!).
		PlanEnvelope rf_budget_env;
		drain_con.context->RunFunctionInTransaction([&]() {
			rf_budget_env =
			    PlanEnvelopeCodec::SealFromPhysicalPlan(*drain_con.context, "q_m5_2_shared_rf_deadline", live_sess, 0,
			                                            scalar_phys->Root(), meta, frozen, 60000);
		});
		StartStageRequest rf_budget_req;
		rf_budget_req.query_id = "q_m5_2_shared_rf_deadline";
		rf_budget_req.worker_session_id = live_sess;
		rf_budget_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(rf_budget_env);
		rf_budget_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		rf_budget_req.output_routing.exchange_id = 1;
		rf_budget_req.output_routing.spool_uri = abs_spool;
		for (uint32_t fid = 1; fid <= 4; fid++) {
			ProbeRuntimeFilterSpec pf;
			pf.filter_id = fid;
			pf.key_column_idx = 0;
			pf.wait_timeout_ms = 100;
			rf_budget_req.probe_filters.push_back(pf);
		}
		auto &drain_fs = FileSystem::GetFileSystem(*drain_con.context);
		drain_fs.CreateDirectoriesRecursive(
		    SharedSpoolExchange::BuildQueryDirectoryPath(abs_spool, rf_budget_req.query_id));
		const auto t_rf0 = std::chrono::steady_clock::now();
		const auto rf_budget_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*drain_db.instance, wsettings, rf_budget_req);
		const auto rf_budget_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t_rf0).count();
		REQUIRE(rf_budget_resp.ok);
		REQUIRE(rf_budget_ms < 280);
		SharedSpoolExchange::CleanupQuerySpool(drain_fs, abs_spool, rf_budget_req.query_id);

		// Transition to DRAINING while holding 1 active query generation token.
		const uint64_t active_gen = drain_mgr.TryAcquireActiveWorkerQuery();
		REQUIRE(active_gen != 0);
		Connection stop_con(drain_db);
		string stop_state;
		std::thread stopper([&]() {
			auto res = QueryOk(stop_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
			stop_state = Cell(*res, 0, 0).ToString();
		});
		while (drain_mgr.GetWorkerStatus().worker_state != WorkerServiceState::DRAINING) {
			std::this_thread::yield();
		}

		const auto draining_hello = handlers.on_hello(HelloRequest {});
		REQUIRE(!draining_hello.reachable);
		REQUIRE(draining_hello.detail == "Draining");

		PlanEnvelope drain_env;
		drain_con.context->RunFunctionInTransaction([&]() {
			drain_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*drain_con.context, "q_m5_5_draining", live_sess, 0,
			                                                    scalar_phys->Root(), meta, frozen, 60000);
		});
		StartStageRequest drain_req;
		drain_req.query_id = "q_m5_5_draining";
		drain_req.worker_session_id = live_sess;
		drain_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(drain_env);
		drain_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		drain_req.output_routing.exchange_id = 1;
		drain_req.output_routing.spool_uri = abs_spool;
		const auto drain_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*drain_db.instance, wsettings, drain_req);
		REQUIRE(!drain_resp.ok);
		REQUIRE(drain_resp.error_message.find("WORKER_DRAINING") != string::npos);
		REQUIRE(drain_mgr.GetWorkerStatus().active_query_count == 1);

		const auto drain_forged_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*drain_db.instance, wsettings, forged_req);
		REQUIRE(!drain_forged_resp.ok);
		REQUIRE(drain_forged_resp.error_message.find("WORKER_DRAINING") != string::npos);

		drain_mgr.ReleaseActiveWorkerQuery(active_gen);
		stopper.join();
		REQUIRE(stop_state == "STOPPED");

		const auto stopped_hello = handlers.on_hello(HelloRequest {});
		REQUIRE(!stopped_hello.reachable);
		REQUIRE(stopped_hello.detail == "Stopped");
	}

	// Generate Parquet fixtures for end-to-end M5-1, M5-2, M5-3, M5-6, M5-10 tests.
	const string pf0 = std::filesystem::absolute(data_dir.dir / "m5_f0.parquet").string();
	const string pf1 = std::filesystem::absolute(data_dir.dir / "m5_f1.parquet").string();
	const string rep0 = std::filesystem::absolute(data_dir.dir / "m5_rep0.parquet").string();
	QueryOk(con, "COPY (SELECT i::BIGINT AS id, (i % 500)::INTEGER AS col_a, ((i * 37) % 1000)::INTEGER AS col_b, "
	             "('p_' || CAST(i AS VARCHAR)) AS payload FROM range(1, 501) t(i)) TO '" +
	                 pf0 + "' (FORMAT PARQUET)");
	QueryOk(con, "COPY (SELECT i::BIGINT AS id, (i % 500)::INTEGER AS col_a, ((i * 37) % 1000)::INTEGER AS col_b, "
	             "('p_' || CAST(i AS VARCHAR)) AS payload FROM range(501, 1001) t(i)) TO '" +
	                 pf1 + "' (FORMAT PARQUET)");
	QueryOk(con, "COPY (SELECT i::BIGINT AS rk, (i * 10)::INTEGER AS rv FROM range(1, 11) t(i)) TO '" + rep0 +
	                 "' (FORMAT PARQUET)");
	const string p_list = "['" + pf0 + "', '" + pf1 + "']";

	auto run_compare_exact = [&](const string &sql, bool ordered, const string &label) {
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		auto actual = QueryOk(con, sql);
		AssertResultsEqual(*expected, *actual, ordered, label);
		return actual;
	};

	// 5. M5-1 + M2-24: Explicit transactions, TEMP tables on SELECT & EXPLAIN ANALYZE, and overlay format guard.
	{
		QueryOk(con, "CREATE TABLE m5_tx_local(id BIGINT, tag VARCHAR)");
		QueryOk(con, "INSERT INTO m5_tx_local VALUES (1, 'committed_1')");

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		// Prime last execution summary before transaction test.
		(void)QueryOk(con, "SELECT COUNT(*) FROM read_parquet(" + p_list + ")");
		DistributedQueryExecutionSummary before_tx;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, before_tx));

		QueryOk(con, "BEGIN TRANSACTION");
		QueryExpectError(con, "SELECT COUNT(*) FROM read_parquet(" + p_list + ")",
		                 "[NO_DISTRIBUTED_PLAN] the statement is part of an explicit transaction");
		QueryOk(con, "ROLLBACK");
		QueryOk(con, "SET duckskein_execution = 'auto'");
		QueryOk(con, "BEGIN TRANSACTION");
		QueryOk(con, "INSERT INTO m5_tx_local VALUES (2, 'uncommitted_2')");
		auto tx_res = QueryOk(con, "SELECT p.id, l.tag FROM read_parquet(" + p_list +
		                               ") p JOIN m5_tx_local l ON p.id = l.id ORDER BY p.id");
		REQUIRE(tx_res->RowCount() == 2);
		REQUIRE(Cell(*tx_res, 0, 0).GetValue<int64_t>() == 1);
		REQUIRE(Cell(*tx_res, 1, 0).ToString() == "committed_1");
		REQUIRE(Cell(*tx_res, 0, 1).GetValue<int64_t>() == 2);
		REQUIRE(Cell(*tx_res, 1, 1).ToString() == "uncommitted_2");

		auto tx_explain = QueryOk(con, "EXPLAIN ANALYZE SELECT p.id, l.tag FROM read_parquet(" + p_list +
		                                   ") p JOIN m5_tx_local l ON p.id = l.id ORDER BY p.id");
		REQUIRE(tx_explain->RowCount() >= 1);
		QueryOk(con, "ROLLBACK");

		DistributedQueryExecutionSummary after_tx;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, after_tx));
		REQUIRE(after_tx.query_id == before_tx.query_id);

		// TEMP table joined with Parquet on both SELECT and EXPLAIN ANALYZE falls back locally bit-exact.
		QueryOk(con, "CREATE TEMP TABLE m5_tmp_tbl(id BIGINT, note VARCHAR)");
		QueryOk(con, "INSERT INTO m5_tmp_tbl VALUES (3, 'tmp3'), (700, 'tmp700')");
		auto tmp_res = RequireRunsLocally(con,
		                                  "SELECT p.id, t.note FROM read_parquet(" + p_list +
		                                      ") p JOIN m5_tmp_tbl t ON p.id = t.id ORDER BY p.id",
		                                  "the statement reads a temporary table", "m5_1_temp_table_select");
		REQUIRE(tmp_res->RowCount() == 2);
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		auto tmp_ex = QueryOk(con, "EXPLAIN ANALYZE SELECT p.id, t.note FROM read_parquet(" + p_list +
		                               ") p JOIN m5_tmp_tbl t ON p.id = t.id");
		REQUIRE(tmp_ex->RowCount() >= 1);

		// M2-24: EXPLAIN ANALYZE (FORMAT text) must NOT populate pending_custom_overlay.
		auto text_ex = QueryOk(con, "EXPLAIN ANALYZE (FORMAT text) SELECT COUNT(*) FROM read_parquet(" + p_list + ")");
		REQUIRE(text_ex->RowCount() >= 1);
		auto ex_state = con.context->registered_state->Get<DuckSkeinExplainState>(DuckSkeinExplainState::STATE_KEY);
		if (ex_state) {
			REQUIRE(ex_state->pending_custom_overlay == nullptr);
		}
		auto dsk_ex =
		    QueryOk(con, "EXPLAIN ANALYZE (FORMAT duckskein_json) SELECT COUNT(*) FROM read_parquet(" + p_list + ")");
		REQUIRE(dsk_ex->RowCount() == 1);
		REQUIRE(Cell(*dsk_ex, 1, 0).ToString().find("ANALYZE_SUCCESS") != string::npos);
	}

	// 6. M5-3: Sequence/state-mutating functions execute locally; volatile expressions are NEVER REPLICATED.
	{
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		QueryOk(con, "CREATE SEQUENCE m5_seq START 1");

		DistributedQueryExecutionSummary before_seq;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, before_seq));
		QueryExpectError(con, "SELECT nextval('m5_seq') AS nv, COUNT(*) AS cnt FROM read_parquet(" + p_list + ")",
		                 "[NO_DISTRIBUTED_PLAN] the statement changes data, metadata or the state of the session");
		QueryOk(con, "SET duckskein_execution = 'auto'");
		auto seq_res =
		    QueryOk(con, "SELECT nextval('m5_seq') AS nv, COUNT(*) AS cnt FROM read_parquet(" + p_list + ")");
		REQUIRE(seq_res->RowCount() == 1);
		REQUIRE(Cell(*seq_res, 0, 0).GetValue<int64_t>() == 1);
		REQUIRE(Cell(*seq_res, 1, 0).GetValue<int64_t>() == 1000);
		auto curr_res =
		    QueryOk(con, "SELECT currval('m5_seq') AS cv, COUNT(*) AS cnt FROM read_parquet(" + p_list + ")");
		REQUIRE(Cell(*curr_res, 0, 0).GetValue<int64_t>() == 1);
		auto seed_res = QueryOk(con, "SELECT setseed(0.5) AS sd, COUNT(*) AS cnt FROM read_parquet(" + p_list + ")");
		REQUIRE(Cell(*seed_res, 1, 0).GetValue<int64_t>() == 1000);

		DistributedQueryExecutionSummary after_seq;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, after_seq));
		REQUIRE(after_seq.query_id == before_seq.query_id);
		QueryOk(con, "SET duckskein_execution = 'force'");

		// Volatile expressions in single-row DUMMY_SCAN / EXPRESSION_SCAN / small REPLICATED scan must NOT replicate
		// across W workers (every joined row must see ONE identical uuid()/random()/current_query_id() value).
		auto uuid_res = QueryOk(con, "SELECT COUNT(*) AS cnt, COUNT(DISTINCT v.u) AS distinct_u "
		                             "FROM read_parquet(" +
		                                 p_list + ") p CROSS JOIN (SELECT uuid() AS u) v");
		REQUIRE(Cell(*uuid_res, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*uuid_res, 1, 0).GetValue<int64_t>() == 1);

		auto rand_res = QueryOk(con, "SELECT COUNT(*) AS cnt, COUNT(DISTINCT v.r) AS distinct_r "
		                             "FROM read_parquet(" +
		                                 p_list + ") p CROSS JOIN (SELECT random() AS r) v");
		REQUIRE(Cell(*rand_res, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*rand_res, 1, 0).GetValue<int64_t>() == 1);

		auto qid_res = RequireRunsLocally(
		    con,
		    "SELECT COUNT(*) AS cnt, COUNT(DISTINCT v.qid) AS distinct_q FROM read_parquet(" + p_list +
		        ") p CROSS JOIN (SELECT current_query_id() AS qid) v",
		    "the statement changes data, metadata or the state of the session", "m5_3_current_query_id");
		REQUIRE(Cell(*qid_res, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*qid_res, 1, 0).GetValue<int64_t>() == 1);
		QueryOk(con, "SET duckskein_execution = 'force'");

		auto vals_res = QueryOk(con, "SELECT COUNT(*) AS cnt, COUNT(DISTINCT v.u) AS distinct_u "
		                             "FROM read_parquet(" +
		                                 p_list + ") p CROSS JOIN (VALUES (uuid())) v(u)");
		REQUIRE(Cell(*vals_res, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*vals_res, 1, 0).GetValue<int64_t>() == 1);

		// Single-file REPLICATED scan with volatile projection / filter / join / aggregates / TopN / unnest / window
		// stays consistent (downgraded off REPLICATED so volatile values never diverge across W workers).
		auto rep_vol_res = QueryOk(con, "SELECT COUNT(*) AS cnt, COUNT(DISTINCT r.u) AS distinct_u "
		                                "FROM read_parquet(" +
		                                    p_list + ") p JOIN (SELECT rk, uuid() AS u FROM read_parquet('" + rep0 +
		                                    "')) r ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_res, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*rep_vol_res, 1, 0).GetValue<int64_t>() == 10);

		auto rep_vol_filter =
		    QueryOk(con, "SELECT COUNT(*) FROM read_parquet(" + p_list + ") p JOIN (SELECT rk FROM read_parquet('" +
		                     rep0 + "') WHERE random() < 2.0) r ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_filter, 0, 0).GetValue<int64_t>() == 1000);

		auto rep_vol_join =
		    QueryOk(con, "SELECT COUNT(*) FROM read_parquet(" + p_list + ") p JOIN (SELECT a.rk FROM read_parquet('" +
		                     rep0 + "') a JOIN read_parquet('" + rep0 +
		                     "') b ON a.rk = b.rk AND (a.rv + b.rv + random()) > 0) r "
		                     "ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_join, 0, 0).GetValue<int64_t>() == 1000);

		auto rep_vol_agg =
		    QueryOk(con, "SELECT COUNT(*), COUNT(DISTINCT r.u) FROM read_parquet(" + p_list +
		                     ") p CROSS JOIN (SELECT COUNT(uuid()) AS u FROM read_parquet('" + rep0 + "')) r");
		REQUIRE(Cell(*rep_vol_agg, 0, 0).GetValue<int64_t>() == 1000);

		auto rep_vol_hgb = QueryOk(con, "SELECT COUNT(*), COUNT(DISTINCT r.u) FROM read_parquet(" + p_list +
		                                    ") p JOIN (SELECT rk, MIN(uuid()) AS u FROM read_parquet('" + rep0 +
		                                    "' ) GROUP BY rk) r ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_hgb, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*rep_vol_hgb, 1, 0).GetValue<int64_t>() == 10);

		auto rep_vol_phgb =
		    QueryOk(con, "SELECT COUNT(*) FROM read_parquet(" + p_list +
		                     ") p JOIN (SELECT (rk::UTINYINT) AS k, COUNT(uuid()) AS c FROM read_parquet('" + rep0 +
		                     "') GROUP BY 1) r ON (p.id % 10) + 1 = r.k");
		REQUIRE(Cell(*rep_vol_phgb, 0, 0).GetValue<int64_t>() == 1000);

		auto rep_vol_topn =
		    QueryOk(con, "SELECT COUNT(*) FROM read_parquet(" + p_list + ") p JOIN (SELECT rk FROM read_parquet('" +
		                     rep0 + "') ORDER BY random() LIMIT 5) r ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_topn, 0, 0).GetValue<int64_t>() == 500);

		auto rep_vol_unnest = QueryOk(con, "SELECT COUNT(*), COUNT(DISTINCT r.u) FROM read_parquet(" + p_list +
		                                       ") p JOIN (SELECT rk, unnest([uuid()]) AS u FROM read_parquet('" + rep0 +
		                                       "')) r ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_unnest, 0, 0).GetValue<int64_t>() == 1000);
		REQUIRE(Cell(*rep_vol_unnest, 1, 0).GetValue<int64_t>() == 10);

		auto rep_vol_win =
		    QueryOk(con, "SELECT COUNT(*) FROM read_parquet(" + p_list +
		                     ") p JOIN (SELECT rk, SUM(random()) OVER (PARTITION BY rk) AS rn FROM read_parquet('" +
		                     rep0 + "')) r ON (p.id % 10) + 1 = r.rk");
		REQUIRE(Cell(*rep_vol_win, 0, 0).GetValue<int64_t>() == 1000);
	}

	// 7. M5-6: HandleOrder LateMaterialization TopN guards (file_index exposure/sort/filter, mandatory payload_scan
	//    table_filters, and join.predicate).
	{
		// Exposed virtual file_index in SELECT list MUST return global file_index (0 and 1), never re-indexed 0s.
		auto fi_proj = RequireRunsLocally(
		    con, "SELECT id, file_index, col_b FROM read_parquet(" + p_list + ") ORDER BY col_b DESC, id ASC LIMIT 20",
		    READS_FILE_INDEX, "m5_6_exposed_file_index");
		REQUIRE(fi_proj->RowCount() == 20);
		bool saw_fi_0 = false;
		bool saw_fi_1 = false;
		for (idx_t r = 0; r < fi_proj->RowCount(); r++) {
			const int64_t fi = Cell(*fi_proj, 1, r).GetValue<int64_t>();
			if (fi == 0) {
				saw_fi_0 = true;
			} else if (fi == 1) {
				saw_fi_1 = true;
			}
		}
		REQUIRE(saw_fi_0);
		REQUIRE(saw_fi_1);

		// Derived expression on file_index in SELECT list.
		(void)RequireRunsLocally(con,
		                         "SELECT id, file_index + 10 AS fi10, col_b FROM read_parquet(" + p_list +
		                             ") ORDER BY col_b DESC, id ASC LIMIT 20",
		                         READS_FILE_INDEX, "m5_6_derived_file_index");

		// Ordered by file_index.
		(void)RequireRunsLocally(
		    con, "SELECT id, col_b FROM read_parquet(" + p_list + ") ORDER BY file_index DESC, id ASC LIMIT 20",
		    READS_FILE_INDEX, "m5_6_order_by_file_index");

		// Filtered on file_index (direct table filter and post-scan FILTER expression).
		(void)RequireRunsLocally(con,
		                         "SELECT id, col_b FROM read_parquet(" + p_list +
		                             ") WHERE file_index = 1 ORDER BY col_b DESC, id ASC LIMIT 10",
		                         READS_FILE_INDEX, "m5_6_filter_on_file_index");
		(void)RequireRunsLocally(con,
		                         "SELECT id, col_b FROM read_parquet(" + p_list +
		                             ") WHERE (file_index + 1) = 2 ORDER BY col_b DESC, id ASC LIMIT 10",
		                         READS_FILE_INDEX, "m5_6_post_scan_filter_on_file_index");

		// Genuine DuckDB LateMaterialization where TopN pushes a dynamic filter onto the same column as WHERE
		// (exercises CONJUNCTION_AND matching in KeyFilterContainsExpr).
		auto lm_conj = run_compare_exact("SELECT id, col_a, col_b, payload FROM read_parquet(" + p_list +
		                                     ") WHERE col_a > 100 ORDER BY col_a DESC, id ASC LIMIT 10",
		                                 true, "m5_6_genuine_late_mat_same_col_where_and_order");
		REQUIRE(lm_conj->RowCount() == 10);

		// Mandatory payload_scan table_filter on explicit row-id SEMI JOIN.
		(void)RequireRunsLocally(con,
		                         "SELECT p.id, p.col_b FROM read_parquet(" + p_list +
		                             ") p SEMI JOIN (SELECT file_index, file_row_number, col_b FROM read_parquet(" +
		                             p_list +
		                             ") ORDER BY col_b DESC LIMIT 40) k "
		                             "ON p.file_index = k.file_index AND p.file_row_number = k.file_row_number "
		                             "WHERE p.id > 500 ORDER BY p.col_b DESC, p.id ASC",
		                         READS_FILE_INDEX, "m5_6_mandatory_payload_table_filter");

		// Non-null join.predicate on explicit row-id SEMI JOIN.
		(void)RequireRunsLocally(con,
		                         "SELECT p.id, p.col_b FROM read_parquet(" + p_list +
		                             ") p SEMI JOIN (SELECT file_index, file_row_number, col_b, id FROM read_parquet(" +
		                             p_list +
		                             ") ORDER BY col_b DESC LIMIT 40) k "
		                             "ON p.file_index = k.file_index AND p.file_row_number = k.file_row_number "
		                             "AND (p.id + k.id) > 1000 ORDER BY p.col_b DESC, p.id ASC",
		                         READS_FILE_INDEX, "m5_6_non_null_join_predicate");

		// Genuine DuckDB LateMaterialization with WHERE predicate still distributes across workers cleanly.
		auto lm_ok = run_compare_exact("SELECT id, col_a, col_b, payload FROM read_parquet(" + p_list +
		                                   ") WHERE col_a > 100 ORDER BY col_b DESC, id ASC LIMIT 10",
		                               true, "m5_6_genuine_late_mat_with_where");
		REQUIRE(lm_ok->RowCount() == 10);
		DistributedQueryExecutionSummary lm_summary;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*db0.instance, lm_summary));
		REQUIRE(lm_summary.total_stages >= 2);
	}

	// 8. M5-2 end-to-end: Trigger A (overflowing BROADCAST > 1 MiB exchange_credit_bytes completes << 1s via
	//    backpressure wakeup, zero 5s stall!) + Trigger B (reversed LHS < half RHS HASH_REPARTITION has zero cycle).
	{
		const string big_f0 = std::filesystem::absolute(data_dir.dir / "m5_big0.parquet").string();
		const string big_f1 = std::filesystem::absolute(data_dir.dir / "m5_big1.parquet").string();
		const string bc_d0 = std::filesystem::absolute(data_dir.dir / "m5_bc0.parquet").string();
		const string bc_d1 = std::filesystem::absolute(data_dir.dir / "m5_bc1.parquet").string();
		const string hr_l0 = std::filesystem::absolute(data_dir.dir / "m5_hrl0.parquet").string();
		const string hr_l1 = std::filesystem::absolute(data_dir.dir / "m5_hrl1.parquet").string();
		const string hr_r0 = std::filesystem::absolute(data_dir.dir / "m5_hrr0.parquet").string();
		const string hr_r1 = std::filesystem::absolute(data_dir.dir / "m5_hrr1.parquet").string();

		QueryOk(con, "COPY (SELECT i::INTEGER AS k, (i % 100)::INTEGER AS v FROM range(1, 15001) t(i)) TO '" + big_f0 +
		                 "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, (i % 100)::INTEGER AS v FROM range(15001, 30001) t(i)) TO '" +
		                 big_f1 + "' (FORMAT PARQUET)");
		// 8,000 rows (<= 10,000 BROADCAST threshold) * ~320 bytes/row ~= 2.5 MiB > 1 MiB credit limit!
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, repeat('b', 320) || CAST(i AS VARCHAR) AS pad "
		             "FROM range(1, 4001) t(i)) TO '" +
		                 bc_d0 + "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, repeat('b', 320) || CAST(i AS VARCHAR) AS pad "
		             "FROM range(4001, 8001) t(i)) TO '" +
		                 bc_d1 + "' (FORMAT PARQUET)");
		// Trigger B HASH_REPARTITION tables: lhs=14,000 (> 10k) vs rhs=36,000 (> 2 * 14,000), ~220 bytes/row > 1 MiB.
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, repeat('l', 220) || CAST(i AS VARCHAR) AS pad "
		             "FROM range(1, 7001) t(i)) TO '" +
		                 hr_l0 + "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, repeat('l', 220) || CAST(i AS VARCHAR) AS pad "
		             "FROM range(7001, 14001) t(i)) TO '" +
		                 hr_l1 + "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, repeat('r', 220) || CAST(i AS VARCHAR) AS pad "
		             "FROM range(1, 18001) t(i)) TO '" +
		                 hr_r0 + "' (FORMAT PARQUET)");
		QueryOk(con, "COPY (SELECT i::INTEGER AS k, repeat('r', 220) || CAST(i AS VARCHAR) AS pad "
		             "FROM range(18001, 36001) t(i)) TO '" +
		                 hr_r1 + "' (FORMAT PARQUET)");

		const string big_list = "['" + big_f0 + "', '" + big_f1 + "']";
		const string bc_list = "['" + bc_d0 + "', '" + bc_d1 + "']";
		const string hrl_list = "['" + hr_l0 + "', '" + hr_l1 + "']";
		const string hrr_list = "['" + hr_r0 + "', '" + hr_r1 + "']";

		QueryOk(con, "SET duckskein_exchange_credit_bytes = 1048576");

		// Trigger A overflowing BROADCAST: finishes fast (<< 2s, zero 5s RF wait deadlock / zero 30s timeout).
		const string trigger_a_sql = "SELECT COUNT(*) AS cnt, SUM(length(d.pad)) AS total_len "
		                             "FROM read_parquet(" +
		                             big_list + ") f JOIN read_parquet(" + bc_list + ") d ON f.k = d.k";
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected_a = QueryOk(con, trigger_a_sql);
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		const auto ta0 = std::chrono::steady_clock::now();
		auto actual_a = QueryOk(con, trigger_a_sql);
		const auto ta_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - ta0).count();
		AssertResultsEqual(*expected_a, *actual_a, false, "m5_2_trigger_a_overflowing_broadcast");
		REQUIRE(ta_ms < 2500);

		// Trigger B HASH_REPARTITION with LHS < half RHS under tight 1 MiB credit limit: finishes fast, zero deadlock.
		const string trigger_b_sql = "SELECT COUNT(*) AS cnt, SUM(length(l.pad) + length(r.pad)) AS total_len "
		                             "FROM read_parquet(" +
		                             hrl_list + ") l JOIN read_parquet(" + hrr_list + ") r ON l.k = r.k";
		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected_b = QueryOk(con, trigger_b_sql);
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		const auto tb0 = std::chrono::steady_clock::now();
		auto actual_b = QueryOk(con, trigger_b_sql);
		const auto tb_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - tb0).count();
		AssertResultsEqual(*expected_b, *actual_b, false, "m5_2_trigger_b_hash_repartition");
		REQUIRE(tb_ms < 2500);

		QueryOk(con, "RESET duckskein_exchange_credit_bytes");

		// 9. M5-10: Incremental streaming Coordinator gather via Connection::SendQuery + early teardown cleanup
		//    across DIRECT_STREAM direct-gather, SHARED_SPOOL direct-gather, and Coordinator-root modes.
		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlPath(abs_spool) + "'");

		auto verify_streaming_early_stop = [&](const string &mode, const string &sql, idx_t total_expected_rows) {
			QueryOk(con, "SET duckskein_exchange_mode = '" + mode + "'");
			{
				auto qres = con.Submit(sql);
				REQUIRE(qres != nullptr);
				REQUIRE(!qres->HasError());
				QueryResultStream<ChunkFormat> stream(std::move(qres));
				auto first_chunk = stream.Fetch();
				REQUIRE(first_chunk != nullptr);
				REQUIRE(first_chunk->size() > 0);
				REQUIRE(first_chunk->size() < total_expected_rows);
				// Destroy stream early after 1 chunk to exercise DistributedExecutionSession RAII teardown.
			}
			REQUIRE(coord_hub->ActiveChannelCount() == 0);
			REQUIRE(coord_hub->ActiveCancelCallbackCount() == 0);
			REQUIRE(w1_hub->ActiveChannelCount() == 0);
			REQUIRE(w1_hub->ActiveCancelCallbackCount() == 0);
			REQUIRE(CountFilesRecursive(spool_dir.dir) == 0);
			auto active_q = QueryOk(con, "SELECT COUNT(*) FROM duckskein_queries()");
			REQUIRE(Cell(*active_q, 0, 0).GetValue<int64_t>() == 0);
		};

		verify_streaming_early_stop("direct", "SELECT k, v FROM read_parquet(" + big_list + ")", 30000);
		verify_streaming_early_stop("object_store", "SELECT k, v FROM read_parquet(" + big_list + ")", 30000);
		verify_streaming_early_stop("direct", "SELECT k, v FROM read_parquet(" + big_list + ") ORDER BY k", 30000);
		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");

		// Direct ExecuteDistributedPlan on a direct-gather DIRECT_STREAM plan (exercises PopChunkBlocking path)
		// and invalid spool root_gather_exchange_id error path.
		{
			QueryOk(con, "SET duckskein_execution = 'off'");
			unique_ptr<PhysicalPlan> gather_phys;
			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT k, v FROM read_parquet(" + big_list + ") WHERE k <= 50");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto logical = optimizer.Optimize(std::move(planner.plan));
				PhysicalPlanGenerator gen(*con.context);
				gather_phys = gen.Plan(std::move(logical));
			});
			auto &mgr0 = GetDatabaseState(*db0.instance)->GetClusterManager();
			const auto sel = mgr0.SelectCluster(ExecutionMode::FORCE, "m5_2node", wsettings, false);
			unique_ptr<DistributedQueryPlan> gather_plan;
			con.context->RunFunctionInTransaction([&]() {
				gather_plan = PhysicalPlanFragmenter::Fragment(*con.context, *gather_phys, {"k", "v"},
				                                               "q_m5_10_direct_gather_sync", "m5_2node",
				                                               sel.available_workers, frozen, wsettings);
			});
			REQUIRE(gather_plan != nullptr);
			REQUIRE(!gather_plan->has_coordinator_root_plan);
			auto chunks = ExecutePlan(con, *gather_plan, ep0);
			idx_t rows = 0;
			for (const auto &ch : chunks) {
				rows += ch->size();
			}
			REQUIRE(rows == 50);

			// Out-of-range root_gather_exchange_id in SHARED_SPOOL mode throws MISSING_ROOT_GATHER_EXCHANGE.
			DistributedQueryPlan bad_spool_plan = *gather_plan;
			bad_spool_plan.query_id = "q_m5_10_bad_spool_root";
			bad_spool_plan.use_shared_spool = true;
			bad_spool_plan.spool_uri = abs_spool;
			for (auto &st : bad_spool_plan.stages) {
				st.output_routing.spool_uri = abs_spool;
			}
			bad_spool_plan.root_gather_exchange_id = 9999;
			ExpectThrowsContaining([&]() { (void)ExecutePlan(con, bad_spool_plan, ep0); },
			                       "MISSING_ROOT_GATHER_EXCHANGE");

			// Interrupted caller ClientContext mid-stream via Submit() triggers InterruptException teardown cleanly.
			QueryOk(con, "SET duckskein_execution = 'force'");
			QueryOk(con, "SET duckskein_cluster = 'm5_2node'");
			{
				auto qres = con.Submit("SELECT k, v FROM read_parquet(" + big_list + ") ORDER BY k");
				REQUIRE(qres != nullptr);
				REQUIRE(!qres->HasError());
				QueryResultStream<ChunkFormat> stream(std::move(qres));
				auto first = stream.Fetch();
				REQUIRE(first != nullptr);
				con.context->Interrupt();
				while (stream.Fetch() != nullptr) {
				}
				con.context->ClearInterrupt();
			}
			REQUIRE(coord_hub->ActiveChannelCount() == 0);
			REQUIRE(w1_hub->ActiveChannelCount() == 0);
		}
	}

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}

TEST_CASE("PR6: Live worker_max_active_queries limit, max_query_duration timeout, and cached PlanEnvelope dispatch",
          "[duckskein][cluster][distributed_execution]") {
	ScopedTempDir tmp("pr6_limits_timeout");
	const auto ports = PickFreeLoopbackPorts(2);
	const string ep_w0 = "127.0.0.1:" + std::to_string(ports[0]);
	const string ep_w1 = "127.0.0.1:" + std::to_string(ports[1]);

	// 1. LocalClusterManager::TryAcquireActiveWorkerQuery enforces max_active_queries and reports exact status.
	{
		LocalClusterManager mgr;
		WorkerAdmissionStatus st = WorkerAdmissionStatus::ADMITTED;
		REQUIRE(mgr.TryAcquireActiveWorkerQuery(1, &st) == 0);
		REQUIRE(st == WorkerAdmissionStatus::NOT_READY);

		GlobalWorkerSettings ws;
		mgr.StartWorker(ep_w0, ws);
		const uint64_t g1 = mgr.TryAcquireActiveWorkerQuery(1, &st);
		REQUIRE(g1 != 0);
		REQUIRE(st == WorkerAdmissionStatus::ADMITTED);

		// Second concurrent acquire hits QUERY_LIMIT_EXCEEDED while active_query_count == 1.
		REQUIRE(mgr.TryAcquireActiveWorkerQuery(1, &st) == 0);
		REQUIRE(st == WorkerAdmissionStatus::QUERY_LIMIT_EXCEEDED);
		REQUIRE(mgr.GetWorkerStatus().active_query_count == 1);

		// Unlimited (0) still admits; releasing returns capacity.
		const uint64_t g2 = mgr.TryAcquireActiveWorkerQuery(0, &st);
		REQUIRE(g2 != 0);
		REQUIRE(st == WorkerAdmissionStatus::ADMITTED);
		mgr.ReleaseActiveWorkerQuery(g1);
		mgr.ReleaseActiveWorkerQuery(g2);
		REQUIRE(mgr.GetWorkerStatus().active_query_count == 0);

		const uint64_t g3 = mgr.TryAcquireActiveWorkerQuery(1, &st);
		REQUIRE(g3 != 0);
		REQUIRE(st == WorkerAdmissionStatus::ADMITTED);
		mgr.ReleaseActiveWorkerQuery(g3);
		mgr.StopWorker(false, 1000);
	}

	// Prepare 2 Parquet shards for end-to-end Worker & Coordinator tests.
	const auto data_dir = tmp.dir / "data";
	const auto spool_dir = tmp.dir / "spool";
	std::filesystem::create_directories(data_dir);
	std::filesystem::create_directories(spool_dir);
	{
		DuckDB gen_db(nullptr);
		Connection gen_con(gen_db);
		QueryOk(gen_con, "COPY (SELECT range::BIGINT AS id, (range * 7)::BIGINT AS val FROM range(0, 100)) TO '" +
		                     EscapeSqlPath(data_dir / "p0.parquet") + "' (FORMAT PARQUET)");
		QueryOk(gen_con, "COPY (SELECT range::BIGINT AS id, (range * 7)::BIGINT AS val FROM range(100, 200)) TO '" +
		                     EscapeSqlPath(data_dir / "p1.parquet") + "' (FORMAT PARQUET)");
	}

	DuckDB coord_db(nullptr);
	DuckDB w1_db(nullptr);
	LoadDuckSkeinFull(coord_db);
	LoadDuckSkeinFull(w1_db);
	Connection con(coord_db);
	Connection w1_con(w1_db);

	QueryOk(con, "CALL duckskein_start_worker('" + ep_w0 + "')");
	QueryOk(w1_con, "CALL duckskein_start_worker('" + ep_w1 + "')");
	QueryOk(con, "CALL duckskein_create_cluster('pr6_c')");
	QueryOk(con, "CALL duckskein_add_worker('pr6_c', '" + ep_w1 + "')");
	QueryOk(con, "SET duckskein_cluster = 'pr6_c'");
	QueryOk(con, "SET duckskein_execution = 'force'");

	const string glob_path = EscapeSqlPath(data_dir / "*.parquet");
	const string abs_spool = std::filesystem::weakly_canonical(spool_dir).string();
	auto &w1_mgr = GetDatabaseState(*w1_db.instance)->GetClusterManager();
	const string w1_sess = w1_mgr.GetWorkerStatus().worker_session_id;
	REQUIRE(!w1_sess.empty());

	auto build_phys = [&](Connection &c, const string &sql) {
		Value prev_exec;
		const bool had_exec = c.context->TryGetCurrentSetting("duckskein_execution", prev_exec) && !prev_exec.IsNull();
		if (had_exec) {
			QueryOk(c, "SET duckskein_execution = 'off'");
		}
		Parser parser(*c.context);
		parser.ParseQuery(sql);
		unique_ptr<PhysicalPlan> phys;
		c.context->RunFunctionInTransaction([&]() {
			Planner planner(*c.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *c.context);
			auto opt = optimizer.Optimize(std::move(planner.plan));
			PhysicalPlanGenerator gen(*c.context);
			phys = gen.Plan(std::move(opt));
		});
		if (had_exec) {
			QueryOk(c, "SET duckskein_execution = '" + prev_exec.ToString() + "'");
		}
		return phys;
	};

	// 2. Live Worker WORKER_QUERY_LIMIT via both explicit worker_settings and SET GLOBAL setting on DatabaseInstance.
	{
		QueryOk(w1_con, "SET GLOBAL duckskein_worker_max_active_queries = 1");
		const uint64_t held_gen = w1_mgr.TryAcquireActiveWorkerQuery(1);
		REQUIRE(held_gen != 0);

		auto scalar_phys = build_phys(w1_con, "SELECT 1::BIGINT AS x");
		PhysicalPlanStartMetadata meta;
		meta.query_label = "pr6_limit_test";
		meta.names = {"x"};
		meta.types = {LogicalType::BIGINT};
		const auto frozen = ReadFrozenQuerySettings(*con.context);
		PlanEnvelope env;
		w1_con.context->RunFunctionInTransaction([&]() {
			env = PlanEnvelopeCodec::SealFromPhysicalPlan(*w1_con.context, "q_pr6_limit", w1_sess, 0,
			                                              scalar_phys->Root(), meta, frozen, 60000);
		});
		StartStageRequest req;
		req.query_id = "q_pr6_limit";
		req.worker_session_id = w1_sess;
		req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(env);
		req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		req.output_routing.exchange_id = 0;
		req.output_routing.spool_uri = abs_spool;

		// With worker_settings.worker_max_active_queries == 0, Worker reads Global setting (= 1) from db.
		GlobalWorkerSettings default_ws;
		const auto resp_from_db =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*w1_db.instance, default_ws, req);
		REQUIRE(!resp_from_db.ok);
		REQUIRE(resp_from_db.error_message.find("DuckSkein WORKER_QUERY_LIMIT:") != string::npos);
		REQUIRE(resp_from_db.error_message.find("[WORKER_QUERY_LIMIT]") != string::npos);

		// End-to-end Coordinator query propagates DuckSkein WORKER_QUERY_LIMIT from busy Worker.
		auto fail_res = con.Query("SELECT COUNT(*) FROM read_parquet('" + glob_path + "')");
		REQUIRE(fail_res->HasError());
		REQUIRE(fail_res->GetError().find("WORKER_QUERY_LIMIT") != string::npos);

		w1_mgr.ReleaseActiveWorkerQuery(held_gen);
		QueryOk(w1_con, "SET GLOBAL duckskein_worker_max_active_queries = 0");
	}

	// 3. Cached PlanEnvelope wire bytes are populated by PhysicalPlanFragmenter and reused on dispatch.
	{
		const auto frozen = ReadFrozenQuerySettings(*con.context);
		const auto wsettings = ReadGlobalWorkerSettings(*con.context);
		const auto sel = GetDatabaseState(*coord_db.instance)
		                     ->GetClusterManager()
		                     .SelectCluster(frozen.execution, frozen.cluster, wsettings, false);
		auto phys = build_phys(con, "SELECT id, val FROM read_parquet('" + glob_path + "')");
		unique_ptr<DistributedQueryPlan> dplan;
		con.context->RunFunctionInTransaction([&]() {
			dplan = PhysicalPlanFragmenter::Fragment(*con.context, *phys, {"id", "val"}, "q_pr6_cached_wire", "pr6_c",
			                                         sel.available_workers, frozen, wsettings);
		});
		REQUIRE(dplan != nullptr);
		REQUIRE(!dplan->stages.empty());
		REQUIRE(dplan->stages[0].per_worker_envelope_wire_bytes.size() == sel.available_workers.size());
		REQUIRE(dplan->stages[0].per_worker_sealed_pipeline_digests.size() == sel.available_workers.size());
		for (idx_t p = 0; p < sel.available_workers.size(); p++) {
			REQUIRE(!dplan->stages[0].per_worker_envelope_wire_bytes[p].empty());
			const auto dec = PlanEnvelopeCodec::DecodeAndValidate(dplan->stages[0].per_worker_envelope_wire_bytes[p],
			                                                      ExecutionProfile::CurrentLocal(),
			                                                      sel.available_workers[p].worker_session_id);
			REQUIRE(dec.expected_pipeline_graph_digest == dplan->stages[0].per_worker_sealed_pipeline_digests[p]);
		}
		auto chunks = ExecutePlan(con, *dplan, "");
		idx_t total_rows = 0;
		for (const auto &ch : chunks) {
			total_rows += ch->size();
		}
		REQUIRE(total_rows == 200);
	}

	// 4. Live Worker & Coordinator QUERY_TIMEOUT enforcement (zero budget, RF-wait deadline cap, and Coordinator cap).
	{
		auto scalar_phys = build_phys(w1_con, "SELECT 1::BIGINT AS x");
		PhysicalPlanStartMetadata meta;
		meta.query_label = "pr6_timeout_test";
		meta.names = {"x"};
		meta.types = {LogicalType::BIGINT};
		const auto frozen = ReadFrozenQuerySettings(*con.context);
		GlobalWorkerSettings default_ws;

		// 4a. Zero remaining_budget_ms fails immediately on Worker with QUERY_TIMEOUT.
		PlanEnvelope zero_env;
		w1_con.context->RunFunctionInTransaction([&]() {
			zero_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*w1_con.context, "q_pr6_zero_budget", w1_sess, 0,
			                                                   scalar_phys->Root(), meta, frozen, 0);
		});
		StartStageRequest zero_req;
		zero_req.query_id = "q_pr6_zero_budget";
		zero_req.worker_session_id = w1_sess;
		zero_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(zero_env);
		zero_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		zero_req.output_routing.exchange_id = 0;
		zero_req.output_routing.spool_uri = abs_spool;
		const auto zero_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*w1_db.instance, default_ws, zero_req);
		REQUIRE(!zero_resp.ok);
		REQUIRE(zero_resp.error_message.find("DuckSkein QUERY_TIMEOUT:") != string::npos);

		// 4b. Short remaining_budget_ms (1ms) caps a 5000ms unpublished probe RF wait and fails fast with
		// QUERY_TIMEOUT.
		PlanEnvelope short_env;
		w1_con.context->RunFunctionInTransaction([&]() {
			short_env = PlanEnvelopeCodec::SealFromPhysicalPlan(*w1_con.context, "q_pr6_rf_timeout", w1_sess, 0,
			                                                    scalar_phys->Root(), meta, frozen, 1);
		});
		StartStageRequest short_req;
		short_req.query_id = "q_pr6_rf_timeout";
		short_req.worker_session_id = w1_sess;
		short_req.plan_envelope_bytes = PlanEnvelopeCodec::Encode(short_env);
		short_req.output_routing.kind = StageOutputRoutingKind::SHARED_SPOOL;
		short_req.output_routing.exchange_id = 0;
		short_req.output_routing.spool_uri = abs_spool;
		ProbeRuntimeFilterSpec pf;
		pf.filter_id = 77;
		pf.key_column_idx = 0;
		pf.wait_timeout_ms = 5000;
		short_req.probe_filters.push_back(pf);

		const auto t0 = std::chrono::steady_clock::now();
		const auto short_resp =
		    DistributedQueryCoordinator::ExecuteStageTaskOnWorker(*w1_db.instance, default_ws, short_req);
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
		REQUIRE(!short_resp.ok);
		REQUIRE(short_resp.error_message.find("DuckSkein QUERY_TIMEOUT:") != string::npos);
		REQUIRE(elapsed_ms < 1000);

		// 4c. Coordinator-side duckskein_max_query_duration=0 on sealed plans triggers deterministic QUERY_TIMEOUT
		//     in both DIRECT_STREAM and SHARED_SPOOL modes without any sleep-based timing races.
		const auto wsettings = ReadGlobalWorkerSettings(*con.context);
		const auto sel = GetDatabaseState(*coord_db.instance)
		                     ->GetClusterManager()
		                     .SelectCluster(frozen.execution, frozen.cluster, wsettings, false);
		auto phys = build_phys(con, "SELECT id FROM read_parquet('" + glob_path + "')");
		unique_ptr<DistributedQueryPlan> direct_timeout_plan;
		con.context->RunFunctionInTransaction([&]() {
			direct_timeout_plan = PhysicalPlanFragmenter::Fragment(*con.context, *phys, {"id"}, "q_pr6_coord_timeout",
			                                                       "pr6_c", sel.available_workers, frozen, wsettings);
		});
		REQUIRE(direct_timeout_plan != nullptr);
		direct_timeout_plan->frozen_settings.max_query_duration_ms = 0;
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, *direct_timeout_plan, ""); }, "QUERY_TIMEOUT");

		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlPath(spool_dir) + "'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");
		const auto spool_frozen = ReadFrozenQuerySettings(*con.context);
		auto phys2 = build_phys(con, "SELECT id FROM read_parquet('" + glob_path + "')");
		unique_ptr<DistributedQueryPlan> spool_timeout_plan;
		con.context->RunFunctionInTransaction([&]() {
			spool_timeout_plan =
			    PhysicalPlanFragmenter::Fragment(*con.context, *phys2, {"id"}, "q_pr6_spool_timeout", "pr6_c",
			                                     sel.available_workers, spool_frozen, wsettings);
		});
		REQUIRE(spool_timeout_plan != nullptr);
		spool_timeout_plan->frozen_settings.max_query_duration_ms = 0;
		ExpectThrowsContaining([&]() { (void)ExecutePlan(con, *spool_timeout_plan, ""); }, "QUERY_TIMEOUT");
		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");

		REQUIRE(QueryExchangeHub::Get(*coord_db.instance)->ActiveChannelCount() == 0);
		REQUIRE(QueryExchangeHub::Get(*w1_db.instance)->ActiveChannelCount() == 0);
	}

	REQUIRE(Cell(*QueryOk(w1_con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
	REQUIRE(Cell(*QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)"), 0, 0).ToString() ==
	        "STOPPED");
}
