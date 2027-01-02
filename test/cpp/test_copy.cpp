#include "test_cluster.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckskein/common/core_build.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/execution/worker_query.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <future>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

constexpr idx_t ROW_COUNT = 30000;

// A cluster with a view `source` of six files
class CopyFixture {
public:
	CopyFixture() {
		std::filesystem::create_directories(directory.Path("source"));
		for (idx_t file = 0; file < 6; file++) {
			Run(cluster.Coordinator(),
			    StringUtil::Format("COPY (SELECT range AS i, range %% 4 AS p, 'row ' || range AS s FROM range(%d, %d)) "
			                       "TO '%s'",
			                       file * ROW_COUNT / 6, (file + 1) * ROW_COUNT / 6,
			                       directory.Path(StringUtil::Format("source/%d.parquet", file))));
		}
		Run(cluster.Coordinator(), "CREATE VIEW source AS FROM '" + directory.Path("source/*.parquet") + "'");
	}

	string Target() const {
		return directory.Path("target");
	}
	// The files below a directory, by their paths
	vector<string> Files(const string &path) const {
		vector<string> files;
		if (std::filesystem::exists(path)) {
			for (const auto &entry : std::filesystem::recursive_directory_iterator(path)) {
				if (entry.is_regular_file()) {
					files.push_back(entry.path().string());
				}
			}
		}
		std::sort(files.begin(), files.end());
		return files;
	}
	string CopyTo(const string &options, const string &query = "FROM source") const {
		return "COPY (" + query + ") TO '" + Target() + "' (FORMAT parquet, " + options + ")";
	}
	bool WorkersWrite(const string &copy) {
		const auto plan = Rows(*cluster.RunDistributed("EXPLAIN " + copy))[0];
		return StringUtil::Contains(plan, "Distributed Copy") || StringUtil::Contains(plan, "DISTRIBUTED_COPY");
	}
	void CheckTarget() {
		const auto summary = [&](const string &from) {
			return GetText(cluster.Coordinator(),
			               "SELECT count(*), sum(i), count(DISTINCT s), sum(i * p) FROM " + from);
		};
		Run(cluster.Coordinator(), "SET duckskein_execution = 'off'");
		REQUIRE(summary("'" + Target() + "/**/*.parquet'") == summary("source"));
	}

	TestCluster cluster;
	TestDirectory directory;
};

// The local storage of another machine: files of `directory` are really in `other_directory`.
class OtherMachine : public LocalFileSystem {
public:
	OtherMachine(string directory_p, string other_directory_p)
	    : directory(std::move(directory_p)), other_directory(std::move(other_directory_p)) {
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		return LocalFileSystem::OpenFile(other_directory + path.substr(directory.size()), flags, opener);
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "OtherMachine";
	}

private:
	const string directory;
	const string other_directory;
};

// The storage of a process that is killed: it cannot delete anything any more.
class DyingMachine : public LocalFileSystem {
public:
	struct Progress {
		std::mutex lock;
		std::unordered_map<string, idx_t> write_counts;

		// Number of distinct files that have received at least `min_writes` write calls (header + row group).
		idx_t FilesWithWrites(idx_t min_writes) {
			std::lock_guard<std::mutex> guard(lock);
			idx_t count = 0;
			for (const auto &entry : write_counts) {
				if (entry.second >= min_writes) {
					count++;
				}
			}
			return count;
		}
	};

	DyingMachine(string directory_p, shared_ptr<Progress> progress_p)
	    : directory(std::move(directory_p)), progress(std::move(progress_p)) {
	}

	void Write(FileHandle &handle, void *buffer, int64_t nr_bytes, idx_t location) override {
		LocalFileSystem::Write(handle, buffer, nr_bytes, location);
		RecordWrite(handle.path);
	}
	int64_t Write(FileHandle &handle, void *buffer, int64_t nr_bytes) override {
		const auto written = LocalFileSystem::Write(handle, buffer, nr_bytes);
		RecordWrite(handle.path);
		return written;
	}
	bool TryRemoveFile(const string &, optional_ptr<FileOpener>) override {
		return false;
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "DyingMachine";
	}

private:
	void RecordWrite(const string &path) {
		std::lock_guard<std::mutex> guard(progress->lock);
		progress->write_counts[path]++;
	}

	const string directory;
	const shared_ptr<Progress> progress;
};

template <class CONDITION>
void WaitUntil(CONDITION &&condition, std::chrono::seconds limit = std::chrono::seconds(30)) {
	const auto deadline = std::chrono::steady_clock::now() + limit;
	while (!condition()) {
		if (std::chrono::steady_clock::now() >= deadline) {
			FAIL("timed out waiting for condition");
		}
		std::this_thread::yield();
	}
}

void WaitForNoActiveQueries(Connection &observer) {
	WaitUntil([&]() {
		return GetText(observer, "SELECT count(*) FROM duckskein_workers() WHERE active_queries > 0") == "0";
	});
}

// Storage that creates files only after `may_open`, and says when the first one is asked for.
class SlowStorage : public LocalFileSystem {
public:
	SlowStorage(string directory_p, std::promise<void> &asked_p, std::shared_future<void> may_open_p)
	    : directory(std::move(directory_p)), asked(asked_p), may_open(std::move(may_open_p)) {
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		std::call_once(first, [this]() { asked.set_value(); });
		may_open.wait();
		return LocalFileSystem::OpenFile(path, flags, opener);
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "SlowStorage";
	}

private:
	const string directory;
	std::once_flag first;
	std::promise<void> &asked;
	const std::shared_future<void> may_open;
};

// Storage that records file opens and parks TryRemoveFile until unblocked, so tests can inspect Worker state
// deterministically while DiscardFiles() is deleting orphaned COPY files.
class BlockingRemoveStorage : public LocalFileSystem {
public:
	struct State {
		std::once_flag opened_once;
		std::once_flag removing_once;
		std::once_flag unblocked_once;
		std::promise<void> opened;
		std::promise<void> removing;
		std::promise<void> may_remove;
		std::shared_future<void> opened_future = opened.get_future().share();
		std::shared_future<void> removing_future = removing.get_future().share();
		std::shared_future<void> may_remove_future = may_remove.get_future().share();

		void Unblock() {
			std::call_once(unblocked_once, [this]() { may_remove.set_value(); });
		}
	};

	BlockingRemoveStorage(string directory_p, shared_ptr<State> state_p)
	    : directory(std::move(directory_p)), state(std::move(state_p)) {
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		auto handle = LocalFileSystem::OpenFile(path, flags, opener);
		std::call_once(state->opened_once, [this]() { state->opened.set_value(); });
		return handle;
	}
	void AbortFileWrite(FileHandle &handle) override {
		// Close without deleting during in-stage unwind so WorkerQuery::DiscardFiles() performs the TryRemoveFile().
		handle.Close();
	}
	void RemoveFiles(const vector<string> &, optional_ptr<FileOpener>) override {
		// CopyOutputLifecycle::Cleanup() calls RemoveFiles() inside WorkerQuery::Stop() (and skips deletion on remote
		// storage). Leave files intact here so WorkerQuery::DiscardFiles() deletes them via TryRemoveFile().
	}
	bool TryRemoveFile(const string &path, optional_ptr<FileOpener> opener) override {
		std::call_once(state->removing_once, [this]() { state->removing.set_value(); });
		state->may_remove_future.wait();
		return LocalFileSystem::TryRemoveFile(path, opener);
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "BlockingRemoveStorage";
	}

private:
	const string directory;
	const shared_ptr<State> state;
};

// Unblocks a BlockingRemoveStorage on scope exit so assertion failures never leave teardown blocked.
struct UnblockGuard {
	explicit UnblockGuard(shared_ptr<BlockingRemoveStorage::State> state_p) : state(std::move(state_p)) {
	}
	~UnblockGuard() {
		state->Unblock();
	}
	shared_ptr<BlockingRemoveStorage::State> state;
};

// Minimal TCP client with a small SO_RCVBUF locked before connect() so a Worker's Coordinator Link saturates reliably.
class SmallBufferClient {
public:
	explicit SmallBufferClient(const Endpoint &ep) : fd(::socket(ep.is_ipv6 ? AF_INET6 : AF_INET, SOCK_STREAM, 0)) {
		REQUIRE(fd >= 0);
		const int small_rcvbuf = 4096;
		REQUIRE(::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small_rcvbuf, sizeof(small_rcvbuf)) == 0);
#ifdef SO_NOSIGPIPE
		const int on = 1;
		REQUIRE(::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &on, sizeof(on)) == 0);
#endif
		sockaddr_in addr {};
		addr.sin_family = AF_INET;
		addr.sin_port = htons(ep.port);
		REQUIRE(::inet_pton(AF_INET, ep.host.c_str(), &addr.sin_addr) == 1);
		if (::connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
			REQUIRE(errno == EINTR);
			pollfd entry {fd, POLLOUT, 0};
			int ready;
			do {
				ready = ::poll(&entry, 1, static_cast<int>(Link::DEFAULT_TIMEOUT_MS));
			} while (ready < 0 && errno == EINTR);
			REQUIRE(ready > 0);
			int so_error = 0;
			socklen_t so_len = sizeof(so_error);
			REQUIRE(::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_error, &so_len) == 0);
			REQUIRE(so_error == 0);
		}
	}
	~SmallBufferClient() {
		Close();
	}
	void Close() {
		if (fd >= 0) {
			::close(fd);
			fd = -1;
		}
	}
	SmallBufferClient(const SmallBufferClient &) = delete;
	SmallBufferClient &operator=(const SmallBufferClient &) = delete;

	void WriteFrame(MessageType type, const_data_ptr_t payload, idx_t payload_bytes) const {
		data_t header[TcpStream::FRAME_HEADER_BYTES];
		TcpStream::EncodeFrameHeader(static_cast<uint16_t>(type), /*stream_id=*/0, payload, payload_bytes, header);
		WriteAll(header, TcpStream::FRAME_HEADER_BYTES);
		if (payload_bytes > 0) {
			WriteAll(payload, payload_bytes);
		}
	}

	bool TryWriteFrame(MessageType type, const_data_ptr_t payload, idx_t payload_bytes) const {
		data_t header[TcpStream::FRAME_HEADER_BYTES];
		TcpStream::EncodeFrameHeader(static_cast<uint16_t>(type), /*stream_id=*/0, payload, payload_bytes, header);
		if (!TryWriteAll(header, TcpStream::FRAME_HEADER_BYTES)) {
			return false;
		}
		return payload_bytes == 0 || TryWriteAll(payload, payload_bytes);
	}

	// Sends only the v5 28-byte frame header without payload bytes.
	void WriteFrameHeader(MessageType type, idx_t payload_bytes) const {
		data_t header[TcpStream::FRAME_HEADER_BYTES];
		Store<uint32_t>(0x4B534B44U, header);
		Store<uint16_t>(5, header + 4);
		Store<uint16_t>(static_cast<uint16_t>(type), header + 6);
		Store<uint32_t>(UnsafeNumericCast<uint32_t>(payload_bytes), header + 8);
		Store<uint64_t>(0, header + 12);
		Store<uint64_t>(0, header + 20);
		WriteAll(header, TcpStream::FRAME_HEADER_BYTES);
	}

	// Reads the next complete frame; returns false when the peer closes or resets the socket before a full frame.
	bool TryReadFrame(MessageType &type_out, AllocatedData &payload_out) const {
		data_t header[TcpStream::FRAME_HEADER_BYTES];
		if (!ReadAll(header, TcpStream::FRAME_HEADER_BYTES)) {
			return false;
		}
		REQUIRE(Load<uint32_t>(header) == 0x4B534B44U);
		REQUIRE(Load<uint16_t>(header + 4) == 5);
		type_out = static_cast<MessageType>(Load<uint16_t>(header + 6));
		const idx_t payload_bytes = Load<uint32_t>(header + 8);
		payload_out.Reset();
		if (payload_bytes > 0) {
			// Discard large EXCHANGE_ROWS payloads without allocating megabytes in the test loop.
			if (type_out == MessageType::EXCHANGE_ROWS) {
				data_t discard[4096];
				idx_t remaining = payload_bytes;
				while (remaining > 0) {
					const auto chunk = MinValue<idx_t>(remaining, sizeof(discard));
					if (!ReadAll(discard, chunk)) {
						return false;
					}
					remaining -= chunk;
				}
				return true;
			}
			payload_out = Allocator::DefaultAllocator().Allocate(payload_bytes);
			if (!ReadAll(payload_out.get(), payload_bytes)) {
				return false;
			}
		}
		return true;
	}

private:
	bool TryWriteAll(const_data_ptr_t data, idx_t bytes) const {
#ifdef MSG_NOSIGNAL
		constexpr int flags = MSG_NOSIGNAL;
#else
		constexpr int flags = 0;
#endif
		idx_t done = 0;
		while (done < bytes) {
			const auto sent = ::send(fd, data + done, bytes - done, flags);
			if (sent > 0) {
				done += UnsafeNumericCast<idx_t>(sent);
			} else if (sent < 0 && errno == EINTR) {
				continue;
			} else {
				return false;
			}
		}
		return true;
	}

	void WriteAll(const_data_ptr_t data, idx_t bytes) const {
		if (!TryWriteAll(data, bytes)) {
			FAIL("failed to write frame to worker socket");
		}
	}

	bool ReadAll(data_ptr_t out, idx_t bytes) const {
		idx_t done = 0;
		while (done < bytes) {
			pollfd entry {fd, POLLIN, 0};
			int ready;
			do {
				ready = ::poll(&entry, 1, static_cast<int>(Link::DEFAULT_TIMEOUT_MS));
			} while (ready < 0 && errno == EINTR);
			if (ready <= 0) {
				return false;
			}
			const auto got = ::recv(fd, out + done, bytes - done, 0);
			if (got > 0) {
				done += UnsafeNumericCast<idx_t>(got);
			} else if (got < 0 && errno == EINTR) {
				continue;
			} else {
				return false;
			}
		}
		return true;
	}

	int fd = -1;
};

// Signals once Stage 1 is about to feed its row into PhysicalCopyToFile (after Stage 0 finished flooding outbox).
struct BeforeCopyOpenLatch {
	static std::mutex &Lock() {
		static std::mutex m;
		return m;
	}
	static std::promise<void> *&Target() {
		static std::promise<void> *p = nullptr;
		return p;
	}
	static void Signal(DataChunk &args, ExpressionState &, Vector &result) {
		{
			std::lock_guard<std::mutex> guard(Lock());
			if (auto *p = Target()) {
				Target() = nullptr;
				p->set_value();
			}
		}
		result.Reference(args.data[0]);
	}

	explicit BeforeCopyOpenLatch(std::promise<void> *p) {
		std::lock_guard<std::mutex> guard(Lock());
		Target() = p;
	}
	~BeforeCopyOpenLatch() {
		std::lock_guard<std::mutex> guard(Lock());
		Target() = nullptr;
	}
};

// Storage that immediately aborts the WorkerQuery the instant OpenFile creates a COPY output file, and refuses to
// delete the file (simulating a killed process).
class AbortOnOpenStorage : public LocalFileSystem {
public:
	AbortOnOpenStorage(string directory_p, WorkerQuery &query_p, std::mutex &path_lock_p, string &opened_path_p)
	    : directory(std::move(directory_p)), query(query_p), path_lock(path_lock_p), opened_path(opened_path_p) {
	}

	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		auto handle = LocalFileSystem::OpenFile(path, flags, opener);
		std::call_once(aborted, [&]() {
			{
				std::lock_guard<std::mutex> guard(path_lock);
				opened_path = path;
			}
			query.Abort();
		});
		return handle;
	}
	bool TryRemoveFile(const string &, optional_ptr<FileOpener>) override {
		return false;
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "AbortOnOpenStorage";
	}

private:
	const string directory;
	WorkerQuery &query;
	std::mutex &path_lock;
	string &opened_path;
	std::once_flag aborted;
};

// Storage that hooks the FileExists check immediately preceding CopyListener::CreateFile (under PARTITION_BY + APPEND)
// and counts every OpenFile call while refusing to delete files (simulating a killed Worker or remote object store).
class CountOpenOnCopyStorage : public LocalFileSystem {
public:
	struct State {
		std::atomic<idx_t> file_exists_calls {0};
		std::atomic<idx_t> open_calls {0};
	};

	CountOpenOnCopyStorage(string directory_p, shared_ptr<State> state_p, std::function<void()> on_file_exists_p)
	    : directory(std::move(directory_p)), state(std::move(state_p)), on_file_exists(std::move(on_file_exists_p)) {
	}

	bool FileExists(const string &path, optional_ptr<FileOpener> opener) override {
		state->file_exists_calls++;
		std::call_once(hooked, [this]() {
			if (on_file_exists) {
				on_file_exists();
			}
		});
		return LocalFileSystem::FileExists(path, opener);
	}
	unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags, optional_ptr<FileOpener> opener) override {
		state->open_calls++;
		return LocalFileSystem::OpenFile(path, flags, opener);
	}
	void AbortFileWrite(FileHandle &handle) override {
		handle.Close();
	}
	void RemoveFiles(const vector<string> &, optional_ptr<FileOpener>) override {
	}
	bool TryRemoveFile(const string &, optional_ptr<FileOpener>) override {
		return false;
	}
	bool CanHandleFile(const string &path) override {
		return StringUtil::StartsWith(path, directory + "/");
	}
	string GetName() const override {
		return "CountOpenOnCopyStorage";
	}

private:
	const string directory;
	const shared_ptr<State> state;
	std::function<void()> on_file_exists;
	std::once_flag hooked;
};

// Signals once a COPY pipeline has finished sinking its first chunk and pulled the second chunk from ExchangeSource.
struct SecondChunkLatch {
	static std::mutex &Lock() {
		static std::mutex m;
		return m;
	}
	static std::promise<void> *&Target() {
		static std::promise<void> *p = nullptr;
		return p;
	}
	static void Signal(DataChunk &args, ExpressionState &, Vector &result) {
		const auto ids = args.data[0].Values<int64_t>();
		for (idx_t row = 0; row < args.size(); row++) {
			if (ids[row].IsValid() && ids[row].GetValue() == 2) {
				std::lock_guard<std::mutex> guard(Lock());
				if (auto *p = Target()) {
					Target() = nullptr;
					p->set_value();
				}
				break;
			}
		}
		result.Reference(args.data[0]);
	}

	explicit SecondChunkLatch(std::promise<void> *p) {
		std::lock_guard<std::mutex> guard(Lock());
		Target() = p;
	}
	~SecondChunkLatch() {
		std::lock_guard<std::mutex> guard(Lock());
		Target() = nullptr;
	}
};

// Task that invokes a callback synchronously when woken by InterruptState::Callback().
class CallbackTask : public Task {
public:
	explicit CallbackTask(std::function<void()> on_reschedule_p) : on_reschedule(std::move(on_reschedule_p)) {
	}
	TaskExecutionResult Execute(TaskExecutionMode) override {
		return TaskExecutionResult::TASK_FINISHED;
	}
	void Reschedule() override {
		on_reschedule();
	}

private:
	std::function<void()> on_reschedule;
};

// Signals once a stage has pulled a chunk from ExchangeSource, then waits for ClientContext::IsInterrupted().
// At the instant IsInterrupted() becomes true, it calls ExchangeInput::Close() on the stage's open ExchangeInput
// (the exact call ~ExchangeSourceLocalState() makes during unwind) and then throws InterruptException.
struct WaitInterruptLatch {
	static std::mutex &Lock() {
		static std::mutex m;
		return m;
	}
	static std::promise<void> *&Entered() {
		static std::promise<void> *p = nullptr;
		return p;
	}
	static uint32_t &ExchangeId() {
		static uint32_t id = 0;
		return id;
	}
	static void WaitForInterrupt(DataChunk &args, ExpressionState &state, Vector &result) {
		auto &context = state.GetContext();
		ExchangeSourceData source_data;
		{
			std::lock_guard<std::mutex> guard(Lock());
			source_data.exchange = ExchangeId();
		}
		source_data.types = {LogicalType::BIGINT};
		auto provider = context.registered_state->Get<ExchangeProvider>(ExchangeProvider::STATE_KEY);
		if (!provider) {
			throw InternalException("missing exchange provider in interrupt latch");
		}
		auto open = provider->Open(context, source_data);
		if (!open.input) {
			throw InternalException("missing exchange input in interrupt latch");
		}
		{
			std::lock_guard<std::mutex> guard(Lock());
			if (auto *p = Entered()) {
				Entered() = nullptr;
				p->set_value();
			}
		}
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
		while (!context.IsInterrupted() && std::chrono::steady_clock::now() < deadline) {
			std::this_thread::yield();
		}
		if (context.IsInterrupted()) {
			ExchangeReader reader;
			open.input->Close(reader);
			throw InterruptException();
		}
		result.Reference(args.data[0]);
	}

	WaitInterruptLatch(std::promise<void> *p, uint32_t exchange_id) {
		std::lock_guard<std::mutex> guard(Lock());
		Entered() = p;
		ExchangeId() = exchange_id;
	}
	~WaitInterruptLatch() {
		std::lock_guard<std::mutex> guard(Lock());
		Entered() = nullptr;
	}
};

vector<string> SortedFilesUnder(const string &path) {
	vector<string> files;
	if (std::filesystem::exists(path)) {
		for (const auto &entry : std::filesystem::recursive_directory_iterator(path)) {
			if (entry.is_regular_file()) {
				files.push_back(entry.path().string());
			}
		}
	}
	std::sort(files.begin(), files.end());
	return files;
}

} // namespace

TEST_CASE("Workers write the files of a COPY to a directory (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	const auto rows = std::to_string(ROW_COUNT);
	string options;
	SECTION("One file per thread") {
		options = "PER_THREAD_OUTPUT";
	}
	SECTION("Partitions") {
		options = "PARTITION_BY (p)";
	}
	SECTION("Files of a limited size") {
		options = "FILE_SIZE_BYTES '20KB', ROW_GROUP_SIZE 2048";
	}
	SECTION("Names with an identifier that the user asked for") {
		options = "PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{uuid}'";
	}
	const auto copy = fixture.CopyTo(options);
	REQUIRE(fixture.WorkersWrite(copy));
	REQUIRE(fixture.Files(fixture.Target()).empty());
	REQUIRE(Rows(*fixture.cluster.RunDistributed(copy)) == vector<string> {rows});
	REQUIRE(fixture.Files(fixture.Target()).size() >= 3);
	fixture.CheckTarget();
}

TEST_CASE("Workers write files with the options of the user (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	// A value that has to be the same for all files, and the one of a local COPY
	struct Option {
		string option;
		string query;
	};
	const Option option = GENERATE(
	    Option {"FIELD_IDS {i: 101, p: 102, s: 103}", "SELECT DISTINCT name, field_id FROM parquet_schema('%s')"},
	    Option {"KV_METADATA {owner: 'x'}",
	            "SELECT key::VARCHAR, value::VARCHAR, count(DISTINCT file_name) = (SELECT count(*) FROM glob('%s')) "
	            "FROM parquet_kv_metadata('%s') GROUP BY ALL"},
	    Option {"PARQUET_VERSION 'V2'", "SELECT DISTINCT path_in_schema, encodings FROM parquet_metadata('%s')"},
	    Option {"COMPRESSION zstd, COMPRESSION_LEVEL 3", "SELECT DISTINCT compression FROM parquet_metadata('%s')"},
	    Option {"FILE_EXTENSION 'pq'", "SELECT DISTINCT parse_filename(file, false)[-3:] FROM glob('%s')"});
	INFO(option.option);
	const auto describe = [&]() {
		return Rows(*Run(connection, "SELECT * FROM (" +
		                                 StringUtil::Replace(option.query, "%s", fixture.Target() + "/*") +
		                                 ") ORDER BY ALL"));
	};
	const auto copy = fixture.CopyTo("PER_THREAD_OUTPUT, " + option.option);
	Run(connection, "SET duckskein_execution = 'off'");
	Run(connection, copy);
	const auto expected = describe();
	REQUIRE(!expected.empty());
	std::filesystem::remove_all(fixture.Target());

	REQUIRE(fixture.WorkersWrite(copy));
	fixture.cluster.RunDistributed(copy);
	REQUIRE(describe() == expected);
	REQUIRE(GetText(connection, "SELECT count(*) FROM read_parquet('" + fixture.Target() + "/*')") ==
	        std::to_string(ROW_COUNT));
}

TEST_CASE("Workers write the rows of any query (DSK-WRITE-009, DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	if (GENERATE(false, true)) {
		Run(connection, "SET duckskein_exchange_mode = 'object_store'");
		Run(connection, "SET duckskein_exchange_spool_uri = '" + fixture.directory.Path("spool") + "'");
	}
	const string query =
	    GENERATE("SELECT p AS k, count(*) AS c, max(i) AS x FROM source GROUP BY p",
	             "SELECT s.p AS k, s.i, t.s FROM source s JOIN source t ON s.i = t.i WHERE t.p = 1",
	             "SELECT p AS k, i FROM source WHERE i < 0", "SELECT p AS k, i FROM source ORDER BY i DESC LIMIT 5");
	const string options = GENERATE("PER_THREAD_OUTPUT", "PARTITION_BY (k), WRITE_PARTITION_COLUMNS");
	INFO(query << " with " << options);
	const auto rows = [&](const string &from) {
		Run(connection, "SET duckskein_execution = 'off'");
		return Rows(*Run(connection, "SELECT * FROM (" + from + ") ORDER BY ALL"));
	};
	const auto expected = rows(query);
	Run(connection, "BEGIN");
	REQUIRE(Rows(*fixture.cluster.RunDistributed(fixture.CopyTo(options, query))) ==
	        vector<string> {std::to_string(expected.size())});
	Run(connection, "COMMIT");
	// Without rows, there are no partitions, but one file with the columns.
	const bool has_files = !expected.empty() || options == "PER_THREAD_OUTPUT";
	REQUIRE(fixture.Files(fixture.Target()).empty() != has_files);
	if (has_files) {
		REQUIRE(rows("FROM read_parquet('" + fixture.Target() + "/**/*.parquet', hive_partitioning = false)") ==
		        expected);
	}
}

TEST_CASE("The Coordinator writes what has to be in one piece (DSK-WRITE-017)", "[copy]") {
	CopyFixture fixture;
	string options;
	string query = "FROM source";
	SECTION("Names that several Workers would use") {
		options = "PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{i}'";
	}
	SECTION("Files that follow the order of the rows") {
		options = "FILE_SIZE_BYTES '20KB', ROW_GROUP_SIZE 2048";
		query += " ORDER BY s";
	}
	SECTION("Files that the same COPY must find again") {
		options = "PER_THREAD_OUTPUT, OVERWRITE_OR_IGNORE";
		// The second COPY replaces the files of the first one, if it writes as many.
		Run(fixture.cluster.Coordinator(), "SET threads = 1");
		fixture.cluster.RunDistributed(fixture.CopyTo(options));
	}
	const auto copy = fixture.CopyTo(options, query);
	REQUIRE(!fixture.WorkersWrite(copy));
	fixture.cluster.RunDistributed(copy);
	fixture.CheckTarget();
}

TEST_CASE("A COPY to one file keeps the order of the rows (DSK-WRITE-017)", "[copy]") {
	CopyFixture fixture;
	auto &cluster = fixture.cluster;
	const auto file = fixture.directory.Path("target.parquet");
	REQUIRE(Rows(*cluster.RunDistributed("COPY source TO '" + file + "'")) ==
	        vector<string> {std::to_string(ROW_COUNT)});
	Run(cluster.Coordinator(), "SET duckskein_execution = 'off'");
	REQUIRE(Rows(*Run(cluster.Coordinator(), "FROM '" + file + "'")) ==
	        Rows(*Run(cluster.Coordinator(), "FROM source")));
}

TEST_CASE("A distributed COPY returns the names of its files (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	auto result = fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, RETURN_FILES"));
	vector<string> files;
	for (const auto &row : *result) {
		REQUIRE(row.GetValue<idx_t>(0) == ROW_COUNT);
		const auto list = row.GetBaseValue(1);
		for (const auto &file : ListValue::GetChildren(list)) {
			files.push_back(file.GetValue<string>());
		}
	}
	std::sort(files.begin(), files.end());
	REQUIRE(files.size() >= 3);
	REQUIRE(files == fixture.Files(fixture.Target()));
}

TEST_CASE("A distributed COPY treats files in the directory like a local one (DSK-WRITE-016)", "[copy]") {
	CopyFixture fixture;
	const auto old_file = fixture.directory.Path("target/old.parquet");
	std::filesystem::create_directories(fixture.Target());
	Run(fixture.cluster.Coordinator(), "COPY (SELECT 1 AS i, 1 AS p, 'old' AS s) TO '" + old_file + "'");

	SECTION("It fails") {
		const auto error = fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT"));
		REQUIRE_THAT(error, Catch::Matchers::Contains("is not empty! Enable OVERWRITE option"));
		REQUIRE(fixture.Files(fixture.Target()) == vector<string> {old_file});
	}
	SECTION("OVERWRITE deletes them") {
		fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE"));
		REQUIRE(!std::filesystem::exists(old_file));
		fixture.CheckTarget();
	}
	SECTION("OVERWRITE deletes them only when the new files are complete") {
		const auto last = std::to_string(ROW_COUNT - 1);
		fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE",
		                                               "SELECT i, p, CASE WHEN i = " + last +
		                                                   " THEN error('the last row') ELSE s END AS s FROM source"));
		REQUIRE(fixture.Files(fixture.Target()) == vector<string> {old_file});
	}
	SECTION("OVERWRITE can replace the files that it reads") {
		std::filesystem::remove(old_file);
		fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT"));
		const auto files = fixture.Files(fixture.Target());
		fixture.cluster.RunDistributed(
		    fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE", "FROM '" + fixture.Target() + "/*.parquet'"));
		for (const auto &file : files) {
			REQUIRE(!std::filesystem::exists(file));
		}
		fixture.CheckTarget();
	}
	SECTION("APPEND keeps them") {
		fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, APPEND"));
		REQUIRE(std::filesystem::exists(old_file));
		std::filesystem::remove(old_file);
		fixture.CheckTarget();
	}
}

TEST_CASE("A distributed COPY that fails leaves nothing behind (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	// Only the last Worker meets the row with the error. The others may have finished.
	const auto last = std::to_string(ROW_COUNT - 1);
	string options;
	SECTION("One file per thread") {
		options = "PER_THREAD_OUTPUT";
	}
	SECTION("Partitions") {
		options = "PARTITION_BY (p)";
	}
	const auto error = fixture.cluster.FailDistributed(fixture.CopyTo(
	    options, "SELECT i, p, CASE WHEN i = " + last + " THEN error('the last row') ELSE s END AS s FROM source"));
	REQUIRE_THAT(error, Catch::Matchers::Contains("the last row"));
	REQUIRE(!std::filesystem::exists(fixture.Target()));

	fixture.cluster.RunDistributed(fixture.CopyTo(options));
	fixture.CheckTarget();
}

TEST_CASE("Workers must write to storage that the Coordinator can see (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	const auto other_machine = fixture.directory.Path("other machine");
	std::filesystem::create_directories(other_machine);
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<OtherMachine>(fixture.Target(), other_machine));

	REQUIRE_THAT(fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT")),
	             Catch::Matchers::Contains("FILE_NOT_FOUND"));
	REQUIRE(!fixture.Files(other_machine).empty());
	REQUIRE(!std::filesystem::exists(fixture.Target()));
}

TEST_CASE("A distributed COPY that fails keeps the directories of others (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	const vector<string> partitions {"p=0", "p=1/nested"};
	for (const auto &partition : partitions) {
		std::filesystem::create_directories(fixture.directory.Path("target/" + partition));
	}
	const auto last = std::to_string(ROW_COUNT - 1);
	const auto error = fixture.cluster.FailDistributed(
	    fixture.CopyTo("PARTITION_BY (p), APPEND", "SELECT i, p, CASE WHEN i = " + last +
	                                                   " THEN error('the last row') ELSE s END AS s FROM source"));
	REQUIRE_THAT(error, Catch::Matchers::Contains("the last row"));
	REQUIRE(fixture.Files(fixture.Target()).empty());
	for (const auto &partition : partitions) {
		REQUIRE(std::filesystem::exists(fixture.directory.Path("target/" + partition)));
	}
}

TEST_CASE("A distributed COPY that is stopped leaves nothing behind (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Connection observer(fixture.cluster.Instance(0));
	// Each Worker writes its first rows at once, but the join has far too many to finish.
	const auto copy = fixture.CopyTo("PER_THREAD_OUTPUT, ROW_GROUP_SIZE 2048, FILE_SIZE_BYTES '1MB'",
	                                 "SELECT x.i, y.s FROM source x JOIN source y USING (p) JOIN source z USING (p)");
	Run(connection, "SET duckskein_execution = 'force'");
	BackgroundQuery running(connection, copy);
	WaitUntil([&]() { return !running.IsRunning() || fixture.Files(fixture.Target()).size() >= 6; });
	REQUIRE(running.IsRunning());
	string expected;
	SECTION("By the user") {
		connection.Interrupt();
		expected = "Interrupted";
	}
	SECTION("By its id") {
		const auto query_id = GetText(observer, "SELECT query_id FROM duckskein_queries()");
		Run(observer, "CALL duckskein_cancel_query('" + query_id + "')");
		expected = "Interrupted";
	}
	SECTION("Because a Worker is lost") {
		Connection remote(fixture.cluster.Instance(1));
		Run(remote, "CALL duckskein_stop_worker()");
		expected = "WORKER_LOST";
	}
	REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains(expected));
	// The other Workers may still be deleting their files when the statement ends.
	WaitForNoActiveQueries(observer);
	REQUIRE(fixture.Files(fixture.Target()).empty());
	fixture.cluster.RunDistributed(fixture.CopyTo("PER_THREAD_OUTPUT"));
	fixture.CheckTarget();
}

TEST_CASE("The files of a lost Worker are deleted from a directory with other files (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Connection observer(fixture.cluster.Instance(0));
	// The directory stays because of it.
	const auto old_file = fixture.directory.Path("target/old.parquet");
	std::filesystem::create_directories(fixture.Target());
	Run(connection, "COPY (SELECT 1 AS i, 1 AS p, 'old' AS s) TO '" + old_file + "'");
	auto dying_progress = make_shared_ptr<DyingMachine::Progress>();
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<DyingMachine>(fixture.Target(), dying_progress));

	string options;
	SECTION("Default names") {
		options = "PER_THREAD_OUTPUT";
	}
	SECTION("Names of the user") {
		options = "PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{uuid}'";
	}
	SECTION("Partitions") {
		options = "PARTITION_BY (p)";
	}
	const auto copy =
	    fixture.CopyTo(options + ", OVERWRITE, ROW_GROUP_SIZE 2048",
	                   "SELECT x.i, y.p, y.s FROM source x JOIN source y USING (p) JOIN source z USING (p)");
	Run(connection, "SET duckskein_execution = 'force'");
	BackgroundQuery running(connection, copy);
	// Wait until Worker 1 has opened and written at least one row group to disk and the cluster has created files
	// across Workers; CopyListener flushes each FILE_CREATED notice to the Coordinator socket before creating the file.
	WaitUntil([&]() {
		return !running.IsRunning() ||
		       (fixture.Files(fixture.Target()).size() >= 5 && dying_progress->FilesWithWrites(2) >= 1);
	});
	REQUIRE(running.IsRunning());
	Connection remote(fixture.cluster.Instance(1));
	Run(remote, "CALL duckskein_stop_worker()");
	REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains("WORKER_LOST"));
	// The other Workers may still be deleting their files when the statement ends.
	WaitForNoActiveQueries(observer);
	// Empty directories of partitions may be left, as the directory is older than the statement.
	REQUIRE(fixture.Files(fixture.Target()) == vector<string> {old_file});
}

TEST_CASE("A lost Worker deletes the files that it creates after the others have stopped (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	std::promise<void> asked;
	std::promise<void> may_open;
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<SlowStorage>(fixture.Target(), asked, may_open.get_future().share()));
	string copy;
	bool existed = true;
	SECTION("Files with rows") {
		copy = fixture.CopyTo("PARTITION_BY (p)");
	}
	SECTION("The file of a Worker without rows, which DuckDB creates at the end") {
		copy = fixture.CopyTo("PER_THREAD_OUTPUT", "FROM source WHERE hash(i) = 0");
	}
	SECTION("In a directory that the statement has created") {
		copy = fixture.CopyTo("PER_THREAD_OUTPUT", "FROM source WHERE hash(i) = 0");
		existed = false;
	}
	if (existed) {
		std::filesystem::create_directories(fixture.Target());
	}
	Run(connection, "SET duckskein_execution = 'force'");
	BackgroundQuery running(connection, copy);
	asked.get_future().wait();
	Connection remote(fixture.cluster.Instance(1));
	BackgroundQuery stopping(remote, "CALL duckskein_stop_worker()");
	REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains("WORKER_LOST"));
	may_open.set_value();
	// waits for the end of the query on the Worker
	REQUIRE(stopping.WaitForError().empty());
	REQUIRE(fixture.Files(fixture.Target()).empty());
	REQUIRE(std::filesystem::exists(fixture.Target()) == existed);
}

TEST_CASE("The key of an encrypted COPY stays on the Coordinator (DSK-WRITE-019)", "[copy]") {
	CopyFixture fixture;
	const string refusal = "the keys of an encrypted file are only known to the Coordinator";
	Run(fixture.cluster.Coordinator(), "PRAGMA add_parquet_key('key', '0123456789012345')");
	const auto error =
	    fixture.cluster.FailDistributed(fixture.CopyTo("PER_THREAD_OUTPUT, ENCRYPTION_CONFIG {footer_key: 'key'}"));
	REQUIRE_THAT(error, Catch::Matchers::Contains(refusal));

	// The crypto library of DuckDB itself is only good enough for tests.
	Run(fixture.cluster.Coordinator(), "SET GLOBAL force_mbedtls_unsafe = true");
	Run(fixture.cluster.Coordinator(), "SET duckskein_execution = 'on'");
	Run(fixture.cluster.Coordinator(), fixture.CopyTo("PER_THREAD_OUTPUT, ENCRYPTION_CONFIG {footer_key: 'key'}"));
	REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM read_parquet('" + fixture.Target() +
	                                                   "/*.parquet', encryption_config = {footer_key: 'key'})") ==
	        std::to_string(ROW_COUNT));
	const auto unreadable = fixture.cluster.Coordinator().Query("FROM '" + fixture.Target() + "/*.parquet'");
	REQUIRE(unreadable->HasError());

	Run(fixture.cluster.Coordinator(), "CREATE TABLE loaded AS FROM source LIMIT 0");
	const auto load = "COPY loaded FROM '" + fixture.Target() +
	                  "/*.parquet' (FORMAT parquet, ENCRYPTION_CONFIG {footer_key_value: '0123456789012345'})";
	REQUIRE_THAT(fixture.cluster.FailDistributed(load), Catch::Matchers::Contains(refusal));
	Run(fixture.cluster.Coordinator(), "SET duckskein_execution = 'on'");
	Run(fixture.cluster.Coordinator(), load);
	REQUIRE(GetText(fixture.cluster.Coordinator(), "SELECT count(*) FROM loaded") == std::to_string(ROW_COUNT));
}

TEST_CASE("A distributed COPY joining a Coordinator table prepares its directory before Workers start (DSK-WRITE-016)",
          "[copy]") {
	CopyFixture fixture;
	auto &coordinator = fixture.cluster.Coordinator();
	Run(coordinator, "CREATE TABLE local_filter AS SELECT i % 5 AS p FROM range(5) r(i)");

	SECTION("OVERWRITE preserves all newly written Worker files") {
		const auto old_file = fixture.directory.Path("target/old.parquet");
		std::filesystem::create_directories(fixture.Target());
		Run(coordinator, "COPY (SELECT 1 AS i, 1 AS p, 'old' AS s) TO '" + old_file + "'");
		const auto copy = fixture.CopyTo("PER_THREAD_OUTPUT, OVERWRITE",
		                                 "SELECT source.i, source.p, source.s FROM source JOIN local_filter USING (p)");
		REQUIRE(fixture.WorkersWrite(copy));
		for (int round = 0; round < 5; round++) {
			fixture.cluster.RunDistributed(copy);
			REQUIRE(!std::filesystem::exists(old_file));
			fixture.CheckTarget();
		}
	}
	SECTION("Failed COPY into a new directory with trailing slash cleans up the directory") {
		const auto target_slash = fixture.directory.Path("new_trailing") + "/";
		const auto copy = "COPY (SELECT source.i, source.p, CASE WHEN source.i = 500 THEN error('boom') ELSE source.s "
		                  "END AS s FROM source JOIN local_filter USING (p)) TO '" +
		                  target_slash + "' (FORMAT parquet, PER_THREAD_OUTPUT)";
		REQUIRE_THAT(fixture.cluster.FailDistributed(copy), Catch::Matchers::Contains("boom"));
		REQUIRE(!std::filesystem::exists(fixture.directory.Path("new_trailing")));
	}
}

TEST_CASE("A Worker flushes FILE_CREATED before creating a COPY file (DSK-WRITE-018)", "[copy]") {
	TestDirectory dir;
	DuckDB worker_db(nullptr);
	worker_db.LoadStaticExtension<DuckskeinExtension>();
	Connection worker_con(worker_db);
	Run(worker_con, "SET threads = 1");

	std::promise<void> before_open_promise;
	auto before_open_future = before_open_promise.get_future();
	BeforeCopyOpenLatch latch(&before_open_promise);
	ExtensionLoader loader(*worker_db.instance, "test_copy");
	loader.RegisterFunction(ScalarFunction("test_signal_before_copy_open", {LogicalType::BIGINT}, LogicalType::BIGINT,
	                                       BeforeCopyOpenLatch::Signal));

	const auto flood_ids_pq = dir.Path("flood_ids.parquet");
	Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(8192)) TO '" + flood_ids_pq + "' (FORMAT parquet)");
	const auto target_dir = dir.Path("target");
	std::filesystem::create_directories(target_dir);

	string flood_plan;
	string copy_plan;
	vector<LogicalType> flood_types;
	vector<LogicalType> copy_types;
	Exchange ex0;
	worker_con.context->RunFunctionInTransaction([&]() {
		auto replace_single_scan = [](PhysicalOperator &root, PhysicalOperator &replacement) {
			idx_t replaced = 0;
			std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
				for (auto &child : op.children) {
					if (child.get().type == PhysicalOperatorType::TABLE_SCAN) {
						child = replacement;
						replaced++;
					} else {
						walk(child.get());
					}
				}
			};
			walk(root);
			REQUIRE(replaced == 1);
		};
		{
			Parser parser(*worker_con.context);
			parser.ParseQuery("SELECT repeat('x', 4096) || '_' || id::VARCHAR AS pad FROM read_parquet('" +
			                  flood_ids_pq + "')");
			Planner planner(*worker_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
			flood_types = phys->Root().types;
			flood_plan = EncodePlan(*worker_con.context, phys->Root());
		}
		ex0.id = 0;
		ex0.kind = ExchangeKind::BROADCAST;
		ex0.producers = {0};
		ex0.consumers = {1, 0};
		ex0.types = flood_types;
		{
			Parser parser(*worker_con.context);
			parser.ParseQuery("COPY (SELECT test_signal_before_copy_open(count(*)::BIGINT) AS id FROM range(1)) TO '" +
			                  target_dir + "' (FORMAT parquet, PER_THREAD_OUTPUT, FILENAME_PATTERN 'part_{uuid}')");
			Planner planner(*worker_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
			replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex0, 1));
			copy_types = phys->Root().types;
			copy_plan = EncodePlan(*worker_con.context, phys->Root());
		}
	});

	TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
	StartQueryMessage start;
	start.query_id = "flush_file_created_before_open";
	start.build_id = LocalBuildId();
	start.position = 0;
	start.workers = {listener.BoundEndpoint().ToString()};
	start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
	start.exchange_credit_bytes = 64ULL * 1024ULL * 1024ULL;
	// Disable adaptive LZ4 so Stage 0's repetitive ~33 MiB flood saturates Link::outbox deterministically.
	start.exchange_compression = false;
	start.tasks.push_back(StageTask {0, flood_plan});
	start.tasks.push_back(StageTask {1, copy_plan});
	start.exchanges.push_back(ex0);
	Exchange ex1;
	ex1.id = 1;
	ex1.kind = ExchangeKind::GATHER;
	ex1.producers = {0};
	ex1.consumers = {1};
	ex1.types = copy_types;
	start.exchanges.push_back(std::move(ex1));

	WorkerQuery query(*worker_db.instance, TransportSettings(), std::move(start));
	std::mutex path_lock;
	string opened_path;
	FileSystem::GetFileSystem(*worker_db.instance)
	    .RegisterSubSystem(make_uniq<AbortOnOpenStorage>(target_dir, query, path_lock, opened_path));

	SmallBufferClient client(listener.BoundEndpoint());
	auto server_stream = listener.Accept();
	REQUIRE(server_stream != nullptr);
	std::thread worker_thread([&]() { query.ServeCoordinator(std::move(server_stream)); });

	MessageType mtype = MessageType::HEARTBEAT;
	AllocatedData payload;
	bool got_ready = false;
	while (client.TryReadFrame(mtype, payload)) {
		if (mtype == MessageType::QUERY_READY) {
			got_ready = true;
			break;
		}
	}
	REQUIRE(got_ready);
	client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);
	// Wait until Stage 0 has queued ~33 MiB into Link::outbox ahead of Stage 1 and Stage 1 is entering CopyListener.
	REQUIRE(before_open_future.wait_for(std::chrono::milliseconds(Link::DEFAULT_TIMEOUT_MS)) ==
	        std::future_status::ready);
	before_open_future.get();

	// Drain every frame written before Abort() closes the socket. Because CopyListener flushes FILE_CREATED before
	// OpenFile runs, Abort() inside OpenFile cannot drop the notice from outbox.
	vector<string> reported_files;
	while (client.TryReadFrame(mtype, payload)) {
		if (mtype == MessageType::FILE_CREATED) {
			reported_files.push_back(DecodeMessage<FileCreatedMessage>(payload).path);
		}
	}
	worker_thread.join();

	string created_on_disk;
	{
		std::lock_guard<std::mutex> guard(path_lock);
		created_on_disk = opened_path;
	}
	REQUIRE(!created_on_disk.empty());
	REQUIRE(std::filesystem::exists(created_on_disk));
	REQUIRE(reported_files == vector<string> {created_on_disk});
}

TEST_CASE("A Worker stays active in duckskein_workers while discarding COPY files (DSK-WRITE-018)", "[copy]") {
	CopyFixture fixture;
	auto &connection = fixture.cluster.Coordinator();
	Connection observer(fixture.cluster.Instance(0));
	auto state = make_shared_ptr<BlockingRemoveStorage::State>();
	UnblockGuard unblock(state);
	FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
	    .RegisterSubSystem(make_uniq<BlockingRemoveStorage>(fixture.Target(), state));

	const string worker1_active =
	    "SELECT active_queries FROM duckskein_workers() WHERE endpoint = '" + fixture.cluster.Endpoint(1) + "'";

	SECTION("After STOP_QUERY") {
		const auto copy =
		    fixture.CopyTo("PER_THREAD_OUTPUT, ROW_GROUP_SIZE 2048",
		                   "SELECT x.i, y.s FROM source x JOIN source y USING (p) JOIN source z USING (p)");
		Run(connection, "SET duckskein_execution = 'force'");
		BackgroundQuery running(connection, copy);
		REQUIRE(state->opened_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		REQUIRE(running.IsRunning());
		connection.Interrupt();
		REQUIRE(state->removing_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		const auto active_during_discard = GetText(observer, worker1_active);
		state->Unblock();
		REQUIRE(active_during_discard == "1");
		REQUIRE_THAT(running.WaitForError(), Catch::Matchers::Contains("Interrupted"));
		WaitForNoActiveQueries(observer);
		REQUIRE(fixture.Files(fixture.Target()).empty());
		REQUIRE(!std::filesystem::exists(fixture.Target()));
	}
	SECTION("After Coordinator disconnects without STOP_QUERY") {
		std::filesystem::create_directories(fixture.Target());
		Connection worker1_con(fixture.cluster.Instance(1));
		string copy_plan;
		vector<LogicalType> copy_types;
		const auto source0 = fixture.directory.Path("source/0.parquet");
		worker1_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*worker1_con.context);
			parser.ParseQuery("COPY (SELECT x.i, y.s FROM read_parquet('" + source0 + "') x JOIN read_parquet('" +
			                  source0 + "') y USING (p) JOIN read_parquet('" + source0 + "') z USING (p)) TO '" +
			                  fixture.Target() + "' (FORMAT parquet, PER_THREAD_OUTPUT, ROW_GROUP_SIZE 2048)");
			Planner planner(*worker1_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker1_con.context).Plan(std::move(planner.plan));
			copy_types = phys->Root().types;
			copy_plan = EncodePlan(*worker1_con.context, phys->Root());
		});

		StartQueryMessage start;
		start.query_id = "active_during_disconnect_discard";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {fixture.cluster.Endpoint(1)};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker1_con.context);
		start.exchange_credit_bytes = 1024 * 1024;
		start.new_directory = fixture.Target();
		start.tasks.push_back(StageTask {0, copy_plan});
		Exchange ex0;
		ex0.id = 0;
		ex0.kind = ExchangeKind::GATHER;
		ex0.producers = {0};
		ex0.consumers = {1};
		ex0.types = copy_types;
		start.exchanges.push_back(std::move(ex0));

		auto stream = TcpStream::Connect(Endpoint::Parse(fixture.cluster.Endpoint(1)), TransportSettings());
		const auto start_buf = EncodeMessage(start);
		stream->WriteFrame(static_cast<uint16_t>(MessageType::START_QUERY), start_buf->GetData(),
		                   start_buf->GetPosition(), Link::DEFAULT_TIMEOUT_MS);
		Frame frame;
		bool got_ready = false;
		while (stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
			if (static_cast<MessageType>(frame.type) == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		stream->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
		bool got_file_created = false;
		while (stream->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
			if (static_cast<MessageType>(frame.type) == MessageType::FILE_CREATED) {
				got_file_created = true;
				break;
			}
		}
		REQUIRE(got_file_created);
		REQUIRE(state->opened_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		// Disconnect abruptly without STOP_QUERY while COPY is still running so Worker 1 enters DiscardFiles().
		stream->Close();
		stream.reset();

		REQUIRE(state->removing_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		const auto active_during_discard = GetText(observer, worker1_active);
		state->Unblock();
		REQUIRE(active_during_discard == "1");
		WaitForNoActiveQueries(observer);
		REQUIRE(fixture.Files(fixture.Target()).empty());
		REQUIRE(!std::filesystem::exists(fixture.Target()));
	}
}

TEST_CASE("A Worker does not create a COPY file when FILE_CREATED is not written (DSK-WRITE-018)", "[copy]") {
	auto replace_single_scan = [](PhysicalOperator &root, PhysicalOperator &replacement) {
		idx_t replaced = 0;
		std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
			for (auto &child : op.children) {
				if (child.get().type == PhysicalOperatorType::TABLE_SCAN) {
					child = replacement;
					replaced++;
				} else {
					walk(child.get());
				}
			}
		};
		walk(root);
		REQUIRE(replaced == 1);
	};

	SECTION("Coordinator link closed before CopyListener sends FILE_CREATED") {
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		Run(worker_con, "SET threads = 1");

		const auto input_pq = dir.Path("input.parquet");
		Run(worker_con, "COPY (SELECT 1::BIGINT AS id, 0::BIGINT AS p) TO '" + input_pq + "' (FORMAT parquet)");
		const auto target_dir = dir.Path("target");
		std::filesystem::create_directories(target_dir);

		string copy_plan;
		vector<LogicalType> copy_types;
		worker_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*worker_con.context);
			parser.ParseQuery("COPY (FROM read_parquet('" + input_pq + "')) TO '" + target_dir +
			                  "' (FORMAT parquet, PARTITION_BY (p), APPEND, FILENAME_PATTERN 'part_{uuid}')");
			Planner planner(*worker_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
			copy_types = phys->Root().types;
			copy_plan = EncodePlan(*worker_con.context, phys->Root());
		});

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		StartQueryMessage start;
		start.query_id = "unwritten_file_created_closed_link";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {listener.BoundEndpoint().ToString()};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 1024 * 1024;
		start.tasks.push_back(StageTask {0, copy_plan});
		Exchange ex0;
		ex0.id = 0;
		ex0.kind = ExchangeKind::GATHER;
		ex0.producers = {0};
		ex0.consumers = {1};
		ex0.types = copy_types;
		start.exchanges.push_back(std::move(ex0));

		WorkerQuery query(*worker_db.instance, TransportSettings(), std::move(start));
		auto storage_state = make_shared_ptr<CountOpenOnCopyStorage::State>();
		FileSystem::GetFileSystem(*worker_db.instance)
		    .RegisterSubSystem(make_uniq<CountOpenOnCopyStorage>(target_dir, storage_state, [&]() { query.Abort(); }));

		auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
		auto server_stream = listener.Accept();
		REQUIRE(server_stream != nullptr);
		std::thread worker_thread([&]() { query.ServeCoordinator(std::move(server_stream)); });

		Frame frame;
		bool got_ready = false;
		while (client->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
			if (static_cast<MessageType>(frame.type) == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		client->WriteFrame(static_cast<uint16_t>(MessageType::RUN_QUERY), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);

		vector<string> reported_files;
		try {
			while (client->ReadFrame(Allocator::DefaultAllocator(), frame, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(frame.type) == MessageType::FILE_CREATED) {
					reported_files.push_back(DecodeMessage<FileCreatedMessage>(frame.payload).path);
				}
			}
		} catch (const std::exception &) {
		}
		worker_thread.join();

		REQUIRE(storage_state->file_exists_calls.load() >= 1);
		REQUIRE(storage_state->open_calls.load() == 0);
		REQUIRE(reported_files.empty());
		REQUIRE(SortedFilesUnder(target_dir).empty());
	}

	SECTION("Abort clears outbox while FILE_CREATED is queued behind a saturated link") {
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		Run(worker_con, "SET threads = 1");

		const auto flood_ids_pq = dir.Path("flood_ids.parquet");
		Run(worker_con,
		    "COPY (SELECT range::BIGINT AS id FROM range(8192)) TO '" + flood_ids_pq + "' (FORMAT parquet)");
		const auto target_dir = dir.Path("target");
		std::filesystem::create_directories(target_dir);

		string flood_plan;
		string copy_plan;
		vector<LogicalType> flood_types;
		vector<LogicalType> copy_types;
		Exchange ex0;
		worker_con.context->RunFunctionInTransaction([&]() {
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("SELECT repeat('x', 4096) || '_' || id::VARCHAR AS pad FROM read_parquet('" +
				                  flood_ids_pq + "')");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				flood_types = phys->Root().types;
				flood_plan = EncodePlan(*worker_con.context, phys->Root());
			}
			ex0.id = 0;
			ex0.kind = ExchangeKind::BROADCAST;
			ex0.producers = {0};
			ex0.consumers = {1, 0};
			ex0.types = flood_types;
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("COPY (SELECT count(*)::BIGINT AS id, 0::BIGINT AS p FROM range(1)) TO '" +
				                  target_dir +
				                  "' (FORMAT parquet, PARTITION_BY (p), APPEND, FILENAME_PATTERN 'part_{uuid}')");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex0, 1));
				copy_types = phys->Root().types;
				copy_plan = EncodePlan(*worker_con.context, phys->Root());
			}
		});

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		StartQueryMessage start;
		start.query_id = "unwritten_file_created_outbox_cleared";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {listener.BoundEndpoint().ToString()};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 64ULL * 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so Stage 0's repetitive ~33 MiB flood saturates Link::outbox deterministically.
		start.exchange_compression = false;
		start.tasks.push_back(StageTask {0, flood_plan});
		start.tasks.push_back(StageTask {1, copy_plan});
		start.exchanges.push_back(ex0);
		Exchange ex1;
		ex1.id = 1;
		ex1.kind = ExchangeKind::GATHER;
		ex1.producers = {0};
		ex1.consumers = {1};
		ex1.types = copy_types;
		start.exchanges.push_back(std::move(ex1));

		WorkerQuery query(*worker_db.instance, TransportSettings(), std::move(start));
		auto storage_state = make_shared_ptr<CountOpenOnCopyStorage::State>();
		std::promise<void> entered_open_request;
		auto entered_open_future = entered_open_request.get_future();
		FileSystem::GetFileSystem(*worker_db.instance)
		    .RegisterSubSystem(make_uniq<CountOpenOnCopyStorage>(target_dir, storage_state,
		                                                         [&]() { entered_open_request.set_value(); }));

		SmallBufferClient client(listener.BoundEndpoint());
		auto server_stream = listener.Accept();
		REQUIRE(server_stream != nullptr);
		std::thread worker_thread([&]() { query.ServeCoordinator(std::move(server_stream)); });

		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		bool got_ready = false;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);
		// Do not read from the socket so Stage 0's ~33 MiB flood saturates Link::outbox ahead of Stage 1's
		// FILE_CREATED; wait until CopyListener::CreateFile has enqueued FILE_CREATED (seq > 0) into outbox before
		// calling Abort(), so Abort() clears the pending outbox entry rather than closing the link before Send().
		REQUIRE(entered_open_future.wait_for(std::chrono::milliseconds(Link::DEFAULT_TIMEOUT_MS)) ==
		        std::future_status::ready);
		entered_open_future.get();
		WaitUntil([&]() { return query.HasPendingCoordinatorMessage(MessageType::FILE_CREATED); });
		query.Abort();

		vector<string> reported_files;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::FILE_CREATED) {
				reported_files.push_back(DecodeMessage<FileCreatedMessage>(payload).path);
			}
		}
		worker_thread.join();

		REQUIRE(storage_state->file_exists_calls.load() >= 1);
		REQUIRE(storage_state->open_calls.load() == 0);
		REQUIRE(reported_files.empty());
		REQUIRE(SortedFilesUnder(target_dir).empty());
	}
}

TEST_CASE("A Worker preserves committed COPY files and cleans up incomplete ones on ReadFrame OOM "
          "(DSK-WRITE-018, DSK-WRITE-021)",
          "[copy]") {
	auto start_simple_copy = [](Connection &worker_con, const string &endpoint, const string &input_pq,
	                            const string &target_dir, const string &query_id) {
		string copy_plan;
		vector<LogicalType> copy_types;
		worker_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*worker_con.context);
			parser.ParseQuery("COPY (FROM read_parquet('" + input_pq + "')) TO '" + target_dir +
			                  "' (FORMAT parquet, PER_THREAD_OUTPUT)");
			Planner planner(*worker_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
			copy_types = phys->Root().types;
			copy_plan = EncodePlan(*worker_con.context, phys->Root());
		});

		StartQueryMessage start;
		start.query_id = query_id;
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 1024 * 1024;
		start.new_directory = target_dir;
		start.tasks.push_back(StageTask {0, copy_plan});
		Exchange ex0;
		ex0.id = 0;
		ex0.kind = ExchangeKind::GATHER;
		ex0.producers = {0};
		ex0.consumers = {1};
		ex0.types = copy_types;
		start.exchanges.push_back(std::move(ex0));

		auto client = make_uniq<SmallBufferClient>(Endpoint::Parse(endpoint));
		const auto start_buf = EncodeMessage(start);
		client->WriteFrame(MessageType::START_QUERY, start_buf->GetData(), start_buf->GetPosition());
		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		bool got_ready = false;
		while (client->TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		client->WriteFrame(MessageType::RUN_QUERY, nullptr, 0);
		bool got_end = false;
		bool got_finished = false;
		while (client->TryReadFrame(mtype, payload)) {
			REQUIRE(mtype != MessageType::QUERY_FAILED);
			if (mtype == MessageType::EXCHANGE_END) {
				got_end = true;
			} else if (mtype == MessageType::STAGE_FINISHED) {
				got_finished = true;
			}
			if (got_end && got_finished) {
				break;
			}
		}
		REQUIRE(got_end);
		REQUIRE(got_finished);
		return client;
	};

	SECTION("After STOP_QUERY(discard_files = false), ReadFrame OOM keeps committed files and sends no duplicate "
	        "QUERY_STOPPED") {
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");
		const auto input_pq = dir.Path("input.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + input_pq + "' (FORMAT parquet)");
		const auto target_dir = dir.Path("target");
		std::filesystem::create_directories(target_dir);

		auto client = start_simple_copy(worker_con, endpoint, input_pq, target_dir, "oom_after_stop_query");
		const auto committed_files = SortedFilesUnder(target_dir);
		REQUIRE(!committed_files.empty());

		const auto stop_buf = EncodeMessage(StopQueryMessage {/*discard_files=*/false});
		client->WriteFrame(MessageType::STOP_QUERY, stop_buf->GetData(), stop_buf->GetPosition());
		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		bool got_stopped = false;
		while (client->TryReadFrame(mtype, payload)) {
			REQUIRE(mtype != MessageType::QUERY_FAILED);
			if (mtype == MessageType::QUERY_STOPPED) {
				got_stopped = true;
				break;
			}
		}
		REQUIRE(got_stopped);

		Run(worker_con, "SET memory_limit = '100KB'");
		const vector<data_t> oversized_payload(200 * 1024, 0);
		(void)client->TryWriteFrame(MessageType::EXCHANGE_ROWS, oversized_payload.data(), oversized_payload.size());

		idx_t extra_stopped = 0;
		idx_t extra_failed = 0;
		while (client->TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::HEARTBEAT) {
				continue;
			}
			if (mtype == MessageType::QUERY_STOPPED) {
				extra_stopped++;
			} else if (mtype == MessageType::QUERY_FAILED) {
				extra_failed++;
			} else {
				FAIL("unexpected frame type after STOP_QUERY OOM: " << static_cast<uint16_t>(mtype));
			}
		}
		client->Close();
		client.reset();

		Run(worker_con, "SET memory_limit = '1GB'");
		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		CHECK(extra_stopped == 0);
		CHECK(extra_failed == 0);
		REQUIRE(SortedFilesUnder(target_dir) == committed_files);
	}

	SECTION("After STOP_QUERY(discard_files = false) with saturated outbox, ReadFrame OOM still flushes "
	        "QUERY_STOPPED") {
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		Run(worker_con, "SET threads = 1");
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

		std::promise<void> flood_queued_promise;
		auto flood_queued_future = flood_queued_promise.get_future();
		BeforeCopyOpenLatch flood_latch(&flood_queued_promise);
		ExtensionLoader loader(*worker_db.instance, "test_copy_stop_oom_flush");
		loader.RegisterFunction(ScalarFunction("test_signal_flood_queued", {LogicalType::BIGINT}, LogicalType::BIGINT,
		                                       BeforeCopyOpenLatch::Signal));

		const auto input_pq = dir.Path("input.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + input_pq + "' (FORMAT parquet)");
		const auto target_dir = dir.Path("target");
		std::filesystem::create_directories(target_dir);

		auto replace_single_scan = [](PhysicalOperator &root, PhysicalOperator &replacement) {
			idx_t replaced = 0;
			std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
				for (auto &child : op.children) {
					if (child.get().type == PhysicalOperatorType::TABLE_SCAN) {
						child = replacement;
						replaced++;
					} else {
						walk(child.get());
					}
				}
			};
			walk(root);
			REQUIRE(replaced == 1);
		};

		string copy_plan;
		string flood_plan;
		string latch_plan;
		vector<LogicalType> copy_types;
		vector<LogicalType> flood_types;
		vector<LogicalType> latch_types;
		Exchange ex0;
		Exchange ex1;
		Exchange ex2;
		Exchange ex3;
		ex3.id = 3;
		ex3.kind = ExchangeKind::GATHER;
		ex3.producers = {1};
		ex3.consumers = {0};
		ex3.types = {LogicalType::BIGINT};

		worker_con.context->RunFunctionInTransaction([&]() {
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("COPY (FROM read_parquet('" + input_pq + "')) TO '" + target_dir +
				                  "' (FORMAT parquet, PER_THREAD_OUTPUT)");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				copy_types = phys->Root().types;
				copy_plan = EncodePlan(*worker_con.context, phys->Root());
			}
			ex0.id = 0;
			ex0.kind = ExchangeKind::GATHER;
			ex0.producers = {0};
			ex0.consumers = {1};
			ex0.types = copy_types;
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("SELECT repeat('x', 4096) || '_' || (id + r)::VARCHAR AS pad "
				                  "FROM (SELECT id, unnest(range(8192)) AS r FROM range(1) t(id))");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex3, 1));
				flood_types = phys->Root().types;
				flood_plan = EncodePlan(*worker_con.context, phys->Root());
			}
			ex1.id = 1;
			ex1.kind = ExchangeKind::BROADCAST;
			ex1.producers = {0};
			ex1.consumers = {1, 0};
			ex1.types = flood_types;
			{
				Parser parser(*worker_con.context);
				parser.ParseQuery("SELECT test_signal_flood_queued(count(*)::BIGINT) AS cnt FROM range(1)");
				Planner planner(*worker_con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
				replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex1, 8192));
				latch_types = phys->Root().types;
				latch_plan = EncodePlan(*worker_con.context, phys->Root());
			}
			ex2.id = 2;
			ex2.kind = ExchangeKind::GATHER;
			ex2.producers = {0};
			ex2.consumers = {1};
			ex2.types = latch_types;
		});

		StartQueryMessage start;
		start.query_id = "oom_after_stop_query_saturated_outbox";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 64ULL * 1024ULL * 1024ULL;
		// Disable adaptive LZ4 so Stage 1's repetitive ~33 MiB flood saturates Link::outbox deterministically.
		start.exchange_compression = false;
		start.new_directory = target_dir;
		start.tasks.push_back(StageTask {0, copy_plan});
		start.tasks.push_back(StageTask {1, flood_plan});
		start.tasks.push_back(StageTask {2, latch_plan});
		start.exchanges.push_back(ex0);
		start.exchanges.push_back(ex1);
		start.exchanges.push_back(ex2);
		start.exchanges.push_back(ex3);

		SmallBufferClient client(Endpoint::Parse(endpoint));
		const auto start_buf = EncodeMessage(start);
		client.WriteFrame(MessageType::START_QUERY, start_buf->GetData(), start_buf->GetPosition());
		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		bool got_ready = false;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);

		bool got_copy_end = false;
		bool got_copy_finished = false;
		while (client.TryReadFrame(mtype, payload)) {
			REQUIRE(mtype != MessageType::QUERY_FAILED);
			if (mtype == MessageType::EXCHANGE_END) {
				got_copy_end = true;
			} else if (mtype == MessageType::STAGE_FINISHED) {
				got_copy_finished = true;
			}
			if (got_copy_end && got_copy_finished) {
				break;
			}
		}
		REQUIRE(got_copy_end);
		REQUIRE(got_copy_finished);
		const auto committed_files = SortedFilesUnder(target_dir);
		REQUIRE(!committed_files.empty());

		// Trigger Stage 1's ~33 MiB flood into Link::outbox while leaving SmallBufferClient unread.
		{
			DataChunk trigger_chunk;
			trigger_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
			trigger_chunk.data[0].Append(Value::BIGINT(1));
			trigger_chunk.CheckCardinality(1);
			const auto encoded =
			    ChunkCodec::Encode(3, trigger_chunk, /*compressed=*/false, Allocator::DefaultAllocator());
			REQUIRE(encoded.size() == 1);
			client.WriteFrame(MessageType::EXCHANGE_ROWS, encoded[0]->GetData(), encoded[0]->GetPosition());
			MemoryStream end_stream;
			end_stream.Write<uint32_t>(3);
			client.WriteFrame(MessageType::EXCHANGE_END, end_stream.GetData(), end_stream.GetPosition());
		}
		REQUIRE(flood_queued_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		flood_queued_future.get();

		// Lower memory_limit above the queued flood footprint, then pipeline STOP_QUERY(discard_files = false)
		// immediately followed by an oversized EXCHANGE_ROWS header without waiting for QUERY_STOPPED in between.
		Run(worker_con, "SET memory_limit = '128MB'");
		const auto stop_buf = EncodeMessage(StopQueryMessage {/*discard_files=*/false});
		client.WriteFrame(MessageType::STOP_QUERY, stop_buf->GetData(), stop_buf->GetPosition());
		client.WriteFrameHeader(MessageType::EXCHANGE_ROWS, 200ULL * 1024ULL * 1024ULL);

		// Wait until STOP_QUERY has marked the query stopped before draining the saturated socket, so ReadFrame's
		// OOM is already observed while QUERY_STOPPED is queued behind the unread flood in Link::outbox.
		const auto active_queries = [&]() {
			auto probe = TcpStream::Connect(Endpoint::Parse(endpoint), TransportSettings());
			probe->WriteFrame(static_cast<uint16_t>(MessageType::HELLO), nullptr, 0, Link::DEFAULT_TIMEOUT_MS);
			Frame reply_frame;
			REQUIRE(probe->ReadFrame(Allocator::DefaultAllocator(), reply_frame, Link::DEFAULT_TIMEOUT_MS));
			REQUIRE(static_cast<MessageType>(reply_frame.type) == MessageType::HELLO_REPLY);
			return DecodeMessage<HelloReply>(reply_frame.payload).active_queries;
		};
		WaitUntil([&]() { return active_queries() == 0; });

		idx_t stopped_count = 0;
		idx_t failed_count = 0;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::HEARTBEAT || mtype == MessageType::EXCHANGE_ROWS ||
			    mtype == MessageType::EXCHANGE_END || mtype == MessageType::STAGE_FINISHED) {
				continue;
			}
			if (mtype == MessageType::QUERY_STOPPED) {
				stopped_count++;
			} else if (mtype == MessageType::SESSION_END && stopped_count > 0) {
				continue;
			} else if (mtype == MessageType::QUERY_FAILED) {
				failed_count++;
			} else {
				FAIL("unexpected frame type after saturated STOP_QUERY OOM: " << static_cast<uint16_t>(mtype));
			}
		}
		client.Close();

		Run(worker_con, "SET memory_limit = '1GB'");
		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		REQUIRE(failed_count == 0);
		REQUIRE(stopped_count == 1);
		REQUIRE(SortedFilesUnder(target_dir) == committed_files);
	}

	SECTION("After EXCHANGE_END without STOP_QUERY, ReadFrame OOM preserves committed files") {
		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");
		const auto input_pq = dir.Path("input.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + input_pq + "' (FORMAT parquet)");
		const auto target_dir = dir.Path("target");
		std::filesystem::create_directories(target_dir);

		auto client = start_simple_copy(worker_con, endpoint, input_pq, target_dir, "oom_after_exchange_end");
		const auto committed_files = SortedFilesUnder(target_dir);
		REQUIRE(!committed_files.empty());

		Run(worker_con, "SET memory_limit = '100KB'");
		const vector<data_t> oversized_payload(200 * 1024, 0);
		client->WriteFrame(MessageType::EXCHANGE_ROWS, oversized_payload.data(), oversized_payload.size());

		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		idx_t failed_count = 0;
		string failed_message;
		idx_t stopped_count = 0;
		while (client->TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::HEARTBEAT) {
				continue;
			}
			if (mtype == MessageType::QUERY_FAILED) {
				failed_count++;
				failed_message = DecodeMessage<QueryFailedMessage>(payload).error.Message();
			} else if (mtype == MessageType::QUERY_STOPPED) {
				stopped_count++;
			} else {
				FAIL("unexpected frame type after EXCHANGE_END OOM: " << static_cast<uint16_t>(mtype));
			}
		}
		client->Close();
		client.reset();

		Run(worker_con, "SET memory_limit = '1GB'");
		REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
		REQUIRE(failed_count == 1);
		REQUIRE_THAT(failed_message, Catch::Matchers::Contains("Out of Memory"));
		REQUIRE(stopped_count == 1);
		REQUIRE(SortedFilesUnder(target_dir) == committed_files);
	}

	SECTION("Mid-COPY before EXCHANGE_END, ReadFrame OOM discards incomplete files while keeping worker active") {
		CopyFixture fixture;
		Connection observer(fixture.cluster.Instance(0));
		Connection worker1_con(fixture.cluster.Instance(1));
		Run(worker1_con, "SET threads = 1");

		auto state = make_shared_ptr<BlockingRemoveStorage::State>();
		UnblockGuard unblock(state);
		FileSystem::GetFileSystem(*fixture.cluster.Instance(1).instance)
		    .RegisterSubSystem(make_uniq<BlockingRemoveStorage>(fixture.Target(), state));
		std::filesystem::create_directories(fixture.Target());

		std::promise<void> second_chunk_promise;
		auto second_chunk_future = second_chunk_promise.get_future();
		SecondChunkLatch second_chunk_latch(&second_chunk_promise);
		ExtensionLoader loader(*fixture.cluster.Instance(1).instance, "test_copy_oom");
		loader.RegisterFunction(ScalarFunction("test_signal_second_chunk", {LogicalType::BIGINT}, LogicalType::BIGINT,
		                                       SecondChunkLatch::Signal));

		Exchange ex0;
		ex0.id = 0;
		ex0.kind = ExchangeKind::GATHER;
		ex0.producers = {1};
		ex0.consumers = {0};
		ex0.types = {LogicalType::BIGINT};

		string copy_plan;
		vector<LogicalType> copy_types;
		worker1_con.context->RunFunctionInTransaction([&]() {
			auto replace_single_scan = [](PhysicalOperator &root, PhysicalOperator &replacement) {
				idx_t replaced = 0;
				std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
					for (auto &child : op.children) {
						if (child.get().type == PhysicalOperatorType::TABLE_SCAN) {
							child = replacement;
							replaced++;
						} else {
							walk(child.get());
						}
					}
				};
				walk(root);
				REQUIRE(replaced == 1);
			};
			Parser parser(*worker1_con.context);
			parser.ParseQuery("COPY (SELECT test_signal_second_chunk(id) AS id FROM range(1) t(id)) TO '" +
			                  fixture.Target() + "' (FORMAT parquet, PER_THREAD_OUTPUT)");
			Planner planner(*worker1_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker1_con.context).Plan(std::move(planner.plan));
			replace_single_scan(phys->Root(), CreateExchangeSource(*phys, ex0, 2));
			copy_types = phys->Root().types;
			copy_plan = EncodePlan(*worker1_con.context, phys->Root());
		});

		StartQueryMessage start;
		start.query_id = "oom_mid_copy_discard";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {fixture.cluster.Endpoint(1)};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker1_con.context);
		start.exchange_credit_bytes = 1024 * 1024;
		start.new_directory = fixture.Target();
		start.tasks.push_back(StageTask {1, copy_plan});
		start.exchanges.push_back(ex0);
		Exchange ex1;
		ex1.id = 1;
		ex1.kind = ExchangeKind::GATHER;
		ex1.producers = {0};
		ex1.consumers = {1};
		ex1.types = copy_types;
		start.exchanges.push_back(std::move(ex1));

		SmallBufferClient client(Endpoint::Parse(fixture.cluster.Endpoint(1)));
		const auto start_buf = EncodeMessage(start);
		client.WriteFrame(MessageType::START_QUERY, start_buf->GetData(), start_buf->GetPosition());
		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		bool got_ready = false;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);

		auto send_row = [&](int64_t val) {
			DataChunk chunk;
			chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
			chunk.data[0].Append(Value::BIGINT(val));
			chunk.CheckCardinality(1);
			const auto encoded = ChunkCodec::Encode(0, chunk, /*compressed=*/false, Allocator::DefaultAllocator());
			REQUIRE(encoded.size() == 1);
			client.WriteFrame(MessageType::EXCHANGE_ROWS, encoded[0]->GetData(), encoded[0]->GetPosition());
		};
		send_row(1);
		bool got_file_created = false;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::QUERY_FAILED) {
				FAIL("unexpected QUERY_FAILED: " << DecodeMessage<QueryFailedMessage>(payload).error.Message());
			}
			REQUIRE(mtype != MessageType::EXCHANGE_END);
			if (mtype == MessageType::FILE_CREATED) {
				got_file_created = true;
				break;
			}
		}
		REQUIRE(got_file_created);
		REQUIRE(state->opened_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		// Send a second single-row chunk and wait for the projection to pull it, proving chunk 1 finished Sink() and
		// initialized COPY's output state before lowering memory_limit. Even if Stage 1 is still finishing chunk 2
		// when Stop() runs, WorkerQuery::Stop() fails exchanges before interrupting contexts so unwinding
		// ~ExchangeSourceLocalState() never emits a spurious EXCHANGE_CLOSE frame.
		send_row(2);
		REQUIRE(second_chunk_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		second_chunk_future.get();

		// Lower memory_limit above Stage 1's small pinned footprint, then stream a larger frame so incremental
		// ReadFrame buffer growth hits OOM and drains the payload cleanly.
		Run(worker1_con, "SET memory_limit = '8MB'");
		const vector<data_t> oversized_payload(12 * 1024 * 1024, 0);
		client.WriteFrame(MessageType::EXCHANGE_ROWS, oversized_payload.data(), oversized_payload.size());

		REQUIRE(state->removing_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		const string worker1_active =
		    "SELECT active_queries FROM duckskein_workers() WHERE endpoint = '" + fixture.cluster.Endpoint(1) + "'";
		const auto active_during_discard = GetText(observer, worker1_active);
		state->Unblock();
		REQUIRE(active_during_discard == "1");

		idx_t failed_count = 0;
		string failed_message;
		idx_t stopped_count = 0;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::HEARTBEAT) {
				continue;
			}
			if (mtype == MessageType::QUERY_FAILED) {
				failed_count++;
				failed_message = DecodeMessage<QueryFailedMessage>(payload).error.Message();
			} else if (mtype == MessageType::QUERY_STOPPED) {
				stopped_count++;
			} else {
				FAIL("unexpected frame type on mid-COPY OOM: " << static_cast<uint16_t>(mtype));
			}
		}
		client.Close();

		Run(worker1_con, "SET memory_limit = '1GB'");
		WaitForNoActiveQueries(observer);
		REQUIRE(failed_count == 1);
		REQUIRE_THAT(failed_message, Catch::Matchers::Contains("Out of Memory"));
		REQUIRE(stopped_count == 1);
		REQUIRE(fixture.Files(fixture.Target()).empty());
		REQUIRE(!std::filesystem::exists(fixture.Target()));
	}
}

TEST_CASE("ExchangeOutput::Finish is atomic with Cancel for remote EXCHANGE_END delivery (DSK-WRITE-021)", "[copy]") {
	auto &allocator = Allocator::DefaultAllocator();

	SECTION("Cancel before Finish suppresses EXCHANGE_END and keeps HasWrittenEndTo false") {
		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
		auto server = listener.Accept();
		REQUIRE(server != nullptr);

		auto link = make_shared_ptr<Link>(allocator, Link::DEFAULT_TIMEOUT_MS);
		std::thread runner([&]() {
			try {
				link->Run(std::move(client), [](MessageType, AllocatedData) {});
			} catch (const std::exception &) {
			}
		});

		vector<ExchangeOutput::Consumer> consumers;
		ExchangeOutput::Consumer remote;
		remote.link = link;
		consumers.push_back(std::move(remote));
		ExchangeOutput output(7, std::move(consumers), 1024 * 1024, allocator);

		output.Cancel();
		output.Finish();
		link->Flush();
		link->CloseAndWait();
		runner.join();

		idx_t end_frames = 0;
		Frame frame;
		while (server->ReadFrame(allocator, frame, Link::DEFAULT_TIMEOUT_MS)) {
			if (static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_END) {
				end_frames++;
			}
		}
		REQUIRE(end_frames == 0);
		REQUIRE_FALSE(output.HasFinished());
		REQUIRE_FALSE(output.HasWrittenEndTo(*link));
	}

	SECTION("Cancel during local-consumer Finish suppresses remote EXCHANGE_END in either consumer order") {
		const bool link_first = GENERATE(false, true);
		CAPTURE(link_first);

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
		auto server = listener.Accept();
		REQUIRE(server != nullptr);

		auto link = make_shared_ptr<Link>(allocator, Link::DEFAULT_TIMEOUT_MS);
		std::thread runner([&]() {
			try {
				link->Run(std::move(client), [](MessageType, AllocatedData) {});
			} catch (const std::exception &) {
			}
		});

		vector<ExchangeInput::Producer> producers;
		producers.push_back({[](idx_t) {},
		                     []() {
		                     }});
		auto local_input = make_shared_ptr<UnorderedExchangeInput>(std::move(producers), 1024 * 1024);

		vector<ExchangeOutput::Consumer> consumers;
		ExchangeOutput::Consumer remote;
		remote.link = link;
		ExchangeOutput::Consumer local;
		local.input = local_input;
		local.producer = 0;
		if (link_first) {
			consumers.push_back(std::move(remote));
			consumers.push_back(std::move(local));
		} else {
			consumers.push_back(std::move(local));
			consumers.push_back(std::move(remote));
		}
		auto output = make_shared_ptr<ExchangeOutput>(7, std::move(consumers), 1024 * 1024, allocator);

		// Park a reader on local_input whose wake callback cancels `output` synchronously inside local_input->Finish().
		auto cancel_task = make_shared_ptr<CallbackTask>([&]() { output->Cancel(); });
		ExchangeReader reader;
		ExchangeRows rows;
		REQUIRE(local_input->Pop(reader, rows, InterruptState(weak_ptr<Task>(cancel_task))) ==
		        ExchangePopResult::BLOCKED);

		output->Finish();
		link->Flush();
		link->CloseAndWait();
		runner.join();

		idx_t end_frames = 0;
		Frame frame;
		while (server->ReadFrame(allocator, frame, Link::DEFAULT_TIMEOUT_MS)) {
			if (static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_END) {
				end_frames++;
			}
		}
		REQUIRE(end_frames == 0);
		REQUIRE_FALSE(output->HasFinished());
		REQUIRE_FALSE(output->HasWrittenEndTo(*link));
	}

	SECTION("Cancel immediately after Finish preserves HasWrittenEndTo on an open Link and stays false on a closed "
	        "Link") {
		{
			auto closed_link = make_shared_ptr<Link>(allocator, Link::DEFAULT_TIMEOUT_MS);
			closed_link->Close();
			vector<ExchangeOutput::Consumer> consumers;
			ExchangeOutput::Consumer remote;
			remote.link = closed_link;
			consumers.push_back(std::move(remote));
			ExchangeOutput output(7, std::move(consumers), 1024 * 1024, allocator);
			output.Finish();
			REQUIRE_FALSE(output.HasFinished());
			REQUIRE_FALSE(output.HasWrittenEndTo(*closed_link));
		}

		TcpListener listener(Endpoint::Parse("127.0.0.1:0"), TransportSettings());
		auto client = TcpStream::Connect(listener.BoundEndpoint(), TransportSettings());
		auto server = listener.Accept();
		REQUIRE(server != nullptr);

		auto link = make_shared_ptr<Link>(allocator, Link::DEFAULT_TIMEOUT_MS);
		std::thread runner([&]() {
			try {
				link->Run(std::move(client), [](MessageType, AllocatedData) {});
			} catch (const std::exception &) {
			}
		});

		vector<ExchangeOutput::Consumer> consumers;
		ExchangeOutput::Consumer remote;
		remote.link = link;
		consumers.push_back(std::move(remote));
		ExchangeOutput output(7, std::move(consumers), 1024 * 1024, allocator);

		std::promise<void> peer_cancelled;
		auto peer_cancelled_future = peer_cancelled.get_future();
		std::atomic<idx_t> end_frames {0};
		std::thread peer_reader([&]() {
			Frame frame;
			while (server->ReadFrame(allocator, frame, Link::DEFAULT_TIMEOUT_MS)) {
				if (static_cast<MessageType>(frame.type) == MessageType::EXCHANGE_END) {
					end_frames++;
					output.Cancel();
					peer_cancelled.set_value();
				}
			}
		});

		output.Finish();
		REQUIRE(peer_cancelled_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
		peer_cancelled_future.get();
		link->Flush();
		link->CloseAndWait();
		runner.join();
		peer_reader.join();

		REQUIRE(end_frames.load() == 1);
		REQUIRE(output.HasFinished());
		REQUIRE(output.HasWrittenEndTo(*link));
	}

	SECTION("Worker preserves committed COPY files when Coordinator disconnects or OOMs immediately on EXCHANGE_END") {
		const bool trigger_oom = GENERATE(false, true);
		CAPTURE(trigger_oom);

		TestDirectory dir;
		DuckDB worker_db(nullptr);
		worker_db.LoadStaticExtension<DuckskeinExtension>();
		Connection worker_con(worker_db);
		const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");
		const auto input_pq = dir.Path("input.parquet");
		Run(worker_con, "COPY (SELECT range::BIGINT AS id FROM range(5)) TO '" + input_pq + "' (FORMAT parquet)");
		const auto target_dir = dir.Path("target");
		std::filesystem::create_directories(target_dir);

		string copy_plan;
		vector<LogicalType> copy_types;
		worker_con.context->RunFunctionInTransaction([&]() {
			Parser parser(*worker_con.context);
			parser.ParseQuery("COPY (FROM read_parquet('" + input_pq + "')) TO '" + target_dir +
			                  "' (FORMAT parquet, PER_THREAD_OUTPUT)");
			Planner planner(*worker_con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
			copy_types = phys->Root().types;
			copy_plan = EncodePlan(*worker_con.context, phys->Root());
		});

		StartQueryMessage start;
		start.query_id = trigger_oom ? "oom_immediately_on_exchange_end" : "disconnect_immediately_on_exchange_end";
		start.build_id = LocalBuildId();
		start.position = 0;
		start.workers = {endpoint};
		start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
		start.exchange_credit_bytes = 1024 * 1024;
		start.new_directory = target_dir;
		start.tasks.push_back(StageTask {0, copy_plan});
		Exchange ex0;
		ex0.id = 0;
		ex0.kind = ExchangeKind::GATHER;
		ex0.producers = {0};
		ex0.consumers = {1};
		ex0.types = copy_types;
		start.exchanges.push_back(std::move(ex0));

		SmallBufferClient client(Endpoint::Parse(endpoint));
		const auto start_buf = EncodeMessage(start);
		client.WriteFrame(MessageType::START_QUERY, start_buf->GetData(), start_buf->GetPosition());
		MessageType mtype = MessageType::HEARTBEAT;
		AllocatedData payload;
		bool got_ready = false;
		while (client.TryReadFrame(mtype, payload)) {
			if (mtype == MessageType::QUERY_READY) {
				got_ready = true;
				break;
			}
		}
		REQUIRE(got_ready);
		client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);

		// Stop as soon as EXCHANGE_END arrives without waiting for STAGE_FINISHED.
		bool got_end = false;
		while (client.TryReadFrame(mtype, payload)) {
			REQUIRE(mtype != MessageType::QUERY_FAILED);
			if (mtype == MessageType::EXCHANGE_END) {
				got_end = true;
				break;
			}
		}
		REQUIRE(got_end);
		const auto committed_files = SortedFilesUnder(target_dir);
		REQUIRE(!committed_files.empty());

		if (!trigger_oom) {
			client.Close();
			REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
			REQUIRE(SortedFilesUnder(target_dir) == committed_files);
		} else {
			Run(worker_con, "SET memory_limit = '100KB'");
			// Stream real payload bytes so incremental read-buffer growth exceeds memory_limit and drains cleanly.
			vector<data_t> oversized(200 * 1024, 0);
			client.WriteFrame(MessageType::EXCHANGE_ROWS, oversized.data(), oversized.size());

			idx_t failed_count = 0;
			string failed_message;
			idx_t stopped_count = 0;
			while (client.TryReadFrame(mtype, payload)) {
				if (mtype == MessageType::HEARTBEAT || mtype == MessageType::STAGE_FINISHED) {
					continue;
				}
				if (mtype == MessageType::QUERY_FAILED) {
					failed_count++;
					failed_message = DecodeMessage<QueryFailedMessage>(payload).error.Message();
				} else if (mtype == MessageType::QUERY_STOPPED) {
					stopped_count++;
				} else {
					FAIL("unexpected frame type on immediate EXCHANGE_END OOM: " << static_cast<uint16_t>(mtype));
				}
			}
			client.Close();

			Run(worker_con, "SET memory_limit = '1GB'");
			REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
			REQUIRE(failed_count == 1);
			REQUIRE_THAT(failed_message, Catch::Matchers::Contains("Out of Memory"));
			REQUIRE(stopped_count == 1);
			REQUIRE(SortedFilesUnder(target_dir) == committed_files);
		}
	}
}

TEST_CASE("WorkerQuery::Stop fails exchanges before interrupting contexts so unwinding never sends EXCHANGE_CLOSE "
          "(DSK-WRITE-021)",
          "[copy]") {
	DuckDB worker_db(nullptr);
	worker_db.LoadStaticExtension<DuckskeinExtension>();
	Connection worker_con(worker_db);
	Run(worker_con, "SET threads = 1");
	const auto endpoint = GetText(worker_con, "CALL duckskein_start_worker('127.0.0.1:0')");

	// Place the stage's ExchangeSource at the tail of many ExchangeInputs so an unfixed Stop() that interrupts contexts
	// before failing exchanges leaves the source's ExchangeInput without an error when ~ExchangeSourceLocalState runs.
	constexpr uint32_t INPUT_EXCHANGE_ID = 63;
	constexpr uint32_t OUTPUT_STAGE_ID = 64;

	std::promise<void> entered_promise;
	auto entered_future = entered_promise.get_future();
	WaitInterruptLatch latch(&entered_promise, INPUT_EXCHANGE_ID);
	ExtensionLoader loader(*worker_db.instance, "test_stop_unwind_no_exchange_close");
	loader.RegisterFunction(ScalarFunction("test_wait_interrupt", {LogicalType::BIGINT}, LogicalType::BIGINT,
	                                       WaitInterruptLatch::WaitForInterrupt));

	StartQueryMessage start;
	start.query_id = "stop_fails_exchanges_before_interrupt";
	start.build_id = LocalBuildId();
	start.position = 0;
	start.workers = {endpoint};
	start.session = SessionSemanticsManifest::CaptureFromContext(*worker_con.context);
	start.exchange_credit_bytes = 1024 * 1024;
	for (uint32_t i = 0; i <= INPUT_EXCHANGE_ID; i++) {
		Exchange ex;
		ex.id = i;
		ex.kind = ExchangeKind::GATHER;
		ex.producers = {1};
		ex.consumers = {0};
		ex.types = {LogicalType::BIGINT};
		start.exchanges.push_back(std::move(ex));
	}

	string stage_plan;
	vector<LogicalType> stage_types;
	worker_con.context->RunFunctionInTransaction([&]() {
		auto replace_single_scan = [](PhysicalOperator &root, PhysicalOperator &replacement) {
			idx_t replaced = 0;
			std::function<void(PhysicalOperator &)> walk = [&](PhysicalOperator &op) {
				for (auto &child : op.children) {
					if (child.get().type == PhysicalOperatorType::TABLE_SCAN) {
						child = replacement;
						replaced++;
					} else {
						walk(child.get());
					}
				}
			};
			walk(root);
			REQUIRE(replaced == 1);
		};
		Parser parser(*worker_con.context);
		parser.ParseQuery("SELECT test_wait_interrupt(id) AS id FROM range(1) t(id)");
		Planner planner(*worker_con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		auto phys = PhysicalPlanGenerator(*worker_con.context).Plan(std::move(planner.plan));
		replace_single_scan(phys->Root(), CreateExchangeSource(*phys, start.exchanges[INPUT_EXCHANGE_ID], 1));
		stage_types = phys->Root().types;
		stage_plan = EncodePlan(*worker_con.context, phys->Root());
	});

	Exchange out_ex;
	out_ex.id = OUTPUT_STAGE_ID;
	out_ex.kind = ExchangeKind::GATHER;
	out_ex.producers = {0};
	out_ex.consumers = {1};
	out_ex.types = stage_types;
	start.exchanges.push_back(std::move(out_ex));
	start.tasks.push_back(StageTask {OUTPUT_STAGE_ID, stage_plan});

	SmallBufferClient client(Endpoint::Parse(endpoint));
	const auto start_buf = EncodeMessage(start);
	client.WriteFrame(MessageType::START_QUERY, start_buf->GetData(), start_buf->GetPosition());
	MessageType mtype = MessageType::HEARTBEAT;
	AllocatedData payload;
	bool got_ready = false;
	while (client.TryReadFrame(mtype, payload)) {
		if (mtype == MessageType::QUERY_READY) {
			got_ready = true;
			break;
		}
	}
	REQUIRE(got_ready);
	client.WriteFrame(MessageType::RUN_QUERY, nullptr, 0);

	// Push one row without EXCHANGE_END so ExchangeSourceLocalState has !reader.finished when interrupted.
	{
		DataChunk chunk;
		chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::BIGINT});
		chunk.data[0].Append(Value::BIGINT(1));
		chunk.CheckCardinality(1);
		const auto encoded =
		    ChunkCodec::Encode(INPUT_EXCHANGE_ID, chunk, /*compressed=*/false, Allocator::DefaultAllocator());
		REQUIRE(encoded.size() == 1);
		client.WriteFrame(MessageType::EXCHANGE_ROWS, encoded[0]->GetData(), encoded[0]->GetPosition());
	}

	REQUIRE(entered_future.wait_for(std::chrono::seconds(30)) == std::future_status::ready);
	entered_future.get();

	const auto stop_buf = EncodeMessage(StopQueryMessage {/*discard_files=*/false});
	client.WriteFrame(MessageType::STOP_QUERY, stop_buf->GetData(), stop_buf->GetPosition());

	idx_t close_count = 0;
	idx_t stopped_count = 0;
	while (client.TryReadFrame(mtype, payload)) {
		if (mtype == MessageType::HEARTBEAT) {
			continue;
		}
		if (mtype == MessageType::EXCHANGE_CLOSE) {
			close_count++;
		} else if (mtype == MessageType::QUERY_STOPPED) {
			stopped_count++;
			break;
		} else {
			FAIL("unexpected frame type during STOP_QUERY unwind: " << static_cast<uint16_t>(mtype));
		}
	}
	client.Close();

	REQUIRE(GetText(worker_con, "CALL duckskein_stop_worker(5000)") == "true");
	REQUIRE(close_count == 0);
	REQUIRE(stopped_count == 1);
}
