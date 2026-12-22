#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckdb/transaction/transaction_manager.hpp"
#include "duckskein/execution/distributed_executor.hpp"
#include "duckskein/execution/exchange_hub.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "duckskein/network/worker_rpc.hpp"
#include "duckskein/provider/parallel_writer.hpp"
#include "duckskein/provider/write_coordinator.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <set>
#include <signal.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

void EnsureSigpipeIgnored() {
	static std::once_flag sigpipe_once;
	std::call_once(sigpipe_once, []() { std::signal(SIGPIPE, SIG_IGN); });
}

string EscapeSqlLiteral(const string &raw) {
	string escaped;
	escaped.reserve(raw.size() + 8);
	for (char ch : raw) {
		if (ch == '\'') {
			escaped += "''";
		} else {
			escaped.push_back(ch);
		}
	}
	return escaped;
}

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

template <class FN>
void ExpectThrowsContaining(FN &&fn, const string &expected_substr) {
	bool threw = false;
	try {
		fn();
	} catch (const std::exception &ex) {
		threw = true;
		const string msg = ex.what();
		INFO("Actual exception: " << msg);
		INFO("Expected substring: " << expected_substr);
		REQUIRE(msg.find(expected_substr) != string::npos);
	}
	REQUIRE(threw);
}

struct ScopedTempDir {
	std::filesystem::path dir;

	explicit ScopedTempDir(const string &prefix) {
		static std::atomic<uint64_t> seq {0};
		const uint64_t id = seq.fetch_add(1) + 1;
		dir = std::filesystem::temp_directory_path() /
		      (prefix + "_" + std::to_string(static_cast<long>(::getpid())) + "_" + std::to_string(id));
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
		std::filesystem::create_directories(dir);
	}

	~ScopedTempDir() {
		std::error_code ec;
		std::filesystem::remove_all(dir, ec);
	}

	ScopedTempDir(const ScopedTempDir &) = delete;
	ScopedTempDir &operator=(const ScopedTempDir &) = delete;
};

struct ScopedFd {
	int fd = -1;

	ScopedFd() = default;
	explicit ScopedFd(int fd_p) : fd(fd_p) {
	}
	~ScopedFd() {
		Reset();
	}
	ScopedFd(ScopedFd &&other) noexcept : fd(other.fd) {
		other.fd = -1;
	}
	ScopedFd &operator=(ScopedFd &&other) noexcept {
		if (this != &other) {
			Reset();
			fd = other.fd;
			other.fd = -1;
		}
		return *this;
	}
	ScopedFd(const ScopedFd &) = delete;
	ScopedFd &operator=(const ScopedFd &) = delete;

	void Reset(int new_fd = -1) {
		if (fd >= 0) {
			::close(fd);
		}
		fd = new_fd;
	}
};

vector<uint16_t> PickFreeLoopbackPorts(size_t count) {
	vector<ScopedFd> sockets;
	sockets.reserve(count);
	vector<uint16_t> ports;
	ports.reserve(count);
	std::set<uint16_t> seen;

	for (size_t i = 0; i < count; i++) {
		ScopedFd sock(::socket(AF_INET, SOCK_STREAM, 0));
		REQUIRE(sock.fd >= 0);

		struct sockaddr_in addr;
		std::memset(&addr, 0, sizeof(addr));
		addr.sin_family = AF_INET;
		addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
		addr.sin_port = htons(0);

		REQUIRE(::bind(sock.fd, reinterpret_cast<const struct sockaddr *>(&addr), sizeof(addr)) == 0);
		socklen_t addr_len = sizeof(addr);
		REQUIRE(::getsockname(sock.fd, reinterpret_cast<struct sockaddr *>(&addr), &addr_len) == 0);

		const uint16_t port = ntohs(addr.sin_port);
		REQUIRE(port != 0);
		REQUIRE(seen.insert(port).second);
		ports.push_back(port);
		sockets.push_back(std::move(sock));
	}
	return ports;
}

std::filesystem::path GetCurrentExecutableDir() {
#ifdef __APPLE__
	uint32_t size = 0;
	(void)_NSGetExecutablePath(nullptr, &size);
	if (size > 0) {
		std::string buf(size, '\0');
		if (_NSGetExecutablePath(buf.data(), &size) == 0) {
			std::error_code ec;
			auto resolved = std::filesystem::weakly_canonical(std::filesystem::path(buf.c_str()), ec);
			return ec ? std::filesystem::path(buf.c_str()).parent_path() : resolved.parent_path();
		}
	}
#elif defined(__linux__)
	char buf[4096];
	const ssize_t len = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
	if (len > 0) {
		buf[len] = '\0';
		return std::filesystem::path(buf).parent_path();
	}
#endif
	return std::filesystem::current_path();
}

std::filesystem::path FindWorkerBinaryPath() {
	vector<std::filesystem::path> candidates;
#ifdef DUCKSKEIN_WORKER_BIN_PATH
	candidates.emplace_back(DUCKSKEIN_WORKER_BIN_PATH);
#endif
	const auto exe_dir = GetCurrentExecutableDir();
	candidates.push_back(exe_dir / "duckskein_worker");
	candidates.push_back(exe_dir.parent_path() / "duckskein_worker");
	candidates.push_back(std::filesystem::current_path() / "duckskein_worker");

	for (const auto &candidate : candidates) {
		std::error_code ec;
		if (!candidate.empty() && std::filesystem::is_regular_file(candidate, ec) &&
		    ::access(candidate.c_str(), X_OK) == 0) {
			return candidate;
		}
	}

	std::ostringstream msg;
	msg << "Could not locate executable duckskein_worker binary. Checked:";
	for (const auto &c : candidates) {
		msg << " '" << c.string() << "'";
	}
	FAIL(msg.str());
	return {};
}

bool SetFdFlags(int fd, bool cloexec, bool non_blocking) {
	if (cloexec) {
		const int flags = ::fcntl(fd, F_GETFD);
		if (flags < 0 || ::fcntl(fd, F_SETFD, flags | FD_CLOEXEC) < 0) {
			return false;
		}
	}
	if (non_blocking) {
		const int flags = ::fcntl(fd, F_GETFL);
		if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
			return false;
		}
	}
	return true;
}

// Owns one real OS child process running `duckskein_worker`, synchronizing startup and teardown via poll() (zero
// sleep).
class ScopedWorkerProcess {
public:
	explicit ScopedWorkerProcess(const string &endpoint, uint64_t threads = 2) {
		EnsureSigpipeIgnored();
		const auto worker_bin = FindWorkerBinaryPath();
		const string worker_bin_str = worker_bin.string();

		vector<string> args;
		args.push_back(worker_bin_str);
		args.push_back("--endpoint");
		args.push_back(endpoint);
		if (threads > 0) {
			args.push_back("--threads");
			args.push_back(std::to_string(threads));
		}

		vector<char *> argv_ptrs;
		argv_ptrs.reserve(args.size() + 1);
		for (auto &arg : args) {
			argv_ptrs.push_back(arg.data());
		}
		argv_ptrs.push_back(nullptr);

		int stdin_pipe[2] = {-1, -1};
		int stdout_pipe[2] = {-1, -1};
		int stderr_pipe[2] = {-1, -1};
		REQUIRE(::pipe(stdin_pipe) == 0);
		if (::pipe(stdout_pipe) != 0) {
			::close(stdin_pipe[0]);
			::close(stdin_pipe[1]);
			FAIL("pipe(stdout) failed: " << std::strerror(errno));
		}
		if (::pipe(stderr_pipe) != 0) {
			::close(stdin_pipe[0]);
			::close(stdin_pipe[1]);
			::close(stdout_pipe[0]);
			::close(stdout_pipe[1]);
			FAIL("pipe(stderr) failed: " << std::strerror(errno));
		}

		for (int fd : {stdin_pipe[0], stdin_pipe[1], stdout_pipe[0], stdout_pipe[1], stderr_pipe[0], stderr_pipe[1]}) {
			REQUIRE(SetFdFlags(fd, /*cloexec=*/true, /*non_blocking=*/false));
		}

		const pid_t pid = ::fork();
		if (pid < 0) {
			for (int fd :
			     {stdin_pipe[0], stdin_pipe[1], stdout_pipe[0], stdout_pipe[1], stderr_pipe[0], stderr_pipe[1]}) {
				::close(fd);
			}
			FAIL("fork() failed: " << std::strerror(errno));
		}

		if (pid == 0) {
			if (::dup2(stdin_pipe[0], STDIN_FILENO) < 0 || ::dup2(stdout_pipe[1], STDOUT_FILENO) < 0 ||
			    ::dup2(stderr_pipe[1], STDERR_FILENO) < 0) {
				::_exit(126);
			}
			::close(stdin_pipe[0]);
			::close(stdin_pipe[1]);
			::close(stdout_pipe[0]);
			::close(stdout_pipe[1]);
			::close(stderr_pipe[0]);
			::close(stderr_pipe[1]);

			::execv(worker_bin_str.c_str(), argv_ptrs.data());
			const char msg[] = "execv(duckskein_worker) failed\n";
			const ssize_t ignored = ::write(STDERR_FILENO, msg, sizeof(msg) - 1);
			(void)ignored;
			::_exit(127);
		}

		::close(stdin_pipe[0]);
		::close(stdout_pipe[1]);
		::close(stderr_pipe[1]);

		child_pid = pid;
		stdin_write_fd = stdin_pipe[1];
		stdout_read_fd = stdout_pipe[0];
		stderr_read_fd = stderr_pipe[0];

		REQUIRE(SetFdFlags(stdout_read_fd, /*cloexec=*/true, /*non_blocking=*/true));
		REQUIRE(SetFdFlags(stderr_read_fd, /*cloexec=*/true, /*non_blocking=*/true));

		WaitForReadyLine(endpoint, 15000);
	}

	~ScopedWorkerProcess() {
		Stop();
	}

	ScopedWorkerProcess(const ScopedWorkerProcess &) = delete;
	ScopedWorkerProcess &operator=(const ScopedWorkerProcess &) = delete;

	const string &BoundEndpoint() const {
		return bound_endpoint;
	}

	void Stop() {
		if (stdin_write_fd >= 0) {
			::close(stdin_write_fd);
			stdin_write_fd = -1;
		}
		if (child_pid < 0) {
			CloseReadPipes();
			return;
		}

		if (!WaitForPipesEof(10000)) {
			(void)::kill(child_pid, SIGTERM);
			if (!WaitForPipesEof(3000)) {
				(void)::kill(child_pid, SIGKILL);
			}
		}

		int status = 0;
		while (::waitpid(child_pid, &status, 0) < 0) {
			if (errno == EINTR) {
				continue;
			}
			break;
		}
		child_pid = -1;
		CloseReadPipes();
	}

private:
	void CloseReadPipes() {
		if (stdout_read_fd >= 0) {
			::close(stdout_read_fd);
			stdout_read_fd = -1;
		}
		if (stderr_read_fd >= 0) {
			::close(stderr_read_fd);
			stderr_read_fd = -1;
		}
	}

	bool DrainFdInto(int fd, string &buffer) {
		char tmp[1024];
		while (true) {
			const ssize_t n = ::read(fd, tmp, sizeof(tmp));
			if (n > 0) {
				buffer.append(tmp, static_cast<size_t>(n));
				continue;
			}
			if (n == 0) {
				return true;
			}
			if (errno == EINTR) {
				continue;
			}
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				return false;
			}
			return true;
		}
	}

	bool WaitForPipesEof(int timeout_ms) {
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		bool stdout_eof = (stdout_read_fd < 0);
		bool stderr_eof = (stderr_read_fd < 0);

		while (!stdout_eof || !stderr_eof) {
			struct pollfd fds[2];
			nfds_t nfds = 0;
			int stdout_idx = -1;
			int stderr_idx = -1;
			if (!stdout_eof) {
				stdout_idx = static_cast<int>(nfds);
				fds[nfds].fd = stdout_read_fd;
				fds[nfds].events = POLLIN;
				fds[nfds].revents = 0;
				nfds++;
			}
			if (!stderr_eof) {
				stderr_idx = static_cast<int>(nfds);
				fds[nfds].fd = stderr_read_fd;
				fds[nfds].events = POLLIN;
				fds[nfds].revents = 0;
				nfds++;
			}
			const auto now = std::chrono::steady_clock::now();
			if (now >= deadline) {
				return false;
			}
			const auto rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
			const int poll_timeout = static_cast<int>(std::max<int64_t>(1, rem_ms));

			const int rc = ::poll(fds, nfds, poll_timeout);
			if (rc < 0) {
				if (errno == EINTR) {
					continue;
				}
				return false;
			}
			if (rc == 0) {
				return false;
			}
			if (stdout_idx >= 0 && (fds[stdout_idx].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
				if (DrainFdInto(stdout_read_fd, stdout_accum) ||
				    (fds[stdout_idx].revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
					stdout_eof = true;
				}
			}
			if (stderr_idx >= 0 && (fds[stderr_idx].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
				if (DrainFdInto(stderr_read_fd, stderr_accum) ||
				    (fds[stderr_idx].revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
					stderr_eof = true;
				}
			}
		}
		return true;
	}

	void WaitForReadyLine(const string &requested_endpoint, int timeout_ms) {
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		size_t parsed_offset = 0;
		bool stdout_eof = false;
		bool stderr_eof = false;

		while (true) {
			while (true) {
				const size_t nl = stdout_accum.find('\n', parsed_offset);
				if (nl == string::npos) {
					break;
				}
				string line = stdout_accum.substr(parsed_offset, nl - parsed_offset);
				parsed_offset = nl + 1;
				if (!line.empty() && line.back() == '\r') {
					line.pop_back();
				}
				if (line.rfind("READY ", 0) == 0) {
					bound_endpoint = line.substr(6);
					REQUIRE(!bound_endpoint.empty());
					return;
				}
			}

			if (stdout_eof) {
				if (!stderr_eof && stderr_read_fd >= 0) {
					(void)WaitForPipesEof(500);
				}
				Stop();
				FAIL("duckskein_worker for '" << requested_endpoint << "' exited before READY.\nstdout:\n"
				                              << stdout_accum << "\nstderr:\n"
				                              << stderr_accum);
			}

			const auto now = std::chrono::steady_clock::now();
			if (now >= deadline) {
				Stop();
				FAIL("Timed out waiting for READY from duckskein_worker on '" << requested_endpoint << "'.\nstdout:\n"
				                                                              << stdout_accum << "\nstderr:\n"
				                                                              << stderr_accum);
			}
			const auto rem_ms = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
			const int poll_timeout = static_cast<int>(std::max<int64_t>(1, rem_ms));

			struct pollfd fds[2];
			nfds_t nfds = 0;
			const int stdout_idx = static_cast<int>(nfds);
			fds[nfds].fd = stdout_read_fd;
			fds[nfds].events = POLLIN;
			fds[nfds].revents = 0;
			nfds++;

			int stderr_idx = -1;
			if (!stderr_eof && stderr_read_fd >= 0) {
				stderr_idx = static_cast<int>(nfds);
				fds[nfds].fd = stderr_read_fd;
				fds[nfds].events = POLLIN;
				fds[nfds].revents = 0;
				nfds++;
			}

			const int rc = ::poll(fds, nfds, poll_timeout);
			if (rc < 0) {
				if (errno == EINTR) {
					continue;
				}
				Stop();
				FAIL("poll() failed while waiting for duckskein_worker READY: " << std::strerror(errno));
			}
			if (rc == 0) {
				continue;
			}
			if ((fds[stdout_idx].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
				if (DrainFdInto(stdout_read_fd, stdout_accum) ||
				    (fds[stdout_idx].revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
					stdout_eof = true;
				}
			}
			if (stderr_idx >= 0 && (fds[stderr_idx].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
				if (DrainFdInto(stderr_read_fd, stderr_accum) ||
				    (fds[stderr_idx].revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
					stderr_eof = true;
				}
			}
		}
	}

	pid_t child_pid = -1;
	int stdin_write_fd = -1;
	int stdout_read_fd = -1;
	int stderr_read_fd = -1;
	string bound_endpoint;
	string stdout_accum;
	string stderr_accum;
};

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

// A distributed plan reads the start time of the transaction that it runs in.
ParallelWriteCommitResult ExecuteWritePlan(Connection &con, const DistributedQueryPlan &plan,
                                           shared_ptr<ParallelWriteCommitAdapter> adapter = nullptr,
                                           uint64_t *bytes_exchanged = nullptr,
                                           uint64_t *optimizer_invocations = nullptr) {
	ParallelWriteCommitResult result;
	con.context->RunFunctionInTransaction([&]() {
		result = DistributedQueryCoordinator::ExecuteParallelWritePlan(*con.context, plan, std::move(adapter),
		                                                               bytes_exchanged, optimizer_invocations);
	});
	return result;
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

Value Cell(QueryResult &res, idx_t col, idx_t row) {
	return res.Collection().GetValue(col, row);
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

void AssertResultsBitExact(QueryResult &expected, QueryResult &actual, const string &label) {
	INFO("Query comparison: " << label);
	REQUIRE(actual.ColumnCount() == expected.ColumnCount());
	auto exp_rows = MaterializeRows(expected);
	auto act_rows = MaterializeRows(actual);
	REQUIRE(act_rows.size() == exp_rows.size());
	for (idx_t r = 0; r < exp_rows.size(); r++) {
		for (idx_t c = 0; c < exp_rows[r].size(); c++) {
			INFO("Row " << r << " Col " << c << " expected=" << exp_rows[r][c].ToString()
			            << " actual=" << act_rows[r][c].ToString());
			REQUIRE(act_rows[r][c].IsNull() == exp_rows[r][c].IsNull());
			REQUIRE(ValueOperations::NotDistinctFrom(exp_rows[r][c], act_rows[r][c]));
		}
	}
}

idx_t CountParquetFilesTopLevel(const std::filesystem::path &dir) {
	std::error_code ec;
	if (!std::filesystem::exists(dir, ec)) {
		return 0;
	}
	idx_t count = 0;
	for (const auto &entry : std::filesystem::directory_iterator(dir, ec)) {
		if (entry.is_regular_file(ec) &&
		    StringUtil::EndsWith(StringUtil::Lower(entry.path().filename().string()), ".parquet")) {
			count++;
		}
	}
	return count;
}

void WriteDummyFile(const std::filesystem::path &path, const string &content) {
	std::filesystem::create_directories(path.parent_path());
	std::ofstream out(path, std::ios::binary | std::ios::trunc);
	REQUIRE(out.good());
	out.write(content.data(), static_cast<std::streamsize>(content.size()));
	out.close();
}

string ReadFileBytes(const std::filesystem::path &path) {
	std::ifstream in(path, std::ios::binary);
	REQUIRE(in.good());
	std::ostringstream ss;
	ss << in.rdbuf();
	return ss.str();
}

// LocalFileSystem wrapper that deterministically injects MoveFile failures for promote + rollback testing (zero sleep).
class FaultInjectingLocalFileSystem : public LocalFileSystem {
public:
	std::function<void(const string &source, const string &target)> on_move_file;

	void MoveFile(const string &source, const string &target, optional_ptr<FileOpener> opener = nullptr) override {
		if (on_move_file) {
			on_move_file(source, target);
		}
		LocalFileSystem::MoveFile(source, target, opener);
	}
};

// Commit adapter wrapper returning UNKNOWN from Commit and recording whether AbortBestEffort was erroneously called.
class UnknownCommitSpyAdapter : public ParallelWriteCommitAdapter {
public:
	explicit UnknownCommitSpyAdapter(shared_ptr<DirectoryParquetCommitAdapter> inner_p) : inner(std::move(inner_p)) {
	}

	string BeginWrite(FileSystem &fs, const string &write_request_id, const string &target) override {
		last_staging_dir = inner->BeginWrite(fs, write_request_id, target);
		return last_staging_dir;
	}

	ParallelWriteCommitResult Commit(FileSystem &, const string &write_request_id, const string &target,
	                                 const ValidatedWriteSet &) override {
		ParallelWriteCommitResult res;
		res.outcome = WriteOutcomeState::UNKNOWN;
		res.write_request_id = write_request_id;
		res.target = target;
		res.safe_error_message = "[COMMIT_ROLLBACK_INCOMPLETE] Simulated ambiguous commit outcome";
		return res;
	}

	WriteOutcomeRecord LookupOutcome(FileSystem &fs, const string &write_request_id, const string &target) override {
		return inner->LookupOutcome(fs, write_request_id, target);
	}

	void AbortBestEffort(FileSystem &fs, const string &write_request_id, const string &staging_dir) override {
		abort_called.store(true, std::memory_order_release);
		inner->AbortBestEffort(fs, write_request_id, staging_dir);
	}

	shared_ptr<DirectoryParquetCommitAdapter> inner;
	string last_staging_dir;
	std::atomic<bool> abort_called {false};
};

TaskWriteManifest MakeSignedTaskManifest(const string &req_id, uint32_t worker_pos, const string &staging_ns,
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

unique_ptr<DistributedQueryPlan>
BuildParallelWritePlanFromSql(Connection &con, const string &sql, const vector<string> &col_names,
                              const string &target_dir, const string &compression, uint64_t row_group_size,
                              bool write_empty_file, CopyOverwriteMode overwrite_mode, const string &query_id,
                              const string &cluster_name, const vector<WorkerCandidate> &workers,
                              const FrozenQuerySettings &frozen, const GlobalWorkerSettings &wsettings) {
	QueryOk(con, "SET duckskein_execution = 'off'");
	unique_ptr<DistributedQueryPlan> dist_plan;
	con.context->RunFunctionInTransaction([&]() {
		Parser parser(*con.context);
		parser.ParseQuery(sql);
		REQUIRE(parser.statements.size() == 1);
		Planner planner(*con.context);
		planner.CreatePlan(std::move(parser.statements[0]));
		Optimizer optimizer(*planner.binder, *con.context);
		auto logical = optimizer.Optimize(std::move(planner.plan));
		auto phys_plan = PhysicalPlanGenerator(*con.context).Plan(std::move(logical));
		dist_plan = PhysicalPlanFragmenter::FragmentForParallelWrite(
		    *con.context, *phys_plan, col_names, target_dir, compression, row_group_size, write_empty_file,
		    overwrite_mode, query_id, cluster_name, workers, frozen, wsettings);
	});
	QueryOk(con, "SET duckskein_execution = 'force'");
	return dist_plan;
}

void WriteLeU32(data_t *dst, uint32_t val) {
	dst[0] = static_cast<data_t>(val & 0xFFU);
	dst[1] = static_cast<data_t>((val >> 8U) & 0xFFU);
	dst[2] = static_cast<data_t>((val >> 16U) & 0xFFU);
	dst[3] = static_cast<data_t>((val >> 24U) & 0xFFU);
}

} // namespace

//===--------------------------------------------------------------------===//
// Unit Tests: WorkerParquetShardWriter (DSK-WRITE-002, DSK-WRITE-009, DSK-WRITE-013)
//===--------------------------------------------------------------------===//

TEST_CASE("WorkerParquetShardWriter multi-type streaming, compression, empty shards, errors, and abort cleanup",
          "[duckskein][provider][parallel_writer]") {
	DuckDB db(nullptr);
	LoadDuckSkeinFull(db);
	Connection con(db);
	auto &ctx = *con.context;
	auto &fs = FileSystem::GetFileSystem(ctx);
	ScopedTempDir tmp("duckskein_pw_shard_writer");

	const vector<LogicalType> multi_types = {LogicalType::INTEGER, LogicalType::BIGINT, LogicalType::DOUBLE,
	                                         LogicalType::VARCHAR, LogicalType::DATE,   LogicalType::DECIMAL(12, 2)};
	const vector<string> multi_names = {"c_int", "c_bigint", "c_double", "c_varchar", "c_date", "c_dec"};

	SECTION("Multi-type chunks with NULLs under zstd and snappy compression round-trip bit-exactly") {
		for (const string &codec : {string("zstd"), string("snappy")}) {
			const string staging_dir = (tmp.dir / ("stage_" + codec)).string();
			ParquetShardWriteOptions opts;
			opts.staging_dir = staging_dir;
			opts.write_request_id = "dsk-wr-unit-" + codec;
			opts.worker_position = (codec == "zstd") ? 1U : 2U;
			opts.column_names = multi_names;
			opts.column_types = multi_types;
			opts.compression = codec;
			opts.row_group_size = 4;
			opts.write_empty_file = true;

			WorkerParquetShardWriter writer(ctx, opts);

			// Empty 0-row chunk should be safely ignored.
			DataChunk empty_chunk;
			empty_chunk.Initialize(Allocator::DefaultAllocator(), multi_types);
			writer.AppendChunk(empty_chunk);

			DataChunk c1;
			c1.Initialize(Allocator::DefaultAllocator(), multi_types);
			c1.data[0].Append(Value::INTEGER(10));
			c1.data[1].Append(Value::BIGINT(10000000001LL));
			c1.data[2].Append(Value::DOUBLE(12.5));
			c1.data[3].Append(Value("alpha"));
			c1.data[4].Append(Value::DATE(Date::FromDate(2025, 1, 15)));
			c1.data[5].Append(Value::DECIMAL(int64_t(12345), 12, 2));

			// Row 1 has NULLs across all columns.
			for (idx_t col = 0; col < multi_types.size(); col++) {
				c1.data[col].Append(Value(multi_types[col]));
			}

			c1.data[0].Append(Value::INTEGER(-42));
			c1.data[1].Append(Value::BIGINT(-9999999999LL));
			c1.data[2].Append(Value::DOUBLE(-0.25));
			c1.data[3].Append(Value("gamma_str"));
			c1.data[4].Append(Value::DATE(Date::FromDate(2026, 12, 31)));
			c1.data[5].Append(Value::DECIMAL(int64_t(-54321), 12, 2));
			c1.CheckCardinality(3);
			writer.AppendChunk(c1);

			DataChunk c2;
			c2.Initialize(Allocator::DefaultAllocator(), multi_types);
			c2.data[0].Append(Value::INTEGER(77));
			c2.data[1].Append(Value::BIGINT(77000LL));
			c2.data[2].Append(Value::DOUBLE(3.75));
			c2.data[3].Append(Value("delta"));
			c2.data[4].Append(Value::DATE(Date::FromDate(2024, 6, 1)));
			c2.data[5].Append(Value::DECIMAL(int64_t(100), 12, 2));

			c2.data[0].Append(Value::INTEGER(88));
			c2.data[1].Append(Value::BIGINT(88000LL));
			c2.data[2].Append(Value(LogicalType::DOUBLE));
			c2.data[3].Append(Value(""));
			c2.data[4].Append(Value::DATE(Date::FromDate(2024, 6, 2)));
			c2.data[5].Append(Value::DECIMAL(int64_t(0), 12, 2));
			c2.CheckCardinality(2);
			writer.AppendChunk(c2);

			const auto manifest = writer.FinalizeAndSeal();
			REQUIRE(manifest.write_request_id == opts.write_request_id);
			REQUIRE(manifest.worker_position == opts.worker_position);
			REQUIRE(manifest.entries.size() == 1);
			REQUIRE(manifest.total_rows == 5);
			REQUIRE(manifest.total_bytes > 0);
			REQUIRE(IsLowerHex64(manifest.content_id));
			REQUIRE(manifest.content_id == ComputeTaskManifestContentId(manifest));

			const auto &entry = manifest.entries[0];
			REQUIRE(entry.file_ordinal == 0);
			REQUIRE(entry.worker_position == opts.worker_position);
			REQUIRE(entry.row_count == 5);
			REQUIRE(entry.byte_size == manifest.total_bytes);
			REQUIRE(IsLowerHex64(entry.sha256_checksum));
			REQUIRE(entry.sha256_checksum == ComputeFileSha256Hex(fs, entry.file_path));

			auto read_res =
			    QueryOk(con, "SELECT c_int, c_bigint, c_double, c_varchar, c_date, c_dec FROM read_parquet('" +
			                     EscapeSqlLiteral(entry.file_path) + "')");
			REQUIRE(read_res->RowCount() == 5);
			REQUIRE(Cell(*read_res, 0, 0) == Value::INTEGER(10));
			REQUIRE(Cell(*read_res, 1, 0) == Value::BIGINT(10000000001LL));
			REQUIRE(Cell(*read_res, 2, 0) == Value::DOUBLE(12.5));
			REQUIRE(Cell(*read_res, 3, 0) == Value("alpha"));
			REQUIRE(Cell(*read_res, 4, 0) == Value::DATE(Date::FromDate(2025, 1, 15)));
			REQUIRE(Cell(*read_res, 5, 0) == Value::DECIMAL(int64_t(12345), 12, 2));
			for (idx_t col = 0; col < multi_types.size(); col++) {
				REQUIRE(Cell(*read_res, col, 1).IsNull());
			}
			REQUIRE(Cell(*read_res, 0, 2) == Value::INTEGER(-42));
			REQUIRE(Cell(*read_res, 3, 2) == Value("gamma_str"));
			REQUIRE(Cell(*read_res, 0, 3) == Value::INTEGER(77));
			REQUIRE(Cell(*read_res, 2, 4).IsNull());
			REQUIRE(Cell(*read_res, 3, 4) == Value(""));
		}
	}

	SECTION("0-row shards honor write_empty_file true vs false and synthesize missing column names") {
		const string dir_empty_true = (tmp.dir / "empty_true").string();
		ParquetShardWriteOptions opts_true;
		opts_true.staging_dir = dir_empty_true;
		opts_true.write_request_id = "dsk-wr-empty-true";
		opts_true.worker_position = 0;
		opts_true.column_names = {"id", ""}; // Second column name synthesized as col_1.
		opts_true.column_types = {LogicalType::BIGINT, LogicalType::VARCHAR};
		opts_true.write_empty_file = true;

		WorkerParquetShardWriter w_true(ctx, opts_true);
		const auto m_true = w_true.FinalizeAndSeal();
		REQUIRE(m_true.entries.size() == 1);
		REQUIRE(m_true.total_rows == 0);
		REQUIRE(m_true.total_bytes > 0);
		REQUIRE(fs.FileExists(m_true.entries[0].file_path));

		auto desc_res = QueryOk(con, "DESCRIBE SELECT * FROM read_parquet('" +
		                                 EscapeSqlLiteral(m_true.entries[0].file_path) + "')");
		REQUIRE(desc_res->RowCount() == 2);
		REQUIRE(Cell(*desc_res, 0, 0).ToString() == "id");
		REQUIRE(Cell(*desc_res, 0, 1).ToString() == "col_1");
		auto cnt_res =
		    QueryOk(con, "SELECT count(*) FROM read_parquet('" + EscapeSqlLiteral(m_true.entries[0].file_path) + "')");
		REQUIRE(Cell(*cnt_res, 0, 0).GetValue<int64_t>() == 0);

		const string dir_empty_false = (tmp.dir / "empty_false").string();
		ParquetShardWriteOptions opts_false;
		opts_false.staging_dir = dir_empty_false;
		opts_false.write_request_id = "dsk-wr-empty-false";
		opts_false.worker_position = 0;
		opts_false.column_types = {LogicalType::INTEGER}; // Empty column_names -> synthesized col_0.
		opts_false.write_empty_file = false;

		WorkerParquetShardWriter w_false(ctx, opts_false);
		const auto m_false = w_false.FinalizeAndSeal();
		REQUIRE(m_false.entries.empty());
		REQUIRE(m_false.total_rows == 0);
		REQUIRE(m_false.total_bytes == 0);
		REQUIRE(CountRegularFilesRecursive(fs, dir_empty_false) == 0);
	}

	SECTION("Input validation, schema checks, lifecycle guards, and AbortAndCleanup") {
		ParquetShardWriteOptions bad_opts;
		bad_opts.staging_dir = "";
		bad_opts.write_request_id = "req-1";
		bad_opts.column_types = {LogicalType::INTEGER};
		ExpectThrowsContaining([&]() { WorkerParquetShardWriter w(ctx, bad_opts); }, "INVALID_STAGING_DIR");

		bad_opts.staging_dir = (tmp.dir / "a/../escape").string();
		ExpectThrowsContaining([&]() { WorkerParquetShardWriter w(ctx, bad_opts); }, "INVALID_STAGING_DIR");

		bad_opts.staging_dir = (tmp.dir / "good_stage").string();
		bad_opts.write_request_id = "../bad";
		ExpectThrowsContaining([&]() { WorkerParquetShardWriter w(ctx, bad_opts); }, "INVALID_WRITE_REQUEST_ID");

		bad_opts.write_request_id = "req-1";
		bad_opts.column_types.clear();
		ExpectThrowsContaining([&]() { WorkerParquetShardWriter w(ctx, bad_opts); }, "EMPTY_WRITE_SCHEMA");

		bad_opts.column_types = {LogicalType::INTEGER, LogicalType::VARCHAR};
		bad_opts.column_names = {"only_one"};
		ExpectThrowsContaining([&]() { WorkerParquetShardWriter w(ctx, bad_opts); }, "SCHEMA_COLUMN_COUNT_MISMATCH");

		ParquetShardWriteOptions valid_opts;
		valid_opts.staging_dir = (tmp.dir / "lifecycle_stage").string();
		valid_opts.write_request_id = "req-lifecycle";
		valid_opts.worker_position = 0;
		valid_opts.column_names = {"a"};
		valid_opts.column_types = {LogicalType::INTEGER};

		WorkerParquetShardWriter w1(ctx, valid_opts);
		DataChunk wrong_cols;
		wrong_cols.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER, LogicalType::INTEGER});
		wrong_cols.data[0].Append(Value::INTEGER(1));
		wrong_cols.data[1].Append(Value::INTEGER(2));
		wrong_cols.CheckCardinality(1);
		ExpectThrowsContaining([&]() { w1.AppendChunk(wrong_cols); }, "CHUNK_SCHEMA_MISMATCH");

		DataChunk wrong_type;
		wrong_type.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR});
		wrong_type.data[0].Append(Value("x"));
		wrong_type.CheckCardinality(1);
		ExpectThrowsContaining([&]() { w1.AppendChunk(wrong_type); }, "CHUNK_SCHEMA_MISMATCH");

		DataChunk ok_chunk;
		ok_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
		ok_chunk.data[0].Append(Value::INTEGER(5));
		ok_chunk.CheckCardinality(1);
		w1.AppendChunk(ok_chunk);
		const auto m1 = w1.FinalizeAndSeal();
		REQUIRE(m1.total_rows == 1);
		ExpectThrowsContaining([&]() { w1.AppendChunk(ok_chunk); }, "WRITER_ALREADY_FINALIZED");
		ExpectThrowsContaining([&]() { (void)w1.FinalizeAndSeal(); }, "WRITER_ALREADY_FINALIZED");

		// Explicit AbortAndCleanup leaves 0 files and blocks subsequent append/finalize.
		ParquetShardWriteOptions abort_opts = valid_opts;
		abort_opts.staging_dir = (tmp.dir / "abort_stage").string();
		WorkerParquetShardWriter w2(ctx, abort_opts);
		w2.AppendChunk(ok_chunk);
		w2.AbortAndCleanup();
		REQUIRE(CountRegularFilesRecursive(fs, abort_opts.staging_dir) == 0);
		ExpectThrowsContaining([&]() { w2.AppendChunk(ok_chunk); }, "WRITER_ALREADY_ABORTED");
		ExpectThrowsContaining([&]() { (void)w2.FinalizeAndSeal(); }, "WRITER_ALREADY_ABORTED");

		// Destructor auto-cleanup on unfinalized writer leaves 0 files.
		ParquetShardWriteOptions dtor_opts = valid_opts;
		dtor_opts.staging_dir = (tmp.dir / "dtor_stage").string();
		{
			WorkerParquetShardWriter w3(ctx, dtor_opts);
			w3.AppendChunk(ok_chunk);
		}
		REQUIRE(CountRegularFilesRecursive(fs, dtor_opts.staging_dir) == 0);
	}
}

//===--------------------------------------------------------------------===//
// Unit Tests: Path Hygiene, Write-Set Validation & Helpers (DSK-WRITE-002, DSK-WRITE-012)
//===--------------------------------------------------------------------===//

TEST_CASE("ValidateAndSealWriteSet, path hygiene, and directory helpers enforce strict safety invariants",
          "[duckskein][provider][parallel_writer]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*con.context);
	ScopedTempDir tmp("duckskein_pw_validate");

	SECTION("IsPathStrictlyInsideNamespace and ComputeFileSha256Hex") {
		REQUIRE(IsPathStrictlyInsideNamespace("/tmp/target/.duckskein_staging/req1/part_0_0.parquet",
		                                      "/tmp/target/.duckskein_staging/req1"));
		REQUIRE(IsPathStrictlyInsideNamespace("/tmp/target/.duckskein_staging/req1/sub/part_0_0.parquet",
		                                      "/tmp/target/.duckskein_staging/req1/"));
		REQUIRE(IsPathStrictlyInsideNamespace("s3://bucket/warehouse/data/req1/part_0.parquet",
		                                      "s3://bucket/warehouse/data/req1"));
		REQUIRE(IsPathStrictlyInsideNamespace("C:\\stage\\req1\\part_0.parquet", "C:/stage/req1"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/target/.duckskein_staging/req1/../escape.parquet",
		                                       "/tmp/target/.duckskein_staging/req1"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/target/.duckskein_staging/req1_other/part.parquet",
		                                       "/tmp/target/.duckskein_staging/req1"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/target/.duckskein_staging/req1",
		                                       "/tmp/target/.duckskein_staging/req1"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/target/.duckskein_staging/req1/",
		                                       "/tmp/target/.duckskein_staging/req1"));
		REQUIRE(!IsPathStrictlyInsideNamespace("", "/tmp/stage"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/stage/a.parquet", ""));
		string with_nul = "/tmp/stage/a.parquet";
		with_nul.push_back('\0');
		REQUIRE(!IsPathStrictlyInsideNamespace(with_nul, "/tmp/stage"));

		ExpectThrowsContaining([&]() { (void)ComputeFileSha256Hex(fs, ""); }, "INVALID_FILE_PATH");
		ExpectThrowsContaining([&]() { (void)ComputeFileSha256Hex(fs, with_nul); }, "INVALID_FILE_PATH");
	}

	SECTION("Valid multi-worker sealing and canonical sorting") {
		const string ns = "/tmp/out/.duckskein_staging/req-valid";
		const string sha = ComputeSha256Hex("test", "payload");

		WrittenFileEntry e0 {0, 0, ns + "/part_0_0.parquet", "part_0_0.parquet", 10, 100, sha};
		WrittenFileEntry e1 {0, 1, ns + "/part_1_0.parquet", "part_1_0.parquet", 20, 200, sha};
		WrittenFileEntry e1b {1, 1, ns + "/part_1_1.parquet", "part_1_1.parquet", 5, 50, sha};
		WrittenFileEntry e2 {0, 2, ns + "/part_2_0.parquet", "part_2_0.parquet", 30, 300, sha};

		// Deliberately out-of-order manifests to verify canonical sorting.
		vector<TaskWriteManifest> manifests = {
		    MakeSignedTaskManifest("req-valid", 2, ns, {e2}),
		    MakeSignedTaskManifest("req-valid", 0, ns, {e0}),
		    MakeSignedTaskManifest("req-valid", 1, ns, {e1, e1b}),
		};

		const auto sealed = ValidateAndSealWriteSet("req-valid", "/tmp/out", ns, 3, manifests);
		REQUIRE(sealed.write_request_id == "req-valid");
		REQUIRE(sealed.expected_worker_count == 3);
		REQUIRE(sealed.files.size() == 4);
		REQUIRE(sealed.files[0].worker_position == 0);
		REQUIRE(sealed.files[1].worker_position == 1);
		REQUIRE(sealed.files[1].file_ordinal == 0);
		REQUIRE(sealed.files[2].worker_position == 1);
		REQUIRE(sealed.files[2].file_ordinal == 1);
		REQUIRE(sealed.files[3].worker_position == 2);
		REQUIRE(sealed.total_rows == 65);
		REQUIRE(sealed.total_bytes == 650);
		REQUIRE(IsLowerHex64(sealed.content_id));
	}

	SECTION("Rejects every malformed, inconsistent, escaping, duplicate, and over-limit manifest") {
		const string ns = "/tmp/out/.duckskein_staging/req-chk";
		const string sha = ComputeSha256Hex("test", "chk");
		WrittenFileEntry base_e0 {0, 0, ns + "/part_0_0.parquet", "part_0_0.parquet", 10, 100, sha};
		WrittenFileEntry base_e1 {0, 1, ns + "/part_1_0.parquet", "part_1_0.parquet", 20, 200, sha};
		const auto m0 = MakeSignedTaskManifest("req-chk", 0, ns, {base_e0});
		const auto m1 = MakeSignedTaskManifest("req-chk", 1, ns, {base_e1});

		// Top-level argument rejections.
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("", "/tmp/out", ns, 1, {m0}); },
		                       "INVALID_WRITE_REQUEST_ID");
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "", ns, 1, {m0}); },
		                       "INVALID_WRITE_TARGET");
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", "../bad", 1, {m0}); },
		                       "INVALID_STAGING_NAMESPACE");
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 0, {}); },
		                       "INVALID_WORKER_COUNT");

		// Missing worker.
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0}); },
		                       "MANIFEST_COUNT_MISMATCH");

		// Duplicate worker.
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m0}); },
		                       "DUPLICATE_WORKER_MANIFEST");

		// Out-of-range worker position.
		auto m_oob = MakeSignedTaskManifest("req-chk", 5, ns,
		                                    {WrittenFileEntry {0, 5, ns + "/p5.parquet", "p5.parquet", 1, 1, sha}});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_oob}); },
		                       "INVALID_WORKER_POSITION");

		// Mismatched write_request_id.
		auto m_wrong_req = MakeSignedTaskManifest("other-req", 1, ns, {base_e1});
		ExpectThrowsContaining(
		    [&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_wrong_req}); },
		    "WRITE_REQUEST_ID_MISMATCH");

		// Mismatched staging_namespace.
		auto m_wrong_ns = MakeSignedTaskManifest("req-chk", 1, "/tmp/other_ns", {base_e1});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_wrong_ns}); },
		                       "STAGING_NAMESPACE_MISMATCH");

		// Tampered content_id.
		auto m_tampered = m1;
		m_tampered.content_id = string(64, 'a');
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_tampered}); },
		                       "MANIFEST_CONTENT_ID_MISMATCH");

		// Non-contiguous file_ordinal.
		WrittenFileEntry bad_ord = base_e1;
		bad_ord.file_ordinal = 2;
		auto m_bad_ord = MakeSignedTaskManifest("req-chk", 1, ns, {bad_ord});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_bad_ord}); },
		                       "INVALID_FILE_ORDINAL");

		// Entry worker_position mismatch.
		WrittenFileEntry bad_epos = base_e1;
		bad_epos.worker_position = 0;
		auto m_bad_epos = MakeSignedTaskManifest("req-chk", 1, ns, {bad_epos});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_bad_epos}); },
		                       "ENTRY_WORKER_POSITION_MISMATCH");

		// Path traversal escaping staging namespace.
		WrittenFileEntry bad_escape = base_e1;
		bad_escape.file_path = ns + "/../escape.parquet";
		auto m_escape = MakeSignedTaskManifest("req-chk", 1, ns, {bad_escape});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_escape}); },
		                       "FILE_OUTSIDE_STAGING_NAMESPACE");

		// Unsafe final_file_name.
		WrittenFileEntry bad_fname = base_e1;
		bad_fname.final_file_name = "../evil.parquet";
		auto m_bad_fname = MakeSignedTaskManifest("req-chk", 1, ns, {bad_fname});
		ExpectThrowsContaining(
		    [&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_bad_fname}); },
		    "INVALID_FINAL_FILE_NAME");

		// Empty checksum.
		WrittenFileEntry no_sha = base_e1;
		no_sha.sha256_checksum.clear();
		auto m_no_sha = MakeSignedTaskManifest("req-chk", 1, ns, {no_sha});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_no_sha}); },
		                       "MISSING_FILE_CHECKSUM");

		// Duplicate staged file_path across workers.
		WrittenFileEntry dup_path = base_e1;
		dup_path.file_path = base_e0.file_path;
		auto m_dup_path = MakeSignedTaskManifest("req-chk", 1, ns, {dup_path});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_dup_path}); },
		                       "DUPLICATE_STAGED_FILE_PATH");

		// Duplicate final_file_name across workers.
		WrittenFileEntry dup_name = base_e1;
		dup_name.final_file_name = base_e0.final_file_name;
		auto m_dup_name = MakeSignedTaskManifest("req-chk", 1, ns, {dup_name});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_dup_name}); },
		                       "DUPLICATE_FINAL_FILE_NAME");

		// Totals mismatch (re-signed with lying total_rows).
		TaskWriteManifest m_bad_totals = m1;
		m_bad_totals.total_rows = 999;
		m_bad_totals.content_id = ComputeTaskManifestContentId(m_bad_totals);
		ExpectThrowsContaining(
		    [&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m0, m_bad_totals}); },
		    "MANIFEST_TOTALS_MISMATCH");

		// Row-count overflow.
		WrittenFileEntry ovf_e0 = base_e0;
		ovf_e0.row_count = NumericLimits<uint64_t>::Maximum();
		TaskWriteManifest m_ovf0;
		m_ovf0.write_request_id = "req-chk";
		m_ovf0.worker_position = 0;
		m_ovf0.staging_namespace = ns;
		m_ovf0.entries = {ovf_e0};
		m_ovf0.total_rows = ovf_e0.row_count;
		m_ovf0.total_bytes = ovf_e0.byte_size;
		m_ovf0.content_id = ComputeTaskManifestContentId(m_ovf0);
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 2, {m_ovf0, m1}); },
		                       "ROW_COUNT_OVERFLOW");

		// Over-limit file count (> MAX_WRITE_MANIFEST_FILES).
		TaskWriteManifest m_huge;
		m_huge.write_request_id = "req-chk";
		m_huge.worker_position = 0;
		m_huge.staging_namespace = ns;
		m_huge.entries.reserve(MAX_WRITE_MANIFEST_FILES + 1);
		for (idx_t i = 0; i <= MAX_WRITE_MANIFEST_FILES; i++) {
			const string fname = "f_" + std::to_string(i) + ".parquet";
			m_huge.entries.push_back(
			    WrittenFileEntry {static_cast<uint32_t>(i), 0, ns + "/" + fname, fname, 1, 1, sha});
		}
		m_huge.total_rows = m_huge.entries.size();
		m_huge.total_bytes = m_huge.entries.size();
		m_huge.content_id = ComputeTaskManifestContentId(m_huge);
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("req-chk", "/tmp/out", ns, 1, {m_huge}); },
		                       "MANIFEST_FILE_LIMIT_EXCEEDED");
	}

	SECTION("ShouldUseParallelParquetDirectoryWrite and recursive directory helpers") {
		const auto existing_dir = tmp.dir / "existing_dir";
		std::filesystem::create_directories(existing_dir / "nested");
		WriteDummyFile(existing_dir / "nested" / "a.parquet", "abc");
		WriteDummyFile(existing_dir / "b.parquet", "def");
		REQUIRE(CountRegularFilesRecursive(fs, existing_dir.string()) == 2);
		REQUIRE(CountRegularFilesRecursive(fs, "") == 0);
		REQUIRE(CountRegularFilesRecursive(fs, (tmp.dir / "missing_dir").string()) == 0);

		REQUIRE(!ShouldUseParallelParquetDirectoryWrite("csv", existing_dir.string() + "/", false, false, fs));
		REQUIRE(!ShouldUseParallelParquetDirectoryWrite("parquet", existing_dir.string() + "/", false, true, fs));
		REQUIRE(!ShouldUseParallelParquetDirectoryWrite("parquet", "", false, false, fs));
		REQUIRE(ShouldUseParallelParquetDirectoryWrite("PARQUET", (tmp.dir / "new_dir").string(), true, false, fs));
		REQUIRE(
		    ShouldUseParallelParquetDirectoryWrite("parquet", (tmp.dir / "new_dir").string() + "/", false, false, fs));
		REQUIRE(
		    ShouldUseParallelParquetDirectoryWrite("parquet", (tmp.dir / "new_dir").string() + "\\", false, false, fs));
		REQUIRE(ShouldUseParallelParquetDirectoryWrite("parquet", existing_dir.string(), false, false, fs));
		REQUIRE(!ShouldUseParallelParquetDirectoryWrite("parquet", (tmp.dir / "single.parquet").string(), false, false,
		                                                fs));

		RemoveDirectoryTreeBestEffort(fs, "");
		RemoveDirectoryTreeBestEffort(fs, (tmp.dir / "missing_dir").string());
		RemoveDirectoryTreeBestEffort(fs, existing_dir.string());
		REQUIRE(CountRegularFilesRecursive(fs, existing_dir.string()) == 0);
		REQUIRE(!fs.DirectoryExists(existing_dir.string()));
	}
}

//===--------------------------------------------------------------------===//
// Unit Tests: DirectoryParquetCommitAdapter (DSK-WRITE-002, DSK-WRITE-005, DSK-WRITE-008)
//===--------------------------------------------------------------------===//

TEST_CASE("DirectoryParquetCommitAdapter overwrite modes, durable receipts, idempotency, and staging cleanup",
          "[duckskein][provider][parallel_writer]") {
	DuckDB db(nullptr);
	Connection con(db);
	auto &fs = FileSystem::GetFileSystem(*con.context);
	ScopedTempDir tmp("duckskein_pw_dir_adapter");

	ExpectThrowsContaining([&]() { (void)DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(""); },
	                       "INVALID_WRITE_TARGET");
	ExpectThrowsContaining([&]() { (void)DirectoryParquetCommitAdapter::NormalizeDirectoryTarget("/tmp/../bad"); },
	                       "INVALID_WRITE_TARGET");
	REQUIRE(DirectoryParquetCommitAdapter::NormalizeDirectoryTarget("/tmp/dir///") == "/tmp/dir");

	auto make_staged_set = [&](DirectoryParquetCommitAdapter &adapter, const string &target_dir, const string &req_id,
	                           const string &fname0, const string &fname1, const string &body) -> ValidatedWriteSet {
		const string staging = adapter.BeginWrite(fs, req_id, target_dir);
		const string p0 = fs.JoinPath(staging, fname0);
		const string p1 = fs.JoinPath(staging, fname1);
		WriteDummyFile(p0, body + "_0");
		WriteDummyFile(p1, body + "_1");
		WrittenFileEntry e0 {0, 0, p0, fname0, 10, body.size() + 2, ComputeFileSha256Hex(fs, p0)};
		WrittenFileEntry e1 {0, 1, p1, fname1, 20, body.size() + 2, ComputeFileSha256Hex(fs, p1)};
		return ValidateAndSealWriteSet(
		    req_id, DirectoryParquetCommitAdapter::NormalizeDirectoryTarget(target_dir), staging, 2,
		    {MakeSignedTaskManifest(req_id, 0, staging, {e0}), MakeSignedTaskManifest(req_id, 1, staging, {e1})});
	};

	SECTION("COPY_ERROR_ON_CONFLICT, durable receipt LookupOutcome, idempotent replay, and conflict rejection") {
		const string target = (tmp.dir / "err_on_conflict").string();
		DirectoryParquetCommitAdapter adapter(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT);

		const auto ws1 = make_staged_set(adapter, target, "dsk-wr-dir-1", "part_0_0.parquet", "part_1_0.parquet", "v1");
		const auto res1 = adapter.Commit(fs, "dsk-wr-dir-1", target, ws1);
		REQUIRE(res1.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(res1.affected_rows == 30);
		REQUIRE(res1.committed_files == 2);
		REQUIRE(CountParquetFilesTopLevel(target) == 2);
		REQUIRE(CountRegularFilesRecursive(fs, target + "/.duckskein_staging") == 0);
		REQUIRE(fs.FileExists(DirectoryParquetCommitAdapter::BuildReceiptPath(target, "dsk-wr-dir-1")));

		const auto lookup_ok = adapter.LookupOutcome(fs, "dsk-wr-dir-1", target);
		REQUIRE(lookup_ok.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(lookup_ok.terminal);

		const auto lookup_miss = adapter.LookupOutcome(fs, "dsk-wr-nonexistent", target);
		REQUIRE(lookup_miss.outcome == WriteOutcomeState::NOT_COMMITTED);
		REQUIRE(lookup_miss.terminal);

		// Idempotent replay with identical write_request_id + content_id succeeds without mutating files.
		const auto replay_ok = adapter.Commit(fs, "dsk-wr-dir-1", target, ws1);
		REQUIRE(replay_ok.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(replay_ok.affected_rows == 30);
		REQUIRE(replay_ok.committed_files == 2);

		// Same write_request_id with different content_id -> IDEMPOTENCY_REQUEST_CONFLICT.
		ValidatedWriteSet ws_diff = ws1;
		ws_diff.content_id = string(64, 'f');
		const auto replay_conflict = adapter.Commit(fs, "dsk-wr-dir-1", target, ws_diff);
		REQUIRE(replay_conflict.outcome == WriteOutcomeState::NOT_COMMITTED);
		REQUIRE(replay_conflict.safe_error_message.find("IDEMPOTENCY_REQUEST_CONFLICT") != string::npos);

		// Mismatched write_request_id argument throws.
		ExpectThrowsContaining([&]() { (void)adapter.Commit(fs, "dsk-wr-other", target, ws1); },
		                       "WRITE_REQUEST_ID_MISMATCH");

		// Second distinct write under COPY_ERROR_ON_CONFLICT returns NOT_COMMITTED.
		const auto ws2 = make_staged_set(adapter, target, "dsk-wr-dir-2", "part_0_0.parquet", "part_1_0.parquet", "v2");
		const auto res2 = adapter.Commit(fs, "dsk-wr-dir-2", target, ws2);
		REQUIRE(res2.outcome == WriteOutcomeState::NOT_COMMITTED);
		adapter.AbortBestEffort(fs, "dsk-wr-dir-2", ws2.staging_namespace);
		REQUIRE(CountRegularFilesRecursive(fs, target + "/.duckskein_staging") == 0);

		// Missing staged file before commit returns NOT_COMMITTED cleanly.
		const auto ws3 = make_staged_set(adapter, target, "dsk-wr-dir-3", "part_0_0.parquet", "part_1_0.parquet", "v3");
		fs.TryRemoveFile(ws3.files[0].file_path);
		const auto res3 = adapter.Commit(fs, "dsk-wr-dir-3", target, ws3);
		REQUIRE(res3.outcome == WriteOutcomeState::NOT_COMMITTED);
		adapter.AbortBestEffort(fs, "dsk-wr-dir-3", ws3.staging_namespace);
		adapter.AbortBestEffort(fs, "dsk-wr-dir-3", "");
	}

	SECTION("COPY_OVERWRITE, COPY_OVERWRITE_OR_IGNORE, and COPY_APPEND modes") {
		const string target = (tmp.dir / "overwrite_modes").string();
		std::filesystem::create_directories(target);
		WriteDummyFile(std::filesystem::path(target) / "stale_old.parquet", "stale");
		REQUIRE(CountParquetFilesTopLevel(target) == 1);

		// COPY_OVERWRITE_OR_IGNORE preserves unrelated stale_old.parquet and adds new shards.
		DirectoryParquetCommitAdapter ignore_adapter(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
		const auto ws_ign =
		    make_staged_set(ignore_adapter, target, "dsk-wr-ign", "part_0_0.parquet", "part_1_0.parquet", "ign");
		REQUIRE(ignore_adapter.Commit(fs, "dsk-wr-ign", target, ws_ign).outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(CountParquetFilesTopLevel(target) == 3);

		// COPY_OVERWRITE_OR_IGNORE replaces an already-existing colliding shard name in-place.
		const auto ws_ign2 =
		    make_staged_set(ignore_adapter, target, "dsk-wr-ign2", "part_0_0.parquet", "part_1_0.parquet", "ign2");
		REQUIRE(ignore_adapter.Commit(fs, "dsk-wr-ign2", target, ws_ign2).outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(CountParquetFilesTopLevel(target) == 3);

		// COPY_APPEND adds distinct shards alongside existing files.
		DirectoryParquetCommitAdapter append_adapter(CopyOverwriteMode::COPY_APPEND);
		const auto ws_app =
		    make_staged_set(append_adapter, target, "dsk-wr-app", "part_a_0.parquet", "part_a_1.parquet", "app");
		REQUIRE(append_adapter.Commit(fs, "dsk-wr-app", target, ws_app).outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(CountParquetFilesTopLevel(target) == 5);

		// COPY_OVERWRITE removes all pre-existing .parquet files before promoting new shards.
		DirectoryParquetCommitAdapter overwrite_adapter(CopyOverwriteMode::COPY_OVERWRITE);
		const auto ws_ovw =
		    make_staged_set(overwrite_adapter, target, "dsk-wr-ovw", "part_0_0.parquet", "part_1_0.parquet", "ovw");
		REQUIRE(overwrite_adapter.Commit(fs, "dsk-wr-ovw", target, ws_ovw).outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(CountParquetFilesTopLevel(target) == 2);
		REQUIRE(!fs.FileExists(target + "/stale_old.parquet"));

		// Unsafe final_file_name rejected cleanly before touching target directory.
		{
			ValidatedWriteSet unsafe_ws = ws_ovw;
			unsafe_ws.write_request_id = "dsk-wr-unsafe-name";
			unsafe_ws.files[0].final_file_name = "../escape.parquet";
			const auto unsafe_res = overwrite_adapter.Commit(fs, "dsk-wr-unsafe-name", target, unsafe_ws);
			REQUIRE(unsafe_res.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(unsafe_res.safe_error_message.find("Invalid final shard file name") != string::npos);
		}

		// COPY_ERROR_ON_CONFLICT rejects non-.parquet colliding destination filename as well.
		{
			const string non_pq_target = (tmp.dir / "non_pq_conflict").string();
			std::filesystem::create_directories(non_pq_target);
			WriteDummyFile(non_pq_target + "/shard_0.dat", "existing");
			DirectoryParquetCommitAdapter err_adapter2(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT);
			const auto ws_dat =
			    make_staged_set(err_adapter2, non_pq_target, "dsk-wr-dat", "shard_0.dat", "shard_1.dat", "dat");
			const auto dat_res = err_adapter2.Commit(fs, "dsk-wr-dat", non_pq_target, ws_dat);
			REQUIRE(dat_res.outcome == WriteOutcomeState::NOT_COMMITTED);
			err_adapter2.AbortBestEffort(fs, "dsk-wr-dat", ws_dat.staging_namespace);
		}

		// Mid-promote MoveFile failure rolls back already-moved shards and returns NOT_COMMITTED.
		{
			const string rb_target = (tmp.dir / "rollback_target").string();
			std::filesystem::create_directories(rb_target + "/part_1_0.parquet");
			WriteDummyFile(rb_target + "/part_1_0.parquet/blocker", "dir_blocker");
			DirectoryParquetCommitAdapter rb_adapter(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
			const auto ws_rb =
			    make_staged_set(rb_adapter, rb_target, "dsk-wr-rb", "part_0_0.parquet", "part_1_0.parquet", "rb");
			const auto rb_res = rb_adapter.Commit(fs, "dsk-wr-rb", rb_target, ws_rb);
			REQUIRE(rb_res.outcome == WriteOutcomeState::NOT_COMMITTED);
			// Shard 0 must have been rolled back to staging and removed from target.
			REQUIRE(!fs.FileExists(rb_target + "/part_0_0.parquet"));
			REQUIRE(fs.FileExists(ws_rb.files[0].file_path));
			rb_adapter.AbortBestEffort(fs, "dsk-wr-rb", ws_rb.staging_namespace);
		}

		// Malformed and oversized receipt files are handled cleanly during idempotent replay & lookup.
		{
			const string bad_rcpt_target = (tmp.dir / "bad_receipts").string();
			std::filesystem::create_directories(bad_rcpt_target + "/.duckskein_receipts");
			DirectoryParquetCommitAdapter rcpt_adapter(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
			// Malformed JSON missing content_id -> treated as IDEMPOTENCY_REQUEST_CONFLICT on replay.
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(bad_rcpt_target, "dsk-wr-badjson"),
			               "{\"broken\":1}");
			const auto ws_bad = make_staged_set(rcpt_adapter, bad_rcpt_target, "dsk-wr-badjson", "part_0_0.parquet",
			                                    "part_1_0.parquet", "b");
			REQUIRE(rcpt_adapter.Commit(fs, "dsk-wr-badjson", bad_rcpt_target, ws_bad).outcome ==
			        WriteOutcomeState::NOT_COMMITTED);
			// Escaped content_id + non-digit / overflowing u64 fields exercise JSON field parsers.
			ValidatedWriteSet ws_u64 = ws_bad;
			ws_u64.write_request_id = "dsk-wr-u64";
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(bad_rcpt_target, "dsk-wr-u64"),
			               "{\"content_id\":\"" + ws_u64.content_id +
			                   "\",\"affected_rows\":\"nan\",\"committed_files\":999999999999999999999999}");
			const auto u64_res = rcpt_adapter.Commit(fs, "dsk-wr-u64", bad_rcpt_target, ws_u64);
			REQUIRE(u64_res.outcome == WriteOutcomeState::COMMITTED);
			// Oversized receipt (> 16 MiB) throws RECEIPT_TOO_LARGE.
			ValidatedWriteSet ws_huge = ws_bad;
			ws_huge.write_request_id = "dsk-wr-huge";
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(bad_rcpt_target, "dsk-wr-huge"),
			               string(16 * 1024 * 1024 + 64, 'x'));
			ExpectThrowsContaining([&]() { (void)rcpt_adapter.Commit(fs, "dsk-wr-huge", bad_rcpt_target, ws_huge); },
			                       "RECEIPT_TOO_LARGE");
			rcpt_adapter.AbortBestEffort(fs, "dsk-wr-badjson", ws_bad.staging_namespace);
		}
	}
}

//===--------------------------------------------------------------------===//
// Unit Tests: LakehouseManifestCommitAdapter & Core Seam #13 (DSK-WRITE-003..005, 008, 014)
//===--------------------------------------------------------------------===//

TEST_CASE("LakehouseManifestCommitAdapter atomic snapshots, OCC, idempotency, and Core Seam 13 tri-state commit",
          "[duckskein][provider][parallel_writer]") {
	DuckDB db(nullptr);
	LoadDuckSkeinFull(db);
	Connection con(db);
	auto &ctx = *con.context;
	auto &fs = FileSystem::GetFileSystem(ctx);
	ScopedTempDir tmp("duckskein_pw_lakehouse");
	const string warehouse = (tmp.dir / "warehouse").string();

	ExpectThrowsContaining([&]() { LakehouseManifestCommitAdapter bad("", warehouse); }, "INVALID_TABLE_IDENTIFIER");

	LakehouseManifestCommitAdapter adapter("lakehouse.orders", warehouse, 0);
	adapter.RegisterWithWriteCoordinator(*db.instance, fs);
	auto write_coord = WriteCoordinator::Get(ctx);

	auto make_lh_set = [&](const string &req_id, const string &body) -> ValidatedWriteSet {
		const string data_dir = adapter.BeginWrite(fs, req_id, "lakehouse.orders");
		const string f0 = fs.JoinPath(data_dir, "part_0_0.parquet");
		const string f1 = fs.JoinPath(data_dir, "part_1_0.parquet");
		WriteDummyFile(f0, body + "_w0");
		WriteDummyFile(f1, body + "_w1");
		WrittenFileEntry e0 {0, 0, f0, "part_0_0.parquet", 15, body.size() + 3, ComputeFileSha256Hex(fs, f0)};
		WrittenFileEntry e1 {0, 1, f1, "part_1_0.parquet", 25, body.size() + 3, ComputeFileSha256Hex(fs, f1)};
		return ValidateAndSealWriteSet(
		    req_id, "lakehouse.orders", data_dir, 2,
		    {MakeSignedTaskManifest(req_id, 0, data_dir, {e0}), MakeSignedTaskManifest(req_id, 1, data_dir, {e1})});
	};

	// Version progression v0 -> v1 -> v2 with zero file rename (immutable paths preserved).
	const auto ws1 = make_lh_set("dsk-wr-lh-1", "snap1");
	const auto r1 = adapter.Commit(fs, "dsk-wr-lh-1", "lakehouse.orders", ws1);
	REQUIRE(r1.outcome == WriteOutcomeState::COMMITTED);
	REQUIRE(r1.committed_version == 1);
	REQUIRE(r1.affected_rows == 40);
	REQUIRE(r1.committed_files == 2);
	REQUIRE(adapter.CurrentVersion() == 1);
	REQUIRE(fs.FileExists(ws1.files[0].file_path));
	REQUIRE(fs.FileExists(ws1.files[1].file_path));

	// Verify Core Seam #13 CommitOutcome projection for all outcome states.
	const auto seam_committed = LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(r1);
	REQUIRE(seam_committed.state == CommitOutcomeState::COMMITTED);
	REQUIRE(seam_committed.write_request_id == "dsk-wr-lh-1");

	ParallelWriteCommitResult local_res = r1;
	local_res.outcome = WriteOutcomeState::NATIVE_LOCAL_COMMIT;
	REQUIRE(LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(local_res).state == CommitOutcomeState::COMMITTED);

	// Idempotent retry with identical (write_request_id, content_id) returns v1 without duplicating snapshot.
	const auto r1_retry = adapter.Commit(fs, "dsk-wr-lh-1", "lakehouse.orders", ws1);
	REQUIRE(r1_retry.outcome == WriteOutcomeState::COMMITTED);
	REQUIRE(r1_retry.committed_version == 1);
	REQUIRE(adapter.GetSnapshots().size() == 1);

	// Same write_request_id with different content_id -> IDEMPOTENCY_REQUEST_CONFLICT.
	ValidatedWriteSet ws1_tampered = ws1;
	ws1_tampered.content_id = string(64, 'e');
	const auto r1_conflict = adapter.Commit(fs, "dsk-wr-lh-1", "lakehouse.orders", ws1_tampered);
	REQUIRE(r1_conflict.outcome == WriteOutcomeState::NOT_COMMITTED);
	REQUIRE(r1_conflict.safe_error_message.find("IDEMPOTENCY_REQUEST_CONFLICT") != string::npos);

	// Mismatched write_request_id throws.
	ExpectThrowsContaining([&]() { (void)adapter.Commit(fs, "dsk-wr-mismatch", "lakehouse.orders", ws1); },
	                       "WRITE_REQUEST_ID_MISMATCH");

	// Second commit v1 -> v2 with matching OCC base version.
	adapter.SetExpectedBaseVersion(1);
	const auto ws2 = make_lh_set("dsk-wr-lh-2", "snap2");
	const auto r2 = adapter.Commit(fs, "dsk-wr-lh-2", "lakehouse.orders", ws2);
	REQUIRE(r2.outcome == WriteOutcomeState::COMMITTED);
	REQUIRE(r2.committed_version == 2);
	REQUIRE(adapter.CurrentVersion() == 2);
	REQUIRE(adapter.GetCurrentCommittedFiles().size() == 4);

	// OCC version conflict: expected_base_version = 1 when current_version = 2.
	adapter.SetExpectedBaseVersion(1);
	const auto ws_occ = make_lh_set("dsk-wr-lh-occ", "occ");
	const auto r_occ = adapter.Commit(fs, "dsk-wr-lh-occ", "lakehouse.orders", ws_occ);
	REQUIRE(r_occ.outcome == WriteOutcomeState::NOT_COMMITTED);
	REQUIRE(r_occ.safe_error_message.find("OCC_VERSION_CONFLICT") != string::npos);
	REQUIRE(LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(r_occ).state == CommitOutcomeState::NOT_COMMITTED);
	adapter.AbortBestEffort(fs, "dsk-wr-lh-occ", ws_occ.staging_namespace);
	REQUIRE(CountRegularFilesRecursive(fs, ws_occ.staging_namespace) == 0);
	adapter.SetExpectedBaseVersion(NumericLimits<uint64_t>::Maximum());

	// PRE_COMMIT_REJECT -> NOT_COMMITTED.
	adapter.SetNextCommitFaultMode(LakehouseCommitFaultMode::PRE_COMMIT_REJECT);
	const auto ws_pre_rej = make_lh_set("dsk-wr-lh-prerej", "prerej");
	const auto r_pre_rej = adapter.Commit(fs, "dsk-wr-lh-prerej", "lakehouse.orders", ws_pre_rej);
	REQUIRE(r_pre_rej.outcome == WriteOutcomeState::NOT_COMMITTED);
	REQUIRE(r_pre_rej.safe_error_message.find("PRE_COMMIT_REJECT") != string::npos);
	ParallelWriteCommitResult empty_nc;
	empty_nc.outcome = WriteOutcomeState::NOT_COMMITTED;
	empty_nc.write_request_id = "dsk-wr-empty-nc";
	REQUIRE(LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(empty_nc).state == CommitOutcomeState::NOT_COMMITTED);

	// POST_COMMIT_TIMEOUT_UNKNOWN -> Core Seam #13 UNKNOWN, files preserved, resolves to COMMITTED via SQL!
	adapter.SetNextCommitFaultMode(LakehouseCommitFaultMode::POST_COMMIT_TIMEOUT_UNKNOWN);
	const auto ws_post_unk = make_lh_set("dsk-wr-lh-postunk", "postunk");
	const auto r_post_unk = adapter.Commit(fs, "dsk-wr-lh-postunk", "lakehouse.orders", ws_post_unk);
	REQUIRE(r_post_unk.outcome == WriteOutcomeState::UNKNOWN);
	const auto seam_unk = LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(r_post_unk);
	REQUIRE(seam_unk.state == CommitOutcomeState::UNKNOWN);
	REQUIRE(seam_unk.write_request_id == "dsk-wr-lh-postunk");
	REQUIRE(fs.FileExists(ws_post_unk.files[0].file_path));
	REQUIRE(fs.FileExists(ws_post_unk.files[1].file_path));

	WriteOutcomeRecord post_unk_rec;
	post_unk_rec.write_request_id = "dsk-wr-lh-postunk";
	post_unk_rec.target = "lakehouse.orders";
	post_unk_rec.outcome = WriteOutcomeState::UNKNOWN;
	post_unk_rec.terminal = false;
	post_unk_rec.safe_error_message = r_post_unk.safe_error_message;
	write_coord->RecordWriteOutcome(ctx.GetConnectionId(), post_unk_rec);

	auto last_post = QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_last_write_outcome()");
	REQUIRE(last_post->RowCount() == 1);
	REQUIRE(Cell(*last_post, 0, 0).ToString() == "dsk-wr-lh-postunk");
	REQUIRE(Cell(*last_post, 1, 0).ToString() == "UNKNOWN");
	REQUIRE(!Cell(*last_post, 2, 0).GetValue<bool>());

	auto resolved_post =
	    QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_resolve_write('dsk-wr-lh-postunk')");
	REQUIRE(resolved_post->RowCount() == 1);
	REQUIRE(Cell(*resolved_post, 1, 0).ToString() == "COMMITTED");
	REQUIRE(Cell(*resolved_post, 2, 0).GetValue<bool>());

	// Fresh adapter instance with empty in-memory cache resolves durable receipt from disk metadata.
	LakehouseManifestCommitAdapter cold_adapter("lakehouse.orders", warehouse, 0);
	const auto cold_lookup = cold_adapter.LookupOutcome(fs, "dsk-wr-lh-postunk", "lakehouse.orders");
	REQUIRE(cold_lookup.outcome == WriteOutcomeState::COMMITTED);
	REQUIRE(cold_lookup.terminal);

	// PRE_COMMIT_TIMEOUT_UNKNOWN -> UNKNOWN, files NOT deleted, resolves to NOT_COMMITTED via SQL!
	adapter.SetNextCommitFaultMode(LakehouseCommitFaultMode::PRE_COMMIT_TIMEOUT_UNKNOWN);
	const auto ws_pre_unk = make_lh_set("dsk-wr-lh-preunk", "preunk");
	const auto r_pre_unk = adapter.Commit(fs, "dsk-wr-lh-preunk", "lakehouse.orders", ws_pre_unk);
	REQUIRE(r_pre_unk.outcome == WriteOutcomeState::UNKNOWN);
	REQUIRE(fs.FileExists(ws_pre_unk.files[0].file_path));
	REQUIRE(fs.FileExists(ws_pre_unk.files[1].file_path));

	WriteOutcomeRecord pre_unk_rec;
	pre_unk_rec.write_request_id = "dsk-wr-lh-preunk";
	pre_unk_rec.target = "lakehouse.orders";
	pre_unk_rec.outcome = WriteOutcomeState::UNKNOWN;
	pre_unk_rec.terminal = false;
	pre_unk_rec.safe_error_message = r_pre_unk.safe_error_message;
	write_coord->RecordWriteOutcome(ctx.GetConnectionId(), pre_unk_rec);

	auto resolved_pre =
	    QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_resolve_write('dsk-wr-lh-preunk')");
	REQUIRE(resolved_pre->RowCount() == 1);
	REQUIRE(Cell(*resolved_pre, 1, 0).ToString() == "NOT_COMMITTED");
	REQUIRE(Cell(*resolved_pre, 2, 0).GetValue<bool>());

	// Empty message UNKNOWN projection and SQL write-outcome bridge coverage.
	ParallelWriteCommitResult empty_unk;
	empty_unk.outcome = WriteOutcomeState::UNKNOWN;
	empty_unk.write_request_id = "dsk-wr-empty-unk";
	REQUIRE(LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(empty_unk).state == CommitOutcomeState::UNKNOWN);

	auto db_state = GetDatabaseState(*db.instance);
	WriteOutcomeRow native_row;
	native_row.write_request_id = "dsk-wr-native-1";
	native_row.target = "local_table";
	native_row.outcome = "NATIVE_LOCAL_COMMIT";
	native_row.terminal = true;
	db_state->RecordWriteOutcome(ctx, native_row);
	auto last_native = QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_last_write_outcome()");
	REQUIRE(last_native->RowCount() == 1);
	REQUIRE(Cell(*last_native, 1, 0).ToString() == "NATIVE_LOCAL_COMMIT");
	REQUIRE(Cell(*last_native, 2, 0).GetValue<bool>());

	QueryExpectError(con, "SELECT * FROM duckskein_resolve_write('')", "INVALID_ARGUMENT");
	QueryExpectError(con, "SELECT * FROM duckskein_resolve_write('../unsafe')", "WRITE_RESOLVER_NOT_FOUND");
	// With target-scoped Lakehouse resolver registered, probing an uncommitted request ID resolves cleanly to
	// NOT_COMMITTED (C-3-5) rather than WRITE_RESOLVER_NOT_FOUND.
	auto resolved_missing =
	    QueryOk(con, "SELECT outcome, terminal FROM duckskein_resolve_write('dsk-wr-nonexistent-id')");
	REQUIRE(resolved_missing->RowCount() == 1);
	REQUIRE(Cell(*resolved_missing, 0, 0).ToString() == "NOT_COMMITTED");
	REQUIRE(Cell(*resolved_missing, 1, 0).GetValue<bool>());
	auto resolved_committed_direct =
	    QueryOk(con, "SELECT outcome, terminal FROM duckskein_resolve_write('dsk-wr-lh-1')");
	REQUIRE(Cell(*resolved_committed_direct, 0, 0).ToString() == "COMMITTED");
	REQUIRE(Cell(*resolved_committed_direct, 1, 0).GetValue<bool>());

	// Verify JsonEscape handles all control characters, quotes, and backslashes in table identifiers cleanly.
	{
		const string special_tbl = "lh.\"tbl\"\\a\b\f\n\r\t\x01";
		const string special_wh = (tmp.dir / "special_json_wh").string();
		LakehouseManifestCommitAdapter special_adapter(special_tbl, special_wh, 0);
		const string sdir = special_adapter.BeginWrite(fs, "dsk-wr-json-esc", special_tbl);
		const string sf0 = fs.JoinPath(sdir, "part_0_0.parquet");
		WriteDummyFile(sf0, "esc_data");
		WrittenFileEntry se0 {0, 0, sf0, "part_0_0.parquet", 3, 8, ComputeFileSha256Hex(fs, sf0)};
		TaskWriteManifest sm0 {"dsk-wr-json-esc", 0, sdir, {se0}, 3, 8, ""};
		sm0.content_id = ComputeTaskManifestContentId(sm0);
		const auto sws = ValidateAndSealWriteSet("dsk-wr-json-esc", special_tbl, sdir, 1, {sm0});
		const auto sres = special_adapter.Commit(fs, "dsk-wr-json-esc", special_tbl, sws);
		REQUIRE(sres.outcome == WriteOutcomeState::COMMITTED);
		// Fresh adapter instance verifies escaped JSON receipt reads cleanly from disk.
		LakehouseManifestCommitAdapter cold_special(special_tbl, special_wh, 0);
		const auto slookup = cold_special.LookupOutcome(fs, "dsk-wr-json-esc", special_tbl);
		REQUIRE(slookup.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(slookup.terminal);
	}
}

//===--------------------------------------------------------------------===//
// Unit Tests: Worker RPC Wire Codec for PARALLEL_PARQUET_WRITE & WrittenFileWire
//===--------------------------------------------------------------------===//

TEST_CASE("Worker RPC StartStageRequest and StartStageResponse wire codec handles PARALLEL_PARQUET_WRITE",
          "[duckskein][network][parallel_writer]") {
	SECTION("StartStageRequest PARALLEL_PARQUET_WRITE round-trip and malformed/truncated rejections") {
		StartStageRequest req;
		req.query_id = "dskq_pw_wire_1";
		req.worker_session_id = "sess_pw_1";
		req.stage_id = 2;
		req.worker_position = 1;
		req.plan_envelope_bytes = {0x01, 0x02, 0x03, 0x04};
		req.output_routing.kind = StageOutputRoutingKind::PARALLEL_PARQUET_WRITE;
		req.output_routing.exchange_id = 7;
		req.output_routing.producer_partition = 1;
		req.output_routing.write_staging_dir = "/tmp/out/.duckskein_staging/dsk-wr-1";
		req.output_routing.write_request_id = "dsk-wr-1";
		req.output_routing.write_column_names = {"k", "v", "ts"};
		req.output_routing.write_compression = "zstd";
		req.output_routing.write_row_group_size = 65536ULL;
		req.output_routing.write_empty_file = false;

		const auto encoded = EncodeStartStageRequest(req);
		const auto decoded = DecodeStartStageRequest(encoded);
		REQUIRE(decoded.query_id == req.query_id);
		REQUIRE(decoded.stage_id == req.stage_id);
		REQUIRE(decoded.worker_position == req.worker_position);
		REQUIRE(decoded.output_routing.kind == StageOutputRoutingKind::PARALLEL_PARQUET_WRITE);
		REQUIRE(decoded.output_routing.write_staging_dir == req.output_routing.write_staging_dir);
		REQUIRE(decoded.output_routing.write_request_id == req.output_routing.write_request_id);
		REQUIRE(decoded.output_routing.write_column_names == req.output_routing.write_column_names);
		REQUIRE(decoded.output_routing.write_compression == "zstd");
		REQUIRE(decoded.output_routing.write_row_group_size == 65536ULL);
		REQUIRE(!decoded.output_routing.write_empty_file);

		// Truncated PARALLEL_PARQUET_WRITE tail must be rejected cleanly.
		for (size_t cut : {size_t(1), size_t(9), size_t(20)}) {
			REQUIRE(encoded.size() > cut);
			vector<data_t> truncated(encoded.begin(), encoded.end() - static_cast<std::ptrdiff_t>(cut));
			ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(truncated); }, "TRUNCATED_RPC_PAYLOAD");
		}

		// Out-of-range StageOutputRoutingKind (> PARALLEL_PARQUET_WRITE) must be rejected.
		// Locate routing kind byte right after query_id, session_id, stage_id, worker_pos, plan_envelope_bytes.
		const size_t routing_kind_offset = (4 + req.query_id.size()) + (4 + req.worker_session_id.size()) + 4 + 4 +
		                                   (4 + req.plan_envelope_bytes.size());
		REQUIRE(routing_kind_offset < encoded.size());
		REQUIRE(encoded[routing_kind_offset] == static_cast<data_t>(StageOutputRoutingKind::PARALLEL_PARQUET_WRITE));
		auto bad_kind = encoded;
		bad_kind[routing_kind_offset] = static_cast<data_t>(5);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageRequest(bad_kind); }, "CORRUPT_RPC_PAYLOAD");
	}

	SECTION("StartStageResponse written_files round-trip, truncation, and MAX_WRITE_MANIFEST_FILES limit") {
		StartStageResponse resp;
		resp.ok = true;
		resp.actual_pipeline_graph_digest = string(64, 'b');
		resp.rows_produced = 300;
		resp.bytes_sent = 8192;
		resp.optimizer_invocations = 0;
		resp.written_files.push_back(
		    WrittenFileWire {0, "/tmp/stage/part_0_0.parquet", "part_0_0.parquet", 120, 4096, string(64, '1')});
		resp.written_files.push_back(
		    WrittenFileWire {1, "/tmp/stage/part_0_1.parquet", "part_0_1.parquet", 180, 4096, string(64, '2')});

		const auto encoded = EncodeStartStageResponse(resp);
		const auto decoded = DecodeStartStageResponse(encoded);
		REQUIRE(decoded.ok);
		REQUIRE(decoded.rows_produced == 300);
		REQUIRE(decoded.bytes_sent == 8192);
		REQUIRE(decoded.written_files.size() == 2);
		REQUIRE(decoded.written_files[0].file_ordinal == 0);
		REQUIRE(decoded.written_files[0].file_path == "/tmp/stage/part_0_0.parquet");
		REQUIRE(decoded.written_files[0].final_file_name == "part_0_0.parquet");
		REQUIRE(decoded.written_files[0].row_count == 120);
		REQUIRE(decoded.written_files[0].byte_size == 4096);
		REQUIRE(decoded.written_files[0].sha256_checksum == string(64, '1'));
		REQUIRE(decoded.written_files[1].file_ordinal == 1);
		REQUIRE(decoded.written_files[1].row_count == 180);

		// Truncated response payload rejected.
		vector<data_t> truncated(encoded.begin(), encoded.end() - 10);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(truncated); }, "TRUNCATED_RPC_PAYLOAD");

		// Inflated written_files count exceeding remaining bytes rejected.
		StartStageResponse empty_resp;
		empty_resp.ok = true;
		auto empty_enc = EncodeStartStageResponse(empty_resp);
		REQUIRE(empty_enc.size() >= 4);
		auto inflated = empty_enc;
		WriteLeU32(inflated.data() + inflated.size() - 4, 100U);
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(inflated); }, "TRUNCATED_RPC_PAYLOAD");

		// Over-limit written_files count (> MAX_WRITE_MANIFEST_FILES) rejected on decode and encode.
		auto over_limit_dec = empty_enc;
		WriteLeU32(over_limit_dec.data() + over_limit_dec.size() - 4,
		           static_cast<uint32_t>(MAX_WRITE_MANIFEST_FILES + 1));
		ExpectThrowsContaining([&]() { (void)DecodeStartStageResponse(over_limit_dec); }, "RPC_FIELD_TOO_LARGE");

		StartStageResponse over_limit_resp;
		over_limit_resp.ok = true;
		over_limit_resp.written_files.resize(MAX_WRITE_MANIFEST_FILES + 1);
		ExpectThrowsContaining([&]() { (void)EncodeStartStageResponse(over_limit_resp); }, "RPC_FIELD_TOO_LARGE");
	}
}

//===--------------------------------------------------------------------===//
// Real 3-Worker Multi-Process Integration Tests
// (DSK-WRITE-002..005, DSK-WRITE-008, DSK-WRITE-009, DSK-WRITE-013, DSK-WRITE-014)
//===--------------------------------------------------------------------===//

TEST_CASE("Real 3-worker multi-process parallel Parquet writes, SHARED_SPOOL, failure cleanup, Lakehouse tri-state, "
          "and native fallbacks",
          "[duckskein][cluster][parallel_writer]") {
	ScopedTempDir tmp("duckskein_pw_3node");
	const auto input_dir = tmp.dir / "input_lineitem";
	const auto orders_dir = tmp.dir / "input_orders";
	const auto spool_dir = tmp.dir / "exchange_spool";
	std::filesystem::create_directories(input_dir);
	std::filesystem::create_directories(orders_dir);
	std::filesystem::create_directories(spool_dir);

	// Generate 6 multi-type lineitem Parquet files (720 rows, 12 distinct groups, NULLs) and 3 orders files using a
	// plain single-node DuckDB reference instance.
	DuckDB ref_db(nullptr);
	Connection ref_con(ref_db);
	if (!ref_db.ExtensionIsLoaded("parquet")) {
		(void)ref_con.Query("LOAD parquet");
	}

	for (int f = 0; f < 6; f++) {
		const int start_id = f * 120 + 1;
		const int end_id = (f + 1) * 120;
		const string out_file = (input_dir / ("lineitem_" + std::to_string(f) + ".parquet")).string();
		QueryOk(ref_con,
		        "COPY ("
		        "  SELECT "
		        "    i::BIGINT AS l_orderkey, "
		        "    CASE (i % 6) WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' WHEN 3 THEN 'N' WHEN 4 THEN 'R' ELSE "
		        "      'X' END AS l_returnflag, "
		        "    CASE ((i // 6) % 2) WHEN 0 THEN 'F' ELSE 'O' END AS l_linestatus, "
		        "    ((i % 50) + 1)::INTEGER AS l_quantity, "
		        "    CASE WHEN i % 17 = 0 THEN NULL ELSE CAST((i * 1.25) AS DECIMAL(12, 2)) END AS l_extendedprice, "
		        "    (DATE '2024-01-01' + CAST(i % 300 AS INTEGER)) AS l_shipdate, "
		        "    CASE WHEN i % 11 = 0 THEN NULL ELSE 'note_' || CAST(i AS VARCHAR) END AS l_comment "
		        "  FROM range(" +
		            std::to_string(start_id) + ", " + std::to_string(end_id + 1) +
		            ") t(i)"
		            ") TO '" +
		            EscapeSqlLiteral(out_file) + "' (FORMAT PARQUET)");
	}

	for (int f = 0; f < 3; f++) {
		const int start_id = f * 240 + 1;
		const int end_id = (f + 1) * 240;
		const string out_file = (orders_dir / ("orders_" + std::to_string(f) + ".parquet")).string();
		QueryOk(ref_con, "COPY ("
		                 "  SELECT "
		                 "    i::BIGINT AS o_orderkey, "
		                 "    CASE WHEN i % 5 = 0 THEN 'URGENT' ELSE 'LOW' END AS o_priority "
		                 "  FROM range(" +
		                     std::to_string(start_id) + ", " + std::to_string(end_id + 1) +
		                     ") t(i)"
		                     ") TO '" +
		                     EscapeSqlLiteral(out_file) + "' (FORMAT PARQUET)");
	}

	// Start 3 real nodes over loopback TCP: Coordinator's local worker + 2 standalone OS duckskein_worker daemons.
	const auto ports = PickFreeLoopbackPorts(3);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	vector<unique_ptr<ScopedWorkerProcess>> workers;
	workers.reserve(2);
	for (size_t i = 1; i < 3; i++) {
		const string ep = "127.0.0.1:" + std::to_string(ports[i]);
		workers.push_back(make_uniq<ScopedWorkerProcess>(ep, /*threads=*/2));
	}

	DuckDB coord_db(nullptr);
	LoadDuckSkeinFull(coord_db);
	Connection con(coord_db);
	auto &fs = FileSystem::GetFileSystem(*con.context);

	QueryOk(con, "CALL duckskein_start_worker('" + EscapeSqlLiteral(coord_ep) + "')");
	QueryOk(con, "CALL duckskein_create_cluster('pw3')");
	for (const auto &w : workers) {
		QueryOk(con, "CALL duckskein_add_worker('pw3', '" + EscapeSqlLiteral(w->BoundEndpoint()) + "')");
	}
	QueryOk(con, "SET duckskein_cluster = 'pw3'");
	QueryOk(con, "SET duckskein_execution = 'force'");

	const string lineitem_glob = (input_dir / "*.parquet").string();
	const string orders_glob = (orders_dir / "*.parquet").string();

	// 1. Direct internal operator rejection + Live SQL parallel directory Parquet COPY (grouped agg, scan, join,
	//    conflict/overwrite, and empty write).

	{
		const string out_agg = (tmp.dir / "out_agg").string();
		const string agg_select = "SELECT l_returnflag, l_linestatus, count(*) AS cnt, sum(l_extendedprice) AS rev "
		                          "FROM read_parquet('" +
		                          EscapeSqlLiteral(lineitem_glob) + "') GROUP BY ALL";

		auto copy_res = QueryOk(con, "COPY (" + agg_select + ") TO '" + EscapeSqlLiteral(out_agg) +
		                                 "/' (FORMAT PARQUET, COMPRESSION ZSTD)");
		REQUIRE(copy_res->RowCount() == 1);
		REQUIRE(Cell(*copy_res, 0, 0).GetValue<int64_t>() == 12);

		DistributedQueryExecutionSummary summary;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, summary));
		REQUIRE(summary.per_worker.size() == 3);
		REQUIRE(summary.total_worker_optimizer_invocations == 0);
		for (const auto &ws : summary.per_worker) {
			REQUIRE(ws.stages_executed > 0);
			REQUIRE(ws.optimizer_invocations == 0);
		}

		REQUIRE(CountParquetFilesTopLevel(out_agg) >= 3);
		REQUIRE(CountRegularFilesRecursive(fs, out_agg + "/.duckskein_staging") == 0);

		auto expected = QueryOk(ref_con, agg_select + " ORDER BY l_returnflag, l_linestatus");
		auto actual =
		    QueryOk(ref_con, "SELECT l_returnflag, l_linestatus, cnt, rev FROM read_parquet('" +
		                         EscapeSqlLiteral(out_agg + "/*.parquet") + "') ORDER BY l_returnflag, l_linestatus");
		AssertResultsBitExact(*expected, *actual, "3-node parallel COPY grouped aggregate");

		auto last_out = QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(last_out->RowCount() == 1);
		const string req_id = Cell(*last_out, 0, 0).ToString();
		REQUIRE(!req_id.empty());
		REQUIRE(Cell(*last_out, 1, 0).ToString() == "COMMITTED");
		REQUIRE(Cell(*last_out, 2, 0).GetValue<bool>());

		auto resolved =
		    QueryOk(con, "SELECT outcome, terminal FROM duckskein_resolve_write('" + EscapeSqlLiteral(req_id) + "')");
		REQUIRE(resolved->RowCount() == 1);
		REQUIRE(Cell(*resolved, 0, 0).ToString() == "COMMITTED");
		REQUIRE(Cell(*resolved, 1, 0).GetValue<bool>());
	}

	{
		// Pure scan + filter parallel copy without Coordinator gather, plus overwrite/conflict/empty checks.
		const string out_scan = (tmp.dir / "out_scan").string();
		const string scan_select =
		    "SELECT l_orderkey, l_returnflag, l_extendedprice, l_shipdate, l_comment FROM read_parquet('" +
		    EscapeSqlLiteral(lineitem_glob) + "') WHERE l_quantity >= 10";

		auto expected = QueryOk(ref_con, scan_select + " ORDER BY l_orderkey");
		auto copy_res = QueryOk(con, "COPY (" + scan_select + ") TO '" + EscapeSqlLiteral(out_scan) +
		                                 "/' (FORMAT PARQUET, COMPRESSION SNAPPY, ROW_GROUP_SIZE 256)");
		REQUIRE(Cell(*copy_res, 0, 0).GetValue<int64_t>() == static_cast<int64_t>(expected->RowCount()));
		REQUIRE(CountParquetFilesTopLevel(out_scan) == 3);
		REQUIRE(CountRegularFilesRecursive(fs, out_scan + "/.duckskein_staging") == 0);

		auto actual = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag, l_extendedprice, l_shipdate, l_comment "
		                               "FROM read_parquet('" +
		                                   EscapeSqlLiteral(out_scan + "/*.parquet") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected, *actual, "3-node parallel COPY filtered scan");

		// Second COPY without OVERWRITE fails with PARALLEL_WRITE_NOT_COMMITTED and leaves zero staging files.
		QueryExpectError(con, "COPY (" + scan_select + ") TO '" + EscapeSqlLiteral(out_scan) + "/' (FORMAT PARQUET)",
		                 "PARALLEL_WRITE_NOT_COMMITTED");
		REQUIRE(CountRegularFilesRecursive(fs, out_scan + "/.duckskein_staging") == 0);
		auto conflict_out = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(Cell(*conflict_out, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*conflict_out, 1, 0).GetValue<bool>());

		// OVERWRITE true succeeds and replaces directory contents cleanly.
		const string scan_select_small = "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                 EscapeSqlLiteral(lineitem_glob) + "') WHERE l_orderkey <= 60";
		auto expected_ovw = QueryOk(ref_con, scan_select_small + " ORDER BY l_orderkey");
		auto ovw_res = QueryOk(con, "COPY (" + scan_select_small + ") TO '" + EscapeSqlLiteral(out_scan) +
		                                "/' (FORMAT PARQUET, OVERWRITE true)");
		REQUIRE(Cell(*ovw_res, 0, 0).GetValue<int64_t>() == 60);
		REQUIRE(CountRegularFilesRecursive(fs, out_scan + "/.duckskein_staging") == 0);
		auto actual_ovw = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                       EscapeSqlLiteral(out_scan + "/*.parquet") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_ovw, *actual_ovw, "3-node parallel COPY OVERWRITE");

		// Empty result with WRITE_EMPTY_FILE false writes 0 Parquet files.
		const string out_empty = (tmp.dir / "out_empty").string();
		auto empty_res = QueryOk(con, "COPY (SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                  EscapeSqlLiteral(lineitem_glob) + "') WHERE l_orderkey < 0) TO '" +
		                                  EscapeSqlLiteral(out_empty) + "/' (FORMAT PARQUET, WRITE_EMPTY_FILE false)");
		REQUIRE(Cell(*empty_res, 0, 0).GetValue<int64_t>() == 0);
		REQUIRE(CountParquetFilesTopLevel(out_empty) == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_empty + "/.duckskein_staging") == 0);
	}

	{
		// Multi-stage distributed JOIN + Runtime Filter + parallel write.
		const string out_join = (tmp.dir / "out_join").string();
		const string join_select = "SELECT l.l_orderkey, o.o_priority, l.l_extendedprice "
		                           "FROM read_parquet('" +
		                           EscapeSqlLiteral(lineitem_glob) + "') l JOIN read_parquet('" +
		                           EscapeSqlLiteral(orders_glob) +
		                           "') o ON l.l_orderkey = o.o_orderkey WHERE o.o_priority = 'URGENT'";
		auto expected = QueryOk(ref_con, join_select + " ORDER BY l.l_orderkey");
		auto copy_res = QueryOk(con, "COPY (" + join_select + ") TO '" + EscapeSqlLiteral(out_join) +
		                                 "/' (FORMAT PARQUET, COMPRESSION ZSTD)");
		REQUIRE(Cell(*copy_res, 0, 0).GetValue<int64_t>() == static_cast<int64_t>(expected->RowCount()));
		REQUIRE(CountParquetFilesTopLevel(out_join) >= 3);
		REQUIRE(CountRegularFilesRecursive(fs, out_join + "/.duckskein_staging") == 0);

		auto actual = QueryOk(ref_con, "SELECT l_orderkey, o_priority, l_extendedprice FROM read_parquet('" +
		                                   EscapeSqlLiteral(out_join + "/*.parquet") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected, *actual, "3-node parallel COPY join with Runtime Filter");
	}

	// 2. Parallel multi-Worker write with SHARED_SPOOL upstream exchange (duckskein_exchange_mode = 'object_store').
	{
		const string out_spool = (tmp.dir / "out_spool").string();
		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlLiteral(spool_dir.string()) + "'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");

		const string agg_select = "SELECT l_returnflag, l_linestatus, count(*) AS cnt, sum(l_extendedprice) AS rev "
		                          "FROM read_parquet('" +
		                          EscapeSqlLiteral(lineitem_glob) + "') GROUP BY ALL";
		auto copy_res = QueryOk(con, "COPY (" + agg_select + ") TO '" + EscapeSqlLiteral(out_spool) +
		                                 "/' (FORMAT PARQUET, COMPRESSION ZSTD)");
		REQUIRE(Cell(*copy_res, 0, 0).GetValue<int64_t>() == 12);
		REQUIRE(CountParquetFilesTopLevel(out_spool) >= 3);
		REQUIRE(CountRegularFilesRecursive(fs, out_spool + "/.duckskein_staging") == 0);
		REQUIRE(CountRegularFilesRecursive(fs, spool_dir.string()) == 0);

		auto expected = QueryOk(ref_con, agg_select + " ORDER BY l_returnflag, l_linestatus");
		auto actual =
		    QueryOk(ref_con, "SELECT l_returnflag, l_linestatus, cnt, rev FROM read_parquet('" +
		                         EscapeSqlLiteral(out_spool + "/*.parquet") + "') ORDER BY l_returnflag, l_linestatus");
		AssertResultsBitExact(*expected, *actual, "3-node parallel COPY over SHARED_SPOOL exchange");

		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");
	}

	// 3. Mid-write Worker runtime failure leaves 0 staging files, 0 target files, and NOT_COMMITTED outcome.
	{
		const string out_fail = (tmp.dir / "out_midwrite_fail").string();
		std::filesystem::create_directories(out_fail);
		QueryExpectError(con,
		                 "COPY (SELECT l_orderkey, "
		                 "  CASE WHEN l_orderkey = 700 THEN CAST('not_a_number' AS INTEGER) ELSE l_quantity END AS q "
		                 "FROM read_parquet('" +
		                     EscapeSqlLiteral(lineitem_glob) + "')) TO '" + EscapeSqlLiteral(out_fail) +
		                     "/' (FORMAT PARQUET)",
		                 "Conversion Error: Could not convert string 'not_a_number'");

		REQUIRE(CountRegularFilesRecursive(fs, out_fail + "/.duckskein_staging") == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_fail) == 0);
		auto fail_out = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(fail_out->RowCount() == 1);
		REQUIRE(Cell(*fail_out, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*fail_out, 1, 0).GetValue<bool>());
	}

	// 4. ExecuteParallelWritePlan with LakehouseManifestCommitAdapter across 3 real OS Workers,
	//    plus FragmentForParallelWrite/BuildExplainSnapshot/validation coverage.
	{
		const auto frozen = ReadFrozenQuerySettings(*con.context);
		const auto wsettings = ReadGlobalWorkerSettings(*con.context);
		auto db_state = GetDatabaseState(*coord_db.instance);
		const auto sel = db_state->GetClusterManager().SelectCluster(frozen.execution, frozen.cluster, wsettings,
		                                                             /*refresh_probes=*/false);
		REQUIRE(sel.available_workers.size() == 3);

		// Empty target_dir and Coordinator-root (ORDER BY ... LIMIT) queries return nullptr from
		// FragmentForParallelWrite.
		const string agg_select = "SELECT l_returnflag, l_linestatus, count(*) AS cnt, sum(l_extendedprice) AS rev "
		                          "FROM read_parquet('" +
		                          EscapeSqlLiteral(lineitem_glob) + "') GROUP BY ALL";
		auto null_empty_target =
		    BuildParallelWritePlanFromSql(con, agg_select, {"l_returnflag", "l_linestatus", "cnt", "rev"}, "", "zstd",
		                                  122880ULL, true, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE,
		                                  "q_empty_target", sel.cluster_name, sel.available_workers, frozen, wsettings);
		REQUIRE(null_empty_target == nullptr);

		auto null_coord_root =
		    BuildParallelWritePlanFromSql(con,
		                                  "SELECT l_orderkey, l_extendedprice FROM read_parquet('" +
		                                      EscapeSqlLiteral(lineitem_glob) + "') ORDER BY l_orderkey DESC LIMIT 5",
		                                  {"l_orderkey", "l_extendedprice"}, (tmp.dir / "unused_topn").string(),
		                                  "snappy", 122880ULL, true, CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE,
		                                  "q_coord_root", sel.cluster_name, sel.available_workers, frozen, wsettings);
		REQUIRE(null_coord_root == nullptr);

		// Invalid plan rejections in ExecuteParallelWritePlan.
		DistributedQueryPlan invalid_plan;
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, invalid_plan); }, "INVALID_PARALLEL_WRITE_PLAN");

		DistributedQueryPlan bad_stage_plan;
		bad_stage_plan.is_parallel_write = true;
		bad_stage_plan.write_target_dir = "/tmp/dummy";
		bad_stage_plan.workers = sel.available_workers;
		bad_stage_plan.stages.resize(1);
		bad_stage_plan.stages[0].is_coordinator_root = false;
		bad_stage_plan.stages[0].worker_count = 1;
		bad_stage_plan.stages[0].output_routing.kind = StageOutputRoutingKind::GATHER;
		bad_stage_plan.parallel_write_stage_id = 0;
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, bad_stage_plan); }, "INVALID_PARALLEL_WRITE_STAGE");

		const string warehouse_dir = (tmp.dir / "lakehouse_warehouse").string();
		const string warehouse_data_dir = warehouse_dir + "/data";
		auto lh_adapter =
		    make_shared_ptr<LakehouseManifestCommitAdapter>("lakehouse.lineitem_summary", warehouse_dir, 0);

		auto make_lh_plan = [&](const string &qid) {
			auto p = BuildParallelWritePlanFromSql(con, agg_select, {"l_returnflag", "l_linestatus", "cnt", "rev"},
			                                       "lakehouse.lineitem_summary", "zstd", 65536ULL, true,
			                                       CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, qid, sel.cluster_name,
			                                       sel.available_workers, frozen, wsettings);
			REQUIRE(p != nullptr);
			REQUIRE(p->is_parallel_write);
			REQUIRE(!p->has_coordinator_root_plan);
			REQUIRE(p->stages.back().output_routing.kind == StageOutputRoutingKind::PARALLEL_PARQUET_WRITE);
			return p;
		};

		// BuildExplainSnapshot coverage including PARALLEL_PARQUET_WRITE distribution label.
		{
			auto snap_plan = make_lh_plan("q_lh_explain");
			DistributedExchangeDescriptor synthetic_pw_ex;
			synthetic_pw_ex.exchange_id = 99;
			synthetic_pw_ex.producer_stage_id = snap_plan->parallel_write_stage_id;
			synthetic_pw_ex.consumer_stage_id = snap_plan->parallel_write_stage_id;
			synthetic_pw_ex.kind = StageOutputRoutingKind::PARALLEL_PARQUET_WRITE;
			synthetic_pw_ex.producer_count = 3;
			synthetic_pw_ex.consumer_count = 3;
			snap_plan->exchanges.push_back(synthetic_pw_ex);
			const auto snap = DistributedQueryCoordinator::BuildExplainSnapshot(*con.context, *snap_plan);
			REQUIRE(snap.decision == "REMOTE");
			bool saw_pw_label = false;
			for (const auto &ex_info : snap.exchanges) {
				if (ex_info.distribution == "PARALLEL_WRITE") {
					saw_pw_label = true;
				}
			}
			REQUIRE(saw_pw_label);
		}

		// 4a. Normal Lakehouse commit across 3 real OS Workers.
		auto plan_v1 = make_lh_plan("q_lh_v1");
		uint64_t bytes_exchanged = 0;
		uint64_t worker_opt_invocations = 99;
		const auto res_v1 = ExecuteWritePlan(con, *plan_v1, lh_adapter, &bytes_exchanged, &worker_opt_invocations);
		REQUIRE(res_v1.outcome == WriteOutcomeState::COMMITTED);
		REQUIRE(res_v1.committed_version == 1);
		REQUIRE(res_v1.affected_rows == 12);
		REQUIRE(res_v1.committed_files == 3);
		REQUIRE(bytes_exchanged > 0);
		REQUIRE(worker_opt_invocations == 0);
		REQUIRE(lh_adapter->CurrentVersion() == 1);

		const auto committed_v1_files = lh_adapter->GetCurrentCommittedFiles();
		REQUIRE(committed_v1_files.size() == 3);
		string file_list_sql = "[";
		for (idx_t i = 0; i < committed_v1_files.size(); i++) {
			if (i > 0) {
				file_list_sql += ", ";
			}
			REQUIRE(fs.FileExists(committed_v1_files[i].file_path));
			file_list_sql += "'" + EscapeSqlLiteral(committed_v1_files[i].file_path) + "'";
		}
		file_list_sql += "]";

		auto expected_agg = QueryOk(ref_con, agg_select + " ORDER BY l_returnflag, l_linestatus");
		auto actual_lh_v1 = QueryOk(ref_con, "SELECT l_returnflag, l_linestatus, cnt, rev FROM read_parquet(" +
		                                         file_list_sql + ") ORDER BY l_returnflag, l_linestatus");
		AssertResultsBitExact(*expected_agg, *actual_lh_v1, "3-node Lakehouse v1 committed Parquet files");

		// 4b. POST_COMMIT_TIMEOUT_UNKNOWN -> throws COMMIT_STATE_UNKNOWN, files preserved, resolves to COMMITTED on
		//     both original and independent second connection!
		const idx_t files_before_post_unk = CountRegularFilesRecursive(fs, warehouse_data_dir);
		lh_adapter->SetNextCommitFaultMode(LakehouseCommitFaultMode::POST_COMMIT_TIMEOUT_UNKNOWN);
		auto plan_post_unk = make_lh_plan("q_lh_post_unk");
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, *plan_post_unk, lh_adapter); },
		                       "DuckSkein COMMIT_STATE_UNKNOWN:");

		REQUIRE(CountRegularFilesRecursive(fs, warehouse_data_dir) == files_before_post_unk + 3);
		REQUIRE(lh_adapter->CurrentVersion() == 2);

		auto last_unk = QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(last_unk->RowCount() == 1);
		const string post_unk_id = Cell(*last_unk, 0, 0).ToString();
		REQUIRE(Cell(*last_unk, 1, 0).ToString() == "UNKNOWN");
		REQUIRE(!Cell(*last_unk, 2, 0).GetValue<bool>());

		auto res_post_con1 = QueryOk(con, "SELECT outcome, terminal FROM duckskein_resolve_write('" +
		                                      EscapeSqlLiteral(post_unk_id) + "')");
		REQUIRE(Cell(*res_post_con1, 0, 0).ToString() == "COMMITTED");
		REQUIRE(Cell(*res_post_con1, 1, 0).GetValue<bool>());

		// Cross-connection resolution on a brand-new connection to the same DatabaseInstance.
		Connection con2(coord_db);
		auto res_post_con2 = QueryOk(con2, "SELECT outcome, terminal FROM duckskein_resolve_write('" +
		                                       EscapeSqlLiteral(post_unk_id) + "')");
		REQUIRE(Cell(*res_post_con2, 0, 0).ToString() == "COMMITTED");
		REQUIRE(Cell(*res_post_con2, 1, 0).GetValue<bool>());

		// 4c. PRE_COMMIT_TIMEOUT_UNKNOWN -> throws COMMIT_STATE_UNKNOWN, files NOT deleted, resolves to NOT_COMMITTED!
		const idx_t files_before_pre_unk = CountRegularFilesRecursive(fs, warehouse_data_dir);
		lh_adapter->SetNextCommitFaultMode(LakehouseCommitFaultMode::PRE_COMMIT_TIMEOUT_UNKNOWN);
		auto plan_pre_unk = make_lh_plan("q_lh_pre_unk");
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, *plan_pre_unk, lh_adapter); },
		                       "DuckSkein COMMIT_STATE_UNKNOWN:");

		REQUIRE(CountRegularFilesRecursive(fs, warehouse_data_dir) == files_before_pre_unk + 3);
		REQUIRE(lh_adapter->CurrentVersion() == 2);

		auto last_pre_unk =
		    QueryOk(con, "SELECT write_request_id, outcome, terminal FROM duckskein_last_write_outcome()");
		const string pre_unk_id = Cell(*last_pre_unk, 0, 0).ToString();
		REQUIRE(Cell(*last_pre_unk, 1, 0).ToString() == "UNKNOWN");
		REQUIRE(!Cell(*last_pre_unk, 2, 0).GetValue<bool>());

		auto res_pre_unk = QueryOk(con2, "SELECT outcome, terminal FROM duckskein_resolve_write('" +
		                                     EscapeSqlLiteral(pre_unk_id) + "')");
		REQUIRE(Cell(*res_pre_unk, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*res_pre_unk, 1, 0).GetValue<bool>());

		// 4d. OCC_VERSION_CONFLICT -> throws SNAPSHOT_INVALID [PARALLEL_WRITE_NOT_COMMITTED], cleans up staging files!
		const idx_t files_before_occ = CountRegularFilesRecursive(fs, warehouse_data_dir);
		lh_adapter->SetExpectedBaseVersion(0); // Current version is 2.
		auto plan_occ = make_lh_plan("q_lh_occ");
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, *plan_occ, lh_adapter); }, "OCC_VERSION_CONFLICT");

		REQUIRE(CountRegularFilesRecursive(fs, warehouse_data_dir) == files_before_occ);
		REQUIRE(lh_adapter->CurrentVersion() == 2);
		auto last_occ = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(Cell(*last_occ, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*last_occ, 1, 0).GetValue<bool>());
	}

	// 5. Explicit transaction fallback, single-file fallback, and Coordinator-root (ORDER BY ... LIMIT) fallback.
	{
		const string agg_select = "SELECT l_returnflag, l_linestatus, count(*) AS cnt, sum(l_extendedprice) AS rev "
		                          "FROM read_parquet('" +
		                          EscapeSqlLiteral(lineitem_glob) + "') GROUP BY ALL";
		auto expected_agg = QueryOk(ref_con, agg_select + " ORDER BY l_returnflag, l_linestatus");

		// Explicit transaction fallback: must bypass parallel write and execute natively.
		const string out_tx = (tmp.dir / "out_explicit_tx").string();
		QueryOk(con, "BEGIN TRANSACTION");
		QueryOk(con, "COPY (" + agg_select + ") TO '" + EscapeSqlLiteral(out_tx) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true)");
		QueryOk(con, "COMMIT");
		REQUIRE(!fs.DirectoryExists(out_tx + "/.duckskein_staging"));
		auto actual_tx =
		    QueryOk(ref_con, "SELECT l_returnflag, l_linestatus, cnt, rev FROM read_parquet('" +
		                         EscapeSqlLiteral(out_tx + "/*.parquet") + "') ORDER BY l_returnflag, l_linestatus");
		AssertResultsBitExact(*expected_agg, *actual_tx, "Explicit transaction native COPY fallback");

		// Single-file fallback: must write one regular Parquet file natively.
		const string out_single = (tmp.dir / "single_out.parquet").string();
		const string single_select = "SELECT l_orderkey, l_extendedprice FROM read_parquet('" +
		                             EscapeSqlLiteral(lineitem_glob) + "') WHERE l_orderkey <= 40";
		auto expected_single = QueryOk(ref_con, single_select + " ORDER BY l_orderkey");
		auto single_res =
		    QueryOk(con, "COPY (" + single_select + ") TO '" + EscapeSqlLiteral(out_single) + "' (FORMAT PARQUET)");
		REQUIRE(Cell(*single_res, 0, 0).GetValue<int64_t>() == 40);
		REQUIRE(fs.FileExists(out_single));
		auto actual_single = QueryOk(ref_con, "SELECT l_orderkey, l_extendedprice FROM read_parquet('" +
		                                          EscapeSqlLiteral(out_single) + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_single, *actual_single, "Single-file native COPY fallback");

		// The Coordinator merges ORDER BY ... LIMIT 5, so DuckDB writes the result: in `auto`, but not in `force`.
		const string out_topn = (tmp.dir / "out_topn_fallback").string();
		const string topn_select = "SELECT l_orderkey, l_extendedprice FROM read_parquet('" +
		                           EscapeSqlLiteral(lineitem_glob) + "') ORDER BY l_orderkey DESC LIMIT 5";
		auto expected_topn = QueryOk(ref_con, topn_select);
		const string topn_copy = "COPY (" + topn_select + ") TO '" + EscapeSqlLiteral(out_topn) +
		                         "' (FORMAT PARQUET, PER_THREAD_OUTPUT true)";
		QueryExpectError(con, topn_copy, "UNSUPPORTED_STATEMENT: [NO_DISTRIBUTED_PLAN] the Coordinator produces");
		const auto copy_to_topn = [&](const string &select) {
			return "COPY (" + select + ") TO '" + EscapeSqlLiteral(out_topn) +
			       "' (FORMAT PARQUET, PER_THREAD_OUTPUT true)";
		};
		QueryOk(con, "CREATE TEMP TABLE local_rows AS SELECT 1 AS i");
		QueryExpectError(con, copy_to_topn("FROM local_rows"),
		                 "UNSUPPORTED_STATEMENT: [NO_DISTRIBUTED_PLAN] the statement reads a temporary table");
		QueryExpectError(con,
		                 copy_to_topn("SELECT in_search_path('memory', l_comment) AS v FROM read_parquet('" +
		                              EscapeSqlLiteral(lineitem_glob) + "')"),
		                 "reads the session, which a plan does not hold");
		REQUIRE(!fs.DirectoryExists(out_topn));
		QueryOk(con, "SET duckskein_execution = 'auto'");
		QueryOk(con, topn_copy);
		QueryOk(con, "SET duckskein_execution = 'force'");
		REQUIRE(!fs.DirectoryExists(out_topn + "/.duckskein_staging"));
		auto actual_topn =
		    QueryOk(ref_con, "SELECT l_orderkey, l_extendedprice FROM read_parquet('" +
		                         EscapeSqlLiteral(out_topn + "/*.parquet") + "') ORDER BY l_orderkey DESC");
		AssertResultsBitExact(*expected_topn, *actual_topn, "Coordinator-root TopN native COPY fallback");
	}

	// 6. Killed OS Worker process triggers clean error propagation, zero staged/target files, and NOT_COMMITTED.
	{
		// The coordinator must still believe that the worker lives. Otherwise it plans without it, and COPY succeeds.
		auto &cluster_manager = GetDatabaseState(*coord_db.instance)->GetClusterManager();
		cluster_manager.SetProbeCacheTtlMs(NumericLimits<int64_t>::Maximum());
		workers.back()->Stop();
		const string out_dead = (tmp.dir / "out_dead_worker").string();
		std::filesystem::create_directories(out_dead);
		QueryExpectError(con,
		                 "COPY (SELECT l_orderkey, l_returnflag FROM read_parquet('" + EscapeSqlLiteral(lineitem_glob) +
		                     "')) TO '" + EscapeSqlLiteral(out_dead) + "/' (FORMAT PARQUET)",
		                 "WORKER_UNAVAILABLE: [CONNECT_FAILED]");
		REQUIRE(CountRegularFilesRecursive(fs, out_dead + "/.duckskein_staging") == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_dead) == 0);
		auto dead_out = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(Cell(*dead_out, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*dead_out, 1, 0).GetValue<bool>());
	}
}

//===--------------------------------------------------------------------===//
// Level-3 Review Regression Tests: C-3-1, C-3-2, C-3-3, C-3-4a/b/c, C-3-5
//===--------------------------------------------------------------------===//

TEST_CASE("Parallel writer Level-3 review regressions: options, lifetime, rollback, paths, JSON, cold restart, and "
          "resolver parity",
          "[duckskein][provider][parallel_writer]") {
	ScopedTempDir tmp("duckskein_pw_l3_unit");

	SECTION("C-3-1: IsSupportedParallelParquetCopyOptions whitelist and DirectoryParquetCommitAdapter COPY_APPEND "
	        "collision safety") {
		case_insensitive_map_t<vector<Value>> empty_opts;
		REQUIRE(IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT, empty_opts));
		REQUIRE(IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_OVERWRITE, empty_opts));
		REQUIRE(IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE, empty_opts));
		REQUIRE(!IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_APPEND, empty_opts));

		case_insensitive_map_t<vector<Value>> supported_opts;
		supported_opts["FORMAT"] = {Value("parquet")};
		supported_opts["COMPRESSION"] = {Value("zstd")};
		supported_opts["CODEC"] = {Value("snappy")};
		supported_opts["ROW_GROUP_SIZE"] = {Value::UBIGINT(10000)};
		supported_opts["PER_THREAD_OUTPUT"] = {Value::BOOLEAN(true)};
		supported_opts["OVERWRITE"] = {Value::BOOLEAN(true)};
		supported_opts["OVERWRITE_OR_IGNORE"] = {Value::BOOLEAN(false)};
		REQUIRE(IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_OVERWRITE, supported_opts));

		const vector<string> unsupported_keys = {"encryption_config", "filename_pattern", "field_ids",
		                                         "kv_metadata",       "file_extension",   "parquet_version",
		                                         "compression_level", "shredding",        "write_bloom_filter",
		                                         "write_page_index",  "use_tmp_file",     "dictionary_size_limit"};
		for (const auto &bad_key : unsupported_keys) {
			INFO("Unsupported COPY option: " << bad_key);
			case_insensitive_map_t<vector<Value>> opts = supported_opts;
			opts[bad_key] = {Value("x")};
			REQUIRE(!IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT, opts));

			identifier_map_t<vector<Value>> id_opts;
			id_opts[Identifier(bad_key)] = {Value("x")};
			REQUIRE(!IsSupportedParallelParquetCopyOptions(CopyOverwriteMode::COPY_ERROR_ON_CONFLICT, id_opts));
		}

		// Direct DirectoryParquetCommitAdapter::Commit under COPY_APPEND must refuse to delete a colliding file.
		DuckDB db(nullptr);
		Connection con(db);
		auto &fs = FileSystem::GetFileSystem(*con.context);
		const string target = (tmp.dir / "c31_append_direct").string();
		std::filesystem::create_directories(target);
		const auto existing_path = std::filesystem::path(target) / "part_0_0.parquet";
		WriteDummyFile(existing_path, "precious_existing_append_data");

		DirectoryParquetCommitAdapter append_adapter(CopyOverwriteMode::COPY_APPEND);
		const string req_id = "dsk-wr-c31-append-collision";
		const string staging = append_adapter.BeginWrite(fs, req_id, target);
		const string staged_file = fs.JoinPath(staging, "part_0_0.parquet");
		WriteDummyFile(staged_file, "new_colliding_data");
		WrittenFileEntry e0 {0, 0, staged_file, "part_0_0.parquet", 5, 18, ComputeFileSha256Hex(fs, staged_file)};
		const auto ws =
		    ValidateAndSealWriteSet(req_id, target, staging, 1, {MakeSignedTaskManifest(req_id, 0, staging, {e0})});

		const auto res = append_adapter.Commit(fs, req_id, target, ws);
		REQUIRE(res.outcome == WriteOutcomeState::NOT_COMMITTED);
		REQUIRE(res.safe_error_message.find("COPY_APPEND_CONFLICT") != string::npos);
		REQUIRE(ReadFileBytes(existing_path) == "precious_existing_append_data");
		append_adapter.AbortBestEffort(fs, req_id, staging);
	}

	SECTION(
	    "C-3-2: LakehouseManifestCommitAdapter resolver survives connection/adapter destruction without clobbering") {
		DuckDB db(nullptr);
		LoadDuckSkeinFull(db);
		const string wh1 = (tmp.dir / "c32_wh1").string();
		const string wh2 = (tmp.dir / "c32_wh2").string();

		{
			Connection con1(db);
			auto &fs1 = FileSystem::GetFileSystem(*con1.context);
			LakehouseManifestCommitAdapter adapter1("lakehouse.table_one", wh1, 0);
			adapter1.RegisterWithWriteCoordinator(*db.instance, fs1);

			const string dir1 = adapter1.BeginWrite(fs1, "dsk-wr-c32-tbl1", "lakehouse.table_one");
			const string f1 = fs1.JoinPath(dir1, "part_0_0.parquet");
			WriteDummyFile(f1, "table_one_payload");
			WrittenFileEntry e1 {0, 0, f1, "part_0_0.parquet", 7, 17, ComputeFileSha256Hex(fs1, f1)};
			const auto ws1 = ValidateAndSealWriteSet("dsk-wr-c32-tbl1", "lakehouse.table_one", dir1, 1,
			                                         {MakeSignedTaskManifest("dsk-wr-c32-tbl1", 0, dir1, {e1})});
			REQUIRE(adapter1.Commit(fs1, "dsk-wr-c32-tbl1", "lakehouse.table_one", ws1).outcome ==
			        WriteOutcomeState::COMMITTED);
			// Both con1 (and its context FileSystem) and adapter1 are destroyed on scope exit.
		}

		{
			Connection con_tmp(db);
			auto &fs_tmp = FileSystem::GetFileSystem(*con_tmp.context);
			LakehouseManifestCommitAdapter adapter2("lakehouse.table_two", wh2, 0);
			adapter2.RegisterWithWriteCoordinator(*db.instance, fs_tmp);

			const string dir2 = adapter2.BeginWrite(fs_tmp, "dsk-wr-c32-tbl2", "lakehouse.table_two");
			const string f2 = fs_tmp.JoinPath(dir2, "part_0_0.parquet");
			WriteDummyFile(f2, "table_two_payload");
			WrittenFileEntry e2 {0, 0, f2, "part_0_0.parquet", 9, 17, ComputeFileSha256Hex(fs_tmp, f2)};
			const auto ws2 = ValidateAndSealWriteSet("dsk-wr-c32-tbl2", "lakehouse.table_two", dir2, 1,
			                                         {MakeSignedTaskManifest("dsk-wr-c32-tbl2", 0, dir2, {e2})});
			REQUIRE(adapter2.Commit(fs_tmp, "dsk-wr-c32-tbl2", "lakehouse.table_two", ws2).outcome ==
			        WriteOutcomeState::COMMITTED);
		}

		// Both tables must resolve cleanly on a new connection with zero UAF and zero resolver clobbering.
		Connection con2(db);
		auto r1 =
		    QueryOk(con2, "SELECT write_request_id, outcome, terminal FROM duckskein_resolve_write('dsk-wr-c32-tbl1')");
		REQUIRE(r1->RowCount() == 1);
		REQUIRE(Cell(*r1, 0, 0).ToString() == "dsk-wr-c32-tbl1");
		REQUIRE(Cell(*r1, 1, 0).ToString() == "COMMITTED");
		REQUIRE(Cell(*r1, 2, 0).GetValue<bool>());

		auto r2 =
		    QueryOk(con2, "SELECT write_request_id, outcome, terminal FROM duckskein_resolve_write('dsk-wr-c32-tbl2')");
		REQUIRE(r2->RowCount() == 1);
		REQUIRE(Cell(*r2, 0, 0).ToString() == "dsk-wr-c32-tbl2");
		REQUIRE(Cell(*r2, 1, 0).ToString() == "COMMITTED");
		REQUIRE(Cell(*r2, 2, 0).GetValue<bool>());
	}

	SECTION("C-3-3: DirectoryParquetCommitAdapter backup/rollback preserves pre-existing data and reports UNKNOWN on "
	        "failed rollback") {
		DuckDB db(nullptr);
		Connection con(db);
		auto &fs = FileSystem::GetFileSystem(*con.context);

		// 3a. COPY_OVERWRITE fails at receipt write (.duckskein_receipts is a regular file blocker):
		//     both precious.parquet and part_0_0.parquet MUST be restored intact.
		{
			const string target = (tmp.dir / "c33_overwrite_restore").string();
			std::filesystem::create_directories(target);
			WriteDummyFile(std::filesystem::path(target) / "precious.parquet", "precious_v0");
			WriteDummyFile(std::filesystem::path(target) / "part_0_0.parquet", "old_part0_v0");
			WriteDummyFile(std::filesystem::path(target) / ".duckskein_receipts", "blocker_file");

			DirectoryParquetCommitAdapter adapter(CopyOverwriteMode::COPY_OVERWRITE);
			const string req_id = "dsk-wr-c33-ovw-fail";
			const string staging = adapter.BeginWrite(fs, req_id, target);
			const string s0 = fs.JoinPath(staging, "part_0_0.parquet");
			const string s1 = fs.JoinPath(staging, "part_1_0.parquet");
			WriteDummyFile(s0, "new_part0_v1");
			WriteDummyFile(s1, "new_part1_v1");
			WrittenFileEntry e0 {0, 0, s0, "part_0_0.parquet", 10, 12, ComputeFileSha256Hex(fs, s0)};
			WrittenFileEntry e1 {0, 1, s1, "part_1_0.parquet", 10, 12, ComputeFileSha256Hex(fs, s1)};
			const auto ws = ValidateAndSealWriteSet(
			    req_id, target, staging, 2,
			    {MakeSignedTaskManifest(req_id, 0, staging, {e0}), MakeSignedTaskManifest(req_id, 1, staging, {e1})});

			const auto res = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(res.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(ReadFileBytes(std::filesystem::path(target) / "precious.parquet") == "precious_v0");
			REQUIRE(ReadFileBytes(std::filesystem::path(target) / "part_0_0.parquet") == "old_part0_v0");
			REQUIRE(!fs.FileExists(target + "/part_1_0.parquet"));
			REQUIRE(!fs.DirectoryExists(target + "/.duckskein_backup_" + req_id));
			adapter.AbortBestEffort(fs, req_id, staging);
		}

		// 3b. COPY_OVERWRITE_OR_IGNORE fails mid-promotion (directory blocker at part_1_0.parquet):
		//     pre-existing precious.parquet and colliding part_0_0.parquet MUST be restored intact.
		{
			const string target = (tmp.dir / "c33_ignore_restore").string();
			std::filesystem::create_directories(target);
			WriteDummyFile(std::filesystem::path(target) / "precious.parquet", "precious_ign");
			WriteDummyFile(std::filesystem::path(target) / "part_0_0.parquet", "old_part0_ign");
			WriteDummyFile(std::filesystem::path(target) / "part_1_0.parquet" / "blocker", "dir_blocker");

			DirectoryParquetCommitAdapter adapter(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
			const string req_id = "dsk-wr-c33-ign-fail";
			const string staging = adapter.BeginWrite(fs, req_id, target);
			const string s0 = fs.JoinPath(staging, "part_0_0.parquet");
			const string s1 = fs.JoinPath(staging, "part_1_0.parquet");
			WriteDummyFile(s0, "new_part0_ign");
			WriteDummyFile(s1, "new_part1_ign");
			WrittenFileEntry e0 {0, 0, s0, "part_0_0.parquet", 10, 13, ComputeFileSha256Hex(fs, s0)};
			WrittenFileEntry e1 {0, 1, s1, "part_1_0.parquet", 10, 13, ComputeFileSha256Hex(fs, s1)};
			const auto ws = ValidateAndSealWriteSet(
			    req_id, target, staging, 2,
			    {MakeSignedTaskManifest(req_id, 0, staging, {e0}), MakeSignedTaskManifest(req_id, 1, staging, {e1})});

			const auto res = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(res.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(ReadFileBytes(std::filesystem::path(target) / "precious.parquet") == "precious_ign");
			REQUIRE(ReadFileBytes(std::filesystem::path(target) / "part_0_0.parquet") == "old_part0_ign");
			REQUIRE(!fs.DirectoryExists(target + "/.duckskein_backup_" + req_id));
			adapter.AbortBestEffort(fs, req_id, staging);
		}

		// 3c. Forced rollback failure must return UNKNOWN (NOT NOT_COMMITTED) with staging & backup preserved.
		{
			const string target = (tmp.dir / "c33_rollback_unknown").string();
			std::filesystem::create_directories(target);
			WriteDummyFile(std::filesystem::path(target) / "precious.parquet", "precious_rb");

			DirectoryParquetCommitAdapter adapter(CopyOverwriteMode::COPY_OVERWRITE);
			const string req_id = "dsk-wr-c33-rb-fail";
			const string staging = adapter.BeginWrite(fs, req_id, target);
			const string s0 = fs.JoinPath(staging, "part_0_0.parquet");
			const string s1 = fs.JoinPath(staging, "part_1_0.parquet");
			WriteDummyFile(s0, "new_part0_rb");
			WriteDummyFile(s1, "new_part1_rb");
			WrittenFileEntry e0 {0, 0, s0, "part_0_0.parquet", 10, 12, ComputeFileSha256Hex(fs, s0)};
			WrittenFileEntry e1 {0, 1, s1, "part_1_0.parquet", 10, 12, ComputeFileSha256Hex(fs, s1)};
			const auto ws = ValidateAndSealWriteSet(
			    req_id, target, staging, 2,
			    {MakeSignedTaskManifest(req_id, 0, staging, {e0}), MakeSignedTaskManifest(req_id, 1, staging, {e1})});

			FaultInjectingLocalFileSystem fault_fs;
			fault_fs.on_move_file = [&](const string &src, const string &dst) {
				// Fail promotion of the second shard, then fail rollback move back to staging.
				if (src == s1) {
					throw IOException("Injected mid-promote I/O failure on shard 1");
				}
				if (dst == s0) {
					throw IOException("Injected rollback I/O failure on shard 0");
				}
			};

			const auto res = adapter.Commit(fault_fs, req_id, target, ws);
			REQUIRE(res.outcome == WriteOutcomeState::UNKNOWN);
			REQUIRE(res.safe_error_message.find("COMMIT_ROLLBACK_INCOMPLETE") != string::npos);
			REQUIRE(LakehouseManifestCommitAdapter::ToCoreSeam13Outcome(res).state == CommitOutcomeState::UNKNOWN);
		}
	}

	SECTION("C-3-4a: Path dot-segment canonicalization blocks namespace alias and duplicate staged path bypass") {
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/ns/.", "/tmp/ns"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/ns/./", "/tmp/ns"));
		REQUIRE(!IsPathStrictlyInsideNamespace("/tmp/ns/./.", "/tmp/ns"));
		REQUIRE(IsPathStrictlyInsideNamespace("/tmp/ns/./part_0.parquet", "/tmp/ns"));

		const string ns = "/tmp/ns";
		const string sha = ComputeSha256Hex("c34a", "dot");
		WrittenFileEntry e0 {0, 0, ns + "/part_0.parquet", "part_0_0.parquet", 5, 50, sha};
		WrittenFileEntry e1 {0, 1, ns + "/./part_0.parquet", "part_1_0.parquet", 5, 50, sha};
		const auto m0 = MakeSignedTaskManifest("dsk-wr-c34a", 0, ns, {e0});
		const auto m1 = MakeSignedTaskManifest("dsk-wr-c34a", 1, ns, {e1});
		ExpectThrowsContaining([&]() { (void)ValidateAndSealWriteSet("dsk-wr-c34a", "/tmp/out", ns, 2, {m0, m1}); },
		                       "DUPLICATE_STAGED_FILE_PATH");
	}

	SECTION("C-3-4b: Receipt JSON unescaping, pretty-printed whitespace, and numeric trailing-garbage rejection") {
		DuckDB db(nullptr);
		Connection con(db);
		auto &fs = FileSystem::GetFileSystem(*con.context);
		const string target = (tmp.dir / "c34b_json").string();
		DirectoryParquetCommitAdapter adapter(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);

		// 1. Escaped control characters in content_id round-trip cleanly through FormatDirectoryReceiptJson + replay.
		{
			const string req_id = "dsk-wr-c34b-esc";
			const string staging = adapter.BeginWrite(fs, req_id, target);
			const string p0 = fs.JoinPath(staging, "part_0_0.parquet");
			WriteDummyFile(p0, "esc_body");
			WrittenFileEntry e0 {0, 0, p0, "part_0_0.parquet", 11, 8, ComputeFileSha256Hex(fs, p0)};
			ValidatedWriteSet ws =
			    ValidateAndSealWriteSet(req_id, target, staging, 1, {MakeSignedTaskManifest(req_id, 0, staging, {e0})});
			ws.content_id = string("a\nb\rc\td\be\ff\x01z", 13);

			const auto first = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(first.outcome == WriteOutcomeState::COMMITTED);
			const auto replay = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(replay.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(replay.affected_rows == 11);
		}

		// 2. Pretty-printed receipt JSON with whitespace/newlines around ':' parses all fields accurately.
		{
			const string req_id = "dsk-wr-c34b-pretty";
			ValidatedWriteSet ws;
			ws.write_request_id = req_id;
			ws.target = target;
			ws.total_rows = 10;
			ws.total_bytes = 20;
			ws.content_id = "pretty_content_id_123";

			const string pretty_json = "{\n"
			                           "  \"write_request_id\" : \"" +
			                           req_id +
			                           "\",\n"
			                           "  \"outcome\" : \"COMMITTED\",\n"
			                           "  \"content_id\" : \n    \"pretty_content_id_123\",\n"
			                           "  \"affected_rows\" : 77,\n"
			                           "  \"committed_files\" : 3,\n"
			                           "  \"committed_bytes\" : 999\n"
			                           "}\n";
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(target, req_id), pretty_json);

			const auto replay = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(replay.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(replay.affected_rows == 77);
			REQUIRE(replay.committed_files == 3);
			REQUIRE(replay.committed_bytes == 999);
		}

		// 3. Strict RFC 8259 yyjson receipt validation: malformed numeric syntax (42corrupt), trailing garbage,
		//    empty/non-object JSON, and nested-object key shadowing are strictly rejected; wrong-typed numeric fields
		//    on otherwise valid JSON fall back to write-set totals.
		{
			const string req_id = "dsk-wr-c34b-garbage";
			ValidatedWriteSet ws;
			ws.write_request_id = req_id;
			ws.target = target;
			ws.total_rows = 30;
			ws.total_bytes = 400;
			ws.files.resize(2);
			ws.files[0].final_file_name = "part_0_0.parquet";
			ws.files[1].final_file_name = "part_1_0.parquet";
			ws.content_id = "garbage_u64_cid";

			// Invalid JSON syntax (`42corrupt`) is strictly rejected by yyjson (never trusted as COMMITTED).
			const string syntax_err_json =
			    "{\"write_request_id\":\"" + req_id +
			    "\",\"outcome\":\"COMMITTED\",\"content_id\":\"garbage_u64_cid\",\"affected_rows\":42corrupt,"
			    "\"committed_files\":9bad,\"committed_bytes\":123xyz}";
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(target, req_id), syntax_err_json);
			const auto syntax_res = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(syntax_res.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(syntax_res.safe_error_message.find("IDEMPOTENCY_REQUEST_CONFLICT") != string::npos);
			REQUIRE(adapter.LookupOutcome(fs, req_id, target).outcome == WriteOutcomeState::NOT_COMMITTED);

			// Valid JSON with non-uint64 numeric types (-5, 1.5, "9bad") falls back to write-set totals.
			const string bad_type_id = "dsk-wr-c34b-wrong-types";
			ws.write_request_id = bad_type_id;
			const string bad_type_json =
			    "{\"write_request_id\":\"" + bad_type_id +
			    "\",\"outcome\":\"COMMITTED\",\"content_id\":\"garbage_u64_cid\",\"affected_rows\":-5,"
			    "\"committed_files\":1.5,\"committed_bytes\":\"123\"}";
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(target, bad_type_id), bad_type_json);
			const auto replay = adapter.Commit(fs, bad_type_id, target, ws);
			REQUIRE(replay.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(replay.affected_rows == 30);
			REQUIRE(replay.committed_files == 2);
			REQUIRE(replay.committed_bytes == 400);

			// Nested-object key shadowing, trailing garbage, non-object JSON, and empty receipts must NEVER spoof
			// COMMITTED.
			const vector<std::pair<string, string>> spoof_cases = {
			    {"dsk-wr-c34b-nested",
			     "{\"nested\":{\"write_request_id\":\"dsk-wr-c34b-nested\",\"outcome\":\"COMMITTED\"},"
			     "\"write_request_id\":\"dsk-wr-c34b-nested\",\"outcome\":\"NOT_COMMITTED\"}"},
			    {"dsk-wr-c34b-trailing",
			     "{\"write_request_id\":\"dsk-wr-c34b-trailing\",\"outcome\":\"COMMITTED\"} trailing"},
			    {"dsk-wr-c34b-array", "[\"dsk-wr-c34b-array\",\"COMMITTED\"]"},
			    {"dsk-wr-c34b-empty", ""},
			    {"dsk-wr-c34b-nonstr", "{\"write_request_id\":\"dsk-wr-c34b-nonstr\",\"outcome\":123}"},
			};
			for (const auto &sc : spoof_cases) {
				WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(target, sc.first), sc.second);
				const auto looked = adapter.LookupOutcome(fs, sc.first, target);
				REQUIRE(looked.outcome == WriteOutcomeState::NOT_COMMITTED);
			}
		}

		// 4. Escaped quotes/slashes, multi-byte \uXXXX UTF-8 (lowercase/uppercase hex), escaped key token skipping,
		//    and rejection of malformed JSON string escapes (lone surrogate, truncated \u, bad hex, raw control char).
		{
			const string req_id = "dsk-wr-c34b-unicode";
			ValidatedWriteSet ws;
			ws.write_request_id = req_id;
			ws.target = target;
			ws.total_rows = 5;
			ws.total_bytes = 50;
			// Expected unescaped string: q"b\s/ + U+00A9 (0xC2 0xA9) + U+20AC (0xE2 0x82 0xAC)
			ws.content_id = "q\"b\\s/\xC2\xA9\xE2\x82\xAC";
			const string unicode_json = "{\"write_request_id\":\"" + req_id +
			                            "\",\"outcome\":\"COMMITTED\","
			                            "\"note\":\"ignored \\\"content_id\\\": \\\"fake\\\"\","
			                            "\"content_id\":\"q\\\"b\\\\s\\/\\u00a9\\u20AC\","
			                            "\"affected_rows\":5,\"committed_files\":1,\"committed_bytes\":50}";
			WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(target, req_id), unicode_json);
			const auto replay = adapter.Commit(fs, req_id, target, ws);
			REQUIRE(replay.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(replay.affected_rows == 5);

			// Malformed JSON escapes must fail string parsing cleanly (returning IDEMPOTENCY_REQUEST_CONFLICT).
			const vector<string> bad_jsons = {
			    "{\"content_id\":\"\\uD800\"}",       // lone UTF-16 surrogate
			    "{\"content_id\":\"\\u12\"}",         // truncated \uXXXX
			    "{\"content_id\":\"\\u123G\"}",       // invalid hex digit
			    "{\"content_id\":\"\\q\"}",           // unknown escape letter
			    string("{\"content_id\":\"a\x01\"}"), // unescaped control byte
			    "{\"content_id\":\"abc\\",            // truncated trailing backslash
			};
			for (idx_t i = 0; i < bad_jsons.size(); i++) {
				const string bad_id = "dsk-wr-c34b-bad-" + std::to_string(i);
				ValidatedWriteSet bad_ws;
				bad_ws.write_request_id = bad_id;
				bad_ws.target = target;
				bad_ws.content_id = "valid_cid";
				WriteDummyFile(DirectoryParquetCommitAdapter::BuildReceiptPath(target, bad_id), bad_jsons[i]);
				const auto bad_res = adapter.Commit(fs, bad_id, target, bad_ws);
				REQUIRE(bad_res.outcome == WriteOutcomeState::NOT_COMMITTED);
				REQUIRE(bad_res.safe_error_message.find("IDEMPOTENCY_REQUEST_CONFLICT") != string::npos);
			}
		}
	}

	SECTION("C-3-4c: LakehouseManifestCommitAdapter cold restart idempotency, OCC, and receipt-less v1.json recovery") {
		DuckDB db(nullptr);
		Connection con(db);
		auto &fs = FileSystem::GetFileSystem(*con.context);
		const string warehouse = (tmp.dir / "c34c_cold_wh").string();
		const string table_id = "lakehouse.cold_orders";

		auto make_set = [&](LakehouseManifestCommitAdapter &ad, const string &req_id,
		                    const string &body) -> ValidatedWriteSet {
			const string dir = ad.BeginWrite(fs, req_id, table_id);
			const string f0 = fs.JoinPath(dir, "part_0_0.parquet");
			WriteDummyFile(f0, body);
			WrittenFileEntry e0 {0, 0, f0, "part_0_0.parquet", 25, body.size(), ComputeFileSha256Hex(fs, f0)};
			return ValidateAndSealWriteSet(req_id, table_id, dir, 1, {MakeSignedTaskManifest(req_id, 0, dir, {e0})});
		};

		ValidatedWriteSet ws1;
		{
			LakehouseManifestCommitAdapter adapter1(table_id, warehouse, 0);
			ws1 = make_set(adapter1, "dsk-wr-cold-1", "cold_snap_v1");
			const auto r1 = adapter1.Commit(fs, "dsk-wr-cold-1", table_id, ws1);
			REQUIRE(r1.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(r1.committed_version == 1);
			REQUIRE(fs.FileExists(warehouse + "/metadata/v1.json"));
			REQUIRE(fs.FileExists(warehouse + "/metadata/receipt_dsk-wr-cold-1.json"));
		}

		// Cold adapter 2 over same warehouse: replay idempotency, conflict detection, and OCC against durable v1.json.
		{
			LakehouseManifestCommitAdapter adapter2(table_id, warehouse, 0);

			const auto replay_ok = adapter2.Commit(fs, "dsk-wr-cold-1", table_id, ws1);
			REQUIRE(replay_ok.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(replay_ok.committed_version == 1);
			REQUIRE(!fs.FileExists(warehouse + "/metadata/v2.json"));

			ValidatedWriteSet ws1_diff = ws1;
			ws1_diff.content_id = string(64, 'c');
			const auto replay_conflict = adapter2.Commit(fs, "dsk-wr-cold-1", table_id, ws1_diff);
			REQUIRE(replay_conflict.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(replay_conflict.safe_error_message.find("IDEMPOTENCY_REQUEST_CONFLICT") != string::npos);
			REQUIRE(!fs.FileExists(warehouse + "/metadata/v2.json"));

			// Stale expected_base_version = 0 must fail OCC against durable v1.
			adapter2.SetExpectedBaseVersion(0);
			const auto ws2 = make_set(adapter2, "dsk-wr-cold-2", "cold_snap_v2");
			const auto occ_fail = adapter2.Commit(fs, "dsk-wr-cold-2", table_id, ws2);
			REQUIRE(occ_fail.outcome == WriteOutcomeState::NOT_COMMITTED);
			REQUIRE(occ_fail.safe_error_message.find("OCC_VERSION_CONFLICT") != string::npos);
			REQUIRE(!fs.FileExists(warehouse + "/metadata/v2.json"));

			// Matching expected_base_version = 1 advances cleanly to v2.json.
			adapter2.SetExpectedBaseVersion(1);
			const auto r2 = adapter2.Commit(fs, "dsk-wr-cold-2", table_id, ws2);
			REQUIRE(r2.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(r2.committed_version == 2);
			REQUIRE(fs.FileExists(warehouse + "/metadata/v2.json"));
		}

		// Delete metadata/receipt_dsk-wr-cold-1.json while metadata/v1.json remains on disk:
		// cold LookupOutcome AND cold replay Commit MUST still resolve to COMMITTED@v1 with no v3.json!
		fs.TryRemoveFile(warehouse + "/metadata/receipt_dsk-wr-cold-1.json");
		REQUIRE(!fs.FileExists(warehouse + "/metadata/receipt_dsk-wr-cold-1.json"));
		REQUIRE(fs.FileExists(warehouse + "/metadata/v1.json"));
		{
			LakehouseManifestCommitAdapter adapter3(table_id, warehouse, 0);
			const auto lookup = adapter3.LookupOutcome(fs, "dsk-wr-cold-1", table_id);
			REQUIRE(lookup.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(lookup.terminal);

			const auto replay_no_rcpt = adapter3.Commit(fs, "dsk-wr-cold-1", table_id, ws1);
			REQUIRE(replay_no_rcpt.outcome == WriteOutcomeState::COMMITTED);
			REQUIRE(replay_no_rcpt.committed_version == 1);
			REQUIRE(!fs.FileExists(warehouse + "/metadata/v3.json"));
		}
	}

	SECTION("C-3-5: Fresh-instance target-scoped resolution, SetWriteResolver parity, and non-canonical outcome "
	        "timeline") {
		const string dir_target = (tmp.dir / "c35_dir_target").string();
		const string lh_wh = (tmp.dir / "c35_lh_wh").string();

		// Commit durable receipts on a first DatabaseInstance, then destroy it completely.
		{
			DuckDB writer_db(nullptr);
			Connection wcon(writer_db);
			auto &wfs = FileSystem::GetFileSystem(*wcon.context);

			DirectoryParquetCommitAdapter dir_ad(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
			const string stg = dir_ad.BeginWrite(wfs, "dsk-wr-c35-dir", dir_target);
			const string fp = wfs.JoinPath(stg, "part_0_0.parquet");
			WriteDummyFile(fp, "dir_payload");
			WrittenFileEntry e0 {0, 0, fp, "part_0_0.parquet", 4, 11, ComputeFileSha256Hex(wfs, fp)};
			const auto dws = ValidateAndSealWriteSet("dsk-wr-c35-dir", dir_target, stg, 1,
			                                         {MakeSignedTaskManifest("dsk-wr-c35-dir", 0, stg, {e0})});
			REQUIRE(dir_ad.Commit(wfs, "dsk-wr-c35-dir", dir_target, dws).outcome == WriteOutcomeState::COMMITTED);

			LakehouseManifestCommitAdapter lh_ad("lakehouse.c35_tbl", lh_wh, 0);
			const string ldir = lh_ad.BeginWrite(wfs, "dsk-wr-c35-lh", "lakehouse.c35_tbl");
			const string lfp = wfs.JoinPath(ldir, "part_0_0.parquet");
			WriteDummyFile(lfp, "lh_payload");
			WrittenFileEntry le0 {0, 0, lfp, "part_0_0.parquet", 6, 10, ComputeFileSha256Hex(wfs, lfp)};
			const auto lws = ValidateAndSealWriteSet("dsk-wr-c35-lh", "lakehouse.c35_tbl", ldir, 1,
			                                         {MakeSignedTaskManifest("dsk-wr-c35-lh", 0, ldir, {le0})});
			REQUIRE(lh_ad.Commit(wfs, "dsk-wr-c35-lh", "lakehouse.c35_tbl", lws).outcome ==
			        WriteOutcomeState::COMMITTED);
		}

		// Fresh DatabaseInstance with NO resolvers throws WRITE_RESOLVER_NOT_FOUND.
		{
			DuckDB empty_db(nullptr);
			LoadDuckSkeinFull(empty_db);
			Connection empty_con(empty_db);
			QueryExpectError(empty_con, "SELECT * FROM duckskein_resolve_write('dsk-wr-c35-dir')",
			                 "WRITE_RESOLVER_NOT_FOUND");
		}

		// Fresh DatabaseInstance with ONLY target-scoped resolvers resolves both IDs cleanly without
		// WRITE_RESOLVER_NOT_FOUND.
		{
			DuckDB fresh_db(nullptr);
			LoadDuckSkeinFull(fresh_db);
			Connection fresh_con(fresh_db);
			auto &fresh_fs = FileSystem::GetFileSystem(*fresh_con.context);
			auto fresh_wc = WriteCoordinator::Get(*fresh_db.instance);
			auto fresh_state = GetDatabaseState(*fresh_db.instance);

			auto dir_adapter =
			    make_shared_ptr<DirectoryParquetCommitAdapter>(CopyOverwriteMode::COPY_OVERWRITE_OR_IGNORE);
			DatabaseInstance *fresh_db_ptr = fresh_db.instance.get();
			fresh_wc->RegisterResolver(dir_target, [dir_adapter, dir_target, fresh_db_ptr](const string &req_id) {
				auto &resolve_fs = FileSystem::GetFileSystem(*fresh_db_ptr);
				return dir_adapter->LookupOutcome(resolve_fs, req_id, dir_target);
			});

			LakehouseManifestCommitAdapter lh_cold("lakehouse.c35_tbl", lh_wh, 0);
			lh_cold.RegisterWithWriteCoordinator(*fresh_db.instance, fresh_fs);

			auto sql_dir =
			    QueryOk(fresh_con, "SELECT outcome, terminal FROM duckskein_resolve_write('dsk-wr-c35-dir')");
			REQUIRE(Cell(*sql_dir, 0, 0).ToString() == "COMMITTED");
			REQUIRE(Cell(*sql_dir, 1, 0).GetValue<bool>());
			REQUIRE(fresh_state->ResolveWrite("dsk-wr-c35-dir").outcome == "COMMITTED");

			auto sql_lh = QueryOk(fresh_con, "SELECT outcome, terminal FROM duckskein_resolve_write('dsk-wr-c35-lh')");
			REQUIRE(Cell(*sql_lh, 0, 0).ToString() == "COMMITTED");
			REQUIRE(Cell(*sql_lh, 1, 0).GetValue<bool>());
			REQUIRE(fresh_state->ResolveWrite("dsk-wr-c35-lh").outcome == "COMMITTED");

			// SetWriteResolver parity between C++ db_state->ResolveWrite and SQL duckskein_resolve_write.
			fresh_state->SetWriteResolver([](const string &req_id, WriteOutcomeRow &out) {
				if (req_id == "dsk-wr-custom-parity") {
					out.write_request_id = req_id;
					out.target = "custom.catalog.tbl";
					out.outcome = "COMMITTED";
					out.terminal = true;
					out.safe_error_message = "resolved via custom hook";
					return true;
				}
				return false;
			});
			const auto cpp_res = fresh_state->ResolveWrite("dsk-wr-custom-parity");
			auto sql_res = QueryOk(fresh_con, "SELECT write_request_id, target, outcome, terminal, safe_error_message "
			                                  "FROM duckskein_resolve_write('dsk-wr-custom-parity')");
			REQUIRE(sql_res->RowCount() == 1);
			REQUIRE(Cell(*sql_res, 0, 0).ToString() == cpp_res.write_request_id);
			REQUIRE(Cell(*sql_res, 1, 0).ToString() == cpp_res.target);
			REQUIRE(Cell(*sql_res, 2, 0).ToString() == cpp_res.outcome);
			REQUIRE(Cell(*sql_res, 3, 0).GetValue<bool>() == cpp_res.terminal);
			REQUIRE(Cell(*sql_res, 4, 0).ToString() == cpp_res.safe_error_message);

			// Newer non-canonical RecordWriteOutcome must NOT be shadowed by an older canonical outcome.
			WriteOutcomeRow older_canon;
			older_canon.write_request_id = "dsk-wr-older-canon";
			older_canon.target = "tbl_old";
			older_canon.outcome = "COMMITTED";
			older_canon.terminal = true;
			fresh_state->RecordWriteOutcome(*fresh_con.context, older_canon);

			WriteOutcomeRow newer_noncanon;
			newer_noncanon.write_request_id = "dsk-wr-newer-noncanon";
			newer_noncanon.target = "tbl_new";
			newer_noncanon.outcome = "CUSTOM_IN_FLIGHT";
			newer_noncanon.terminal = false;
			newer_noncanon.safe_error_message = "still pending";
			fresh_state->RecordWriteOutcome(*fresh_con.context, newer_noncanon);

			WriteOutcomeRow last_cpp;
			REQUIRE(fresh_state->GetLastWriteOutcome(*fresh_con.context, last_cpp));
			REQUIRE(last_cpp.write_request_id == "dsk-wr-newer-noncanon");
			REQUIRE(last_cpp.outcome == "CUSTOM_IN_FLIGHT");
			REQUIRE(!last_cpp.terminal);

			auto last_sql =
			    QueryOk(fresh_con, "SELECT write_request_id, outcome, terminal FROM duckskein_last_write_outcome()");
			REQUIRE(last_sql->RowCount() == 1);
			REQUIRE(Cell(*last_sql, 0, 0).ToString() == "dsk-wr-newer-noncanon");
			REQUIRE(Cell(*last_sql, 1, 0).ToString() == "CUSTOM_IN_FLIGHT");
			REQUIRE(!Cell(*last_sql, 2, 0).GetValue<bool>());
		}
	}
}

//===--------------------------------------------------------------------===//
// Level-3 Review Cluster Regressions: C-3-1 SQL Decline, C-3-3 UNKNOWN Staging,
// C-1-7 Remote Hub Cleanup, and C-3-6 Live Cancellation (ZERO sleep!)
//===--------------------------------------------------------------------===//

TEST_CASE("Cluster Level-3 regressions: COPY option decline, remote hub cleanup, UNKNOWN staging, and live "
          "cancellation",
          "[duckskein][cluster][parallel_writer]") {
	ScopedTempDir tmp("duckskein_pw_l3_cluster");
	const auto input_dir = tmp.dir / "input";
	const auto heavy_dir = tmp.dir / "heavy";
	const auto spool_dir = tmp.dir / "spool";
	std::filesystem::create_directories(input_dir);
	std::filesystem::create_directories(heavy_dir);
	std::filesystem::create_directories(spool_dir);

	// Build deterministic input Parquet shards using a plain single-node reference DuckDB instance.
	DuckDB ref_db(nullptr);
	Connection ref_con(ref_db);
	if (!ref_db.ExtensionIsLoaded("parquet")) {
		(void)ref_con.Query("LOAD parquet");
	}
	for (int f = 0; f < 4; f++) {
		const int start_id = f * 50 + 1;
		const int end_id = (f + 1) * 50;
		const string fpath = (input_dir / ("items_" + std::to_string(f) + ".parquet")).string();
		QueryOk(ref_con, "COPY (SELECT i::BIGINT AS l_orderkey, "
		                 "CASE (i % 4) WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' ELSE 'D' END AS l_returnflag, "
		                 "(i * 2)::BIGINT AS l_amount FROM range(" +
		                     std::to_string(start_id) + ", " + std::to_string(end_id + 1) + ") t(i)) TO '" +
		                     EscapeSqlLiteral(fpath) + "' (FORMAT PARQUET)");
	}
	// Heavy self-join inputs for live cancellation tests: 20,000 rows per file with shared join key k=1
	// (40,000 x 40,000 = 1.6B join pairs filtered to 0 rows -> long-running unless cancelled, interrupts in ms).
	for (int f = 0; f < 2; f++) {
		const int start_id = f * 20000 + 1;
		const int end_id = (f + 1) * 20000;
		const string fpath = (heavy_dir / ("heavy_" + std::to_string(f) + ".parquet")).string();
		QueryOk(ref_con, "COPY (SELECT i::BIGINT AS id, 1::INTEGER AS k FROM range(" + std::to_string(start_id) + ", " +
		                     std::to_string(end_id + 1) + ") t(i)) TO '" + EscapeSqlLiteral(fpath) +
		                     "' (FORMAT PARQUET)");
	}

	// Start 2 real in-process nodes over loopback TCP so we can directly inspect remote QueryExchangeHub state and
	// synchronize live cancellation without any sleep calls.
	const auto ports = PickFreeLoopbackPorts(2);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	const string worker_ep = "127.0.0.1:" + std::to_string(ports[1]);

	DuckDB worker_db(nullptr);
	LoadDuckSkeinFull(worker_db);
	Connection worker_con(worker_db);
	QueryOk(worker_con, "CALL duckskein_start_worker('" + EscapeSqlLiteral(worker_ep) + "')");
	auto worker_hub = QueryExchangeHub::Get(*worker_db.instance);

	DuckDB coord_db(nullptr);
	LoadDuckSkeinFull(coord_db);
	Connection con(coord_db);
	auto &fs = FileSystem::GetFileSystem(*con.context);
	auto coord_hub = QueryExchangeHub::Get(*coord_db.instance);
	auto db_state = GetDatabaseState(*coord_db.instance);

	QueryOk(con, "CALL duckskein_start_worker('" + EscapeSqlLiteral(coord_ep) + "')");
	QueryOk(con, "CALL duckskein_create_cluster('pw2')");
	QueryOk(con, "CALL duckskein_add_worker('pw2', '" + EscapeSqlLiteral(worker_ep) + "')");
	QueryOk(con, "SET duckskein_cluster = 'pw2'");
	QueryOk(con, "SET duckskein_execution = 'force'");

	const string input_glob = (input_dir / "*.parquet").string();
	const string heavy_glob = (heavy_dir / "*.parquet").string();

	auto assert_hubs_clean = [&]() {
		REQUIRE(worker_hub->ActiveChannelCount() == 0);
		REQUIRE(worker_hub->ActiveRuntimeFilterCount() == 0);
		REQUIRE(worker_hub->CancelledQueryCount() == 0);
		REQUIRE(worker_hub->ActiveCancelCallbackCount() == 0);
		REQUIRE(coord_hub->ActiveChannelCount() == 0);
		REQUIRE(coord_hub->ActiveRuntimeFilterCount() == 0);
		REQUIRE(coord_hub->CancelledQueryCount() == 0);
		REQUIRE(coord_hub->ActiveCancelCallbackCount() == 0);
	};

	// 1. C-3-1: APPEND TRUE and every unsupported Parquet COPY option decline cleanly back to native DuckDB.
	{
		// 1a. APPEND TRUE executed twice preserves ALL rows from BOTH runs (zero silent overwrite).
		const string out_append = (tmp.dir / "c31_sql_append").string();
		const string run1_sql = "SELECT l_orderkey, l_returnflag FROM read_parquet('" + EscapeSqlLiteral(input_glob) +
		                        "') WHERE l_orderkey <= 100";
		const string run2_sql = "SELECT l_orderkey, l_returnflag FROM read_parquet('" + EscapeSqlLiteral(input_glob) +
		                        "') WHERE l_orderkey > 100";
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_append) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, APPEND true)");
		QueryOk(con, "COPY (" + run2_sql + ") TO '" + EscapeSqlLiteral(out_append) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, APPEND true)");
		REQUIRE(!fs.DirectoryExists(out_append + "/.duckskein_receipts"));
		REQUIRE(!fs.DirectoryExists(out_append + "/.duckskein_staging"));
		auto expected_all = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                         EscapeSqlLiteral(input_glob) + "') ORDER BY l_orderkey");
		auto actual_append =
		    QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                         EscapeSqlLiteral(out_append + "/*.parquet") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_all, *actual_append, "C-3-1 APPEND TRUE preserves both runs");

		// 1b. ENCRYPTION_CONFIG declines to native DuckDB and writes real encrypted PARE files (NOT plaintext PAR1).
		const string out_enc = (tmp.dir / "c31_sql_encrypted").string();
		QueryOk(con, "SET force_mbedtls_unsafe = 'true'");
		QueryOk(con, "PRAGMA add_parquet_key('c31_k128', '0123456789112345')");
		QueryOk(ref_con, "PRAGMA add_parquet_key('c31_k128', '0123456789112345')");
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_enc) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, ENCRYPTION_CONFIG {footer_key: 'c31_k128'})");
		QueryOk(con, "SET force_mbedtls_unsafe = 'false'");
		REQUIRE(!fs.DirectoryExists(out_enc + "/.duckskein_receipts"));
		idx_t enc_files = 0;
		for (const auto &entry : std::filesystem::directory_iterator(out_enc)) {
			if (entry.is_regular_file() &&
			    StringUtil::EndsWith(StringUtil::Lower(entry.path().filename().string()), ".parquet")) {
				const string bytes = ReadFileBytes(entry.path());
				REQUIRE(bytes.size() >= 4);
				// Encrypted Parquet footer magic must be "PARE", strictly never plaintext "PAR1".
				REQUIRE(bytes.substr(0, 4) == "PARE");
				enc_files++;
			}
		}
		REQUIRE(enc_files >= 1);
		auto expected_run1 = QueryOk(ref_con, run1_sql + " ORDER BY l_orderkey");
		auto actual_enc = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                       EscapeSqlLiteral(out_enc + "/*.parquet") +
		                                       "', encryption_config={footer_key: 'c31_k128'}) ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_run1, *actual_enc, "C-3-1 ENCRYPTION_CONFIG encrypted round-trip");

		// 1c. FILENAME_PATTERN declines cleanly and honors custom filename prefix.
		const string out_pat = (tmp.dir / "c31_sql_pattern").string();
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_pat) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, FILENAME_PATTERN 'custom_pat_{i}')");
		REQUIRE(!fs.DirectoryExists(out_pat + "/.duckskein_receipts"));
		idx_t pat_files = 0;
		for (const auto &entry : std::filesystem::directory_iterator(out_pat)) {
			if (entry.is_regular_file()) {
				const string fname = entry.path().filename().string();
				REQUIRE(StringUtil::StartsWith(fname, "custom_pat_"));
				pat_files++;
			}
		}
		REQUIRE(pat_files >= 1);

		// 1d. FIELD_IDS declines cleanly and preserves custom Parquet field IDs.
		const string out_fids = (tmp.dir / "c31_sql_field_ids").string();
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_fids) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, FIELD_IDS {l_orderkey: 101, l_returnflag: 102})");
		REQUIRE(!fs.DirectoryExists(out_fids + "/.duckskein_receipts"));
		auto fids_res = QueryOk(ref_con, "SELECT DISTINCT name, field_id FROM parquet_schema('" +
		                                     EscapeSqlLiteral(out_fids + "/*.parquet") +
		                                     "') WHERE field_id IS NOT NULL ORDER BY field_id");
		REQUIRE(fids_res->RowCount() == 2);
		REQUIRE(Cell(*fids_res, 0, 0).ToString() == "l_orderkey");
		REQUIRE(Cell(*fids_res, 1, 0).GetValue<int64_t>() == 101);
		REQUIRE(Cell(*fids_res, 0, 1).ToString() == "l_returnflag");
		REQUIRE(Cell(*fids_res, 1, 1).GetValue<int64_t>() == 102);

		// 1e. KV_METADATA declines cleanly and preserves custom Parquet key-value metadata.
		const string out_kv = (tmp.dir / "c31_sql_kv").string();
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_kv) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, KV_METADATA {dsk_owner: 'kv_preserved'})");
		REQUIRE(!fs.DirectoryExists(out_kv + "/.duckskein_receipts"));
		auto kv_res =
		    QueryOk(ref_con, "SELECT DISTINCT key::VARCHAR, value::VARCHAR FROM parquet_kv_metadata('" +
		                         EscapeSqlLiteral(out_kv + "/*.parquet") + "') WHERE key::VARCHAR = 'dsk_owner'");
		REQUIRE(kv_res->RowCount() == 1);
		REQUIRE(Cell(*kv_res, 1, 0).ToString() == "kv_preserved");

		// 1f. FILE_EXTENSION declines cleanly and writes custom extension.
		const string out_ext = (tmp.dir / "c31_sql_ext").string();
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_ext) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, FILE_EXTENSION 'pq')");
		REQUIRE(!fs.DirectoryExists(out_ext + "/.duckskein_receipts"));
		REQUIRE(CountParquetFilesTopLevel(out_ext) == 0);
		auto ext_actual = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                       EscapeSqlLiteral(out_ext + "/*.pq") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_run1, *ext_actual, "C-3-1 FILE_EXTENSION custom .pq");

		// 1g. PARQUET_VERSION 'V2' and COMPRESSION_LEVEL decline cleanly back to native DuckDB.
		const string out_v2 = (tmp.dir / "c31_sql_v2").string();
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_v2) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, PARQUET_VERSION 'V2')");
		REQUIRE(!fs.DirectoryExists(out_v2 + "/.duckskein_receipts"));
		auto v2_actual = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                      EscapeSqlLiteral(out_v2 + "/*.parquet") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_run1, *v2_actual, "C-3-1 PARQUET_VERSION V2");

		const string out_clvl = (tmp.dir / "c31_sql_comp_level").string();
		QueryOk(con, "COPY (" + run1_sql + ") TO '" + EscapeSqlLiteral(out_clvl) +
		                 "' (FORMAT PARQUET, PER_THREAD_OUTPUT true, COMPRESSION 'zstd', COMPRESSION_LEVEL 3)");
		REQUIRE(!fs.DirectoryExists(out_clvl + "/.duckskein_receipts"));
		auto clvl_actual = QueryOk(ref_con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" +
		                                        EscapeSqlLiteral(out_clvl + "/*.parquet") + "') ORDER BY l_orderkey");
		AssertResultsBitExact(*expected_run1, *clvl_actual, "C-3-1 COMPRESSION_LEVEL 3");
	}

	// 2. C-1-7: Multi-stage distributed parallel Parquet COPY cleans up remote worker QueryExchangeHub completely.
	{
		const string out_clean = (tmp.dir / "c17_parallel_write_clean").string();
		const string agg_sql = "SELECT l_returnflag, count(*) AS cnt, sum(l_amount) AS total FROM read_parquet('" +
		                       EscapeSqlLiteral(input_glob) + "') GROUP BY ALL";
		auto copy_res = QueryOk(con, "COPY (" + agg_sql + ") TO '" + EscapeSqlLiteral(out_clean) +
		                                 "/' (FORMAT PARQUET, COMPRESSION 'zstd', OVERWRITE_OR_IGNORE true)");
		REQUIRE(Cell(*copy_res, 0, 0).GetValue<int64_t>() == 4);
		REQUIRE(fs.DirectoryExists(out_clean + "/.duckskein_receipts"));

		DistributedQueryExecutionSummary summary;
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, summary));
		REQUIRE(summary.per_worker.size() == 2);
		REQUIRE(summary.total_worker_optimizer_invocations == 0);

		auto expected_agg = QueryOk(ref_con, agg_sql + " ORDER BY l_returnflag");
		auto actual_agg = QueryOk(ref_con, "SELECT l_returnflag, cnt, total FROM read_parquet('" +
		                                       EscapeSqlLiteral(out_clean + "/*.parquet") + "') ORDER BY l_returnflag");
		AssertResultsBitExact(*expected_agg, *actual_agg, "C-1-7 parallel Parquet COPY");

		// Remote worker hub AND coordinator hub must have 0 leaked channels, filters, cancelled entries, or callbacks.
		assert_hubs_clean();
	}

	// 3. C-3-3: ExecuteParallelWritePlan preserves staging when Commit returns UNKNOWN (never calls AbortBestEffort).
	{
		const string out_unk = (tmp.dir / "c33_exec_unknown").string();
		const auto frozen = ReadFrozenQuerySettings(*con.context);
		const auto wsettings = ReadGlobalWorkerSettings(*con.context);
		const auto sel = db_state->GetClusterManager().SelectCluster(frozen.execution, frozen.cluster, wsettings,
		                                                             /*refresh_probes=*/false);
		REQUIRE(sel.available_workers.size() == 2);

		auto unk_plan = BuildParallelWritePlanFromSql(
		    con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" + EscapeSqlLiteral(input_glob) + "')",
		    {"l_orderkey", "l_returnflag"}, out_unk, "snappy", 122880ULL, true, CopyOverwriteMode::COPY_OVERWRITE,
		    "q_c33_unknown_staging", sel.cluster_name, sel.available_workers, frozen, wsettings);
		REQUIRE(unk_plan != nullptr);

		auto spy_adapter = make_shared_ptr<UnknownCommitSpyAdapter>(
		    make_shared_ptr<DirectoryParquetCommitAdapter>(CopyOverwriteMode::COPY_OVERWRITE));
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, *unk_plan, spy_adapter); }, "COMMIT_STATE_UNKNOWN");
		REQUIRE(!spy_adapter->abort_called.load(std::memory_order_acquire));
		REQUIRE(!spy_adapter->last_staging_dir.empty());
		REQUIRE(CountRegularFilesRecursive(fs, spy_adapter->last_staging_dir) == 2);

		auto last_unk = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(Cell(*last_unk, 0, 0).ToString() == "UNKNOWN");
		REQUIRE(!Cell(*last_unk, 1, 0).GetValue<bool>());
		assert_hubs_clean();
	}

	// 4. C-3-6: Live cancellation of ExecuteParallelWritePlan (Interrupt + duckskein_cancel_query) and SHARED_SPOOL
	//    distributed queries (zero sleep calls, completes << 5s, zero leaked files or remote hub entries).
	const string heavy_join_sql = "SELECT a.id AS a_id, b.id AS b_id FROM read_parquet('" +
	                              EscapeSqlLiteral(heavy_glob) + "') a JOIN read_parquet('" +
	                              EscapeSqlLiteral(heavy_glob) + "') b ON a.k = b.k WHERE (a.id * 31 + b.id * 17) = -1";

	auto wait_for_remote_worker_active = [&](bool also_wait_query_registry, string *out_query_id) {
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		while (std::chrono::steady_clock::now() < deadline) {
			const bool remote_active = (worker_hub->ActiveCancelCallbackCount() > 0);
			if (remote_active) {
				if (!also_wait_query_registry) {
					return true;
				}
				const auto queries = db_state->ListQueries();
				if (!queries.empty()) {
					if (out_query_id) {
						*out_query_id = queries[0].query_id;
					}
					return true;
				}
			}
			std::this_thread::yield();
		}
		return false;
	};

	// 4a. Live Connection::Interrupt() during ExecuteParallelWritePlan.
	{
		const string out_cancel_int = (tmp.dir / "c36_pw_interrupt").string();
		std::filesystem::create_directories(out_cancel_int);
		unique_ptr<QueryResult> res;
		std::thread runner_t([&]() {
			res = con.Query("COPY (" + heavy_join_sql + ") TO '" + EscapeSqlLiteral(out_cancel_int) +
			                "/' (FORMAT PARQUET)");
		});
		REQUIRE(wait_for_remote_worker_active(/*also_wait_query_registry=*/false, nullptr));
		const auto cancel_start = std::chrono::steady_clock::now();
		con.Interrupt();
		runner_t.join();
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - cancel_start)
		        .count();

		INFO("Parallel write Connection::Interrupt() cancel latency (ms): " << elapsed_ms);
		REQUIRE(elapsed_ms < 5000);
		REQUIRE(res != nullptr);
		REQUIRE(res->HasError());
		REQUIRE(CountParquetFilesTopLevel(out_cancel_int) == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_cancel_int + "/.duckskein_staging") == 0);
		auto last_int = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(Cell(*last_int, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*last_int, 1, 0).GetValue<bool>());
		assert_hubs_clean();
	}

	// 4b. Live CALL duckskein_cancel_query(query_id) during ExecuteParallelWritePlan.
	{
		const string out_cancel_sql = (tmp.dir / "c36_pw_cancel_sql").string();
		std::filesystem::create_directories(out_cancel_sql);
		Connection con_ctrl(coord_db);
		unique_ptr<QueryResult> res;
		std::thread runner_t([&]() {
			res = con.Query("COPY (" + heavy_join_sql + ") TO '" + EscapeSqlLiteral(out_cancel_sql) +
			                "/' (FORMAT PARQUET)");
		});
		string live_qid;
		REQUIRE(wait_for_remote_worker_active(/*also_wait_query_registry=*/true, &live_qid));
		REQUIRE(!live_qid.empty());
		const auto cancel_start = std::chrono::steady_clock::now();
		QueryOk(con_ctrl, "CALL duckskein_cancel_query('" + EscapeSqlLiteral(live_qid) + "')");
		runner_t.join();
		const auto elapsed_ms =
		    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - cancel_start)
		        .count();

		INFO("Parallel write duckskein_cancel_query latency (ms): " << elapsed_ms);
		REQUIRE(elapsed_ms < 5000);
		REQUIRE(res != nullptr);
		REQUIRE(res->HasError());
		REQUIRE(CountParquetFilesTopLevel(out_cancel_sql) == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_cancel_sql + "/.duckskein_staging") == 0);
		auto last_sql = QueryOk(con, "SELECT outcome, terminal FROM duckskein_last_write_outcome()");
		REQUIRE(Cell(*last_sql, 0, 0).ToString() == "NOT_COMMITTED");
		REQUIRE(Cell(*last_sql, 1, 0).GetValue<bool>());
		assert_hubs_clean();
	}

	// 4c. Live SHARED_SPOOL (object_store exchange mode) cancellation via Connection::Interrupt() AND
	//     duckskein_cancel_query().
	{
		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlLiteral(spool_dir.string()) + "'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");

		// Interrupt during SHARED_SPOOL wave.
		{
			unique_ptr<QueryResult> res;
			std::thread runner_t([&]() { res = con.Query(heavy_join_sql); });
			REQUIRE(wait_for_remote_worker_active(/*also_wait_query_registry=*/false, nullptr));
			const auto cancel_start = std::chrono::steady_clock::now();
			con.Interrupt();
			runner_t.join();
			const auto elapsed_ms =
			    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - cancel_start)
			        .count();

			INFO("SHARED_SPOOL Connection::Interrupt() cancel latency (ms): " << elapsed_ms);
			REQUIRE(elapsed_ms < 5000);
			REQUIRE(res != nullptr);
			REQUIRE(res->HasError());
			REQUIRE(CountRegularFilesRecursive(fs, spool_dir.string()) == 0);
			assert_hubs_clean();
		}

		// duckskein_cancel_query during SHARED_SPOOL wave.
		{
			Connection con_ctrl(coord_db);
			unique_ptr<QueryResult> res;
			std::thread runner_t([&]() { res = con.Query(heavy_join_sql); });
			string live_qid;
			REQUIRE(wait_for_remote_worker_active(/*also_wait_query_registry=*/true, &live_qid));
			REQUIRE(!live_qid.empty());
			const auto cancel_start = std::chrono::steady_clock::now();
			QueryOk(con_ctrl, "CALL duckskein_cancel_query('" + EscapeSqlLiteral(live_qid) + "')");
			runner_t.join();
			const auto elapsed_ms =
			    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - cancel_start)
			        .count();

			INFO("SHARED_SPOOL duckskein_cancel_query latency (ms): " << elapsed_ms);
			REQUIRE(elapsed_ms < 5000);
			REQUIRE(res != nullptr);
			REQUIRE(res->HasError());
			REQUIRE(CountRegularFilesRecursive(fs, spool_dir.string()) == 0);
			assert_hubs_clean();
		}

		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");
	}

	// 4d. Pre-launch cancellation before worker dispatch (both DIRECT_STREAM and SHARED_SPOOL) aborts cleanly without
	//     launching remote work or leaking staging/hub state.
	{
		const auto wsettings = ReadGlobalWorkerSettings(*con.context);
		const auto direct_frozen = ReadFrozenQuerySettings(*con.context);
		const auto sel = db_state->GetClusterManager().SelectCluster(direct_frozen.execution, direct_frozen.cluster,
		                                                             wsettings, /*refresh_probes=*/false);
		REQUIRE(sel.available_workers.size() == 2);

		const string out_pre_direct = (tmp.dir / "c36_pre_cancel_direct").string();
		auto direct_plan = BuildParallelWritePlanFromSql(
		    con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" + EscapeSqlLiteral(input_glob) + "')",
		    {"l_orderkey", "l_returnflag"}, out_pre_direct, "snappy", 122880ULL, true,
		    CopyOverwriteMode::COPY_OVERWRITE, "q_c36_pre_cancel_direct", sel.cluster_name, sel.available_workers,
		    direct_frozen, wsettings);
		REQUIRE(direct_plan != nullptr);
		coord_hub->CancelQuery(direct_plan->query_id, "cancelled before direct launch");
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, *direct_plan); }, "QUERY_CANCELLED");
		REQUIRE(CountParquetFilesTopLevel(out_pre_direct) == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_pre_direct + "/.duckskein_staging") == 0);
		assert_hubs_clean();

		QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlLiteral(spool_dir.string()) + "'");
		QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");
		const auto spool_frozen = ReadFrozenQuerySettings(*con.context);
		const string out_pre_spool = (tmp.dir / "c36_pre_cancel_spool").string();
		auto spool_plan = BuildParallelWritePlanFromSql(
		    con, "SELECT l_orderkey, l_returnflag FROM read_parquet('" + EscapeSqlLiteral(input_glob) + "')",
		    {"l_orderkey", "l_returnflag"}, out_pre_spool, "snappy", 122880ULL, true, CopyOverwriteMode::COPY_OVERWRITE,
		    "q_c36_pre_cancel_spool", sel.cluster_name, sel.available_workers, spool_frozen, wsettings);
		REQUIRE(spool_plan != nullptr);
		REQUIRE(spool_plan->use_shared_spool);
		coord_hub->CancelQuery(spool_plan->query_id, "cancelled before SHARED_SPOOL wave");
		ExpectThrowsContaining([&]() { (void)ExecuteWritePlan(con, *spool_plan); }, "QUERY_CANCELLED");
		REQUIRE(CountParquetFilesTopLevel(out_pre_spool) == 0);
		REQUIRE(CountRegularFilesRecursive(fs, out_pre_spool + "/.duckskein_staging") == 0);
		REQUIRE(CountRegularFilesRecursive(fs, spool_dir.string()) == 0);
		QueryOk(con, "SET duckskein_exchange_mode = 'direct'");
		assert_hubs_clean();
	}
}
