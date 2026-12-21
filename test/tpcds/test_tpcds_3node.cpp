#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/execution/distributed_executor.hpp"
#include "duckskein/interface/sql_interface.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <poll.h>
#include <set>
#include <signal.h>
#include <sstream>
#include <string>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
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
		const bool ok = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
		if (!ok) {
			return false;
		}
	}
	return true;
}

idx_t CountTopLevelJsonFields(const JSONValue &root) {
	idx_t count = 0;
	root.IterateObject([&](const string &, JSONValue) { count++; });
	return count;
}

double ResolveTpcdsScaleFactor() {
	const char *env_sf = std::getenv("DUCKSKEIN_TPCDS_SF");
	if (env_sf != nullptr && env_sf[0] != '\0') {
		char *end_ptr = nullptr;
		const double parsed = std::strtod(env_sf, &end_ptr);
		if (end_ptr != env_sf && std::isfinite(parsed) && parsed > 0.0) {
			return parsed;
		}
	}
	// Default SF=0.01 generates all 24 official tables quickly (~278k rows) with 72/99 non-empty queries
	// and keeps the full 99-query oracle + 3-node TCP + SHARED_SPOOL suite within ~15-30s.
	return 0.01;
}

// Temporary directory scoped to a single test case with deterministic PID-qualified naming.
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

// RAII socket descriptor so temporary port-probe sockets never leak on error.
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

// Discovers `count` distinct free TCP ports on 127.0.0.1 by holding all bound probe sockets open simultaneously.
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

struct WorkerProcessOptions {
	string endpoint;
	string tls_cert;
	string tls_key;
	string tls_ca;
	bool insecure_plaintext = false;
	uint64_t threads = 0;
	string db_path;
};

// Owns one real OS child process running `duckskein_worker`, synchronizing startup and teardown purely via poll().
class ScopedWorkerProcess {
public:
	explicit ScopedWorkerProcess(const WorkerProcessOptions &opts) {
		EnsureSigpipeIgnored();
		const auto worker_bin = FindWorkerBinaryPath();
		const string worker_bin_str = worker_bin.string();

		vector<string> args;
		args.push_back(worker_bin_str);
		args.push_back("--endpoint");
		args.push_back(opts.endpoint);
		if (!opts.tls_cert.empty()) {
			args.push_back("--tls-cert");
			args.push_back(opts.tls_cert);
		}
		if (!opts.tls_key.empty()) {
			args.push_back("--tls-key");
			args.push_back(opts.tls_key);
		}
		if (!opts.tls_ca.empty()) {
			args.push_back("--tls-ca");
			args.push_back(opts.tls_ca);
		}
		if (opts.insecure_plaintext) {
			args.push_back("--insecure-plaintext");
		}
		if (opts.threads > 0) {
			args.push_back("--threads");
			args.push_back(std::to_string(opts.threads));
		}
		if (!opts.db_path.empty()) {
			args.push_back("--db");
			args.push_back(opts.db_path);
		}

		// Build execv argv array before fork() so the child calls only async-signal-safe routines.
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

		// Mark all pipe endpoints FD_CLOEXEC before fork() so sibling workers never inherit parent write ends.
		// In the child, dup2() clears FD_CLOEXEC on STDIN/STDOUT/STDERR.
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

		WaitForReadyLine(opts.endpoint, 15000);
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

		// Wait cleanly for the child to close stdout/stderr on exit using poll(), escalating only on timeout.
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
				return true; // EOF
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
			// Scan accumulated stdout line-by-line for `READY <endpoint>`.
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

unique_ptr<QueryResult> QueryOk(Connection &con, const string &sql) {
	auto res = con.Query(sql);
	const string err_msg = res->HasError() ? res->GetError() : string();
	INFO("SQL: " << sql);
	INFO("Error: " << err_msg);
	REQUIRE(!res->HasError());
	return res;
}

Value Cell(QueryResult &res, idx_t col, idx_t row) {
	return res.Collection().GetValue(col, row);
}

void LoadDuckSkeinInto(DuckDB &db) {
	ExtensionLoader loader(*db.instance, "duckskein");
	DuckskeinExtension ext;
	ext.Load(loader);
}

size_t CountRegularFilesRecursive(const std::filesystem::path &root_dir) {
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

void VerifyClusterCheckAllOk(Connection &con, const string &cluster_name, const vector<string> &expected_endpoints,
                             const string &expected_tls_mode) {
	auto res = QueryOk(con, "SELECT * FROM duckskein_cluster_check('" + EscapeSqlLiteral(cluster_name) + "')");
	REQUIRE(res->RowCount() == expected_endpoints.size());
	REQUIRE(res->ColumnCount() == 9);

	std::set<string> actual_endpoints;
	for (idx_t r = 0; r < res->RowCount(); r++) {
		const string ep = Cell(*res, 1, r).ToString();
		const string status = Cell(*res, 2, r).ToString();
		const string tls_mode = Cell(*res, 5, r).ToString();
		const bool catalog_parity = Cell(*res, 7, r).GetValue<bool>();
		const string detail = Cell(*res, 8, r).ToString();
		INFO("Worker check row " << r << " ep=" << ep << " status=" << status << " tls=" << tls_mode
		                         << " detail=" << detail);
		REQUIRE(status == "OK");
		REQUIRE(tls_mode == expected_tls_mode);
		REQUIRE(catalog_parity);
		actual_endpoints.insert(ep);
	}
	const std::set<string> expected_set(expected_endpoints.begin(), expected_endpoints.end());
	REQUIRE(actual_endpoints == expected_set);
}

// Splits a SQL script into individual non-empty statements, respecting string literals, quoted identifiers, and
// comments so multi-statement TPC-DS scripts (e.g., Q14/Q23/Q24/Q39 variants) are validated statement-by-statement.
vector<string> SplitSqlStatements(const string &sql) {
	vector<string> statements;
	string cur;
	cur.reserve(sql.size());

	bool in_single = false;
	bool in_double = false;
	bool in_line_comment = false;
	bool in_block_comment = false;

	auto flush_current = [&]() {
		size_t start = 0;
		while (start < cur.size() && std::isspace(static_cast<unsigned char>(cur[start])) != 0) {
			start++;
		}
		size_t end = cur.size();
		while (end > start && std::isspace(static_cast<unsigned char>(cur[end - 1])) != 0) {
			end--;
		}
		if (end > start) {
			statements.push_back(cur.substr(start, end - start));
		}
		cur.clear();
	};

	for (size_t i = 0; i < sql.size(); i++) {
		const char ch = sql[i];
		const char next = (i + 1 < sql.size()) ? sql[i + 1] : '\0';

		if (in_line_comment) {
			cur.push_back(ch);
			if (ch == '\n') {
				in_line_comment = false;
			}
			continue;
		}
		if (in_block_comment) {
			cur.push_back(ch);
			if (ch == '*' && next == '/') {
				cur.push_back(next);
				i++;
				in_block_comment = false;
			}
			continue;
		}
		if (in_single) {
			cur.push_back(ch);
			if (ch == '\'') {
				if (next == '\'') {
					cur.push_back(next);
					i++;
				} else {
					in_single = false;
				}
			}
			continue;
		}
		if (in_double) {
			cur.push_back(ch);
			if (ch == '"') {
				if (next == '"') {
					cur.push_back(next);
					i++;
				} else {
					in_double = false;
				}
			}
			continue;
		}

		if (ch == '-' && next == '-') {
			cur.push_back(ch);
			cur.push_back(next);
			i++;
			in_line_comment = true;
			continue;
		}
		if (ch == '/' && next == '*') {
			cur.push_back(ch);
			cur.push_back(next);
			i++;
			in_block_comment = true;
			continue;
		}
		if (ch == '\'') {
			cur.push_back(ch);
			in_single = true;
			continue;
		}
		if (ch == '"') {
			cur.push_back(ch);
			in_double = true;
			continue;
		}
		if (ch == ';') {
			flush_current();
			continue;
		}
		cur.push_back(ch);
	}
	flush_current();
	return statements;
}

struct TpcdsDataset {
	vector<string> tables;
	vector<string> queries;
};

// Generates all 24 official TPC-DS tables at scale factor `sf`, exports disjoint multi-part Parquet files
// (6 parts for every table with >= 12 rows, 1 part for smaller tables), and loads Q01..Q99 from tpcds_queries().
TpcdsDataset ExportTpcdsParquetDataset(const std::filesystem::path &dir, double sf, uint32_t parts_per_large_table) {
	REQUIRE(parts_per_large_table >= 1);
	DuckDB gen_db(nullptr);
	Connection con(gen_db);
	if (!gen_db.ExtensionIsLoaded("tpcds")) {
		(void)con.Query("LOAD tpcds");
	}
	if (!gen_db.ExtensionIsLoaded("parquet")) {
		(void)con.Query("LOAD parquet");
	}

	std::ostringstream sf_ss;
	sf_ss << std::fixed << std::setprecision(6) << sf;
	QueryOk(con, "CALL dsdgen(sf=" + sf_ss.str() + ")");

	TpcdsDataset dataset;
	auto tbl_res = QueryOk(con, "SELECT table_name FROM duckdb_tables() WHERE internal = false ORDER BY table_name");
	REQUIRE(tbl_res->RowCount() == 24);
	dataset.tables.reserve(24);
	for (idx_t i = 0; i < tbl_res->RowCount(); i++) {
		dataset.tables.push_back(Cell(*tbl_res, 0, i).ToString());
	}

	for (const auto &table : dataset.tables) {
		auto cnt_res = QueryOk(con, "SELECT count(*) FROM " + table);
		const int64_t row_count = Cell(*cnt_res, 0, 0).GetValue<int64_t>();
		const auto table_dir = dir / table;
		std::filesystem::create_directories(table_dir);

		if (row_count >= 12) {
			for (uint32_t p = 0; p < parts_per_large_table; p++) {
				const auto part_path = (table_dir / ("part_" + std::to_string(p) + ".parquet")).string();
				const string sql = "COPY (SELECT * FROM " + table + " WHERE MOD(rowid, " +
				                   std::to_string(parts_per_large_table) + ") = " + std::to_string(p) + ") TO '" +
				                   EscapeSqlLiteral(part_path) + "' (FORMAT PARQUET)";
				QueryOk(con, sql);
				REQUIRE(std::filesystem::is_regular_file(part_path));
			}
		} else {
			const auto part_path = (table_dir / "part_0.parquet").string();
			const string sql =
			    "COPY (SELECT * FROM " + table + ") TO '" + EscapeSqlLiteral(part_path) + "' (FORMAT PARQUET)";
			QueryOk(con, sql);
			REQUIRE(std::filesystem::is_regular_file(part_path));
		}
	}

	auto q_res = QueryOk(con, "SELECT query_nr, query FROM tpcds_queries() ORDER BY query_nr");
	REQUIRE(q_res->RowCount() == 99);
	dataset.queries.reserve(99);
	for (idx_t i = 0; i < 99; i++) {
		REQUIRE(Cell(*q_res, 0, i).GetValue<int32_t>() == static_cast<int32_t>(i + 1));
		dataset.queries.push_back(Cell(*q_res, 1, i).ToString());
	}
	return dataset;
}

void AttachParquetTpcdsViews(Connection &con, const std::filesystem::path &dir, const vector<string> &tables) {
	const auto abs_dir = std::filesystem::absolute(dir);
	for (const auto &table : tables) {
		const string glob_path = (abs_dir / table / "*.parquet").string();
		const string sql =
		    "CREATE OR REPLACE VIEW " + table + " AS SELECT * FROM read_parquet('" + EscapeSqlLiteral(glob_path) + "')";
		QueryOk(con, sql);
	}
}

bool IsApproxNumericType(const LogicalType &type) {
	const auto id = type.id();
	return id == LogicalTypeId::FLOAT || id == LogicalTypeId::DOUBLE;
}

vector<vector<Value>> ExtractAllRows(QueryResult &res) {
	vector<vector<Value>> rows;
	const idx_t col_count = res.ColumnCount();
	auto &collection = res.Collection();
	rows.reserve(collection.Count());
	for (auto &chunk : collection.Chunks()) {
		const idx_t chunk_rows = chunk.size();
		for (idx_t r = 0; r < chunk_rows; r++) {
			vector<Value> row;
			row.reserve(col_count);
			for (idx_t c = 0; c < col_count; c++) {
				row.push_back(chunk.GetValue(c, r));
			}
			rows.push_back(std::move(row));
		}
	}
	return rows;
}

int CompareValuesForCanonicalSort(const Value &a, const Value &b) {
	if (a.IsNull() && b.IsNull()) {
		return 0;
	}
	if (a.IsNull()) {
		return -1;
	}
	if (b.IsNull()) {
		return 1;
	}
	if (IsApproxNumericType(a.type()) && IsApproxNumericType(b.type())) {
		const double da = a.GetValue<double>();
		const double db = b.GetValue<double>();
		const bool a_nan = std::isnan(da);
		const bool b_nan = std::isnan(db);
		if (a_nan && b_nan) {
			return 0;
		}
		if (a_nan) {
			return -1;
		}
		if (b_nan) {
			return 1;
		}
		if (da < db) {
			return -1;
		}
		if (da > db) {
			return 1;
		}
		return 0;
	}
	if (a == b) {
		return 0;
	}
	return (a < b) ? -1 : 1;
}

void SortRowsCanonically(vector<vector<Value>> &rows, const vector<LogicalType> &types) {
	// Order exact key columns before approximate numeric columns so floating-point accumulation jitter never
	// perturbs canonical row pairing.
	vector<idx_t> col_order;
	col_order.reserve(types.size());
	for (idx_t c = 0; c < types.size(); c++) {
		if (!IsApproxNumericType(types[c])) {
			col_order.push_back(c);
		}
	}
	for (idx_t c = 0; c < types.size(); c++) {
		if (IsApproxNumericType(types[c])) {
			col_order.push_back(c);
		}
	}

	std::sort(rows.begin(), rows.end(), [&](const vector<Value> &lhs, const vector<Value> &rhs) {
		for (idx_t c : col_order) {
			const int cmp = CompareValuesForCanonicalSort(lhs[c], rhs[c]);
			if (cmp != 0) {
				return cmp < 0;
			}
		}
		return false;
	});
}

bool CellsMatchWithTolerance(const Value &expected, const Value &actual) {
	if (expected.IsNull() || actual.IsNull()) {
		return expected.IsNull() == actual.IsNull();
	}
	if (IsApproxNumericType(expected.type()) && IsApproxNumericType(actual.type())) {
		const double a = expected.GetValue<double>();
		const double b = actual.GetValue<double>();
		if (std::isnan(a) || std::isnan(b)) {
			return std::isnan(a) && std::isnan(b);
		}
		if (std::isinf(a) || std::isinf(b)) {
			return a == b;
		}
		const double diff = std::fabs(a - b);
		const double scale = std::max(std::fabs(a), std::fabs(b));
		const double tol = std::max(1e-3, 1e-5 * scale);
		return diff <= tol;
	}
	return expected == actual;
}

bool SingleRowMatchesWithTolerance(const vector<Value> &expected, const vector<Value> &actual) {
	if (expected.size() != actual.size()) {
		return false;
	}
	for (idx_t c = 0; c < expected.size(); c++) {
		if (!CellsMatchWithTolerance(expected[c], actual[c])) {
			return false;
		}
	}
	return true;
}

bool RowsMatchWithTolerance(const vector<vector<Value>> &expected, const vector<vector<Value>> &actual) {
	if (expected.size() != actual.size()) {
		return false;
	}
	for (idx_t r = 0; r < expected.size(); r++) {
		if (!SingleRowMatchesWithTolerance(expected[r], actual[r])) {
			return false;
		}
	}
	return true;
}

void CompareCell(const Value &expected, const Value &actual, int query_nr, idx_t row_idx, idx_t col_idx) {
	INFO("TPC-DS Q" << query_nr << " row=" << row_idx << " col=" << col_idx << " expected=" << expected.ToString()
	                << " actual=" << actual.ToString());
	if (expected.IsNull() || actual.IsNull()) {
		REQUIRE(expected.IsNull() == actual.IsNull());
		return;
	}
	if (IsApproxNumericType(expected.type()) && IsApproxNumericType(actual.type())) {
		const double a = expected.GetValue<double>();
		const double b = actual.GetValue<double>();
		if (std::isnan(a) || std::isnan(b)) {
			REQUIRE((std::isnan(a) && std::isnan(b)));
			return;
		}
		if (std::isinf(a) || std::isinf(b)) {
			REQUIRE(a == b);
			return;
		}
		const double diff = std::fabs(a - b);
		const double scale = std::max(std::fabs(a), std::fabs(b));
		const double tol = std::max(1e-3, 1e-5 * scale);
		INFO("diff=" << diff << " tol=" << tol);
		REQUIRE(diff <= tol);
		return;
	}
	REQUIRE(expected == actual);
}

// Describes one SQL ORDER BY key expression on a materialized output row for tie-safe order & LIMIT boundary checks.
struct OrderByKey {
	std::function<Value(const vector<Value> &)> extract;
	bool desc = false;
	bool nulls_first = false;
};

struct OrderBySpec {
	vector<OrderByKey> keys;
};

OrderByKey ColKey(idx_t col, bool desc = false, bool nulls_first = false) {
	return OrderByKey {[col](const vector<Value> &row) -> Value { return row[col]; }, desc, nulls_first};
}

OrderByKey DiffKey(idx_t col_lhs, idx_t col_rhs, bool desc = false, bool nulls_first = false) {
	return OrderByKey {[col_lhs, col_rhs](const vector<Value> &row) -> Value {
		                   if (row[col_lhs].IsNull() || row[col_rhs].IsNull()) {
			                   return Value(LogicalType::DOUBLE);
		                   }
		                   return Value::DOUBLE(row[col_lhs].GetValue<double>() - row[col_rhs].GetValue<double>());
	                   },
	                   desc, nulls_first};
}

OrderByKey RollupCondKey(idx_t hierarchy_col, idx_t val_col, bool nulls_first) {
	return OrderByKey {[hierarchy_col, val_col](const vector<Value> &row) -> Value {
		                   if (row[hierarchy_col].IsNull() || row[hierarchy_col].GetValue<int64_t>() != 0) {
			                   return Value(LogicalType::VARCHAR);
		                   }
		                   return row[val_col];
	                   },
	                   /*desc=*/false, nulls_first};
}

// Returns the exact SQL ORDER BY specification for TPC-DS queries whose ORDER BY can legally tie on equal keys or
// approximate numeric expressions (including ROLLUP/WINDOW queries and LIMIT 100 boundary ties).
bool TryGetTpcdsOrderBySpec(int query_nr, OrderBySpec &out) {
	out.keys.clear();
	switch (query_nr) {
	case 2:
		out.keys = {ColKey(0, false, true)};
		return true;
	case 3:
		out.keys = {ColKey(0), ColKey(3, true), ColKey(1)};
		return true;
	case 6:
		out.keys = {ColKey(1, false, true), ColKey(0, false, true)};
		return true;
	case 16:
	case 94:
	case 95:
	case 96:
		out.keys = {ColKey(0)};
		return true;
	case 18:
		out.keys = {ColKey(1, false, true), ColKey(2, false, true), ColKey(3, false, true), ColKey(0, false, true)};
		return true;
	case 19:
		out.keys = {ColKey(4, true), ColKey(1), ColKey(0), ColKey(2), ColKey(3)};
		return true;
	case 22:
		out.keys = {ColKey(4, false, true), ColKey(0, false, true), ColKey(1, false, true), ColKey(2, false, true),
		            ColKey(3, false, true)};
		return true;
	case 23:
		out.keys = {ColKey(0, false, true), ColKey(1, false, true), ColKey(2, false, true)};
		return true;
	case 24:
		out.keys = {ColKey(0), ColKey(1), ColKey(2)};
		return true;
	case 31:
		out.keys = {ColKey(0)};
		return true;
	case 33:
		out.keys = {ColKey(1)};
		return true;
	case 36:
	case 86:
		out.keys = {ColKey(3, true, true), RollupCondKey(3, 1, true), ColKey(4, false, true)};
		return true;
	case 42:
		out.keys = {ColKey(3, true), ColKey(0), ColKey(1), ColKey(2)};
		return true;
	case 44:
		out.keys = {ColKey(0), ColKey(1, true), ColKey(2, true)};
		return true;
	case 47:
		out.keys = {DiffKey(7, 6), ColKey(0), ColKey(1), ColKey(2), ColKey(3), ColKey(4),
		            ColKey(5),     ColKey(6), ColKey(7), ColKey(8), ColKey(9)};
		return true;
	case 49:
		out.keys = {ColKey(0, false, true), ColKey(3, false, true), ColKey(4, false, true), ColKey(1, false, true)};
		return true;
	case 52:
		out.keys = {ColKey(0), ColKey(3, true), ColKey(1)};
		return true;
	case 53:
		out.keys = {ColKey(2), ColKey(1), ColKey(0)};
		return true;
	case 55:
		out.keys = {ColKey(2, true), ColKey(0)};
		return true;
	case 56:
		out.keys = {ColKey(1, false, true), ColKey(0, false, true)};
		return true;
	case 57:
		out.keys = {DiffKey(6, 5, false, true),
		            ColKey(0),
		            ColKey(1),
		            ColKey(2),
		            ColKey(3),
		            ColKey(4),
		            ColKey(5),
		            ColKey(6),
		            ColKey(7),
		            ColKey(8)};
		return true;
	case 58:
	case 83:
		out.keys = {ColKey(0, false, true), ColKey(1, false, true)};
		return true;
	case 59:
	case 62:
	case 99:
		out.keys = {ColKey(0, false, true), ColKey(1, false, true), ColKey(2, false, true)};
		return true;
	case 60:
	case 61:
		out.keys = {ColKey(0), ColKey(1)};
		return true;
	case 63:
		out.keys = {ColKey(0), ColKey(2), ColKey(1)};
		return true;
	case 64:
		out.keys = {ColKey(0), ColKey(1), ColKey(20), ColKey(13), ColKey(16)};
		return true;
	case 70:
		out.keys = {ColKey(3, true, false), RollupCondKey(3, 1, false), ColKey(4, false, false)};
		return true;
	case 71:
		out.keys = {ColKey(4, true, true), ColKey(0, false, true), ColKey(2, false, true), ColKey(3, false, true)};
		return true;
	case 72:
		out.keys = {ColKey(5, true, true), ColKey(0, false, true), ColKey(1, false, true), ColKey(2, false, true)};
		return true;
	case 74:
		out.keys = {ColKey(0, false, true)};
		return true;
	case 75:
		out.keys = {ColKey(8), ColKey(9)};
		return true;
	case 77:
		out.keys = {ColKey(0, false, true), ColKey(1, false, true), ColKey(3, true, false)};
		return true;
	case 80:
		out.keys = {ColKey(0, false, true), ColKey(1, false, true)};
		return true;
	case 85:
		out.keys = {ColKey(0), ColKey(1), ColKey(2), ColKey(3)};
		return true;
	case 89:
		out.keys = {DiffKey(6, 7), ColKey(3), ColKey(0), ColKey(1), ColKey(2),
		            ColKey(4),     ColKey(5), ColKey(6), ColKey(7)};
		return true;
	case 90:
	case 92:
		out.keys = {ColKey(0)};
		return true;
	case 91:
		out.keys = {ColKey(3, true)};
		return true;
	case 93:
		out.keys = {ColKey(1, false, true), ColKey(0, false, true)};
		return true;
	default:
		return false;
	}
}

bool IsUnorderedTpcdsQuery(int query_nr) {
	switch (query_nr) {
	case 9:
	case 13:
	case 28:
	case 32:
	case 38:
	case 48:
	case 87:
	case 88:
	case 97:
		return true;
	default:
		return false;
	}
}

int CompareRowsForOrderMonotonicity(const vector<Value> &lhs, const vector<Value> &rhs, const OrderBySpec &spec) {
	for (const auto &k : spec.keys) {
		const Value lv = k.extract(lhs);
		const Value rv = k.extract(rhs);
		if (lv.IsNull() && rv.IsNull()) {
			continue;
		}
		if (lv.IsNull()) {
			return k.nulls_first ? -1 : 1;
		}
		if (rv.IsNull()) {
			return k.nulls_first ? 1 : -1;
		}
		const int raw = CompareValuesForCanonicalSort(lv, rv);
		const int directed = k.desc ? -raw : raw;
		if (directed < 0) {
			return -1;
		}
		if (directed > 0) {
			if (IsApproxNumericType(lv.type()) && IsApproxNumericType(rv.type()) && CellsMatchWithTolerance(lv, rv)) {
				// Within floating-point accumulation tolerance at this approximate sort key.
				return 0;
			}
			return 1;
		}
	}
	return 0;
}

bool RowSortKeysMatch(const vector<Value> &expected_row, const vector<Value> &actual_row, const OrderBySpec &spec) {
	for (const auto &k : spec.keys) {
		const Value lv = k.extract(expected_row);
		const Value rv = k.extract(actual_row);
		if (!CellsMatchWithTolerance(lv, rv)) {
			return false;
		}
	}
	return true;
}

bool RowStrictlyBeforeBoundary(const vector<Value> &row, const vector<Value> &boundary_row, const OrderBySpec &spec) {
	for (const auto &k : spec.keys) {
		const Value lv = k.extract(row);
		const Value rv = k.extract(boundary_row);
		if (lv.IsNull() && rv.IsNull()) {
			continue;
		}
		if (lv.IsNull()) {
			return k.nulls_first;
		}
		if (rv.IsNull()) {
			return !k.nulls_first;
		}
		if (IsApproxNumericType(lv.type()) && IsApproxNumericType(rv.type()) && CellsMatchWithTolerance(lv, rv)) {
			// Treat approximate-key ties at the LIMIT boundary as boundary rows so strict prefix stays exact.
			return false;
		}
		const int raw = CompareValuesForCanonicalSort(lv, rv);
		const int directed = k.desc ? -raw : raw;
		if (directed != 0) {
			return directed < 0;
		}
	}
	return false;
}

bool ContainsWordInsensitive(const string &lower_haystack, const string &lower_word) {
	if (lower_word.empty() || lower_haystack.size() < lower_word.size()) {
		return false;
	}
	auto is_ident = [](char c) {
		return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_';
	};
	size_t pos = 0;
	while ((pos = lower_haystack.find(lower_word, pos)) != string::npos) {
		const bool left_ok = (pos == 0) || !is_ident(lower_haystack[pos - 1]);
		const size_t after = pos + lower_word.size();
		const bool right_ok = (after == lower_haystack.size()) || !is_ident(lower_haystack[after]);
		if (left_ok && right_ok) {
			return true;
		}
		pos = after;
	}
	return false;
}

bool HasLimitClause(const string &sql) {
	return ContainsWordInsensitive(StringUtil::Lower(sql), "limit");
}

bool TryStripTrailingLimit100(const string &sql, string &out_sql) {
	size_t end = sql.size();
	while (end > 0 && (std::isspace(static_cast<unsigned char>(sql[end - 1])) != 0 || sql[end - 1] == ';')) {
		end--;
	}
	const size_t num_end = end;
	while (end > 0 && std::isdigit(static_cast<unsigned char>(sql[end - 1])) != 0) {
		end--;
	}
	if (num_end - end != 3 || sql.compare(end, 3, "100") != 0) {
		return false;
	}
	const size_t ws_end = end;
	while (end > 0 && std::isspace(static_cast<unsigned char>(sql[end - 1])) != 0) {
		end--;
	}
	if (end == ws_end || end < 5) {
		return false;
	}
	const size_t kw_start = end - 5;
	if (!StringUtil::CIEquals(sql.substr(kw_start, 5), "limit")) {
		return false;
	}
	if (kw_start > 0) {
		const char prev = sql[kw_start - 1];
		if (std::isalnum(static_cast<unsigned char>(prev)) != 0 || prev == '_') {
			return false;
		}
	}
	out_sql = sql.substr(0, kw_start);
	return true;
}

void VerifyOrderSpecMonotonicity(const vector<vector<Value>> &rows, const OrderBySpec &spec, int query_nr) {
	for (idx_t r = 1; r < rows.size(); r++) {
		const int cmp = CompareRowsForOrderMonotonicity(rows[r - 1], rows[r], spec);
		INFO("TPC-DS Q" << query_nr << " ORDER BY monotonicity violation between rows " << (r - 1) << " and " << r);
		REQUIRE(cmp <= 0);
	}
}

void CompareTpcdsQueryResults(Connection &local_oracle_con, QueryResult &expected, QueryResult &actual, int query_nr,
                              const string &stmt_sql) {
	INFO("TPC-DS Q" << query_nr);
	if (expected.HasError()) {
		INFO("Expected (local) error: " << expected.GetError());
	}
	if (actual.HasError()) {
		INFO("Actual (distributed) error: " << actual.GetError());
	}
	REQUIRE(!expected.HasError());
	REQUIRE(!actual.HasError());
	REQUIRE(expected.ColumnCount() == actual.ColumnCount());
	REQUIRE(expected.GetTypes() == actual.GetTypes());

	auto expected_rows = ExtractAllRows(expected);
	auto actual_rows = ExtractAllRows(actual);
	REQUIRE(expected_rows.size() == actual_rows.size());

	// Fast path: exact row-for-row and order-for-order parity.
	if (RowsMatchWithTolerance(expected_rows, actual_rows)) {
		return;
	}

	auto exp_sorted = expected_rows;
	auto act_sorted = actual_rows;
	SortRowsCanonically(exp_sorted, expected.GetTypes());
	SortRowsCanonically(act_sorted, actual.GetTypes());

	OrderBySpec spec;
	const bool has_spec = TryGetTpcdsOrderBySpec(query_nr, spec);

	// Exact multiset parity: valid for unordered queries and for ordered queries whose sort keys tie.
	if (RowsMatchWithTolerance(exp_sorted, act_sorted)) {
		if (IsUnorderedTpcdsQuery(query_nr)) {
			return;
		}
		if (has_spec) {
			VerifyOrderSpecMonotonicity(actual_rows, spec, query_nr);
			for (idx_t r = 0; r < expected_rows.size(); r++) {
				INFO("TPC-DS Q" << query_nr << " sort-key mismatch at row=" << r);
				REQUIRE(RowSortKeysMatch(expected_rows[r], actual_rows[r], spec));
			}
			return;
		}
		// Strictly ordered query returned right multiset in wrong order: fail loudly on first differing row.
		for (idx_t r = 0; r < expected_rows.size(); r++) {
			for (idx_t c = 0; c < expected.ColumnCount(); c++) {
				CompareCell(expected_rows[r][c], actual_rows[r][c], query_nr, r, c);
			}
		}
		return;
	}

	// Tie-at-LIMIT boundary check: if a LIMIT 100 query has multiple rows tied on every ORDER BY key at row 99,
	// different execution orders may legally select a different subset of tied boundary rows while all rows strictly
	// before the boundary key MUST match 100% cell-for-cell, every sort-key tuple 0..99 MUST match, and every actual
	// boundary row MUST uniquely match (1-to-1) a row from the full unlimited single-node boundary tie pool across ALL
	// columns (sort keys and non-sort payload columns).
	if (expected_rows.size() == 100 && HasLimitClause(stmt_sql) && has_spec) {
		VerifyOrderSpecMonotonicity(actual_rows, spec, query_nr);
		bool sort_keys_match = true;
		for (idx_t r = 0; r < expected_rows.size(); r++) {
			if (!RowSortKeysMatch(expected_rows[r], actual_rows[r], spec)) {
				sort_keys_match = false;
				break;
			}
		}
		if (sort_keys_match) {
			const auto &boundary_row = expected_rows.back();
			vector<vector<Value>> exp_strict;
			vector<vector<Value>> act_strict;
			vector<vector<Value>> act_boundary;
			idx_t exp_boundary_cnt = 0;
			for (const auto &row : expected_rows) {
				if (RowStrictlyBeforeBoundary(row, boundary_row, spec)) {
					exp_strict.push_back(row);
				} else {
					exp_boundary_cnt++;
				}
			}
			for (const auto &row : actual_rows) {
				if (RowStrictlyBeforeBoundary(row, boundary_row, spec)) {
					act_strict.push_back(row);
				} else {
					act_boundary.push_back(row);
				}
			}
			if (exp_strict.size() == act_strict.size() && exp_boundary_cnt == act_boundary.size() &&
			    exp_boundary_cnt > 0) {
				SortRowsCanonically(exp_strict, expected.GetTypes());
				SortRowsCanonically(act_strict, actual.GetTypes());
				for (idx_t r = 0; r < exp_strict.size(); r++) {
					for (idx_t c = 0; c < expected.ColumnCount(); c++) {
						CompareCell(exp_strict[r][c], act_strict[r][c], query_nr, r, c);
					}
				}

				string unlimited_sql;
				INFO("TPC-DS Q" << query_nr << " failed to strip trailing LIMIT 100 for boundary tie verification");
				REQUIRE(TryStripTrailingLimit100(stmt_sql, unlimited_sql));

				QueryOk(local_oracle_con, "SET duckskein_execution = 'off'");
				auto unlimited_res = QueryOk(local_oracle_con, unlimited_sql);
				QueryOk(local_oracle_con, "SET duckskein_execution = 'force'");

				const auto all_oracle_rows = ExtractAllRows(*unlimited_res);
				vector<vector<Value>> boundary_pool;
				for (const auto &oracle_row : all_oracle_rows) {
					if (!RowStrictlyBeforeBoundary(oracle_row, boundary_row, spec) &&
					    !RowStrictlyBeforeBoundary(boundary_row, oracle_row, spec)) {
						boundary_pool.push_back(oracle_row);
					}
				}
				REQUIRE(boundary_pool.size() >= act_boundary.size());

				vector<bool> pool_consumed(boundary_pool.size(), false);
				for (idx_t b = 0; b < act_boundary.size(); b++) {
					bool matched = false;
					for (idx_t p = 0; p < boundary_pool.size(); p++) {
						if (pool_consumed[p]) {
							continue;
						}
						if (SingleRowMatchesWithTolerance(boundary_pool[p], act_boundary[b])) {
							pool_consumed[p] = true;
							matched = true;
							break;
						}
					}
					INFO("TPC-DS Q" << query_nr << " LIMIT 100 boundary row " << b
					                << " did not match any remaining row in full single-node tie pool (pool_size="
					                << boundary_pool.size() << ")");
					REQUIRE(matched);
				}
				return;
			}
		}
	}

	// Report the exact first mismatching cell on canonical sorted rows.
	for (idx_t r = 0; r < exp_sorted.size(); r++) {
		for (idx_t c = 0; c < expected.ColumnCount(); c++) {
			CompareCell(exp_sorted[r][c], act_sorted[r][c], query_nr, r, c);
		}
	}
}

//===--------------------------------------------------------------------===//
// Distributed Plan & Execution Optimality Audit (Q01-Q99)
//===--------------------------------------------------------------------===//

struct OutlineNode {
	string name;
	vector<OutlineNode> children;
};

OutlineNode ParseOutlineNode(const string &text, size_t &pos) {
	auto skip_ws = [&]() {
		while (pos < text.size() && std::isspace(static_cast<unsigned char>(text[pos])) != 0) {
			pos++;
		}
	};
	skip_ws();
	OutlineNode node;
	const size_t start = pos;
	int bracket_depth = 0;
	while (pos < text.size()) {
		const char ch = text[pos];
		if (ch == '[') {
			bracket_depth++;
		} else if (ch == ']' && bracket_depth > 0) {
			bracket_depth--;
		} else if (bracket_depth == 0 && (ch == '(' || ch == ')' || ch == ',')) {
			break;
		}
		pos++;
	}
	node.name = text.substr(start, pos - start);
	while (!node.name.empty() && std::isspace(static_cast<unsigned char>(node.name.back())) != 0) {
		node.name.pop_back();
	}
	skip_ws();
	if (pos < text.size() && text[pos] == '(') {
		pos++; // consume '('
		while (pos < text.size()) {
			skip_ws();
			if (pos < text.size() && text[pos] == ')') {
				pos++;
				break;
			}
			const size_t before = pos;
			node.children.push_back(ParseOutlineNode(text, pos));
			skip_ws();
			if (pos < text.size() && text[pos] == ',') {
				pos++;
			} else if (pos < text.size() && text[pos] == ')') {
				pos++;
				break;
			} else if (pos == before) {
				break;
			}
		}
	}
	return node;
}

OutlineNode ParsePhysicalOutlineTree(const string &outline) {
	size_t pos = 0;
	return ParseOutlineNode(outline, pos);
}

bool IsGroupedAggOp(const string &name) {
	return name == "HASH_GROUP_BY" || name == "PERFECT_HASH_GROUP_BY";
}

bool IsHashPartitionedProducerOp(const string &name) {
	return name == "HASH_JOIN" || name == "HASH_GROUP_BY" || name == "PERFECT_HASH_GROUP_BY";
}

bool OutlineContainsOp(const OutlineNode &node, const std::function<bool(const string &)> &pred) {
	if (pred(node.name)) {
		return true;
	}
	for (const auto &child : node.children) {
		if (OutlineContainsOp(child, pred)) {
			return true;
		}
	}
	return false;
}

uint64_t CountOutlineOps(const OutlineNode &node, const std::function<bool(const string &)> &pred) {
	uint64_t count = pred(node.name) ? 1ULL : 0ULL;
	for (const auto &child : node.children) {
		count += CountOutlineOps(child, pred);
	}
	return count;
}

struct QueryPlanAuditRow {
	int query_nr = 0;
	uint64_t result_rows = 0;
	string decision;
	uint64_t total_stages = 0;
	uint64_t worker_stages = 0;
	uint64_t broadcast_exchanges = 0;
	uint64_t hash_exchanges = 0;
	uint64_t gather_exchanges = 0;
	uint64_t partial_final_aggs = 0;
	uint64_t local_topn = 0;
	uint64_t copart_eliminated = 0;
	uint64_t planned_filters = 0;
	uint64_t published_filters = 0;
	uint64_t filter_rows_before = 0;
	uint64_t filter_pruned_rows = 0;
	uint32_t nodes_participated = 0;
	uint64_t total_bytes_exchanged = 0;
	uint64_t worker_opt_invocations = 0;
	uint64_t worker_stages_executed[3] = {0, 0, 0};
	uint64_t worker_rows_produced[3] = {0, 0, 0};
	uint64_t worker_bytes_sent[3] = {0, 0, 0};
	bool has_limit = false;
	bool has_group_by = false;
	bool has_fact_scan = false;
	bool has_small_dim_join = false;
	bool has_star_join = false;
	vector<string> warnings;
	string raw_explain_json;
};

void InspectSqlFeatures(const string &sql, QueryPlanAuditRow &row) {
	const string lower = StringUtil::Lower(sql);
	row.has_limit = row.has_limit || ContainsWordInsensitive(lower, "limit");
	row.has_group_by =
	    row.has_group_by || (ContainsWordInsensitive(lower, "group") && lower.find("group by") != string::npos);

	static const vector<string> fact_tables = {"store_sales",     "catalog_sales", "web_sales", "store_returns",
	                                           "catalog_returns", "web_returns",   "inventory"};
	static const vector<string> small_multi_file_dims = {
	    "item", "customer", "customer_address", "ship_mode", "income_band", "household_demographics", "date_dim"};
	static const vector<string> all_dim_tables = {"date_dim",
	                                              "time_dim",
	                                              "item",
	                                              "customer",
	                                              "customer_address",
	                                              "customer_demographics",
	                                              "household_demographics",
	                                              "store",
	                                              "warehouse",
	                                              "call_center",
	                                              "web_site",
	                                              "web_page",
	                                              "catalog_page",
	                                              "promotion",
	                                              "ship_mode",
	                                              "reason",
	                                              "income_band"};

	for (const auto &t : fact_tables) {
		if (ContainsWordInsensitive(lower, t)) {
			row.has_fact_scan = true;
			break;
		}
	}
	if (row.has_fact_scan) {
		for (const auto &t : small_multi_file_dims) {
			if (ContainsWordInsensitive(lower, t)) {
				row.has_small_dim_join = true;
				break;
			}
		}
		uint32_t dim_count = 0;
		for (const auto &t : all_dim_tables) {
			if (ContainsWordInsensitive(lower, t)) {
				dim_count++;
			}
		}
		if (dim_count >= 2) {
			row.has_star_join = true;
		}
	}
}

void AnalyzeExplainJsonAndAudit(Connection &con, const string &stmt_sql, const string &expected_cluster,
                                uint64_t expected_workers, int query_nr, bool require_shared_spool,
                                QueryPlanAuditRow &audit) {
	auto ex = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) " + stmt_sql);
	INFO("TPC-DS Q" << query_nr);
	REQUIRE(ex->RowCount() == 1);
	REQUIRE(Cell(*ex, 0, 0).ToString() == "physical_plan");
	const string payload = Cell(*ex, 1, 0).ToString();
	audit.raw_explain_json = payload;

	JSONParseError err;
	auto doc = JSONDocument::TryParse(payload.data(), payload.size(), err);
	INFO("TPC-DS Q" << query_nr << " EXPLAIN JSON parse error: " << err.message << "\nPayload:\n" << payload);
	REQUIRE(!err.HasError());
	REQUIRE(doc != nullptr);

	auto root = doc->GetRoot();
	REQUIRE(root.IsObject());
	REQUIRE(CountTopLevelJsonFields(root) <= 40);
	REQUIRE(IsLowerHex64(root.GetMember("snapshot_digest").GetString()));
	const string decision = root.GetMember("decision").GetString();
	REQUIRE(decision != "LOCAL");
	audit.decision = decision;

	auto cluster = root.GetMember("cluster");
	REQUIRE(cluster.IsObject());
	REQUIRE(cluster.GetMember("name").GetString() == expected_cluster);
	REQUIRE(cluster.GetMember("configured_worker_count").GetUnsignedInteger() == expected_workers);
	REQUIRE(cluster.GetMember("available_worker_count").GetUnsignedInteger() == expected_workers);

	auto worker_positions = root.GetMember("worker_positions");
	REQUIRE(worker_positions.IsArray());
	uint64_t worker_pos_count = 0;
	worker_positions.IterateArray([&](JSONValue) { worker_pos_count++; });
	REQUIRE(worker_pos_count == expected_workers);

	struct ParsedFragment {
		string id;
		string placement;
		string outline;
		OutlineNode tree;
		bool is_worker = false;
	};
	struct ParsedExchange {
		string producer;
		string consumer;
		string distribution;
		string mode;
	};

	std::unordered_map<string, ParsedFragment> frag_map;
	vector<string> frag_order;
	auto fragments = root.GetMember("fragments");
	REQUIRE(fragments.IsArray());
	uint64_t total_fragments = 0;
	uint64_t worker_fragments = 0;
	fragments.IterateArray([&](JSONValue frag) {
		total_fragments++;
		if (!frag.IsObject()) {
			return;
		}
		ParsedFragment pf;
		auto id_val = frag.GetMember("fragment_id");
		auto pl_val = frag.GetMember("placement");
		auto out_val = frag.GetMember("physical_outline");
		if (id_val.IsString()) {
			pf.id = id_val.GetString();
		}
		if (pl_val.IsString()) {
			pf.placement = pl_val.GetString();
		}
		if (out_val.IsString()) {
			pf.outline = out_val.GetString();
		}
		pf.is_worker = (pf.placement.find("WORKER") != string::npos);
		if (pf.is_worker) {
			worker_fragments++;
		}
		pf.tree = ParsePhysicalOutlineTree(pf.outline);
		frag_order.push_back(pf.id);
		frag_map.emplace(pf.id, std::move(pf));
	});
	REQUIRE(total_fragments >= 1);
	REQUIRE(worker_fragments >= 1);

	vector<ParsedExchange> parsed_exchanges;
	std::unordered_map<string, uint64_t> incoming_hash_count;
	std::unordered_map<string, uint64_t> incoming_bcast_count;
	auto exchanges = root.GetMember("exchanges");
	REQUIRE(exchanges.IsArray());
	exchanges.IterateArray([&](JSONValue ex_val) {
		if (!ex_val.IsObject()) {
			return;
		}
		ParsedExchange pe;
		if (ex_val.GetMember("producer_fragment").IsString()) {
			pe.producer = ex_val.GetMember("producer_fragment").GetString();
		}
		if (ex_val.GetMember("consumer_fragment").IsString()) {
			pe.consumer = ex_val.GetMember("consumer_fragment").GetString();
		}
		if (ex_val.GetMember("distribution").IsString()) {
			pe.distribution = ex_val.GetMember("distribution").GetString();
		}
		if (ex_val.GetMember("mode").IsString()) {
			pe.mode = ex_val.GetMember("mode").GetString();
		}
		if (require_shared_spool) {
			REQUIRE(pe.mode == "SHARED_SPOOL");
		}
		if (pe.distribution == "BROADCAST") {
			audit.broadcast_exchanges++;
			incoming_bcast_count[pe.consumer]++;
		} else if (pe.distribution == "HASH") {
			audit.hash_exchanges++;
			incoming_hash_count[pe.consumer]++;
		} else if (pe.distribution == "GATHER") {
			audit.gather_exchanges++;
		}
		parsed_exchanges.push_back(std::move(pe));
	});

	uint64_t planned_filters = 0;
	auto filters = root.GetMember("filters");
	if (filters.IsArray()) {
		filters.IterateArray([&](JSONValue) { planned_filters++; });
	}

	audit.total_stages += total_fragments;
	audit.worker_stages += worker_fragments;
	audit.planned_filters += planned_filters;

	// Detect two-stage Partial -> Final aggregations (grouped over HASH and ungrouped over GATHER).
	std::unordered_set<string> partial_agg_producers;
	for (const auto &pe : parsed_exchanges) {
		auto prod_it = frag_map.find(pe.producer);
		auto cons_it = frag_map.find(pe.consumer);
		if (prod_it == frag_map.end() || cons_it == frag_map.end() || !prod_it->second.is_worker) {
			continue;
		}
		const auto &prod = prod_it->second;
		const auto &cons = cons_it->second;
		if (pe.distribution == "HASH" && IsGroupedAggOp(prod.tree.name) &&
		    OutlineContainsOp(cons.tree, IsGroupedAggOp)) {
			audit.partial_final_aggs++;
			partial_agg_producers.insert(prod.id);
		} else if (pe.distribution == "GATHER" && prod.tree.name == "UNGROUPED_AGGREGATE" &&
		           OutlineContainsOp(cons.tree, [](const string &n) { return n == "UNGROUPED_AGGREGATE"; })) {
			audit.partial_final_aggs++;
			partial_agg_producers.insert(prod.id);
		}
	}

	// Count Worker-local TopN pushdowns and co-partitioned shuffle avoidances inside Worker fragments.
	for (const auto &fid : frag_order) {
		const auto &frag = frag_map[fid];
		if (!frag.is_worker) {
			continue;
		}
		audit.local_topn += CountOutlineOps(frag.tree, [](const string &n) { return n == "TOP_N"; });

		const uint64_t in_hash = incoming_hash_count[fid];
		const uint64_t in_bcast = incoming_bcast_count[fid];
		const bool is_partial_root = (partial_agg_producers.count(fid) > 0);

		std::function<void(const OutlineNode &, bool)> count_copart = [&](const OutlineNode &node, bool is_root) {
			if (in_hash > 0 && IsGroupedAggOp(node.name) && !(is_root && is_partial_root) && !node.children.empty()) {
				// Group-by executing in-place above a hash-partitioned join/aggregate avoids a HASH_REPARTITION.
				if (OutlineContainsOp(node.children[0], IsHashPartitionedProducerOp)) {
					audit.copart_eliminated++;
				}
			} else if (node.name == "HASH_JOIN" && node.children.size() >= 2) {
				const bool left_hp = OutlineContainsOp(node.children[0], IsHashPartitionedProducerOp);
				const bool right_hp = OutlineContainsOp(node.children[1], IsHashPartitionedProducerOp);
				if (left_hp && right_hp) {
					audit.copart_eliminated += 2;
				} else if (in_hash > 0 && in_bcast == 0 && (left_hp || right_hp)) {
					const auto &other = left_hp ? node.children[1] : node.children[0];
					if (OutlineContainsOp(
					        other, [](const string &n) { return n == "TABLE_SCAN[__duckskein_exchange_source]"; })) {
						audit.copart_eliminated += 1;
					}
				}
			}
			for (const auto &child : node.children) {
				count_copart(child, /*is_root=*/false);
			}
		};
		count_copart(frag.tree, /*is_root=*/true);
	}
}

void VerifyAndRecordExecutionSummary(DatabaseInstance &db, const string &expected_cluster, uint32_t expected_workers,
                                     int query_nr, string &prev_query_id, QueryPlanAuditRow &audit) {
	DistributedQueryExecutionSummary summary;
	const bool has_summary = DistributedQueryCoordinator::GetLastExecutionSummary(db, summary);
	INFO("TPC-DS Q" << query_nr << " cluster=" << expected_cluster << " prev_query_id=" << prev_query_id
	                << " query_id=" << summary.query_id);
	REQUIRE(has_summary);
	REQUIRE(!summary.query_id.empty());
	REQUIRE(summary.query_id != prev_query_id);
	prev_query_id = summary.query_id;

	REQUIRE(summary.cluster_name == expected_cluster);
	REQUIRE(summary.total_stages >= 1);
	REQUIRE(summary.total_worker_optimizer_invocations == 0);
	REQUIRE(summary.per_worker.size() == expected_workers);

	uint32_t active_nodes = 0;
	for (const auto &ws : summary.per_worker) {
		INFO("TPC-DS Q" << query_nr << " worker=" << ws.worker_position << " ep=" << ws.endpoint
		                << " stages=" << ws.stages_executed << " opt=" << ws.optimizer_invocations);
		REQUIRE(ws.optimizer_invocations == 0);
		REQUIRE(ws.stages_executed >= 1);
		active_nodes++;
		if (ws.worker_position < 3) {
			audit.worker_stages_executed[ws.worker_position] += ws.stages_executed;
			audit.worker_rows_produced[ws.worker_position] += ws.rows_produced;
			audit.worker_bytes_sent[ws.worker_position] += ws.bytes_sent;
		}
	}
	REQUIRE(active_nodes == expected_workers);
	audit.nodes_participated = std::max(audit.nodes_participated, active_nodes);
	audit.total_bytes_exchanged += summary.total_bytes_exchanged;
	audit.worker_opt_invocations += summary.total_worker_optimizer_invocations;

	for (const auto &rf : summary.per_filter) {
		if (rf.state == "PUBLISHED") {
			audit.published_filters++;
		}
		audit.filter_rows_before += rf.rows_before;
		audit.filter_pruned_rows += rf.pruned_rows;
	}
}

void PopulateOptimalityWarnings(QueryPlanAuditRow &row) {
	if (row.decision == "LOCAL" || row.worker_stages == 0) {
		row.warnings.push_back("NOT_DISTRIBUTED");
	}
	if (row.nodes_participated < 3) {
		row.warnings.push_back("UNDER_3_NODES");
	}
	if (row.worker_opt_invocations > 0) {
		row.warnings.push_back("WORKER_OPT_NONZERO");
	}
	if (row.has_limit && row.local_topn == 0) {
		row.warnings.push_back("NO_LOCAL_TOPN");
	}
	if (row.has_group_by && row.partial_final_aggs == 0 && row.copart_eliminated == 0) {
		row.warnings.push_back("NO_PARTIAL_FINAL_AGG");
	}
	if (row.has_small_dim_join && row.broadcast_exchanges == 0 && row.hash_exchanges > 0) {
		row.warnings.push_back("NO_BROADCAST_ON_DIM");
	}
	if (row.has_star_join && row.hash_exchanges >= 2 && row.planned_filters == 0) {
		row.warnings.push_back("NO_RUNTIME_FILTER_ON_STAR");
	}
	if (row.gather_exchanges > 1) {
		row.warnings.push_back("MULTI_GATHER");
	}
}

string FormatTpcdsAuditReport(const vector<QueryPlanAuditRow> &rows, double sf) {
	std::ostringstream oss;
	oss << "=== DuckSkein 3-Node TPC-DS Plan & Execution Audit (Q01-Q99, sf=" << std::fixed << std::setprecision(4)
	    << sf << ") ===\n";
	oss << "Q#  | Dec    | Rows | Stg(W) | Exch(B/H/G) | PF | TopN | CoP | RF(P/Pub) | Pruned |   Bytes | Nodes | "
	       "W_Stg[0,1,2] | W_Rows[0,1,2]         | Warnings\n";
	oss << "----+--------+------+--------+-------------+----+------+-----+-----------+--------+---------+-------+-"
	       "-------------+-----------------------+----------------\n";

	uint64_t dist_queries = 0;
	uint64_t all3_queries = 0;
	uint64_t total_opt = 0;
	uint64_t total_bcast = 0;
	uint64_t total_hash = 0;
	uint64_t total_gather = 0;
	uint64_t total_pf = 0;
	uint64_t total_topn = 0;
	uint64_t total_copart = 0;
	uint64_t total_rf_planned = 0;
	uint64_t total_rf_pub = 0;
	uint64_t total_pruned = 0;
	uint64_t total_bytes = 0;
	uint64_t q_bcast = 0;
	uint64_t q_pf = 0;
	uint64_t q_topn = 0;
	uint64_t q_copart = 0;
	uint64_t q_rf = 0;
	uint64_t q_warn = 0;

	for (const auto &r : rows) {
		if (r.decision != "LOCAL" && r.worker_stages > 0) {
			dist_queries++;
		}
		if (r.nodes_participated == 3) {
			all3_queries++;
		}
		total_opt += r.worker_opt_invocations;
		total_bcast += r.broadcast_exchanges;
		total_hash += r.hash_exchanges;
		total_gather += r.gather_exchanges;
		total_pf += r.partial_final_aggs;
		total_topn += r.local_topn;
		total_copart += r.copart_eliminated;
		total_rf_planned += r.planned_filters;
		total_rf_pub += r.published_filters;
		total_pruned += r.filter_pruned_rows;
		total_bytes += r.total_bytes_exchanged;
		if (r.broadcast_exchanges > 0) {
			q_bcast++;
		}
		if (r.partial_final_aggs > 0) {
			q_pf++;
		}
		if (r.local_topn > 0) {
			q_topn++;
		}
		if (r.copart_eliminated > 0) {
			q_copart++;
		}
		if (r.planned_filters > 0) {
			q_rf++;
		}
		if (!r.warnings.empty()) {
			q_warn++;
		}

		const string stg_col = std::to_string(r.total_stages) + "(" + std::to_string(r.worker_stages) + ")";
		const string exch_col = (r.broadcast_exchanges == 0 && r.hash_exchanges == 0 && r.gather_exchanges == 0)
		                            ? string("NONE")
		                            : (std::to_string(r.broadcast_exchanges) + "/" + std::to_string(r.hash_exchanges) +
		                               "/" + std::to_string(r.gather_exchanges));
		const string rf_col = std::to_string(r.planned_filters) + "/" + std::to_string(r.published_filters);
		const string nodes_col = std::to_string(r.nodes_participated) + "/3";
		const string wstg_col = "[" + std::to_string(r.worker_stages_executed[0]) + "," +
		                        std::to_string(r.worker_stages_executed[1]) + "," +
		                        std::to_string(r.worker_stages_executed[2]) + "]";
		const string wrows_col = "[" + std::to_string(r.worker_rows_produced[0]) + "," +
		                         std::to_string(r.worker_rows_produced[1]) + "," +
		                         std::to_string(r.worker_rows_produced[2]) + "]";
		const string warn_col = r.warnings.empty() ? string("OK") : StringUtil::Join(r.warnings, ",");

		oss << "Q" << std::setw(2) << std::setfill('0') << r.query_nr << std::setfill(' ') << " | " << std::left
		    << std::setw(6) << r.decision << std::right << " | " << std::setw(4) << r.result_rows << " | "
		    << std::setw(6) << stg_col << " | " << std::setw(11) << exch_col << " | " << std::setw(2)
		    << r.partial_final_aggs << " | " << std::setw(4) << r.local_topn << " | " << std::setw(3)
		    << r.copart_eliminated << " | " << std::setw(9) << rf_col << " | " << std::setw(6) << r.filter_pruned_rows
		    << " | " << std::setw(7) << r.total_bytes_exchanged << " | " << std::setw(5) << nodes_col << " | "
		    << std::setw(12) << wstg_col << " | " << std::left << std::setw(21) << wrows_col << " | " << warn_col
		    << std::right << "\n";
	}

	oss << "----+--------+------+--------+-------------+----+------+-----+-----------+--------+---------+-------+-"
	       "-------------+-----------------------+----------------\n";
	oss << "SUMMARY (" << rows.size() << " queries): dist=" << dist_queries << "/" << rows.size()
	    << ", 3-node=" << all3_queries << "/" << rows.size() << ", worker_opt=" << total_opt
	    << ", exch(B=" << total_bcast << "[" << q_bcast << "q]/H=" << total_hash << "/G=" << total_gather
	    << "), PF=" << total_pf << "[" << q_pf << "q], TopN=" << total_topn << "[" << q_topn
	    << "q], CoP=" << total_copart << "[" << q_copart << "q], RF=" << total_rf_planned << "(pub=" << total_rf_pub
	    << ")[" << q_rf << "q], pruned=" << total_pruned << ", bytes=" << total_bytes << ", warned=" << q_warn << "\n";
	return oss.str();
}

void RaiseSoftFdLimitBestEffort() {
	struct rlimit rl;
	if (::getrlimit(RLIMIT_NOFILE, &rl) != 0) {
		return;
	}
	const rlim_t target = 8192;
	if (rl.rlim_cur >= target) {
		return;
	}
	rlim_t desired = target;
	if (rl.rlim_max != RLIM_INFINITY && desired > rl.rlim_max) {
		desired = rl.rlim_max;
	}
	if (desired > rl.rlim_cur) {
		rl.rlim_cur = desired;
		(void)::setrlimit(RLIMIT_NOFILE, &rl);
	}
}

} // namespace

TEST_CASE("TPC-DS all 99 queries (Q01-Q99) execute bit-exact across 3 real Worker processes over TCP",
          "[duckskein][tpcds][cluster]") {
	RaiseSoftFdLimitBestEffort();
	const double sf = ResolveTpcdsScaleFactor();
	ScopedTempDir dataset_dir("duckskein_tpcds3_data");
	const auto dataset = ExportTpcdsParquetDataset(dataset_dir.dir, sf, /*parts_per_large_table=*/6);
	REQUIRE(dataset.tables.size() == 24);
	REQUIRE(dataset.queries.size() == 99);

	const auto ports = PickFreeLoopbackPorts(3);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	const string worker1_ep = "127.0.0.1:" + std::to_string(ports[1]);
	const string worker2_ep = "127.0.0.1:" + std::to_string(ports[2]);

	WorkerProcessOptions w1_opts;
	w1_opts.endpoint = worker1_ep;
	WorkerProcessOptions w2_opts;
	w2_opts.endpoint = worker2_ep;

	ScopedWorkerProcess worker1(w1_opts);
	ScopedWorkerProcess worker2(w2_opts);
	REQUIRE(worker1.BoundEndpoint() == worker1_ep);
	REQUIRE(worker2.BoundEndpoint() == worker2_ep);

	DuckDB coord_db(nullptr);
	LoadDuckSkeinInto(coord_db);
	Connection con(coord_db);
	if (!coord_db.ExtensionIsLoaded("parquet")) {
		(void)con.Query("LOAD parquet");
	}

	auto start_res = QueryOk(con, "CALL duckskein_start_worker('" + coord_ep + "')");
	REQUIRE(Cell(*start_res, 0, 0).ToString() == "READY");
	REQUIRE(Cell(*start_res, 1, 0).ToString() == coord_ep);

	auto create_res = QueryOk(con, "CALL duckskein_create_cluster('tpcds3')");
	REQUIRE(Cell(*create_res, 2, 0).GetValue<uint64_t>() == 1);

	auto add1_res = QueryOk(con, "CALL duckskein_add_worker('tpcds3', '" + worker1_ep + "')");
	REQUIRE(Cell(*add1_res, 2, 0).GetValue<uint64_t>() == 2);

	auto add2_res = QueryOk(con, "CALL duckskein_add_worker('tpcds3', '" + worker2_ep + "')");
	REQUIRE(Cell(*add2_res, 2, 0).GetValue<uint64_t>() == 3);

	VerifyClusterCheckAllOk(con, "tpcds3", {coord_ep, worker1_ep, worker2_ep}, "PLAINTEXT_LOOPBACK");

	AttachParquetTpcdsViews(con, dataset_dir.dir, dataset.tables);

	const bool dump_plans = (std::getenv("DUCKSKEIN_DUMP_TPCDS_PLANS") != nullptr);
	vector<QueryPlanAuditRow> audit_rows;
	audit_rows.reserve(99);
	string prev_query_id;

	for (int q = 1; q <= 99; q++) {
		const string &raw_sql = dataset.queries[static_cast<size_t>(q - 1)];
		const auto statements = SplitSqlStatements(raw_sql);
		INFO("TPC-DS Q" << q);
		REQUIRE(!statements.empty());

		QueryPlanAuditRow audit;
		audit.query_nr = q;

		for (const auto &stmt : statements) {
			InspectSqlFeatures(stmt, audit);

			// Single-node DuckDB reference oracle.
			QueryOk(con, "SET duckskein_execution = 'off'");
			auto expected = QueryOk(con, stmt);

			// Distributed 3-node execution over TCP + static EXPLAIN snapshot audit.
			QueryOk(con, "SET duckskein_execution = 'force'");
			QueryOk(con, "SET duckskein_cluster = 'tpcds3'");
			AnalyzeExplainJsonAndAudit(con, stmt, "tpcds3", 3, q, /*require_shared_spool=*/false, audit);

			auto actual = QueryOk(con, stmt);
			VerifyAndRecordExecutionSummary(*coord_db.instance, "tpcds3", 3, q, prev_query_id, audit);

			CompareTpcdsQueryResults(con, *expected, *actual, q, stmt);
			audit.result_rows += static_cast<uint64_t>(actual->RowCount());
		}

		PopulateOptimalityWarnings(audit);
		if (dump_plans) {
			std::fprintf(stderr,
			             "TPCDS_Q%02d rows=%llu stages=%llu(%lluW) exch=%lluB/%lluH/%lluG pf=%llu topn=%llu cop=%llu "
			             "rf=%llu/%llu pruned=%llu bytes=%llu w_rows=[%llu,%llu,%llu]\n",
			             q, static_cast<unsigned long long>(audit.result_rows),
			             static_cast<unsigned long long>(audit.total_stages),
			             static_cast<unsigned long long>(audit.worker_stages),
			             static_cast<unsigned long long>(audit.broadcast_exchanges),
			             static_cast<unsigned long long>(audit.hash_exchanges),
			             static_cast<unsigned long long>(audit.gather_exchanges),
			             static_cast<unsigned long long>(audit.partial_final_aggs),
			             static_cast<unsigned long long>(audit.local_topn),
			             static_cast<unsigned long long>(audit.copart_eliminated),
			             static_cast<unsigned long long>(audit.planned_filters),
			             static_cast<unsigned long long>(audit.published_filters),
			             static_cast<unsigned long long>(audit.filter_pruned_rows),
			             static_cast<unsigned long long>(audit.total_bytes_exchanged),
			             static_cast<unsigned long long>(audit.worker_rows_produced[0]),
			             static_cast<unsigned long long>(audit.worker_rows_produced[1]),
			             static_cast<unsigned long long>(audit.worker_rows_produced[2]));
			std::fprintf(stderr, "TPCDS_PLAN_JSON Q%02d %s\n", q, audit.raw_explain_json.c_str());
			std::fflush(stderr);
		}
		audit_rows.push_back(std::move(audit));
	}

	const string audit_report = FormatTpcdsAuditReport(audit_rows, sf);
	std::fwrite(audit_report.data(), 1, audit_report.size(), stdout);
	std::fflush(stdout);

	const char *report_path = std::getenv("DUCKSKEIN_TPCDS_PLAN_REPORT_PATH");
	if (report_path != nullptr && report_path[0] != '\0') {
		std::ofstream out_file(report_path, std::ios::out | std::ios::trunc);
		INFO("Writing TPC-DS plan audit report to " << report_path);
		REQUIRE(out_file.is_open());
		out_file << audit_report;
		out_file.flush();
		REQUIRE(out_file.good());
	}

	// Suite-wide distributed execution & plan optimality assertions across all 99 official TPC-DS queries.
	REQUIRE(audit_rows.size() == 99);
	uint64_t queries_distributed = 0;
	uint64_t queries_all_3_nodes = 0;
	uint64_t total_worker_opt_invocations = 0;
	uint64_t queries_with_broadcast = 0;
	uint64_t queries_with_partial_final = 0;
	uint64_t queries_with_local_topn = 0;
	uint64_t queries_with_planned_filters = 0;
	uint64_t total_pruned_rows = 0;

	for (const auto &r : audit_rows) {
		if (r.decision != "LOCAL" && r.worker_stages >= 1) {
			queries_distributed++;
		}
		if (r.nodes_participated == 3) {
			queries_all_3_nodes++;
		}
		total_worker_opt_invocations += r.worker_opt_invocations;
		if (r.broadcast_exchanges > 0) {
			queries_with_broadcast++;
		}
		if (r.partial_final_aggs > 0) {
			queries_with_partial_final++;
		}
		if (r.local_topn > 0) {
			queries_with_local_topn++;
		}
		if (r.planned_filters > 0) {
			queries_with_planned_filters++;
		}
		total_pruned_rows += r.filter_pruned_rows;
	}

	REQUIRE(queries_distributed == 99);
	REQUIRE(queries_all_3_nodes == 99);
	REQUIRE(total_worker_opt_invocations == 0);
	REQUIRE(queries_with_broadcast >= 10);
	REQUIRE(queries_with_partial_final >= 10);
	REQUIRE(queries_with_local_topn >= 10);
	REQUIRE(queries_with_planned_filters >= 1);
	REQUIRE(total_pruned_rows > 0);

	// Verify complex SQL showcase queries explicitly executed distributed with valid EXPLAIN snapshots:
	// ROLLUP (Q05, Q18, Q36), WINDOW (Q12, Q47, Q51), multi-CTE (Q01, Q04, Q11),
	// INTERSECT/EXCEPT (Q08, Q38, Q87), FULL OUTER JOIN (Q97).
	for (int showcase_q : {1, 4, 5, 8, 11, 12, 18, 36, 38, 47, 51, 87, 97}) {
		const auto &row = audit_rows[static_cast<size_t>(showcase_q - 1)];
		INFO("Showcase TPC-DS Q" << showcase_q);
		REQUIRE(row.decision != "LOCAL");
		REQUIRE(row.worker_stages >= 1);
		REQUIRE(row.nodes_participated == 3);
		REQUIRE(row.worker_opt_invocations == 0);
	}

	auto stop_res = QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
	REQUIRE(Cell(*stop_res, 0, 0).ToString() == "STOPPED");
}

TEST_CASE("TPC-DS complex queries (ROLLUP, WINDOW, CTE, INTERSECT, FULL OUTER JOIN) over SHARED_SPOOL across 3 nodes",
          "[duckskein][tpcds][cluster]") {
	const double sf = ResolveTpcdsScaleFactor();
	ScopedTempDir dataset_dir("duckskein_tpcds3_spool_data");
	ScopedTempDir spool_dir("duckskein_tpcds3_spool_exchange");
	const auto dataset = ExportTpcdsParquetDataset(dataset_dir.dir, sf, /*parts_per_large_table=*/6);
	REQUIRE(dataset.tables.size() == 24);
	REQUIRE(dataset.queries.size() == 99);

	const auto ports = PickFreeLoopbackPorts(3);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	const string worker1_ep = "127.0.0.1:" + std::to_string(ports[1]);
	const string worker2_ep = "127.0.0.1:" + std::to_string(ports[2]);

	WorkerProcessOptions w1_opts;
	w1_opts.endpoint = worker1_ep;
	WorkerProcessOptions w2_opts;
	w2_opts.endpoint = worker2_ep;

	ScopedWorkerProcess worker1(w1_opts);
	ScopedWorkerProcess worker2(w2_opts);
	REQUIRE(worker1.BoundEndpoint() == worker1_ep);
	REQUIRE(worker2.BoundEndpoint() == worker2_ep);

	DuckDB coord_db(nullptr);
	LoadDuckSkeinInto(coord_db);
	Connection con(coord_db);
	if (!coord_db.ExtensionIsLoaded("parquet")) {
		(void)con.Query("LOAD parquet");
	}

	auto start_res = QueryOk(con, "CALL duckskein_start_worker('" + coord_ep + "')");
	REQUIRE(Cell(*start_res, 0, 0).ToString() == "READY");

	QueryOk(con, "CALL duckskein_create_cluster('tpcds3_spool')");
	QueryOk(con, "CALL duckskein_add_worker('tpcds3_spool', '" + worker1_ep + "')");
	QueryOk(con, "CALL duckskein_add_worker('tpcds3_spool', '" + worker2_ep + "')");
	VerifyClusterCheckAllOk(con, "tpcds3_spool", {coord_ep, worker1_ep, worker2_ep}, "PLAINTEXT_LOOPBACK");

	AttachParquetTpcdsViews(con, dataset_dir.dir, dataset.tables);

	const string spool_uri = std::filesystem::absolute(spool_dir.dir).string();
	QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlLiteral(spool_uri) + "'");
	QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");

	string prev_query_id;
	for (int q : {1, 5, 12, 18, 36, 38, 51, 87, 97}) {
		const string &raw_sql = dataset.queries[static_cast<size_t>(q - 1)];
		const auto statements = SplitSqlStatements(raw_sql);
		INFO("SHARED_SPOOL TPC-DS Q" << q);
		REQUIRE(!statements.empty());

		QueryPlanAuditRow audit;
		audit.query_nr = q;

		for (const auto &stmt : statements) {
			QueryOk(con, "SET duckskein_execution = 'off'");
			auto expected = QueryOk(con, stmt);

			QueryOk(con, "SET duckskein_execution = 'force'");
			QueryOk(con, "SET duckskein_cluster = 'tpcds3_spool'");
			AnalyzeExplainJsonAndAudit(con, stmt, "tpcds3_spool", 3, q, /*require_shared_spool=*/true, audit);

			auto actual = QueryOk(con, stmt);
			VerifyAndRecordExecutionSummary(*coord_db.instance, "tpcds3_spool", 3, q, prev_query_id, audit);

			CompareTpcdsQueryResults(con, *expected, *actual, q, stmt);

			// Spool segments must be removed once the distributed query finishes.
			INFO("Checking SHARED_SPOOL cleanup after TPC-DS Q" << q);
			REQUIRE(CountRegularFilesRecursive(spool_dir.dir) == 0);
		}
	}

	auto stop_res = QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
	REQUIRE(Cell(*stop_res, 0, 0).ToString() == "STOPPED");
}
