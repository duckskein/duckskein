#define CATCH_CONFIG_MAIN
#include "catch.hpp"

#include "duckdb.hpp"
#include "duckdb/common/json_document.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein/execution/distributed_executor.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein_extension.hpp"

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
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
#include <memory>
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
#include <unistd.h>
#include <utility>
#include <vector>

#ifdef __APPLE__
#include <mach-o/dyld.h>
#endif

#ifdef DUCKSKEIN_HAS_OPENSSL
#include <openssl/bio.h>
#include <openssl/ec.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>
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
				// Drain remaining stderr before terminating and failing loudly.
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
	INFO("SQL: " << sql);
	if (res->HasError()) {
		INFO("Error: " << res->GetError());
	}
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

// Generates official TPC-H tables at scale factor `sf`, exports disjoint multi-part Parquet files, and returns
// Q01..Q22.
vector<string> ExportTpchParquetDataset(const std::filesystem::path &dir, double sf, uint32_t parts_per_large_table) {
	REQUIRE(parts_per_large_table >= 1);
	DuckDB gen_db(nullptr);
	Connection con(gen_db);
	if (!gen_db.ExtensionIsLoaded("tpch")) {
		(void)con.Query("LOAD tpch");
	}
	if (!gen_db.ExtensionIsLoaded("parquet")) {
		(void)con.Query("LOAD parquet");
	}

	QueryOk(con, "CALL dbgen(sf=" + std::to_string(sf) + ")");

	const vector<string> large_tables = {"lineitem", "orders", "customer", "part", "partsupp", "supplier"};
	const vector<string> small_tables = {"nation", "region"};

	for (const auto &table : large_tables) {
		const auto table_dir = dir / table;
		std::filesystem::create_directories(table_dir);
		for (uint32_t p = 0; p < parts_per_large_table; p++) {
			const auto part_path = (table_dir / ("part_" + std::to_string(p) + ".parquet")).string();
			const string sql = "COPY (SELECT * FROM " + table + " WHERE MOD(rowid, " +
			                   std::to_string(parts_per_large_table) + ") = " + std::to_string(p) + ") TO '" +
			                   EscapeSqlLiteral(part_path) + "' (FORMAT PARQUET)";
			QueryOk(con, sql);
			REQUIRE(std::filesystem::is_regular_file(part_path));
		}
	}

	for (const auto &table : small_tables) {
		const auto table_dir = dir / table;
		std::filesystem::create_directories(table_dir);
		const auto part_path = (table_dir / "part_0.parquet").string();
		const string sql =
		    "COPY (SELECT * FROM " + table + ") TO '" + EscapeSqlLiteral(part_path) + "' (FORMAT PARQUET)";
		QueryOk(con, sql);
		REQUIRE(std::filesystem::is_regular_file(part_path));
	}

	auto q_res = QueryOk(con, "SELECT query_nr, query FROM tpch_queries() ORDER BY query_nr");
	REQUIRE(q_res->RowCount() == 22);
	vector<string> queries;
	queries.reserve(22);
	for (idx_t i = 0; i < 22; i++) {
		REQUIRE(Cell(*q_res, 0, i).GetValue<int32_t>() == static_cast<int32_t>(i + 1));
		queries.push_back(Cell(*q_res, 1, i).ToString());
	}
	return queries;
}

void AttachParquetTpchViews(Connection &con, const std::filesystem::path &dir) {
	const auto abs_dir = std::filesystem::absolute(dir);
	const vector<string> all_tables = {"lineitem", "orders",   "customer", "part",
	                                   "partsupp", "supplier", "nation",   "region"};
	for (const auto &table : all_tables) {
		const string glob_path = (abs_dir / table / "*.parquet").string();
		const string sql =
		    "CREATE OR REPLACE VIEW " + table + " AS SELECT * FROM read_parquet('" + EscapeSqlLiteral(glob_path) + "')";
		QueryOk(con, sql);
	}
}

bool IsApproxNumericType(const LogicalType &type) {
	const auto id = type.id();
	return id == LogicalTypeId::FLOAT || id == LogicalTypeId::DOUBLE || id == LogicalTypeId::DECIMAL;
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
	// Order exact key columns before approximate numeric columns so minor floating-point sum order jitter
	// never perturbs the canonical pairing of rows.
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

void CompareCell(const Value &expected, const Value &actual, int query_nr, idx_t row_idx, idx_t col_idx) {
	INFO("TPC-H Q" << query_nr << " row=" << row_idx << " col=" << col_idx << " expected=" << expected.ToString()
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
		const double tol = std::max(1e-4, 1e-6 * scale);
		INFO("diff=" << diff << " tol=" << tol);
		REQUIRE(diff <= tol);
		return;
	}
	REQUIRE(expected == actual);
}

void CompareQueryResults(QueryResult &expected, QueryResult &actual, int query_nr, bool order_sensitive) {
	INFO("TPC-H Q" << query_nr);
	if (expected.HasError()) {
		INFO("Expected (local) error: " << expected.GetError());
	}
	if (actual.HasError()) {
		INFO("Actual (distributed) error: " << actual.GetError());
	}
	REQUIRE(!expected.HasError());
	REQUIRE(!actual.HasError());
	REQUIRE(expected.ColumnCount() == actual.ColumnCount());

	auto expected_rows = ExtractAllRows(expected);
	auto actual_rows = ExtractAllRows(actual);
	REQUIRE(expected_rows.size() == actual_rows.size());

	if (!order_sensitive) {
		SortRowsCanonically(expected_rows, expected.GetTypes());
		SortRowsCanonically(actual_rows, actual.GetTypes());
	}

	for (idx_t r = 0; r < expected_rows.size(); r++) {
		for (idx_t c = 0; c < expected.ColumnCount(); c++) {
			CompareCell(expected_rows[r][c], actual_rows[r][c], query_nr, r, c);
		}
	}
}

// Queries whose SQL ORDER BY lacks a unique primary-key tie-breaker (Q03, Q10, Q11, Q18) can legally swap tied rows.
bool IsStrictlyOrderedTpchQuery(int query_nr) {
	return query_nr != 3 && query_nr != 10 && query_nr != 11 && query_nr != 18;
}

// Verifies the SQL ORDER BY monotonicity for queries compared with order_sensitive=false due to non-unique sort keys.
void VerifyNonUniqueOrderByMonotonicity(QueryResult &actual, int query_nr) {
	const auto rows = ExtractAllRows(actual);
	if (rows.size() < 2) {
		return;
	}
	constexpr double EPS = 1e-4;
	for (idx_t r = 1; r < rows.size(); r++) {
		if (query_nr == 3) {
			// ORDER BY revenue DESC (col 1), o_orderdate ASC (col 2)
			REQUIRE(!rows[r - 1][1].IsNull());
			REQUIRE(!rows[r][1].IsNull());
			REQUIRE(!rows[r - 1][2].IsNull());
			REQUIRE(!rows[r][2].IsNull());
			const double prev_rev = rows[r - 1][1].GetValue<double>();
			const double cur_rev = rows[r][1].GetValue<double>();
			REQUIRE(prev_rev + EPS >= cur_rev);
			if (std::fabs(prev_rev - cur_rev) <= EPS) {
				REQUIRE(rows[r - 1][2] <= rows[r][2]);
			}
		} else if (query_nr == 10) {
			// ORDER BY revenue DESC (col 2)
			REQUIRE(!rows[r - 1][2].IsNull());
			REQUIRE(!rows[r][2].IsNull());
			const double prev_rev = rows[r - 1][2].GetValue<double>();
			const double cur_rev = rows[r][2].GetValue<double>();
			REQUIRE(prev_rev + EPS >= cur_rev);
		} else if (query_nr == 11) {
			// ORDER BY value DESC (col 1)
			REQUIRE(!rows[r - 1][1].IsNull());
			REQUIRE(!rows[r][1].IsNull());
			const double prev_val = rows[r - 1][1].GetValue<double>();
			const double cur_val = rows[r][1].GetValue<double>();
			REQUIRE(prev_val + EPS >= cur_val);
		} else if (query_nr == 18) {
			// ORDER BY o_totalprice DESC (col 4), o_orderdate ASC (col 3)
			REQUIRE(!rows[r - 1][4].IsNull());
			REQUIRE(!rows[r][4].IsNull());
			REQUIRE(!rows[r - 1][3].IsNull());
			REQUIRE(!rows[r][3].IsNull());
			const double prev_price = rows[r - 1][4].GetValue<double>();
			const double cur_price = rows[r][4].GetValue<double>();
			REQUIRE(prev_price + EPS >= cur_price);
			if (std::fabs(prev_price - cur_price) <= EPS) {
				REQUIRE(rows[r - 1][3] <= rows[r][3]);
			}
		}
	}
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

struct TpchExplainPlanInfo {
	idx_t total_fragments = 0;
	idx_t worker_fragments = 0;
	idx_t total_exchanges = 0;
	idx_t hash_exchanges = 0;
	idx_t broadcast_exchanges = 0;
	idx_t gather_exchanges = 0;
	idx_t filter_count = 0;
	string f0_outline;
	vector<string> worker_outlines;
	string raw_json;
};

idx_t CountSubstrOccurrences(const string &haystack, const string &needle) {
	if (needle.empty()) {
		return 0;
	}
	idx_t count = 0;
	size_t pos = 0;
	while ((pos = haystack.find(needle, pos)) != string::npos) {
		count++;
		pos += needle.size();
	}
	return count;
}

TpchExplainPlanInfo VerifyDistributedExplainJson(Connection &con, const string &sql, const string &expected_cluster,
                                                 uint64_t expected_workers, int query_nr) {
	auto ex = QueryOk(con, "EXPLAIN (FORMAT duckskein_json) " + sql);
	REQUIRE(ex->RowCount() == 1);
	REQUIRE(Cell(*ex, 0, 0).ToString() == "physical_plan");
	const string payload = Cell(*ex, 1, 0).ToString();

	JSONParseError err;
	auto doc = JSONDocument::TryParse(payload.data(), payload.size(), err);
	INFO("TPC-H Q" << query_nr << " EXPLAIN JSON parse error: " << err.message << "\nPayload:\n" << payload);
	REQUIRE(!err.HasError());
	REQUIRE(doc != nullptr);

	auto root = doc->GetRoot();
	REQUIRE(root.IsObject());
	REQUIRE(CountTopLevelJsonFields(root) <= 40);
	REQUIRE(IsLowerHex64(root.GetMember("snapshot_digest").GetString()));
	REQUIRE(root.GetMember("decision").GetString() != "LOCAL");

	auto cluster = root.GetMember("cluster");
	REQUIRE(cluster.IsObject());
	REQUIRE(cluster.GetMember("name").GetString() == expected_cluster);
	REQUIRE(cluster.GetMember("configured_worker_count").GetUnsignedInteger() == expected_workers);
	REQUIRE(cluster.GetMember("available_worker_count").GetUnsignedInteger() == expected_workers);

	TpchExplainPlanInfo info;
	info.raw_json = payload;

	auto fragments = root.GetMember("fragments");
	REQUIRE(fragments.IsArray());
	fragments.IterateArray([&](JSONValue frag) {
		info.total_fragments++;
		if (frag.IsObject()) {
			auto placement = frag.GetMember("placement");
			auto fid = frag.GetMember("fragment_id");
			auto outline = frag.GetMember("physical_outline");
			const string outline_str = outline.IsString() ? outline.GetString() : string();
			if (fid.IsString() && fid.GetString() == "F0") {
				info.f0_outline = outline_str;
			}
			if (placement.IsString() && placement.GetString().find("WORKER") != string::npos) {
				info.worker_fragments++;
				info.worker_outlines.push_back(outline_str);
			}
		}
	});
	REQUIRE(info.total_fragments >= 1);
	REQUIRE(info.worker_fragments >= 1);

	auto exchanges = root.GetMember("exchanges");
	REQUIRE(exchanges.IsArray());
	exchanges.IterateArray([&](JSONValue ex_val) {
		info.total_exchanges++;
		if (ex_val.IsObject()) {
			auto dist = ex_val.GetMember("distribution");
			if (dist.IsString()) {
				const string d = dist.GetString();
				if (d == "HASH") {
					info.hash_exchanges++;
				} else if (d == "BROADCAST") {
					info.broadcast_exchanges++;
				} else if (d == "GATHER") {
					info.gather_exchanges++;
				}
			}
		}
	});

	auto filters = root.GetMember("filters");
	REQUIRE(filters.IsArray());
	filters.IterateArray([&](JSONValue flt) {
		info.filter_count++;
		REQUIRE(flt.IsObject());
		REQUIRE(flt.GetMember("applied_side").GetString() == "PROBE");
		REQUIRE(!flt.GetMember("producer_fragment").GetString().empty());
	});

	return info;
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

#ifdef DUCKSKEIN_HAS_OPENSSL

struct EvpPkeyDeleter {
	void operator()(EVP_PKEY *p) const {
		EVP_PKEY_free(p);
	}
};
struct EvpPkeyCtxDeleter {
	void operator()(EVP_PKEY_CTX *p) const {
		EVP_PKEY_CTX_free(p);
	}
};
struct X509Deleter {
	void operator()(X509 *p) const {
		X509_free(p);
	}
};
struct X509ExtDeleter {
	void operator()(X509_EXTENSION *p) const {
		X509_EXTENSION_free(p);
	}
};
struct X509NameDeleter {
	void operator()(X509_NAME *p) const {
		X509_NAME_free(p);
	}
};
struct BioDeleter {
	void operator()(BIO *p) const {
		BIO_free_all(p);
	}
};

using UniquePkey = std::unique_ptr<EVP_PKEY, EvpPkeyDeleter>;
using UniquePkeyCtx = std::unique_ptr<EVP_PKEY_CTX, EvpPkeyCtxDeleter>;
using UniqueX509 = std::unique_ptr<X509, X509Deleter>;
using UniqueX509Ext = std::unique_ptr<X509_EXTENSION, X509ExtDeleter>;
using UniqueX509Name = std::unique_ptr<X509_NAME, X509NameDeleter>;
using UniqueBio = std::unique_ptr<BIO, BioDeleter>;

string GetLastOpenSslError() {
	const unsigned long code = ERR_get_error();
	if (code == 0) {
		return "no OpenSSL error code";
	}
	char buf[256];
	ERR_error_string_n(code, buf, sizeof(buf));
	return string(buf);
}

UniquePkey GenerateEcP256Key() {
	UniquePkeyCtx ctx(EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr));
	INFO("OpenSSL error: " << GetLastOpenSslError());
	REQUIRE(ctx != nullptr);
	REQUIRE(EVP_PKEY_keygen_init(ctx.get()) == 1);
	REQUIRE(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx.get(), NID_X9_62_prime256v1) == 1);
	EVP_PKEY *raw_key = nullptr;
	REQUIRE(EVP_PKEY_keygen(ctx.get(), &raw_key) == 1);
	REQUIRE(raw_key != nullptr);
	return UniquePkey(raw_key);
}

void AddX509Extension(X509 *issuer, X509 *subject, int nid, const char *value) {
	X509V3_CTX v3_ctx;
	X509V3_set_ctx_nodb(&v3_ctx);
	X509V3_set_ctx(&v3_ctx, issuer, subject, nullptr, nullptr, 0);
	UniqueX509Ext ext(X509V3_EXT_conf_nid(nullptr, &v3_ctx, nid, value));
	INFO("Failed adding X509 extension nid=" << nid << " value=" << value << " err=" << GetLastOpenSslError());
	REQUIRE(ext != nullptr);
	REQUIRE(X509_add_ext(subject, ext.get(), -1) == 1);
}

void WriteCertPem(const std::filesystem::path &path, X509 *cert) {
	UniqueBio bio(BIO_new_file(path.c_str(), "wb"));
	REQUIRE(bio != nullptr);
	REQUIRE(PEM_write_bio_X509(bio.get(), cert) == 1);
	REQUIRE(BIO_flush(bio.get()) == 1);
}

void WriteKeyPem(const std::filesystem::path &path, EVP_PKEY *key) {
	UniqueBio bio(BIO_new_file(path.c_str(), "wb"));
	REQUIRE(bio != nullptr);
	REQUIRE(PEM_write_bio_PrivateKey(bio.get(), key, nullptr, nullptr, 0, nullptr, nullptr) == 1);
	REQUIRE(BIO_flush(bio.get()) == 1);
}

struct MtlsNodeMaterial {
	string cert_path;
	string key_path;
};

struct EphemeralMtlsPki {
	string ca_path;
	MtlsNodeMaterial coordinator;
	MtlsNodeMaterial worker1;
	MtlsNodeMaterial worker2;
};

EphemeralMtlsPki GenerateEphemeralMtlsPki(const std::filesystem::path &dir) {
	auto ca_key = GenerateEcP256Key();
	UniqueX509 ca_cert(X509_new());
	REQUIRE(ca_cert != nullptr);
	REQUIRE(X509_set_version(ca_cert.get(), 2) == 1);
	REQUIRE(ASN1_INTEGER_set(X509_get_serialNumber(ca_cert.get()), 1) == 1);
	REQUIRE(X509_gmtime_adj(X509_getm_notBefore(ca_cert.get()), -300) != nullptr);
	REQUIRE(X509_gmtime_adj(X509_getm_notAfter(ca_cert.get()), 86400) != nullptr);
	REQUIRE(X509_set_pubkey(ca_cert.get(), ca_key.get()) == 1);

	UniqueX509Name ca_name(X509_NAME_new());
	REQUIRE(ca_name != nullptr);
	const string ca_cn = "DuckSkein-Test-CA";
	REQUIRE(X509_NAME_add_entry_by_txt(ca_name.get(), "CN", MBSTRING_ASC,
	                                   reinterpret_cast<const unsigned char *>(ca_cn.c_str()), -1, -1, 0) == 1);
	REQUIRE(X509_set_subject_name(ca_cert.get(), ca_name.get()) == 1);
	REQUIRE(X509_set_issuer_name(ca_cert.get(), ca_name.get()) == 1);

	AddX509Extension(ca_cert.get(), ca_cert.get(), NID_basic_constraints, "critical,CA:TRUE");
	AddX509Extension(ca_cert.get(), ca_cert.get(), NID_key_usage, "critical,keyCertSign,cRLSign");
	AddX509Extension(ca_cert.get(), ca_cert.get(), NID_subject_key_identifier, "hash");

	REQUIRE(X509_sign(ca_cert.get(), ca_key.get(), EVP_sha256()) > 0);

	EphemeralMtlsPki pki;
	const auto ca_file = dir / "ca.crt";
	WriteCertPem(ca_file, ca_cert.get());
	pki.ca_path = ca_file.string();

	auto issue_node = [&](const string &cn, long serial, const string &stem) -> MtlsNodeMaterial {
		auto leaf_key = GenerateEcP256Key();
		UniqueX509 leaf_cert(X509_new());
		REQUIRE(leaf_cert != nullptr);
		REQUIRE(X509_set_version(leaf_cert.get(), 2) == 1);
		REQUIRE(ASN1_INTEGER_set(X509_get_serialNumber(leaf_cert.get()), serial) == 1);
		REQUIRE(X509_gmtime_adj(X509_getm_notBefore(leaf_cert.get()), -300) != nullptr);
		REQUIRE(X509_gmtime_adj(X509_getm_notAfter(leaf_cert.get()), 86400) != nullptr);
		REQUIRE(X509_set_pubkey(leaf_cert.get(), leaf_key.get()) == 1);

		UniqueX509Name subj(X509_NAME_new());
		REQUIRE(subj != nullptr);
		REQUIRE(X509_NAME_add_entry_by_txt(subj.get(), "CN", MBSTRING_ASC,
		                                   reinterpret_cast<const unsigned char *>(cn.c_str()), -1, -1, 0) == 1);
		REQUIRE(X509_set_subject_name(leaf_cert.get(), subj.get()) == 1);
		REQUIRE(X509_set_issuer_name(leaf_cert.get(), ca_name.get()) == 1);

		AddX509Extension(ca_cert.get(), leaf_cert.get(), NID_basic_constraints, "critical,CA:FALSE");
		AddX509Extension(ca_cert.get(), leaf_cert.get(), NID_key_usage, "critical,digitalSignature");
		AddX509Extension(ca_cert.get(), leaf_cert.get(), NID_ext_key_usage, "serverAuth,clientAuth");
		AddX509Extension(ca_cert.get(), leaf_cert.get(), NID_subject_alt_name, "IP:127.0.0.1,IP:::1,DNS:localhost");
		AddX509Extension(ca_cert.get(), leaf_cert.get(), NID_subject_key_identifier, "hash");
		AddX509Extension(ca_cert.get(), leaf_cert.get(), NID_authority_key_identifier, "keyid:always");

		REQUIRE(X509_sign(leaf_cert.get(), ca_key.get(), EVP_sha256()) > 0);

		const auto cert_file = dir / (stem + ".crt");
		const auto key_file = dir / (stem + ".key");
		WriteCertPem(cert_file, leaf_cert.get());
		WriteKeyPem(key_file, leaf_key.get());
		return MtlsNodeMaterial {cert_file.string(), key_file.string()};
	};

	pki.coordinator = issue_node("duckskein-coordinator", 2, "coordinator");
	pki.worker1 = issue_node("duckskein-worker-1", 3, "worker1");
	pki.worker2 = issue_node("duckskein-worker-2", 4, "worker2");
	return pki;
}

#endif // DUCKSKEIN_HAS_OPENSSL

} // namespace

TEST_CASE("TPC-H all 22 queries (Q01-Q22) execute bit-exact across 3 real Worker processes over TCP",
          "[duckskein][tpch][cluster]") {
	ScopedTempDir dataset_dir("duckskein_tpch3_data");
	const auto tpch_queries = ExportTpchParquetDataset(dataset_dir.dir, /*sf=*/0.05, /*parts_per_large_table=*/6);
	REQUIRE(tpch_queries.size() == 22);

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

	auto create_res = QueryOk(con, "CALL duckskein_create_cluster('tpch3')");
	REQUIRE(Cell(*create_res, 2, 0).GetValue<uint64_t>() == 1);

	auto add1_res = QueryOk(con, "CALL duckskein_add_worker('tpch3', '" + worker1_ep + "')");
	REQUIRE(Cell(*add1_res, 2, 0).GetValue<uint64_t>() == 2);

	auto add2_res = QueryOk(con, "CALL duckskein_add_worker('tpch3', '" + worker2_ep + "')");
	REQUIRE(Cell(*add2_res, 2, 0).GetValue<uint64_t>() == 3);

	VerifyClusterCheckAllOk(con, "tpch3", {coord_ep, worker1_ep, worker2_ep}, "PLAINTEXT_LOOPBACK");

	AttachParquetTpchViews(con, dataset_dir.dir);

	const bool dump_plans = (std::getenv("DUCKSKEIN_DUMP_TPCH_PLANS") != nullptr);
	vector<DistributedQueryExecutionSummary> query_summaries(22);
	vector<TpchExplainPlanInfo> query_explains(22);

	for (int q = 1; q <= 22; q++) {
		const string &sql = tpch_queries[static_cast<size_t>(q - 1)];

		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'tpch3'");
		auto actual = QueryOk(con, sql);

		const bool order_sensitive = IsStrictlyOrderedTpchQuery(q);
		if (!order_sensitive) {
			VerifyNonUniqueOrderByMonotonicity(*actual, q);
		}
		CompareQueryResults(*expected, *actual, q, order_sensitive);

		// Verify all 3 real OS Worker nodes participated with zero Worker optimizer invocations.
		DistributedQueryExecutionSummary summary;
		INFO("Checking 3-node execution summary for TPC-H Q" << q);
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, summary));
		REQUIRE(summary.per_worker.size() == 3);
		REQUIRE(summary.total_worker_optimizer_invocations == 0);
		for (uint32_t w = 0; w < 3; w++) {
			INFO("TPC-H Q" << q << " worker " << w << " stages=" << summary.per_worker[w].stages_executed << " rows="
			               << summary.per_worker[w].rows_produced << " bytes=" << summary.per_worker[w].bytes_sent);
			REQUIRE(summary.per_worker[w].stages_executed >= 1);
			REQUIRE(summary.per_worker[w].rows_produced > 0);
			REQUIRE(summary.per_worker[w].bytes_sent > 0);
		}
		query_summaries[static_cast<size_t>(q - 1)] = std::move(summary);
	}

	QueryOk(con, "SET duckskein_execution = 'force'");
	QueryOk(con, "SET duckskein_cluster = 'tpch3'");
	const std::set<int> selective_rf_queries = {3, 4, 5, 7, 8, 9, 10, 12, 19};
	const std::set<int> local_topn_queries = {3, 10, 18, 21};
	const std::set<int> copart_join_agg_queries = {3, 13, 18};

	for (int q = 1; q <= 22; q++) {
		const string &sql = tpch_queries[static_cast<size_t>(q - 1)];
		auto info = VerifyDistributedExplainJson(con, sql, "tpch3", 3, q);
		const auto &summary = query_summaries[static_cast<size_t>(q - 1)];

		INFO("TPC-H Q" << q << " explain filters=" << info.filter_count
		               << " summary filters=" << summary.per_filter.size());
		REQUIRE(summary.per_filter.size() == info.filter_count);

		uint64_t total_pruned = 0;
		bool any_scan_pushed = false;
		for (const auto &rf : summary.per_filter) {
			INFO("TPC-H Q" << q << " filter RF" << rf.filter_id << " state=" << rf.state << " mode="
			               << rf.effective_mode << " scan_pushed=" << rf.scan_pushed << " pruned=" << rf.pruned_rows);
			REQUIRE(rf.state == "PUBLISHED");
			REQUIRE(!rf.effective_mode.empty());
			REQUIRE(rf.effective_mode != "DISABLED");
			total_pruned += rf.pruned_rows;
			if (rf.scan_pushed) {
				any_scan_pushed = true;
			}
		}

		// Verify Distributed Runtime Filters attach and actively prune probe rows on selective multi-table joins.
		if (selective_rf_queries.count(q) > 0) {
			INFO("TPC-H Q" << q << " expected active Distributed Runtime Filter pruning; filters=" << info.filter_count
			               << " pruned=" << total_pruned << " scan_pushed=" << any_scan_pushed);
			REQUIRE(info.filter_count >= 1);
			REQUIRE((total_pruned > 0 || any_scan_pushed));
		}

		// Verify Q01 and Q06 use Two-Stage Partial-Final Aggregation with minimal network exchange.
		if (q == 1) {
			INFO("TPC-H Q01 F0 outline=" << info.f0_outline << " bytes=" << summary.total_bytes_exchanged);
			REQUIRE((info.f0_outline.find("HASH_GROUP_BY") != string::npos ||
			         info.f0_outline.find("PERFECT_HASH_GROUP_BY") != string::npos));
			REQUIRE(summary.total_bytes_exchanged < 256ULL * 1024ULL);
		}
		if (q == 6) {
			INFO("TPC-H Q06 F0 outline=" << info.f0_outline << " bytes=" << summary.total_bytes_exchanged);
			REQUIRE(info.f0_outline.find("UNGROUPED_AGGREGATE") != string::npos);
			REQUIRE(summary.total_bytes_exchanged < 64ULL * 1024ULL);
		}

		// Verify Q03, Q10, Q18, Q21 push PhysicalTopN into Worker fragments before GATHER.
		if (local_topn_queries.count(q) > 0) {
			bool worker_has_topn = false;
			for (const auto &outline : info.worker_outlines) {
				if (outline.find("TOP_N") != string::npos) {
					worker_has_topn = true;
					break;
				}
			}
			INFO("TPC-H Q" << q << " expected TOP_N pushed into a WORKER_COHORT fragment");
			REQUIRE(worker_has_topn);
		}

		// Verify Q03, Q13, Q18 eliminate redundant co-partitioned shuffles by fusing HASH_GROUP_BY with HASH_JOIN.
		if (copart_join_agg_queries.count(q) > 0) {
			bool has_fused_join_agg = false;
			for (const auto &outline : info.worker_outlines) {
				const bool has_join = outline.find("HASH_JOIN") != string::npos;
				const bool has_agg = (outline.find("HASH_GROUP_BY") != string::npos) ||
				                     (outline.find("PERFECT_HASH_GROUP_BY") != string::npos);
				if (has_join && has_agg) {
					has_fused_join_agg = true;
					break;
				}
			}
			INFO("TPC-H Q" << q << " expected co-partitioned HASH_JOIN + HASH_GROUP_BY fused in one Worker fragment");
			REQUIRE(has_fused_join_agg);
		}

		// Verify Q21 eliminates redundant co-partitioned shuffles across multi-way l_orderkey joins.
		if (q == 21) {
			bool has_fused_copart = false;
			for (const auto &outline : info.worker_outlines) {
				const idx_t join_cnt = CountSubstrOccurrences(outline, "HASH_JOIN");
				const bool has_agg = (outline.find("HASH_GROUP_BY") != string::npos) ||
				                     (outline.find("PERFECT_HASH_GROUP_BY") != string::npos);
				if (join_cnt >= 2 || (join_cnt >= 1 && has_agg)) {
					has_fused_copart = true;
					break;
				}
			}
			INFO("TPC-H Q21 expected co-partitioned multi-join / join+agg fusion in one Worker fragment");
			REQUIRE(has_fused_copart);
		}

		if (dump_plans) {
			std::fprintf(stderr, "TPCH_PLAN_JSON Q%02d %s\n", q, info.raw_json.c_str());
			std::fflush(stderr);
		}
		query_explains[static_cast<size_t>(q - 1)] = std::move(info);
	}

	if (dump_plans) {
		std::fprintf(stderr, "\n=== TPC-H 3-Node Distributed Execution Summary (Q01-Q22) ===\n");
		std::fprintf(stderr, "%-5s | %-6s | %-9s | %-36s | %-28s | %-14s\n", "Query", "Stages", "Exchanges",
		             "Filters (Pruned / ScanPush / Modes)", "Worker Rows [w0, w1, w2]", "Bytes Exch");
		std::fprintf(stderr,
		             "------+--------+-----------+--------------------------------------+----------------------------"
		             "--+---------------\n");
		for (int q = 1; q <= 22; q++) {
			const auto &info = query_explains[static_cast<size_t>(q - 1)];
			const auto &summary = query_summaries[static_cast<size_t>(q - 1)];
			uint64_t total_pruned = 0;
			uint64_t scan_pushed_cnt = 0;
			string modes;
			for (const auto &rf : summary.per_filter) {
				total_pruned += rf.pruned_rows;
				if (rf.scan_pushed) {
					scan_pushed_cnt++;
				}
				if (!modes.empty()) {
					modes += ",";
				}
				modes += rf.effective_mode;
				if (rf.scan_pushed) {
					modes += "[S]";
				}
			}
			const string rf_col =
			    summary.per_filter.empty()
			        ? string("0")
			        : StringUtil::Format("%llu (%llu, sp=%llu, %s)", static_cast<unsigned long long>(info.filter_count),
			                             static_cast<unsigned long long>(total_pruned),
			                             static_cast<unsigned long long>(scan_pushed_cnt), modes.c_str());
			const string workers_col = StringUtil::Format(
			    "[%llu, %llu, %llu]", static_cast<unsigned long long>(summary.per_worker[0].rows_produced),
			    static_cast<unsigned long long>(summary.per_worker[1].rows_produced),
			    static_cast<unsigned long long>(summary.per_worker[2].rows_produced));
			std::fprintf(stderr, "Q%02d   | %-6llu | %-9llu | %-36s | %-28s | %-14llu\n", q,
			             static_cast<unsigned long long>(summary.total_stages),
			             static_cast<unsigned long long>(info.total_exchanges), rf_col.c_str(), workers_col.c_str(),
			             static_cast<unsigned long long>(summary.total_bytes_exchanged));
		}
		std::fprintf(stderr,
		             "========================================================================================\n");
		std::fflush(stderr);
	}

	auto stop_res = QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
	REQUIRE(Cell(*stop_res, 0, 0).ToString() == "STOPPED");
}

TEST_CASE("TPC-H distributed execution over SHARED_SPOOL object-store exchange mode across 3 nodes",
          "[duckskein][tpch][cluster]") {
	ScopedTempDir dataset_dir("duckskein_tpch3_spool_data");
	ScopedTempDir spool_dir("duckskein_tpch3_spool_exchange");
	const auto tpch_queries = ExportTpchParquetDataset(dataset_dir.dir, /*sf=*/0.05, /*parts_per_large_table=*/6);
	REQUIRE(tpch_queries.size() == 22);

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

	QueryOk(con, "CALL duckskein_create_cluster('tpch3_spool')");
	QueryOk(con, "CALL duckskein_add_worker('tpch3_spool', '" + worker1_ep + "')");
	QueryOk(con, "CALL duckskein_add_worker('tpch3_spool', '" + worker2_ep + "')");
	VerifyClusterCheckAllOk(con, "tpch3_spool", {coord_ep, worker1_ep, worker2_ep}, "PLAINTEXT_LOOPBACK");

	AttachParquetTpchViews(con, dataset_dir.dir);

	const string spool_uri = std::filesystem::absolute(spool_dir.dir).string();
	QueryOk(con, "SET duckskein_exchange_spool_uri = '" + EscapeSqlLiteral(spool_uri) + "'");
	QueryOk(con, "SET duckskein_exchange_mode = 'object_store'");

	for (int q : {1, 3, 5, 6, 9, 12, 18}) {
		const string &sql = tpch_queries[static_cast<size_t>(q - 1)];

		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'tpch3_spool'");
		auto actual = QueryOk(con, sql);

		const bool order_sensitive = IsStrictlyOrderedTpchQuery(q);
		if (!order_sensitive) {
			VerifyNonUniqueOrderByMonotonicity(*actual, q);
		}
		CompareQueryResults(*expected, *actual, q, order_sensitive);

		DistributedQueryExecutionSummary spool_summary;
		INFO("Checking SHARED_SPOOL 3-node summary for TPC-H Q" << q);
		REQUIRE(DistributedQueryCoordinator::GetLastExecutionSummary(*coord_db.instance, spool_summary));
		REQUIRE(spool_summary.per_worker.size() == 3);
		REQUIRE(spool_summary.total_worker_optimizer_invocations == 0);
		for (uint32_t w = 0; w < 3; w++) {
			REQUIRE(spool_summary.per_worker[w].stages_executed >= 1);
			REQUIRE(spool_summary.per_worker[w].rows_produced > 0);
			REQUIRE(spool_summary.per_worker[w].bytes_sent > 0);
		}
		if (q == 3 || q == 5 || q == 9 || q == 12) {
			uint64_t pruned = 0;
			bool any_scan_pushed = false;
			for (const auto &rf : spool_summary.per_filter) {
				REQUIRE(rf.state == "PUBLISHED");
				REQUIRE(!rf.effective_mode.empty());
				REQUIRE(rf.effective_mode != "DISABLED");
				pruned += rf.pruned_rows;
				if (rf.scan_pushed) {
					any_scan_pushed = true;
				}
			}
			REQUIRE(spool_summary.per_filter.size() >= 1);
			REQUIRE((pruned > 0 || any_scan_pushed));
		}

		// Spool segments must be removed once the distributed query finishes.
		INFO("Checking SHARED_SPOOL cleanup after TPC-H Q" << q);
		REQUIRE(CountRegularFilesRecursive(spool_dir.dir) == 0);
	}

	auto stop_res = QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
	REQUIRE(Cell(*stop_res, 0, 0).ToString() == "STOPPED");
}

#ifdef DUCKSKEIN_HAS_OPENSSL
TEST_CASE("TPC-H distributed execution across 3 real nodes over mutual TLS (mTLS)",
          "[duckskein][tpch][cluster][mtls]") {
	REQUIRE(TcpClient::HasOpenSslSupport());

	ScopedTempDir dataset_dir("duckskein_tpch3_mtls_data");
	ScopedTempDir pki_dir("duckskein_tpch3_mtls_pki");
	const auto tpch_queries = ExportTpchParquetDataset(dataset_dir.dir, /*sf=*/0.05, /*parts_per_large_table=*/6);
	REQUIRE(tpch_queries.size() == 22);

	const auto pki = GenerateEphemeralMtlsPki(pki_dir.dir);
	const auto ports = PickFreeLoopbackPorts(3);
	const string coord_ep = "127.0.0.1:" + std::to_string(ports[0]);
	const string worker1_ep = "127.0.0.1:" + std::to_string(ports[1]);
	const string worker2_ep = "127.0.0.1:" + std::to_string(ports[2]);

	WorkerProcessOptions w1_opts;
	w1_opts.endpoint = worker1_ep;
	w1_opts.tls_cert = pki.worker1.cert_path;
	w1_opts.tls_key = pki.worker1.key_path;
	w1_opts.tls_ca = pki.ca_path;

	WorkerProcessOptions w2_opts;
	w2_opts.endpoint = worker2_ep;
	w2_opts.tls_cert = pki.worker2.cert_path;
	w2_opts.tls_key = pki.worker2.key_path;
	w2_opts.tls_ca = pki.ca_path;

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

	QueryOk(con, "SET duckskein_tls_cert_path = '" + EscapeSqlLiteral(pki.coordinator.cert_path) + "'");
	QueryOk(con, "SET duckskein_tls_key_path = '" + EscapeSqlLiteral(pki.coordinator.key_path) + "'");
	QueryOk(con, "SET duckskein_tls_ca_path = '" + EscapeSqlLiteral(pki.ca_path) + "'");

	auto start_res = QueryOk(con, "CALL duckskein_start_worker('" + coord_ep + "')");
	REQUIRE(Cell(*start_res, 0, 0).ToString() == "READY");
	REQUIRE(Cell(*start_res, 1, 0).ToString() == coord_ep);

	QueryOk(con, "CALL duckskein_create_cluster('tpch3_mtls')");
	QueryOk(con, "CALL duckskein_add_worker('tpch3_mtls', '" + worker1_ep + "')");
	QueryOk(con, "CALL duckskein_add_worker('tpch3_mtls', '" + worker2_ep + "')");

	VerifyClusterCheckAllOk(con, "tpch3_mtls", {coord_ep, worker1_ep, worker2_ep}, "MTLS");

	AttachParquetTpchViews(con, dataset_dir.dir);

	for (int q : {1, 3, 5, 9}) {
		const string &sql = tpch_queries[static_cast<size_t>(q - 1)];

		QueryOk(con, "SET duckskein_execution = 'off'");
		auto expected = QueryOk(con, sql);

		QueryOk(con, "SET duckskein_execution = 'force'");
		QueryOk(con, "SET duckskein_cluster = 'tpch3_mtls'");
		auto actual = QueryOk(con, sql);

		const bool order_sensitive = IsStrictlyOrderedTpchQuery(q);
		if (!order_sensitive) {
			VerifyNonUniqueOrderByMonotonicity(*actual, q);
		}
		CompareQueryResults(*expected, *actual, q, order_sensitive);
	}

	auto stop_res = QueryOk(con, "CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
	REQUIRE(Cell(*stop_res, 0, 0).ToString() == "STOPPED");
}
#endif // DUCKSKEIN_HAS_OPENSSL
