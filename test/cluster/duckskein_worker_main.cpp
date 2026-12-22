#include "duckdb.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckskein_extension.hpp"

#include <cerrno>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <poll.h>
#include <signal.h>
#include <stdexcept>
#include <string>
#include <sys/resource.h>
#include <unistd.h>
#include <vector>

namespace {

using duckdb::Connection;
using duckdb::DuckDB;
using duckdb::DuckskeinExtension;
using duckdb::ExtensionLoader;
using duckdb::QueryResult;
using duckdb::unique_ptr;

// Async-signal-safe state shared between SIGTERM/SIGINT handler and main poll loop.
volatile sig_atomic_t g_stop_requested = 0;
volatile sig_atomic_t g_signal_write_fd = -1;

void HandleShutdownSignal(int) {
	g_stop_requested = 1;
	const int fd = g_signal_write_fd;
	if (fd >= 0) {
		const uint8_t wake_byte = 1;
		const ssize_t written = ::write(fd, &wake_byte, 1);
		(void)written;
	}
}

bool ConfigureFdFlags(int fd, bool non_blocking) {
	const int cur_fd_flags = ::fcntl(fd, F_GETFD);
	if (cur_fd_flags < 0 || ::fcntl(fd, F_SETFD, cur_fd_flags | FD_CLOEXEC) < 0) {
		return false;
	}
	if (non_blocking) {
		const int cur_fl_flags = ::fcntl(fd, F_GETFL);
		if (cur_fl_flags < 0 || ::fcntl(fd, F_SETFL, cur_fl_flags | O_NONBLOCK) < 0) {
			return false;
		}
	}
	return true;
}

// RAII owner for the self-pipe and signal handlers used to wake poll() cleanly on SIGTERM/SIGINT.
class ScopedShutdownSignals {
public:
	ScopedShutdownSignals() {
		if (::pipe(pipe_fds) != 0) {
			throw std::runtime_error(std::string("Failed to create signal self-pipe: ") + std::strerror(errno));
		}
		if (!ConfigureFdFlags(pipe_fds[0], true) || !ConfigureFdFlags(pipe_fds[1], true)) {
			ClosePipe();
			throw std::runtime_error(std::string("Failed to configure signal self-pipe flags: ") +
			                         std::strerror(errno));
		}

		// Ignore SIGPIPE so abrupt peer disconnects surface as EPIPE rather than terminating the daemon.
		std::signal(SIGPIPE, SIG_IGN);

		g_stop_requested = 0;
		g_signal_write_fd = pipe_fds[1];

		struct sigaction sa;
		std::memset(&sa, 0, sizeof(sa));
		sa.sa_handler = HandleShutdownSignal;
		sigemptyset(&sa.sa_mask);
		sa.sa_flags = 0;

		if (::sigaction(SIGTERM, &sa, &prev_sigterm) != 0) {
			g_signal_write_fd = -1;
			ClosePipe();
			throw std::runtime_error(std::string("Failed to install SIGTERM handler: ") + std::strerror(errno));
		}
		has_prev_sigterm = true;

		if (::sigaction(SIGINT, &sa, &prev_sigint) != 0) {
			RestoreHandlers();
			g_signal_write_fd = -1;
			ClosePipe();
			throw std::runtime_error(std::string("Failed to install SIGINT handler: ") + std::strerror(errno));
		}
		has_prev_sigint = true;
	}

	~ScopedShutdownSignals() {
		RestoreHandlers();
		g_signal_write_fd = -1;
		ClosePipe();
	}

	ScopedShutdownSignals(const ScopedShutdownSignals &) = delete;
	ScopedShutdownSignals &operator=(const ScopedShutdownSignals &) = delete;

	int ReadFd() const {
		return pipe_fds[0];
	}

private:
	void RestoreHandlers() {
		if (has_prev_sigterm) {
			::sigaction(SIGTERM, &prev_sigterm, nullptr);
			has_prev_sigterm = false;
		}
		if (has_prev_sigint) {
			::sigaction(SIGINT, &prev_sigint, nullptr);
			has_prev_sigint = false;
		}
	}

	void ClosePipe() {
		for (int &fd : pipe_fds) {
			if (fd >= 0) {
				::close(fd);
				fd = -1;
			}
		}
	}

	int pipe_fds[2] = {-1, -1};
	struct sigaction prev_sigterm {};
	struct sigaction prev_sigint {};
	bool has_prev_sigterm = false;
	bool has_prev_sigint = false;
};

struct WorkerCliOptions {
	std::string endpoint;
	std::string tls_cert;
	std::string tls_key;
	std::string tls_ca;
	bool insecure_plaintext = false;
	bool has_threads = false;
	uint64_t threads = 0;
	std::string db_path;
	bool show_help = false;
};

void PrintUsage(FILE *stream, const char *argv0) {
	std::fprintf(stream,
	             "Usage: %s --endpoint <ip:port> [options]\n"
	             "Options:\n"
	             "  --endpoint <ip:port>    Literal IPv4:port or [IPv6]:port to bind (required)\n"
	             "  --tls-cert <path>       PEM certificate path for internal mTLS\n"
	             "  --tls-key <path>        PEM private key path for internal mTLS\n"
	             "  --tls-ca <path>         Trusted CA bundle path for internal mTLS\n"
	             "  --insecure-plaintext    Permit plaintext on non-loopback addresses (dev only)\n"
	             "  --threads <N>           Set DuckDB worker thread count (N > 0)\n"
	             "  --db <path>             Database file path (defaults to in-memory)\n"
	             "  -h, --help              Show this usage message\n",
	             argv0);
}

bool ParsePositiveUint64(const std::string &raw, uint64_t &out_val) {
	if (raw.empty()) {
		return false;
	}
	uint64_t val = 0;
	for (char ch : raw) {
		if (ch < '0' || ch > '9') {
			return false;
		}
		const uint64_t digit = static_cast<uint64_t>(ch - '0');
		if (val > (std::numeric_limits<uint64_t>::max() - digit) / 10ULL) {
			return false;
		}
		val = val * 10ULL + digit;
	}
	if (val == 0) {
		return false;
	}
	out_val = val;
	return true;
}

bool ParseCliArgs(int argc, char **argv, WorkerCliOptions &opts, std::string &error_out) {
	auto take_value = [&](int &idx, const std::string &flag_name, std::string &target, const std::string &inline_val,
	                      bool has_inline) -> bool {
		if (has_inline) {
			target = inline_val;
			return true;
		}
		if (idx + 1 >= argc) {
			error_out = "Missing value for option '" + flag_name + "'";
			return false;
		}
		target = argv[++idx];
		return true;
	};

	for (int i = 1; i < argc; i++) {
		const std::string raw = argv[i];
		if (raw == "-h" || raw == "--help") {
			opts.show_help = true;
			return true;
		}
		if (raw == "--insecure-plaintext") {
			opts.insecure_plaintext = true;
			continue;
		}

		std::string flag = raw;
		std::string inline_val;
		bool has_inline = false;
		const std::size_t eq_pos = raw.find('=');
		if (eq_pos != std::string::npos) {
			flag = raw.substr(0, eq_pos);
			inline_val = raw.substr(eq_pos + 1);
			has_inline = true;
		}

		if (flag == "--endpoint") {
			if (!take_value(i, flag, opts.endpoint, inline_val, has_inline)) {
				return false;
			}
		} else if (flag == "--tls-cert") {
			if (!take_value(i, flag, opts.tls_cert, inline_val, has_inline)) {
				return false;
			}
		} else if (flag == "--tls-key") {
			if (!take_value(i, flag, opts.tls_key, inline_val, has_inline)) {
				return false;
			}
		} else if (flag == "--tls-ca") {
			if (!take_value(i, flag, opts.tls_ca, inline_val, has_inline)) {
				return false;
			}
		} else if (flag == "--db") {
			if (!take_value(i, flag, opts.db_path, inline_val, has_inline)) {
				return false;
			}
		} else if (flag == "--threads") {
			std::string threads_str;
			if (!take_value(i, flag, threads_str, inline_val, has_inline)) {
				return false;
			}
			uint64_t parsed = 0;
			if (!ParsePositiveUint64(threads_str, parsed)) {
				error_out = "Invalid value for --threads: '" + threads_str + "' (expected positive integer)";
				return false;
			}
			opts.has_threads = true;
			opts.threads = parsed;
		} else {
			error_out = "Unknown option: '" + raw + "'";
			return false;
		}
	}

	if (opts.endpoint.empty()) {
		error_out = "Required option --endpoint <ip:port> was not provided";
		return false;
	}
	return true;
}

std::string EscapeSqlLiteral(const std::string &raw) {
	std::string escaped;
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

unique_ptr<QueryResult> ExecuteSqlOrThrow(Connection &con, const std::string &sql) {
	auto res = con.Query(sql);
	if (res->HasError()) {
		throw std::runtime_error("SQL failed [" + sql + "]: " + res->GetError());
	}
	return res;
}

void WaitForShutdownEvent(int signal_read_fd) {
	struct pollfd fds[2];
	fds[0].fd = STDIN_FILENO;
	fds[0].events = POLLIN;
	fds[0].revents = 0;
	fds[1].fd = signal_read_fd;
	fds[1].events = POLLIN;
	fds[1].revents = 0;

	char discard[64];
	while (g_stop_requested == 0) {
		fds[0].revents = 0;
		fds[1].revents = 0;
		const int rc = ::poll(fds, 2, -1);
		if (rc < 0) {
			if (errno == EINTR) {
				continue;
			}
			std::fprintf(stderr, "duckskein_worker: poll() failed: %s\n", std::strerror(errno));
			break;
		}
		if ((fds[1].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
			break;
		}
		if ((fds[0].revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
			break;
		}
		if ((fds[0].revents & POLLIN) != 0) {
			const ssize_t n = ::read(STDIN_FILENO, discard, sizeof(discard));
			if (n == 0) {
				break;
			}
			if (n < 0 && errno != EINTR && errno != EAGAIN) {
				break;
			}
		}
	}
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

int main(int argc, char **argv) {
	RaiseSoftFdLimitBestEffort();
	WorkerCliOptions opts;
	std::string parse_error;
	if (!ParseCliArgs(argc, argv, opts, parse_error)) {
		std::fprintf(stderr, "duckskein_worker error: %s\n", parse_error.c_str());
		PrintUsage(stderr, argc > 0 ? argv[0] : "duckskein_worker");
		return 1;
	}
	if (opts.show_help) {
		PrintUsage(stdout, argc > 0 ? argv[0] : "duckskein_worker");
		return 0;
	}

	try {
		ScopedShutdownSignals shutdown_signals;

		const char *db_cstr = opts.db_path.empty() ? nullptr : opts.db_path.c_str();
		DuckDB db(db_cstr);
		ExtensionLoader loader(*db.instance, "duckskein");
		DuckskeinExtension ext;
		ext.Load(loader);

		Connection con(db);
		if (!db.ExtensionIsLoaded("parquet")) {
			(void)con.Query("LOAD parquet");
		}

		if (opts.has_threads) {
			(void)ExecuteSqlOrThrow(con, "SET threads = " + std::to_string(opts.threads));
		}
		if (!opts.tls_cert.empty()) {
			(void)ExecuteSqlOrThrow(con, "SET duckskein_tls_cert_path = '" + EscapeSqlLiteral(opts.tls_cert) + "'");
		}
		if (!opts.tls_key.empty()) {
			(void)ExecuteSqlOrThrow(con, "SET duckskein_tls_key_path = '" + EscapeSqlLiteral(opts.tls_key) + "'");
		}
		if (!opts.tls_ca.empty()) {
			(void)ExecuteSqlOrThrow(con, "SET duckskein_tls_ca_path = '" + EscapeSqlLiteral(opts.tls_ca) + "'");
		}
		if (opts.insecure_plaintext) {
			(void)ExecuteSqlOrThrow(con, "SET duckskein_insecure_plaintext = true");
		}

		auto start_res =
		    ExecuteSqlOrThrow(con, "CALL duckskein_start_worker('" + EscapeSqlLiteral(opts.endpoint) + "')");
		if (start_res->RowCount() != 1 || start_res->ColumnCount() < 2) {
			throw std::runtime_error("Unexpected result shape from duckskein_start_worker");
		}
		const std::string bound_endpoint = start_res->Collection().GetValue(1, 0).ToString();

		std::fprintf(stdout, "READY %s\n", bound_endpoint.c_str());
		std::fflush(stdout);

		WaitForShutdownEvent(shutdown_signals.ReadFd());

		auto stop_res = con.Query("CALL duckskein_stop_worker(drain := true, wait_ms := 5000)");
		if (stop_res->HasError()) {
			std::fprintf(stderr, "duckskein_worker shutdown error: %s\n", stop_res->GetError().c_str());
			return 1;
		}
		return 0;
	} catch (const std::exception &ex) {
		std::fprintf(stderr, "duckskein_worker fatal error: %s\n", ex.what());
		return 1;
	} catch (...) {
		std::fprintf(stderr, "duckskein_worker fatal error: unknown exception\n");
		return 1;
	}
}
