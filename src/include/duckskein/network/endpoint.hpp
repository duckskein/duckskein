#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
namespace duckskein {

// Where a Worker listens or is reached: an IPv4 literal, bracketed IPv6 literal, or RFC 1123/952 DNS hostname plus
// a port.
struct Endpoint {
	string host;
	// 0 lets the system choose a free port.
	uint16_t port = 0;
	bool is_ipv6 = false;
	bool is_dns = false;
	bool is_wildcard = false;

	// Accepts connectable/advertisable endpoints: "127.0.0.1:7400", "[::1]:7400", "localhost:7400", or
	// "worker-0.duckskein.svc.cluster.local:7400". Rejects wildcard bind addresses ("0.0.0.0", "[::]").
	static Endpoint Parse(const string &text);

	// Accepts listener bind endpoints: everything Parse() accepts plus wildcard addresses ("0.0.0.0:port",
	// "[::]:port").
	static Endpoint ParseBind(const string &text);

	// The same address always gives the same text.
	string ToString() const;
	bool IsIpLiteral() const {
		return !is_dns;
	}
	bool IsDnsHostname() const {
		return is_dns;
	}
	bool IsWildcard() const {
		return is_wildcard;
	}
	// True only for loopback IP literals (127.0.0.0/8, ::1) and "localhost". Any other DNS hostname and wildcards
	// return false so mTLS is required unless duckskein_insecure_plaintext = true.
	bool IsLoopback() const;
};

} // namespace duckskein
} // namespace duckdb
