#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {
namespace duckskein {

// Where a Worker listens: a literal IP address and a port. Host names are not accepted, because the certificate of a
// Worker is checked against its address.
struct Endpoint {
	string host;
	// 0 lets the system choose a free port.
	uint16_t port = 0;
	bool is_ipv6 = false;

	// Accepts "127.0.0.1:7400" and "[::1]:7400".
	static Endpoint Parse(const string &text);

	// The same address always gives the same text.
	string ToString() const;
	bool IsLoopback() const;
};

} // namespace duckskein
} // namespace duckdb
