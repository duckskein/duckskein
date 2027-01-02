#include "duckskein/network/endpoint.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>

namespace duckdb {
namespace duckskein {

Endpoint Endpoint::Parse(const string &text) {
	const auto fail = [&]() {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "'" + text +
		                        "' is not the address of a Worker, such as 192.0.2.1:7400 or [2001:db8::1]:7400");
	};
	Endpoint result;
	if (text.find('\0') != string::npos) {
		fail();
	}
	const auto colon = text.rfind(':');
	if (colon == string::npos || colon + 1 >= text.size()) {
		fail();
	}
	const auto port_str = text.substr(colon + 1);
	for (const char ch : port_str) {
		if (ch < '0' || ch > '9') {
			fail();
		}
	}
	if (!TryCast::Operation(string_t(port_str), result.port)) {
		fail();
	}
	auto host = text.substr(0, colon);
	result.is_ipv6 = host.size() > 2 && host.front() == '[' && host.back() == ']';

	in_addr v4 {};
	in6_addr v6 {};
	if (result.is_ipv6) {
		host = host.substr(1, host.size() - 2);
		if (::inet_pton(AF_INET6, host.c_str(), &v6) != 1 || IN6_IS_ADDR_UNSPECIFIED(&v6)) {
			fail();
		}
		if (IN6_IS_ADDR_V4MAPPED(&v6)) {
			result.is_ipv6 = false;
			memcpy(&v4, v6.s6_addr + 12, sizeof(v4));
		}
	} else if (::inet_pton(AF_INET, host.c_str(), &v4) != 1) {
		fail();
	}
	if (!result.is_ipv6 && v4.s_addr == INADDR_ANY) {
		// Other nodes could not connect to it.
		fail();
	}
	char canonical[INET6_ADDRSTRLEN];
	const void *address = result.is_ipv6 ? static_cast<const void *>(&v6) : &v4;
	result.host = ::inet_ntop(result.is_ipv6 ? AF_INET6 : AF_INET, address, canonical, sizeof(canonical));
	return result;
}

string Endpoint::ToString() const {
	return (is_ipv6 ? "[" + host + "]" : host) + ":" + to_string(port);
}

bool Endpoint::IsLoopback() const {
	return is_ipv6 ? host == "::1" : StringUtil::StartsWith(host, "127.");
}

} // namespace duckskein
} // namespace duckdb
