#include "duckskein/network/endpoint.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MAX_DNS_HOSTNAME_LENGTH = 253;
constexpr idx_t MAX_DNS_LABEL_LENGTH = 63;

bool IsAsciiAlpha(char ch) {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z');
}

bool IsAsciiDigit(char ch) {
	return ch >= '0' && ch <= '9';
}

bool IsAsciiAlnum(char ch) {
	return IsAsciiAlpha(ch) || IsAsciiDigit(ch);
}

char ToLowerAscii(char ch) {
	if (ch >= 'A' && ch <= 'Z') {
		return static_cast<char>(ch - 'A' + 'a');
	}
	return ch;
}

// Validates an RFC 1123/952 DNS hostname, strips at most one optional trailing dot, canonicalizes to lowercase,
// and rejects empty/oversized labels, invalid characters, and all-numeric final labels (e.g. malformed IPv4 literals).
bool TryCanonicalizeDnsHostname(const string &raw, string &out) {
	D_ASSERT(!raw.empty());
	idx_t len = raw.size();
	if (raw[len - 1] == '.') {
		// Allow a single optional trailing FQDN dot, but reject "." and "..".
		len--;
		if (len == 0 || raw[len - 1] == '.') {
			return false;
		}
	}
	if (len > MAX_DNS_HOSTNAME_LENGTH) {
		return false;
	}

	string canonical;
	canonical.reserve(len);
	idx_t label_start = 0;
	bool last_label_all_digits = false;
	while (label_start < len) {
		idx_t dot = label_start;
		while (dot < len && raw[dot] != '.') {
			dot++;
		}
		const idx_t label_len = dot - label_start;
		if (label_len == 0 || label_len > MAX_DNS_LABEL_LENGTH) {
			return false;
		}
		if (!IsAsciiAlnum(raw[label_start]) || !IsAsciiAlnum(raw[dot - 1])) {
			return false;
		}
		bool all_digits = true;
		for (idx_t i = label_start; i < dot; i++) {
			const char ch = raw[i];
			if (!IsAsciiAlnum(ch) && ch != '-') {
				return false;
			}
			if (!IsAsciiDigit(ch)) {
				all_digits = false;
			}
			canonical.push_back(ToLowerAscii(ch));
		}
		last_label_all_digits = all_digits;
		if (dot < len) {
			canonical.push_back('.');
		}
		label_start = dot + 1;
	}
	if (last_label_all_digits) {
		// RFC 1123 / RFC 3696: final DNS label must not be all-numeric (also rejects "127.0.0.1." and "1.2.3.999").
		return false;
	}
	out = std::move(canonical);
	return true;
}

Endpoint ParseEndpoint(const string &text, bool allow_wildcard) {
	const auto fail = [&]() {
		ThrowDuckSkeinError(DuckSkeinErrorClass::INVALID_ARGUMENT, "INVALID_ENDPOINT",
		                    "'" + text +
		                        "' is not a valid Worker endpoint, such as 192.0.2.1:7400, [2001:db8::1]:7400, or "
		                        "worker-0.example.com:7400");
	};
	Endpoint result;
	if (text.empty() || text.find('\0') != string::npos) {
		fail();
	}
	const auto colon = text.rfind(':');
	if (colon == string::npos || colon == 0 || colon + 1 >= text.size()) {
		fail();
	}
	const auto port_str = text.substr(colon + 1);
	for (const char ch : port_str) {
		if (!IsAsciiDigit(ch)) {
			fail();
		}
	}
	if (!TryCast::Operation(string_t(port_str), result.port)) {
		fail();
	}
	auto host = text.substr(0, colon);

	in_addr v4 {};
	in6_addr v6 {};
	if (host.front() == '[' || host.back() == ']') {
		if (host.size() <= 2 || host.front() != '[' || host.back() != ']') {
			fail();
		}
		const auto inner = host.substr(1, host.size() - 2);
		if (::inet_pton(AF_INET6, inner.c_str(), &v6) != 1) {
			fail();
		}
		if (IN6_IS_ADDR_UNSPECIFIED(&v6)) {
			if (!allow_wildcard) {
				fail();
			}
			result.is_ipv6 = true;
			result.is_wildcard = true;
		} else if (IN6_IS_ADDR_V4MAPPED(&v6)) {
			result.is_ipv6 = false;
			memcpy(&v4, v6.s6_addr + 12, sizeof(v4));
			if (v4.s_addr == INADDR_ANY) {
				if (!allow_wildcard) {
					fail();
				}
				result.is_wildcard = true;
			}
		} else {
			result.is_ipv6 = true;
		}
		char canonical[INET6_ADDRSTRLEN];
		const void *address = result.is_ipv6 ? static_cast<const void *>(&v6) : &v4;
		result.host = ::inet_ntop(result.is_ipv6 ? AF_INET6 : AF_INET, address, canonical, sizeof(canonical));
		return result;
	}

	if (::inet_pton(AF_INET, host.c_str(), &v4) == 1) {
		if (v4.s_addr == INADDR_ANY) {
			if (!allow_wildcard) {
				// Other nodes cannot connect to an unspecified wildcard address.
				fail();
			}
			result.is_wildcard = true;
		}
		char canonical[INET_ADDRSTRLEN];
		result.host = ::inet_ntop(AF_INET, &v4, canonical, sizeof(canonical));
		return result;
	}

	string canonical_dns;
	if (!TryCanonicalizeDnsHostname(host, canonical_dns)) {
		fail();
	}
	result.host = std::move(canonical_dns);
	result.is_dns = true;
	return result;
}

} // namespace

Endpoint Endpoint::Parse(const string &text) {
	return ParseEndpoint(text, /*allow_wildcard=*/false);
}

Endpoint Endpoint::ParseBind(const string &text) {
	return ParseEndpoint(text, /*allow_wildcard=*/true);
}

string Endpoint::ToString() const {
	return (is_ipv6 ? "[" + host + "]" : host) + ":" + to_string(port);
}

bool Endpoint::IsLoopback() const {
	if (is_dns) {
		return host == "localhost";
	}
	if (is_wildcard) {
		return false;
	}
	return is_ipv6 ? host == "::1" : StringUtil::StartsWith(host, "127.");
}

} // namespace duckskein
} // namespace duckdb
