#pragma once

#include "test_cluster.hpp"

#include "duckskein/common/settings.hpp"

namespace duckdb {
namespace duckskein {

// The certificates of a cluster whose nodes trust one authority, as files in a directory
class TestCertificates {
public:
	// The certificate of a node is for IP literal `address`.
	explicit TestCertificates(const string &address = "127.0.0.1");

	// The certificate of a node carries a DNS SAN for `dns_name`.
	static TestCertificates ForDns(const string &dns_name);
	// The certificate of a node carries the given OpenSSL subjectAltName (empty omits SAN completely).
	static TestCertificates ForSan(const string &san_value, const string &cn = "node");

	// Settings that a node of this cluster has
	const TransportSettings &Node() const {
		return node;
	}

private:
	struct RawSanTag {};
	TestCertificates(RawSanTag, const string &san_value, const string &cn);

	TestDirectory directory;
	TransportSettings node;
};

} // namespace duckskein
} // namespace duckdb
