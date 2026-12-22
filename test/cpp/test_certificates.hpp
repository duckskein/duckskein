#pragma once

#include "test_cluster.hpp"

#include "duckskein/common/settings.hpp"

namespace duckdb {
namespace duckskein {

// The certificates of a cluster whose nodes trust one authority, as files in a directory
class TestCertificates {
public:
	// The certificate of a node is for `address`.
	explicit TestCertificates(const string &address = "127.0.0.1");

	// Settings that a node of this cluster has
	const TransportSettings &Node() const {
		return node;
	}

private:
	TestDirectory directory;
	TransportSettings node;
};

} // namespace duckskein
} // namespace duckdb
