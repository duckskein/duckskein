#pragma once

#include "duckdb/common/file_system.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {
namespace duckskein {

// Returns true iff `path` refers to a local filesystem path rather than a remote URI.
inline bool IsLocalPath(const string &path) {
	return !FileSystem::IsRemoteFile(path) && Path::FromString(path).IsLocal();
}

// Returns true iff `path` refers to a remote filesystem URI rather than a local path.
inline bool IsRemotePath(const string &path) {
	return !IsLocalPath(path);
}

} // namespace duckskein
} // namespace duckdb
