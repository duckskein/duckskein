#pragma once

#include "duckdb/common/string.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class ClientContext;

namespace duckskein {

struct SessionSemanticsEntry {
	string name;
	Value value;
};

// The settings of the Coordinator session that change results or errors, and that DuckDB reads while a plan is restored
// or runs (design doc 12 §9.3). Settings that only the binder or the optimizer reads have already taken effect in the
// plan. Settings for resources and performance belong to each process.
struct SessionSemanticsManifest {
	// One entry per setting that the DuckDB instance knows, in the order of SettingNames().
	vector<SessionSemanticsEntry> entries;

	static const vector<string> &SettingNames();

	static SessionSemanticsManifest CaptureFromContext(ClientContext &context);

	// Sets all entries for the session of `context`. Both sides must know the same settings: an extension such as ICU
	// changes the meaning of a plan, so it must be loaded on both sides or on neither.
	void Apply(ClientContext &context) const;
};

} // namespace duckskein
} // namespace duckdb
