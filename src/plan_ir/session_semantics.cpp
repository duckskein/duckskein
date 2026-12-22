#include "duckskein/plan_ir/session_semantics.hpp"

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/helper/physical_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings.hpp"
#include "duckskein/error.hpp"

namespace duckdb {
namespace duckskein {

namespace {

[[noreturn]] void Reject(const string &reason, const string &message) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::STRICT_DESERIALIZATION_REJECTED, reason, message);
}

// Unlike SET SESSION, this works without a transaction, and also if the Worker has locked its configuration: the lock
// is meant for the users of that process. The callback of a DuckDB setting only checks and normalizes the value, which
// the Coordinator has already done.
void SetForSession(ClientContext &context, const Identifier &name, const Value &value) {
	const auto option = DBConfig::GetOptionByName(name);
	if (!option) {
		ExtensionOption extension_option;
		if (!DBConfig::GetConfig(context).TryGetExtensionOption(name, extension_option)) {
			Reject("SESSION_SEMANTICS_UNAVAILABLE", "this Worker has no setting '" + name.GetIdentifierName() + "'");
		}
		PhysicalSet::SetExtensionVariable(context, name, extension_option, SetScope::SESSION, value);
		return;
	}
	Settings::Set(context, option->setting_idx.GetIndex(), SetScope::SESSION,
	              value.CastAs(context, DBConfig::ParseLogicalType(option->parameter_type)));
}

} // namespace

const vector<string> &SessionSemanticsManifest::SettingNames() {
	static const vector<string> NAMES = {
	    // DuckDB
	    "default_collation",
	    "default_null_order",
	    "default_order",
	    "dialect_compatibility_mode",
	    "disable_timestamptz_casts",
	    "error_on_division_by_zero",
	    "ieee_floating_point_ops",
	    "old_implicit_casting",
	    "preserve_insertion_order",
	    "scalar_subquery_error_on_multiple_rows",
	    // ICU
	    "Calendar",
	    "TimeZone",
	    // JSON
	    "json_geometry_format",
	    // Parquet
	    "binary_as_string",
	    "enable_geoparquet_conversion",
	    "parquet_can_have_nan",
	    "parquet_use_page_index",
	};
	return NAMES;
}

SessionSemanticsManifest SessionSemanticsManifest::CaptureFromContext(ClientContext &context) {
	SessionSemanticsManifest manifest;
	for (const auto &name : SettingNames()) {
		Value value;
		if (context.TryGetCurrentSetting(Identifier(name), value)) {
			manifest.entries.push_back({name, value.ToString()});
		}
	}
	return manifest;
}

void SessionSemanticsManifest::Apply(ClientContext &context) const {
	idx_t next = 0;
	for (const auto &name : SettingNames()) {
		if (next < entries.size() && entries[next].name == name) {
			SetForSession(context, Identifier(name), Value(entries[next].value));
			next++;
			continue;
		}
		Value value;
		if (context.TryGetCurrentSetting(Identifier(name), value)) {
			Reject("SESSION_SEMANTICS_INCOMPLETE", "the Coordinator has no setting '" + name + "'");
		}
	}
	if (next != entries.size()) {
		Reject("SESSION_SEMANTICS_MALFORMED", "unexpected setting '" + entries[next].name + "'");
	}
}

string SessionSemanticsManifest::ComputeDigest() const {
	string canonical;
	for (const auto &entry : entries) {
		canonical += StringUtil::Format("%d:%s=%d:%s;", entry.name.size(), entry.name, entry.value.size(), entry.value);
	}
	return ComputeSha256Hex("DUCKSKEIN_SESSION_SEMANTICS", canonical);
}

} // namespace duckskein
} // namespace duckdb
