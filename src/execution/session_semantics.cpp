#include "duckskein/execution/session_semantics.hpp"

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/operator/helper/physical_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/settings.hpp"
#include "duckskein/common/error.hpp"

namespace duckdb {
namespace duckskein {

namespace {

[[noreturn]] void Reject(const string &reason, const string &message) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::EXECUTION_PROFILE_MISMATCH, reason, message);
}

// Unlike SET SESSION, this works without a transaction, and also if the Worker has locked its configuration: the lock
// is meant for the users of that process. Still validates values through each option's set_callback so a malformed
// session manifest can never bypass DuckDB's range/enum checks.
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
	Value cast_val = value.CastAs(context, DBConfig::ParseLogicalType(option->parameter_type));
	if (option->set_callback) {
		SettingCallbackInfo info(context, SetScope::SESSION);
		if (context.transaction.HasActiveTransaction()) {
			option->set_callback(info, cast_val);
		} else {
			context.RunFunctionInTransaction([&]() { option->set_callback(info, cast_val); });
		}
	}
	if (option->setting_idx.IsValid()) {
		Settings::Set(context, option->setting_idx.GetIndex(), SetScope::SESSION, std::move(cast_val));
	} else if (option->set_local) {
		option->set_local(context, cast_val);
	} else {
		Reject("SESSION_SEMANTICS_UNAVAILABLE",
		       "setting '" + name.GetIdentifierName() + "' cannot be applied in session scope");
	}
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
	    "max_execution_time",
	    "old_implicit_casting",
	    "perfect_ht_threshold",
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
			manifest.entries.push_back({name, std::move(value)});
		}
	}
	return manifest;
}

void SessionSemanticsManifest::Apply(ClientContext &context) const {
	idx_t next = 0;
	for (const auto &name : SettingNames()) {
		if (next < entries.size() && entries[next].name == name) {
			SetForSession(context, Identifier(name), entries[next].value);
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

} // namespace duckskein
} // namespace duckdb
