#include "test_cluster.hpp"

#include <cmath>
#include <map>

using namespace duckdb;
using namespace duckdb::duckskein;

namespace {

// An expression over the column `i` of the type of a parameter, which is a different value for every row if the type
// has enough of them
string ColumnOf(const string &type, idx_t position) {
	const string number = position == 0 ? "(i * 7919 % 10007)" : "(i * 5003 % 10007)";
	const string small_number = "(i * 7 % 101)";
	const string timestamp = "(TIMESTAMP '2020-01-01' + to_minutes(" + number + "))";
	if (type == "BOOLEAN") {
		return "(i % 3 = 0)";
	}
	if (type == "TINYINT" || type == "UTINYINT") {
		return small_number + "::" + type;
	}
	if (type == "DECIMAL") {
		return number + "::DECIMAL(9, 2)";
	}
	if (type == "VARCHAR" || type == "BLOB") {
		return "('s' || " + number + ")::" + type;
	}
	if (type == "INTERVAL") {
		return "to_minutes(" + number + ")";
	}
	if (type == "DATE") {
		return "(DATE '2020-01-01' + " + number + "::INTEGER)";
	}
	if (StringUtil::StartsWith(type, "TIME")) {
		return timestamp + (type == "TIME_NS" ? "::TIME" : "") + "::" + type;
	}
	if (type == "ANY" || type == "T") {
		return number + "::INTEGER";
	}
	return number + "::" + type;
}

// What a parameter gets that has to be the same for all rows
string ConstantOf(const string &type) {
	if (type == "T[]") {
		return "[10, 5000]";
	}
	if (type == "FLOAT[]" || type == "DOUBLE[]") {
		return "[0.25, 0.5]";
	}
	return type == "FLOAT" || type == "DOUBLE" ? "0.5" : "3";
}

// Calls of all aggregate functions with columns of the view `fact`, by the name of the function. In each of them, %s is
// the place for a modifier such as ORDER BY.
class AggregateCalls {
public:
	explicit AggregateCalls(Connection &connection) : connection(connection) {
		Run(connection, "SET duckskein_execution = 'off'");
		Run(connection, "SET threads = 1");
		// The input of combine_aggr is the state of another aggregate. The others only take certain values.
		auto functions =
		    Run(connection, "SELECT DISTINCT function_name, array_to_string(parameter_types, ';') FROM "
		                    "duckdb_functions() WHERE function_type = 'aggregate' AND function_name NOT IN "
		                    "('combine_aggr', 'bitstring_agg', 'variant_group_object') ORDER BY ALL");
		for (const auto &function : Rows(*functions)) {
			const auto separator = function.find(" | ");
			Add(function.substr(0, separator), StringUtil::Split(function.substr(separator + 3), ';'));
		}
		Run(connection, "SET threads = 2");
	}

	std::map<string, vector<string>> all;
	// Those that return the same if the rows come in another order
	std::map<string, vector<string>> without_order;

private:
	void Add(const string &function, const vector<string> &types) {
		auto &calls = all[function];
		// Only DuckDB knows whether the parameters after the first one take a column.
		for (const bool constants : {false, true}) {
			vector<string> arguments;
			for (idx_t i = 0; i < types.size(); i++) {
				if (i > 0 && (constants || StringUtil::EndsWith(types[i], "[]"))) {
					arguments.push_back(ConstantOf(types[i]));
				} else {
					arguments.push_back("if(i % " + std::to_string(11 + i) + " = 0, NULL, " + ColumnOf(types[i], i) +
					                    ")");
				}
			}
			auto call = function + "(" + StringUtil::Join(arguments, ", ") + "%s)";
			auto result = connection.Query("SELECT " + StringUtil::Replace(call, "%s", "") + " FROM fact");
			if (result->HasError()) {
				continue;
			}
			const auto type = result->GetTypes()[0].id();
			if (type == LogicalTypeId::DOUBLE || type == LogicalTypeId::FLOAT) {
				// The last digits depend on the order of the additions. Cap significant digits so large sums such as
				// regr_sxx (~3.5e10) are not compared at 14+ significant digits, and offset by a non-half fraction of
				// the rounding unit so exact half-way values do not flip.
				int decimals = 3;
				const auto &collection = result->Collection();
				if (collection.Count() > 0) {
					const auto sample = collection.GetValue(0, 0);
					if (!sample.IsNull()) {
						const double magnitude = std::fabs(sample.GetValue<double>());
						if (std::isfinite(magnitude) && magnitude > 0.0) {
							const int max_sig_digits = type == LogicalTypeId::FLOAT ? 5 : 9;
							const int order = static_cast<int>(std::floor(std::log10(magnitude)));
							decimals = MinValue(decimals, max_sig_digits - 1 - order);
						}
					}
				}
				const double offset = 0.12345 * std::pow(10.0, -decimals);
				call = "round(" + call + " + " + StringUtil::Format("%.12g", offset) + ", " + std::to_string(decimals) +
				       ")";
			}
			if (IsWithoutOrder(call)) {
				without_order[function].push_back(call);
			}
			calls.push_back(std::move(call));
			return;
		}
	}

	bool IsWithoutOrder(const string &call) {
		const auto text = StringUtil::Replace(call, "%s", "") + "::VARCHAR";
		return GetText(connection, "SELECT " + text + " FROM (FROM fact ORDER BY i)") ==
		       GetText(connection, "SELECT " + text + " FROM (FROM fact ORDER BY i DESC)");
	}

	Connection &connection;
};

} // namespace

TEST_CASE("Every aggregate function gives the results of a local run (DSK-COVERAGE-007)", "[aggregate_functions]") {
	TestTables tables;
	tables.Create("fact", 6000, "i, i % 7 AS g", 6);
	const AggregateCalls calls(tables.Cluster().Coordinator());
	for (const auto &function : calls.all) {
		INFO(function.first);
		REQUIRE(!function.second.empty());
	}
	REQUIRE(calls.without_order.size() > calls.all.size() * 3 / 4);

	const auto compare = [&](const std::map<string, vector<string>> &functions, const string &modifier,
	                         const string &filter) {
		for (const auto &function : functions) {
			const auto list =
			    StringUtil::Replace(StringUtil::Join(function.second, ", "), "%s)", modifier + ")" + filter);
			tables.Cluster().Compare("SELECT " + list + " FROM fact");
			tables.Cluster().Compare("SELECT g, " + list + " FROM fact GROUP BY g");
		}
	};
	compare(calls.without_order, "", "");
	compare(calls.without_order, "", " FILTER (WHERE i % 5 < 2)");
	compare(calls.all, " ORDER BY i", "");
	compare({{"bitstring_agg", {"bitstring_agg(i, 0, 6000)", "bitstring_agg((i % 50)::TINYINT, 0, 50)"}},
	         {"variant_group_object", {"variant_group_object('k' || i, i::VARIANT)"}}},
	        "", "");
}
