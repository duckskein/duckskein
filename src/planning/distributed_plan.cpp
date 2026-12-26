#include "duckskein/planning/distributed_plan.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/planning/plan_operators.hpp"
#include "duckskein/planning/snapshot_scan.hpp"

namespace duckdb {
namespace duckskein {

namespace {

void ValidateDecodedTopNDynamicFilters(const PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::TOP_N) {
		const auto &top_n = op.Cast<PhysicalTopN>();
		if (top_n.dynamic_filter) {
			// DeserializeSortOrders rejects empty order lists and null order expressions before this check runs.
			D_ASSERT(!top_n.orders.empty() && top_n.orders[0].expression);
			annotated_shared_lock<annotated_shared_mutex> guard(top_n.dynamic_filter->lock);
			const auto &order_type = top_n.orders[0].expression->GetReturnType();
			const auto &const_type = top_n.dynamic_filter->constant.type();
			const bool type_matches = const_type == order_type || (const_type.id() == LogicalTypeId::VARCHAR &&
			                                                       order_type.id() == LogicalTypeId::VARCHAR);
			if (!type_matches) {
				throw SerializationException("decoded TopN dynamic filter type does not match first order expression");
			}
		}
	}
	for (const auto &child : op.children) {
		ValidateDecodedTopNDynamicFilters(child.get());
	}
}

} // namespace

void RuntimeFilter::Target::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "stage", stage);
	serializer.WriteProperty(101, "scan", scan);
	serializer.WriteProperty(102, "column", column);
}

RuntimeFilter::Target RuntimeFilter::Target::Deserialize(Deserializer &deserializer) {
	Target result;
	deserializer.ReadProperty(100, "stage", result.stage);
	deserializer.ReadProperty(101, "scan", result.scan);
	deserializer.ReadProperty(102, "column", result.column);
	return result;
}

void RuntimeFilter::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "id", id);
	serializer.WriteProperty(101, "stage", stage);
	serializer.WriteProperty(102, "join", join);
	serializer.WriteProperty(103, "condition", condition);
	serializer.WriteProperty(104, "estimated_keys", estimated_keys);
	serializer.WriteProperty(105, "targets", targets);
}

RuntimeFilter RuntimeFilter::Deserialize(Deserializer &deserializer) {
	RuntimeFilter result;
	deserializer.ReadProperty(100, "id", result.id);
	deserializer.ReadProperty(101, "stage", result.stage);
	deserializer.ReadProperty(102, "join", result.join);
	deserializer.ReadProperty(103, "condition", result.condition);
	deserializer.ReadProperty(104, "estimated_keys", result.estimated_keys);
	deserializer.ReadProperty(105, "targets", result.targets);
	return result;
}

string EncodePlan(ClientContext &context, PhysicalOperator &root) {
	MemoryStream stream;
	PhysicalPlanCodec::Serialize(context, root, stream);
	return string(const_char_ptr_cast(stream.GetData()), stream.GetPosition());
}

PhysicalOperator &DecodePlan(ClientContext &context, const string &bytes, PhysicalPlan &plan) {
	EnsureSnapshotScanRegistered(*context.db);
	BytesReadStream stream(const_data_ptr_cast(bytes.data()), bytes.size());
	bound_parameter_map_t parameters;
	try {
		auto &root = PhysicalPlanCodec::Deserialize(context, stream, plan, parameters);
		if (stream.Remaining() != 0) {
			throw SerializationException("unexpected bytes after the plan");
		}
		ValidateDecodedTopNDynamicFilters(root);
		vector<reference<PhysicalTableScan>> scans;
		CollectTableScans(root, scans);
		for (auto &scan : scans) {
			ValidateDecodedSnapshotScan(context, scan.get());
		}
		return root;
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		if (error.Type() != ExceptionType::INTERNAL) {
			throw;
		}
		throw SerializationException("the plan of a stage is damaged: %s", error.RawMessage());
	}
}

string DirectorySecretProbeUri(const string &uri) {
	const auto scheme = uri.find("://");
	const auto query = scheme != string::npos ? uri.find('?', scheme + 3) : string::npos;
	const auto path_part = query == string::npos ? uri : uri.substr(0, query);
	if (path_part.empty() || path_part.back() == '/') {
		return uri;
	}
	return query == string::npos ? path_part + "/" : path_part + "/" + uri.substr(query);
}

} // namespace duckskein
} // namespace duckdb
