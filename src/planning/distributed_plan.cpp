#include "duckskein/planning/distributed_plan.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckskein/common/bytes_read_stream.hpp"

namespace duckdb {
namespace duckskein {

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
	BytesReadStream stream(const_data_ptr_cast(bytes.data()), bytes.size());
	bound_parameter_map_t parameters;
	try {
		auto &root = PhysicalPlanCodec::Deserialize(context, stream, plan, parameters);
		if (stream.Remaining() != 0) {
			throw SerializationException("unexpected bytes after the plan");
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

} // namespace duckskein
} // namespace duckdb
