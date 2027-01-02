#include "duckskein/planning/snapshot_scan.hpp"

#include "duckskein/exchange/exchange.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/hive_partitioning.hpp"
#include "duckdb/common/local_file_system.hpp"
#include "duckdb/common/multi_file/multi_file_column_mapper.hpp"
#include "duckdb/common/multi_file/multi_file_reader.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/path.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/datetime.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/variant.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_lambda_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_parameter_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <map>
#include <mutex>
#include <typeinfo>

namespace duckdb {
namespace duckskein {

namespace {

constexpr const char *SNAPSHOT_SCAN_NAME = "duckskein_snapshot_scan";
constexpr idx_t MAX_SNAPSHOT_FILES = 1048576;
constexpr idx_t MAX_SNAPSHOT_VIRTUAL_COLUMNS = 256;
constexpr idx_t MAX_SNAPSHOT_NAMED_PARAMS = 4096;

void ValidateSnapshotValueImpl(const Value &value, idx_t depth = 0);

void ValidateSnapshotValueImpl(const Value &value, idx_t depth) {
	ValidateWireType(value.type(), depth);
	if (value.IsNull()) {
		return;
	}
	switch (value.type().id()) {
	case LogicalTypeId::TYPE:
		ValidateWireType(TypeValue::GetType(value), depth + 1);
		break;
	case LogicalTypeId::BIGNUM: {
		const auto &bytes = StringValue::Get(value);
		ValidateBignumPayload(const_data_ptr_cast(bytes.data()), bytes.size());
		break;
	}
	case LogicalTypeId::GEOMETRY: {
		const auto &bytes = StringValue::Get(value);
		ValidateGeometryPayload(const_data_ptr_cast(bytes.data()), bytes.size());
		break;
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		const auto &children = StructValue::GetChildren(value);
		const auto &child_types = StructType::GetChildTypes(value.type());
		if (children.size() != child_types.size()) {
			throw SerializationException("snapshot scan STRUCT/TUPLE value child count mismatch");
		}
		for (idx_t i = 0; i < children.size(); i++) {
			if (children[i].type() != child_types[i].second) {
				throw SerializationException("snapshot scan STRUCT/TUPLE value child type mismatch");
			}
			ValidateSnapshotValueImpl(children[i], depth + 1);
		}
		break;
	}
	case LogicalTypeId::UNION: {
		const auto &children = StructValue::GetChildren(value);
		const auto member_count = UnionType::GetMemberCount(value.type());
		if (children.size() != member_count + 1 || children[0].IsNull() ||
		    children[0].type().id() != LogicalTypeId::UTINYINT ||
		    children[0].GetValueUnsafe<union_tag_t>() >= member_count) {
			throw SerializationException("snapshot scan UNION value is malformed");
		}
		for (idx_t i = 0; i < member_count; i++) {
			if (children[i + 1].type() != UnionType::GetMemberType(value.type(), i)) {
				throw SerializationException("snapshot scan UNION value member type mismatch");
			}
			ValidateSnapshotValueImpl(children[i + 1], depth + 1);
		}
		break;
	}
	case LogicalTypeId::VARIANT:
		ValidateWireVariantValue(value);
		break;
	case LogicalTypeId::LIST:
	case LogicalTypeId::MAP: {
		const bool is_map = value.type().id() == LogicalTypeId::MAP;
		const auto &child_type = ListType::GetChildType(value.type());
		for (const auto &child : ListValue::GetChildren(value)) {
			if (child.type() != child_type) {
				throw SerializationException("snapshot scan LIST/MAP value child type mismatch");
			}
			if (is_map) {
				if (child.IsNull()) {
					throw SerializationException("snapshot scan MAP entry cannot be null");
				}
				const auto &entry_fields = StructValue::GetChildren(child);
				if (entry_fields.size() != 2 || entry_fields[0].IsNull()) {
					throw SerializationException("snapshot scan MAP entry must have a non-null key");
				}
			}
			ValidateSnapshotValueImpl(child, depth + 1);
		}
		break;
	}
	case LogicalTypeId::ARRAY: {
		const auto &children = ArrayValue::GetChildren(value);
		const auto &child_type = ArrayType::GetChildType(value.type());
		if (children.size() != ArrayType::GetSize(value.type())) {
			throw SerializationException("snapshot scan ARRAY value child count mismatch");
		}
		for (const auto &child : children) {
			if (child.type() != child_type) {
				throw SerializationException("snapshot scan ARRAY value child type mismatch");
			}
			ValidateSnapshotValueImpl(child, depth + 1);
		}
		break;
	}
	default:
		break;
	}
}

bool IsLocalPath(const string &path) {
	return !FileSystem::IsRemoteFile(path) && Path::FromString(path).IsLocal();
}

bool ReadsColumn(const PhysicalTableScan &scan, column_t column_id) {
	return std::any_of(scan.column_ids.begin(), scan.column_ids.end(), [&](const ColumnIndex &column) {
		return column.HasPrimaryIndex() && column.GetPrimaryIndex() == column_id;
	});
}

bool IsStandardVirtualColumn(column_t column_id) {
	return column_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME ||
	       column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX || column_id == COLUMN_IDENTIFIER_EMPTY ||
	       column_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER;
}

bool IsTrivialExpression(const Expression &expr) {
	const auto expr_class = expr.GetExpressionClass();
	return expr_class == ExpressionClass::BOUND_REF || expr_class == ExpressionClass::BOUND_CONSTANT;
}

bool HasEncryptionKey(const OpenFileInfo &file) {
	if (!file.extended_info) {
		return false;
	}
	for (const auto &option : file.extended_info->options) {
		if (StringUtil::CIEquals(option.first, "encryption_key")) {
			return true;
		}
	}
	return false;
}

string FindNamedParameterObstacle(const TableFunction &single_file_fn, const named_argument_map_t &named_parameters) {
	const auto typed_kwargs = single_file_fn.GetSignature().GetTypedKwargs();
	for (const auto &param : named_parameters) {
		if (param.first == "encryption_config") {
			return "snapshot scan cannot carry encryption_config";
		}
		const auto kwarg = typed_kwargs ? typed_kwargs->Find(param.first) : nullptr;
		if (!kwarg || kwarg->name != param.first) {
			return "snapshot scan has an unsupported named parameter";
		}
		if (param.second.IsNull() || kwarg->type.id() == LogicalTypeId::ANY || param.second.type() != kwarg->type) {
			return "snapshot scan named parameter has an invalid value type";
		}
	}
	return string();
}

bool InspectFileOptions(const TableFunctionMultiFileWrapper &wrapper, const TableFunctionMultiFileInfo &snapshot_info,
                        const TableFunctionFileReader &file_reader, SerializedParquetOptions &out) {
	auto serialize_fn = TableFunctionMultiFileWrapper::GetBindDataSerializer(wrapper.function.bind);
	if (!serialize_fn) {
		serialize_fn = TableFunctionMultiFileWrapper::GetBindDataSerializer(snapshot_info.function.bind);
	}
	if (!serialize_fn || !file_reader.bind_data) {
		return false;
	}
	out = InspectSerializedParquetOptions(
	    [&](Serializer &serializer) { serialize_fn(serializer, *file_reader.bind_data); });
	return true;
}

bool HasNonSystemQualification(const QualifiedName &qname) {
	const auto &catalog = qname.Catalog();
	const auto schema_path = qname.SchemaPath();
	const bool bad_catalog = !catalog.empty() && !StringUtil::CIEquals(catalog.GetIdentifierName(), "system");
	const bool bad_schema =
	    schema_path.size() > 1 ||
	    (schema_path.size() == 1 && !StringUtil::CIEquals(schema_path[0].GetIdentifierName(), "main"));
	return bad_catalog || bad_schema;
}

constexpr idx_t MAX_DEFAULT_EXPR_VECTOR_BYTES = 64ULL * 1024ULL * 1024ULL;
constexpr idx_t MAX_DEFAULT_EXPR_ENUM_VALUES = 262144;

bool ChargeDefaultExprVectorBytes(idx_t array_elements, idx_t enclosing_arrays, idx_t elem_size,
                                  idx_t &total_chunk_bytes, string &obstacle) {
	const idx_t size = MaxValue<idx_t>(elem_size, 1ULL);
	const idx_t multiplier = enclosing_arrays + 1;
	if (array_elements > MAX_DEFAULT_EXPR_VECTOR_BYTES / STANDARD_VECTOR_SIZE / size / multiplier) {
		obstacle = "default expression type vector allocation exceeds limit";
		return false;
	}
	const idx_t bytes = array_elements * STANDARD_VECTOR_SIZE * size * multiplier;
	if (bytes > MAX_DEFAULT_EXPR_VECTOR_BYTES - total_chunk_bytes) {
		obstacle = "default expression type vector allocation exceeds limit";
		return false;
	}
	total_chunk_bytes += bytes;
	return true;
}

bool ChargeBroadcastBytes(idx_t branch_count, idx_t max_branch_bytes, idx_t &total_chunk_bytes, string &obstacle) {
	if (branch_count <= 1 || max_branch_bytes == 0) {
		return true;
	}
	const idx_t extra = branch_count - 1;
	if (max_branch_bytes > MAX_DEFAULT_EXPR_VECTOR_BYTES / extra ||
	    extra * max_branch_bytes > MAX_DEFAULT_EXPR_VECTOR_BYTES - total_chunk_bytes) {
		obstacle = "default expression type broadcast allocation exceeds limit";
		return false;
	}
	total_chunk_bytes += extra * max_branch_bytes;
	return true;
}

idx_t DefaultTypeLeafByteSize(LogicalTypeId type_id) {
	switch (type_id) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::SQLNULL:
		return 1;
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::USMALLINT:
		return 2;
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::FLOAT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::ENUM:
		return 4;
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::DOUBLE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIME_TZ:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return 8;
	case LogicalTypeId::VARIANT:
		return sizeof(list_entry_t) * 3 + sizeof(string_t);
	default:
		return 16;
	}
}

bool TryExtractPositiveArraySize(const ConstantExpression &size_expr, idx_t &out_size) {
	try {
		const Value val = size_expr.GetLiteral().ToValue();
		if (val.IsNull() || (val.type().id() != LogicalTypeId::INTEGER && val.type().id() != LogicalTypeId::BIGINT)) {
			return false;
		}
		const int64_t s = val.GetValue<int64_t>();
		if (s < 1 || s > static_cast<int64_t>(ArrayType::MAX_ARRAY_SIZE)) {
			return false;
		}
		out_size = static_cast<idx_t>(s);
		return true;
	} catch (...) {
		return false;
	}
}

// Pre-bind structural validation for TypeExpression trees so oversized nested ARRAY/STRUCT/ENUM/UNION types are
// rejected before ConstantBinder / ExpressionExecutor::EvaluateScalar can allocate a STANDARD_VECTOR_SIZE vector.
bool ValidateParsedTypeExpression(const TypeExpression &type_expr, string &obstacle, idx_t depth, idx_t array_elements,
                                  idx_t enclosing_arrays, idx_t &total_chunk_bytes) {
	if (depth > MAX_WIRE_TYPE_DEPTH) {
		obstacle = "default expression type exceeds maximum nesting depth";
		return false;
	}
	if (type_expr.GetTypeName().empty()) {
		obstacle = "default expression type has empty name";
		return false;
	}
	if (HasNonSystemQualification(type_expr.GetQualifiedName())) {
		obstacle = "a default expression references a non-system type";
		return false;
	}
	const auto &children = type_expr.GetChildren();
	for (const auto &child : children) {
		if (!child || (child->GetExpressionClass() != ExpressionClass::CONSTANT &&
		               child->GetExpressionClass() != ExpressionClass::TYPE)) {
			obstacle = "default expression type arguments must be constants or types";
			return false;
		}
	}
	const auto type_id = TransformStringToLogicalTypeId(type_expr.GetTypeName().GetIdentifierName());
	if (type_id == LogicalTypeId::VARCHAR && !children.empty() && children.back()->HasAlias() &&
	    children.back()->GetAlias() == "collation" &&
	    children.back()->GetExpressionClass() != ExpressionClass::CONSTANT) {
		obstacle = "default expression VARCHAR collation must be a constant";
		return false;
	}
	switch (type_id) {
	case LogicalTypeId::ARRAY: {
		if (children.size() != 2 || children[0]->GetExpressionClass() != ExpressionClass::TYPE ||
		    children[1]->GetExpressionClass() != ExpressionClass::CONSTANT) {
			obstacle = "default expression ARRAY type requires a child type and constant integer size";
			return false;
		}
		idx_t array_size = 0;
		if (!TryExtractPositiveArraySize(children[1]->Cast<ConstantExpression>(), array_size)) {
			obstacle = "default expression ARRAY size is invalid";
			return false;
		}
		if (array_elements > MAX_DEFAULT_EXPR_VECTOR_BYTES / STANDARD_VECTOR_SIZE / array_size) {
			obstacle = "default expression ARRAY dimensions exceed limit";
			return false;
		}
		return ValidateParsedTypeExpression(children[0]->Cast<TypeExpression>(), obstacle, depth + 1,
		                                    array_elements * array_size, enclosing_arrays + 1, total_chunk_bytes);
	}
	case LogicalTypeId::LIST: {
		if (children.size() != 1 || children[0]->GetExpressionClass() != ExpressionClass::TYPE) {
			obstacle = "default expression LIST type requires one child type";
			return false;
		}
		if (!ChargeDefaultExprVectorBytes(array_elements, enclosing_arrays, sizeof(list_entry_t), total_chunk_bytes,
		                                  obstacle)) {
			return false;
		}
		return ValidateParsedTypeExpression(children[0]->Cast<TypeExpression>(), obstacle, depth + 1, array_elements,
		                                    enclosing_arrays, total_chunk_bytes);
	}
	case LogicalTypeId::MAP: {
		if (children.size() != 2 || children[0]->GetExpressionClass() != ExpressionClass::TYPE ||
		    children[1]->GetExpressionClass() != ExpressionClass::TYPE) {
			obstacle = "default expression MAP type requires key and value types";
			return false;
		}
		if (!ChargeDefaultExprVectorBytes(array_elements, enclosing_arrays, sizeof(list_entry_t), total_chunk_bytes,
		                                  obstacle)) {
			return false;
		}
		return ValidateParsedTypeExpression(children[0]->Cast<TypeExpression>(), obstacle, depth + 1, array_elements,
		                                    enclosing_arrays, total_chunk_bytes) &&
		       ValidateParsedTypeExpression(children[1]->Cast<TypeExpression>(), obstacle, depth + 1, array_elements,
		                                    enclosing_arrays, total_chunk_bytes);
	}
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
	case LogicalTypeId::UNION: {
		const idx_t max_fields = type_id == LogicalTypeId::UNION ? UnionType::MAX_UNION_MEMBERS : MAX_WIRE_TYPE_COLUMNS;
		if (children.size() > max_fields) {
			obstacle = "default expression composite type exceeds field count limit";
			return false;
		}
		// Charge struct/union validity/tag overhead even for 0-field STRUCT().
		if (!ChargeDefaultExprVectorBytes(array_elements, enclosing_arrays, 1, total_chunk_bytes, obstacle)) {
			return false;
		}
		for (const auto &child : children) {
			if (child->GetExpressionClass() != ExpressionClass::TYPE ||
			    !ValidateParsedTypeExpression(child->Cast<TypeExpression>(), obstacle, depth + 1, array_elements,
			                                  enclosing_arrays, total_chunk_bytes)) {
				if (obstacle.empty()) {
					obstacle = "default expression composite type field must be a type";
				}
				return false;
			}
		}
		return true;
	}
	case LogicalTypeId::ENUM: {
		if (children.empty() || children.size() > MAX_DEFAULT_EXPR_ENUM_VALUES) {
			obstacle = "default expression ENUM value count out of range";
			return false;
		}
		for (const auto &child : children) {
			if (child->GetExpressionClass() != ExpressionClass::CONSTANT) {
				obstacle = "default expression ENUM members must be constants";
				return false;
			}
		}
		return ChargeDefaultExprVectorBytes(array_elements, enclosing_arrays, 4, total_chunk_bytes, obstacle);
	}
	default: {
		if (children.size() > MAX_WIRE_TYPE_COLUMNS) {
			obstacle = "default expression type exceeds parameter count limit";
			return false;
		}
		for (const auto &child : children) {
			if (child->GetExpressionClass() == ExpressionClass::TYPE &&
			    !ValidateParsedTypeExpression(child->Cast<TypeExpression>(), obstacle, depth + 1, array_elements,
			                                  enclosing_arrays, total_chunk_bytes)) {
				return false;
			}
		}
		const idx_t leaf_bytes =
		    (type_id == LogicalTypeId::FLOAT && !children.empty()) ? 8 : DefaultTypeLeafByteSize(type_id);
		return ChargeDefaultExprVectorBytes(array_elements, enclosing_arrays, leaf_bytes, total_chunk_bytes, obstacle);
	}
	}
}

bool IsConstantOrCastOfConstant(const ParsedExpression &expr) {
	if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
		return true;
	}
	if (expr.GetExpressionClass() == ExpressionClass::CAST) {
		return expr.Cast<CastExpression>().Child().GetExpressionClass() == ExpressionClass::CONSTANT;
	}
	return false;
}

bool IsIntervalAddOperand(const ParsedExpression &expr) {
	if (IsConstantOrCastOfConstant(expr)) {
		return true;
	}
	if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
		return false;
	}
	const auto name = StringUtil::Lower(expr.Cast<FunctionExpression>().FunctionName().GetIdentifierName());
	return name == "to_months" || name == "to_days" || name == "to_microseconds" || name == "add";
}

bool IsWireAllowedDefaultFunction(const FunctionExpression &fn) {
	const auto name = StringUtil::Lower(fn.FunctionName().GetIdentifierName());
	const auto &args = fn.GetArguments();
	// SPECIAL_HANDLING value constructors emitted by ConstantExpression::FromValue (never call TryEvaluateScalar on
	// arguments during FunctionBinder::BindScalarFunction).
	if (name == "list_value" || name == "struct_pack" || name == "row" || name == "map" || name == "union_value" ||
	    name == "array_value" || name == "get_type") {
		return true;
	}
	// DEFAULT_NULL_HANDLING functions emitted by ConstantExpression::FromValue: FunctionBinder::BindScalarFunction
	// folds non-BOUND_CONSTANT arguments via ExpressionExecutor::TryEvaluateScalar BEFORE bind returns, so restrict
	// their arguments to the exact constant/constructor AST shapes emitted by ConstantExpression::FromValue.
	if (name == "to_months" || name == "to_days" || name == "to_microseconds" || name == "st_geomfromwkb") {
		return args.size() == 1 && !args[0].HasName() && IsConstantOrCastOfConstant(args[0].GetExpression());
	}
	if (name == "add") {
		return args.size() == 2 && !args[0].HasName() && !args[1].HasName() &&
		       IsIntervalAddOperand(args[0].GetExpression()) && IsIntervalAddOperand(args[1].GetExpression());
	}
	if (name == "st_setcrs") {
		if (args.size() != 2 || args[0].HasName() || args[1].HasName() ||
		    args[1].GetExpression().GetExpressionClass() != ExpressionClass::CONSTANT) {
			return false;
		}
		const auto &geom_arg = args[0].GetExpression();
		if (IsConstantOrCastOfConstant(geom_arg)) {
			return true;
		}
		return geom_arg.GetExpressionClass() == ExpressionClass::FUNCTION &&
		       StringUtil::CIEquals(geom_arg.Cast<FunctionExpression>().FunctionName().GetIdentifierName(),
		                            "st_geomfromwkb");
	}
	// Safe zero-argument volatile defaults.
	if (args.empty() &&
	    (name == "random" || name == "uuid" || name == "gen_random_uuid" || name == "uuidv4" || name == "uuidv7")) {
		return true;
	}
	return false;
}

bool ValidateParsedDefaultExpression(const ParsedExpression &expr, string &obstacle, bool wire_strict, idx_t depth,
                                     idx_t &total_chunk_bytes, idx_t &out_expr_bytes, idx_t &remaining_nodes) {
	if (depth > MAX_WIRE_TYPE_DEPTH) {
		obstacle = "default expression exceeds maximum nesting depth";
		return false;
	}
	if (remaining_nodes == 0) {
		obstacle = "default expression exceeds maximum node count";
		return false;
	}
	remaining_nodes--;
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::CONSTANT: {
		out_expr_bytes =
		    expr.Cast<ConstantExpression>().GetLiteral().IsNull() ? STANDARD_VECTOR_SIZE : STANDARD_VECTOR_SIZE * 16ULL;
		return true;
	}
	case ExpressionClass::TYPE: {
		const idx_t before = total_chunk_bytes;
		if (!ValidateParsedTypeExpression(expr.Cast<TypeExpression>(), obstacle, depth, 1, 0, total_chunk_bytes)) {
			return false;
		}
		out_expr_bytes = total_chunk_bytes - before;
		return true;
	}
	case ExpressionClass::CAST: {
		const auto &cast = expr.Cast<CastExpression>();
		const idx_t before = total_chunk_bytes;
		if (!ValidateParsedTypeExpression(cast.TargetType(), obstacle, depth + 1, 1, 0, total_chunk_bytes)) {
			return false;
		}
		out_expr_bytes = total_chunk_bytes - before;
		idx_t child_bytes = 0;
		return ValidateParsedDefaultExpression(cast.Child(), obstacle, wire_strict, depth + 1, total_chunk_bytes,
		                                       child_bytes, remaining_nodes);
	}
	case ExpressionClass::COLLATE: {
		const auto &coll = expr.Cast<CollateExpression>();
		if (!Value::StringIsValid(coll.Collation())) {
			obstacle = "default expression COLLATE collation is not valid UTF-8";
			return false;
		}
		return ValidateParsedDefaultExpression(coll.Child(), obstacle, wire_strict, depth + 1, total_chunk_bytes,
		                                       out_expr_bytes, remaining_nodes);
	}
	case ExpressionClass::CASE: {
		const auto &case_expr = expr.Cast<CaseExpression>();
		idx_t max_branch_bytes = 0;
		idx_t branch_count = 0;
		for (const auto &chk : case_expr.CaseChecks()) {
			idx_t when_bytes = 0;
			if (!ValidateParsedDefaultExpression(*chk.when_expr, obstacle, wire_strict, depth + 1, total_chunk_bytes,
			                                     when_bytes, remaining_nodes)) {
				return false;
			}
			idx_t then_bytes = 0;
			if (!ValidateParsedDefaultExpression(*chk.then_expr, obstacle, wire_strict, depth + 1, total_chunk_bytes,
			                                     then_bytes, remaining_nodes)) {
				return false;
			}
			max_branch_bytes = MaxValue(max_branch_bytes, then_bytes);
			branch_count++;
		}
		idx_t else_bytes = 0;
		if (!ValidateParsedDefaultExpression(case_expr.Else(), obstacle, wire_strict, depth + 1, total_chunk_bytes,
		                                     else_bytes, remaining_nodes)) {
			return false;
		}
		max_branch_bytes = MaxValue(max_branch_bytes, else_bytes);
		branch_count++;
		if (!ChargeBroadcastBytes(branch_count, max_branch_bytes, total_chunk_bytes, obstacle)) {
			return false;
		}
		out_expr_bytes = max_branch_bytes;
		return true;
	}
	case ExpressionClass::OPERATOR: {
		const auto &op = expr.Cast<OperatorExpression>();
		const auto op_type = op.GetExpressionType();
		const bool is_wire_allowed_op =
		    op_type == ExpressionType::OPERATOR_IS_NULL || op_type == ExpressionType::OPERATOR_IS_NOT_NULL ||
		    op_type == ExpressionType::OPERATOR_NOT || op_type == ExpressionType::OPERATOR_TRY ||
		    op_type == ExpressionType::OPERATOR_COALESCE || op_type == ExpressionType::COMPARE_IN ||
		    op_type == ExpressionType::COMPARE_NOT_IN || op_type == ExpressionType::ARRAY_CONSTRUCTOR;
		if (wire_strict && !is_wire_allowed_op) {
			obstacle = "a default expression uses a disallowed wire operator";
			return false;
		}
		const auto &children = op.GetChildren();
		idx_t max_child_bytes = 0;
		for (const auto &child : children) {
			idx_t child_bytes = 0;
			if (!ValidateParsedDefaultExpression(*child, obstacle, wire_strict, depth + 1, total_chunk_bytes,
			                                     child_bytes, remaining_nodes)) {
				return false;
			}
			max_child_bytes = MaxValue(max_child_bytes, child_bytes);
		}
		if ((op_type == ExpressionType::OPERATOR_COALESCE || op_type == ExpressionType::COMPARE_IN ||
		     op_type == ExpressionType::COMPARE_NOT_IN || op_type == ExpressionType::ARRAY_CONSTRUCTOR) &&
		    !ChargeBroadcastBytes(children.size(), max_child_bytes, total_chunk_bytes, obstacle)) {
			return false;
		}
		if (op_type == ExpressionType::OPERATOR_IS_NULL || op_type == ExpressionType::OPERATOR_IS_NOT_NULL ||
		    op_type == ExpressionType::OPERATOR_NOT || op_type == ExpressionType::COMPARE_IN ||
		    op_type == ExpressionType::COMPARE_NOT_IN) {
			out_expr_bytes = STANDARD_VECTOR_SIZE;
		} else if (op_type == ExpressionType::ARRAY_CONSTRUCTOR) {
			out_expr_bytes = MinValue<idx_t>(MAX_DEFAULT_EXPR_VECTOR_BYTES,
			                                 sizeof(list_entry_t) * STANDARD_VECTOR_SIZE + max_child_bytes);
		} else {
			// Propagate max_child_bytes for value-returning operators (COALESCE, TRY, extract/slice on Coordinator).
			out_expr_bytes = max_child_bytes;
		}
		return true;
	}
	case ExpressionClass::COMPARISON:
	case ExpressionClass::BETWEEN: {
		bool ok = true;
		idx_t child_count = 0;
		idx_t max_child_bytes = 0;
		ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
			if (!ok) {
				return;
			}
			idx_t child_bytes = 0;
			if (!ValidateParsedDefaultExpression(child, obstacle, wire_strict, depth + 1, total_chunk_bytes,
			                                     child_bytes, remaining_nodes)) {
				ok = false;
				return;
			}
			max_child_bytes = MaxValue(max_child_bytes, child_bytes);
			child_count++;
		});
		if (!ok || !ChargeBroadcastBytes(child_count, max_child_bytes, total_chunk_bytes, obstacle)) {
			return false;
		}
		out_expr_bytes = STANDARD_VECTOR_SIZE;
		return true;
	}
	case ExpressionClass::CONJUNCTION: {
		bool ok = true;
		ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression &child) {
			if (!ok) {
				return;
			}
			idx_t child_bytes = 0;
			if (!ValidateParsedDefaultExpression(child, obstacle, wire_strict, depth + 1, total_chunk_bytes,
			                                     child_bytes, remaining_nodes)) {
				ok = false;
			}
		});
		out_expr_bytes = STANDARD_VECTOR_SIZE;
		return ok;
	}
	case ExpressionClass::FUNCTION: {
		const auto &fn = expr.Cast<FunctionExpression>();
		if (fn.Filter() || fn.Distinct() || fn.ExportState() || (fn.OrderBy() && !fn.OrderBy()->orders.empty())) {
			obstacle = "default expression function cannot use aggregate modifiers";
			return false;
		}
		const auto &fn_name = fn.FunctionName().GetIdentifierName();
		if (fn_name.empty()) {
			obstacle = "default expression function has empty name";
			return false;
		}
		if (IsSessionFunction(fn_name)) {
			obstacle = "a function uses the state of the session";
			return false;
		}
		if (StringUtil::CIEquals(fn_name, "make_type")) {
			obstacle = "a default expression cannot use make_type";
			return false;
		}
		if (HasNonSystemQualification(fn.GetQualifiedName())) {
			obstacle = "a default expression references a non-system function";
			return false;
		}
		if (wire_strict && !IsWireAllowedDefaultFunction(fn)) {
			obstacle = "a default expression uses a disallowed wire function";
			return false;
		}
		const auto lower_name = StringUtil::Lower(fn_name);
		const auto &args = fn.GetArguments();
		idx_t max_arg_bytes = 0;
		idx_t sum_arg_bytes = 0;
		for (const auto &arg : args) {
			idx_t arg_bytes = 0;
			if (!ValidateParsedDefaultExpression(arg.GetExpression(), obstacle, wire_strict, depth + 1,
			                                     total_chunk_bytes, arg_bytes, remaining_nodes)) {
				return false;
			}
			max_arg_bytes = MaxValue(max_arg_bytes, arg_bytes);
			sum_arg_bytes = arg_bytes > MAX_DEFAULT_EXPR_VECTOR_BYTES - sum_arg_bytes ? MAX_DEFAULT_EXPR_VECTOR_BYTES
			                                                                          : sum_arg_bytes + arg_bytes;
		}
		if (lower_name == "list_value") {
			if (!ChargeBroadcastBytes(args.size(), max_arg_bytes, total_chunk_bytes, obstacle)) {
				return false;
			}
			out_expr_bytes = MinValue<idx_t>(MAX_DEFAULT_EXPR_VECTOR_BYTES,
			                                 sizeof(list_entry_t) * STANDARD_VECTOR_SIZE + max_arg_bytes);
		} else if (lower_name == "struct_pack" || lower_name == "row") {
			out_expr_bytes = MinValue<idx_t>(MAX_DEFAULT_EXPR_VECTOR_BYTES, STANDARD_VECTOR_SIZE + sum_arg_bytes);
		} else if (lower_name == "union_value") {
			out_expr_bytes = MinValue<idx_t>(MAX_DEFAULT_EXPR_VECTOR_BYTES, STANDARD_VECTOR_SIZE + max_arg_bytes);
		} else if (lower_name == "map") {
			out_expr_bytes = MinValue<idx_t>(MAX_DEFAULT_EXPR_VECTOR_BYTES,
			                                 sizeof(list_entry_t) * STANDARD_VECTOR_SIZE + sum_arg_bytes);
		} else if (lower_name == "array_value") {
			// Charge sibling type-promotion casts plus the resulting ARRAY(T, arity) output vector once in O(N).
			const idx_t arity = MaxValue<idx_t>(args.size(), 1ULL);
			if (!ChargeBroadcastBytes(arity, max_arg_bytes, total_chunk_bytes, obstacle)) {
				return false;
			}
			const idx_t arr_bytes = max_arg_bytes > MAX_DEFAULT_EXPR_VECTOR_BYTES / arity
			                            ? MAX_DEFAULT_EXPR_VECTOR_BYTES
			                            : arity * max_arg_bytes;
			if (arr_bytes > MAX_DEFAULT_EXPR_VECTOR_BYTES / 2 ||
			    arr_bytes * 2 > MAX_DEFAULT_EXPR_VECTOR_BYTES - total_chunk_bytes) {
				obstacle = "default expression array_value dimensions exceed limit";
				return false;
			}
			total_chunk_bytes += arr_bytes * 2;
			out_expr_bytes = arr_bytes;
		} else {
			if (args.size() > 1 && !ChargeBroadcastBytes(args.size(), max_arg_bytes, total_chunk_bytes, obstacle)) {
				return false;
			}
			out_expr_bytes = MaxValue<idx_t>(max_arg_bytes, STANDARD_VECTOR_SIZE * 16ULL);
		}
		return true;
	}
	default:
		obstacle = "a default expression uses an unsupported expression class";
		return false;
	}
}

bool ValidateParsedDefaultExpression(const ParsedExpression &expr, string &obstacle, bool wire_strict) {
	idx_t total_chunk_bytes = 0;
	idx_t out_expr_bytes = 0;
	idx_t remaining_nodes = 1024;
	return ValidateParsedDefaultExpression(expr, obstacle, wire_strict, 0, total_chunk_bytes, out_expr_bytes,
	                                       remaining_nodes);
}

// Returns DuckDB's built-in extension autoload stub callback (`BindExtensionFunction`) when any unloaded
// `EXTENSION_FUNCTION_OVERLOADS` stub is present in the system catalog; returns nullptr once all such extensions
// are loaded (in which case no legitimate autoload stubs remain in the system catalog).
function_bind_expression_t FindExtensionAutoloadBindCallback(ClientContext &context) {
	static std::atomic<function_bind_expression_t> cached {nullptr};
	auto ptr = cached.load(std::memory_order_acquire);
	if (ptr) {
		return ptr;
	}
	auto entry = Catalog::GetEntry<ScalarFunctionCatalogEntry>(
	    context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(), Identifier("year")),
	    OnEntryNotFound::RETURN_NULL);
	if (entry) {
		for (const auto &fn : entry->functions.functions) {
			if (!fn->HasFunctionCallback() && fn->HasBindExpressionCallback() && fn->HasExtraFunctionInfo()) {
				ptr = fn->GetBindExpressionCallback();
				cached.store(ptr, std::memory_order_release);
				break;
			}
		}
	}
	return ptr;
}

bool ValidateDefaultExpressionsImpl(ClientContext &context, MultiFileColumnDefinition *mutable_col,
                                    const MultiFileColumnDefinition &column, bool &has_volatile, string &obstacle,
                                    bool wire_strict, idx_t &bound_chunk_bytes) {
	if (column.default_expression) {
		if (!ValidateParsedDefaultExpression(*column.default_expression, obstacle, wire_strict)) {
			return false;
		}
		const auto autoload_bind_cb = FindExtensionAutoloadBindCallback(context);
		auto binder = Binder::CreateBinder(context);
		binder->SetCanContainNulls(true);
		binder->SetCatalogLookupCallback([&](CatalogEntry &entry) {
			if (entry.type == CatalogType::TYPE_ENTRY) {
				// Built-in types are synthesized per-schema by DefaultTypeGenerator with internal == true; user
				// CREATE TYPE entries have internal == false, and connection-scoped C API custom types are aliased
				// SYSTEM_CATALOG entries without an extension_name.
				const auto &type_entry = entry.Cast<TypeCatalogEntry>();
				if (!entry.internal || (entry.ParentCatalog().IsSystemCatalog() && entry.extension_name.empty() &&
				                        type_entry.user_type.HasAlias())) {
					throw SerializationException("a default expression references a non-builtin type");
				}
				return;
			}
			if (!entry.ParentCatalog().IsSystemCatalog()) {
				// Abort immediately before BindMacro / user function expansion runs on a shadowing local entry.
				throw SerializationException("a default expression references a non-system catalog entry");
			}
			if (entry.type == CatalogType::SCALAR_FUNCTION_ENTRY) {
				if (IsSessionFunction(entry.name.GetIdentifierName())) {
					throw SerializationException("a function uses the state of the session");
				}
				const auto &scalar_entry = entry.Cast<ScalarFunctionCatalogEntry>();
				using plain_scalar_function_t = void (*)(DataChunk &, ExpressionState &, Vector &);
				for (const auto &fn : scalar_entry.functions.functions) {
					if (autoload_bind_cb && !fn->HasFunctionCallback() && fn->HasExtraFunctionInfo() &&
					    fn->GetBindExpressionCallback() == autoload_bind_cb) {
						// Ignore DuckDB's built-in extension autoload stub overloads (e.g. unloaded ICU TIMESTAMPTZ
						// stubs on year/date_part/date_trunc) while rejecting any local bind_expression UDF overload.
						continue;
					}
					if (fn->HasExtraFunctionInfo() ||
					    (fn->HasFunctionCallback() && !fn->GetFunctionCallback().target<plain_scalar_function_t>())) {
						throw SerializationException("a function is only registered in this process");
					}
				}
			}
		});
		ConstantBinder constant_binder(*binder, context, "default value");
		auto expr_copy = column.default_expression->Copy();
		LogicalType target_type = column.type;
		unique_ptr<Expression> bound;
		try {
			bound = constant_binder.Bind(expr_copy, &target_type);
		} catch (const SerializationException &ex) {
			obstacle = ErrorData(ex).RawMessage();
			return false;
		}
		const auto &props = binder->GetStatementProperties();
		if (props.always_require_rebind || !props.read_databases.empty()) {
			obstacle = "a default expression depends on session or catalog state";
			return false;
		}
		// Unconditionally validate every bound node's return type and constant values (including trivial constants and
		// CAST targets) and enforce a cumulative intermediate-chunk budget before returning or folding.
		try {
			std::function<void(const Expression &, idx_t)> validate_bound_tree = [&](const Expression &node,
			                                                                         idx_t depth) {
				if (depth > 128) {
					throw SerializationException("snapshot scan default_expression bound tree exceeds depth limit");
				}
				const auto node_class = node.GetExpressionClass();
				if (node_class != ExpressionClass::BOUND_REF && node_class != ExpressionClass::BOUND_CONSTANT &&
				    node_class != ExpressionClass::BOUND_PARAMETER && node_class != ExpressionClass::BOUND_LAMBDA) {
					ValidateWireTypeWithBudget(node.GetReturnType(), depth, bound_chunk_bytes,
					                           MAX_DEFAULT_EXPR_VECTOR_BYTES);
				} else if (node_class != ExpressionClass::BOUND_LAMBDA) {
					ValidateWireType(node.GetReturnType(), depth);
				}
				if (node_class == ExpressionClass::BOUND_CONSTANT) {
					ValidateSnapshotValue(node.Cast<BoundConstantExpression>().GetValue(), depth + 1);
				}
				ExpressionIterator::EnumerateChildren(
				    node, [&](const Expression &child) { validate_bound_tree(child, depth + 1); });
			};
			validate_bound_tree(*bound, 0);
		} catch (const SerializationException &ex) {
			obstacle = ex.what();
			return false;
		}
		if (!IsTrivialExpression(*bound)) {
			const auto expr_obstacle = FindExpressionObstacle(context, *bound);
			if (!expr_obstacle.empty()) {
				obstacle = expr_obstacle;
				return false;
			}
			if (bound->IsVolatile()) {
				has_volatile = true;
			}
		}
		if (!wire_strict) {
			// On the Coordinator, if the default expression uses scalar functions outside the strict wire allowlist,
			// pre-fold deterministic foldable expressions into ConstantExpression::FromValue so Workers never evaluate
			// arbitrary scalar functions during deserialization; reject non-foldable functions cleanly.
			string wire_obstacle;
			if (!ValidateParsedDefaultExpression(*column.default_expression, wire_obstacle, /*wire_strict=*/true)) {
				if (!mutable_col || !bound->IsFoldable()) {
					obstacle = "a default expression uses a function that cannot be pre-folded for Workers";
					return false;
				}
				try {
					const Value folded = ExpressionExecutor::EvaluateScalar(context, *bound, true);
					ValidateWireType(folded.type());
					ValidateSnapshotValue(folded);
					auto folded_expr = ConstantExpression::FromValue(folded);
					if (!ValidateParsedDefaultExpression(*folded_expr, wire_obstacle, /*wire_strict=*/true)) {
						obstacle = std::move(wire_obstacle);
						return false;
					}
					mutable_col->default_expression = std::move(folded_expr);
				} catch (const std::exception &ex) {
					obstacle = ex.what();
					return false;
				}
			}
		}
	}
	for (idx_t i = 0; i < column.children.size(); i++) {
		MultiFileColumnDefinition *child_mut = mutable_col ? &mutable_col->children[i] : nullptr;
		if (!ValidateDefaultExpressionsImpl(context, child_mut, column.children[i], has_volatile, obstacle, wire_strict,
		                                    bound_chunk_bytes)) {
			return false;
		}
	}
	return true;
}

bool ValidateAndFreezeDefaultExpressions(ClientContext &context, MultiFileColumnDefinition &column, bool &has_volatile,
                                         string &obstacle, idx_t &bound_chunk_bytes) {
	return ValidateDefaultExpressionsImpl(context, &column, column, has_volatile, obstacle, /*wire_strict=*/false,
	                                      bound_chunk_bytes);
}

bool ValidateDefaultExpressions(ClientContext &context, const MultiFileColumnDefinition &column, bool &has_volatile,
                                string &obstacle, idx_t &bound_chunk_bytes) {
	return ValidateDefaultExpressionsImpl(context, nullptr, column, has_volatile, obstacle, /*wire_strict=*/true,
	                                      bound_chunk_bytes);
}

void ValidateColumnIdentifiers(const MultiFileColumnDefinition &column, MultiFileColumnMappingMode mapping) {
	if (!column.children.empty() && !column.type.IsNested()) {
		throw SerializationException("snapshot scan non-nested column cannot have child columns");
	}
	if (mapping == MultiFileColumnMappingMode::BY_FIELD_ID) {
		if (column.identifier.IsNull() || column.identifier.type().id() != LogicalTypeId::INTEGER) {
			throw SerializationException("snapshot scan BY_FIELD_ID column requires a non-null INTEGER identifier");
		}
	} else if (!column.identifier.IsNull() && column.identifier.type().id() != LogicalTypeId::VARCHAR) {
		throw SerializationException("snapshot scan BY_NAME column identifier must be NULL or VARCHAR");
	}
	for (const auto &child : column.children) {
		ValidateColumnIdentifiers(child, mapping);
	}
}

void ValidateColumnSchema(const MultiFileColumnDefinition &column, const LogicalType &expected_type) {
	ValidateSnapshotType(column.type);
	if (column.type != expected_type) {
		throw SerializationException("snapshot scan column definition type does not match declared type");
	}
	if (column.children.empty()) {
		return;
	}
	if (!column.type.IsNested()) {
		throw SerializationException("snapshot scan non-nested column cannot have child columns");
	}
	switch (column.type.id()) {
	case LogicalTypeId::STRUCT: {
		const auto &child_types = StructType::GetChildTypes(column.type);
		if (column.children.size() != child_types.size()) {
			throw SerializationException("snapshot scan STRUCT child count mismatch");
		}
		for (idx_t i = 0; i < child_types.size(); i++) {
			ValidateColumnSchema(column.children[i], child_types[i].second);
		}
		break;
	}
	case LogicalTypeId::LIST:
		if (column.children.size() != 1) {
			throw SerializationException("snapshot scan LIST must have exactly one child");
		}
		ValidateColumnSchema(column.children[0], ListType::GetChildType(column.type));
		break;
	case LogicalTypeId::ARRAY:
		if (column.children.size() != 1) {
			throw SerializationException("snapshot scan ARRAY must have exactly one child");
		}
		ValidateColumnSchema(column.children[0], ArrayType::GetChildType(column.type));
		break;
	case LogicalTypeId::MAP:
		if (column.children.size() == 2) {
			ValidateColumnSchema(column.children[0], MapType::KeyType(column.type));
			ValidateColumnSchema(column.children[1], MapType::ValueType(column.type));
		} else if (column.children.size() == 1) {
			ValidateColumnSchema(column.children[0], ListType::GetChildType(column.type));
		} else {
			throw SerializationException("snapshot scan MAP child count mismatch");
		}
		break;
	case LogicalTypeId::UNION: {
		const auto member_count = UnionType::GetMemberCount(column.type);
		if (column.children.size() != member_count) {
			throw SerializationException("snapshot scan UNION child count mismatch");
		}
		for (idx_t i = 0; i < member_count; i++) {
			ValidateColumnSchema(column.children[i], UnionType::GetMemberType(column.type, i));
		}
		break;
	}
	default:
		throw SerializationException("snapshot scan nested column type cannot declare child definitions");
	}
}

void ValidateVirtualColumns(const virtual_column_map_t &virtual_columns) {
	for (const auto &entry : virtual_columns) {
		ValidateSnapshotType(entry.second.type);
		ValidateCanonicalVirtualColumnType(entry.first, entry.second.type, /*multi_file=*/true);
	}
}

bool HasValidColumnIndexType(const ColumnIndex &col_idx) {
	if (col_idx.IsPushdownExtract()) {
		return true;
	}
	ColumnIndex shallow = col_idx;
	shallow.GetChildIndexesMutable().clear();
	ColumnIndex expected =
	    col_idx.HasPrimaryIndex() ? ColumnIndex(col_idx.GetPrimaryIndex()) : ColumnIndex(col_idx.GetFieldName());
	if (col_idx.HasType()) {
		expected.SetType(col_idx.GetType());
	}
	return shallow == expected;
}

enum class ColumnIndexMode { GLOBAL, LOCAL_PARQUET };

void ValidateColumnIndexNode(const ColumnIndex &col_idx, const LogicalType &cur_type,
                             optional_ptr<const MultiFileColumnDefinition> col_def, ColumnIndexMode mode,
                             bool in_pushdown_extract, idx_t depth = 0) {
	if (depth > MAX_WIRE_TYPE_DEPTH) {
		throw SerializationException("snapshot scan column_id exceeds maximum nesting depth");
	}
	if (!HasValidColumnIndexType(col_idx)) {
		throw SerializationException("snapshot scan column_id has an invalid ColumnIndexType");
	}
	if (col_idx.HasType()) {
		ValidateSnapshotType(col_idx.GetType());
	}
	if (col_idx.IsPushdownExtract()) {
		if (!col_idx.HasType() || col_idx.GetChildIndexes().size() != 1) {
			throw SerializationException("snapshot scan PUSHDOWN_EXTRACT requires type info and exactly one child");
		}
		const auto &child = col_idx.GetChildIndexes()[0];
		if (child.HasPrimaryIndex()) {
			if (cur_type.id() != LogicalTypeId::STRUCT || col_idx.GetType().id() != LogicalTypeId::STRUCT) {
				throw SerializationException("snapshot scan indexed PUSHDOWN_EXTRACT requires a STRUCT column");
			}
			const auto &fields = StructType::GetChildTypes(cur_type);
			const auto &declared_fields = StructType::GetChildTypes(col_idx.GetType());
			const auto field_idx = child.GetPrimaryIndex();
			if (field_idx >= fields.size() || field_idx >= declared_fields.size()) {
				throw SerializationException("snapshot scan PUSHDOWN_EXTRACT field index is out of bounds");
			}
			optional_ptr<const MultiFileColumnDefinition> child_def;
			if (col_def && field_idx < col_def->children.size()) {
				child_def = col_def->children[field_idx];
			}
			ValidateColumnIndexNode(child, fields[field_idx].second, child_def, mode, /*in_pushdown_extract=*/true,
			                        depth + 1);
		} else {
			if (cur_type.id() != LogicalTypeId::VARIANT || col_idx.GetType().id() != LogicalTypeId::VARIANT) {
				throw SerializationException("snapshot scan named PUSHDOWN_EXTRACT requires a VARIANT column");
			}
			ValidateColumnIndexNode(child, cur_type, nullptr, mode, /*in_pushdown_extract=*/true, depth + 1);
		}
		return;
	}
	if (in_pushdown_extract) {
		if (!col_idx.HasType()) {
			throw SerializationException("snapshot scan PUSHDOWN_EXTRACT leaf lacks type information");
		}
		if (mode == ColumnIndexMode::GLOBAL && !col_idx.GetChildIndexes().empty()) {
			throw SerializationException("snapshot scan PUSHDOWN_EXTRACT leaf cannot have child column_ids");
		}
	} else if (mode == ColumnIndexMode::GLOBAL && depth == 0 && col_idx.HasType()) {
		throw SerializationException("snapshot scan FULL_READ column_id cannot carry type information");
	}
	if (col_idx.GetChildIndexes().empty()) {
		return;
	}
	unordered_set<idx_t> seen_indices;
	unordered_set<string> seen_fields;
	for (const auto &child : col_idx.GetChildIndexes()) {
		if (child.IsPushdownExtract()) {
			throw SerializationException("snapshot scan FULL_READ column_id cannot contain a PUSHDOWN_EXTRACT child");
		}
		if (child.HasPrimaryIndex()) {
			if (!seen_indices.insert(child.GetPrimaryIndex()).second) {
				throw SerializationException("snapshot scan column_id has duplicate child index");
			}
		} else if (!seen_fields.insert(child.GetFieldName()).second) {
			throw SerializationException("snapshot scan column_id has duplicate field name");
		}
		switch (cur_type.id()) {
		case LogicalTypeId::STRUCT:
		case LogicalTypeId::TUPLE: {
			const auto &fields = StructType::GetChildTypes(cur_type);
			if (!child.HasPrimaryIndex() || child.GetPrimaryIndex() >= fields.size()) {
				throw SerializationException("snapshot scan STRUCT child column_id is out of bounds");
			}
			const auto field_idx = child.GetPrimaryIndex();
			optional_ptr<const MultiFileColumnDefinition> child_def;
			if (col_def && field_idx < col_def->children.size()) {
				child_def = col_def->children[field_idx];
			}
			ValidateColumnIndexNode(child, fields[field_idx].second, child_def, mode, /*in_pushdown_extract=*/false,
			                        depth + 1);
			break;
		}
		case LogicalTypeId::LIST:
		case LogicalTypeId::ARRAY: {
			if (!child.HasPrimaryIndex() || child.GetPrimaryIndex() != 0) {
				throw SerializationException("snapshot scan LIST/ARRAY child column_id is out of bounds");
			}
			const auto &elem_type = cur_type.id() == LogicalTypeId::LIST ? ListType::GetChildType(cur_type)
			                                                             : ArrayType::GetChildType(cur_type);
			optional_ptr<const MultiFileColumnDefinition> child_def;
			if (col_def && !col_def->children.empty()) {
				child_def = col_def->children[0];
			}
			ValidateColumnIndexNode(child, elem_type, child_def, mode, /*in_pushdown_extract=*/false, depth + 1);
			break;
		}
		case LogicalTypeId::MAP: {
			if (mode == ColumnIndexMode::LOCAL_PARQUET) {
				// Parquet represents MAP as a single repeated key_value STRUCT(key, value) child.
				if (!child.HasPrimaryIndex() || child.GetPrimaryIndex() != 0) {
					throw SerializationException("snapshot scan Parquet MAP child column_id is out of bounds");
				}
				ValidateColumnIndexNode(child, ListType::GetChildType(cur_type), nullptr, mode,
				                        /*in_pushdown_extract=*/false, depth + 1);
			} else {
				if (!col_def || col_def->children.size() != 2) {
					throw SerializationException("snapshot scan MAP child column_id requires a 2-child MAP definition");
				}
				if (!child.HasPrimaryIndex() || child.GetPrimaryIndex() >= 2) {
					throw SerializationException("snapshot scan MAP child column_id is out of bounds");
				}
				const auto idx = child.GetPrimaryIndex();
				const auto &child_type = idx == 0 ? MapType::KeyType(cur_type) : MapType::ValueType(cur_type);
				ValidateColumnIndexNode(child, child_type, col_def->children[idx], mode, /*in_pushdown_extract=*/false,
				                        depth + 1);
			}
			break;
		}
		case LogicalTypeId::VARIANT:
			if (child.HasPrimaryIndex()) {
				throw SerializationException("snapshot scan VARIANT child column_id must use a field name");
			}
			ValidateColumnIndexNode(child, cur_type, nullptr, mode, /*in_pushdown_extract=*/false, depth + 1);
			break;
		default:
			throw SerializationException("snapshot scan non-nested column cannot have child column_ids");
		}
	}
}

optional_ptr<const MultiFileColumnDefinition> ResolveGlobalColumnDef(const MultiFileBindData &bind_data,
                                                                     idx_t primary) {
	if (!bind_data.reader_bind.schema.empty() && primary < bind_data.reader_bind.schema.size()) {
		return bind_data.reader_bind.schema[primary];
	}
	if (primary < bind_data.columns.size()) {
		return bind_data.columns[primary];
	}
	return nullptr;
}

void ValidateScanColumnId(const vector<LogicalType> &types, const virtual_column_map_t &virtual_columns,
                          const ColumnIndex &col_idx, optional_ptr<const MultiFileColumnDefinition> col_def = nullptr) {
	if (!col_idx.HasPrimaryIndex()) {
		throw SerializationException("snapshot scan column_id lacks a primary index");
	}
	const auto primary = col_idx.GetPrimaryIndex();
	if (col_idx.IsVirtualColumn()) {
		const auto it = virtual_columns.find(primary);
		if (it == virtual_columns.end()) {
			throw SerializationException("snapshot scan references an unknown virtual column");
		}
		if (col_idx.IsPushdownExtract() || col_idx.HasChildren()) {
			throw SerializationException("snapshot scan virtual column cannot use PUSHDOWN_EXTRACT or child indexes");
		}
		ValidateColumnIndexNode(col_idx, it->second.type, nullptr, ColumnIndexMode::GLOBAL,
		                        /*in_pushdown_extract=*/false);
		return;
	}
	if (primary >= types.size()) {
		throw SerializationException("snapshot scan column index is out of bounds");
	}
	ValidateColumnIndexNode(col_idx, types[primary], col_def, ColumnIndexMode::GLOBAL, /*in_pushdown_extract=*/false);
}

void ValidateScanColumnIds(const MultiFileBindData &bind_data, const vector<ColumnIndex> &column_ids) {
	for (const auto &col_idx : column_ids) {
		optional_ptr<const MultiFileColumnDefinition> col_def;
		if (col_idx.HasPrimaryIndex() && !col_idx.IsVirtualColumn()) {
			col_def = ResolveGlobalColumnDef(bind_data, col_idx.GetPrimaryIndex());
		}
		ValidateScanColumnId(bind_data.types, bind_data.virtual_columns, col_idx, col_def);
	}
}

LogicalType ExpectedConstantType(const vector<LogicalType> &types, const virtual_column_map_t &virtual_columns,
                                 const ColumnIndex &col_idx,
                                 optional_ptr<const MultiFileColumnDefinition> col_def = nullptr) {
	ValidateScanColumnId(types, virtual_columns, col_idx, col_def);
	const auto primary = col_idx.GetPrimaryIndex();
	if (col_idx.IsVirtualColumn()) {
		return virtual_columns.at(primary).type;
	}
	return col_idx.IsPushdownExtract() ? col_idx.GetScanType() : types[primary];
}

LogicalType ExpectedConstantType(const MultiFileBindData &bind_data, const ColumnIndex &col_idx) {
	optional_ptr<const MultiFileColumnDefinition> col_def;
	if (col_idx.HasPrimaryIndex() && !col_idx.IsVirtualColumn()) {
		col_def = ResolveGlobalColumnDef(bind_data, col_idx.GetPrimaryIndex());
	}
	return ExpectedConstantType(bind_data.types, bind_data.virtual_columns, col_idx, col_def);
}

constexpr idx_t MAX_FILTER_EXPRESSION_NODES = 65536;
// SelectivityStats::Update asserts n_vectors_to_check < VECTOR_PAUSE (10).
constexpr idx_t SELECTIVITY_VECTOR_PAUSE = 10;

void CheckFilterNodeBudget(idx_t &visited_nodes, idx_t depth) {
	if (depth > MAX_WIRE_TYPE_DEPTH || ++visited_nodes > MAX_FILTER_EXPRESSION_NODES) {
		throw SerializationException("snapshot scan table filter exceeds maximum nesting depth or size");
	}
}

void ValidateFilterExpression(ClientContext &context, const Expression &expr,
                              const std::function<void(const BoundReferenceExpression &)> &check_ref,
                              idx_t &visited_nodes, idx_t depth, bool in_select_context);

void ValidateBoundLambdaExpression(ClientContext &context, const BoundLambdaExpression &lambda,
                                   const std::function<void(const BoundReferenceExpression &)> &body_check_ref,
                                   const std::function<void(const BoundReferenceExpression &)> &capture_check_ref,
                                   idx_t &visited_nodes, idx_t depth, bool allow_column_ref_captures = false) {
	if (lambda.GetReturnType().id() != LogicalTypeId::LAMBDA || !lambda.LambdaExpr()) {
		throw SerializationException("snapshot scan lambda expression must have LAMBDA return type and a body");
	}
	ValidateFilterExpression(context, *lambda.LambdaExpr(), body_check_ref, visited_nodes, depth + 1,
	                         /*in_select_context=*/false);
	for (const auto &capture : lambda.Captures()) {
		if (!capture) {
			throw SerializationException("snapshot scan lambda capture cannot be null");
		}
		// LambdaInvokeData copies BoundLambdaExpression before BindLambdaFunction clears Captures(), so its
		// non-executed capture list may still contain un-lowered BoundColumnRefExpression entries.
		if (allow_column_ref_captures && capture->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			CheckFilterNodeBudget(visited_nodes, depth + 1);
			ValidateSnapshotType(capture->GetReturnType(), depth + 1);
			continue;
		}
		ValidateFilterExpression(context, *capture, capture_check_ref, visited_nodes, depth + 1,
		                         /*in_select_context=*/false);
	}
}

void ValidateLambdaFunctionExpression(ClientContext &context, const BoundFunctionExpression &func,
                                      const std::function<void(const BoundReferenceExpression &)> &check_ref,
                                      idx_t &visited_nodes, idx_t depth) {
	if (!func.BindInfo()) {
		throw SerializationException("snapshot scan lambda function lacks bind info");
	}
	const auto &children = func.GetChildren();
	for (const auto &child : children) {
		if (!child) {
			throw SerializationException("snapshot scan lambda function child cannot be null");
		}
	}
	auto make_ref_checker = [](const vector<LogicalType> &input_types) {
		return [&input_types](const BoundReferenceExpression &ref) {
			ValidateSnapshotType(ref.GetReturnType());
			if (ref.Index() >= input_types.size() || ref.GetReturnType() != input_types[ref.Index()]) {
				throw SerializationException("snapshot scan lambda body reference index or type mismatch");
			}
		};
	};

	const auto fn_name = StringUtil::Lower(func.Function().GetName().GetIdentifierName());
	if (const auto *list_bind = dynamic_cast<const ListLambdaBindData *>(func.BindInfo().get())) {
		ValidateSnapshotType(list_bind->return_type, depth + 1);
		const bool is_reduce = (fn_name == "list_reduce" || fn_name == "array_reduce" || fn_name == "reduce");
		const bool is_filter = (fn_name == "list_filter" || fn_name == "array_filter" || fn_name == "filter");
		const bool is_transform = (fn_name == "list_transform" || fn_name == "array_transform" ||
		                           fn_name == "list_apply" || fn_name == "array_apply" || fn_name == "apply");
		if ((!is_reduce && !is_filter && !is_transform) || list_bind->return_type != func.GetReturnType() ||
		    (!is_reduce && list_bind->has_initial) || children.empty()) {
			throw SerializationException("snapshot scan list lambda metadata is invalid");
		}
		ValidateFilterExpression(context, *children[0], check_ref, visited_nodes, depth + 1,
		                         /*in_select_context=*/false);
		const auto &list_type = children[0]->GetReturnType();
		const bool is_null_list = list_type.id() == LogicalTypeId::SQLNULL;
		if (!is_null_list && list_type.id() != LogicalTypeId::LIST) {
			throw SerializationException("snapshot scan list lambda first argument must be LIST or SQLNULL");
		}
		vector<LogicalType> tail_types;
		optional_ptr<const BoundLambdaExpression> lambda_child;
		for (idx_t i = 1; i < children.size(); i++) {
			if (i == 1 && children[i]->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
				lambda_child = children[i]->Cast<BoundLambdaExpression>();
				continue;
			}
			ValidateFilterExpression(context, *children[i], check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
			tail_types.push_back(children[i]->GetReturnType());
		}
		if (is_null_list) {
			if (list_bind->lambda_expr) {
				throw SerializationException("snapshot scan SQLNULL list lambda cannot carry lambda_expr");
			}
			if (lambda_child) {
				const auto param_count = lambda_child->ParameterCount();
				const idx_t min_params = is_reduce ? 2 : 1;
				if (param_count < min_params || param_count > min_params + 1) {
					throw SerializationException("snapshot scan SQLNULL list lambda parameter count is invalid");
				}
				vector<LogicalType> null_input_types;
				if (param_count == min_params + 1) {
					null_input_types.push_back(LogicalType::BIGINT);
				}
				null_input_types.push_back(LogicalType::SQLNULL);
				if (is_reduce) {
					null_input_types.push_back(LogicalType::SQLNULL);
				}
				for (const auto &t : tail_types) {
					null_input_types.push_back(t);
				}
				const auto null_ref_checker = [&](const BoundReferenceExpression &ref) {
					ValidateSnapshotType(ref.GetReturnType(), depth + 1);
					const bool matches_plain =
					    ref.Index() < null_input_types.size() && ref.GetReturnType() == null_input_types[ref.Index()];
					const idx_t acc_idx = param_count - 1;
					// list_reduce(NULL, ...) returns early with lambda_expr = nullptr before casting the initial value,
					// so the accumulator slot may hold any widened snapshot type while lambda_child never runs.
					const bool matches_reduce_acc = is_reduce && ref.Index() == acc_idx;
					const bool matches_reduce_init_capture = is_reduce && ref.Index() > acc_idx &&
					                                         ref.Index() - acc_idx < tail_types.size() &&
					                                         ref.GetReturnType() == tail_types[ref.Index() - acc_idx];
					if (!matches_plain && !matches_reduce_acc && !matches_reduce_init_capture) {
						throw SerializationException("snapshot scan lambda body reference index or type mismatch");
					}
				};
				ValidateBoundLambdaExpression(context, *lambda_child, null_ref_checker, check_ref, visited_nodes,
				                              depth);
			}
			return;
		}
		if (!list_bind->lambda_expr) {
			throw SerializationException("snapshot scan list lambda lacks lambda_expr");
		}
		const auto &body_ret = list_bind->lambda_expr->GetReturnType();
		const auto &func_ret = func.GetReturnType();
		if ((is_filter && (body_ret != LogicalType::BOOLEAN || func_ret != list_type)) ||
		    (is_transform && (func_ret.id() != LogicalTypeId::LIST || ListType::GetChildType(func_ret) != body_ret)) ||
		    (is_reduce &&
		     (func_ret != body_ret || (list_bind->has_initial && (tail_types.empty() || tail_types[0] != body_ret))))) {
			throw SerializationException("snapshot scan list lambda return or initial type mismatch");
		}
		vector<LogicalType> input_types;
		if (list_bind->has_index) {
			input_types.push_back(LogicalType::BIGINT);
		}
		input_types.push_back(ListType::GetChildType(list_type));
		if (is_reduce) {
			input_types.push_back(body_ret);
			for (idx_t i = list_bind->has_initial ? 1 : 0; i < tail_types.size(); i++) {
				input_types.push_back(tail_types[i]);
			}
		} else {
			for (const auto &t : tail_types) {
				input_types.push_back(t);
			}
		}
		const auto lambda_check_ref = make_ref_checker(input_types);
		ValidateFilterExpression(context, *list_bind->lambda_expr, lambda_check_ref, visited_nodes, depth + 1,
		                         /*in_select_context=*/false);
		if (lambda_child) {
			ValidateBoundLambdaExpression(context, *lambda_child, lambda_check_ref, check_ref, visited_nodes, depth);
		}
		return;
	}

	const auto *lambda_data = dynamic_cast<const LambdaFunctionData *>(func.BindInfo().get());
	if (fn_name != "invoke" || !lambda_data || !func.Function().HasSerializationCallbacks()) {
		throw SerializationException("snapshot scan unsupported lambda function");
	}
	// Recover LambdaInvokeData::lambda_expr via its serialize callback instead of RecoverLambdaChild() (which calls
	// BoundLambdaExpression::Copy() and dereferences null captures or null child expressions before validation).
	MemoryStream stream;
	StrictFunctionSerialization write_strict;
	BinarySerializer serializer(stream);
	serializer.GetSerializationData().Set<ClientContext &>(context);
	serializer.GetSerializationData().SetCustom(write_strict);
	serializer.Begin();
	func.Function().GetSerializeCallback()(serializer, func.BindInfo(), func.Function());
	serializer.End();
	stream.Rewind();

	bound_parameter_map_t parameters;
	StrictFunctionSerialization read_strict;
	BinaryDeserializer deserializer(stream);
	Deserializer::LimitsGuard limits(deserializer, PhysicalPlanCodec::MAX_NESTING_LEVEL);
	deserializer.Set<ClientContext &>(context);
	deserializer.Set<bound_parameter_map_t &>(parameters);
	deserializer.GetSerializationData().SetCustom(read_strict);
	deserializer.Begin();
	auto recovered = deserializer.ReadPropertyWithExplicitDefault<unique_ptr<Expression>>(101, "lambda_expr",
	                                                                                      unique_ptr<Expression>());
	deserializer.End();
	if (!recovered || recovered->GetExpressionClass() != ExpressionClass::BOUND_LAMBDA) {
		throw SerializationException("snapshot scan invoke lambda lacks bound lambda expression");
	}
	const auto &invoke_lambda = recovered->Cast<BoundLambdaExpression>();
	const auto param_count = invoke_lambda.ParameterCount();
	if (children.empty() || param_count >= children.size() || !invoke_lambda.LambdaExpr() ||
	    invoke_lambda.LambdaExpr()->GetReturnType() != func.GetReturnType()) {
		throw SerializationException("snapshot scan invoke lambda metadata is invalid");
	}
	for (idx_t i = 1; i < children.size(); i++) {
		ValidateFilterExpression(context, *children[i], check_ref, visited_nodes, depth + 1,
		                         /*in_select_context=*/false);
	}
	vector<LogicalType> input_types;
	input_types.reserve(children.size() - 1);
	for (idx_t i = 0; i < param_count; i++) {
		input_types.push_back(children[param_count - i]->GetReturnType());
	}
	for (idx_t i = param_count + 1; i < children.size(); i++) {
		input_types.push_back(children[i]->GetReturnType());
	}
	const auto lambda_check_ref = make_ref_checker(input_types);
	ValidateBoundLambdaExpression(context, invoke_lambda, lambda_check_ref, check_ref, visited_nodes, depth,
	                              /*allow_column_ref_captures=*/true);
	if (children[0]->GetExpressionClass() == ExpressionClass::BOUND_LAMBDA) {
		ValidateBoundLambdaExpression(context, children[0]->Cast<BoundLambdaExpression>(), lambda_check_ref, check_ref,
		                              visited_nodes, depth, /*allow_column_ref_captures=*/true);
	} else {
		ValidateFilterExpression(context, *children[0], check_ref, visited_nodes, depth + 1,
		                         /*in_select_context=*/false);
	}
}

void ValidateFilterExpression(ClientContext &context, const Expression &expr,
                              const std::function<void(const BoundReferenceExpression &)> &check_ref,
                              idx_t &visited_nodes, idx_t depth, bool in_select_context) {
	CheckFilterNodeBudget(visited_nodes, depth);
	ValidateSnapshotType(expr.GetReturnType(), depth);
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_REF:
		check_ref(expr.Cast<BoundReferenceExpression>());
		return;
	case ExpressionClass::BOUND_CONSTANT:
		ValidateSnapshotValue(expr.Cast<BoundConstantExpression>().GetValue(), depth + 1);
		return;
	case ExpressionClass::BOUND_PARAMETER: {
		const auto &param = expr.Cast<BoundParameterExpression>();
		if (!param.ParameterData() || param.ParameterData()->return_type != param.GetReturnType() ||
		    param.ParameterData()->GetValue().type() != param.GetReturnType()) {
			throw SerializationException("snapshot scan filter parameter data is missing or has mismatched type");
		}
		ValidateSnapshotValue(param.ParameterData()->GetValue(), depth + 1);
		return;
	}
	case ExpressionClass::BOUND_CASE: {
		const auto &case_expr = expr.Cast<BoundCaseExpression>();
		if (case_expr.CaseChecks().empty() || !case_expr.ElseExpression()) {
			throw SerializationException("snapshot scan filter CASE expression requires checks and an else branch");
		}
		if (case_expr.ElseExpression()->GetReturnType() != case_expr.GetReturnType()) {
			throw SerializationException("snapshot scan filter CASE else branch return type mismatch");
		}
		for (const auto &check : case_expr.CaseChecks()) {
			if (!check.when_expr || !check.then_expr) {
				throw SerializationException("snapshot scan filter contains a null child expression");
			}
			if (check.when_expr->GetReturnType() != LogicalType::BOOLEAN ||
			    check.then_expr->GetReturnType() != case_expr.GetReturnType()) {
				throw SerializationException("snapshot scan filter CASE branch return type mismatch");
			}
			ValidateFilterExpression(context, *check.when_expr, check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
			ValidateFilterExpression(context, *check.then_expr, check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
		}
		ValidateFilterExpression(context, *case_expr.ElseExpression(), check_ref, visited_nodes, depth + 1,
		                         /*in_select_context=*/false);
		return;
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		const auto &conj = expr.Cast<BoundConjunctionExpression>();
		if ((conj.GetExpressionType() != ExpressionType::CONJUNCTION_AND &&
		     conj.GetExpressionType() != ExpressionType::CONJUNCTION_OR) ||
		    conj.GetReturnType() != LogicalType::BOOLEAN) {
			throw SerializationException("snapshot scan filter conjunction has invalid type or return type");
		}
		if (conj.GetChildren().size() < 2) {
			throw SerializationException("snapshot scan filter conjunction requires at least two children");
		}
		for (const auto &child : conj.GetChildren()) {
			if (!child) {
				throw SerializationException("snapshot scan filter contains a null child expression");
			}
			if (child->GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan filter conjunction child must return BOOLEAN");
			}
			ValidateFilterExpression(context, *child, check_ref, visited_nodes, depth + 1, in_select_context);
		}
		return;
	}
	case ExpressionClass::BOUND_OPERATOR: {
		const auto &op = expr.Cast<BoundOperatorExpression>();
		const auto &children = op.GetChildren();
		if (children.empty()) {
			throw SerializationException("snapshot scan filter operator cannot be empty");
		}
		for (const auto &child : children) {
			if (!child) {
				throw SerializationException("snapshot scan filter contains a null child expression");
			}
		}
		switch (op.GetExpressionType()) {
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
			if (children.size() != 1 || op.GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan filter null-check operator has invalid arity or return");
			}
			break;
		case ExpressionType::OPERATOR_NOT:
			if (children.size() != 1 || children[0]->GetReturnType() != LogicalType::BOOLEAN ||
			    op.GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan filter NOT operator requires one BOOLEAN child and result");
			}
			break;
		case ExpressionType::OPERATOR_COALESCE:
			for (const auto &child : children) {
				if (child->GetReturnType() != op.GetReturnType()) {
					throw SerializationException("snapshot scan filter COALESCE child return type mismatch");
				}
			}
			break;
		case ExpressionType::OPERATOR_TRY:
			if (children.size() != 1 || children[0]->GetReturnType() != op.GetReturnType()) {
				throw SerializationException("snapshot scan filter TRY operator requires one matching child");
			}
			break;
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			if (children.size() < 2 || op.GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan filter IN operator has invalid arity or return type");
			}
			for (idx_t i = 1; i < children.size(); i++) {
				if (children[i]->GetReturnType() != children[0]->GetReturnType()) {
					throw SerializationException("snapshot scan filter IN operator child return type mismatch");
				}
			}
			break;
		default:
			throw SerializationException("snapshot scan filter contains an unsupported operator expression");
		}
		for (const auto &child : children) {
			ValidateFilterExpression(context, *child, check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
		}
		return;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		const auto &func = expr.Cast<BoundFunctionExpression>();
		const auto &func_name = func.Function().GetName();
		if (func_name == OptionalFilterScalarFun::NAME || func_name == SelectivityOptionalFilterScalarFun::NAME) {
			const auto &children = func.GetChildren();
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan optional filter has invalid arity or return type");
			}
			if (func_name == SelectivityOptionalFilterScalarFun::NAME && !in_select_context) {
				throw SerializationException("snapshot scan selectivity optional filter requires a selection context");
			}
			// ExpressionFilter::EvaluateWithConstant unwraps optional filters by discarding children[0] and feeding
			// the scan column constant directly to child_filter_expr, so children[0] must be
			// BoundReferenceExpression(0).
			if (children[0]->GetExpressionClass() != ExpressionClass::BOUND_REF ||
			    children[0]->Cast<BoundReferenceExpression>().Index() != 0) {
				throw SerializationException("snapshot scan optional filter input must be BoundReferenceExpression(0)");
			}
			ValidateFilterExpression(context, *children[0], check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
			optional_ptr<const Expression> optional_child;
			if (func_name == SelectivityOptionalFilterScalarFun::NAME) {
				const auto *sel_data =
				    dynamic_cast<const SelectivityOptionalFilterFunctionData *>(func.BindInfo().get());
				if (!sel_data || sel_data->n_vectors_to_check >= SELECTIVITY_VECTOR_PAUSE) {
					throw SerializationException("snapshot scan selectivity optional filter metadata is invalid");
				}
				optional_child = sel_data->child_filter_expr.get();
			} else {
				const auto *opt_data = dynamic_cast<const OptionalFilterFunctionData *>(func.BindInfo().get());
				if (!opt_data) {
					throw SerializationException("snapshot scan optional filter metadata is invalid");
				}
				optional_child = opt_data->child_filter_expr.get();
			}
			if (optional_child) {
				if (optional_child->GetReturnType() != LogicalType::BOOLEAN) {
					throw SerializationException("snapshot scan optional filter child must return BOOLEAN");
				}
				const auto &input_type = children[0]->GetReturnType();
				const auto optional_check_ref = [&](const BoundReferenceExpression &ref) {
					ValidateSnapshotType(ref.GetReturnType(), depth + 1);
					if (ref.Index() != 0 || ref.GetReturnType() != input_type) {
						throw SerializationException("snapshot scan optional filter reference index or type mismatch");
					}
				};
				// EvaluateWithConstant unwraps OptionalFilter in place, so optional_child inherits in_select_context.
				ValidateFilterExpression(context, *optional_child, optional_check_ref, visited_nodes, depth + 1,
				                         in_select_context);
			}
			return;
		}
		if (func_name == DynamicFilterScalarFun::NAME) {
			const auto &children = func.GetChildren();
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan dynamic filter has invalid arity or return type");
			}
			if (!in_select_context) {
				throw SerializationException("snapshot scan dynamic filter requires a selection context");
			}
			ValidateFilterExpression(context, *children[0], check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
			const auto *dyn_data = dynamic_cast<const DynamicFilterFunctionData *>(func.BindInfo().get());
			if (!dyn_data) {
				throw SerializationException("snapshot scan dynamic filter metadata is invalid");
			}
			if (dyn_data->filter_data) {
				ValidateDynamicFilterData(*dyn_data->filter_data, children[0]->GetReturnType(), depth + 1);
			}
			return;
		}
		if (func_name == BloomFilterScalarFun::NAME || func_name == PrefixRangeScalarFun::NAME) {
			const auto &children = func.GetChildren();
			if (children.size() != 1 || !children[0] || func.GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan runtime filter has invalid arity or return type");
			}
			if (!in_select_context) {
				throw SerializationException("snapshot scan runtime filter requires a selection context");
			}
			ValidateFilterExpression(context, *children[0], check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
			if (func_name == BloomFilterScalarFun::NAME) {
				const auto *bf_data = dynamic_cast<const BloomFilterFunctionData *>(func.BindInfo().get());
				if (!bf_data || bf_data->n_vectors_to_check >= SELECTIVITY_VECTOR_PAUSE) {
					throw SerializationException("snapshot scan bloom filter metadata is invalid");
				}
				ValidateSnapshotType(bf_data->key_type, depth + 1);
			} else {
				const auto *prf_data = dynamic_cast<const PrefixRangeFunctionData *>(func.BindInfo().get());
				if (!prf_data || prf_data->n_vectors_to_check >= SELECTIVITY_VECTOR_PAUSE) {
					throw SerializationException("snapshot scan prefix range filter metadata is invalid");
				}
				ValidateSnapshotType(prf_data->key_type, depth + 1);
			}
			return;
		}
		if (func.Function().HasBindLambdaCallback()) {
			ValidateLambdaFunctionExpression(context, func, check_ref, visited_nodes, depth);
			return;
		}
		for (const auto &child : func.GetChildren()) {
			if (!child) {
				throw SerializationException("snapshot scan filter contains a null child expression");
			}
			ValidateFilterExpression(context, *child, check_ref, visited_nodes, depth + 1,
			                         /*in_select_context=*/false);
		}
		return;
	}
	default:
		throw SerializationException("snapshot scan filter contains an unsupported expression class");
	}
}

void ValidateFilterExpression(ClientContext &context, const Expression &expr,
                              const std::function<void(const BoundReferenceExpression &)> &check_ref,
                              bool in_select_context) {
	idx_t visited_nodes = 0;
	ValidateFilterExpression(context, expr, check_ref, visited_nodes, 0, in_select_context);
}

void ValidateLocalColumnIndexes(ClientContext &context, const BaseFileReader &reader,
                                const vector<ColumnIndex> &global_column_ids,
                                const vector<unique_ptr<Expression>> &expressions) {
	const auto &local_columns = reader.GetColumns();
	for (const auto &local_id : reader.column_indexes) {
		if (!local_id.HasPrimaryIndex() || local_id.GetPrimaryIndex() >= local_columns.size()) {
			throw SerializationException("snapshot scan emitted out-of-bounds local column index");
		}
		ValidateColumnIndexNode(local_id, local_columns[local_id.GetPrimaryIndex()].type, nullptr,
		                        ColumnIndexMode::LOCAL_PARQUET, /*in_pushdown_extract=*/false);
	}
	for (idx_t i = 0; i < global_column_ids.size() && i < expressions.size(); i++) {
		const auto &gid = global_column_ids[i];
		if (!gid.IsPushdownExtract() || !gid.GetChildIndexes()[0].HasPrimaryIndex() || !expressions[i]) {
			continue;
		}
		ValidateFilterExpression(
		    context, *expressions[i],
		    [&](const BoundReferenceExpression &ref) {
			    if (ref.Index() >= reader.column_indexes.size()) {
				    throw SerializationException("snapshot scan expression reference is out of bounds");
			    }
			    const auto &local_id = reader.column_indexes[ref.Index()];
			    if (local_id.IsPushdownExtract() &&
			        local_columns[local_id.GetPrimaryIndex()].type.id() != LogicalTypeId::STRUCT) {
				    throw SerializationException("snapshot scan STRUCT PUSHDOWN_EXTRACT requires a STRUCT file column");
			    }
		    },
		    /*in_select_context=*/false);
	}
}

void ValidateSingleColumnTableFilter(ClientContext &context, const TableFilter &filter,
                                     const LogicalType &expected_type) {
	if (filter.filter_type != TableFilterType::EXPRESSION_FILTER) {
		throw SerializationException("snapshot scan table filter must be an ExpressionFilter");
	}
	const auto &expr_filter = filter.Cast<ExpressionFilter>();
	if (!expr_filter.expr || expr_filter.expr->GetReturnType() != LogicalType::BOOLEAN) {
		throw SerializationException("snapshot scan table filter expression must return BOOLEAN");
	}
	ValidateFilterExpression(
	    context, *expr_filter.expr,
	    [&](const BoundReferenceExpression &ref) {
		    ValidateSnapshotType(ref.GetReturnType());
		    if (ref.Index() != 0 || ref.GetReturnType() != expected_type) {
			    throw SerializationException("snapshot scan table filter column reference type or index mismatch");
		    }
	    },
	    /*in_select_context=*/true);
}

// Applies frozen positional deletes to a single file. Read-only after construction so row groups can scan in parallel.
class SnapshotDeleteFilter : public DeleteFilter {
public:
	explicit SnapshotDeleteFilter(vector<idx_t> deleted_rows_p) : deleted_rows(std::move(deleted_rows_p)) {
	}

	idx_t Filter(row_t start_row_index, idx_t count, SelectionVector &result_sel) override {
		const idx_t start = start_row_index < 0 ? 0 : NumericCast<idx_t>(start_row_index);
		auto it = std::lower_bound(deleted_rows.begin(), deleted_rows.end(), start);
		if (it == deleted_rows.end() || *it >= start + count) {
			result_sel.Initialize(nullptr);
			return count;
		}
		result_sel.Initialize(count);
		idx_t selected = 0;
		for (idx_t offset = 0; offset < count; offset++) {
			const idx_t row = start + offset;
			if (it != deleted_rows.end() && *it == row) {
				++it;
				continue;
			}
			result_sel.set_index(selected++, offset);
		}
		return selected;
	}

private:
	const vector<idx_t> deleted_rows;
};

// Probes any DeleteFilter implementation over [0, row_count) to produce sorted deleted row offsets up to `max_deleted`.
bool ExtractDeletedRows(DeleteFilter &filter, idx_t row_count, idx_t max_deleted, vector<idx_t> &deleted) {
	SelectionVector sel(STANDARD_VECTOR_SIZE);
	std::array<uint8_t, STANDARD_VECTOR_SIZE> present;
	for (idx_t start = 0; start < row_count; start += STANDARD_VECTOR_SIZE) {
		const idx_t batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, row_count - start);
		if (!sel.data()) {
			sel.Initialize(STANDARD_VECTOR_SIZE);
		}
		const idx_t kept = filter.Filter(NumericCast<row_t>(start), batch, sel);
		if (kept == batch) {
			continue;
		}
		std::fill_n(present.data(), batch, uint8_t(0));
		for (idx_t i = 0; i < kept; i++) {
			const auto idx = sel.get_index(i);
			if (idx < batch) {
				present[idx] = 1;
			}
		}
		for (idx_t offset = 0; offset < batch; offset++) {
			if (!present[offset]) {
				if (deleted.size() >= max_deleted) {
					return false;
				}
				deleted.push_back(start + offset);
			}
		}
	}
	return true;
}

// In-memory BaseFileReader used on the Coordinator to compute the reference base MultiFileReader::CreateMapping output
// without re-opening the file, catching custom per-file filters or column/virtual-column expression overrides.
class ReferenceMappingFileReader : public BaseFileReader {
public:
	ReferenceMappingFileReader(OpenFileInfo file_p, vector<MultiFileColumnDefinition> columns_p, bool use_cast_map_p)
	    : BaseFileReader(std::move(file_p)), use_cast_map(use_cast_map_p) {
		columns = std::move(columns_p);
		column_name_index.Build(columns);
	}

	bool UseCastMap() const override {
		return use_cast_map;
	}
	void AddVirtualColumn(column_t virtual_column_id) override {
		virtual_columns[columns.size() - 1] = virtual_column_id;
	}
	bool TryInitializeScan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &) override {
		return false;
	}
	AsyncResult Scan(ClientContext &, GlobalTableFunctionState &, LocalTableFunctionState &, DataChunk &) override {
		return SourceResultType::FINISHED;
	}
	string GetReaderType() const override {
		return "parquet";
	}

	unordered_map<column_t, column_t> virtual_columns;

private:
	bool use_cast_map;
};

bool TableFilterSetsMatch(TableFilterSet *actual, TableFilterSet *expected) {
	const bool actual_empty = !actual || (!actual->HasFilters() && !actual->HasMultiColumnFilters());
	const bool expected_empty = !expected || (!expected->HasFilters() && !expected->HasMultiColumnFilters());
	if (actual_empty && expected_empty) {
		return true;
	}
	if (actual_empty != expected_empty) {
		return false;
	}
	return actual->Equals(*expected);
}

bool ValidateFileExpression(ClientContext &context, const Expression &expr, bool &has_volatile, string &obstacle) {
	if (IsTrivialExpression(expr)) {
		return true;
	}
	const auto expr_obstacle = FindExpressionObstacle(context, expr);
	if (!expr_obstacle.empty()) {
		obstacle = expr_obstacle;
		return false;
	}
	if (expr.IsVolatile()) {
		has_volatile = true;
	}
	return true;
}

bool VerifyMatchesReferenceMapping(ClientContext &context, const PhysicalTableScan &scan,
                                   const MultiFileBindData &bind_data,
                                   const vector<MultiFileColumnDefinition> &global_columns,
                                   MultiFileGlobalState &temp_gstate, const TableFunctionFileReader &file_reader,
                                   const MultiFileReaderData &actual_data,
                                   const vector<MultiFileColumnDefinition> &orig_columns, bool use_cast_map,
                                   idx_t file_idx, const SnapshotFileEntry &snapshot_entry, string &obstacle) {
	MultiFileReaderData ref_data(file_reader.file);
	auto ref_reader = make_shared_ptr<ReferenceMappingFileReader>(file_reader.file, orig_columns, use_cast_map);
	ref_reader->file_list_idx = file_idx;
	ref_data.reader = ref_reader;
	for (const auto &constant : snapshot_entry.constant_columns) {
		ref_data.constant_map.Add(MultiFileGlobalIndex(constant.first), constant.second);
	}
	auto column_ids = scan.column_ids;
	const auto &file_row_number_idx = bind_data.reader_bind.file_row_number_idx;
	if (file_row_number_idx.IsValid()) {
		for (auto &column_id : column_ids) {
			if (column_id.GetPrimaryIndex() == file_row_number_idx.GetIndex()) {
				column_id = ColumnIndex(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER);
			}
		}
	}
	MultiFileReader base_reader;
	ReaderInitializeType ref_init;
	try {
		ref_init = base_reader.CreateMapping(context, ref_data, global_columns, column_ids, scan.table_filters.get(),
		                                     temp_gstate.file_list, bind_data.reader_bind, bind_data.virtual_columns);
	} catch (const std::exception &) {
		obstacle = "lakehouse scan uses custom column mapping";
		return false;
	}
	if (ref_init != ReaderInitializeType::INITIALIZED) {
		obstacle = "lakehouse scan uses custom per-file filtering";
		return false;
	}
	if (!TableFilterSetsMatch(actual_data.reader->filters.get(), ref_data.reader->filters.get())) {
		obstacle = "lakehouse scan attaches custom per-file filters";
		return false;
	}
	if (actual_data.expressions.size() != ref_data.expressions.size()) {
		obstacle = "lakehouse scan produces custom per-file column expressions";
		return false;
	}
	for (idx_t i = 0; i < actual_data.expressions.size(); i++) {
		if (!actual_data.expressions[i] || !ref_data.expressions[i] ||
		    !actual_data.expressions[i]->Equals(*ref_data.expressions[i])) {
			obstacle = "lakehouse scan produces custom per-file column expressions";
			return false;
		}
	}
	if (actual_data.reader->expression_map.size() != ref_data.reader->expression_map.size()) {
		obstacle = "lakehouse scan produces custom per-file filter expressions";
		return false;
	}
	for (const auto &kv : actual_data.reader->expression_map) {
		const auto it = ref_data.reader->expression_map.find(kv.first);
		if (it == ref_data.reader->expression_map.end() || !kv.second.expression || !it->second.expression ||
		    !kv.second.expression->Equals(*it->second.expression) ||
		    kv.second.column_indexes != it->second.column_indexes) {
			obstacle = "lakehouse scan produces custom per-file filter expressions";
			return false;
		}
	}
	if (actual_data.reader->column_indexes != ref_data.reader->column_indexes ||
	    file_reader.virtual_columns != ref_reader->virtual_columns ||
	    actual_data.reader->cast_map != ref_data.reader->cast_map) {
		obstacle = "lakehouse scan overrides column or virtual column binding";
		return false;
	}
	try {
		ValidateLocalColumnIndexes(context, *ref_data.reader, column_ids, ref_data.expressions);
	} catch (const SerializationException &ex) {
		obstacle = ErrorData(ex).RawMessage();
		return false;
	}
	return true;
}

// Identifies one file or row-group slice inside a Worker's snapshot scan.
struct SnapshotFileKey {
	string path;
	bool has_row_groups = false;
	idx_t rg_start = 0;
	idx_t rg_end = 0;

	bool operator==(const SnapshotFileKey &other) const {
		return has_row_groups == other.has_row_groups && rg_start == other.rg_start && rg_end == other.rg_end &&
		       path == other.path;
	}
};

struct SnapshotFileKeyHash {
	size_t operator()(const SnapshotFileKey &key) const {
		uint64_t h = Hash(key.path.data(), key.path.size());
		h = CombineHash(h, Hash(key.has_row_groups));
		h = CombineHash(h, Hash(key.rg_start));
		h = CombineHash(h, Hash(key.rg_end));
		return NumericCast<size_t>(h);
	}
};

SnapshotFileKey MakeSnapshotFileKey(const OpenFileInfo &file) {
	const auto rg = file.GetRowGroups();
	if (rg) {
		return SnapshotFileKey {file.path, true, rg->start, rg->end};
	}
	return SnapshotFileKey {file.path, false, 0, 0};
}

// Replays per-file positional deletes and constant column overrides on Workers without a catalog connection.
class SnapshotMultiFileReader : public MultiFileReader {
public:
	SnapshotMultiFileReader(vector<SnapshotFileEntry> entries_p, virtual_column_map_t virtual_columns_p)
	    : entries(std::move(entries_p)), virtual_columns(std::move(virtual_columns_p)) {
		function_name = SNAPSHOT_SCAN_NAME;
		entry_lookup.reserve(entries.size());
		for (idx_t i = 0; i < entries.size(); i++) {
			entry_lookup.emplace(MakeSnapshotFileKey(entries[i].file), i);
		}
	}

	void SetVirtualColumns(virtual_column_map_t virtual_columns_p) {
		virtual_columns = std::move(virtual_columns_p);
	}

	const vector<SnapshotFileEntry> &Entries() const {
		return entries;
	}

	unique_ptr<MultiFileReader> Copy() const override {
		return make_uniq<SnapshotMultiFileReader>(entries, virtual_columns);
	}

	unique_ptr<MultiFileList> DynamicFilterPushdown(const MultiFileList &files,
	                                                MultiFileDynamicPushdownInfo &pushdown_info) override {
		// Prune strictly using frozen per-file `constant_columns` rather than `file.path` / Hive path parsing so
		// logical filenames or catalog partition overrides are never mis-pruned.
		const auto all_files = files.GetAllFiles();
		vector<OpenFileInfo> surviving;
		surviving.reserve(all_files.size());
		bool pruned = false;
		for (const auto &file : all_files) {
			bool skip = false;
			const auto it = entry_lookup.find(MakeSnapshotFileKey(file));
			if (it != entry_lookup.end()) {
				const auto &entry = entries[it->second];
				for (auto &filter_entry : pushdown_info.filters) {
					if (!filter_entry.GetIndex().IsValid()) {
						throw SerializationException("snapshot scan table filter column position is out of bounds");
					}
					const auto pos = filter_entry.GetIndex().GetIndex();
					for (const auto &constant : entry.constant_columns) {
						if (constant.first != pos) {
							continue;
						}
						if (pos >= pushdown_info.column_indexes.size()) {
							throw SerializationException("snapshot scan constant column position is out of bounds");
						}
						const auto &col_idx = pushdown_info.column_indexes[pos];
						const auto expected =
						    ExpectedConstantType(pushdown_info.column_types, virtual_columns, col_idx);
						ValidateSnapshotValue(constant.second);
						if (constant.second.type() != expected) {
							throw SerializationException(
							    "snapshot scan constant column type does not match target column");
						}
						ValidateSingleColumnTableFilter(pushdown_info.context, filter_entry.Filter(), expected);
						if (!EvaluateTableFilterAgainstConstant(pushdown_info.context, filter_entry.Filter(),
						                                        constant.second)) {
							skip = true;
						}
						break;
					}
					if (skip) {
						break;
					}
				}
			}
			if (skip) {
				pruned = true;
			} else {
				surviving.push_back(file);
			}
		}
		return pruned ? make_uniq<SimpleMultiFileList>(std::move(surviving)) : nullptr;
	}

	ReaderInitializeType InitializeReader(MultiFileReaderData &reader_data, const MultiFileBindData &bind_data,
	                                      const vector<MultiFileColumnDefinition> &global_columns,
	                                      const vector<ColumnIndex> &global_column_ids,
	                                      optional_ptr<TableFilterSet> table_filters, ClientContext &context,
	                                      MultiFileGlobalState &gstate) override {
		ValidateScanColumnIds(bind_data, global_column_ids);
		if (const auto entry = FindEntry(*reader_data.reader)) {
			for (const auto &constant : entry->constant_columns) {
				if (constant.first >= global_column_ids.size()) {
					throw SerializationException("snapshot scan constant column position is out of bounds");
				}
				ValidateSnapshotValue(constant.second);
				const auto expected_type = ExpectedConstantType(bind_data, global_column_ids[constant.first]);
				if (constant.second.type() != expected_type) {
					throw SerializationException("snapshot scan constant column type does not match target column");
				}
			}
			if (!entry->deleted_rows.empty()) {
				reader_data.reader->deletion_filter = make_uniq<SnapshotDeleteFilter>(entry->deleted_rows);
			}
		}
		const auto init_result = MultiFileReader::InitializeReader(reader_data, bind_data, global_columns,
		                                                           global_column_ids, table_filters, context, gstate);
		if (init_result == ReaderInitializeType::SKIP_READING_FILE) {
			return init_result;
		}
		ValidateLocalColumnIndexes(context, *reader_data.reader, global_column_ids, reader_data.expressions);
		return init_result;
	}

	void FinalizeBind(MultiFileReaderData &reader_data, const MultiFileOptions &, const MultiFileReaderBindData &,
	                  const vector<MultiFileColumnDefinition> &, const vector<ColumnIndex> &global_column_ids,
	                  ClientContext &, optional_ptr<MultiFileReaderGlobalState>) override {
		// Replay only the per-file constants frozen from the source reader's FinalizeBind on the Coordinator; calling
		// base MultiFileReader::FinalizeBind would inject by-name NULLs under union_by_name + BY_FIELD_ID renames.
		if (const auto entry = FindEntry(*reader_data.reader)) {
			for (const auto &constant : entry->constant_columns) {
				if (constant.first < global_column_ids.size()) {
					reader_data.constant_map.Add(MultiFileGlobalIndex(constant.first), constant.second);
				}
			}
		}
	}

private:
	// Keyed by resolved file path and optional row-group range rather than `file_list_idx` because
	// DynamicFilterPushdown prunes and renumbers `SimpleMultiFileList` entries from 0 at runtime on Workers, and
	// unordered Rendezvous assignment may place disjoint row-group slices of the same file on one Worker.
	optional_ptr<const SnapshotFileEntry> FindEntry(const BaseFileReader &reader) const {
		const auto it = entry_lookup.find(MakeSnapshotFileKey(reader.file));
		if (it != entry_lookup.end()) {
			return entries[it->second];
		}
		return nullptr;
	}

	vector<SnapshotFileEntry> entries;
	virtual_column_map_t virtual_columns;
	unordered_map<SnapshotFileKey, idx_t, SnapshotFileKeyHash> entry_lookup;
};

unique_ptr<FunctionData> BindSnapshotScan(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                          vector<Identifier> &) {
	throw BinderException("this function is part of distributed plans and cannot be called");
}

void SerializeSnapshotScan(Serializer &serializer, const optional_ptr<FunctionData> bind_data_p,
                           const BoundTableFunction &) {
	const auto &bind_data = bind_data_p->Cast<MultiFileBindData>();
	const auto &snapshot_reader = bind_data.multi_file_reader->Cast<SnapshotMultiFileReader>();
	const auto &entries = snapshot_reader.Entries();
	serializer.WriteList(100, "entries", entries.size(), [&](Serializer::List &list, idx_t i) {
		const auto &entry = entries[i];
		list.WriteObject([&](Serializer &object) {
			object.WriteProperty(100, "file", entry.file.ToValue());
			const auto rg = entry.file.GetRowGroups();
			object.WriteProperty(101, "file_index", entry.file.GetFileIndex());
			object.WriteProperty(102, "has_row_groups", rg.has_value());
			if (rg) {
				object.WriteProperty(103, "start", rg->start);
				object.WriteProperty(104, "end", rg->end);
			}
			object.WriteList(105, "deleted_rows", entry.deleted_rows.size(),
			                 [&](Serializer::List &rows, idx_t r) { rows.WriteElement(entry.deleted_rows[r]); });
			object.WriteList(106, "constant_columns", entry.constant_columns.size(),
			                 [&](Serializer::List &constants, idx_t c) {
				                 constants.WriteObject([&](Serializer &constant_obj) {
					                 constant_obj.WriteProperty(100, "column_idx", entry.constant_columns[c].first);
					                 constant_obj.WriteProperty(101, "value", entry.constant_columns[c].second);
				                 });
			                 });
		});
	});
	serializer.WriteProperty(101, "file_options", bind_data.file_options);
	serializer.WriteProperty(102, "reader_bind", bind_data.reader_bind);
	serializer.WriteProperty(103, "schema", bind_data.reader_bind.schema);
	serializer.WriteProperty(104, "mapping", bind_data.reader_bind.mapping);
	serializer.WriteProperty(105, "columns", bind_data.columns);
	serializer.WriteProperty(106, "types", bind_data.types);
	serializer.WriteProperty(107, "names", bind_data.names);
	serializer.WriteProperty(108, "virtual_columns", bind_data.virtual_columns);
	serializer.WriteProperty(109, "table_columns", bind_data.table_columns);

	const auto &data = bind_data.bind_data->Cast<TableFunctionMultiFileData>();
	serializer.WriteProperty(110, "named_parameters", data.options.named_parameters);
	serializer.WriteProperty(111, "multi_file_scan", data.options.multi_file_scan);
}

struct DefaultExprBudget : public SerializationData::CustomData {
	idx_t remaining = 1024;
	idx_t depth = 0;

	static std::string GetType() {
		return "duckskein_default_expr_budget";
	}
};

struct CheckedDefaultExpr {
	unique_ptr<ParsedExpression> expr;

	static unique_ptr<CheckedDefaultExpr> Deserialize(Deserializer &deserializer);
};

struct CheckedCaseCheck {
	CaseCheck check;

	static CheckedCaseCheck Deserialize(Deserializer &deserializer) {
		auto when_expr = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(100, "when_expr");
		auto then_expr = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(101, "then_expr");
		if (!when_expr || !when_expr->expr || !then_expr || !then_expr->expr) {
			throw SerializationException("snapshot scan default_expression CASE branch has null child");
		}
		CaseCheck out;
		out.when_expr = std::move(when_expr->expr);
		out.then_expr = std::move(then_expr->expr);
		return {std::move(out)};
	}
};

struct CheckedFunctionArgument {
	FunctionArgument arg;

	static CheckedFunctionArgument Deserialize(Deserializer &deserializer) {
		auto name = deserializer.ReadPropertyWithDefault<Identifier>(100, "name");
		auto wrapped = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(101, "expression");
		if (!wrapped || !wrapped->expr) {
			throw SerializationException("snapshot scan default_expression function argument has null expression");
		}
		return {FunctionArgument(std::move(name), std::move(wrapped->expr))};
	}
};

// Reject legacy ConstantExpression field 200 (value) and CastExpression field 201 (cast_type): DuckDB v2.0.1
// serializes ConstantExpression::literal (201) and CastExpression::type_expr (203) directly, whereas legacy paths
// invoke ConstantExpression::FromValue / TypeExpression::FromLogicalType which can amplify a ~50-byte NULL ARRAY or
// large ENUM into tens of thousands of unbudgeted heap AST nodes.
struct RejectLegacyDefaultValue {
	static RejectLegacyDefaultValue Deserialize(Deserializer &) {
		throw SerializationException("snapshot scan default_expression does not support legacy constant value");
	}
};

struct RejectLegacyDefaultType {
	static RejectLegacyDefaultType Deserialize(Deserializer &) {
		throw SerializationException("snapshot scan default_expression does not support legacy cast type");
	}
};

struct CheckedEmptyOrderModifier {
	static unique_ptr<CheckedEmptyOrderModifier> Deserialize(Deserializer &deserializer) {
		const auto mod_type = deserializer.ReadProperty<ResultModifierType>(100, "type");
		if (mod_type != ResultModifierType::ORDER_MODIFIER) {
			throw SerializationException("snapshot scan default_expression has non-ORDER BY modifier");
		}
		deserializer.ReadOptionalList(200, "orders", [](Deserializer::List &, idx_t) {
			throw SerializationException("snapshot scan default_expression cannot contain ORDER BY entries");
		});
		return make_uniq<CheckedEmptyOrderModifier>();
	}
};

unique_ptr<CheckedDefaultExpr> CheckedDefaultExpr::Deserialize(Deserializer &deserializer) {
	auto *budget = deserializer.GetSerializationData().TryGetCustom<DefaultExprBudget>().get();
	if (!budget) {
		throw SerializationException("snapshot scan default_expression budget missing");
	}
	if (budget->depth > MAX_WIRE_TYPE_DEPTH) {
		throw SerializationException("snapshot scan default_expression exceeds maximum nesting depth");
	}
	if (budget->remaining == 0) {
		throw SerializationException("snapshot scan default_expression exceeds maximum node count");
	}
	budget->remaining--;
	budget->depth++;
	struct DepthGuard {
		idx_t &depth;
		~DepthGuard() {
			depth--;
		}
	} depth_guard {budget->depth};

	const auto expression_class = deserializer.ReadProperty<ExpressionClass>(100, "class");
	const auto type = deserializer.ReadProperty<ExpressionType>(101, "type");
	auto alias = deserializer.ReadPropertyWithDefault<Identifier>(102, "alias");
	const auto query_location =
	    deserializer.ReadPropertyWithExplicitDefault<optional_idx>(103, "query_location", optional_idx());
	const auto query_location_length =
	    deserializer.ReadPropertyWithExplicitDefault<uint32_t>(104, "query_location_length", 0);

	const auto unwrap_list = [](vector<unique_ptr<CheckedDefaultExpr>> &wrapped) {
		vector<unique_ptr<ParsedExpression>> out;
		out.reserve(wrapped.size());
		for (auto &item : wrapped) {
			if (!item || !item->expr) {
				throw SerializationException("snapshot scan default_expression has null child");
			}
			out.push_back(std::move(item->expr));
		}
		return out;
	};

	unique_ptr<ParsedExpression> result;
	switch (expression_class) {
	case ExpressionClass::BETWEEN: {
		if (type != ExpressionType::COMPARE_BETWEEN) {
			throw SerializationException("snapshot scan default_expression BETWEEN has invalid expression type");
		}
		auto input = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(200, "input");
		auto lower = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(201, "lower");
		auto upper = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(202, "upper");
		if (!input || !input->expr || !lower || !lower->expr || !upper || !upper->expr) {
			throw SerializationException("snapshot scan default_expression BETWEEN has null child");
		}
		result = make_uniq<BetweenExpression>(std::move(input->expr), std::move(lower->expr), std::move(upper->expr));
		break;
	}
	case ExpressionClass::CASE: {
		auto checks = deserializer.ReadPropertyWithDefault<vector<CheckedCaseCheck>>(200, "case_checks");
		auto else_expr = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(201, "else_expr");
		if (checks.empty() || !else_expr || !else_expr->expr) {
			throw SerializationException("snapshot scan default_expression CASE requires non-empty checks and else");
		}
		auto case_expr = make_uniq<CaseExpression>();
		case_expr->CaseChecksMutable().reserve(checks.size());
		for (auto &entry : checks) {
			case_expr->CaseChecksMutable().push_back(std::move(entry.check));
		}
		case_expr->ElseMutable() = std::move(else_expr->expr);
		result = std::move(case_expr);
		break;
	}
	case ExpressionClass::CAST: {
		auto child = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(200, "child");
		(void)deserializer.ReadPropertyWithExplicitDefault<RejectLegacyDefaultType>(201, "cast_type",
		                                                                            RejectLegacyDefaultType {});
		const auto try_cast = deserializer.ReadPropertyWithDefault<bool>(202, "try_cast");
		auto type_expr =
		    deserializer.ReadPropertyWithExplicitDefault<unique_ptr<CheckedDefaultExpr>>(203, "type_expr", nullptr);
		if (!child || !child->expr) {
			throw SerializationException("snapshot scan default_expression CAST has null child");
		}
		if (!type_expr || !type_expr->expr) {
			throw SerializationException("snapshot scan default_expression CAST is missing target type");
		}
		if (type_expr->expr->GetExpressionClass() != ExpressionClass::TYPE) {
			throw SerializationException("snapshot scan default_expression CAST target is not a type expression");
		}
		result =
		    make_uniq<CastExpression>(unique_ptr_cast<ParsedExpression, TypeExpression>(std::move(type_expr->expr)),
		                              std::move(child->expr), try_cast);
		break;
	}
	case ExpressionClass::COLLATE: {
		auto child = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(200, "child");
		auto collation = deserializer.ReadPropertyWithDefault<string>(201, "collation");
		if (!child || !child->expr) {
			throw SerializationException("snapshot scan default_expression COLLATE has null child");
		}
		if (!Value::StringIsValid(collation)) {
			throw SerializationException("snapshot scan default_expression COLLATE collation is not valid UTF-8");
		}
		result = make_uniq<CollateExpression>(std::move(collation), std::move(child->expr));
		break;
	}
	case ExpressionClass::COMPARISON: {
		switch (type) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOTEQUAL:
		case ExpressionType::COMPARE_LESSTHAN:
		case ExpressionType::COMPARE_GREATERTHAN:
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		case ExpressionType::COMPARE_DISTINCT_FROM:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			break;
		default:
			throw SerializationException("snapshot scan default_expression COMPARISON has invalid expression type");
		}
		auto left = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(200, "left");
		auto right = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(201, "right");
		if (!left || !left->expr || !right || !right->expr) {
			throw SerializationException("snapshot scan default_expression COMPARISON has null child");
		}
		result = make_uniq<ComparisonExpression>(type, std::move(left->expr), std::move(right->expr));
		break;
	}
	case ExpressionClass::CONJUNCTION: {
		if (type != ExpressionType::CONJUNCTION_AND && type != ExpressionType::CONJUNCTION_OR) {
			throw SerializationException("snapshot scan default_expression CONJUNCTION has invalid expression type");
		}
		auto children = deserializer.ReadPropertyWithDefault<vector<unique_ptr<CheckedDefaultExpr>>>(200, "children");
		if (children.empty()) {
			throw SerializationException("snapshot scan default_expression CONJUNCTION has no children");
		}
		result = make_uniq<ConjunctionExpression>(type, unwrap_list(children));
		break;
	}
	case ExpressionClass::CONSTANT: {
		(void)deserializer.ReadPropertyWithExplicitDefault<RejectLegacyDefaultValue>(200, "value",
		                                                                             RejectLegacyDefaultValue {});
		auto literal = deserializer.ReadPropertyWithExplicitDefault<Literal>(201, "literal", Literal());
		if (literal.kind == LiteralKind::INVALID || literal.kind == LiteralKind::POINTER) {
			throw SerializationException("snapshot scan default_expression constant has unsupported literal kind");
		}
		result = make_uniq<ConstantExpression>(std::move(literal));
		break;
	}
	case ExpressionClass::FUNCTION: {
		auto function_name = deserializer.ReadPropertyWithDefault<Identifier>(200, "function_name");
		auto schema = deserializer.ReadPropertyWithDefault<Identifier>(201, "schema");
		auto legacy_children =
		    deserializer.ReadPropertyWithDefault<vector<unique_ptr<CheckedDefaultExpr>>>(202, "children");
		auto filter = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(203, "filter");
		(void)deserializer.ReadPropertyWithDefault<unique_ptr<CheckedEmptyOrderModifier>>(204, "order_bys");
		const auto distinct = deserializer.ReadPropertyWithDefault<bool>(205, "distinct");
		const auto is_operator = deserializer.ReadPropertyWithDefault<bool>(206, "is_operator");
		const auto export_state = deserializer.ReadPropertyWithDefault<bool>(207, "export_state");
		auto catalog = deserializer.ReadPropertyWithDefault<Identifier>(208, "catalog");
		if ((filter && filter->expr) || distinct || export_state) {
			throw SerializationException("snapshot scan default_expression function cannot use aggregate modifiers");
		}
		vector<FunctionArgument> args;
		if (legacy_children.empty()) {
			auto wrapped_args = deserializer.ReadPropertyWithDefault<vector<CheckedFunctionArgument>>(209, "arguments");
			args.reserve(wrapped_args.size());
			for (auto &a : wrapped_args) {
				args.push_back(std::move(a.arg));
			}
		}
		auto qualified_name =
		    deserializer.ReadPropertyWithExplicitDefault<QualifiedName>(210, "qualified_name", QualifiedName());
		(void)deserializer.ReadPropertyWithDefault<bool>(211, "is_legacy_function_call");
		QualifiedName final_name = !qualified_name.Path().empty()
		                               ? std::move(qualified_name)
		                               : QualifiedName(std::move(catalog), std::move(schema), std::move(function_name));
		if (final_name.Name().empty()) {
			throw SerializationException("snapshot scan default_expression function has empty name");
		}
		if (!legacy_children.empty()) {
			result = make_uniq<FunctionExpression>(std::move(final_name), unwrap_list(legacy_children), nullptr,
			                                       nullptr, false, is_operator, false);
		} else {
			result = make_uniq<FunctionExpression>(std::move(final_name), std::move(args), nullptr, nullptr, false,
			                                       is_operator, false);
		}
		break;
	}
	case ExpressionClass::OPERATOR: {
		auto children = deserializer.ReadPropertyWithDefault<vector<unique_ptr<CheckedDefaultExpr>>>(200, "children");
		switch (type) {
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL:
		case ExpressionType::OPERATOR_NOT:
		case ExpressionType::OPERATOR_TRY:
			if (children.size() != 1) {
				throw SerializationException("snapshot scan default_expression unary OPERATOR requires 1 child");
			}
			break;
		case ExpressionType::OPERATOR_COALESCE:
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN:
			if (children.empty()) {
				throw SerializationException("snapshot scan default_expression variadic OPERATOR requires >= 1 child");
			}
			break;
		case ExpressionType::ARRAY_CONSTRUCTOR:
			break;
		default:
			throw SerializationException("snapshot scan default_expression OPERATOR has unsupported expression type");
		}
		result = make_uniq<OperatorExpression>(type, unwrap_list(children));
		break;
	}
	case ExpressionClass::TYPE: {
		auto catalog = deserializer.ReadPropertyWithDefault<Identifier>(200, "catalog");
		auto schema = deserializer.ReadPropertyWithDefault<Identifier>(201, "schema");
		auto type_name = deserializer.ReadPropertyWithDefault<Identifier>(202, "type_name");
		auto children = deserializer.ReadPropertyWithDefault<vector<unique_ptr<CheckedDefaultExpr>>>(203, "children");
		auto qualified_name =
		    deserializer.ReadPropertyWithExplicitDefault<QualifiedName>(204, "qualified_name", QualifiedName());
		QualifiedName final_name = !qualified_name.Path().empty()
		                               ? std::move(qualified_name)
		                               : QualifiedName(std::move(catalog), std::move(schema), std::move(type_name));
		if (final_name.Name().empty()) {
			throw SerializationException("snapshot scan default_expression type has empty name");
		}
		auto unwrapped = unwrap_list(children);
		for (const auto &child : unwrapped) {
			// Restrict TypeExpression arguments to constants and nested types so ExpressionBinder::BindExpression
			// never evaluates arbitrary scalar functions (e.g. repeat()) during deserialization.
			if (child->GetExpressionClass() != ExpressionClass::CONSTANT &&
			    child->GetExpressionClass() != ExpressionClass::TYPE) {
				throw SerializationException(
				    "snapshot scan default_expression type arguments must be constants or types");
			}
		}
		if (TransformStringToLogicalTypeId(final_name.Name().GetIdentifierName()) == LogicalTypeId::VARCHAR &&
		    !unwrapped.empty() && unwrapped.back()->HasAlias() && unwrapped.back()->GetAlias() == "collation" &&
		    unwrapped.back()->GetExpressionClass() != ExpressionClass::CONSTANT) {
			throw SerializationException("snapshot scan default_expression VARCHAR collation must be a constant");
		}
		result = make_uniq<TypeExpression>(std::move(final_name), std::move(unwrapped));
		break;
	}
	default:
		throw SerializationException("snapshot scan default_expression uses an unsupported expression class");
	}
	result->SetAlias(std::move(alias));
	QueryLocation q_loc(query_location);
	q_loc.length = query_location_length;
	result->SetQueryLocation(q_loc);
	result->VerifyDeserialized();
	auto wrapper = make_uniq<CheckedDefaultExpr>();
	wrapper->expr = std::move(result);
	return wrapper;
}

unique_ptr<ParsedExpression> ReadCheckedDefaultExpressionProperty(Deserializer &deserializer, field_id_t field_id,
                                                                  const char *name) {
	DefaultExprBudget local_budget;
	const bool had_budget = deserializer.GetSerializationData().TryGetCustom<DefaultExprBudget>() != nullptr;
	if (!had_budget) {
		deserializer.GetSerializationData().SetCustom(local_budget);
	}
	struct BudgetCleanup {
		Deserializer &deserializer;
		bool installed;
		~BudgetCleanup() {
			if (installed) {
				deserializer.GetSerializationData().UnsetCustom<DefaultExprBudget>();
			}
		}
	} cleanup {deserializer, !had_budget};
	auto wrapped = deserializer.ReadPropertyWithDefault<unique_ptr<CheckedDefaultExpr>>(field_id, name);
	return wrapped ? std::move(wrapped->expr) : nullptr;
}

MultiFileColumnDefinition ReadCheckedMultiFileColumnDefinition(Deserializer &deserializer, idx_t &schema_chunk_bytes,
                                                               idx_t depth = 0) {
	if (depth > MAX_WIRE_TYPE_DEPTH) {
		throw SerializationException("snapshot scan column definition nesting depth exceeds limit");
	}
	auto name = deserializer.ReadPropertyWithDefault<Identifier>(100, "name");
	LogicalType type;
	deserializer.ReadObject(101, "type", [&](Deserializer &type_obj) { type = ReadCheckedWireType(type_obj); });
	ValidateWireTypeWithBudget(type, depth, schema_chunk_bytes);
	MultiFileColumnDefinition result(std::move(name), std::move(type));
	deserializer.ReadOptionalList(102, "children", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan column definition children exceed maximum count");
		}
		list.ReadObject([&](Deserializer &child_obj) {
			result.children.push_back(ReadCheckedMultiFileColumnDefinition(child_obj, schema_chunk_bytes, depth + 1));
		});
	});
	result.default_expression = ReadCheckedDefaultExpressionProperty(deserializer, 103, "default_expression");
	deserializer.ReadObject(104, "identifier",
	                        [&](Deserializer &id_obj) { result.identifier = ReadCheckedWireValue(id_obj); });
	ValidateSnapshotValue(result.identifier, depth);
	return result;
}

MultiFileOptions ReadCheckedMultiFileOptions(Deserializer &deserializer, idx_t &schema_chunk_bytes) {
	MultiFileOptions result;
	deserializer.ReadPropertyWithDefault<bool>(100, "filename", result.filename);
	deserializer.ReadPropertyWithDefault<bool>(101, "hive_partitioning", result.hive_partitioning);
	deserializer.ReadPropertyWithDefault<bool>(102, "auto_detect_hive_partitioning",
	                                           result.auto_detect_hive_partitioning);
	deserializer.ReadPropertyWithDefault<bool>(103, "union_by_name", result.union_by_name);
	deserializer.ReadPropertyWithDefault<bool>(104, "hive_types_autocast", result.hive_types_autocast);
	deserializer.ReadOptionalList(105, "hive_types_schema", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan hive_types_schema exceeds maximum column count");
		}
		list.ReadObject([&](Deserializer &entry_obj) {
			auto key = entry_obj.ReadProperty<string>(0, "key");
			LogicalType val;
			entry_obj.ReadObject(1, "value", [&](Deserializer &type_obj) { val = ReadCheckedWireType(type_obj); });
			ValidateWireTypeWithBudget(val, 0, schema_chunk_bytes);
			result.hive_types_schema[std::move(key)] = std::move(val);
		});
	});
	deserializer.ReadPropertyWithExplicitDefault<string>(106, "filename_column", result.filename_column,
	                                                     MultiFileOptions::DEFAULT_FILENAME_COLUMN);
	deserializer.ReadPropertyWithDefault<bool>(107, "allow_empty", result.allow_empty);
	deserializer.ReadPropertyWithExplicitDefault<idx_t>(108, "maximum_sample_files", result.maximum_sample_files, 1);
	deserializer.ReadPropertyWithExplicitDefault<bool>(109, "sampled_schema_is_union", result.sampled_schema_is_union,
	                                                   true);
	deserializer.ReadOptionalList(110, "schema", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan file_options.schema exceeds maximum column count");
		}
		list.ReadObject([&](Deserializer &col_obj) {
			result.schema.push_back(ReadCheckedMultiFileColumnDefinition(col_obj, schema_chunk_bytes));
		});
	});
	deserializer.ReadPropertyWithDefault<bool>(111, "file_row_number", result.file_row_number);
	deserializer.ReadObject(112, "column_statistics",
	                        [&](Deserializer &val_obj) { result.column_statistics = ReadCheckedWireValue(val_obj); });
	ValidateSnapshotValue(result.column_statistics);
	deserializer.ReadOptionalList(113, "bound_schema", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan file_options.bound_schema exceeds maximum column count");
		}
		list.ReadObject([&](Deserializer &col_obj) {
			result.bound_schema.push_back(ReadCheckedMultiFileColumnDefinition(col_obj, schema_chunk_bytes));
		});
	});
	return result;
}

TableColumn ReadCheckedTableColumn(Deserializer &deserializer, idx_t &schema_chunk_bytes) {
	auto name = deserializer.ReadPropertyWithDefault<Identifier>(100, "name");
	LogicalType type;
	deserializer.ReadObject(101, "type", [&](Deserializer &type_obj) { type = ReadCheckedWireType(type_obj); });
	ValidateWireTypeWithBudget(type, 0, schema_chunk_bytes);
	return TableColumn(std::move(name), std::move(type));
}

unique_ptr<FunctionData> DeserializeSnapshotScan(Deserializer &deserializer, BoundTableFunction &function) {
	WireValueNodeBudgetScope budget_scope(deserializer);
	idx_t schema_chunk_bytes = 0;
	const auto info = dynamic_cast<const TableFunctionMultiFileInfo *>(function.function_info.get());
	if (!info) {
		throw SerializationException("duckskein_snapshot_scan lacks Parquet reader metadata");
	}
	struct SeenSnapshotFile {
		bool full_file = false;
		// Disjoint non-empty row-group ranges keyed by start -> end.
		std::map<idx_t, idx_t> ranges;
	};
	vector<SnapshotFileEntry> entries;
	vector<OpenFileInfo> files;
	unordered_map<string, SeenSnapshotFile> seen_files;
	idx_t total_deleted_rows = 0;
	deserializer.ReadList(100, "entries", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_SNAPSHOT_FILES) {
			throw SerializationException("snapshot scan exceeds maximum file count");
		}
		list.ReadObject([&](Deserializer &object) {
			// Give each file entry its own bounded Value node budget so large scans (>16k files) do not exhaust
			// the outer schema/options node budget while each entry stays strictly bounded.
			constexpr idx_t MAX_PER_FILE_VALUE_NODES = 1024;
			WireValueNodeBudgetScope entry_budget(object, MAX_PER_FILE_VALUE_NODES, /*override_outer=*/true);
			SnapshotFileEntry entry;
			Value file_val;
			object.ReadObject(100, "file", [&](Deserializer &val_obj) { file_val = ReadCheckedWireValue(val_obj); });
			ValidateSnapshotValue(file_val);
			try {
				entry.file = OpenFileInfo::FromValue(file_val, function.GetName());
			} catch (const SerializationException &) {
				throw;
			} catch (const std::exception &ex) {
				throw SerializationException("malformed snapshot scan file value: %s", ErrorData(ex).RawMessage());
			}
			if (entry.file.path.empty()) {
				throw SerializationException("snapshot scan file path cannot be empty");
			}
			if (HasEncryptionKey(entry.file)) {
				throw SerializationException("snapshot scan cannot carry file encryption keys");
			}
			entry.file.SetFileIndex(object.ReadProperty<optional_idx>(101, "file_index"));
			optional<RowGroupRange> decoded_rg;
			if (object.ReadProperty<bool>(102, "has_row_groups")) {
				RowGroupRange row_groups;
				row_groups.start = object.ReadProperty<idx_t>(103, "start");
				row_groups.end = object.ReadProperty<idx_t>(104, "end");
				if (row_groups.start >= row_groups.end) {
					throw SerializationException("snapshot scan row group range is empty or inverted");
				}
				entry.file.SetRowGroups(row_groups);
				decoded_rg = row_groups;
			}
			auto &seen = seen_files[entry.file.path];
			if (!decoded_rg) {
				if (seen.full_file || !seen.ranges.empty()) {
					throw SerializationException("snapshot scan contains duplicate file paths");
				}
				seen.full_file = true;
			} else {
				if (seen.full_file) {
					throw SerializationException("snapshot scan contains duplicate file paths");
				}
				const auto &rg = *decoded_rg;
				const auto it = seen.ranges.lower_bound(rg.start);
				if ((it != seen.ranges.end() && it->first < rg.end) ||
				    (it != seen.ranges.begin() && std::prev(it)->second > rg.start)) {
					throw SerializationException("snapshot scan contains overlapping row group ranges");
				}
				seen.ranges.emplace(rg.start, rg.end);
			}
			object.ReadList(105, "deleted_rows", [&](Deserializer::List &rows, idx_t) {
				if (total_deleted_rows >= MAX_FROZEN_DELETED_ROWS) {
					throw SerializationException("snapshot scan exceeds maximum frozen deleted row count");
				}
				const auto row = rows.ReadElement<idx_t>();
				if (!entry.deleted_rows.empty() && row <= entry.deleted_rows.back()) {
					throw SerializationException("snapshot scan deleted_rows must be strictly increasing");
				}
				entry.deleted_rows.push_back(row);
				total_deleted_rows++;
			});
			unordered_set<idx_t> seen_const_cols;
			object.ReadList(106, "constant_columns", [&](Deserializer::List &constants, idx_t c_idx) {
				if (c_idx >= MAX_WIRE_TYPE_COLUMNS) {
					throw SerializationException("snapshot scan exceeds maximum constant_columns count");
				}
				constants.ReadObject([&](Deserializer &constant_obj) {
					const auto col_idx = constant_obj.ReadProperty<idx_t>(100, "column_idx");
					Value value;
					constant_obj.ReadObject(101, "value",
					                        [&](Deserializer &val_obj) { value = ReadCheckedWireValue(val_obj); });
					ValidateSnapshotValue(value);
					if (!seen_const_cols.insert(col_idx).second) {
						throw SerializationException("snapshot scan contains duplicate constant_columns entries");
					}
					entry.constant_columns.emplace_back(col_idx, std::move(value));
				});
			});
			files.push_back(entry.file);
			entries.push_back(std::move(entry));
		});
	});

	auto result = make_uniq<MultiFileBindData>();
	result->file_list = make_shared_ptr<SimpleMultiFileList>(std::move(files));
	auto snapshot_reader = make_uniq<SnapshotMultiFileReader>(std::move(entries), virtual_column_map_t {});
	auto *snapshot_reader_ptr = snapshot_reader.get();
	result->multi_file_reader = std::move(snapshot_reader);
	result->interface = make_uniq<TableFunctionMultiFileWrapper>(info->function, info->settings);
	deserializer.ReadObject(101, "file_options", [&](Deserializer &opt_obj) {
		result->file_options = ReadCheckedMultiFileOptions(opt_obj, schema_chunk_bytes);
	});
	result->reader_bind = deserializer.ReadProperty<MultiFileReaderBindData>(102, "reader_bind");
	deserializer.ReadList(103, "schema", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan schema exceeds maximum column count");
		}
		list.ReadObject([&](Deserializer &col_obj) {
			result->reader_bind.schema.push_back(ReadCheckedMultiFileColumnDefinition(col_obj, schema_chunk_bytes));
		});
	});
	result->reader_bind.mapping = deserializer.ReadProperty<MultiFileColumnMappingMode>(104, "mapping");
	if (result->reader_bind.mapping != MultiFileColumnMappingMode::BY_NAME &&
	    result->reader_bind.mapping != MultiFileColumnMappingMode::BY_FIELD_ID) {
		throw SerializationException("snapshot scan has an unsupported column mapping mode");
	}
	deserializer.ReadList(105, "columns", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan columns exceeds maximum column count");
		}
		list.ReadObject([&](Deserializer &col_obj) {
			result->columns.push_back(ReadCheckedMultiFileColumnDefinition(col_obj, schema_chunk_bytes));
		});
	});
	result->types = ReadCheckedWireTypes(deserializer, 106, "types");
	deserializer.ReadList(107, "names", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan names exceeds maximum column count");
		}
		result->names.push_back(list.ReadElement<Identifier>());
	});
	if (result->types.size() != result->names.size()) {
		throw SerializationException("snapshot scan types and names count mismatch");
	}
	if (result->columns.size() != result->types.size()) {
		throw SerializationException("snapshot scan columns and types count mismatch");
	}
	if (result->reader_bind.schema.size() > result->types.size()) {
		throw SerializationException("snapshot scan schema exceeds declared column count");
	}
	if (result->reader_bind.filename_idx.IsValid() &&
	    result->reader_bind.filename_idx.GetIndex() != MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
		const auto idx = result->reader_bind.filename_idx.GetIndex();
		if (idx >= result->types.size()) {
			throw SerializationException("snapshot scan filename_idx is out of bounds");
		}
		if (result->types[idx] != LogicalType::VARCHAR) {
			throw SerializationException("snapshot scan filename_idx column must have VARCHAR type");
		}
	}
	if (result->reader_bind.file_row_number_idx.IsValid()) {
		const auto idx = result->reader_bind.file_row_number_idx.GetIndex();
		if (idx >= result->types.size()) {
			throw SerializationException("snapshot scan file_row_number_idx is out of bounds");
		}
		if (result->types[idx] != LogicalType::BIGINT) {
			throw SerializationException("snapshot scan file_row_number_idx column must have BIGINT type");
		}
	}
	for (const auto &hive_idx : result->reader_bind.hive_partitioning_indexes) {
		if (hive_idx.index >= result->types.size()) {
			throw SerializationException("snapshot scan hive_partitioning_indexes entry is out of bounds");
		}
	}
	if (!result->reader_bind.schema.empty()) {
		for (idx_t i = 0; i < result->types.size(); i++) {
			if (!result->IsGeneratedColumn(i) && i >= result->reader_bind.schema.size()) {
				throw SerializationException("snapshot scan schema does not cover all non-generated columns");
			}
		}
	}
	ValidateWireTypes(result->types);
	for (idx_t i = 0; i < result->columns.size(); i++) {
		ValidateColumnSchema(result->columns[i], result->types[i]);
	}
	for (idx_t i = 0; i < result->reader_bind.schema.size(); i++) {
		ValidateColumnSchema(result->reader_bind.schema[i], result->types[i]);
	}
	const auto &global_columns = result->reader_bind.schema.empty() ? result->columns : result->reader_bind.schema;
	for (const auto &column : global_columns) {
		ValidateColumnIdentifiers(column, result->reader_bind.mapping);
	}
	auto &context = deserializer.Get<ClientContext &>();
	const auto validate_defaults = [&](const vector<MultiFileColumnDefinition> &cols) {
		idx_t default_bound_chunk_bytes = 0;
		for (const auto &column : cols) {
			bool ignored_volatile = false;
			string default_obstacle;
			bool ok = false;
			try {
				ok = ValidateDefaultExpressions(context, column, ignored_volatile, default_obstacle,
				                                default_bound_chunk_bytes);
			} catch (const std::exception &ex) {
				if (ErrorData(ex).Type() == ExceptionType::CATALOG) {
					throw;
				}
				throw SerializationException("snapshot scan has an invalid default_expression: %s", ex.what());
			}
			if (!ok) {
				throw SerializationException("snapshot scan default_expression is not allowed: %s", default_obstacle);
			}
		}
	};
	validate_defaults(result->columns);
	validate_defaults(result->reader_bind.schema);
	validate_defaults(result->file_options.schema);
	validate_defaults(result->file_options.bound_schema);

	deserializer.ReadList(108, "virtual_columns", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_SNAPSHOT_VIRTUAL_COLUMNS) {
			throw SerializationException("snapshot scan exceeds maximum virtual column count");
		}
		list.ReadObject([&](Deserializer &entry_obj) {
			const auto col_id = entry_obj.ReadProperty<column_t>(0, "key");
			TableColumn col("", LogicalType::INVALID);
			entry_obj.ReadObject(
			    1, "value", [&](Deserializer &tc_obj) { col = ReadCheckedTableColumn(tc_obj, schema_chunk_bytes); });
			result->virtual_columns.emplace(col_id, std::move(col));
		});
	});
	ValidateVirtualColumns(result->virtual_columns);
	snapshot_reader_ptr->SetVirtualColumns(result->virtual_columns);
	if (result->reader_bind.file_row_number_idx.IsValid() &&
	    !result->virtual_columns.count(MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER)) {
		throw SerializationException("snapshot scan file_row_number_idx requires the file_row_number virtual column");
	}
	deserializer.ReadList(109, "table_columns", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_WIRE_TYPE_COLUMNS) {
			throw SerializationException("snapshot scan table_columns exceeds maximum column count");
		}
		result->table_columns.push_back(list.ReadElement<string>());
	});

	auto data = make_uniq<TableFunctionMultiFileData>();
	deserializer.ReadList(110, "named_parameters", [&](Deserializer::List &list, idx_t i) {
		if (i >= MAX_SNAPSHOT_NAMED_PARAMS) {
			throw SerializationException("snapshot scan exceeds maximum named parameter count");
		}
		list.ReadObject([&](Deserializer &entry_obj) {
			auto key = entry_obj.ReadProperty<Identifier>(0, "key");
			Value val;
			entry_obj.ReadObject(1, "value", [&](Deserializer &val_obj) { val = ReadCheckedWireValue(val_obj); });
			ValidateSnapshotValue(val);
			data->options.named_parameters.insert(key, std::move(val));
		});
	});
	const auto param_error = FindNamedParameterObstacle(info->function, data->options.named_parameters);
	if (!param_error.empty()) {
		throw SerializationException(param_error);
	}
	data->options.multi_file_scan = deserializer.ReadProperty<bool>(111, "multi_file_scan");
	result->bind_data = std::move(data);
	return std::move(result);
}

// Resolves a local file path to an absolute path and populates file_size/last_modified for Worker verification.
bool ResolveSnapshotFile(ClientContext &context, const PhysicalTableScan &scan, const MultiFileBindData &bind_data,
                         OpenFileInfo &file, uint64_t &size_bytes) {
	const bool reads_file_name = bind_data.file_options.filename ||
	                             ReadsColumn(scan, MultiFileReader::COLUMN_IDENTIFIER_FILENAME) ||
	                             (bind_data.reader_bind.filename_idx.IsValid() &&
	                              ReadsColumn(scan, bind_data.reader_bind.filename_idx.GetIndex()));
	const bool uses_hive =
	    bind_data.file_options.hive_partitioning || !bind_data.reader_bind.hive_partitioning_indexes.empty();
	size_bytes = UNKNOWN_FILE_BYTES;
	const bool has_size = file.extended_info && file.extended_info->TryGetOption("file_size", size_bytes);
	if (!IsLocalPath(file.path)) {
		size_bytes = MaxValue<uint64_t>(size_bytes, 1);
		return true;
	}
	auto &opener = *ClientData::Get(context).file_opener;
	LocalFileSystem local_fs;
	auto absolute_path = ResolveAbsoluteLocalPath(local_fs, opener, file.path);
	if (absolute_path != file.path) {
		if (reads_file_name) {
			return false;
		}
		if (uses_hive && HivePartitioning::Parse(absolute_path) != HivePartitioning::Parse(file.path)) {
			return false;
		}
		file.path = std::move(absolute_path);
	}
	// Lakehouse catalogs may supply local file paths without stat metadata. Stat without blocking open() (e.g.
	// FIFOs), reject non-regular files, and populate size/mtime so SplitScanFiles balances and Workers validate.
	optional<FileMetadata> stats;
	try {
		stats = local_fs.GetStatsIfExists(OpenFileInfo(file.path), &opener);
	} catch (const IOException &) {
		return false;
	}
	if (!stats || stats->file_type != FileType::FILE_TYPE_REGULAR || stats->file_size < 0) {
		return false;
	}
	if (!has_size || !file.extended_info || !file.extended_info->options.count("last_modified")) {
		const auto disk_size = NumericCast<uint64_t>(stats->file_size);
		const auto disk_mtime = stats->last_modification_time;
		// Copy-on-write clone so shared catalog OpenFileInfo metadata is never mutated in place.
		file.extended_info = file.extended_info ? make_shared_ptr<ExtendedOpenFileInfo>(*file.extended_info)
		                                        : make_shared_ptr<ExtendedOpenFileInfo>();
		if (!has_size) {
			file.extended_info->options["file_size"] = Value::UBIGINT(disk_size);
			size_bytes = disk_size;
		}
		if (!file.extended_info->options.count("last_modified")) {
			file.extended_info->options["last_modified"] = Value::TIMESTAMP(disk_mtime);
		}
	}
	size_bytes = MaxValue<uint64_t>(size_bytes, 1);
	return true;
}

virtual_column_map_t SnapshotGetVirtualColumns(ClientContext &, optional_ptr<FunctionData> bind_data_p) {
	if (!bind_data_p) {
		return virtual_column_map_t {};
	}
	return bind_data_p->Cast<MultiFileBindData>().virtual_columns;
}

TableFunction BuildSnapshotTableFunction(const TableFunction &parquet_fn) {
	TableFunction snapshot_fn(SNAPSHOT_SCAN_NAME, {}, parquet_fn.function, BindSnapshotScan, parquet_fn.init_global,
	                          parquet_fn.init_local);
	snapshot_fn.cardinality = parquet_fn.cardinality;
	snapshot_fn.table_scan_progress = parquet_fn.table_scan_progress;
	snapshot_fn.get_partition_data = parquet_fn.get_partition_data;
	snapshot_fn.get_bind_info = parquet_fn.get_bind_info;
	snapshot_fn.get_partition_info = parquet_fn.get_partition_info;
	snapshot_fn.get_partition_stats = parquet_fn.get_partition_stats;
	snapshot_fn.get_virtual_columns = SnapshotGetVirtualColumns;
	snapshot_fn.get_row_id_columns = parquet_fn.get_row_id_columns;
	snapshot_fn.get_metrics = parquet_fn.get_metrics;
	snapshot_fn.supports_pushdown_type = parquet_fn.supports_pushdown_type;
	snapshot_fn.supports_pushdown_extract = parquet_fn.supports_pushdown_extract;
	snapshot_fn.projection_pushdown = true;
	snapshot_fn.filter_pushdown = true;
	snapshot_fn.filter_prune = true;
	snapshot_fn.late_materialization = parquet_fn.late_materialization;
	snapshot_fn.function_info = parquet_fn.function_info;
	snapshot_fn.SetSerializeCallback(SerializeSnapshotScan);
	snapshot_fn.SetDeserializeCallback(DeserializeSnapshotScan);
	return snapshot_fn;
}

// Ensures `frozen.reader_bind.schema` covers column index `col_idx` when a generated column role (filename_idx or a
// Hive partition index) is cleared due to a conflicting catalog override.
void EnsureSchemaCoversColumn(FrozenSnapshotScan &frozen, idx_t col_idx) {
	if (frozen.reader_bind.schema.empty() || col_idx < frozen.reader_bind.schema.size()) {
		return;
	}
	const bool by_field_id = frozen.reader_bind.mapping == MultiFileColumnMappingMode::BY_FIELD_ID;
	while (frozen.reader_bind.schema.size() <= col_idx && frozen.reader_bind.schema.size() < frozen.columns.size()) {
		const idx_t next_idx = frozen.reader_bind.schema.size();
		auto def = frozen.columns[next_idx];
		if (by_field_id && (def.identifier.IsNull() || def.identifier.type().id() != LogicalTypeId::INTEGER)) {
			def.identifier = Value::INTEGER(-1 - NumericCast<int32_t>(next_idx));
		}
		frozen.reader_bind.schema.push_back(std::move(def));
	}
}

} // namespace

void ValidateSnapshotType(const LogicalType &type, idx_t depth) {
	ValidateWireType(type, depth);
}

void ValidateSnapshotValue(const Value &value, idx_t depth) {
	ValidateSnapshotValueImpl(value, depth);
}

void ValidateCanonicalVirtualColumnType(column_t col_id, const LogicalType &type, bool multi_file) {
	const bool bad_core = (col_id == COLUMN_IDENTIFIER_EMPTY && type != LogicalType::BOOLEAN) ||
	                      (col_id == COLUMN_IDENTIFIER_ROW_ID && type != LogicalType::BIGINT) ||
	                      (col_id == COLUMN_IDENTIFIER_ROW_NUMBER && type != LogicalType::BIGINT);
	const bool bad_multi_file =
	    multi_file && ((col_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME && type != LogicalType::VARCHAR) ||
	                   (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX && type != LogicalType::UBIGINT) ||
	                   (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_ROW_NUMBER && type != LogicalType::BIGINT) ||
	                   (col_id == COLUMN_IDENTIFIER_FILE_ROW_GROUP_NUMBER && type != LogicalType::UBIGINT));
	if (bad_core || bad_multi_file) {
		throw SerializationException("decoded table scan virtual column has an invalid canonical type");
	}
}

bool IsSupportedDynamicFilterComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_EQUAL:
	case ExpressionType::COMPARE_NOTEQUAL:
	case ExpressionType::COMPARE_GREATERTHAN:
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
	case ExpressionType::COMPARE_LESSTHAN:
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return true;
	default:
		return false;
	}
}

bool IsCompatibleDynamicFilterConstantType(const LogicalType &const_type, const LogicalType &value_type,
                                           bool initialized) {
	if (const_type == value_type) {
		return true;
	}
	if (initialized) {
		return false;
	}
	if (const_type == LogicalType::INTEGER && value_type.id() == LogicalTypeId::SQLNULL) {
		return true;
	}
	return value_type.HasAlias() && !const_type.HasAlias() && const_type == value_type.WithAlias(string());
}

void ValidateDynamicFilterData(const DynamicFilterData &filter_data, const LogicalType &value_type, idx_t depth) {
	ExpressionType comparison_type;
	Value constant;
	bool initialized = false;
	{
		annotated_shared_lock<annotated_shared_mutex> guard(filter_data.lock);
		comparison_type = filter_data.comparison_type;
		constant = filter_data.constant;
		initialized = filter_data.initialized.load();
	}
	if (!IsSupportedDynamicFilterComparison(comparison_type)) {
		throw SerializationException("dynamic filter has unsupported comparison type");
	}
	ValidateSnapshotValue(constant, depth);
	if ((initialized && constant.IsNull()) ||
	    !IsCompatibleDynamicFilterConstantType(constant.type(), value_type, initialized)) {
		throw SerializationException("dynamic filter constant type mismatch");
	}
}

void RegisterSnapshotScan(ExtensionLoader &loader) {
	auto parquet_entry = loader.TryGetTableFunction("parquet_scan");
	if (!parquet_entry) {
		return;
	}
	const auto &parquet_fn = *parquet_entry->Cast<TableFunctionCatalogEntry>().functions.GetFunctionByOffset(0);
	loader.RegisterFunction(BuildSnapshotTableFunction(parquet_fn));
}

bool EnsureSnapshotScanRegistered(DatabaseInstance &db) {
	ExtensionLoader loader(db, "duckskein");
	if (loader.TryGetTableFunction(SNAPSHOT_SCAN_NAME)) {
		return true;
	}
	static std::mutex registration_lock;
	std::lock_guard<std::mutex> guard(registration_lock);
	if (loader.TryGetTableFunction(SNAPSHOT_SCAN_NAME)) {
		return true;
	}
	auto parquet_entry = loader.TryGetTableFunction("parquet_scan");
	if (!parquet_entry) {
		return false;
	}
	const auto &parquet_fn = *parquet_entry->Cast<TableFunctionCatalogEntry>().functions.GetFunctionByOffset(0);
	TableFunctionSet set(SNAPSHOT_SCAN_NAME);
	set.AddFunction(BuildSnapshotTableFunction(parquet_fn));
	CreateTableFunctionInfo info(std::move(set));
	info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	loader.RegisterFunction(std::move(info));
	return true;
}

void ValidateMultiFileScanDefaultExpressions(ClientContext &context, const PhysicalTableScan &scan) {
	const auto *mf_bind = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
	if (!mf_bind || scan.function.GetName() == SNAPSHOT_SCAN_NAME) {
		return;
	}
	// Validate each schema container with a fresh 64 MiB cumulative chunk budget because MultiFileReader::Bind copies
	// file_options.schema verbatim into reader_bind.schema (only one global_columns vector is evaluated at open).
	auto check_columns = [&](const vector<MultiFileColumnDefinition> &columns) {
		idx_t bound_chunk_bytes = 0;
		bool has_volatile = false;
		for (const auto &col : columns) {
			string obstacle;
			bool ok = false;
			try {
				ok = ValidateDefaultExpressionsImpl(context, nullptr, col, has_volatile, obstacle, /*wire_strict=*/true,
				                                    bound_chunk_bytes);
			} catch (const SerializationException &) {
				throw;
			} catch (const std::exception &ex) {
				throw SerializationException("multi-file scan has invalid column default_expression: %s", ex.what());
			}
			if (!ok) {
				throw SerializationException("multi-file scan has unsupported column default_expression: %s", obstacle);
			}
		}
	};
	check_columns(mf_bind->columns);
	check_columns(mf_bind->reader_bind.schema);
	check_columns(mf_bind->file_options.schema);
	check_columns(mf_bind->file_options.bound_schema);
	if (const auto *tf_data = dynamic_cast<const TableFunctionMultiFileData *>(mf_bind->bind_data.get());
	    tf_data && tf_data->options.schema_bind_data) {
		const auto *mf_info = dynamic_cast<const TableFunctionMultiFileInfo *>(scan.function.function_info.get());
		if (mf_info && mf_info->settings.get_file_columns) {
			const auto file_cols = mf_info->settings.get_file_columns(context, *tf_data->options.schema_bind_data);
			check_columns(file_cols);
		}
	}
}

void ValidateDecodedSnapshotScan(ClientContext &context, const PhysicalTableScan &scan) {
	if (scan.function.GetName() != SNAPSHOT_SCAN_NAME) {
		return;
	}
	const auto *bind_data = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
	const auto *snapshot_reader =
	    bind_data ? dynamic_cast<const SnapshotMultiFileReader *>(bind_data->multi_file_reader.get()) : nullptr;
	if (!bind_data || !snapshot_reader) {
		throw SerializationException("duckskein_snapshot_scan lacks valid MultiFileBindData");
	}
	ValidateScanColumnIds(*bind_data, scan.column_ids);
	for (const auto pid : scan.projection_ids) {
		if (pid >= scan.column_ids.size()) {
			throw SerializationException("snapshot scan projection_id is out of bounds");
		}
	}
	for (const auto &entry : snapshot_reader->Entries()) {
		for (const auto &constant : entry.constant_columns) {
			if (constant.first >= scan.column_ids.size()) {
				throw SerializationException("snapshot scan constant column position is out of bounds");
			}
			ValidateSnapshotValue(constant.second);
			const auto expected_type = ExpectedConstantType(*bind_data, scan.column_ids[constant.first]);
			if (constant.second.type() != expected_type) {
				throw SerializationException("snapshot scan constant column type does not match target column");
			}
		}
	}
	if (scan.table_filters) {
		for (const auto &entry : *scan.table_filters) {
			if (!entry.GetIndex().IsValid()) {
				throw SerializationException("snapshot scan table filter column position is out of bounds");
			}
			const auto pos = entry.GetIndex().GetIndex();
			if (pos >= scan.column_ids.size()) {
				throw SerializationException("snapshot scan table filter column position is out of bounds");
			}
			const auto expected_type = ExpectedConstantType(*bind_data, scan.column_ids[pos]);
			ValidateSingleColumnTableFilter(context, entry.Filter(), expected_type);
		}
		for (const auto &filter : scan.table_filters->GetMultiColumnFilters()) {
			if (!filter || filter->filter_type != TableFilterType::EXPRESSION_FILTER) {
				throw SerializationException("snapshot scan multi-column table filter must be an ExpressionFilter");
			}
			const auto &expr_filter = filter->Cast<ExpressionFilter>();
			if (!expr_filter.expr || expr_filter.expr->GetReturnType() != LogicalType::BOOLEAN) {
				throw SerializationException("snapshot scan multi-column filter expression must return BOOLEAN");
			}
			vector<LogicalType> expected_types;
			expected_types.reserve(expr_filter.column_indexes.size());
			for (const auto &col_pos : expr_filter.column_indexes) {
				if (!col_pos.IsValid() || col_pos.GetIndex() >= scan.column_ids.size()) {
					throw SerializationException("snapshot scan multi-column filter column position is out of bounds");
				}
				expected_types.push_back(ExpectedConstantType(*bind_data, scan.column_ids[col_pos.GetIndex()]));
			}
			ValidateFilterExpression(
			    context, *expr_filter.expr,
			    [&](const BoundReferenceExpression &ref) {
				    ValidateSnapshotType(ref.GetReturnType());
				    if (ref.Index() >= expected_types.size() || ref.GetReturnType() != expected_types[ref.Index()]) {
					    throw SerializationException(
					        "snapshot scan multi-column filter reference type or index mismatch");
				    }
			    },
			    /*in_select_context=*/true);
		}
	}
}

bool TryFreezeSnapshotScan(ClientContext &context, const PhysicalTableScan &scan, FrozenSnapshotScan &result,
                           string &obstacle) {
	const auto bind_data_ptr = dynamic_cast<MultiFileBindData *>(scan.bind_data.get());
	const auto *multi_file_reader = bind_data_ptr ? bind_data_ptr->multi_file_reader.get() : nullptr;
	if (!bind_data_ptr || !multi_file_reader || !bind_data_ptr->file_list || !bind_data_ptr->interface ||
	    typeid(*multi_file_reader) == typeid(MultiFileReader)) {
		obstacle = StringUtil::Format("only the Coordinator can read %s",
		                              StringUtil::Lower(scan.function.GetName().GetIdentifierName()));
		return false;
	}
	auto &bind_data = *bind_data_ptr;

	EnsureSnapshotScanRegistered(*context.db);
	auto entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    context,
	    QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(), Identifier(SNAPSHOT_SCAN_NAME)),
	    OnEntryNotFound::RETURN_NULL);
	const auto snapshot_fn = entry ? entry->functions.GetFunctionByOffset(0) : nullptr;
	const auto *snapshot_info =
	    snapshot_fn ? dynamic_cast<const TableFunctionMultiFileInfo *>(snapshot_fn->function_info.get()) : nullptr;
	if (!snapshot_fn || !snapshot_info) {
		obstacle = "duckskein_snapshot_scan is not registered";
		return false;
	}

	// Require exact TableFunctionMultiFileWrapper backed by Parquet before touching files so custom interfaces or
	// TableFunctionMultiFileWrapper subclasses with custom FinalizeScan are never frozen (even when empty).
	const auto &interface_ref = *bind_data.interface;
	const auto *wrapper_ptr = dynamic_cast<const TableFunctionMultiFileWrapper *>(&interface_ref);
	const auto *source_tf_data = dynamic_cast<const TableFunctionMultiFileData *>(bind_data.bind_data.get());
	if (!wrapper_ptr || typeid(interface_ref) != typeid(TableFunctionMultiFileWrapper) || !source_tf_data) {
		obstacle = "lakehouse scan uses a custom file reader interface";
		return false;
	}
	const auto &wrapper = *wrapper_ptr;
	if (wrapper.function.bind != snapshot_info->function.bind) {
		obstacle = "lakehouse scan contains a non-Parquet or inlined file reader";
		return false;
	}
	if (source_tf_data->options.named_parameters.contains("encryption_config")) {
		obstacle = "the keys of an encrypted file are only known to the Coordinator";
		return false;
	}

	const auto &global_columns =
	    bind_data.reader_bind.schema.empty() ? bind_data.columns : bind_data.reader_bind.schema;
	MultiFileGlobalState temp_gstate(*bind_data.file_list);
	temp_gstate.file_list.InitializeScan(temp_gstate.file_list_scan);
	temp_gstate.multi_file_reader_state = bind_data.multi_file_reader->InitializeGlobalState(
	    context, bind_data.file_options, bind_data.reader_bind, temp_gstate.file_list, global_columns, scan.column_ids);
	if (temp_gstate.multi_file_reader_state && temp_gstate.multi_file_reader_state->RequiresExtraColumns()) {
		obstacle = "lakehouse scan requires catalog-dependent extra columns";
		return false;
	}
	temp_gstate.column_indexes = scan.column_ids;
	temp_gstate.filters = scan.table_filters.get();
	temp_gstate.op = &scan;
	temp_gstate.global_state = bind_data.interface->InitializeGlobalState(context, bind_data, temp_gstate);

	const auto all_files = bind_data.file_list->GetAllFiles();

	FrozenSnapshotScan frozen;
	frozen.function = BoundTableFunction(snapshot_fn);
	frozen.file_options = bind_data.file_options;
	frozen.reader_bind = bind_data.reader_bind;
	frozen.columns = bind_data.columns;
	frozen.types = bind_data.types;
	frozen.names = bind_data.names;
	frozen.virtual_columns = bind_data.virtual_columns;
	frozen.table_columns = bind_data.table_columns;
	frozen.named_parameters = source_tf_data->options.named_parameters;
	frozen.multi_file_scan = source_tf_data->options.multi_file_scan;

	// Validate and pre-fold schema default_expressions across all four schema containers before MultiFileColumnMapper
	// uses them, keeping Coordinator and Worker deserialization validation symmetric (fresh 64 MiB per container).
	const auto validate_and_freeze = [&](vector<MultiFileColumnDefinition> &cols) {
		idx_t default_bound_chunk_bytes = 0;
		for (auto &col : cols) {
			if (!ValidateAndFreezeDefaultExpressions(context, col, frozen.has_volatile_expression, obstacle,
			                                         default_bound_chunk_bytes)) {
				return false;
			}
		}
		return true;
	};
	if (!validate_and_freeze(frozen.columns) || !validate_and_freeze(frozen.reader_bind.schema) ||
	    !validate_and_freeze(frozen.file_options.schema) || !validate_and_freeze(frozen.file_options.bound_schema)) {
		return false;
	}

	bool captured_file_options = false;
	named_argument_map_t captured_named_parameters;
	idx_t total_deleted_rows = 0;
	bool clear_filename_idx = false;
	unordered_set<idx_t> conflicting_hive_cols;

	// Note: DuckDB's MultiFileReader contract declares custom chunk transforms via RequiresExtraColumns() /
	// reader_data.extra_columns. Subclasses that override FinalizeChunk to mutate already-projected columns without
	// declaring extra columns cannot be detected portably in C++17 without a Core capability seam.
	for (idx_t file_idx = 0; file_idx < all_files.size(); file_idx++) {
		const auto &orig_file = all_files[file_idx];
		if (HasEncryptionKey(orig_file)) {
			obstacle = "the keys of an encrypted file are only known to the Coordinator";
			return false;
		}
		MultiFileReaderData reader_data(orig_file);
		reader_data.reader = bind_data.multi_file_reader->CreateReader(context, *temp_gstate.global_state, orig_file,
		                                                               file_idx, bind_data);
		const auto *file_reader = dynamic_cast<const TableFunctionFileReader *>(reader_data.reader.get());
		if (!file_reader || !StringUtil::CIEquals(file_reader->GetReaderType(), "parquet") ||
		    file_reader->GetFunction().bind != snapshot_info->function.bind) {
			obstacle = "lakehouse scan contains a non-Parquet or inlined file reader";
			return false;
		}
		if (HasEncryptionKey(file_reader->file)) {
			obstacle = "the keys of an encrypted file are only known to the Coordinator";
			return false;
		}
		SerializedParquetOptions file_options_info;
		if (InspectFileOptions(wrapper, *snapshot_info, *file_reader, file_options_info)) {
			if (file_options_info.has_encryption) {
				obstacle = "the keys of an encrypted file are only known to the Coordinator";
				return false;
			}
			if (file_options_info.has_projection_expressions || file_options_info.variant_legacy_encoding) {
				obstacle = "lakehouse scan uses unsupported Parquet reader options";
				return false;
			}
			if (!captured_file_options) {
				captured_named_parameters = std::move(file_options_info.named_parameters);
				for (const auto &kv : captured_named_parameters) {
					frozen.named_parameters[kv.first] = kv.second;
				}
				captured_file_options = true;
			} else if (file_options_info.named_parameters != captured_named_parameters) {
				obstacle = "lakehouse scan has differing per-file Parquet reader options";
				return false;
			}
		}

		// Snapshot the unmodified file schema before InitializeReader appends virtual columns.
		const auto orig_columns = file_reader->GetColumns();
		const bool use_cast_map = file_reader->UseCastMap();

		reader_data.reader->file_list_idx = file_idx;
		const auto init_result = bind_data.multi_file_reader->InitializeReader(
		    reader_data, bind_data, global_columns, scan.column_ids, scan.table_filters.get(), context, temp_gstate);
		if (init_result == ReaderInitializeType::SKIP_READING_FILE) {
			continue;
		}
		if (!reader_data.extra_columns.empty()) {
			obstacle = "lakehouse scan requires per-file catalog-dependent extra columns";
			return false;
		}

		SnapshotFileEntry snapshot_entry;
		snapshot_entry.file = file_reader->file;
		uint64_t size_bytes = UNKNOWN_FILE_BYTES;
		if (!ResolveSnapshotFile(context, scan, bind_data, snapshot_entry.file, size_bytes)) {
			obstacle = "Workers cannot open the files of a scan under the names that the statement uses";
			return false;
		}
		// Preserve the original file_index from the source MultiFileList so pre-open file_index filters evaluate
		// identically on Workers even when earlier files were pruned during freezing.
		if (!snapshot_entry.file.GetFileIndex().IsValid()) {
			snapshot_entry.file.SetFileIndex(orig_file.GetFileIndex().IsValid() ? orig_file.GetFileIndex()
			                                                                    : optional_idx(file_idx));
		}

		if (reader_data.reader->deletion_filter) {
			const auto file_rows = file_reader->GetCardinality();
			if (!file_rows.IsValid()) {
				obstacle = "lakehouse file with deletes has unknown row count";
				return false;
			}
			const idx_t remaining_budget = MAX_FROZEN_DELETED_ROWS - total_deleted_rows;
			if (!ExtractDeletedRows(*reader_data.reader->deletion_filter, file_rows.GetIndex(), remaining_budget,
			                        snapshot_entry.deleted_rows)) {
				obstacle = "lakehouse scan has too many frozen positional deletes";
				return false;
			}
			total_deleted_rows += snapshot_entry.deleted_rows.size();
		}

		unordered_set<idx_t> captured_constants;
		for (const auto &constant_entry : reader_data.constant_map) {
			const auto col_pos = constant_entry.column_idx.GetIndex();
			if (captured_constants.insert(col_pos).second) {
				snapshot_entry.constant_columns.emplace_back(col_pos, constant_entry.value);
			}
		}
		for (idx_t i = 0; i < scan.column_ids.size() && i < reader_data.expressions.size(); i++) {
			if (!scan.column_ids[i].IsVirtualColumn()) {
				continue;
			}
			const auto vid = scan.column_ids[i].GetPrimaryIndex();
			if (IsStandardVirtualColumn(vid) || captured_constants.count(i) > 0) {
				continue;
			}
			if (reader_data.expressions[i] &&
			    reader_data.expressions[i]->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
				captured_constants.insert(i);
				snapshot_entry.constant_columns.emplace_back(
				    i, reader_data.expressions[i]->Cast<BoundConstantExpression>().GetValue());
			} else {
				obstacle = "lakehouse scan requires a non-constant custom virtual column";
				return false;
			}
		}
		// Validate non-trivial expressions produced for this file (both in `expressions` and in `expression_map` where
		// CreateFilters moves filtered column expressions) for session state, serializability, and volatility.
		for (const auto &expr : reader_data.expressions) {
			if (!expr) {
				obstacle = "lakehouse scan produced an empty column expression";
				return false;
			}
			if (!ValidateFileExpression(context, *expr, frozen.has_volatile_expression, obstacle)) {
				return false;
			}
		}
		for (const auto &kv : reader_data.reader->expression_map) {
			if (!kv.second.expression) {
				obstacle = "lakehouse scan produced an empty filter expression";
				return false;
			}
			if (!ValidateFileExpression(context, *kv.second.expression, frozen.has_volatile_expression, obstacle)) {
				return false;
			}
		}
		// Verify that Worker-side SnapshotMultiFileReader (base CreateMapping + frozen constant_columns) will produce
		// the exact same filters, expressions, expression_map, column_indexes, and virtual column bindings.
		if (!VerifyMatchesReferenceMapping(context, scan, bind_data, global_columns, temp_gstate, *file_reader,
		                                   reader_data, orig_columns, use_cast_map, file_idx, snapshot_entry,
		                                   obstacle)) {
			return false;
		}

		// Detect frozen constant overrides that differ from physical path / Hive parsing so Worker pre-open
		// CanSkipFileFromFilters never prunes files using the wrong path value.
		std::map<string, string> parsed_hive;
		bool hive_parsed = false;
		for (const auto &constant : snapshot_entry.constant_columns) {
			if (constant.first >= scan.column_ids.size()) {
				continue;
			}
			const auto col_id = scan.column_ids[constant.first].GetPrimaryIndex();
			if (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILENAME) {
				if (constant.second != Value(snapshot_entry.file.path)) {
					obstacle = "lakehouse scan overrides virtual filename column";
					return false;
				}
			} else if (col_id == MultiFileReader::COLUMN_IDENTIFIER_FILE_INDEX) {
				if (constant.second.IsNull() || constant.second.type() != LogicalType::UBIGINT) {
					obstacle = "lakehouse scan overrides virtual file_index column";
					return false;
				}
				snapshot_entry.file.SetFileIndex(constant.second.GetValue<uint64_t>());
			} else if (frozen.reader_bind.filename_idx.IsValid() &&
			           col_id == frozen.reader_bind.filename_idx.GetIndex() && col_id < frozen.types.size()) {
				if (constant.second != Value(snapshot_entry.file.path)) {
					clear_filename_idx = true;
				}
			} else {
				for (const auto &hp : frozen.reader_bind.hive_partitioning_indexes) {
					if (hp.index != col_id) {
						continue;
					}
					if (!hive_parsed) {
						parsed_hive = HivePartitioning::Parse(snapshot_entry.file.path);
						hive_parsed = true;
					}
					const auto it = parsed_hive.find(hp.value);
					if (it == parsed_hive.end() || bind_data.file_options.GetHivePartitionValue(
					                                   it->second, hp.value, context) != constant.second) {
						conflicting_hive_cols.insert(hp.index);
					}
					break;
				}
			}
		}

		if (!frozen.path_to_entry.emplace(snapshot_entry.file.path, frozen.entries.size()).second) {
			obstacle = "a scan reads the same file more than once";
			return false;
		}
		frozen.files.push_back(ScanFile {snapshot_entry.file, size_bytes});
		frozen.entries.push_back(std::move(snapshot_entry));
	}

	if (clear_filename_idx && frozen.reader_bind.filename_idx.IsValid()) {
		const auto old_idx = frozen.reader_bind.filename_idx.GetIndex();
		frozen.reader_bind.filename_idx.SetInvalid();
		frozen.file_options.filename = false;
		EnsureSchemaCoversColumn(frozen, old_idx);
	}
	if (!conflicting_hive_cols.empty()) {
		auto &hive = frozen.reader_bind.hive_partitioning_indexes;
		hive.erase(
		    std::remove_if(hive.begin(), hive.end(),
		                   [&](const HivePartitioningIndex &hp) { return conflicting_hive_cols.count(hp.index) > 0; }),
		    hive.end());
		frozen.file_options.hive_partitioning = false;
		for (const auto col_idx : conflicting_hive_cols) {
			EnsureSchemaCoversColumn(frozen, col_idx);
		}
	}

	const auto param_obstacle = FindNamedParameterObstacle(snapshot_info->function, frozen.named_parameters);
	if (!param_obstacle.empty()) {
		obstacle = param_obstacle;
		return false;
	}

	result = std::move(frozen);
	return true;
}

idx_t CountSnapshotFileRowGroups(ClientContext &context, FrozenSnapshotScan &frozen, const OpenFileInfo &file) {
	const auto *info = dynamic_cast<const TableFunctionMultiFileInfo *>(frozen.function.function_info.get());
	if (!info || !info->function.get_partition_stats) {
		return 1;
	}
	TableFunctionMultiFileWrapper wrapper(info->function, info->settings);
	TableFunctionFileReaderOptions reader_options;
	reader_options.named_parameters = frozen.named_parameters;
	reader_options.multi_file_scan = frozen.multi_file_scan;
	auto reader = wrapper.CreateReader(context, file, reader_options, frozen.file_options);
	const auto *file_reader = dynamic_cast<const TableFunctionFileReader *>(reader.get());
	if (!file_reader || !file_reader->bind_data || !file_reader->GetFunction().get_partition_stats) {
		return 1;
	}
	const BoundTableFunction bound_function(file_reader->GetFunction());
	GetPartitionStatsInput stats_input(bound_function, file_reader->bind_data.get());
	const auto stats = bound_function.get_partition_stats(context, stats_input);
	const auto it = frozen.path_to_entry.find(file.path);
	if (it != frozen.path_to_entry.end() && !stats.empty()) {
		auto &offsets = frozen.entries[it->second].row_group_offsets;
		offsets.clear();
		offsets.reserve(stats.size() + 1);
		idx_t running = 0;
		offsets.push_back(0);
		for (const auto &rg_stat : stats) {
			if (rg_stat.row_start.IsValid()) {
				running = rg_stat.row_start.GetIndex();
			}
			running += rg_stat.count;
			offsets.push_back(running);
		}
	}
	return MaxValue<idx_t>(1, stats.size());
}

unique_ptr<FunctionData> MakeSnapshotBindData(const FrozenSnapshotScan &frozen,
                                              const shared_ptr<MultiFileList> &part_files) {
	const auto &info = frozen.function.function_info->Cast<TableFunctionMultiFileInfo>();
	vector<SnapshotFileEntry> worker_entries;
	const auto part = part_files->GetAllFiles();
	worker_entries.reserve(part.size());
	for (const auto &part_file : part) {
		optional_idx entry_idx;
		const auto it = frozen.path_to_entry.find(part_file.path);
		if (it != frozen.path_to_entry.end()) {
			entry_idx = it->second;
		} else {
			for (idx_t i = 0; i < frozen.entries.size(); i++) {
				if (frozen.entries[i].file.path == part_file.path) {
					entry_idx = i;
					break;
				}
			}
		}
		if (!entry_idx.IsValid()) {
			throw InternalException("snapshot scan file missing from frozen snapshot entries");
		}
		SnapshotFileEntry worker_entry = frozen.entries[entry_idx.GetIndex()];
		worker_entry.file = part_file;
		const auto part_rg = part_file.GetRowGroups();
		if (part_rg && !worker_entry.deleted_rows.empty() && !worker_entry.row_group_offsets.empty()) {
			const auto &rg = *part_rg;
			if (rg.start <= rg.end && rg.end < worker_entry.row_group_offsets.size()) {
				const idx_t start_row = worker_entry.row_group_offsets[rg.start];
				const idx_t end_row = worker_entry.row_group_offsets[rg.end];
				auto first =
				    std::lower_bound(worker_entry.deleted_rows.begin(), worker_entry.deleted_rows.end(), start_row);
				auto last = std::lower_bound(first, worker_entry.deleted_rows.end(), end_row);
				worker_entry.deleted_rows = vector<idx_t>(first, last);
			}
		}
		worker_entries.push_back(std::move(worker_entry));
	}
	auto result = make_uniq<MultiFileBindData>();
	result->file_list = part_files;
	result->multi_file_reader = make_uniq<SnapshotMultiFileReader>(std::move(worker_entries), frozen.virtual_columns);
	result->interface = make_uniq<TableFunctionMultiFileWrapper>(info.function, info.settings);
	result->file_options = frozen.file_options;
	result->reader_bind = frozen.reader_bind;
	result->columns = frozen.columns;
	result->types = frozen.types;
	result->names = frozen.names;
	result->virtual_columns = frozen.virtual_columns;
	result->table_columns = frozen.table_columns;

	auto data = make_uniq<TableFunctionMultiFileData>();
	data->options.named_parameters = frozen.named_parameters;
	data->options.multi_file_scan = frozen.multi_file_scan;
	result->bind_data = std::move(data);
	return std::move(result);
}

} // namespace duckskein
} // namespace duckdb
