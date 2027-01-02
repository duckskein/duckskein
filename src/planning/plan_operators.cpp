#include "duckskein/planning/plan_operators.hpp"

#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_limited_distinct.hpp"
#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_streaming_window.hpp"
#include "duckdb/execution/operator/aggregate/physical_ungrouped_aggregate.hpp"
#include "duckdb/execution/operator/aggregate/physical_window.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/helper/physical_limit.hpp"
#include "duckdb/execution/operator/helper/physical_streaming_limit.hpp"
#include "duckdb/execution/operator/join/physical_blockwise_nl_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/order/physical_order.hpp"
#include "duckdb/execution/operator/order/physical_top_n.hpp"
#include "duckdb/execution/operator/persistent/physical_copy_to_file.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/projection/physical_unnest.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/operator/scan/physical_expression_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_codec.hpp"
#include "duckdb/function/cast/bound_cast_data.hpp"
#include "duckdb/function/function_serialization.hpp"
#include "duckdb/function/lambda_functions.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckskein/exchange/exchange_source.hpp"

#include <typeinfo>

namespace duckdb {
namespace duckskein {

namespace {

// Larger constant collections stay on the Coordinator, since they would travel inside the plan.
constexpr idx_t MAX_CONSTANT_ROWS = 10000;
// A guess for values without a fixed size
constexpr idx_t VARIABLE_SIZE_BYTES = 32;

using ExpressionPredicate = std::function<bool(const Expression &)>;

bool AnyOf(const vector<unique_ptr<Expression>> &expressions, const ExpressionPredicate &matches) {
	return std::any_of(expressions.begin(), expressions.end(),
	                   [&](const unique_ptr<Expression> &expression) { return matches(*expression); });
}

bool AnyOf(const vector<BoundOrderByNode> &orders, const ExpressionPredicate &matches) {
	return std::any_of(orders.begin(), orders.end(),
	                   [&](const BoundOrderByNode &order) { return matches(*order.expression); });
}

bool AnyOf(const BoundLimitNode &limit, const ExpressionPredicate &matches) {
	return limit.GetExpression() && matches(*limit.GetExpression());
}

bool AnyOf(const TableFilterSet &filters, const ExpressionPredicate &matches) {
	const auto filter_matches = [&](const TableFilter &filter) {
		return filter.filter_type == TableFilterType::EXPRESSION_FILTER &&
		       matches(*filter.Cast<ExpressionFilter>().expr);
	};
	for (const auto &entry : filters) {
		if (filter_matches(entry.Filter())) {
			return true;
		}
	}
	const auto &multi_column = filters.GetMultiColumnFilters();
	return std::any_of(multi_column.begin(), multi_column.end(),
	                   [&](const unique_ptr<TableFilter> &filter) { return filter_matches(*filter); });
}

bool AnyOf(const PhysicalComparisonJoin &join, const ExpressionPredicate &matches) {
	return (join.predicate && matches(*join.predicate)) ||
	       std::any_of(join.conditions.begin(), join.conditions.end(), [&](const JoinCondition &condition) {
		       return condition.IsComparison() ? matches(condition.GetLHS()) || matches(condition.GetRHS())
		                                       : matches(condition.GetJoinExpression());
	       });
}

// Whether an expression matches that `op` evaluates itself. Only knows the operators that Workers can run.
bool AnyExpressionOf(const PhysicalOperator &op, const ExpressionPredicate &matches) {
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN: {
		const auto &filters = op.Cast<PhysicalTableScan>().table_filters;
		return filters && AnyOf(*filters, matches);
	}
	case PhysicalOperatorType::EXPRESSION_SCAN: {
		const auto &rows = op.Cast<PhysicalExpressionScan>().expressions;
		return std::any_of(rows.begin(), rows.end(),
		                   [&](const vector<unique_ptr<Expression>> &row) { return AnyOf(row, matches); });
	}
	case PhysicalOperatorType::FILTER:
		return matches(*op.Cast<PhysicalFilter>().expression);
	case PhysicalOperatorType::PROJECTION:
		return AnyOf(op.Cast<PhysicalProjection>().select_list, matches);
	case PhysicalOperatorType::UNNEST:
		return AnyOf(op.Cast<PhysicalUnnest>().select_list, matches);
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN:
		return AnyOf(static_cast<const PhysicalComparisonJoin &>(op), matches);
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
		return matches(*op.Cast<PhysicalBlockwiseNLJoin>().condition);
	case PhysicalOperatorType::HASH_GROUP_BY: {
		const auto &data = op.Cast<PhysicalHashAggregate>().grouped_aggregate_data;
		return AnyOf(data.groups, matches) || AnyOf(data.aggregates, matches);
	}
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY: {
		const auto &aggregate = op.Cast<PhysicalPerfectHashAggregate>();
		return AnyOf(aggregate.groups, matches) || AnyOf(aggregate.aggregates, matches);
	}
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
		return AnyOf(op.Cast<PhysicalUngroupedAggregate>().aggregates, matches);
	case PhysicalOperatorType::LIMITED_DISTINCT: {
		const auto &distinct = op.Cast<PhysicalLimitedDistinct>();
		return AnyOf(distinct.groups, matches) || AnyOf(distinct.aggregates, matches);
	}
	case PhysicalOperatorType::TOP_N:
		return AnyOf(op.Cast<PhysicalTopN>().orders, matches);
	case PhysicalOperatorType::ORDER_BY:
		return AnyOf(op.Cast<PhysicalOrder>().orders, matches);
	case PhysicalOperatorType::LIMIT: {
		const auto &limit = op.Cast<PhysicalLimit>();
		return AnyOf(limit.limit_val, matches) || AnyOf(limit.offset_val, matches);
	}
	case PhysicalOperatorType::STREAMING_LIMIT: {
		const auto &limit = op.Cast<PhysicalStreamingLimit>();
		return AnyOf(limit.limit_val, matches) || AnyOf(limit.offset_val, matches);
	}
	case PhysicalOperatorType::WINDOW:
		return AnyOf(op.Cast<PhysicalWindow>().select_list, matches);
	case PhysicalOperatorType::STREAMING_WINDOW:
		return AnyOf(op.Cast<PhysicalStreamingWindow>().select_list, matches);
	case PhysicalOperatorType::COPY_TO_FILE: {
		const auto &copy = op.Cast<PhysicalCopyToFile>();
		return (copy.partition_path_expression && matches(*copy.partition_path_expression)) ||
		       AnyOf(copy.order_columns, matches);
	}
	default:
		return false;
	}
}

// Returns what an expression needs that only the Coordinator has, or an empty string.
string FindLocalState(const Expression &expression) {
	// The functions that a client registers through the C API carry an object of this process.
	bool is_registered_here = false;
	switch (expression.GetExpressionClass()) {
	case ExpressionClass::BOUND_FUNCTION: {
		const auto &call = expression.Cast<BoundFunctionExpression>();
		const auto &function = call.Function();
		if (IsSessionFunction(function.GetName().GetIdentifierName())) {
			return "a function uses the state of the session";
		}
		if (function.HasBindLambdaCallback() && call.BindInfo()) {
			// The body of a lambda is not a child of the call.
			const auto body = call.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
			const auto local_state = body ? FindLocalState(*body) : string();
			if (!local_state.empty()) {
				return local_state;
			}
		}
		is_registered_here = function.HasExtraFunctionInfo();
		break;
	}
	case ExpressionClass::BOUND_AGGREGATE:
		is_registered_here = expression.Cast<BoundAggregateExpression>().Function().HasExtraFunctionInfo();
		break;
	case ExpressionClass::BOUND_WINDOW: {
		const auto &aggregate = expression.Cast<BoundWindowExpression>().AggregateFunction();
		is_registered_here = aggregate && aggregate->HasExtraFunctionInfo();
		break;
	}
	default:
		break;
	}
	if (is_registered_here) {
		return "a function is only registered in this process";
	}
	string result;
	ExpressionIterator::EnumerateChildren(expression, [&](const Expression &child) {
		if (result.empty()) {
			result = FindLocalState(child);
		}
	});
	return result;
}

bool BoundCastInfoMatches(const BoundCastInfo &orig_cast, const BoundCastInfo &rest_cast) {
	if (orig_cast.HasInitLocalState() != rest_cast.HasInitLocalState() ||
	    orig_cast.GetStability() != rest_cast.GetStability()) {
		return false;
	}
	const auto orig_data = orig_cast.GetCastData();
	const auto rest_data = rest_cast.GetCastData();
	if ((orig_data != nullptr) != (rest_data != nullptr)) {
		return false;
	}
	if (!orig_cast.Equals(rest_cast) && !(orig_cast.IsNopCast() && rest_cast.IsNopCast())) {
		return false;
	}
	if (!orig_data) {
		return true;
	}
	const auto &orig_ref = *orig_data;
	const auto &rest_ref = *rest_data;
	if (typeid(orig_ref) != typeid(rest_ref)) {
		return false;
	}
	if (const auto *orig_list = dynamic_cast<const ListBoundCastData *>(orig_data.get())) {
		return BoundCastInfoMatches(orig_list->child_cast_info, rest_data->Cast<ListBoundCastData>().child_cast_info);
	}
	if (const auto *orig_arr = dynamic_cast<const ArrayBoundCastData *>(orig_data.get())) {
		return BoundCastInfoMatches(orig_arr->child_cast_info, rest_data->Cast<ArrayBoundCastData>().child_cast_info);
	}
	if (const auto *orig_struct = dynamic_cast<const StructBoundCastData *>(orig_data.get())) {
		const auto &rest_struct = rest_data->Cast<StructBoundCastData>();
		if (orig_struct->target != rest_struct.target || orig_struct->source_indexes != rest_struct.source_indexes ||
		    orig_struct->target_indexes != rest_struct.target_indexes ||
		    orig_struct->target_null_indexes != rest_struct.target_null_indexes ||
		    orig_struct->child_cast_info.size() != rest_struct.child_cast_info.size()) {
			return false;
		}
		for (idx_t i = 0; i < orig_struct->child_cast_info.size(); i++) {
			if (!BoundCastInfoMatches(orig_struct->child_cast_info[i], rest_struct.child_cast_info[i])) {
				return false;
			}
		}
		return true;
	}
	if (const auto *orig_map = dynamic_cast<const MapBoundCastData *>(orig_data.get())) {
		const auto &rest_map = rest_data->Cast<MapBoundCastData>();
		return BoundCastInfoMatches(orig_map->key_cast, rest_map.key_cast) &&
		       BoundCastInfoMatches(orig_map->value_cast, rest_map.value_cast);
	}
	if (const auto *orig_s2m = dynamic_cast<const StructToMapBoundCastData *>(orig_data.get())) {
		const auto &rest_s2m = rest_data->Cast<StructToMapBoundCastData>();
		if (!BoundCastInfoMatches(orig_s2m->key_cast, rest_s2m.key_cast) ||
		    orig_s2m->value_casts.size() != rest_s2m.value_casts.size()) {
			return false;
		}
		for (idx_t i = 0; i < orig_s2m->value_casts.size(); i++) {
			if (!BoundCastInfoMatches(orig_s2m->value_casts[i], rest_s2m.value_casts[i])) {
				return false;
			}
		}
		return true;
	}
	return true;
}

// Verifies that a deserialized BoundCastExpression preserves the original BoundCastInfo (catching custom
// unregistered cast callbacks—including nested container child casts—such as Iceberg's floating sort/partition casts
// and TIMESTAMP_NS floor casts, which CastFunctionSerialize drops and rebinds to default SQL casts on Workers).
bool BoundCastRestoresEquivalently(ClientContext &context, const BoundFunctionExpression &orig_fn,
                                   const BoundFunctionExpression &rest_fn) {
	if (!BoundCastExpression::HasValidBindData(orig_fn) || !BoundCastExpression::HasValidBindData(rest_fn)) {
		return false;
	}
	const auto &orig_cast = BoundCastExpression::GetBoundCast(orig_fn);
	const auto &rest_cast = BoundCastExpression::GetBoundCast(rest_fn);
	if (BoundCastInfoMatches(orig_cast, rest_cast)) {
		return true;
	}
	// Built-in integral casts may be narrowed in-place by StatisticsPropagator to UncheckedNumericCast while
	// retaining PropagateNumericCastStatistics; re-apply statistics propagation on the restored cast to compare.
	if (!orig_cast.GetCastData() && !rest_cast.GetCastData() && orig_cast.HasStatisticsCallback() &&
	    rest_cast.HasStatisticsCallback()) {
		const auto src = BoundCastExpression::SourceType(orig_fn);
		const auto dst = BoundCastExpression::TargetType(orig_fn);
		if (src.IsIntegral() && dst.IsIntegral() && src.id() != LogicalTypeId::BOOLEAN &&
		    dst.id() != LogicalTypeId::BOOLEAN) {
			auto narrowed = rest_cast.Copy();
			narrowed.PropagateStatistics(src, dst, BaseStatistics::FromConstant(Value::Numeric(src, 0)), &context);
			return BoundCastInfoMatches(orig_cast, narrowed);
		}
	}
	return false;
}

bool HasRestoredCastMismatch(ClientContext &context, const Expression &orig, const Expression &restored) {
	if (orig.GetExpressionClass() != restored.GetExpressionClass()) {
		return true;
	}
	if (BoundCastExpression::IsCast(orig)) {
		if (!BoundCastExpression::IsCast(restored) ||
		    !BoundCastRestoresEquivalently(context, orig.Cast<BoundFunctionExpression>(),
		                                   restored.Cast<BoundFunctionExpression>())) {
			return true;
		}
	}
	if (orig.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		const auto &orig_fn = orig.Cast<BoundFunctionExpression>();
		const auto &rest_fn = restored.Cast<BoundFunctionExpression>();
		if (orig_fn.Function().HasBindLambdaCallback()) {
			if ((orig_fn.BindInfo() != nullptr) != (rest_fn.BindInfo() != nullptr)) {
				return true;
			}
			if (orig_fn.BindInfo()) {
				const auto orig_body = orig_fn.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
				const auto rest_body = rest_fn.BindInfo()->Cast<LambdaFunctionData>().GetLambdaExpression();
				if ((orig_body != nullptr) != (rest_body != nullptr)) {
					return true;
				}
				if (orig_body && HasRestoredCastMismatch(context, *orig_body, *rest_body)) {
					return true;
				}
			}
		}
	}
	vector<const Expression *> orig_children;
	vector<const Expression *> rest_children;
	ExpressionIterator::EnumerateChildren(orig, [&](const Expression &child) { orig_children.push_back(&child); });
	ExpressionIterator::EnumerateChildren(restored, [&](const Expression &child) { rest_children.push_back(&child); });
	if (orig_children.size() != rest_children.size()) {
		return true;
	}
	for (idx_t i = 0; i < orig_children.size(); i++) {
		if (HasRestoredCastMismatch(context, *orig_children[i], *rest_children[i])) {
			return true;
		}
	}
	return false;
}

// Returns why a Worker cannot evaluate an expression, or an empty string if it can.
string FindWorkerObstacle(ClientContext &context, const Expression &expression) {
	// The operator around the expression nests, too, but only a few levels.
	constexpr idx_t MAX_NESTING_LEVEL = PhysicalPlanCodec::MAX_NESTING_LEVEL - 16;
	const auto local_state = FindLocalState(expression);
	if (!local_state.empty()) {
		return local_state;
	}
	// Only a trial shows whether another process can restore all functions as they are.
	SerializationOptions options;
	options.storage_compatibility = StorageCompatibility::Latest();
	MemoryStream stream;
	unique_ptr<Expression> restored;
	try {
		StrictFunctionSerialization encoded_functions;
		BinarySerializer serializer(stream, options);
		serializer.GetSerializationData().Set<ClientContext &>(context);
		serializer.GetSerializationData().SetCustom(encoded_functions);
		serializer.Begin();
		expression.Serialize(serializer);
		serializer.End();

		stream.Rewind();
		bound_parameter_map_t parameters;
		StrictFunctionSerialization restored_functions;
		BinaryDeserializer deserializer(stream);
		deserializer.SetMaxNestingLevel(MAX_NESTING_LEVEL);
		deserializer.Set<ClientContext &>(context);
		deserializer.Set<bound_parameter_map_t &>(parameters);
		deserializer.GetSerializationData().SetCustom(restored_functions);
		deserializer.Begin();
		restored = Expression::Deserialize(deserializer);
		deserializer.End();
	} catch (const std::exception &ex) {
		const ErrorData error(ex);
		switch (error.Type()) {
		case ExceptionType::NOT_IMPLEMENTED:
		case ExceptionType::SERIALIZATION:
		// The planner also uses functions that are not in the catalog.
		case ExceptionType::CATALOG:
			return error.RawMessage();
		default:
			throw;
		}
	}
	if (!restored || HasRestoredCastMismatch(context, expression, *restored)) {
		return "a cast uses a custom function that Workers cannot restore";
	}
	return string();
}

struct EncryptionConfigFound {};

// No-op Serializer base for lightweight structural inspection without allocating output buffers.
class NullSerializer : public Serializer {
protected:
	void OnOptionalPropertyEnd(bool) override {
	}
	void OnObjectEnd() override {
	}
	void OnListEnd() override {
	}
	void OnNullableEnd() override {
	}
	void WriteNull() override {
	}
	virtual void OnNonNullValue() {
	}
	void WriteValue(bool) override {
		OnNonNullValue();
	}
	void WriteValue(uint8_t) override {
		OnNonNullValue();
	}
	void WriteValue(int8_t) override {
		OnNonNullValue();
	}
	void WriteValue(uint16_t) override {
		OnNonNullValue();
	}
	void WriteValue(int16_t) override {
		OnNonNullValue();
	}
	void WriteValue(uint32_t) override {
		OnNonNullValue();
	}
	void WriteValue(int32_t) override {
		OnNonNullValue();
	}
	void WriteValue(uint64_t) override {
		OnNonNullValue();
	}
	void WriteValue(int64_t) override {
		OnNonNullValue();
	}
	void WriteValue(hugeint_t) override {
		OnNonNullValue();
	}
	void WriteValue(uhugeint_t) override {
		OnNonNullValue();
	}
	void WriteValue(float) override {
		OnNonNullValue();
	}
	void WriteValue(double) override {
		OnNonNullValue();
	}
	void WriteValue(const string_t) override {
		OnNonNullValue();
	}
	void WriteValue(const string &) override {
		OnNonNullValue();
	}
	void WriteValue(const char *) override {
		OnNonNullValue();
	}
	void WriteDataPtr(const_data_ptr_t, idx_t) override {
		OnNonNullValue();
	}
};

// Intercepts serialized properties without allocating output buffers to detect non-null encryption_config fields.
class EncryptionPropertyDetector : public NullSerializer {
protected:
	void OnPropertyBegin(const field_id_t, const char *tag) override {
		watching_property = tag && StringUtil::CIEquals(tag, "encryption_config");
	}
	void OnPropertyEnd() override {
		watching_property = false;
	}
	void OnOptionalPropertyBegin(const field_id_t, const char *tag, bool present) override {
		if (present && tag && StringUtil::CIEquals(tag, "encryption_config")) {
			throw EncryptionConfigFound();
		}
		watching_property = false;
	}
	void OnObjectBegin() override {
		if (watching_property) {
			throw EncryptionConfigFound();
		}
	}
	void OnListBegin(idx_t) override {
		if (watching_property) {
			throw EncryptionConfigFound();
		}
	}
	void OnNullableBegin(bool present) override {
		if (watching_property && present) {
			throw EncryptionConfigFound();
		}
		watching_property = false;
	}
	void WriteNull() override {
		watching_property = false;
	}
	void OnNonNullValue() override {
		if (watching_property) {
			throw EncryptionConfigFound();
		}
	}

private:
	bool watching_property = false;
};

// Extracts encryption, ParquetOptions named parameters, projection expressions, and legacy flags from
// `ReadSingleParquetFileData` without depending on Parquet internal headers.
class ParquetBindDataInspector : public NullSerializer {
public:
	ParquetBindDataInspector() {
		options.serialize_enum_as_string = true;
		options.serialize_default_values = true;
	}

	SerializedParquetOptions result;

protected:
	void OnPropertyBegin(const field_id_t field_id, const char *) override {
		if (depth == 0) {
			entering_options = field_id == 101;
			watching_projection_expressions = field_id == 106;
			watching_variant_legacy = field_id == 107;
		} else if (in_options && depth == 1) {
			option_field = field_id;
		}
	}
	void OnPropertyEnd() override {
		if (depth == 0) {
			entering_options = false;
			watching_projection_expressions = false;
			watching_variant_legacy = false;
		} else if (in_options && depth == 1) {
			option_field = 0;
		}
	}
	void OnOptionalPropertyBegin(const field_id_t field_id, const char *tag, bool) override {
		OnPropertyBegin(field_id, tag);
	}
	void OnOptionalPropertyEnd(bool) override {
		OnPropertyEnd();
	}
	void OnObjectBegin() override {
		depth++;
		if (depth == 1 && entering_options) {
			in_options = true;
			entering_options = false;
		}
	}
	void OnObjectEnd() override {
		if (depth == 1 && in_options) {
			in_options = false;
			option_field = 0;
		}
		depth--;
	}
	void OnListBegin(idx_t count) override {
		if (depth == 0 && watching_projection_expressions && count > 0) {
			result.has_projection_expressions = true;
		}
	}
	void OnNullableBegin(bool present) override {
		if (in_options && depth == 1 && option_field == 104 && present) {
			result.has_encryption = true;
		}
	}
	void WriteValue(bool value) override {
		if (depth == 0 && watching_variant_legacy) {
			result.variant_legacy_encoding = value;
		} else if (in_options && depth == 1) {
			if (option_field == 100) {
				result.named_parameters[Identifier("binary_as_string")] = Value::BOOLEAN(value);
			} else if (option_field == 107) {
				result.named_parameters[Identifier("can_have_nan")] = Value::BOOLEAN(value);
			}
		}
	}
	void WriteValue(const char *value) override {
		if (!in_options || depth != 1 || !value) {
			return;
		}
		if (option_field == 108) {
			result.named_parameters[Identifier("prefetch_strategy")] = Value(string(value));
		} else if (option_field == 109) {
			result.named_parameters[Identifier("utf8_validation")] = Value(string(value));
		} else if (option_field == 110) {
			result.named_parameters[Identifier("int96_as")] = Value(string(value));
		}
	}

private:
	idx_t depth = 0;
	bool entering_options = false;
	bool in_options = false;
	bool watching_projection_expressions = false;
	bool watching_variant_legacy = false;
	field_id_t option_field = 0;
};

} // namespace

bool IsSessionFunction(const string &name) {
	static const case_insensitive_set_t SESSION_FUNCTIONS = {"nextval",
	                                                         "currval",
	                                                         "setval",
	                                                         "setseed",
	                                                         "getvariable",
	                                                         "current_setting",
	                                                         "current_database",
	                                                         "current_schema",
	                                                         "current_schemas",
	                                                         "in_search_path",
	                                                         "current_query",
	                                                         "current_query_id",
	                                                         "current_connection_id",
	                                                         "txid_current",
	                                                         "current_transaction_id",
	                                                         "getenv",
	                                                         "write_log"};
	return SESSION_FUNCTIONS.count(name) > 0;
}

bool HasSerializedEncryptionConfig(const std::function<void(Serializer &)> &serialize_fn) {
	EncryptionPropertyDetector detector;
	try {
		serialize_fn(detector);
	} catch (const EncryptionConfigFound &) {
		return true;
	}
	return false;
}

SerializedParquetOptions InspectSerializedParquetOptions(const std::function<void(Serializer &)> &serialize_fn) {
	ParquetBindDataInspector inspector;
	serialize_fn(inspector);
	return std::move(inspector.result);
}

void CollectTableScans(PhysicalOperator &op, vector<reference<PhysicalTableScan>> &scans) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		scans.push_back(op.Cast<PhysicalTableScan>());
	}
	for (auto &child : op.children) {
		CollectTableScans(child.get(), scans);
	}
}

void CollectHashJoins(PhysicalOperator &op, vector<reference<PhysicalHashJoin>> &joins) {
	if (op.type == PhysicalOperatorType::HASH_JOIN) {
		joins.push_back(op.Cast<PhysicalHashJoin>());
	}
	for (auto &child : op.children) {
		CollectHashJoins(child.get(), joins);
	}
}

string FindExpressionObstacle(ClientContext &context, const Expression &expression) {
	return FindWorkerObstacle(context, expression);
}

string FindExpressionObstacle(ClientContext &context, const PhysicalOperator &op) {
	string obstacle;
	AnyExpressionOf(op, [&](const Expression &expression) {
		obstacle = FindWorkerObstacle(context, expression);
		return !obstacle.empty();
	});
	return obstacle;
}

string FindWorkerObstacle(ClientContext &context, const PhysicalOperator &op) {
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN: {
		const auto &scan = op.Cast<PhysicalTableScan>();
		if (!TryGetExchangeSource(scan) && !TableFunctionMultiFileWrapper::CanSerializeBindData(scan.bind_data.get())) {
			return StringUtil::Format("only the Coordinator can read %s",
			                          StringUtil::Lower(scan.function.GetName().GetIdentifierName()));
		}
		break;
	}
	case PhysicalOperatorType::COLUMN_DATA_SCAN:
		if (op.Cast<PhysicalColumnDataScan>().collection->Count() > MAX_CONSTANT_ROWS) {
			return "a list of values is too long to be sent to the Workers";
		}
		break;
	case PhysicalOperatorType::DUMMY_SCAN:
	case PhysicalOperatorType::EMPTY_RESULT:
	case PhysicalOperatorType::EXPRESSION_SCAN:
	case PhysicalOperatorType::FILTER:
	case PhysicalOperatorType::PROJECTION:
	case PhysicalOperatorType::SECURE_VIEW:
	case PhysicalOperatorType::UNNEST:
	case PhysicalOperatorType::HASH_JOIN:
	case PhysicalOperatorType::NESTED_LOOP_JOIN:
	case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
	case PhysicalOperatorType::IE_JOIN:
	case PhysicalOperatorType::ASOF_JOIN:
	case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
	case PhysicalOperatorType::CROSS_PRODUCT:
	case PhysicalOperatorType::HASH_GROUP_BY:
	case PhysicalOperatorType::PERFECT_HASH_GROUP_BY:
	case PhysicalOperatorType::UNGROUPED_AGGREGATE:
	case PhysicalOperatorType::LIMITED_DISTINCT:
	case PhysicalOperatorType::TOP_N:
	case PhysicalOperatorType::ORDER_BY:
	case PhysicalOperatorType::LIMIT:
	case PhysicalOperatorType::STREAMING_LIMIT:
	case PhysicalOperatorType::WINDOW:
	case PhysicalOperatorType::STREAMING_WINDOW:
	case PhysicalOperatorType::UNION:
		break;
	default:
		return StringUtil::Format("only the Coordinator can run the operator %s", PhysicalOperatorToString(op.type));
	}
	return FindExpressionObstacle(context, op);
}

bool IsVolatile(const PhysicalOperator &op) {
	return AnyExpressionOf(op, [](const Expression &expression) { return expression.IsVolatile(); });
}

bool NeedsOrderedInput(const PhysicalOperator &op, idx_t child, bool order_matters) {
	if (op.type == PhysicalOperatorType::COPY_TO_FILE) {
		// It always claims to depend on the order, but only writes with several threads if the order may be lost.
		return !op.ParallelSink();
	}
	const bool fills_cte = op.type == PhysicalOperatorType::CTE && child == 0;
	if (op.IsSink() && (op.IsSource() || fills_cte)) {
		return !op.ParallelSink() || op.SinkOrderDependent() || op.RequiredPartitionInfo().RequiresBatchIndex();
	}
	if (op.type == PhysicalOperatorType::STREAMING_LIMIT) {
		return !op.Cast<PhysicalStreamingLimit>().parallel;
	}
	switch (op.OperatorOrder()) {
	case OrderPreservationType::NO_ORDER:
		return false;
	case OrderPreservationType::FIXED_ORDER:
		return true;
	default:
		return order_matters;
	}
}

bool ReadsFiles(const LogicalOperator &op) {
	return op.type == LogicalOperatorType::LOGICAL_GET &&
	       dynamic_cast<const MultiFileBindData *>(op.Cast<LogicalGet>().bind_data.get());
}

bool IsNarrowerInteger(const LogicalType &from, const LogicalType &to) {
	return from.IsIntegral() && to.IsIntegral() && Value::MinimumValue(from).DefaultTryCastAs(to) &&
	       Value::MaximumValue(from).DefaultTryCastAs(to);
}

bool HashAlike(const LogicalType &left, const LogicalType &right) {
	return left == right ||
	       (IsNarrowerInteger(left, LogicalType::BIGINT) && IsNarrowerInteger(right, LogicalType::BIGINT));
}

bool NeedsWidenedHash(const LogicalType &type) {
	return type != LogicalType::BIGINT && HashAlike(type, LogicalType::BIGINT);
}

// The hash tables of the consumer use the low and the high bits of the same hash. If the rows of a consumer agreed on
// some of these bits, they would collide there.
idx_t SelectPartitionConsumer(hash_t hash, idx_t consumer_count) {
	return ((hash * 0x9E3779B97F4A7C15ULL) >> 32) % consumer_count;
}

optional_idx GetSourceColumn(const Expression &expression) {
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_REF) {
		return expression.Cast<BoundReferenceExpression>().Index();
	}
	if (BoundCastExpression::IsCast(expression)) {
		const auto &child = BoundCastExpression::Child(expression.Cast<BoundFunctionExpression>());
		if (IsNarrowerInteger(child.GetReturnType(), expression.GetReturnType())) {
			return GetSourceColumn(child);
		}
	}
	return optional_idx();
}

double EstimateValueBytes(const LogicalType &type) {
	const auto physical_type = type.InternalType();
	return static_cast<double>(TypeIsConstantSize(physical_type) ? GetTypeIdSize(physical_type) : VARIABLE_SIZE_BYTES);
}

double MaxBroadcastBytes(ClientContext &context) {
	constexpr double HARD_LIMIT_BYTES = 256.0 * 1024.0 * 1024.0;
	constexpr double MEMORY_FRACTION = 8.0;
	const auto max_memory = static_cast<double>(BufferManager::GetBufferManager(context).GetMaxMemory());
	return MinValue(HARD_LIMIT_BYTES, max_memory / MEMORY_FRACTION);
}

double MaxQueryBroadcastBytes(ClientContext &context) {
	constexpr double QUERY_MEMORY_FRACTION = 4.0;
	const auto max_memory = static_cast<double>(BufferManager::GetBufferManager(context).GetMaxMemory());
	return MinValue(max_memory / QUERY_MEMORY_FRACTION, 2.0 * MaxBroadcastBytes(context));
}

idx_t LowCardinalityKeyThreshold(idx_t worker_count) {
	return MaxValue<idx_t>(4, worker_count / 2);
}

double EstimateBytes(const PhysicalOperator &op) {
	double row_bytes = 0;
	for (const auto &type : op.types) {
		row_bytes += EstimateValueBytes(type);
	}
	return static_cast<double>(op.estimated_cardinality) * row_bytes;
}

bool CanReplicate(JoinType type, JoinSide side) {
	switch (type) {
	case JoinType::INNER:
		return true;
	case JoinType::LEFT:
	case JoinType::SEMI:
	case JoinType::ANTI:
	case JoinType::MARK:
	case JoinType::SINGLE:
		return side == JoinSide::RIGHT;
	case JoinType::RIGHT:
	case JoinType::RIGHT_SEMI:
	case JoinType::RIGHT_ANTI:
		return side == JoinSide::LEFT;
	default:
		return false;
	}
}

bool KeepsUnmatchedRows(JoinType type, JoinSide side) {
	switch (type) {
	case JoinType::INNER:
	case JoinType::SEMI:
	case JoinType::RIGHT_SEMI:
		return false;
	case JoinType::LEFT:
	case JoinType::ANTI:
	case JoinType::SINGLE:
		return side == JoinSide::LEFT;
	case JoinType::RIGHT:
	case JoinType::RIGHT_ANTI:
		return side == JoinSide::RIGHT;
	default:
		return true;
	}
}

JoinColumn GetJoinColumn(const PhysicalHashJoin &join, idx_t output_column) {
	JoinColumn result;
	const bool only_right = join.join_type == JoinType::RIGHT_SEMI || join.join_type == JoinType::RIGHT_ANTI;
	const auto &left_columns = join.lhs_output_columns.col_idxs;
	const idx_t left_count = only_right ? 0 : left_columns.size();
	if (output_column < left_count) {
		result.column = left_columns[output_column];
		return result;
	}
	result.side = JoinSide::RIGHT;
	const auto &right_columns = join.rhs_output_columns.col_idxs;
	if (output_column - left_count >= right_columns.size()) {
		// the marker of a MARK join
		return result;
	}
	// The hash table holds the keys first, and then the other columns.
	const auto position = right_columns[output_column - left_count];
	if (position >= join.condition_types.size()) {
		result.column = join.payload_columns.col_idxs[position - join.condition_types.size()];
	} else {
		const auto &key = join.conditions[position].GetRHS();
		if (key.GetExpressionClass() == ExpressionClass::BOUND_REF) {
			result.column = key.Cast<BoundReferenceExpression>().Index();
		}
	}
	return result;
}

bool ContainsColumn(const vector<idx_t> &columns, idx_t column) {
	return std::find(columns.begin(), columns.end(), column) != columns.end();
}

bool IsColumnSubset(const vector<idx_t> &subset, const vector<idx_t> &superset) {
	return !subset.empty() &&
	       std::all_of(subset.begin(), subset.end(), [&](idx_t col) { return ContainsColumn(superset, col); });
}

bool AreAllBoolean(const vector<LogicalType> &types, const vector<idx_t> &columns) {
	return !columns.empty() && std::all_of(columns.begin(), columns.end(), [&](idx_t col) {
		return col < types.size() && types[col].id() == LogicalTypeId::BOOLEAN;
	});
}

vector<idx_t> GetBoundRefColumns(const vector<unique_ptr<Expression>> &expressions) {
	vector<idx_t> columns;
	columns.reserve(expressions.size());
	for (const auto &expression : expressions) {
		if (expression->GetExpressionClass() != ExpressionClass::BOUND_REF) {
			return {};
		}
		columns.push_back(expression->Cast<BoundReferenceExpression>().Index());
	}
	return columns;
}

vector<idx_t> MapColumns(const vector<idx_t> &columns, const vector<idx_t> &from, const vector<idx_t> &to) {
	vector<idx_t> result;
	result.reserve(columns.size());
	for (const auto column : columns) {
		const auto entry = std::find(from.begin(), from.end(), column);
		if (entry == from.end()) {
			return {};
		}
		result.push_back(to[NumericCast<idx_t>(entry - from.begin())]);
	}
	return result;
}

vector<unique_ptr<Expression>> CopyExpressions(const vector<unique_ptr<Expression>> &expressions) {
	vector<unique_ptr<Expression>> result;
	result.reserve(expressions.size());
	for (const auto &expression : expressions) {
		result.push_back(expression->Copy());
	}
	return result;
}

idx_t EstimateRowsBeforeFilters(ClientContext &context, const PhysicalTableScan &scan) {
	const auto statistics =
	    scan.function.cardinality ? scan.function.cardinality(context, scan.bind_data.get()) : nullptr;
	return statistics && statistics->has_estimated_cardinality ? statistics->estimated_cardinality
	                                                           : scan.estimated_cardinality;
}

JoinType GetPhysicalJoinType(const PhysicalOperator &op) {
	return op.type == PhysicalOperatorType::CROSS_PRODUCT ? JoinType::INNER
	                                                      : static_cast<const PhysicalJoin &>(op).join_type;
}

vector<idx_t> MapPreferredToJoinSide(const PhysicalHashJoin &join, JoinSide side, const vector<idx_t> &preferred) {
	vector<idx_t> mapped;
	for (const auto out_col : preferred) {
		if (out_col >= join.types.size()) {
			continue;
		}
		const auto src = GetJoinColumn(join, out_col);
		if (src.side == side && src.column.IsValid() && !ContainsColumn(mapped, src.column.GetIndex())) {
			mapped.push_back(src.column.GetIndex());
		}
	}
	return mapped;
}

vector<idx_t> GetJoinedHashColumns(const PhysicalOperator &op, JoinSide side, const vector<idx_t> &columns) {
	if (columns.empty()) {
		return {};
	}
	const auto other_side = side == JoinSide::LEFT ? JoinSide::RIGHT : JoinSide::LEFT;
	if (op.type != PhysicalOperatorType::HASH_JOIN || !CanReplicate(GetPhysicalJoinType(op), other_side)) {
		return {};
	}
	vector<idx_t> from;
	vector<idx_t> to;
	for (idx_t i = 0; i < op.types.size(); i++) {
		const auto source = GetJoinColumn(op.Cast<PhysicalHashJoin>(), i);
		if (source.side == side && source.column.IsValid()) {
			from.push_back(source.column.GetIndex());
			to.push_back(i);
		}
	}
	return MapColumns(columns, from, to);
}

vector<idx_t> MapProjectionPreferred(const PhysicalProjection &proj, const vector<idx_t> &preferred) {
	vector<idx_t> out;
	for (const auto out_col : preferred) {
		if (out_col < proj.select_list.size() &&
		    proj.select_list[out_col]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			const auto src = proj.select_list[out_col]->Cast<BoundReferenceExpression>().Index();
			if (!ContainsColumn(out, src)) {
				out.push_back(src);
			}
		}
	}
	return out;
}

vector<idx_t> MapProjectionHashForward(const PhysicalProjection &proj, const vector<idx_t> &child_hash) {
	if (child_hash.empty()) {
		return {};
	}
	vector<idx_t> from;
	vector<idx_t> to;
	for (idx_t i = 0; i < proj.select_list.size(); i++) {
		if (proj.select_list[i]->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			from.push_back(proj.select_list[i]->Cast<BoundReferenceExpression>().Index());
			to.push_back(i);
		}
	}
	return MapColumns(child_hash, from, to);
}

bool IsCustomMultiFileScan(const PhysicalTableScan &scan) {
	const auto *multi_file_bind = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
	const auto *multi_file_reader = multi_file_bind ? multi_file_bind->multi_file_reader.get() : nullptr;
	return !TryGetExchangeSource(scan) && multi_file_reader && typeid(*multi_file_reader) != typeid(MultiFileReader) &&
	       !TableFunctionMultiFileWrapper::CanSerializeBindData(scan.bind_data.get());
}

} // namespace duckskein
} // namespace duckdb
