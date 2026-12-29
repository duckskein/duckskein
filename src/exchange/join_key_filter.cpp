#include "duckskein/exchange/join_key_filter.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <bitset>
#include <cmath>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t BITS_PER_WORD = 64;
constexpr idx_t BITS_PER_KEY = 12;
// With fewer bits, a key that is not there passes too often.
constexpr idx_t MIN_BITS_PER_KEY = 4;
// 8 KiB, 1 MiB and 16 MiB
constexpr idx_t MIN_WORDS = 1024;
constexpr idx_t FIRST_WORDS = 131072;
constexpr idx_t MAX_WORDS = 2097152;

// A key sets four bits of one word. The low bits of its hash select the word, the high bits select the bits.
uint64_t BitsOf(hash_t hash) {
	return (1ULL << (hash >> 58)) | (1ULL << (hash >> 52 & 63)) | (1ULL << (hash >> 46 & 63)) |
	       (1ULL << (hash >> 40 & 63));
}

idx_t CountWords(idx_t keys) {
	if (keys >= MAX_WORDS * BITS_PER_WORD / BITS_PER_KEY) {
		return MAX_WORDS;
	}
	return MaxValue(MIN_WORDS, NextPowerOfTwo(keys * BITS_PER_KEY / BITS_PER_WORD + 1));
}

struct JoinKeyFilterData : public FunctionData {
	explicit JoinKeyFilterData(shared_ptr<const JoinKeyFilter> filter_p) : filter(std::move(filter_p)) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<JoinKeyFilterData>(filter);
	}
	bool Equals(const FunctionData &other) const override {
		return filter.get() == other.Cast<JoinKeyFilterData>().filter.get();
	}

	const shared_ptr<const JoinKeyFilter> filter;
};

struct JoinKeyFilterState : public FunctionLocalState {
	JoinKeyFilterState() : hashes(LogicalType::HASH) {
	}

	static unique_ptr<FunctionLocalState> Create(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
		return make_uniq<JoinKeyFilterState>();
	}

	Vector hashes;
	SelectionVector selected = SelectionVector(STANDARD_VECTOR_SIZE);
};

void MayContainKey(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &filter = *state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<JoinKeyFilterData>().filter;
	auto &local = ExecuteFunctionState::GetFunctionState(state)->Cast<JoinKeyFilterState>();
	const idx_t count = args.size();
	if (filter.IsEmpty()) {
		result.Reference(Value::BOOLEAN(false), count_t(count));
		return;
	}
	const idx_t selected = filter.Select(args.data[0], local.hashes, count, local.selected);

	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto matches = FlatVector::GetDataMutable<bool>(result);
	std::fill_n(matches, count, false);
	for (idx_t i = 0; i < selected; i++) {
		matches[local.selected.get_index(i)] = true;
	}
	// Unlike for most functions, a NULL counts as no match.
	UnifiedVectorFormat keys;
	args.data[0].ToUnifiedFormat(keys);
	if (!keys.validity.CannotHaveNull()) {
		for (idx_t i = 0; i < count; i++) {
			matches[i] = matches[i] && keys.validity.RowIsValid(keys.sel->get_index(i));
		}
	}
}

// Lets a scan skip everything if there are no keys.
FilterPropagateResult CheckStatistics(const FunctionStatisticsPruneInput &input) {
	return input.bind_data->Cast<JoinKeyFilterData>().filter->IsEmpty() ? FilterPropagateResult::FILTER_ALWAYS_FALSE
	                                                                    : FilterPropagateResult::NO_PRUNING_POSSIBLE;
}

unique_ptr<Expression> MakeMayContainKey(const shared_ptr<const JoinKeyFilter> &filter, unique_ptr<Expression> key) {
	ScalarFunction function("duckskein_may_contain_key", {key->GetReturnType()}, LogicalType::BOOLEAN, MayContainKey);
	function.SetInitStateCallback(JoinKeyFilterState::Create);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFilterPruneCallback(CheckStatistics);
	vector<unique_ptr<Expression>> children;
	children.push_back(std::move(key));
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(children),
	                                          make_uniq<JoinKeyFilterData>(filter));
}

void CheckCompatibleKeyType(const LogicalType &column_type, const LogicalType &key_type) {
	if (!column_type.EqualsIncludingCollation(key_type) && !IsNarrowerInteger(column_type, key_type)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RUNTIME_FILTER_MISMATCH",
		                    "runtime filter key type " + key_type.ToString() + " does not match column type " +
		                        column_type.ToString());
	}
}

struct LateJoinKeyFilterData : public FunctionData {
	explicit LateJoinKeyFilterData(shared_ptr<LateJoinKeyFilter> slot_p) : slot(std::move(slot_p)) {
	}
	unique_ptr<FunctionData> Copy() const override {
		return make_uniq<LateJoinKeyFilterData>(slot);
	}
	bool Equals(const FunctionData &other) const override {
		return slot.get() == other.Cast<LateJoinKeyFilterData>().slot.get();
	}

	const shared_ptr<LateJoinKeyFilter> slot;
};

struct LateJoinKeyFilterState : public FunctionLocalState {
	static unique_ptr<FunctionLocalState> Create(ExpressionState &, const BoundFunctionExpression &, FunctionData *) {
		return make_uniq<LateJoinKeyFilterState>();
	}

	unique_ptr<ExpressionExecutor> executor;
	SelectionVector selected = SelectionVector(STANDARD_VECTOR_SIZE);
};

void LateMayContainKey(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &slot = *state.expr.Cast<BoundFunctionExpression>().BindInfo()->Cast<LateJoinKeyFilterData>().slot;
	const idx_t count = args.size();
	if (!slot.IsActive()) {
		result.Reference(Value::BOOLEAN(true), count_t(count));
		return;
	}
	auto &local = ExecuteFunctionState::GetFunctionState(state)->Cast<LateJoinKeyFilterState>();
	if (!local.executor) {
		local.executor = make_uniq<ExpressionExecutor>(state.GetContext(), slot.Condition());
	}
	const idx_t selected = local.executor->SelectExpression(args, local.selected);
	if (selected == 0) {
		result.Reference(Value::BOOLEAN(false), count_t(count));
		return;
	}
	if (selected == count) {
		result.Reference(Value::BOOLEAN(true), count_t(count));
		return;
	}
	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto matches = FlatVector::GetDataMutable<bool>(result);
	std::fill_n(matches, count, false);
	for (idx_t i = 0; i < selected; i++) {
		matches[local.selected.get_index(i)] = true;
	}
}

FilterPropagateResult CheckLateStatistics(const FunctionStatisticsPruneInput &input) {
	return input.bind_data->Cast<LateJoinKeyFilterData>().slot->CheckStatistics(input.ChildStats(0));
}

} // namespace

JoinKeyFilter::JoinKeyFilter(LogicalType key_type_p) : key_type(std::move(key_type_p)), min(key_type), max(key_type) {
}

JoinKeyFilter::JoinKeyFilter(Allocator &allocator, LogicalType key_type_p, idx_t estimated_keys)
    : JoinKeyFilter(std::move(key_type_p)) {
	// The estimate may be far too low, and a filter can become smaller later, but not larger.
	constexpr idx_t SPARE = 2;
	const auto words_needed = CountWords(MinValue(estimated_keys, MAX_WORDS * BITS_PER_WORD) * SPARE);
	AllocateWords(allocator, MaxValue(FIRST_WORDS, words_needed));
}

void JoinKeyFilter::AllocateWords(Allocator &allocator, idx_t count) {
	word_count = count;
	memory = allocator.Allocate(word_count * sizeof(uint64_t));
	words = reinterpret_cast<std::atomic<uint64_t> *>(memory.get());
	std::uninitialized_value_construct_n(words.get(), word_count);
}

void JoinKeyFilter::AddToBloomFilter(const Vector &keys, Vector &hashes, idx_t count) {
	VectorOperations::Hash(keys, hashes, count);
	UnifiedVectorFormat hash_format;
	UnifiedVectorFormat key_format;
	hashes.ToUnifiedFormat(hash_format);
	keys.ToUnifiedFormat(key_format);
	const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(hash_format);
	for (idx_t i = 0; i < count; i++) {
		if (!key_format.validity.RowIsValid(key_format.sel->get_index(i))) {
			continue;
		}
		const auto hash = hash_data[hash_format.sel->get_index(i)];
		const auto bits = BitsOf(hash);
		auto &word = words.get()[hash & (word_count - 1)];
		// most keys of a join repeat, and reading a word is cheaper than writing it
		if ((word.load(std::memory_order_relaxed) & bits) != bits) {
			word.fetch_or(bits, std::memory_order_relaxed);
		}
	}
}

void JoinKeyFilter::AddBounds(const Value &smallest, const Value &largest) {
	if (smallest.IsNull()) {
		return;
	}
	if (min.IsNull() || smallest < min) {
		min = smallest;
	}
	if (max.IsNull() || largest > max) {
		max = largest;
	}
}

idx_t JoinKeyFilter::EstimateKeyCount() const {
	idx_t bits_set = 0;
	for (idx_t i = 0; i < word_count; i++) {
		bits_set += std::bitset<BITS_PER_WORD>(words.get()[i].load(std::memory_order_relaxed)).count();
	}
	const auto bits = static_cast<double>(word_count * BITS_PER_WORD);
	const double unset = (bits - MinValue(static_cast<double>(bits_set), bits - 1)) / bits;
	// The part of the bits that a key leaves as they are, if it is in this word
	const double untouched = std::pow(1 - 1.0 / BITS_PER_WORD, 4);
	return static_cast<idx_t>(std::ceil(-static_cast<double>(word_count) * std::log(unset) / (1 - untouched)));
}

string JoinKeyFilter::Describe() const {
	if (IsEmpty()) {
		return "no keys";
	}
	if (!HasBloomFilter()) {
		return "the smallest and the largest key";
	}
	return StringUtil::Format("about %llu keys, %s", EstimateKeyCount(),
	                          StringUtil::BytesToHumanReadableString(BloomFilterBytes()));
}

void JoinKeyFilter::Shrink(idx_t contributors) {
	if (!HasBloomFilter()) {
		return;
	}
	const auto keys = EstimateKeyCount();
	if (keys > word_count * BITS_PER_WORD / MIN_BITS_PER_KEY) {
		word_count = 0;
		return;
	}
	// Another bit of the hash does not count any more, so that two words become one.
	for (const auto needed = CountWords(keys * contributors); word_count > needed;) {
		word_count /= 2;
		for (idx_t i = 0; i < word_count; i++) {
			words.get()[i].fetch_or(words.get()[i + word_count].load(std::memory_order_relaxed),
			                        std::memory_order_relaxed);
		}
	}
}

void JoinKeyFilter::Merge(const JoinKeyFilter &other) {
	if (!other.key_type.EqualsIncludingCollation(key_type)) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RUNTIME_FILTER_MISMATCH",
		                    "Workers have built different runtime filters for the same join");
	}
	AddBounds(other.min, other.max);
	if (word_count == 0 || other.word_count == 0) {
		word_count = 0;
		return;
	}
	// A key of the smaller filter can be in each of the words of the larger one that would shrink to its word.
	if (word_count < other.word_count) {
		const auto own_memory = std::move(memory);
		const auto own_words = words;
		const auto own_count = word_count;
		AllocateWords(*own_memory.GetAllocator(), other.word_count);
		for (idx_t i = 0; i < word_count; i++) {
			words.get()[i].store(own_words.get()[i & (own_count - 1)].load(std::memory_order_relaxed),
			                     std::memory_order_relaxed);
		}
	}
	for (idx_t i = 0; i < word_count; i++) {
		words.get()[i].fetch_or(other.words.get()[i & (other.word_count - 1)].load(std::memory_order_relaxed),
		                        std::memory_order_relaxed);
	}
}

idx_t JoinKeyFilter::Select(const Vector &keys, Vector &hashes, idx_t count, SelectionVector &result) const {
	VectorOperations::Hash(keys, hashes, count);
	UnifiedVectorFormat format;
	hashes.ToUnifiedFormat(format);
	const auto hash_data = UnifiedVectorFormat::GetData<hash_t>(format);
	idx_t selected = 0;
	for (idx_t i = 0; i < count; i++) {
		const auto hash = hash_data[format.sel->get_index(i)];
		const auto bits = BitsOf(hash);
		const auto word = words.get()[hash & (word_count - 1)].load(std::memory_order_relaxed);
		result.set_index(selected, i);
		selected += (word & bits) == bits;
	}
	return selected;
}

namespace {

// Types whose SQL sort order or equality semantics differ from raw Value::operator< / raw UTF-8 byte hashing.
bool UsesNonBinaryOrderOrHash(const LogicalType &type) {
	if (type.id() == LogicalTypeId::TIME_TZ || type.id() == LogicalTypeId::BIT) {
		return true;
	}
	if (type.id() == LogicalTypeId::VARCHAR) {
		const auto collation = StringUtil::Lower(StringType::GetCollation(type));
		return !collation.empty() && collation != "binary" && collation != "c" && collation != "posix";
	}
	return false;
}

} // namespace

bool JoinKeyFilter::MayMatchValue(const Value &val) const {
	if (val.IsNull() || IsEmpty()) {
		return false;
	}
	if (UsesNonBinaryOrderOrHash(key_type)) {
		return true;
	}
	Value key;
	if (val.type().EqualsIncludingCollation(key_type)) {
		key = val;
	} else if (IsNarrowerInteger(val.type(), key_type)) {
		key = val.DefaultCastAs(key_type);
	} else {
		// Conservative fallback when partition value type cannot be compared directly.
		return true;
	}
	if (key < min || key > max) {
		return false;
	}
	if (!HasBloomFilter()) {
		return true;
	}
	Vector key_vec(key, count_t(1));
	Vector hashes(LogicalType::HASH);
	SelectionVector sel(1);
	return Select(key_vec, hashes, 1, sel) == 1;
}

vector<unique_ptr<Expression>> JoinKeyFilter::CreateConditions(const shared_ptr<const JoinKeyFilter> &filter,
                                                               const LogicalType &type, idx_t column) {
	CheckCompatibleKeyType(type, filter->key_type);
	const auto reference = [&]() {
		return make_uniq<BoundReferenceExpression>(type, column);
	};
	const auto key = [&](idx_t key_column) {
		return BoundCastExpression::AddDefaultCastToType(make_uniq<BoundReferenceExpression>(type, key_column),
		                                                 filter->key_type);
	};
	auto lowest = filter->min;
	auto highest = filter->max;
	vector<unique_ptr<Expression>> conditions;
	if (!filter->IsEmpty() && type != filter->key_type) {
		// The column has a smaller type of integers than the key.
		const auto type_min = Value::MinimumValue(type).DefaultCastAs(filter->key_type);
		const auto type_max = Value::MaximumValue(type).DefaultCastAs(filter->key_type);
		if (highest < type_min || lowest > type_max) {
			const shared_ptr<JoinKeyFilter> no_keys(new JoinKeyFilter(filter->key_type));
			conditions.push_back(MakeMayContainKey(no_keys, key(column)));
			return conditions;
		}
		lowest = MaxValue(lowest, type_min).DefaultCastAs(type);
		highest = MinValue(highest, type_max).DefaultCastAs(type);
	}
	if (filter->IsEmpty()) {
		conditions.push_back(MakeMayContainKey(filter, key(column)));
		return conditions;
	}
	conditions.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_GREATERTHANOREQUALTO, reference(),
	                                                       make_uniq<BoundConstantExpression>(lowest)));
	conditions.push_back(BoundComparisonExpression::Create(ExpressionType::COMPARE_LESSTHANOREQUALTO, reference(),
	                                                       make_uniq<BoundConstantExpression>(highest)));
	if (filter->HasBloomFilter()) {
		// DuckDB stops testing rows if the first ones show that the filter lets too many pass. For its own filters,
		// that is more than a half. A row that this one lets pass is not only probed: it is copied, sent and decoded
		// first.
		constexpr float MAX_PASSING_ROWS = 0.9F;
		constexpr idx_t VECTORS_TO_CHECK = 6;
		// Its condition is an expression of its own, about its only argument.
		auto condition = CreateSelectivityOptionalFilterExpression(MakeMayContainKey(filter, key(0)), type,
		                                                           MAX_PASSING_ROWS, VECTORS_TO_CHECK);
		condition->Cast<BoundFunctionExpression>().GetChildrenMutable()[0] = reference();
		conditions.push_back(std::move(condition));
	}
	return conditions;
}

const LogicalType &JoinKeyFilter::FilterColumnType(const PhysicalTableScan &scan, idx_t filter_column) {
	if (filter_column >= scan.column_ids.size()) {
		throw SerializationException("a runtime filter targets a column that the scan does not have");
	}
	const auto &column_id = scan.column_ids[filter_column];
	if (!column_id.HasPrimaryIndex() || column_id.IsVirtualColumn() || column_id.HasChildren() ||
	    column_id.IsPushdownExtract() || column_id.GetPrimaryIndex() >= scan.returned_types.size()) {
		throw SerializationException("a runtime filter targets a column that the scan cannot filter");
	}
	return scan.returned_types[column_id.GetPrimaryIndex()];
}

void JoinKeyFilter::PushInto(const shared_ptr<const JoinKeyFilter> &filter, PhysicalTableScan &scan,
                             idx_t filter_column) {
	const auto &type = FilterColumnType(scan, filter_column);
	auto conditions = CreateConditions(filter, type, 0);
	if (!scan.table_filters) {
		scan.table_filters = make_uniq<TableFilterSet>();
	}
	for (auto &condition : conditions) {
		scan.table_filters->PushFilter(ProjectionIndex(filter_column),
		                               make_uniq<ExpressionFilter>(std::move(condition)));
	}
}

PhysicalOperator &JoinKeyFilter::PutAbove(const shared_ptr<const JoinKeyFilter> &filter, PhysicalPlan &plan,
                                          PhysicalOperator &op, idx_t column) {
	auto &result = plan.Make<PhysicalFilter>(op.types, CreateConditions(filter, op.types[column], column),
	                                         op.estimated_cardinality);
	result.children.push_back(op);
	return result;
}

void JoinKeyFilter::PushLateInto(const shared_ptr<LateJoinKeyFilter> &slot, PhysicalTableScan &scan,
                                 idx_t filter_column) {
	(void)FilterColumnType(scan, filter_column);
	if (!scan.table_filters) {
		scan.table_filters = make_uniq<TableFilterSet>();
	}
	scan.table_filters->PushFilter(ProjectionIndex(filter_column),
	                               make_uniq<ExpressionFilter>(LateJoinKeyFilter::CreateExpression(slot, 0)));
}

PhysicalOperator &JoinKeyFilter::PutLateAbove(const shared_ptr<LateJoinKeyFilter> &slot, PhysicalPlan &plan,
                                              PhysicalOperator &op, idx_t column) {
	vector<unique_ptr<Expression>> conditions;
	conditions.push_back(LateJoinKeyFilter::CreateExpression(slot, column));
	auto &result = plan.Make<PhysicalFilter>(op.types, std::move(conditions), op.estimated_cardinality);
	result.children.push_back(op);
	return result;
}

LateJoinKeyFilter::LateJoinKeyFilter(LogicalType column_type_p) : column_type(std::move(column_type_p)) {
}

void LateJoinKeyFilter::Activate(shared_ptr<const JoinKeyFilter> keys) {
	std::lock_guard<std::mutex> guard(activate_lock);
	if (active.load(std::memory_order_relaxed)) {
		return;
	}
	if (!keys) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "RUNTIME_FILTER_MISMATCH",
		                    "received an empty runtime filter");
	}
	CheckCompatibleKeyType(column_type, keys->KeyType());
	auto conditions = JoinKeyFilter::CreateConditions(keys, column_type, 0);
	condition = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(conditions));
	filter = std::move(keys);
	active.store(true, std::memory_order_release);
}

FilterPropagateResult LateJoinKeyFilter::CheckStatistics(optional_ptr<const BaseStatistics> stats) const {
	if (!IsActive()) {
		return FilterPropagateResult::NO_PRUNING_POSSIBLE;
	}
	if (!stats) {
		const auto unknown = BaseStatistics::CreateUnknown(column_type);
		return ExpressionFilter::CheckExpressionStatistics(*condition, unknown);
	}
	return ExpressionFilter::CheckExpressionStatistics(*condition, *stats);
}

unique_ptr<Expression> LateJoinKeyFilter::CreateExpression(const shared_ptr<LateJoinKeyFilter> &slot, idx_t column) {
	ScalarFunction function("duckskein_late_join_key_filter", {slot->ColumnType()}, LogicalType::BOOLEAN,
	                        LateMayContainKey);
	function.SetInitStateCallback(LateJoinKeyFilterState::Create);
	function.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	function.SetFilterPruneCallback(CheckLateStatistics);
	// Volatile prevents dictionary expression caching from pinning pre-activation results across chunks.
	function.SetVolatile();
	vector<unique_ptr<Expression>> children;
	children.push_back(make_uniq<BoundReferenceExpression>(slot->ColumnType(), column));
	return make_uniq<BoundFunctionExpression>(BoundScalarFunction(function), std::move(children),
	                                          make_uniq<LateJoinKeyFilterData>(slot));
}

void JoinKeyFilter::Serialize(Serializer &serializer) const {
	serializer.WriteProperty(100, "key_type", key_type);
	serializer.WriteProperty(101, "min", min);
	serializer.WriteProperty(102, "max", max);
	serializer.WriteProperty<idx_t>(103, "word_count", word_count);
	uint8_t empty = 0;
	const auto bytes = BloomFilterBytes();
	serializer.WriteProperty(104, "words", bytes > 0 ? const_data_ptr_cast(memory.get()) : &empty, bytes);
}

unique_ptr<JoinKeyFilter> JoinKeyFilter::Deserialize(Deserializer &deserializer) {
	// Runtime filter keys and bounds are strictly scalar non-INTERVAL values; disallow nested types up front so
	// Core Value::Deserialize / LogicalType::Deserialize cannot construct malformed UNION/VARIANT payloads.
	struct ScopedPolicyReset {
		Deserializer &deserializer;
		~ScopedPolicyReset() {
			deserializer.SetPolicy(DeserializationPolicy());
		}
	};
	DeserializationPolicy scalar_policy;
	scalar_policy.Disallow(LogicalTypeId::LIST);
	scalar_policy.Disallow(LogicalTypeId::STRUCT);
	scalar_policy.Disallow(LogicalTypeId::TUPLE);
	scalar_policy.Disallow(LogicalTypeId::MAP);
	scalar_policy.Disallow(LogicalTypeId::ARRAY);
	scalar_policy.Disallow(LogicalTypeId::UNION);
	scalar_policy.Disallow(LogicalTypeId::VARIANT);
	scalar_policy.Disallow(LogicalTypeId::INTERVAL);
	deserializer.SetPolicy(scalar_policy);
	ScopedPolicyReset policy_reset {deserializer};

	auto key_type = deserializer.ReadProperty<LogicalType>(100, "key_type");
	ValidateWireType(key_type);
	if (key_type.IsNested() || key_type.id() == LogicalTypeId::INTERVAL) {
		throw SerializationException("malformed runtime filter");
	}
	auto min = deserializer.ReadProperty<Value>(101, "min");
	auto max = deserializer.ReadProperty<Value>(102, "max");
	const auto word_count = deserializer.ReadProperty<idx_t>(103, "word_count");
	const bool valid_size =
	    word_count == 0 || (word_count >= MIN_WORDS && word_count <= MAX_WORDS && IsPowerOfTwo(word_count));
	if (!valid_size || !min.type().EqualsIncludingCollation(key_type) ||
	    !max.type().EqualsIncludingCollation(key_type) || min.IsNull() != max.IsNull()) {
		throw SerializationException("malformed runtime filter");
	}
	if (!min.IsNull() && !UsesNonBinaryOrderOrHash(key_type) && min > max) {
		throw SerializationException("malformed runtime filter");
	}
	auto &allocator = BufferAllocator::Get(deserializer.Get<DatabaseInstance &>());
	unique_ptr<JoinKeyFilter> result(new JoinKeyFilter(std::move(key_type)));
	result->min = std::move(min);
	result->max = std::move(max);
	if (word_count > 0) {
		result->AllocateWords(allocator, word_count);
	}
	uint8_t empty = 0;
	const auto bytes = result->BloomFilterBytes();
	deserializer.ReadProperty(104, "words", bytes > 0 ? data_ptr_cast(result->memory.get()) : &empty, bytes);
	return result;
}

} // namespace duckskein
} // namespace duckdb
