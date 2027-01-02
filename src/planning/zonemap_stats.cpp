#include "duckskein/planning/zonemap_stats.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/statistics/numeric_stats.hpp"
#include "duckdb/storage/statistics/string_stats.hpp"
#include "duckskein/planning/plan_operators.hpp"

#include <algorithm>
#include <cmath>
#include <unordered_map>

namespace duckdb {
namespace duckskein {

namespace {

constexpr double DEFAULT_FILTER_SELECTIVITY = 0.2;
// Floor when file-footer statistics come from a sampled subset of files, preventing partial-sample ranges from
// falsely collapsing a multi-file scan estimate to zero rows.
constexpr double SAMPLED_EMPTY_FLOOR = 0.001;
constexpr idx_t MAX_BACKOFF_EXP = 4;
constexpr idx_t MAX_LOCAL_SAMPLED_FILES = 5;
constexpr idx_t MAX_REMOTE_SAMPLED_FILES = 3;
constexpr int64_t MAX_METADATA_ROW_GROUPS = 4;

bool IsFatalException(const std::exception &ex) {
	const auto type = ErrorData(ex).Type();
	return type == ExceptionType::INTERRUPT || type == ExceptionType::INTERNAL || type == ExceptionType::FATAL ||
	       type == ExceptionType::OUT_OF_MEMORY;
}

bool IsFiniteTemporalValue(const Value &val) {
	switch (val.type().id()) {
	case LogicalTypeId::DATE:
		return date_t(val.GetValueUnsafe<int32_t>()).IsFinite();
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return timestamp_t(val.GetValueUnsafe<int64_t>()).IsFinite();
	default:
		return true;
	}
}

bool IsDiscreteType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
	case LogicalTypeId::UINTEGER:
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return true;
	default:
		return false;
	}
}

bool TryValueToDouble(const Value &val, double &out) {
	if (val.IsNull()) {
		return false;
	}
	switch (val.type().id()) {
	case LogicalTypeId::BOOLEAN:
		out = val.GetValueUnsafe<bool>() ? 1.0 : 0.0;
		return true;
	case LogicalTypeId::TINYINT:
		out = static_cast<double>(val.GetValueUnsafe<int8_t>());
		return true;
	case LogicalTypeId::SMALLINT:
		out = static_cast<double>(val.GetValueUnsafe<int16_t>());
		return true;
	case LogicalTypeId::INTEGER:
		out = static_cast<double>(val.GetValueUnsafe<int32_t>());
		return true;
	case LogicalTypeId::BIGINT:
		out = static_cast<double>(val.GetValueUnsafe<int64_t>());
		return true;
	case LogicalTypeId::UTINYINT:
		out = static_cast<double>(val.GetValueUnsafe<uint8_t>());
		return true;
	case LogicalTypeId::USMALLINT:
		out = static_cast<double>(val.GetValueUnsafe<uint16_t>());
		return true;
	case LogicalTypeId::UINTEGER:
		out = static_cast<double>(val.GetValueUnsafe<uint32_t>());
		return true;
	case LogicalTypeId::UBIGINT:
		out = static_cast<double>(val.GetValueUnsafe<uint64_t>());
		return true;
	case LogicalTypeId::HUGEINT:
		out = Hugeint::Cast<double>(val.GetValueUnsafe<hugeint_t>());
		return std::isfinite(out);
	case LogicalTypeId::UHUGEINT:
		out = Uhugeint::Cast<double>(val.GetValueUnsafe<uhugeint_t>());
		return std::isfinite(out);
	case LogicalTypeId::FLOAT:
		out = static_cast<double>(val.GetValueUnsafe<float>());
		return std::isfinite(out);
	case LogicalTypeId::DOUBLE:
		out = val.GetValueUnsafe<double>();
		return std::isfinite(out);
	case LogicalTypeId::DECIMAL:
		out = val.GetValue<double>();
		return std::isfinite(out);
	case LogicalTypeId::DATE: {
		if (!IsFiniteTemporalValue(val)) {
			return false;
		}
		out = static_cast<double>(val.GetValueUnsafe<int32_t>());
		return true;
	}
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
		out = static_cast<double>(val.GetValueUnsafe<int64_t>());
		return true;
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS: {
		if (!IsFiniteTemporalValue(val)) {
			return false;
		}
		out = static_cast<double>(val.GetValueUnsafe<int64_t>());
		return true;
	}
	default:
		return false;
	}
}

bool TryCastConstantToDouble(const Value &val, const LogicalType &target_type, double &out) {
	if (val.IsNull()) {
		return false;
	}
	if (val.type() == target_type) {
		return TryValueToDouble(val, out);
	}
	const auto cast_val = val.DefaultTryCastAs(target_type);
	if (!cast_val) {
		return false;
	}
	return TryValueToDouble(*cast_val, out);
}

idx_t ComputeMinMaxDomain(const BaseStatistics &stats, idx_t base_cardinality) {
	if (base_cardinality == 0 || stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
	    !NumericStats::HasMinMax(stats) || !IsDiscreteType(stats.GetType())) {
		return 0;
	}
	const auto min_val = NumericStats::Min(stats);
	const auto max_val = NumericStats::Max(stats);
	if (!IsFiniteTemporalValue(min_val) || !IsFiniteTemporalValue(max_val)) {
		return 0;
	}
	uint64_t span = 0;
	const auto physical_type = stats.GetType().InternalType();
	switch (physical_type) {
	case PhysicalType::BOOL:
		span = (min_val.GetValueUnsafe<bool>() == max_val.GetValueUnsafe<bool>()) ? 0 : 1;
		break;
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64: {
		const auto read_signed = [physical_type](const Value &v) -> int64_t {
			switch (physical_type) {
			case PhysicalType::INT8:
				return v.GetValueUnsafe<int8_t>();
			case PhysicalType::INT16:
				return v.GetValueUnsafe<int16_t>();
			case PhysicalType::INT32:
				return v.GetValueUnsafe<int32_t>();
			default:
				return v.GetValueUnsafe<int64_t>();
			}
		};
		const int64_t lo = read_signed(min_val);
		const int64_t hi = read_signed(max_val);
		if (hi < lo) {
			return 0;
		}
		span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
		break;
	}
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64: {
		const auto read_unsigned = [physical_type](const Value &v) -> uint64_t {
			switch (physical_type) {
			case PhysicalType::UINT8:
				return v.GetValueUnsafe<uint8_t>();
			case PhysicalType::UINT16:
				return v.GetValueUnsafe<uint16_t>();
			case PhysicalType::UINT32:
				return v.GetValueUnsafe<uint32_t>();
			default:
				return v.GetValueUnsafe<uint64_t>();
			}
		};
		const uint64_t lo = read_unsigned(min_val);
		const uint64_t hi = read_unsigned(max_val);
		if (hi < lo) {
			return 0;
		}
		span = hi - lo;
		break;
	}
	default:
		return 0;
	}
	// Match DuckDB Core's GetMinMaxDistinctCount: span + 1 overflowing uint64_t (e.g. INT64_MIN..INT64_MAX or
	// 0..UINT64_MAX) returns 0 so equality filters fall back to DEFAULT_FILTER_SELECTIVITY.
	if (span == NumericLimits<uint64_t>::Maximum()) {
		return 0;
	}
	const idx_t capped = MinValue<idx_t>(span + 1, base_cardinality);
	return capped == NumericLimits<idx_t>::Maximum() ? 0 : capped;
}

struct SampledColumnStats {
	unique_ptr<BaseStatistics> stats;
	// First non-empty sampled file's stats and row count (used for dense-per-file PK domain scaling when sampled
	// ranges shift or when leading files have zero rows).
	unique_ptr<BaseStatistics> first_file_stats;
	idx_t first_file_rows = 0;
	bool is_sampled = false;
	bool ranges_shifting = false;
};

// Samples up to MAX_{LOCAL,REMOTE}_SAMPLED_FILES evenly-spaced file footers across a MultiFileBindData scan
// (reusing initial_reader for file 0). When every file is covered, statistics are merged exactly; when subsampled,
// per-file range overlap is checked to detect time-ordered or range-partitioned layouts.
class MultiFileStatsSampler {
public:
	MultiFileStatsSampler(ClientContext &context_p, const BaseTableFunction &function_p,
	                      const FunctionData *bind_data_p)
	    : context(context_p), function(function_p), bind_data(bind_data_p) {
		if (!TableFunctionMultiFileWrapper::CanSerializeBindData(bind_data)) {
			return;
		}
		mf = &bind_data->Cast<MultiFileBindData>();
		if (mf->file_list) {
			total_files = MaxValue<idx_t>(1, mf->file_list->GetTotalFileCount());
		}
		if (const auto *reader = dynamic_cast<const TableFunctionFileReader *>(mf->initial_reader.get())) {
			if (reader->GetCardinality().IsValid()) {
				first_file_rows = reader->GetCardinality().GetIndex();
			}
		}
	}

	idx_t TotalFileCount() const {
		return total_files;
	}
	idx_t FirstFileRows() const {
		return first_file_rows;
	}

	idx_t EstimateFallbackCardinality() {
		EnsureSampledReaders();
		if (readers.empty()) {
			return 0;
		}
		idx_t sampled_rows = 0;
		idx_t valid_count = 0;
		for (const auto &reader : readers) {
			if (const auto *tf_reader = dynamic_cast<const TableFunctionFileReader *>(reader.get())) {
				if (tf_reader->GetCardinality().IsValid()) {
					const idx_t rows = tf_reader->GetCardinality().GetIndex();
					sampled_rows += rows;
					valid_count++;
					if (first_file_rows == 0 && rows > 0) {
						first_file_rows = rows;
					}
				}
			}
		}
		if (valid_count == 0 || sampled_rows == 0) {
			return 0;
		}
		if (!any_sample_failed && readers.size() == total_files && valid_count == readers.size()) {
			return sampled_rows;
		}
		const double est = std::round(static_cast<double>(sampled_rows) * static_cast<double>(total_files) /
		                              static_cast<double>(valid_count));
		if (!std::isfinite(est) || est <= 0.0) {
			return sampled_rows;
		}
		return MaxValue<idx_t>(1, static_cast<idx_t>(est));
	}

	SampledColumnStats GetColumnStats(const ColumnIndex &col_idx, const Identifier &col_name,
	                                  const LogicalType &expected_type) {
		SampledColumnStats out;
		if (!bind_data || col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
			return out;
		}
		// Prefer DuckDB's exact table-function statistics callback when it covers the whole scan (single file or
		// union_by_name / maximum_files_for_stats covering all files).
		if (function.statistics_extended) {
			TableFunctionGetStatisticsInput input(bind_data, col_idx);
			auto stats = function.statistics_extended(context, input);
			if (stats && stats->GetType() == expected_type) {
				out.stats = std::move(stats);
				return out;
			}
		} else if (function.statistics) {
			auto stats = function.statistics(context, bind_data, col_idx.GetPrimaryIndex());
			if (stats && stats->GetType() == expected_type) {
				out.stats = std::move(stats);
				return out;
			}
		}

		if (!mf || mf->IsGeneratedColumn(col_idx.GetPrimaryIndex()) || !mf->union_readers.empty()) {
			return out;
		}
		EnsureSampledReaders();
		if (readers.empty()) {
			return out;
		}
		const bool covers_all_files = !any_sample_failed && readers.size() == total_files;
		vector<unique_ptr<BaseStatistics>> per_file_stats;
		per_file_stats.reserve(readers.size());
		bool missing_non_empty = false;
		idx_t first_non_empty_rows = 0;
		for (const auto &reader : readers) {
			idx_t reader_rows = 0;
			if (const auto *tf_reader = dynamic_cast<const TableFunctionFileReader *>(reader.get())) {
				if (tf_reader->GetCardinality().IsValid()) {
					reader_rows = tf_reader->GetCardinality().GetIndex();
					if (reader_rows == 0) {
						continue;
					}
				}
			}
			auto s = reader->GetStatistics(context, col_name);
			if (!s || s->GetType() != expected_type) {
				missing_non_empty = true;
				continue;
			}
			if (per_file_stats.empty()) {
				first_non_empty_rows = reader_rows;
			}
			per_file_stats.push_back(std::move(s));
		}
		if (per_file_stats.empty()) {
			return out;
		}
		out.first_file_stats = per_file_stats[0]->ToUnique();
		out.first_file_rows = first_non_empty_rows;
		auto merged = per_file_stats[0]->ToUnique();
		for (idx_t i = 1; i < per_file_stats.size(); i++) {
			merged->Merge(*per_file_stats[i]);
		}
		out.stats = std::move(merged);
		if (covers_all_files && !missing_non_empty) {
			return out;
		}
		out.is_sampled = true;
		if (any_sample_failed || missing_non_empty || per_file_stats.size() < 2) {
			out.ranges_shifting = true;
			return out;
		}
		out.ranges_shifting = DetectRangeShift(per_file_stats, *out.stats);
		return out;
	}

private:
	void EnsureSampledReaders() {
		if (readers_initialized) {
			return;
		}
		readers_initialized = true;
		if (!mf) {
			return;
		}
		if (total_files <= 1 || !mf->file_list || !mf->interface || !mf->bind_data) {
			if (mf->initial_reader) {
				readers.push_back(mf->initial_reader);
			}
			return;
		}
		const auto first_file = mf->file_list->GetFirstFile();
		const idx_t max_samples =
		    FileSystem::IsRemoteFile(first_file.path) ? MAX_REMOTE_SAMPLED_FILES : MAX_LOCAL_SAMPLED_FILES;
		vector<idx_t> sample_indices;
		if (total_files <= max_samples) {
			sample_indices.reserve(total_files);
			for (idx_t i = 0; i < total_files; i++) {
				sample_indices.push_back(i);
			}
		} else {
			sample_indices.reserve(max_samples);
			for (idx_t s = 0; s < max_samples; s++) {
				const idx_t idx = (s * (total_files - 1)) / (max_samples - 1);
				if (sample_indices.empty() || sample_indices.back() != idx) {
					sample_indices.push_back(idx);
				}
			}
		}
		// Stream through the MultiFileList once without materializing all OpenFileInfo entries.
		vector<OpenFileInfo> sampled_files;
		sampled_files.reserve(sample_indices.size());
		MultiFileListScanData scan_data;
		mf->file_list->InitializeScan(scan_data);
		OpenFileInfo current;
		idx_t file_idx = 0;
		idx_t next_want = 0;
		while (next_want < sample_indices.size() && mf->file_list->Scan(scan_data, current)) {
			if (file_idx == sample_indices[next_want]) {
				sampled_files.push_back(std::move(current));
				next_want++;
			}
			file_idx++;
		}
		if (sampled_files.size() != sample_indices.size()) {
			any_sample_failed = true;
		}
		const auto &tf_data = mf->bind_data->Cast<TableFunctionMultiFileData>();
		for (idx_t i = 0; i < sampled_files.size(); i++) {
			if (i == 0 && mf->initial_reader && mf->initial_reader->file.path == sampled_files[0].path) {
				readers.push_back(mf->initial_reader);
				continue;
			}
			try {
				auto options_copy = tf_data.options;
				auto reader = mf->interface->CreateReader(context, sampled_files[i], options_copy, mf->file_options);
				if (reader) {
					readers.push_back(std::move(reader));
				} else {
					any_sample_failed = true;
				}
			} catch (const std::exception &ex) {
				if (IsFatalException(ex)) {
					throw;
				}
				any_sample_failed = true;
			}
		}
	}

	static bool DetectRangeShift(const vector<unique_ptr<BaseStatistics>> &per_file_stats,
	                             const BaseStatistics &merged) {
		switch (merged.GetStatsType()) {
		case StatisticsType::NUMERIC_STATS: {
			double union_lo = NumericLimits<double>::Maximum();
			double union_hi = -NumericLimits<double>::Maximum();
			double inter_lo = -NumericLimits<double>::Maximum();
			double inter_hi = NumericLimits<double>::Maximum();
			for (const auto &s : per_file_stats) {
				if (!NumericStats::HasMinMax(*s)) {
					return true;
				}
				double lo = 0.0;
				double hi = 0.0;
				if (!TryValueToDouble(NumericStats::Min(*s), lo) || !TryValueToDouble(NumericStats::Max(*s), hi) ||
				    hi < lo) {
					return true;
				}
				union_lo = MinValue(union_lo, lo);
				union_hi = MaxValue(union_hi, hi);
				inter_lo = MaxValue(inter_lo, lo);
				inter_hi = MinValue(inter_hi, hi);
			}
			if (inter_lo > inter_hi) {
				return true;
			}
			const double union_span = union_hi * 0.5 - union_lo * 0.5;
			const double inter_span = inter_hi * 0.5 - inter_lo * 0.5;
			if (!std::isfinite(union_span) || !std::isfinite(inter_span)) {
				return true;
			}
			return union_span > 0.0 && inter_span < 0.5 * union_span;
		}
		case StatisticsType::STRING_STATS: {
			string inter_lo;
			string inter_hi;
			bool first = true;
			for (const auto &s : per_file_stats) {
				if (!StringStats::HasMinMax(*s)) {
					return true;
				}
				const string lo = StringStats::Min(*s);
				const string hi = StringStats::Max(*s);
				if (first) {
					inter_lo = lo;
					inter_hi = hi;
					first = false;
				} else {
					if (lo > inter_lo) {
						inter_lo = lo;
					}
					if (hi < inter_hi) {
						inter_hi = hi;
					}
				}
			}
			if (first || inter_lo > inter_hi) {
				return true;
			}
			return StringStats::HasMinMax(merged) && StringStats::Min(merged) == StringStats::Max(merged);
		}
		default:
			return false;
		}
	}

	ClientContext &context;
	const BaseTableFunction &function;
	const FunctionData *bind_data = nullptr;
	const MultiFileBindData *mf = nullptr;
	idx_t total_files = 1;
	idx_t first_file_rows = 0;
	bool readers_initialized = false;
	bool any_sample_failed = false;
	vector<shared_ptr<BaseFileReader>> readers;
};

bool HasPerFileEncryptionOption(const OpenFileInfo &file) {
	if (!file.extended_info) {
		return false;
	}
	for (const auto &option : file.extended_info->options) {
		if (StringUtil::CIEquals(option.first, "encryption_key") ||
		    StringUtil::CIEquals(option.first, "encryption_config")) {
			return true;
		}
	}
	return false;
}

bool TryReadParquetFileWidths(ClientContext &context, const TableFunction &meta_fn, const string &file_path,
                              unordered_map<string, double> &out_widths) {
	out_widths.clear();
	try {
		vector<Value> inputs;
		inputs.emplace_back(file_path);
		named_argument_map_t named_params;
		vector<LogicalType> input_table_types;
		vector<Identifier> input_table_names;
		BoundTableFunction bound_fn(meta_fn);
		bound_fn.SetCallArguments(inputs, named_params);
		TableFunctionRef ref;
		TableFunctionBindInput bind_input(inputs, named_params, input_table_types, input_table_names,
		                                  meta_fn.function_info.get(), nullptr, bound_fn, ref);
		vector<LogicalType> return_types;
		vector<Identifier> return_names;
		auto bind_data = meta_fn.bind(context, bind_input, return_types, return_names);
		if (!bind_data) {
			return false;
		}
		optional_idx rg_id_col;
		optional_idx rg_rows_col;
		optional_idx path_col;
		optional_idx uncomp_col;
		for (idx_t c = 0; c < return_names.size(); c++) {
			const auto lower = StringUtil::Lower(return_names[c].GetIdentifierName());
			if (lower == "row_group_id") {
				rg_id_col = c;
			} else if (lower == "row_group_num_rows") {
				rg_rows_col = c;
			} else if (lower == "path_in_schema") {
				path_col = c;
			} else if (lower == "total_uncompressed_size") {
				uncomp_col = c;
			}
		}
		if (!rg_id_col.IsValid() || !rg_rows_col.IsValid() || !path_col.IsValid() || !uncomp_col.IsValid()) {
			return false;
		}
		vector<column_t> col_ids;
		col_ids.reserve(return_types.size());
		for (idx_t c = 0; c < return_types.size(); c++) {
			col_ids.push_back(c);
		}
		TableFunctionInitInput init_input(bind_data.get(), std::move(col_ids), {}, nullptr);
		auto gstate = meta_fn.init_global(context, init_input);
		ThreadContext thread_ctx(context);
		ExecutionContext exec_ctx(context, thread_ctx, nullptr);
		auto lstate = meta_fn.init_local(exec_ctx, init_input, gstate.get());
		TableFunctionInput func_input(bind_data.get(), lstate.get(), gstate.get());

		DataChunk chunk;
		chunk.Initialize(context, return_types);
		unordered_map<int64_t, int64_t> rg_rows;
		unordered_map<string, double> root_bytes;
		bool done = false;
		while (!done) {
			chunk.Reset();
			meta_fn.function(context, func_input, chunk);
			const idx_t count = chunk.size();
			if (count == 0) {
				break;
			}
			for (idx_t r = 0; r < count; r++) {
				const auto rg_val = chunk.GetValue(rg_id_col.GetIndex(), r);
				if (rg_val.IsNull()) {
					continue;
				}
				const int64_t rg_id = rg_val.GetValue<int64_t>();
				if (rg_id < 0 || rg_id >= MAX_METADATA_ROW_GROUPS) {
					done = true;
					break;
				}
				const auto rows_val = chunk.GetValue(rg_rows_col.GetIndex(), r);
				const auto path_val = chunk.GetValue(path_col.GetIndex(), r);
				const auto bytes_val = chunk.GetValue(uncomp_col.GetIndex(), r);
				if (!rows_val.IsNull()) {
					const int64_t n = rows_val.GetValue<int64_t>();
					if (n > 0) {
						rg_rows[rg_id] = n;
					}
				}
				if (!path_val.IsNull() && !bytes_val.IsNull()) {
					const int64_t b = bytes_val.GetValue<int64_t>();
					if (b > 0) {
						const string path_str = path_val.GetValue<string>();
						const auto comma = path_str.find(", ");
						const string root =
						    StringUtil::Lower(comma == string::npos ? path_str : path_str.substr(0, comma));
						root_bytes[root] += static_cast<double>(b);
					}
				}
			}
		}
		int64_t total_rows = 0;
		for (const auto &rg_entry : rg_rows) {
			total_rows += rg_entry.second;
		}
		if (total_rows <= 0) {
			return false;
		}
		for (const auto &col_entry : root_bytes) {
			out_widths[col_entry.first] = col_entry.second / static_cast<double>(total_rows);
		}
		return true;
	} catch (const std::exception &ex) {
		if (IsFatalException(ex)) {
			throw;
		}
		out_widths.clear();
		return false;
	}
}

// Reads per-root-column average uncompressed byte width from the first non-empty Parquet file's footer (first
// MAX_METADATA_ROW_GROUPS row groups, probing up to MAX_{LOCAL,REMOTE}_SAMPLED_FILES when leading files have zero
// rows) via DuckDB's built-in `parquet_metadata` table function. Nested types (LIST/STRUCT/MAP) sum all leaf column
// chunks under their root schema element and divide by row_group_num_rows.
const unordered_map<string, double> &GetParquetFileColumnWidths(ClientContext &context, const MultiFileBindData &mf,
                                                                const string &fn_name, ParquetWidthCache &cache) {
	static const unordered_map<string, double> EMPTY;
	if (!mf.file_list || mf.file_list->IsEmpty()) {
		return EMPTY;
	}
	const bool is_parquet_reader =
	    (mf.initial_reader && StringUtil::CIEquals(mf.initial_reader->GetReaderType(), "parquet")) ||
	    StringUtil::CIEquals(fn_name, "read_parquet") || StringUtil::CIEquals(fn_name, "parquet_scan");
	const auto first_file = mf.file_list->GetFirstFile();
	if (!is_parquet_reader && !StringUtil::EndsWith(StringUtil::Lower(first_file.path), ".parquet")) {
		return EMPTY;
	}
	if (first_file.path.empty() || FileSystem::HasGlob(first_file.path)) {
		return EMPTY;
	}
	// Skip encrypted Parquet scans because parquet_metadata does not carry encryption_config.
	if (const auto *tf_data = dynamic_cast<const TableFunctionMultiFileData *>(mf.bind_data.get())) {
		if (tf_data->options.named_parameters.contains(Identifier("encryption_config"))) {
			return EMPTY;
		}
	}
	const auto cached = cache.find(first_file.path);
	if (cached != cache.end()) {
		return cached->second;
	}
	unordered_map<string, double> measured;
	string measured_path;
	auto entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
	    context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, "parquet_metadata"), OnEntryNotFound::RETURN_NULL);
	shared_ptr<const TableFunction> meta_fn;
	if (entry) {
		for (const auto &fn : entry->functions.functions) {
			if (fn && fn->GetSignature().GetParameterCount() == 1 &&
			    fn->GetSignature().GetParameter(0).GetType().id() == LogicalTypeId::VARCHAR) {
				meta_fn = fn;
				break;
			}
		}
	}
	if (meta_fn && meta_fn->bind && meta_fn->init_global && meta_fn->init_local && meta_fn->function) {
		const idx_t max_probes =
		    FileSystem::IsRemoteFile(first_file.path) ? MAX_REMOTE_SAMPLED_FILES : MAX_LOCAL_SAMPLED_FILES;
		MultiFileListScanData scan_data;
		mf.file_list->InitializeScan(scan_data);
		OpenFileInfo current;
		for (idx_t probed = 0; probed < max_probes && mf.file_list->Scan(scan_data, current); probed++) {
			if (current.path.empty() || FileSystem::HasGlob(current.path) || HasPerFileEncryptionOption(current)) {
				continue;
			}
			if (probed == 0 && mf.initial_reader && mf.initial_reader->file.path == current.path) {
				if (const auto *tf_reader = dynamic_cast<const TableFunctionFileReader *>(mf.initial_reader.get())) {
					if (tf_reader->GetCardinality().IsValid() && tf_reader->GetCardinality().GetIndex() == 0) {
						continue;
					}
				}
			}
			const auto existing = cache.find(current.path);
			if (existing != cache.end()) {
				if (!existing->second.empty()) {
					measured = existing->second;
					measured_path = current.path;
					break;
				}
				continue;
			}
			if (TryReadParquetFileWidths(context, *meta_fn, current.path, measured)) {
				measured_path = current.path;
				break;
			}
		}
	}
	if (!measured.empty() && !measured_path.empty() && measured_path != first_file.path) {
		cache[measured_path] = measured;
	}
	return cache.emplace(first_file.path, std::move(measured)).first->second;
}

ExpressionType FlipComparison(ExpressionType type) {
	switch (type) {
	case ExpressionType::COMPARE_LESSTHAN:
		return ExpressionType::COMPARE_GREATERTHAN;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
	case ExpressionType::COMPARE_GREATERTHAN:
		return ExpressionType::COMPARE_LESSTHAN;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		return ExpressionType::COMPARE_LESSTHANOREQUALTO;
	default:
		return type;
	}
}

struct ColumnMatcher {
	// True when matching a TableFilter expression (uses BoundReferenceExpression(0)); false when matching a
	// LogicalFilter expression (uses BoundColumnRefExpression with `binding`).
	bool is_table_filter = true;
	ColumnBinding binding;

	bool Matches(const Expression &expr) const {
		if (is_table_filter) {
			return expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
			       expr.Cast<BoundReferenceExpression>().Index() == 0;
		}
		return expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF &&
		       expr.Cast<BoundColumnRefExpression>().Binding() == binding;
	}
};

struct ColumnEvalResult {
	double selectivity = 1.0;
	bool used_zonemap = false;
	bool has_predicate = false;
};

struct NumericIntervalState {
	bool active = false;
	bool discrete = false;
	double stat_min = 0.0;
	double stat_max = 0.0;
	double lo = 0.0;
	double hi = 0.0;
	bool lo_exclusive = false;
	bool hi_exclusive = false;
	bool tightened = false;
	bool empty = false;
	bool has_equality = false;
	bool has_discrete_ndv = false;
	double ndv = 1.0;

	void Init(BaseStatistics &stats, idx_t base_card, bool is_sampled, bool ranges_shifting) {
		if (ranges_shifting || stats.GetStatsType() != StatisticsType::NUMERIC_STATS ||
		    !NumericStats::HasMinMax(stats)) {
			return;
		}
		if (!TryValueToDouble(NumericStats::Min(stats), stat_min) ||
		    !TryValueToDouble(NumericStats::Max(stats), stat_max) || stat_max < stat_min) {
			return;
		}
		// On multi-file scans sampled from a subset of files, skip constant-valued columns (likely partitioned).
		if (is_sampled && stat_min == stat_max) {
			return;
		}
		active = true;
		discrete = IsDiscreteType(stats.GetType());
		lo = stat_min;
		hi = stat_max;
		const idx_t hll = stats.GetDistinctCount();
		const idx_t min_max = ComputeMinMaxDomain(stats, base_card);
		if (hll > 0) {
			has_discrete_ndv = true;
			ndv = static_cast<double>(MinValue(hll, MaxValue<idx_t>(1, base_card)));
		} else if (min_max > 0) {
			has_discrete_ndv = true;
			ndv = static_cast<double>(min_max);
		} else {
			// Continuous/DECIMAL columns without HLL distinct counts have no integer-span NDV; keep range
			// interpolation active, but fall back to default selectivity for point equalities (e.g. gmt_offset = -5).
			has_discrete_ndv = false;
			ndv = 1.0 / DEFAULT_FILTER_SELECTIVITY;
		}
	}

	void ApplyBound(ExpressionType cmp, double c) {
		tightened = true;
		switch (cmp) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			has_equality = true;
			if (c < stat_min || c > stat_max) {
				empty = true;
				return;
			}
			if (c > lo || (c == lo && lo_exclusive)) {
				if (c == lo && lo_exclusive) {
					empty = true;
					return;
				}
				lo = c;
				lo_exclusive = false;
			}
			if (c < hi || (c == hi && hi_exclusive)) {
				if (c == hi && hi_exclusive) {
					empty = true;
					return;
				}
				hi = c;
				hi_exclusive = false;
			}
			break;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			if (c > lo) {
				lo = c;
				lo_exclusive = false;
			}
			break;
		case ExpressionType::COMPARE_GREATERTHAN: {
			const double eff = discrete ? (c + 1.0) : c;
			if (eff > lo) {
				lo = eff;
				lo_exclusive = !discrete;
			} else if (eff == lo && !discrete) {
				lo_exclusive = true;
			}
			break;
		}
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			if (c < hi) {
				hi = c;
				hi_exclusive = false;
			}
			break;
		case ExpressionType::COMPARE_LESSTHAN: {
			const double eff = discrete ? (c - 1.0) : c;
			if (eff < hi) {
				hi = eff;
				hi_exclusive = !discrete;
			} else if (eff == hi && !discrete) {
				hi_exclusive = true;
			}
			break;
		}
		default:
			break;
		}
		if (lo > hi || (lo == hi && (lo_exclusive || hi_exclusive))) {
			empty = true;
		}
	}

	double ComputeSelectivity(idx_t base_card, bool is_sampled) const {
		if (!tightened) {
			return 1.0;
		}
		if (empty) {
			return is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0;
		}
		const double card_floor = base_card > 0 ? (1.0 / static_cast<double>(base_card)) : 0.0;
		if (has_equality || (lo == hi && stat_min < stat_max)) {
			if (!has_discrete_ndv) {
				return DEFAULT_FILTER_SELECTIVITY;
			}
			return MaxValue(card_floor, MinValue(1.0, 1.0 / MaxValue(1.0, ndv)));
		}
		// Half-scale before subtracting so finite extremes spanning > DBL_MAX (e.g. [-1e308, +1e308]) never overflow
		// to +Inf and yield NaN.
		const double total_span = (stat_max * 0.5 - stat_min * 0.5) + (discrete ? 0.5 : 0.0);
		if (!std::isfinite(total_span) || total_span <= 0.0) {
			return 1.0;
		}
		const double matched_span = (hi * 0.5 - lo * 0.5) + (discrete ? 0.5 : 0.0);
		if (!std::isfinite(matched_span) || matched_span < 0.0) {
			return 1.0;
		}
		return MaxValue(card_floor, MinValue(1.0, matched_span / total_span));
	}
};

double CombineExponentialBackoff(vector<double> &selectivities) {
	if (selectivities.empty()) {
		return 1.0;
	}
	for (auto &s : selectivities) {
		s = std::isfinite(s) ? MaxValue(0.0, MinValue(1.0, s)) : 1.0;
	}
	std::sort(selectivities.begin(), selectivities.end());
	double combined = 1.0;
	for (idx_t i = 0; i < selectivities.size(); i++) {
		const double s = selectivities[i];
		if (s == 0.0) {
			return 0.0;
		}
		const double exponent = std::pow(0.5, static_cast<double>(MinValue<idx_t>(i, MAX_BACKOFF_EXP)));
		combined *= std::pow(s, exponent);
	}
	return std::isfinite(combined) ? MaxValue(0.0, MinValue(1.0, combined)) : 1.0;
}

struct TaggedTerm {
	const Expression *expr = nullptr;
	bool is_table_filter = true;
};

void FlattenAndTerms(const Expression &expr, bool is_table_filter, vector<TaggedTerm> &terms) {
	if (expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND) {
		const auto &conj = expr.Cast<BoundConjunctionExpression>();
		for (const auto &child : conj.GetChildren()) {
			FlattenAndTerms(*child, is_table_filter, terms);
		}
		return;
	}
	terms.push_back({&expr, is_table_filter});
}

ColumnEvalResult EvaluateSingleColumnExpr(ClientContext &context, const Expression &expr, BaseStatistics &stats,
                                          idx_t base_card, bool is_sampled, bool ranges_shifting,
                                          const ColumnMatcher &matcher);

ColumnEvalResult EvaluateSingleColumnTerms(ClientContext &context, const vector<TaggedTerm> &terms,
                                           BaseStatistics &stats, idx_t base_card, bool is_sampled,
                                           bool ranges_shifting, const ColumnBinding &extra_binding) {
	ColumnEvalResult result;
	NumericIntervalState interval;
	interval.Init(stats, base_card, is_sampled, ranges_shifting);
	vector<double> extra_selectivities;

	for (const auto &tagged : terms) {
		const auto *term = tagged.expr;
		if (!term || ExpressionFilter::IsOptionalExpression(*term)) {
			continue;
		}
		result.has_predicate = true;
		const ColumnMatcher matcher {tagged.is_table_filter, extra_binding};

		// 1. Comparison: col <op> const or const <op> col.
		if (BoundComparisonExpression::IsComparison(*term)) {
			const auto &func = term->Cast<BoundFunctionExpression>();
			const auto &lhs = BoundComparisonExpression::Left(func);
			const auto &rhs = BoundComparisonExpression::Right(func);
			ExpressionType cmp = func.GetExpressionType();
			const Expression *const_expr = nullptr;
			if (matcher.Matches(lhs) && rhs.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				const_expr = &rhs;
			} else if (matcher.Matches(rhs) && lhs.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				const_expr = &lhs;
				cmp = FlipComparison(cmp);
			}
			if (const_expr) {
				const auto &val = const_expr->Cast<BoundConstantExpression>().GetValue();
				if (val.IsNull()) {
					if (cmp == ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
						extra_selectivities.push_back(stats.CanHaveNull() ? (stats.CanHaveNoNull() ? 0.05 : 1.0)
						                                                  : (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0));
					} else if (cmp == ExpressionType::COMPARE_DISTINCT_FROM) {
						extra_selectivities.push_back(
						    stats.CanHaveNull()
						        ? (stats.CanHaveNoNull() ? 0.95 : (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0))
						        : 1.0);
					} else {
						extra_selectivities.push_back(0.0);
					}
					result.used_zonemap = true;
					continue;
				}
				double c = 0.0;
				if (interval.active && TryCastConstantToDouble(val, stats.GetType(), c)) {
					if (cmp == ExpressionType::COMPARE_NOTEQUAL || cmp == ExpressionType::COMPARE_DISTINCT_FROM) {
						if (c < interval.stat_min || c > interval.stat_max) {
							extra_selectivities.push_back(1.0);
						} else {
							extra_selectivities.push_back(1.0 - 1.0 / MaxValue(2.0, interval.ndv));
						}
					} else {
						interval.ApplyBound(cmp, c);
					}
					result.used_zonemap = true;
					continue;
				}
				// String or non-numeric comparison: check DuckDB's zonemap pruning when ranges do not shift.
				if (matcher.is_table_filter && !ranges_shifting) {
					const auto prop = ExpressionFilter::CheckExpressionStatistics(context, *term, stats);
					if (prop == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
						extra_selectivities.push_back(1.0);
						result.used_zonemap = true;
						continue;
					}
					if (prop == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
						extra_selectivities.push_back(is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0);
						result.used_zonemap = true;
						continue;
					}
				}
				extra_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
		}

		// 2. BETWEEN: col BETWEEN lo AND hi.
		if (term->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
		    term->GetExpressionType() == ExpressionType::COMPARE_BETWEEN) {
			const auto &func = term->Cast<BoundFunctionExpression>();
			if (BoundBetweenExpression::HasValidBindData(func) &&
			    matcher.Matches(BoundBetweenExpression::Input(func)) &&
			    BoundBetweenExpression::LowerBound(func).GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
			    BoundBetweenExpression::UpperBound(func).GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
				const auto &lo_val =
				    BoundBetweenExpression::LowerBound(func).Cast<BoundConstantExpression>().GetValue();
				const auto &hi_val =
				    BoundBetweenExpression::UpperBound(func).Cast<BoundConstantExpression>().GetValue();
				if (lo_val.IsNull() || hi_val.IsNull()) {
					extra_selectivities.push_back(0.0);
					result.used_zonemap = true;
					continue;
				}
				double lo_d = 0.0;
				double hi_d = 0.0;
				if (interval.active && TryCastConstantToDouble(lo_val, stats.GetType(), lo_d) &&
				    TryCastConstantToDouble(hi_val, stats.GetType(), hi_d)) {
					interval.ApplyBound(BoundBetweenExpression::LowerComparisonType(func), lo_d);
					interval.ApplyBound(BoundBetweenExpression::UpperComparisonType(func), hi_d);
					result.used_zonemap = true;
					continue;
				}
			}
		}

		// 3. IN / NOT IN.
		if (term->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
		    (term->GetExpressionType() == ExpressionType::COMPARE_IN ||
		     term->GetExpressionType() == ExpressionType::COMPARE_NOT_IN)) {
			const auto &op = term->Cast<BoundOperatorExpression>();
			const auto &children = op.GetChildren();
			if (children.size() >= 2 && matcher.Matches(*children[0])) {
				const bool is_not_in = term->GetExpressionType() == ExpressionType::COMPARE_NOT_IN;
				idx_t in_range = 0;
				idx_t constant_count = 0;
				bool all_constants = true;
				bool has_null = false;
				for (idx_t i = 1; i < children.size(); i++) {
					if (children[i]->GetExpressionClass() != ExpressionClass::BOUND_CONSTANT) {
						all_constants = false;
						break;
					}
					const auto &val = children[i]->Cast<BoundConstantExpression>().GetValue();
					if (val.IsNull()) {
						has_null = true;
						continue;
					}
					constant_count++;
					if (interval.active) {
						double c = 0.0;
						if (TryCastConstantToDouble(val, stats.GetType(), c)) {
							if (c >= interval.stat_min && c <= interval.stat_max) {
								in_range++;
							}
						} else {
							in_range++;
						}
					} else {
						in_range++;
					}
				}
				if (all_constants) {
					if (is_not_in && has_null) {
						// In SQL three-valued logic, `col NOT IN (..., NULL)` never evaluates to TRUE.
						extra_selectivities.push_back(0.0);
						result.used_zonemap = true;
						continue;
					}
					if (ranges_shifting) {
						extra_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
						continue;
					}
					double in_sel = DEFAULT_FILTER_SELECTIVITY;
					if (constant_count == 0 || in_range == 0) {
						in_sel = is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0;
					} else if (interval.active) {
						in_sel = MinValue(1.0, static_cast<double>(in_range) / MaxValue(1.0, interval.ndv));
					} else {
						in_sel = MinValue(0.8, static_cast<double>(in_range) * 0.05);
					}
					extra_selectivities.push_back(is_not_in ? MaxValue(0.05, 1.0 - in_sel) : in_sel);
					result.used_zonemap = true;
					continue;
				}
			}
		}

		// 4. IS NULL / IS NOT NULL.
		if (term->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
		    (term->GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
		     term->GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL)) {
			const auto &op = term->Cast<BoundOperatorExpression>();
			if (op.GetChildren().size() == 1 && matcher.Matches(*op.GetChildren()[0])) {
				const bool is_null = term->GetExpressionType() == ExpressionType::OPERATOR_IS_NULL;
				double sel = is_null ? 0.05 : 0.95;
				if (!stats.CanHaveNull()) {
					sel = is_null ? (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0) : 1.0;
				} else if (!stats.CanHaveNoNull()) {
					sel = is_null ? 1.0 : (is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0);
				}
				extra_selectivities.push_back(sel);
				result.used_zonemap = true;
				continue;
			}
		}

		// 4b. Logical NOT over a single-column predicate (e.g. DuckDB lowers NOT IN / NOT BETWEEN to OPERATOR_NOT).
		if (term->GetExpressionClass() == ExpressionClass::BOUND_OPERATOR &&
		    term->GetExpressionType() == ExpressionType::OPERATOR_NOT) {
			const auto &op = term->Cast<BoundOperatorExpression>();
			if (op.GetChildren().size() == 1) {
				const auto inner = EvaluateSingleColumnExpr(context, *op.GetChildren()[0], stats, base_card, is_sampled,
				                                            ranges_shifting, matcher);
				if (inner.used_zonemap) {
					const double negated = MaxValue(0.0, MinValue(1.0, 1.0 - inner.selectivity));
					extra_selectivities.push_back(negated == 0.0 && is_sampled ? SAMPLED_EMPTY_FLOOR : negated);
					result.used_zonemap = true;
					continue;
				}
			}
		}

		// 5. Disjunction (OR): inclusion-exclusion across branches.
		if (term->GetExpressionType() == ExpressionType::CONJUNCTION_OR) {
			const auto &disj = term->Cast<BoundConjunctionExpression>();
			double miss_prob = 1.0;
			bool any_zonemap = false;
			for (const auto &branch : disj.GetChildren()) {
				const auto branch_res =
				    EvaluateSingleColumnExpr(context, *branch, stats, base_card, is_sampled, ranges_shifting, matcher);
				any_zonemap |= branch_res.used_zonemap;
				miss_prob *= (1.0 - MaxValue(0.0, MinValue(1.0, branch_res.selectivity)));
			}
			extra_selectivities.push_back(MaxValue(0.0, MinValue(1.0, 1.0 - miss_prob)));
			result.used_zonemap |= any_zonemap;
			continue;
		}

		// 6. Fallback: check DuckDB's generic expression-statistics propagation on TableFilters when ranges hold.
		if (matcher.is_table_filter && !ranges_shifting) {
			const auto prop = ExpressionFilter::CheckExpressionStatistics(context, *term, stats);
			if (prop == FilterPropagateResult::FILTER_ALWAYS_TRUE) {
				extra_selectivities.push_back(1.0);
				result.used_zonemap = true;
				continue;
			}
			if (prop == FilterPropagateResult::FILTER_ALWAYS_FALSE) {
				extra_selectivities.push_back(is_sampled ? SAMPLED_EMPTY_FLOOR : 0.0);
				result.used_zonemap = true;
				continue;
			}
		}
		extra_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
	}

	if (interval.tightened) {
		extra_selectivities.push_back(interval.ComputeSelectivity(base_card, is_sampled));
	}
	result.selectivity = CombineExponentialBackoff(extra_selectivities);
	return result;
}

ColumnEvalResult EvaluateSingleColumnExpr(ClientContext &context, const Expression &expr, BaseStatistics &stats,
                                          idx_t base_card, bool is_sampled, bool ranges_shifting,
                                          const ColumnMatcher &matcher) {
	vector<TaggedTerm> terms;
	FlattenAndTerms(expr, matcher.is_table_filter, terms);
	return EvaluateSingleColumnTerms(context, terms, stats, base_card, is_sampled, ranges_shifting, matcher.binding);
}

// Extracts the single ColumnBinding referenced by `expr` if every BoundColumnRefExpression inside it points to the
// exact same column of `table_index`.
bool TryGetSingleColumnBinding(const Expression &expr, TableIndex table_index, ColumnBinding &out_binding) {
	bool found = false;
	bool valid = true;
	std::function<void(const Expression &)> visit = [&](const Expression &e) {
		if (!valid) {
			return;
		}
		if (e.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
			const auto b = e.Cast<BoundColumnRefExpression>().Binding();
			if (b.table_index != table_index) {
				valid = false;
				return;
			}
			if (!found) {
				out_binding = b;
				found = true;
			} else if (out_binding != b) {
				valid = false;
			}
			return;
		}
		ExpressionIterator::EnumerateChildren(e, [&](const Expression &child) { visit(child); });
	};
	visit(expr);
	return valid && found;
}

idx_t ScaleCardinality(idx_t base_cardinality, double selectivity) {
	if (base_cardinality == 0 || selectivity <= 0.0) {
		return 0;
	}
	if (!std::isfinite(selectivity) || selectivity >= 1.0) {
		return base_cardinality;
	}
	const double scaled = std::round(static_cast<double>(base_cardinality) * selectivity);
	if (!std::isfinite(scaled) || scaled >= static_cast<double>(base_cardinality)) {
		return base_cardinality;
	}
	return MinValue(base_cardinality, MaxValue<idx_t>(1, static_cast<idx_t>(scaled)));
}

bool RefineRecursive(ClientContext &context, LogicalOperator &op) {
	bool any_child_refined = false;
	for (auto &child : op.children) {
		any_child_refined |= RefineRecursive(context, *child);
	}
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_GET: {
		auto &get = op.Cast<LogicalGet>();
		if (!ReadsFiles(get) || get.extra_info.sample_options) {
			return false;
		}
		const auto est = EstimateParquetZonemapScan(context, get);
		if (est.used_zonemap ||
		    (est.base_cardinality > 0 && est.estimated_cardinality < get.EstimateCardinality(context))) {
			get.SetEstimatedCardinality(est.estimated_cardinality);
			return true;
		}
		return false;
	}
	case LogicalOperatorType::LOGICAL_FILTER: {
		auto &filter = op.Cast<LogicalFilter>();
		if (filter.children.size() != 1) {
			return false;
		}
		if (filter.children[0]->type == LogicalOperatorType::LOGICAL_GET && ReadsFiles(*filter.children[0]) &&
		    !filter.children[0]->Cast<LogicalGet>().extra_info.sample_options) {
			auto &get = filter.children[0]->Cast<LogicalGet>();
			vector<const Expression *> extra;
			extra.reserve(filter.expressions.size());
			for (const auto &expr : filter.expressions) {
				extra.push_back(expr.get());
			}
			const auto est = EstimateParquetZonemapScan(context, get, extra);
			if (est.used_zonemap ||
			    (est.base_cardinality > 0 && est.estimated_cardinality < filter.EstimateCardinality(context))) {
				filter.SetEstimatedCardinality(est.estimated_cardinality);
				return true;
			}
		}
		const idx_t child_card = filter.children[0]->EstimateCardinality(context);
		const idx_t current = filter.EstimateCardinality(context);
		if (child_card < current) {
			filter.SetEstimatedCardinality(child_card);
			return true;
		}
		return false;
	}
	case LogicalOperatorType::LOGICAL_PROJECTION:
	case LogicalOperatorType::LOGICAL_SECURE_VIEW:
	case LogicalOperatorType::LOGICAL_ORDER_BY: {
		if (op.children.size() == 1) {
			const idx_t child_card = op.children[0]->EstimateCardinality(context);
			const idx_t current = op.EstimateCardinality(context);
			if (any_child_refined || child_card < current) {
				op.SetEstimatedCardinality(child_card);
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

} // namespace

ZonemapEstimate EstimateParquetZonemapScan(ClientContext &context, const LogicalGet &get,
                                           const vector<const Expression *> &extra_filters, idx_t worker_count,
                                           ParquetWidthCache *width_cache) {
	ZonemapEstimate result;
	if (!ReadsFiles(get)) {
		return result;
	}
	// Respect catalog-provided table cardinality/statistics (e.g. DuckLake / Iceberg / custom lakehouse tables),
	// matching EstimateRowsByFileSize's DSK-OPT-027 contract.
	const auto *mf = dynamic_cast<const MultiFileBindData *>(get.bind_data.get());
	const bool has_catalog_cardinality = mf && mf->file_list && mf->file_list->GetCardinality(context) != nullptr;

	// Always populate Parquet-measured variable-length column widths when requested (even on lakehouse tables).
	const auto &column_ids = get.GetColumnIds();
	const auto &proj_ids = get.projection_ids;
	const idx_t out_count = proj_ids.empty() ? column_ids.size() : proj_ids.size();
	if (width_cache && mf) {
		bool needs_var_widths = false;
		for (idx_t i = 0; i < out_count; i++) {
			const idx_t col_pos = proj_ids.empty() ? i : proj_ids[i];
			if (col_pos >= column_ids.size()) {
				continue;
			}
			const auto &col_idx = column_ids[col_pos];
			if (!col_idx.IsVirtualColumn() && !col_idx.IsRowIdColumn() && !col_idx.HasChildren() &&
			    !TypeIsConstantSize(get.GetColumnType(col_idx).InternalType())) {
				needs_var_widths = true;
				break;
			}
		}
		if (needs_var_widths) {
			const auto &file_widths =
			    GetParquetFileColumnWidths(context, *mf, get.function.GetName().GetIdentifierName(), *width_cache);
			if (!file_widths.empty()) {
				for (idx_t i = 0; i < out_count; i++) {
					const idx_t col_pos = proj_ids.empty() ? i : proj_ids[i];
					if (col_pos >= column_ids.size()) {
						continue;
					}
					const auto &col_idx = column_ids[col_pos];
					if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
						continue;
					}
					const idx_t primary = col_idx.GetPrimaryIndex();
					const auto &col_type = get.GetColumnType(col_idx);
					if (primary >= get.names.size() || TypeIsConstantSize(col_type.InternalType())) {
						continue;
					}
					const auto w_it = file_widths.find(StringUtil::Lower(get.names[primary].GetIdentifierName()));
					if (w_it != file_widths.end() && std::isfinite(w_it->second) && w_it->second > 0.0) {
						result.column_widths.emplace(ColumnBinding(get.table_index, ProjectionIndex(col_pos)),
						                             MaxValue(EstimateValueBytes(col_type), w_it->second));
					}
				}
			}
		}
	}

	if (has_catalog_cardinality) {
		return result;
	}

	// EstimateSourceCardinality is non-const in DuckDB even though it does not mutate the LogicalGet; query the
	// bind data directly when possible and fall back cleanly.
	idx_t base_card = 0;
	if (get.function.cardinality && get.bind_data) {
		const auto node_stats = get.function.cardinality(context, get.bind_data.get());
		if (node_stats && node_stats->has_estimated_cardinality) {
			base_card = node_stats->estimated_cardinality;
		}
	}
	result.base_cardinality = base_card;
	result.estimated_cardinality = base_card;
	result.row_retention = base_card > 0 ? 1.0 : 0.0;

	MultiFileStatsSampler sampler(context, get.function, get.bind_data.get());
	const idx_t total_file_count = sampler.TotalFileCount();
	if (base_card == 0 && total_file_count > 1) {
		base_card = sampler.EstimateFallbackCardinality();
		result.base_cardinality = base_card;
		result.estimated_cardinality = base_card;
		result.row_retention = base_card > 0 ? 1.0 : 0.0;
	}
	const idx_t first_file_rows = sampler.FirstFileRows();
	const idx_t low_card_threshold = LowCardinalityKeyThreshold(worker_count);

	// 1. Collect MIN_MAX domains, ranges, and low-cardinality flags for projected columns.
	for (idx_t i = 0; i < out_count; i++) {
		const idx_t col_pos = proj_ids.empty() ? i : proj_ids[i];
		if (col_pos >= column_ids.size()) {
			continue;
		}
		const auto &col_idx = column_ids[col_pos];
		if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren() ||
		    col_idx.GetPrimaryIndex() >= get.names.size()) {
			continue;
		}
		const auto &col_name = get.names[col_idx.GetPrimaryIndex()];
		const auto &expected_type = get.GetColumnType(col_idx);
		const auto sampled = sampler.GetColumnStats(col_idx, col_name, expected_type);
		if (!sampled.stats) {
			continue;
		}
		const ColumnBinding binding(get.table_index, ProjectionIndex(col_pos));
		const idx_t sample_first_rows = sampled.first_file_rows > 0 ? sampled.first_file_rows : first_file_rows;
		if (sampled.ranges_shifting) {
			// Ranges shift or are disjoint across sampled files: never export partial column_ranges or low-card flags,
			// but still scale dense-per-file primary keys by exact total_file_count so PK domains stay accurate.
			if (sampled.first_file_stats && total_file_count > 1 && sample_first_rows > 0) {
				const idx_t f0_domain = ComputeMinMaxDomain(*sampled.first_file_stats, base_card);
				const bool dense_per_file = f0_domain >= sample_first_rows / 2 && f0_domain <= sample_first_rows * 2;
				if (dense_per_file) {
					const double scaled = static_cast<double>(f0_domain) * static_cast<double>(total_file_count);
					const idx_t domain =
					    scaled >= static_cast<double>(base_card) ? base_card : static_cast<idx_t>(scaled);
					result.column_domains.emplace(binding, domain);
				}
			}
			continue;
		}
		idx_t domain = ComputeMinMaxDomain(*sampled.stats, base_card);
		if (domain == 0) {
			continue;
		}
		if (sampled.is_sampled) {
			// Skip constant columns sampled from a subset of files (likely partitioned by that column).
			if (domain <= 1) {
				continue;
			}
			if (domain <= low_card_threshold) {
				result.low_cardinality_columns.insert(binding);
			}
			const bool dense_per_file =
			    sample_first_rows > 0 && domain >= sample_first_rows / 2 && domain <= sample_first_rows * 2;
			if (dense_per_file && total_file_count > 1) {
				const double scaled = static_cast<double>(domain) * static_cast<double>(total_file_count);
				domain = scaled >= static_cast<double>(base_card) ? base_card : static_cast<idx_t>(scaled);
				result.column_domains.emplace(binding, domain);
				continue;
			}
			// A uniform multi-file sample whose span already covers >= 50% of the entire table (e.g. round-robin
			// sharded primary keys such as date_sk or cd_demo_sk) proves a full-table PK-scale domain.
			const bool full_table_span = domain * 2 >= base_card;
			if (!full_table_span && (domain < 64 || (sample_first_rows > 0 && domain > sample_first_rows * 2))) {
				continue;
			}
		} else if (domain <= low_card_threshold) {
			result.low_cardinality_columns.insert(binding);
		}
		result.column_domains.emplace(binding, domain);
		double lo = 0.0;
		double hi = 0.0;
		if (TryValueToDouble(NumericStats::Min(*sampled.stats), lo) &&
		    TryValueToDouble(NumericStats::Max(*sampled.stats), hi) && hi >= lo) {
			result.column_ranges.emplace(binding, ZonemapRange {lo, hi, sampled.is_sampled});
		}
	}

	if (!get.table_filters.HasFilters() && !get.table_filters.HasMultiColumnFilters() && extra_filters.empty()) {
		return result;
	}

	// 2. Group all single-column predicates (TableFilter + LogicalFilter) into one shared interval per column so
	// split bounds (e.g. a >= 100 in TableFilter and a <= 50 in LogicalFilter) tighten and detect contradictions
	// cleanly, and account for multi-column table filters as well.
	struct PerColumnPredicates {
		ColumnIndex col_idx;
		vector<TaggedTerm> terms;
		ColumnBinding extra_binding;
	};
	unordered_map<idx_t, PerColumnPredicates> per_column;
	vector<double> unattributed_selectivities;

	for (const auto &entry : get.table_filters) {
		if (ExpressionFilter::IsOptionalFilter(entry.Filter())) {
			continue;
		}
		const auto &expr_filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "EstimateParquetZonemapScan");
		if (expr_filter.column_indexes.size() > 1) {
			unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		const auto &col_idx = get.GetColumnIndex(entry.GetIndex());
		if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
			unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		auto &bucket = per_column[col_idx.GetPrimaryIndex()];
		bucket.col_idx = col_idx;
		FlattenAndTerms(*expr_filter.expr, /*is_table_filter=*/true, bucket.terms);
	}
	for (const auto &multi_filter : get.table_filters.GetMultiColumnFilters()) {
		if (multi_filter && !ExpressionFilter::IsOptionalFilter(*multi_filter)) {
			unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
		}
	}

	for (const auto *extra : extra_filters) {
		if (!extra) {
			continue;
		}
		vector<TaggedTerm> flat_terms;
		FlattenAndTerms(*extra, /*is_table_filter=*/false, flat_terms);
		for (const auto &tagged : flat_terms) {
			ColumnBinding binding;
			if (!TryGetSingleColumnBinding(*tagged.expr, get.table_index, binding)) {
				unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
			// LogicalGet::GetColumnBindings emits ProjectionIndex values that already index into get.column_ids.
			const idx_t col_pos = binding.column_index;
			if (col_pos >= column_ids.size()) {
				unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
			const auto &col_idx = column_ids[col_pos];
			if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
				unattributed_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
				continue;
			}
			auto &bucket = per_column[col_idx.GetPrimaryIndex()];
			bucket.col_idx = col_idx;
			bucket.extra_binding = binding;
			bucket.terms.push_back(tagged);
		}
	}

	vector<double> col_selectivities = unattributed_selectivities;
	for (const auto &entry : per_column) {
		const auto &bucket = entry.second;
		const idx_t primary = bucket.col_idx.GetPrimaryIndex();
		if (primary >= get.names.size()) {
			col_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		const auto sampled =
		    sampler.GetColumnStats(bucket.col_idx, get.names[primary], get.GetColumnType(bucket.col_idx));
		if (!sampled.stats) {
			col_selectivities.push_back(DEFAULT_FILTER_SELECTIVITY);
			continue;
		}
		const auto res = EvaluateSingleColumnTerms(context, bucket.terms, *sampled.stats, base_card, sampled.is_sampled,
		                                           sampled.ranges_shifting, bucket.extra_binding);
		result.used_zonemap |= res.used_zonemap;
		if (res.has_predicate) {
			col_selectivities.push_back(res.selectivity);
		}
	}

	if (!result.used_zonemap && col_selectivities.size() < 2) {
		return result;
	}
	const double combined_sel = CombineExponentialBackoff(col_selectivities);
	result.estimated_cardinality = ScaleCardinality(base_card, combined_sel);
	result.row_retention =
	    base_card == 0
	        ? 0.0
	        : MinValue(1.0, static_cast<double>(result.estimated_cardinality) / static_cast<double>(base_card));
	return result;
}

PhysicalScanColumnMetadata InspectPhysicalScanColumnMetadata(ClientContext &context, const PhysicalTableScan &scan,
                                                             idx_t worker_count, ParquetWidthCache &width_cache) {
	PhysicalScanColumnMetadata meta;
	const idx_t out_count = scan.types.size();
	meta.column_bytes.resize(out_count);
	meta.low_cardinality_columns.resize(out_count, false);
	bool needs_var_widths = false;
	for (idx_t i = 0; i < out_count; i++) {
		meta.column_bytes[i] = EstimateValueBytes(scan.types[i]);
		if (scan.types[i].id() == LogicalTypeId::BOOLEAN) {
			meta.low_cardinality_columns[i] = true;
		}
		if (!TypeIsConstantSize(scan.types[i].InternalType())) {
			needs_var_widths = true;
		}
	}
	const auto *mf = dynamic_cast<const MultiFileBindData *>(scan.bind_data.get());
	if (!mf) {
		return meta;
	}
	if (needs_var_widths) {
		const auto &file_widths =
		    GetParquetFileColumnWidths(context, *mf, scan.function.GetName().GetIdentifierName(), width_cache);
		if (!file_widths.empty()) {
			for (idx_t i = 0; i < out_count; i++) {
				if (TypeIsConstantSize(scan.types[i].InternalType())) {
					continue;
				}
				const idx_t pos = scan.projection_ids.empty() ? i : scan.projection_ids[i];
				if (pos >= scan.column_ids.size()) {
					continue;
				}
				const auto &col_idx = scan.column_ids[pos];
				if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
					continue;
				}
				const idx_t primary = col_idx.GetPrimaryIndex();
				if (primary >= scan.names.size()) {
					continue;
				}
				const auto w_it = file_widths.find(StringUtil::Lower(scan.names[primary]));
				if (w_it != file_widths.end() && std::isfinite(w_it->second) && w_it->second > 0.0) {
					meta.column_bytes[i] = MaxValue(meta.column_bytes[i], w_it->second);
				}
			}
		}
	}
	// Check verified discrete low-cardinality columns using the same multi-file footer sampler.
	const idx_t base_card = EstimateRowsBeforeFilters(context, scan);
	const idx_t low_card_threshold = LowCardinalityKeyThreshold(worker_count);
	MultiFileStatsSampler sampler(context, scan.function, scan.bind_data.get());
	for (idx_t i = 0; i < out_count; i++) {
		if (meta.low_cardinality_columns[i] || !IsDiscreteType(scan.types[i])) {
			continue;
		}
		const idx_t pos = scan.projection_ids.empty() ? i : scan.projection_ids[i];
		if (pos >= scan.column_ids.size()) {
			continue;
		}
		const auto &col_idx = scan.column_ids[pos];
		if (col_idx.IsVirtualColumn() || col_idx.IsRowIdColumn() || col_idx.HasChildren()) {
			continue;
		}
		const idx_t primary = col_idx.GetPrimaryIndex();
		if (primary >= scan.names.size()) {
			continue;
		}
		const auto sampled = sampler.GetColumnStats(col_idx, Identifier(scan.names[primary]), scan.types[i]);
		if (!sampled.stats || sampled.ranges_shifting) {
			continue;
		}
		const idx_t domain =
		    ComputeMinMaxDomain(*sampled.stats, MaxValue<idx_t>(base_card, scan.estimated_cardinality));
		if (domain > 0 && domain <= low_card_threshold && (!sampled.is_sampled || domain > 1)) {
			meta.low_cardinality_columns[i] = true;
		}
	}
	return meta;
}

void RefineLogicalPlanCardinalities(ClientContext &context, LogicalOperator &root) {
	RefineRecursive(context, root);
}

} // namespace duckskein
} // namespace duckdb
