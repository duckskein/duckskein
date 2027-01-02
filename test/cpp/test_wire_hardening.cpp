#include "catch.hpp"
#include "test_cluster.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/allocator.hpp"
#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/multi_file/multi_file_states.hpp"
#include "duckdb/common/multi_file/table_function_multi_file.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/common/types/geometry.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/types/variant.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/fsst_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/variant/variant_shredding.hpp"
#include "duckdb/execution/execution_context.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/planner/expression/bound_case_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/planner.hpp"
#include "duckskein/common/bytes_read_stream.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/join_key_filter.hpp"
#include "duckskein/exchange/query_exchanges.hpp"
#include "duckskein/exchange/row_batch.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/execution/window_exchange.hpp"
#include "duckskein/network/tcp_transport.hpp"
#include "duckskein/planning/distributed_plan.hpp"
#include "duckskein/planning/scan_files.hpp"
#include "duckskein/planning/snapshot_scan.hpp"

#include <atomic>
#include <fstream>
#include <memory>
#include <thread>
#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace duckdb;
using namespace duckdb::duckskein;
using Catch::Matchers::Contains;

namespace {

constexpr data_t EMPTY_BYTE = 0;

struct TrackStats : public PrivateAllocatorData {
	std::atomic<idx_t> live_bytes {0};
	std::atomic<idx_t> peak_bytes {0};
	std::atomic<idx_t> total_allocs {0};
};

Allocator MakeTrackingAllocator(TrackStats *&out_stats) {
	auto data = make_uniq<TrackStats>();
	out_stats = data.get();
	return Allocator(
	    [](PrivateAllocatorData *priv, idx_t size) -> data_ptr_t {
		    auto &s = *reinterpret_cast<TrackStats *>(priv);
		    s.total_allocs.fetch_add(1, std::memory_order_relaxed);
		    const auto now = s.live_bytes.fetch_add(size, std::memory_order_relaxed) + size;
		    idx_t prev = s.peak_bytes.load(std::memory_order_relaxed);
		    while (now > prev && !s.peak_bytes.compare_exchange_weak(prev, now, std::memory_order_relaxed)) {
		    }
		    return Allocator::DefaultAllocate(priv, size);
	    },
	    [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t size) {
		    auto &s = *reinterpret_cast<TrackStats *>(priv);
		    s.live_bytes.fetch_sub(size, std::memory_order_relaxed);
		    Allocator::DefaultFree(priv, ptr, size);
	    },
	    [](PrivateAllocatorData *priv, data_ptr_t ptr, idx_t old_size, idx_t new_size) -> data_ptr_t {
		    auto &s = *reinterpret_cast<TrackStats *>(priv);
		    s.live_bytes.fetch_sub(old_size, std::memory_order_relaxed);
		    const auto now = s.live_bytes.fetch_add(new_size, std::memory_order_relaxed) + new_size;
		    idx_t prev = s.peak_bytes.load(std::memory_order_relaxed);
		    while (now > prev && !s.peak_bytes.compare_exchange_weak(prev, now, std::memory_order_relaxed)) {
		    }
		    return Allocator::DefaultReallocate(priv, ptr, old_size, new_size);
	    },
	    std::move(data));
}

template <class FN>
MemoryStream EncodeSingleColumnFrame(uint32_t rows, FN &&write_col) {
	MemoryStream stream;
	stream.Write<uint32_t>(0);
	stream.Write<uint32_t>(rows);
	stream.Write<uint8_t>(ChunkCodec::CODEC_RAW);
	BinarySerializer serializer(stream);
	serializer.Begin();
	serializer.WriteList(100, "columns", 1, [&](Serializer::List &list, idx_t) {
		list.WriteObject([&](Serializer &obj) { write_col(obj); });
	});
	serializer.End();
	return stream;
}

AllocatedData ToAllocated(const MemoryStream &stream) {
	auto data = Allocator::DefaultAllocator().Allocate(stream.GetPosition());
	if (stream.GetPosition() > 0) {
		memcpy(data.get(), stream.GetData(), stream.GetPosition());
	}
	return data;
}

} // namespace

TEST_CASE("ChunkCodec rejects LIST memory-amplification bombs and oversized CODEC_RAW frames (DSK-EXCHANGE-017)",
          "[wire_hardening][exchange]") {
	SECTION("LIST<INT> with huge list_size and CONSTANT_VECTOR child is rejected before materialization") {
		auto frame = EncodeSingleColumnFrame(1, [](Serializer &obj) {
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(104, "list_size", 4000000000ULL);
			obj.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
				el.WriteObject([](Serializer &e) {
					e.WriteProperty<uint64_t>(100, "offset", 0);
					e.WriteProperty<uint64_t>(101, "length", 4000000000ULL);
				});
			});
			obj.WriteObject(106, "child", [](Serializer &c) {
				c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
				c.WriteProperty(100, "has_validity_mask", false);
				const int32_t val = 42;
				c.WriteProperty(102, "data", const_data_ptr_cast(&val), sizeof(val));
			});
		});
		TrackStats *stats = nullptr;
		auto alloc = MakeTrackingAllocator(stats);
		DataChunk decoded;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
		                                           {LogicalType::LIST(LogicalType::INTEGER)}, decoded, alloc),
		                    Contains("MALFORMED_ROWS") && Contains("list materialization exceeds wire budget"));
		REQUIRE(stats->peak_bytes.load() < 65536);
		REQUIRE(stats->live_bytes.load() == 0);
	}

	SECTION("LIST<INT> with huge list_size, zero-length entry, and SEQUENCE_VECTOR child is rejected") {
		auto frame = EncodeSingleColumnFrame(1, [](Serializer &obj) {
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(104, "list_size", 2000000000ULL);
			obj.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
				el.WriteObject([](Serializer &e) {
					e.WriteProperty<uint64_t>(100, "offset", 0);
					e.WriteProperty<uint64_t>(101, "length", 0);
				});
			});
			obj.WriteObject(106, "child", [](Serializer &c) {
				c.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
				c.WriteProperty<int64_t>(91, "seq_start", 0);
				c.WriteProperty<int64_t>(92, "seq_increment", 1);
			});
		});
		DataChunk decoded;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
		                                           {LogicalType::LIST(LogicalType::INTEGER)}, decoded),
		                    Contains("list materialization exceeds wire budget"));
	}

	SECTION("3-level overlapping LIST<LIST<LIST<INT>>> exponential fanout is rejected, small overlap succeeds") {
		const auto triple_list = LogicalType::LIST(LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER)));
		const auto write_overlapping_level = [](Serializer &obj, idx_t count, idx_t child_size, auto &&write_child) {
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(104, "list_size", child_size);
			obj.WriteList(105, "entries", count, [&](Serializer::List &el, idx_t) {
				el.WriteObject([&](Serializer &e) {
					e.WriteProperty<uint64_t>(100, "offset", 0);
					e.WriteProperty<uint64_t>(101, "length", child_size);
				});
			});
			obj.WriteObject(106, "child", write_child);
		};
		auto bomb = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &outer) {
			write_overlapping_level(outer, STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE, [&](Serializer &mid) {
				write_overlapping_level(mid, STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE, [&](Serializer &inner) {
					write_overlapping_level(inner, STANDARD_VECTOR_SIZE, STANDARD_VECTOR_SIZE, [&](Serializer &leaf) {
						leaf.WriteProperty(100, "has_validity_mask", false);
						vector<int32_t> vals(STANDARD_VECTOR_SIZE, 7);
						leaf.WriteProperty(102, "data", const_data_ptr_cast(vals.data()),
						                   vals.size() * sizeof(int32_t));
					});
				});
			});
		});
		DataChunk bomb_out;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(bomb.GetData(), bomb.GetPosition(), {triple_list}, bomb_out),
		                    Contains("list materialization exceeds wire budget"));

		// Small legitimate overlapping LIST<LIST<INT>> decodes cleanly.
		const auto double_list = LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER));
		auto small_overlap = EncodeSingleColumnFrame(2, [&](Serializer &outer) {
			write_overlapping_level(outer, 2, 2, [&](Serializer &inner) {
				write_overlapping_level(inner, 2, 2, [&](Serializer &leaf) {
					leaf.WriteProperty(100, "has_validity_mask", false);
					const int32_t vals[2] = {10, 20};
					leaf.WriteProperty(102, "data", const_data_ptr_cast(vals), sizeof(vals));
				});
			});
		});
		DataChunk ok_out;
		ChunkCodec::DecodeRows(small_overlap.GetData(), small_overlap.GetPosition(), {double_list}, ok_out);
		REQUIRE(ok_out.size() == 2);
		REQUIRE(ok_out.GetValue(0, 0).ToString() == "[[10, 20], [10, 20]]");
		REQUIRE(ok_out.GetValue(0, 1).ToString() == "[[10, 20], [10, 20]]");
	}

	SECTION("SHREDDED_VECTOR carrying LIST<INT> with huge list_size is rejected") {
		const auto shredded_struct = LogicalType::STRUCT({{"unshredded", VariantShredding::GetUnshreddedType()},
		                                                  {"shredded", LogicalType::LIST(LogicalType::INTEGER)}});
		auto frame = EncodeSingleColumnFrame(1, [&](Serializer &v) {
			v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
			v.WriteProperty(91, "shredded_type", shredded_struct);
			v.WriteObject(92, "shredded_data", [](Serializer &sd) {
				sd.WriteProperty(100, "has_validity_mask", false);
				sd.WriteList(103, "children", 2, [](Serializer::List &cl, idx_t ci) {
					cl.WriteObject([&](Serializer &c) {
						if (ci == 0) {
							// Unshredded VARIANT struct with 1 NULL row.
							c.WriteProperty(100, "has_validity_mask", true);
							const uint64_t null_mask = 0;
							c.WriteProperty(101, "validity", const_data_ptr_cast(&null_mask),
							                ValidityMask::ValidityMaskSize(1));
							c.WriteList(103, "children", 4, [](Serializer::List &fl, idx_t fi) {
								fl.WriteObject([&](Serializer &f) {
									f.WriteProperty(100, "has_validity_mask", true);
									const uint64_t nm = 0;
									f.WriteProperty(101, "validity", const_data_ptr_cast(&nm),
									                ValidityMask::ValidityMaskSize(1));
									if (fi <= 2) {
										f.WriteProperty<uint64_t>(104, "list_size", 0);
										f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
											el.WriteObject([](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 0);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &lc) {
											lc.WriteProperty(100, "has_validity_mask", false);
											if (fi == 0) {
												lc.WriteProperty<optional_idx>(107, "byte_data_length",
												                               optional_idx(0));
												lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
												lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
											} else {
												lc.WriteList(103, "children", 2, [](Serializer::List &sl, idx_t) {
													sl.WriteObject([](Serializer &sf) {
														sf.WriteProperty(100, "has_validity_mask", false);
														sf.WriteProperty(102, "data", &EMPTY_BYTE, 0);
													});
												});
											}
										});
									} else {
										f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
										const uint32_t zero = 0;
										f.WriteProperty(108, "length_data", const_data_ptr_cast(&zero), sizeof(zero));
										f.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
									}
								});
							});
						} else {
							c.WriteProperty(100, "has_validity_mask", false);
							c.WriteProperty<uint64_t>(104, "list_size", 4000000000ULL);
							c.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
								el.WriteObject([](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", 4000000000ULL);
								});
							});
							c.WriteObject(106, "child", [](Serializer &lc) {
								lc.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								lc.WriteProperty(100, "has_validity_mask", false);
								const int32_t v = 9;
								lc.WriteProperty(102, "data", const_data_ptr_cast(&v), sizeof(v));
							});
						}
					});
				});
			});
		});
		DataChunk decoded;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARIANT()}, decoded),
		    Contains("list materialization exceeds wire budget"));
	}

	SECTION("DICTIONARY_VECTOR wrapping LIST charges Slice/list materialization accurately") {
		const auto encode_dict_list = [&](uint64_t list_size, uint64_t elem_len) {
			return EncodeSingleColumnFrame(2, [&](Serializer &d) {
				d.WriteProperty(90, "vector_type", VectorType::DICTIONARY_VECTOR);
				const sel_t sel[2] = {0, 0};
				d.WriteProperty(91, "sel_vector", const_data_ptr_cast(sel), sizeof(sel));
				d.WriteProperty<idx_t>(92, "dict_count", 1);
				d.WriteProperty(100, "has_validity_mask", false);
				d.WriteProperty<uint64_t>(104, "list_size", list_size);
				d.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", elem_len);
					});
				});
				d.WriteObject(106, "child", [](Serializer &c) {
					c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
					c.WriteProperty(100, "has_validity_mask", false);
					const int32_t v = 5;
					c.WriteProperty(102, "data", const_data_ptr_cast(&v), sizeof(v));
				});
			});
		};
		auto huge_dict = encode_dict_list(5000000ULL, 5000000ULL);
		DataChunk bad_out;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(huge_dict.GetData(), huge_dict.GetPosition(),
		                                           {LogicalType::LIST(LogicalType::INTEGER)}, bad_out),
		                    Contains("exceeds wire budget"));

		auto small_dict = encode_dict_list(3, 3);
		DataChunk ok_out;
		ChunkCodec::DecodeRows(small_dict.GetData(), small_dict.GetPosition(),
		                       {LogicalType::LIST(LogicalType::INTEGER)}, ok_out);
		REQUIRE(ok_out.size() == 2);
		REQUIRE(ok_out.GetValue(0, 0).ToString() == "[5, 5, 5]");
		REQUIRE(ok_out.GetValue(0, 1).ToString() == "[5, 5, 5]");
	}

	SECTION("CODEC_RAW enforces MAX_UNCOMPRESSED_CHUNK_BYTES before deserializing") {
		data_t header[ChunkCodec::HEADER_BYTES + 1] = {};
		Store<uint32_t>(0, header);
		Store<uint32_t>(1, header + sizeof(uint32_t));
		header[ChunkCodec::HEADER_BYTES] = ChunkCodec::CODEC_RAW;
		TrackStats *stats = nullptr;
		auto alloc = MakeTrackingAllocator(stats);
		DataChunk decoded;
		const idx_t huge_frame_size = ChunkCodec::HEADER_BYTES + 1 + ChunkCodec::MAX_UNCOMPRESSED_CHUNK_BYTES + 1;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(header, huge_frame_size, {LogicalType::INTEGER}, decoded, alloc),
		                    Contains("MALFORMED_ROWS") && Contains("rows payload exceeds maximum size"));
		REQUIRE(stats->total_allocs.load() == 0);
	}
}

TEST_CASE("Zero-row EXCHANGE_ROWS frames are rejected at QueryExchanges and ExchangeSource (DSK-EXCHANGE-017)",
          "[wire_hardening][exchange]") {
	DuckDB db(nullptr);
	Exchange ex;
	ex.id = 0;
	ex.kind = ExchangeKind::GATHER;
	ex.types = {LogicalType::INTEGER};
	ex.producers = {0};
	ex.consumers = {1};
	QueryExchanges qex(*db.instance, /*position=*/1, /*participant_count=*/2, {ex}, 1024 * 1024, string());

	// 0-row EXCHANGE_ROWS frame rejected before entering ExchangeInput.
	{
		MemoryStream ms;
		ms.Write<uint32_t>(0);
		ms.Write<uint32_t>(0);
		ms.Write<uint8_t>(ChunkCodec::CODEC_RAW);
		REQUIRE_THROWS_WITH(qex.HandleMessage(0, MessageType::EXCHANGE_ROWS, ToAllocated(ms)),
		                    Contains("MALFORMED_ROWS") && Contains("invalid row count"));
	}
	// > STANDARD_VECTOR_SIZE EXCHANGE_ROWS frame rejected before entering ExchangeInput.
	{
		MemoryStream ms;
		ms.Write<uint32_t>(0);
		ms.Write<uint32_t>(STANDARD_VECTOR_SIZE + 1);
		ms.Write<uint8_t>(ChunkCodec::CODEC_RAW);
		REQUIRE_THROWS_WITH(qex.HandleMessage(0, MessageType::EXCHANGE_ROWS, ToAllocated(ms)),
		                    Contains("MALFORMED_ROWS") && Contains("invalid row count"));
	}

	// Defensive check in ExchangeSource::ScanExchange when an empty in-memory chunk is popped.
	{
		struct LocalProvider : public ExchangeProvider {
			shared_ptr<ExchangeInput> input;
			explicit LocalProvider(shared_ptr<ExchangeInput> input_p) : input(std::move(input_p)) {
			}
			OpenExchange Open(ClientContext &, const ExchangeSourceData &) override {
				OpenExchange open;
				open.input = input;
				return open;
			}
		};
		vector<ExchangeInput::Producer> producers(1);
		auto input = make_shared_ptr<UnorderedExchangeInput>(std::move(producers), 1024 * 1024);
		ExchangeRows empty_rows;
		empty_rows.count = 0;
		empty_rows.bytes = 64;
		empty_rows.chunk = make_uniq<DataChunk>();
		empty_rows.chunk->Initialize(Allocator::DefaultAllocator(), {LogicalType::INTEGER});
		input->Push(0, std::move(empty_rows));
		input->Finish(0);

		Connection con(db);
		con.context->registered_state->Insert(ExchangeProvider::STATE_KEY, make_shared_ptr<LocalProvider>(input));
		PhysicalPlan plan(Allocator::DefaultAllocator());
		auto &scan = CreateExchangeSource(plan, ex, 1);
		TableFunctionInitInput init_input(scan.bind_data.get(), vector<column_t> {}, vector<idx_t> {}, nullptr);
		auto gstate = scan.function.init_global(*con.context, init_input);
		ThreadContext tctx(*con.context);
		ExecutionContext ectx(*con.context, tctx, nullptr);
		auto lstate = scan.function.init_local(ectx, init_input, gstate.get());
		TableFunctionInput tf_input(scan.bind_data.get(), lstate.get(), gstate.get());
		InterruptState interrupt_state;
		tf_input.interrupt_state = &interrupt_state;
		DataChunk out;
		out.Initialize(Allocator::DefaultAllocator(), ex.types);
		REQUIRE_THROWS_WITH(scan.function.function(*con.context, tf_input, out),
		                    Contains("MALFORMED_ROWS") && Contains("empty row chunk"));
	}
}

TEST_CASE("ReadValidatedScalarPayload validates BIGNUM/GEOMETRY and SpoolReader bounds blocks before alloc "
          "(DSK-EXCHANGE-017, DSK-FILTER-012)",
          "[wire_hardening][exchange]") {
	DuckDB db(nullptr);

	SECTION("Malformed BIGNUM and GEOMETRY scalar payloads throw SerializationException") {
		const auto decode_scalar = [&](const MemoryStream &ms) {
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			auto val = CheckedWireScalarValue::Deserialize(d).value;
			d.End();
			return val;
		};
		const auto encode_raw_scalar = [](const LogicalType &type, const string &raw_bytes,
		                                  optional<uint8_t> geom_fmt = optional<uint8_t>()) {
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "type", type);
			s.WriteProperty(101, "is_null", false);
			s.WriteProperty(102, "value", raw_bytes);
			if (geom_fmt.has_value()) {
				s.WriteProperty<uint8_t>(103, "geometry_format", *geom_fmt);
			}
			s.End();
			return ms;
		};

		// Malformed BIGNUM: too short, bad header length, positive leading 0x00, negative leading 0xFF.
		REQUIRE_THROWS_AS(decode_scalar(encode_raw_scalar(LogicalType::BIGNUM, string("\x80\x00", 2))),
		                  SerializationException);
		REQUIRE_THROWS_AS(decode_scalar(encode_raw_scalar(LogicalType::BIGNUM, string("\x80\x00\x05\x01", 4))),
		                  SerializationException);
		REQUIRE_THROWS_AS(decode_scalar(encode_raw_scalar(LogicalType::BIGNUM, string("\x80\x00\x02\x00\x01", 5))),
		                  SerializationException);
		REQUIRE_THROWS_AS(decode_scalar(encode_raw_scalar(LogicalType::BIGNUM, string("\x7F\xFF\xFE\xFF", 4))),
		                  SerializationException);
		// Valid BIGNUM round-trips cleanly.
		{
			Connection con(db);
			const auto res = con.Query("SELECT 1234567890123456789012345::BIGNUM, (-987654321)::BIGNUM");
			REQUIRE_FALSE(res->HasError());
			const auto chunk = res->Fetch();
			REQUIRE(chunk != nullptr);
			for (idx_t col = 0; col < 2; col++) {
				const auto orig = chunk->GetValue(col, 0);
				MemoryStream ms;
				BinarySerializer::Serialize(orig, ms);
				REQUIRE(decode_scalar(ms) == orig);
			}
		}

		// Malformed GEOMETRY: truncated WKB and unknown geometry_format (converts Core InternalException).
		REQUIRE_THROWS_AS(decode_scalar(encode_raw_scalar(LogicalType::GEOMETRY(), string("\x01\x01", 2),
		                                                  static_cast<uint8_t>(GeometryStorageType::WKB))),
		                  SerializationException);
		REQUIRE_THROWS_AS(decode_scalar(encode_raw_scalar(LogicalType::GEOMETRY(), string("\x01\x01", 2), uint8_t(99))),
		                  SerializationException);
		// Valid GEOMETRY round-trips cleanly.
		{
			Connection con(db);
			const auto res = con.Query("SELECT 'POINT(1 2)'::GEOMETRY");
			REQUIRE_FALSE(res->HasError());
			const auto chunk = res->Fetch();
			REQUIRE(chunk != nullptr);
			const auto orig = chunk->GetValue(0, 0);
			MemoryStream ms;
			BinarySerializer::Serialize(orig, ms);
			REQUIRE(decode_scalar(ms) == orig);
		}
	}

	SECTION("SpoolReader rejects oversized block size header before allocating") {
		TestDirectory dir;
		const auto bad_path = dir.Path("oversized_spool");
		{
			std::ofstream out(bad_path, std::ios::binary);
			data_t hdr[24] = {};
			Store<uint64_t>(512ULL * 1024ULL * 1024ULL, hdr);
			Store<uint64_t>(0x12345678ULL, hdr + sizeof(uint64_t));
			out.write(const_char_ptr_cast(hdr), sizeof(hdr));
		}
		TrackStats *stats = nullptr;
		auto alloc = MakeTrackingAllocator(stats);
		auto &fs = FileSystem::GetFileSystem(*db.instance);
		SpoolReader reader(fs, bad_path);
		AllocatedData block;
		REQUIRE_THROWS_WITH(reader.ReadBlock(alloc, block), Contains("SPOOL_FILE_DAMAGED"));
		REQUIRE(stats->total_allocs.load() == 0);
	}

	SECTION("JoinKeyFilter releases Bloom buffer memory when Shrink or Merge drops the Bloom table") {
		TrackStats *stats = nullptr;
		auto alloc = MakeTrackingAllocator(stats);
		auto make_dense = [&](idx_t count) {
			JoinKeyFilter f(alloc, LogicalType::BIGINT, 1000);
			Vector keys(LogicalType::BIGINT);
			Vector hashes(LogicalType::HASH);
			for (idx_t i = 0; i < count; i += STANDARD_VECTOR_SIZE) {
				const auto n = MinValue<idx_t>(STANDARD_VECTOR_SIZE, count - i);
				keys.Sequence(NumericCast<int64_t>(i), 1, n);
				f.AddToBloomFilter(keys, hashes, n);
			}
			f.AddBounds(Value::BIGINT(0), Value::BIGINT(NumericCast<int64_t>(count - 1)));
			return f;
		};
		// Shrink drops Bloom table and frees memory immediately.
		{
			auto dense = make_dense(3000000);
			REQUIRE(dense.HasBloomFilter());
			REQUIRE(stats->live_bytes.load() > 0);
			dense.Shrink(1);
			REQUIRE_FALSE(dense.HasBloomFilter());
			REQUIRE(stats->live_bytes.load() == 0);
		}
		// Merge with a range-only filter drops Bloom table and frees memory immediately.
		{
			auto with_bloom = make_dense(100);
			auto range_only = make_dense(3000000);
			range_only.Shrink(1);
			REQUIRE(with_bloom.HasBloomFilter());
			REQUIRE_FALSE(range_only.HasBloomFilter());
			REQUIRE(stats->live_bytes.load() > 0);
			with_bloom.Merge(range_only);
			REQUIRE_FALSE(with_bloom.HasBloomFilter());
			REQUIRE(stats->live_bytes.load() == 0);
		}
	}
}

TEST_CASE("Query and window control messages enforce pre-allocation list bounds (DSK-EXCHANGE-017)",
          "[wire_hardening][execution]") {
	SECTION("RangeSample, RangeSplitters, AdaptiveProbeStats, AdaptiveRoute, WindowHalo*, StartQuery bounds") {
		// RangeSampleMessage: > 4096 keys or > 16 MiB.
		{
			RangeSampleMessage msg;
			msg.exchange = 0;
			msg.total_rows = 5000;
			msg.keys.assign(4097, "k");
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<RangeSampleMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many range sample keys"));
		}
		{
			RangeSampleMessage msg;
			msg.exchange = 0;
			msg.total_rows = 3;
			msg.keys = {string(9 * 1024 * 1024, 'a'), string(9 * 1024 * 1024, 'b')};
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<RangeSampleMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("exceed maximum byte size"));
		}
		// RangeSplittersMessage: > 65536 splitters.
		{
			RangeSplittersMessage msg;
			msg.exchange = 0;
			msg.splitters.assign(65537, "a");
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<RangeSplittersMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many range splitters"));
		}
		// AdaptiveProbeStatsMessage: > 64 heavy hitters.
		{
			AdaptiveProbeStatsMessage msg;
			msg.pair_id = 1;
			msg.sampled_rows = 1000;
			for (uint64_t i = 0; i < 65; i++) {
				msg.top_hashes.push_back({i + 1, 1});
			}
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<AdaptiveProbeStatsMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") &&
			                        Contains("too many adaptive probe heavy-hitter hashes"));
		}
		// AdaptiveRouteMessage: > 64 hot hashes.
		{
			AdaptiveRouteMessage msg;
			msg.pair_id = 1;
			msg.mode = AdaptiveRouteMode::HYBRID_SKEW;
			for (uint64_t i = 0; i < 65; i++) {
				msg.hot_hashes.push_back(i + 1);
			}
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<AdaptiveRouteMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many adaptive hot hashes"));
		}
		// WindowHaloRequestMessage: > 65536 requests.
		{
			WindowHaloRequestMessage msg;
			msg.stage = 0;
			msg.requests.resize(65537);
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<WindowHaloRequestMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many window halo range requests"));
		}
		// WindowHaloSliceMessage, WindowHaloInfoData, WindowHaloDelivery, WindowHaloSpec bounds.
		{
			WindowHaloSliceMessage msg;
			msg.stage = 0;
			msg.chunks.assign(MAX_HALO_FRAME_CHUNKS + 1, "x");
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<WindowHaloSliceMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many window halo slice chunks"));
		}
		{
			WindowHaloInfoMessage msg;
			msg.stage = 0;
			msg.info.head_chunks.assign(MAX_HALO_FRAME_CHUNKS + 1, "x");
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<WindowHaloInfoMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many window halo info chunks"));
		}
		{
			WindowHaloDataMessage msg;
			msg.stage = 0;
			msg.delivery.leading_chunks.assign(MAX_HALO_FRAME_CHUNKS + 1, "x");
			const auto bytes = EncodeMessage(msg);
			REQUIRE_THROWS_WITH(DecodeMessage<WindowHaloDataMessage>(ToAllocated(*bytes)),
			                    Contains("MALFORMED_MESSAGE") && Contains("too many window halo delivery chunks"));
		}
		{
			WindowHaloSpec spec;
			spec.enabled = true;
			spec.has_range_halo = true;
			spec.range_order_type = OrderType::ASCENDING;
			spec.range_null_order = OrderByNullType::NULLS_LAST;
			spec.range_leading_exprs.assign(257, "e");
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			spec.Serialize(s);
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(WindowHaloSpec::Deserialize(d), SerializationException);
		}
		{
			WindowHaloSpec spec;
			spec.enabled = true;
			spec.has_range_halo = true;
			spec.range_order_type = OrderType::ASCENDING;
			spec.range_null_order = OrderByNullType::NULLS_LAST;
			spec.range_trailing_exprs.assign(257, "e");
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			spec.Serialize(s);
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(WindowHaloSpec::Deserialize(d), SerializationException);
		}
		// StartQueryMessage bounds: workers, settings, tasks, exchanges, filters, serialized_secrets.
		const auto make_base_start = []() {
			StartQueryMessage msg;
			msg.build_id = LocalBuildId();
			msg.query_id = "q";
			msg.position = 0;
			msg.workers = {"127.0.0.1:4000"};
			return msg;
		};
		{
			auto msg = make_base_start();
			msg.workers.assign(1025, "127.0.0.1:4000");
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(ToAllocated(*EncodeMessage(msg))),
			                    Contains("too many query workers"));
		}
		{
			auto msg = make_base_start();
			msg.session.entries.resize(257, {"threads", Value::BIGINT(1)});
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(ToAllocated(*EncodeMessage(msg))),
			                    Contains("too many query session settings"));
		}
		{
			auto msg = make_base_start();
			msg.tasks.resize(513);
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(ToAllocated(*EncodeMessage(msg))),
			                    Contains("too many query stage tasks"));
		}
		{
			auto msg = make_base_start();
			msg.exchanges.resize(1025);
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(ToAllocated(*EncodeMessage(msg))),
			                    Contains("too many query exchanges"));
		}
		{
			auto msg = make_base_start();
			msg.filters.resize(1025);
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(ToAllocated(*EncodeMessage(msg))),
			                    Contains("too many query runtime filters"));
		}
		{
			auto msg = make_base_start();
			msg.serialized_secrets.assign(257, "s");
			REQUIRE_THROWS_WITH(DecodeMessage<StartQueryMessage>(ToAllocated(*EncodeMessage(msg))),
			                    Contains("too many query secrets"));
		}
	}

	SECTION("InstallQuerySecrets enforces scope, secret_map, and redact_keys count limits") {
		DuckDB db(nullptr);
		Connection con(db);
		con.BeginTransaction();
		TransportSettings tls_settings;
		tls_settings.tls_cert_path = "cert.pem";
		tls_settings.tls_key_path = "key.pem";
		tls_settings.tls_ca_path = "ca.pem";

		const auto serialize_kv = [](const KeyValueSecret &secret) {
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			secret.Serialize(s);
			s.End();
			return string(const_char_ptr_cast(ms.GetData()), ms.GetPosition());
		};
		// > 256 scope entries.
		{
			vector<string> scopes(257, "https://example.com/");
			KeyValueSecret s(scopes, Identifier("http"), Identifier("config"), Identifier("s_scope"));
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, tls_settings, {serialize_kv(s)}),
			                    Contains("MALFORMED_SECRET"));
		}
		// > 256 secret_map entries.
		{
			KeyValueSecret s({"https://example.com/"}, Identifier("http"), Identifier("config"), Identifier("s_map"));
			for (idx_t i = 0; i < 257; i++) {
				s.secret_map[Identifier("k" + std::to_string(i))] = Value("v");
			}
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, tls_settings, {serialize_kv(s)}),
			                    Contains("MALFORMED_SECRET"));
		}
		// > 256 redact_keys entries.
		{
			KeyValueSecret s({"https://example.com/"}, Identifier("http"), Identifier("config"),
			                 Identifier("s_redact"));
			for (idx_t i = 0; i < 257; i++) {
				s.redact_keys.insert(Identifier("r" + std::to_string(i)));
			}
			REQUIRE_THROWS_WITH(InstallQuerySecrets(*con.context, tls_settings, {serialize_kv(s)}),
			                    Contains("MALFORMED_SECRET"));
		}
		con.Rollback();
	}
}

TEST_CASE("DecodePlan rejects disallowed multi-file named_parameters and ResolveScanFiles/VerifyScanFiles handle "
          "bare local OpenFileInfo (DSK-IR-009, DSK-SOURCE-003)",
          "[wire_hardening][provider]") {
	DuckDB db(nullptr);
	Connection con(db);
	TestDirectory dir;
	const auto pq_path = dir.Path("data.parquet");
	const auto csv_path = dir.Path("data.csv");
	Run(con, "COPY (SELECT i, 'v' || i AS s FROM range(20) t(i)) TO '" + pq_path + "'");
	Run(con, "COPY (SELECT i, 'v' || i AS s FROM range(20) t(i)) TO '" + csv_path + "' (HEADER)");

	SECTION("DecodePlan rejects encryption_config, store_rejects, rejects_table, rejects_scan in named_parameters") {
		con.context->RunFunctionInTransaction([&]() {
			auto test_scan_options = [&](const string &sql, const vector<pair<string, Value>> &bad_params,
			                             const pair<string, Value> &ok_param) {
				Parser parser(*con.context);
				parser.ParseQuery(sql);
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto phys = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
				reference<PhysicalOperator> op = phys->Root();
				while (op.get().type != PhysicalOperatorType::TABLE_SCAN) {
					op = op.get().children[0];
				}
				auto &scan = op.get().Cast<PhysicalTableScan>();
				auto &mf = scan.bind_data->Cast<MultiFileBindData>();
				auto &tf = mf.bind_data->Cast<TableFunctionMultiFileData>();
				const auto orig_params = tf.options.named_parameters;

				for (const auto &kv : bad_params) {
					INFO("option=" << kv.first);
					tf.options.named_parameters = orig_params;
					tf.options.named_parameters[Identifier(kv.first)] = kv.second;
					const auto encoded = EncodePlan(*con.context, phys->Root());
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_AS(DecodePlan(*con.context, encoded, restored), SerializationException);
				}

				tf.options.named_parameters = orig_params;
				tf.options.named_parameters[Identifier(ok_param.first)] = ok_param.second;
				const auto ok_encoded = EncodePlan(*con.context, phys->Root());
				PhysicalPlan ok_restored(Allocator::Get(*con.context));
				REQUIRE_NOTHROW(DecodePlan(*con.context, ok_encoded, ok_restored));
			};

			test_scan_options("SELECT i FROM read_parquet('" + pq_path + "')",
			                  {{"encryption_config", Value("secret_key")}, {"store_rejects", Value::BOOLEAN(false)}},
			                  {"binary_as_string", Value::BOOLEAN(false)});
			test_scan_options("SELECT i FROM read_csv('" + csv_path + "')",
			                  {{"rejects_table", Value("rej_tbl")},
			                   {"rejects_scan", Value("rej_scan")},
			                   {"store_rejects", Value::BOOLEAN(true)},
			                   {"store_rejects", Value("not_a_bool")},
			                   {"store_rejects", Value(LogicalType::BOOLEAN)}},
			                  {"store_rejects", Value::BOOLEAN(false)});
		});
	}

	SECTION("ResolveScanFiles stats regular local files lacking extended_info and VerifyScanFiles checks existence") {
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT i FROM read_parquet('" + pq_path + "')");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto phys = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
			reference<PhysicalOperator> op = phys->Root();
			while (op.get().type != PhysicalOperatorType::TABLE_SCAN) {
				op = op.get().children[0];
			}
			auto &scan = op.get().Cast<PhysicalTableScan>();
			auto &mf = scan.bind_data->Cast<MultiFileBindData>();

			// Regular local file without extended_info resolves and populates size/last_modified.
			mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo(pq_path)});
			vector<ScanFile> files;
			REQUIRE(ResolveScanFiles(*con.context, scan, mf, files));
			REQUIRE(files.size() == 1);
			REQUIRE(files[0].file.extended_info != nullptr);
			idx_t recorded_size = 0;
			timestamp_t recorded_time;
			REQUIRE(files[0].file.extended_info->TryGetOption("file_size", recorded_size));
			REQUIRE(files[0].file.extended_info->TryGetOption("last_modified", recorded_time));
			REQUIRE(recorded_size > 0);
			REQUIRE(files[0].size_bytes == recorded_size);

			// Non-regular local path (/dev/null) without extended_info is rejected.
			mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo("/dev/null")});
			files.clear();
			REQUIRE_FALSE(ResolveScanFiles(*con.context, scan, mf, files));

			// VerifyScanFiles succeeds on existing local file with null extended_info...
			mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo(pq_path)});
			REQUIRE_NOTHROW(VerifyScanFiles(*con.context, mf));

			// ...and throws FILE_NOT_FOUND on missing local file even when extended_info is null.
			mf.file_list =
			    make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo(dir.Path("missing.parquet"))});
			REQUIRE_THROWS_WITH(VerifyScanFiles(*con.context, mf),
			                    Contains("SNAPSHOT_INVALID") && Contains("FILE_NOT_FOUND"));

			// Directory path is rejected by both ResolveScanFiles and VerifyScanFiles.
			mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo(dir.Path())});
			files.clear();
			REQUIRE_FALSE(ResolveScanFiles(*con.context, scan, mf, files));
			REQUIRE_THROWS_WITH(VerifyScanFiles(*con.context, mf),
			                    Contains("SNAPSHOT_INVALID") && Contains("FILE_NOT_FOUND"));

#ifndef _WIN32
			// Named pipe (FIFO) with no writer must be rejected immediately without blocking open().
			const auto fifo_path = dir.Path("nonblocking.fifo");
			REQUIRE(mkfifo(fifo_path.c_str(), 0600) == 0);
			mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo(fifo_path)});
			files.clear();
			REQUIRE_FALSE(ResolveScanFiles(*con.context, scan, mf, files));
			REQUIRE_THROWS_WITH(VerifyScanFiles(*con.context, mf),
			                    Contains("SNAPSHOT_INVALID") && Contains("FILE_NOT_FOUND"));
#endif
		});

		// home_directory setting is honored when resolving ~/ paths lacking file_size metadata.
		Run(con, "SET home_directory = '" + dir.Path() + "'");
		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT i FROM read_parquet('" + pq_path + "')");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto phys = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
			reference<PhysicalOperator> op = phys->Root();
			while (op.get().type != PhysicalOperatorType::TABLE_SCAN) {
				op = op.get().children[0];
			}
			auto &scan = op.get().Cast<PhysicalTableScan>();
			auto &mf = scan.bind_data->Cast<MultiFileBindData>();
			mf.file_list = make_shared_ptr<SimpleMultiFileList>(vector<OpenFileInfo> {OpenFileInfo("~/data.parquet")});
			vector<ScanFile> files;
			REQUIRE(ResolveScanFiles(*con.context, scan, mf, files));
			REQUIRE(files.size() == 1);
			REQUIRE(files[0].file.path == pq_path);
			REQUIRE(files[0].size_bytes > 0);
		});
	}
}

TEST_CASE("Wire hardening blocks CheckBuild OOM, ARRAY/SHREDDED/zero-length LIST bombs, and non-canonical WKB "
          "(DSK-EXCHANGE-017)",
          "[wire_hardening][exchange]") {
	SECTION("StartQueryMessage::CheckBuild rejects 7-byte 4GiB string length frame without allocating") {
		// Field 100 (0x64 0x00) + varint 0xFFFFFFFF (5 bytes).
		const data_t raw[] = {0x64, 0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F};
		auto payload = Allocator::DefaultAllocator().Allocate(sizeof(raw));
		memcpy(payload.get(), raw, sizeof(raw));
		REQUIRE_THROWS_WITH(StartQueryMessage::CheckBuild(payload), Contains("MALFORMED_MESSAGE"));
	}

	SECTION("CONSTANT_VECTOR of large ARRAY(HUGEINT, 100000) is rejected before DefaultAllocator OOM") {
		constexpr idx_t ARR_SIZE = 100000;
		const auto arr_type = LogicalType::ARRAY(LogicalType::HUGEINT, ARR_SIZE);
		auto frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
			obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(103, "array_size", ARR_SIZE);
			obj.WriteObject(104, "child", [&](Serializer &child) {
				child.WriteProperty(100, "has_validity_mask", false);
				vector<hugeint_t> zeros(ARR_SIZE, hugeint_t(0));
				child.WriteProperty(102, "data", const_data_ptr_cast(zeros.data()), zeros.size() * sizeof(hugeint_t));
			});
		});
		DataChunk decoded;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {arr_type}, decoded),
		                    Contains("wire schema ARRAY allocation exceeds limit"));

		// Schema-valid CONSTANT_VECTOR of LIST(HUGEINT) whose flattened materialization exceeds 256 MiB is still
		// rejected by the list materialization budget before allocation.
		const auto list_type = LogicalType::LIST(LogicalType::HUGEINT);
		auto list_frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &obj) {
			obj.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
			obj.WriteProperty(100, "has_validity_mask", false);
			obj.WriteProperty<uint64_t>(104, "list_size", 20000ULL);
			obj.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
				el.WriteObject([&](Serializer &e) {
					e.WriteProperty<uint64_t>(100, "offset", 0);
					e.WriteProperty<uint64_t>(101, "length", 20000ULL);
				});
			});
			obj.WriteObject(106, "child", [&](Serializer &child) {
				child.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
				child.WriteProperty(100, "has_validity_mask", false);
				const hugeint_t z(0);
				child.WriteProperty(102, "data", const_data_ptr_cast(&z), sizeof(z));
			});
		});
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(list_frame.GetData(), list_frame.GetPosition(), {list_type}, decoded),
		    Contains("list materialization exceeds wire budget"));
	}

	SECTION("SHREDDED_VECTOR with CONSTANT_VECTOR large BLOB is rejected before unshredding OOM") {
		const auto shredded_struct = LogicalType::STRUCT(
		    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", LogicalType::BLOB}});
		const string big_blob(256 * 1024, '\x00'); // 256 KiB * 2048 rows = 512 MiB > 256 MiB budget
		auto frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &v) {
			v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
			v.WriteProperty(91, "shredded_type", shredded_struct);
			v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
				sd.WriteProperty(100, "has_validity_mask", false);
				sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
					cl.WriteObject([&](Serializer &c) {
						if (ci == 0) {
							c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							c.WriteProperty(100, "has_validity_mask", true);
							const uint64_t null_mask = 0;
							c.WriteProperty(101, "validity", const_data_ptr_cast(&null_mask),
							                ValidityMask::ValidityMaskSize(1));
							c.WriteList(103, "children", 4, [](Serializer::List &fl, idx_t fi) {
								fl.WriteObject([&](Serializer &f) {
									f.WriteProperty(100, "has_validity_mask", true);
									const uint64_t nm = 0;
									f.WriteProperty(101, "validity", const_data_ptr_cast(&nm),
									                ValidityMask::ValidityMaskSize(1));
									if (fi <= 2) {
										f.WriteProperty<uint64_t>(104, "list_size", 0);
										f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
											el.WriteObject([](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 0);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &lc) {
											lc.WriteProperty(100, "has_validity_mask", false);
											if (fi == 0) {
												lc.WriteProperty<optional_idx>(107, "byte_data_length",
												                               optional_idx(0));
												lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
												lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
											} else {
												lc.WriteList(103, "children", 2, [](Serializer::List &sl, idx_t) {
													sl.WriteObject([](Serializer &sf) {
														sf.WriteProperty(100, "has_validity_mask", false);
														sf.WriteProperty(102, "data", &EMPTY_BYTE, 0);
													});
												});
											}
										});
									} else {
										f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
										const uint32_t zero = 0;
										f.WriteProperty(108, "length_data", const_data_ptr_cast(&zero), sizeof(zero));
										f.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
									}
								});
							});
						} else {
							c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
							c.WriteProperty(100, "has_validity_mask", false);
							c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(big_blob.size()));
							const uint32_t blen = NumericCast<uint32_t>(big_blob.size());
							c.WriteProperty(108, "length_data", const_data_ptr_cast(&blen), sizeof(blen));
							c.WriteProperty(109, "byte_data", const_data_ptr_cast(big_blob.data()), big_blob.size());
						}
					});
				});
			});
		});
		DataChunk decoded;
		REQUIRE_THROWS_WITH(
		    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARIANT()}, decoded),
		    Contains("list materialization exceeds wire budget"));
	}

	SECTION("Nested LIST with outer sum_lengths == 0 still charges inner CONSTANT_VECTOR LIST fanout") {
		const auto nested_list = LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER));
		constexpr uint64_t N = 250000ULL;
		auto frame = EncodeSingleColumnFrame(1, [&](Serializer &outer) {
			outer.WriteProperty(100, "has_validity_mask", false);
			outer.WriteProperty<uint64_t>(104, "list_size", N);
			outer.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
				el.WriteObject([](Serializer &e) {
					e.WriteProperty<uint64_t>(100, "offset", 0);
					e.WriteProperty<uint64_t>(101, "length", 0);
				});
			});
			outer.WriteObject(106, "child", [&](Serializer &mid) {
				mid.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
				mid.WriteProperty(100, "has_validity_mask", false);
				mid.WriteProperty<uint64_t>(104, "list_size", N);
				mid.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", N);
					});
				});
				mid.WriteObject(106, "child", [](Serializer &leaf) {
					leaf.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
					leaf.WriteProperty(100, "has_validity_mask", false);
					const int32_t zero = 0;
					leaf.WriteProperty(102, "data", const_data_ptr_cast(&zero), sizeof(zero));
				});
			});
		});
		DataChunk decoded;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {nested_list}, decoded),
		                    Contains("list materialization exceeds wire budget"));
	}

	SECTION("ReadValidatedScalarPayload rejects Big-Endian WKB GEOMETRY and accepts canonical Little-Endian WKB") {
		// Big-Endian WKB POINT(1, 2): byte_order = 0x00, type = 0x00000001, X = 1.0 (BE), Y = 2.0 (BE).
		const uint8_t be_point[21] = {0x00, 0x00, 0x00, 0x00, 0x01, 0x3F, 0xF0, 0x00, 0x00, 0x00, 0x00,
		                              0x00, 0x00, 0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
		const string be_blob(reinterpret_cast<const char *>(be_point), sizeof(be_point));
		const string be_encoded = Blob::ToString(string_t(be_blob));
		MemoryStream bad_stream;
		{
			BinarySerializer ser(bad_stream);
			ser.Begin();
			ser.WriteProperty(100, "type", LogicalType::GEOMETRY());
			ser.WriteProperty(101, "is_null", false);
			ser.WriteProperty(102, "value", be_encoded);
			ser.WriteProperty(103, "geometry_format", GeometryStorageType::WKB);
			ser.End();
		}
		BytesReadStream read_stream(bad_stream.GetData(), bad_stream.GetPosition());
		BinaryDeserializer deser(read_stream);
		WireLimitsGuard limits(deser, read_stream);
		deser.Begin();
		REQUIRE_THROWS_WITH(CheckedWireScalarValue::Deserialize(deser), Contains("canonical little-endian WKB"));

		// Canonical Little-Endian WKB POINT(1, 2): byte_order = 0x01, type = 1 (LE), X = 1.0 (LE), Y = 2.0 (LE).
		const uint8_t le_point[21] = {0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		                              0xF0, 0x3F, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40};
		const string le_blob(reinterpret_cast<const char *>(le_point), sizeof(le_point));
		const string le_encoded = Blob::ToString(string_t(le_blob));
		MemoryStream ok_stream;
		{
			BinarySerializer ser(ok_stream);
			ser.Begin();
			ser.WriteProperty(100, "type", LogicalType::GEOMETRY());
			ser.WriteProperty(101, "is_null", false);
			ser.WriteProperty(102, "value", le_encoded);
			ser.WriteProperty(103, "geometry_format", GeometryStorageType::WKB);
			ser.End();
		}
		BytesReadStream ok_read(ok_stream.GetData(), ok_stream.GetPosition());
		BinaryDeserializer ok_deser(ok_read);
		WireLimitsGuard ok_limits(ok_deser, ok_read);
		ok_deser.Begin();
		const auto parsed = CheckedWireScalarValue::Deserialize(ok_deser);
		REQUIRE_FALSE(parsed.value.IsNull());
		REQUIRE(parsed.value.type() == LogicalType::GEOMETRY());
		REQUIRE(StringValue::Get(parsed.value) == le_blob);
	}

	SECTION("Leaf logical_fanout charges LIST(VARCHAR), CONSTANT_VECTOR(VARCHAR), and LIST(STRUCT)") {
		// LIST(VARCHAR): 2048 rows pointing to 1 string of 256 KiB -> 512 MiB > 256 MiB wire budget.
		{
			const string big_str(256 * 1024, 'a');
			auto frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &v) {
				v.WriteProperty(100, "has_validity_mask", false);
				v.WriteProperty<uint64_t>(104, "list_size", 1);
				v.WriteList(105, "entries", STANDARD_VECTOR_SIZE, [](Serializer::List &el, idx_t) {
					el.WriteObject([](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", 1);
					});
				});
				v.WriteObject(106, "child", [&](Serializer &c) {
					c.WriteProperty(100, "has_validity_mask", false);
					c.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(big_str.size()));
					const uint32_t len = NumericCast<uint32_t>(big_str.size());
					c.WriteProperty(108, "length_data", const_data_ptr_cast(&len), sizeof(len));
					c.WriteProperty(109, "byte_data", const_data_ptr_cast(big_str.data()), big_str.size());
				});
			});
			DataChunk decoded;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
			                                           {LogicalType::LIST(LogicalType::VARCHAR)}, decoded),
			                    Contains("list materialization exceeds wire budget"));
		}
		// CONSTANT_VECTOR(VARCHAR): 2048 rows of a 256 KiB constant string -> 512 MiB > 256 MiB budget.
		{
			const string big_str(256 * 1024, 'b');
			auto frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &v) {
				v.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
				v.WriteProperty(100, "has_validity_mask", false);
				v.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(big_str.size()));
				const uint32_t len = NumericCast<uint32_t>(big_str.size());
				v.WriteProperty(108, "length_data", const_data_ptr_cast(&len), sizeof(len));
				v.WriteProperty(109, "byte_data", const_data_ptr_cast(big_str.data()), big_str.size());
			});
			DataChunk decoded;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARCHAR}, decoded),
			    Contains("list materialization exceeds wire budget"));
		}
		// LIST(STRUCT(HUGEINT x 16)): 2048 rows * 1000 elements * 256 bytes = 524 MiB > 256 MiB budget.
		{
			child_list_t<LogicalType> fields;
			for (idx_t f = 0; f < 16; f++) {
				fields.emplace_back("f" + std::to_string(f), LogicalType::HUGEINT);
			}
			const auto list_struct = LogicalType::LIST(LogicalType::STRUCT(fields));
			constexpr uint64_t N = 1000;
			auto frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &v) {
				v.WriteProperty(100, "has_validity_mask", false);
				v.WriteProperty<uint64_t>(104, "list_size", N);
				v.WriteList(105, "entries", STANDARD_VECTOR_SIZE, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", N);
					});
				});
				v.WriteObject(106, "child", [&](Serializer &s) {
					s.WriteProperty(100, "has_validity_mask", false);
					s.WriteList(103, "children", 16, [&](Serializer::List &cl, idx_t) {
						cl.WriteObject([&](Serializer &f) {
							f.WriteProperty(100, "has_validity_mask", false);
							vector<hugeint_t> zeros(N, hugeint_t(0));
							f.WriteProperty(102, "data", const_data_ptr_cast(zeros.data()),
							                zeros.size() * sizeof(hugeint_t));
						});
					});
				});
			});
			DataChunk decoded;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {list_struct}, decoded),
			                    Contains("list materialization exceeds wire budget"));
		}
	}

	SECTION("Legacy GeometryStorageType::SPATIAL is rejected on ChunkCodec, scalar wire, and checked wire values") {
		// ChunkCodec GEOMETRY vector with SPATIAL format.
		{
			auto frame = EncodeSingleColumnFrame(1, [](Serializer &v) {
				v.WriteProperty(99, "geometry_format", GeometryStorageType::SPATIAL);
				v.WriteProperty(100, "has_validity_mask", false);
				v.WriteList(102, "data", 1, [](Serializer::List &el, idx_t) { el.WriteElement(string(16, '\0')); });
			});
			DataChunk decoded;
			REQUIRE_THROWS_WITH(
			    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::GEOMETRY()}, decoded),
			    Contains("unsupported geometry format"));
		}
		// Scalar & ReadCheckedWireValue with SPATIAL format.
		{
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "type", LogicalType::GEOMETRY());
			s.WriteProperty(101, "is_null", false);
			s.WriteProperty(102, "value", string(16, '\0'));
			s.WriteProperty(103, "geometry_format", GeometryStorageType::SPATIAL);
			s.End();
			{
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(CheckedWireScalarValue::Deserialize(d), SerializationException);
			}
			{
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(ReadCheckedWireValue(d), SerializationException);
			}
		}
	}

	SECTION("ENUM_TYPE_INFO values_count cap and RuntimeFilter::targets / WindowSummary bounds enforce limits early") {
		// ENUM_TYPE_INFO claiming 250,000,000 entries fails before allocating Vector.
		{
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "id", LogicalTypeId::ENUM);
			s.WriteObject(101, "type_info", [](Serializer &ti) {
				ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
				ti.WriteProperty<idx_t>(200, "values_count", 250000000ULL);
			});
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(CheckedWireType::Deserialize(d), SerializationException);
		}
		// RuntimeFilter::targets > 16384 rejected.
		{
			RuntimeFilter rf;
			rf.targets.resize(16385);
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			rf.Serialize(s);
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(RuntimeFilter::Deserialize(d), SerializationException);
		}
		// ValidateWireVariantValue throws SerializationException (not InvalidInputException) on bad VARIANT(GEOMETRY).
		{
			const uint8_t bad_wkb[] = {0x05, 0x01, 0x01, 0x00, 0x00, 0x00};
			const auto key_type = LogicalType::VARCHAR;
			const auto child_type =
			    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
			const auto val_type =
			    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
			auto bad_var = Value::STRUCT(
			    LogicalType::VARIANT(),
			    {
			        Value::LIST(key_type, vector<Value> {}),
			        Value::LIST(child_type, vector<Value> {}),
			        Value::LIST(val_type, {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
			                                                              VariantLogicalType::GEOMETRY))},
			                                              {"byte_offset", Value::UINTEGER(0)}})}),
			        Value::BLOB(const_data_ptr_cast(bad_wkb), sizeof(bad_wkb)),
			    });
			REQUIRE_THROWS_AS(ValidateWireVariantValue(bad_var), SerializationException);
		}
	}

#ifndef _WIN32
	SECTION("ResolveScanFiles preserves POSIX symlink/.. resolution without lexical collapse") {
		DuckDB db(nullptr);
		Connection con(db);
		TestDirectory dir;
		auto &fs = FileSystem::GetFileSystem(*db.instance);
		fs.CreateDirectory(dir.Path("d1"));
		fs.CreateDirectory(dir.Path("d1/d2"));
		const auto real_pq = dir.Path("d1/data.parquet");
		const auto decoy_pq = dir.Path("data.parquet");
		Run(con, "COPY (SELECT 1 AS v) TO '" + real_pq + "' (FORMAT parquet)");
		Run(con, "COPY (SELECT 2 AS v) TO '" + decoy_pq + "' (FORMAT parquet)");
		const auto link_path = dir.Path("link");
		REQUIRE(symlink(dir.Path("d1/d2").c_str(), link_path.c_str()) == 0);
		const auto via_symlink = link_path + "/../data.parquet";

		con.context->RunFunctionInTransaction([&]() {
			Parser parser(*con.context);
			parser.ParseQuery("SELECT v FROM read_parquet('" + via_symlink + "')");
			Planner planner(*con.context);
			planner.CreatePlan(std::move(parser.statements[0]));
			Optimizer optimizer(*planner.binder, *con.context);
			auto phys = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
			reference<PhysicalOperator> op = phys->Root();
			while (op.get().type != PhysicalOperatorType::TABLE_SCAN) {
				op = op.get().children[0];
			}
			auto &scan = op.get().Cast<PhysicalTableScan>();
			auto &mf = scan.bind_data->Cast<MultiFileBindData>();
			vector<ScanFile> files;
			REQUIRE(ResolveScanFiles(*con.context, scan, mf, files));
			REQUIRE(files.size() == 1);
			// Must NOT collapse to decoy_pq (/tmp/.../data.parquet).
			REQUIRE(files[0].file.path == via_symlink);
		});
		// Reading through via_symlink returns 1 (from d1/data.parquet), not 2.
		auto res = Run(con, "SELECT v FROM read_parquet('" + via_symlink + "')");
		REQUIRE(Rows(*res) == vector<string> {"1"});
		// Relative `link/../data.parquet` must also preserve `..` without lexical collapse in local_fs.JoinPath.
		{
			char saved_cwd[4096];
			REQUIRE(getcwd(saved_cwd, sizeof(saved_cwd)) != nullptr);
			struct CwdGuard {
				string prev;
				~CwdGuard() {
					(void)chdir(prev.c_str());
				}
			} cwd_guard {string(saved_cwd)};
			REQUIRE(chdir(dir.Path("").c_str()) == 0);
			const string rel_symlink = "link/../data.parquet";
			con.context->RunFunctionInTransaction([&]() {
				Parser parser(*con.context);
				parser.ParseQuery("SELECT v FROM read_parquet('" + rel_symlink + "')");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto phys = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
				reference<PhysicalOperator> op = phys->Root();
				while (op.get().type != PhysicalOperatorType::TABLE_SCAN) {
					op = op.get().children[0];
				}
				auto &scan = op.get().Cast<PhysicalTableScan>();
				auto &mf = scan.bind_data->Cast<MultiFileBindData>();
				vector<ScanFile> files;
				REQUIRE(ResolveScanFiles(*con.context, scan, mf, files));
				REQUIRE(files.size() == 1);
				REQUIRE(files[0].file.path.find("link/../data.parquet") != string::npos);
			});
			auto rel_res = Run(con, "SELECT v FROM read_parquet('" + rel_symlink + "')");
			REQUIRE(Rows(*rel_res) == vector<string> {"1"});
		}
	}
#endif

	SECTION("Round-3 wire hardening: SEQUENCE fanout, multi-field ARRAY, ENUM/type-id exceptions, shared node budget, "
	        "JoinKeyFilter pre-alloc, VARIANT scale/dups, and SnapshotScan file/named_parameters") {
		// 1. SEQUENCE_VECTOR inside LIST(STRUCT(f0..f999 BIGINT)) with child_fanout=2048 rejected before OOM.
		{
			constexpr idx_t NUM_FIELDS = 1000;
			constexpr uint64_t LIST_LEN = 1000;
			child_list_t<LogicalType> fields;
			fields.reserve(NUM_FIELDS);
			for (idx_t f = 0; f < NUM_FIELDS; f++) {
				fields.emplace_back("f" + std::to_string(f), LogicalType::BIGINT);
			}
			const auto list_struct = LogicalType::LIST(LogicalType::STRUCT(std::move(fields)));
			auto frame = EncodeSingleColumnFrame(STANDARD_VECTOR_SIZE, [&](Serializer &v) {
				v.WriteProperty(100, "has_validity_mask", false);
				v.WriteProperty<uint64_t>(104, "list_size", LIST_LEN);
				v.WriteList(105, "entries", STANDARD_VECTOR_SIZE, [&](Serializer::List &el, idx_t) {
					el.WriteObject([&](Serializer &e) {
						e.WriteProperty<uint64_t>(100, "offset", 0);
						e.WriteProperty<uint64_t>(101, "length", LIST_LEN);
					});
				});
				v.WriteObject(106, "child", [&](Serializer &s) {
					s.WriteProperty(100, "has_validity_mask", false);
					s.WriteList(103, "children", NUM_FIELDS, [&](Serializer::List &cl, idx_t) {
						cl.WriteObject([&](Serializer &f) {
							f.WriteProperty(90, "vector_type", VectorType::SEQUENCE_VECTOR);
							f.WriteProperty<int64_t>(91, "seq_start", 0);
							f.WriteProperty<int64_t>(92, "seq_increment", 1);
						});
					});
				});
			});
			DataChunk decoded;
			REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {list_struct}, decoded),
			                    Contains("list materialization exceeds wire budget"));
		}

		// 2. Multi-field / multi-column ARRAY schema exceeds single-chunk allocation cap.
		{
			child_list_t<LogicalType> fields;
			for (idx_t i = 0; i < 20; i++) {
				fields.emplace_back("a" + std::to_string(i), LogicalType::ARRAY(LogicalType::HUGEINT, 1000));
			}
			// 20 * 1000 * 2048 * 16 = 655 MiB > 256 MiB cap.
			REQUIRE_THROWS_AS(ValidateWireTypes({LogicalType::STRUCT(fields)}), SerializationException);
			vector<LogicalType> cols(20, LogicalType::ARRAY(LogicalType::HUGEINT, 1000));
			REQUIRE_THROWS_AS(ValidateWireTypes(cols), SerializationException);
		}

		// 3. Duplicate ENUM labels and invalid LogicalTypeId throw SerializationException (not InvalidInput/Internal).
		{
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "id", LogicalTypeId::ENUM);
			s.WriteObject(101, "type_info", [](Serializer &ti) {
				ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
				ti.WriteProperty<idx_t>(200, "values_count", 2ULL);
				ti.WriteList(201, "values", 2, [](Serializer::List &el, idx_t) { el.WriteElement(string("dup")); });
			});
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(CheckedWireType::Deserialize(d), SerializationException);
		}
		{
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty<uint8_t>(100, "id", 250);
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(CheckedWireType::Deserialize(d), SerializationException);
		}

		// 4. Shared WireValueNodeBudget across multiple columns carrying ExtensionTypeInfo modifiers.
		{
			auto make_ext_type = [](idx_t mods) {
				auto ti = make_uniq<LogicalTypeInfo>(LogicalTypeInfoType::GENERIC_TYPE_INFO);
				ti->extension_info = make_uniq<ExtensionTypeInfo>();
				for (idx_t i = 0; i < mods; i++) {
					ti->extension_info->modifiers.emplace_back(Value::INTEGER(static_cast<int32_t>(i)));
				}
				return LogicalType(LogicalTypeId::INTEGER, std::move(ti));
			};
			// 35 columns * 1000 modifiers * 2 nodes each = 70,000 > MAX_WIRE_VALUE_NODES (65,536).
			vector<LogicalType> ext_cols;
			for (idx_t c = 0; c < 35; c++) {
				ext_cols.push_back(make_ext_type(1000));
			}
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "types", ext_cols);
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Begin();
			REQUIRE_THROWS_AS(ReadCheckedWireTypes(d, 100, "types"), SerializationException);
		}

		// 5. JoinKeyFilter::Deserialize checks remaining bytes before allocating 16 MiB Bloom buffer.
		{
			DuckDB db(nullptr);
			MemoryStream ms;
			BinarySerializer s(ms);
			s.Begin();
			s.WriteProperty(100, "key_type", LogicalType::BIGINT);
			s.WriteProperty(101, "min", Value::BIGINT(0));
			s.WriteProperty(102, "max", Value::BIGINT(10));
			s.WriteProperty<idx_t>(103, "word_count", 2ULL * 1024 * 1024);
			s.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer d(rs);
			WireLimitsGuard limits(d, rs);
			d.Set<DatabaseInstance &>(*db.instance);
			d.Begin();
			const auto before_mem = BufferManager::GetBufferManager(*db.instance).GetUsedMemory();
			REQUIRE_THROWS_AS(JoinKeyFilter::Deserialize(d), SerializationException);
			REQUIRE(BufferManager::GetBufferManager(*db.instance).GetUsedMemory() == before_mem);
		}

		// 6. ValidateWireVariantValue scales budget for valid > 4 MiB VARIANT and rejects duplicate OBJECT keys.
		{
			const string big_str(4500000, 'x');
			DuckDB db(nullptr);
			Connection con(db);
			auto res = Run(con, "SELECT repeat('x', 4500000)::VARIANT");
			auto chunk = res->Fetch();
			REQUIRE(chunk != nullptr);
			const auto big_var = chunk->GetValue(0, 0);
			REQUIRE_NOTHROW(ValidateWireVariantValue(big_var));
			REQUIRE_NOTHROW(ValidateSnapshotValue(big_var));
		}
		{
			const auto child_type =
			    LogicalType::STRUCT({{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
			const auto val_type =
			    LogicalType::STRUCT({{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
			// OBJECT with 2 children both using key "k" (duplicate object key).
			const uint8_t obj_blob[] = {0x02, 0x00};
			auto dup_key_var = Value::STRUCT(
			    LogicalType::VARIANT(),
			    {
			        Value::LIST(LogicalType::VARCHAR, {Value("k")}),
			        Value::LIST(
			            child_type,
			            {Value::STRUCT({{"keys_index", Value::UINTEGER(0)}, {"values_index", Value::UINTEGER(1)}}),
			             Value::STRUCT({{"keys_index", Value::UINTEGER(0)}, {"values_index", Value::UINTEGER(2)}})}),
			        Value::LIST(
			            val_type,
			            {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(VariantLogicalType::OBJECT))},
			                            {"byte_offset", Value::UINTEGER(0)}}),
			             Value::STRUCT(
			                 {{"type_id", Value::UTINYINT(static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE))},
			                  {"byte_offset", Value::UINTEGER(0)}}),
			             Value::STRUCT(
			                 {{"type_id", Value::UTINYINT(static_cast<uint8_t>(VariantLogicalType::BOOL_FALSE))},
			                  {"byte_offset", Value::UINTEGER(0)}})}),
			        Value::BLOB(const_data_ptr_cast(obj_blob), sizeof(obj_blob)),
			    });
			REQUIRE_THROWS_AS(ValidateSnapshotValue(dup_key_var), SerializationException);
		}

		// 7. DeserializeSnapshotScan rejects cyclic VARIANT file, invalid file type, and SPATIAL named_parameter.
		{
			TestCluster cluster(1);
			auto &con = cluster.Coordinator();
			con.context->RunFunctionInTransaction([&]() {
				auto &tf_entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
				    *con.context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
				                                Identifier("duckskein_snapshot_scan")));
				BoundTableFunction bound_fn(tf_entry.functions.GetFunctionByOffset(0));
				REQUIRE(bound_fn.GetDeserializeCallback() != nullptr);

				// 7a: Cyclic VARIANT in entries[0].file -> rejected with SerializationException (no stack overflow).
				{
					const auto child_type = LogicalType::STRUCT(
					    {{"keys_index", LogicalType::UINTEGER}, {"values_index", LogicalType::UINTEGER}});
					const auto val_type = LogicalType::STRUCT(
					    {{"type_id", LogicalType::UTINYINT}, {"byte_offset", LogicalType::UINTEGER}});
					const uint8_t cycle_blob[] = {0x01, 0x00};
					auto cyclic_var = Value::STRUCT(
					    LogicalType::VARIANT(),
					    {
					        Value::LIST(LogicalType::VARCHAR, vector<Value> {}),
					        Value::LIST(child_type, {Value::STRUCT({{"keys_index", Value(LogicalType::UINTEGER)},
					                                                {"values_index", Value::UINTEGER(0)}})}),
					        Value::LIST(val_type, {Value::STRUCT({{"type_id", Value::UTINYINT(static_cast<uint8_t>(
					                                                              VariantLogicalType::ARRAY))},
					                                              {"byte_offset", Value::UINTEGER(0)}})}),
					        Value::BLOB(const_data_ptr_cast(cycle_blob), sizeof(cycle_blob)),
					    });
					MemoryStream ms;
					BinarySerializer s(ms);
					s.Begin();
					s.WriteList(100, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) { e.WriteProperty(100, "file", cyclic_var); });
					});
					s.End();
					BytesReadStream rs(ms.GetData(), ms.GetPosition());
					BinaryDeserializer d(rs);
					WireLimitsGuard limits(d, rs);
					d.Set<ClientContext &>(*con.context);
					d.Begin();
					REQUIRE_THROWS_AS(bound_fn.GetDeserializeCallback()(d, bound_fn), SerializationException);
				}

				// 7b: Non-string file Value (INTEGER) throws SerializationException (not ParserException).
				{
					MemoryStream ms;
					BinarySerializer s(ms);
					s.Begin();
					s.WriteList(100, "entries", 1, [&](Serializer::List &el, idx_t) {
						el.WriteObject([&](Serializer &e) { e.WriteProperty(100, "file", Value::INTEGER(42)); });
					});
					s.End();
					BytesReadStream rs(ms.GetData(), ms.GetPosition());
					BinaryDeserializer d(rs);
					WireLimitsGuard limits(d, rs);
					d.Set<ClientContext &>(*con.context);
					d.Begin();
					REQUIRE_THROWS_AS(bound_fn.GetDeserializeCallback()(d, bound_fn), SerializationException);
				}
			});
		}

		// 8. Scalar/wire Value edge cases: NULL GEOMETRY, malformed hex GEOMETRY, aliased GEOMETRY,
		//    malformed UNION, excess STRUCT/ARRAY children, node-budget exhaustion, and Snapshot GEOMETRY.
		{
			// NULL GEOMETRY scalar wire value.
			{
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(100, "type", LogicalType::GEOMETRY());
				s.WriteProperty(101, "is_null", true);
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				auto val = CheckedWireScalarValue::Deserialize(d).value;
				REQUIRE(val.IsNull());
				REQUIRE(val.type().id() == LogicalTypeId::GEOMETRY);
			}
			// Malformed hex text in GEOMETRY scalar wire value.
			{
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(100, "type", LogicalType::GEOMETRY());
				s.WriteProperty(101, "is_null", false);
				s.WriteProperty(102, "value", string("\\xZZ"));
				s.WriteProperty(103, "geometry_format", GeometryStorageType::WKB);
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(CheckedWireScalarValue::Deserialize(d), SerializationException);
			}
			// Aliased GEOMETRY preserves alias through ReadCheckedWireValue, and ValidateSnapshotValue validates WKB.
			{
				const uint8_t valid_pt[] = {0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
				                            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
				auto valid_geom = Value::GEOMETRY(valid_pt, sizeof(valid_pt));
				REQUIRE_NOTHROW(ValidateSnapshotValue(valid_geom));
				const LogicalType aliased_geom = LogicalType::GEOMETRY().WithAlias("my_geom");
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(100, "type", aliased_geom);
				s.WriteProperty(101, "is_null", false);
				s.WriteProperty(102, "value",
				                Blob::ToString(string_t(const_char_ptr_cast(valid_pt), sizeof(valid_pt))));
				s.WriteProperty(103, "geometry_format", GeometryStorageType::WKB);
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				auto decoded = ReadCheckedWireValue(d);
				REQUIRE(decoded.type().GetAlias() == "my_geom");
			}
			// Malformed UNION wire values (null tag, tag >= member_count, non-null inactive member).
			const auto union_type = LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}});
			for (int mode = 0; mode < 3; mode++) {
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(100, "type", union_type);
				s.WriteProperty(101, "is_null", false);
				s.WriteObject(102, "value", [&](Serializer &v) {
					v.WriteList(100, "children", 3, [&](Serializer::List &cl, idx_t ci) {
						if (ci == 0) {
							cl.WriteElement(mode == 0 ? Value(LogicalType::UTINYINT)
							                          : Value::UTINYINT(mode == 1 ? 5 : 0));
						} else if (ci == 1) {
							cl.WriteElement(Value::INTEGER(1));
						} else {
							cl.WriteElement(mode == 2 ? Value("active_too") : Value(LogicalType::VARCHAR));
						}
					});
				});
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(ReadCheckedWireValue(d), SerializationException);
			}
			// STRUCT and ARRAY with too many children in ReadCheckedWireValue.
			{
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(100, "type", LogicalType::STRUCT({{"a", LogicalType::INTEGER}}));
				s.WriteProperty(101, "is_null", false);
				s.WriteObject(102, "value", [](Serializer &v) {
					v.WriteList(100, "children", 2,
					            [](Serializer::List &cl, idx_t) { cl.WriteElement(Value::INTEGER(1)); });
				});
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(ReadCheckedWireValue(d), SerializationException);
			}
			{
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(100, "type", LogicalType::ARRAY(LogicalType::INTEGER, 1));
				s.WriteProperty(101, "is_null", false);
				s.WriteObject(102, "value", [](Serializer &v) {
					v.WriteList(100, "children", 2,
					            [](Serializer::List &cl, idx_t) { cl.WriteElement(Value::INTEGER(1)); });
				});
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(ReadCheckedWireValue(d), SerializationException);
			}
			// ReadCheckedWireValue missing root type & Exchange::Deserialize oversized list.
			{
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				s.WriteProperty(101, "is_null", true);
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(ReadCheckedWireValue(d), SerializationException);
			}
			{
				Exchange ex;
				ex.kind = ExchangeKind::REPARTITION;
				ex.hash_columns.assign(65537, 0);
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				ex.Serialize(s);
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(Exchange::Deserialize(d), SerializationException);
			}
			{
				Exchange ex;
				ex.kind = ExchangeKind::RANGE;
				ex.range_keys.resize(65537);
				MemoryStream ms;
				BinarySerializer s(ms);
				s.Begin();
				ex.Serialize(s);
				s.End();
				BytesReadStream rs(ms.GetData(), ms.GetPosition());
				BinaryDeserializer d(rs);
				WireLimitsGuard limits(d, rs);
				d.Begin();
				REQUIRE_THROWS_AS(Exchange::Deserialize(d), SerializationException);
			}
		}
	}
}

TEST_CASE("Round-4 wire, snapshot scan, window, credit, and spool hardening", "[duckskein][hardening]") {
	DuckDB db(nullptr);
	Connection con(db);
	EnsureSnapshotScanRegistered(*db.instance);

	SECTION(
	    "DecodeWindowExpression rejects malformed CASE, bad constants, table filter functions, and volatile lambdas") {
		string bad_case_bytes;
		string bad_const_bytes;
		string bad_ref_bytes;
		string valid_lambda_bytes;
		string bad_lambda_body_bytes;
		string volatile_lambda_bytes;
		string df_fn_bytes;
		con.context->RunFunctionInTransaction([&]() {
			// Malformed BoundCaseExpression with mismatched THEN type -> SerializationException.
			{
				auto bad_case = make_uniq<BoundCaseExpression>(LogicalType::BIGINT);
				BoundCaseCheck chk;
				chk.when_expr = make_uniq<BoundConstantExpression>(Value::BOOLEAN(true));
				chk.then_expr = make_uniq<BoundConstantExpression>(Value::TINYINT(1));
				bad_case->CaseChecksMutable().push_back(std::move(chk));
				bad_case->ElseMutable() = make_uniq<BoundConstantExpression>(Value::BIGINT(0));
				bad_case_bytes = EncodeWindowExpression(*con.context, *bad_case);
			}
			// Corrupt BIGNUM constant -> SerializationException.
			{
				auto bad_const = make_uniq<BoundConstantExpression>(Value::BIGNUM(string("\x01", 1)));
				bad_const_bytes = EncodeWindowExpression(*con.context, *bad_const);
			}
			// Out-of-bounds BoundReferenceExpression -> SerializationException.
			{
				auto bad_ref = make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 5);
				bad_ref_bytes = EncodeWindowExpression(*con.context, *bad_ref);
			}
			// Valid list_transform lambda capturing input column 0 (BIGINT) -> succeeds on {BIGINT}, fails on
			// {VARCHAR}.
			{
				Parser parser(*con.context);
				parser.ParseQuery("SELECT list_transform([1::BIGINT, 2::BIGINT], lambda x: x + c) FROM (VALUES "
				                  "(10::BIGINT)) t(c)");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto plan = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
				auto &root = plan->Root();
				REQUIRE(root.type == PhysicalOperatorType::PROJECTION);
				auto &expr = *root.Cast<PhysicalProjection>().select_list[0];
				valid_lambda_bytes = EncodeWindowExpression(*con.context, expr);
			}
			// Standalone BoundLambdaExpression with corrupt BIGNUM body -> SerializationException.
			{
				auto bad_body = make_uniq<BoundConstantExpression>(Value::BIGNUM(string("\x01", 1)));
				auto bad_lam = make_uniq<BoundLambdaExpression>(ExpressionType::LAMBDA, LogicalType::LAMBDA,
				                                                std::move(bad_body), 1);
				bad_lambda_body_bytes = EncodeWindowExpression(*con.context, *bad_lam);
			}
			// Volatile function inside list_transform lambda -> SerializationException.
			{
				Parser parser(*con.context);
				parser.ParseQuery("SELECT list_transform([1, 2], lambda x: x + random())");
				Planner planner(*con.context);
				planner.CreatePlan(std::move(parser.statements[0]));
				Optimizer optimizer(*planner.binder, *con.context);
				auto plan = PhysicalPlanGenerator(*con.context).Plan(optimizer.Optimize(std::move(planner.plan)));
				auto &root = plan->Root();
				REQUIRE(root.type == PhysicalOperatorType::PROJECTION);
				auto &expr = *root.Cast<PhysicalProjection>().select_list[0];
				volatile_lambda_bytes = EncodeWindowExpression(*con.context, expr);
			}
			// TableFilterFunction (DynamicFilter) disallowed in window range expression.
			{
				auto df_data = make_shared_ptr<DynamicFilterData>(ExpressionType::COMPARE_EQUAL, Value::BIGINT(1));
				auto df_fn = CreateDynamicFilterExpression(std::move(df_data), LogicalType::BIGINT,
				                                           make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
				df_fn_bytes = EncodeWindowExpression(*con.context, *df_fn);
			}
		});
		// DecodeWindowExpression opens its own transaction via RunFunctionInTransaction.
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, bad_case_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, bad_const_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, bad_ref_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		REQUIRE(DecodeWindowExpression(*con.context, valid_lambda_bytes, {LogicalType::BIGINT}) != nullptr);
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, valid_lambda_bytes, {LogicalType::VARCHAR}),
		                  SerializationException);
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, bad_lambda_body_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, volatile_lambda_bytes, {}), SerializationException);
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, df_fn_bytes, {LogicalType::BIGINT}),
		                  SerializationException);
		// Non-SerializationException error (truncated/corrupt bytes) normalized to SerializationException.
		REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, string("\xFF\xFF", 2), {}), SerializationException);
	}

	SECTION("Wide STRUCT and ARRAY(STRUCT) OOM schemas are rejected by ValidateWireType and ChunkCodec") {
		// Two empty STRUCT children inside ARRAY(..., 100000) charge 3 * 204.8 MiB > 256 MiB.
		child_list_t<LogicalType> nested_empty_fields;
		nested_empty_fields.emplace_back("a", LogicalType::STRUCT(child_list_t<LogicalType> {}));
		nested_empty_fields.emplace_back("b", LogicalType::STRUCT(child_list_t<LogicalType> {}));
		const auto arr_nested_empty = LogicalType::ARRAY(LogicalType::STRUCT(std::move(nested_empty_fields)), 100000);
		REQUIRE_THROWS_AS(ValidateWireType(arr_nested_empty), SerializationException);

		// Two columns of ARRAY(STRUCT(), 100000) exceed the cross-column 256 MiB schema budget (409.6 MiB).
		const auto arr_empty_struct = LogicalType::ARRAY(LogicalType::STRUCT(child_list_t<LogicalType> {}), 100000);
		REQUIRE_THROWS_AS(ValidateWireTypes({arr_empty_struct, arr_empty_struct}), SerializationException);

		// Wide STRUCT with 32768 BIGINT fields exceeds the 256 MiB schema budget (512 MiB) without any ARRAY.
		child_list_t<LogicalType> wide_fields;
		wide_fields.reserve(32768);
		for (idx_t i = 0; i < 32768; i++) {
			wide_fields.emplace_back("c" + std::to_string(i), LogicalType::BIGINT);
		}
		const auto wide_struct = LogicalType::STRUCT(std::move(wide_fields));
		REQUIRE_THROWS_AS(ValidateWireType(wide_struct), SerializationException);

		// ChunkCodec::DecodeRows rejects the over-budget ARRAY(STRUCT) schema before vector allocation.
		auto stream =
		    EncodeSingleColumnFrame(1, [](Serializer &v) { v.WriteProperty(100, "has_validity_mask", false); });
		DataChunk out;
		REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(stream.GetData(), stream.GetPosition(), {arr_nested_empty}, out),
		                    Catch::Contains("wire schema ARRAY allocation exceeds limit"));
	}

	SECTION(
	    "ReadCheckedWireValue preserves custom aliases on LIST, MAP, ARRAY, TYPE, and GEOMETRY and restores policy") {
		const auto alias_list = LogicalType::LIST(LogicalType::INTEGER).WithAlias("my_list");
		const auto alias_map = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER).WithAlias("my_map");
		const auto alias_arr = LogicalType::ARRAY(LogicalType::INTEGER, 2).WithAlias("my_arr");
		const auto alias_type = LogicalType::TYPE().WithAlias("my_type");
		const auto alias_geo = LogicalType::GEOMETRY().WithAlias("my_geo");

		// Valid 2D WKB POINT(0, 0)
		string wkb(21, '\0');
		wkb[0] = 1;
		wkb[1] = 1;
		const vector<Value> samples = {
		    Value::LIST(LogicalType::INTEGER, {Value::INTEGER(7)}).WithType(alias_list),
		    Value::MAP(LogicalType::VARCHAR, LogicalType::INTEGER, {Value("k")}, {Value::INTEGER(3)})
		        .WithType(alias_map),
		    Value::ARRAY(LogicalType::INTEGER, {Value::INTEGER(1), Value::INTEGER(2)}).WithType(alias_arr),
		    Value::TYPE(LogicalType::INTEGER).WithType(alias_type),
		    Value::GEOMETRY(const_data_ptr_cast(wkb.data()), wkb.size()).WithType(alias_geo),
		};
		for (const auto &orig : samples) {
			MemoryStream ms;
			BinarySerializer ser(ms);
			ser.Begin();
			orig.Serialize(ser);
			ser.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer deser(rs);
			WireLimitsGuard limits(deser, rs);
			DeserializationPolicy custom_policy;
			deser.SetPolicy(custom_policy);
			deser.Begin();
			const auto restored = ReadCheckedWireValue(deser);
			deser.End();
			REQUIRE(deser.GetPolicy().has_value());
			REQUIRE(restored.type() == orig.type());
			REQUIRE(restored.type().GetAlias() == orig.type().GetAlias());
			REQUIRE(restored == orig);
		}
	}

	SECTION("DeserializeSnapshotScan enforces checked file_options, virtual_columns, and list caps") {
		shared_ptr<const TableFunction> base_fn;
		con.context->RunFunctionInTransaction([&]() {
			auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
			    *con.context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
			                                Identifier("duckskein_snapshot_scan")));
			base_fn = entry.functions.GetFunctionByOffset(0);
		});
		REQUIRE(base_fn != nullptr);
		REQUIRE(base_fn->HasSerializationCallbacks());

		// Helper to serialize a minimal valid snapshot scan payload with custom mutations.
		auto try_decode = [&](const std::function<void(Serializer &)> &write_body) {
			MemoryStream ms;
			BinarySerializer ser(ms);
			ser.Begin();
			write_body(ser);
			ser.End();
			BytesReadStream rs(ms.GetData(), ms.GetPosition());
			BinaryDeserializer deser(rs);
			WireLimitsGuard limits(deser, rs);
			deser.Set<ClientContext &>(*con.context);
			deser.Begin();
			BoundTableFunction bound_fn(base_fn);
			return base_fn->GetDeserializeCallback()(deser, bound_fn);
		};

		// 1. file_options.hive_types_schema containing huge ENUM values_count -> SerializationException (no OOM).
		REQUIRE_THROWS_AS(try_decode([](Serializer &s) {
			                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
			                  s.WriteObject(101, "file_options", [](Serializer &opt) {
				                  opt.WriteList(105, "hive_types_schema", 1, [](Serializer::List &l, idx_t) {
					                  l.WriteObject([](Serializer &kv) {
						                  kv.WriteProperty<string>(0, "key", "p");
						                  kv.WriteObject(1, "value", [](Serializer &t) {
							                  t.WriteProperty(100, "id", LogicalTypeId::ENUM);
							                  t.WriteObject(101, "type_info", [](Serializer &ti) {
								                  ti.WriteProperty(100, "type", LogicalTypeInfoType::ENUM_TYPE_INFO);
								                  ti.WriteProperty<uint32_t>(200, "values_count", 0xFFFFFFFFU);
								                  ti.WriteProperty(201, "values_insert_order", vector<string> {});
							                  });
						                  });
					                  });
				                  });
				                  opt.WriteProperty(112, "column_statistics", Value());
			                  });
		                  }),
		                  SerializationException);

		// 2. file_options.column_statistics containing corrupt BIGNUM -> SerializationException.
		REQUIRE_THROWS_AS(try_decode([](Serializer &s) {
			                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
			                  s.WriteObject(101, "file_options", [](Serializer &opt) {
				                  opt.WriteProperty(112, "column_statistics", Value::BIGNUM(string("\x01", 1)));
			                  });
		                  }),
		                  SerializationException);

		// 3. file_options.schema containing a session-state default_expression -> SerializationException.
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_AS(try_decode([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  MultiFileOptions opts;
				                  MultiFileColumnDefinition col(Identifier("c"), LogicalType::VARCHAR);
				                  col.default_expression = make_uniq<FunctionExpression>(
				                      "current_database", vector<unique_ptr<ParsedExpression>> {});
				                  opts.schema.push_back(std::move(col));
				                  s.WriteProperty(101, "file_options", opts);
				                  s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
				                  s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
				                  s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(106, "types", vector<LogicalType> {});
				                  s.WriteProperty(107, "names", vector<Identifier> {});
				                  s.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
				                  s.WriteProperty(109, "table_columns", vector<string> {});
				                  s.WriteProperty(110, "named_parameters", named_argument_map_t {});
				                  s.WriteProperty(111, "multi_file_scan", true);
			                  }),
			                  SerializationException);
		});

		// 4. virtual_columns exceeding MAX_SNAPSHOT_VIRTUAL_COLUMNS (256) -> SerializationException.
		con.context->RunFunctionInTransaction([&]() {
			REQUIRE_THROWS_AS(try_decode([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(101, "file_options", MultiFileOptions());
				                  s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
				                  s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
				                  s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(106, "types", vector<LogicalType> {});
				                  s.WriteProperty(107, "names", vector<Identifier> {});
				                  s.WriteList(108, "virtual_columns", 257, [](Serializer::List &l, idx_t i) {
					                  l.WriteObject([&](Serializer &kv) {
						                  kv.WriteProperty<column_t>(0, "key", VIRTUAL_COLUMN_START + 100 + i);
						                  kv.WriteProperty(1, "value", TableColumn("v", LogicalType::INTEGER));
					                  });
				                  });
			                  }),
			                  SerializationException);

			// 5. Deeply nested MultiFileColumnDefinition in file_options.schema (> MAX_WIRE_TYPE_DEPTH) -> rejected.
			REQUIRE_THROWS_AS(try_decode([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  MultiFileOptions opts;
				                  MultiFileColumnDefinition leaf(Identifier("leaf"), LogicalType::INTEGER);
				                  for (idx_t d = 0; d < MAX_WIRE_TYPE_DEPTH + 2; d++) {
					                  MultiFileColumnDefinition parent(Identifier("p" + std::to_string(d)),
					                                                   LogicalType::INTEGER);
					                  parent.children.push_back(std::move(leaf));
					                  leaf = std::move(parent);
				                  }
				                  opts.schema.push_back(std::move(leaf));
				                  s.WriteProperty(101, "file_options", opts);
			                  }),
			                  SerializationException);

			// 6. Valid file_options.bound_schema + table_columns + SnapshotGetVirtualColumns (null & non-null).
			auto valid_bind = try_decode([](Serializer &s) {
				s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				MultiFileOptions opts;
				MultiFileColumnDefinition col(Identifier("c0"), LogicalType::BIGINT);
				col.children.emplace_back(Identifier("sub"), LogicalType::INTEGER);
				opts.bound_schema.push_back(std::move(col));
				s.WriteProperty(101, "file_options", opts);
				s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
				s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
				s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
				s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
				s.WriteProperty(106, "types", vector<LogicalType> {});
				s.WriteProperty(107, "names", vector<Identifier> {});
				virtual_column_map_t vcols;
				vcols.emplace(MultiFileReader::COLUMN_IDENTIFIER_FILENAME,
				              TableColumn("filename", LogicalType::VARCHAR));
				s.WriteProperty(108, "virtual_columns", vcols);
				s.WriteProperty(109, "table_columns", vector<string> {"c0"});
				s.WriteProperty(110, "named_parameters", named_argument_map_t {});
				s.WriteProperty(111, "multi_file_scan", true);
			});
			REQUIRE(valid_bind != nullptr);
			REQUIRE(base_fn->get_virtual_columns != nullptr);
			REQUIRE(base_fn->get_virtual_columns(*con.context, nullptr).empty());
			const auto restored_vcols = base_fn->get_virtual_columns(*con.context, valid_bind.get());
			REQUIRE(restored_vcols.count(MultiFileReader::COLUMN_IDENTIFIER_FILENAME) == 1);

			// 7. named_parameters exceeding MAX_SNAPSHOT_NAMED_PARAMS -> SerializationException.
			REQUIRE_THROWS_AS(try_decode([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(101, "file_options", MultiFileOptions());
				                  s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
				                  s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
				                  s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteProperty(106, "types", vector<LogicalType> {});
				                  s.WriteProperty(107, "names", vector<Identifier> {});
				                  s.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
				                  s.WriteProperty(109, "table_columns", vector<string> {});
				                  s.WriteList(110, "named_parameters", 65, [](Serializer::List &l, idx_t i) {
					                  l.WriteObject([&](Serializer &kv) {
						                  kv.WriteProperty<Identifier>(0, "key", Identifier("p" + std::to_string(i)));
						                  kv.WriteProperty(1, "value", Value::INTEGER(1));
					                  });
				                  });
			                  }),
			                  SerializationException);
		});
	}

	SECTION("ExchangeInput enforces receiver-side credit window and TcpStream tracks small EXCHANGE_ROWS frames") {
		// UnorderedExchangeInput: single oversized frame allowed when idle (inflight == 0),
		// second frame pushing inflight past 2 * window + 4 MiB fails with CREDIT_EXCEEDED.
		constexpr idx_t WINDOW = 1024;
		vector<ExchangeInput::Producer> producers;
		producers.push_back(ExchangeInput::Producer {[](idx_t) {},
		                                             []() {
		                                             }});
		UnorderedExchangeInput input(std::move(producers), WINDOW);

		auto make_rows = [](idx_t bytes) {
			ExchangeRows r;
			r.count = 1;
			r.bytes = bytes;
			r.message = Allocator::DefaultAllocator().Allocate(16);
			return r;
		};
		// First oversized frame (5 MiB > 2 * 1024 + 4 MiB) succeeds when inflight == 0.
		REQUIRE_NOTHROW(input.Push(0, make_rows(5ULL * 1024 * 1024)));
		// Second frame while inflight > 0 exceeds window -> throws CREDIT_EXCEEDED and fails readers.
		REQUIRE_THROWS_WITH(input.Push(0, make_rows(1024)), Contains("EXCHANGE_FAILED") && Contains("CREDIT_EXCEEDED"));
		ExchangeReader reader;
		ExchangeRows popped;
		InterruptState noop;
		REQUIRE_THROWS_WITH(input.Pop(reader, popped, noop), Contains("CREDIT_EXCEEDED"));

		// TcpStream::ReadFrame tracks small (<= 4096B) EXCHANGE_ROWS payloads in the passed Allocator.
		TransportSettings transport;
		TcpListener listener(Endpoint {"127.0.0.1", 0}, transport);
		const auto addr = listener.BoundEndpoint();
		struct ThreadJoinGuard {
			std::thread &thr;
			TcpListener &listener;
			~ThreadJoinGuard() {
				listener.Close();
				if (thr.joinable()) {
					thr.join();
				}
			}
		};
		std::thread client_thread([&]() {
			try {
				auto client = TcpStream::Connect(addr, transport, 5000);
				const string small_payload(64, 'x');
				client->WriteFrame(static_cast<uint16_t>(MessageType::EXCHANGE_ROWS),
				                   const_data_ptr_cast(small_payload.data()), small_payload.size(), 5000);
				client->Close();
			} catch (const std::exception &) {
			}
		});
		ThreadJoinGuard join_guard {client_thread, listener};
		auto server = listener.Accept();
		REQUIRE(server != nullptr);
		TrackStats *stats = nullptr;
		auto tracked = MakeTrackingAllocator(stats);
		Frame frame;
		REQUIRE(server->ReadFrame(tracked, frame, 5000));
		REQUIRE(frame.type == static_cast<uint16_t>(MessageType::EXCHANGE_ROWS));
		REQUIRE(frame.payload.GetSize() == 64);
		REQUIRE(stats->total_allocs.load() >= 1);
		REQUIRE(stats->live_bytes.load() >= 64);
		frame.payload.Reset();
		REQUIRE(stats->live_bytes.load() == 0);
		server->Close();
		listener.Close();
	}

	SECTION("SpoolReader rejects negative file size from GetFileSize() cleanly") {
		class NegativeSizeHandle : public FileHandle {
		public:
			NegativeSizeHandle(FileSystem &fs, string path, FileOpenFlags flags)
			    : FileHandle(fs, std::move(path), flags) {
			}
			void Close() override {
			}
		};
		class NegativeSizeFS : public FileSystem {
		public:
			string GetName() const override {
				return "NegativeSizeFS";
			}
			unique_ptr<FileHandle> OpenFile(const string &path, FileOpenFlags flags,
			                                optional_ptr<FileOpener>) override {
				return make_uniq<NegativeSizeHandle>(*this, path, flags);
			}
			int64_t GetFileSize(FileHandle &) override {
				return -1;
			}
		};
		NegativeSizeFS bad_fs;
		SpoolReader reader(bad_fs, "virtual_negative_size.spool");
		AllocatedData block;
		REQUIRE_THROWS_WITH(reader.ReadBlock(Allocator::DefaultAllocator(), block), Contains("SPOOL_FILE_DAMAGED"));
	}

	SECTION(
	    "Round-5 wire hardening: ARRAY multiplier, credit pacing, checked defaults, large snapshot, TYPE extension") {
		// 1. Nested ARRAY(..., 1) x63 wrapping ARRAY(HUGEINT, 8192) rejected by enclosing_arrays multiplier.
		{
			LogicalType bomb = LogicalType::ARRAY(LogicalType::HUGEINT, 8192);
			for (idx_t i = 0; i < 63; i++) {
				bomb = LogicalType::ARRAY(bomb, 1);
			}
			REQUIRE_THROWS_AS(ValidateWireType(bomb), SerializationException);
			REQUIRE_THROWS_AS(ValidateWireTypes({bomb}), SerializationException);
		}

		// 2. ExchangeOutput::TryAcquireSendPermit bounds concurrent reservations and wakes on Release().
		{
			constexpr idx_t WINDOW = 1024 * 1024;
			vector<ExchangeInput::Producer> in_prods;
			in_prods.push_back(ExchangeInput::Producer {[](idx_t) {},
			                                            []() {
			                                            }});
			auto input = make_shared_ptr<UnorderedExchangeInput>(std::move(in_prods), WINDOW);

			vector<ExchangeOutput::Consumer> out_cons;
			ExchangeOutput::Consumer c;
			c.input = input;
			c.producer = 0;
			out_cons.push_back(std::move(c));
			ExchangeOutput output(1, std::move(out_cons), WINDOW, Allocator::DefaultAllocator());

			auto sig = make_shared_ptr<InterruptDoneSignalState>();
			InterruptState wake_state(sig);
			auto permit1 = output.TryAcquireSendPermit(WINDOW, wake_state);
			REQUIRE(static_cast<bool>(permit1));
			// Second concurrent thread cannot acquire while WINDOW is reserved.
			auto permit2 = output.TryAcquireSendPermit(WINDOW, wake_state);
			REQUIRE_FALSE(static_cast<bool>(permit2));
			// Releasing permit1 wakes blocked waiter and re-opens credit.
			permit1.Release();
			auto permit3 = output.TryAcquireSendPermit(WINDOW, wake_state);
			REQUIRE(static_cast<bool>(permit3));
			permit3.Release();

			// ExchangeInput allows a single wide frame while inflight < window_bytes, then rejects flood >= window.
			auto make_remote = [](idx_t bytes) {
				ExchangeRows r;
				r.count = 1;
				r.bytes = bytes;
				r.message = Allocator::DefaultAllocator().Allocate(16);
				return r;
			};
			REQUIRE_NOTHROW(input->Push(0, make_remote(WINDOW / 2)));
			// Still < WINDOW, so a wide indivisible frame succeeds cleanly.
			REQUIRE_NOTHROW(input->Push(0, make_remote(8ULL * 1024 * 1024)));
			// Now inflight >= WINDOW and > 2*WINDOW + 4 MiB, so next frame triggers CREDIT_EXCEEDED.
			REQUIRE_THROWS_WITH(input->Push(0, make_remote(1024)),
			                    Contains("EXCHANGE_FAILED") && Contains("CREDIT_EXCEEDED"));
		}

		// 3. ChunkCodec roundtrips LogicalType::TYPE carrying ExtensionTypeInfo (e.g. AGGREGATE_STATE).
		{
			auto state_res = con.Query("SELECT get_type(sum(1::INT) EXPORT_STATE)");
			REQUIRE_FALSE(state_res->HasError());
			auto chunk = state_res->Fetch();
			REQUIRE(chunk != nullptr);
			REQUIRE(chunk->size() == 1);
			const auto type_val = chunk->GetValue(0, 0);
			REQUIRE(type_val.type() == LogicalType::TYPE());

			DataChunk src;
			src.Initialize(Allocator::DefaultAllocator(), {LogicalType::TYPE()});
			src.data[0].SetValue(0, type_val);
			src.SetChildCardinality(1);
			auto frames = ChunkCodec::Encode(0, src, /*compress=*/false, Allocator::DefaultAllocator());
			REQUIRE(frames.size() == 1);

			DataChunk dst;
			dst.Initialize(Allocator::DefaultAllocator(), {LogicalType::TYPE()});
			REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frames[0]->GetData(), frames[0]->GetPosition(),
			                                       {LogicalType::TYPE()}, dst, Allocator::DefaultAllocator()));
			REQUIRE(dst.size() == 1);
			REQUIRE(dst.GetValue(0, 0) == type_val);
		}

		// 4. DecodeWindowExpression rejects UNBOUND type, oversized ENUM (> 65536), and legacy SPATIAL geometry.
		{
			MemoryStream ms;
			BinarySerializer ser(ms);
			ser.Begin();
			ser.WriteProperty(100, "expression_class", ExpressionClass::BOUND_CONSTANT);
			ser.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
			ser.WriteObject(200, "value", [](Serializer &v) {
				v.WriteProperty(100, "type", LogicalType::GEOMETRY());
				v.WriteProperty(101, "is_null", false);
				v.WriteProperty<string>(102, "value", "");
				v.WriteProperty(103, "geometry_format", GeometryStorageType::SPATIAL);
			});
			ser.End();
			const string raw(const_char_ptr_cast(ms.GetData()), ms.GetPosition());
			REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, raw, {LogicalType::BIGINT}), SerializationException);
		}
		{
			MemoryStream ms;
			BinarySerializer ser(ms);
			ser.Begin();
			ser.WriteProperty(100, "expression_class", ExpressionClass::BOUND_CONSTANT);
			ser.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
			ser.WriteObject(200, "value", [](Serializer &v) {
				v.WriteObject(100, "type", [](Serializer &t) { t.WriteProperty(100, "id", LogicalTypeId::UNBOUND); });
				v.WriteProperty(101, "is_null", true);
			});
			ser.End();
			const string raw(const_char_ptr_cast(ms.GetData()), ms.GetPosition());
			REQUIRE_THROWS_AS(DecodeWindowExpression(*con.context, raw, {LogicalType::BIGINT}), SerializationException);
		}

		// 5. Snapshot scan: checked default_expression rejects SUBQUERY/bad legacy Cast/Value, accepts valid
		// expressions,
		//    large >16k-file snapshot scan succeeds with per-entry node budget, and shared schema ARRAY budget rejects
		//    aggregate amplification across file_options.schema columns.
		optional_ptr<const TableFunction> base_fn;
		con.context->RunFunctionInTransaction([&]() {
			auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
			    *con.context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
			                                Identifier("duckskein_snapshot_scan")));
			base_fn = entry.functions.GetFunctionByOffset(0);
		});
		REQUIRE(base_fn != nullptr);
		REQUIRE(base_fn->HasSerializationCallbacks());
		auto try_decode_snap = [&](const std::function<void(Serializer &)> &write_body) {
			MemoryStream stream;
			BinarySerializer serializer(stream);
			serializer.Begin();
			write_body(serializer);
			serializer.End();
			BytesReadStream input(stream.GetData(), stream.GetPosition());
			BinaryDeserializer deserializer(input);
			WireLimitsGuard limits(deserializer, input);
			deserializer.Set<ClientContext &>(*con.context);
			BoundTableFunction bound(*base_fn);
			deserializer.Begin();
			auto res = base_fn->GetDeserializeCallback()(deserializer, bound);
			deserializer.End();
			return res;
		};

		con.context->RunFunctionInTransaction([&]() {
			// Reject SUBQUERY in default_expression BEFORE descending into SelectStatement.
			REQUIRE_THROWS_AS(try_decode_snap([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteObject(101, "file_options", [](Serializer &opt) {
					                  opt.WriteList(110, "schema", 1, [](Serializer::List &l, idx_t) {
						                  l.WriteObject([](Serializer &col) {
							                  col.WriteProperty(100, "name", Identifier("c"));
							                  col.WriteProperty(101, "type", LogicalType::INTEGER);
							                  col.WriteObject(103, "default_expression", [](Serializer &e) {
								                  e.WriteProperty(100, "class", ExpressionClass::SUBQUERY);
								                  e.WriteProperty(101, "type", ExpressionType::SUBQUERY);
							                  });
						                  });
					                  });
				                  });
			                  }),
			                  SerializationException);

			// Reject aggregate distinct/export_state/order_bys in FunctionExpression default_expression.
			REQUIRE_THROWS_AS(try_decode_snap([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  s.WriteObject(101, "file_options", [](Serializer &opt) {
					                  opt.WriteList(110, "schema", 1, [](Serializer::List &l, idx_t) {
						                  l.WriteObject([](Serializer &col) {
							                  col.WriteProperty(100, "name", Identifier("c"));
							                  col.WriteProperty(101, "type", LogicalType::INTEGER);
							                  col.WriteObject(103, "default_expression", [](Serializer &e) {
								                  e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
								                  e.WriteProperty(101, "type", ExpressionType::FUNCTION);
								                  e.WriteProperty(200, "function_name", Identifier("abs"));
								                  e.WriteProperty(205, "distinct", true);
							                  });
						                  });
					                  });
				                  });
			                  }),
			                  SerializationException);

			// Accept valid multi-class default_expression (CASE + BETWEEN + COMPARISON + CONJUNCTION + CAST +
			// CONSTANT).
			auto ok_defaults = try_decode_snap([](Serializer &s) {
				s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				MultiFileOptions opts;
				MultiFileColumnDefinition col(Identifier("c"), LogicalType::INTEGER);
				auto case_expr = make_uniq<CaseExpression>();
				CaseCheck chk;
				chk.when_expr = make_uniq<ConjunctionExpression>(
				    ExpressionType::CONJUNCTION_AND,
				    make_uniq<BetweenExpression>(ConstantExpression::Integer(2), ConstantExpression::Integer(1),
				                                 ConstantExpression::Integer(3)),
				    make_uniq<ComparisonExpression>(ExpressionType::COMPARE_EQUAL, ConstantExpression::Integer(1),
				                                    ConstantExpression::Integer(1)));
				chk.then_expr = make_uniq<CastExpression>(LogicalType::INTEGER, ConstantExpression::String("7"));
				case_expr->CaseChecksMutable().push_back(std::move(chk));
				case_expr->ElseMutable() = make_uniq<OperatorExpression>(
				    ExpressionType::OPERATOR_COALESCE, ConstantExpression::Null(), ConstantExpression::Integer(0));
				col.default_expression = std::move(case_expr);
				opts.schema.push_back(std::move(col));
				s.WriteProperty(101, "file_options", opts);
				s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
				s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
				s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
				s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
				s.WriteProperty(106, "types", vector<LogicalType> {});
				s.WriteProperty(107, "names", vector<Identifier> {});
				s.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
				s.WriteProperty(109, "table_columns", vector<string> {});
				s.WriteProperty(110, "named_parameters", named_argument_map_t {});
				s.WriteProperty(111, "multi_file_scan", true);
			});
			REQUIRE(ok_defaults != nullptr);

			// Shared schema ARRAY budget rejects aggregate amplification across file_options.schema columns.
			REQUIRE_THROWS_AS(try_decode_snap([](Serializer &s) {
				                  s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
				                  MultiFileOptions opts;
				                  // Each ARRAY(HUGEINT, 5000) charges 5000 * 2048 * 16 * 2 = 327.7 MiB; 2 exceed 512
				                  // MiB.
				                  const auto big_arr = LogicalType::ARRAY(LogicalType::HUGEINT, 5000);
				                  opts.schema.emplace_back(Identifier("c0"), big_arr);
				                  opts.schema.emplace_back(Identifier("c1"), big_arr);
				                  s.WriteProperty(101, "file_options", opts);
			                  }),
			                  SerializationException);

			// Large 17,000-file snapshot scan (> 68,000 Value nodes) succeeds via per-entry WireValueNodeBudgetScope.
			auto large_snap = try_decode_snap([](Serializer &s) {
				constexpr idx_t FILE_COUNT = 17000;
				s.WriteList(100, "entries", FILE_COUNT, [](Serializer::List &l, idx_t i) {
					l.WriteObject([&](Serializer &entry) {
						OpenFileInfo info("/tmp/part_" + std::to_string(i) + ".parquet");
						info.extended_info = make_shared_ptr<ExtendedOpenFileInfo>();
						info.extended_info->options["file_size"] = Value::BIGINT(1024);
						info.extended_info->options["last_modified"] = Value::TIMESTAMP(timestamp_t(0));
						entry.WriteProperty(100, "file", info.ToValue());
						entry.WriteProperty(101, "file_index", optional_idx(i));
						entry.WriteProperty(102, "has_row_groups", false);
						entry.WriteList(105, "deleted_rows", 0, [](Serializer::List &, idx_t) {});
						entry.WriteList(106, "constant_columns", 0, [](Serializer::List &, idx_t) {});
					});
				});
				s.WriteProperty(101, "file_options", MultiFileOptions());
				s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
				s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
				s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
				s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
				s.WriteProperty(106, "types", vector<LogicalType> {});
				s.WriteProperty(107, "names", vector<Identifier> {});
				s.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
				s.WriteProperty(109, "table_columns", vector<string> {});
				s.WriteProperty(110, "named_parameters", named_argument_map_t {});
				s.WriteProperty(111, "multi_file_scan", true);
			});
			REQUIRE(large_snap != nullptr);
		});

		// 6. End-to-end 2-Worker cluster: wide incompressible rows under tight 1 MiB credit window & uncompressed
		//    exchange (zero false CREDIT_EXCEEDED), plus distributed LogicalType::TYPE with ExtensionTypeInfo.
		{
			TestDirectory dir;
			TestCluster cluster(2);
			auto &coord = cluster.Coordinator();
			Run(coord, "SET duckskein_execution = 'force'");
			Run(coord, "SET duckskein_exchange_credit_bytes = 1048576");
			Run(coord, "SET duckskein_exchange_compression = 'none'");
			const string p1 = dir.Path("wide1.parquet");
			const string p2 = dir.Path("wide2.parquet");
			Run(coord, "COPY (SELECT i AS k, repeat(chr((65 + (i % 26))::INT), 25000) AS payload FROM "
			           "range(0, 128) t(i)) TO '" +
			               p1 + "' (FORMAT PARQUET)");
			Run(coord, "COPY (SELECT i + 128 AS k, repeat(chr((65 + (i % 26))::INT), 25000) AS payload FROM "
			           "range(0, 128) t(i)) TO '" +
			               p2 + "' (FORMAT PARQUET)");
			auto wide_res = Run(coord, "SELECT count(*), sum(length(payload)) FROM (SELECT k, payload FROM "
			                           "read_parquet(['" +
			                               p1 + "', '" + p2 + "']) ORDER BY k)");
			REQUIRE(Rows(*wide_res) == vector<string> {"256 | 6400000"});

			auto type_res = Run(coord, "SELECT g, get_type(s) FROM (SELECT (k % 4) AS g, sum(k) EXPORT_STATE AS s "
			                           "FROM read_parquet(['" +
			                               p1 + "', '" + p2 + "']) GROUP BY g) ORDER BY g");
			REQUIRE(Rows(*type_res).size() == 4);

			// Wide CONSTANT_VECTOR and skewed FLAT_VECTOR rows stay credit-paced under tight 1 MiB credit window
			// with compression='none' (zero false CREDIT_EXCEEDED).
			auto const_wide_res = Run(coord, "SELECT count(*), sum(length(c)) FROM (SELECT k, repeat('Z', 100000) AS c "
			                                 "FROM read_parquet(['" +
			                                     p1 + "', '" + p2 + "']) ORDER BY k)");
			REQUIRE(Rows(*const_wide_res) == vector<string> {"256 | 25600000"});

			auto skew_wide_res =
			    Run(coord, "SELECT count(*), sum(length(s)) FROM (SELECT k, CASE WHEN k >= 240 THEN repeat('W', "
			               "300000) ELSE '' END AS s FROM read_parquet(['" +
			                   p1 + "', '" + p2 + "']) ORDER BY k)");
			REQUIRE(Rows(*skew_wide_res) == vector<string> {"256 | 4800000"});
		}

		// 7. Round-6 regressions & coverage: SendPermit move semantics, RowBatch wide CONSTANT/DICTIONARY/skewed
		//    FLAT/LIST/STRUCT/ARRAY sizing & stop_after_flush, and CheckedDefaultExpr null-child / empty-name /
		//    legacy-field / order_bys / COLLATE / node-limit rejection.
		{
			// 7a. ExchangeOutput::SendPermit move constructor, move assignment, self-move, and explicit Release().
			{
				vector<ExchangeInput::Producer> prods(1);
				prods[0].grant_credit = [](idx_t) {
				};
				prods[0].close = []() {
				};
				auto in = make_shared_ptr<UnorderedExchangeInput>(std::move(prods), 1024);
				vector<ExchangeOutput::Consumer> consumers(1);
				consumers[0].input = in;
				consumers[0].producer = 0;
				ExchangeOutput out(0, std::move(consumers), 1024, Allocator::DefaultAllocator());
				auto sig = make_shared_ptr<InterruptDoneSignalState>();
				InterruptState dummy_int {weak_ptr<InterruptDoneSignalState>(sig)};
				auto p1 = out.TryAcquireSendPermit(512, dummy_int);
				REQUIRE(static_cast<bool>(p1));
				// Move constructor transfers ownership cleanly.
				ExchangeOutput::SendPermit p2(std::move(p1));
				REQUIRE_FALSE(static_cast<bool>(p1));
				REQUIRE(static_cast<bool>(p2));
				// Acquire second permit up to window, then move-assign replaces & releases the old permit.
				auto p3 = out.TryAcquireSendPermit(512, dummy_int);
				REQUIRE(static_cast<bool>(p3));
				// Window is now full (1024 reserved).
				auto blocked = out.TryAcquireSendPermit(512, dummy_int);
				REQUIRE_FALSE(static_cast<bool>(blocked));
				p3 = std::move(p2);
				REQUIRE_FALSE(static_cast<bool>(p2));
				REQUIRE(static_cast<bool>(p3));
				// Self move-assignment is safe.
				auto *p3_ptr = &p3;
				p3 = std::move(*p3_ptr);
				REQUIRE(static_cast<bool>(p3));
				// Moving released 512 bytes, so another 512-byte permit succeeds now.
				auto p4 = out.TryAcquireSendPermit(512, dummy_int);
				REQUIRE(static_cast<bool>(p4));
				p3.Release();
				p4.Release();
			}

			// 7b. RowBatch::ChooseCreditStepRows & Append(stop_after_flush) on wide CONSTANT, DICTIONARY, skewed FLAT,
			//     LIST, STRUCT, and ARRAY chunks.
			{
				DuckDB rdb(nullptr);
				Connection rcon(rdb);
				auto &alloc = Allocator::DefaultAllocator();
				const auto &all = *FlatVector::IncrementalSelectionVector();

				// Wide CONSTANT_VECTOR (2048 rows of a 512 KiB constant string): physical allocation is ~512 KiB,
				// expanded size is 1 GiB. Must slice to ~2 rows per credit step and bound every batch <= 2 MiB.
				{
					DataChunk chunk;
					chunk.Initialize(alloc, {LogicalType::VARCHAR});
					chunk.data[0].Reference(Value(string(512ULL * 1024ULL, 'A')), count_t(STANDARD_VECTOR_SIZE));
					chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
					REQUIRE(RowBatch::ChooseCreditStepRows(chunk, 0, RowBatch::MAX_BYTES) <= 2);
					REQUIRE(RowBatch::ChooseCreditStepRows(chunk, STANDARD_VECTOR_SIZE, RowBatch::MAX_BYTES) == 0);

					const vector<LogicalType> batch_types = chunk.GetTypes();
					RowBatch batch(alloc, batch_types);
					idx_t max_bytes = 0;
					idx_t flushes = 0;
					const RowBatch::send_t send = [&](unique_ptr<DataChunk> &sent) {
						max_bytes = MaxValue(max_bytes, sent->GetAllocationSize());
						flushes++;
						sent->Reset();
					};
					idx_t offset = 0;
					idx_t total_rows = 0;
					while (offset < 16) {
						SelectionVector sel(16 - offset);
						for (idx_t i = 0; i < 16 - offset; i++) {
							sel.set_index(i, offset + i);
						}
						const idx_t consumed = batch.Append(chunk, sel, 16 - offset, send, /*stop_after_flush=*/true);
						REQUIRE(consumed >= 1);
						offset += consumed;
						total_rows += consumed;
					}
					batch.Flush(send);
					REQUIRE(total_rows == 16);
					REQUIRE(flushes >= 4);
					REQUIRE(max_bytes <= 2 * RowBatch::MAX_BYTES);
				}

				// Wide DICTIONARY_VECTOR (2048 rows pointing to a single 512 KiB dictionary entry).
				{
					DataChunk chunk;
					chunk.Initialize(alloc, {LogicalType::VARCHAR});
					Vector dict(LogicalType::VARCHAR, 2);
					FlatVector::GetDataMutable<string_t>(dict)[0] = StringVector::AddString(dict, "");
					FlatVector::GetDataMutable<string_t>(dict)[1] =
					    StringVector::AddString(dict, string(512ULL * 1024ULL, 'D'));
					SelectionVector dsel(STANDARD_VECTOR_SIZE);
					for (idx_t i = 0; i < STANDARD_VECTOR_SIZE; i++) {
						dsel.set_index(i, 1);
					}
					chunk.data[0].Slice(dict, dsel, STANDARD_VECTOR_SIZE);
					chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
					REQUIRE(RowBatch::ChooseCreditStepRows(chunk, 0, RowBatch::MAX_BYTES) <= 2);
				}

				// Skewed FLAT_VECTOR (2000 empty strings followed by 48 x 512 KiB strings).
				{
					DataChunk chunk;
					chunk.Initialize(alloc, {LogicalType::VARCHAR});
					auto *data = FlatVector::GetDataMutable<string_t>(chunk.data[0]);
					for (idx_t i = 0; i < 2000; i++) {
						data[i] = StringVector::AddString(chunk.data[0], "");
					}
					const string big(512ULL * 1024ULL, 'S');
					for (idx_t i = 2000; i < STANDARD_VECTOR_SIZE; i++) {
						data[i] = StringVector::AddString(chunk.data[0], big);
					}
					chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
					// First slice covers the empty rows cleanly, trailing slice caps wide rows to <= 2 per step.
					REQUIRE(RowBatch::ChooseCreditStepRows(chunk, 0, RowBatch::MAX_BYTES) >= 2000);
					REQUIRE(RowBatch::ChooseCreditStepRows(chunk, 2000, RowBatch::MAX_BYTES) <= 2);
					const vector<LogicalType> batch_types = chunk.GetTypes();
					RowBatch batch(alloc, batch_types);
					idx_t max_bytes = 0;
					idx_t rows_out = 0;
					const RowBatch::send_t send = [&](unique_ptr<DataChunk> &sent) {
						max_bytes = MaxValue(max_bytes, sent->GetAllocationSize());
						rows_out += sent->size();
						sent->Reset();
					};
					batch.Append(chunk, all, chunk.size(), send);
					batch.Flush(send);
					REQUIRE(rows_out == STANDARD_VECTOR_SIZE);
					REQUIRE(max_bytes <= 2 * RowBatch::MAX_BYTES);
				}

				// Wide STRUCT / LIST / ARRAY columns in ChooseCreditStepRows.
				{
					auto res = Run(rcon, "SELECT {'a': repeat('X', 200000), 'b': [repeat('Y', 100000)], 'c': "
					                     "array_value(repeat('Z', 100000), repeat('W', 100000))} FROM range(10) t(i)");
					auto chunk = res->Fetch();
					REQUIRE(chunk != nullptr);
					REQUIRE(RowBatch::ChooseCreditStepRows(*chunk, 0, RowBatch::MAX_BYTES) <= 3);
				}
			}

			// 7c. CheckedDefaultExpr null-child (CONJUNCTION SIGSEGV, CAST/COLLATE/BETWEEN/COMPARISON/CASE/FUNCTION
			//     D_ASSERT), empty FUNCTION/TYPE name, legacy CONSTANT(200)/CAST(201), invalid order_bys, COLLATE,
			//     legacy FUNCTION children, and node-budget rejection.
			{
				DuckDB sdb(nullptr);
				EnsureSnapshotScanRegistered(*sdb.instance);
				Connection scon(sdb);
				scon.context->RunFunctionInTransaction([&]() {
					auto &entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
					    *scon.context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
					                                 Identifier("duckskein_snapshot_scan")));
					BoundTableFunction bound(entry.functions.GetFunctionByOffset(0));
					REQUIRE(bound.GetDeserializeCallback() != nullptr);
					struct RawExpr {
						std::function<void(Serializer &)> fn;
						void Serialize(Serializer &s) const {
							fn(s);
						}
					};
					auto decode_default_expr = [&](const std::function<void(Serializer &)> &write_expr) {
						MemoryStream ms;
						BinarySerializer ser(ms);
						ser.Begin();
						ser.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
						ser.WriteObject(101, "file_options", [&](Serializer &opt) {
							opt.WriteList(110, "schema", 1, [&](Serializer::List &l, idx_t) {
								l.WriteObject([&](Serializer &col) {
									col.WriteProperty(100, "name", Identifier("c"));
									col.WriteProperty(101, "type", LogicalType(LogicalType::VARCHAR));
									auto raw = make_uniq<RawExpr>(RawExpr {write_expr});
									col.WriteProperty(103, "default_expression", raw);
									col.WriteProperty(104, "identifier", Value());
								});
							});
							opt.WriteProperty(112, "column_statistics", Value());
						});
						ser.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
						ser.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
						ser.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
						ser.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
						ser.WriteProperty(106, "types", vector<LogicalType> {});
						ser.WriteProperty(107, "names", vector<Identifier> {});
						ser.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
						ser.WriteProperty(109, "table_columns", vector<string> {});
						ser.WriteProperty(110, "named_parameters", named_argument_map_t {});
						ser.WriteProperty(111, "multi_file_scan", true);
						ser.End();
						BytesReadStream brs(ms.GetData(), ms.GetPosition());
						BinaryDeserializer deser(brs);
						deser.Set<ClientContext &>(*scon.context);
						WireLimitsGuard guard(deser, brs);
						deser.Begin();
						auto out = bound.GetDeserializeCallback()(deser, bound);
						deser.End();
						return out;
					};

					// Null child inside CONJUNCTION children list (formerly SIGSEGV).
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CONJUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::CONJUNCTION_AND);
						                    e.WriteList(200, "children", 1, [](Serializer::List &l, idx_t) {
							                    unique_ptr<ParsedExpression> null_child;
							                    l.WriteElement(null_child);
						                    });
					                    }),
					                    Contains("null child"));

					// Null child in CAST, COLLATE, BETWEEN, COMPARISON, CASE check, and FUNCTION argument.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CAST);
						                    e.WriteProperty(101, "type", ExpressionType::OPERATOR_CAST);
						                    auto te = make_uniq<RawExpr>(RawExpr {[](Serializer &s) {
							                    s.WriteProperty(100, "class", ExpressionClass::TYPE);
							                    s.WriteProperty(101, "type", ExpressionType::TYPE);
							                    s.WriteProperty(202, "type_name", Identifier("INTEGER"));
						                    }});
						                    e.WriteProperty(203, "type_expr", te);
					                    }),
					                    Contains("null child"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::COLLATE);
						                    e.WriteProperty(101, "type", ExpressionType::COLLATE);
						                    e.WriteProperty(201, "collation", string("NOCASE"));
					                    }),
					                    Contains("null child"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::BETWEEN);
						                    e.WriteProperty(101, "type", ExpressionType::COMPARE_BETWEEN);
					                    }),
					                    Contains("null child"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::COMPARISON);
						                    e.WriteProperty(101, "type", ExpressionType::COMPARE_EQUAL);
					                    }),
					                    Contains("null child"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CASE);
						                    e.WriteProperty(101, "type", ExpressionType::CASE_EXPR);
						                    e.WriteList(200, "case_checks", 1, [](Serializer::List &l, idx_t) {
							                    l.WriteObject([](Serializer &) {});
						                    });
					                    }),
					                    Contains("null child"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::FUNCTION);
						                    e.WriteProperty(200, "function_name", Identifier("abs"));
						                    e.WriteList(209, "arguments", 1, [](Serializer::List &l, idx_t) {
							                    l.WriteObject([](Serializer &) {});
						                    });
					                    }),
					                    Contains("null expression"));

					// Empty FUNCTION name & empty TYPE name rejected cleanly.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::FUNCTION);
					                    }),
					                    Contains("empty name"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::TYPE);
						                    e.WriteProperty(101, "type", ExpressionType::TYPE);
					                    }),
					                    Contains("empty name"));

					// CAST missing type_expr, non-TYPE type_expr, and legacy field 201 (cast_type) rejected.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CAST);
						                    e.WriteProperty(101, "type", ExpressionType::OPERATOR_CAST);
						                    unique_ptr<ParsedExpression> c = ConstantExpression::Integer(1);
						                    e.WriteProperty(200, "child", c);
					                    }),
					                    Contains("missing target type"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CAST);
						                    e.WriteProperty(101, "type", ExpressionType::OPERATOR_CAST);
						                    unique_ptr<ParsedExpression> c = ConstantExpression::Integer(1);
						                    e.WriteProperty(200, "child", c);
						                    e.WriteProperty(203, "type_expr", c);
					                    }),
					                    Contains("not a type expression"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CAST);
						                    e.WriteProperty(101, "type", ExpressionType::OPERATOR_CAST);
						                    unique_ptr<ParsedExpression> c = ConstantExpression::Integer(1);
						                    e.WriteProperty(200, "child", c);
						                    e.WriteProperty(201, "cast_type", LogicalType(LogicalType::INTEGER));
					                    }),
					                    Contains("legacy cast type"));

					// Legacy CONSTANT field 200 (value) with wide NULL ARRAY rejected (no AST amplification).
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CONSTANT);
						                    e.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
						                    const auto wide_arr =
						                        LogicalType::ARRAY(LogicalType::VARCHAR_COLLATION("NOCASE"), 8192);
						                    e.WriteProperty(200, "value", Value(wide_arr));
					                    }),
					                    Contains("legacy constant value"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CONSTANT);
						                    e.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
					                    }),
					                    Contains("unsupported literal kind"));
					// LiteralKind::POINTER rejected by CheckedDefaultExpr::Deserialize.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::CONSTANT);
						                    e.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
						                    e.WriteProperty(201, "literal", Literal(LiteralKind::POINTER, "0x1234"));
					                    }),
					                    Contains("unsupported literal kind"));
					// CONJUNCTION with invalid ExpressionType throws SerializationException (never InternalException).
					REQUIRE_THROWS_AS(decode_default_expr([](Serializer &e) {
						                  e.WriteProperty(100, "class", ExpressionClass::CONJUNCTION);
						                  e.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
						                  e.WriteList(200, "children", 1, [](Serializer::List &l, idx_t) {
							                  unique_ptr<ParsedExpression> c = ConstantExpression::Integer(1);
							                  l.WriteElement(c);
						                  });
					                  }),
					                  SerializationException);
					// TypeExpression with non-constant FUNCTION child (e.g. VARCHAR(length(repeat('a', 2e9)))) rejected
					// before ExpressionBinder::BindExpression can evaluate scalar arguments.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::TYPE);
						                    e.WriteProperty(101, "type", ExpressionType::TYPE);
						                    e.WriteProperty(202, "type_name", Identifier("VARCHAR"));
						                    e.WriteList(203, "children", 1, [](Serializer::List &l, idx_t) {
							                    vector<unique_ptr<ParsedExpression>> rargs;
							                    rargs.push_back(ConstantExpression::String("a"));
							                    rargs.push_back(ConstantExpression::Integer(2000000000));
							                    unique_ptr<ParsedExpression> fn =
							                        make_uniq<FunctionExpression>("repeat", std::move(rargs));
							                    l.WriteElement(fn);
						                    });
					                    }),
					                    Contains("constants or types"));
					// Bound default_expression containing oversized nested ARRAY type (INTEGER[50000][50000]) rejected
					// by ValidateDefaultExpressions post-bind type walk.
					REQUIRE_THROWS_AS(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> inner_args;
						    inner_args.push_back(make_uniq<TypeExpression>(QualifiedName("INTEGER"),
						                                                   vector<unique_ptr<ParsedExpression>> {}));
						    inner_args.push_back(ConstantExpression::Integer(50000));
						    auto inner_arr = make_uniq<TypeExpression>(QualifiedName("ARRAY"), std::move(inner_args));
						    vector<unique_ptr<ParsedExpression>> outer_args;
						    outer_args.push_back(std::move(inner_arr));
						    outer_args.push_back(ConstantExpression::Integer(50000));
						    auto outer_arr = make_uniq<TypeExpression>(QualifiedName("ARRAY"), std::move(outer_args));
						    auto cast_null =
						        make_uniq<CastExpression>(std::move(outer_arr), ConstantExpression::Null());
						    vector<unique_ptr<ParsedExpression>> is_null_args;
						    is_null_args.push_back(std::move(cast_null));
						    auto is_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL,
						                                                 std::move(is_null_args));
						    auto case_expr = make_uniq<CaseExpression>();
						    CaseCheck chk;
						    chk.when_expr = std::move(is_null);
						    chk.then_expr = ConstantExpression::Integer(1);
						    case_expr->CaseChecksMutable().push_back(std::move(chk));
						    case_expr->ElseMutable() = ConstantExpression::Integer(2);
						    case_expr->Serialize(e);
					    }),
					    SerializationException);

					// Pre-bind rejection of wire scalar OOM/CPU bombs: length(repeat('a', 2e9)),
					// constant_or_null(CAST(NULL AS INTEGER[1000][1000]), 1), array_value amplification,
					// non-CONSTANT VARCHAR collation parameter, and malformed CASE/BETWEEN/COMPARISON/OPERATOR nodes.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    vector<unique_ptr<ParsedExpression>> rargs;
						                    rargs.push_back(ConstantExpression::String("a"));
						                    rargs.push_back(ConstantExpression::Integer(2000000000));
						                    vector<unique_ptr<ParsedExpression>> largs;
						                    largs.push_back(make_uniq<FunctionExpression>("repeat", std::move(rargs)));
						                    auto fn = make_uniq<FunctionExpression>("length", std::move(largs));
						                    fn->Serialize(e);
					                    }),
					                    Contains("disallowed wire function"));
					REQUIRE_THROWS_AS(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> inner_args;
						    inner_args.push_back(make_uniq<TypeExpression>(QualifiedName("INTEGER"),
						                                                   vector<unique_ptr<ParsedExpression>> {}));
						    inner_args.push_back(ConstantExpression::Integer(1000));
						    auto inner_arr = make_uniq<TypeExpression>(QualifiedName("ARRAY"), std::move(inner_args));
						    vector<unique_ptr<ParsedExpression>> outer_args;
						    outer_args.push_back(std::move(inner_arr));
						    outer_args.push_back(ConstantExpression::Integer(1000));
						    auto outer_arr = make_uniq<TypeExpression>(QualifiedName("ARRAY"), std::move(outer_args));
						    vector<unique_ptr<ParsedExpression>> fn_args;
						    fn_args.push_back(
						        make_uniq<CastExpression>(std::move(outer_arr), ConstantExpression::Null()));
						    fn_args.push_back(ConstantExpression::Integer(1));
						    auto fn = make_uniq<FunctionExpression>("constant_or_null", std::move(fn_args));
						    fn->Serialize(e);
					    }),
					    SerializationException);
					REQUIRE_THROWS_AS(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> arr_args;
						    arr_args.push_back(make_uniq<TypeExpression>(QualifiedName("HUGEINT"),
						                                                 vector<unique_ptr<ParsedExpression>> {}));
						    arr_args.push_back(ConstantExpression::Integer(500));
						    auto arr_ty = make_uniq<TypeExpression>(QualifiedName("ARRAY"), std::move(arr_args));
						    vector<unique_ptr<ParsedExpression>> av_args;
						    av_args.push_back(make_uniq<CastExpression>(std::move(arr_ty), ConstantExpression::Null()));
						    for (idx_t k = 0; k < 500; k++) {
							    av_args.push_back(ConstantExpression::Null());
						    }
						    auto av = make_uniq<FunctionExpression>("array_value", std::move(av_args));
						    av->Serialize(e);
					    }),
					    SerializationException);
					REQUIRE_THROWS_WITH(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> vargs;
						    auto bad_coll = make_uniq<TypeExpression>(QualifiedName("INTEGER"),
						                                              vector<unique_ptr<ParsedExpression>> {});
						    bad_coll->SetAlias(Identifier("collation"));
						    vargs.push_back(std::move(bad_coll));
						    auto vty = make_uniq<TypeExpression>(QualifiedName("VARCHAR"), std::move(vargs));
						    auto cast = make_uniq<CastExpression>(std::move(vty), ConstantExpression::Null());
						    cast->Serialize(e);
					    }),
					    Contains("collation"));
					// Malformed CASE (empty checks), OPERATOR (0-child IS_NULL / unsupported ARRAY_SLICE), COMPARISON.
					REQUIRE_THROWS_AS(decode_default_expr([](Serializer &e) {
						                  e.WriteProperty(100, "class", ExpressionClass::CASE);
						                  e.WriteProperty(101, "type", ExpressionType::CASE_EXPR);
						                  e.WriteList(200, "case_checks", 0, [](Serializer::List &, idx_t) {});
					                  }),
					                  SerializationException);
					REQUIRE_THROWS_AS(decode_default_expr([](Serializer &e) {
						                  e.WriteProperty(100, "class", ExpressionClass::OPERATOR);
						                  e.WriteProperty(101, "type", ExpressionType::OPERATOR_IS_NULL);
						                  e.WriteList(200, "children", 0, [](Serializer::List &, idx_t) {});
					                  }),
					                  SerializationException);
					REQUIRE_THROWS_AS(decode_default_expr([](Serializer &e) {
						                  e.WriteProperty(100, "class", ExpressionClass::OPERATOR);
						                  e.WriteProperty(101, "type", ExpressionType::ARRAY_SLICE);
						                  e.WriteList(200, "children", 1, [](Serializer::List &l, idx_t) {
							                  unique_ptr<ParsedExpression> c = ConstantExpression::Integer(1);
							                  l.WriteElement(c);
						                  });
					                  }),
					                  SerializationException);
					REQUIRE_THROWS_AS(decode_default_expr([](Serializer &e) {
						                  e.WriteProperty(100, "class", ExpressionClass::COMPARISON);
						                  e.WriteProperty(101, "type", ExpressionType::VALUE_CONSTANT);
						                  unique_ptr<ParsedExpression> c1 = ConstantExpression::Integer(1);
						                  unique_ptr<ParsedExpression> c2 = ConstantExpression::Integer(2);
						                  e.WriteProperty(200, "left", c1);
						                  e.WriteProperty(201, "right", c2);
					                  }),
					                  SerializationException);

					// RowBatch::ChooseCreditStepRows paces aliased FLAT VARCHAR (via AuxiliaryDataSetHolder and
					// Vector::Slice), FLAT LIST, multi-column CONSTANT, STRUCT-of-constants, wide SEQUENCE_VECTOR,
					// and FSST_VECTORs cleanly without false CREDIT_EXCEEDED bursts.
					{
						// (a) Aliased FLAT VARCHAR via StringVector::AddHeapReference (exact execute_case.cpp pattern:
						//     AuxiliaryDataSetHolder reports 0 allocation bytes) and Vector::Slice (0 alloc bytes).
						Vector src_str(LogicalType::VARCHAR, 1);
						const string wide(10000, 'A');
						auto added = StringVector::AddString(src_str, wide);
						DataChunk alias_str;
						alias_str.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR});
						StringVector::AddHeapReference(alias_str.data[0], src_str);
						auto *sdata = FlatVector::GetDataMutable<string_t>(alias_str.data[0]);
						for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
							sdata[r] = added;
						}
						alias_str.SetChildCardinality(STANDARD_VECTOR_SIZE);
						REQUIRE(alias_str.data[0].GetAllocationSize() <=
						        sizeof(string_t) * STANDARD_VECTOR_SIZE +
						            ValidityMask::ValidityMaskSize(STANDARD_VECTOR_SIZE));
						const idx_t str_step = RowBatch::ChooseCreditStepRows(alias_str, 0, 1024ULL * 1024ULL);
						REQUIRE(str_step > 0);
						REQUIRE(str_step <= 128);

						// Vector::Slice(0, STANDARD_VECTOR_SIZE) attaches VectorBufferHolder (0 allocation bytes).
						DataChunk sliced_str;
						sliced_str.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR});
						sliced_str.data[0].Slice(alias_str.data[0], 0, STANDARD_VECTOR_SIZE);
						sliced_str.SetChildCardinality(STANDARD_VECTOR_SIZE);
						const idx_t sliced_step = RowBatch::ChooseCreditStepRows(sliced_str, 0, 1024ULL * 1024ULL);
						REQUIRE(sliced_step > 0);
						REQUIRE(sliced_step <= 128);

						// (b) Aliased FLAT LIST (2048 rows sharing one 2000-element INT slice).
						DataChunk alias_list;
						alias_list.Initialize(Allocator::DefaultAllocator(), {LogicalType::LIST(LogicalType::INTEGER)});
						ListVector::Reserve(alias_list.data[0], 2000);
						ListVector::SetListSize(alias_list.data[0], 2000);
						auto *child_ints =
						    FlatVector::GetDataMutable<int32_t>(ListVector::GetChildMutable(alias_list.data[0]));
						for (idx_t k = 0; k < 2000; k++) {
							child_ints[k] = static_cast<int32_t>(k);
						}
						auto *ldata = FlatVector::GetDataMutable<list_entry_t>(alias_list.data[0]);
						for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
							ldata[r] = {0, 2000};
						}
						alias_list.SetChildCardinality(STANDARD_VECTOR_SIZE);
						const idx_t list_step = RowBatch::ChooseCreditStepRows(alias_list, 0, 1024ULL * 1024ULL);
						REQUIRE(list_step > 0);
						REQUIRE(list_step <= 160);

						// (c) Multi-column CONSTANT_VECTOR chunk (300 HUGEINT columns, 2048 rows).
						vector<LogicalType> many_cols(300, LogicalType::HUGEINT);
						DataChunk const_wide;
						const_wide.Initialize(Allocator::DefaultAllocator(), many_cols, 1);
						for (idx_t c = 0; c < many_cols.size(); c++) {
							const_wide.data[c].SetVectorType(VectorType::CONSTANT_VECTOR);
							ConstantVector::GetData<hugeint_t>(const_wide.data[c])[0] = hugeint_t(42);
						}
						const_wide.SetChildCardinality(STANDARD_VECTOR_SIZE);
						const idx_t const_step = RowBatch::ChooseCreditStepRows(const_wide, 0, 1024ULL * 1024ULL);
						REQUIRE(const_step > 0);
						REQUIRE(const_step <= 256);

						// (c2) FLAT STRUCT with 400 CONSTANT_VECTOR HUGEINT children (13.1 MiB materialized).
						child_list_t<LogicalType> struct_children;
						struct_children.reserve(400);
						for (idx_t f = 0; f < 400; f++) {
							struct_children.emplace_back("f" + std::to_string(f), LogicalType::HUGEINT);
						}
						DataChunk struct_const;
						struct_const.Initialize(Allocator::DefaultAllocator(),
						                        {LogicalType::STRUCT(std::move(struct_children))},
						                        STANDARD_VECTOR_SIZE);
						for (auto &entry : StructVector::GetEntries(struct_const.data[0])) {
							entry.SetVectorType(VectorType::CONSTANT_VECTOR);
							ConstantVector::GetData<hugeint_t>(entry)[0] = hugeint_t(7);
						}
						struct_const.SetChildCardinality(STANDARD_VECTOR_SIZE);
						const idx_t struct_step = RowBatch::ChooseCreditStepRows(struct_const, 0, 1024ULL * 1024ULL);
						REQUIRE(struct_step > 0);
						REQUIRE(struct_step <= 200);

						// (c3) Wide SEQUENCE_VECTOR schema (500 BIGINT sequence columns, 8.19 MiB materialized).
						vector<LogicalType> seq_cols(500, LogicalType::BIGINT);
						DataChunk seq_wide;
						seq_wide.Initialize(Allocator::DefaultAllocator(), seq_cols, 1);
						for (idx_t c = 0; c < seq_cols.size(); c++) {
							seq_wide.data[c].Sequence(0, 1, STANDARD_VECTOR_SIZE);
						}
						seq_wide.SetChildCardinality(STANDARD_VECTOR_SIZE);
						const idx_t seq_step = RowBatch::ChooseCreditStepRows(seq_wide, 0, 1024ULL * 1024ULL);
						REQUIRE(seq_step > 0);
						REQUIRE(seq_step <= 300);

						// (d) FSST_VECTOR credit pacing (uses 8x compressed expansion upper bound + NULL row handling).
						{
							DataChunk fsst_chunk;
							fsst_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARCHAR});
							buffer_ptr<void> dummy_decoder;
							FSSTVector::Create(fsst_chunk.data[0], dummy_decoder, 16384, STANDARD_VECTOR_SIZE);
							const string comp(1500, 'z');
							auto stored = FSSTVector::AddCompressedString(fsst_chunk.data[0], comp.data(), comp.size());
							auto *fdata = FSSTVector::GetCompressedData(fsst_chunk.data[0]);
							auto &fval = FSSTVector::Validity(fsst_chunk.data[0]);
							fval.SetInvalid(0);
							for (idx_t r = 1; r < STANDARD_VECTOR_SIZE; r++) {
								fdata[r] = stored;
							}
							FSSTVector::SetCount(fsst_chunk.data[0], STANDARD_VECTOR_SIZE);
							fsst_chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
							const idx_t fsst_step = RowBatch::ChooseCreditStepRows(fsst_chunk, 0, 1024ULL * 1024ULL);
							REQUIRE(fsst_step > 0);
							REQUIRE(fsst_step <= 100);
						}

						// (d2) RowBatch::Append tracks logical expanded bytes across aliased VARCHAR strings so
						//      multiple appends never accumulate > RowBatch::MAX_BYTES before flushing.
						{
							DuckDB rb_db(nullptr);
							Connection rb_con(rb_db);
							auto rb_res = rb_con.Query(
							    "SELECT i::BIGINT AS k, CASE WHEN i > 0 THEN repeat('A', 10000) ELSE '' END AS s "
							    "FROM range(0, 2048) t(i)");
							REQUIRE(!rb_res->HasError());
							auto rb_chunk = rb_res->Fetch();
							REQUIRE(rb_chunk);
							REQUIRE(rb_chunk->size() == 2048);

							const auto rb_types = rb_chunk->GetTypes();
							RowBatch batch(Allocator::DefaultAllocator(), rb_types);
							idx_t flushed_batches = 0;
							idx_t flushed_rows = 0;
							idx_t max_batch_rows = 0;
							auto on_flush = [&](unique_ptr<DataChunk> &out) {
								flushed_batches++;
								flushed_rows += out->size();
								max_batch_rows = MaxValue(max_batch_rows, out->size());
								auto encoded =
								    ChunkCodec::Encode(0, *out, /*compressed=*/false, Allocator::DefaultAllocator());
								REQUIRE(encoded.size() == 1);
								REQUIRE(encoded[0]->GetPosition() <= RowBatch::MAX_BYTES + 65536ULL);
								out->Reset();
							};
							// Warm up rows_sent above 256 so batch->size() >= rows_sent cannot mask logical_bytes.
							for (idx_t pass = 0; pass < 2; pass++) {
								batch.Append(*rb_chunk, *FlatVector::IncrementalSelectionVector(), rb_chunk->size(),
								             on_flush);
							}
							// Appending a 700 KiB row onto a partially-filled batch flushes the existing batch first so
							// the combined chunk never exceeds RowBatch::MAX_BYTES.
							auto wide_res = rb_con.Query("SELECT 99999::BIGINT AS k, repeat('W', 700000) AS s");
							REQUIRE(!wide_res->HasError());
							auto wide_chunk = wide_res->Fetch();
							REQUIRE(wide_chunk);
							REQUIRE(wide_chunk->size() == 1);
							batch.Append(*wide_chunk, *FlatVector::IncrementalSelectionVector(), 1, on_flush);
							batch.Flush(on_flush);
							REQUIRE(flushed_rows == 4097);
							REQUIRE(flushed_batches >= 39);
							REQUIRE(max_batch_rows <= 110);

							// (d3) Zero-copy ColumnDataCollection::Scan produces FLAT_VECTOR VARCHAR strings whose
							//      heap blocks are pinned externally in the scan state (aux is empty and
							//      GetAllocationSize() == sizeof(string_t) * count). ChooseCreditStepRows and
							//      RowBatch::Append must still detect the 10 KiB string lengths and pace batches.
							ColumnDataCollection zc_col(Allocator::DefaultAllocator(), rb_types);
							zc_col.Append(*rb_chunk);
							ColumnDataScanState zc_scan;
							zc_col.InitializeScan(zc_scan);
							DataChunk zc_chunk;
							zc_col.InitializeScanChunk(Allocator::DefaultAllocator(), zc_chunk);
							REQUIRE(zc_col.Scan(zc_scan, zc_chunk));
							REQUIRE(zc_chunk.size() == 2048);
							const idx_t zc_step = RowBatch::ChooseCreditStepRows(zc_chunk, 0, RowBatch::MAX_BYTES);
							REQUIRE(zc_step > 0);
							REQUIRE(zc_step <= 110);
							idx_t zc_flushes = 0;
							idx_t zc_rows = 0;
							idx_t zc_max_rows = 0;
							auto on_zc_flush = [&](unique_ptr<DataChunk> &out) {
								zc_flushes++;
								zc_rows += out->size();
								zc_max_rows = MaxValue(zc_max_rows, out->size());
								auto encoded =
								    ChunkCodec::Encode(0, *out, /*compressed=*/false, Allocator::DefaultAllocator());
								REQUIRE(encoded.size() == 1);
								REQUIRE(encoded[0]->GetPosition() <= RowBatch::MAX_BYTES + 65536ULL);
								out->Reset();
							};
							RowBatch zc_batch(Allocator::DefaultAllocator(), rb_types);
							zc_batch.Append(zc_chunk, *FlatVector::IncrementalSelectionVector(), zc_chunk.size(),
							                on_zc_flush);
							zc_batch.Flush(on_zc_flush);
							REQUIRE(zc_rows == 2048);
							REQUIRE(zc_flushes >= 19);
							REQUIRE(zc_max_rows <= 110);
						}

						// (e) End-to-end distributed CASE aliased-string query where `s` actually crosses the exchange
						//     (ORDER BY k without collapsing outer aggregate) under 1 MiB credit succeeds cleanly.
						TestCluster credit_cluster(2, 1);
						TestDirectory credit_dir;
						auto &cc = credit_cluster.Coordinator();
						const string cp1 = credit_dir.Path("case1.parquet");
						const string cp2 = credit_dir.Path("case2.parquet");
						Run(cc,
						    "COPY (SELECT i::BIGINT AS k FROM range(0, 2048) t(i)) TO '" + cp1 + "' (FORMAT PARQUET)");
						Run(cc, "COPY (SELECT i::BIGINT AS k FROM range(2048, 4096) t(i)) TO '" + cp2 +
						            "' (FORMAT PARQUET)");
						Run(cc, "SET duckskein_execution = 'force'");
						Run(cc, "SET duckskein_exchange_credit_bytes = 1048576");
						Run(cc, "SET duckskein_exchange_compression = 'none'");
						auto cres = Run(cc, "SELECT k, CASE WHEN k > 0 THEN repeat('A', 10000) ELSE '' END AS s "
						                    "FROM read_parquet(['" +
						                        cp1 + "', '" + cp2 + "']) ORDER BY k");
						idx_t total_rows = 0;
						idx_t total_len = 0;
						while (auto chunk = cres->Fetch()) {
							for (idx_t r = 0; r < chunk->size(); r++) {
								REQUIRE(chunk->GetValue(0, r).GetValue<int64_t>() == static_cast<int64_t>(total_rows));
								total_len += StringValue::Get(chunk->GetValue(1, r)).size();
								total_rows++;
							}
						}
						REQUIRE(total_rows == 4096);
						REQUIRE(total_len == 40950000);
					}

					// Non-ORDER modifier & non-empty ORDER BY list in FUNCTION order_bys rejected.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::FUNCTION);
						                    e.WriteProperty(200, "function_name", Identifier("abs"));
						                    auto mod = make_uniq<RawExpr>(RawExpr {[](Serializer &m) {
							                    m.WriteProperty(100, "type", ResultModifierType::LIMIT_MODIFIER);
						                    }});
						                    e.WriteProperty(204, "order_bys", mod);
					                    }),
					                    Contains("non-ORDER BY"));
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::FUNCTION);
						                    e.WriteProperty(200, "function_name", Identifier("abs"));
						                    auto mod = make_uniq<RawExpr>(RawExpr {[](Serializer &m) {
							                    m.WriteProperty(100, "type", ResultModifierType::ORDER_MODIFIER);
							                    m.WriteList(200, "orders", 1, [](Serializer::List &l, idx_t) {
								                    l.WriteObject([](Serializer &) {});
							                    });
						                    }});
						                    e.WriteProperty(204, "order_bys", mod);
					                    }),
					                    Contains("ORDER BY entries"));

					// Invalid UTF-8 COLLATE rejected; valid COLLATE and legacy FUNCTION children accepted.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::COLLATE);
						                    e.WriteProperty(101, "type", ExpressionType::COLLATE);
						                    unique_ptr<ParsedExpression> c = ConstantExpression::String("a");
						                    e.WriteProperty(200, "child", c);
						                    e.WriteProperty(201, "collation", string("\xFF\xFE", 2));
					                    }),
					                    Contains("UTF-8"));
					REQUIRE(decode_default_expr([](Serializer &e) {
						        auto col_expr = make_uniq<CollateExpression>("NOCASE", ConstantExpression::String("a"));
						        col_expr->Serialize(e);
					        }) != nullptr);
					// Arbitrary non-allowlisted scalar functions (like lower) are folded on the Coordinator and
					// rejected on the wire; allowlisted constructors (like list_value) decode cleanly.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::FUNCTION);
						                    e.WriteProperty(200, "function_name", Identifier("lower"));
						                    e.WriteList(202, "children", 1, [](Serializer::List &l, idx_t) {
							                    unique_ptr<ParsedExpression> c = ConstantExpression::String("ABC");
							                    l.WriteElement(c);
						                    });
					                    }),
					                    Contains("disallowed wire function"));
					REQUIRE(decode_default_expr([](Serializer &e) {
						        e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						        e.WriteProperty(101, "type", ExpressionType::FUNCTION);
						        e.WriteProperty(200, "function_name", Identifier("list_value"));
						        e.WriteList(202, "children", 1, [](Serializer::List &l, idx_t) {
							        unique_ptr<ParsedExpression> c = ConstantExpression::String("ABC");
							        l.WriteElement(c);
						        });
					        }) != nullptr);

					// Exceeding DefaultExprBudget (1024 nodes) rejected cleanly.
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::OPERATOR);
						                    e.WriteProperty(101, "type", ExpressionType::OPERATOR_COALESCE);
						                    e.WriteList(200, "children", 1030, [](Serializer::List &l, idx_t) {
							                    unique_ptr<ParsedExpression> c = ConstantExpression::Integer(1);
							                    l.WriteElement(c);
						                    });
					                    }),
					                    Contains("maximum node count"));

					// R9-1a: st_setcrs requires a literal CONSTANT 2nd argument on the wire (blocks pre-validation
					// EvaluateScalar OOM via COALESCE broadcast inside CRS argument).
					REQUIRE_THROWS_WITH(decode_default_expr([](Serializer &e) {
						                    e.WriteProperty(100, "class", ExpressionClass::FUNCTION);
						                    e.WriteProperty(101, "type", ExpressionType::FUNCTION);
						                    e.WriteProperty(200, "function_name", Identifier("st_setcrs"));
						                    e.WriteList(202, "children", 2, [](Serializer::List &l, idx_t idx) {
							                    unique_ptr<ParsedExpression> arg;
							                    if (idx == 0) {
								                    arg = make_uniq<CastExpression>(
								                        make_uniq<TypeExpression>(
								                            QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "GEOMETRY"},
								                            vector<unique_ptr<ParsedExpression>> {}),
								                        ConstantExpression::Null());
							                    } else {
								                    vector<unique_ptr<ParsedExpression>> coalesced;
								                    coalesced.push_back(ConstantExpression::String("EPSG:4326"));
								                    coalesced.push_back(ConstantExpression::Null());
								                    arg = make_uniq<OperatorExpression>(
								                        ExpressionType::OPERATOR_COALESCE, std::move(coalesced));
							                    }
							                    l.WriteElement(arg);
						                    });
					                    }),
					                    Contains("disallowed wire function"));

					// R9-1b: Empty STRUCT() inside wide ARRAY and LIST inside wide ARRAY charge container overhead
					// before ConstantBinder::Bind can allocate.
					REQUIRE_THROWS_WITH(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> fields;
						    for (idx_t fi = 0; fi < 64; fi++) {
							    auto empty_st =
							        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "STRUCT"},
							                                  vector<unique_ptr<ParsedExpression>> {});
							    empty_st->SetAlias(Identifier("f" + to_string(fi)));
							    fields.push_back(std::move(empty_st));
						    }
						    auto outer_st = make_uniq<TypeExpression>(
						        QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "STRUCT"}, std::move(fields));
						    vector<unique_ptr<ParsedExpression>> arr_args;
						    arr_args.push_back(std::move(outer_st));
						    arr_args.push_back(ConstantExpression::Integer(1024));
						    auto arr_t = make_uniq<TypeExpression>(
						        QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "ARRAY"}, std::move(arr_args));
						    auto cast = make_uniq<CastExpression>(std::move(arr_t), ConstantExpression::Null());
						    cast->Serialize(e);
					    }),
					    Contains("vector allocation exceeds limit"));
					REQUIRE_THROWS_WITH(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> list_args;
						    list_args.push_back(
						        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "BOOLEAN"},
						                                  vector<unique_ptr<ParsedExpression>> {}));
						    auto list_t = make_uniq<TypeExpression>(
						        QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "LIST"}, std::move(list_args));
						    vector<unique_ptr<ParsedExpression>> arr_args;
						    arr_args.push_back(std::move(list_t));
						    arr_args.push_back(ConstantExpression::Integer(4096));
						    auto arr_t = make_uniq<TypeExpression>(
						        QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "ARRAY"}, std::move(arr_args));
						    auto cast = make_uniq<CastExpression>(std::move(arr_t), ConstantExpression::Null());
						    cast->Serialize(e);
					    }),
					    Contains("vector allocation exceeds limit"));

					// R9-1c: COALESCE type-promotion broadcast (HUGEINT[500] x 10 NULLs) exceeds cumulative 64 MiB
					// bound-tree budget inside validate_bound_tree.
					REQUIRE_THROWS_WITH(
					    decode_default_expr([](Serializer &e) {
						    vector<unique_ptr<ParsedExpression>> args;
						    vector<unique_ptr<ParsedExpression>> arr_args;
						    arr_args.push_back(
						        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "HUGEINT"},
						                                  vector<unique_ptr<ParsedExpression>> {}));
						    arr_args.push_back(ConstantExpression::Integer(500));
						    args.push_back(make_uniq<CastExpression>(
						        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "ARRAY"},
						                                  std::move(arr_args)),
						        ConstantExpression::Null()));
						    for (idx_t ni = 0; ni < 10; ni++) {
							    args.push_back(ConstantExpression::Null());
						    }
						    auto coal =
						        make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(args));
						    vector<unique_ptr<ParsedExpression>> is_null_args;
						    is_null_args.push_back(std::move(coal));
						    auto is_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL,
						                                                 std::move(is_null_args));
						    is_null->Serialize(e);
					    }),
					    Contains("broadcast allocation exceeds limit"));

					// Cover ValidateParsedTypeExpression & TryExtractPositiveArraySize branches thoroughly (scalar
					// sizes, VARIANT, parameterized FLOAT, MAP, UNION, ENUM, UBIGINT/HUGEINT/invalid ARRAY sizes,
					// non-system qualified type, nesting depth, malformed LIST/MAP/STRUCT/ENUM children).
					auto make_type_expr = [](const string &name, vector<unique_ptr<ParsedExpression>> children = {},
					                         const string &schema = INVALID_SCHEMA) {
						return make_uniq<TypeExpression>(
						    QualifiedName {INVALID_CATALOG, Identifier(schema), Identifier(name)}, std::move(children));
					};
					auto check_cast_type = [&](unique_ptr<TypeExpression> type_expr, const string &err_substr) {
						auto fn = [&](Serializer &e) {
							auto cast = make_uniq<CastExpression>(std::move(type_expr), ConstantExpression::Null());
							cast->Serialize(e);
						};
						if (err_substr.empty()) {
							REQUIRE(decode_default_expr(fn) != nullptr);
						} else {
							REQUIRE_THROWS_WITH(decode_default_expr(fn), Contains(err_substr));
						}
					};
					check_cast_type(make_type_expr("BOOLEAN"), "");
					check_cast_type(make_type_expr("SMALLINT"), "");
					check_cast_type(make_type_expr("BIGINT"), "");
					check_cast_type(make_type_expr("VARIANT"), "");
					{
						vector<unique_ptr<ParsedExpression>> fp;
						fp.push_back(ConstantExpression::Integer(53));
						check_cast_type(make_type_expr("FLOAT", std::move(fp)), "");
					}
					{
						vector<unique_ptr<ParsedExpression>> mp;
						mp.push_back(make_type_expr("INTEGER"));
						mp.push_back(make_type_expr("VARCHAR"));
						check_cast_type(make_type_expr("MAP", std::move(mp)), "");
					}
					{
						vector<unique_ptr<ParsedExpression>> up;
						auto f0 = make_type_expr("INTEGER");
						f0->SetAlias(Identifier("a"));
						auto f1 = make_type_expr("VARCHAR");
						f1->SetAlias(Identifier("b"));
						up.push_back(std::move(f0));
						up.push_back(std::move(f1));
						check_cast_type(make_type_expr("UNION", std::move(up)), "");
					}
					{
						vector<unique_ptr<ParsedExpression>> ep;
						ep.push_back(ConstantExpression::String("a"));
						ep.push_back(ConstantExpression::String("b"));
						check_cast_type(make_type_expr("ENUM", std::move(ep)), "");
					}
					{
						vector<unique_ptr<ParsedExpression>> ap;
						ap.push_back(make_type_expr("INTEGER"));
						ap.push_back(ConstantExpression::Number("2"));
						check_cast_type(make_type_expr("ARRAY", std::move(ap)), "");
					}
					check_cast_type(make_type_expr("INTEGER", {}, "user_schema"), "non-system type");
					{
						auto deep = make_type_expr("INTEGER");
						for (idx_t d = 0; d < 70; d++) {
							vector<unique_ptr<ParsedExpression>> ch;
							ch.push_back(std::move(deep));
							deep = make_type_expr("LIST", std::move(ch));
						}
						check_cast_type(std::move(deep), "maximum nesting depth");
					}
					{
						vector<unique_ptr<ParsedExpression>> bad_ch;
						bad_ch.push_back(
						    make_uniq<FunctionExpression>("list_value", vector<unique_ptr<ParsedExpression>> {}));
						check_cast_type(make_type_expr("LIST", std::move(bad_ch)), "constants or types");
					}
					{
						vector<unique_ptr<ParsedExpression>> a1;
						a1.push_back(make_type_expr("INTEGER"));
						check_cast_type(make_type_expr("ARRAY", std::move(a1)), "ARRAY type requires");
						vector<unique_ptr<ParsedExpression>> bad_sizes;
						bad_sizes.push_back(ConstantExpression::Null());
						bad_sizes.push_back(ConstantExpression::String("bad"));
						bad_sizes.push_back(ConstantExpression::Integer(0));
						bad_sizes.push_back(ConstantExpression::Integer(-5));
						bad_sizes.push_back(
						    ConstantExpression::Integer(static_cast<int64_t>(ArrayType::MAX_ARRAY_SIZE + 1)));
						bad_sizes.push_back(ConstantExpression::Number("18446744073709551615"));
						bad_sizes.push_back(ConstantExpression::Number("1.5"));
						for (auto &bad_sz : bad_sizes) {
							vector<unique_ptr<ParsedExpression>> ap;
							ap.push_back(make_type_expr("INTEGER"));
							ap.push_back(std::move(bad_sz));
							check_cast_type(make_type_expr("ARRAY", std::move(ap)), "ARRAY size is invalid");
						}
					}
					{
						check_cast_type(make_type_expr("LIST"), "LIST type requires");
						vector<unique_ptr<ParsedExpression>> m1;
						m1.push_back(make_type_expr("INTEGER"));
						check_cast_type(make_type_expr("MAP", std::move(m1)), "MAP type requires");
						vector<unique_ptr<ParsedExpression>> mp;
						mp.push_back(make_type_expr("INTEGER"));
						mp.push_back(make_type_expr("INTEGER"));
						vector<unique_ptr<ParsedExpression>> am;
						am.push_back(make_type_expr("MAP", std::move(mp)));
						am.push_back(ConstantExpression::Integer(4096));
						check_cast_type(make_type_expr("ARRAY", std::move(am)), "vector allocation exceeds limit");
					}
					{
						vector<unique_ptr<ParsedExpression>> bad_st;
						bad_st.push_back(ConstantExpression::Integer(1));
						check_cast_type(make_type_expr("STRUCT", std::move(bad_st)), "field must be a type");
						vector<unique_ptr<ParsedExpression>> big_u;
						for (idx_t ui = 0; ui < UnionType::MAX_UNION_MEMBERS + 1; ui++) {
							auto f = make_type_expr("INTEGER");
							f->SetAlias(Identifier("u" + to_string(ui)));
							big_u.push_back(std::move(f));
						}
						check_cast_type(make_type_expr("UNION", std::move(big_u)), "field count limit");
						check_cast_type(make_type_expr("ENUM"), "ENUM value count");
						vector<unique_ptr<ParsedExpression>> bad_en;
						bad_en.push_back(make_type_expr("INTEGER"));
						check_cast_type(make_type_expr("ENUM", std::move(bad_en)), "ENUM members must be constants");
					}
				});
			}

			// Cover RowBatch::ChooseCreditStepRows on SHREDDED_VECTOR, empty FLAT LIST, and constant/nested ARRAYs.
			{
				DataChunk empty_list_chunk;
				empty_list_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::LIST(LogicalType::INTEGER)},
				                            8);
				empty_list_chunk.SetChildCardinality(8);
				auto *le = FlatVector::GetDataMutable<list_entry_t>(empty_list_chunk.data[0]);
				for (idx_t i = 0; i < 8; i++) {
					le[i] = list_entry_t(0, 0);
				}
				REQUIRE(RowBatch::ChooseCreditStepRows(empty_list_chunk, 0, RowBatch::MAX_BYTES) == 8);

				DataChunk arr_chunk;
				arr_chunk.Initialize(Allocator::DefaultAllocator(),
				                     {LogicalType::ARRAY(LogicalType::INTEGER, 4),
				                      LogicalType::ARRAY(LogicalType::STRUCT({{"x", LogicalType::INTEGER}}), 2)},
				                     8);
				arr_chunk.SetChildCardinality(8);
				REQUIRE(RowBatch::ChooseCreditStepRows(arr_chunk, 0, RowBatch::MAX_BYTES) == 8);

				DataChunk shred_chunk;
				shred_chunk.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARIANT()}, 4);
				shred_chunk.SetChildCardinality(4);
				const auto shred_struct_t =
				    LogicalType::STRUCT({{"unshredded", VariantShredding::GetUnshreddedType()},
				                         {"shredded", LogicalType::STRUCT({{"typed_value", LogicalType::INTEGER}})}});
				Vector shred_data(shred_struct_t, 4);
				shred_chunk.data[0].Shred(shred_data, 4);
				REQUIRE(RowBatch::ChooseCreditStepRows(shred_chunk, 0, RowBatch::MAX_BYTES) == 4);
			}

			// R9-2a & R9-2b: Cumulative expression intermediate-chunk budget blocks multi-GiB COALESCE/CAST bombs in
			// BOTH DecodeWindowExpression (128 MiB) and DecodePlan (512 MiB).
			{
				DuckDB db(nullptr);
				Connection con(db);
				string win_bomb;
				string stage_bomb;
				con.context->RunFunctionInTransaction([&]() {
					const auto big_arr = LogicalType::ARRAY(LogicalType::HUGEINT, 1000);
					auto make_coalesce_bomb = [&](idx_t n_children) {
						auto coal = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_COALESCE, big_arr);
						for (idx_t i = 0; i < n_children; i++) {
							coal->GetChildrenMutable().push_back(BoundCastExpression::AddCastToType(
							    *con.context, make_uniq<BoundConstantExpression>(Value(LogicalType::SQLNULL)),
							    big_arr));
						}
						auto is_null =
						    make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NULL, LogicalType::BOOLEAN);
						is_null->GetChildrenMutable().push_back(std::move(coal));
						return is_null;
					};
					// Window expression bomb: 4 x 64 MiB casts = 256 MiB > 128 MiB window expression cap.
					win_bomb = EncodeWindowExpression(*con.context, *make_coalesce_bomb(4));

					// Stage plan bomb: PhysicalProjection with 12 x 64 MiB casts = 768 MiB > 512 MiB stage cap.
					PhysicalPlan plan(Allocator::Get(*con.context));
					auto &dummy = plan.Make<PhysicalDummyScan>(vector<LogicalType> {LogicalType::INTEGER}, 1);
					vector<unique_ptr<Expression>> select_list;
					select_list.push_back(make_coalesce_bomb(12));
					auto &proj = plan.Make<PhysicalProjection>(vector<LogicalType> {LogicalType::BOOLEAN},
					                                           std::move(select_list), 1);
					proj.children.push_back(dummy);
					stage_bomb = EncodePlan(*con.context, proj);
				});
				REQUIRE_THROWS_WITH(DecodeWindowExpression(*con.context, win_bomb, {LogicalType::INTEGER}),
				                    Contains("ARRAY allocation exceeds limit"));
				con.context->RunFunctionInTransaction([&]() {
					PhysicalPlan restored(Allocator::Get(*con.context));
					REQUIRE_THROWS_WITH(DecodePlan(*con.context, stage_bomb, restored),
					                    Contains("ARRAY allocation exceeds limit"));
				});
			}

			// R9-3: RowBatch::GetCapacity does not clamp wide fixed/ARRAY schemas up to 128 rows, preventing both
			// multi-MiB empty-batch pre-allocation and false CREDIT_EXCEEDED under tight credit windows.
			{
				const auto wide_arr = LogicalType::ARRAY(LogicalType::HUGEINT, 4096); // 64 KiB/row
				const vector<LogicalType> wide_types {wide_arr};
				RowBatch wide_batch(Allocator::DefaultAllocator(), wide_types);
				DataChunk src;
				src.Initialize(Allocator::DefaultAllocator(), wide_types, 16);
				src.SetChildCardinality(16);
				auto sel = SelectionVector::Incremental(16);
				vector<idx_t> flushed_sizes;
				wide_batch.Append(src, sel, 16, [&](unique_ptr<DataChunk> &rows) {
					flushed_sizes.push_back(rows->size());
					rows->Reset();
				});
				wide_batch.Flush([&](unique_ptr<DataChunk> &rows) {
					flushed_sizes.push_back(rows->size());
					rows->Reset();
				});
				REQUIRE(flushed_sizes.size() >= 4);
				for (const auto sz : flushed_sizes) {
					REQUIRE(sz <= 4);
				}

				TestCluster cluster(3, 2);
				TestDirectory dir;
				auto &coord = cluster.Coordinator();
				const auto f0 = dir.Path("wide0.parquet");
				const auto f1 = dir.Path("wide1.parquet");
				Run(coord, "COPY (SELECT i::BIGINT AS id, array_value(1::HUGEINT, 2::HUGEINT) AS a "
				           "FROM range(0, 64) t(i)) TO '" +
				               f0 + "' (FORMAT parquet)");
				Run(coord, "COPY (SELECT i::BIGINT AS id, array_value(3::HUGEINT, 4::HUGEINT) AS a "
				           "FROM range(64, 128) t(i)) TO '" +
				               f1 + "' (FORMAT parquet)");
				Run(coord, "SET duckskein_exchange_compression = 'none'");
				Run(coord, "SET duckskein_exchange_credit_bytes = 2097152");
				Run(coord, "SET duckskein_execution = 'force'");
				// Ship a 64 KiB/row fixed ARRAY across a distributed hash join exchange without CREDIT_EXCEEDED.
				const string wide_sql =
				    "SELECT count(*) || ':' || sum(l.big_arr[1] + r.id) FROM ("
				    "  SELECT id, list_resize([id::HUGEINT], 4096, 1::HUGEINT)::HUGEINT[4096] AS big_arr "
				    "  FROM read_parquet(['" +
				    f0 + "', '" + f1 +
				    "'])"
				    ") l JOIN read_parquet(['" +
				    f0 + "', '" + f1 + "']) r ON l.id = r.id";
				const auto dist = GetText(coord, wide_sql);
				Run(coord, "SET duckskein_execution = 'off'");
				const auto local = GetText(coord, wide_sql);
				REQUIRE(dist == local);
				REQUIRE(dist == "128:16256");
			}

			// R10-1: Pre-bind broadcast budgeting and strict DEFAULT_NULL_HANDLING wire-function argument checks block
			// ConstantBinder -> FunctionBinder::FoldConstantArgument -> TryEvaluateScalar OOM bombs.
			{
				DuckDB db(nullptr);
				Connection con(db);
				EnsureSnapshotScanRegistered(*db.instance);
				con.context->RunFunctionInTransaction([&]() {
					auto decode_default_expr = [&](unique_ptr<ParsedExpression> expr,
					                               const LogicalType &col_type = LogicalType::INTEGER) {
						MemoryStream ms;
						{
							BinarySerializer s(ms);
							s.Begin();
							s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
							MultiFileOptions opts;
							MultiFileColumnDefinition col(Identifier("c"), col_type);
							col.default_expression = std::move(expr);
							opts.schema.push_back(std::move(col));
							s.WriteProperty(101, "file_options", opts);
							s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
							s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
							s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
							s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
							s.WriteProperty(106, "types", vector<LogicalType> {});
							s.WriteProperty(107, "names", vector<Identifier> {});
							s.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
							s.WriteProperty(109, "table_columns", vector<string> {});
							s.WriteProperty(110, "named_parameters", named_argument_map_t {});
							s.WriteProperty(111, "multi_file_scan", true);
							s.End();
						}
						const auto &fn_entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
						    *con.context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
						                                Identifier("duckskein_snapshot_scan")));
						const auto &tf = *fn_entry.functions.GetFunctionByOffset(0);
						BytesReadStream rs(ms.GetData(), ms.GetPosition());
						BinaryDeserializer d(rs);
						WireLimitsGuard limits(d, rs);
						d.Set<ClientContext &>(*con.context);
						BoundTableFunction bound(tf);
						d.Begin();
						auto out = tf.GetDeserializeCallback()(d, bound);
						d.End();
						return out;
					};
					auto make_huge_cast = []() {
						return make_uniq<CastExpression>(LogicalType::ARRAY(LogicalType::HUGEINT, 500),
						                                 ConstantExpression::Null());
					};
					// 1. to_days wrapping a CASE + COALESCE(HUGEINT[500], NULL x 20) broadcast bomb -> rejected.
					{
						vector<unique_ptr<ParsedExpression>> coal_ch;
						coal_ch.push_back(make_huge_cast());
						for (idx_t i = 0; i < 20; i++) {
							coal_ch.push_back(ConstantExpression::Null());
						}
						auto coal =
						    make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(coal_ch));
						auto is_null = make_uniq<OperatorExpression>(ExpressionType::OPERATOR_IS_NULL, std::move(coal));
						auto c = make_uniq<CaseExpression>();
						c->CaseChecksMutable().push_back({std::move(is_null), ConstantExpression::Integer(1)});
						c->ElseMutable() = ConstantExpression::Integer(2);
						vector<unique_ptr<ParsedExpression>> fn_args;
						fn_args.push_back(std::move(c));
						REQUIRE_THROWS_AS(
						    decode_default_expr(make_uniq<FunctionExpression>("to_days", std::move(fn_args)),
						                        LogicalType::INTERVAL),
						    SerializationException);
					}
					// 2. st_setcrs arg 0 with non-constant CASE expression -> rejected.
					{
						auto c = make_uniq<CaseExpression>();
						c->CaseChecksMutable().push_back(
						    {ConstantExpression::Boolean(true),
						     make_uniq<CastExpression>(LogicalType::GEOMETRY(), ConstantExpression::Null())});
						c->ElseMutable() =
						    make_uniq<CastExpression>(LogicalType::GEOMETRY(), ConstantExpression::Null());
						vector<unique_ptr<ParsedExpression>> args;
						args.push_back(std::move(c));
						args.push_back(ConstantExpression::String("EPSG:4326"));
						REQUIRE_THROWS_WITH(
						    decode_default_expr(make_uniq<FunctionExpression>("st_setcrs", std::move(args)),
						                        LogicalType::GEOMETRY()),
						    Contains("disallowed wire function"));
					}
					// 3. add / st_geomfromwkb / map_from_entries with disallowed arg shapes -> rejected.
					{
						auto c = make_uniq<CaseExpression>();
						c->CaseChecksMutable().push_back(
						    {ConstantExpression::Boolean(true), ConstantExpression::Integer(1)});
						c->ElseMutable() = ConstantExpression::Integer(2);
						vector<unique_ptr<ParsedExpression>> add_args;
						add_args.push_back(std::move(c));
						add_args.push_back(ConstantExpression::Integer(1));
						REQUIRE_THROWS_WITH(
						    decode_default_expr(make_uniq<FunctionExpression>("add", std::move(add_args))),
						    Contains("disallowed wire function"));
						vector<unique_ptr<ParsedExpression>> wkb_args;
						wkb_args.push_back(
						    make_uniq<FunctionExpression>("list_value", vector<unique_ptr<ParsedExpression>> {}));
						REQUIRE_THROWS_WITH(
						    decode_default_expr(make_uniq<FunctionExpression>("st_geomfromwkb", std::move(wkb_args)),
						                        LogicalType::GEOMETRY()),
						    Contains("disallowed wire function"));
						vector<unique_ptr<ParsedExpression>> mfe_args;
						mfe_args.push_back(
						    make_uniq<FunctionExpression>("list_value", vector<unique_ptr<ParsedExpression>> {}));
						REQUIRE_THROWS_WITH(
						    decode_default_expr(make_uniq<FunctionExpression>("map_from_entries", std::move(mfe_args)),
						                        LogicalType::MAP(LogicalType::INTEGER, LogicalType::INTEGER)),
						    Contains("disallowed wire function"));
					}
					// 4. Direct broadcast bombs in list_value, CASE, and COALESCE -> rejected before Bind.
					{
						vector<unique_ptr<ParsedExpression>> lv_args;
						lv_args.push_back(make_huge_cast());
						lv_args.push_back(ConstantExpression::Null());
						lv_args.push_back(ConstantExpression::Null());
						REQUIRE_THROWS_WITH(
						    decode_default_expr(make_uniq<FunctionExpression>("list_value", std::move(lv_args)),
						                        LogicalType::LIST(LogicalType::ARRAY(LogicalType::HUGEINT, 500))),
						    Contains("broadcast allocation exceeds limit"));

						auto c = make_uniq<CaseExpression>();
						c->CaseChecksMutable().push_back({ConstantExpression::Boolean(true), make_huge_cast()});
						c->CaseChecksMutable().push_back(
						    {ConstantExpression::Boolean(false), ConstantExpression::Null()});
						c->ElseMutable() = ConstantExpression::Null();
						REQUIRE_THROWS_WITH(
						    decode_default_expr(std::move(c), LogicalType::ARRAY(LogicalType::HUGEINT, 500)),
						    Contains("broadcast allocation exceeds limit"));

						vector<unique_ptr<ParsedExpression>> coal_ch;
						coal_ch.push_back(make_huge_cast());
						coal_ch.push_back(ConstantExpression::Null());
						coal_ch.push_back(ConstantExpression::Null());
						REQUIRE_THROWS_WITH(
						    decode_default_expr(
						        make_uniq<OperatorExpression>(ExpressionType::OPERATOR_COALESCE, std::move(coal_ch)),
						        LogicalType::ARRAY(LogicalType::HUGEINT, 500)),
						    Contains("broadcast allocation exceeds limit"));
					}
					// 5. Legitimate ConstantExpression::FromValue shapes (INTERVAL, MAP, STRUCT, TUPLE, UNION,
					// COLLATE, GEOMETRY w/ CRS) still decode cleanly.
					{
						REQUIRE(decode_default_expr(ConstantExpression::FromValue(Value::INTERVAL(1, 2, 3)),
						                            LogicalType::INTERVAL) != nullptr);
						REQUIRE(decode_default_expr(
						            ConstantExpression::FromValue(Value::MAP(LogicalType::INTEGER, LogicalType::VARCHAR,
						                                                     {Value::INTEGER(1)}, {Value("a")})),
						            LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR)) != nullptr);
						REQUIRE(decode_default_expr(
						            ConstantExpression::FromValue(Value::STRUCT({{"a", Value::INTEGER(1)}})),
						            LogicalType::STRUCT({{"a", LogicalType::INTEGER}})) != nullptr);
						REQUIRE(decode_default_expr(ConstantExpression::FromValue(Value::UNION(
						                                {{"i", LogicalType::INTEGER}}, 0, Value::INTEGER(7))),
						                            LogicalType::UNION({{"i", LogicalType::INTEGER}})) != nullptr);
						REQUIRE(decode_default_expr(
						            make_uniq<CollateExpression>("NOCASE", ConstantExpression::String("abc")),
						            LogicalType::VARCHAR_COLLATION("NOCASE")) != nullptr);
						auto geom_crs = LogicalType::GEOMETRY(CoordinateReferenceSystem("EPSG:4326"));
						REQUIRE(decode_default_expr(ConstantExpression::FromValue(Value(geom_crs)), geom_crs) !=
						        nullptr);
						vector<unique_ptr<ParsedExpression>> arr_ctor_ch;
						arr_ctor_ch.push_back(ConstantExpression::Integer(1));
						arr_ctor_ch.push_back(ConstantExpression::Integer(2));
						REQUIRE(decode_default_expr(make_uniq<OperatorExpression>(ExpressionType::ARRAY_CONSTRUCTOR,
						                                                          std::move(arr_ctor_ch)),
						                            LogicalType::LIST(LogicalType::INTEGER)) != nullptr);
					}
				});
			}

			// R10-2: Non-snapshot multi-file PhysicalTableScan (read_parquet) validates wire default_expressions in
			// columns, reader_bind.schema, file_options.schema, file_options.bound_schema, and nested children:
			// forged non-allowlisted functions (repeat) fail closed while legitimate schema default_value passes.
			{
				TestDirectory dir;
				const auto pq = dir.Path("r10_non_snapshot_default.parquet");
				DuckDB db(nullptr);
				Connection con(db);
				Run(con, "COPY (SELECT 1::INT AS a) TO '" + pq + "' (FORMAT parquet)");
				auto build_scan = [&](const string &sql) {
					Parser parser(*con.context);
					parser.ParseQuery(sql);
					Planner planner(*con.context);
					planner.CreatePlan(std::move(parser.statements[0]));
					Optimizer optimizer(*planner.binder, *con.context);
					auto logical = optimizer.Optimize(std::move(planner.plan));
					PhysicalPlanGenerator generator(*con.context);
					return generator.Plan(std::move(logical));
				};
				auto make_evil_default = []() {
					vector<unique_ptr<ParsedExpression>> args;
					args.push_back(ConstantExpression::String("A"));
					args.push_back(ConstantExpression::Integer(1000000000));
					return make_uniq<FunctionExpression>("repeat", std::move(args));
				};
				con.context->RunFunctionInTransaction([&]() {
					// Legitimate read_parquet(..., schema = map {..., 'default_value': 42}) round-trips cleanly.
					auto ok_plan = build_scan("SELECT a, b FROM read_parquet('" + pq +
					                          "', schema = map {'a': {'name': 'a', 'type': 'INTEGER', "
					                          "'default_value': 0}, 'b': {'name': 'b', 'type': 'INTEGER', "
					                          "'default_value': 42}})");
					const auto ok_bytes = EncodePlan(*con.context, ok_plan->Root());
					PhysicalPlan decoded_ok(Allocator::Get(*con.context));
					REQUIRE_NOTHROW(DecodePlan(*con.context, ok_bytes, decoded_ok));

					// Forged repeat(...) default_expression in any multi-file schema container is rejected.
					auto bad_plan = build_scan("SELECT a FROM read_parquet('" + pq + "')");
					PhysicalOperator *scan = &bad_plan->Root();
					while (scan->type != PhysicalOperatorType::TABLE_SCAN && !scan->children.empty()) {
						scan = &scan->children[0].get();
					}
					REQUIRE(scan->type == PhysicalOperatorType::TABLE_SCAN);
					auto &tscan = scan->Cast<PhysicalTableScan>();
					auto &mf_bind = tscan.bind_data->Cast<MultiFileBindData>();
					auto check_rejected = [&]() {
						const auto bytes = EncodePlan(*con.context, tscan);
						PhysicalPlan decoded(Allocator::Get(*con.context));
						REQUIRE_THROWS_WITH(DecodePlan(*con.context, bytes, decoded),
						                    Contains("unsupported column default_expression"));
					};
					// 1. columns[0].default_expression
					auto saved_col0 = std::move(mf_bind.columns[0].default_expression);
					mf_bind.columns[0].default_expression = make_evil_default();
					check_rejected();
					mf_bind.columns[0].default_expression = std::move(saved_col0);
					// 2. reader_bind.schema[0].default_expression
					mf_bind.reader_bind.schema.emplace_back(Identifier("a"), LogicalType::INTEGER);
					mf_bind.reader_bind.schema[0].default_expression = make_evil_default();
					check_rejected();
					mf_bind.reader_bind.schema.clear();
					// 3. file_options.schema[0].default_expression
					mf_bind.file_options.schema.emplace_back(Identifier("a"), LogicalType::INTEGER);
					mf_bind.file_options.schema[0].default_expression = make_evil_default();
					check_rejected();
					mf_bind.file_options.schema.clear();
					// 4. file_options.bound_schema[0].children[0].default_expression (nested)
					MultiFileColumnDefinition nested_col(Identifier("s"),
					                                     LogicalType::STRUCT({{"x", LogicalType::INTEGER}}));
					nested_col.children.emplace_back(Identifier("x"), LogicalType::INTEGER);
					nested_col.children[0].default_expression = make_evil_default();
					mf_bind.file_options.bound_schema.push_back(std::move(nested_col));
					check_rejected();
					mf_bind.file_options.bound_schema.clear();
					// 5. R12-2: Non-snapshot read_parquet rejects STRUCT_EXTRACT operator + array_value OOM bomb,
					// aggregate function modifiers, and invalid UTF-8 COLLATE collation in default_expression.
					{
						auto x_cast = make_uniq<CastExpression>(
						    LogicalType::STRUCT({{"a", LogicalType::ARRAY(LogicalType::HUGEINT, 500)}}),
						    ConstantExpression::Null());
						auto ext = make_uniq<OperatorExpression>(ExpressionType::STRUCT_EXTRACT, std::move(x_cast),
						                                         ConstantExpression::String("a"));
						vector<unique_ptr<ParsedExpression>> av_args;
						av_args.push_back(std::move(ext));
						for (idx_t ni = 0; ni < 10; ni++) {
							av_args.push_back(ConstantExpression::Null());
						}
						auto av = make_uniq<FunctionExpression>("array_value", std::move(av_args));
						mf_bind.columns[0].default_expression = std::move(av);
						check_rejected();

						auto distinct_fn = make_uniq<FunctionExpression>(
						    "list_value", vector<unique_ptr<ParsedExpression>> {}, nullptr, nullptr, /*distinct=*/true);
						mf_bind.columns[0].default_expression = std::move(distinct_fn);
						check_rejected();

						mf_bind.columns[0].default_expression =
						    make_uniq<CollateExpression>(string("\xff\xfe", 2), ConstantExpression::String("a"));
						check_rejected();

						mf_bind.columns[0].default_expression = std::move(saved_col0);
					}
				});
			}

			// R10-3: RowBatch::GetRowBytes and AccumulateExpandedChunkCheck charge 1 B for empty STRUCT(), so
			// ARRAY(STRUCT(), 100000) gets small batch capacity and row-level credit stepping instead of 2048 rows.
			{
				const auto empty_struct_arr = LogicalType::ARRAY(LogicalType::STRUCT({}), 100000);
				const vector<LogicalType> empty_struct_types {empty_struct_arr};
				RowBatch es_batch(Allocator::DefaultAllocator(), empty_struct_types);
				DataChunk src;
				src.Initialize(Allocator::DefaultAllocator(), empty_struct_types, 8);
				src.SetChildCardinality(8);
				auto &child_struct = ArrayVector::GetChildMutable(src.data[0]);
				FlatVector::SetNull(child_struct, 0, true);
				auto sel = SelectionVector::Incremental(8);
				vector<idx_t> flushed;
				es_batch.Append(src, sel, 8, [&](unique_ptr<DataChunk> &rows) {
					flushed.push_back(rows->size());
					rows->Reset();
				});
				es_batch.Flush([&](unique_ptr<DataChunk> &rows) {
					flushed.push_back(rows->size());
					rows->Reset();
				});
				REQUIRE(flushed.size() >= 2);
				for (const auto sz : flushed) {
					REQUIRE(sz <= 4);
				}
				REQUIRE(RowBatch::ChooseCreditStepRows(src, 0, 150000) == 1);

				// R11-4: NULL outer ARRAY and STRUCT rows still allocate and serialize fixed child slots;
				// EstimateExpandedRowBytes / ChooseCreditStepRows must price them at fixed-slot size (not 1 B).
				for (idx_t r = 0; r < 8; r++) {
					FlatVector::SetNull(src.data[0], r, true);
				}
				REQUIRE(RowBatch::ChooseCreditStepRows(src, 0, 150000) == 1);

				const auto huge_arr = LogicalType::ARRAY(LogicalType::HUGEINT, 8000); // 128 KiB/row
				DataChunk null_arr_chunk;
				null_arr_chunk.Initialize(Allocator::DefaultAllocator(), {huge_arr}, STANDARD_VECTOR_SIZE);
				null_arr_chunk.SetChildCardinality(STANDARD_VECTOR_SIZE);
				for (idx_t r = 0; r < STANDARD_VECTOR_SIZE; r++) {
					FlatVector::SetNull(null_arr_chunk.data[0], r, true);
				}
				REQUIRE(RowBatch::ChooseCreditStepRows(null_arr_chunk, 0, RowBatch::MAX_BYTES) == 8);
				// Also cover CONSTANT_VECTOR NULL and STRUCT/LIST/scalar GetFixedSlotRowBytes paths.
				DataChunk const_null_chunk;
				const_null_chunk.Initialize(
				    Allocator::DefaultAllocator(),
				    {huge_arr,
				     LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::LIST(LogicalType::BIGINT)}})},
				    16);
				const_null_chunk.SetChildCardinality(16);
				const_null_chunk.data[0].SetVectorType(VectorType::CONSTANT_VECTOR);
				ConstantVector::SetNull(const_null_chunk.data[0], true);
				const_null_chunk.data[1].SetVectorType(VectorType::CONSTANT_VECTOR);
				ConstantVector::SetNull(const_null_chunk.data[1], true);
				REQUIRE(RowBatch::ChooseCreditStepRows(const_null_chunk, 0, RowBatch::MAX_BYTES) == 8);
			}

			// R11-1, R11-2 & parser-validator coverage: O(N) array_value defaults, Coordinator-Worker symmetry for
			// non-snapshot read_parquet schema defaults, shadowing user macro immediate abort, and AST edge branches.
			{
				TestCluster cluster(3, 2);
				TestDirectory dir;
				auto &coord = cluster.Coordinator();
				const auto f0 = dir.Path("r11_d0.parquet");
				const auto f1 = dir.Path("r11_d1.parquet");
				Run(coord, "COPY (SELECT i::INT AS a FROM range(0, 16) t(i)) TO '" + f0 + "' (FORMAT parquet)");
				Run(coord, "COPY (SELECT i::INT AS a FROM range(16, 32) t(i)) TO '" + f1 + "' (FORMAT parquet)");

				// R11-1: Legitimate INTEGER[32], FLOAT[32], and 2D INTEGER[5][5] defaults distribute cleanly under
				// duckskein_execution = 'force' (no O(N^2) budget overcharging).
				const auto run_parity_force = [&](const string &sql, const string &expected) {
					Run(coord, "SET duckskein_execution = 'force'");
					const auto dist = GetText(coord, sql);
					Run(coord, "SET duckskein_execution = 'off'");
					REQUIRE(dist == GetText(coord, sql));
					REQUIRE(dist == expected);
				};
				run_parity_force("SELECT count(*), sum(arr32[32]) FROM read_parquet(['" + f0 + "', '" + f1 +
				                     "'], schema = map {"
				                     "'a': {'name': 'a', 'type': 'INTEGER', 'default_value': NULL}, "
				                     "'arr32': {'name': 'arr32', 'type': 'INTEGER[32]', 'default_value': range(1, "
				                     "33)::INTEGER[32]}})",
				                 "32 | 1024");
				run_parity_force("SELECT count(*), sum(CAST(farr[1] AS INT)) FROM read_parquet(['" + f0 + "', '" + f1 +
				                     "'], schema = map {"
				                     "'a': {'name': 'a', 'type': 'INTEGER', 'default_value': NULL}, "
				                     "'farr': {'name': 'farr', 'type': 'FLOAT[32]', 'default_value': "
				                     "list_resize([1.0::FLOAT], 32, 0.0::FLOAT)::FLOAT[32]}})",
				                 "32 | 32");
				run_parity_force("SELECT count(*), sum(arr2d[5][5]) FROM read_parquet(['" + f0 + "', '" + f1 +
				                     "'], schema = map {"
				                     "'a': {'name': 'a', 'type': 'INTEGER', 'default_value': NULL}, "
				                     "'arr2d': {'name': 'arr2d', 'type': 'INTEGER[5][5]', 'default_value': "
				                     "[[1,2,3,4,5],[1,2,3,4,5],[1,2,3,4,5],[1,2,3,4,5],[1,2,3,4,5]]::INTEGER[5][5]}})",
				                 "32 | 160");

				// R11-2: Non-snapshot read_parquet with >1024-element LIST default falls back cleanly to Coordinator
				// under 'on' (and reports an obstacle under 'force' rather than crashing Workers), while user
				// ENUM and aliased scalar types distribute cleanly under 'force'.
				Run(coord, "CREATE TYPE r11_mood AS ENUM ('happy', 'sad')");
				Run(coord, "CREATE TYPE r11_myint AS INTEGER");
				const string big_list_sql =
				    "SELECT count(*), sum(len(b)) FROM read_parquet(['" + f0 + "', '" + f1 +
				    "'], schema = map {'a': {'name': 'a', 'type': 'INTEGER', 'default_value': NULL}, "
				    "'b': {'name': 'b', 'type': 'INTEGER[]', 'default_value': range(1025)}})";
				const string user_type_sql =
				    "SELECT count(*), min(m::VARCHAR) FROM read_parquet(['" + f0 + "', '" + f1 +
				    "'], schema = map {'a': {'name': 'a', 'type': 'INTEGER', 'default_value': NULL}, "
				    "'m': {'name': 'm', 'type': 'r11_mood', 'default_value': 'happy'}})";
				const string aliased_type_sql =
				    "SELECT count(*), sum(CAST(v AS INTEGER)) FROM read_parquet(['" + f0 + "', '" + f1 +
				    "'], schema = map {'a': {'name': 'a', 'type': 'INTEGER', 'default_value': NULL}, "
				    "'v': {'name': 'v', 'type': 'r11_myint', 'default_value': 42::r11_myint}})";
				Run(coord, "SET duckskein_execution = 'on'");
				REQUIRE(GetText(coord, big_list_sql) == "32 | 32800");
				REQUIRE(GetText(coord, user_type_sql) == "32 | happy");
				REQUIRE(GetText(coord, aliased_type_sql) == "32 | 1344");
				Run(coord, "SET duckskein_execution = 'force'");
				REQUIRE(coord.Query(big_list_sql)->HasError());
				REQUIRE(GetText(coord, user_type_sql) == "32 | happy");
				REQUIRE(GetText(coord, aliased_type_sql) == "32 | 1344");
				Run(coord, "SET duckskein_execution = 'on'");
			}

			// Direct unit coverage for ValidateParsedDefaultExpression / ValidateParsedTypeExpression edge branches
			// and shadowing local macro immediate abort.
			{
				DuckDB db(nullptr);
				Connection con(db);
				EnsureSnapshotScanRegistered(*db.instance);
				Run(con, "CREATE MACRO add(x, y) AS x + y");
				con.context->RunFunctionInTransaction([&]() {
					const auto &fn_entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
					    *con.context, QualifiedName(Identifier::SystemCatalog(), Identifier::DefaultSchema(),
					                                Identifier("duckskein_snapshot_scan")));
					const auto &tf = *fn_entry.functions.GetFunctionByOffset(0);
					auto decode_snap_default = [&](unique_ptr<ParsedExpression> expr,
					                               const LogicalType &col_type = LogicalType::INTEGER) {
						MemoryStream ms;
						{
							BinarySerializer s(ms);
							s.Begin();
							s.WriteList(100, "entries", 0, [](Serializer::List &, idx_t) {});
							MultiFileOptions opts;
							MultiFileColumnDefinition col(Identifier("c"), col_type);
							col.default_expression = std::move(expr);
							opts.schema.push_back(std::move(col));
							s.WriteProperty(101, "file_options", opts);
							s.WriteProperty(102, "reader_bind", MultiFileReaderBindData());
							s.WriteList(103, "schema", 0, [](Serializer::List &, idx_t) {});
							s.WriteProperty(104, "mapping", MultiFileColumnMappingMode::BY_NAME);
							s.WriteList(105, "columns", 0, [](Serializer::List &, idx_t) {});
							s.WriteProperty(106, "types", vector<LogicalType> {});
							s.WriteProperty(107, "names", vector<Identifier> {});
							s.WriteProperty(108, "virtual_columns", virtual_column_map_t {});
							s.WriteProperty(109, "table_columns", vector<string> {});
							s.WriteProperty(110, "named_parameters", named_argument_map_t {});
							s.WriteProperty(111, "multi_file_scan", true);
							s.End();
						}
						BytesReadStream rs(ms.GetData(), ms.GetPosition());
						BinaryDeserializer d(rs);
						WireLimitsGuard limits(d, rs);
						d.Set<ClientContext &>(*con.context);
						BoundTableFunction bound(tf);
						d.Begin();
						auto out = tf.GetDeserializeCallback()(d, bound);
						d.End();
						return out;
					};
					auto make_huge_cast = []() {
						return make_uniq<CastExpression>(LogicalType::ARRAY(LogicalType::HUGEINT, 500),
						                                 ConstantExpression::Null());
					};
					// Valid st_setcrs(st_geomfromwkb(CAST(HEX AS BLOB)), 'EPSG:4326') & add(1, 2) & NULL VARCHAR[23]
					// COLLATE NOCASE.
					{
						vector<unique_ptr<ParsedExpression>> wkb_args;
						wkb_args.push_back(make_uniq<CastExpression>(
						    LogicalType::BLOB, ConstantExpression::Hex("0101000000000000000000F03F0000000000000040")));
						vector<unique_ptr<ParsedExpression>> crs_args;
						crs_args.push_back(make_uniq<FunctionExpression>(
						    QualifiedName("system", "main", "st_geomfromwkb"), std::move(wkb_args)));
						crs_args.push_back(ConstantExpression::String("EPSG:4326"));
						auto geom_crs = LogicalType::GEOMETRY(CoordinateReferenceSystem("EPSG:4326"));
						REQUIRE(
						    decode_snap_default(make_uniq<FunctionExpression>(
						                            QualifiedName("system", "main", "st_setcrs"), std::move(crs_args)),
						                        geom_crs) != nullptr);
						vector<unique_ptr<ParsedExpression>> add_args;
						add_args.push_back(ConstantExpression::Integer(1));
						add_args.push_back(ConstantExpression::Integer(2));
						REQUIRE(decode_snap_default(make_uniq<FunctionExpression>(
						            QualifiedName("system", "main", "add"), std::move(add_args))) != nullptr);
						// Unqualified add(1, 2) resolves to user MACRO add -> aborted immediately in callback.
						vector<unique_ptr<ParsedExpression>> shadow_args;
						shadow_args.push_back(ConstantExpression::Integer(1));
						shadow_args.push_back(ConstantExpression::Integer(2));
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<FunctionExpression>("add", std::move(shadow_args))),
						    Contains("non-system catalog entry"));
						// NULL VARCHAR[23] COLLATE NOCASE witness expression passes O(N) array_value budgeting.
						const auto vc_arr = LogicalType::ARRAY(LogicalType::VARCHAR_COLLATION("NOCASE"), 23);
						REQUIRE(decode_snap_default(ConstantExpression::FromValue(Value(vc_arr)), vc_arr) != nullptr);
					}
					// Oversized array_value(HUGEINT[500], NULL, NULL) & nested array_value(array_value(1..100), NULL x
					// 99).
					{
						vector<unique_ptr<ParsedExpression>> av1;
						av1.push_back(make_huge_cast());
						av1.push_back(ConstantExpression::Null());
						av1.push_back(ConstantExpression::Null());
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<FunctionExpression>("array_value", std::move(av1)),
						                        LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::HUGEINT, 500), 3)),
						    Contains("broadcast allocation exceeds limit"));
						vector<unique_ptr<ParsedExpression>> av2;
						av2.push_back(make_huge_cast());
						av2.push_back(make_huge_cast());
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<FunctionExpression>("array_value", std::move(av2)),
						                        LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::HUGEINT, 500), 2)),
						    Contains("allocation exceeds limit"));
						vector<unique_ptr<ParsedExpression>> av3;
						av3.push_back(make_uniq<CastExpression>(LogicalType::ARRAY(LogicalType::HUGEINT, 400),
						                                        ConstantExpression::Null()));
						av3.push_back(ConstantExpression::Null());
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<FunctionExpression>("array_value", std::move(av3)),
						                        LogicalType::ARRAY(LogicalType::ARRAY(LogicalType::HUGEINT, 400), 2)),
						    Contains("array_value dimensions exceed limit"));
					}
					// Failing CASE then/else, OPERATOR_NOT, COMPARISON/BETWEEN/CONJUNCTION failing children, and
					// multi-arg function broadcast failure.
					{
						auto bad_then = make_uniq<CaseExpression>();
						bad_then->CaseChecksMutable().push_back(
						    {ConstantExpression::Boolean(true),
						     make_uniq<FunctionExpression>("lower", vector<unique_ptr<ParsedExpression>> {})});
						bad_then->ElseMutable() = ConstantExpression::Integer(1);
						REQUIRE_THROWS_WITH(decode_snap_default(std::move(bad_then)),
						                    Contains("disallowed wire function"));

						auto bad_else = make_uniq<CaseExpression>();
						bad_else->CaseChecksMutable().push_back(
						    {ConstantExpression::Boolean(true), ConstantExpression::Integer(1)});
						bad_else->ElseMutable() =
						    make_uniq<FunctionExpression>("lower", vector<unique_ptr<ParsedExpression>> {});
						REQUIRE_THROWS_WITH(decode_snap_default(std::move(bad_else)),
						                    Contains("disallowed wire function"));

						REQUIRE(decode_snap_default(make_uniq<OperatorExpression>(ExpressionType::OPERATOR_NOT,
						                                                          ConstantExpression::Boolean(false)),
						                            LogicalType::BOOLEAN) != nullptr);

						REQUIRE_THROWS_WITH(
						    decode_snap_default(
						        make_uniq<ComparisonExpression>(
						            ExpressionType::COMPARE_EQUAL,
						            make_uniq<FunctionExpression>("lower", vector<unique_ptr<ParsedExpression>> {}),
						            ConstantExpression::Integer(1)),
						        LogicalType::BOOLEAN),
						    Contains("disallowed wire function"));
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<BetweenExpression>(make_huge_cast(), make_huge_cast(),
						                                                     ConstantExpression::Null()),
						                        LogicalType::BOOLEAN),
						    Contains("broadcast allocation exceeds limit"));
						REQUIRE_THROWS_WITH(
						    decode_snap_default(
						        make_uniq<ConjunctionExpression>(
						            ExpressionType::CONJUNCTION_AND,
						            make_uniq<FunctionExpression>("lower", vector<unique_ptr<ParsedExpression>> {}),
						            ConstantExpression::Boolean(true)),
						        LogicalType::BOOLEAN),
						    Contains("disallowed wire function"));
						vector<unique_ptr<ParsedExpression>> add_big;
						add_big.push_back(make_huge_cast());
						add_big.push_back(make_huge_cast());
						REQUIRE_THROWS_WITH(decode_snap_default(make_uniq<FunctionExpression>(
						                        QualifiedName("system", "main", "add"), std::move(add_big))),
						                    Contains("allocation exceeds limit"));
						// Direct TypeExpression (valid INTEGER and oversized ARRAY) + LIST(INTEGER) +
						// >MAX_WIRE_TYPE_COLUMNS.
						REQUIRE(decode_snap_default(make_uniq<TypeExpression>(
						                                QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "INTEGER"},
						                                vector<unique_ptr<ParsedExpression>> {}),
						                            LogicalType::TYPE()) != nullptr);
						vector<unique_ptr<ParsedExpression>> bad_arr_t;
						bad_arr_t.push_back(
						    make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "HUGEINT"},
						                              vector<unique_ptr<ParsedExpression>> {}));
						bad_arr_t.push_back(ConstantExpression::Integer(5000));
						REQUIRE_THROWS_AS(
						    decode_snap_default(
						        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "ARRAY"},
						                                  std::move(bad_arr_t)),
						        LogicalType::TYPE()),
						    SerializationException);
						vector<unique_ptr<ParsedExpression>> list_ok;
						list_ok.push_back(
						    make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "INTEGER"},
						                              vector<unique_ptr<ParsedExpression>> {}));
						REQUIRE(decode_snap_default(make_uniq<CastExpression>(
						                                make_uniq<TypeExpression>(
						                                    QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "LIST"},
						                                    std::move(list_ok)),
						                                ConstantExpression::Null()),
						                            LogicalType::LIST(LogicalType::INTEGER)) != nullptr);
						vector<unique_ptr<ParsedExpression>> too_many_params;
						for (idx_t pi = 0; pi < MAX_WIRE_TYPE_COLUMNS + 1; pi++) {
							too_many_params.push_back(ConstantExpression::Integer(1));
						}
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<CastExpression>(
						        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "DECIMAL"},
						                                  std::move(too_many_params)),
						        ConstantExpression::Null())),
						    Contains("maximum node count"));
						// VARCHAR collation non-CONSTANT (TYPE child aliased "collation") -> rejected.
						vector<unique_ptr<ParsedExpression>> bad_coll;
						auto coll_t =
						    make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "INTEGER"},
						                              vector<unique_ptr<ParsedExpression>> {});
						coll_t->SetAlias(Identifier("collation"));
						bad_coll.push_back(std::move(coll_t));
						REQUIRE_THROWS_WITH(
						    decode_snap_default(make_uniq<CastExpression>(
						        make_uniq<TypeExpression>(QualifiedName {INVALID_CATALOG, INVALID_SCHEMA, "VARCHAR"},
						                                  std::move(bad_coll)),
						        ConstantExpression::Null())),
						    Contains("collation must be a constant"));
					}
				});
			}

			// R13: SHREDDED_VECTOR intra-row overlay aliasing (CONSTANT/FLAT/nested-cached/non-root) and SQL-NULL
			// SHREDDED_VECTOR MAP key rejection.
			{
				auto write_unshredded_single_blob = [&](Serializer &u, idx_t nrows, bool nested_child_blob,
				                                        bool const_unshredded) {
					if (const_unshredded) {
						u.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
					}
					const idx_t n = const_unshredded ? 1 : nrows;
					u.WriteProperty(100, "has_validity_mask", false);
					// keys=[], children=(empty or 1 child pointing to value 1), values=(1 BLOB or [ARRAY(1), BLOB]).
					u.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
						fl.WriteObject([&](Serializer &f) {
							f.WriteProperty(100, "has_validity_mask", false);
							if (fi == 0) {
								f.WriteProperty<uint64_t>(104, "list_size", 0);
								f.WriteList(105, "entries", n, [](Serializer::List &el, idx_t) {
									el.WriteObject([](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", 0);
									});
								});
								f.WriteObject(106, "child", [](Serializer &lc) {
									lc.WriteProperty(100, "has_validity_mask", false);
									lc.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
									lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
								});
							} else if (fi == 1) {
								const uint64_t clen = nested_child_blob ? 1 : 0;
								f.WriteProperty<uint64_t>(104, "list_size", clen);
								f.WriteList(105, "entries", n, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", clen);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &lc) {
									lc.WriteProperty(100, "has_validity_mask", false);
									lc.WriteList(103, "children", 2, [&](Serializer::List &sl, idx_t si) {
										sl.WriteObject([&](Serializer &sf) {
											if (clen == 0) {
												sf.WriteProperty(100, "has_validity_mask", false);
												sf.WriteProperty(102, "data", &EMPTY_BYTE, 0);
											} else if (si == 0) {
												sf.WriteProperty(100, "has_validity_mask", true);
												const uint64_t nm = 0;
												sf.WriteProperty(101, "validity", const_data_ptr_cast(&nm),
												                 ValidityMask::ValidityMaskSize(1));
												const uint32_t zero = 0;
												sf.WriteProperty(102, "data", const_data_ptr_cast(&zero), sizeof(zero));
											} else {
												sf.WriteProperty(100, "has_validity_mask", false);
												const uint32_t v1 = 1;
												sf.WriteProperty(102, "data", const_data_ptr_cast(&v1), sizeof(v1));
											}
										});
									});
								});
							} else if (fi == 2) {
								const uint64_t vlen = nested_child_blob ? 2 : 1;
								f.WriteProperty<uint64_t>(104, "list_size", vlen);
								f.WriteList(105, "entries", n, [&](Serializer::List &el, idx_t) {
									el.WriteObject([&](Serializer &e) {
										e.WriteProperty<uint64_t>(100, "offset", 0);
										e.WriteProperty<uint64_t>(101, "length", vlen);
									});
								});
								f.WriteObject(106, "child", [&](Serializer &lc) {
									lc.WriteProperty(100, "has_validity_mask", false);
									lc.WriteList(103, "children", 2, [&](Serializer::List &sl, idx_t si) {
										sl.WriteObject([&](Serializer &sf) {
											sf.WriteProperty(100, "has_validity_mask", false);
											if (si == 0) {
												const uint8_t types[2] = {
												    static_cast<uint8_t>(nested_child_blob ? VariantLogicalType::ARRAY
												                                           : VariantLogicalType::BLOB),
												    static_cast<uint8_t>(VariantLogicalType::BLOB)};
												sf.WriteProperty(102, "data", types, vlen);
											} else {
												const uint32_t offs[2] = {0, 2};
												sf.WriteProperty(102, "data", const_data_ptr_cast(offs),
												                 vlen * sizeof(uint32_t));
											}
										});
									});
								});
							} else {
								// Blob: if nested_child_blob: [0x01, 0x00] (ARRAY len=1 start=0) + [0x01, 'A']; else
								// [0x01, 'A'].
								const string row_blob = nested_child_blob ? string("\x01\x00\x01"
								                                                   "A",
								                                                   4)
								                                          : string("\x01"
								                                                   "A",
								                                                   2);
								vector<uint32_t> lens(n, NumericCast<uint32_t>(row_blob.size()));
								string all_blobs;
								for (idx_t i = 0; i < n; i++) {
									all_blobs += row_blob;
								}
								f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(all_blobs.size()));
								f.WriteProperty(108, "length_data", const_data_ptr_cast(lens.data()),
								                lens.size() * sizeof(uint32_t));
								f.WriteProperty(109, "byte_data", const_data_ptr_cast(all_blobs.data()),
								                all_blobs.size());
							}
						});
					});
				};

				const auto elem_shred = LogicalType::STRUCT(
				    {{"typed_value", LogicalType::INTEGER}, {"untyped_value_index", LogicalType::UINTEGER}});
				const auto list_shred = LogicalType::STRUCT({{"typed_value", LogicalType::LIST(elem_shred)}});
				const auto shredded_list_type = LogicalType::STRUCT(
				    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", list_shred}});

				auto build_list_overlay_frame = [&](idx_t nrows, uint64_t list_len, bool child_const,
				                                    bool typed_is_null, uint32_t overlay_val, bool nested_child_blob,
				                                    bool const_unshredded) {
					return EncodeSingleColumnFrame(nrows, [&](Serializer &v) {
						v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						v.WriteProperty(91, "shredded_type", shredded_list_type);
						v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
							sd.WriteProperty(100, "has_validity_mask", false);
							sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
								cl.WriteObject([&](Serializer &c) {
									if (ci == 0) {
										write_unshredded_single_blob(c, nrows, nested_child_blob, const_unshredded);
									} else {
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 1, [&](Serializer::List &ll, idx_t) {
											ll.WriteObject([&](Serializer &lv) {
												lv.WriteProperty(100, "has_validity_mask", false);
												lv.WriteProperty<uint64_t>(104, "list_size", list_len);
												lv.WriteList(105, "entries", nrows, [&](Serializer::List &el, idx_t) {
													el.WriteObject([&](Serializer &e) {
														e.WriteProperty<uint64_t>(100, "offset", 0);
														e.WriteProperty<uint64_t>(101, "length", list_len);
													});
												});
												lv.WriteObject(106, "child", [&](Serializer &ec) {
													const idx_t cn = child_const ? 1 : list_len;
													if (child_const) {
														ec.WriteProperty(90, "vector_type",
														                 VectorType::CONSTANT_VECTOR);
													}
													ec.WriteProperty(100, "has_validity_mask", false);
													ec.WriteList(
													    103, "children", 2, [&](Serializer::List &ef, idx_t fi) {
														    ef.WriteObject([&](Serializer &fld) {
															    if (fi == 0) {
																    if (typed_is_null) {
																	    fld.WriteProperty(100, "has_validity_mask",
																	                      true);
																	    vector<uint64_t> z(ValidityMask::EntryCount(cn),
																	                       0ULL);
																	    fld.WriteProperty(
																	        101, "validity",
																	        const_data_ptr_cast(z.data()),
																	        ValidityMask::ValidityMaskSize(cn));
																    } else {
																	    fld.WriteProperty(100, "has_validity_mask",
																	                      false);
																    }
																    vector<int32_t> ints(cn, 7);
																    fld.WriteProperty(102, "data",
																                      const_data_ptr_cast(ints.data()),
																                      ints.size() * sizeof(int32_t));
															    } else {
																    fld.WriteProperty(100, "has_validity_mask", false);
																    vector<uint32_t> ovs(cn, overlay_val);
																    fld.WriteProperty(102, "data",
																                      const_data_ptr_cast(ovs.data()),
																                      ovs.size() * sizeof(uint32_t));
															    }
														    });
													    });
												});
											});
										});
									}
								});
							});
						});
					});
				};

				// Payload A: CONSTANT_VECTOR list child aliasing overlay=1 across length=4 -> rejected.
				{
					auto frame =
					    build_list_overlay_frame(1, 4, /*child_const=*/true, /*typed_is_null=*/true, 1, false, false);
					DataChunk decoded;
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARIANT()}, decoded),
					    Contains("constant list elements cannot reuse untyped_value_index"));
				}
				// Legitimate: CONSTANT_VECTOR list child with typed_value valid (0 overlays) & length=4 -> passes.
				{
					auto frame =
					    build_list_overlay_frame(1, 4, /*child_const=*/true, /*typed_is_null=*/false, 0, false, false);
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
					                                       {LogicalType::VARIANT()}, decoded));
				}
				// Payload B: FLAT_VECTOR list elements aliasing overlay=1 twice in same row -> rejected.
				{
					auto frame =
					    build_list_overlay_frame(1, 2, /*child_const=*/false, /*typed_is_null=*/true, 1, false, false);
					DataChunk decoded;
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARIANT()}, decoded),
					    Contains("cannot be referenced multiple times in a row"));
				}
				// Legitimate multi-row cache hit: 2 rows sharing the same 1-element list slice with overlay=1 ->
				// passes (exercises list_overlays cache replay across rows).
				{
					auto frame =
					    build_list_overlay_frame(2, 1, /*child_const=*/false, /*typed_is_null=*/true, 1, false, false);
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
					                                       {LogicalType::VARIANT()}, decoded));
				}
				// Non-root child overlay: unshredded has ARRAY([BLOB]) at 0 and BLOB at 1; overlay=2 targets child 1 ->
				// rejected on both FLAT (2 rows exercising dedup copy) and CONSTANT unshredded.
				for (bool const_u : {false, true}) {
					auto frame = build_list_overlay_frame(2, 1, /*child_const=*/false, /*typed_is_null=*/true, 2,
					                                      /*nested_child_blob=*/true, const_u);
					DataChunk decoded;
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARIANT()}, decoded),
					    Contains("cannot reference nested child value"));
				}
				// Nested LIST<LIST<elem>> where two inner entries in the SAME row hit the same cached inner list slice
				// carrying overlay=1 -> rejected via cached overlay replay.
				{
					const auto inner_list_node = LogicalType::STRUCT({{"typed_value", LogicalType::LIST(elem_shred)}});
					const auto outer_list_node =
					    LogicalType::STRUCT({{"typed_value", LogicalType::LIST(inner_list_node)}});
					const auto nested_shred_type = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", outer_list_node}});
					auto frame = EncodeSingleColumnFrame(1, [&](Serializer &v) {
						v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						v.WriteProperty(91, "shredded_type", nested_shred_type);
						v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
							sd.WriteProperty(100, "has_validity_mask", false);
							sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
								cl.WriteObject([&](Serializer &c) {
									if (ci == 0) {
										write_unshredded_single_blob(c, 1, false, true);
									} else {
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 1, [&](Serializer::List &ol, idx_t) {
											ol.WriteObject([&](Serializer &olv) {
												olv.WriteProperty(100, "has_validity_mask", false);
												olv.WriteProperty<uint64_t>(104, "list_size", 2);
												olv.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
													el.WriteObject([](Serializer &e) {
														e.WriteProperty<uint64_t>(100, "offset", 0);
														e.WriteProperty<uint64_t>(101, "length", 2);
													});
												});
												olv.WriteObject(106, "child", [&](Serializer &in_s) {
													in_s.WriteProperty(100, "has_validity_mask", false);
													in_s.WriteList(
													    103, "children", 1, [&](Serializer::List &il, idx_t) {
														    il.WriteObject([&](Serializer &ilv) {
															    // Dictionary-encoded inner LIST so list_memoize=true.
															    ilv.WriteProperty(90, "vector_type",
															                      VectorType::DICTIONARY_VECTOR);
															    const sel_t sel[2] = {0, 0};
															    ilv.WriteProperty(91, "sel_vector",
															                      const_data_ptr_cast(sel),
															                      sizeof(sel));
															    ilv.WriteProperty<idx_t>(92, "dict_count", 1);
															    ilv.WriteProperty(100, "has_validity_mask", false);
															    ilv.WriteProperty<uint64_t>(104, "list_size", 1);
															    ilv.WriteList(
															        105, "entries", 1, [](Serializer::List &el, idx_t) {
																        el.WriteObject([](Serializer &e) {
																	        e.WriteProperty<uint64_t>(100, "offset", 0);
																	        e.WriteProperty<uint64_t>(101, "length", 1);
																        });
															        });
															    ilv.WriteObject(106, "child", [](Serializer &ec) {
																    ec.WriteProperty(100, "has_validity_mask", false);
																    ec.WriteList(
																        103, "children", 2,
																        [](Serializer::List &ef, idx_t fi) {
																	        ef.WriteObject([&](Serializer &fld) {
																		        if (fi == 0) {
																			        fld.WriteProperty(
																			            100, "has_validity_mask", true);
																			        const uint64_t z = 0;
																			        fld.WriteProperty(
																			            101, "validity",
																			            const_data_ptr_cast(&z),
																			            ValidityMask::ValidityMaskSize(
																			                1));
																			        const int32_t zero = 0;
																			        fld.WriteProperty(
																			            102, "data",
																			            const_data_ptr_cast(&zero),
																			            sizeof(zero));
																		        } else {
																			        fld.WriteProperty(
																			            100, "has_validity_mask",
																			            false);
																			        const uint32_t one = 1;
																			        fld.WriteProperty(
																			            102, "data",
																			            const_data_ptr_cast(&one),
																			            sizeof(one));
																		        }
																	        });
																        });
															    });
														    });
													    });
												});
											});
										});
									}
								});
							});
						});
					});
					DataChunk decoded;
					REQUIRE_THROWS_WITH(
					    ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {LogicalType::VARIANT()}, decoded),
					    Contains("cannot be referenced multiple times in a row"));
				}

				// MAP(VARIANT, INTEGER) with SHREDDED_VECTOR key:
				// (a) 1-child wrapper typed_value=NULL -> rejected;
				// (b) 2-child wrapper typed_value=NULL, untyped_value_index=0 -> rejected;
				// (c) 2-child wrapper typed_value=NULL, untyped_value_index=1 (valid BLOB) -> passes;
				// (d) 2-child wrapper typed_value=42 -> passes.
				auto build_map_shredded_key_frame = [&](bool two_child, bool typed_null, uint32_t overlay_val) {
					const auto shred_key_inner =
					    two_child ? LogicalType::STRUCT({{"typed_value", LogicalType::INTEGER},
					                                     {"untyped_value_index", LogicalType::UINTEGER}})
					              : LogicalType::STRUCT({{"typed_value", LogicalType::INTEGER}});
					const auto shred_key_type = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", shred_key_inner}});
					return EncodeSingleColumnFrame(1, [&](Serializer &m) {
						m.WriteProperty(100, "has_validity_mask", false);
						m.WriteProperty<uint64_t>(104, "list_size", 1);
						m.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
							el.WriteObject([](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 1);
							});
						});
						m.WriteObject(106, "child", [&](Serializer &kv) {
							kv.WriteProperty(100, "has_validity_mask", false);
							kv.WriteList(103, "children", 2, [&](Serializer::List &kvl, idx_t kvi) {
								kvl.WriteObject([&](Serializer &col) {
									if (kvi == 0) {
										col.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
										col.WriteProperty(91, "shredded_type", shred_key_type);
										col.WriteObject(92, "shredded_data", [&](Serializer &sd) {
											sd.WriteProperty(100, "has_validity_mask", false);
											sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
												cl.WriteObject([&](Serializer &c) {
													if (ci == 0) {
														write_unshredded_single_blob(c, 1, false, true);
													} else {
														c.WriteProperty(100, "has_validity_mask", false);
														c.WriteList(
														    103, "children", two_child ? 2 : 1,
														    [&](Serializer::List &fl, idx_t fi) {
															    fl.WriteObject([&](Serializer &fld) {
																    if (fi == 0) {
																	    if (typed_null) {
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      true);
																		    const uint64_t z = 0;
																		    fld.WriteProperty(
																		        101, "validity",
																		        const_data_ptr_cast(&z),
																		        ValidityMask::ValidityMaskSize(1));
																	    } else {
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      false);
																	    }
																	    const int32_t v42 = 42;
																	    fld.WriteProperty(102, "data",
																	                      const_data_ptr_cast(&v42),
																	                      sizeof(v42));
																    } else {
																	    fld.WriteProperty(100, "has_validity_mask",
																	                      false);
																	    fld.WriteProperty(
																	        102, "data",
																	        const_data_ptr_cast(&overlay_val),
																	        sizeof(overlay_val));
																    }
															    });
														    });
													}
												});
											});
										});
									} else {
										col.WriteProperty(100, "has_validity_mask", false);
										const int32_t val = 99;
										col.WriteProperty(102, "data", const_data_ptr_cast(&val), sizeof(val));
									}
								});
							});
						});
					});
				};
				const auto map_var_int = LogicalType::MAP(LogicalType::VARIANT(), LogicalType::INTEGER);
				{
					auto f = build_map_shredded_key_frame(/*two_child=*/false, /*typed_null=*/true, 0);
					DataChunk decoded;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(f.GetData(), f.GetPosition(), {map_var_int}, decoded),
					                    Contains("MAP key cannot be NULL"));
				}
				{
					auto f = build_map_shredded_key_frame(/*two_child=*/true, /*typed_null=*/true, 0);
					DataChunk decoded;
					REQUIRE_THROWS_WITH(ChunkCodec::DecodeRows(f.GetData(), f.GetPosition(), {map_var_int}, decoded),
					                    Contains("MAP key cannot be NULL"));
				}
				{
					auto f = build_map_shredded_key_frame(/*two_child=*/true, /*typed_null=*/true, 1);
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(f.GetData(), f.GetPosition(), {map_var_int}, decoded));
				}
				{
					auto f = build_map_shredded_key_frame(/*two_child=*/true, /*typed_null=*/false, 0);
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(f.GetData(), f.GetPosition(), {map_var_int}, decoded));
				}

				// R14: Chunk-wide overlay cache cap (sibling LIST fields > 65536 distinct keys + OBJECT overlay
				// cache) and MAX_VARIANT_DEDUP_ROWS cap on > 65536 distinct LIST(VARIANT) rows.
				{
					// > 65536 distinct rows inside LIST(VARIANT) -> hits seen_flat_rows cap cleanly with bounded
					// memory.
					constexpr idx_t BIG_N = 66000;
					const auto list_var = LogicalType::LIST(LogicalType::VARIANT());
					auto frame = EncodeSingleColumnFrame(1, [&](Serializer &lv) {
						lv.WriteProperty(100, "has_validity_mask", false);
						lv.WriteProperty<uint64_t>(104, "list_size", BIG_N);
						lv.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
							el.WriteObject([](Serializer &e) {
								e.WriteProperty<uint64_t>(100, "offset", 0);
								e.WriteProperty<uint64_t>(101, "length", 0);
							});
						});
						lv.WriteObject(106, "child", [&](Serializer &u) {
							u.WriteProperty(100, "has_validity_mask", false);
							u.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
								fl.WriteObject([&](Serializer &f) {
									if (fi == 0 || fi == 1) {
										f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", 0);
										f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
											el.WriteObject([](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 0);
											});
										});
										f.WriteObject(106, "child", [&](Serializer &lc) {
											lc.WriteProperty(100, "has_validity_mask", false);
											if (fi == 0) {
												lc.WriteProperty<optional_idx>(107, "byte_data_length",
												                               optional_idx(0));
												lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
												lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
											} else {
												lc.WriteList(103, "children", 2, [](Serializer::List &sl, idx_t) {
													sl.WriteObject([](Serializer &sf) {
														sf.WriteProperty(100, "has_validity_mask", false);
														sf.WriteProperty(102, "data", &EMPTY_BYTE, 0);
													});
												});
											}
										});
									} else if (fi == 2) {
										f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
										f.WriteProperty(100, "has_validity_mask", false);
										f.WriteProperty<uint64_t>(104, "list_size", 1);
										f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
											el.WriteObject([](Serializer &e) {
												e.WriteProperty<uint64_t>(100, "offset", 0);
												e.WriteProperty<uint64_t>(101, "length", 1);
											});
										});
										f.WriteObject(106, "child", [](Serializer &lc) {
											lc.WriteProperty(100, "has_validity_mask", false);
											lc.WriteList(103, "children", 2, [](Serializer::List &sl, idx_t si) {
												sl.WriteObject([&](Serializer &sf) {
													sf.WriteProperty(100, "has_validity_mask", false);
													if (si == 0) {
														const uint8_t t =
														    static_cast<uint8_t>(VariantLogicalType::BOOL_TRUE);
														sf.WriteProperty(102, "data", &t, 1);
													} else {
														const uint32_t off = 0;
														sf.WriteProperty(102, "data", const_data_ptr_cast(&off),
														                 sizeof(off));
													}
												});
											});
										});
									} else {
										f.WriteProperty(100, "has_validity_mask", false);
										vector<uint32_t> lens(BIG_N, 4U);
										string blobs(BIG_N * 4, '\0');
										for (idx_t i = 0; i < BIG_N; i++) {
											const uint32_t v = static_cast<uint32_t>(i);
											memcpy(blobs.data() + i * 4, &v, 4);
										}
										f.WriteProperty<optional_idx>(107, "byte_data_length",
										                              optional_idx(blobs.size()));
										f.WriteProperty(108, "length_data", const_data_ptr_cast(lens.data()),
										                lens.size() * sizeof(uint32_t));
										f.WriteProperty(109, "byte_data", const_data_ptr_cast(blobs.data()),
										                blobs.size());
									}
								});
							});
						});
					});
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(), {list_var}, decoded));
				}
				// 36 sibling LIST fields across 2048 distinct-blob rows = 73,728 > MAX_OVERLAY_CACHE_ENTRIES (65,536),
				// exercising TryConsumeOverlayCache exhaustion cleanly without error or OOM.
				{
					constexpr idx_t NROWS = STANDARD_VECTOR_SIZE;
					constexpr idx_t NFIELDS = 36;
					const auto leaf_shred = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::BOOLEAN}, {"untyped_value_index", LogicalType::UINTEGER}});
					const auto flist_type = LogicalType::LIST(leaf_shred);
					child_list_t<LogicalType> sfields;
					for (idx_t fi = 0; fi < NFIELDS; fi++) {
						sfields.emplace_back("f" + std::to_string(fi), flist_type);
					}
					const auto obj_shred = LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT(sfields)}});
					const auto shred_t = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", obj_shred}});
					auto frame = EncodeSingleColumnFrame(NROWS, [&](Serializer &v) {
						v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
						v.WriteProperty(91, "shredded_type", shred_t);
						v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
							sd.WriteProperty(100, "has_validity_mask", false);
							sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
								cl.WriteObject([&](Serializer &c) {
									if (ci == 0) {
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
											fl.WriteObject([&](Serializer &f) {
												if (fi <= 2) {
													f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
													f.WriteProperty(100, "has_validity_mask", false);
													f.WriteProperty<uint64_t>(104, "list_size", 0);
													f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
														el.WriteObject([](Serializer &e) {
															e.WriteProperty<uint64_t>(100, "offset", 0);
															e.WriteProperty<uint64_t>(101, "length", 0);
														});
													});
													f.WriteObject(106, "child", [&](Serializer &lc) {
														lc.WriteProperty(100, "has_validity_mask", false);
														if (fi == 0) {
															lc.WriteProperty<optional_idx>(107, "byte_data_length",
															                               optional_idx(0));
															lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
															lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
														} else {
															lc.WriteList(
															    103, "children", 2, [](Serializer::List &sl, idx_t) {
																    sl.WriteObject([](Serializer &sf) {
																	    sf.WriteProperty(100, "has_validity_mask",
																	                     false);
																	    sf.WriteProperty(102, "data", &EMPTY_BYTE, 0);
																    });
															    });
														}
													});
												} else {
													f.WriteProperty(100, "has_validity_mask", false);
													vector<uint32_t> lens(NROWS, 2U);
													string blobs(NROWS * 2, '\0');
													for (idx_t i = 0; i < NROWS; i++) {
														const uint16_t bv = static_cast<uint16_t>(i);
														memcpy(blobs.data() + i * 2, &bv, 2);
													}
													f.WriteProperty<optional_idx>(107, "byte_data_length",
													                              optional_idx(blobs.size()));
													f.WriteProperty(108, "length_data",
													                const_data_ptr_cast(lens.data()),
													                lens.size() * sizeof(uint32_t));
													f.WriteProperty(109, "byte_data", const_data_ptr_cast(blobs.data()),
													                blobs.size());
												}
											});
										});
									} else {
										c.WriteProperty(100, "has_validity_mask", false);
										c.WriteList(103, "children", 1, [&](Serializer::List &tl, idx_t) {
											tl.WriteObject([&](Serializer &tv) {
												tv.WriteProperty(100, "has_validity_mask", false);
												tv.WriteList(
												    103, "children", NFIELDS, [&](Serializer::List &sfl, idx_t) {
													    sfl.WriteObject([&](Serializer &fv) {
														    fv.WriteProperty(90, "vector_type",
														                     VectorType::CONSTANT_VECTOR);
														    fv.WriteProperty(100, "has_validity_mask", false);
														    fv.WriteProperty<uint64_t>(104, "list_size", 1);
														    fv.WriteList(
														        105, "entries", 1, [](Serializer::List &el, idx_t) {
															        el.WriteObject([](Serializer &e) {
																        e.WriteProperty<uint64_t>(100, "offset", 0);
																        e.WriteProperty<uint64_t>(101, "length", 1);
															        });
														        });
														    fv.WriteObject(106, "child", [](Serializer &ec) {
															    ec.WriteProperty(100, "has_validity_mask", false);
															    ec.WriteList(
															        103, "children", 2,
															        [](Serializer::List &ef, idx_t efi) {
																        ef.WriteObject([&](Serializer &fld) {
																	        fld.WriteProperty(100, "has_validity_mask",
																	                          false);
																	        if (efi == 0) {
																		        const uint8_t b = 1;
																		        fld.WriteProperty(102, "data", &b, 1);
																	        } else {
																		        const uint32_t ov = 0;
																		        fld.WriteProperty(
																		            102, "data",
																		            const_data_ptr_cast(&ov),
																		            sizeof(ov));
																	        }
																        });
															        });
														    });
													    });
												    });
											});
										});
									}
								});
							});
						});
					});
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
					                                       {LogicalType::VARIANT()}, decoded));
				}

				// Round-15 regressions:
				// (a) Alternating 2-row dictionary-encoded SHREDDED_VECTOR must not thrash IsNonRootValue cache.
				{
					DuckDB shred_db(nullptr);
					Connection shred_con(shred_db);
					string arr0 = "[";
					string arr1 = "[";
					for (idx_t i = 0; i < 300; i++) {
						if (i > 0) {
							arr0 += ",";
							arr1 += ",";
						}
						arr0 += (i % 2 == 0) ? "true" : "false";
						arr1 += (i % 2 == 0) ? "false" : "true";
					}
					arr0 += "]";
					arr1 += "]";
					auto res = shred_con.Query("SELECT CASE WHEN i = 0 THEN ({'extra': " + arr0 +
					                           "})::VARIANT ELSE ({'extra': " + arr1 +
					                           "})::VARIANT END AS v FROM range(2) t(i)");
					REQUIRE(!res->HasError());
					auto src_chunk = res->Fetch();
					REQUIRE(src_chunk);
					REQUIRE(src_chunk->size() == 2);
					src_chunk->Flatten();

					// Assemble SHREDDED_VECTOR: unshredded = {'extra': [...]}, shredded = STRUCT(typed_value STRUCT(a
					// INT), untyped_value_index UINTEGER = 1).
					const LogicalType inner_shred =
					    LogicalType::STRUCT({{"typed_value", LogicalType::STRUCT({{"a", LogicalType::INTEGER}})},
					                         {"untyped_value_index", LogicalType::UINTEGER}});
					const LogicalType full_shred = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", inner_shred}});
					Vector shredded_data(full_shred, 2);
					auto &sd_parts = StructVector::GetEntries(shredded_data);
					sd_parts[0].Reinterpret(src_chunk->data[0]);
					auto &shred_entries = StructVector::GetEntries(sd_parts[1]);
					auto &typed_a = StructVector::GetEntries(shred_entries[0])[0];
					FlatVector::GetDataMutable<int32_t>(typed_a)[0] = 1;
					FlatVector::GetDataMutable<int32_t>(typed_a)[1] = 2;
					FlatVector::GetDataMutable<uint32_t>(shred_entries[1])[0] = 1;
					FlatVector::GetDataMutable<uint32_t>(shred_entries[1])[1] = 1;
					FlatVector::SetSize(shredded_data, 2);

					Vector shredded_vec(LogicalType::VARIANT(), 2);
					shredded_vec.Shred(shredded_data, 2);

					DataChunk alternating;
					alternating.Initialize(Allocator::DefaultAllocator(), {LogicalType::VARIANT()}, 2048);
					SelectionVector sel(2048);
					for (idx_t i = 0; i < 2048; i++) {
						sel.set_index(i, i % 2);
					}
					alternating.data[0].Slice(shredded_vec, sel, 2048);
					alternating.SetChildCardinality(2048);

					auto frames =
					    ChunkCodec::Encode(0, alternating, /*compressed=*/true, Allocator::DefaultAllocator());
					REQUIRE(frames.size() == 1);
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frames[0]->GetData(), frames[0]->GetPosition(),
					                                       {LogicalType::VARIANT()}, decoded));
					REQUIRE(decoded.size() == 2048);
				}

				// (b) Cross-column OverlayCacheBudget non-starvation + remaining_entries exhaustion:
				// Column 0 exhausts OverlayCacheBudget::MAX_ENTRIES (65,536) inside a LIST(VARIANT);
				// Column 1 is a 2048-row SHREDDED_VECTOR with a dictionary-encoded 3000-element LIST that
				// must still get a fresh OverlayCacheBudget and decode without false MALFORMED_ROWS.
				{
					const LogicalType elem_shred = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::TINYINT}, {"untyped_value_index", LogicalType::UINTEGER}});
					const LogicalType col_shred_inner =
					    LogicalType::STRUCT({{"typed_value", LogicalType::LIST(elem_shred)}});
					const LogicalType col_shred_full = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", col_shred_inner}});
					constexpr idx_t COL0_LIST_SIZE = 65540;
					constexpr idx_t COL1_ELEMS = 3000;
					constexpr idx_t NROWS = 2048;

					// Build Column 0: LIST(VARIANT) with 65,540 distinct single-element shredded lists.
					// Build Column 1: VARIANT SHREDDED_VECTOR with 1 dictionary-encoded 3000-element list x 2048 rows.
					auto WriteNullUnshreddedConst = [](Serializer &u) {
						u.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
						u.WriteProperty(100, "has_validity_mask", true);
						const data_t null_mask[8] = {0, 0, 0, 0, 0, 0, 0, 0};
						u.WriteProperty(101, "validity", null_mask, sizeof(null_mask));
						u.WriteList(103, "children", 4, [](Serializer::List &fl, idx_t fi) {
							fl.WriteObject([&](Serializer &f) {
								f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
								f.WriteProperty(100, "has_validity_mask", true);
								const data_t nm[8] = {0, 0, 0, 0, 0, 0, 0, 0};
								f.WriteProperty(101, "validity", nm, sizeof(nm));
								if (fi <= 2) {
									f.WriteProperty<uint64_t>(104, "list_size", 0);
									f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
										el.WriteObject([](Serializer &e) {
											e.WriteProperty<uint64_t>(100, "offset", 0);
											e.WriteProperty<uint64_t>(101, "length", 0);
										});
									});
									f.WriteObject(106, "child", [&](Serializer &lc) {
										lc.WriteProperty(100, "has_validity_mask", false);
										if (fi == 0) {
											lc.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
											lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
											lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
										} else {
											lc.WriteList(103, "children", 2, [](Serializer::List &sl, idx_t) {
												sl.WriteObject([](Serializer &sf) {
													sf.WriteProperty(100, "has_validity_mask", false);
													sf.WriteProperty(102, "data", &EMPTY_BYTE, 0);
												});
											});
										}
									});
								} else {
									f.WriteProperty<optional_idx>(107, "byte_data_length", optional_idx(0));
									const uint32_t zero_len = 0;
									f.WriteProperty(108, "length_data", const_data_ptr_cast(&zero_len),
									                sizeof(zero_len));
									f.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
								}
							});
						});
					};

					MemoryStream frame;
					frame.Write<uint32_t>(0);
					frame.Write<uint32_t>(NROWS);
					frame.Write<uint8_t>(ChunkCodec::CODEC_RAW);
					BinarySerializer ser(frame);
					ser.Begin();
					ser.WriteList(100, "columns", 2, [&](Serializer::List &cols, idx_t col_idx) {
						cols.WriteObject([&](Serializer &v) {
							if (col_idx == 0) {
								v.WriteProperty(100, "has_validity_mask", false);
								v.WriteProperty<uint64_t>(104, "list_size", COL0_LIST_SIZE);
								v.WriteList(105, "entries", NROWS, [&](Serializer::List &el, idx_t ri) {
									el.WriteObject([&](Serializer &e) {
										const idx_t off = ri * 32;
										const idx_t len = (ri + 1 == NROWS) ? (COL0_LIST_SIZE - off) : 32;
										e.WriteProperty<uint64_t>(100, "offset", off);
										e.WriteProperty<uint64_t>(101, "length", len);
									});
								});
								v.WriteObject(106, "child", [&](Serializer &vc) {
									vc.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
									vc.WriteProperty(91, "shredded_type", col_shred_full);
									vc.WriteObject(92, "shredded_data", [&](Serializer &sd) {
										sd.WriteProperty(100, "has_validity_mask", false);
										sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
											cl.WriteObject([&](Serializer &c) {
												if (ci == 0) {
													WriteNullUnshreddedConst(c);
												} else {
													c.WriteProperty(100, "has_validity_mask", false);
													c.WriteList(103, "children", 1, [&](Serializer::List &tl, idx_t) {
														tl.WriteObject([&](Serializer &tv) {
															tv.WriteProperty(100, "has_validity_mask", false);
															tv.WriteProperty<uint64_t>(104, "list_size",
															                           COL0_LIST_SIZE);
															tv.WriteList(
															    105, "entries", COL0_LIST_SIZE,
															    [](Serializer::List &el, idx_t ei) {
																    el.WriteObject([&](Serializer &e) {
																	    e.WriteProperty<uint64_t>(100, "offset", ei);
																	    e.WriteProperty<uint64_t>(101, "length", 1);
																    });
															    });
															tv.WriteObject(106, "child", [&](Serializer &lc) {
																lc.WriteProperty(90, "vector_type",
																                 VectorType::CONSTANT_VECTOR);
																lc.WriteProperty(100, "has_validity_mask", false);
																lc.WriteList(
																    103, "children", 2,
																    [](Serializer::List &ef, idx_t efi) {
																	    ef.WriteObject([&](Serializer &fld) {
																		    fld.WriteProperty(
																		        90, "vector_type",
																		        VectorType::CONSTANT_VECTOR);
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      false);
																		    if (efi == 0) {
																			    const uint8_t b = 1;
																			    fld.WriteProperty(102, "data", &b, 1);
																		    } else {
																			    const uint32_t ov = 0;
																			    fld.WriteProperty(
																			        102, "data",
																			        const_data_ptr_cast(&ov),
																			        sizeof(ov));
																		    }
																	    });
																    });
															});
														});
													});
												}
											});
										});
									});
								});
							} else {
								v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
								v.WriteProperty(91, "shredded_type", col_shred_full);
								v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
									sd.WriteProperty(100, "has_validity_mask", false);
									sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
										cl.WriteObject([&](Serializer &c) {
											if (ci == 0) {
												WriteNullUnshreddedConst(c);
											} else {
												c.WriteProperty(100, "has_validity_mask", false);
												c.WriteList(103, "children", 1, [&](Serializer::List &tl, idx_t) {
													tl.WriteObject([&](Serializer &tv) {
														tv.WriteProperty(90, "vector_type",
														                 VectorType::DICTIONARY_VECTOR);
														vector<sel_t> sel_idx(NROWS, 0U);
														tv.WriteProperty(91, "sel_vector",
														                 const_data_ptr_cast(sel_idx.data()),
														                 sel_idx.size() * sizeof(sel_t));
														tv.WriteProperty<idx_t>(92, "dict_count", 1);
														tv.WriteProperty(100, "has_validity_mask", false);
														tv.WriteProperty<uint64_t>(104, "list_size", COL1_ELEMS);
														tv.WriteList(
														    105, "entries", 1, [&](Serializer::List &el, idx_t) {
															    el.WriteObject([&](Serializer &e) {
																    e.WriteProperty<uint64_t>(100, "offset", 0);
																    e.WriteProperty<uint64_t>(101, "length",
																                              COL1_ELEMS);
															    });
														    });
														tv.WriteObject(106, "child", [&](Serializer &lc) {
															lc.WriteProperty(100, "has_validity_mask", false);
															lc.WriteList(
															    103, "children", 2,
															    [&](Serializer::List &ef, idx_t efi) {
																    ef.WriteObject([&](Serializer &fld) {
																	    fld.WriteProperty(100, "has_validity_mask",
																	                      false);
																	    if (efi == 0) {
																		    vector<uint8_t> vals(COL1_ELEMS, 7);
																		    fld.WriteProperty(102, "data", vals.data(),
																		                      vals.size());
																	    } else {
																		    vector<uint32_t> ovs(COL1_ELEMS, 0U);
																		    fld.WriteProperty(
																		        102, "data",
																		        const_data_ptr_cast(ovs.data()),
																		        ovs.size() * sizeof(uint32_t));
																	    }
																    });
															    });
														});
													});
												});
											}
										});
									});
								});
							}
						});
					});
					ser.End();
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(
					    frame.GetData(), frame.GetPosition(),
					    {LogicalType::LIST(LogicalType::VARIANT()), LogicalType::VARIANT()}, decoded));
					REQUIRE(decoded.size() == NROWS);
				}

				// (c) IsNonRootValue multi-entry bitmap cache overflow -> scratch fallback + scratch cache hit,
				//     UsedOverlayBitset dense overflow/memset reset + sparse reset, and nested OverlayRecorder.
				{
					// (c1) 16,386 shredded rows in LIST(VARIANT) with 16,385 distinct unshredded blobs + 1 repeat
					//      of the 16,385th row to exercise non_roots_cache cap, scratch fallback, and scratch hit.
					constexpr idx_t DISTINCT = 16385;
					constexpr idx_t TOTAL = DISTINCT + 1;
					const LogicalType inner_shred = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::TINYINT}, {"untyped_value_index", LogicalType::UINTEGER}});
					const LogicalType full_shred = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", inner_shred}});
					// Each unshredded row has 2 values: [0]=ARRAY(len=1, start=0 -> child 1), [1]=INT16(unique value).
					// Wait: ARRAY child is value 1 (non-root), value 0 is root -> overlay = 1 (val_idx 0) is valid
					// root! Blob layout per row: [0]=1 (len), [1]=0 (children_start), [2..3]=int16 payload (unique per
					// row).
					MemoryStream frame;
					frame.Write<uint32_t>(0);
					frame.Write<uint32_t>(1);
					frame.Write<uint8_t>(ChunkCodec::CODEC_RAW);
					BinarySerializer ser(frame);
					ser.Begin();
					ser.WriteList(100, "columns", 1, [&](Serializer::List &cols, idx_t) {
						cols.WriteObject([&](Serializer &v) {
							v.WriteProperty(100, "has_validity_mask", false);
							v.WriteProperty<uint64_t>(104, "list_size", TOTAL);
							v.WriteList(105, "entries", 1, [&](Serializer::List &el, idx_t) {
								el.WriteObject([&](Serializer &e) {
									e.WriteProperty<uint64_t>(100, "offset", 0);
									e.WriteProperty<uint64_t>(101, "length", TOTAL);
								});
							});
							v.WriteObject(106, "child", [&](Serializer &vc) {
								vc.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
								vc.WriteProperty(91, "shredded_type", full_shred);
								vc.WriteObject(92, "shredded_data", [&](Serializer &sd) {
									sd.WriteProperty(100, "has_validity_mask", false);
									sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
										cl.WriteObject([&](Serializer &c) {
											if (ci == 0) {
												c.WriteProperty(100, "has_validity_mask", false);
												c.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
													fl.WriteObject([&](Serializer &f) {
														if (fi == 0) {
															f.WriteProperty(90, "vector_type",
															                VectorType::CONSTANT_VECTOR);
															f.WriteProperty(100, "has_validity_mask", false);
															f.WriteProperty<uint64_t>(104, "list_size", 0);
															f.WriteList(
															    105, "entries", 1, [](Serializer::List &el, idx_t) {
																    el.WriteObject([](Serializer &e) {
																	    e.WriteProperty<uint64_t>(100, "offset", 0);
																	    e.WriteProperty<uint64_t>(101, "length", 0);
																    });
															    });
															f.WriteObject(106, "child", [](Serializer &lc) {
																lc.WriteProperty(100, "has_validity_mask", false);
																lc.WriteProperty<optional_idx>(107, "byte_data_length",
																                               optional_idx(0));
																lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
																lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
															});
														} else if (fi == 1) {
															f.WriteProperty(90, "vector_type",
															                VectorType::CONSTANT_VECTOR);
															f.WriteProperty(100, "has_validity_mask", false);
															f.WriteProperty<uint64_t>(104, "list_size", 1);
															f.WriteList(
															    105, "entries", 1, [](Serializer::List &el, idx_t) {
																    el.WriteObject([](Serializer &e) {
																	    e.WriteProperty<uint64_t>(100, "offset", 0);
																	    e.WriteProperty<uint64_t>(101, "length", 1);
																    });
															    });
															f.WriteObject(106, "child", [](Serializer &lc) {
																lc.WriteProperty(100, "has_validity_mask", false);
																lc.WriteList(
																    103, "children", 2,
																    [](Serializer::List &sl, idx_t sfi) {
																	    sl.WriteObject([&](Serializer &sf) {
																		    if (sfi == 0) {
																			    sf.WriteProperty(
																			        100, "has_validity_mask", true);
																			    const data_t nm[8] = {0};
																			    sf.WriteProperty(101, "validity", nm,
																			                     sizeof(nm));
																			    const uint32_t k = 0;
																			    sf.WriteProperty(
																			        102, "data",
																			        const_data_ptr_cast(&k), sizeof(k));
																		    } else {
																			    sf.WriteProperty(
																			        100, "has_validity_mask", false);
																			    const uint32_t vi = 1;
																			    sf.WriteProperty(
																			        102, "data",
																			        const_data_ptr_cast(&vi),
																			        sizeof(vi));
																		    }
																	    });
																    });
															});
														} else if (fi == 2) {
															f.WriteProperty(90, "vector_type",
															                VectorType::CONSTANT_VECTOR);
															f.WriteProperty(100, "has_validity_mask", false);
															f.WriteProperty<uint64_t>(104, "list_size", 2);
															f.WriteList(
															    105, "entries", 1, [](Serializer::List &el, idx_t) {
																    el.WriteObject([](Serializer &e) {
																	    e.WriteProperty<uint64_t>(100, "offset", 0);
																	    e.WriteProperty<uint64_t>(101, "length", 2);
																    });
															    });
															f.WriteObject(106, "child", [](Serializer &lc) {
																lc.WriteProperty(100, "has_validity_mask", false);
																lc.WriteList(
																    103, "children", 2,
																    [](Serializer::List &sl, idx_t sfi) {
																	    sl.WriteObject([&](Serializer &sf) {
																		    sf.WriteProperty(100, "has_validity_mask",
																		                     false);
																		    if (sfi == 0) {
																			    const uint8_t tids[2] = {
																			        static_cast<uint8_t>(
																			            VariantLogicalType::ARRAY),
																			        static_cast<uint8_t>(
																			            VariantLogicalType::INT16)};
																			    sf.WriteProperty(102, "data", tids,
																			                     sizeof(tids));
																		    } else {
																			    const uint32_t offs[2] = {0U, 2U};
																			    sf.WriteProperty(
																			        102, "data",
																			        const_data_ptr_cast(offs),
																			        sizeof(offs));
																		    }
																	    });
																    });
															});
														} else {
															f.WriteProperty(100, "has_validity_mask", false);
															vector<uint32_t> lens(TOTAL, 4U);
															string blobs(TOTAL * 4, '\0');
															for (idx_t i = 0; i < TOTAL; i++) {
																const uint16_t id =
																    static_cast<uint16_t>(i < DISTINCT ? i : i - 1);
																blobs[i * 4 + 0] = 1; // ARRAY length = 1
																blobs[i * 4 + 1] = 0; // children_start = 0
																memcpy(blobs.data() + i * 4 + 2, &id, 2);
															}
															f.WriteProperty<optional_idx>(107, "byte_data_length",
															                              optional_idx(blobs.size()));
															f.WriteProperty(108, "length_data",
															                const_data_ptr_cast(lens.data()),
															                lens.size() * sizeof(uint32_t));
															f.WriteProperty(109, "byte_data",
															                const_data_ptr_cast(blobs.data()),
															                blobs.size());
														}
													});
												});
											} else {
												c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
												c.WriteProperty(100, "has_validity_mask", false);
												c.WriteList(103, "children", 2, [](Serializer::List &fl, idx_t fi) {
													fl.WriteObject([&](Serializer &f) {
														f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
														if (fi == 0) {
															f.WriteProperty(100, "has_validity_mask", true);
															const data_t nm[8] = {0};
															f.WriteProperty(101, "validity", nm, sizeof(nm));
															const uint8_t b = 0;
															f.WriteProperty(102, "data", &b, 1);
														} else {
															f.WriteProperty(100, "has_validity_mask", false);
															const uint32_t ov = 1;
															f.WriteProperty(102, "data", const_data_ptr_cast(&ov),
															                sizeof(ov));
														}
													});
												});
											}
										});
									});
								});
							});
						});
					});
					ser.End();
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
					                                       {LogicalType::LIST(LogicalType::VARIANT())}, decoded));
					REQUIRE(decoded.size() == 1);
				}

				// (d) UsedOverlayBitset dense overflow + memset reset + sparse reset, plus nested LIST(LIST)
				//     OverlayRecorder::Append and OverlayRecorder::Record on cache hit.
				{
					constexpr idx_t NVALS = 40;
					const LogicalType leaf_shred = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::TINYINT}, {"untyped_value_index", LogicalType::UINTEGER}});
					const LogicalType inner_list_t = LogicalType::LIST(leaf_shred);
					const LogicalType outer_shred =
					    LogicalType::STRUCT({{"typed_value", LogicalType::LIST(inner_list_t)}});
					const LogicalType full_shred = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", outer_shred}});
					// 2 rows: row 0 has outer list of 2 inner lists (each referencing overlays 1..20 and 21..40 -> 40
					// distinct overlays in 5 bytes, dirty_cap = 1, overflowing UsedOverlayBitset); row 1 reuses inner
					// list 0 (cache hit -> OverlayRecorder::Record + sparse bitset reset after memset reset!).
					MemoryStream frame;
					frame.Write<uint32_t>(0);
					frame.Write<uint32_t>(2);
					frame.Write<uint8_t>(ChunkCodec::CODEC_RAW);
					BinarySerializer ser(frame);
					ser.Begin();
					ser.WriteList(100, "columns", 1, [&](Serializer::List &cols, idx_t) {
						cols.WriteObject([&](Serializer &v) {
							v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
							v.WriteProperty(91, "shredded_type", full_shred);
							v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
								sd.WriteProperty(100, "has_validity_mask", false);
								sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
									cl.WriteObject([&](Serializer &c) {
										if (ci == 0) {
											c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
											c.WriteProperty(100, "has_validity_mask", false);
											c.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
												fl.WriteObject([&](Serializer &f) {
													f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
													f.WriteProperty(100, "has_validity_mask", false);
													if (fi <= 1) {
														f.WriteProperty<uint64_t>(104, "list_size", 0);
														f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
															el.WriteObject([](Serializer &e) {
																e.WriteProperty<uint64_t>(100, "offset", 0);
																e.WriteProperty<uint64_t>(101, "length", 0);
															});
														});
														f.WriteObject(106, "child", [&](Serializer &lc) {
															lc.WriteProperty(100, "has_validity_mask", false);
															if (fi == 0) {
																lc.WriteProperty<optional_idx>(107, "byte_data_length",
																                               optional_idx(0));
																lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
																lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
															} else {
																lc.WriteList(103, "children", 2,
																             [](Serializer::List &sl, idx_t) {
																	             sl.WriteObject([](Serializer &sf) {
																		             sf.WriteProperty(
																		                 100, "has_validity_mask",
																		                 false);
																		             sf.WriteProperty(102, "data",
																		                              &EMPTY_BYTE, 0);
																	             });
																             });
															}
														});
													} else if (fi == 2) {
														f.WriteProperty<uint64_t>(104, "list_size", NVALS);
														f.WriteList(
														    105, "entries", 1, [&](Serializer::List &el, idx_t) {
															    el.WriteObject([&](Serializer &e) {
																    e.WriteProperty<uint64_t>(100, "offset", 0);
																    e.WriteProperty<uint64_t>(101, "length", NVALS);
															    });
														    });
														f.WriteObject(106, "child", [&](Serializer &lc) {
															lc.WriteProperty(100, "has_validity_mask", false);
															lc.WriteList(
															    103, "children", 2,
															    [&](Serializer::List &sl, idx_t sfi) {
																    sl.WriteObject([&](Serializer &sf) {
																	    sf.WriteProperty(100, "has_validity_mask",
																	                     false);
																	    if (sfi == 0) {
																		    vector<uint8_t> tids(
																		        NVALS,
																		        static_cast<uint8_t>(
																		            VariantLogicalType::BOOL_TRUE));
																		    sf.WriteProperty(102, "data", tids.data(),
																		                     tids.size());
																	    } else {
																		    vector<uint32_t> offs(NVALS, 0U);
																		    sf.WriteProperty(
																		        102, "data",
																		        const_data_ptr_cast(offs.data()),
																		        offs.size() * sizeof(uint32_t));
																	    }
																    });
															    });
														});
													} else {
														f.WriteProperty<optional_idx>(107, "byte_data_length",
														                              optional_idx(0));
														const uint32_t zero_len = 0;
														f.WriteProperty(108, "length_data",
														                const_data_ptr_cast(&zero_len),
														                sizeof(zero_len));
														f.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
													}
												});
											});
										} else {
											c.WriteProperty(100, "has_validity_mask", false);
											c.WriteList(103, "children", 1, [&](Serializer::List &tl, idx_t) {
												tl.WriteObject([&](Serializer &outer) {
													outer.WriteProperty(100, "has_validity_mask", false);
													outer.WriteProperty<uint64_t>(104, "list_size", 3);
													outer.WriteList(
													    105, "entries", 2, [](Serializer::List &el, idx_t ri) {
														    el.WriteObject([&](Serializer &e) {
															    if (ri == 0) {
																    e.WriteProperty<uint64_t>(100, "offset", 0);
																    e.WriteProperty<uint64_t>(101, "length", 2);
															    } else {
																    e.WriteProperty<uint64_t>(100, "offset", 2);
																    e.WriteProperty<uint64_t>(101, "length", 1);
															    }
														    });
													    });
													// Inner list uses DICTIONARY_VECTOR so list_memoize=true on both
													// outer and inner lists.
													outer.WriteObject(106, "child", [&](Serializer &inner) {
														inner.WriteProperty(90, "vector_type",
														                    VectorType::DICTIONARY_VECTOR);
														const sel_t sel_idx[3] = {0U, 1U, 0U};
														inner.WriteProperty(91, "sel_vector",
														                    const_data_ptr_cast(sel_idx),
														                    sizeof(sel_idx));
														inner.WriteProperty<idx_t>(92, "dict_count", 2);
														inner.WriteProperty(100, "has_validity_mask", false);
														inner.WriteProperty<uint64_t>(104, "list_size", NVALS);
														inner.WriteList(
														    105, "entries", 2, [](Serializer::List &el, idx_t di) {
															    el.WriteObject([&](Serializer &e) {
																    e.WriteProperty<uint64_t>(100, "offset", di * 20);
																    e.WriteProperty<uint64_t>(101, "length", 20);
															    });
														    });
														inner.WriteObject(106, "child", [&](Serializer &lc) {
															lc.WriteProperty(100, "has_validity_mask", false);
															lc.WriteList(
															    103, "children", 2,
															    [&](Serializer::List &ef, idx_t efi) {
																    ef.WriteObject([&](Serializer &fld) {
																	    if (efi == 0) {
																		    fld.WriteProperty(
																		        90, "vector_type",
																		        VectorType::CONSTANT_VECTOR);
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      true);
																		    const data_t nm[8] = {0};
																		    fld.WriteProperty(101, "validity", nm,
																		                      sizeof(nm));
																		    const uint8_t b = 0;
																		    fld.WriteProperty(102, "data", &b, 1);
																	    } else {
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      false);
																		    vector<uint32_t> ovs(NVALS);
																		    for (idx_t k = 0; k < NVALS; k++) {
																			    ovs[k] = static_cast<uint32_t>(k + 1);
																		    }
																		    fld.WriteProperty(
																		        102, "data",
																		        const_data_ptr_cast(ovs.data()),
																		        ovs.size() * sizeof(uint32_t));
																	    }
																    });
															    });
														});
													});
												});
											});
										}
									});
								});
							});
						});
					});
					ser.End();
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
					                                       {LogicalType::VARIANT()}, decoded));
					REQUIRE(decoded.size() == 2);
				}

				// (e) OverlayRecorder overflow paths (Record overflow, Append overflow, post-overflow early return,
				//     and nested MarkOverflowed propagation) with bounded memory on > MAX_VALUES overlays.
				{
					constexpr idx_t L0 = 150000;
					constexpr idx_t L1 = 112146;
					constexpr idx_t L2 = 1;
					constexpr idx_t NVALS = L0 + L1 + L2;
					const LogicalType leaf_shred = LogicalType::STRUCT(
					    {{"typed_value", LogicalType::TINYINT}, {"untyped_value_index", LogicalType::UINTEGER}});
					const LogicalType inner_list_t = LogicalType::LIST(leaf_shred);
					const LogicalType outer_shred =
					    LogicalType::STRUCT({{"typed_value", LogicalType::LIST(inner_list_t)}});
					const LogicalType full_shred = LogicalType::STRUCT(
					    {{"unshredded", VariantShredding::GetUnshreddedType()}, {"shredded", outer_shred}});
					MemoryStream frame;
					frame.Write<uint32_t>(0);
					frame.Write<uint32_t>(1);
					frame.Write<uint8_t>(ChunkCodec::CODEC_RAW);
					BinarySerializer ser(frame);
					ser.Begin();
					ser.WriteList(100, "columns", 1, [&](Serializer::List &cols, idx_t) {
						cols.WriteObject([&](Serializer &v) {
							v.WriteProperty(90, "vector_type", VectorType::SHREDDED_VECTOR);
							v.WriteProperty(91, "shredded_type", full_shred);
							v.WriteObject(92, "shredded_data", [&](Serializer &sd) {
								sd.WriteProperty(100, "has_validity_mask", false);
								sd.WriteList(103, "children", 2, [&](Serializer::List &cl, idx_t ci) {
									cl.WriteObject([&](Serializer &c) {
										if (ci == 0) {
											c.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
											c.WriteProperty(100, "has_validity_mask", false);
											c.WriteList(103, "children", 4, [&](Serializer::List &fl, idx_t fi) {
												fl.WriteObject([&](Serializer &f) {
													f.WriteProperty(90, "vector_type", VectorType::CONSTANT_VECTOR);
													f.WriteProperty(100, "has_validity_mask", false);
													if (fi <= 1) {
														f.WriteProperty<uint64_t>(104, "list_size", 0);
														f.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
															el.WriteObject([](Serializer &e) {
																e.WriteProperty<uint64_t>(100, "offset", 0);
																e.WriteProperty<uint64_t>(101, "length", 0);
															});
														});
														f.WriteObject(106, "child", [&](Serializer &lc) {
															lc.WriteProperty(100, "has_validity_mask", false);
															if (fi == 0) {
																lc.WriteProperty<optional_idx>(107, "byte_data_length",
																                               optional_idx(0));
																lc.WriteProperty(108, "length_data", &EMPTY_BYTE, 0);
																lc.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
															} else {
																lc.WriteList(103, "children", 2,
																             [](Serializer::List &sl, idx_t) {
																	             sl.WriteObject([](Serializer &sf) {
																		             sf.WriteProperty(
																		                 100, "has_validity_mask",
																		                 false);
																		             sf.WriteProperty(102, "data",
																		                              &EMPTY_BYTE, 0);
																	             });
																             });
															}
														});
													} else if (fi == 2) {
														f.WriteProperty<uint64_t>(104, "list_size", NVALS);
														f.WriteList(
														    105, "entries", 1, [&](Serializer::List &el, idx_t) {
															    el.WriteObject([&](Serializer &e) {
																    e.WriteProperty<uint64_t>(100, "offset", 0);
																    e.WriteProperty<uint64_t>(101, "length", NVALS);
															    });
														    });
														f.WriteObject(106, "child", [](Serializer &lc) {
															lc.WriteProperty(90, "vector_type",
															                 VectorType::CONSTANT_VECTOR);
															lc.WriteProperty(100, "has_validity_mask", false);
															lc.WriteList(
															    103, "children", 2,
															    [](Serializer::List &sl, idx_t sfi) {
																    sl.WriteObject([&](Serializer &sf) {
																	    sf.WriteProperty(90, "vector_type",
																	                     VectorType::CONSTANT_VECTOR);
																	    sf.WriteProperty(100, "has_validity_mask",
																	                     false);
																	    if (sfi == 0) {
																		    const uint8_t tid = static_cast<uint8_t>(
																		        VariantLogicalType::BOOL_TRUE);
																		    sf.WriteProperty(102, "data", &tid, 1);
																	    } else {
																		    const uint32_t off = 0;
																		    sf.WriteProperty(102, "data",
																		                     const_data_ptr_cast(&off),
																		                     sizeof(off));
																	    }
																    });
															    });
														});
													} else {
														f.WriteProperty<optional_idx>(107, "byte_data_length",
														                              optional_idx(0));
														const uint32_t zero_len = 0;
														f.WriteProperty(108, "length_data",
														                const_data_ptr_cast(&zero_len),
														                sizeof(zero_len));
														f.WriteProperty(109, "byte_data", &EMPTY_BYTE, 0);
													}
												});
											});
										} else {
											c.WriteProperty(100, "has_validity_mask", false);
											c.WriteList(103, "children", 1, [&](Serializer::List &tl, idx_t) {
												tl.WriteObject([&](Serializer &outer) {
													outer.WriteProperty(100, "has_validity_mask", false);
													outer.WriteProperty<uint64_t>(104, "list_size", 3);
													outer.WriteList(105, "entries", 1, [](Serializer::List &el, idx_t) {
														el.WriteObject([](Serializer &e) {
															e.WriteProperty<uint64_t>(100, "offset", 0);
															e.WriteProperty<uint64_t>(101, "length", 3);
														});
													});
													outer.WriteObject(106, "child", [&](Serializer &inner) {
														inner.WriteProperty(90, "vector_type",
														                    VectorType::DICTIONARY_VECTOR);
														const sel_t sel_idx[3] = {0U, 1U, 2U};
														inner.WriteProperty(91, "sel_vector",
														                    const_data_ptr_cast(sel_idx),
														                    sizeof(sel_idx));
														inner.WriteProperty<idx_t>(92, "dict_count", 3);
														inner.WriteProperty(100, "has_validity_mask", false);
														inner.WriteProperty<uint64_t>(104, "list_size", NVALS);
														inner.WriteList(
														    105, "entries", 3, [&](Serializer::List &el, idx_t di) {
															    el.WriteObject([&](Serializer &e) {
																    const idx_t offs[3] = {0, L0, L0 + L1};
																    const idx_t lens[3] = {L0, L1, L2};
																    e.WriteProperty<uint64_t>(100, "offset", offs[di]);
																    e.WriteProperty<uint64_t>(101, "length", lens[di]);
															    });
														    });
														inner.WriteObject(106, "child", [&](Serializer &lc) {
															lc.WriteProperty(100, "has_validity_mask", false);
															lc.WriteList(
															    103, "children", 2,
															    [&](Serializer::List &ef, idx_t efi) {
																    ef.WriteObject([&](Serializer &fld) {
																	    if (efi == 0) {
																		    fld.WriteProperty(
																		        90, "vector_type",
																		        VectorType::CONSTANT_VECTOR);
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      true);
																		    const data_t nm[8] = {0};
																		    fld.WriteProperty(101, "validity", nm,
																		                      sizeof(nm));
																		    const uint8_t b = 0;
																		    fld.WriteProperty(102, "data", &b, 1);
																	    } else {
																		    fld.WriteProperty(100, "has_validity_mask",
																		                      false);
																		    vector<uint32_t> ovs(NVALS);
																		    for (idx_t k = 0; k < NVALS; k++) {
																			    ovs[k] = static_cast<uint32_t>(k + 1);
																		    }
																		    fld.WriteProperty(
																		        102, "data",
																		        const_data_ptr_cast(ovs.data()),
																		        ovs.size() * sizeof(uint32_t));
																	    }
																    });
															    });
														});
													});
												});
											});
										}
									});
								});
							});
						});
					});
					ser.End();
					DataChunk decoded;
					REQUIRE_NOTHROW(ChunkCodec::DecodeRows(frame.GetData(), frame.GetPosition(),
					                                       {LogicalType::VARIANT()}, decoded));
					REQUIRE(decoded.size() == 1);
				}
			}
		}
	}
}
