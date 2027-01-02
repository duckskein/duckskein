#include "duckskein/exchange/query_exchanges.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/spool.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

namespace {

constexpr idx_t MIN_WINDOW_BYTES = 1024ULL * 1024ULL;

optional_idx FindPosition(const vector<idx_t> &participants, idx_t participant) {
	const auto entry = std::find(participants.begin(), participants.end(), participant);
	return entry == participants.end() ? optional_idx() : optional_idx(entry - participants.begin());
}

[[noreturn]] void ThrowUnexpectedMessage(const string &detail) {
	ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "UNEXPECTED_MESSAGE", detail);
}

} // namespace

QueryExchanges::QueryExchanges(DatabaseInstance &db_p, idx_t position_p, idx_t participant_count,
                               const vector<Exchange> &exchanges, idx_t credit_bytes, string spool_directory_p,
                               optional_ptr<FileSystem> spool_fs_p, bool exchange_compression_p,
                               close_sender_t send_close_p, shared_ptr<MetricsRegistry> metrics_p)
    : db(db_p), spool_fs(spool_fs_p ? *spool_fs_p : FileSystem::GetFileSystem(db_p)),
      metrics(metrics_p ? std::move(metrics_p) : MetricsRegistry::Get(db_p)), position(position_p),
      spool_directory(std::move(spool_directory_p)), exchange_compression(exchange_compression_p),
      send_close(std::move(send_close_p)) {
	for (idx_t i = 0; i < participant_count; i++) {
		links.push_back(i == position ? nullptr : make_shared_ptr<Link>(BufferAllocator::Get(db)));
	}
	states.resize(exchanges.size());
	for (idx_t i = 0; i < exchanges.size(); i++) {
		auto &state = states[i];
		state.exchange = exchanges[i];
		const auto &exchange = state.exchange;
		const auto is_participant = [&](idx_t participant) {
			return participant < participant_count;
		};
		const auto has_duplicates = [](const vector<idx_t> &participants) {
			unordered_set<idx_t> seen;
			seen.reserve(participants.size());
			for (const auto p : participants) {
				if (!seen.insert(p).second) {
					return true;
				}
			}
			return false;
		};
		if (exchange.id != i || exchange.producers.empty() || exchange.consumers.empty() ||
		    has_duplicates(exchange.producers) || has_duplicates(exchange.consumers) ||
		    !std::all_of(exchange.producers.begin(), exchange.producers.end(), is_participant) ||
		    !std::all_of(exchange.consumers.begin(), exchange.consumers.end(), is_participant)) {
			ThrowUnexpectedMessage("the description of an exchange is not valid");
		}
		try {
			ValidateWireTypes(exchange.types);
		} catch (const std::exception &ex) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE", ErrorData(ex).RawMessage());
		}
		if (exchange.kind != ExchangeKind::REPARTITION && !exchange.hash_columns.empty()) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_MESSAGE",
			                    "hash columns require a REPARTITION exchange");
		}
		if (exchange.kind == ExchangeKind::RANGE) {
			if (exchange.range_keys.empty() ||
			    std::any_of(exchange.range_keys.begin(), exchange.range_keys.end(),
			                [&](const RangeOrderKey &key) { return key.column >= exchange.types.size(); })) {
				ThrowUnexpectedMessage("the description of a RANGE exchange is not valid");
			}
		}
		if (exchange.replicated && exchange.kind != ExchangeKind::MATERIALIZED) {
			ThrowUnexpectedMessage("replicated requires a MATERIALIZED exchange");
		}
		if (exchange.adaptive_partial_agg &&
		    (exchange.kind != ExchangeKind::REPARTITION || exchange.ordered || exchange.hash_columns.empty() ||
		     exchange.adaptive_role != AdaptiveRole::NONE)) {
			ThrowUnexpectedMessage(
			    "adaptive partial aggregate requires an unordered keyed non-adaptive REPARTITION exchange");
		}
		if (exchange.adaptive_role == AdaptiveRole::NONE && exchange.adaptive_pair_id != 0) {
			ThrowUnexpectedMessage("adaptive pair id requires a non-NONE adaptive exchange role");
		}
		if (exchange.adaptive_role != AdaptiveRole::NONE &&
		    (exchange.kind != ExchangeKind::REPARTITION || exchange.ordered || exchange.spooled ||
		     exchange.hash_columns.empty() || exchange.producers.size() < 2 ||
		     exchange.producers != exchange.consumers)) {
			ThrowUnexpectedMessage(
			    "adaptive join routing requires a multi-worker symmetric unspooled keyed REPARTITION exchange");
		}
		if (exchange.kind != ExchangeKind::MATERIALIZED &&
		    (exchange.window_patch.enabled || exchange.window_halo.enabled)) {
			ThrowUnexpectedMessage("window patch or halo requires a MATERIALIZED exchange");
		}
		if (exchange.kind == ExchangeKind::MATERIALIZED) {
			if (exchange.reader_counts.size() != exchange.consumers.size() ||
			    (exchange.window_patch.enabled && exchange.window_halo.enabled)) {
				ThrowUnexpectedMessage("the description of a MATERIALIZED exchange is not valid");
			}
			if (!exchange.replicated) {
				if (exchange.spooled ||
				    std::any_of(exchange.consumers.begin(), exchange.consumers.end(), [&](idx_t consumer) {
					    return !FindPosition(exchange.producers, consumer).IsValid();
				    })) {
					ThrowUnexpectedMessage("the description of a MATERIALIZED exchange is not valid");
				}
				try {
					exchange.window_patch.Validate(exchange.types);
					exchange.window_halo.Validate(exchange.types);
				} catch (const std::exception &ex) {
					ThrowUnexpectedMessage(ErrorData(ex).RawMessage());
				}
				if (FindPosition(exchange.producers, position).IsValid()) {
					const auto consumer_pos = FindPosition(exchange.consumers, position);
					const idx_t expected_readers =
					    consumer_pos.IsValid() ? exchange.reader_counts[consumer_pos.GetIndex()] : 0;
					state.materialized = make_shared_ptr<MaterializedExchange>(expected_readers);
				}
				continue;
			}
			if (exchange.window_patch.enabled || exchange.window_halo.enabled) {
				ThrowUnexpectedMessage("replicated MATERIALIZED exchange cannot use window patch or halo");
			}
			const auto window_bytes = MaxValue(credit_bytes / exchange.producers.size(), MIN_WINDOW_BYTES);
			const auto consumer_pos = FindPosition(exchange.consumers, position);
			if (consumer_pos.IsValid()) {
				state.materialized =
				    make_shared_ptr<MaterializedExchange>(exchange.reader_counts[consumer_pos.GetIndex()]);
				CreateInput(state, window_bytes);
			}
			if (FindPosition(exchange.producers, position).IsValid()) {
				CreateOutput(state, window_bytes);
			}
			continue;
		}
		const auto window_bytes = MaxValue(credit_bytes / exchange.producers.size(), MIN_WINDOW_BYTES);
		// The output of this participant needs its input.
		if (FindPosition(exchange.consumers, position).IsValid()) {
			CreateInput(state, window_bytes);
		}
		if (FindPosition(exchange.producers, position).IsValid()) {
			CreateOutput(state, window_bytes);
		}
	}
}

void QueryExchanges::CreateInput(State &state, idx_t window_bytes) {
	const auto id = state.exchange.id;
	vector<ExchangeInput::Producer> producers;
	if (state.exchange.spooled) {
		// It has no rows. The Coordinator ends it when the files are complete.
		producers.push_back({[](idx_t) {},
		                     []() {
		                     }});
		state.input = make_shared_ptr<UnorderedExchangeInput>(std::move(producers), window_bytes);
		return;
	}
	for (const auto participant : state.exchange.producers) {
		ExchangeInput::Producer producer;
		if (participant == position) {
			const auto consumer = FindPosition(state.exchange.consumers, position).GetIndex();
			producer.grant_credit = [&state, consumer](idx_t bytes) {
				state.output->AddCredit(consumer, bytes);
			};
			producer.close = [&state, consumer]() {
				state.output->CloseConsumer(consumer);
			};
		} else {
			const auto link = links[participant];
			producer.grant_credit = [link, id](idx_t bytes) {
				auto credit = make_shared_ptr<MemoryStream>();
				credit->Write(id);
				credit->Write<uint64_t>(bytes);
				link->Send(MessageType::EXCHANGE_CREDIT, std::move(credit));
			};
			if (send_close) {
				producer.close = [send_close = send_close, participant, id]() {
					send_close(participant, id);
				};
			} else {
				producer.close = [link, id]() {
					auto close = make_shared_ptr<MemoryStream>();
					close->Write(id);
					link->Send(MessageType::EXCHANGE_CLOSE, std::move(close));
				};
			}
		}
		producers.push_back(std::move(producer));
	}
	if (state.exchange.ordered) {
		state.input = make_shared_ptr<OrderedExchangeInput>(
		    std::move(producers), window_bytes, TaskScheduler::GetScheduler(db).NumberOfThreads(), metrics,
		    optional_ptr<BufferManager>(&BufferManager::GetBufferManager(db)), state.exchange.types);
	} else {
		state.input = make_shared_ptr<UnorderedExchangeInput>(std::move(producers), window_bytes, metrics);
	}
}

void QueryExchanges::CreateOutput(State &state, idx_t window_bytes) {
	const auto &exchange = state.exchange;
	const auto producer = FindPosition(exchange.producers, position).GetIndex();
	vector<ExchangeOutput::Consumer> consumers;
	for (idx_t i = 0; i < exchange.consumers.size(); i++) {
		ExchangeOutput::Consumer consumer;
		if (exchange.spooled) {
			consumer.spool =
			    make_uniq<SpoolWriter>(spool_fs, BufferAllocator::Get(db),
			                           Spool::FilePath(spool_fs, spool_directory, exchange.id, producer, i));
		} else if (exchange.consumers[i] == position) {
			consumer.input = state.input;
			consumer.producer = producer;
		} else {
			consumer.link = links[exchange.consumers[i]];
		}
		consumers.push_back(std::move(consumer));
	}
	state.output = make_shared_ptr<ExchangeOutput>(exchange.id, std::move(consumers), window_bytes,
	                                               BufferAllocator::Get(db), exchange_compression, metrics);
}

bool QueryExchanges::ExchangesRowsWith(idx_t participant) const {
	return std::any_of(states.begin(), states.end(), [&](const State &state) {
		const auto &exchange = state.exchange;
		if (exchange.spooled || (exchange.kind == ExchangeKind::MATERIALIZED && !exchange.replicated)) {
			return false;
		}
		const auto sends = [&](idx_t producer, idx_t consumer) {
			return FindPosition(exchange.producers, producer).IsValid() &&
			       FindPosition(exchange.consumers, consumer).IsValid();
		};
		return sends(position, participant) || sends(participant, position);
	});
}

const QueryExchanges::State &QueryExchanges::GetState(uint32_t exchange) const {
	if (exchange >= states.size()) {
		ThrowUnexpectedMessage(StringUtil::Format("there is no exchange %u", exchange));
	}
	return states[exchange];
}

const Exchange &QueryExchanges::Get(uint32_t exchange) const {
	return GetState(exchange).exchange;
}

OpenExchange QueryExchanges::OpenInput(uint32_t exchange_id) const {
	const auto &state = GetState(exchange_id);
	const auto consumer = FindPosition(state.exchange.consumers, position);
	if (!consumer.IsValid()) {
		ThrowUnexpectedMessage(StringUtil::Format("exchange %u has no rows for this participant", exchange_id));
	}
	OpenExchange result;
	if (state.exchange.kind == ExchangeKind::MATERIALIZED) {
		if (!state.materialized) {
			ThrowUnexpectedMessage(StringUtil::Format("materialized exchange %u has no local partition", exchange_id));
		}
		result.materialized = state.materialized->OpenReader();
		return result;
	}
	result.input = state.input;
	if (state.exchange.spooled) {
		vector<string> files;
		for (idx_t producer = 0; producer < state.exchange.producers.size(); producer++) {
			files.push_back(Spool::FilePath(spool_fs, spool_directory, exchange_id, producer, consumer.GetIndex()));
		}
		result.spool = make_uniq<SpoolInput>(spool_fs, BufferAllocator::Get(db), std::move(files), metrics);
	}
	return result;
}

OpenExchange QueryExchanges::OpenReplicatedSource(uint32_t exchange_id) const {
	const auto &state = GetState(exchange_id);
	const auto consumer = FindPosition(state.exchange.consumers, position);
	if (state.exchange.kind != ExchangeKind::MATERIALIZED || !state.exchange.replicated || !consumer.IsValid()) {
		ThrowUnexpectedMessage(
		    StringUtil::Format("exchange %u is not a replicated materialized consumer", exchange_id));
	}
	OpenExchange result;
	result.input = state.input;
	if (state.exchange.spooled) {
		vector<string> files;
		for (idx_t producer = 0; producer < state.exchange.producers.size(); producer++) {
			files.push_back(Spool::FilePath(spool_fs, spool_directory, exchange_id, producer, consumer.GetIndex()));
		}
		result.spool = make_uniq<SpoolInput>(spool_fs, BufferAllocator::Get(db), std::move(files), metrics);
	}
	return result;
}

const shared_ptr<ExchangeOutput> &QueryExchanges::GetOutput(uint32_t exchange) const {
	const auto &state = GetState(exchange);
	if (!state.output) {
		ThrowUnexpectedMessage(StringUtil::Format("exchange %u takes no rows from this participant", exchange));
	}
	return state.output;
}

const shared_ptr<MaterializedExchange> &QueryExchanges::GetMaterialized(uint32_t exchange) const {
	const auto &state = GetState(exchange);
	if (!state.materialized) {
		ThrowUnexpectedMessage(StringUtil::Format("exchange %u is not materialized on this participant", exchange));
	}
	return state.materialized;
}

void QueryExchanges::HandleMessage(idx_t sender, MessageType type, AllocatedData payload) {
	const auto id = ChunkCodec::DecodeExchange(payload.get(), payload.GetSize());
	const auto &state = GetState(id);
	if (state.exchange.kind == ExchangeKind::MATERIALIZED && !state.exchange.replicated) {
		ThrowUnexpectedMessage(StringUtil::Format("materialized exchange %u does not accept link messages", id));
	}
	if (state.exchange.spooled) {
		if (type != MessageType::EXCHANGE_END || sender != Coordinator() || !state.input) {
			ThrowUnexpectedMessage(StringUtil::Format("the rows of exchange %u are in files", id));
		}
		state.input->Finish(0);
		return;
	}
	const auto producer = FindPosition(state.exchange.producers, sender);
	const auto consumer = FindPosition(state.exchange.consumers, sender);
	const bool to_input = type == MessageType::EXCHANGE_ROWS || type == MessageType::EXCHANGE_END;
	if (to_input ? !state.input || !producer.IsValid() : !state.output || !consumer.IsValid()) {
		ThrowUnexpectedMessage(StringUtil::Format("participant %llu is not part of exchange %u", sender, id));
	}
	switch (type) {
	case MessageType::EXCHANGE_ROWS: {
		ExchangeRows rows;
		rows.count = ChunkCodec::DecodeRowCount(payload.get(), payload.GetSize());
		if (rows.count == 0 || rows.count > STANDARD_VECTOR_SIZE) {
			ThrowDuckSkeinError(DuckSkeinErrorClass::EXCHANGE_FAILED, "MALFORMED_ROWS",
			                    "EXCHANGE_ROWS frame has an invalid row count");
		}
		rows.bytes = payload.GetSize();
		rows.message = std::move(payload);
		state.input->Push(producer.GetIndex(), std::move(rows));
		break;
	}
	case MessageType::EXCHANGE_END:
		state.input->Finish(producer.GetIndex());
		break;
	case MessageType::EXCHANGE_CREDIT:
		if (payload.GetSize() != sizeof(id) + sizeof(uint64_t)) {
			ThrowUnexpectedMessage("a credit message has the wrong size");
		}
		state.output->AddCredit(consumer.GetIndex(), Load<uint64_t>(payload.get() + sizeof(id)));
		break;
	case MessageType::EXCHANGE_CLOSE:
		state.output->CloseConsumer(consumer.GetIndex());
		break;
	default:
		ThrowUnexpectedMessage(StringUtil::Format("type %u is not for an exchange", static_cast<uint32_t>(type)));
	}
}

void QueryExchanges::Fail(const ErrorData &error) {
	for (auto &state : states) {
		if (state.input) {
			state.input->Fail(error);
		}
		if (state.output) {
			state.output->Cancel();
		}
		if (state.materialized) {
			state.materialized->Fail(error);
		}
	}
}

} // namespace duckskein
} // namespace duckdb
