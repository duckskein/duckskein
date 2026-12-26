#include "duckskein/exchange/exchange_output.hpp"

#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/network/link.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

ExchangeOutput::ExchangeOutput(uint32_t exchange_p, vector<Consumer> consumers_p, idx_t window_bytes_p,
                               Allocator &allocator_p)
    : exchange(exchange_p), window_bytes(window_bytes_p), allocator(allocator_p), rows_sent(consumers_p.size()) {
	for (auto &target : consumers_p) {
		ConsumerState state;
		state.target = std::move(target);
		consumers.push_back(std::move(state));
	}
}

ExchangeOutput::~ExchangeOutput() = default;

bool ExchangeOutput::HasRoom() const {
	return std::all_of(consumers.begin(), consumers.end(), [this](const ConsumerState &consumer) {
		return consumer.closed || consumer.bytes_under_way < window_bytes;
	});
}

bool ExchangeOutput::CanSend(const InterruptState &interrupt_state) {
	std::lock_guard<std::mutex> guard(lock);
	if (HasRoom()) {
		return true;
	}
	blocked_producers.push_back(interrupt_state);
	return false;
}

bool ExchangeOutput::IsClosed() {
	std::lock_guard<std::mutex> guard(lock);
	return std::all_of(consumers.begin(), consumers.end(),
	                   [](const ConsumerState &consumer) { return consumer.closed; });
}

bool ExchangeOutput::Reserve(ConsumerState &consumer, idx_t bytes) {
	std::lock_guard<std::mutex> guard(lock);
	if (consumer.closed) {
		return false;
	}
	// what is written to a file does not wait for the consumer
	if (!consumer.target.spool) {
		consumer.bytes_under_way += bytes;
	}
	return true;
}

void ExchangeOutput::SendMessages(ConsumerState &consumer, const vector<shared_ptr<const MemoryStream>> &messages) {
	for (const auto &message : messages) {
		const auto bytes = message->GetPosition();
		if (!Reserve(consumer, bytes)) {
			return;
		}
		if (consumer.target.spool) {
			consumer.target.spool->Append(*message);
		} else {
			consumer.target.link->Send(MessageType::EXCHANGE_ROWS, message);
		}
		bytes_sent += bytes;
	}
}

void ExchangeOutput::PushLocally(ConsumerState &consumer, unique_ptr<DataChunk> chunk) {
	ExchangeRows rows;
	rows.count = chunk->size();
	rows.bytes = chunk->GetAllocationSize();
	rows.chunk = std::move(chunk);
	if (Reserve(consumer, rows.bytes)) {
		consumer.target.input->Push(consumer.target.producer, std::move(rows));
	}
}

void ExchangeOutput::Send(idx_t consumer_idx, unique_ptr<DataChunk> &chunk) {
	auto &consumer = consumers[consumer_idx];
	rows_sent[consumer_idx] += chunk->size();
	if (consumer.target.input) {
		PushLocally(consumer, std::move(chunk));
		return;
	}
	SendMessages(consumer, ChunkCodec::Encode(exchange, *chunk, consumer.target.spool != nullptr, allocator));
	chunk->Reset();
}

void ExchangeOutput::SendToAll(unique_ptr<DataChunk> &chunk) {
	if (consumers.empty()) {
		chunk->Reset();
		return;
	}
	rows_sent[0] += chunk->size();
	const bool any_remote = std::any_of(consumers.begin(), consumers.end(),
	                                    [](const ConsumerState &consumer) { return !consumer.target.input; });
	if (any_remote) {
		const bool to_files = consumers[0].target.spool != nullptr;
		const auto messages = ChunkCodec::Encode(exchange, *chunk, to_files, allocator);
		for (auto &consumer : consumers) {
			if (!consumer.target.input) {
				SendMessages(consumer, messages);
			}
		}
	}
	for (auto &consumer : consumers) {
		if (consumer.target.input) {
			PushLocally(consumer, std::move(chunk));
			return;
		}
	}
	chunk->Reset();
}

void ExchangeOutput::Finish() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (cancelled) {
			// Rows are missing, which the consumers must not take for the end.
			return;
		}
	}
	auto end = make_shared_ptr<MemoryStream>();
	end->Write(exchange);
	for (auto &consumer : consumers) {
		auto &target = consumer.target;
		if (target.input) {
			target.input->Finish(target.producer);
		} else if (target.spool) {
			target.spool->Finish();
		} else {
			target.link->Send(MessageType::EXCHANGE_END, end);
		}
	}
}

void ExchangeOutput::WakeProducers(std::unique_lock<std::mutex> &guard) {
	if (!HasRoom()) {
		return;
	}
	vector<InterruptState> waiting;
	waiting.swap(blocked_producers);
	guard.unlock();
	for (auto &producer : waiting) {
		producer.Callback();
	}
}

void ExchangeOutput::AddCredit(idx_t consumer, idx_t bytes) {
	std::unique_lock<std::mutex> guard(lock);
	auto &under_way = consumers[consumer].bytes_under_way;
	under_way -= MinValue(bytes, under_way);
	WakeProducers(guard);
}

void ExchangeOutput::CloseConsumer(idx_t consumer) {
	std::unique_lock<std::mutex> guard(lock);
	consumers[consumer].closed = true;
	WakeProducers(guard);
}

void ExchangeOutput::Cancel() {
	std::unique_lock<std::mutex> guard(lock);
	cancelled = true;
	for (auto &consumer : consumers) {
		consumer.closed = true;
	}
	WakeProducers(guard);
}

} // namespace duckskein
} // namespace duckdb
