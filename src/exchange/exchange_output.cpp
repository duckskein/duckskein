#include "duckskein/exchange/exchange_output.hpp"

#include "duckskein/common/metrics.hpp"
#include "duckskein/exchange/chunk_codec.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/spool.hpp"
#include "duckskein/network/link.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

ExchangeOutput::ExchangeOutput(uint32_t exchange_p, vector<Consumer> consumers_p, idx_t window_bytes_p,
                               Allocator &allocator_p, bool compress_chunks_p, shared_ptr<MetricsRegistry> metrics_p)
    : exchange(exchange_p), window_bytes(window_bytes_p), allocator(allocator_p), compress_chunks(compress_chunks_p),
      metrics(std::move(metrics_p)), rows_sent(consumers_p.size()) {
	for (auto &target : consumers_p) {
		ConsumerState state;
		state.target = std::move(target);
		consumers.push_back(std::move(state));
	}
}

ExchangeOutput::~ExchangeOutput() = default;

ExchangeOutput::SendPermit::~SendPermit() {
	Release();
}

ExchangeOutput::SendPermit::SendPermit(SendPermit &&other) noexcept
    : owner(other.owner), reserved(other.reserved), acquired(other.acquired) {
	other.owner = nullptr;
	other.reserved = 0;
	other.acquired = false;
}

ExchangeOutput::SendPermit &ExchangeOutput::SendPermit::operator=(SendPermit &&other) noexcept {
	if (this != &other) {
		Release();
		owner = other.owner;
		reserved = other.reserved;
		acquired = other.acquired;
		other.owner = nullptr;
		other.reserved = 0;
		other.acquired = false;
	}
	return *this;
}

void ExchangeOutput::SendPermit::Release() {
	if (owner && reserved > 0) {
		auto *target = owner;
		const idx_t amount = reserved;
		owner = nullptr;
		reserved = 0;
		target->ReleasePermit(amount);
	}
	acquired = false;
}

bool ExchangeOutput::HasRoom() const {
	return std::all_of(consumers.begin(), consumers.end(), [this](const ConsumerState &consumer) {
		return consumer.closed || consumer.target.spool ||
		       (consumer.bytes_under_way < window_bytes &&
		        consumer.reserved_bytes < window_bytes - consumer.bytes_under_way);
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

ExchangeOutput::SendPermit ExchangeOutput::TryAcquireSendPermit(idx_t estimated_bytes,
                                                                const InterruptState &interrupt_state) {
	std::lock_guard<std::mutex> guard(lock);
	if (!HasRoom()) {
		blocked_producers.push_back(interrupt_state);
		return {};
	}
	const idx_t reserve = ClampValue<idx_t>(estimated_bytes, idx_t(1), MaxValue<idx_t>(window_bytes, idx_t(1)));
	bool any_paced = false;
	for (auto &consumer : consumers) {
		if (!consumer.closed && !consumer.target.spool) {
			consumer.reserved_bytes += reserve;
			any_paced = true;
		}
	}
	return SendPermit(any_paced ? this : nullptr, any_paced ? reserve : 0);
}

void ExchangeOutput::ReleasePermit(idx_t reserved) {
	std::unique_lock<std::mutex> guard(lock);
	for (auto &consumer : consumers) {
		if (!consumer.closed && !consumer.target.spool) {
			consumer.reserved_bytes -= MinValue(reserved, consumer.reserved_bytes);
		}
	}
	WakeProducers(guard);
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

idx_t ExchangeOutput::SendMessages(ConsumerState &consumer, const vector<shared_ptr<const MemoryStream>> &messages) {
	idx_t delivered_rows = 0;
	for (const auto &message : messages) {
		const auto bytes = message->GetPosition();
		if (!Reserve(consumer, bytes)) {
			break;
		}
		if (consumer.target.spool) {
			consumer.target.spool->Append(*message);
		} else if (consumer.target.link->Send(MessageType::EXCHANGE_ROWS, message) == 0) {
			std::unique_lock<std::mutex> guard(lock);
			consumer.bytes_under_way -= MinValue(bytes, consumer.bytes_under_way);
			consumer.closed = true;
			WakeProducers(guard);
			break;
		}
		bytes_sent += bytes;
		if (metrics) {
			metrics->AddExchangeBytesSent(bytes);
		}
		delivered_rows += ChunkCodec::DecodeRowCount(message->GetData(), bytes);
	}
	return delivered_rows;
}

bool ExchangeOutput::PushLocally(ConsumerState &consumer, unique_ptr<DataChunk> chunk) {
	ExchangeRows rows;
	rows.count = chunk->size();
	rows.bytes = chunk->GetAllocationSize();
	rows.chunk = std::move(chunk);
	if (!Reserve(consumer, rows.bytes)) {
		return false;
	}
	consumer.target.input->Push(consumer.target.producer, std::move(rows));
	return true;
}

void ExchangeOutput::Send(idx_t consumer_idx, unique_ptr<DataChunk> &chunk) {
	const auto row_count = chunk->size();
	auto &consumer = consumers[consumer_idx];
	idx_t delivered_rows = 0;
	if (consumer.target.input) {
		if (PushLocally(consumer, std::move(chunk))) {
			delivered_rows = row_count;
		}
	} else {
		delivered_rows = SendMessages(consumer, ChunkCodec::Encode(exchange, *chunk, compress_chunks, allocator));
		chunk->Reset();
	}
	if (delivered_rows > 0) {
		rows_sent[consumer_idx] += delivered_rows;
		if (metrics) {
			metrics->AddExchangeRowsSent(delivered_rows);
		}
	}
}

void ExchangeOutput::SendToAll(unique_ptr<DataChunk> &chunk) {
	if (consumers.empty()) {
		chunk->Reset();
		return;
	}
	const auto row_count = chunk->size();
	idx_t max_delivered_rows = 0;
	idx_t total_delivered_rows = 0;
	const bool any_remote = std::any_of(consumers.begin(), consumers.end(),
	                                    [](const ConsumerState &consumer) { return !consumer.target.input; });
	if (any_remote) {
		const auto messages = ChunkCodec::Encode(exchange, *chunk, compress_chunks, allocator);
		for (auto &consumer : consumers) {
			if (!consumer.target.input) {
				const auto delivered = SendMessages(consumer, messages);
				max_delivered_rows = MaxValue(max_delivered_rows, delivered);
				total_delivered_rows += delivered;
			}
		}
	}
	bool pushed_locally = false;
	for (auto &consumer : consumers) {
		if (consumer.target.input) {
			if (PushLocally(consumer, std::move(chunk))) {
				max_delivered_rows = MaxValue(max_delivered_rows, row_count);
				total_delivered_rows += row_count;
			}
			pushed_locally = true;
			break;
		}
	}
	if (!pushed_locally) {
		chunk->Reset();
	}
	if (max_delivered_rows > 0) {
		rows_sent[0] += max_delivered_rows;
	}
	if (total_delivered_rows > 0 && metrics) {
		metrics->AddExchangeRowsSent(total_delivered_rows);
	}
}

void ExchangeOutput::Finish() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (cancelled || finish_started) {
			// Rows are missing, or Finish() already ran for this output.
			return;
		}
		finish_started = true;
	}
	for (auto &consumer : consumers) {
		auto &target = consumer.target;
		if (target.input) {
			target.input->Finish(target.producer);
		} else if (target.spool) {
			target.spool->Finish();
		}
	}
	auto end = make_shared_ptr<MemoryStream>();
	end->Write(exchange);
	// Send EXCHANGE_END and record remote_end_seqs / finished atomically under lock so a concurrent Cancel() cannot
	// race after EXCHANGE_END was sent or observe finished == false after EXCHANGE_END reached the peer.
	// Lock order: ExchangeOutput::lock -> Link::lock (matches HasWrittenEndTo).
	std::lock_guard<std::mutex> guard(lock);
	if (cancelled) {
		return;
	}
	bool delivered = true;
	vector<pair<shared_ptr<Link>, uint64_t>> sent_seqs;
	for (auto &consumer : consumers) {
		auto &target = consumer.target;
		if (!target.input && !target.spool) {
			const auto seq = target.link->Send(MessageType::EXCHANGE_END, end);
			if (seq == 0) {
				delivered = false;
			} else {
				sent_seqs.emplace_back(target.link, seq);
			}
		}
	}
	if (delivered) {
		remote_end_seqs = std::move(sent_seqs);
		finished.store(true);
	}
}

bool ExchangeOutput::HasWrittenEndTo(const Link &target) const {
	std::lock_guard<std::mutex> guard(lock);
	if (!finished.load()) {
		return false;
	}
	for (const auto &entry : remote_end_seqs) {
		if (entry.first.get() == &target && !target.HasWritten(entry.second)) {
			return false;
		}
	}
	return true;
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

void ExchangeOutput::WakeBlockedProducers() {
	vector<InterruptState> waiting;
	{
		std::lock_guard<std::mutex> guard(lock);
		waiting.swap(blocked_producers);
	}
	for (auto &producer : waiting) {
		producer.Callback();
	}
}

} // namespace duckskein
} // namespace duckdb
