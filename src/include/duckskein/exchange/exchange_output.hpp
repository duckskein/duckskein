#pragma once

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/parallel/interrupt.hpp"

#include <atomic>
#include <mutex>

namespace duckdb {
namespace duckskein {

class ExchangeInput;
class Link;
class MetricsRegistry;
class SpoolWriter;

// The producer side of an exchange in one participant of a query. The threads of a stage send rows, as long as no
// consumer has more than its window of them under way.
class ExchangeOutput {
public:
	// Where the rows for a consumer go: exactly one of these is set.
	struct Consumer {
		// A consumer in another process
		shared_ptr<Link> link;
		// The input of the exchange in this process, where this producer has the number `producer`
		shared_ptr<ExchangeInput> input;
		idx_t producer = 0;
		// A file that the consumer reads once all producers have finished
		unique_ptr<SpoolWriter> spool;
	};

	ExchangeOutput(uint32_t exchange, vector<Consumer> consumers, idx_t window_bytes, Allocator &allocator,
	               bool compress_chunks = true, shared_ptr<MetricsRegistry> metrics = nullptr);
	~ExchangeOutput();

	idx_t ConsumerCount() const {
		return consumers.size();
	}

	// RAII reservation of in-flight credit held across a single paced send step to prevent multi-thread CanSend TOCTOU
	// bursts from exceeding the receiver's credit window.
	class SendPermit {
	public:
		SendPermit() = default;
		~SendPermit();
		SendPermit(SendPermit &&other) noexcept;
		SendPermit &operator=(SendPermit &&other) noexcept;
		SendPermit(const SendPermit &) = delete;
		SendPermit &operator=(const SendPermit &) = delete;

		explicit operator bool() const {
			return acquired;
		}
		void Release();

	private:
		friend class ExchangeOutput;
		SendPermit(ExchangeOutput *owner_p, idx_t reserved_p) : owner(owner_p), reserved(reserved_p), acquired(true) {
		}

		ExchangeOutput *owner = nullptr;
		idx_t reserved = 0;
		bool acquired = false;
	};

	// Returns false if a consumer has a full window under way. `interrupt_state` is then called when that changes.
	bool CanSend(const InterruptState &interrupt_state);
	// Atomically checks credit availability and reserves `estimated_bytes` (capped at `window_bytes`) against each open
	// non-spooled consumer for the duration of the returned permit. Returns an empty permit and registers
	// `interrupt_state` when credit is exhausted.
	SendPermit TryAcquireSendPermit(idx_t estimated_bytes, const InterruptState &interrupt_state);
	// Whether no consumer needs more rows.
	bool IsClosed();

	// Sends the rows to one consumer. Leaves `chunk` empty for the next rows.
	void Send(idx_t consumer, unique_ptr<DataChunk> &chunk);
	void SendToAll(unique_ptr<DataChunk> &chunk);
	// Must be called after the last rows. Does nothing if the output was cancelled.
	void Finish();

	// The answers of the consumers
	void AddCredit(idx_t consumer, idx_t bytes);
	void CloseConsumer(idx_t consumer);
	// Lets all threads that wait for a consumer continue, and drops what they send.
	void Cancel();
	// Wakes producers blocked on send-window credit without cancelling Finish() so CANCEL_STAGE can interrupt
	// ordered SendInOrder loops and still emit EXCHANGE_END cleanly.
	void WakeBlockedProducers();

	// The number of rows for each consumer. If all consumers get the same rows, they only count for the first one.
	vector<idx_t> RowsSent() const {
		return {rows_sent.begin(), rows_sent.end()};
	}
	// The bytes that left this process
	idx_t BytesSent() const {
		return bytes_sent;
	}
	// True only after Finish() delivered EXCHANGE_END without the output being cancelled.
	bool HasFinished() const {
		return finished.load();
	}
	// True only after Finish() delivered EXCHANGE_END and every EXCHANGE_END sent to `target` has been written.
	bool HasWrittenEndTo(const Link &target) const;

private:
	struct ConsumerState {
		Consumer target;
		idx_t bytes_under_way = 0;
		idx_t reserved_bytes = 0;
		bool closed = false;
	};

	void ReleasePermit(idx_t reserved);

	// Counts the bytes as under way. Returns false if the consumer needs no more rows.
	bool Reserve(ConsumerState &consumer, idx_t bytes);
	// Sends encoded frames until the consumer closes or rejects a frame; returns the exact number of delivered rows.
	idx_t SendMessages(ConsumerState &consumer, const vector<shared_ptr<const MemoryStream>> &messages);
	bool PushLocally(ConsumerState &consumer, unique_ptr<DataChunk> chunk);
	bool HasRoom() const;
	void WakeProducers(std::unique_lock<std::mutex> &guard);

	const uint32_t exchange;
	const idx_t window_bytes;
	Allocator &allocator;
	const bool compress_chunks;
	const shared_ptr<MetricsRegistry> metrics;

	mutable std::mutex lock;
	vector<ConsumerState> consumers;
	vector<InterruptState> blocked_producers;
	vector<pair<shared_ptr<Link>, uint64_t>> remote_end_seqs;
	bool cancelled = false;
	bool finish_started = false;

	vector<std::atomic<idx_t>> rows_sent;
	std::atomic<idx_t> bytes_sent {0};
	std::atomic<bool> finished {false};
};

} // namespace duckskein
} // namespace duckdb
