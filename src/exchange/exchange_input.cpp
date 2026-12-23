#include "duckskein/exchange/exchange_input.hpp"

namespace duckdb {
namespace duckskein {

ExchangeInput::ExchangeInput(vector<Producer> producers_p, idx_t window_bytes_p, bool ordered_p)
    : window_bytes(window_bytes_p), ordered(ordered_p), producers(producers_p.size()) {
	for (idx_t i = 0; i < producers.size(); i++) {
		producers[i].producer = std::move(producers_p[i]);
	}
}

void ExchangeInput::Push(idx_t producer, ExchangeRows rows) {
	std::unique_lock<std::mutex> guard(lock);
	if (closed || error.HasError()) {
		return;
	}
	producers[producer].queue.push_back(std::move(rows));
	if (blocked_consumers.empty()) {
		return;
	}
	// The others would find nothing. If this one ends without reading, it closes the input.
	const auto consumer = std::move(blocked_consumers.back());
	blocked_consumers.pop_back();
	guard.unlock();
	consumer.Callback();
}

void ExchangeInput::Finish(idx_t producer) {
	std::unique_lock<std::mutex> guard(lock);
	producers[producer].finished = true;
	WakeConsumers(guard);
}

void ExchangeInput::Fail(ErrorData error_p) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		return;
	}
	error = std::move(error_p);
	for (auto &state : producers) {
		state.queue.clear();
	}
	WakeConsumers(guard);
}

void ExchangeInput::WakeConsumers(std::unique_lock<std::mutex> &guard) {
	vector<InterruptState> waiting;
	waiting.swap(blocked_consumers);
	guard.unlock();
	for (auto &consumer : waiting) {
		consumer.Callback();
	}
}

// Sets `producer` to the one whose rows come next. If there are none now, it is the number of producers if all are
// finished.
bool ExchangeInput::FindRows(idx_t &producer) {
	if (ordered) {
		while (next_producer < producers.size() && producers[next_producer].queue.empty() &&
		       producers[next_producer].finished) {
			next_producer++;
		}
		producer = next_producer;
		return producer < producers.size() && !producers[producer].queue.empty();
	}
	bool all_finished = true;
	for (idx_t i = 0; i < producers.size(); i++) {
		producer = (next_producer + i) % producers.size();
		if (!producers[producer].queue.empty()) {
			// take turns, so that no producer has to wait for credit while the rows of another one are read
			next_producer = producer + 1;
			return true;
		}
		all_finished = all_finished && producers[producer].finished;
	}
	producer = all_finished ? producers.size() : 0;
	return false;
}

ExchangePopResult ExchangeInput::Pop(ExchangeRows &rows, const InterruptState &interrupt_state) {
	std::unique_lock<std::mutex> guard(lock);
	if (error.HasError()) {
		error.Throw();
	}
	idx_t producer;
	if (!FindRows(producer)) {
		if (closed || producer == producers.size()) {
			return ExchangePopResult::FINISHED;
		}
		blocked_consumers.push_back(interrupt_state);
		return ExchangePopResult::BLOCKED;
	}
	auto &state = producers[producer];
	rows = std::move(state.queue.front());
	state.queue.pop_front();
	rows.sequence = next_sequence++;
	state.consumed_bytes += rows.bytes;
	// A producer only waits once it has a full window under way, so it can be told about the credit in two steps.
	if (!state.finished && state.consumed_bytes >= window_bytes / 2) {
		const auto credit = state.consumed_bytes;
		state.consumed_bytes = 0;
		guard.unlock();
		state.producer.grant_credit(credit);
	}
	return ExchangePopResult::ROWS;
}

void ExchangeInput::Close() {
	std::unique_lock<std::mutex> guard(lock);
	if (closed || error.HasError()) {
		return;
	}
	closed = true;
	vector<idx_t> open_producers;
	for (idx_t i = 0; i < producers.size(); i++) {
		producers[i].queue.clear();
		if (!producers[i].finished) {
			open_producers.push_back(i);
		}
	}
	WakeConsumers(guard);
	for (const auto producer : open_producers) {
		producers[producer].producer.close();
	}
}

} // namespace duckskein
} // namespace duckdb
