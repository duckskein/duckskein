#include "duckskein/network/link.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"

#include <algorithm>

namespace duckdb {
namespace duckskein {

Link::Link(Allocator &allocator_p, uint32_t timeout_ms_p) : allocator(allocator_p), timeout_ms(timeout_ms_p) {
}

Link::~Link() {
	Close();
	if (writer.joinable()) {
		writer.join();
	}
}

uint64_t Link::Send(MessageType type, shared_ptr<const MemoryStream> payload) {
	if (payload && payload->GetPosition() > TcpStream::MAX_FRAME_PAYLOAD_BYTES) {
		// An error of the connection would look like a lost node.
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "MESSAGE_TOO_LARGE",
		    StringUtil::Format("a row or a message has %s, but at most %s can be sent",
		                       StringUtil::BytesToHumanReadableString(payload->GetPosition()),
		                       StringUtil::BytesToHumanReadableString(TcpStream::MAX_FRAME_PAYLOAD_BYTES)));
	}
	uint64_t seq = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || session_ending) {
			dropped_send = true;
			return 0;
		}
		seq = ++next_seq;
		outbox.push_back({type, std::move(payload), seq});
	}
	changed.notify_all();
	return seq;
}

void Link::EndSession() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || session_ending) {
			dropped_send = true;
			return;
		}
		session_ending = true;
		outbox.push_back({MessageType::SESSION_END, nullptr, ++next_seq});
	}
	changed.notify_all();
}

bool Link::ResetIfUnused() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (next_seq != 0 || dropped_send || session_ending || externally_closed) {
			return false;
		}
		// Stop the writer thread without setting `closed` or clearing `outbox` so concurrent Send() calls are recorded
		// in `next_seq` instead of being silently dropped.
		stop_writer = true;
		if (stream) {
			stream->Close();
		}
	}
	changed.notify_all();
	if (writer.joinable()) {
		writer.join();
	}
	std::lock_guard<std::mutex> guard(lock);
	stop_writer = false;
	if (next_seq != 0 || dropped_send || session_ending || externally_closed) {
		closed = true;
		outbox.clear();
		if (stream) {
			stream->Close();
		}
		changed.notify_all();
		return false;
	}
	closed = false;
	session_end_written = false;
	write_error = nullptr;
	stream.reset();
	return true;
}

void Link::Run(unique_ptr<TcpStream> connection, const handler_t &handler, unique_ptr<TcpStream> *reusable_out,
               uint32_t peer_end_grace_ms) {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed) {
			return;
		}
		stream = std::move(connection);
		try {
			writer = std::thread([this]() { Write(); });
		} catch (...) {
			// Nobody will ever write to the peer or finish a Flush().
			closed = true;
			stream->Close();
			throw;
		}
	}
	bool received_session_end = false;
	std::exception_ptr error;
	try {
		Frame frame;
		while (stream->ReadFrame(allocator, frame, timeout_ms)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type == MessageType::SESSION_END) {
				received_session_end = true;
				break;
			}
			if (type != MessageType::HEARTBEAT) {
				handler(type, std::move(frame.payload));
			}
		}
	} catch (...) {
		error = std::current_exception();
	}
	if (received_session_end && !error) {
		bool local_ended = false;
		bool detached = false;
		{
			std::unique_lock<std::mutex> guard(lock);
			if (!session_ending && !closed && peer_end_grace_ms > 0) {
				changed.wait_for(guard, std::chrono::milliseconds(peer_end_grace_ms),
				                 [this]() { return closed || session_ending; });
			}
			local_ended = session_ending && !closed;
		}
		if (local_ended) {
			if (writer.joinable()) {
				writer.join();
			}
			std::lock_guard<std::mutex> guard(lock);
			if (reusable_out && !write_error && !closed && session_end_written && stream) {
				*reusable_out = std::move(stream);
				detached = true;
			}
		}
		if (!detached) {
			Close();
			if (writer.joinable()) {
				writer.join();
			}
			if (!local_ended) {
				error = std::make_exception_ptr(ConnectionException("the peer ended the session unexpectedly"));
			}
		}
	}
	{
		std::lock_guard<std::mutex> guard(lock);
		if (write_error) {
			// The reader only noticed that the writer has closed the connection.
			error = write_error;
		}
	}
	if (error) {
		std::rethrow_exception(error);
	}
}

void Link::Write() {
	const std::chrono::milliseconds heartbeat_interval(timeout_ms / 5);
	std::unique_lock<std::mutex> guard(lock);
	while (true) {
		changed.wait_for(guard, heartbeat_interval, [this]() { return closed || stop_writer || !outbox.empty(); });
		if (closed || stop_writer) {
			return;
		}
		OutgoingMessage message {MessageType::HEARTBEAT, nullptr, 0};
		if (!outbox.empty()) {
			message = std::move(outbox.front());
			outbox.pop_front();
		}
		const bool is_session_end = message.type == MessageType::SESSION_END;
		writing = true;
		guard.unlock();
		try {
			const_data_ptr_t data = message.payload ? message.payload->GetData() : nullptr;
			const idx_t size = message.payload ? message.payload->GetPosition() : 0;
			stream->WriteFrame(static_cast<uint16_t>(message.type), data, size, timeout_ms);
		} catch (...) {
			guard.lock();
			if (!closed && !stop_writer) {
				write_error = std::current_exception();
			}
			writing = false;
			changed.notify_all();
			guard.unlock();
			CloseInternal();
			return;
		}
		guard.lock();
		if (message.seq != 0) {
			written_seq = message.seq;
		}
		writing = false;
		if (is_session_end) {
			session_end_written = true;
			changed.notify_all();
			return;
		}
		changed.notify_all();
	}
}

void Link::Flush() {
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return (closed || outbox.empty()) && !writing; });
}

void Link::CloseInternal() {
	std::lock_guard<std::mutex> guard(lock);
	closed = true;
	outbox.clear();
	changed.notify_all();
	if (stream) {
		stream->Close();
	}
}

void Link::Close() {
	std::lock_guard<std::mutex> guard(lock);
	externally_closed = true;
	closed = true;
	outbox.clear();
	changed.notify_all();
	if (stream) {
		stream->Close();
	}
}

void Link::CloseAndWait() {
	Close();
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return !writing; });
}

bool Link::HasWritten(uint64_t seq) const {
	std::lock_guard<std::mutex> guard(lock);
	return seq != 0 && written_seq >= seq;
}

bool Link::IsWriting() const {
	std::lock_guard<std::mutex> guard(lock);
	return writing;
}

bool Link::HasPending(MessageType type) const {
	std::lock_guard<std::mutex> guard(lock);
	return std::any_of(outbox.begin(), outbox.end(),
	                   [type](const OutgoingMessage &message) { return message.type == type; });
}

} // namespace duckskein
} // namespace duckdb
