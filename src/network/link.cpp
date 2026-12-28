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
		if (closed) {
			return 0;
		}
		seq = ++next_seq;
		outbox.push_back({type, std::move(payload), seq});
	}
	changed.notify_all();
	return seq;
}

void Link::Run(unique_ptr<TcpStream> connection, const handler_t &handler) {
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
	std::exception_ptr error;
	try {
		Frame frame;
		while (stream->ReadFrame(allocator, frame, timeout_ms)) {
			const auto type = static_cast<MessageType>(frame.type);
			if (type != MessageType::HEARTBEAT) {
				handler(type, std::move(frame.payload));
			}
		}
	} catch (...) {
		error = std::current_exception();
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
		changed.wait_for(guard, heartbeat_interval, [this]() { return closed || !outbox.empty(); });
		if (closed) {
			return;
		}
		OutgoingMessage message {MessageType::HEARTBEAT, nullptr, 0};
		if (!outbox.empty()) {
			message = std::move(outbox.front());
			outbox.pop_front();
		}
		writing = true;
		guard.unlock();
		try {
			const_data_ptr_t data = message.payload ? message.payload->GetData() : nullptr;
			const idx_t size = message.payload ? message.payload->GetPosition() : 0;
			stream->WriteFrame(static_cast<uint16_t>(message.type), data, size, timeout_ms);
		} catch (...) {
			guard.lock();
			if (!closed) {
				write_error = std::current_exception();
			}
			writing = false;
			changed.notify_all();
			guard.unlock();
			Close();
			return;
		}
		guard.lock();
		if (message.seq != 0) {
			written_seq = message.seq;
		}
		writing = false;
		changed.notify_all();
	}
}

void Link::Flush() {
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return (closed || outbox.empty()) && !writing; });
}

void Link::Close() {
	std::lock_guard<std::mutex> guard(lock);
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
