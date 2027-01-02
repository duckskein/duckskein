#include "duckskein/network/link.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/network/peer_multiplexer.hpp"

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
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || session_ending) {
			dropped_send = true;
			return 0;
		}
		if (mux) {
			sent_after_mux = true;
			return mux->Send(type, std::move(payload));
		}
		const auto seq = ++next_seq;
		outbox.push_back({type, std::move(payload), seq});
		changed.notify_all();
		return seq;
	}
}

bool Link::AttachMux(shared_ptr<MuxStreamHandle> mux_stream) {
	if (!mux_stream) {
		return false;
	}
	deque<OutgoingMessage> pre_queued;
	bool reject = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || mux != nullptr || mux_stream->IsClosed()) {
			reject = true;
		} else {
			pre_queued.swap(outbox);
			mux = mux_stream;
			pre_mux_count = next_seq;
			pre_mux_seq_shift = 0;
			pre_mux_dropped = false;
			if (!pre_queued.empty()) {
				uint64_t first_mux_seq = 0;
				for (auto &msg : pre_queued) {
					if (msg.type == MessageType::SESSION_END) {
						mux_stream->EndSession();
						continue;
					}
					const auto mseq = mux_stream->Send(msg.type, std::move(msg.payload));
					if (mseq == 0) {
						pre_mux_dropped = true;
					} else if (first_mux_seq == 0) {
						first_mux_seq = mseq;
					}
				}
				if (first_mux_seq > pre_queued.front().seq) {
					pre_mux_seq_shift = first_mux_seq - pre_queued.front().seq;
				}
			}
		}
	}
	if (reject) {
		mux_stream->Close();
		return false;
	}
	changed.notify_all();
	return true;
}

uint64_t Link::SendAndEndSession(MessageType type, shared_ptr<const MemoryStream> payload) {
	if (payload && payload->GetPosition() > TcpStream::MAX_FRAME_PAYLOAD_BYTES) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "MESSAGE_TOO_LARGE",
		    StringUtil::Format("a row or a message has %s, but at most %s can be sent",
		                       StringUtil::BytesToHumanReadableString(payload->GetPosition()),
		                       StringUtil::BytesToHumanReadableString(TcpStream::MAX_FRAME_PAYLOAD_BYTES)));
	}
	std::lock_guard<std::mutex> guard(lock);
	if (closed || session_ending) {
		dropped_send = true;
		return 0;
	}
	if (mux) {
		// Mark sent_after_mux before delegating so ResetIfUnused() never treats a partially-enqueued stream as unused
		// if NotifyWritable() throws after MuxStreamHandle committed the frames.
		sent_after_mux = true;
		try {
			const auto seq = mux->SendAndEndSession(type, std::move(payload));
			session_ending = true;
			return seq;
		} catch (...) {
			dropped_send = true;
			throw;
		}
	}
	const auto seq = next_seq + 1;
	outbox.push_back({type, std::move(payload), seq});
	try {
		outbox.push_back({MessageType::SESSION_END, nullptr, seq + 1});
	} catch (...) {
		outbox.pop_back();
		throw;
	}
	next_seq = seq + 1;
	session_ending = true;
	changed.notify_all();
	return seq;
}

void Link::EndSession() {
	std::lock_guard<std::mutex> guard(lock);
	if (closed || session_ending) {
		dropped_send = true;
		return;
	}
	session_ending = true;
	if (mux) {
		mux->EndSession();
		return;
	}
	outbox.push_back({MessageType::SESSION_END, nullptr, ++next_seq});
	changed.notify_all();
}

bool Link::ResetIfUnused() {
	shared_ptr<MuxStreamHandle> old_mux;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (next_seq != 0 || sent_after_mux || dropped_send || session_ending || externally_closed) {
			return false;
		}
		if (mux) {
			old_mux = std::move(mux);
			closed = false;
			pre_mux_count = 0;
			pre_mux_seq_shift = 0;
			pre_mux_dropped = false;
			session_end_written = false;
			write_error = nullptr;
			changed.notify_all();
			return true;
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
	bool connection_error = false;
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
	} catch (const std::exception &ex) {
		connection_error = ErrorData(ex).Type() == ExceptionType::CONNECTION;
		error = std::current_exception();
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
			// Use CloseInternal() rather than Close() so unexpected SESSION_END does not set externally_closed and
			// block ResetIfUnused() on a fresh retry.
			CloseInternal();
			if (writer.joinable()) {
				writer.join();
			}
			if (!local_ended) {
				error = std::make_exception_ptr(ConnectionException("the peer ended the session unexpectedly"));
			}
		}
	} else if (!error || connection_error) {
		// On clean peer EOF without SESSION_END or transport ConnectionException, close and join `writer` before
		// inspecting `write_error` so writer never outlives Run() or races write_error. Non-CONNECTION errors (such
		// as OutOfMemoryException) deliberately keep `writer` alive so callers can flush QUERY_FAILED/QUERY_STOPPED.
		CloseInternal();
		if (writer.joinable()) {
			writer.join();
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
	const std::chrono::milliseconds heartbeat_interval(MaxValue<uint32_t>(timeout_ms / 5, 1));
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
	shared_ptr<MuxStreamHandle> active_mux;
	{
		std::unique_lock<std::mutex> guard(lock);
		if (!mux) {
			changed.wait(guard, [this]() { return mux != nullptr || ((closed || outbox.empty()) && !writing); });
			if (!mux) {
				return;
			}
		}
		active_mux = mux;
	}
	active_mux->Flush();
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

void Link::Close(bool clean) {
	shared_ptr<MuxStreamHandle> active_mux;
	{
		std::lock_guard<std::mutex> guard(lock);
		externally_closed = true;
		closed = true;
		outbox.clear();
		active_mux = mux;
		changed.notify_all();
		if (stream) {
			stream->Close();
		}
	}
	if (active_mux) {
		active_mux->Close(clean);
	}
}

void Link::CloseAndWait() {
	shared_ptr<MuxStreamHandle> active_mux;
	{
		std::lock_guard<std::mutex> guard(lock);
		externally_closed = true;
		closed = true;
		outbox.clear();
		active_mux = mux;
		changed.notify_all();
		if (stream) {
			stream->Close();
		}
	}
	if (active_mux) {
		active_mux->CloseAndWait();
		return;
	}
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return !writing; });
}

bool Link::HasWritten(uint64_t seq) const {
	if (seq == 0) {
		return false;
	}
	shared_ptr<MuxStreamHandle> active_mux;
	uint64_t target_seq = seq;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!mux) {
			return written_seq >= seq;
		}
		if (seq <= pre_mux_count) {
			if (pre_mux_dropped) {
				return false;
			}
			target_seq = seq + pre_mux_seq_shift;
		}
		active_mux = mux;
	}
	return active_mux->HasWritten(target_seq);
}

bool Link::IsWriting() const {
	shared_ptr<MuxStreamHandle> active_mux;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!mux) {
			return writing;
		}
		active_mux = mux;
	}
	return active_mux->IsWriting();
}

bool Link::HasPending(MessageType type) const {
	shared_ptr<MuxStreamHandle> active_mux;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!mux) {
			return std::any_of(outbox.begin(), outbox.end(),
			                   [type](const OutgoingMessage &message) { return message.type == type; });
		}
		active_mux = mux;
	}
	return active_mux->HasPending(type);
}

} // namespace duckskein
} // namespace duckdb
