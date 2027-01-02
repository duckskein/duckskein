#include "duckskein/network/peer_multiplexer.hpp"

#include "duckdb/common/checksum.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/network/endpoint.hpp"

#include <algorithm>
#include <cstring>
#include <thread>

namespace duckdb {
namespace duckskein {

namespace {

void HashCombine(size_t &seed, size_t value) noexcept {
	seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6) + (seed >> 2);
}

bool IsHelloType(uint16_t type) {
	const auto m = static_cast<MessageType>(type);
	return m == MessageType::HELLO || m == MessageType::HELLO_REPLY;
}

void ValidateFramePayloadSize(const shared_ptr<const MemoryStream> &payload) {
	if (payload && payload->GetPosition() > TcpStream::MAX_FRAME_PAYLOAD_BYTES) {
		ThrowDuckSkeinError(
		    DuckSkeinErrorClass::EXCHANGE_FAILED, "MESSAGE_TOO_LARGE",
		    StringUtil::Format("a row or a message has %s, but at most %s can be sent",
		                       StringUtil::BytesToHumanReadableString(payload->GetPosition()),
		                       StringUtil::BytesToHumanReadableString(TcpStream::MAX_FRAME_PAYLOAD_BYTES)));
	}
}

} // namespace

//===--------------------------------------------------------------------===//
// MuxStreamHandle
//===--------------------------------------------------------------------===//

MuxStreamHandle::MuxStreamHandle(shared_ptr<MuxConnection> connection_p, uint64_t stream_id_p, Allocator &allocator_p,
                                 uint32_t timeout_ms_p, message_cb_t on_message_p, close_cb_t on_closed_p,
                                 bool reused_connection_p, uint32_t peer_end_grace_ms_p, bool initially_connected)
    : connection(std::move(connection_p)), stream_id(stream_id_p), allocator(allocator_p), timeout_ms(timeout_ms_p),
      peer_end_grace_ms(peer_end_grace_ms_p), reused_connection(reused_connection_p),
      opened_at(std::chrono::steady_clock::now()), connected_before_close(initially_connected),
      on_message(std::move(on_message_p)), on_closed(std::move(on_closed_p)) {
}

MuxStreamHandle::~MuxStreamHandle() {
	Close();
}

void MuxStreamHandle::SetCallbacks(message_cb_t on_message_p, close_cb_t on_closed_p) {
	std::lock_guard<std::mutex> guard(lock);
	on_message = std::move(on_message_p);
	on_closed = std::move(on_closed_p);
}

uint64_t MuxStreamHandle::Send(MessageType type, shared_ptr<const MemoryStream> payload) {
	ValidateFramePayloadSize(payload);
	uint64_t seq = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || session_ending) {
			return 0;
		}
		seq = ++next_seq;
		outbox.push_back({type, std::move(payload), seq});
	}
	connection->NotifyWritable(stream_id);
	return seq;
}

uint64_t MuxStreamHandle::SendAndEndSession(MessageType type, shared_ptr<const MemoryStream> payload) {
	ValidateFramePayloadSize(payload);
	uint64_t seq = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || session_ending) {
			return 0;
		}
		seq = next_seq + 1;
		outbox.push_back({type, std::move(payload), seq});
		try {
			outbox.push_back({MessageType::SESSION_END, nullptr, seq + 1});
		} catch (...) {
			outbox.pop_back();
			throw;
		}
		next_seq = seq + 1;
		session_ending = true;
	}
	connection->NotifyWritable(stream_id);
	return seq;
}

void MuxStreamHandle::EndSession() {
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed || session_ending) {
			return;
		}
		session_ending = true;
		outbox.push_back({MessageType::SESSION_END, nullptr, ++next_seq});
	}
	connection->NotifyWritable(stream_id);
}

void MuxStreamHandle::Flush() {
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return (closed || outbox.empty()) && !writing; });
}

void MuxStreamHandle::Close(bool clean) {
	bool should_detach = false;
	bool unclean = false;
	bool ever_sent = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (!closed) {
			closed = true;
			outbox.clear();
			should_detach = true;
			ever_sent = written_seq > 0 || writing;
			unclean = !clean && !(session_end_written && peer_session_ended);
		}
		changed.notify_all();
	}
	if (should_detach) {
		connection->DetachStream(stream_id, unclean, ErrorData(), ever_sent);
	}
}

void MuxStreamHandle::CloseAndWait() {
	Close();
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return !writing; });
}

bool MuxStreamHandle::HasWritten(uint64_t seq) const {
	std::lock_guard<std::mutex> guard(lock);
	return seq != 0 && written_seq >= seq;
}

bool MuxStreamHandle::IsWriting() const {
	std::lock_guard<std::mutex> guard(lock);
	return writing;
}

bool MuxStreamHandle::IsClosed() const {
	std::lock_guard<std::mutex> guard(lock);
	return closed;
}

bool MuxStreamHandle::HasPending(MessageType type) const {
	std::lock_guard<std::mutex> guard(lock);
	return std::any_of(outbox.begin(), outbox.end(), [type](const OutgoingMessage &msg) { return msg.type == type; });
}

ErrorData MuxStreamHandle::WaitClosed() {
	std::unique_lock<std::mutex> guard(lock);
	changed.wait(guard, [this]() { return close_delivered; });
	return close_error;
}

void MuxStreamHandle::DeliverMessage(MessageType type, AllocatedData payload) {
	message_cb_t cb;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed) {
			return;
		}
		cb = on_message;
	}
	if (cb) {
		cb(type, std::move(payload));
	}
}

void MuxStreamHandle::DeliverClosed(const ErrorData &error) noexcept {
	close_cb_t cb;
	{
		std::lock_guard<std::mutex> guard(lock);
		closed = true;
		outbox.clear();
		// Do not clear `writing` here: if a frame is actively mid-write on MuxConnection, PumpWrites() or OnClosed()
		// owns clearing `writing` via MarkWritten() / AbortInFlightWrite() so CloseAndWait()/HasWritten() remain exact.
		if (close_delivered) {
			changed.notify_all();
			return;
		}
		close_delivered = true;
		try {
			close_error = error;
		} catch (...) {
		}
		cb = std::move(on_closed);
		on_message = nullptr;
	}
	changed.notify_all();
	if (cb) {
		MuxStreamCloseInfo info {ErrorData(), reused_connection,
		                         connected_before_close.load(std::memory_order_acquire)};
		try {
			info.error = error;
		} catch (...) {
		}
		try {
			cb(info);
		} catch (...) {
		}
	}
}

bool MuxStreamHandle::PopNextOutgoing(OutgoingMessage &out) {
	std::lock_guard<std::mutex> guard(lock);
	if (closed || outbox.empty()) {
		return false;
	}
	out = std::move(outbox.front());
	outbox.pop_front();
	writing = true;
	return true;
}

void MuxStreamHandle::MarkWritten(uint64_t seq, bool is_session_end) {
	std::lock_guard<std::mutex> guard(lock);
	if (seq != 0) {
		written_seq = seq;
	}
	writing = false;
	if (is_session_end) {
		session_end_written = true;
	}
	changed.notify_all();
}

void MuxStreamHandle::AbortInFlightWrite() {
	std::lock_guard<std::mutex> guard(lock);
	writing = false;
	changed.notify_all();
}

//===--------------------------------------------------------------------===//
// MuxConnection
//===--------------------------------------------------------------------===//

MuxConnection::MuxConnection(weak_ptr<IoReactor> reactor_p, unique_ptr<TcpStream> tcp_p, bool is_server_p,
                             std::chrono::milliseconds idle_ttl_p, uint32_t handshake_timeout_ms_p,
                             Allocator *server_allocator_p, new_stream_cb_t on_new_stream_p,
                             conn_closed_cb_t on_conn_closed_p, idx_t max_streams_p,
                             unmatched_oom_cb_t on_unmatched_oom_p, string peer_name_override)
    : weak_reactor(std::move(reactor_p)), tcp(std::move(tcp_p)),
      peer_name(tcp ? tcp->PeerName() : std::move(peer_name_override)), is_server(is_server_p), idle_ttl(idle_ttl_p),
      handshake_timeout_ms(handshake_timeout_ms_p), server_allocator(server_allocator_p),
      on_new_stream(std::move(on_new_stream_p)), on_conn_closed(std::move(on_conn_closed_p)),
      on_unmatched_oom(std::move(on_unmatched_oom_p)), max_streams(max_streams_p) {
	const auto now = std::chrono::steady_clock::now();
	created_at = now;
	idle_since = now;
	last_recv_at = now;
	last_write_at = now;
	if (tcp && !tcp->IsConnectPending() && !tcp->NeedsHandshake()) {
		transport_ready.store(true, std::memory_order_release);
	}
}

MuxConnection::~MuxConnection() = default;

bool MuxConnection::Start() {
	const auto fail_unregistered = [&]() {
		closed.store(true, std::memory_order_release);
		{
			std::lock_guard<std::mutex> guard(lock);
			streams.clear();
			ready_streams.clear();
			in_ready_queue.clear();
			one_shot_outbox.clear();
		}
		if (tcp) {
			tcp->Close();
		}
		return false;
	};
	auto reactor = weak_reactor.lock();
	if (!reactor) {
		return fail_unregistered();
	}
	uint64_t handle = 0;
	try {
		handle = reactor->Register(shared_from_this());
	} catch (...) {
		return fail_unregistered();
	}
	if (handle == 0) {
		return fail_unregistered();
	}
	bool has_pending_write = false;
	bool dial_ready = false;
	{
		// Publish reactor_handle under `lock` with seq_cst so concurrent RequestClose()/Retire() (seq_cst) and
		// NotifyWritable()/SendOneShotReply()/CompleteAsyncDial() (under `lock`) never suffer a lost wakeup.
		std::lock_guard<std::mutex> guard(lock);
		reactor_handle.store(handle, std::memory_order_seq_cst);
		has_pending_write = !ready_streams.empty() || !one_shot_outbox.empty();
		dial_ready = dial_completed;
	}
	if (close_requested.load(std::memory_order_seq_cst)) {
		// Registration already succeeded, so IoReactor is guaranteed to run OnClosed() on the shard thread; return true
		// so owners (e.g. WorkerServer) keep tracking this connection until OnClosed() completes.
		RemoveReactorNoThrow(handle);
		return true;
	}
	if (has_pending_write || dial_ready || retire_when_idle.load(std::memory_order_seq_cst)) {
		NotifyReactorNoThrow(handle);
	}
	return true;
}

void MuxConnection::CompleteAsyncDial(unique_ptr<TcpStream> connected_tcp, ErrorData error) noexcept {
	uint64_t handle = 0;
	bool drop_tcp = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed.load(std::memory_order_acquire) || close_requested.load(std::memory_order_acquire)) {
			drop_tcp = true;
		} else {
			dial_tcp = std::move(connected_tcp);
			try {
				dial_error = std::move(error);
			} catch (...) {
			}
			dial_completed = true;
			handle = reactor_handle.load(std::memory_order_seq_cst);
		}
	}
	if (drop_tcp) {
		if (connected_tcp) {
			connected_tcp->Close();
		}
		return;
	}
	NotifyReactorNoThrow(handle);
}

void MuxConnection::EnqueueReadyLocked(uint64_t stream_id) {
	if (in_ready_queue.insert(stream_id).second) {
		try {
			ready_streams.push_back(stream_id);
		} catch (...) {
			in_ready_queue.erase(stream_id);
			throw;
		}
	}
}

void MuxConnection::NotifyReactorNoThrow(uint64_t handle) noexcept {
	if (handle == 0) {
		return;
	}
	if (auto reactor = weak_reactor.lock()) {
		try {
			reactor->Notify(handle);
		} catch (...) {
			// Best-effort wakeup under OOM: never throw after connection/stream state is committed.
		}
	}
}

void MuxConnection::RemoveReactorNoThrow(uint64_t handle) noexcept {
	if (handle == 0) {
		return;
	}
	if (auto reactor = weak_reactor.lock()) {
		try {
			reactor->Remove(handle);
		} catch (...) {
			// Best-effort remove under OOM: close_requested is already set so the next shard tick closes it.
		}
	}
}

void MuxConnection::RequestClose() noexcept {
	close_requested.store(true, std::memory_order_seq_cst);
	RemoveReactorNoThrow(reactor_handle.load(std::memory_order_seq_cst));
}

void MuxConnection::Retire() noexcept {
	retire_when_idle.store(true, std::memory_order_seq_cst);
	if (IsIdle()) {
		RequestClose();
		return;
	}
	// Wake the shard thread so OnWakeup()/PumpWrites() observe `retire_when_idle` immediately after any concurrent
	// in-flight write completes (eliminates ARM64/all-CPU store-load race between Retire() and PumpWrites()).
	NotifyReactorNoThrow(reactor_handle.load(std::memory_order_seq_cst));
}

shared_ptr<MuxStreamHandle> MuxConnection::OpenStream(Allocator &allocator, uint32_t timeout_ms,
                                                      MuxStreamHandle::message_cb_t on_message,
                                                      MuxStreamHandle::close_cb_t on_closed, bool reused_flag,
                                                      MessageType initial_type,
                                                      shared_ptr<const MemoryStream> initial_payload, bool send_initial,
                                                      uint32_t peer_end_grace_ms) {
	if (send_initial) {
		ValidateFramePayloadSize(initial_payload);
	}
	if (closed.load(std::memory_order_acquire) || close_requested.load(std::memory_order_acquire) ||
	    retire_when_idle.load(std::memory_order_acquire)) {
		return nullptr;
	}
	const uint64_t sid = next_stream_id.fetch_add(1, std::memory_order_relaxed);
	auto stream = make_shared_ptr<MuxStreamHandle>(shared_from_this(), sid, allocator, timeout_ms,
	                                               std::move(on_message), std::move(on_closed), reused_flag,
	                                               peer_end_grace_ms, transport_ready.load(std::memory_order_acquire));
	// Enqueue initial frame into stream before locking MuxConnection::lock so we never nest both locks.
	if (send_initial) {
		std::lock_guard<std::mutex> sguard(stream->lock);
		stream->outbox.push_back({initial_type, std::move(initial_payload), ++stream->next_seq});
	}
	bool notify = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed.load(std::memory_order_acquire) || close_requested.load(std::memory_order_acquire) ||
		    retire_when_idle.load(std::memory_order_acquire) || streams.size() >= max_streams) {
			return nullptr;
		}
		if (transport_ready.load(std::memory_order_acquire)) {
			stream->connected_before_close.store(true, std::memory_order_release);
		}
		streams.emplace(sid, stream);
		if (send_initial) {
			try {
				EnqueueReadyLocked(sid);
			} catch (...) {
				streams.erase(sid);
				throw;
			}
			notify = true;
		}
	}
	if (notify) {
		NotifyReactorNoThrow(reactor_handle.load(std::memory_order_acquire));
	}
	return stream;
}

void MuxConnection::SendOneShotReply(uint64_t stream_id, MessageType type, shared_ptr<const MemoryStream> payload,
                                     bool close_after_write) {
	ValidateFramePayloadSize(payload);
	if (closed.load(std::memory_order_acquire)) {
		return;
	}
	uint64_t handle = 0;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed.load(std::memory_order_acquire)) {
			return;
		}
		one_shot_outbox.push_back(
		    {stream_id, type, std::move(payload), close_after_write, std::chrono::steady_clock::now()});
		handle = reactor_handle.load(std::memory_order_relaxed);
	}
	NotifyReactorNoThrow(handle);
}

bool MuxConnection::IsUsable() const {
	if (closed.load(std::memory_order_acquire) || close_requested.load(std::memory_order_acquire) ||
	    retire_when_idle.load(std::memory_order_acquire)) {
		return false;
	}
	std::lock_guard<std::mutex> guard(lock);
	return streams.size() < max_streams;
}

bool MuxConnection::IsIdle() const {
	std::lock_guard<std::mutex> guard(lock);
	return streams.empty() && one_shot_outbox.empty() && !active_write.load(std::memory_order_acquire);
}

bool MuxConnection::IsClosing() const {
	return closed.load(std::memory_order_acquire) || close_requested.load(std::memory_order_acquire) ||
	       retire_when_idle.load(std::memory_order_acquire);
}

bool MuxConnection::HasReceivedFirstFrame() const {
	std::lock_guard<std::mutex> guard(lock);
	return has_received_first_frame;
}

std::chrono::steady_clock::time_point MuxConnection::IdleSince() const {
	std::lock_guard<std::mutex> guard(lock);
	return idle_since;
}

idx_t MuxConnection::ActiveStreamCount() const {
	std::lock_guard<std::mutex> guard(lock);
	return streams.size();
}

void MuxConnection::NotifyWritable(uint64_t stream_id) noexcept {
	if (closed.load(std::memory_order_acquire)) {
		return;
	}
	uint64_t handle = 0;
	bool close_conn = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (closed.load(std::memory_order_acquire) || streams.count(stream_id) == 0) {
			return;
		}
		try {
			EnqueueReadyLocked(stream_id);
		} catch (...) {
			close_conn = true;
		}
		handle = reactor_handle.load(std::memory_order_relaxed);
	}
	if (close_conn) {
		RequestClose();
		return;
	}
	NotifyReactorNoThrow(handle);
}

void MuxConnection::DetachStream(uint64_t stream_id, bool unclean, const ErrorData &error, bool ever_sent) noexcept {
	shared_ptr<MuxStreamHandle> stream;
	bool should_close_conn = false;
	bool notify_write = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		const auto it = streams.find(stream_id);
		if (it != streams.end()) {
			stream = std::move(it->second);
			streams.erase(it);
		}
		in_ready_queue.erase(stream_id);
		if (streams.empty()) {
			idle_since = std::chrono::steady_clock::now();
		}
		auto enqueue_session_end = [&]() noexcept {
			try {
				one_shot_outbox.push_back(
				    {stream_id, MessageType::SESSION_END, nullptr, false, std::chrono::steady_clock::now()});
				notify_write = true;
			} catch (...) {
				// Fall back to tearing down the TCP connection if outbox allocation fails under OOM.
				should_close_conn = true;
			}
		};
		if (unclean && stream) {
			if (is_server) {
				if (stream_id != 0) {
					// Notify the Coordinator/peer that this multiplexed stream aborted (e.g. severe OOM fallback in
					// ReportError) without disturbing sibling streams sharing this persistent connection.
					enqueue_session_end();
				} else {
					should_close_conn = true;
				}
			} else if (ever_sent && stream_id != 0) {
				// Only emit SESSION_END or tear down the connection when at least one frame for this stream actually
				// reached the wire (or is mid-write); aborting an unwritten stream must never inject SESSION_END ahead
				// of a sibling stream's opening frame on a fresh connection.
				if (!streams.empty()) {
					// Keep sibling multiplexed streams alive; notify peer that only this stream aborted.
					enqueue_session_end();
				} else if (one_shot_outbox.empty() && !active_write.load(std::memory_order_acquire)) {
					// No sibling streams or in-flight write: tear down the aborted client connection cleanly so the
					// peer observes EOF immediately and subsequent queries dial fresh without stale unread frames.
					should_close_conn = true;
				} else {
					// Let the in-flight frame finish writing, then close immediately.
					retire_when_idle.store(true, std::memory_order_release);
					notify_write = true;
				}
			} else if (retire_when_idle.load(std::memory_order_acquire) && streams.empty() && one_shot_outbox.empty() &&
			           !active_write.load(std::memory_order_acquire)) {
				should_close_conn = true;
			}
		} else if (retire_when_idle.load(std::memory_order_acquire) && streams.empty() && one_shot_outbox.empty() &&
		           !active_write.load(std::memory_order_acquire)) {
			should_close_conn = true;
		}
	}
	if (stream) {
		stream->DeliverClosed(error);
	}
	if (should_close_conn) {
		RequestClose();
		return;
	}
	if (notify_write || stream) {
		NotifyReactorNoThrow(reactor_handle.load(std::memory_order_acquire));
	}
}

int MuxConnection::Fd() const {
	return tcp ? tcp->NativeFd() : -1;
}

uint32_t MuxConnection::DesiredEvents() const {
	if (closed.load(std::memory_order_acquire) || close_requested.load(std::memory_order_acquire) || !tcp) {
		return 0;
	}
	if (tcp->IsConnectPending()) {
		return REACTOR_WRITE;
	}
	if (tcp->NeedsHandshake()) {
		uint32_t ev = 0;
		if (handshake_want_read) {
			ev |= REACTOR_READ;
		}
		if (handshake_want_write) {
			ev |= REACTOR_WRITE;
		}
		if (ev == 0) {
			ev = is_server ? REACTOR_READ : (REACTOR_READ | REACTOR_WRITE);
		}
		return ev;
	}
	uint32_t ev = REACTOR_READ;
	if ((has_active_write && !write_want_read) || read_want_write) {
		ev |= REACTOR_WRITE;
	} else if (!has_active_write) {
		std::lock_guard<std::mutex> guard(lock);
		if (!ready_streams.empty() || !one_shot_outbox.empty()) {
			ev |= REACTOR_WRITE;
		}
	}
	return ev;
}

bool MuxConnection::HasPendingRead() const {
	if (!tcp || closed.load(std::memory_order_acquire) || read_needs_socket || read_want_write ||
	    tcp->IsConnectPending() || tcp->NeedsHandshake()) {
		return false;
	}
	return tcp->HasPendingTlsRead();
}

std::chrono::steady_clock::time_point MuxConnection::NextDeadline() const {
	if (closed.load(std::memory_order_acquire)) {
		return std::chrono::steady_clock::time_point::max();
	}
	if (!tcp || tcp->IsConnectPending() || tcp->NeedsHandshake()) {
		return created_at + std::chrono::milliseconds(handshake_timeout_ms);
	}
	std::lock_guard<std::mutex> guard(lock);
	if (is_server && !has_received_first_frame) {
		const auto first_base = have_header ? MaxValue(created_at, last_recv_at) : created_at;
		return first_base + std::chrono::milliseconds(handshake_timeout_ms);
	}
	if (streams.empty()) {
		if (!one_shot_outbox.empty() || has_active_write) {
			const auto base =
			    !one_shot_outbox.empty() ? MaxValue(last_write_at, one_shot_outbox.front().enqueued_at) : last_write_at;
			return base + std::chrono::milliseconds(handshake_timeout_ms);
		}
		return idle_since + idle_ttl;
	}
	uint32_t min_timeout = DEFAULT_ACTIVE_TIMEOUT_MS;
	auto earliest = std::chrono::steady_clock::time_point::max();
	auto earliest_open = std::chrono::steady_clock::time_point::max();
	const auto progress_at = has_active_write ? MaxValue(last_recv_at, last_write_at) : last_recv_at;
	for (const auto &kv : streams) {
		min_timeout = MinValue<uint32_t>(min_timeout, kv.second->timeout_ms);
		const auto stream_recv_base = MaxValue(progress_at, kv.second->opened_at);
		earliest = MinValue(earliest, stream_recv_base + std::chrono::milliseconds(kv.second->timeout_ms));
		earliest_open = MinValue(earliest_open, kv.second->opened_at);
		std::lock_guard<std::mutex> sguard(kv.second->lock);
		if (kv.second->peer_session_ended && !kv.second->session_ending) {
			const auto grace_dl =
			    kv.second->peer_session_end_at + std::chrono::milliseconds(kv.second->peer_end_grace_ms);
			earliest = MinValue(earliest, grace_dl);
		}
	}
	// Only schedule a heartbeat timer when no write is already in flight or queued (prevents 100% CPU busy-spin
	// during write backpressure when OnTimer() cannot inject a heartbeat).
	if (!has_active_write && ready_streams.empty() && one_shot_outbox.empty()) {
		const auto hb_interval = MaxValue<uint32_t>(min_timeout / 5, 1);
		const auto hb_base = MaxValue(last_write_at, earliest_open);
		const auto hb_deadline = hb_base + std::chrono::milliseconds(hb_interval);
		earliest = MinValue(earliest, hb_deadline);
	}
	return earliest;
}

bool MuxConnection::AdvanceConnectAndHandshake() {
	if (tcp->IsConnectPending()) {
		const auto st = tcp->TryStepConnect();
		if (st == IoStatus::WANT_WRITE) {
			return true;
		}
		if (st == IoStatus::CLOSED) {
			return false;
		}
		last_recv_at = std::chrono::steady_clock::now();
		last_write_at = last_recv_at;
	}
	if (tcp->NeedsHandshake()) {
		const auto st = tcp->TryStepHandshake();
		if (st == IoStatus::WANT_READ) {
			handshake_want_read = true;
			handshake_want_write = false;
			return true;
		}
		if (st == IoStatus::WANT_WRITE) {
			handshake_want_read = false;
			handshake_want_write = true;
			return true;
		}
		if (st == IoStatus::CLOSED) {
			return false;
		}
		handshake_want_read = false;
		handshake_want_write = false;
		read_needs_socket = false;
		const auto now = std::chrono::steady_clock::now();
		last_recv_at = now;
		last_write_at = now;
	}
	if (!tcp->IsConnectPending() && !tcp->NeedsHandshake() && !transport_ready.load(std::memory_order_acquire)) {
		transport_ready.store(true, std::memory_order_release);
		std::lock_guard<std::mutex> guard(lock);
		for (auto &kv : streams) {
			kv.second->connected_before_close.store(true, std::memory_order_release);
		}
	}
	return true;
}

bool MuxConnection::BeginNextWrite() {
	if (has_active_write) {
		return true;
	}
	while (true) {
		// 1. Prioritize one-shot replies (HELLO_REPLY, connection-level HEARTBEAT, rejected QUERY_FAILED).
		OneShotFrame oneshot;
		bool have_oneshot = false;
		shared_ptr<MuxStreamHandle> stream;
		uint64_t sid = 0;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (!one_shot_outbox.empty()) {
				oneshot = std::move(one_shot_outbox.front());
				one_shot_outbox.pop_front();
				have_oneshot = true;
			} else {
				while (!ready_streams.empty()) {
					sid = ready_streams.front();
					ready_streams.pop_front();
					in_ready_queue.erase(sid);
					const auto it = streams.find(sid);
					if (it != streams.end()) {
						stream = it->second;
						break;
					}
				}
			}
		}
		if (have_oneshot) {
			const_data_ptr_t data = oneshot.payload ? oneshot.payload->GetData() : nullptr;
			const idx_t size = oneshot.payload ? oneshot.payload->GetPosition() : 0;
			TcpStream::EncodeFrameHeader(static_cast<uint16_t>(oneshot.type), oneshot.stream_id, data, size,
			                             write_header_buf);
			write_header_pos = 0;
			write_payload = std::move(oneshot.payload);
			write_payload_pos = 0;
			write_stream.reset();
			write_stream_id = oneshot.stream_id;
			write_seq = 0;
			write_is_session_end = false;
			write_is_one_shot = true;
			write_close_after = oneshot.close_after_write;
			last_write_at = std::chrono::steady_clock::now();
			has_active_write = true;
			active_write.store(true, std::memory_order_release);
			return true;
		}
		if (!stream) {
			return false;
		}
		MuxStreamHandle::OutgoingMessage msg;
		if (!stream->PopNextOutgoing(msg)) {
			// Stream had no pending frames left (e.g. closed); iterate to try another ready stream.
			continue;
		}
		// Install write_stream before any allocating queue operations so std::bad_alloc still lets OnClosed() call
		// AbortInFlightWrite() and never leaves stream->writing stuck true.
		const_data_ptr_t data = msg.payload ? msg.payload->GetData() : nullptr;
		const idx_t size = msg.payload ? msg.payload->GetPosition() : 0;
		TcpStream::EncodeFrameHeader(static_cast<uint16_t>(msg.type), sid, data, size, write_header_buf);
		write_header_pos = 0;
		write_payload = std::move(msg.payload);
		write_payload_pos = 0;
		write_stream = std::move(stream);
		write_stream_id = sid;
		write_seq = msg.seq;
		write_is_session_end = (msg.type == MessageType::SESSION_END);
		write_is_one_shot = false;
		write_close_after = false;
		last_write_at = std::chrono::steady_clock::now();
		has_active_write = true;
		active_write.store(true, std::memory_order_release);
		// If this stream still has more frames queued, push it to the back for fair round-robin scheduling.
		// Never hold stream->lock and MuxConnection::lock simultaneously.
		bool has_more = false;
		{
			std::lock_guard<std::mutex> sguard(write_stream->lock);
			has_more = !write_stream->closed && !write_stream->outbox.empty();
		}
		if (has_more) {
			std::lock_guard<std::mutex> guard(lock);
			if (streams.count(sid) > 0) {
				EnqueueReadyLocked(sid);
			}
		}
		return true;
	}
}

bool MuxConnection::PumpWrites() {
	write_want_read = false;
	// Returns 1 when `pos == len`, 0 to yield until writable/readable, or -1 to close the connection.
	auto write_span = [&](const_data_ptr_t data, idx_t len, idx_t &pos) -> int {
		while (pos < len) {
			idx_t written = 0;
			const auto st = tcp->TryWriteBytes(data + pos, len - pos, written);
			if (st == IoStatus::WANT_WRITE) {
				return 0;
			}
			if (st == IoStatus::WANT_READ) {
				write_want_read = true;
				return 0;
			}
			if (st == IoStatus::CLOSED) {
				return -1;
			}
			pos += written;
			last_write_at = std::chrono::steady_clock::now();
		}
		return 1;
	};
	constexpr idx_t MAX_FRAMES_PER_TICK = 64;
	for (idx_t frames = 0; frames < MAX_FRAMES_PER_TICK; frames++) {
		if (!BeginNextWrite()) {
			if (retire_when_idle.load(std::memory_order_acquire) && IsIdle()) {
				return false;
			}
			return true;
		}
		const int hdr_res = write_span(write_header_buf, TcpStream::FRAME_HEADER_BYTES, write_header_pos);
		if (hdr_res <= 0) {
			return hdr_res == 0;
		}
		const idx_t total_payload = write_payload ? write_payload->GetPosition() : 0;
		const int pay_res =
		    total_payload > 0 ? write_span(write_payload->GetData(), total_payload, write_payload_pos) : 1;
		if (pay_res <= 0) {
			return pay_res == 0;
		}
		// Frame finished writing cleanly!
		const uint64_t finished_sid = write_stream_id;
		const uint64_t finished_seq = write_seq;
		const bool finished_session_end = write_is_session_end;
		const bool was_one_shot = write_is_one_shot;
		const bool close_now = write_close_after;
		shared_ptr<MuxStreamHandle> stream = std::move(write_stream);
		write_payload.reset();
		has_active_write = false;
		active_write.store(false, std::memory_order_release);
		write_close_after = false;

		if (!was_one_shot) {
			if (stream) {
				// Always mark written on the owned in-flight handle even if CloseAndWait() already detached it.
				stream->MarkWritten(finished_seq, finished_session_end);
				if (finished_session_end) {
					bool both_ended = false;
					{
						std::lock_guard<std::mutex> sguard(stream->lock);
						both_ended = stream->peer_session_ended && stream->session_end_written;
					}
					if (both_ended) {
						DetachStream(finished_sid, false, ErrorData());
					}
				}
			}
		} else {
			if (close_now) {
				return false;
			}
			// Keep server idle keepalive fresh when serving one-shot replies such as HELLO_REPLY.
			std::lock_guard<std::mutex> guard(lock);
			if (streams.empty()) {
				idle_since = std::chrono::steady_clock::now();
			}
		}
		if (retire_when_idle.load(std::memory_order_acquire) && IsIdle()) {
			return false;
		}
	}
	return true;
}

bool MuxConnection::DeliverStreamError(uint64_t stream_id, const ErrorData &error) {
	shared_ptr<MuxStreamHandle> stream;
	bool should_close = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		const auto it = streams.find(stream_id);
		if (it != streams.end()) {
			stream = std::move(it->second);
			streams.erase(it);
		}
		in_ready_queue.erase(stream_id);
		if (streams.empty()) {
			idle_since = std::chrono::steady_clock::now();
			if (retire_when_idle.load(std::memory_order_acquire) && one_shot_outbox.empty() &&
			    !active_write.load(std::memory_order_acquire)) {
				should_close = true;
			}
		}
	}
	if (stream) {
		stream->DeliverClosed(error);
		if (should_close) {
			RequestClose();
		}
		return true;
	}
	return false;
}

bool MuxConnection::DispatchFrame(const FrameHeader &header, AllocatedData payload) {
	const auto type = static_cast<MessageType>(header.type);
	if (type == MessageType::HEARTBEAT) {
		return true;
	}
	uint64_t sid = header.stream_id;
	shared_ptr<MuxStreamHandle> target;
	bool is_new_server_stream = false;
	bool at_stream_limit = false;
	{
		std::lock_guard<std::mutex> guard(lock);
		if (sid != 0) {
			const auto it = streams.find(sid);
			if (it != streams.end()) {
				target = it->second;
			} else if (is_server) {
				is_new_server_stream = true;
				at_stream_limit =
				    (type != MessageType::HELLO && type != MessageType::STOP_QUERY && streams.size() >= max_streams);
			}
		} else {
			if (!is_server) {
				// Legacy single-stream mock peer replying with stream_id == 0.
				if (streams.size() == 1) {
					target = streams.begin()->second;
					sid = target->StreamId();
				} else if (streams.size() > 1) {
					throw ConnectionException("received stream_id=0 frame on a multiplexed connection with active "
					                          "streams");
				}
			} else {
				// Legacy single-stream client sending stream_id == 0.
				const auto it = streams.find(0);
				if (it != streams.end()) {
					target = it->second;
				} else {
					is_new_server_stream = true;
					at_stream_limit = (type != MessageType::HELLO && type != MessageType::STOP_QUERY &&
					                   streams.size() >= max_streams);
				}
			}
		}
	}
	if (is_new_server_stream) {
		if (!on_new_stream) {
			return false;
		}
		if (at_stream_limit) {
			// Reject only this logical stream without tearing down healthy sibling streams.
			if (on_unmatched_oom) {
				on_unmatched_oom(shared_from_this(), sid, type,
				                 ErrorData(ConnectionException("too many concurrent streams on connection")));
			} else if (sid != 0) {
				SendOneShotReply(sid, MessageType::SESSION_END);
			}
			return sid != 0;
		}
		auto created = on_new_stream(shared_from_this(), sid, type, std::move(payload));
		if (created) {
			bool reject_created = false;
			bool conn_closed = false;
			{
				std::lock_guard<std::mutex> guard(lock);
				conn_closed = closed.load(std::memory_order_acquire);
				if (conn_closed || created->IsClosed() || streams.size() >= max_streams) {
					reject_created = true;
				} else {
					try {
						streams.emplace(sid, created);
						has_received_first_frame = true;
					} catch (...) {
						reject_created = true;
						conn_closed = true;
					}
				}
			}
			if (reject_created) {
				// Strictly invoke DeliverClosed outside MuxConnection::lock to prevent ABBA/self-deadlocks.
				ErrorData reject_err;
				try {
					reject_err = ErrorData(ConnectionException("connection closing"));
				} catch (...) {
				}
				created->DeliverClosed(reject_err);
				if (!conn_closed) {
					if (sid != 0) {
						try {
							SendOneShotReply(sid, MessageType::SESSION_END);
						} catch (...) {
							return false;
						}
					} else {
						return false;
					}
				}
				return !conn_closed;
			}
			// Any Send() invoked during on_new_stream (or concurrently before streams.emplace) skipped NotifyWritable
			// because sid was not yet in `streams`; check outbox after emplace and flush immediately.
			bool has_pending_outbox = false;
			{
				std::lock_guard<std::mutex> sguard(created->lock);
				has_pending_outbox = !created->closed && !created->outbox.empty();
			}
			if (has_pending_outbox) {
				{
					std::lock_guard<std::mutex> guard(lock);
					if (streams.count(sid) > 0) {
						EnqueueReadyLocked(sid);
					}
				}
				if (!PumpWrites()) {
					return false;
				}
			}
		} else {
			// Only known control/probe frames promote a waiting server connection to idle keepalive.
			const bool known_protocol = type == MessageType::HELLO || type == MessageType::START_QUERY ||
			                            type == MessageType::JOIN_QUERY || type == MessageType::STOP_QUERY;
			std::lock_guard<std::mutex> guard(lock);
			if (known_protocol) {
				has_received_first_frame = true;
				if (streams.empty()) {
					idle_since = std::chrono::steady_clock::now();
				}
			} else if (!has_received_first_frame) {
				return false;
			}
		}
		return true;
	}
	if (!target) {
		// Late frame for an already-closed logical stream; ignore safely to keep sibling streams alive.
		return true;
	}
	if (type == MessageType::SESSION_END) {
		bool both_ended = false;
		bool local_ended = false;
		uint32_t grace_ms = 0;
		{
			std::lock_guard<std::mutex> sguard(target->lock);
			target->peer_session_ended = true;
			target->peer_session_end_at = std::chrono::steady_clock::now();
			local_ended = target->session_ending;
			both_ended = target->session_end_written;
			grace_ms = target->peer_end_grace_ms;
		}
		if (both_ended) {
			DetachStream(sid, false, ErrorData());
		} else if (!local_ended && grace_ms == 0) {
			DeliverStreamError(sid, ErrorData(ConnectionException("the peer ended the session unexpectedly")));
		}
		return true;
	}
	target->DeliverMessage(type, std::move(payload));
	return true;
}

bool MuxConnection::PumpReads() {
	read_want_write = false;
	read_needs_socket = false;
	// Returns 1 on progress, 0 to yield until readable/writable, or -1 on clean frame-boundary EOF.
	auto read_step = [&](data_ptr_t dst, idx_t want, idx_t &pos, bool allow_clean_eof) -> int {
		idx_t got = 0;
		const auto st = tcp->TryReadBytes(dst, want, got);
		if (st == IoStatus::WANT_READ) {
			read_needs_socket = true;
			return 0;
		}
		if (st == IoStatus::WANT_WRITE) {
			read_want_write = true;
			read_needs_socket = true;
			return 0;
		}
		if (st == IoStatus::CLOSED) {
			if (allow_clean_eof) {
				return -1;
			}
			throw ConnectionException("the connection to " + peer_name +
			                          " failed: it ended in the middle of a message");
		}
		pos += got;
		last_recv_at = std::chrono::steady_clock::now();
		return 1;
	};
	constexpr idx_t MAX_FRAMES_PER_TICK = 64;
	for (idx_t frames = 0; frames < MAX_FRAMES_PER_TICK; frames++) {
		if (!have_header) {
			while (read_header_pos < TcpStream::FRAME_HEADER_BYTES) {
				const int r = read_step(read_header_buf + read_header_pos,
				                        TcpStream::FRAME_HEADER_BYTES - read_header_pos, read_header_pos,
				                        /*allow_clean_eof=*/read_header_pos == 0);
				if (r <= 0) {
					return r == 0;
				}
			}
			const uint16_t raw_type = Load<uint16_t>(read_header_buf + 6);
			const idx_t max_bytes =
			    IsHelloType(raw_type) ? MAX_HELLO_PAYLOAD_BYTES : TcpStream::MAX_FRAME_PAYLOAD_BYTES;
			if (!TcpStream::DecodeFrameHeader(read_header_buf, max_bytes, current_header)) {
				throw ConnectionException("the connection to " + peer_name +
				                          " failed: this is not a message of this version");
			}
			have_header = true;
			read_header_pos = 0;
			read_payload_pos = 0;
			read_payload_cap = 0;
			read_payload_buf.Reset();
			draining_oom = false;
			draining_unknown = false;
			oom_drain_error = ErrorData();
		}

		// Determine allocator for this frame's payload (small control frames use DefaultAllocator; larger payloads use
		// the target stream's BufferAllocator or server DatabaseInstance's BufferAllocator). On client connections,
		// frames for unknown/closed streams are drained into a stack buffer with zero heap allocation.
		if (current_header.payload_bytes > 0) {
			Allocator *owner = &Allocator::DefaultAllocator();
			if (!draining_oom && !draining_unknown) {
				shared_ptr<MuxStreamHandle> target;
				bool ambiguous_legacy_sid = false;
				{
					std::lock_guard<std::mutex> guard(lock);
					const auto it = streams.find(current_header.stream_id);
					if (it != streams.end()) {
						target = it->second;
					} else if (!is_server && current_header.stream_id == 0) {
						if (streams.size() == 1) {
							target = streams.begin()->second;
						} else if (streams.size() > 1) {
							ambiguous_legacy_sid = true;
						}
					}
				}
				if (ambiguous_legacy_sid) {
					throw ConnectionException("received stream_id=0 frame on a multiplexed connection with active "
					                          "streams");
				}
				if (!is_server && !target) {
					// Late frame for an already-closed client stream: drain without allocating outside BufferManager.
					read_payload_buf.Reset();
					read_payload_cap = 0;
					draining_unknown = true;
				} else if (current_header.payload_bytes > TcpStream::MAX_CONTROL_PAYLOAD_BYTES) {
					if (target) {
						owner = &target->allocator;
					} else if (is_server) {
						if (!server_allocator) {
							return false;
						}
						owner = server_allocator;
					}
				}
			}

			while (read_payload_pos < current_header.payload_bytes) {
				if (draining_oom || draining_unknown) {
					data_t scratch[4096];
					const idx_t want =
					    MinValue<idx_t>(sizeof(scratch), current_header.payload_bytes - read_payload_pos);
					if (read_step(scratch, want, read_payload_pos, /*allow_clean_eof=*/false) == 0) {
						return true;
					}
					continue;
				}

				// Allocate / grow buffer incrementally ONLY as bytes arrive on the socket!
				if (read_payload_pos == read_payload_cap) {
					const idx_t next_cap =
					    read_payload_cap == 0
					        ? MinValue<idx_t>(current_header.payload_bytes, TcpStream::INITIAL_READ_BUFFER_BYTES)
					        : MinValue<idx_t>(current_header.payload_bytes, read_payload_cap * 2);
					try {
						AllocatedData grown = owner->Allocate(next_cap);
						if (read_payload_pos > 0) {
							memcpy(grown.get(), read_payload_buf.get(), read_payload_pos);
						}
						read_payload_buf = std::move(grown);
						read_payload_cap = next_cap;
					} catch (const std::exception &ex) {
						// Isolate OOM to this single frame/stream: drop buffer and drain remaining wire bytes so
						// sibling multiplexed streams stay completely intact.
						read_payload_buf.Reset();
						read_payload_cap = 0;
						draining_oom = true;
						oom_drain_error = ErrorData(ex);
						continue;
					}
				}
				if (read_step(read_payload_buf.get() + read_payload_pos, read_payload_cap - read_payload_pos,
				              read_payload_pos, /*allow_clean_eof=*/false) == 0) {
					return true;
				}
			}
		}

		// Complete frame received (or drained after OOM / closed client stream).
		const FrameHeader finished_header = current_header;
		AllocatedData finished_payload = std::move(read_payload_buf);
		const bool was_oom = draining_oom;
		const bool was_unknown = draining_unknown;
		const ErrorData oom_err = std::move(oom_drain_error);
		have_header = false;
		read_payload_pos = 0;
		read_payload_cap = 0;
		draining_oom = false;
		draining_unknown = false;

		if (was_unknown) {
			continue;
		}
		if (was_oom) {
			uint64_t err_sid = finished_header.stream_id;
			if (!is_server && err_sid == 0) {
				std::lock_guard<std::mutex> guard(lock);
				if (streams.size() == 1) {
					err_sid = streams.begin()->first;
				}
			}
			if (!DeliverStreamError(err_sid, oom_err) && on_unmatched_oom) {
				on_unmatched_oom(shared_from_this(), err_sid, static_cast<MessageType>(finished_header.type), oom_err);
			}
			continue;
		}
		if (Checksum(finished_payload.get(), finished_header.payload_bytes) != finished_header.checksum) {
			throw ConnectionException("the connection to " + peer_name + " failed: a message was damaged on the way");
		}
		if (!DispatchFrame(finished_header, std::move(finished_payload))) {
			return false;
		}
	}
	return true;
}

bool MuxConnection::OnReadable() {
	if (close_requested.load(std::memory_order_acquire)) {
		return false;
	}
	read_needs_socket = false;
	if (tcp->IsConnectPending() || tcp->NeedsHandshake()) {
		if (!AdvanceConnectAndHandshake()) {
			return false;
		}
		if (tcp->IsConnectPending() || tcp->NeedsHandshake()) {
			return true;
		}
		if (!PumpWrites()) {
			return false;
		}
	}
	if (write_want_read && !PumpWrites()) {
		return false;
	}
	return PumpReads();
}

bool MuxConnection::OnWritable() {
	if (close_requested.load(std::memory_order_acquire)) {
		return false;
	}
	if (tcp->IsConnectPending() || tcp->NeedsHandshake()) {
		if (!AdvanceConnectAndHandshake()) {
			return false;
		}
		if (tcp->IsConnectPending() || tcp->NeedsHandshake()) {
			return true;
		}
	}
	if (read_want_write && !PumpReads()) {
		return false;
	}
	return PumpWrites();
}

bool MuxConnection::OnWakeup() {
	if (close_requested.load(std::memory_order_acquire)) {
		return false;
	}
	if (!tcp) {
		unique_ptr<TcpStream> ready_tcp;
		ErrorData err;
		bool ready = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (dial_completed) {
				ready_tcp = std::move(dial_tcp);
				err = std::move(dial_error);
				ready = true;
			}
		}
		if (!ready) {
			return !(retire_when_idle.load(std::memory_order_acquire) && IsIdle());
		}
		if (err.HasError()) {
			err.Throw();
		}
		tcp = std::move(ready_tcp);
		const auto now = std::chrono::steady_clock::now();
		last_recv_at = now;
		last_write_at = now;
		if (!tcp->IsConnectPending() && !tcp->NeedsHandshake()) {
			transport_ready.store(true, std::memory_order_release);
			{
				std::lock_guard<std::mutex> guard(lock);
				for (auto &kv : streams) {
					kv.second->connected_before_close.store(true, std::memory_order_release);
				}
			}
			return PumpWrites();
		}
		return true;
	}
	if (retire_when_idle.load(std::memory_order_acquire) && IsIdle()) {
		return false;
	}
	if (tcp->IsConnectPending() || tcp->NeedsHandshake()) {
		return true;
	}
	return PumpWrites();
}

bool MuxConnection::OnTimer(std::chrono::steady_clock::time_point now) {
	if (close_requested.load(std::memory_order_acquire)) {
		return false;
	}
	if (!tcp || tcp->IsConnectPending() || tcp->NeedsHandshake()) {
		if (now >= created_at + std::chrono::milliseconds(handshake_timeout_ms)) {
			throw ConnectionException(
			    "the connection to " + peer_name +
			    StringUtil::Format(" failed: handshake did not finish within %u ms", handshake_timeout_ms));
		}
		return true;
	}
	bool empty = false;
	bool has_pending_oneshot = false;
	std::chrono::steady_clock::time_point oneshot_base = last_write_at;
	bool first_missing = false;
	uint32_t min_timeout = DEFAULT_ACTIVE_TIMEOUT_MS;
	auto earliest_open = std::chrono::steady_clock::time_point::max();
	idx_t active_stream_count = 0;
	vector<uint64_t> expired_peer_ends;
	vector<pair<uint64_t, uint32_t>> expired_recv_streams;
	{
		std::lock_guard<std::mutex> guard(lock);
		empty = streams.empty();
		has_pending_oneshot = !one_shot_outbox.empty() || has_active_write;
		if (!one_shot_outbox.empty()) {
			oneshot_base = MaxValue(last_write_at, one_shot_outbox.front().enqueued_at);
		}
		first_missing = is_server && !has_received_first_frame;
		active_stream_count = streams.size();
		const auto progress_at = has_active_write ? MaxValue(last_recv_at, last_write_at) : last_recv_at;
		for (const auto &kv : streams) {
			min_timeout = MinValue<uint32_t>(min_timeout, kv.second->timeout_ms);
			earliest_open = MinValue(earliest_open, kv.second->opened_at);
			// Measure each stream's progress from Max(progress_at, opened_at) so active streaming writes and newly
			// opened streams never inherit stale silence while stalled connections still time out cleanly.
			const auto stream_recv_base = MaxValue(progress_at, kv.second->opened_at);
			if (now - stream_recv_base >= std::chrono::milliseconds(kv.second->timeout_ms)) {
				expired_recv_streams.emplace_back(kv.first, kv.second->timeout_ms);
			}
			std::lock_guard<std::mutex> sguard(kv.second->lock);
			if (kv.second->peer_session_ended && !kv.second->session_ending &&
			    now >= kv.second->peer_session_end_at + std::chrono::milliseconds(kv.second->peer_end_grace_ms)) {
				expired_peer_ends.push_back(kv.first);
			}
		}
	}
	for (const auto sid : expired_peer_ends) {
		DeliverStreamError(sid, ErrorData(ConnectionException("the peer ended the session unexpectedly")));
	}
	if (first_missing) {
		const auto first_base = have_header ? MaxValue(created_at, last_recv_at) : created_at;
		if (now >= first_base + std::chrono::milliseconds(handshake_timeout_ms)) {
			return false;
		}
		return true;
	}
	if (empty) {
		if (has_pending_oneshot) {
			if (now >= oneshot_base + std::chrono::milliseconds(handshake_timeout_ms)) {
				return false;
			}
			return true;
		}
		if (now >= IdleSince() + idle_ttl) {
			return false;
		}
		return true;
	}
	if (!expired_recv_streams.empty()) {
		if (expired_recv_streams.size() == active_stream_count) {
			// Every active stream on this connection timed out: tear down the dead TCP connection.
			const uint32_t reported_ms = expired_recv_streams.front().second;
			throw ConnectionException("the connection to " + peer_name +
			                          StringUtil::Format(" failed: no progress for %u ms", reported_ms));
		}
		// Only a shorter-timeout stream (e.g., 1s HELLO probe) expired while longer-timeout query streams are still
		// within their budget: fail only the expired stream(s) without disrupting sibling streams.
		for (const auto &entry : expired_recv_streams) {
			DeliverStreamError(entry.first, ErrorData(ConnectionException(
			                                    "the connection to " + peer_name +
			                                    StringUtil::Format(" failed: no progress for %u ms", entry.second))));
		}
	}
	const auto hb_interval = std::chrono::milliseconds(MaxValue<uint32_t>(min_timeout / 5, 1));
	const auto hb_base = MaxValue(last_write_at, earliest_open);
	if (now >= hb_base + hb_interval && !has_active_write) {
		bool queued_hb = false;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (one_shot_outbox.empty() && ready_streams.empty()) {
				one_shot_outbox.push_back({0, MessageType::HEARTBEAT, nullptr, false, now});
				queued_hb = true;
			}
		}
		if (queued_hb && !PumpWrites()) {
			return false;
		}
	}
	return true;
}

void MuxConnection::OnFdSwapped() {
	if (tcp) {
		tcp->CloseRetiredFd();
	}
}

void MuxConnection::OnClosed(const ErrorData &error) {
	closed.store(true, std::memory_order_release);
	read_payload_buf.Reset();
	write_payload.reset();
	has_active_write = false;
	active_write.store(false, std::memory_order_release);
	shared_ptr<MuxStreamHandle> aborted_write = std::move(write_stream);

	unordered_map<uint64_t, shared_ptr<MuxStreamHandle>> active;
	unique_ptr<TcpStream> pending_dial_tcp;
	{
		std::lock_guard<std::mutex> guard(lock);
		active.swap(streams);
		ready_streams.clear();
		in_ready_queue.clear();
		one_shot_outbox.clear();
		pending_dial_tcp = std::move(dial_tcp);
	}
	if (pending_dial_tcp) {
		pending_dial_tcp->Close();
	}
	if (aborted_write) {
		aborted_write->AbortInFlightWrite();
	}
	ErrorData stream_err;
	try {
		stream_err =
		    error.HasError() ? error : ErrorData(ConnectionException("the connection to " + peer_name + " was closed"));
	} catch (...) {
	}
	for (auto &kv : active) {
		kv.second->DeliverClosed(stream_err);
	}
	if (tcp) {
		tcp->Close();
		tcp->CloseRetiredFd();
	}
	if (on_conn_closed) {
		try {
			on_conn_closed(*this);
		} catch (const std::exception &) {
		}
	}
}

//===--------------------------------------------------------------------===//
// PeerMultiplexer
//===--------------------------------------------------------------------===//

size_t PeerMultiplexer::ChannelKeyHash::operator()(const ChannelKey &key) const noexcept {
	size_t seed = std::hash<string> {}(key.endpoint);
	HashCombine(seed, std::hash<string> {}(key.tls_cert_path));
	HashCombine(seed, std::hash<string> {}(key.tls_key_path));
	HashCombine(seed, std::hash<string> {}(key.tls_ca_path));
	HashCombine(seed, std::hash<bool> {}(key.insecure_plaintext));
	return seed;
}

PeerMultiplexer::ChannelKey PeerMultiplexer::MakeKey(const string &endpoint, const TransportSettings &settings) {
	return ChannelKey {endpoint, settings.tls_cert_path, settings.tls_key_path, settings.tls_ca_path,
	                   settings.insecure_plaintext};
}

// Bounded off-reactor worker pool for asynchronous DNS resolution (`::getaddrinfo`) + non-blocking socket dial so
// IoReactor shard threads never block on DNS resolution.
struct PeerMultiplexer::AsyncDnsPool {
	static constexpr idx_t MAX_WORKERS = 2;

	struct Job {
		Endpoint endpoint;
		TransportSettings settings;
		weak_ptr<MuxConnection> conn;
	};

	explicit AsyncDnsPool(weak_ptr<IoReactor> reactor_p) : weak_reactor(std::move(reactor_p)) {
	}

	~AsyncDnsPool() {
		Stop();
	}

	bool Submit(Endpoint endpoint, TransportSettings settings, const shared_ptr<MuxConnection> &conn) noexcept {
		std::lock_guard<std::mutex> guard(lock);
		if (stopped) {
			return false;
		}
		try {
			queue.push_back(Job {std::move(endpoint), std::move(settings), conn});
		} catch (...) {
			return false;
		}
		if (workers.size() < MAX_WORKERS && idle_workers == 0) {
			try {
				workers.emplace_back([this]() { WorkerLoop(); });
			} catch (...) {
				if (workers.empty()) {
					queue.pop_back();
					return false;
				}
			}
		}
		cv.notify_one();
		return true;
	}

	void Stop() {
		deque<Job> cancelled;
		vector<std::thread> to_join;
		{
			std::lock_guard<std::mutex> guard(lock);
			if (stopped && workers.empty()) {
				return;
			}
			stopped = true;
			cancelled.swap(queue);
			to_join.swap(workers);
		}
		cv.notify_all();
		for (auto &job : cancelled) {
			if (auto conn = job.conn.lock()) {
				conn->CompleteAsyncDial(nullptr, ErrorData(ConnectionException("multiplexer is closed")));
			}
		}
		for (auto &worker : to_join) {
			if (worker.joinable()) {
				worker.join();
			}
		}
	}

private:
	void WorkerLoop() {
		while (true) {
			Job job;
			{
				std::unique_lock<std::mutex> guard(lock);
				idle_workers++;
				cv.wait(guard, [this]() { return stopped || !queue.empty(); });
				idle_workers--;
				if (stopped && queue.empty()) {
					return;
				}
				job = std::move(queue.front());
				queue.pop_front();
			}
			auto conn = job.conn.lock();
			if (!conn || conn->IsClosing()) {
				continue;
			}
			if (auto r = weak_reactor.lock()) {
				D_ASSERT(!r->IsOnReactorThread());
			}
			unique_ptr<TcpStream> tcp;
			ErrorData err;
			try {
				tcp = TcpStream::ConnectAsync(job.endpoint, job.settings);
			} catch (const std::exception &ex) {
				err = ErrorData(ex);
			}
			conn->CompleteAsyncDial(std::move(tcp), std::move(err));
		}
	}

	const weak_ptr<IoReactor> weak_reactor;
	std::mutex lock;
	std::condition_variable cv;
	bool stopped = false;
	idx_t idle_workers = 0;
	deque<Job> queue;
	vector<std::thread> workers;
};

PeerMultiplexer::PeerMultiplexer(DatabaseInstance &db, shared_ptr<IoReactor> reactor_p,
                                 std::chrono::milliseconds idle_ttl_p)
    : allocator(BufferAllocator::Get(db)), reactor(std::move(reactor_p)), idle_ttl(idle_ttl_p),
      state(make_shared_ptr<ChannelState>()), dns_pool(make_uniq<AsyncDnsPool>(reactor)) {
}

PeerMultiplexer::~PeerMultiplexer() {
	CloseAll();
}

shared_ptr<PeerMultiplexer> PeerMultiplexer::Get(DatabaseInstance &db) {
	// Resolve IoReactor BEFORE entering ObjectCache::GetOrCreate so we never re-lock ObjectCache's non-recursive mutex.
	auto reactor = IoReactor::Get(db);
	return db.GetObjectCache().GetOrCreate<PeerMultiplexer>(ObjectType(), db, std::move(reactor));
}

shared_ptr<MuxStreamHandle>
PeerMultiplexer::OpenStream(const string &endpoint, const TransportSettings &settings, Allocator &stream_allocator,
                            uint32_t timeout_ms, MuxStreamHandle::message_cb_t on_message,
                            MuxStreamHandle::close_cb_t on_closed, bool allow_reuse, MessageType initial_type,
                            shared_ptr<const MemoryStream> initial_payload, bool send_initial,
                            optional_ptr<MetricsRegistry> metrics, uint32_t peer_end_grace_ms) {
	const auto parsed = Endpoint::Parse(endpoint);
	const auto canonical = parsed.ToString();
	const auto key = MakeKey(canonical, settings);
	{
		shared_ptr<MuxConnection> existing;
		{
			std::lock_guard<std::mutex> guard(state->lock);
			if (state->closed) {
				throw ConnectionException("multiplexer is closed");
			}
			if (allow_reuse) {
				const auto it = state->channels.find(key);
				if (it != state->channels.end() && it->second->IsUsable()) {
					existing = it->second;
				}
			}
		}
		if (existing) {
			auto stream = existing->OpenStream(stream_allocator, timeout_ms, on_message, on_closed,
			                                   /*reused_flag=*/true, initial_type, initial_payload, send_initial,
			                                   peer_end_grace_ms);
			if (stream) {
				if (metrics) {
					metrics->RecordTransportConnectionReused();
				}
				return stream;
			}
		}
	}

	unique_ptr<TcpStream> tcp;
	const bool async_dns = parsed.IsDnsHostname();
	if (async_dns) {
		// Validate endpoint and TLS configuration synchronously; offload ::getaddrinfo() + dial to AsyncDnsPool so
		// IoReactor shard threads never block on DNS resolution.
		TcpStream::ValidateConnect(parsed, settings);
	} else {
		tcp = TcpStream::ConnectAsync(parsed, settings);
	}
	if (metrics) {
		metrics->RecordTransportConnectionOpened();
	}
	weak_ptr<ChannelState> weak_state = state;
	const auto conn = make_shared_ptr<MuxConnection>(
	    reactor, std::move(tcp), /*is_server=*/false, idle_ttl, TcpStream::CONNECT_TIMEOUT_MS, nullptr, nullptr,
	    [weak_state, key](const MuxConnection &c) {
		    auto st = weak_state.lock();
		    if (!st) {
			    return;
		    }
		    std::lock_guard<std::mutex> guard(st->lock);
		    const auto it = st->channels.find(key);
		    if (it != st->channels.end() && it->second.get() == &c) {
			    st->channels.erase(it);
		    }
	    },
	    4096, nullptr, canonical);

	// Pre-reserve retirement storage strictly before OpenStream creates the conn <-> stream reference cycle so no
	// post-OpenStream allocation failure can leak the unregistered connection or its socket FD.
	vector<shared_ptr<MuxConnection>> to_retire;
	to_retire.reserve(2);
	// Open the initial stream BEFORE registering on reactor so the first frame is written immediately once connect
	// and TLS handshake complete.
	auto stream = conn->OpenStream(stream_allocator, timeout_ms, std::move(on_message), std::move(on_closed),
	                               /*reused_flag=*/false, initial_type, std::move(initial_payload), send_initial,
	                               peer_end_grace_ms);
	if (!stream) {
		throw ConnectionException("failed to open multiplexed stream to " + endpoint);
	}
	if (!conn->Start()) {
		throw ConnectionException("reactor is shutting down while connecting to " + endpoint);
	}
	bool closed_during_connect = false;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->closed) {
			closed_during_connect = true;
		} else {
			if (state->channels.size() >= MAX_ACTIVE_CHANNELS && state->channels.count(key) == 0) {
				for (auto it = state->channels.begin(); it != state->channels.end(); ++it) {
					if (it->second->IsIdle()) {
						to_retire.push_back(std::move(it->second));
						state->channels.erase(it);
						break;
					}
				}
			}
			const auto it = state->channels.find(key);
			if (!conn->IsUsable()) {
				// Fast connection failure (e.g. ECONNREFUSED) already ran OnClosed() before we acquired state->lock;
				// never insert a dead channel into `state->channels`.
			} else if (it == state->channels.end()) {
				try {
					state->channels.emplace(key, conn);
				} catch (...) {
					// Registration already succeeded, so never throw after conn->Start(); retire this uncached
					// channel once its active stream finishes.
					to_retire.push_back(conn);
				}
			} else if (!it->second->IsUsable()) {
				to_retire.push_back(std::move(it->second));
				it->second = conn;
			} else {
				// Another thread already installed a usable persistent channel for `key`: retire this extra channel
				// once its current stream finishes so it does not linger untracked for idle_ttl.
				to_retire.push_back(conn);
			}
		}
	}
	for (auto &c : to_retire) {
		c->Retire();
	}
	if (closed_during_connect) {
		// Registration already succeeded, so RequestClose() will fire `on_closed` exactly once; return `stream`
		// instead of throwing so callers never run both `on_closed` and their `catch` cleanup path.
		conn->RequestClose();
	} else if (async_dns && !dns_pool->Submit(parsed, settings, conn)) {
		conn->RequestClose();
	}
	return stream;
}

AllocatedData PeerMultiplexer::SendHello(const string &endpoint, const TransportSettings &settings, uint32_t timeout_ms,
                                         const std::atomic<bool> *cancel, optional_ptr<MetricsRegistry> metrics) {
	{
		std::lock_guard<std::mutex> guard(state->lock);
		if (state->closed) {
			throw ConnectionException("database is closing");
		}
	}
	for (idx_t attempt = 0; attempt < 2; attempt++) {
		if (cancel && cancel->load(std::memory_order_acquire)) {
			throw ConnectionException("cancelled");
		}
		struct HelloState {
			std::mutex lock;
			std::condition_variable cv;
			bool done = false;
			bool got_reply = false;
			AllocatedData reply;
			ErrorData error;
		};
		auto hello = make_shared_ptr<HelloState>();
		auto stream = OpenStream(
		    endpoint, settings, allocator, timeout_ms,
		    [hello](MessageType type, AllocatedData payload) {
			    std::lock_guard<std::mutex> guard(hello->lock);
			    if (hello->done) {
				    return;
			    }
			    if (type == MessageType::HELLO_REPLY) {
				    hello->reply = std::move(payload);
				    hello->got_reply = true;
			    } else {
				    hello->error = ErrorData(ConnectionException("unexpected reply to HELLO"));
			    }
			    hello->done = true;
			    hello->cv.notify_all();
		    },
		    [hello](const MuxStreamCloseInfo &info) {
			    std::lock_guard<std::mutex> guard(hello->lock);
			    if (!hello->done) {
				    hello->error =
				        info.error.HasError() ? info.error : ErrorData(ConnectionException("connection closed"));
				    hello->done = true;
				    hello->cv.notify_all();
			    }
		    },
		    /*allow_reuse=*/attempt == 0, MessageType::HELLO, nullptr, /*send_initial=*/true, metrics);

		const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
		bool timed_out = false;
		bool cancelled = false;
		bool got_reply = false;
		AllocatedData reply;
		ErrorData error;
		{
			std::unique_lock<std::mutex> guard(hello->lock);
			while (!hello->done) {
				if (cancel && cancel->load(std::memory_order_acquire)) {
					cancelled = true;
					hello->done = true;
					break;
				}
				const auto now = std::chrono::steady_clock::now();
				if (now >= deadline) {
					timed_out = true;
					hello->done = true;
					break;
				}
				const auto wait_until = cancel ? MinValue(deadline, now + std::chrono::milliseconds(25)) : deadline;
				hello->cv.wait_until(guard, wait_until);
			}
			got_reply = hello->got_reply;
			if (got_reply) {
				reply = std::move(hello->reply);
			} else {
				error = hello->error;
			}
		}
		// Cleanly detach the HELLO logical stream without closing the underlying persistent MuxConnection.
		stream->Close(/*clean=*/got_reply);
		if (cancelled) {
			throw ConnectionException("cancelled");
		}
		if (timed_out) {
			// A timed-out connection may be half-open; retire from the channel map so next probe dials fresh without
			// disrupting any in-flight sibling query streams.
			Invalidate(endpoint);
			throw ConnectionException(StringUtil::Format("no progress for %u ms", timeout_ms));
		}
		if (got_reply) {
			return reply;
		}
		if (attempt == 0 && stream->WasConnectionReused()) {
			// Reused persistent socket closed just before our HELLO; retry once on a fresh connection.
			continue;
		}
		error.Throw();
	}
	throw ConnectionException("HELLO probe failed");
}

void PeerMultiplexer::Invalidate(const string &endpoint) {
	string target = endpoint;
	try {
		target = Endpoint::Parse(endpoint).ToString();
	} catch (const std::exception &) {
	}
	vector<shared_ptr<MuxConnection>> to_retire;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		for (auto it = state->channels.begin(); it != state->channels.end();) {
			if (it->first.endpoint == target) {
				to_retire.push_back(std::move(it->second));
				it = state->channels.erase(it);
			} else {
				++it;
			}
		}
	}
	// Retire rather than forcibly closing connections with active streams (e.g. a Worker draining in-flight queries).
	for (auto &conn : to_retire) {
		conn->Retire();
	}
}

void PeerMultiplexer::InvalidateIdleChannels() {
	vector<shared_ptr<MuxConnection>> detached;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		for (auto &kv : state->channels) {
			detached.push_back(std::move(kv.second));
		}
		state->channels.clear();
	}
	for (auto &conn : detached) {
		conn->Retire();
	}
}

void PeerMultiplexer::CloseAll() {
	vector<shared_ptr<MuxConnection>> to_close;
	{
		std::lock_guard<std::mutex> guard(state->lock);
		state->closed = true;
		for (auto &kv : state->channels) {
			to_close.push_back(std::move(kv.second));
		}
		state->channels.clear();
	}
	for (auto &conn : to_close) {
		conn->RequestClose();
	}
	dns_pool->Stop();
}

idx_t PeerMultiplexer::ChannelCount() const {
	std::lock_guard<std::mutex> guard(state->lock);
	idx_t count = 0;
	for (const auto &kv : state->channels) {
		if (kv.second->IsUsable()) {
			count++;
		}
	}
	return count;
}

} // namespace duckskein
} // namespace duckdb
