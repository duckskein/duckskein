#pragma once

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckskein/exchange/range_partition.hpp"
#include "duckskein/execution/query_messages.hpp"
#include "duckskein/network/link.hpp"
#include "duckskein/network/tcp_transport.hpp"

#include <cerrno>
#include <chrono>
#include <functional>
#include <poll.h>

namespace duckdb {
namespace duckskein {

// Test-only synchronous framing helper for mock peers that do not attach a Link or MuxConnection.
template <class T>
inline void WriteMessage(TcpStream &stream, MessageType type, const T &message, uint64_t stream_id = 0) {
	const auto payload = EncodeMessage(message);
	stream.WriteFrame(static_cast<uint16_t>(type), payload->GetData(), payload->GetPosition(), Link::DEFAULT_TIMEOUT_MS,
	                  stream_id);
}

// Test-only blocking driver over non-blocking TcpStream::TryStepHandshake() for mock TLS servers.
inline void AcceptTlsForTest(TcpStream &stream, uint32_t timeout_ms = TcpStream::CONNECT_TIMEOUT_MS) {
	const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
	while (stream.NeedsHandshake()) {
		const auto status = stream.TryStepHandshake();
		if (status == IoStatus::OK) {
			return;
		}
		if (status == IoStatus::CLOSED) {
			throw ConnectionException("the connection was closed");
		}
		const auto now = std::chrono::steady_clock::now();
		if (now >= deadline) {
			throw ConnectionException(StringUtil::Format("the TLS handshake did not finish within %u ms", timeout_ms));
		}
		const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count();
		const int wait_ms =
		    static_cast<int>(MinValue<int64_t>(MaxValue<int64_t>(remaining, 1), NumericLimits<int>::Maximum()));
		pollfd entry {stream.NativeFd(), static_cast<short>(status == IoStatus::WANT_WRITE ? POLLOUT : POLLIN), 0};
		const int ready = ::poll(&entry, 1, wait_ms);
		if (ready == 0) {
			throw ConnectionException(StringUtil::Format("the TLS handshake did not finish within %u ms", timeout_ms));
		}
		if (ready < 0 && errno != EINTR) {
			throw ConnectionException("poll failed during test TLS handshake");
		}
	}
}

// Test-only blocking wrapper over non-blocking RangeRouter::Step().
inline void RouteRangeCollection(const ColumnDataCollection &collection, const vector<RangeOrderKey> &keys,
                                 const vector<string> &splitters, bool preserve_peers, ExchangeOutput &output,
                                 Allocator &allocator, const std::function<bool()> &is_cancelled = {}) {
	RangeRouter router(collection, keys, splitters, preserve_peers, output, allocator);
	auto signal = make_shared_ptr<InterruptDoneSignalState>();
	while (!router.Step(InterruptState(signal), is_cancelled)) {
		if (is_cancelled && is_cancelled()) {
			throw InterruptException();
		}
		signal->Await();
	}
}

} // namespace duckskein
} // namespace duckdb
