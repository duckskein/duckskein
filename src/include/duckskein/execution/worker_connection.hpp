#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/link.hpp"

namespace duckdb {
namespace duckskein {

class ConnectionPool;
class MetricsRegistry;

// Connects to a Worker (reusing an idle pooled stream when `pool` is provided) and sends it the first message.
// Transparently retries once on a fresh connection if a reused stream was closed by peer idle timeout. Fails with
// WORKER_UNAVAILABLE.
unique_ptr<TcpStream> ConnectToWorker(const string &worker, const TransportSettings &settings, MessageType type,
                                      const MemoryStream &message, optional_ptr<ConnectionPool> pool = nullptr,
                                      optional_ptr<MetricsRegistry> metrics = nullptr, bool *reused_out = nullptr);

// Exchanges messages with a Worker until the connection ends (or cleanly finishes via two-way SESSION_END when
// `reusable_out` is non-null). Returns empty ErrorData when cleanly detached into `*reusable_out`; otherwise returns
// WORKER_LOST or what has gone wrong in this process.
ErrorData RunWorkerLink(Link &link, unique_ptr<TcpStream> connection, const string &worker,
                        const Link::handler_t &handler, unique_ptr<TcpStream> *reusable_out = nullptr,
                        uint32_t peer_end_grace_ms = 0);

} // namespace duckskein
} // namespace duckdb
