#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckskein/common/settings.hpp"
#include "duckskein/network/link.hpp"

namespace duckdb {
namespace duckskein {

// Connects to a Worker and sends it the first message. Fails with WORKER_UNAVAILABLE.
unique_ptr<TcpStream> ConnectToWorker(const string &worker, const TransportSettings &settings, MessageType type,
                                      const MemoryStream &message);

// Exchanges messages with a Worker until the connection ends, and returns the error that this means for the query:
// WORKER_LOST, or what has gone wrong in this process.
ErrorData RunWorkerLink(Link &link, unique_ptr<TcpStream> connection, const string &worker,
                        const Link::handler_t &handler);

} // namespace duckskein
} // namespace duckdb
