#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckskein/network/link.hpp"

namespace duckdb {
namespace duckskein {

// Exchanges messages with a Worker until the connection ends (or cleanly finishes via two-way SESSION_END when
// `reusable_out` is non-null). Returns empty ErrorData when cleanly detached into `*reusable_out`; otherwise returns
// WORKER_LOST or what has gone wrong in this process.
ErrorData RunWorkerLink(Link &link, unique_ptr<TcpStream> connection, const string &worker,
                        const Link::handler_t &handler, unique_ptr<TcpStream> *reusable_out = nullptr,
                        uint32_t peer_end_grace_ms = 0);

} // namespace duckskein
} // namespace duckdb
