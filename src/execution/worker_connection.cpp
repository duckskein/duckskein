#include "duckskein/execution/worker_connection.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"
#include "duckskein/common/metrics.hpp"
#include "duckskein/network/connection_pool.hpp"

namespace duckdb {
namespace duckskein {

unique_ptr<TcpStream> ConnectToWorker(const string &worker, const TransportSettings &settings, MessageType type,
                                      const MemoryStream &message, optional_ptr<ConnectionPool> pool,
                                      optional_ptr<MetricsRegistry> metrics, bool *reused_out) {
	if (reused_out) {
		*reused_out = false;
	}
	try {
		if (pool) {
			auto acquired = pool->Acquire(worker, settings, TcpStream::CONNECT_TIMEOUT_MS, metrics);
			try {
				acquired.stream->WriteFrame(static_cast<uint16_t>(type), message.GetData(), message.GetPosition(),
				                            Link::DEFAULT_TIMEOUT_MS);
				if (reused_out) {
					*reused_out = acquired.reused;
				}
				return std::move(acquired.stream);
			} catch (const std::exception &ex) {
				if (!acquired.reused || ErrorData(ex).Type() != ExceptionType::CONNECTION) {
					throw;
				}
				// Reused idle stream was closed by the peer just before our write; retry once on a fresh connection.
			}
		}
		auto connection = TcpStream::Connect(Endpoint::Parse(worker), settings);
		if (metrics) {
			metrics->RecordTransportConnectionOpened();
		}
		connection->WriteFrame(static_cast<uint16_t>(type), message.GetData(), message.GetPosition(),
		                       Link::DEFAULT_TIMEOUT_MS);
		return connection;
	} catch (const std::exception &ex) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "", ErrorData(ex).RawMessage());
	}
}

ErrorData RunWorkerLink(Link &link, unique_ptr<TcpStream> connection, const string &worker,
                        const Link::handler_t &handler, unique_ptr<TcpStream> *reusable_out,
                        uint32_t peer_end_grace_ms) {
	string reason = "the Worker " + worker + " has closed the connection";
	try {
		link.Run(std::move(connection), handler, reusable_out, peer_end_grace_ms);
		if (reusable_out && *reusable_out) {
			return ErrorData();
		}
	} catch (const std::exception &ex) {
		ErrorData error(ex);
		if (error.Type() != ExceptionType::CONNECTION) {
			return error;
		}
		reason = error.RawMessage();
		// Accepted peer connections record the remote ephemeral socket port in TcpStream; include the peer Worker's
		// advertised endpoint so WORKER_LOST diagnostics identify the lost Worker regardless of which node noticed
		// first.
		if (!StringUtil::Contains(reason, worker)) {
			reason = "the connection to " + worker + " failed (" + reason + ")";
		}
	}
	return MakeDuckSkeinError(DuckSkeinErrorClass::WORKER_LOST, "", reason);
}

} // namespace duckskein
} // namespace duckdb
