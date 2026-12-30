#include "duckskein/execution/worker_connection.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"

namespace duckdb {
namespace duckskein {

unique_ptr<TcpStream> ConnectToWorker(const string &worker, const TransportSettings &settings, MessageType type,
                                      const MemoryStream &message) {
	try {
		auto connection = TcpStream::Connect(Endpoint::Parse(worker), settings);
		connection->WriteFrame(static_cast<uint16_t>(type), message.GetData(), message.GetPosition(),
		                       Link::DEFAULT_TIMEOUT_MS);
		return connection;
	} catch (const std::exception &ex) {
		ThrowDuckSkeinError(DuckSkeinErrorClass::WORKER_UNAVAILABLE, "", ErrorData(ex).RawMessage());
	}
}

ErrorData RunWorkerLink(Link &link, unique_ptr<TcpStream> connection, const string &worker,
                        const Link::handler_t &handler) {
	string reason = "the Worker " + worker + " has closed the connection";
	try {
		link.Run(std::move(connection), handler);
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
