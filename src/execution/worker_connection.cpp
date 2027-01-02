#include "duckskein/execution/worker_connection.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckskein/common/error.hpp"

namespace duckdb {
namespace duckskein {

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
