#pragma once

#include "duckskein/exchange/exchange.hpp"
#include "duckskein/exchange/exchange_input.hpp"
#include "duckskein/exchange/exchange_output.hpp"
#include "duckskein/exchange/exchange_source.hpp"
#include "duckskein/exchange/materialized_exchange.hpp"
#include "duckskein/network/link.hpp"

#include <functional>

namespace duckdb {
class DatabaseInstance;
class FileSystem;

namespace duckskein {

// The exchanges of a running query as one of its participants sees them, and its links to the other participants.
class QueryExchanges {
public:
	using close_sender_t = std::function<void(idx_t participant, uint32_t exchange)>;

	// Each consumer of an exchange accepts `credit_bytes` under way, divided among the producers.
	QueryExchanges(DatabaseInstance &db, idx_t position, idx_t participant_count, const vector<Exchange> &exchanges,
	               idx_t credit_bytes, string spool_directory, optional_ptr<FileSystem> spool_fs = nullptr,
	               bool exchange_compression = true, close_sender_t send_close = nullptr,
	               shared_ptr<MetricsRegistry> metrics = nullptr);

	QueryExchanges(const QueryExchanges &) = delete;
	QueryExchanges &operator=(const QueryExchanges &) = delete;

	Link &GetLink(idx_t participant) {
		return *links[participant];
	}
	const Link &GetLink(idx_t participant) const {
		return *links[participant];
	}
	// Whether rows go directly from one of the two to the other
	bool ExchangesRowsWith(idx_t participant) const;

	const Exchange &Get(uint32_t exchange) const;
	OpenExchange OpenInput(uint32_t exchange) const;
	// Opens the incoming network/spool stream that populates a replicated MATERIALIZED exchange on a consumer Worker.
	OpenExchange OpenReplicatedSource(uint32_t exchange) const;
	const shared_ptr<ExchangeOutput> &GetOutput(uint32_t exchange) const;
	const shared_ptr<MaterializedExchange> &GetMaterialized(uint32_t exchange) const;

	// Processes a message about an exchange. Throws if the sender cannot have sent it.
	void HandleMessage(idx_t sender, MessageType type, AllocatedData payload);

	// Ends all exchanges. Whoever reads from one gets the error.
	void Fail(const ErrorData &error);

private:
	struct State {
		Exchange exchange;
		shared_ptr<ExchangeInput> input;
		shared_ptr<ExchangeOutput> output;
		shared_ptr<MaterializedExchange> materialized;
	};

	// The Coordinator is the last one of the participants.
	idx_t Coordinator() const {
		return links.size() - 1;
	}
	void CreateOutput(State &state, idx_t window_bytes);
	void CreateInput(State &state, idx_t window_bytes);
	const State &GetState(uint32_t exchange) const;

	DatabaseInstance &db;
	FileSystem &spool_fs;
	const shared_ptr<MetricsRegistry> metrics;
	const idx_t position;
	const string spool_directory;
	const bool exchange_compression;
	const close_sender_t send_close;
	// Of the other participants
	vector<shared_ptr<Link>> links;
	// By the ids of the exchanges
	vector<State> states;
};

} // namespace duckskein
} // namespace duckdb
