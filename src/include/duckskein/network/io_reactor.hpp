#pragma once

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/storage/object_cache.hpp"

#include <atomic>
#include <chrono>
#include <functional>

namespace duckdb {
class DatabaseInstance;

namespace duckskein {

// Bitmask of I/O readiness events monitored by IoReactor.
constexpr uint32_t REACTOR_READ = 1U << 0;
constexpr uint32_t REACTOR_WRITE = 1U << 1;

// Callback interface implemented by every non-blocking socket registered on IoReactor.
// All event methods (OnReadable, OnWritable, OnTimer, OnClosed) run strictly on the connection's assigned reactor
// shard thread, guaranteeing single-thread ownership of the underlying socket and OpenSSL SSL* state.
class ReactorHandler {
public:
	virtual ~ReactorHandler() = default;

	// Non-blocking socket descriptor to poll. Must stay open until OnClosed() returns.
	virtual int Fd() const = 0;
	// Events currently desired (REACTOR_READ, REACTOR_WRITE). Queried on the shard thread after each callback/wakeup.
	virtual uint32_t DesiredEvents() const = 0;
	// True if buffered data is already ready to read without polling the OS socket (e.g., SSL_has_pending).
	virtual bool HasPendingRead() const {
		return false;
	}
	// Next deadline for OnTimer(); return steady_clock::time_point::max() if no timer is active.
	virtual std::chrono::steady_clock::time_point NextDeadline() const {
		return std::chrono::steady_clock::time_point::max();
	}

	// Return false (or throw) to detach and close the connection cleanly.
	virtual bool OnReadable() = 0;
	virtual bool OnWritable() = 0;
	virtual bool OnTimer(std::chrono::steady_clock::time_point now) {
		(void)now;
		return true;
	}
	// Invoked on the shard thread when Notify() wakes this handler (e.g., outgoing messages enqueued or close
	// requested). Return false to detach and close.
	virtual bool OnWakeup() {
		return true;
	}
	// Invoked on the shard thread after the reactor unregisters a replaced fd and adopts the new Fd()
	// (e.g., when non-blocking connect() advances to the next resolved DNS address).
	virtual void OnFdSwapped() {
	}
	// Invoked exactly once on the shard thread when the handler is permanently removed from the reactor.
	virtual void OnClosed(const ErrorData &error) = 0;
};

// Cross-platform event-driven I/O reactor (kqueue on macOS/BSD, epoll on Linux, poll fallback) running on a small
// fixed shard pool per DatabaseInstance. Shard threads never hold shared_ptr<DatabaseInstance>, so idle connections
// never keep a closing database alive.
class IoReactor : public ObjectCacheEntry {
public:
	struct Shard;

	static constexpr idx_t DEFAULT_SHARDS = 2;

	explicit IoReactor(idx_t shard_count = DEFAULT_SHARDS);
	~IoReactor() override;

	IoReactor(const IoReactor &) = delete;
	IoReactor &operator=(const IoReactor &) = delete;

	static shared_ptr<IoReactor> Get(DatabaseInstance &db);

	// Registers a handler onto a reactor shard and returns its opaque handle (> 0), or 0 if the reactor is stopping
	// (in which case OnClosed is NOT called by Register).
	uint64_t Register(shared_ptr<ReactorHandler> handler);
	// Wakes the owning shard so it runs OnWakeup() and refreshes DesiredEvents() / NextDeadline().
	void Notify(uint64_t handle);
	// Requests asynchronous removal and closure of `handle` on its owning shard thread.
	void Remove(uint64_t handle);

	// Schedules a one-shot timer callback on a reactor shard thread. Returns timer id (> 0), or 0 if stopping.
	uint64_t ScheduleTimer(std::chrono::steady_clock::time_point when, std::function<void()> callback);
	// Cancels a pending timer (best-effort; callback may already be executing on the shard thread).
	void CancelTimer(uint64_t timer_id);

	// Stops all reactor shards, closes all registered handlers, and joins all shard threads.
	void Stop();

	idx_t ShardCount() const;
	idx_t ActiveConnections() const;
	// Returns true iff the calling thread is one of this reactor's shard threads.
	bool IsOnReactorThread() const noexcept;

	static string ObjectType() {
		return "duckskein_io_reactor";
	}
	string GetObjectType() override {
		return ObjectType();
	}
	optional_idx GetEstimatedCacheMemory() const override {
		return optional_idx();
	}

private:
	idx_t ShardIndex(uint64_t handle) const;

	vector<shared_ptr<Shard>> shards;
	std::atomic<uint64_t> next_id {1};
	std::atomic<bool> stopping {false};
};

} // namespace duckskein
} // namespace duckdb
