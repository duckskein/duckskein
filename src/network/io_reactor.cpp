#include "duckskein/network/io_reactor.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/database.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <mutex>
#include <thread>
#include <unistd.h>

#if defined(__APPLE__) || defined(__FreeBSD__)
#define DUCKSKEIN_REACTOR_KQUEUE 1
#include <sys/event.h>
#elif defined(__linux__)
#define DUCKSKEIN_REACTOR_EPOLL 1
#include <sys/epoll.h>
#else
#include <poll.h>
#endif

namespace duckdb {
namespace duckskein {

namespace {

void SetNonBlockingCloExec(int fd) {
	::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
	::fcntl(fd, F_SETFD, FD_CLOEXEC);
}

struct TimerItem {
	uint64_t id = 0;
	std::chrono::steady_clock::time_point when;
	std::function<void()> callback;
};

thread_local const IoReactor *active_reactor_on_thread = nullptr;

} // namespace

struct IoReactor::Shard : public enable_shared_from_this<IoReactor::Shard> {
	struct Entry {
		uint64_t handle = 0;
		int fd = -1;
		uint32_t registered_events = 0;
		shared_ptr<ReactorHandler> handler;
	};

	explicit Shard(const IoReactor *owner_p) : owner(owner_p) {
		int fds[2];
		if (::pipe(fds) != 0) {
			throw IOException("cannot create reactor wakeup pipe: %s", std::strerror(errno));
		}
		wake_read = fds[0];
		wake_write = fds[1];
		SetNonBlockingCloExec(wake_read);
		SetNonBlockingCloExec(wake_write);

#ifdef DUCKSKEIN_REACTOR_KQUEUE
		poller_fd = ::kqueue();
		if (poller_fd < 0) {
			::close(wake_read);
			::close(wake_write);
			throw IOException("cannot create kqueue: %s", std::strerror(errno));
		}
		::fcntl(poller_fd, F_SETFD, FD_CLOEXEC);
		struct kevent ev {};
		EV_SET(&ev, wake_read, EVFILT_READ, EV_ADD | EV_ENABLE, 0, 0, nullptr);
		if (::kevent(poller_fd, &ev, 1, nullptr, 0, nullptr) < 0) {
			::close(poller_fd);
			::close(wake_read);
			::close(wake_write);
			throw IOException("cannot register reactor wakeup pipe in kqueue: %s", std::strerror(errno));
		}
#elif defined(DUCKSKEIN_REACTOR_EPOLL)
		poller_fd = ::epoll_create1(EPOLL_CLOEXEC);
		if (poller_fd < 0) {
			::close(wake_read);
			::close(wake_write);
			throw IOException("cannot create epoll: %s", std::strerror(errno));
		}
		epoll_event ev {};
		ev.events = EPOLLIN;
		ev.data.u64 = 0; // 0 identifies the wakeup pipe
		if (::epoll_ctl(poller_fd, EPOLL_CTL_ADD, wake_read, &ev) < 0) {
			::close(poller_fd);
			::close(wake_read);
			::close(wake_write);
			throw IOException("cannot register reactor wakeup pipe in epoll: %s", std::strerror(errno));
		}
#endif
	}

	~Shard() {
		Stop();
#if defined(DUCKSKEIN_REACTOR_KQUEUE) || defined(DUCKSKEIN_REACTOR_EPOLL)
		if (poller_fd >= 0) {
			::close(poller_fd);
		}
#endif
		if (wake_read >= 0) {
			::close(wake_read);
		}
		if (wake_write >= 0) {
			::close(wake_write);
		}
	}

	bool EnsureStarted() {
		std::lock_guard<std::mutex> guard(start_lock);
		if (stopped_flag) {
			return false;
		}
		if (!started) {
			auto self = shared_from_this();
			thread = std::thread([self]() { self->Run(); });
			started = true;
		}
		return true;
	}

	// Must hold pending_lock. Returns true if the caller must write a wake byte after releasing pending_lock.
	bool MarkWakeLocked() {
		if (wake_pending) {
			return false;
		}
		wake_pending = true;
		return true;
	}

	void WriteWakeByte() const {
		const uint8_t b = 1;
		const auto written = ::write(wake_write, &b, 1);
		(void)written;
	}

	void DrainWakePipe() {
		uint8_t buf[64];
		while (::read(wake_read, buf, sizeof(buf)) > 0) {
		}
	}

	void Stop() {
		bool need_wake = false;
		{
			std::lock_guard<std::mutex> start_guard(start_lock);
			stopped_flag = true;
			{
				std::lock_guard<std::mutex> guard(pending_lock);
				stop_requested = true;
				if (!started) {
					// Register() and ScheduleTimer() call EnsureStarted() before queueing, so pending_add and
					// pending_timers are empty when `!started`; only clear any stale notify/remove/cancel ids.
					pending_add.clear();
					pending_notify.clear();
					pending_remove.clear();
					pending_timers.clear();
					pending_cancel_timers.clear();
				} else {
					need_wake = MarkWakeLocked();
				}
			}
		}
		if (need_wake) {
			WriteWakeByte();
		}
		if (thread.joinable()) {
			if (thread.get_id() == std::this_thread::get_id()) {
				thread.detach();
			} else {
				thread.join();
			}
		}
	}

	void UnregisterFd(Entry &entry) {
		if (entry.registered_events == 0 || entry.fd < 0) {
			entry.registered_events = 0;
			return;
		}
#ifdef DUCKSKEIN_REACTOR_KQUEUE
		struct kevent changes[2];
		int n = 0;
		if ((entry.registered_events & REACTOR_READ) != 0) {
			EV_SET(&changes[n++], entry.fd, EVFILT_READ, EV_DELETE, 0, 0, reinterpret_cast<void *>(entry.handle));
		}
		if ((entry.registered_events & REACTOR_WRITE) != 0) {
			EV_SET(&changes[n++], entry.fd, EVFILT_WRITE, EV_DELETE, 0, 0, reinterpret_cast<void *>(entry.handle));
		}
		if (n > 0) {
			while (::kevent(poller_fd, changes, n, nullptr, 0, nullptr) < 0 && errno == EINTR) {
			}
		}
#elif defined(DUCKSKEIN_REACTOR_EPOLL)
		::epoll_ctl(poller_fd, EPOLL_CTL_DEL, entry.fd, nullptr);
#endif
		entry.registered_events = 0;
	}

	void UpdatePoller(Entry &entry, uint32_t desired) {
		const int current_fd = entry.handler ? entry.handler->Fd() : entry.fd;
		if (current_fd != entry.fd) {
			UnregisterFd(entry);
			entry.fd = current_fd;
			if (entry.handler) {
				entry.handler->OnFdSwapped();
			}
		}
		if (entry.registered_events == desired || entry.fd < 0) {
			return;
		}
#ifdef DUCKSKEIN_REACTOR_KQUEUE
		struct kevent changes[2];
		int n = 0;
		const bool had_read = (entry.registered_events & REACTOR_READ) != 0;
		const bool want_read = (desired & REACTOR_READ) != 0;
		const bool had_write = (entry.registered_events & REACTOR_WRITE) != 0;
		const bool want_write = (desired & REACTOR_WRITE) != 0;
		if (had_read != want_read) {
			EV_SET(&changes[n++], entry.fd, EVFILT_READ, want_read ? (EV_ADD | EV_ENABLE) : EV_DELETE, 0, 0,
			       reinterpret_cast<void *>(entry.handle));
		}
		if (had_write != want_write) {
			EV_SET(&changes[n++], entry.fd, EVFILT_WRITE, want_write ? (EV_ADD | EV_ENABLE) : EV_DELETE, 0, 0,
			       reinterpret_cast<void *>(entry.handle));
		}
		if (n > 0) {
			while (::kevent(poller_fd, changes, n, nullptr, 0, nullptr) < 0 && errno == EINTR) {
			}
		}
#elif defined(DUCKSKEIN_REACTOR_EPOLL)
		epoll_event ev {};
		ev.data.u64 = entry.handle;
		if (desired & REACTOR_READ) {
			ev.events |= EPOLLIN;
		}
		if (desired & REACTOR_WRITE) {
			ev.events |= EPOLLOUT;
		}
		if (entry.registered_events == 0 && desired != 0) {
			::epoll_ctl(poller_fd, EPOLL_CTL_ADD, entry.fd, &ev);
		} else if (desired == 0) {
			::epoll_ctl(poller_fd, EPOLL_CTL_DEL, entry.fd, nullptr);
		} else {
			::epoll_ctl(poller_fd, EPOLL_CTL_MOD, entry.fd, &ev);
		}
#endif
		entry.registered_events = desired;
	}

	void Detach(uint64_t handle, const ErrorData &error) {
		const auto it = entries.find(handle);
		if (it == entries.end()) {
			return;
		}
		auto entry = std::move(it->second);
		entries.erase(it);
		// Remove from kernel poller BEFORE OnClosed() closes the socket fd so a recycled fd never collides.
		UnregisterFd(entry);
		active_count.fetch_sub(1, std::memory_order_relaxed);
		if (entry.handler) {
			try {
				entry.handler->OnClosed(error);
			} catch (const std::exception &) {
			}
		}
	}

	void ProcessPending() {
		vector<std::pair<uint64_t, shared_ptr<ReactorHandler>>> add_list;
		unordered_set<uint64_t> notify_set;
		unordered_set<uint64_t> remove_set;
		vector<TimerItem> add_timers;
		unordered_set<uint64_t> cancel_timers;
		{
			std::lock_guard<std::mutex> guard(pending_lock);
			add_list.swap(pending_add);
			notify_set.swap(pending_notify);
			remove_set.swap(pending_remove);
			add_timers.swap(pending_timers);
			cancel_timers.swap(pending_cancel_timers);
		}
		for (auto &item : add_list) {
			const uint64_t handle = item.first;
			auto &handler = item.second;
			if (remove_set.count(handle) > 0) {
				try {
					handler->OnClosed(ErrorData());
				} catch (const std::exception &) {
				}
				continue;
			}
			Entry entry;
			entry.handle = handle;
			entry.fd = handler->Fd();
			entry.handler = std::move(handler);
			const uint32_t desired = entry.handler->DesiredEvents();
			auto &stored = entries.emplace(handle, std::move(entry)).first->second;
			active_count.fetch_add(1, std::memory_order_relaxed);
			UpdatePoller(stored, desired);
		}
		for (const auto handle : remove_set) {
			Detach(handle, ErrorData());
		}
		for (const auto handle : notify_set) {
			const auto it = entries.find(handle);
			if (it == entries.end()) {
				continue;
			}
			ErrorData err;
			bool keep = true;
			try {
				keep = it->second.handler->OnWakeup();
			} catch (const std::exception &ex) {
				keep = false;
				err = ErrorData(ex);
			}
			if (!keep) {
				Detach(handle, err);
			} else {
				const auto refreshed = entries.find(handle);
				if (refreshed != entries.end()) {
					UpdatePoller(refreshed->second, refreshed->second.handler->DesiredEvents());
				}
			}
		}
		for (auto &timer : add_timers) {
			if (cancel_timers.count(timer.id) == 0) {
				timers.emplace(timer.id, std::move(timer));
			}
		}
		for (const auto tid : cancel_timers) {
			timers.erase(tid);
		}
	}

	void FireTimersAndPendingReads(std::chrono::steady_clock::time_point now) {
		// Fire expired standalone timers.
		vector<std::function<void()>> ready_callbacks;
		for (auto it = timers.begin(); it != timers.end();) {
			if (it->second.when <= now) {
				ready_callbacks.push_back(std::move(it->second.callback));
				it = timers.erase(it);
			} else {
				++it;
			}
		}
		for (auto &cb : ready_callbacks) {
			try {
				cb();
			} catch (const std::exception &) {
			}
		}

		// Fire handler timers and drain buffered TLS reads (`SSL_has_pending`).
		vector<uint64_t> handles;
		handles.reserve(entries.size());
		for (const auto &kv : entries) {
			handles.push_back(kv.first);
		}
		for (const auto handle : handles) {
			auto it = entries.find(handle);
			if (it == entries.end()) {
				continue;
			}
			bool keep = true;
			ErrorData err;
			try {
				if (it->second.handler->HasPendingRead()) {
					keep = it->second.handler->OnReadable();
				}
				if (keep && it->second.handler->NextDeadline() <= now) {
					keep = it->second.handler->OnTimer(now);
				}
			} catch (const std::exception &ex) {
				keep = false;
				err = ErrorData(ex);
			}
			if (!keep) {
				Detach(handle, err);
			} else {
				it = entries.find(handle);
				if (it != entries.end()) {
					UpdatePoller(it->second, it->second.handler->DesiredEvents());
				}
			}
		}
	}

	int ComputeWaitMs(std::chrono::steady_clock::time_point now) const {
		constexpr int MAX_IDLE_WAIT_MS = 250;
		auto earliest = std::chrono::steady_clock::time_point::max();
		for (const auto &kv : entries) {
			if (kv.second.handler->HasPendingRead()) {
				return 0;
			}
			const auto dl = kv.second.handler->NextDeadline();
			if (dl < earliest) {
				earliest = dl;
			}
		}
		for (const auto &kv : timers) {
			if (kv.second.when < earliest) {
				earliest = kv.second.when;
			}
		}
		if (earliest == std::chrono::steady_clock::time_point::max()) {
			return MAX_IDLE_WAIT_MS;
		}
		if (earliest <= now) {
			return 0;
		}
		const auto diff = std::chrono::ceil<std::chrono::milliseconds>(earliest - now).count();
		return static_cast<int>(MinValue<int64_t>(diff, MAX_IDLE_WAIT_MS));
	}

	void DispatchIo(uint64_t handle, bool readable, bool writable, bool has_error) {
		auto it = entries.find(handle);
		if (it == entries.end()) {
			return;
		}
		bool keep = true;
		ErrorData err;
		const int initial_fd = it->second.fd;
		try {
			// Run OnWritable first when both are ready so pending TLS writes clear wbuf before reads.
			if (writable && keep) {
				keep = it->second.handler->OnWritable();
			}
			// Skip stale readable/error readiness from a replaced fd (e.g., DNS address fallback during connect).
			if ((readable || has_error) && keep && it->second.handler->Fd() == initial_fd) {
				keep = it->second.handler->OnReadable();
			}
		} catch (const std::exception &ex) {
			keep = false;
			err = ErrorData(ex);
		}
		if (!keep) {
			Detach(handle, err);
		} else {
			it = entries.find(handle);
			if (it != entries.end()) {
				UpdatePoller(it->second, it->second.handler->DesiredEvents());
			}
		}
	}

	void Run() {
		struct ReactorThreadScope {
			const IoReactor *prev;
			explicit ReactorThreadScope(const IoReactor *cur) : prev(active_reactor_on_thread) {
				active_reactor_on_thread = cur;
			}
			~ReactorThreadScope() {
				active_reactor_on_thread = prev;
			}
		} scope(owner);

		while (true) {
			DrainWakePipe();
			ProcessPending();
			{
				std::lock_guard<std::mutex> guard(pending_lock);
				if (stop_requested) {
					break;
				}
			}
			const auto now = std::chrono::steady_clock::now();
			FireTimersAndPendingReads(now);

			// Drain the wake pipe BEFORE clearing wake_pending under pending_lock so no producer notification
			// arriving concurrently can be lost while the pipe is empty.
			DrainWakePipe();
			bool has_more = false;
			{
				std::lock_guard<std::mutex> guard(pending_lock);
				has_more = stop_requested || !pending_add.empty() || !pending_notify.empty() ||
				           !pending_remove.empty() || !pending_timers.empty() || !pending_cancel_timers.empty();
				if (!has_more) {
					wake_pending = false;
				}
			}
			if (has_more) {
				continue;
			}
			const int wait_ms = ComputeWaitMs(std::chrono::steady_clock::now());

#ifdef DUCKSKEIN_REACTOR_KQUEUE
			constexpr int MAX_EVENTS = 64;
			struct kevent events[MAX_EVENTS];
			struct timespec ts {};
			ts.tv_sec = wait_ms / 1000;
			ts.tv_nsec = (wait_ms % 1000) * 1000000L;
			const int n = ::kevent(poller_fd, nullptr, 0, events, MAX_EVENTS, &ts);
			if (n > 0) {
				// Coalesce read+write events for the same handle in one batch.
				unordered_map<uint64_t, uint8_t> fired;
				for (int i = 0; i < n; i++) {
					if (static_cast<int>(events[i].ident) == wake_read) {
						continue;
					}
					const uint64_t handle = reinterpret_cast<uint64_t>(events[i].udata);
					uint8_t mask = 0;
					if (events[i].filter == EVFILT_READ) {
						mask |= 1;
					}
					if (events[i].filter == EVFILT_WRITE) {
						mask |= 2;
					}
					if (events[i].flags & (EV_EOF | EV_ERROR)) {
						mask |= 4;
					}
					fired[handle] |= mask;
				}
				for (const auto &kv : fired) {
					DispatchIo(kv.first, (kv.second & 1) != 0, (kv.second & 2) != 0, (kv.second & 4) != 0);
				}
			}
#elif defined(DUCKSKEIN_REACTOR_EPOLL)
			constexpr int MAX_EVENTS = 64;
			epoll_event events[MAX_EVENTS];
			const int n = ::epoll_wait(poller_fd, events, MAX_EVENTS, wait_ms);
			if (n > 0) {
				for (int i = 0; i < n; i++) {
					const uint64_t handle = events[i].data.u64;
					if (handle == 0) {
						continue;
					}
					const bool readable = (events[i].events & EPOLLIN) != 0;
					const bool writable = (events[i].events & EPOLLOUT) != 0;
					const bool has_err = (events[i].events & (EPOLLERR | EPOLLHUP)) != 0;
					DispatchIo(handle, readable, writable, has_err);
				}
			}
#else
			vector<pollfd> pfds;
			vector<uint64_t> handles;
			pfds.reserve(entries.size() + 1);
			handles.reserve(entries.size() + 1);
			pfds.push_back({wake_read, POLLIN, 0});
			handles.push_back(0);
			for (const auto &kv : entries) {
				if (kv.second.fd < 0) {
					continue;
				}
				short ev = 0;
				if (kv.second.registered_events & REACTOR_READ) {
					ev |= POLLIN;
				}
				if (kv.second.registered_events & REACTOR_WRITE) {
					ev |= POLLOUT;
				}
				pfds.push_back({kv.second.fd, ev, 0});
				handles.push_back(kv.first);
			}
			const int n = ::poll(pfds.data(), static_cast<nfds_t>(pfds.size()), wait_ms);
			if (n > 0) {
				for (idx_t i = 1; i < pfds.size(); i++) {
					const short re = pfds[i].revents;
					if (re == 0) {
						continue;
					}
					DispatchIo(handles[i], (re & POLLIN) != 0, (re & POLLOUT) != 0,
					           (re & (POLLERR | POLLHUP | POLLNVAL)) != 0);
				}
			}
#endif
		}

		// Teardown: close all remaining handlers cleanly on the shard thread.
		vector<uint64_t> remaining;
		remaining.reserve(entries.size());
		for (const auto &kv : entries) {
			remaining.push_back(kv.first);
		}
		const ErrorData stop_err {InterruptException()};
		for (const auto handle : remaining) {
			Detach(handle, stop_err);
		}
		timers.clear();
		// Drain any handlers queued after Stop() was requested.
		vector<std::pair<uint64_t, shared_ptr<ReactorHandler>>> leftover;
		{
			std::lock_guard<std::mutex> guard(pending_lock);
			leftover.swap(pending_add);
			pending_notify.clear();
			pending_remove.clear();
			pending_timers.clear();
			pending_cancel_timers.clear();
		}
		for (auto &item : leftover) {
			try {
				item.second->OnClosed(stop_err);
			} catch (const std::exception &) {
			}
		}
	}

	const IoReactor *const owner;
	int wake_read = -1;
	int wake_write = -1;
#if defined(DUCKSKEIN_REACTOR_KQUEUE) || defined(DUCKSKEIN_REACTOR_EPOLL)
	int poller_fd = -1;
#endif
	std::mutex start_lock;
	bool started = false;
	bool stopped_flag = false;
	std::thread thread;

	std::mutex pending_lock;
	bool stop_requested = false;
	vector<std::pair<uint64_t, shared_ptr<ReactorHandler>>> pending_add;
	unordered_set<uint64_t> pending_notify;
	unordered_set<uint64_t> pending_remove;
	vector<TimerItem> pending_timers;
	unordered_set<uint64_t> pending_cancel_timers;
	bool wake_pending = false;
	std::atomic<idx_t> active_count {0};

	// Owned exclusively by the shard thread:
	unordered_map<uint64_t, Entry> entries;
	unordered_map<uint64_t, TimerItem> timers;
};

IoReactor::IoReactor(idx_t shard_count) {
	const idx_t count = MaxValue<idx_t>(shard_count, 1);
	shards.reserve(count);
	for (idx_t i = 0; i < count; i++) {
		shards.push_back(make_shared_ptr<Shard>(this));
	}
}

IoReactor::~IoReactor() {
	Stop();
}

shared_ptr<IoReactor> IoReactor::Get(DatabaseInstance &db) {
	return db.GetObjectCache().GetOrCreate<IoReactor>(ObjectType());
}

idx_t IoReactor::ShardIndex(uint64_t handle) const {
	return handle % shards.size();
}

uint64_t IoReactor::Register(shared_ptr<ReactorHandler> handler) {
	if (stopping.load(std::memory_order_acquire) || !handler) {
		return 0;
	}
	const uint64_t handle = next_id.fetch_add(1, std::memory_order_relaxed);
	auto &shard = *shards[ShardIndex(handle)];
	// Start the shard thread BEFORE enqueueing so Stop() can never leave an entry in an unstarted shard.
	if (!shard.EnsureStarted()) {
		return 0;
	}
	bool need_wake = false;
	{
		std::lock_guard<std::mutex> guard(shard.pending_lock);
		if (shard.stop_requested || stopping.load(std::memory_order_acquire)) {
			return 0;
		}
		shard.pending_add.emplace_back(handle, std::move(handler));
		need_wake = shard.MarkWakeLocked();
	}
	if (need_wake) {
		shard.WriteWakeByte();
	}
	return handle;
}

void IoReactor::Notify(uint64_t handle) {
	if (handle == 0 || stopping.load(std::memory_order_acquire)) {
		return;
	}
	auto &shard = *shards[ShardIndex(handle)];
	bool need_wake = false;
	{
		std::lock_guard<std::mutex> guard(shard.pending_lock);
		if (shard.stop_requested) {
			return;
		}
		shard.pending_notify.insert(handle);
		need_wake = shard.MarkWakeLocked();
	}
	if (need_wake) {
		shard.WriteWakeByte();
	}
}

void IoReactor::Remove(uint64_t handle) {
	if (handle == 0) {
		return;
	}
	auto &shard = *shards[ShardIndex(handle)];
	bool need_wake = false;
	{
		std::lock_guard<std::mutex> guard(shard.pending_lock);
		if (shard.stop_requested) {
			return;
		}
		shard.pending_remove.insert(handle);
		need_wake = shard.MarkWakeLocked();
	}
	if (need_wake) {
		shard.WriteWakeByte();
	}
}

uint64_t IoReactor::ScheduleTimer(std::chrono::steady_clock::time_point when, std::function<void()> callback) {
	if (stopping.load(std::memory_order_acquire) || !callback) {
		return 0;
	}
	const uint64_t timer_id = next_id.fetch_add(1, std::memory_order_relaxed);
	auto &shard = *shards[ShardIndex(timer_id)];
	if (!shard.EnsureStarted()) {
		return 0;
	}
	bool need_wake = false;
	{
		std::lock_guard<std::mutex> guard(shard.pending_lock);
		if (shard.stop_requested || stopping.load(std::memory_order_acquire)) {
			return 0;
		}
		shard.pending_timers.push_back(TimerItem {timer_id, when, std::move(callback)});
		need_wake = shard.MarkWakeLocked();
	}
	if (need_wake) {
		shard.WriteWakeByte();
	}
	return timer_id;
}

void IoReactor::CancelTimer(uint64_t timer_id) {
	if (timer_id == 0) {
		return;
	}
	auto &shard = *shards[ShardIndex(timer_id)];
	bool need_wake = false;
	{
		std::lock_guard<std::mutex> guard(shard.pending_lock);
		if (shard.stop_requested) {
			return;
		}
		shard.pending_cancel_timers.insert(timer_id);
		need_wake = shard.MarkWakeLocked();
	}
	if (need_wake) {
		shard.WriteWakeByte();
	}
}

void IoReactor::Stop() {
	if (stopping.exchange(true, std::memory_order_acq_rel)) {
		return;
	}
	for (auto &shard : shards) {
		shard->Stop();
	}
}

idx_t IoReactor::ShardCount() const {
	return shards.size();
}

idx_t IoReactor::ActiveConnections() const {
	idx_t total = 0;
	for (const auto &shard : shards) {
		total += shard->active_count.load(std::memory_order_relaxed);
	}
	return total;
}

bool IoReactor::IsOnReactorThread() const noexcept {
	return active_reactor_on_thread == this;
}

} // namespace duckskein
} // namespace duckdb
