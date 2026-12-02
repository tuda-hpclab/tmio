// Prefetching of blocking POSIX reads; see include/posix_prefetch.h.
#include "ioflags.h"
#include "posix_prefetch.h"
#if defined POSIX_PREFETCH && POSIX_PREFETCH == 1
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <linux/futex.h>
#include <pthread.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <thread>
#include <time.h>
#include <unistd.h>

namespace tmio
{
namespace posix_pf
{
namespace
{
	constexpr int kMaxFd = 4096;
	constexpr int kMaxDepth = 8;

	struct Cfg
	{
		bool on;
		int depth;
		size_t min_bytes;
		double period;
		bool jit;
	};
	const Cfg &cfg()
	{
		static const Cfg c = []
		{
			Cfg r{true, 2, 64 * 1024, 0.0, true};
			if (const char *v = getenv("TMIO_PF"))
				r.on = atoi(v) != 0;
			if (const char *v = getenv("TMIO_PF_DEPTH"))
				r.depth = std::max(1, std::min(kMaxDepth, atoi(v)));
			if (const char *v = getenv("TMIO_PF_MIN_KB"))
				r.min_bytes = (size_t)atol(v) * 1024;
			if (const char *v = getenv("TMIO_PF_PERIOD_S"))
				r.period = atof(v);
			if (const char *v = getenv("TMIO_PF_JIT"))
				r.jit = atoi(v) != 0;
			return r;
		}();
		return c;
	}
	double now()
	{
		struct timespec ts;
		clock_gettime(CLOCK_MONOTONIC, &ts);
		return ts.tv_sec + ts.tv_nsec * 1e-9;
	}
	void futex_wait(std::atomic<int> *a, int val)
	{
		syscall(SYS_futex, reinterpret_cast<int *>(a), FUTEX_WAIT_PRIVATE, val, nullptr, nullptr, 0);
	}
	void futex_wait_for(std::atomic<int> *a, int val, double secs)
	{
		struct timespec ts;
		ts.tv_sec = (time_t)secs;
		ts.tv_nsec = (long)((secs - ts.tv_sec) * 1e9);
		syscall(SYS_futex, reinterpret_cast<int *>(a), FUTEX_WAIT_PRIVATE, val, &ts, nullptr, 0);
	}
	void futex_wake(std::atomic<int> *a)
	{
		syscall(SYS_futex, reinterpret_cast<int *>(a), FUTEX_WAKE_PRIVATE, INT_MAX, nullptr, nullptr, 0);
	}

	// Slot states. The application thread owns FREE and READY/FAILED slots; the worker
	// owns REQUESTED and LOADING slots. Each handover is one atomic store.
	enum : int
	{
		FREE = 0,
		REQUESTED = 1,
		LOADING = 2,
		READY = 3,
		FAILED = 4
	};
	struct Slot
	{
		std::atomic<int> state{FREE};
		off64_t off = 0;
		size_t len = 0;
		ssize_t got = 0;
		std::atomic<double> due{0}; // when the application is expected to read it (0: now)
		char *buf = nullptr;
		size_t cap = 0;
		~Slot() { free(buf); }
	};
	struct Stream
	{
		int fd;
		pid_t owner; // only this thread's reads are watched
		std::atomic<bool> dead{false};
		// pattern (owner thread only)
		off64_t last_off = -1, stride = 0;
		size_t last_len = 0;
		int confirmed = 0;
		double last_t = 0, period = 0, fetch_s = 0;
		Slot slot[kMaxDepth];
		Stream *next_retired = nullptr;
		long long retired_pass = 0;
	};

	std::atomic<Stream *> streams[kMaxFd];
	std::atomic<int> work{0}; // bumped whenever a slot becomes REQUESTED or is needed now
	std::atomic<long long> pass{0};			   // full scans done by the worker
	std::atomic<Stream *> retired{nullptr};	   // closed streams, freed by the worker

	// Streams of closed files are freed by the worker once it has finished a full scan
	// after their retirement, so it never touches freed memory.
	void reap()
	{
		Stream *list = retired.exchange(nullptr), *keep = nullptr;
		long long p = pass.load();
		while (list)
		{
			Stream *n = list->next_retired;
			if (list->retired_pass + 1 < p)
				delete list;
			else
			{
				list->next_retired = keep;
				keep = list;
			}
			list = n;
		}
		while (keep)
		{
			Stream *n = keep->next_retired;
			keep->next_retired = retired.load();
			while (!retired.compare_exchange_weak(keep->next_retired, keep))
				;
			keep = n;
		}
	}
	std::atomic<long long> n_hit{0}, n_wait{0}, n_miss{0}, b_fetched{0}, wait_ns{0};
	std::atomic<long long> fetch_ns_sum{0}, fetch_n{0};

	pid_t tid()
	{
		static thread_local pid_t t = (pid_t)syscall(SYS_gettid);
		return t;
	}

	// One worker: always serves the requested block that is due first; waits (wakeable)
	// until shortly before it is due when just-in-time fetching is on.
	void worker()
	{
		for (;;)
		{
			int seen = work.load();
			Stream *bs = nullptr;
			Slot *best = nullptr;
			for (int fd = 0; fd < kMaxFd; ++fd)
			{
				Stream *s = streams[fd].load(std::memory_order_acquire);
				if (!s || s->dead.load())
					continue;
				for (int i = 0; i < cfg().depth; ++i)
				{
					Slot &sl = s->slot[i];
					if (sl.state.load(std::memory_order_acquire) == REQUESTED && (!best || sl.due.load() < best->due.load()))
						bs = s, best = &sl;
				}
			}
			if (best && cfg().jit)
			{
				double lead = 2.0 * (fetch_n.load() ? fetch_ns_sum.load() / 1e9 / fetch_n.load() : 0.05) + 0.01;
				double d = best->due.load() - lead - now();
				if (d > 1e-4)
				{
					futex_wait_for(&work, seen, d); // woken early: rescan, another block may be due first
					if (best->due.load() - lead - now() > 1e-4)
						continue;
				}
			}
			if (best)
			{
				Slot &sl = *best;
				int exp = REQUESTED;
				if (sl.state.compare_exchange_strong(exp, LOADING, std::memory_order_acq_rel))
				{
					double t0 = now();
					ssize_t r = bs->dead.load() ? -1 : (ssize_t)syscall(SYS_pread64, bs->fd, sl.buf, sl.len, sl.off);
					fetch_ns_sum.fetch_add((long long)((now() - t0) * 1e9));
					fetch_n.fetch_add(1);
					sl.got = r;
					if (r > 0)
						b_fetched.fetch_add(r);
					sl.state.store(r >= 0 ? READY : FAILED, std::memory_order_release);
					futex_wake(&sl.state);
				}
			}
			pass.fetch_add(1);
			reap();
			if (!best)
				futex_wait_for(&work, seen, retired.load() ? 0.1 : 3600.0);
		}
	}
	std::atomic<bool> started{false};
	// After fork() the child has no worker thread (threads are not copied) but a copy
	// of the streams, possibly with blocks marked as being fetched. Start empty there.
	void after_fork_child()
	{
		for (auto &a : streams)
			a.store(nullptr, std::memory_order_relaxed); // leaked in the child, never freed
		retired.store(nullptr);
		work.store(0);
		started.store(false);
	}
	void start_worker()
	{
		static const int registered = pthread_atfork(nullptr, nullptr, after_fork_child);
		(void)registered;
		bool f = false;
		if (started.compare_exchange_strong(f, true))
			std::thread(worker).detach();
	}

	Stream *get(int fd, bool create)
	{
		if (fd < 0 || fd >= kMaxFd)
			return nullptr;
		Stream *s = streams[fd].load(std::memory_order_acquire);
		if (s || !create)
			return s;
		struct stat st;
		if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
			return nullptr;
		s = new Stream;
		s->fd = fd;
		s->owner = tid();
		Stream *expected = nullptr;
		if (!streams[fd].compare_exchange_strong(expected, s))
		{
			delete s;
			return expected;
		}
		return s;
	}

	struct Report
	{
		~Report()
		{
			long long h = n_hit.load(), w = n_wait.load(), m = n_miss.load();
			const char *r = getenv("PMI_RANK");
			if (h + w + m > 0 && (!r || !strcmp(r, "0")))
				fprintf(stderr, "TMIO prefetch > hits=%lld waited=%lld misses=%lld fetched_GB=%.3f wait_s=%.3f\n", h, w, m,
						b_fetched.load() / 1e9, wait_ns.load() / 1e9);
		}
	} report;
} // namespace

bool try_serve(int fd, void *buf, size_t count, off64_t offset, bool pos_read, ssize_t &ret)
{
	if (!cfg().on || count < cfg().min_bytes)
		return false;
	Stream *s = get(fd, false);
	if (!s || s->owner != tid() || s->dead.load())
		return false;
	if (!pos_read)
		offset = lseek64(fd, 0, SEEK_CUR);
	for (int i = 0; i < cfg().depth; ++i)
	{
		Slot &sl = s->slot[i];
		int st = sl.state.load(std::memory_order_acquire);
		if (st == FREE || sl.off != offset || sl.len != count)
			continue;
		bool waited = st == REQUESTED || st == LOADING;
		if (waited)
		{
			double t0 = now();
			if (st == REQUESTED) // the worker may be waiting until the block is due: needed now
			{
				sl.due.store(0);
				work.fetch_add(1);
				futex_wake(&work);
			}
			while ((st = sl.state.load(std::memory_order_acquire)) == REQUESTED || st == LOADING)
				futex_wait(&sl.state, st);
			wait_ns.fetch_add((long long)((now() - t0) * 1e9));
		}
		if (st == FAILED)
		{
			sl.state.store(FREE, std::memory_order_release);
			return false;
		}
		ret = sl.got;
		memcpy(buf, sl.buf, (size_t)sl.got);
		sl.state.store(FREE, std::memory_order_release);
		if (!pos_read)
			lseek64(fd, offset + sl.got, SEEK_SET);
		(waited ? n_wait : n_hit).fetch_add(1, std::memory_order_relaxed);
		after_read(fd, count, offset, true, ret, true); // keep the pattern and the pipeline going
		return true;
	}
	return false;
}

void after_read(int fd, size_t count, off64_t offset, bool pos_read, ssize_t ret, bool served)
{
	if (!cfg().on || count < cfg().min_bytes || ret <= 0)
		return;
	Stream *s = get(fd, true);
	if (!s || s->owner != tid() || s->dead.load())
		return;
	if (!pos_read)
		offset = lseek64(fd, 0, SEEK_CUR) - ret;
	if (!served && s->confirmed >= 1)
		n_miss.fetch_add(1, std::memory_order_relaxed);
	double t = now();
	off64_t step = offset - s->last_off;
	if (s->last_off >= 0 && count == s->last_len && step != 0 && step == s->stride)
		s->confirmed = std::min(s->confirmed + 1, 100);
	else if (s->last_off >= 0 && count == s->last_len && step != 0)
	{
		s->stride = step;
		s->confirmed = 0;
	}
	else
	{
		s->stride = 0;
		s->confirmed = 0;
	}
	if (s->last_t > 0)
	{
		double gap = t - s->last_t;
		s->period = s->period > 0 ? 0.7 * s->period + 0.3 * gap : gap;
	}
	s->last_off = offset;
	s->last_len = count;
	s->last_t = t;
	if (s->confirmed < 1)
		return;
	// a finished block that is not among the next expected reads is stale (the reader
	// passed it, or jumped elsewhere)
	for (int i = 0; i < cfg().depth; ++i)
	{
		Slot &sl = s->slot[i];
		int st = sl.state.load(std::memory_order_acquire);
		if (st != READY && st != FAILED)
			continue;
		off64_t k = (sl.off - offset) / s->stride;
		if (sl.len != count || (sl.off - offset) % s->stride != 0 || k < 1 || k > cfg().depth)
			sl.state.store(FREE, std::memory_order_release);
	}
	double period = cfg().period > 0 ? cfg().period : s->period;
	bool requested = false;
	for (int k = 1; k <= cfg().depth; ++k)
	{
		off64_t want = offset + k * s->stride;
		if (want < 0)
			break;
		bool have = false;
		int free_i = -1;
		for (int i = 0; i < cfg().depth; ++i)
		{
			int st = s->slot[i].state.load(std::memory_order_acquire);
			if (st != FREE && s->slot[i].off == want && s->slot[i].len == count)
				have = true;
			else if (st == FREE && free_i < 0)
				free_i = i;
		}
		if (have)
			continue;
		if (free_i < 0)
			break;
		Slot &sl = s->slot[free_i];
		if (sl.cap < count)
		{
			free(sl.buf);
			sl.buf = static_cast<char *>(malloc(count));
			sl.cap = sl.buf ? count : 0;
			if (!sl.buf)
				return;
		}
		sl.off = want;
		sl.len = count;
		sl.due.store(t + k * period);
		sl.state.store(REQUESTED, std::memory_order_release);
		requested = true;
	}
	if (requested)
	{
		start_worker();
		work.fetch_add(1);
		futex_wake(&work);
	}
}

void forget(int fd)
{
	if (fd < 0 || fd >= kMaxFd)
		return;
	Stream *s = streams[fd].load(std::memory_order_acquire);
	if (!s)
		return;
	// The worker may still use the stream: retire it, the worker frees it later.
	s->dead.store(true);
	streams[fd].store(nullptr, std::memory_order_release);
	s->retired_pass = pass.load();
	s->next_retired = retired.load();
	while (!retired.compare_exchange_weak(s->next_retired, s))
		;
	work.fetch_add(1);
	futex_wake(&work);
}

} // namespace posix_pf
} // namespace tmio
#endif
