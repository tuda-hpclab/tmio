#include "tmio.h"

#if ENABLE_LIBC_TRACE == 1
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#include <stdio.h>
#include <time.h>
#include <aio.h>

#ifdef __linux__
#ifndef _GNU_SOURCE
#define _GNU_SOURCE // For preadv2, must be defined before including any headers
#endif
#include <sys/uio.h>
#endif

// Check for the prototype
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 10))
// preadv is available in glibc since 2.10
#define HAVE_PREADV
#endif
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 26))
// preadv2 is available in glibc since 2.26
#define HAVE_PREADV2
#endif


IOtraceLibc& get_libc_iotrace() {
	// Must use static IOtraceLibc instance to ensure a single instance is initialized when first used.
	// TODO: Might need to use a mutex to protect the instance creation if multiple threads might access it simultaneously.
	// `thread_local` is for some MPI implementations that has a separate MPI progress thread, 
	// which differs from the main thread, and both the main thread and the MPI progress thread
	// might access the IOtraceLibc instance simultaneously.  So we use thread_local to ensure
	// that each thread has its own instance of IOtraceLibc.
    static thread_local IOtraceLibc instance;
    return instance;
}

TMIO_FORWARD_DECL(open, int, (const char *path, int flags, ...));
// See：https://github.com/darshan-hpc/darshan/issues/253 for `__open_2`
TMIO_FORWARD_DECL(__open_2, int, (const char *path, int oflag));
TMIO_FORWARD_DECL(open64, int, (const char *path, int flags, ...));
TMIO_FORWARD_DECL(openat, int, (int dirfd, const char *pathname, int flags, ...));
TMIO_FORWARD_DECL(openat64, int, (int dirfd, const char *pathname, int flags, ...));
// TMIO_FORWARD_DECL(creat, int, (const char* path, mode_t mode));
// TMIO_FORWARD_DECL(creat64, int, (const char* path, mode_t mode));
TMIO_FORWARD_DECL(close, int, (int fd));

TMIO_FORWARD_DECL(aio_read, int, (struct aiocb * aiocbp));
TMIO_FORWARD_DECL(aio_read64, int, (struct aiocb64 * aiocbp));
TMIO_FORWARD_DECL(aio_write, int, (struct aiocb * aiocbp));
TMIO_FORWARD_DECL(aio_write64, int, (struct aiocb64 * aiocbp));
TMIO_FORWARD_DECL(aio_error, int, (const struct aiocb *aiocbp));
TMIO_FORWARD_DECL(aio_cancel, int, (int fd, struct aiocb *aiocbp));
TMIO_FORWARD_DECL(aio_cancel64, int, (int fd, struct aiocb64 *aiocbp));
// `restrict` said cannot be multiple pointer to the same object, but C++ does not support `restrict` keyword, so we use `__restrict__`
TMIO_FORWARD_DECL(aio_suspend, int, (const struct aiocb *const aiocb_list[], int n, const struct timespec *__restrict__ timeout));
TMIO_FORWARD_DECL(aio_return, ssize_t, (struct aiocb * aiocbp));
TMIO_FORWARD_DECL(aio_return64, ssize_t, (struct aiocb64 * aiocbp));
TMIO_FORWARD_DECL(lio_listio, int, (int mode, struct aiocb *const aiocb_list[], int nitems, struct sigevent *sevp));
TMIO_FORWARD_DECL(lio_listio64, int, (int mode, struct aiocb64 *const aiocb_list[], int nitems, struct sigevent *sevp));

#if BW_LIMIT_POSIX_AIO == 1
#include "interfaces/iouring_interface.h"
#include <liburing.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

// Reimplements POSIX AIO (aio_write/aio_read/aio_error/aio_return/aio_suspend/
// lio_listio) on top of TMIO's own io_uring instance instead of glibc's AIO,
// so submissions/completions become observable points to bandwidth-limit
// against (see ioflags.h's BW_LIMIT_POSIX_AIO comment). Tracing keeps using
// get_libc_iotrace() exactly as before (unchanged call sites below); this
// namespace only replaces *how* the bytes actually move.
//
// The ring here is deliberately never registered with the io_uring tracer
// (get_iouring_iotrace()/Register_Ring, see tmio_real_io_uring_queue_init):
// it's an implementation detail of POSIX AIO emulation, not an
// application-level io_uring the app is directly responsible for. Registering
// it would make get_iouring_iotrace() double-count transactions already
// reported here via get_libc_iotrace().
#ifdef BW_LIMIT
// EMPI_DESIRED_BW_I{WRITE,READ}: the same globals Bw_limit writes to and the
// bw-limit MPICH's ROMIO patch reads (see include/bw_limit.h and
// dep/bw_limit_mpich/.../async_io_funcs.c). Only declared/used when linked
// against that MPICH build (docs/bandwidth_limit.md). Declared at file scope,
// matching bw_limit.cxx's own convention for these externs -- inside a
// namespace, C++ name-mangles the declaration and it no longer matches the
// plain C symbol these globals actually have.
extern long double EMPI_DESIRED_BW_IWRITE;
extern long double EMPI_DESIRED_BW_IREAD;
extern long double EMPI_SCALE_BW_IWRITE;
extern long double EMPI_SCALE_BW_IREAD;
extern long int EMPI_IOBLOCK;
#endif

#include <memory>
#include <atomic>
#include <algorithm>
#include <climits>

namespace tmio_posix_aio
{
    struct CompletionState
    {
        bool done = false;
        long long res = 0; // >=0: bytes transferred; <0: -errno
    };

#ifdef BW_LIMIT
    // Submission-time pacing, mirroring the bw-limit MPICH's ROMIO patch
    // (control_bw_operation in async_io_funcs.c): a request is split into
    // sub-requests of EMPI_IOBLOCK bytes, and sub-request i may not start
    // before t0 + (bytes before it) / bw. Unlike sleeping once after the whole
    // request, this flattens the *instantaneous* transfer rate seen by the
    // storage, not just the request's average.
    //
    // The schedule is handed to the kernel as one linked SQE chain
    //   [T0 ->] W0 -> T1 -> W1 -> T2 -> ... -> W(n-1) -> Tn
    // (T0 only when the request must wait for earlier ones; see next_slot)
    // where Ti is an IORING_OP_TIMEOUT with an absolute CLOCK_MONOTONIC
    // deadline. Absolute deadlines make a slow chunk eat into the next wait
    // (same effect as ROMIO's time_excess carry-over), and the chain progresses
    // inside the kernel without needing a helper thread or the application to
    // poll. The trailing Tn keeps the old contract that completion becomes
    // observable at the target duration. IORING_TIMEOUT_ETIME_SUCCESS (Linux
    // >= 5.16) stops an expiring timer from severing the chain; a failed or
    // short chunk, or a cancel, still severs it (remaining links complete with
    // -ECANCELED).
    //
    // user_data: chunk SQEs carry the PacedOp*, timer SQEs carry PacedOp*|1.
    struct PacedOp
    {
        struct aiocb *cb = nullptr;
        unsigned outstanding = 0; // CQEs still expected for this chain
        long long total = 0;      // bytes moved by completed chunks
        int first_err = 0;        // first real (non link-severing) error, as -errno
        bool user_canceled = false;
        bool is_write = false;
        long long slot_end_ns = 0; // end of this request's slot on the shared timeline
        std::vector<struct __kernel_timespec> deadlines; // must outlive submission
    };

    // Default sub-request size when EMPI_IOBLOCK is unset (matches the 200 kB
    // TMIO's Bw_limit sets for the MPICH path).
    inline constexpr long long kDefaultChunkBytes = 200'000;
    // Upper bound on sub-requests per request; larger requests get larger
    // chunks so a chain (2 SQEs per chunk) always fits the submission queue.
    inline constexpr unsigned kMaxChunks = 256;
    inline constexpr unsigned kRingEntries = 1024;
#else
    inline constexpr unsigned kRingEntries = 64;
#endif

    // NOTE: thread_local, same limitation as tmio::in_mpi_io_call (see
    // tmio_helper_functions.h): an aiocb submitted on one thread cannot be
    // waited on / queried for completion from another thread.
    struct RingContext
    {
        struct io_uring ring{};
        bool initialized = false;
        std::unordered_map<const struct aiocb *, CompletionState> completions;
        std::unordered_set<struct aiocb *> pending; // submitted, not yet completed -- for aio_cancel
#ifdef BW_LIMIT
        std::unordered_map<const PacedOp *, std::unique_ptr<PacedOp>> paced_ops; // in-flight paced chains
        std::unordered_map<const struct aiocb *, PacedOp *> paced_by_cb;
#endif

        ~RingContext()
        {
            if (initialized)
                io_uring_queue_exit(&ring);
        }
    };

    inline thread_local RingContext ring_ctx;

    // Whether io_uring can be used at all in this process. Sites may disable
    // it (kernel.io_uring_disabled = 2, e.g. Lichtenberg II); then every POSIX
    // AIO call goes to glibc as without BW_LIMIT_POSIX_AIO, so tracing keeps
    // working and only POSIX-level bandwidth limiting is lost. Probed once;
    // the answer is fixed for the process so an aiocb never mixes backends.
    inline bool available()
    {
        static const bool ok = []
        {
            struct io_uring probe{};
            int rc = tmio_real_io_uring_queue_init(1, &probe, 0);
            if (rc < 0)
            {
                fprintf(stderr, "TMIO > io_uring unavailable (%s); POSIX AIO uses glibc, without POSIX-level bandwidth limiting\n", strerror(-rc));
                return false;
            }
            io_uring_queue_exit(&probe);
            return true;
        }();
        return ok;
    }

    inline void ensure_ring_initialized()
    {
        if (ring_ctx.initialized)
            return;
        int rc = tmio_real_io_uring_queue_init(kRingEntries, &ring_ctx.ring, 0);
        if (rc < 0)
        {
            fprintf(stderr, "TMIO > failed to initialize io_uring for POSIX AIO emulation: %s\n", strerror(-rc));
            exit(1);
        }
        ring_ctx.initialized = true;
    }
#ifdef BW_LIMIT
    // Effective target bandwidth (bytes/s) for this transaction, or 0 for
    // "don't pace". Same inputs ROMIO's control_bw_operation uses.
    inline long double target_bw(bool is_write)
    {
        // Transactions with no MPI-IO in their call chain always pace here
        // regardless of BW_LIMIT_LAYER; only skip when MPI-IO's own ROMIO
        // patch already paces this one (see ioflags.h's BW_LIMIT_LAYER doc).
        if (tmio::in_mpi_io_call && BW_LIMIT_LAYER == 0)
            return 0.0L;
        long double bw = is_write ? EMPI_DESIRED_BW_IWRITE * EMPI_SCALE_BW_IWRITE
                                  : EMPI_DESIRED_BW_IREAD * EMPI_SCALE_BW_IREAD;
        return bw > 0.0L ? bw : 0.0L;
    }

    inline struct __kernel_timespec to_kts(long double seconds)
    {
        struct __kernel_timespec ts;
        ts.tv_sec = static_cast<long long>(seconds);
        ts.tv_nsec = static_cast<long long>((seconds - static_cast<long double>(ts.tv_sec)) * 1e9L);
        if (ts.tv_nsec >= 1'000'000'000LL)
        {
            ts.tv_sec += 1;
            ts.tv_nsec -= 1'000'000'000LL;
        }
        return ts;
    }

    // Folds one CQE of a paced chain into its PacedOp. Returns the aiocb whose
    // request just finished (all chain CQEs seen), or nullptr if still running.
    inline struct aiocb *record_paced(PacedOp *op, bool is_timer, int res)
    {
        if (res == -ECANCELED)
        {
            // Either an explicit aio_cancel, or the chain was severed after a
            // short/failed chunk; only the former is the request's error.
            if (op->user_canceled && !op->first_err)
                op->first_err = -ECANCELED;
        }
        else if (is_timer)
        {
            // -ETIME is a timer's normal expiry; nothing else to record.
        }
        else if (res < 0)
        {
            if (!op->first_err)
                op->first_err = res;
        }
        else
            op->total += res;

        if (--op->outstanding > 0)
            return nullptr;

        struct aiocb *cb = op->cb;
        long long result = op->first_err ? op->first_err : op->total;
        ring_ctx.paced_by_cb.erase(cb);
        ring_ctx.paced_ops.erase(op);
        ring_ctx.pending.erase(cb);
        ring_ctx.completions[cb] = {true, result};
        return cb;
    }
#endif

    // Records one io_uring completion, refreshes Bw_limit's next-round
    // bandwidth target, and makes the request observable via
    // ring_ctx.completions. Returns the aiocb that finished, or nullptr when
    // the CQE was an intermediate step of a paced chain.
    inline const struct aiocb *record_completion(struct io_uring_cqe *cqe)
    {
        void *data = io_uring_cqe_get_data(cqe);
        int res = cqe->res;
        io_uring_cqe_seen(&ring_ctx.ring, cqe);

        struct aiocb *aiocbp = nullptr;
#ifdef BW_LIMIT
        auto raw = reinterpret_cast<uintptr_t>(data);
        auto pit = ring_ctx.paced_ops.find(reinterpret_cast<const PacedOp *>(raw & ~uintptr_t{1}));
        if (pit != ring_ctx.paced_ops.end())
        {
            aiocbp = record_paced(pit->second.get(), raw & 1, res);
            if (!aiocbp)
                return nullptr;
        }
        else
#endif
        {
            aiocbp = reinterpret_cast<struct aiocb *>(data);
            ring_ctx.pending.erase(aiocbp);
            ring_ctx.completions[aiocbp] = {true, res};
        }

#if BW_LIMIT_GRANULARITY == 1
        get_libc_iotrace().apply_bw_limit();
#elif defined CUSTOM_MPI
        get_libc_iotrace().set_custom_throughput();
#endif
        return aiocbp;
    }

    // Records every ready completion (if any) without blocking.
    inline void drain_ready_completions()
    {
        struct io_uring_cqe *cqe;
        while (io_uring_peek_cqe(&ring_ctx.ring, &cqe) == 0)
            record_completion(cqe);
    }

    inline void prep_rw(struct io_uring_sqe *sqe, const struct aiocb *aiocbp, bool is_write, size_t skip, size_t len)
    {
        char *buf = static_cast<char *>(const_cast<void *>(aiocbp->aio_buf)) + skip;
        auto off = static_cast<__u64>(aiocbp->aio_offset) + skip;
        if (is_write)
            io_uring_prep_write(sqe, aiocbp->aio_fildes, buf, static_cast<unsigned>(len), off);
        else
            io_uring_prep_read(sqe, aiocbp->aio_fildes, buf, static_cast<unsigned>(len), off);
    }

    // Grabs `n` free SQEs, draining/submitting first if the queue is short.
    inline bool reserve_sqes(unsigned n)
    {
        if (io_uring_sq_space_left(&ring_ctx.ring) >= n)
            return true;
        drain_ready_completions();
        return io_uring_sq_space_left(&ring_ctx.ring) >= n;
    }

#ifdef BW_LIMIT
    // EMPI_DESIRED_BW_I* is the rank's *aggregate* target (Bw_limit derives
    // it from the phase's summed bandwidth, B_sum), and the bw-limit MPICH
    // honours it by draining one queue on one thread. Pacing each request on
    // its own would let N concurrent requests run at N x the target, so paced
    // requests of one direction are serialized on a process-wide timeline
    // instead: a request starts at max(now, end of the previous one) and
    // reserves nbytes / bw seconds of it. Shared across threads, since the
    // io_uring rings themselves are thread_local.
    // Lock-free: one atomic compare-exchange per request, no mutex.
    inline std::atomic<long long> busy_until_ns[2] = {0, 0}; // [0] read, [1] write

    inline long long next_slot(bool is_write, long long now_ns, long long duration_ns)
    {
        auto &end = busy_until_ns[is_write ? 1 : 0];
        long long cur = end.load(std::memory_order_relaxed);
        long long start;
        do
            start = cur > now_ns ? cur : now_ns;
        while (!end.compare_exchange_weak(cur, start + duration_ns, std::memory_order_relaxed));
        return start;
    }

    // On cancel, hand back the unused rest of this request's slot if no later
    // request has queued behind it (otherwise those are already scheduled).
    inline void release_slot(bool is_write, long long slot_end_ns, long long now_ns)
    {
        long long expected = slot_end_ns;
        busy_until_ns[is_write ? 1 : 0].compare_exchange_strong(expected, now_ns, std::memory_order_relaxed);
    }
#endif

#ifdef BW_LIMIT
    // Submits aiocbp as a paced chain (see PacedOp). Returns 0, or -1/errno.
    inline int submit_paced(struct aiocb *aiocbp, bool is_write, long double bw)
    {
        const long long nbytes = static_cast<long long>(aiocbp->aio_nbytes);
        long long chunk = EMPI_IOBLOCK > 0 ? static_cast<long long>(EMPI_IOBLOCK) : kDefaultChunkBytes;
        if ((nbytes + chunk - 1) / chunk > kMaxChunks)
            chunk = (nbytes + kMaxChunks - 1) / kMaxChunks;
        const unsigned nchunks = static_cast<unsigned>(nbytes > 0 ? (nbytes + chunk - 1) / chunk : 1);

        // +1 SQE for the leading timer when this request has to queue
        // behind earlier ones (see next_slot()).
        if (!reserve_sqes(2 * nchunks + 1))
        {
            errno = EAGAIN;
            return -1;
        }

        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);
        const long long now_ns = static_cast<long long>(now.tv_sec) * 1'000'000'000LL + now.tv_nsec;
        const long long dur_ns = static_cast<long long>(static_cast<long double>(nbytes) / bw * 1e9L);
        const long long start_ns = next_slot(is_write, now_ns, dur_ns);
        const bool delayed_start = start_ns > now_ns;
        const long double t0 = static_cast<long double>(start_ns) * 1e-9L;

        auto owned = std::make_unique<PacedOp>();
        PacedOp *op = owned.get();
        op->cb = aiocbp;
        op->is_write = is_write;
        op->slot_end_ns = start_ns + dur_ns;
        op->outstanding = 2 * nchunks + (delayed_start ? 1 : 0);
        // Exact capacity: SQEs hold pointers into this vector, so it must
        // never reallocate.
        op->deadlines.reserve(nchunks + 1);
        void *timer_tag = reinterpret_cast<void *>(reinterpret_cast<uintptr_t>(op) | 1);

        if (delayed_start)
        {
            op->deadlines.push_back(to_kts(t0));
            struct io_uring_sqe *sqe = io_uring_get_sqe(&ring_ctx.ring);
            io_uring_prep_timeout(sqe, &op->deadlines.back(), 0, IORING_TIMEOUT_ABS | IORING_TIMEOUT_ETIME_SUCCESS);
            io_uring_sqe_set_data(sqe, timer_tag);
            sqe->flags |= IOSQE_IO_LINK;
        }

        long long done = 0;
        for (unsigned i = 0; i < nchunks; ++i)
        {
            long long len = std::min(chunk, nbytes - done);

            struct io_uring_sqe *sqe = io_uring_get_sqe(&ring_ctx.ring);
            prep_rw(sqe, aiocbp, is_write, static_cast<size_t>(done), static_cast<size_t>(len));
            io_uring_sqe_set_data(sqe, op);
            sqe->flags |= IOSQE_IO_LINK;
            done += len;

            op->deadlines.push_back(to_kts(t0 + static_cast<long double>(done) / bw));
            sqe = io_uring_get_sqe(&ring_ctx.ring);
            io_uring_prep_timeout(sqe, &op->deadlines.back(), 0, IORING_TIMEOUT_ABS | IORING_TIMEOUT_ETIME_SUCCESS);
            io_uring_sqe_set_data(sqe, timer_tag);
            if (i + 1 < nchunks)
                sqe->flags |= IOSQE_IO_LINK;
        }

        ring_ctx.completions.erase(aiocbp); // Fresh request; drop any stale prior completion.
        ring_ctx.paced_by_cb[aiocbp] = op;
        ring_ctx.paced_ops.emplace(op, std::move(owned));
        ring_ctx.pending.insert(aiocbp);

        int rc = io_uring_submit(&ring_ctx.ring);
        if (rc < 0)
        {
            ring_ctx.pending.erase(aiocbp);
            ring_ctx.paced_by_cb.erase(aiocbp);
            ring_ctx.paced_ops.erase(op);
            errno = -rc;
            return -1;
        }
        return 0;
    }
#endif

    // Submits one aiocb: as a paced chain when a bandwidth limit applies
    // (BW_LIMIT builds), otherwise as a single io_uring read or write SQE.
    // Mirrors aio_write/aio_read's return contract: 0 on successful enqueue,
    // -1/errno on failure.
    inline int submit_one(struct aiocb *aiocbp, bool is_write)
    {
        ensure_ring_initialized();

#ifdef BW_LIMIT
        long double bw = target_bw(is_write);
        if (bw > 0.0L)
            return submit_paced(aiocbp, is_write, bw);
#endif

        if (!reserve_sqes(1))
        {
            errno = EAGAIN;
            return -1;
        }
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring_ctx.ring);
        prep_rw(sqe, aiocbp, is_write, 0, aiocbp->aio_nbytes);
        io_uring_sqe_set_data(sqe, aiocbp);
        ring_ctx.completions.erase(aiocbp); // Fresh request; drop any stale prior completion.

        int rc = io_uring_submit(&ring_ctx.ring);
        if (rc < 0)
        {
            errno = -rc;
            return -1;
        }
        ring_ctx.pending.insert(aiocbp);
        return 0;
    }

    // Returns EINPROGRESS, 0 (success), or a positive errno, matching aio_error's contract.
    inline int error_of(const struct aiocb *aiocbp)
    {
        drain_ready_completions();
        auto it = ring_ctx.completions.find(aiocbp);
        if (it == ring_ctx.completions.end() || !it->second.done)
            return EINPROGRESS;
        return it->second.res >= 0 ? 0 : -it->second.res;
    }

    // Consumes the recorded completion for aiocbp, matching aio_return's
    // contract (bytes transferred, or -1/errno). Per POSIX, calling this
    // again for the same aiocb before a new submission is undefined; we free
    // the entry to bound memory instead of tracking that explicitly.
    inline ssize_t return_of(struct aiocb *aiocbp)
    {
        auto it = ring_ctx.completions.find(aiocbp);
        if (it == ring_ctx.completions.end() || !it->second.done)
        {
            errno = EINVAL;
            return -1;
        }
        ssize_t result;
        if (it->second.res >= 0)
            result = it->second.res;
        else
        {
            errno = -it->second.res;
            result = -1;
        }
        ring_ctx.completions.erase(it);
        return result;
    }

    // Blocks until aiocbp's completion is recorded (or a wait error occurs).
    inline void wait_for(const struct aiocb *aiocbp)
    {
        ensure_ring_initialized();
        while (!(ring_ctx.completions.count(aiocbp) && ring_ctx.completions[aiocbp].done))
        {
            struct io_uring_cqe *cqe = nullptr;
            int rc = io_uring_wait_cqe(&ring_ctx.ring, &cqe);
            if (rc < 0)
            {
                errno = -rc;
                return;
            }
            record_completion(cqe);
        }
    }

    // aio_suspend: blocks until at least one of `list`'s entries has completed,
    // or until the caller's (relative) timeout has elapsed in total. Paced
    // chains produce many intermediate CQEs, so each wakeup re-arms the wait
    // with only the time remaining until one fixed deadline.
    inline int suspend(const struct aiocb *const list[], int nitems, const struct timespec *timeout)
    {
        ensure_ring_initialized();

        auto is_target = [&](const struct aiocb *p)
        {
            for (int i = 0; i < nitems; ++i)
                if (list[i] == p)
                    return true;
            return false;
        };

        drain_ready_completions();
        for (int i = 0; i < nitems; ++i)
        {
            if (list[i] && ring_ctx.completions.count(list[i]) && ring_ctx.completions[list[i]].done)
                return 0;
        }

        auto mono_ns = []()
        {
            struct timespec ts;
            clock_gettime(CLOCK_MONOTONIC, &ts);
            return static_cast<long long>(ts.tv_sec) * 1'000'000'000LL + ts.tv_nsec;
        };
        const long long deadline_ns = timeout ? mono_ns() + static_cast<long long>(timeout->tv_sec) * 1'000'000'000LL + timeout->tv_nsec : 0;

        for (;;)
        {
            struct io_uring_cqe *cqe = nullptr;
            int rc;
            if (timeout)
            {
                long long left = deadline_ns - mono_ns();
                if (left < 0)
                    left = 0;
                struct __kernel_timespec kts;
                kts.tv_sec = left / 1'000'000'000LL;
                kts.tv_nsec = left % 1'000'000'000LL;
                rc = io_uring_wait_cqe_timeout(&ring_ctx.ring, &cqe, &kts);
            }
            else
                rc = io_uring_wait_cqe(&ring_ctx.ring, &cqe);

            if (rc == -ETIME)
            {
                errno = EAGAIN;
                return -1;
            }
            if (rc < 0)
            {
                errno = -rc;
                return -1;
            }

            const struct aiocb *cbp = record_completion(cqe);
            if (cbp && is_target(cbp))
                return 0;
        }
    }

    // Sentinel user_data for a cancel operation's own SQE/CQE, so
    // record_completion() (which assumes any other user_data is an aiocb*)
    // never sees it: cancel_one() intercepts and consumes it directly.
    inline char cancel_op_marker;

    // Submits an IORING_OP_ASYNC_CANCEL for `key` and blocks for its own CQE,
    // recording any other (unrelated) completions normally along the way.
    // Returns the cancel CQE's res (0 / count of canceled requests, -ENOENT,
    // -EALREADY), or INT_MIN with errno set on a submission/wait failure.
    inline int run_cancel(__u64 key, int flags)
    {
        if (!reserve_sqes(1))
        {
            errno = EAGAIN;
            return INT_MIN;
        }
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring_ctx.ring);
        io_uring_prep_cancel64(sqe, key, flags);
        io_uring_sqe_set_data(sqe, &cancel_op_marker);

        int rc = io_uring_submit(&ring_ctx.ring);
        if (rc < 0)
        {
            errno = -rc;
            return INT_MIN;
        }
        for (;;)
        {
            struct io_uring_cqe *cqe = nullptr;
            int wrc = io_uring_wait_cqe(&ring_ctx.ring, &cqe);
            if (wrc < 0)
            {
                errno = -wrc;
                return INT_MIN;
            }
            if (io_uring_cqe_get_data(cqe) == &cancel_op_marker)
            {
                int res = cqe->res;
                io_uring_cqe_seen(&ring_ctx.ring, cqe);
                return res;
            }
            record_completion(cqe);
        }
    }

#ifdef BW_LIMIT
    // Cancels a paced chain. Only the chunk or timer currently armed in the
    // kernel can be found by a cancel (not-yet-started links are not), but
    // canceling it severs the chain, so the remaining links complete with
    // -ECANCELED. If the armed step is a chunk already in flight (-EALREADY),
    // wait for the next CQE and retry: the chain is finite, so this ends.
    inline int cancel_paced(struct aiocb *aiocbp, PacedOp *op)
    {
        op->user_canceled = true;
        {
            struct timespec ts;
            clock_gettime(CLOCK_MONOTONIC, &ts);
            release_slot(op->is_write, op->slot_end_ns, static_cast<long long>(ts.tv_sec) * 1'000'000'000LL + ts.tv_nsec);
        }
        auto key = static_cast<__u64>(reinterpret_cast<uintptr_t>(op));
        while (ring_ctx.paced_by_cb.count(aiocbp))
        {
            int t = run_cancel(key | 1, IORING_ASYNC_CANCEL_ALL);
            if (t == INT_MIN)
                return -1;
            if (!ring_ctx.paced_by_cb.count(aiocbp))
                break;
            int w = run_cancel(key, IORING_ASYNC_CANCEL_ALL);
            if (w == INT_MIN)
                return -1;
            if (t > 0 || w > 0)
            {
                wait_for(aiocbp);
                break;
            }
            if (!ring_ctx.paced_by_cb.count(aiocbp))
                break;
            struct io_uring_cqe *cqe = nullptr;
            int wrc = io_uring_wait_cqe(&ring_ctx.ring, &cqe);
            if (wrc < 0)
            {
                errno = -wrc;
                return -1;
            }
            record_completion(cqe);
        }
        auto it = ring_ctx.completions.find(aiocbp);
        return (it != ring_ctx.completions.end() && it->second.res == -ECANCELED) ? AIO_CANCELED : AIO_ALLDONE;
    }
#endif

    // aio_cancel(fd, aiocbp): best-effort cancel of one specific request.
    // Returns AIO_CANCELED, AIO_NOTCANCELED, or AIO_ALLDONE (see <aio.h>).
    inline int cancel_one(struct aiocb *aiocbp)
    {
        ensure_ring_initialized();
        drain_ready_completions();

        if (ring_ctx.completions.count(aiocbp) && ring_ctx.completions[aiocbp].done)
            return AIO_ALLDONE;
        if (!ring_ctx.pending.count(aiocbp))
            return AIO_ALLDONE; // never submitted on this thread's ring, or already reaped

#ifdef BW_LIMIT
        auto pit = ring_ctx.paced_by_cb.find(aiocbp);
        if (pit != ring_ctx.paced_by_cb.end())
            return cancel_paced(aiocbp, pit->second);
#endif

        int cancel_res = run_cancel(static_cast<__u64>(reinterpret_cast<uintptr_t>(aiocbp)), 0);
        if (cancel_res == INT_MIN)
            return -1;

        // On success the target's own completion (res == -ECANCELED) should
        // now be ready too; drain it so aio_error()/aio_return() see it.
        drain_ready_completions();

        if (cancel_res == 0)
            return AIO_CANCELED;
        if (cancel_res == -EALREADY)
            return AIO_NOTCANCELED;
        // -ENOENT or anything else: target wasn't found on this ring (raced
        // with its own completion, or already reaped).
        return ring_ctx.pending.count(aiocbp) ? AIO_NOTCANCELED : AIO_ALLDONE;
    }

    // aio_cancel(fd, NULL): best-effort cancel of every outstanding request
    // for fd that was submitted on this thread's ring.
    inline int cancel_all(int fd)
    {
        ensure_ring_initialized();
        drain_ready_completions();

        std::vector<struct aiocb *> targets;
        for (auto *p : ring_ctx.pending)
            if (p->aio_fildes == fd)
                targets.push_back(p);

        if (targets.empty())
            return AIO_ALLDONE;

        bool all_canceled = true;
        for (auto *p : targets)
            if (cancel_one(p) != AIO_CANCELED)
                all_canceled = false;
        return all_canceled ? AIO_CANCELED : AIO_NOTCANCELED;
    }

    // lio_listio helpers: submit every non-NOP item, and/or block until every
    // submitted item has completed. Returns 0 if all items succeeded, else -1
    // with errno set to the first failure's error.
    inline int submit_batch(struct aiocb *const list[], int nitems)
    {
        int first_errno = 0;
        for (int i = 0; i < nitems; ++i)
        {
            if (!list[i] || list[i]->aio_lio_opcode == LIO_NOP)
                continue;
            bool is_write = (list[i]->aio_lio_opcode == LIO_WRITE);
            if (submit_one(list[i], is_write) != 0 && !first_errno)
                first_errno = errno;
        }
        if (first_errno)
        {
            errno = first_errno;
            return -1;
        }
        return 0;
    }

    inline int wait_batch(struct aiocb *const list[], int nitems)
    {
        int first_errno = 0;
        for (int i = 0; i < nitems; ++i)
        {
            if (!list[i] || list[i]->aio_lio_opcode == LIO_NOP)
                continue;
            wait_for(list[i]);
            auto it = ring_ctx.completions.find(list[i]);
            if (it != ring_ctx.completions.end() && it->second.res < 0 && !first_errno)
                first_errno = -it->second.res;
        }
        if (first_errno)
        {
            errno = first_errno;
            return -1;
        }
        return 0;
    }
} // namespace tmio_posix_aio
#endif // BW_LIMIT_POSIX_AIO

TMIO_FORWARD_DECL(read, ssize_t, (int fd, void *buf, size_t count));
TMIO_FORWARD_DECL(write, ssize_t, (int fd, const void *buf, size_t count));
TMIO_FORWARD_DECL(pread, ssize_t, (int fd, void *buf, size_t count, off_t offset));
TMIO_FORWARD_DECL(pread64, ssize_t, (int fd, void *buf, size_t count, off64_t offset));
TMIO_FORWARD_DECL(pwrite, ssize_t, (int fd, const void *buf, size_t count, off_t offset));
TMIO_FORWARD_DECL(pwrite64, ssize_t, (int fd, const void *buf, size_t count, off64_t offset));
TMIO_FORWARD_DECL(readv, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset));
#ifdef HAVE_PREADV
TMIO_FORWARD_DECL(preadv, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset));
TMIO_FORWARD_DECL(preadv64, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset));
#endif // HAVE_PREADV
#ifdef HAVE_PREADV2
TMIO_FORWARD_DECL(preadv2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset, int flags));
TMIO_FORWARD_DECL(preadv64v2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags));
#endif // HAVE_PREADV2
TMIO_FORWARD_DECL(writev, ssize_t, (int fd, const struct iovec *iov, int iovcnt));
#ifdef HAVE_PREADV
TMIO_FORWARD_DECL(pwritev, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset));
TMIO_FORWARD_DECL(pwritev64, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset));
#endif // HAVE_PREADV
#ifdef HAVE_PREADV2
TMIO_FORWARD_DECL(pwritev2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off_t offset, int flags));
TMIO_FORWARD_DECL(pwritev64v2, ssize_t, (int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags));
#endif // HAVE_PREADV2

#if defined POSIX_PREFETCH && POSIX_PREFETCH == 1
#include "posix_prefetch.h"
#define TMIO_PF_ON 1
#else
#define TMIO_PF_ON 0
#endif

#if BW_LIMIT_POSIX_SYNC == 1
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <cstdlib>
#include <linux/magic.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <vector>
// Pacing of blocking writes (see BW_LIMIT_POSIX_SYNC in ioflags.h). Process-wide
// state is kept in atomics (no lock): writer threads may be created anew for every
// checkpoint, so per-thread state would forget the previous burst.
namespace tmio
{
namespace sync_pace
{
	// TOL and BW_LIMIT_IOBLOCK are only defined in BW_LIMIT builds (ioflags.h)
#ifdef TOL
	constexpr double kTol = TOL;
#else
	constexpr double kTol = 1.1;
#endif
#ifdef BW_LIMIT_IOBLOCK
	constexpr size_t kBlock = BW_LIMIT_IOBLOCK;
#else
	constexpr size_t kBlock = 200000;
#endif
	struct Cfg
	{
		int mode;		 // 0 off, 1 background threads only, 2 all threads
		double fixed_bw; // bytes/s, 0: learned
		double gap;		 // s
		size_t block;	 // bytes
		size_t min_write; // smaller writes are never paced (bytes)
		bool mpiio;		 // also pace blocking MPI-IO writes issued by background threads
	};
	inline const Cfg &cfg()
	{
		static const Cfg c = []
		{
			Cfg r{1, 0.0, 0.25, kBlock, 64 * 1024, false};
			if (const char *m = getenv("TMIO_SYNC_PACE"))
				r.mode = !strcmp(m, "off") ? 0 : !strcmp(m, "all") ? 2 : 1;
			if (const char *b = getenv("TMIO_SYNC_BW_MBS"))
				r.fixed_bw = atof(b) * 1e6;
			if (const char *g = getenv("TMIO_CKPT_GAP_S"))
				r.gap = atof(g);
			if (const char *m = getenv("TMIO_SYNC_PACE_MIN_KB"))
				r.min_write = (size_t)atol(m) * 1024;
			if (const char *m = getenv("TMIO_SYNC_PACE_MPIIO"))
				r.mpiio = !strcmp(m, "1");
			return r;
		}();
		return c;
	}
	inline double now()
	{
		struct timespec ts;
		clock_gettime(CLOCK_MONOTONIC, &ts);
		return ts.tv_sec + ts.tv_nsec * 1e-9;
	}
	inline std::atomic<double> burst_start{-1.0}, last_end{-1.0}, target{0.0};
	inline std::atomic<long long> burst_bytes{0}, n_bursts{0}, paced_bytes{0}, slept_ns{0};

	inline bool on_main_thread()
	{
		static thread_local int is_main = -1;
		if (is_main < 0)
			is_main = syscall(SYS_gettid) == getpid();
		return is_main;
	}
	// Does pacing apply to this call? Cheap tests first; fstat only for candidates.
	inline bool applies(int fd, size_t count)
	{
		const Cfg &c = cfg();
		if (c.mode == 0 || count < c.min_write)
			return false;
		// writes inside an MPI-IO call are paced by MPI-IO, except blocking ones from a
		// background thread (e.g. HDF5's async VOL) when TMIO_SYNC_PACE_MPIIO=1
		if (tmio::in_mpi_io_call && !(c.mpiio && !on_main_thread()))
			return false;
		if (c.mode == 1 && on_main_thread())
			return false;
		struct stat st;
		struct statfs fs;
		// regular files only, and not in memory (tmpfs, e.g. /dev/shm used by data loaders)
		bool ok = fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && fstatfs(fd, &fs) == 0 &&
				  fs.f_type != TMPFS_MAGIC && fs.f_type != RAMFS_MAGIC;
		static const bool dbg = getenv("TMIO_SYNC_PACE_DEBUG") != nullptr;
		if (ok && dbg)
		{
			char link[64], path[512];
			snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
			ssize_t n = readlink(link, path, sizeof path - 1);
			path[n > 0 ? n : 0] = 0;
			fprintf(stderr, "TMIO pace debug > pid=%d tid=%ld fd=%d bytes=%zu %s\n", getpid(), (long)syscall(SYS_gettid), fd, count, path);
		}
		return ok;
	}
	// Start of a paced call: a gap since the last write ends the previous burst, whose
	// size and start-to-start period give the bandwidth target for the new one.
	inline void enter()
	{
		double t = now(), le = last_end.load(std::memory_order_relaxed);
		last_end.store(t, std::memory_order_relaxed);
		if (le >= 0 && t - le <= cfg().gap)
			return;
		double prev = burst_start.exchange(t);
		long long bytes = burst_bytes.exchange(0);
		n_bursts.fetch_add(1, std::memory_order_relaxed);
		if (cfg().fixed_bw > 0)
			target.store(cfg().fixed_bw);
		else if (prev >= 0 && bytes >= (1 << 20) && t - prev > cfg().gap) // learn from real bursts only
			target.store(kTol * bytes / (t - prev));
	}
	// Before writing n bytes: wait until the burst's bytes so far are due at the target.
	inline void throttle(size_t n)
	{
		long long before = burst_bytes.fetch_add((long long)n, std::memory_order_relaxed);
		double bw = target.load(std::memory_order_relaxed);
		if (bw <= 0)
			return;
		paced_bytes.fetch_add((long long)n, std::memory_order_relaxed);
		double d = burst_start.load(std::memory_order_relaxed) + before / bw - now();
		if (d > 1e-3)
		{
			struct timespec ts;
			ts.tv_sec = (time_t)d;
			ts.tv_nsec = (long)((d - ts.tv_sec) * 1e9);
			while (nanosleep(&ts, &ts) == -1 && errno == EINTR)
				;
			slept_ns.fetch_add((long long)(d * 1e9), std::memory_order_relaxed);
		}
	}
	inline void leave() { last_end.store(now(), std::memory_order_relaxed); }

	// Writes count bytes in paced pieces; io(done, n) writes n bytes starting at byte
	// `done` of the request. Same return contract as one blocking write: bytes written,
	// stopping at the first short write; an error only if nothing was written.
	template <class F>
	inline ssize_t write_paced(size_t count, F io)
	{
		enter();
		size_t done = 0;
		while (done < count)
		{
			size_t n = std::min(cfg().block, count - done);
			throttle(n);
			ssize_t r = io(done, n);
			if (r < 0)
			{
				leave();
				return done ? (ssize_t)done : r;
			}
			done += (size_t)r;
			if ((size_t)r < n)
				break;
		}
		leave();
		return (ssize_t)done;
	}

	struct Report
	{
		~Report()
		{
			long long b = n_bursts.load();
			const char *r = getenv("PMI_RANK");
			if (b > 0 && (!r || !strcmp(r, "0")))
				fprintf(stderr, "TMIO pace > bursts=%lld paced_GB=%.3f slept_s=%.3f last_target_MBs=%.1f\n", b,
						paced_bytes.load() / 1e9, slept_ns.load() / 1e9, target.load() / 1e6);
		}
	};
	inline Report report;
} // namespace sync_pace
} // namespace tmio
#endif // BW_LIMIT_POSIX_SYNC

// //! ----------------------- Open, Close, and Create ------------------------------

int TMIO_DECL(open)(const char *path, int flags, ...)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int mode = 0;
	int ret;

	MAP_OR_FAIL(open);

	if (flags & O_CREAT)
	{
		va_list arg;
		va_start(arg, flags);
		mode = va_arg(arg, int);
		va_end(arg);

		ret = __real_open(path, flags, mode);
	}
	else
	{
		ret = __real_open(path, flags);
	}

	get_libc_iotrace().Open(path, ret);
	return (ret);
}

int TMIO_DECL(__open_2)(const char *path, int oflag)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

	MAP_OR_FAIL(__open_2);

	ret = __real_open(path, oflag);

	get_libc_iotrace().Open(path, ret);

	return (ret);
}

int TMIO_DECL(open64)(const char *path, int flags, ...)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int mode = 0;
	int ret;

	MAP_OR_FAIL(open64);

	if (flags & O_CREAT)
	{
		va_list arg;
		va_start(arg, flags);
		mode = va_arg(arg, int);
		va_end(arg);

		ret = __real_open64(path, flags, mode);
	}
	else
	{
		ret = __real_open64(path, flags);
	}

	get_libc_iotrace().Open(path, ret);
	return (ret);
}

int TMIO_DECL(openat)(int dirfd, const char *pathname, int flags, ...)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int mode = 0;
	int ret;

	MAP_OR_FAIL(openat);

	if (flags & O_CREAT)
	{
		va_list arg;
		va_start(arg, flags);
		mode = va_arg(arg, int);
		va_end(arg);

		ret = __real_openat(dirfd, pathname, flags, mode);
	}
	else
	{
		ret = __real_openat(dirfd, pathname, flags);
	}

	get_libc_iotrace().Open(pathname, ret);
	return (ret);
}

int TMIO_DECL(openat64)(int dirfd, const char *pathname, int flags, ...)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int mode = 0;
	int ret;

	MAP_OR_FAIL(openat64);

	if (flags & O_CREAT)
	{
		va_list arg;
		va_start(arg, flags);
		mode = va_arg(arg, int);
		va_end(arg);

		ret = __real_openat64(dirfd, pathname, flags, mode);
	}
	else
	{
		ret = __real_openat64(dirfd, pathname, flags);
	}

	get_libc_iotrace().Open(pathname, ret);
	return (ret);
}

int TMIO_DECL(close)(int fd)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

	MAP_OR_FAIL(close);

#if TMIO_PF_ON
	tmio::posix_pf::forget(fd);
#endif
	ret = __real_close(fd);

	get_libc_iotrace().Close(fd);

	// std::cout << "TMIO > close(" << fd << ")" << std::endl;

	return (ret);
}

//! ----------------------- Async Write ------------------------------
int TMIO_DECL(aio_write)(struct aiocb *aiocbp)
{
	std::string function_name = __PRETTY_FUNCTION__;
	// Also append the fd to the function name for better debugging
	function_name += " (fd: " + std::to_string(aiocbp->aio_fildes) + ")";
	Function_Debug(function_name);
	int ret;

	get_libc_iotrace().Write_Async_Start(aiocbp);
#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::submit_one(aiocbp, true);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_write);
		ret = __real_aio_write(aiocbp);
	}
	return (ret);
}

int TMIO_DECL(aio_write64)(struct aiocb64 *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

	get_libc_iotrace().Write_Async_Start(aiocbp);
#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::submit_one(reinterpret_cast<struct aiocb *>(aiocbp), true);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_write64);
		ret = __real_aio_write64(aiocbp);
	}
	return (ret);
}

//! ----------------------- Async Read ------------------------------
int TMIO_DECL(aio_read)(struct aiocb *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

	get_libc_iotrace().Read_Async_Start(aiocbp);
#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::submit_one(aiocbp, false);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_read);
		ret = __real_aio_read(aiocbp);
	}
	return (ret);
}

int TMIO_DECL(aio_read64)(struct aiocb64 *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

	get_libc_iotrace().Read_Async_Start(aiocbp);
#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::submit_one(reinterpret_cast<struct aiocb *>(aiocbp), false);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_read64);
		ret = __real_aio_read64(aiocbp);
	}
	return (ret);
}

//! ----------------------- Wait and Test ------------------------------
/**
 * @brief Trace the only actual completion of an asynchronous I/O operation.
 * @param aiocbp Pointer to the aiocb structure representing the I/O operation.
 * @return The number of bytes read or written, or -1 on error.
 */
int TMIO_DECL(aio_error)(const struct aiocb *aiocbp)
{
	std::string function_name = __PRETTY_FUNCTION__;
	// Also append the fd to the function name for better debugging
	function_name += " (fd: " + std::to_string(aiocbp->aio_fildes) + ")";
	Function_Debug(function_name);

	int ret;

#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::error_of(aiocbp);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_error);
		ret = __real_aio_error(aiocbp);
	}

    switch (ret)
    {
        case EINPROGRESS:
            // Request has not been completed yet; do not trace
            break;
        case ECANCELED:
            // Request was canceled; trace and print error
            get_libc_iotrace().Read_Async_End(aiocbp);
            get_libc_iotrace().Write_Async_End(aiocbp);
            fprintf(stderr, "TMIO > aio_error with aio_fildes: %d was canceled (ECANCELED: %s)\n", aiocbp->aio_fildes, strerror(ECANCELED));
            break;
        case 0:
            // Request completed successfully; trace
            get_libc_iotrace().Read_Async_End(aiocbp);
            get_libc_iotrace().Write_Async_End(aiocbp);
            break;
        default:
            if (ret > 0) {
                // A positive error number: operation failed; trace and print error
                get_libc_iotrace().Read_Async_End(aiocbp);
                get_libc_iotrace().Write_Async_End(aiocbp);
                fprintf(stderr, "TMIO > aio_error with aio_fildes: %d failed with error code: %s\n", aiocbp->aio_fildes, strerror(ret));
            }
            break;
    }

	return (ret);
}

/**
 * @brief Cancel one (or, with aiocbp == NULL, all) outstanding AIO request(s) for a file descriptor.
 * @return AIO_CANCELED, AIO_NOTCANCELED, or AIO_ALLDONE (see aio.h), or -1/errno on failure.
 */
int TMIO_DECL(aio_cancel)(int fd, struct aiocb *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = aiocbp ? tmio_posix_aio::cancel_one(aiocbp) : tmio_posix_aio::cancel_all(fd);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_cancel);
		ret = __real_aio_cancel(fd, aiocbp);
	}
	return (ret);
}

int TMIO_DECL(aio_cancel64)(int fd, struct aiocb64 *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);
#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		return aio_cancel(fd, reinterpret_cast<struct aiocb *>(aiocbp));
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_cancel64);
		return __real_aio_cancel64(fd, aiocbp);
	}
}

/**
 * @brief Record the required finished time for those AIO requests.
 * @note TMIO should treat a call to aio_suspend as an explicit indication from the user that
 * 		 they are waiting for the specified AIO requests to complete.
 *
 * 		 Therefore, the point at which aio_suspend are called (the relevant request(s) should be
 * 		 later confirmed complete via aio_error) would be used to record the required finished time for those AIO requests.
 * @param aiocbp Pointer to the aiocb structure representing the I/O operation.
 * @return The number of bytes read or written, or -1 on error.
 */
int TMIO_DECL(aio_suspend)(const struct aiocb *const aiocb_list[], int nitems, const struct timespec *__restrict__ timeout)
{
	Function_Debug(__PRETTY_FUNCTION__);
	int ret;

	for (int i = 0; i < nitems; ++i)
	{
		if (aiocb_list[i] != nullptr)
		{
			get_libc_iotrace().Read_Async_Required(aiocb_list[i]);
			get_libc_iotrace().Write_Async_Required(aiocb_list[i]);
		}
	}
#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::suspend(aiocb_list, nitems, timeout);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_suspend);
		ret = __real_aio_suspend(aiocb_list, nitems, timeout);
	}
	return (ret);
}

int TMIO_DECL(aio_suspend64)(const struct aiocb64 *const aiocb_list[], int nitems, const struct timespec *__restrict__ timeout)
{
	Function_Debug(__PRETTY_FUNCTION__);

	return aio_suspend(reinterpret_cast<const struct aiocb *const *>(aiocb_list), nitems, timeout); // Cast aiocb64 to aiocb
}

/**
 * @brief Fallback for `aio_suspend`
 *
 * @note For actual time: aio_return further confirms the completion and
 * 		could be a point to finalize the recording of the "actual" finished time
 * 		if not already definitively captured.
 *
 * 		For required time: If TMIO hasn't already established a "required" finish time
 * 		for an AIO request (e.g., through an encompassing aio_suspend),
 * 		could the call to aio_return for that request serve as a fallback
 * 		to record its "required" finished time. This bhv is configurable by
 * 		preprocessing flags to disable this option if needed.
 */
ssize_t TMIO_DECL(aio_return)(struct aiocb *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

#if BW_LIMIT_POSIX_AIO == 1
	if (tmio_posix_aio::available())
	{
		ret = tmio_posix_aio::return_of(aiocbp);
	}
	else
#endif
	{
		MAP_OR_FAIL(aio_return);
		ret = __real_aio_return(aiocbp);
	}

	if (ret != -1) // If success, trace
	{
		// Further confirm the completion of actual time
		get_libc_iotrace().Read_Async_End(aiocbp);
		get_libc_iotrace().Write_Async_End(aiocbp);

		// Fallback for required time
		get_libc_iotrace().Read_Async_Required(aiocbp);
		get_libc_iotrace().Write_Async_Required(aiocbp);
	}

	return (ret);
}

ssize_t TMIO_DECL(aio_return64)(struct aiocb64 *aiocbp)
{
	Function_Debug(__PRETTY_FUNCTION__);

	return aio_return(reinterpret_cast<struct aiocb *>(aiocbp)); // Cast aiocb64 to aiocb
}
// //! ----------------------- List I/O ------------------------------
int TMIO_DECL(lio_listio)(int mode, struct aiocb *const aiocb_list[], int nitems, struct sigevent *sevp)
{
	Function_Debug(__PRETTY_FUNCTION__);

	ssize_t ret;
	MAP_OR_FAIL(lio_listio);

	if (mode == LIO_WAIT) // Sync
	{
#if BATCH_LIO == 1
		// Merge all aiocb into one overarching request, but only for tracing
		int batch_read_iovcnt = 0;
		int batch_write_iovcnt = 0;
		const static int OFFSET = INT32_MAX; // Use a large offset to avoid conflicts

		for (int i = 0; i < nitems; ++i)
		{
			if (aiocb_list[i] != nullptr)
			{
				if (aiocb_list[i]->aio_lio_opcode == LIO_READ)
					batch_read_iovcnt += aiocb_list[i]->aio_nbytes;
				else if (aiocb_list[i]->aio_lio_opcode == LIO_WRITE)
					batch_write_iovcnt += aiocb_list[i]->aio_nbytes;
				else
					continue; // LIO_NOP
			}
		}

		if (batch_read_iovcnt > 0)
			get_libc_iotrace().Read_Sync_Start(batch_read_iovcnt, OFFSET);

		if (batch_write_iovcnt > 0)
			get_libc_iotrace().Write_Sync_Start(batch_write_iovcnt, OFFSET);
#else
		for (int i = 0; i < nitems; ++i)
		{
			if (aiocb_list[i] != nullptr)
			{
				if (aiocb_list[i]->aio_lio_opcode == LIO_READ)
					get_libc_iotrace().Batch_Read_Sync_Start(aiocb_list[i]->aio_nbytes, aiocb_list[i]->aio_offset);
				else if (aiocb_list[i]->aio_lio_opcode == LIO_WRITE)
					get_libc_iotrace().Batch_Write_Sync_Start(aiocb_list[i]->aio_nbytes, aiocb_list[i]->aio_offset);
				else
					continue; // LIO_NOP
			}
		}

#endif

#if BW_LIMIT_POSIX_AIO == 1
		if (tmio_posix_aio::available())
		{
			ret = tmio_posix_aio::submit_batch(aiocb_list, nitems);
			if (ret == 0)
				ret = tmio_posix_aio::wait_batch(aiocb_list, nitems);
		}
		else
#endif
		{
			ret = __real_lio_listio(mode, aiocb_list, nitems, sevp);
		}

		if (ret != 0)
			std::cerr << "TMIO > lio_listio(LIO_WAIT) failed or interrupted: " << strerror(errno) << " (errno=" << errno << "). TMIO tracing result might be inaccurate. Better to call the lio_list again" << std::endl;

// End the sync tracing
#if BATCH_LIO == 1
		if (batch_read_iovcnt > 0)
			get_libc_iotrace().Read_Sync_End();
		if (batch_write_iovcnt > 0)
			get_libc_iotrace().Write_Sync_End();
#else
		for (int i = 0; i < nitems; ++i)
		{
			if (aiocb_list[i] != nullptr)
			{
				if (aiocb_list[i]->aio_lio_opcode == LIO_READ)
					get_libc_iotrace().Batch_Read_Sync_End();
				else if (aiocb_list[i]->aio_lio_opcode == LIO_WRITE)
					get_libc_iotrace().Batch_Write_Sync_End();
				else
					continue; // LIO_NOP
			}
		}
#endif
	}
	else if (mode == LIO_NOWAIT)
	{
		for (int i = 0; i < nitems; ++i)
		{
			if (aiocb_list[i] != nullptr)
			{
				get_libc_iotrace().Read_Async_Start(aiocb_list[i]);
				get_libc_iotrace().Write_Async_Start(aiocb_list[i]);
			}
		}

#if BW_LIMIT_POSIX_AIO == 1
		if (tmio_posix_aio::available())
		{
			ret = tmio_posix_aio::submit_batch(aiocb_list, nitems);
		}
		else
#endif
		{
			ret = __real_lio_listio(mode, aiocb_list, nitems, sevp);
		}

		// We cannot use aio_err to check each request.
		// If we use it to check a non-initialized aiocb, it would return the same result as success call.
		if (ret != 0)
			std::cerr << "TMIO > lio_listio(LIO_NOWAIT) failed: " << strerror(errno) << " (errno=" << errno << "). TMIO tracing result might be inaccurate. Better to call the lio_list again" << std::endl;
	} else
	{
		std::cerr << "TMIO > lio_listio: unsupported mode: " << mode << ". Only LIO_WAIT and LIO_NOWAIT are supported." << std::endl;
	}
	return (ret);
}

int TMIO_DECL(lio_listio64)(int mode, struct aiocb64 *const aiocb_list[], int nitems, struct sigevent *sevp)
{
	Function_Debug(__PRETTY_FUNCTION__);

	// aiocb and aiocb64 share layout on 64-bit Linux (see aio_return64/aio_suspend64
	// above, which rely on the same assumption).
	return lio_listio(mode, reinterpret_cast<struct aiocb *const *>(aiocb_list), nitems, sevp);
}
//! ----------------------- Sync Read & Write ------------------------------

ssize_t TMIO_DECL(read)(int fd, void *buf, size_t count)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(read);

	get_libc_iotrace().Read_Sync_Start(count);
#if TMIO_PF_ON
	if (!tmio::posix_pf::try_serve(fd, buf, count, 0, false, ret))
	{
		ret = __real_read(fd, buf, count);
		tmio::posix_pf::after_read(fd, count, 0, false, ret);
	}
#else
	ret = __real_read(fd, buf, count);
#endif
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}

ssize_t TMIO_DECL(write)(int fd, const void *buf, size_t count)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(write);

	get_libc_iotrace().Write_Sync_Start(count);
#if TMIO_PF_ON
	tmio::posix_pf::forget(fd); // prefetched data of this file may be stale now
#endif
#if BW_LIMIT_POSIX_SYNC == 1
	if (tmio::sync_pace::applies(fd, count))
		ret = tmio::sync_pace::write_paced(count, [&](size_t done, size_t n)
										   { return __real_write(fd, static_cast<const char *>(buf) + done, n); });
	else
#endif
		ret = __real_write(fd, buf, count);
	get_libc_iotrace().Write_Sync_End();

	return (ret);
}

ssize_t TMIO_DECL(pread)(int fd, void *buf, size_t count, off_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pread);

	get_libc_iotrace().Read_Sync_Start(count, static_cast<off64_t>(offset));
#if TMIO_PF_ON
	if (!tmio::posix_pf::try_serve(fd, buf, count, static_cast<off64_t>(offset), true, ret))
	{
		ret = __real_pread(fd, buf, count, offset);
		tmio::posix_pf::after_read(fd, count, static_cast<off64_t>(offset), true, ret);
	}
#else
	ret = __real_pread(fd, buf, count, offset);
#endif
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(pread64)(int fd, void *buf, size_t count, off64_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pread64);

	get_libc_iotrace().Read_Sync_Start(count, offset);
#if TMIO_PF_ON
	if (!tmio::posix_pf::try_serve(fd, buf, count, offset, true, ret))
	{
		ret = __real_pread64(fd, buf, count, offset);
		tmio::posix_pf::after_read(fd, count, offset, true, ret);
	}
#else
	ret = __real_pread64(fd, buf, count, offset);
#endif
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(pwrite)(int fd, const void *buf, size_t count, off_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pwrite);

	get_libc_iotrace().Write_Sync_Start(count, static_cast<off64_t>(offset));
#if TMIO_PF_ON
	tmio::posix_pf::forget(fd);
#endif
#if BW_LIMIT_POSIX_SYNC == 1
	if (tmio::sync_pace::applies(fd, count))
		ret = tmio::sync_pace::write_paced(count, [&](size_t done, size_t n)
										   { return __real_pwrite(fd, static_cast<const char *>(buf) + done, n, offset + (off_t)done); });
	else
#endif
		ret = __real_pwrite(fd, buf, count, offset);
	get_libc_iotrace().Write_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(pwrite64)(int fd, const void *buf, size_t count, off64_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pwrite64);

	get_libc_iotrace().Write_Sync_Start(count, offset);
#if TMIO_PF_ON
	tmio::posix_pf::forget(fd);
#endif
#if BW_LIMIT_POSIX_SYNC == 1
	if (tmio::sync_pace::applies(fd, count))
		ret = tmio::sync_pace::write_paced(count, [&](size_t done, size_t n)
										   { return __real_pwrite64(fd, static_cast<const char *>(buf) + done, n, offset + (off64_t)done); });
	else
#endif
		ret = __real_pwrite64(fd, buf, count, offset);
	get_libc_iotrace().Write_Sync_End();
	return (ret);
}

//! ----------------------- Readv and Writev ------------------------------
ssize_t TMIO_DECL(readv)(int fd, const struct iovec *iov, int iovcnt, off_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(readv);

	get_libc_iotrace().Read_Sync_Start(iovcnt, static_cast<off64_t>(offset));
	ret = __real_readv(fd, iov, iovcnt, offset);
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(writev)(int fd, const struct iovec *iov, int iovcnt)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(writev);

	size_t total = 0;
	for (int i = 0; i < iovcnt; ++i)
		total += iov[i].iov_len;
	get_libc_iotrace().Write_Sync_Start(total);
#if BW_LIMIT_POSIX_SYNC == 1
	if (tmio::sync_pace::applies(fd, total))
		ret = tmio::sync_pace::write_paced(total, [&](size_t done, size_t n)
										   {
			// the iovec slice [done, done + n) of the request
			static thread_local std::vector<struct iovec> sub;
			sub.clear();
			size_t pos = 0;
			for (int i = 0; i < iovcnt && n > 0; ++i)
			{
				size_t len = iov[i].iov_len;
				if (pos + len <= done)
				{
					pos += len;
					continue;
				}
				size_t skip = done > pos ? done - pos : 0, take = std::min(len - skip, n);
				sub.push_back({static_cast<char *>(iov[i].iov_base) + skip, take});
				n -= take;
				done += take;
				pos += len;
			}
			return __real_writev(fd, sub.data(), (int)sub.size()); });
	else
#endif
		ret = __real_writev(fd, iov, iovcnt);
	get_libc_iotrace().Write_Sync_End();

	return (ret);
}
#ifdef HAVE_PREADV
ssize_t TMIO_DECL(preadv)(int fd, const struct iovec *iov, int iovcnt, off_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(preadv);

	get_libc_iotrace().Read_Sync_Start(iovcnt, static_cast<off64_t>(offset));
	ret = __real_preadv(fd, iov, iovcnt, offset);
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(preadv64)(int fd, const struct iovec *iov, int iovcnt, off64_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(preadv64);

	get_libc_iotrace().Read_Sync_Start(iovcnt, offset);
	ret = __real_preadv64(fd, iov, iovcnt, offset);
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(pwritev)(int fd, const struct iovec *iov, int iovcnt, off_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pwritev);

	get_libc_iotrace().Write_Sync_Start(iovcnt, static_cast<off64_t>(offset));
	ret = __real_pwritev(fd, iov, iovcnt, offset);
	get_libc_iotrace().Write_Sync_End();
	return (ret);
}
ssize_t TMIO_DECL(pwritev64)(int fd, const struct iovec *iov, int iovcnt, off64_t offset)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pwritev64);

	get_libc_iotrace().Write_Sync_Start(iovcnt, offset);
	ret = __real_pwritev64(fd, iov, iovcnt, offset);
	get_libc_iotrace().Write_Sync_End();
	return (ret);
}
#ifdef HAVE_PREADV2
ssize_t TMIO_DECL(preadv2)(int fd, const struct iovec *iov, int iovcnt, off_t offset, int flags)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(preadv2);

	get_libc_iotrace().Read_Sync_Start(iovcnt, static_cast<off64_t>(offset));
	ret = __real_preadv2(fd, iov, iovcnt, offset, flags);
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(preadv64v2)(int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(preadv64v2);

	get_libc_iotrace().Read_Sync_Start(iovcnt, offset);
	ret = __real_preadv64v2(fd, iov, iovcnt, offset, flags);
	get_libc_iotrace().Read_Sync_End();

	return (ret);
}
ssize_t TMIO_DECL(pwritev2)(int fd, const struct iovec *iov, int iovcnt, off_t offset, int flags)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pwritev2);

	get_libc_iotrace().Write_Sync_Start(iovcnt, static_cast<off64_t>(offset));
	ret = __real_pwritev2(fd, iov, iovcnt, offset, flags);
	get_libc_iotrace().Write_Sync_End();
	return (ret);
}
ssize_t TMIO_DECL(pwritev64v2)(int fd, const struct iovec *iov, int iovcnt, off64_t offset, int flags)
{
	Function_Debug(__PRETTY_FUNCTION__);
	ssize_t ret;

	MAP_OR_FAIL(pwritev64v2);

	get_libc_iotrace().Write_Sync_Start(iovcnt, offset);
	ret = __real_pwritev64v2(fd, iov, iovcnt, offset, flags);
	get_libc_iotrace().Write_Sync_End();
	return (ret);
}
#endif // HAVE_PREADV2
#endif // HAVE_PREADV

#endif // ENABLE_LIBC_TRACE