#ifndef TMIO_POSIX_PREFETCH_H
#define TMIO_POSIX_PREFETCH_H
/**
 * Prefetching of blocking POSIX reads (read, pread, pread64), for applications that do
 * not use MPI-IO, e.g. the data loader of a training job. Compile with -DPOSIX_PREFETCH=1.
 *
 * Per file descriptor, the reads of one thread are watched. Once two consecutive reads
 * have the same size and the same offset step (sequential or strided), the next
 * TMIO_PF_DEPTH blocks are read ahead by one TMIO worker thread. A later read that
 * matches a prefetched block is served from memory.
 *
 * Timing: a block is fetched only shortly before it is due (just in time), from the
 * read period (TMIO_PF_PERIOD_S, e.g. from FTIO, or measured between the reads) and the
 * measured fetch time, so prefetching does not burst. TMIO_PF_JIT=0 fetches at once.
 *
 * No locks: each block slot is handed between the application thread and the worker
 * through an atomic state; waiting uses a futex.
 *
 * Environment (all optional):
 *   TMIO_PF            1 (default) / 0: prefetching on or off at run time
 *   TMIO_PF_DEPTH      blocks read ahead per stream                       (2)
 *   TMIO_PF_MIN_KB     smallest read that is watched [KiB]                 (64)
 *   TMIO_PF_PERIOD_S   read period [s]; default: measured
 *   TMIO_PF_JIT        1 (default): fetch just in time, 0: at once
 */
#include <cstddef>
#include <sys/types.h>

namespace tmio
{
namespace posix_pf
{
#if defined POSIX_PREFETCH && POSIX_PREFETCH == 1
	// Serve a read from a prefetched block. Returns true if served (ret is set);
	// false: the caller reads as usual and then calls after_read().
	// pos_read: pread semantics (offset given); otherwise read() at the file position.
	bool try_serve(int fd, void *buf, size_t count, off64_t offset, bool pos_read, ssize_t &ret);
	// After a read the caller did itself: learn the pattern, schedule prefetches.
	void after_read(int fd, size_t count, off64_t offset, bool pos_read, ssize_t ret, bool served = false);
	// The file behind fd changes: drop its stream (close, write).
	void forget(int fd);
#endif
} // namespace posix_pf
} // namespace tmio
#endif
