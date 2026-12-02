#ifndef TMIO_CKPT_H
#define TMIO_CKPT_H
/**
 * Checkpoint support (all compile-time optional, nothing is built without the flags):
 *
 *  -DCKPT_MODEL   Checkpoint model learned from the trace. Groups write calls into
 *                 phases (bursts separated by more than TMIO_CKPT_GAP_S seconds) and
 *                 records per phase: bytes, time the application was blocked (C_app),
 *                 and commit latency (start to last completion, L). Uses it for
 *                   - the period advisor (Young/Daly, extended for non-blocking and
 *                     bandwidth-limited checkpoints), reported at MPI_Finalize, and
 *                   - the emergency checkpoint: predicts size and write time of the
 *                     next checkpoint under the contention seen in recent phases and
 *                     tells the application when to write it before the job deadline.
 *
 *  -DWRITE_BEHIND Blocking MPI-IO writes return once their data is copied into a TMIO
 *                 buffer; the data is written in the background as nonblocking writes
 *                 (paced by the bandwidth limiter when BW_LIMIT is set). Consistency:
 *                 overlapping writes are ordered, and pending data is drained before
 *                 any read, sync, set_view, set_size, preallocate, get_size or delete on
 *                 the file, before the job ends, and when the buffer cap is reached.
 *                 Closing a file opened for writing is deferred: the real (collective)
 *                 close happens at the next MPI_File_open over the same group, after an
 *                 agreement that all its writes completed, or at MPI_Finalize.
 *
 * Environment (all optional):
 *   TMIO_CKPT_GAP_S         gap that separates two write phases [s]        (0.25)
 *   TMIO_MTBF_S             system MTBF for the advisor [s]                 (node MTBF / nodes)
 *   TMIO_NODE_MTBF_S        node MTBF [s]                                   (5 years)
 *   TMIO_RESTART_S          restart cost R [s]                              (measured L)
 *   TMIO_CKPT_OUT           advisor/emergency report file                   (tmio_ckpt.json)
 *   TMIO_DEADLINE           job deadline, epoch seconds                     (SLURM_JOB_END_TIME)
 *   TMIO_EMERGENCY_MARGIN   extra safety: margin = max(MIN_S, FRAC * predicted)
 *   TMIO_EMERGENCY_MIN_S    (2)  and  TMIO_EMERGENCY_FRAC (0.25)
 *   TMIO_WB_MAX_MB          write-behind buffer cap per rank [MiB]          (2048)
 *   TMIO_WB_COLLECTIVE      collective writes: auto | independent | nonblocking | sync  (auto)
 *                           independent: background MPI_File_iwrite(_at) per rank;
 *                           nonblocking: background MPI_File_iwrite(_at)_all;
 *                           auto: nonblocking when any rank's file view is scattered
 *                           (noncontiguous filetype, agreed at set_view), else independent;
 *                           sync: collective writes are not taken over
 *   TMIO_WB_HELPER          1: collective background writes run as blocking collectives
 *                           on a TMIO helper thread (needs MPI_THREAD_MULTIPLE, which
 *                           TMIO requests at MPI_Init); 0: MPI_File_iwrite(_at)_all  (1)
 */
#include <mpi.h>
#include <cstddef>

#ifdef __cplusplus
namespace tmio
{
namespace ckpt
{
#ifdef CKPT_MODEL
	size_t write_begin(long long bytes);		   // any write call; returns its phase index
	void sync_end(double blocked_s);			   // a blocking write returned after blocked_s
	void file_opened(double t0, double t1);		   // a file was opened for writing (MPI_Wtime)
	void file_closed(double t0, double t1);		   // a file was closed (MPI_Wtime)
	void async_issued(MPI_Request *req);		   // app-issued nonblocking write
	void wait_begin(void);						   // MPI_Wait*/Test* entry
	void wait_end(MPI_Request *reqs, int n, bool blocking, const int *done); // completions
	void blocked(double s);						   // time blocked inside TMIO (write-behind)
	void completed(size_t phase, double t);		   // a write of that phase completed at t (MPI_Wtime)
	void pending(long long delta_bytes);		   // write-behind bytes not yet on disk
	void io_counters_reset(long data, long utime); // limiter is about to zero the MPICH counters
	void finalize(void);						   // collective: advisor + emergency report
	int emergency_due(MPI_Comm comm);
	double predict(double *bytes, double *write_s);
	double optimal_period(void);
	void emergency_done(void);
#endif
} // namespace ckpt

#ifdef WRITE_BEHIND
namespace wb
{
	enum class Kind
	{
		Pos,   // MPI_File_write      (individual file pointer)
		At,	   // MPI_File_write_at
		All,   // MPI_File_write_all
		AtAll  // MPI_File_write_at_all
	};
	void opened(MPI_File fh, const char *name, int amode, MPI_Comm comm);
	void view_set(MPI_File fh, MPI_Datatype filetype); // after a successful set_view (collective)
	// returns true if the write was taken over (rc set); false: caller writes synchronously
	bool write(Kind, MPI_File, MPI_Offset, const void *, int, MPI_Datatype, MPI_Status *, int &rc);
	void flush(MPI_File fh);					 // wait for all pending writes on fh
	void flush_all(void);						 // wait for every pending write
	void view_changed(MPI_File fh);				 // flush + forget the cached etype
	void progress(void);						 // cheap: reap completed writes
	void before_open(MPI_Comm comm, const char *name); // safe point: close deferred files of this group
	bool close(MPI_File *fh, int &rc);			 // true: close deferred (rc set)
	void emergency(void);						 // switch to write-through, drain
	void finalize(void);						 // drain + close everything (collective)
} // namespace wb
#endif
} // namespace tmio
#endif // __cplusplus

#ifdef __cplusplus
extern "C"
{
#endif
	/** Emergency checkpoint (needs -DCKPT_MODEL and a deadline). Collective over comm.
	 *  Call once per iteration of the main loop; returns 1 exactly once, when the next
	 *  call would be too late to write a checkpoint of the predicted size before the
	 *  deadline. All ranks of comm get the same answer. */
	int tmio_emergency_checkpoint_due(MPI_Comm comm);
	/** Local prediction: next checkpoint size [bytes] and write time [s]; returns the
	 *  seconds left until the deadline (or -1 without a deadline). */
	double tmio_ckpt_predict(double *bytes, double *write_s);
	/** Local period advice [s] (Young/Daly with the measured blocking cost); 0 if unknown. */
	double tmio_ckpt_optimal_period(void);
	/** Tell TMIO the application finished writing its emergency checkpoint (for the report). */
	void tmio_emergency_checkpoint_done(void);
#ifdef __cplusplus
}
#endif

#endif // TMIO_CKPT_H
