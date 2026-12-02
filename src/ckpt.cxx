/**
 * Checkpoint model, period advisor, emergency checkpoint and write-behind.
 * See include/ckpt.h for the behaviour and the environment variables.
 */
#include "ckpt.h"
#include "ioflags.h"
#if (defined CKPT_MODEL || defined WRITE_BEHIND) && ENABLE_MPI_TRACE == 1
#include "tmio.h"
#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <sys/time.h>
#include <thread>
#include <unordered_map>
#include <vector>

#ifdef BW_LIMIT
void tmio_bw_lift_write_limit(void); // bw_limit.cxx
#endif
#if defined CKPT_MODEL && (defined CUSTOM_MPI || defined BW_LIMIT)
// counters of the bandwidth-limit MPICH: bytes and microseconds its I/O thread spent
// on nonblocking writes. They give the real write time of background writes, which
// the main thread only observes at its next MPI call.
extern long int EMPI_DATA_IWRITE;
extern long int EMPI_UTIME_IWRITE;
#define CKPT_IO_COUNTERS 1
// TMIO's limiter resets the counters at the end of every phase (set_throughput_impl);
// it hands us the values first, so cumulative totals stay monotonic.
static std::atomic<long> io_cum_data{0}, io_cum_utime{0};
static inline long io_data() { return io_cum_data.load(std::memory_order_relaxed) + EMPI_DATA_IWRITE; }
static inline long io_utime() { return io_cum_utime.load(std::memory_order_relaxed) + EMPI_UTIME_IWRITE; }
#endif

namespace
{
	double env_d(const char *n, double def)
	{
		const char *v = getenv(n);
		if (!v || !*v)
			return def;
		char *e;
		double x = strtod(v, &e);
		return e == v ? def : x;
	}
	double epoch_now()
	{
		timeval tv;
		gettimeofday(&tv, nullptr);
		return tv.tv_sec + tv.tv_usec * 1e-6;
	}
	double median(std::vector<double> v)
	{
		if (v.empty())
			return 0.0;
		std::sort(v.begin(), v.end());
		size_t n = v.size();
		return n % 2 ? v[n / 2] : 0.5 * (v[n / 2 - 1] + v[n / 2]);
	}
} // namespace

//! ===================================================================================
//!                                  Checkpoint model
//! ===================================================================================
#ifdef CKPT_MODEL
namespace tmio::ckpt
{
	namespace
	{
		struct Phase
		{
			double t0, t_last, t_done;
			long long bytes;
			double blocked;
			bool emergency;
			double io_s = 0;		// busy time of the MPI I/O thread for this phase (if known)
			long long io_bytes = 0; // bytes it wrote in that time
		};
		struct State
		{
			std::mutex m;
			bool init = false;
			double gap = 0.25;
			std::vector<Phase> ph;
			std::unordered_map<MPI_Request *, size_t> reqs; // app nonblocking writes -> phase
			std::atomic<size_t> n_reqs{0};
			// emergency
			double deadline = -1; // epoch seconds
			double wt_offset = 0; // epoch - MPI_Wtime
			double last_poll = -1;
			std::deque<double> poll_iv;
			bool fired = false;
			double fire_t = -1, fire_pred = 0, fire_bytes = 0, fire_remaining = 0, fire_need = 0, done_t = -1;
			long long pending_bytes = 0; // write-behind data not yet on disk
			long int snap_data = 0, snap_utime = 0;
			double open_t0 = -1, open_t1 = -1; // last open of a file for writing
		};
		State &S()
		{
			static State s;
			return s;
		}
		thread_local double wait_t0 = 0;

		void lazy_init(State &s)
		{
			if (s.init)
				return;
			s.init = true;
			s.gap = env_d("TMIO_CKPT_GAP_S", 0.25);
			double d = env_d("TMIO_DEADLINE", -1);
			if (d <= 0)
				d = env_d("SLURM_JOB_END_TIME", -1);
			s.deadline = d;
			s.wt_offset = epoch_now() - MPI_Wtime();
		}

		struct Pred
		{
			bool ok = false;
			double bytes = 0, write_s = 0, rate = 0;
		};
		// Size: largest phase among the last 8 (covers alternating checkpoint/report).
		// Rate: slowest seconds-per-byte among the recent phases of comparable size,
		// so the contention seen recently is included; pending write-behind data is
		// added because it competes with the emergency checkpoint.
		// Wall time from first write to last observed completion, unless the MPI I/O
		// thread reported (almost) all bytes of the phase: then its busy time, since the
		// completion of a background write is only observed at the next MPI call.
		double seconds_per_byte(const Phase &q)
		{
			if (q.io_bytes >= 0.9 * q.bytes && q.io_s > 0)
				return q.io_s / q.io_bytes;
			return (q.t_done - q.t0) / q.bytes;
		}
		double commit_latency(const Phase &q)
		{
			double l = q.t_done - q.t0;
			if (q.io_bytes >= 0.9 * q.bytes && q.io_s > 0)
				l = std::min(l, q.blocked + q.io_s);
			return l;
		}

		Pred predict_locked(State &s)
		{
#ifdef CKPT_IO_COUNTERS
			if (!s.ph.empty())
			{
				s.ph.back().io_bytes = io_data() - s.snap_data;
				s.ph.back().io_s = (io_utime() - s.snap_utime) * 1e-6;
			}
#endif
			Pred p;
			std::vector<const Phase *> r;
			for (auto it = s.ph.rbegin(); it != s.ph.rend() && r.size() < 8; ++it)
				if (!it->emergency && it->bytes > 0 && it->t_done > it->t0)
					r.push_back(&*it);
			if (r.empty())
				return p;
			double smax = 0;
			for (auto *q : r)
				smax = std::max(smax, (double)q->bytes);
			double rate = 0;
			for (auto *q : r)
				if (q->bytes >= 0.25 * smax)
					rate = std::max(rate, seconds_per_byte(*q));
			p.ok = true;
			p.bytes = smax;
			p.rate = rate;
			p.write_s = (smax + (double)s.pending_bytes) * rate;
			return p;
		}

		struct Stats
		{
			int n = 0;
			double T = 0, C = 0, L = 0, S = 0;
		};
		Stats stats_locked(State &s)
		{
#ifdef CKPT_IO_COUNTERS
			if (!s.ph.empty())
			{
				s.ph.back().io_bytes = io_data() - s.snap_data;
				s.ph.back().io_s = (io_utime() - s.snap_utime) * 1e-6;
			}
#endif
			Stats st;
			std::vector<double> starts, C, L, B;
			for (auto &q : s.ph)
			{
				if (q.emergency || q.bytes <= 0)
					continue;
				starts.push_back(q.t0);
				C.push_back(q.blocked);
				if (q.t_done > q.t0)
					L.push_back(commit_latency(q));
				B.push_back((double)q.bytes);
			}
			st.n = (int)starts.size();
			std::vector<double> iv;
			for (size_t i = 1; i < starts.size(); ++i)
				iv.push_back(starts[i] - starts[i - 1]);
			st.T = median(iv);
			st.C = median(C);
			st.L = median(L);
			st.S = median(B);
			return st;
		}

		double nodes_from_env()
		{
			double n = env_d("SLURM_JOB_NUM_NODES", -1);
			if (n <= 0)
				n = env_d("SLURM_NNODES", -1);
			return n;
		}
		double mtbf(double nodes)
		{
			double m = env_d("TMIO_MTBF_S", -1);
			if (m > 0)
				return m;
			return env_d("TMIO_NODE_MTBF_S", 5.0 * 365 * 86400) / std::max(1.0, nodes);
		}
		// first-order waste fraction for period P (start to start), blocking cost C,
		// commit latency L, restart R, MTBF M: C/P + (R + L + P/2)/M
		double waste(double P, double C, double L, double R, double M)
		{
			return P > 0 ? C / P + (R + L + 0.5 * P) / M : NAN;
		}
	} // namespace

	size_t write_begin(long long bytes)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		lazy_init(s);
		double now = MPI_Wtime();
		if (s.ph.empty() || now - s.ph.back().t_last > s.gap)
		{
#ifdef CKPT_IO_COUNTERS
			const long int d = io_data(), u = io_utime();
			if (!s.ph.empty())
			{
				s.ph.back().io_bytes = d - s.snap_data;
				s.ph.back().io_s = (u - s.snap_utime) * 1e-6;
			}
			s.snap_data = d;
			s.snap_utime = u;
#endif
			s.ph.push_back({now, now, -1.0, 0, 0.0, s.fired});
			// the open that preceded this burst is part of the checkpoint (metadata
			// cost grows with the rank count and the emergency checkpoint pays it too)
			if (s.open_t1 > 0 && now - s.open_t1 <= s.gap)
			{
				s.ph.back().t0 = s.open_t0;
				s.ph.back().blocked += s.open_t1 - s.open_t0;
			}
			s.open_t1 = -1;
		}
		Phase &p = s.ph.back();
		p.bytes += bytes;
		p.t_last = now;
		return s.ph.size() - 1;
	}

	void file_opened(double t0, double t1)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		lazy_init(s);
		s.open_t0 = t0;
		s.open_t1 = t1;
	}

	void file_closed(double t0, double t1)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		if (s.ph.empty() || t0 - s.ph.back().t_last > s.gap)
			return;
		Phase &p = s.ph.back();
		p.blocked += t1 - t0;
		p.t_last = t1;
		p.t_done = std::max(p.t_done, t1);
	}

	void sync_end(double blocked_s)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		if (s.ph.empty())
			return;
		double now = MPI_Wtime();
		Phase &p = s.ph.back();
		p.blocked += blocked_s;
		p.t_last = now;
		p.t_done = std::max(p.t_done, now);
	}

	void async_issued(MPI_Request *req)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		if (s.ph.empty())
			return;
		s.reqs[req] = s.ph.size() - 1;
		s.n_reqs.store(s.reqs.size(), std::memory_order_relaxed);
	}

	void wait_begin(void) { wait_t0 = MPI_Wtime(); }

	void wait_end(MPI_Request *reqs, int n, bool blocking, const int *done)
	{
		State &s = S();
		if (s.n_reqs.load(std::memory_order_relaxed) == 0)
			return;
		if (done && !*done)
			return;
		std::lock_guard lk(s.m);
		double now = MPI_Wtime();
		size_t last = SIZE_MAX;
		for (int i = 0; i < n; ++i)
		{
			auto it = s.reqs.find(reqs + i);
			if (it == s.reqs.end())
				continue;
			Phase &p = s.ph[it->second];
			p.t_done = std::max(p.t_done, now);
			last = it->second;
			s.reqs.erase(it);
		}
		if (blocking && last != SIZE_MAX)
			s.ph[last].blocked += now - wait_t0;
		s.n_reqs.store(s.reqs.size(), std::memory_order_relaxed);
	}

	void blocked(double sec)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		if (!s.ph.empty())
			s.ph.back().blocked += sec;
	}

	void completed(size_t phase, double t)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		if (phase < s.ph.size())
			s.ph[phase].t_done = std::max(s.ph[phase].t_done, t);
	}

	void io_counters_reset(long data, long utime)
	{
#ifdef CKPT_IO_COUNTERS
		io_cum_data.fetch_add(data, std::memory_order_relaxed);
		io_cum_utime.fetch_add(utime, std::memory_order_relaxed);
#else
		(void)data;
		(void)utime;
#endif
	}

	void pending(long long delta)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		s.pending_bytes += delta;
	}

	void finalize(void)
	{
		State &s = S();
		int rank, size;
		PMPI_Comm_rank(MPI_COMM_WORLD, &rank);
		PMPI_Comm_size(MPI_COMM_WORLD, &size);
		Stats st;
		double em[4] = {0, 0, 0, 0}; // predicted, actual, remaining at fire, left at done
		int fired = 0;
		{
			std::lock_guard lk(s.m);
			lazy_init(s);
			st = stats_locked(s);
			if (s.fired)
			{
				fired = 1;
				em[0] = s.fire_pred;
				em[1] = s.done_t > 0 ? s.done_t - s.fire_t : NAN;
				em[2] = s.fire_remaining;
				em[3] = s.done_t > 0 && s.deadline > 0 ? s.deadline - (s.done_t + s.wt_offset) : NAN;
			}
		}
		double nodes = nodes_from_env();
		if (nodes <= 0)
		{
			MPI_Comm shm;
			int lr;
			PMPI_Comm_split_type(MPI_COMM_WORLD, MPI_COMM_TYPE_SHARED, rank, MPI_INFO_NULL, &shm);
			PMPI_Comm_rank(shm, &lr);
			int leader = lr == 0, nn = 0;
			PMPI_Allreduce(&leader, &nn, 1, MPI_INT, MPI_SUM, MPI_COMM_WORLD);
			PMPI_Comm_free(&shm);
			nodes = nn;
		}
		// T: mean over ranks; C, L: slowest rank (a coordinated checkpoint waits for it);
		// S: aggregate bytes; n: fewest phases seen by a rank
		double in[6] = {st.T, st.C, st.L, st.S, -(double)st.n, 0}, sum[1], mx[5];
		PMPI_Allreduce(&in[0], sum, 1, MPI_DOUBLE, MPI_SUM, MPI_COMM_WORLD);
		PMPI_Allreduce(&in[1], mx, 4, MPI_DOUBLE, MPI_MAX, MPI_COMM_WORLD);
		double Sagg = 0;
		PMPI_Reduce(&in[3], &Sagg, 1, MPI_DOUBLE, MPI_SUM, 0, MPI_COMM_WORLD);
		double emx[4];
		PMPI_Reduce(em, emx, 4, MPI_DOUBLE, MPI_MAX, 0, MPI_COMM_WORLD);
		if (rank != 0)
			return;
		double T = sum[0] / size, C = mx[0], L = mx[1];
		int n = (int)(-mx[3]);
		double M = mtbf(nodes);
		double R = env_d("TMIO_RESTART_S", L);
		// Young/Daly with the blocking cost C; a new checkpoint cannot start before the
		// previous one is committed, so P >= L. With a limiter that stretches the
		// write over the whole period (L = P) the optimum moves to sqrt(2CM/3).
		double P_opt = std::max(std::sqrt(2.0 * std::max(C, 1e-9) * M), L);
		double P_lim = std::sqrt(2.0 * std::max(C, 1e-9) * M / 3.0);
		double W_cur = waste(T, C, L, R, M), W_opt = waste(P_opt, C, L, R, M);
		printf("TMIO ckpt > phases=%d period=%.3f s blocking=%.3f s commit=%.3f s size=%.3f GB "
			   "nodes=%.0f MTBF=%.0f s restart=%.3f s | optimal period=%.1f s (stretched-limit %.1f s) "
			   "waste now=%.4f%% optimal=%.4f%%\n",
			   n, T, C, L, Sagg / 1e9, nodes, M, R, P_opt, P_lim, 100 * W_cur, 100 * W_opt);
		if (fired)
			printf("TMIO ckpt > emergency: predicted=%.3f s actual=%.3f s remaining_at_trigger=%.3f s left_at_end=%.3f s\n",
				   emx[0], emx[1], emx[2], emx[3]);
		const char *out = getenv("TMIO_CKPT_OUT");
		FILE *f = fopen(out && *out ? out : "tmio_ckpt.json", "w");
		if (f)
		{
			fprintf(f, "{\"phases\":%d,\"period_s\":%.6f,\"blocking_s\":%.6f,\"commit_s\":%.6f,\"size_bytes\":%.0f,"
					   "\"nodes\":%.0f,\"mtbf_s\":%.1f,\"restart_s\":%.6f,\"optimal_period_s\":%.3f,"
					   "\"optimal_period_stretched_s\":%.3f,\"waste_now\":%.8f,\"waste_optimal\":%.8f",
					n, T, C, L, Sagg, nodes, M, R, P_opt, P_lim, W_cur, W_opt);
			if (fired)
				fprintf(f, ",\"emergency\":{\"predicted_s\":%.6f,\"actual_s\":%.6f,\"remaining_at_trigger_s\":%.6f,\"left_at_end_s\":%.6f}",
						emx[0], emx[1], emx[2], emx[3]);
			fprintf(f, "}\n");
			fclose(f);
		}
	}

	// ---- C API helpers (inside the namespace for access to State) ----
	int emergency_due(MPI_Comm comm)
	{
		State &s = S();
		double need, remaining, now;
		bool no_deadline;
		{
			std::lock_guard lk(s.m);
			lazy_init(s);
			now = MPI_Wtime();
			if (s.last_poll > 0)
			{
				s.poll_iv.push_back(now - s.last_poll);
				if (s.poll_iv.size() > 4)
					s.poll_iv.pop_front();
			}
			s.last_poll = now;
			// deadline and fired are identical on all ranks: no communication needed
			no_deadline = s.fired || s.deadline <= 0;
			double dpoll = s.poll_iv.empty() ? 0.0 : *std::max_element(s.poll_iv.begin(), s.poll_iv.end());
			Pred p = predict_locked(s);
			double margin = std::max(env_d("TMIO_EMERGENCY_MIN_S", 2.0), env_d("TMIO_EMERGENCY_FRAC", 0.25) * p.write_s);
			need = dpoll + p.write_s + margin;
			remaining = s.deadline - (now + s.wt_offset);
			s.fire_pred = p.write_s;
			s.fire_bytes = p.bytes;
		}
		if (no_deadline)
			return 0;
		double v[2] = {need, -remaining}, g[2];
		PMPI_Allreduce(v, g, 2, MPI_DOUBLE, MPI_MAX, comm);
		int due = -g[1] <= g[0];
		if (!due)
			return 0;
		{
			std::lock_guard lk(s.m);
			s.fired = true;
			s.fire_t = MPI_Wtime();
			s.fire_remaining = -g[1];
			s.fire_need = g[0];
		}
#ifdef BW_LIMIT
		tmio_bw_lift_write_limit();
#endif
#ifdef WRITE_BEHIND
		tmio::wb::emergency();
#endif
		return 1;
	}

	double predict(double *bytes, double *write_s)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		lazy_init(s);
		Pred p = predict_locked(s);
		if (bytes)
			*bytes = p.bytes;
		if (write_s)
			*write_s = p.write_s;
		return s.deadline > 0 ? s.deadline - (MPI_Wtime() + s.wt_offset) : -1.0;
	}

	double optimal_period(void)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		lazy_init(s);
		Stats st = stats_locked(s);
		if (st.n < 2)
			return 0.0;
		double nodes = nodes_from_env();
		double M = mtbf(nodes > 0 ? nodes : 1);
		return std::max(std::sqrt(2.0 * std::max(st.C, 1e-9) * M), st.L);
	}

	void emergency_done(void)
	{
		State &s = S();
		std::lock_guard lk(s.m);
		s.done_t = MPI_Wtime();
	}
} // namespace tmio::ckpt
#endif // CKPT_MODEL

//! ===================================================================================
//!                                    Write-behind
//! ===================================================================================
#ifdef WRITE_BEHIND
namespace tmio::wb
{
	namespace
	{
		struct Pending
		{
			MPI_Request req = MPI_REQUEST_NULL;
			std::unique_ptr<char[]> mem;
			size_t mem_bytes = 0;
			MPI_File fh;
			MPI_Offset lo = 0, hi = 0; // range in etype units of the current view
			long long bytes = 0;
			size_t phase = 0;
			bool done = false, required = false, ended = false;
		};
		struct FileInfo
		{
			std::string name;
			int amode = 0;
			int etype = 0;				   // 0: unknown
			MPI_Comm comm = MPI_COMM_NULL; // auto mode: agrees on coll_nb at set_view
			bool coll_nb = false;		   // collective writes go out as MPI_File_iwrite(_at)_all
		};
		struct Deferred
		{
			MPI_File fh;
			MPI_Group group;
			int gsize;
		};
		struct St
		{
			std::mutex m;
			bool init = false;
			size_t cap = 0;
			enum CollMode
			{
				CSync,
				CIndep,
				CNonblocking,
				CAuto
			} coll = CAuto;
			double gap = 0.25;
			std::deque<std::unique_ptr<Pending>> pend; // issue order
			std::atomic<size_t> n_pend{0};
			size_t pend_bytes = 0;
			std::vector<Deferred> deferred; // close order
			std::unordered_map<MPI_File, FileInfo> files;
			std::unordered_map<MPI_File, int> err; // first background error per file
			double last_submit = -1;
			bool write_through = false;
			bool helper = false; // collective background writes on the helper thread
		};
		bool helper_ok(); // below, with the helper thread
		St &W()
		{
			static St s;
			return s;
		}
		void lazy_init(St &s)
		{
			if (s.init)
				return;
			s.init = true;
			s.cap = (size_t)(env_d("TMIO_WB_MAX_MB", 2048) * 1048576.0);
			const char *c = getenv("TMIO_WB_COLLECTIVE");
			const char *h = getenv("TMIO_WB_HELPER");
			s.helper = !(h && strcmp(h, "0") == 0) && helper_ok();
			s.coll = !c ? St::CAuto
				   : strcmp(c, "sync") == 0		   ? St::CSync
				   : strcmp(c, "independent") == 0 ? St::CIndep
				   : strcmp(c, "nonblocking") == 0 ? St::CNonblocking
												   : St::CAuto;
			s.gap = env_d("TMIO_CKPT_GAP_S", 0.25);
		}

		inline void limiter_update()
		{
#if BW_LIMIT_GRANULARITY == 1
			mpi_iotrace.apply_bw_limit();
#elif defined CUSTOM_MPI
			mpi_iotrace.set_custom_throughput();
#endif
		}

		int etype_size(St &s, MPI_File fh)
		{
			FileInfo &fi = s.files[fh];
			if (fi.etype > 0)
				return fi.etype;
			MPI_Offset disp;
			MPI_Datatype et, ft;
			char rep[MPI_MAX_DATAREP_STRING];
			if (PMPI_File_get_view(fh, &disp, &et, &ft, rep) != MPI_SUCCESS)
				return 1;
			int sz = 1;
			PMPI_Type_size(et, &sz);
			for (MPI_Datatype *t : {&et, &ft})
			{
				int ni, na, nt, comb;
				PMPI_Type_get_envelope(*t, &ni, &na, &nt, &comb);
				if (comb != MPI_COMBINER_NAMED)
					PMPI_Type_free(t);
			}
			fi.etype = sz > 0 ? sz : 1;
			return fi.etype;
		}

		// Collective background writes run on one helper thread per process: MPICH
		// progresses a nonblocking collective write only inside the caller's own MPI
		// calls, so MPI_File_iwrite_at_all moves the work into the application's
		// communication instead of overlapping it. The helper issues the blocking
		// collective; every rank queues the same collectives in the same order, so
		// they match. The caller gets a generalized request, completed by the helper,
		// so waiting, draining and tracing stay unchanged.
		struct CollJob
		{
			MPI_File fh;
			MPI_Offset off;
			const void *buf;
			int count;
			MPI_Datatype dt; // a dup: the application may free its type
			MPI_Request req;
			struct GState *gs;
		};
		struct GState
		{
			int err = MPI_SUCCESS;
			MPI_Count bytes = 0;
		};
		int g_query(void *x, MPI_Status *st)
		{
			auto *g = static_cast<GState *>(x);
			PMPI_Status_set_elements_x(st, MPI_BYTE, g->bytes);
			PMPI_Status_set_cancelled(st, 0);
			st->MPI_SOURCE = MPI_UNDEFINED;
			st->MPI_TAG = MPI_UNDEFINED;
			st->MPI_ERROR = g->err;
			return MPI_SUCCESS;
		}
		int g_free(void *x)
		{
			delete static_cast<GState *>(x);
			return MPI_SUCCESS;
		}
		int g_cancel(void *, int) { return MPI_SUCCESS; }

		struct Helper
		{
			std::mutex m; // guards q only; held for a push or a pop, never during I/O
			std::condition_variable cv;
			std::deque<CollJob> q;
			std::thread th;
			bool stop = false, started = false;

			void run()
			{
				for (;;)
				{
					CollJob j;
					{
						std::unique_lock lk(m);
						cv.wait(lk, [&] { return stop || !q.empty(); });
						if (q.empty())
							return;
						j = q.front();
						q.pop_front();
					}
					MPI_Status st;
					j.gs->err = PMPI_File_write_at_all(j.fh, j.off, j.buf, j.count, j.dt, &st);
					int tsz = 0;
					PMPI_Type_size(j.dt, &tsz);
					j.gs->bytes = (MPI_Count)j.count * tsz;
					PMPI_Type_free(&j.dt);
					PMPI_Grequest_complete(j.req);
				}
			}
			void push(const CollJob &j)
			{
				{
					std::lock_guard lk(m);
					if (!started)
					{
						started = true;
						th = std::thread([this] { run(); });
					}
					q.push_back(j);
				}
				cv.notify_one();
			}
			void join()
			{
				{
					std::lock_guard lk(m);
					if (!started)
						return;
					stop = true;
				}
				cv.notify_one();
				th.join();
				started = false;
				stop = false;
			}
		};
		Helper &H()
		{
			static Helper h;
			return h;
		}
		bool helper_ok()
		{
			int prov = MPI_THREAD_SINGLE;
			PMPI_Query_thread(&prov);
			return prov == MPI_THREAD_MULTIPLE;
		}

		void forget_file(St &s, MPI_File fh)
		{
			auto it = s.files.find(fh);
			if (it == s.files.end())
				return;
			if (it->second.comm != MPI_COMM_NULL)
				PMPI_Comm_free(&it->second.comm);
			s.files.erase(it);
		}

		void finish(St &s, Pending &p, const MPI_Status &st, double now)
		{
			p.done = true;
			if (st.MPI_ERROR != MPI_SUCCESS && st.MPI_ERROR != 0 && !s.err.count(p.fh))
				s.err[p.fh] = st.MPI_ERROR;
			s.pend_bytes -= p.mem_bytes;
			p.mem.reset();
#ifdef CKPT_MODEL
			tmio::ckpt::completed(p.phase, now);
			tmio::ckpt::pending(-p.bytes);
#else
			(void)now;
#endif
			if (p.required && !p.ended)
			{
				mpi_iotrace.Write_Async_End(&p.req);
				p.ended = true;
			}
		}

		void wait_one(St &s, Pending &p)
		{
			if (p.done)
				return;
			if (!p.required)
			{
				mpi_iotrace.Write_Async_Required(&p.req);
				p.required = true;
			}
			MPI_Status st;
			st.MPI_ERROR = MPI_SUCCESS;
			PMPI_Wait(&p.req, &st);
			finish(s, p, st, MPI_Wtime());
		}

		void pop_finished(St &s)
		{
			while (!s.pend.empty() && s.pend.front()->done && s.pend.front()->ended)
				s.pend.pop_front();
			s.n_pend.store(s.pend.size(), std::memory_order_relaxed);
		}

		// completions are FIFO in the async I/O thread: test from the front
		void reap_locked(St &s)
		{
			for (auto &pp : s.pend)
			{
				Pending &p = *pp;
				if (p.done)
					continue;
				int f = 0;
				MPI_Status st;
				st.MPI_ERROR = MPI_SUCCESS;
				PMPI_Test(&p.req, &f, &st);
				if (!f)
					break;
				finish(s, p, st, MPI_Wtime());
			}
			pop_finished(s);
			// files only this rank holds can be closed as soon as they are drained
			for (size_t i = 0; i < s.deferred.size();)
			{
				Deferred &d = s.deferred[i];
				bool busy = false;
				for (auto &pp : s.pend)
					if (pp->fh == d.fh && !pp->done)
					{
						busy = true;
						break;
					}
				if (d.gsize == 1 && !busy)
				{
					MPI_File fh = d.fh;
					PMPI_Group_free(&d.group);
					s.deferred.erase(s.deferred.begin() + i);
					forget_file(s, fh);
					PMPI_File_close(&fh);
				}
				else
					++i;
			}
		}

		// a new write burst started: the previous one is "required" now (the
		// application would have waited for it here), which gives the limiter its
		// window, exactly as for MPI_Wait on an application's own iwrite
		void mark_required_locked(St &s)
		{
			bool any = false;
			for (auto &pp : s.pend)
			{
				Pending &p = *pp;
				if (p.required)
					continue;
				mpi_iotrace.Write_Async_Required(&p.req);
				p.required = true;
				any = true;
				if (p.done && !p.ended)
				{
					mpi_iotrace.Write_Async_End(&p.req);
					p.ended = true;
				}
			}
			pop_finished(s);
			if (any)
				limiter_update();
		}

		void drain_locked(St &s, const MPI_File *fh)
		{
			double t = MPI_Wtime();
			bool waited = false, marked = false;
			for (auto &pp : s.pend)
				if (!pp->done && (!fh || pp->fh == *fh))
				{
					wait_one(s, *pp);
					waited = true;
				}
			for (auto &pp : s.pend)
				if ((!fh || pp->fh == *fh) && !pp->required)
				{
					mpi_iotrace.Write_Async_Required(&pp->req);
					pp->required = true;
					mpi_iotrace.Write_Async_End(&pp->req);
					pp->ended = true;
					marked = true;
				}
			pop_finished(s);
			// a phase ended here (also when its writes were already done, e.g. the
			// deferred close at the next collective open): give the limiter its window
			if (waited || marked)
				limiter_update();
#ifdef CKPT_MODEL
			if (waited)
				tmio::ckpt::blocked(MPI_Wtime() - t);
#endif
		}

		int sync_independent(Kind k, MPI_File fh, MPI_Offset off, const void *buf, int count, MPI_Datatype dt, MPI_Status *status)
		{
#ifdef CKPT_MODEL
			int tsz;
			PMPI_Type_size(dt, &tsz);
			tmio::ckpt::write_begin((long long)count * tsz);
#endif
			double t = MPI_Wtime();
			mpi_iotrace.Write_Sync_Start(count, dt, off);
			int rc = (k == Kind::At || k == Kind::AtAll) ? PMPI_File_write_at(fh, off, buf, count, dt, status)
														 : PMPI_File_write(fh, buf, count, dt, status);
			mpi_iotrace.Write_Sync_End();
#ifdef CKPT_MODEL
			tmio::ckpt::sync_end(MPI_Wtime() - t);
#else
			(void)t;
#endif
			return rc;
		}
	} // namespace

	void opened(MPI_File fh, const char *name, int amode, MPI_Comm comm)
	{
		St &s = W();
		std::lock_guard lk(s.m);
		lazy_init(s);
		forget_file(s, fh);
		FileInfo &fi = s.files[fh];
		fi.name = name ? name : "";
		fi.amode = amode;
		fi.etype = 0;
		fi.coll_nb = s.coll == St::CNonblocking;
		// auto: the default view is contiguous; set_view decides (collectively) later.
		// MPI_File_open is collective, so the dup is safe here.
		if (s.coll == St::CAuto && (amode & (MPI_MODE_WRONLY | MPI_MODE_RDWR)) && !(amode & MPI_MODE_SEQUENTIAL))
			PMPI_Comm_dup(comm, &fi.comm);
	}

	void view_set(MPI_File fh, MPI_Datatype filetype)
	{
		St &s = W();
		std::lock_guard lk(s.m);
		auto it = s.files.find(fh);
		if (it == s.files.end() || it->second.comm == MPI_COMM_NULL)
			return;
		// scattered (noncontiguous) layout on any rank: independent writes would fall
		// into data sieving (read-modify-write) per rank; keep the writes collective
		int sz = 0, local = 0, any = 0;
		MPI_Count tlb, text;
		PMPI_Type_size(filetype, &sz);
		PMPI_Type_get_true_extent_x(filetype, &tlb, &text);
		local = (MPI_Count)sz != text;
		PMPI_Allreduce(&local, &any, 1, MPI_INT, MPI_MAX, it->second.comm);
		it->second.coll_nb = any != 0;
	}

	bool write(Kind k, MPI_File fh, MPI_Offset offset, const void *buf, int count, MPI_Datatype dt, MPI_Status *status, int &rc)
	{
		St &s = W();
		const bool coll = (k == Kind::All || k == Kind::AtAll);
		std::unique_lock lk(s.m);
		lazy_init(s);
		// decisions for collective calls must be identical on all ranks: only global
		// settings (mode, write-through after a collective emergency) send them back
		if (s.write_through || (coll && s.coll == St::CSync))
			return false;
		// only files this library saw open successfully: anything else (a failed
		// open, MPI_FILE_NULL) goes to MPI unchanged and gets MPI's error
		auto fit = s.files.find(fh);
		if (fit == s.files.end())
			return false;
		FileInfo &fi = fit->second;
		// collective in the background: every rank must issue the same calls, so no
		// rank may take a local shortcut (empty write, write-through) below
		const bool nb = coll && fi.coll_nb;
		int atomic = 0;
		PMPI_File_get_atomicity(fh, &atomic);
		if ((fi.amode & MPI_MODE_SEQUENTIAL) || atomic)
		{
			if (!coll)
				return false;
			drain_locked(s, &fh); // keep order, then write independently (never collectively)
			lk.unlock();
			rc = sync_independent(k, fh, offset, buf, count, dt, status);
			return true;
		}
		if (count <= 0 && !nb)
		{
			if (!coll)
				return false;
			if (status != MPI_STATUS_IGNORE)
				PMPI_Status_set_elements_x(status, MPI_BYTE, 0);
			rc = MPI_SUCCESS;
			return true;
		}
		double t = MPI_Wtime();
		int tsz;
		MPI_Count tlb, text, lb, ext;
		PMPI_Type_size(dt, &tsz);
		PMPI_Type_get_true_extent_x(dt, &tlb, &text);
		PMPI_Type_get_extent_x(dt, &lb, &ext);
		const size_t span = count > 0 ? (size_t)((count - 1) * ext + text) : 0;
		const long long bytes = count > 0 ? (long long)count * tsz : 0;

		reap_locked(s);
		MPI_Offset off = offset;
		if (k == Kind::Pos || k == Kind::All)
			PMPI_File_get_position(fh, &off);
		const int es = etype_size(s, fh);
		auto issue = [&](const void *src, MPI_Request *req)
		{
			if (nb && s.helper)
			{ // explicit offset: the individual file pointer is advanced here, at once
				CollJob j;
				j.fh = fh;
				j.off = off;
				j.buf = src;
				j.count = count;
				PMPI_Type_dup(dt, &j.dt);
				j.gs = new GState;
				int r = PMPI_Grequest_start(g_query, g_free, g_cancel, j.gs, req);
				if (r != MPI_SUCCESS)
				{
					PMPI_Type_free(&j.dt);
					delete j.gs;
					return r;
				}
				j.req = *req;
				if (k == Kind::All)
					PMPI_File_seek(fh, (bytes + es - 1) / es, MPI_SEEK_CUR);
				H().push(j);
				return MPI_SUCCESS;
			}
			if (nb)
				return (k == Kind::AtAll) ? PMPI_File_iwrite_at_all(fh, offset, src, count, dt, req)
										  : PMPI_File_iwrite_all(fh, src, count, dt, req);
			return (k == Kind::At || k == Kind::AtAll) ? PMPI_File_iwrite_at(fh, offset, src, count, dt, req)
													   : PMPI_File_iwrite(fh, src, count, dt, req);
		};
		const MPI_Offset lo = off, hi = off + (bytes + es - 1) / es;
		// order: an earlier pending write to an overlapping range lands first
		for (auto &pp : s.pend)
			if (!pp->done && pp->fh == fh && pp->lo < hi && lo < pp->hi)
				wait_one(s, *pp);
		if (span > s.cap && nb)
		{ // too large to buffer: write it now, still with the collective the other ranks issue
			drain_locked(s, &fh);
			lk.unlock();
#ifdef CKPT_MODEL
			tmio::ckpt::write_begin(bytes);
#endif
			mpi_iotrace.Write_Sync_Start(count, dt, off);
			MPI_Request rq;
			rc = issue(buf, &rq);
			if (rc == MPI_SUCCESS)
				rc = PMPI_Wait(&rq, status);
			mpi_iotrace.Write_Sync_End();
#ifdef CKPT_MODEL
			tmio::ckpt::sync_end(MPI_Wtime() - t);
#endif
			return true;
		}
		if (span > s.cap)
		{ // too large to buffer: write it now (independently)
			drain_locked(s, &fh);
			lk.unlock();
			rc = sync_independent(k, fh, offset, buf, count, dt, status);
			return true;
		}
		// buffer cap: wait for the oldest writes until the copy fits
		while (s.pend_bytes + span > s.cap && !s.pend.empty())
		{
			for (auto &pp : s.pend)
				if (!pp->done)
				{
					wait_one(s, *pp);
					break;
				}
			pop_finished(s);
		}
		double now = MPI_Wtime();
		if (s.last_submit > 0 && now - s.last_submit > s.gap)
			mark_required_locked(s);

		auto p = std::make_unique<Pending>();
		if (span)
		{
			p->mem.reset(new char[span]);
			memcpy(p->mem.get(), static_cast<const char *>(buf) + tlb, span);
		}
		p->mem_bytes = span;
		p->fh = fh;
		p->lo = lo;
		p->hi = hi;
		p->bytes = bytes;
#ifdef CKPT_MODEL
		p->phase = tmio::ckpt::write_begin(bytes);
		tmio::ckpt::pending(bytes);
#endif
		const void *src = span ? (const void *)(p->mem.get() - tlb) : buf;
#if BW_LIMIT_GRANULARITY > 1
		mpi_iotrace.apply_file_specific_bw(true, fh, count, dt);
#endif
		mpi_iotrace.Write_Async_Start(count, dt, &p->req, fh, off);
		rc = issue(src, &p->req);
		if (rc != MPI_SUCCESS)
		{
			mpi_iotrace.Write_Async_Required(&p->req);
			mpi_iotrace.Write_Async_End(&p->req);
#ifdef CKPT_MODEL
			tmio::ckpt::pending(-bytes);
#endif
			return true;
		}
		s.pend_bytes += span;
		s.pend.push_back(std::move(p));
		s.n_pend.store(s.pend.size(), std::memory_order_relaxed);
		if (status != MPI_STATUS_IGNORE)
			PMPI_Status_set_elements_x(status, MPI_BYTE, (MPI_Count)bytes); // elements of the basic type: record bytes
		s.last_submit = MPI_Wtime();
#ifdef CKPT_MODEL
		tmio::ckpt::blocked(s.last_submit - t);
#else
		(void)t;
#endif
		return true;
	}

	void flush(MPI_File fh)
	{
		St &s = W();
		if (s.n_pend.load(std::memory_order_relaxed) == 0)
			return;
		std::lock_guard lk(s.m);
		drain_locked(s, &fh);
	}

	void flush_all(void)
	{
		St &s = W();
		if (s.n_pend.load(std::memory_order_relaxed) == 0)
			return;
		std::lock_guard lk(s.m);
		drain_locked(s, nullptr);
	}

	void view_changed(MPI_File fh)
	{
		St &s = W();
		flush(fh);
		std::lock_guard lk(s.m);
		auto it = s.files.find(fh);
		if (it != s.files.end())
			it->second.etype = 0;
	}

	void progress(void)
	{
		St &s = W();
		if (s.n_pend.load(std::memory_order_relaxed) == 0)
			return;
		std::unique_lock lk(s.m, std::try_to_lock);
		if (lk.owns_lock())
			reap_locked(s);
	}

	void before_open(MPI_Comm comm, const char *name)
	{
		St &s = W();
		std::lock_guard lk(s.m);
		lazy_init(s);
		if (s.deferred.empty())
			return;
		reap_locked(s);
		// reopening a file that still has data in flight: drain it first
		if (name)
			for (auto &d : s.deferred)
			{
				auto it = s.files.find(d.fh);
				if (it != s.files.end() && it->second.name == name)
					drain_locked(s, &d.fh);
			}
		// collective safe point: every rank of comm is here, in the same order. Close
		// the deferred files of the same group whose writes completed on all ranks.
		MPI_Group cg;
		PMPI_Comm_group(comm, &cg);
		std::vector<size_t> cand;
		for (size_t i = 0; i < s.deferred.size(); ++i)
		{
			int r;
			PMPI_Group_compare(s.deferred[i].group, cg, &r);
			if (r == MPI_IDENT && s.deferred[i].gsize > 1)
				cand.push_back(i);
		}
		PMPI_Group_free(&cg);
		if (cand.empty())
			return;
		std::vector<int> ready(cand.size(), 1), all(cand.size(), 0);
		for (size_t j = 0; j < cand.size(); ++j)
			for (auto &pp : s.pend)
				if (pp->fh == s.deferred[cand[j]].fh && !pp->done)
					ready[j] = 0;
		PMPI_Allreduce(ready.data(), all.data(), (int)cand.size(), MPI_INT, MPI_MIN, comm);
		// close in deferral order (identical on every rank of the group)
		std::vector<Deferred> keep, shut;
		for (size_t i = 0, j = 0; i < s.deferred.size(); ++i)
		{
			bool c = j < cand.size() && cand[j] == i;
			if (c && all[j])
				shut.push_back(s.deferred[i]);
			else
				keep.push_back(s.deferred[i]);
			if (c)
				++j;
		}
		s.deferred.swap(keep);
		for (auto &d : shut)
		{
			drain_locked(s, &d.fh); // traces only: all writes are done
			forget_file(s, d.fh);
			PMPI_Group_free(&d.group);
			PMPI_File_close(&d.fh);
		}
	}

	bool close(MPI_File *fh, int &rc)
	{
		St &s = W();
		std::lock_guard lk(s.m);
		lazy_init(s);
		auto it = s.files.find(*fh);
		if (it == s.files.end())
			return false; // not opened through TMIO (or the open failed): MPI closes it or reports the error
		int amode = it->second.amode;
		if (!(amode & (MPI_MODE_WRONLY | MPI_MODE_RDWR)) || (amode & MPI_MODE_DELETE_ON_CLOSE) || s.write_through)
		{
			drain_locked(s, fh);
			forget_file(s, *fh);
			return false;
		}
		Deferred d;
		d.fh = *fh;
		PMPI_File_get_group(*fh, &d.group);
		PMPI_Group_size(d.group, &d.gsize);
		s.deferred.push_back(d);
		auto e = s.err.find(*fh);
		rc = e != s.err.end() ? e->second : MPI_SUCCESS;
		*fh = MPI_FILE_NULL;
		reap_locked(s); // closes it right away if it is private and drained
		return true;
	}

	void emergency(void)
	{
		St &s = W();
		std::lock_guard lk(s.m);
		s.write_through = true;
		drain_locked(s, nullptr);
	}

	void finalize(void)
	{
		St &s = W();
		std::lock_guard lk(s.m);
		drain_locked(s, nullptr);
		H().join();
		for (auto &d : s.deferred)
		{
			PMPI_Group_free(&d.group);
			PMPI_File_close(&d.fh);
		}
		s.deferred.clear();
		for (auto &f : s.files)
			if (f.second.comm != MPI_COMM_NULL)
				PMPI_Comm_free(&f.second.comm);
		s.files.clear();
	}
} // namespace tmio::wb
#endif // WRITE_BEHIND
#endif // CKPT_MODEL || WRITE_BEHIND

//! ===================================================================================
//!                                       C API
//! ===================================================================================
extern "C"
{
	int tmio_emergency_checkpoint_due(MPI_Comm comm)
	{
#if defined CKPT_MODEL && ENABLE_MPI_TRACE == 1
#ifdef WRITE_BEHIND
		tmio::wb::progress();
#endif
		return tmio::ckpt::emergency_due(comm);
#else
		(void)comm;
		return 0;
#endif
	}
	double tmio_ckpt_predict(double *bytes, double *write_s)
	{
#if defined CKPT_MODEL && ENABLE_MPI_TRACE == 1
		return tmio::ckpt::predict(bytes, write_s);
#else
		if (bytes)
			*bytes = 0;
		if (write_s)
			*write_s = 0;
		return -1.0;
#endif
	}
	double tmio_ckpt_optimal_period(void)
	{
#if defined CKPT_MODEL && ENABLE_MPI_TRACE == 1
		return tmio::ckpt::optimal_period();
#else
		return 0.0;
#endif
	}
	void tmio_emergency_checkpoint_done(void)
	{
#if defined CKPT_MODEL && ENABLE_MPI_TRACE == 1
		tmio::ckpt::emergency_done();
#endif
	}
}
