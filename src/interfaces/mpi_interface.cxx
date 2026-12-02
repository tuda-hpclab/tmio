#include "tmio.h"
#include "prefetch.h"
#include "ckpt.h"
#include <fcntl.h>
#include <unistd.h>
#include <pthread.h>
#include <stdio.h>

/**
 *  iotrace trace class
 * @file	 tmio.cpp
 * @brief Contains definitions of methods from the \e tmio.h class.
 * @author  Ahmad Tarraf
 * @date	05.08.2021
 */

#if ENABLE_MPI_TRACE == 1
//! -----------------------Set up variables ------------------------------
IOtraceMPI mpi_iotrace;
#endif

#ifdef PREFETCH
Prefetcher prefetcher;
#endif

// checkpoint model / write-behind hooks (empty unless -DCKPT_MODEL / -DWRITE_BEHIND)
#ifdef CKPT_MODEL
#define CKPT_ASYNC(cnt, dt, req)                                           \
	do                                                                     \
	{                                                                      \
		int ck_s_;                                                         \
		PMPI_Type_size(dt, &ck_s_);                                        \
		tmio::ckpt::write_begin(static_cast<long long>(cnt) * ck_s_);      \
		tmio::ckpt::async_issued(req);                                     \
	} while (0)
#define CKPT_SYNC_BEGIN(cnt, dt)                                           \
	int ck_s_;                                                             \
	PMPI_Type_size(dt, &ck_s_);                                            \
	tmio::ckpt::write_begin(static_cast<long long>(cnt) * ck_s_);          \
	const double ck_t_ = MPI_Wtime()
#define CKPT_SYNC_END() tmio::ckpt::sync_end(MPI_Wtime() - ck_t_)
#define CKPT_WAIT_BEGIN() tmio::ckpt::wait_begin()
#define CKPT_WAIT_END(r, n, blocking, flag) tmio::ckpt::wait_end(r, n, blocking, flag)
#else
#define CKPT_ASYNC(cnt, dt, req)
#define CKPT_SYNC_BEGIN(cnt, dt)
#define CKPT_SYNC_END()
#define CKPT_WAIT_BEGIN()
#define CKPT_WAIT_END(r, n, blocking, flag)
#endif
#ifdef WRITE_BEHIND
#define WB_FLUSH(fh) tmio::wb::flush(fh)
#define WB_PROGRESS() tmio::wb::progress()
#define WB_WRITE(kind, fh, off, buf, cnt, dt, st)                                           \
	do                                                                                      \
	{                                                                                       \
		int wb_rc_;                                                                         \
		if (tmio::wb::write(tmio::wb::Kind::kind, fh, off, buf, cnt, dt, st, wb_rc_))       \
			return wb_rc_;                                                                  \
	} while (0)
#else
#define WB_FLUSH(fh)
#define WB_PROGRESS()
#define WB_WRITE(kind, fh, off, buf, cnt, dt, st)
#endif

//! ----------------------- Init and Finilize ------------------------------

//**********************************************************************
//*							 1. MPI_Init
//**********************************************************************
int MPI_Init(int *argc, char ***argv)
{
	Function_Debug(__PRETTY_FUNCTION__);
#ifdef WRITE_BEHIND
	// collective background writes run on a helper thread (see ckpt.cxx)
	int provided;
	int result = PMPI_Init_thread(argc, argv, MPI_THREAD_MULTIPLE, &provided);
#else
	int result = PMPI_Init(argc, argv);
#endif
	iotrace_init_helper();
	return result;
}

//**********************************************************************
//*							 2. MPI_Init_thread
//**********************************************************************
int MPI_Init_thread(int *argc, char ***argv, int required, int *provided)
{
	Function_Debug(__PRETTY_FUNCTION__);
#ifdef WRITE_BEHIND
	if (required < MPI_THREAD_MULTIPLE)
		required = MPI_THREAD_MULTIPLE; // helper thread for collective background writes
#endif
	int result = PMPI_Init_thread(argc, argv, required, provided);
	iotrace_init_helper();
	return result;
}
//**********************************************************************
//*							 3. MPI_Finalize
//**********************************************************************
int MPI_Finalize()
{
	Function_Debug(__PRETTY_FUNCTION__);
#ifdef WRITE_BEHIND
	tmio::wb::finalize();
#endif
#ifdef CKPT_MODEL
	tmio::ckpt::finalize();
#endif
#ifdef PREFETCH
	prefetcher.finalize();
#endif
	iotrace_finalize_helper();
	return PMPI_Finalize();
}

//! ----------------------- Open and Close ------------------------------
#ifdef ENABLE_MPI_TRACE

//**********************************************************************
//*							 1. MPI_File_open
//**********************************************************************
int MPI_File_open(MPI_Comm comm, const char *filename, int amode, MPI_Info info, MPI_File *fh)
{
	Function_Debug(__PRETTY_FUNCTION__);
#ifdef CKPT_MODEL
	const double ck_open_t0 = MPI_Wtime();
#endif
#ifdef WRITE_BEHIND
	tmio::wb::before_open(comm, filename);
#endif
	int ret = PMPI_File_open(comm, filename, amode, info, fh);
	mpi_iotrace.Open(filename, *fh);
#ifdef CKPT_MODEL
	if (ret == MPI_SUCCESS && (amode & (MPI_MODE_WRONLY | MPI_MODE_RDWR)))
		tmio::ckpt::file_opened(ck_open_t0, MPI_Wtime());
#endif
#ifdef WRITE_BEHIND
	if (ret == MPI_SUCCESS)
		tmio::wb::opened(*fh, filename, amode, comm);
#endif
	return ret;
}

//**********************************************************************
//*							 2. MPI_File_close
//**********************************************************************
int MPI_File_close(MPI_File *fh)
{
	Function_Debug(__PRETTY_FUNCTION__);
	mpi_iotrace.Close(*fh);
#ifdef CKPT_MODEL
	const double ck_close_t0 = MPI_Wtime();
#endif
	int ret;
#ifdef WRITE_BEHIND
	if (!tmio::wb::close(fh, ret))
#endif
		ret = PMPI_File_close(fh);
#ifdef CKPT_MODEL
	tmio::ckpt::file_closed(ck_close_t0, MPI_Wtime());
#endif
	return ret;
}

//! ----------------------- Async Write ------------------------------

//**********************************************************************
//*							 1. MPI_File_iwrite
//**********************************************************************
int MPI_File_iwrite(MPI_File fh, const void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
#if BW_LIMIT_GRANULARITY > 1
	mpi_iotrace.apply_file_specific_bw(true, fh, count, datatype);
#endif
	mpi_iotrace.Write_Async_Start(count, datatype, request, fh, offset);
	CKPT_ASYNC(count, datatype, request);
	return PMPI_File_iwrite(fh, buf, count, datatype, request);
}

//**********************************************************************
//*							 2. MPI_File_iwrite_at
//**********************************************************************
int MPI_File_iwrite_at(MPI_File fh, MPI_Offset offset, const void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
#if BW_LIMIT_GRANULARITY > 1
	mpi_iotrace.apply_file_specific_bw(true, fh, count, datatype);
#endif
	mpi_iotrace.Write_Async_Start(count, datatype, request, fh, offset);
	CKPT_ASYNC(count, datatype, request);
	return PMPI_File_iwrite_at(fh, offset, buf, count, datatype, request);
}

//**********************************************************************
//*							 3. MPI_File_iwrite_all
//**********************************************************************
int MPI_File_iwrite_all(MPI_File fh, const void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	mpi_iotrace.Write_Async_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, request, fh, offset);
	CKPT_ASYNC(count, datatype, request);
	return PMPI_File_iwrite_all(fh, buf, count, datatype, request);
}

//**********************************************************************
//*							 4. MPI_File_iwrite_at_all
//**********************************************************************
int MPI_File_iwrite_at_all(MPI_File fh, MPI_Offset offset, const void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	mpi_iotrace.Write_Async_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, request, fh, offset);
	CKPT_ASYNC(count, datatype, request);
	return PMPI_File_iwrite_at_all(fh, offset, buf, count, datatype, request);
}

//**********************************************************************
//*							 5. MPI_File_iwrite_shared
//**********************************************************************
int MPI_File_iwrite_shared(MPI_File fh, const void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position_shared(fh, &offset);
#endif
#if BW_LIMIT_GRANULARITY > 1
	mpi_iotrace.apply_file_specific_bw(true, fh, count, datatype);
#endif
	mpi_iotrace.Write_Async_Start(count, datatype, request, fh, offset);
	CKPT_ASYNC(count, datatype, request);
	return PMPI_File_iwrite_shared(fh, buf, count, datatype, request);
}

//! ----------------------- Sync Write ------------------------------

//**********************************************************************
//*							 1. MPI_File_write
//**********************************************************************
int MPI_File_write(MPI_File fh, const void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_WRITE(Pos, fh, 0, buf, count, datatype, status);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	CKPT_SYNC_BEGIN(count, datatype);
	mpi_iotrace.Write_Sync_Start(count, datatype, offset);
	int result = PMPI_File_write(fh, buf, count, datatype, status);
	mpi_iotrace.Write_Sync_End();
	CKPT_SYNC_END();
	return result;
}

//**********************************************************************
//*							 2. MPI_File_write_at
//**********************************************************************
int MPI_File_write_at(MPI_File fh, MPI_Offset offset, const void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_WRITE(At, fh, offset, buf, count, datatype, status);
	CKPT_SYNC_BEGIN(count, datatype);
	mpi_iotrace.Write_Sync_Start(count, datatype, offset);
	int result = PMPI_File_write_at(fh, offset, buf, count, datatype, status);
	mpi_iotrace.Write_Sync_End();
	CKPT_SYNC_END();
	return result;
}

//**********************************************************************
//*							 3. MPI_File_write_all
//**********************************************************************
int MPI_File_write_all(MPI_File fh, const void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_WRITE(All, fh, 0, buf, count, datatype, status);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	CKPT_SYNC_BEGIN(count, datatype);
	mpi_iotrace.Write_Sync_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, offset);
	int result = PMPI_File_write_all(fh, buf, count, datatype, status);
	mpi_iotrace.Write_Sync_End();
	CKPT_SYNC_END();
	return result;
}

//**********************************************************************
//*							 4. MPI_File_write_at_all
//**********************************************************************
int MPI_File_write_at_all(MPI_File fh, MPI_Offset offset, const void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_WRITE(AtAll, fh, offset, buf, count, datatype, status);
	CKPT_SYNC_BEGIN(count, datatype);
	mpi_iotrace.Write_Sync_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, offset);
	int result = PMPI_File_write_at_all(fh, offset, buf, count, datatype, status);
	mpi_iotrace.Write_Sync_End();
	CKPT_SYNC_END();
	return result;
}

//**********************************************************************
//*							 5. MPI_File_write_at
//**********************************************************************
int MPI_File_write_shared(MPI_File fh, const void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position_shared(fh, &offset);
#endif
	WB_FLUSH(fh);
	CKPT_SYNC_BEGIN(count, datatype);
	mpi_iotrace.Write_Sync_Start(count, datatype, offset);
	int result = PMPI_File_write_shared(fh, buf, count, datatype, status);
	mpi_iotrace.Write_Sync_End();
	CKPT_SYNC_END();
	return result;
}

//! ----------------------- Async Read ------------------------------

//**********************************************************************
//*							 1. MPI_File_iread
//**********************************************************************
int MPI_File_iread(MPI_File fh, void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
#ifdef PREFETCH
	CallSignature cs = 
		CallSignature(fh, count, datatype, 0, CallSignature::CallType::Read);
	return prefetcher.retrieve_read_async(cs, request, buf);
#else
#if BW_LIMIT_GRANULARITY > 1
	mpi_iotrace.apply_file_specific_bw(false, fh, count, datatype);
#endif
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	mpi_iotrace.Read_Async_Start(count, datatype, request, fh, offset);
	return PMPI_File_iread(fh, buf, count, datatype, request);
#endif
}

//**********************************************************************
//*							 2. MPI_File_iread_at
//**********************************************************************
int MPI_File_iread_at(MPI_File fh, MPI_Offset offset, void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
#ifdef PREFETCH
	CallSignature cs = 
		CallSignature(fh, count, datatype, offset, CallSignature::CallType::ReadAt);
	return prefetcher.retrieve_read_async(cs, request, buf);
#else
#if BW_LIMIT_GRANULARITY > 1
	mpi_iotrace.apply_file_specific_bw(false, fh, count, datatype);
#endif
	mpi_iotrace.Read_Async_Start(count, datatype, request, fh, offset);
	return PMPI_File_iread_at(fh, offset, buf, count, datatype, request);
#endif
}

//**********************************************************************
//*							 3. MPI_File_iread_all
//**********************************************************************
int MPI_File_iread_all(MPI_File fh, void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	mpi_iotrace.Read_Async_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, request, fh, offset);
	return PMPI_File_iread_all(fh, buf, count, datatype, request);
}

//**********************************************************************
//*							 4. MPI_File_iread_at_all
//**********************************************************************
int MPI_File_iread_at_all(MPI_File fh, MPI_Offset offset, void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	mpi_iotrace.Read_Async_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, request, fh, offset);
	return PMPI_File_iread_at_all(fh, offset, buf, count, datatype, request);
}

//**********************************************************************
//*							 2. MPI_File_iread_shared
//**********************************************************************
int MPI_File_iread_shared(MPI_File fh, void *buf, int count, MPI_Datatype datatype, MPI_Request *request)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
#if BW_LIMIT_GRANULARITY > 1
	mpi_iotrace.apply_file_specific_bw(false, fh, count, datatype);
#endif
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position_shared(fh, &offset);
#endif
	mpi_iotrace.Read_Async_Start(count, datatype, request, fh, offset);
	return PMPI_File_iread_shared(fh, buf, count, datatype, request);
}

//! ----------------------- Sync Read ------------------------------

//**********************************************************************
//*							 1. MPI_File_read
//**********************************************************************
int MPI_File_read(MPI_File fh, void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
#ifdef PREFETCH
	CallSignature cs = 
		CallSignature(fh, count, datatype, 0, CallSignature::CallType::Read);
	return prefetcher.retrieve_read_sync(cs, buf, status);
#else
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	mpi_iotrace.Read_Sync_Start(count, datatype, offset);
	int result = PMPI_File_read(fh, buf, count, datatype, status);
	mpi_iotrace.Read_Sync_End();
	return result;
#endif
}

//**********************************************************************
//*							 2. MPI_File_read_at
//**********************************************************************
int MPI_File_read_at(MPI_File fh, MPI_Offset offset, void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
#ifdef PREFETCH
	CallSignature cs = 
		CallSignature(fh, count, datatype, offset, CallSignature::CallType::ReadAt);
	return prefetcher.retrieve_read_sync(cs, buf, status);
#else 
	mpi_iotrace.Read_Sync_Start(count, datatype, offset);
	int result = PMPI_File_read_at(fh, offset, buf, count, datatype, status);
	mpi_iotrace.Read_Sync_End();
	return result;
#endif
}

//**********************************************************************
//*							 3. MPI_File_read_all
//**********************************************************************
int MPI_File_read_all(MPI_File fh, void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position(fh, &offset);
#endif
	mpi_iotrace.Read_Sync_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, offset);
	int result = PMPI_File_read_all(fh, buf, count, datatype, status);
	mpi_iotrace.Read_Sync_End();
	return result;
}

//**********************************************************************
//*							 4. MPI_File_read_at_all
//**********************************************************************
int MPI_File_read_at_all(MPI_File fh, MPI_Offset offset, void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	mpi_iotrace.Read_Sync_Start(count / mpi_iotrace.Get_Relevant_Ranks(fh), datatype, offset);
	int result = PMPI_File_read_at_all(fh, offset, buf, count, datatype, status);
	mpi_iotrace.Read_Sync_End();
	return result;
}

//**********************************************************************
//*							 5. MPI_File_read_shared
//**********************************************************************
int MPI_File_read_shared(MPI_File fh, void *buf, int count, MPI_Datatype datatype, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	tmio::MPIIOCallGuard mpi_io_call_guard;
	WB_FLUSH(fh);
	MPI_Offset offset = 0;
#ifdef TOTAL_OFFSET
	MPI_File_get_position_shared(fh, &offset);
#endif
	mpi_iotrace.Read_Sync_Start(count, datatype, offset);
	int result = PMPI_File_read_shared(fh, buf, count, datatype, status);
	mpi_iotrace.Read_Sync_End();
	return result;
}

//! ----------------------- Wait and Test ------------------------------

//**********************************************************************
//*							 1. MPI_Wait
//**********************************************************************
int MPI_Wait(MPI_Request *request, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__);
	CKPT_WAIT_BEGIN();
#ifdef PREFETCH
	int result = prefetcher.fetch_read_async_wait(request, status);
#else
	mpi_iotrace.Write_Async_Required(request);
	mpi_iotrace.Read_Async_Required(request);
	int result = PMPI_Wait(request, status);
	mpi_iotrace.Write_Async_End(request);
	mpi_iotrace.Read_Async_End(request);
#endif
#if BW_LIMIT_GRANULARITY == 1
	mpi_iotrace.apply_bw_limit();
#elif defined CUSTOM_MPI
	mpi_iotrace.set_custom_throughput();
#endif 
	CKPT_WAIT_END(request, 1, true, nullptr);
	WB_PROGRESS();
	return result;
}

//**********************************************************************
//*							 2. MPI_Waitall
//**********************************************************************
int MPI_Waitall(int count, MPI_Request requests[], MPI_Status statuses[])
{
	Function_Debug(__PRETTY_FUNCTION__);
	CKPT_WAIT_BEGIN();
#ifdef PREFETCH
	int result = prefetcher.fetch_read_async_wait_all(count, requests, statuses);
#else
	for (int i = 0; i < count; i++)
	{
		mpi_iotrace.Write_Async_Required(requests + i);
		mpi_iotrace.Read_Async_Required(requests + i);
	}

	int result = PMPI_Waitall(count, requests, statuses);

	for (int i = 0; i < count; i++)
	{
		mpi_iotrace.Write_Async_End(requests + i);
		mpi_iotrace.Read_Async_End(requests + i);
	}
#endif
	#if BW_LIMIT_GRANULARITY == 1
		mpi_iotrace.apply_bw_limit();
	#elif defined CUSTOM_MPI
		mpi_iotrace.set_custom_throughput();
	#endif 
	CKPT_WAIT_END(requests, count, true, nullptr);
	WB_PROGRESS();
	return result;
}

//**********************************************************************
//*							 3. MPI_Test
//**********************************************************************
int MPI_Test(MPI_Request *request, int *flag, MPI_Status *status)
{
	Function_Debug(__PRETTY_FUNCTION__, *flag);
	
#ifdef PREFETCH
	int result = prefetcher.fetch_read_async_test(request, status, flag);
#else
	int result = PMPI_Test(request, flag, status);

#if TEST == 1
	mpi_iotrace.Write_Async_End(request, *flag);
	mpi_iotrace.Read_Async_End(request, *flag);
#endif
#endif
	CKPT_WAIT_END(request, 1, false, flag);
	WB_PROGRESS();
	return result;
}

//**********************************************************************
//*							 4. MPI_Testall
//**********************************************************************
int MPI_Testall(int count, MPI_Request *requests, int *flag, MPI_Status *statuses)
{
	Function_Debug(__PRETTY_FUNCTION__);
#ifdef PREFETCH
	int result = prefetcher.fetch_read_async_test_all(count, requests, statuses, flag);
#else
	int result = PMPI_Testall(count, requests, flag, statuses);

#if TEST == 1
	for (int i = 0; i < count; i++)
	{
		mpi_iotrace.Write_Async_End(requests + i, *flag);
		mpi_iotrace.Read_Async_End(requests + i, *flag);
	}
#endif
#endif
	CKPT_WAIT_END(requests, count, false, flag);
	WB_PROGRESS();
	return result;
}

//! ----------------------- Write-behind consistency points ------------------------------
#ifdef WRITE_BEHIND
int MPI_File_sync(MPI_File fh)
{
	tmio::wb::flush(fh);
	return PMPI_File_sync(fh);
}

int MPI_File_set_view(MPI_File fh, MPI_Offset disp, MPI_Datatype etype, MPI_Datatype filetype, const char *datarep, MPI_Info info)
{
	tmio::wb::view_changed(fh);
	int rc = PMPI_File_set_view(fh, disp, etype, filetype, datarep, info);
	if (rc == MPI_SUCCESS)
		tmio::wb::view_set(fh, filetype);
	return rc;
}

int MPI_File_set_size(MPI_File fh, MPI_Offset size)
{
	tmio::wb::flush(fh);
	return PMPI_File_set_size(fh, size);
}

int MPI_File_preallocate(MPI_File fh, MPI_Offset size)
{
	tmio::wb::flush(fh);
	return PMPI_File_preallocate(fh, size);
}

int MPI_File_get_size(MPI_File fh, MPI_Offset *size)
{
	tmio::wb::flush(fh);
	return PMPI_File_get_size(fh, size);
}

int MPI_File_delete(const char *filename, MPI_Info info)
{
	tmio::wb::flush_all();
	return PMPI_File_delete(filename, info);
}
#endif // WRITE_BEHIND

#endif // ENABLE_MPI_TRACE