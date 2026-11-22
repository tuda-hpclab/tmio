#include "iotrace.h"
#include <type_traits>

/**
 * @file iotrace.cpp
 * @brief Contains definitions of methods from the \e Iotrace class.
 * @author Ahmad Tarraf
 * @date 05.08.2021
 */

/*
 * awr: async write required
 * awa: async write actual
 * arr: async read required
 * ara: async read actual
 */
template <typename Tag>
IOtraceBase<Tag>::IOtraceBase(void) : p_aw(&aw), p_ar(&ar), p_sw(&sw), p_sr(&sr)
{
    rank = 0;
    processes = 0;
    open = false;

    p_aw = &aw;
    p_ar = &ar;
    p_sw = &sw;
    p_sr = &sr;
}

/**
 * @brief sets the attribute rank to the current MPI rank
 */
template <typename Tag>
void IOtraceBase<Tag>::Init(void)
{

    t_0 = MPI_Wtime();
    t_summary = t_0;
    //? create copy of communicator
    MPI_Comm_dup(MPI_COMM_WORLD, &IO_WORLD);
    MPI_Comm_set_errhandler(IO_WORLD, MPI_ERRORS_RETURN);
    // int r,s;
    // MPI_Comm_rank(IO_WORLD, &r);
    // MPI_Comm_size(IO_WORLD, &s);
    // printf("%sIO RANK: %d \t SIZE: %d%s\n",BLUE,r,s,BLACK);

    //? get rank id an size of ranks
    MPI_Comm_rank(IO_WORLD, &rank);
    MPI_Comm_size(IO_WORLD, &processes);

    //? init tracers for the 4 modes:
    p_aw->Mode(rank, IOdata::TransactionType::Async_Write); // async write
    p_ar->Mode(rank, IOdata::TransactionType::Async_Read);  // async read
    p_sw->Mode(rank, IOdata::TransactionType::Sync_Write);  // sync write
    p_sr->Mode(rank, IOdata::TransactionType::Sync_Read);   // sync read

#if defined BW_LIMIT || defined CUSTOM_MPI
    bw_limit.Init(rank, processes, p_aw, p_ar, p_sw, p_sr);
#endif

    if (rank == 0)
    {
        std::string info = "";
#if defined BW_LIMIT || defined CUSTOM_MPI
        info = bw_limit.Info();
#endif
        printf("\n===========================\n"
               "        TMIO Settings      \n"
               "===========================\n"
               "Test    : %i\n"
               "Calc    : %i\n"
               "Samples : %i\n"
               "Tracing : %s\n"
               "%s\n"
               "%s===========================\n\n",
               TEST, DO_CALC, ALL_SAMPLES, this->kLibName, iohf::Get_File_Format(FILE_FORMAT).c_str(), info.c_str());
    }
#if IOTRACE_VERBOSE >= 1
    printf("%s > rank %i / %i %s> I/O tracer initiated %s\n", caller, rank, processes - 1, BLUE, BLACK);
#endif
}

/**
 * @brief displays a summary of the results to the out stream.
 *  @param finalize: if true, summary is called through MPI_finalize -> remove all unended data
 */
template <typename Tag>
void IOtraceBase<Tag>::Summary(void)
{
    // iohf::Function_Debug(__PRETTY_FUNCTION__);
    double old_delta_t_app = delta_t_app;
    while (!delta_t_app.compare_exchange_weak(old_delta_t_app, old_delta_t_app + (MPI_Wtime() - t_summary)))

    // printf("%s > rank %i > generating I/O summary start %f \n", caller, rank,delta_t_app);
    Time_Info(std::string(this->kLibName) + " > Summary > started at");
#if IOTRACE_VERBOSE >= 1
    // if (rank == 0)
    // printf("%s > rank %i %s> Elapsed time: %e s %s\n", caller, rank, GREEN, MPI_Wtime() - t_0, BLACK);
    printf("%s > rank %i > generating I/O summary \n", caller, rank);
#endif

    // close phases if flie close was skipped
    if (p_sw->phase_active() || p_sr->phase_active())
    {
        p_sw->close_sync_phase();
        p_sr->close_sync_phase();
        if (rank == 0)
            printf("%sWarning: File was not closed. Close file to obtained accurate information for sync I/O operations%s\n ", RED, BLACK);
    }

#if ONLINE == 0 // consider individual requests
    p_aw->Bandwidth_In_Phase_Offline();
    p_ar->Bandwidth_In_Phase_Offline();
    p_sw->Bandwidth_In_Phase_Offline();
    p_sr->Bandwidth_In_Phase_Offline();
#endif
    // number of I/O operations each rank performed ({async write, async read, sync write, sync read})
    n_struct n = {
        (int)p_aw->get_phase_count(),
        (int)p_ar->get_phase_count(),
        (int)p_sw->get_phase_count(),
        (int)p_sr->get_phase_count()};

    // Gather all n from all ranks
    n_struct *all_n = ioanalysis::Gather_N_OP(n, rank, processes, IO_WORLD);

#if IOTRACE_VERBOSE >= 2
    printf("%s > rank %i > generating I/O summary %s>> n.aw %i, n.ar %i, n.sw %i, n.sr %i, %s\n", caller, rank, GREEN, n.aw, n.ar, n.sw, n.sr, BLACK);
#endif
    Time_Info("Offline Calculation done >");

    // find total number of read and write phases over all processes
    n_struct n_phase;
    ioanalysis::Sum_N(all_n, n_phase, rank, processes);

    // Extracts arrays contating number of phases from all_n
    int *all_n_aw = ioanalysis::Get_N_From_ALL_N(p_aw, all_n, rank, processes);
    int *all_n_ar = ioanalysis::Get_N_From_ALL_N(p_ar, all_n, rank, processes);
    int *all_n_sw = ioanalysis::Get_N_From_ALL_N(p_sw, all_n, rank, processes);
    int *all_n_sr = ioanalysis::Get_N_From_ALL_N(p_sr, all_n, rank, processes);

    // get all data
    collect *all_aw = ioanalysis::Gather_Collect(p_aw, all_n_aw, rank, processes, IO_WORLD, finalize);
    collect *all_ar = ioanalysis::Gather_Collect(p_ar, all_n_ar, rank, processes, IO_WORLD, finalize);
    collect *all_sw = ioanalysis::Gather_Collect(p_sw, all_n_sw, rank, processes, IO_WORLD, finalize);
    collect *all_sr = ioanalysis::Gather_Collect(p_sr, all_n_sr, rank, processes, IO_WORLD, finalize);

// Communication test
#if IOTRACE_VERBOSE > 0
    int flag = 0;
    if (rank != 0)
        MPI_Recv(&flag, 1, MPI_INT, rank - 1, 100, IO_WORLD, MPI_STATUS_IGNORE);

    fflush(stdout);

    if (rank < processes - 1)
        MPI_Send(&flag, 1, MPI_INT, rank + 1, 100, IO_WORLD);
#endif
    //-----------------------------------
    Time_Info("Gather collect done >");

    statistics s_aw(all_aw, all_n_aw, rank, processes, true, true);
    statistics s_ar(all_ar, all_n_ar, rank, processes, false, true);
    statistics s_sw(all_sw, all_n_sw, rank, processes, true);
    statistics s_sr(all_sr, all_n_sr, rank, processes, false);
    Time_Info("statistics init done >");

// Gather metrics at thread level (b_ind,t_ind,..)
#if ALL_SAMPLES > 4
    s_aw.Gather_Ind_Bandwidth(rank, processes, p_aw->get_bandwidth_act(), p_aw->get_bandwidth_req(), p_aw->get_t_act_s(), p_aw->get_t_act_e(), p_aw->get_t_req_s(), p_aw->get_t_req_e(), IO_WORLD);
    s_ar.Gather_Ind_Bandwidth(rank, processes, p_ar->get_bandwidth_act(), p_ar->get_bandwidth_req(), p_ar->get_t_act_s(), p_ar->get_t_act_e(), p_ar->get_t_req_s(), p_ar->get_t_req_e(), IO_WORLD);
    s_sw.Gather_Ind_Bandwidth(rank, processes, p_sw->get_bandwidth_act(), p_sw->get_bandwidth_req(), p_sw->get_t_act_s(), p_sw->get_t_act_e(), p_sw->get_t_req_s(), p_sw->get_t_req_e(), IO_WORLD);
    s_sr.Gather_Ind_Bandwidth(rank, processes, p_sr->get_bandwidth_act(), p_sr->get_bandwidth_req(), p_sr->get_t_act_s(), p_sr->get_t_act_e(), p_sr->get_t_req_s(), p_sr->get_t_req_e(), IO_WORLD);
#endif
    Time_Info("Rank_Bandwidth calculation done >");

    // calculate statistics
    if (rank == 0)
    {
#if IOTRACE_VERBOSE >= 1
        printf("%s > rank %i > generating I/O summary %s> calculating statistics \n %s", caller, rank, BLUE, BLACK);
#endif

#if DO_CALC > 0 // Calculate overlapping bandwidth + rank and application metrics
        s_aw.Compute();
        s_ar.Compute();
        s_sw.Compute();
        s_sr.Compute();
#else // compute only rank statistics
        if (finalize && !online_file_generation)
        {
            s_aw.Compute_Rank_Metrics();
            s_ar.Compute_Rank_Metrics();
            s_sw.Compute_Rank_Metrics();
            s_sr.Compute_Rank_Metrics();
        }
#endif
    }
    Time_Info("Statistics compute done >");

    // printf("%s > rank %i > generating I/O summary end  %f \n", caller, rank,MPI_Wtime() - t_0);

    //? Overhead calculation
    //?-------------------------
    //std::cout<< "Rank "<<rank <<  " stucked before overhead\n";
    double *time = Overhead_Calculation();
    //std::cout<< "Rank "<<rank << " stucked after overhead\n";

    //? Print
    //?-------------------------
    if (rank == 0)
    {

        // if (finalize){
#if IOTRACE_VERBOSE >= 1
        printf("%s > rank %i > generating I/O summary %s> printing file %s\n", caller, rank, BLUE, BLACK);
#endif

        double time_rank0[3] = {delta_t_app, delta_t_io_overhead, (MPI_Wtime() - t_summary) - delta_t_app};

        iotime io_time(time, time_rank0, s_sr, s_ar, s_sw, s_aw);
        if (finalize)
        {
            ioprint::Summary(this->kLibName, processes, s_sr, s_ar, s_sw, s_aw, io_time);
            if (online_file_generation == false)
#if FILE_FORMAT >= 1
                ioprint::Binary(this->kLibName, processes, s_sr, s_ar, s_sw, s_aw, io_time);
#else
                ioprint::Json(this->kLibName, processes, s_sr, s_ar, s_sw, s_aw, io_time);
#endif
        }
        else
            online_file_generation = true;

        if (online_file_generation == true)
        {
#if FILE_FORMAT >= 1
            ioprint::Binary(this->kLibName, processes, s_sr, s_ar, s_sw, s_aw, io_time);
#else
            ioprint::Jsonl(this->kLibName, processes, s_sr, s_ar, s_sw, s_aw, io_time);
#endif
        }
        Time_Info("Printing done >");
        s_aw.Clean();
        s_ar.Clean();
        s_sw.Clean();
        s_sr.Clean();
        free(all_n_aw);
        free(all_n_ar);
        free(all_n_sw);
        free(all_n_sr);
        free(all_n);
        free(all_aw);
        free(all_ar);
        free(all_sw);
        free(all_sr);
        free(time);
    }
    if (!finalize)
    {
        t_summary = MPI_Wtime() - t_0;
        delta_t_app = 0;
        delta_t_io_overhead = 0;

        p_sw->Clear_IO();
        p_sr->Clear_IO();
        p_aw->Clear_IO();
        p_ar->Clear_IO();

#if defined BW_LIMIT || defined CUSTOM_MPI
        bw_limit.Reset();
#endif
    }
    // printf("%s > rank %i > generating I/O summary end 2 %f \n", caller, rank,MPI_Wtime() - t_0);
}

//! ------------------------------ Async write tracing -------------------------------
//************************************************************************************
//*                               1. Write_Async_Start
//************************************************************************************

template <typename Tag>
void IOtraceBase<Tag>::Write_Async_Start_Impl(RequestIDType requestID, long long size, long long offset, double start_time, [[maybe_unused]] std::optional<FDType> fd)
{
    Overhead_Start(start_time);
    std::optional<PathID> path = std::nullopt;
#if BW_LIMIT_GRANULARITY > 2
    if(fd) {
        path = file_tracker.get_fd_path(*fd);
        file_tracker.register_request(requestID, *fd);
    }
#endif
    {
        std::lock_guard lock(async_write_vecs_lock);
        // get write timestamp
        async_write_time.push_back(start_time);

        // determnine write size
        async_write_size.push_back(size);

        // phase start if first request. Add phase data and offset
        p_aw->Phase_Start(async_write_requests.empty(), async_write_time.back(), async_write_size.back(), offset, path);

        // save request flag and set request counter (required and actual to one)
        async_write_requests.emplace_back(requestID);
        async_write_queue_req.push_back(1);
        async_write_queue_act.push_back(1);
    }

    // Logging
    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i %s>> started async write @ %.2f s %s\n", caller, rank,
        GREEN, start_time, BLACK);
    IOtraceBase<Tag>::Log<VerbosityLevel::DEBUG_LOG>(
        "%s > rank %i %s>>> has offset %lli %s\n", caller, rank, YELLOW, offset,
        BLACK);
    if constexpr (!std::is_same_v<Tag, MPI_Tag>)
        if (tmio::in_mpi_io_call)
            IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
                "%s > rank %i > invoked_from: MPI-IO call (nested POSIX transaction)\n", caller, rank);
    Overhead_End();
}

//************************************************************************************
//*                               2. Write_Async_End
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Write_Async_End_Impl(RequestIDType request, int write_status)
{
    Overhead_Start(MPI_Wtime() - t_0);

    // actual write ended signilized by flag of MPI_Test or at the end of MPI_Wait. This flag will always be true if the I/O operation ended
    if (write_status == 1)
    {
        long long size_async_write;
        //  first time the status of the actual write is quarried. Solves the problem of several MPI_Test
        if (double t_async_write_start; Check_Request_Write(request, &t_async_write_start, &size_async_write, 2))
        {
        #if BW_LIMIT_GRANULARITY > 2
            file_tracker.unregister_request(request);
        #endif
            // add values to traced data and add phase values if condition is true:
            // Act_Done: if empty request reutrns 1 (act finished after wait) and if all request are done (= 0, act finished before wait) returns true
            // p_aw->Phase_End_Act(size_async_write, t_async_write_start, MPI_Wtime() - t_0,(async_write_requests.empty() || (async_write_queue_act.size() == 1 && async_write_queue_act.back() == 0)));
            p_aw->Phase_End_Act(size_async_write, t_async_write_start, MPI_Wtime() - t_0, Act_Done(0));

            IOtraceBase<Tag>::LogWithAction<VerbosityLevel::DETAILED_LOG>([&]()
                                                                          {
                static long int counter = 1;
                std::shared_lock lock(async_write_vecs_lock);                                                                
                IOtraceBase<Tag>::Log<VerbosityLevel::DETAILED_LOG>(
                    "%s > rank %i %s>> Async ended (act ended). Active async write requests %li/%li %s\n", 
                    caller, rank, GREEN, async_write_requests.size(), counter++, BLACK); });
        }
    }

#if IOTRACE_VERBOSE >= 4
    if (write_status == 0)
        printf("%s > rank %i %s>>>> testing for async write completion %s\n", caller, rank, RED, BLACK);
#endif

    Overhead_End();
}

//************************************************************************************
//*                               3. Write_Async_Required
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Write_Async_Required_Impl(RequestIDType request)
{
    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i %s>> Wait reached (Req waiting) async write @ %.8f s, (Request: %ld)\n", caller, rank,
        GREEN, MPI_Wtime() - t_0, request);
    Overhead_Start(MPI_Wtime() - t_0);

    long long size_async_write;
    if (double t_async_write_start; Check_Request_Write(request, &t_async_write_start, &size_async_write, 1))
    {
        std::optional<PathID> path;
#if BW_LIMIT_GRANULARITY > 2
        path = file_tracker.get_request_path(request);
#endif
        p_aw->Phase_End_Req(size_async_write, t_async_write_start, MPI_Wtime() - t_0, std::move(path));

#if IOTRACE_VERBOSE >= 2
	static long int counter = 1;
	printf("%s > rank %i %s>> Wait reached (Req ended). Active async write requests %li/%li %s\n", caller, rank, GREEN, async_write_requests.size(),counter++, BLACK);
#endif
    }
    Overhead_End();
}

//! ------------------------------ Async read tracing -------------------------------
//************************************************************************************
//*                               1. Read_Async_Start
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Read_Async_Start_Impl(RequestIDType requestID, long long size, long long offset, double start_time, std::optional<FDType> fd)
{
    Overhead_Start(start_time);
    std::optional<PathID> path = std::nullopt;
#if BW_LIMIT_GRANULARITY > 2
    if(fd) {
        path = file_tracker.get_fd_path(*fd);
        file_tracker.register_request(requestID, *fd);
    }
    #endif
    { // scope for async read vecs lock
        std::lock_guard lock(async_read_vecs_lock);

        // get read timestamp
        async_read_time.push_back(start_time);

        // determnine read size
        async_read_size.push_back(size);
        
        p_ar->Phase_Start(async_read_requests.empty(), async_read_time.back(), async_read_size.back(), offset, path);

        // save request flag and set request counter (required and actual to one)
        async_read_requests.emplace_back(requestID);
        async_read_queue_req.push_back(1);
        async_read_queue_act.push_back(1);
    }

    // Logging
    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i %s>> started async read @ %.2f s %s\n", caller, rank,
        GREEN, start_time, BLACK);
    IOtraceBase<Tag>::Log<VerbosityLevel::DEBUG_LOG>(
        "%s > rank %i %s>>> has offset %lli %s\n", caller, rank, YELLOW, offset,
        BLACK);
    if constexpr (!std::is_same_v<Tag, MPI_Tag>)
        if (tmio::in_mpi_io_call)
            IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
                "%s > rank %i > invoked_from: MPI-IO call (nested POSIX transaction)\n", caller, rank);
    Overhead_End();
}

//************************************************************************************
//*                               2. Read_Async_End
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Read_Async_End_Impl(RequestIDType request, int read_status)
{
    // Print the request being waited on
    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i %s>> Wait reached (Act waiting) async read @ %.8f s, (Request: %ld)\n", caller, rank,
        GREEN, MPI_Wtime() - t_0, request);
    Overhead_Start(MPI_Wtime() - t_0);

    // actual read ended signilized by flag of MPI_Test or at the end of MPI_Wait. This flag will always be true if the I/O operation ended
    if (read_status == 1)
    {
        long long size_async_read;
        //  first time the status of the actual read is quarried. Solves the problem of several MPI_Test
        if (double t_async_read_start; Check_Request_Read(request, &t_async_read_start, &size_async_read, 2))
        {
            // add values to traced data and add phase values if condition is true
            // p_ar->Phase_End_Act(size_async_read, t_async_read_start, MPI_Wtime() - t_0, (async_read_requests.empty() || (async_read_queue_act.size() == 1 && async_read_queue_act.back() == 0)));
            // Act_Done: if empty request reutrns 1 (act finished after wait) and if all request are done (= 0, act finished before wait) returns true
            // p_ar->Phase_End_Act(size_async_read, t_async_read_start, MPI_Wtime() - t_0,(async_read_requests.empty() || (async_read_queue_act.size() == 1 && async_read_queue_act.back() == 0)));
            p_ar->Phase_End_Act(size_async_read, t_async_read_start, MPI_Wtime() - t_0, Act_Done(1));
            // std::cout << "Act_Done return" << Act_Done(1) << std::endl;

#if IOTRACE_VERBOSE >= 2
            printf("%s > rank %i %s>> active read async requests %li %s\n", caller, rank, GREEN, async_read_requests.size(), BLACK);
            iohf::Disp(async_read_queue_act, async_read_queue_act.size(), std::string(caller) + " > rank " + std::to_string(rank) + " >> async_read_queue_act ", 1);
#endif
#if IOTRACE_VERBOSE >= 3
            printf("%s > rank %i %s>> read async requests ended at %f %s\n", caller, rank, RED, p_ar->phase_data.back().t_end_act, BLACK);
#endif
        }
    }

    IOtraceBase<Tag>::LogWithCondition<VerbosityLevel::DEBUG_LOG>(read_status == 0,
                                                                  "%s > rank %i %s>>>> testing for async read completion %s\n", caller, rank, RED, BLACK);

    Overhead_End();
}

//************************************************************************************
//*                               3. Read_Async_Required
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Read_Async_Required_Impl(RequestIDType request)
{
    // Print the request being waited on
    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i %s>> Wait reached (Req waiting) async read @ %.8f s, (Request: %ld)\n", caller, rank,
        GREEN, MPI_Wtime() - t_0, request);
    Overhead_Start(MPI_Wtime() - t_0);

    long long size_async_read;
    if (double t_async_read_start; Check_Request_Read(request, &t_async_read_start, &size_async_read, 1))
    {
        // Print an error message if start time is larger than end time
        double req_end_time = MPI_Wtime() - t_0;
        if (req_end_time < t_async_read_start) {
            IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
                "%s > rank %i %s>>>> Warning: Async read required end time %.8f s is smaller than start time %.8f s %s\n", caller, rank, RED, req_end_time, t_async_read_start, BLACK);
            req_end_time = t_async_read_start; // set end time to start time to avoid negative durations
        }

        std::optional<PathID> path;
#if BW_LIMIT_GRANULARITY > 2
        path = file_tracker.get_request_path(request);
#endif
        p_ar->Phase_End_Req(size_async_read, t_async_read_start, MPI_Wtime() - t_0, std::move(path));

        IOtraceBase<Tag>::LogWithAction<VerbosityLevel::DETAILED_LOG>([&]()
                                                                      {
            std::lock_guard lock(async_read_vecs_lock);                                                            
            IOtraceBase<Tag>::Log<VerbosityLevel::DETAILED_LOG>(
                "%s > rank %i %s>> active read async requests %li %s\n", caller, rank, GREEN, async_read_requests.size(), BLACK);});
    
#if IOTRACE_VERBOSE >= 2
	static long int counter = 1;
	printf("%s > rank %i %s>> Wait reached. Active async read requests %li/%li %s\n", caller, rank, GREEN, async_read_requests.size(),counter++, BLACK);
#endif
    }
    Overhead_End();
}

//! ------------------------------ Sync write tracing -------------------------------
//************************************************************************************
//*                               1. Write_Sync_Start
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Write_Sync_Start_Impl(long long size, long long offset, double start_time)
{
    // get write timestamp
    t_sync_write_start = Overhead_Start(start_time);

    // determnine write size
    size_sync_write = size;

#if SYNC_MODE == 1
    p_sw->Phase_Start(p_sw->flag && !(p_sw->phase), t_sync_write_start, size, offset);
#else
    p_sw->Phase_Start(true, t_sync_write_start, size, offset);
#endif

    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i > will write %lli bytes \n", caller, rank, size);
    IOtraceBase<Tag>::Log<VerbosityLevel::DETAILED_LOG>(
        "%s > rank %i %s>> started sync write @ %.2f s %s\n", caller, rank,
        GREEN, t_sync_write_start, BLACK);
    if constexpr (!std::is_same_v<Tag, MPI_Tag>)
        if (tmio::in_mpi_io_call)
            IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
                "%s > rank %i > invoked_from: MPI-IO call (nested POSIX transaction)\n", caller, rank);
    Overhead_End();
}

//************************************************************************************
//*                               2. Write_Sync_End
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Write_Sync_End_Impl(void)
{
    double t_sync_write_end = Overhead_Start(MPI_Wtime() - t_0);

    p_sw->Add_IO_Act(size_sync_write, t_sync_write_start, t_sync_write_end);

#if SYNC_MODE == 0
    p_sw->Phase_End_Sync(t_sync_write_end);
    IOtraceBase<Tag>::Log<VerbosityLevel::DETAILED_LOG>(
        "%s > rank %i %s>> ended   sync write @ %f s %s\n", caller, rank, GREEN, t_sync_write_end, BLACK);
#endif

    Overhead_End();
}

//! ------------------------------ Sync read tracing -------------------------------
//************************************************************************************
//*                               1. Read_Sync_Start
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Read_Sync_Start_Impl(long long size, long long offset, double start_time)
{
    // get read timestamp
    t_sync_read_start = Overhead_Start(start_time);

    // determnine read size
    size_sync_read = size;

#if SYNC_MODE == 1
    p_sr->Phase_Start(p_sr->flag && !(p_sr->phase), start_time, size_sync_read, offset);
#else
    p_sr->Phase_Start(true, start_time, size_sync_read, offset);
#endif

    IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
        "%s > rank %i > will read %lli bytes \n", caller, rank, size);
    IOtraceBase<Tag>::Log<VerbosityLevel::DETAILED_LOG>(
        "%s > rank %i %s>> started sync read @ %.2f s %s\n", caller, rank,
        GREEN, start_time, BLACK);
    IOtraceBase<Tag>::Log<VerbosityLevel::DEBUG_LOG>(
        "%s > rank %i %s>>> has offset %lli %s\n", caller, rank, YELLOW, offset,
        BLACK);
    if constexpr (!std::is_same_v<Tag, MPI_Tag>)
        if (tmio::in_mpi_io_call)
            IOtraceBase<Tag>::Log<VerbosityLevel::BASIC_LOG>(
                "%s > rank %i > invoked_from: MPI-IO call (nested POSIX transaction)\n", caller, rank);

    Overhead_End();
}

//************************************************************************************
//*                               2. Read_Sync_End
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Read_Sync_End_Impl(void)
{
    double t_sync_read_end = Overhead_Start(MPI_Wtime() - t_0);

    p_sr->Add_IO_Act(size_sync_read, t_sync_read_start, t_sync_read_end);

#if SYNC_MODE == 0
    p_sr->Phase_End_Sync(t_sync_read_end);
    IOtraceBase<Tag>::Log<VerbosityLevel::DETAILED_LOG>(
        "%s > rank %i %s>> ended   sync read @ %f s %s\n", caller, rank, GREEN, t_sync_read_end, BLACK);
#endif

    Overhead_End();
}

//! ------------------------------ Open & Close -------------------------------
//************************************************************************************
//*                               1. Open
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Open(const char *path, const FDType fd)
{
    open = 1;

#if BW_LIMIT_GRANULARITY > 2
    // libc opens also happen outside MPI (e.g. hwloc inside MPI_Init, the
    // launcher): MPI_Wtime is only legal between MPI_Init and MPI_Finalize.
    if (int init = 0, fin = 0; MPI_Initialized(&init) == MPI_SUCCESS && init &&
                               MPI_Finalized(&fin) == MPI_SUCCESS && !fin)
    {
        Overhead_Start(MPI_Wtime() - t_0);
        file_tracker.track_file_opened(path, fd);
        Overhead_End();
    }
#endif

#if SYNC_MODE == 1
    p_sw->flag = true;
    p_sr->flag = true;
#endif

#if IOTRACE_VERBOSE >= 2
    printf("%s > rank %i %s>> opened the file %s\n", caller, rank, GREEN, BLACK);
#endif
}

//************************************************************************************
//*                               2. Close
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Close(const FDType fd)
{

    if (open == 1)
    {
        open = 0;

#if BW_LIMIT_GRANULARITY > 2
        if (int init = 0, fin = 0; MPI_Initialized(&init) == MPI_SUCCESS && init &&
                                   MPI_Finalized(&fin) == MPI_SUCCESS && !fin)
        {
            Overhead_Start(MPI_Wtime() - t_0);
            file_tracker.track_file_closed(fd);
            Overhead_End();
        }
#endif

#if SYNC_MODE == 1
        p_sw->close_sync_phase();
        p_sr->close_sync_phase();
#endif
#if IOTRACE_VERBOSE >= 2
        printf("%s > rank %i %s>> closed the file %s\n", caller, rank, GREEN, BLACK);
#endif
    }
}

//! ------------------------------ Queue & Core functions ----------------------------
//************************************************************************************
//*                               1. Check_Request_Write
//************************************************************************************
/**
 * @brief handles async write requests.Checks if the requests (req and act) for the bandwidth and throughput ended.
 * bandwidth requests are saved in the vector \e async_write_queue_req
 * throughput requests are saved in the vector \e async_write_queue_act.
 * The actual and the required I/O are allowed each to quary this status only once.
 * after that false is returned (solves problem with several MPI_Test/Wait)
 * if both I/O (req and actual) finished, the request is deleted.
 * @param request [in] pointer of the current reuqest to check
 * @param start_time [out] start time of the request
 * @param size [out] number of \e bytes transfered in
 * @param mode [in]  1 -> required |  2 -> actual
 * @return \e true for the first time the async I/O operation ended.
 */
template <typename Tag>
bool IOtraceBase<Tag>::
    Check_Request_Write(RequestIDType request, double *start_time, long long *size, int mode)
{
    std::lock_guard lock(async_write_vecs_lock);
    if (!async_write_requests.empty())
    {
        for (unsigned int i = 0; i < async_write_requests.size(); i++)
        {
			// std ::cout << "check says: " <<(iohf::check_request(request, async_write_requests[i])) << std::endl;
            //std ::cout << "Mode " << mode << " Open request: " << async_write_requests.size() << std::endl;
            //if (async_write_requests[i].check_request(request) || (*request == MPI_REQUEST_NULL && async_write_requests.size() == 1))
            if (async_write_requests[i].check_request(request))
            {
                if (mode == 1)
                {
                    if (async_write_queue_req[i] == 0)
                        return false;
                    else
                        --async_write_queue_req[i]; // required queue
                }
                else if (mode == 2)
                {
                    if (async_write_queue_act[i] == 0)
                        return false;
                    else
                        --async_write_queue_act[i]; // actual queue
                }
                *start_time = async_write_time[i];
                *size = async_write_size[i];

                if (async_write_queue_req[i] == 0 && async_write_queue_act[i] == 0) // finished request > delete from queue
                {
                    async_write_time.erase(async_write_time.begin() + i);
                    async_write_size.erase(async_write_size.begin() + i);
                    async_write_requests.erase(async_write_requests.begin() + i);
                    async_write_queue_req.erase(async_write_queue_req.begin() + i);
                    async_write_queue_act.erase(async_write_queue_act.begin() + i);
                }

                return true;
            }
        }
    }
    return false;
}

//************************************************************************************
//*                               2. Check_Request_Read
//************************************************************************************
/**
 * @brief handles async read requests. Checks if the requests (req and act) for the bandwidth and throughput ended.
 * bandwidth requests are saved in the vector \e async_write_queue_req
 * throughput requests are saved in the vector \e async_write_queue_act.
 * The actual and the required I/O are allowed each to quary this status only once.
 * after that false is returned (solves problem with several MPI_Test/Wait)
 * if both I/O (req and actual) finished, the request is deleted.
 * @param request [in] pointer of the current reuqest to check
 * @param start_time [out] start time of the request
 * @param size [out] number of \e bytes transfered in
 * @param mode [in]  1 -> required |  2 -> actual
 * @return \e true for the first time the async I/O operation ended.
 */
template <typename Tag>
bool IOtraceBase<Tag>::Check_Request_Read(RequestIDType request, double *start_time, long long *size, int mode)
{
    std::lock_guard lock(async_read_vecs_lock);

    if (!async_read_requests.empty())
    {
        for (unsigned int i = 0; i < async_read_requests.size(); i++)
        {
            //if (async_read_requests[i].check_request(request) || (*request == MPI_REQUEST_NULL && async_read_requests.size() == 1))
            if (async_read_requests[i].check_request(request))
            {
                if (mode == 1)
                {
                    if (async_read_queue_req[i] == 0)
                        return false;
                    else
                        --async_read_queue_req[i]; // required queue
                }
                if (mode == 2)
                {
                    if (async_read_queue_act[i] == 0)
                        return false;
                    else
                        --async_read_queue_act[i]; // actual queue
                }
                
                *start_time = async_read_time[i];
                *size = async_read_size[i];

                if (async_read_queue_req[i] == 0 && async_read_queue_act[i] == 0) // finished request > delete from queue
                {
                    async_read_time.erase(async_read_time.begin() + i);
                    async_read_size.erase(async_read_size.begin() + i);
                    async_read_requests.erase(async_read_requests.begin() + i);
                    async_read_queue_req.erase(async_read_queue_req.begin() + i);
                    async_read_queue_act.erase(async_read_queue_act.begin() + i);
                }
                return true;
            }
        }
    }
    return false;
}

//************************************************************************************
//*                               3. Act_Done
//************************************************************************************
/**
 * @brief checks if all actual requests write or read (see \e mode) ended.
 * bandwidth requests are saved in the vector \e async_write_queue_req
 * @param mode [in]  1 -> write |  2 -> read
 * @return \e false if requests read/write (see mode) are active. Else true.
 */
template <typename Tag>
bool IOtraceBase<Tag>::Act_Done(int mode)
{
    bool flag = true;

    if (mode == 0)
    { // write
        std::shared_lock lock(async_write_vecs_lock);

        for (unsigned int i = 0; i < async_write_queue_act.size(); i++)
        {
            if (async_write_queue_act[i] != 0)
                flag = false;
        }
    }

    else
    { // read
        std::shared_lock lock(async_read_vecs_lock);
        
        for (unsigned int i = 0; i < async_read_queue_act.size(); i++)
        {
            if (async_read_queue_act[i] != 0)
                flag = false;
        }
    }

    return flag;
}

//************************************************************************************
//*                               4. Get_Relevant_Ranks
//************************************************************************************
/**
 * @brief get ranks that perform I/O
 *
 * @param fh [in] filepointer.
 * @return number of ranks that performed I/O on the file.
 */
template <typename Tag>
int IOtraceBase<Tag>::Get_Relevant_Ranks(MPI_File fh)
{
    MPI_Group tmpGroup;
    int size;
    MPI_File_get_group(fh, &tmpGroup);
    MPI_Group_size(tmpGroup, &size);
    MPI_Group_free(&tmpGroup);
    // std::cout << "Ranks doing I/O: " << size << std::endl;
    return size;
}

//! ------------------------------- Overhead Tracing----------------------------------
//************************************************************************************
//*                               5. Overhead_Start
//************************************************************************************
template <typename Tag>
double IOtraceBase<Tag>::Overhead_Start(double t)
{

#if OVERHEAD == 1
    t_overhead = t;
#endif

    return t;
}

//************************************************************************************
//*                               6. Overhead_End
//************************************************************************************
template <typename Tag>
void IOtraceBase<Tag>::Overhead_End(void)
{

#if OVERHEAD == 1
    double overhead = delta_t_io_overhead;
    while (!delta_t_io_overhead.compare_exchange_weak(overhead, overhead + MPI_Wtime() - t_0 - t_overhead));
#endif
};

//************************************************************************************
//*                               7. Overhead_Calculation
//************************************************************************************
/**
 * @brief calculates the overhead time. iF flag \OVERHEAD is provided, overhead time
 * during the runtime of the application is calculated in addion to the overhead at the end of the application
 * @details the returned vector contains [application_runtime, overhead_runtime, overhead_post_runtimme]
 * @return double*
 */
template <typename Tag>
double *IOtraceBase<Tag>::Overhead_Calculation(void)
{
// iohf::Function_Debug(__PRETTY_FUNCTION__);
#if IOTRACE_VERBOSE >= 1
    printf("%s > rank %i > generating I/O summary %s> calculating overhead \n %s", caller, rank, BLUE, BLACK);
#endif

    double *time_array = NULL;

    int n_time = 2;
#if OVERHEAD == 1
    n_time = 3;
#endif

    double tmp_time[n_time];
    tmp_time[0] = delta_t_app.load(); // application runtime including in-period overhead, not include summary overhead

#if OVERHEAD == 1
    tmp_time[2] = delta_t_io_overhead.load(); // in-period overhead during applicaiton runtime
#endif

    // tmp_time[1] = (MPI_Wtime() - t_0) - delta_t_app; // overhead after application finishes
    tmp_time[1] = (MPI_Wtime() - t_summary) - delta_t_app.load(); // summary overhead after application finishes

    if (rank == 0)
        time_array = (double *)malloc(sizeof(double) * n_time);

    MPI_Reduce(tmp_time, time_array, n_time, MPI_DOUBLE, MPI_SUM, 0, IO_WORLD);

#if IOTRACE_VERBOSE >= 2
#if OVERHEAD == 1
    printf("%s > rank %i > generating I/O summary %s>> values are: [%e %e %e] \n %s", caller, rank, GREEN, tmp_time[0], tmp_time[1], tmp_time[2], BLACK);
    if (rank == 0)
        printf("%s > rank %i > generating I/O summary %s>> Aggregated values are: [%e %e %e] \n %s", caller, rank, GREEN, time_array[0], time_array[1], time_array[2], BLACK);
#else
    printf("%s > rank %i > generating I/O summary %s>> values are: [%e %e] \n %s", caller, rank, GREEN, tmp_time[0], tmp_time[1], BLACK);
    if (rank == 0)
        printf("%s > rank %i > generating I/O summary %s>> Aggregated values are: [%e %e] \n %s", caller, rank, GREEN, time_array[0], time_array[1], BLACK);
#endif
#endif

    return time_array;
}

template <typename Tag>
void IOtraceBase<Tag>::Time_Info(std::string s)
{
#ifdef TIME_VERBOSE
    if (rank == 0)
    {
        // static double t_passed = MPI_Wtime() - t_0;
        static double t_passed = MPI_Wtime() - t_summary;
        printf("%s > rank %i %s> IOtrace > %s time: %.4e s --> passed time %.4f s %s\n", caller, rank, YELLOW, s.c_str(), MPI_Wtime() - t_0, (MPI_Wtime() - t_0) - t_passed, BLACK);
        // t_passed = MPI_Wtime() - t_0;
        t_passed = MPI_Wtime() - t_summary;
    }
#endif
}

//! ------------------------------ Set flags -------------------------------
//************************************************************************************
//*                               3. Set (bool)
//************************************************************************************
/**
 * @brief assigns finalize flag.
 *
 * @param Name of flag
 * @param ture of false
 */
template <typename Tag>
void IOtraceBase<Tag>::Set(std::string flag, bool value)
{

    if (flag == "finalize")
        finalize = value;
    else
        printf("not supported assignment");
}

//! ---------------------- Bw limit with Custom MPI implementaiton -------------------
//************************************************************************************
//*                         apply_file_specific_bw_impl
//************************************************************************************
#if BW_LIMIT_GRANULARITY > 1
template <typename Tag>
void IOtraceBase<Tag>::apply_file_specific_bw_impl(bool write, FDType fd, long long transact_size)
{
    Overhead_Start(MPI_Wtime() - t_0);
    std::optional<PathID> path = std::nullopt;
#if BW_LIMIT_GRANULARITY > 2
    path = file_tracker.get_fd_path(fd);
#endif
    bw_limit.limit_by_file(write, std::move(path), transact_size);
    Overhead_End();
}
#endif

template <typename Tag>
void IOtraceBase<Tag>::apply_checkpoint_limit_impl(long long transaction_size, double duration_sec)
{
    Overhead_Start(MPI_Wtime() - t_0);
#ifdef BW_LIMIT
    bw_limit.limit_checkpoint(transaction_size, duration_sec);
#endif
    Overhead_End();
}

template <typename Tag>
void IOtraceBase<Tag>::apply_prefetch_limit_impl(long long transaction_size, double duration_sec)
{
    Overhead_Start(MPI_Wtime() - t_0);
#ifdef BW_LIMIT
    bw_limit.limit_prefetch(transaction_size, duration_sec);
#endif
    Overhead_End();
}

//! ---------------------- Bw limit with Custom MPI implementaiton -------------------
//************************************************************************************
//*                               apply_bw_limit
//************************************************************************************
#if BW_LIMIT_GRANULARITY == 1
template <typename Tag>
void IOtraceBase<Tag>::apply_bw_limit(void)
{
    Overhead_Start(MPI_Wtime() - t_0);
    bw_limit.limit_async();
    Overhead_End();
}
#endif


//! ##### modify T and duration in case custom MPI version
//************************************************************************************
//*                             apply_mpi_stats
//************************************************************************************
#ifdef CUSTOM_MPI
template <typename Tag>
void IOtraceBase<Tag>::set_custom_throughput(void){
    Overhead_Start(MPI_Wtime() - t_0);
    bw_limit.set_throughput();
    Overhead_End();
}
#endif

#if BW_LIMIT_FREQ == 1
template <typename Tag>
void IOtraceBase<Tag>::set_bw_limit_freq(double frequency) {
    bw_limit.set_io_frequency(frequency);
}

#endif

// Explicit instantiation for MPI_Tag
template class IOtraceBase<MPI_Tag>;

#if ENABLE_LIBC_TRACE == 1
// Explicit instantiation for Libc_Tag
template class IOtraceBase<Libc_Tag>;
#endif // ENABLE_LIBC_TRACE

#if ENABLE_IOURING_TRACE == 1
// Explicit instantiation for IOuring_Tag
template class IOtraceBase<IOuring_Tag>;
#endif // ENABLE_IOURING_TRACE
