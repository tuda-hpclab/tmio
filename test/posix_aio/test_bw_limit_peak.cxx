// Verifies that TMIO's io_uring-backed POSIX AIO bandwidth limit flattens the
// *instantaneous* transfer rate, not just the request's end-to-end duration.
//
// A limiter that lets the whole request run at full speed and then delays its
// completion (sleep-on-completion) passes test_bw_limit.cxx's duration checks
// but still hits the storage with a full-speed burst. Here the file's size is
// sampled while a paced aio_write is in flight: with real pacing it grows
// roughly linearly over the target duration; with sleep-on-completion it is
// already complete at the first sample.
//
// Requires building with -DBW_LIMIT against the bw-limit MPICH
// (see test/posix_aio/run_bw_limit_test.sh).
#include <aio.h>
#include <cassert>
#include <cstdio>
#include <fcntl.h>
#include <mpi.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

extern "C" long double EMPI_DESIRED_BW_IWRITE;

static const char *PATH = "tmio_bw_limit_peak_test.dat";
static const size_t SIZE = 8 * 1024 * 1024;            // 8 MiB
static const long double BW = 4.0L * 1024 * 1024;     // 4 MiB/s -> ~2 s target

int main(int argc, char **argv)
{
    MPI_Init(&argc, &argv);
    std::vector<char> buf(SIZE, 'x');

    int fd = open(PATH, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    assert(fd >= 0);

    struct aiocb cb = {};
    cb.aio_fildes = fd;
    cb.aio_buf = buf.data();
    cb.aio_nbytes = buf.size();
    cb.aio_offset = 0;

    EMPI_DESIRED_BW_IWRITE = BW;
    double t0 = MPI_Wtime();
    assert(aio_write(&cb) == 0);

    // Sample the on-disk (page-cache) size at 25%, 50% and 75% of the target
    // duration. stat() on the path never touches the AIO request itself.
    const double target = static_cast<double>(SIZE) / static_cast<double>(BW);
    const double fractions[] = {0.25, 0.50, 0.75};
    double max_excess = 0.0;
    for (double f : fractions)
    {
        while (MPI_Wtime() - t0 < f * target)
            usleep(1000);
        struct stat st;
        assert(stat(PATH, &st) == 0);
        double written = static_cast<double>(st.st_size) / static_cast<double>(SIZE);
        printf("t = %.2f s (%.0f%% of target): %.1f%% of bytes written\n",
               MPI_Wtime() - t0, f * 100.0, written * 100.0);
        if (written - f > max_excess)
            max_excess = written - f;
    }

    const struct aiocb *list[1] = {&cb};
    assert(aio_suspend(list, 1, nullptr) == 0);
    assert(aio_error(&cb) == 0);
    assert(aio_return(&cb) == (ssize_t)SIZE);
    double elapsed = MPI_Wtime() - t0;
    printf("paced write of %zu bytes finished after %.3f s (target %.3f s)\n", SIZE, elapsed, target);

    // Allow one chunk's worth of lead (chunks run at full speed, then wait).
    assert(max_excess < 0.20);
    assert(elapsed > 0.9 * target && elapsed < 1.2 * target);

    // Content check: paced writes must land at the right offsets.
    close(fd);
    fd = open(PATH, O_RDONLY);
    std::vector<char> back(SIZE, 0);
    assert(pread(fd, back.data(), SIZE, 0) == (ssize_t)SIZE);
    for (size_t i = 0; i < SIZE; ++i)
        assert(back[i] == 'x');
    close(fd);

    printf("test_bw_limit_flattens_peak: OK\n");
    unlink(PATH);
    MPI_Finalize();
    return 0;
}
