// Edge cases of the paced (chunked) io_uring POSIX AIO path. Requires
// building with -DBW_LIMIT (see test/posix_aio/run_bw_limit_test.sh).
#include <aio.h>
#include <cassert>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <mpi.h>
#include <unistd.h>
#include <vector>

extern "C" long double EMPI_DESIRED_BW_IWRITE;
extern "C" long double EMPI_DESIRED_BW_IREAD;

static const char *PATH = "tmio_bw_limit_edge_test.dat";

static void wait_one(struct aiocb *cb)
{
    const struct aiocb *list[1] = {cb};
    while (aio_error(cb) == EINPROGRESS)
        aio_suspend(list, 1, nullptr);
}

// Canceling a paced write mid-flight stops it well before its target time.
static void test_cancel_midflight()
{
    const size_t size = 8 * 1024 * 1024;
    std::vector<char> buf(size, 'c');
    int fd = open(PATH, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    struct aiocb cb = {};
    cb.aio_fildes = fd;
    cb.aio_buf = buf.data();
    cb.aio_nbytes = size;

    EMPI_DESIRED_BW_IWRITE = 1.0L * 1024 * 1024; // ~8 s target
    double t0 = MPI_Wtime();
    assert(aio_write(&cb) == 0);
    usleep(300'000);
    int rc = aio_cancel(fd, &cb);
    double dt = MPI_Wtime() - t0;
    printf("cancel mid-flight: aio_cancel=%d (AIO_CANCELED=%d) after %.3f s, aio_error=%d\n",
           rc, AIO_CANCELED, dt, aio_error(&cb));
    assert(rc == AIO_CANCELED);
    assert(aio_error(&cb) == ECANCELED);
    assert(aio_return(&cb) == -1);
    assert(dt < 1.0);
    close(fd);
    printf("test_cancel_paced_midflight: OK\n");
}

// A paced read past EOF returns the short count, like a plain read.
static void test_short_read()
{
    const size_t have = 1'000'000, ask = 3'000'000;
    std::vector<char> w(have, 'r');
    int fd = open(PATH, O_CREAT | O_RDWR | O_TRUNC, 0644);
    assert(pwrite(fd, w.data(), have, 0) == (ssize_t)have);

    std::vector<char> r(ask, 0);
    struct aiocb cb = {};
    cb.aio_fildes = fd;
    cb.aio_buf = r.data();
    cb.aio_nbytes = ask;

    EMPI_DESIRED_BW_IREAD = 8.0L * 1024 * 1024;
    assert(aio_read(&cb) == 0);
    wait_one(&cb);
    ssize_t got = aio_return(&cb);
    printf("short paced read: asked %zu, file has %zu, got %zd\n", ask, have, got);
    assert(got == (ssize_t)have);
    for (size_t i = 0; i < have; ++i)
        assert(r[i] == 'r');
    EMPI_DESIRED_BW_IREAD = 0.0L;
    close(fd);
    printf("test_short_read_paced: OK\n");
}

// lio_listio(LIO_WAIT) over two paced writes: both land, and together they
// stay at the target. EMPI_DESIRED_BW_IWRITE is the rank's aggregate budget
// (as in the bw-limit MPICH, which drains one queue), so 2 x 2 MiB at
// 2 MiB/s takes ~2 s, not ~1 s.
static void test_lio_listio()
{
    const size_t size = 2 * 1024 * 1024;
    std::vector<char> a(size, 'a'), b(size, 'b');
    int fd = open(PATH, O_CREAT | O_RDWR | O_TRUNC, 0644);
    struct aiocb ca = {}, cbb = {};
    ca.aio_fildes = cbb.aio_fildes = fd;
    ca.aio_buf = a.data();
    cbb.aio_buf = b.data();
    ca.aio_nbytes = cbb.aio_nbytes = size;
    ca.aio_offset = 0;
    cbb.aio_offset = size;
    ca.aio_lio_opcode = cbb.aio_lio_opcode = LIO_WRITE;
    struct aiocb *list[2] = {&ca, &cbb};

    EMPI_DESIRED_BW_IWRITE = 2.0L * 1024 * 1024; // ~1 s each
    double t0 = MPI_Wtime();
    assert(lio_listio(LIO_WAIT, list, 2, nullptr) == 0);
    double dt = MPI_Wtime() - t0;
    assert(aio_return(&ca) == (ssize_t)size && aio_return(&cbb) == (ssize_t)size);
    std::vector<char> back(2 * size);
    assert(pread(fd, back.data(), 2 * size, 0) == (ssize_t)(2 * size));
    for (size_t i = 0; i < size; ++i)
        assert(back[i] == 'a' && back[size + i] == 'b');
    printf("lio_listio(LIO_WAIT) of 2 paced writes took %.3f s (aggregate target ~2 s)\n", dt);
    assert(dt > 1.85 && dt < 2.3);
    close(fd);
    printf("test_lio_listio_paced: OK\n");
}

// aio_suspend's timeout bounds the *total* wait even though a paced chain
// keeps producing intermediate completions on the ring.
static void test_suspend_timeout()
{
    const size_t size = 4 * 1024 * 1024;
    std::vector<char> buf(size, 's');
    int fd = open(PATH, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    struct aiocb cb = {};
    cb.aio_fildes = fd;
    cb.aio_buf = buf.data();
    cb.aio_nbytes = size;

    EMPI_DESIRED_BW_IWRITE = 1.0L * 1024 * 1024; // ~4 s target, ~20 chunk CQEs per second
    assert(aio_write(&cb) == 0);
    const struct aiocb *list[1] = {&cb};
    struct timespec to = {0, 300'000'000}; // 300 ms
    double t0 = MPI_Wtime();
    int rc = aio_suspend(list, 1, &to);
    int err = errno;
    double dt = MPI_Wtime() - t0;
    printf("aio_suspend(300 ms) on a 4 s paced write returned %d (errno %d) after %.3f s\n", rc, err, dt);
    assert(rc == -1 && err == EAGAIN);
    assert(dt > 0.25 && dt < 0.45);
    assert(aio_cancel(fd, &cb) == AIO_CANCELED);
    close(fd);
    printf("test_suspend_timeout_paced: OK\n");
}

// A request needing more than the max chunk count gets larger chunks, still
// lands intact, and still meets its target duration.
static void test_large_request()
{
    const size_t size = 256ull * 1024 * 1024; // 256 MiB -> > 256 chunks of 200 kB
    std::vector<char> buf(size);
    for (size_t i = 0; i < size; ++i)
        buf[i] = static_cast<char>(i * 2654435761u >> 24);
    int fd = open(PATH, O_CREAT | O_RDWR | O_TRUNC, 0644);
    struct aiocb cb = {};
    cb.aio_fildes = fd;
    cb.aio_buf = buf.data();
    cb.aio_nbytes = size;

    EMPI_DESIRED_BW_IWRITE = 256.0L * 1024 * 1024; // ~1 s target
    double t0 = MPI_Wtime();
    assert(aio_write(&cb) == 0);
    wait_one(&cb);
    double dt = MPI_Wtime() - t0;
    assert(aio_return(&cb) == (ssize_t)size);
    std::vector<char> back(size);
    assert(pread(fd, back.data(), size, 0) == (ssize_t)size);
    assert(back == buf);
    printf("large paced write: %zu bytes in %.3f s (target 1 s)\n", size, dt);
    assert(dt > 0.9 && dt < 1.5);
    close(fd);
    printf("test_large_request_paced: OK\n");
}

int main(int argc, char **argv)
{
    MPI_Init(&argc, &argv);
    test_cancel_midflight();
    test_short_read();
    test_lio_listio();
    test_suspend_timeout();
    test_large_request();
    EMPI_DESIRED_BW_IWRITE = 0.0L;
    unlink(PATH);
    MPI_Finalize();
    return 0;
}
