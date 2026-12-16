#include <sys/sysmacros.h>
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#define DEV0 "/dev/sbpipe0"
#define DEV1 "/dev/sbpipe1"
#define CAP 4096
#define REC_SIZE 32
#define MAGIC 0xA55A1234U
#define NUM_WRITERS 4
#define NUM_READERS 4
#define MAX_SEQ_PER_WRITER 300000

static void alarm_handler(int sig) {
    (void)sig;
}

static double elapsed_sec(struct timespec a, struct timespec b) {
    return (double)(b.tv_sec - a.tv_sec) + (double)(b.tv_nsec - a.tv_nsec) / 1e9;
}

struct rec32 {
    uint32_t magic;
    uint32_t writer_id;
    uint32_t seq;
    uint32_t payload;
    uint32_t pad[3];
    uint32_t checksum;
};

static uint32_t calc_checksum(const struct rec32 *r) {
    uint32_t sum = r->magic ^ (r->writer_id * 2654435761U) ^ (r->seq * 2246822519U) ^ r->payload;
    for (int i = 0; i < 3; i++)
        sum ^= r->pad[i] + (uint32_t)(i * 101);
    return sum;
}

static void fill_rec(struct rec32 *r, uint32_t wid, uint32_t seq) {
    r->magic = MAGIC;
    r->writer_id = wid;
    r->seq = seq;
    r->payload = (wid << 16) ^ (seq * 1315423911U);
    for (int i = 0; i < 3; i++)
        r->pad[i] = seq ^ (uint32_t)(i * 0x11111111U);
    r->checksum = calc_checksum(r);
}

static int verify_rec(const struct rec32 *r) {
    if (r->magic != MAGIC) return 0;
    if (r->writer_id >= NUM_WRITERS) return 0;
    if (r->seq >= MAX_SEQ_PER_WRITER) return 0;
    if (r->payload != ((r->writer_id << 16) ^ (r->seq * 1315423911U))) return 0;
    for (int i = 0; i < 3; i++) {
        if (r->pad[i] != (r->seq ^ (uint32_t)(i * 0x11111111U)))
            return 0;
    }
    return calc_checksum(r) == r->checksum;
}

struct rw_arg {
    int fd;
    uint32_t id;
    volatile int *stop_flag;
    _Atomic uint64_t produced;
    _Atomic uint64_t consumed;
    _Atomic uint64_t dup_count;
    _Atomic uint64_t bad_count;
};

static _Atomic uint32_t seen_bits[NUM_WRITERS][MAX_SEQ_PER_WRITER / 32];

static int test_and_set_seen(uint32_t wid, uint32_t seq) {
    uint32_t word = seq / 32;
    uint32_t bit = 1U << (seq % 32);
    uint32_t prev = atomic_fetch_or(&seen_bits[wid][word], bit);
    return (prev & bit) ? 1 : 0;
}

static void *writer_thread(void *arg) {
    struct rw_arg *wa = (struct rw_arg *)arg;
    uint32_t seq = 0;
    while (!atomic_load(wa->stop_flag) && seq < MAX_SEQ_PER_WRITER) {
        struct rec32 r;
        fill_rec(&r, wa->id, seq);
        ssize_t n = write(wa->fd, &r, REC_SIZE);
        if (n == REC_SIZE) {
            seq++;
            atomic_fetch_add(&wa->produced, 1);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            atomic_fetch_add(&wa->bad_count, 1);
            break;
        }
    }
    return NULL;
}

static void *reader_thread(void *arg) {
    struct rw_arg *ra = (struct rw_arg *)arg;
    while (1) {
        struct rec32 r;
        ssize_t n = read(ra->fd, &r, REC_SIZE);
        if (n == 0) {
            break;
        } else if (n < 0) {
            if (errno == EINTR) continue;
            atomic_fetch_add(&ra->bad_count, 1);
            break;
        } else if (n != REC_SIZE || !verify_rec(&r)) {
            atomic_fetch_add(&ra->bad_count, 1);
        } else {
            if (test_and_set_seen(r.writer_id, r.seq))
                atomic_fetch_add(&ra->dup_count, 1);
            atomic_fetch_add(&ra->consumed, 1);
        }
    }
    return NULL;
}

static int run_tc01(void) {
    struct stat st0, st1;
    if (stat(DEV0, &st0) != 0 || stat(DEV1, &st1) != 0) return 1;
    if (!S_ISCHR(st0.st_mode) || !S_ISCHR(st1.st_mode)) return 1;
    if (major(st0.st_rdev) != major(st1.st_rdev) || minor(st0.st_rdev) == minor(st1.st_rdev)) return 1;
    return 0;
}

static int run_tc02(void) {
    int fd0 = open(DEV0, O_RDWR);
    int fd1 = open(DEV1, O_RDWR);
    if (fd0 < 0 || fd1 < 0) return 1;
    if (write(fd0, "AAA", 3) != 3 || write(fd1, "BBB", 3) != 3) return 1;
    char b1[4] = {0}, b0[4] = {0};
    if (read(fd1, b1, 3) != 3 || read(fd0, b0, 3) != 3) return 1;
    close(fd0); close(fd1);
    return (strcmp(b1, "BBB") == 0 && strcmp(b0, "AAA") == 0) ? 0 : 1;
}

static int run_tc03(void) {
    int fd = open(DEV0, O_RDWR);
    if (fd < 0) return 1;
    off_t off = lseek(fd, 0, SEEK_SET);
    int err = errno;
    close(fd);
    return (off == -1 && err == ESPIPE) ? 0 : 1;
}

static int run_tc04(void) {
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0) return 1;
    unsigned char a[3000], b[2000], out[5000];
    for (int i = 0; i < 3000; i++) a[i] = (unsigned char)(i & 0xff);
    for (int i = 0; i < 2000; i++) b[i] = (unsigned char)((3000 + i) & 0xff);

    if (write(fd, a, 3000) != 3000) return 1;
    if (read(fd, out, 2000) != 2000) return 1;
    if (write(fd, b, 2000) != 2000) return 1;
    ssize_t total = 2000;
    while (total < 5000) {
        ssize_t rx = read(fd, out + total, (size_t)(5000 - total));
        if (rx <= 0) break;
        total += rx;
    }
    if (total != 5000) return 1;
    for (int i = 0; i < 5000; i++) {
        if (out[i] != (unsigned char)(i & 0xff)) return 1;
    }
    ssize_t re = read(fd, out, 1);
    int err = errno;
    close(fd);
    return (re == -1 && err == EAGAIN) ? 0 : 1;
}

struct wait_arg {
    int fd;
    ssize_t ret;
    int err;
    struct timespec t_start, t_end;
};

static void *reader_wait_fn(void *p) {
    struct wait_arg *wa = (struct wait_arg *)p;
    char buf[16] = {0};
    clock_gettime(CLOCK_MONOTONIC, &wa->t_start);
    wa->ret = read(wa->fd, buf, sizeof(buf));
    wa->err = errno;
    clock_gettime(CLOCK_MONOTONIC, &wa->t_end);
    return NULL;
}

static int run_tc05(void) {
    int wfd = open(DEV0, O_WRONLY);
    int rfd = open(DEV0, O_RDONLY);
    if (wfd < 0 || rfd < 0) return 1;
    pthread_t th;
    struct wait_arg wa = {.fd = rfd};
    pthread_create(&th, NULL, reader_wait_fn, &wa);
    sleep(1);
    if (write(wfd, "12345", 5) != 5) return 1;
    pthread_join(th, NULL);
    close(wfd); close(rfd);
    double dt = elapsed_sec(wa.t_start, wa.t_end);
    return (wa.ret == 5 && dt >= 0.9) ? 0 : 1;
}

static void *eof_reader_fn(void *p) {
    struct wait_arg *wa = (struct wait_arg *)p;
    char buf[8];
    wa->ret = read(wa->fd, buf, sizeof(buf));
    wa->err = errno;
    return NULL;
}

static int run_tc06(void) {
    int rfd1 = open(DEV0, O_RDONLY);
    if (rfd1 < 0) return 1;
    char tmp[8];
    ssize_t a = read(rfd1, tmp, sizeof(tmp));
    close(rfd1);
    if (a != 0) return 1;

    int wfd = open(DEV0, O_WRONLY);
    int rfd2 = open(DEV0, O_RDONLY);
    if (wfd < 0 || rfd2 < 0) return 1;
    pthread_t th;
    struct wait_arg wa = {.fd = rfd2};
    pthread_create(&th, NULL, eof_reader_fn, &wa);
    usleep(200000);
    close(wfd);
    pthread_join(th, NULL);
    close(rfd2);
    return (wa.ret == 0) ? 0 : 1;
}

static int run_tc07(void) {
    int fd = open(DEV0, O_RDWR);
    if (fd < 0) return 1;
    unsigned char buf4000[4000], buf200[200], out[4096];
    memset(buf4000, 'A', sizeof(buf4000));
    memset(buf200, 'B', sizeof(buf200));
    if (write(fd, buf4000, 4000) != 4000) return 1;
    int nb = open(DEV0, O_WRONLY | O_NONBLOCK);
    ssize_t w2 = write(nb, buf200, 200);
    close(nb);
    if (w2 != 96) return 1;
    size_t got = 0;
    while (got < 4096) {
        ssize_t r = read(fd, out + got, 4096 - got);
        if (r <= 0) break;
        got += (size_t)r;
    }
    close(fd);
    if (got != 4096) return 1;
    for (int i = 0; i < 4000; i++) if (out[i] != 'A') return 1;
    for (int i = 4000; i < 4096; i++) if (out[i] != 'B') return 1;
    return 0;
}

static void *writer_wait_fn(void *p) {
    struct wait_arg *wa = (struct wait_arg *)p;
    unsigned char b[100];
    memset(b, 'X', sizeof(b));
    clock_gettime(CLOCK_MONOTONIC, &wa->t_start);
    wa->ret = write(wa->fd, b, sizeof(b));
    wa->err = errno;
    clock_gettime(CLOCK_MONOTONIC, &wa->t_end);
    return NULL;
}

static int run_tc08(void) {
    int rfd = open(DEV0, O_RDONLY | O_NONBLOCK);
    int wfd = open(DEV0, O_WRONLY);
    if (rfd < 0 || wfd < 0) return 1;
    unsigned char fill[CAP];
    memset(fill, 'F', sizeof(fill));
    if (write(wfd, fill, CAP) != CAP) return 1;
    pthread_t th;
    struct wait_arg wa = {.fd = wfd};
    pthread_create(&th, NULL, writer_wait_fn, &wa);
    sleep(1);
    unsigned char drain[100];
    if (read(rfd, drain, 100) != 100) return 1;
    pthread_join(th, NULL);
    close(rfd); close(wfd);
    return (wa.ret == 100 && elapsed_sec(wa.t_start, wa.t_end) >= 0.9) ? 0 : 1;
}

struct tc09_drain_arg {
    int rfd;
    unsigned char *dst;
    size_t want;
    ssize_t got;
};

static void *tc09_drain_fn(void *p) {
    struct tc09_drain_arg *da = (struct tc09_drain_arg *)p;
    size_t off = 0;
    while (off < da->want) {
        ssize_t r = read(da->rfd, da->dst + off, da->want - off);
        if (r <= 0) break;
        off += (size_t)r;
    }
    da->got = (ssize_t)off;
    return NULL;
}

static int run_tc09(void) {
    int rfd = open(DEV0, O_RDONLY);
    int wfd = open(DEV0, O_WRONLY);
    int nbw = open(DEV0, O_WRONLY | O_NONBLOCK);
    if (rfd < 0 || wfd < 0 || nbw < 0) return 1;

    unsigned char p4086[4086];
    memset(p4086, 'Z', sizeof(p4086));
    if (write(wfd, p4086, 4086) != 4086) return 1;

    unsigned char b64[64];
    for (int i = 0; i < 64; i++) b64[i] = (unsigned char)('a' + (i % 26));
    ssize_t wnb = write(nbw, b64, 64);
    int err = errno;
    if (!(wnb == -1 && err == EAGAIN)) return 1;

    unsigned char drained[4086];
    pthread_t th;
    struct tc09_drain_arg da = {.rfd = rfd, .dst = drained, .want = 4086, .got = 0};
    pthread_create(&th, NULL, tc09_drain_fn, &da);
    usleep(200000);
    ssize_t wb = write(wfd, b64, 64);
    pthread_join(th, NULL);
    if (wb != 64 || da.got != 4086) {
        close(rfd); close(wfd); close(nbw);
        return 1;
    }

    unsigned char tail64[64];
    ssize_t r64 = read(rfd, tail64, 64);
    close(rfd); close(wfd); close(nbw);
    if (r64 != 64) return 1;
    for (int i = 0; i < 64; i++) {
        if (tail64[i] != (unsigned char)('a' + (i % 26))) return 1;
    }
    return 0;
}

static int run_tc10(void) {
    int wfd = open(DEV0, O_WRONLY);
    int rnb = open(DEV0, O_RDONLY | O_NONBLOCK);
    if (wfd < 0 || rnb < 0) return 1;
    char c;
    ssize_t r1 = read(rnb, &c, 1);
    int e1 = errno;
    if (!(r1 == -1 && e1 == EAGAIN)) return 1;

    int wnb = open(DEV0, O_WRONLY | O_NONBLOCK);
    unsigned char full[CAP];
    memset(full, 'M', sizeof(full));
    if (write(wfd, full, CAP) != CAP) return 1;
    ssize_t w2 = write(wnb, "1", 1);
    int e2 = errno;
    close(wfd); close(rnb); close(wnb);
    return (w2 == -1 && e2 == EAGAIN) ? 0 : 1;
}

static int run_tc11(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = alarm_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, NULL);

    int wfd = open(DEV0, O_WRONLY);
    int rfd = open(DEV0, O_RDONLY);
    if (wfd < 0 || rfd < 0) return 1;
    char c;
    alarm(1);
    ssize_t r = read(rfd, &c, 1);
    int err = errno;
    printf("TC11 ret=%zd errno=%d (%s)\n", r, err, strerror(err));
    close(wfd); close(rfd);
    return (r == -1 && err == EINTR) ? 0 : 1;
}

static int run_tc12(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = alarm_handler;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGALRM, &sa, NULL);

    int wfd = open(DEV0, O_WRONLY);
    if (wfd < 0) return 1;
    unsigned char full[CAP];
    memset(full, 'K', sizeof(full));
    if (write(wfd, full, CAP) != CAP) return 1;
    alarm(1);
    ssize_t w = write(wfd, "abc", 3);
    int err = errno;
    printf("TC12 ret=%zd errno=%d (%s)\n", w, err, strerror(err));
    close(wfd);
    return (w == -1 && err == EINTR) ? 0 : 1;
}

static int run_tc13(void) {
    int fd = open(DEV0, O_RDWR);
    if (fd < 0) return 1;
    if (write(fd, "ABC", 3) != 3) return 1;
    void *bad = mmap(NULL, 4096, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ssize_t r = read(fd, bad, 3);
    int err = errno;
    munmap(bad, 4096);
    printf("TC13 bad read ret=%zd errno=%d (%s)\n", r, err, strerror(err));
    char ok[4] = {0};
    ssize_t r2 = read(fd, ok, 3);
    close(fd);
    return (r == -1 && err == EFAULT && r2 == 3 && strcmp(ok, "ABC") == 0) ? 0 : 1;
}

static int run_tc14(void) {
    int fd = open(DEV0, O_RDWR | O_NONBLOCK);
    if (fd < 0) return 1;
    void *bad = mmap(NULL, 4096, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    ssize_t w = write(fd, bad, 32);
    int err = errno;
    munmap(bad, 4096);
    printf("TC14 bad write ret=%zd errno=%d (%s)\n", w, err, strerror(err));
    char c;
    ssize_t r = read(fd, &c, 1);
    int rerr = errno;
    close(fd);
    return (w == -1 && err == EFAULT && r == -1 && rerr == EAGAIN) ? 0 : 1;
}

static int run_tc15(void) {
    int wfd = open(DEV0, O_WRONLY);
    int rfd = open(DEV0, O_RDONLY);
    if (wfd < 0 || rfd < 0) return 1;

    struct pollfd pfd = {.fd = rfd, .events = POLLIN | POLLOUT};
    int pr1 = poll(&pfd, 1, 100);
    printf("TC15 step1 empty revents=0x%x\n", pfd.revents);
    if (pr1 < 0 || !(pfd.revents & POLLOUT)) return 1;

    if (write(wfd, "hello", 5) != 5) return 1;
    pfd.revents = 0;
    int pr2 = poll(&pfd, 1, 100);
    printf("TC15 step2 partial revents=0x%x\n", pfd.revents);
    if (pr2 < 0 || !(pfd.revents & POLLIN) || !(pfd.revents & POLLOUT)) return 1;

    unsigned char rest[CAP - 5];
    memset(rest, 'Y', sizeof(rest));
    if (write(wfd, rest, sizeof(rest)) != (ssize_t)sizeof(rest)) return 1;
    pfd.revents = 0;
    int pr3 = poll(&pfd, 1, 100);
    printf("TC15 step3 full revents=0x%x\n", pfd.revents);
    if (pr3 < 0 || !(pfd.revents & POLLIN)) return 1;

    unsigned char drain[CAP];
    size_t g = 0;
    while (g < CAP) {
        ssize_t rx = read(rfd, drain + g, CAP - g);
        if (rx <= 0) break;
        g += (size_t)rx;
    }

    pfd.events = POLLIN;
    pfd.revents = 0;
    int pr4 = poll(&pfd, 1, 200);
    printf("TC15 step4 empty wait revents=0x%x\n", pfd.revents);
    close(wfd); close(rfd);
    return (pr4 >= 0) ? 0 : 1;
}

static int run_tc17(int duration_sec) {
    memset(seen_bits, 0, sizeof(seen_bits));
    int wfds[NUM_WRITERS], rfds[NUM_READERS];
    for (int i = 0; i < NUM_WRITERS; i++) {
        wfds[i] = open(DEV0, O_WRONLY);
        if (wfds[i] < 0) return 1;
    }
    for (int i = 0; i < NUM_READERS; i++) {
        rfds[i] = open(DEV0, O_RDONLY);
        if (rfds[i] < 0) return 1;
    }

    volatile int stop = 0;
    pthread_t wth[NUM_WRITERS], rth[NUM_READERS];
    struct rw_arg warg[NUM_WRITERS], rarg[NUM_READERS];
    memset(warg, 0, sizeof(warg));
    memset(rarg, 0, sizeof(rarg));

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    for (int i = 0; i < NUM_READERS; i++) {
        rarg[i].fd = rfds[i];
        rarg[i].id = (uint32_t)i;
        rarg[i].stop_flag = &stop;
        pthread_create(&rth[i], NULL, reader_thread, &rarg[i]);
    }
    for (int i = 0; i < NUM_WRITERS; i++) {
        warg[i].fd = wfds[i];
        warg[i].id = (uint32_t)i;
        warg[i].stop_flag = &stop;
        pthread_create(&wth[i], NULL, writer_thread, &warg[i]);
    }

    sleep((unsigned int)duration_sec);
    atomic_store(&stop, 1);

    for (int i = 0; i < NUM_WRITERS; i++) {
        pthread_join(wth[i], NULL);
        close(wfds[i]);
    }
    for (int i = 0; i < NUM_READERS; i++) {
        pthread_join(rth[i], NULL);
        close(rfds[i]);
    }
    clock_gettime(CLOCK_MONOTONIC, &t1);

    uint64_t total_prod = 0, total_cons = 0, total_dup = 0, total_bad = 0;
    for (int i = 0; i < NUM_WRITERS; i++) {
        total_prod += atomic_load(&warg[i].produced);
        total_bad += atomic_load(&warg[i].bad_count);
    }
    for (int i = 0; i < NUM_READERS; i++) {
        total_cons += atomic_load(&rarg[i].consumed);
        total_dup += atomic_load(&rarg[i].dup_count);
        total_bad += atomic_load(&rarg[i].bad_count);
    }

    uint64_t missing = 0;
    for (uint32_t w = 0; w < NUM_WRITERS; w++) {
        uint32_t p = (uint32_t)atomic_load(&warg[w].produced);
        for (uint32_t s = 0; s < p; s++) {
            uint32_t word = s / 32;
            uint32_t bit = 1U << (s % 32);
            if (!(atomic_load(&seen_bits[w][word]) & bit))
                missing++;
        }
    }

    double sec = elapsed_sec(t0, t1);
    printf("STRESS writers=%d readers=%d time=%.1fs produced=%llu consumed=%llu missing=%llu dup=%llu bad=%llu\n",
           NUM_WRITERS, NUM_READERS, sec,
           (unsigned long long)total_prod, (unsigned long long)total_cons,
           (unsigned long long)missing, (unsigned long long)total_dup, (unsigned long long)total_bad);

    return (total_prod == total_cons && missing == 0 && total_dup == 0 && total_bad == 0) ? 0 : 1;
}

static void *tc19_reader(void *p) {
    struct wait_arg *wa = (struct wait_arg *)p;
    char buf[16];
    wa->ret = read(wa->fd, buf, sizeof(buf));
    return NULL;
}

static int run_tc19(void) {
    int wfd = open(DEV0, O_WRONLY);
    int rfd = open(DEV0, O_RDONLY);
    if (wfd < 0 || rfd < 0) return 1;
    pthread_t th;
    struct wait_arg wa = {.fd = rfd};
    pthread_create(&th, NULL, tc19_reader, &wa);
    usleep(100000);
    struct pollfd pfd = {.fd = rfd, .events = POLLIN};
    poll(&pfd, 1, 50);
    ssize_t w = write(wfd, "ok", 2);
    pthread_join(th, NULL);
    close(wfd); close(rfd);
    return (w == 2 && wa.ret == 2) ? 0 : 1;
}

int main(int argc, char **argv) {
    if (argc < 2) return 2;
    const char *tc = argv[1];
    if (strcmp(tc, "TC01") == 0) return run_tc01();
    if (strcmp(tc, "TC02") == 0) return run_tc02();
    if (strcmp(tc, "TC03") == 0) return run_tc03();
    if (strcmp(tc, "TC04") == 0) return run_tc04();
    if (strcmp(tc, "TC05") == 0) return run_tc05();
    if (strcmp(tc, "TC06") == 0) return run_tc06();
    if (strcmp(tc, "TC07") == 0) return run_tc07();
    if (strcmp(tc, "TC08") == 0) return run_tc08();
    if (strcmp(tc, "TC09") == 0) return run_tc09();
    if (strcmp(tc, "TC10") == 0) return run_tc10();
    if (strcmp(tc, "TC11") == 0) return run_tc11();
    if (strcmp(tc, "TC12") == 0) return run_tc12();
    if (strcmp(tc, "TC13") == 0) return run_tc13();
    if (strcmp(tc, "TC14") == 0) return run_tc14();
    if (strcmp(tc, "TC15") == 0) return run_tc15();
    if (strcmp(tc, "TC17") == 0) {
        int dur = (argc >= 3) ? atoi(argv[2]) : 60;
        return run_tc17(dur);
    }
    if (strcmp(tc, "TC19") == 0) return run_tc19();
    return 2;
}
