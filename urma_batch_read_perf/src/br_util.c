// SPDX-License-Identifier: MIT
/*
 * br_util.c - urma-independent helpers (see br_util.h).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "br_util.h"

#include <fcntl.h>
#include <pthread.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#ifndef MAP_HUGE_SHIFT
#define MAP_HUGE_SHIFT 26
#endif
#define BR_MAP_HUGE(shift) ((shift) << MAP_HUGE_SHIFT)

#ifndef MPOL_BIND
#define MPOL_BIND 2
#endif
#ifndef MPOL_INTERLEAVE
#define MPOL_INTERLEAVE 3
#endif

/* ------------------------------------------------------------------ */
/* logging                                                            */
/* ------------------------------------------------------------------ */
int g_br_log_level = BR_LOG_INFO;
static pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;

void br_log(int level, const char *fmt, ...)
{
    static const char *const names[] = { "DEBUG", "INFO ", "WARN ", "ERROR" };
    struct timespec ts;
    struct tm tm;
    char buf[1024];
    va_list ap;
    int len;
    int idx = level;

    if (level < g_br_log_level) {
        return;
    }
    if (idx < 0 || idx > BR_LOG_ERR) {
        idx = BR_LOG_ERR;
    }
    clock_gettime(CLOCK_REALTIME, &ts);
    localtime_r(&ts.tv_sec, &tm);
    va_start(ap, fmt);
    len = vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    if (len < 0) {
        return;
    }
    if (len > (int)sizeof(buf) - 1) {
        len = (int)sizeof(buf) - 1;
    }
    pthread_mutex_lock(&g_log_lock);
    (void)fprintf(stderr, "[%02d:%02d:%02d.%03ld][%s] %.*s\n", tm.tm_hour, tm.tm_min, tm.tm_sec,
                  ts.tv_nsec / 1000000, names[idx], len, buf);
    (void)fflush(stderr);
    pthread_mutex_unlock(&g_log_lock);
}

/* ------------------------------------------------------------------ */
/* random seed + deterministic value generator                        */
/* ------------------------------------------------------------------ */
uint64_t br_random_seed(void)
{
    uint64_t seed = 0;
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    bool ok = false;

    if (fd >= 0) {
        ok = read(fd, &seed, sizeof(seed)) == (ssize_t)sizeof(seed);
        (void)close(fd);
    }
    if (!ok || seed == 0) {
        seed = br_now_ns() ^ ((uint64_t)getpid() << 32);
    }
    return seed;
}

static void br_mock_on_hello_default(uint64_t seed, uint32_t value_size)
{
    (void)seed;
    (void)value_size;
}
/* weak alias: tools/mock_urma.c provides a strong definition that overrides it */
void br_mock_on_hello(uint64_t seed, uint32_t value_size)
    __attribute__((weak, alias("br_mock_on_hello_default")));

static inline void br_value_rng(br_rng_t *r, uint64_t seed, uint64_t vidx)
{
    uint64_t x = seed ^ (vidx * 0x9E3779B97F4A7C15ull);
    int i;

    (void)br_splitmix64(&x);
    for (i = 0; i < 4; i++) {
        r->s[i] = br_splitmix64(&x);
    }
}

void br_value_fill(void *dst, uint32_t value_size, uint64_t seed, uint64_t vidx)
{
    br_rng_t r;
    uint64_t *w = (uint64_t *)dst;
    uint32_t nwords = value_size / sizeof(uint64_t);
    uint32_t tail = value_size % sizeof(uint64_t);
    uint32_t i;

    br_value_rng(&r, seed, vidx);
    for (i = 0; i < nwords; i++) {
        w[i] = br_rng_next(&r);
    }
    if (tail != 0) {
        uint64_t last = br_rng_next(&r);
        (void)memcpy((uint8_t *)dst + (size_t)nwords * sizeof(uint64_t), &last, tail);
    }
}

int br_value_check(const void *buf, uint32_t value_size, uint64_t seed, uint64_t vidx, void *tmp)
{
    br_value_fill(tmp, value_size, seed, vidx);
    return memcmp(buf, tmp, value_size) == 0 ? 0 : -1;
}

/* ------------------------------------------------------------------ */
/* latency sampling buffer                                            */
/* ------------------------------------------------------------------ */
int br_latbuf_init(br_latbuf_t *b, uint32_t cap)
{
    (void)memset(b, 0, sizeof(*b));
    if (cap == 0) {
        cap = 1;
    }
    b->v = (uint64_t *)malloc((size_t)cap * sizeof(uint64_t));
    if (b->v == NULL) {
        return -1;
    }
    b->cap = cap;
    b->stride = 1;
    b->min = UINT64_MAX;
    return 0;
}

void br_latbuf_add(br_latbuf_t *b, uint64_t lat_ns)
{
    b->total++;
    b->sum += lat_ns;
    if (lat_ns < b->min) {
        b->min = lat_ns;
    }
    if (lat_ns > b->max) {
        b->max = lat_ns;
    }
    if ((b->seq++) % b->stride != 0) {
        return;
    }
    if (b->count >= b->cap) {
        /* full: keep every 2nd retained sample and halve the sampling rate */
        uint32_t half = b->count / 2;
        uint32_t i;
        for (i = 0; i < half; i++) {
            b->v[i] = b->v[2 * i];
        }
        b->count = half;
        b->stride *= 2;
        b->compactions++;
    }
    b->v[b->count++] = lat_ns;
}

void br_latbuf_free(br_latbuf_t *b)
{
    free(b->v);
    b->v = NULL;
}

static int cmp_u64(const void *a, const void *b)
{
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

/* nearest-rank percentile of an ascending array: value at index ceil(p/100*N)-1 */
static uint64_t br_percentile_sorted(const uint64_t *v, size_t n, double pct)
{
    double rank = pct / 100.0 * (double)n;
    size_t idx = (size_t)rank;

    if ((double)idx < rank) {
        idx++; /* ceil */
    }
    if (idx == 0) {
        idx = 1;
    }
    idx -= 1;
    if (idx >= n) {
        idx = n - 1;
    }
    return v[idx];
}

uint64_t br_percentile_ns(uint64_t *v, size_t n, double pct)
{
    if (n == 0) {
        return 0;
    }
    qsort(v, n, sizeof(uint64_t), cmp_u64);
    return br_percentile_sorted(v, n, pct);
}

int br_latbuf_summary(const br_latbuf_t *bufs, int nbufs, br_lat_stat_t *st)
{
    uint64_t *all;
    uint64_t retained = 0;
    unsigned __int128 sum = 0;
    int i;

    (void)memset(st, 0, sizeof(*st));
    st->min_ns = UINT64_MAX;
    for (i = 0; i < nbufs; i++) {
        retained += bufs[i].count;
        sum += bufs[i].sum;
        st->n += bufs[i].total;
        st->compactions += bufs[i].compactions;
        if (bufs[i].min < st->min_ns) {
            st->min_ns = bufs[i].min;
        }
        if (bufs[i].max > st->max_ns) {
            st->max_ns = bufs[i].max;
        }
    }
    st->retained = retained;
    if (st->n == 0) {
        st->min_ns = 0;
        return 0;
    }
    st->avg_ns = (double)sum / (double)st->n;

    all = (uint64_t *)malloc((size_t)retained * sizeof(uint64_t));
    if (all == NULL) {
        return -1;
    }
    {
        uint64_t off = 0;
        for (i = 0; i < nbufs; i++) {
            if (bufs[i].count != 0) {
                (void)memcpy(all + off, bufs[i].v, (size_t)bufs[i].count * sizeof(uint64_t));
                off += bufs[i].count;
            }
        }
    }
    qsort(all, (size_t)retained, sizeof(uint64_t), cmp_u64);
    st->p50_ns = (double)br_percentile_sorted(all, retained, 50.0);
    st->p90_ns = (double)br_percentile_sorted(all, retained, 90.0);
    st->p95_ns = (double)br_percentile_sorted(all, retained, 95.0);
    st->p99_ns = (double)br_percentile_sorted(all, retained, 99.0);
    st->p999_ns = (double)br_percentile_sorted(all, retained, 99.9);
    free(all);
    return 0;
}

/* ------------------------------------------------------------------ */
/* parsing                                                            */
/* ------------------------------------------------------------------ */
int br_parse_cpulist(const char *s, int *out, int max)
{
    int n = 0;
    const char *p = s;

    while (*p != '\0') {
        char *end = NULL;
        long a = strtol(p, &end, 10);
        long b = a;
        long c;

        if (end == p) {
            return -1;
        }
        p = end;
        if (*p == '-') {
            p++;
            b = strtol(p, &end, 10);
            if (end == p) {
                return -1;
            }
            p = end;
        }
        if (a < 0 || b < a || b > 1000000) {
            return -1;
        }
        for (c = a; c <= b; c++) {
            if (n >= max) {
                return -1;
            }
            out[n++] = (int)c;
        }
        if (*p == ',') {
            p++;
        } else if (*p == '\0') {
            break;
        } else {
            return -1;
        }
    }
    return n;
}

int br_parse_size(const char *s, uint64_t *out)
{
    char *end = NULL;
    unsigned long long v;
    uint64_t mult = 1;

    if (s == NULL || *s == '\0') {
        return -1;
    }
    v = strtoull(s, &end, 0);
    if (end == s) {
        return -1;
    }
    if (*end == 'k' || *end == 'K') {
        mult = BR_KB;
        end++;
    } else if (*end == 'm' || *end == 'M') {
        mult = BR_MB;
        end++;
    } else if (*end == 'g' || *end == 'G') {
        mult = BR_GB;
        end++;
    }
    if (*end == 'b' || *end == 'B') {
        end++;
    }
    if (*end != '\0' || v == 0 || v > UINT64_MAX / mult) {
        return -1;
    }
    *out = (uint64_t)v * mult;
    return 0;
}

const char *br_huge_mode_name(int mode)
{
    switch (mode) {
    case BR_HUGE_NONE:
        return "none";
    case BR_HUGE_THP:
        return "thp";
    case BR_HUGE_2M:
        return "2m";
    case BR_HUGE_1G:
        return "1g";
    default:
        return "?";
    }
}

int br_parse_huge_mode(const char *s)
{
    if (s == NULL) {
        return -1;
    }
    if (strcmp(s, "none") == 0) {
        return BR_HUGE_NONE;
    }
    if (strcmp(s, "thp") == 0) {
        return BR_HUGE_THP;
    }
    if (strcmp(s, "2m") == 0) {
        return BR_HUGE_2M;
    }
    if (strcmp(s, "1g") == 0) {
        return BR_HUGE_1G;
    }
    return -1;
}

/* ------------------------------------------------------------------ */
/* tcp                                                                */
/* ------------------------------------------------------------------ */
static void br_tcp_nodelay(int fd)
{
    int on = 1;
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on));
}

int br_tcp_listen(uint16_t port)
{
    struct sockaddr_in addr;
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    int on = 1;

    if (fd < 0) {
        return -1;
    }
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
    (void)memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);
    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(fd, 8) != 0) {
        (void)close(fd);
        return -1;
    }
    br_tcp_nodelay(fd);
    return fd;
}

int br_tcp_connect(const char *ipv4, uint16_t port)
{
    struct sockaddr_in addr;
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);

    if (fd < 0) {
        return -1;
    }
    (void)memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ipv4, &addr.sin_addr) != 1 || connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        (void)close(fd);
        return -1;
    }
    br_tcp_nodelay(fd);
    return fd;
}

int br_tcp_send_all(int fd, const void *buf, size_t len)
{
    const uint8_t *p = (const uint8_t *)buf;

    while (len > 0) {
        ssize_t n = send(fd, p, len, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

int br_tcp_recv_all(int fd, void *buf, size_t len)
{
    uint8_t *p = (uint8_t *)buf;

    while (len > 0) {
        ssize_t n = recv(fd, p, len, 0);
        if (n == 0) {
            errno = ECONNRESET;
            return -1;
        }
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* memory / proc                                                      */
/* ------------------------------------------------------------------ */
void *br_alloc_aligned(size_t size, size_t align, int huge_mode)
{
    int flags = MAP_PRIVATE | MAP_ANONYMOUS;
    size_t map_len = size;
    uintptr_t base;
    uintptr_t start;
    uintptr_t end;
    void *p;

    if (align == 0) {
        align = (size_t)BR_PAGE;
    }
    switch (huge_mode) {
    case BR_HUGE_2M:
        flags |= MAP_HUGETLB | BR_MAP_HUGE(21);
        break;
    case BR_HUGE_1G:
        flags |= MAP_HUGETLB | BR_MAP_HUGE(30);
        break; /* mapping is 1GB aligned by the kernel */
    default:
        break;
    }
    if (huge_mode != BR_HUGE_1G && align > BR_PAGE) {
        map_len = size + align;
    }
    p = mmap(NULL, map_len, PROT_READ | PROT_WRITE, flags, -1, 0);
    if (p == MAP_FAILED) {
        return NULL;
    }
    start = (uintptr_t)p;
    base = (start + align - 1) & ~(align - 1);
    if (base > start && munmap((void *)start, base - start) != 0) {
        (void)munmap((void *)start, map_len);
        return NULL;
    }
    end = base + size;
    if (end < start + map_len && munmap((void *)end, start + map_len - end) != 0) {
        (void)munmap((void *)base, size);
        return NULL;
    }
    if (huge_mode == BR_HUGE_NONE || huge_mode == BR_HUGE_THP) {
        (void)madvise((void *)base, size, huge_mode == BR_HUGE_THP ? MADV_HUGEPAGE : MADV_NOHUGEPAGE);
    }
    return (void *)base;
}

void br_free_aligned(void *p, size_t size)
{
    if (p != NULL) {
        (void)munmap(p, size);
    }
}

int br_proc_kb(const char *file, const char *key, uint64_t *kb)
{
    FILE *fp = fopen(file, "r");
    char line[512];
    size_t klen = strlen(key);
    int found = 0;

    if (fp == NULL) {
        return -1;
    }
    while (fgets(line, sizeof(line), fp) != NULL) {
        if (strncmp(line, key, klen) == 0) {
            const char *p = line + klen;
            while (*p == ' ' || *p == '\t') {
                p++;
            }
            *kb = strtoull(p, NULL, 10);
            found = 1;
            break;
        }
    }
    (void)fclose(fp);
    return found ? 0 : -1;
}

int br_numa_apply(const char *policy)
{
#ifdef __linux__
    unsigned long mask[16]; /* up to 1024 nodes */
    unsigned long maxnode = sizeof(mask) * 8;
    int mode;

    if (policy == NULL || strcmp(policy, "default") == 0 || strcmp(policy, "none") == 0) {
        return 0;
    }
    (void)memset(mask, 0, sizeof(mask));
    if (strncmp(policy, "node:", 5) == 0) {
        char *end = NULL;
        long node = strtol(policy + 5, &end, 10);
        if (end == policy + 5 || *end != '\0' || node < 0 || node >= (long)maxnode) {
            return -1;
        }
        mode = MPOL_BIND;
        mask[node / (sizeof(unsigned long) * 8)] |= 1ul << (node % (sizeof(unsigned long) * 8));
    } else if (strcmp(policy, "interleave") == 0) {
        FILE *fp = fopen("/sys/devices/system/node/possible", "r");
        char line[128];
        long a = 0;
        long b = 0;
        long n;

        mode = MPOL_INTERLEAVE;
        if (fp != NULL) {
            if (fgets(line, sizeof(line), fp) == NULL || sscanf(line, "%ld-%ld", &a, &b) < 1) {
                b = a;
            }
            (void)fclose(fp);
        }
        if (b >= (long)maxnode) {
            b = (long)maxnode - 1;
        }
        for (n = a; n <= b; n++) {
            mask[n / (sizeof(unsigned long) * 8)] |= 1ul << (n % (sizeof(unsigned long) * 8));
        }
    } else {
        return -1;
    }
    if (syscall(SYS_set_mempolicy, mode, mask, maxnode, 0) != 0) {
        return -1;
    }
    return 0;
#else
    (void)policy;
    return -1;
#endif
}

/* ------------------------------------------------------------------ */
/* NUMA topology / affinity / per-thread memory policy                */
/* ------------------------------------------------------------------ */
#ifndef MPOL_DEFAULT
#define MPOL_DEFAULT 0
#endif
#ifndef SYS_move_pages
#define SYS_move_pages 279 /* x86_64; other archs define it in <sys/syscall.h> */
#endif

#define BR_TOPO_MAX_CPUS 4096

static pthread_once_t g_topo_once = PTHREAD_ONCE_INIT;
static int g_topo_nodes[BR_MAX_NUMA_NODES];
static int g_topo_nnodes;
static int g_topo_cpu2node[BR_TOPO_MAX_CPUS];

/* read "<a>[-<b>][, ...]" from a sysfs file; returns the entry count, -1 on error */
static int br_sysfs_list(const char *path, int *out, int max)
{
    FILE *fp = fopen(path, "r");
    char line[1024];
    int n;

    if (fp == NULL) {
        return -1;
    }
    if (fgets(line, sizeof(line), fp) == NULL) {
        (void)fclose(fp);
        return -1;
    }
    (void)fclose(fp);
    line[strcspn(line, "\r\n")] = '\0';
    n = br_parse_cpulist(line, out, max);
    return n;
}

static void br_topo_init(void)
{
    int raw[BR_MAX_NUMA_NODES];
    int cpus[BR_TOPO_MAX_CPUS];
    int nraw;
    int i;

    for (i = 0; i < BR_TOPO_MAX_CPUS; i++) {
        g_topo_cpu2node[i] = -1;
    }
    nraw = br_sysfs_list("/sys/devices/system/node/possible", raw, BR_MAX_NUMA_NODES);
    if (nraw <= 0) {
        return; /* no NUMA sysfs: topology unknown */
    }
    for (i = 0; i < nraw; i++) {
        int node = raw[i];
        int ncpu;
        int k;

        if (node < 0 || node >= BR_MAX_NUMA_NODES || g_topo_nnodes >= BR_MAX_NUMA_NODES) {
            continue;
        }
        g_topo_nodes[g_topo_nnodes++] = node; /* kept even when the node has no cpus (memory-less) */
        ncpu = br_numa_node_cpulist(node, cpus, BR_TOPO_MAX_CPUS);
        for (k = 0; k < ncpu; k++) {
            if (cpus[k] >= 0 && cpus[k] < BR_TOPO_MAX_CPUS) {
                g_topo_cpu2node[cpus[k]] = node;
            }
        }
    }
}

int br_numa_node_list(int *nodes, int max)
{
    int n;
    int i;

    (void)pthread_once(&g_topo_once, br_topo_init);
    n = (g_topo_nnodes < max) ? g_topo_nnodes : max;
    for (i = 0; i < n; i++) {
        nodes[i] = g_topo_nodes[i];
    }
    return n;
}

int br_numa_node_cpulist(int node, int *cpus, int max)
{
    char path[128];

    (void)snprintf(path, sizeof(path), "/sys/devices/system/node/node%d/cpulist", node);
    return br_sysfs_list(path, cpus, max);
}

int br_numa_cpu_node(int cpu)
{
    (void)pthread_once(&g_topo_once, br_topo_init);
    if (cpu < 0 || cpu >= BR_TOPO_MAX_CPUS) {
        return -1;
    }
    return g_topo_cpu2node[cpu];
}

int br_thread_set_affinity(const int *cpus, int n)
{
#ifdef __linux__
    cpu_set_t set;
    int i;

    if (cpus == NULL || n <= 0) {
        return -1;
    }
    CPU_ZERO(&set);
    for (i = 0; i < n; i++) {
        if (cpus[i] < 0 || cpus[i] >= CPU_SETSIZE) {
            return -1;
        }
        CPU_SET(cpus[i], &set);
    }
    return sched_setaffinity(0, sizeof(set), &set);
#else
    (void)cpus;
    (void)n;
    return -1;
#endif
}

int br_mempolicy_set(const int *nodes, int n)
{
#ifdef __linux__
    unsigned long mask[16]; /* up to 1024 nodes */
    unsigned long maxnode = sizeof(mask) * 8;
    int mode = MPOL_DEFAULT;
    int i;

    (void)memset(mask, 0, sizeof(mask));
    if (n < 0 || n > (int)maxnode) {
        return -1;
    }
    if (n == 1) {
        mode = MPOL_BIND;
    } else if (n > 1) {
        mode = MPOL_INTERLEAVE;
    }
    for (i = 0; i < n; i++) {
        if (nodes[i] < 0 || nodes[i] >= (int)maxnode) {
            return -1;
        }
        mask[nodes[i] / (sizeof(unsigned long) * 8)] |= 1ul << (nodes[i] % (sizeof(unsigned long) * 8));
    }
    if (syscall(SYS_set_mempolicy, mode, (n > 0) ? mask : NULL, (n > 0) ? maxnode : 0, 0) != 0) {
        return -1;
    }
    return 0;
#else
    (void)nodes;
    (void)n;
    return -1;
#endif
}

int br_numa_cpus_to_nodes(const int *cpus, int n, int *nodes, int max)
{
    int count = 0;
    int i;
    int k;

    for (i = 0; i < n; i++) {
        int node = br_numa_cpu_node(cpus[i]);
        if (node < 0) {
            continue;
        }
        for (k = 0; k < count; k++) {
            if (nodes[k] == node) {
                break;
            }
        }
        if (k == count) {
            if (count >= max) {
                return count;
            }
            nodes[count++] = node;
        }
    }
    return count;
}

int br_numa_page_distribution(const void *base, uint64_t len, uint64_t stride, uint64_t *per_node, int max_nodes)
{
#ifdef __linux__
    enum { BATCH = 512 };
    const uint8_t *p = (const uint8_t *)base;
    void *pages[BATCH];
    int status[BATCH];
    uint64_t counts[BR_MAX_NUMA_NODES];
    uint64_t off;
    int nnodes;
    int i;

    if (base == NULL || len == 0 || stride == 0 || max_nodes <= 0) {
        return -1;
    }
    nnodes = (max_nodes < BR_MAX_NUMA_NODES) ? max_nodes : BR_MAX_NUMA_NODES;
    (void)memset(counts, 0, sizeof(counts[0]) * (size_t)nnodes);
    for (off = 0; off < len;) {
        uint64_t next = off; /* offset of the first sample of the next batch */
        int n = 0;
        int rc;

        /* one sample per `stride` bytes: the start of the page holding each sample offset */
        while (next < len && n < BATCH) {
            pages[n++] = (void *)(p + (next & ~(uint64_t)(BR_PAGE - 1)));
            next += stride;
        }
        rc = (int)syscall(SYS_move_pages, 0, n, pages, NULL, status, 0);
        if (rc != 0) {
            return -1;
        }
        for (i = 0; i < n; i++) {
            if (status[i] >= 0 && status[i] < nnodes) {
                counts[status[i]]++;
            }
        }
        off = next;
    }
    (void)memset(per_node, 0, sizeof(per_node[0]) * (size_t)nnodes);
    nnodes = 0;
    for (i = 0; i < BR_MAX_NUMA_NODES && i < max_nodes; i++) {
        if (counts[i] != 0) {
            per_node[i] = counts[i] * stride;
            nnodes = i + 1;
        }
    }
    return nnodes;
#else
    (void)base;
    (void)len;
    (void)stride;
    (void)per_node;
    (void)max_nodes;
    return -1;
#endif
}
