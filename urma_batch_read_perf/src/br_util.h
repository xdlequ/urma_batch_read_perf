// SPDX-License-Identifier: MIT
/*
 * br_util.h - shared helpers for the URMA batch-read performance test.
 *
 * This header has NO dependency on urma: PRNG / value generator, latency
 * sampling buffer, wire format, tcp and memory helpers.
 */
#ifndef BR_UTIL_H
#define BR_UTIL_H

#include <errno.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#ifdef __cplusplus
extern "C" {
#endif

#define BR_BATCH 33          /* values per urma batch read == WR chain length */
#define BR_POLL_CR_MAX 16    /* urma_poll_jfc: at most 16 CRs per poll on RDMA devices */
#define BR_TOKEN 0xACFE      /* same token value as urma_sample */
#define BR_PROTO_MAGIC 0x42525244u /* "BRRD" */
#define BR_PROTO_VERSION 1u
#define BR_EID_SIZE 16

#define BR_KB (1024ULL)
#define BR_MB (1024ULL * 1024ULL)
#define BR_GB (1024ULL * 1024ULL * 1024ULL)
#define BR_PAGE (4096ULL)

enum br_huge_mode { BR_HUGE_NONE = 0, BR_HUGE_THP = 1, BR_HUGE_2M = 2, BR_HUGE_1G = 3 };

/* ------------------------------------------------------------------ */
/* logging (stderr)                                                   */
/* ------------------------------------------------------------------ */
enum { BR_LOG_DEBUG = 0, BR_LOG_INFO, BR_LOG_WARN, BR_LOG_ERR };

extern int g_br_log_level;
void br_log(int level, const char *fmt, ...) __attribute__((format(printf, 2, 3)));

#define LOGD(...) do { if (g_br_log_level <= BR_LOG_DEBUG) br_log(BR_LOG_DEBUG, __VA_ARGS__); } while (0)
#define LOGI(...) do { if (g_br_log_level <= BR_LOG_INFO) br_log(BR_LOG_INFO, __VA_ARGS__); } while (0)
#define LOGW(...) do { if (g_br_log_level <= BR_LOG_WARN) br_log(BR_LOG_WARN, __VA_ARGS__); } while (0)
#define LOGE(...) do { if (g_br_log_level <= BR_LOG_ERR) br_log(BR_LOG_ERR, __VA_ARGS__); } while (0)

/* ------------------------------------------------------------------ */
/* time                                                               */
/* ------------------------------------------------------------------ */
static inline uint64_t br_now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static inline int br_sleep_until_ns(uint64_t abs_ns)
{
    struct timespec ts;
    int rc;
    ts.tv_sec = (time_t)(abs_ns / 1000000000ull);
    ts.tv_nsec = (long)(abs_ns % 1000000000ull);
    while ((rc = clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, NULL)) == EINTR) {
    }
    return rc;
}

static inline void br_cpu_relax(void)
{
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    __asm__ __volatile__("isb" ::: "memory");
#endif
}

/* ------------------------------------------------------------------ */
/* PRNG: xoshiro256** seeded through splitmix64. Pure integer math,   */
/* bit-identical on every platform -> both nodes can regenerate any   */
/* value from (seed, value_index).                                    */
/* ------------------------------------------------------------------ */
typedef struct br_rng {
    uint64_t s[4];
} br_rng_t;

static inline uint64_t br_rotl(const uint64_t x, int k)
{
    return (x << k) | (x >> (64 - k));
}

static inline uint64_t br_splitmix64(uint64_t *state)
{
    uint64_t z = (*state += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

static inline uint64_t br_rng_next(br_rng_t *r)
{
    const uint64_t result = br_rotl(r->s[1] * 5, 7) * 9;
    const uint64_t t = r->s[1] << 17;
    r->s[2] ^= r->s[0];
    r->s[3] ^= r->s[1];
    r->s[1] ^= r->s[2];
    r->s[0] ^= r->s[3];
    r->s[2] ^= t;
    r->s[3] = br_rotl(r->s[3], 45);
    return result;
}

static inline void br_rng_seed(br_rng_t *r, uint64_t seed)
{
    int i;
    for (i = 0; i < 4; i++) {
        r->s[i] = br_splitmix64(&seed);
    }
}

/* uniform in [0, n), n > 0 (Lemire, no modulo bias) */
static inline uint64_t br_rng_below(br_rng_t *r, uint64_t n)
{
    unsigned __int128 x = (unsigned __int128)br_rng_next(r) * n;
    uint64_t lo = (uint64_t)x;
    if (lo < n) {
        const uint64_t threshold = (0ull - n) % n;
        while (lo < threshold) {
            x = (unsigned __int128)br_rng_next(r) * n;
            lo = (uint64_t)x;
        }
    }
    return (uint64_t)(x >> 64);
}

/* 64 random bits from /dev/urandom; falls back to time+pid on failure */
uint64_t br_random_seed(void);

void br_value_fill(void *dst, uint32_t value_size, uint64_t seed, uint64_t vidx);
/* returns 0 when buf holds exactly value(vidx); tmp must hold value_size bytes */
int br_value_check(const void *buf, uint32_t value_size, uint64_t seed, uint64_t vidx, void *tmp);

/*
 * Test hook for tools/mock_urma.c (which defines a strong version of it).
 * The definition in br_util.c is a WEAK alias of a no-op, so a normal build
 * (-lurma, no mock object) simply calls the no-op.
 */
void br_mock_on_hello(uint64_t seed, uint32_t value_size);

/* ------------------------------------------------------------------ */
/* latency sampling buffer                                            */
/* ------------------------------------------------------------------ */
typedef struct br_latbuf {
    uint64_t *v;         /* retained samples (ns) */
    uint32_t cap;
    uint32_t count;
    uint64_t stride;     /* keep 1 of every `stride` samples */
    uint64_t seq;
    uint64_t total;      /* all samples seen */
    unsigned __int128 sum;
    uint64_t min;
    uint64_t max;
    uint32_t compactions;
} br_latbuf_t;

typedef struct br_lat_stat {
    uint64_t n;          /* total samples (not only retained) */
    uint64_t retained;
    double avg_ns;
    double p50_ns;
    double p90_ns;
    double p95_ns;
    double p99_ns;
    double p999_ns;
    uint64_t min_ns;
    uint64_t max_ns;
    uint32_t compactions;
} br_lat_stat_t;

int br_latbuf_init(br_latbuf_t *b, uint32_t cap);
void br_latbuf_add(br_latbuf_t *b, uint64_t lat_ns);
void br_latbuf_free(br_latbuf_t *b);
int br_latbuf_summary(const br_latbuf_t *bufs, int nbufs, br_lat_stat_t *st);
/* exact percentile (nearest rank) of a plain array; sorts `v` in place */
uint64_t br_percentile_ns(uint64_t *v, size_t n, double pct);

/* huge-page modes:
 *   none : 4K pages (MADV_NOHUGEPAGE)              thp : MADV_HUGEPAGE (2MB THP)
 *   2m   : hugetlb pool, 2MB pages                 1g  : hugetlb pool, 1GB pages
 */

/* ------------------------------------------------------------------ */
/* misc parsing                                                       */
/* ------------------------------------------------------------------ */
int br_parse_cpulist(const char *s, int *out, int max);
int br_parse_size(const char *s, uint64_t *out);      /* "2048", "2M", "1G" */
const char *br_huge_mode_name(int mode);
int br_parse_huge_mode(const char *s);

/* ------------------------------------------------------------------ */
/* tcp (out-of-band channel)                                          */
/* ------------------------------------------------------------------ */
int br_tcp_listen(uint16_t port);
int br_tcp_connect(const char *ipv4, uint16_t port);
int br_tcp_send_all(int fd, const void *buf, size_t len);
int br_tcp_recv_all(int fd, void *buf, size_t len);

/* ------------------------------------------------------------------ */
/* wire format (packed, little-endian hosts on both sides)            */
/* ------------------------------------------------------------------ */
typedef struct br_wire_seg {
    uint8_t eid[BR_EID_SIZE];
    uint32_t uasid;
    uint32_t token_id;
    uint64_t va;
    uint64_t len;
    uint32_t attr;
    uint32_t reserved;
} __attribute__((packed)) br_wire_seg_t;

typedef struct br_wire_jetty {
    uint8_t eid[BR_EID_SIZE];
    uint32_t uasid;
    uint32_t id;
} __attribute__((packed)) br_wire_jetty_t;

typedef struct br_hello {
    uint32_t magic;
    uint32_t version;
    uint32_t seg_cnt;
    uint32_t jetty_cnt;     /* jetty count granted to this client */
    uint32_t value_size;
    uint32_t trans_mode;    /* urma_transport_mode_t */
    uint32_t tp_type;       /* urma_tp_type_t */
    uint32_t jfs_depth;
    uint32_t eid_index;
    uint64_t seg_size;
    uint64_t seed;
    uint32_t huge_mode;
    uint32_t reserved;
} __attribute__((packed)) br_hello_t;

typedef struct br_req {
    uint32_t magic;
    uint32_t version;
    uint32_t jetty_cnt;
    uint32_t reserved;
} __attribute__((packed)) br_req_t;

/* one-byte commands, client -> target */
#define BR_CMD_READY 'R'
#define BR_CMD_BEGIN 'B'
#define BR_CMD_END 'E'
#define BR_CMD_SHUTDOWN 'X'
/* target -> client answers to the bind request */
#define BR_ANS_OK 'K'
#define BR_ANS_FAIL 'F'

/* ------------------------------------------------------------------ */
/* memory / proc helpers                                              */
/* ------------------------------------------------------------------ */
void *br_alloc_aligned(size_t size, size_t align, int huge_mode);
void br_free_aligned(void *p, size_t size);
int br_proc_kb(const char *file, const char *key, uint64_t *kb); /* /proc readers */
int br_numa_apply(const char *policy); /* "default" | "interleave" | "node:N" */

/* ---- NUMA topology / CPU affinity / per-thread memory policy ---- */
#define BR_MAX_NUMA_NODES 64
int br_numa_node_list(int *nodes, int max); /* sysfs "possible" nodes, returns the count (0 if unknown) */
int br_numa_node_cpulist(int node, int *cpus, int max); /* cpus of one node, returns the count */
int br_numa_cpu_node(int cpu); /* node of one cpu, -1 if unknown */
int br_thread_set_affinity(const int *cpus, int n); /* sched_setaffinity of the calling thread */
/* set_mempolicy() of the calling thread: n == 0 default, n == 1 MPOL_BIND, n > 1 MPOL_INTERLEAVE */
int br_mempolicy_set(const int *nodes, int n);
/* distinct NUMA nodes covered by a cpu list, returns the node count */
int br_numa_cpus_to_nodes(const int *cpus, int n, int *nodes, int max);
/*
 * Approximate how much of [base, base+len) is resident on each NUMA node: one page per
 * `stride` bytes is queried with move_pages(). per_node[] is filled with bytes, the node
 * count is returned; -1 when the kernel refuses the query (nothing is written then).
 */
int br_numa_page_distribution(const void *base, uint64_t len, uint64_t stride, uint64_t *per_node, int max_nodes);

#ifdef __cplusplus
}
#endif

#endif /* BR_UTIL_H */
