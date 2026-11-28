// SPDX-License-Identifier: MIT
/*
 * urma_br_target.c - "target" node of the URMA batch-read performance test.
 *
 *   1. pre-allocates the value pool: SEGS x SEG_SIZE (default 200 x 1GB), fixed
 *      split, 2KB values, content = xoshiro256**(seed, value_index) filled by
 *      parallel threads;
 *   2. registers every 1GB segment with urma_register_seg();
 *   3. creates N jettys and serves an out-of-band TCP channel on which clients
 *      fetch the segment/jetty information (RDMA READ is one-sided: the target
 *      runs no data-plane code during the test).
 *
 * Build: make urma_br_target
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <getopt.h>
#include <inttypes.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/mman.h>
#include <unistd.h>

#include "br_urma.h"
#include "br_util.h"

#define FILL_CHUNK_BYTES (32ull * 1024 * 1024) /* work unit of the fill threads */
#define MARK_READY "TARGET_READY"              /* grepped by run_target.sh */
#define MARK_BOUND "TARGET_BOUND"

/* data initialisation strategy; also sent to the client in hello.reserved */
enum { BR_FILL_FULL = 0, BR_FILL_TOUCH = 1, BR_FILL_NONE = 2 };

typedef struct tgt_cfg {
    const char *dev;
    int eid_index;
    int trans_mode; /* urma_transport_mode_t */
    int tp_type;    /* urma_tp_type_t */
    int priority;
    uint32_t segs;
    uint64_t seg_size;
    uint64_t pool_size; /* 0 = segs x seg_size; otherwise total pool bytes */
    uint32_t value_size;
    uint32_t jettys;
    uint32_t jettys_per_jfc; /* 0 = every jetty shares one jfce/jfc/jfr */
    uint32_t jfs_depth;
    uint16_t port;
    uint64_t seed;
    int huge_mode;
    int fill_mode; /* BR_FILL_FULL / TOUCH / NONE */
    uint32_t fill_threads;
    const char *fill_cpus; /* CPU list of the fill threads (implies NUMA-aware fill) */
    const char *numa;
    bool non_pin;
    bool lock_mem;
    bool force;
    bool exit_on_disconnect;
} tgt_cfg_t;

typedef struct tgt_state {
    tgt_cfg_t cfg;
    br_dev_t dev;
    uint8_t *base;
    uint64_t total;
    uint64_t vps;     /* values per segment */
    uint64_t nvalues; /* values in the whole pool */
    urma_token_t token;
    urma_target_seg_t **tsegs;
    br_jetty_t *jettys;
    uint32_t njettys;     /* jettys created so far (cleanup bookkeeping) */
    br_jetty_grp_t *grps; /* one jfce/jfc/jfr per group of jettys */
    uint32_t ngrps;       /* groups opened so far (cleanup bookkeeping) */
    int listen_fd;
} tgt_state_t;

typedef struct fill_shared {
    uint8_t *base;
    uint64_t seed;
    uint32_t vsize;
    uint64_t nvalues;
    uint64_t vpc; /* values per chunk */
    uint64_t nchunks;
    uint64_t touch_stride; /* one byte written per page in touch mode */
    int fill_mode;
    bool lock_mem;
    /* --numa local: fill threads are pinned per NUMA node and every node owns a slice of the pool */
    uint32_t nnodes;            /* 0 = not NUMA-aware */
    int node_ids[BR_MAX_NUMA_NODES]; /* [nnodes]: node ids, index = slice */
    int node_of_thread[256];    /* node each fill thread is pinned to */
    int cpu_of_thread[256];      /* cpu each fill thread is pinned to, -1 = not pinned */
    uint64_t *chunk_lo;         /* [nnodes]: first chunk of each node's slice */
    uint64_t *chunk_hi;         /* [nnodes]: one past the last chunk */
    atomic_ullong *chunk_next;  /* [nnodes]: work cursor of each node's slice */
    atomic_uint bind_failures;
    atomic_ullong next_chunk;
    atomic_ullong bytes_done;
    atomic_uint threads_done;
    atomic_int mlock_err;
} fill_shared_t;

typedef struct fill_arg {
    fill_shared_t *fs;
    uint32_t idx;
} fill_arg_t;

static volatile sig_atomic_t g_term;
static volatile sig_atomic_t g_term_sig;

static void on_signal(int sig)
{
    g_term_sig = (sig_atomic_t)sig;
    g_term = 1;
}

static int parse_trans_mode(const char *s)
{
    if (s == NULL || strcmp(s, "rc") == 0) {
        return URMA_TM_RC;
    }
    if (strcmp(s, "rm") == 0) {
        return URMA_TM_RM;
    }
    return -2;
}

static int parse_tp_type(const char *s)
{
    if (s == NULL || strcmp(s, "rtp") == 0) {
        return URMA_RTP;
    }
    if (strcmp(s, "ctp") == 0) {
        return URMA_CTP;
    }
    if (strcmp(s, "utp") == 0) {
        return URMA_UTP;
    }
    return -2;
}

static bool numa_is_local(const char *policy)
{
    return policy != NULL && strcmp(policy, "local") == 0;
}

static void usage(const char *prog)
{
    (void)fprintf(stderr,
        "Usage: %s [options]   (run on the target node, keep it running across client runs)\n"
        "\n"
        "URMA / transport\n"
        "  -d, --dev NAME          urma device (see `urma_admin show`), e.g. udma2, bonding_dev_0\n"
        "  -i, --eid-index N       eid index on the device, -1 = first one (default -1)\n"
        "  -m, --trans-mode M      rc | rm (default rc)\n"
        "  -t, --tp-type T         rtp | ctp | utp (default rtp)\n"
        "  -O, --priority N        JFS priority 0..15, -1 = first one supporting the tp type (default -1)\n"
        "\n"
        "Value pool (data initialisation)\n"
        "  -n, --segs N            number of segments (default 200)\n"
        "  -g, --seg-size SIZE     bytes per segment, suffix K/M/G (default 1G)\n"
        "      --pool-size SIZE    total pool bytes (K/M/G); overrides --seg-size by\n"
        "                          dividing SIZE evenly over --segs segments\n"
        "  -s, --value-size N      bytes per value (default 2048)\n"
        "      --seed N            PRNG seed of the pool, 0 = random (default 0)\n"
        "      --hugepage MODE     none | thp | 2m | 1g (default thp)\n"
        "      --numa POLICY       default   : kernel default (first touch, unpinned)\n"
        "                          interleave: spread every allocation over all nodes\n"
        "                          node:N    : bind the whole pool to node N\n"
        "                          local     : NUMA-aware fill: fill threads are pinned per node,\n"
        "                                      each node fills its own 1/N slice of the pool with\n"
        "                                      local memory (balanced and fast on multi-socket boxes)\n"
        "      --fill-mode MODE    full  = generate all values with xoshiro (verifiable, default)\n"
        "                          touch = only touch one byte per page (fast, content is NOT random;\n"
        "                                  client auto-skips content checks)\n"
        "                          none  = no touching at all (fastest; pages stay shared/zero)\n"
        "      --fill-threads N    threads used for fill / touch (default 32)\n"
        "      --fill-cpus LIST    pin fill thread i to LIST[i %% n] and bind its memory to the NUMA node of\n"
        "                          that cpu, e.g. \"0-15,32-47\" (implies the NUMA-aware fill of --numa local)\n"
        "      --no-mlock          do not mlock() the pool (mlock keeps it resident)\n"
        "      --non-pin           register with URMA non-pinned flag (needs dev feature non_pin)\n"
        "      --force             start even if MemAvailable looks too small\n"
        "\n"
        "Read service\n"
        "  -j, --jettys N          pre-created jetty count, must be >= client threads x jettys-per-thread\n"
        "                          (default 16)\n"
        "      --jettys-per-jfc N   N jettys share one jfce/jfc/jfr; 0 = all jettys share ONE jfc (default 0),\n"
        "                          1 = every jetty has its own jfce/jfc/jfr\n"
        "  -T, --jfs-depth N       JFS depth of each jetty (default 264 = 8 batches x 33)\n"
        "  -p, --port N            out-of-band TCP port (default 18515)\n"
        "      --exit-on-disconnect  terminate after the first client disconnects\n"
        "\n"
        "  -v, --verbose           debug logging\n"
        "  -h, --help              this help\n",
        prog);
}

static int parse_args(tgt_cfg_t *c, int argc, char **argv)
{
    static const struct option opts[] = {
        { "dev", required_argument, NULL, 'd' },
        { "eid-index", required_argument, NULL, 'i' },
        { "trans-mode", required_argument, NULL, 'm' },
        { "tp-type", required_argument, NULL, 't' },
        { "priority", required_argument, NULL, 'O' },
        { "segs", required_argument, NULL, 'n' },
        { "seg-size", required_argument, NULL, 'g' },
        { "pool-size", required_argument, NULL, 1008 },
        { "fill-mode", required_argument, NULL, 1009 },
        { "value-size", required_argument, NULL, 's' },
        { "seed", required_argument, NULL, 1000 },
        { "hugepage", required_argument, NULL, 1001 },
        { "numa", required_argument, NULL, 1002 },
        { "fill-threads", required_argument, NULL, 1003 },
        { "fill-cpus", required_argument, NULL, 1011 },
        { "no-mlock", no_argument, NULL, 1004 },
        { "non-pin", no_argument, NULL, 1005 },
        { "force", no_argument, NULL, 1006 },
        { "jettys", required_argument, NULL, 'j' },
        { "jettys-per-jfc", required_argument, NULL, 1010 },
        { "jfs-depth", required_argument, NULL, 'T' },
        { "port", required_argument, NULL, 'p' },
        { "exit-on-disconnect", no_argument, NULL, 1007 },
        { "verbose", no_argument, NULL, 'v' },
        { "help", no_argument, NULL, 'h' },
        { NULL, 0, NULL, 0 },
    };
    uint64_t sz = 0;
    int opt;

    (void)memset(c, 0, sizeof(*c));
    c->dev = "udma2";
    c->eid_index = -1;
    c->trans_mode = URMA_TM_RC;
    c->tp_type = URMA_RTP;
    c->priority = -1;
    c->segs = 200;
    c->seg_size = BR_GB;
    c->pool_size = 0;
    c->fill_mode = BR_FILL_FULL;
    c->value_size = 2048;
    c->jettys = 16;
    c->jettys_per_jfc = 0; /* all jettys share one jfce/jfc/jfr */
    c->jfs_depth = 8 * BR_BATCH;
    c->port = 18515;
    c->seed = 0;
    c->huge_mode = BR_HUGE_THP;
    c->fill_threads = 32;
    c->numa = "default";
    c->lock_mem = true;

    while ((opt = getopt_long(argc, argv, "d:i:m:t:O:n:g:s:j:T:p:vh", opts, NULL)) != -1) {
        switch (opt) {
        case 'd':
            c->dev = optarg;
            break;
        case 'i':
            c->eid_index = atoi(optarg);
            break;
        case 'm':
            c->trans_mode = parse_trans_mode(optarg);
            if (c->trans_mode == -2) {
                return -1;
            }
            break;
        case 't':
            c->tp_type = parse_tp_type(optarg);
            if (c->tp_type == -2) {
                return -1;
            }
            break;
        case 'O':
            c->priority = atoi(optarg);
            if (c->priority < -1 || c->priority > 15) {
                return -1;
            }
            break;
        case 'n':
            c->segs = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'g':
            if (br_parse_size(optarg, &sz) != 0) {
                return -1;
            }
            c->seg_size = sz;
            break;
        case 1008: /* --pool-size */
            if (br_parse_size(optarg, &sz) != 0) {
                return -1;
            }
            c->pool_size = sz;
            break;
        case 1009: /* --fill-mode */
            if (strcmp(optarg, "full") == 0) {
                c->fill_mode = BR_FILL_FULL;
            } else if (strcmp(optarg, "touch") == 0) {
                c->fill_mode = BR_FILL_TOUCH;
            } else if (strcmp(optarg, "none") == 0) {
                c->fill_mode = BR_FILL_NONE;
            } else {
                return -1;
            }
            break;
        case 's':
            c->value_size = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1000:
            c->seed = strtoull(optarg, NULL, 0);
            break;
        case 1001:
            c->huge_mode = br_parse_huge_mode(optarg);
            if (c->huge_mode < 0) {
                return -1;
            }
            break;
        case 1002:
            c->numa = optarg;
            break;
        case 1003:
            c->fill_threads = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1011: /* --fill-cpus */
            c->fill_cpus = optarg;
            break;
        case 1004:
            c->lock_mem = false;
            break;
        case 1005:
            c->non_pin = true;
            break;
        case 1006:
            c->force = true;
            break;
        case 'j':
            c->jettys = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1010: /* --jettys-per-jfc */
            c->jettys_per_jfc = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'T':
            c->jfs_depth = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'p':
            c->port = (uint16_t)strtoul(optarg, NULL, 0);
            break;
        case 1007:
            c->exit_on_disconnect = true;
            break;
        case 'v':
            g_br_log_level = BR_LOG_DEBUG;
            break;
        case 'h':
            return 1;
        default:
            return -1;
        }
    }
    if (optind != argc || c->dev == NULL || c->segs == 0 || c->value_size == 0 || c->seg_size < c->value_size ||
        c->jettys == 0 || c->jettys_per_jfc > c->jettys || c->jfs_depth == 0 || c->fill_threads == 0 ||
        c->fill_threads > 256 || c->priority < -1 || c->trans_mode == -2 || c->tp_type == -2 ||
        c->numa == NULL) {
        return -1;
    }
    if (!numa_is_local(c->numa) && strcmp(c->numa, "default") != 0 && strcmp(c->numa, "interleave") != 0 &&
        strncmp(c->numa, "node:", 5) != 0) {
        (void)fprintf(stderr, "--numa must be default | interleave | node:N | local\n");
        return -1;
    }
    if (c->seg_size > UINT64_MAX / c->segs) {
        return -1;
    }
    if (c->pool_size != 0) {
        uint64_t ss;
        if (c->pool_size < (uint64_t)c->segs * c->value_size) {
            return -1;
        }
        ss = c->pool_size / c->segs;
        ss = (ss / c->value_size) * c->value_size; /* whole values per segment */
        if (ss < c->value_size) {
            return -1;
        }
        c->seg_size = ss;
        if (ss * c->segs != c->pool_size) {
            LOGW("--pool-size %" PRIu64 " rounded down to %" PRIu64 " (%" PRIu32 " x %" PRIu64 "), so every segment holds whole values",
                 c->pool_size, ss * c->segs, c->segs, ss);
        }
    }
    return 0;
}

static void *fill_worker(void *arg)
{
    fill_arg_t *fa = (fill_arg_t *)arg;
    fill_shared_t *fs = fa->fs;

    /* CPU affinity / NUMA policy are applied before touching any page. --fill-cpus works
     * even on a machine without NUMA sysfs, where no node slices are built. */
    {
        int cpu = fs->cpu_of_thread[fa->idx];
        int node = fs->node_of_thread[fa->idx];

        if (cpu >= 0 && br_thread_set_affinity(&cpu, 1) != 0) {
            LOGW("fill thread %u: pinning to cpu %d failed: %s", fa->idx, cpu, strerror(errno));
            atomic_fetch_add(&fs->bind_failures, 1);
        }
        if (node >= 0 && br_mempolicy_set(&node, 1) != 0) {
            LOGW("fill thread %u: binding memory to NUMA node %d failed: %s", fa->idx, node, strerror(errno));
            atomic_fetch_add(&fs->bind_failures, 1);
        }
    }
    for (;;) {
        uint64_t c;
        uint64_t v0;
        uint64_t v1;
        uint64_t v;
        uint8_t *p;
        size_t len;

        if (fs->nnodes > 0) {
            /* every node only takes work from its own slice of the pool */
            uint32_t n;
            int node = fs->node_of_thread[fa->idx];

            for (n = 0; n < fs->nnodes && fs->node_ids[n] != node; n++) {
                ;
            }
            if (n >= fs->nnodes) {
                break;
            }
            c = atomic_fetch_add_explicit(&fs->chunk_next[n], 1, memory_order_relaxed);
            if (c >= fs->chunk_hi[n] - fs->chunk_lo[n]) {
                break; /* slice of this node is complete */
            }
            c += fs->chunk_lo[n];
        } else {
            c = atomic_fetch_add_explicit(&fs->next_chunk, 1, memory_order_relaxed);
            if (c >= fs->nchunks) {
                break;
            }
        }
        v0 = c * fs->vpc;
        v1 = v0 + fs->vpc;
        if (v1 > fs->nvalues) {
            v1 = fs->nvalues;
        }
        p = fs->base + v0 * fs->vsize;
        len = (size_t)((v1 - v0) * fs->vsize);
        if (fs->lock_mem && atomic_load_explicit(&fs->mlock_err, memory_order_relaxed) == 0 && mlock(p, len) != 0) {
            atomic_store(&fs->mlock_err, errno);
        }
        if (fs->fill_mode == BR_FILL_FULL) {
            for (v = v0; v < v1; v++) {
                br_value_fill(p, fs->vsize, fs->seed, v);
                p += fs->vsize;
            }
        } else if (fs->fill_mode == BR_FILL_TOUCH) {
            /* one non-zero byte per page: forces a private physical page without
             * paying for 256 PRNG words per 2 KiB value */
            uint64_t off;
            volatile uint8_t *q = (volatile uint8_t *)p;
            for (off = 0; off < len; off += fs->touch_stride) {
                q[off] = (uint8_t)((off >> 12) | 1u);
            }
        }
        /* BR_FILL_NONE: no write at all, only the optional mlock above */
        atomic_fetch_add_explicit(&fs->bytes_done, (uint64_t)len, memory_order_relaxed);
    }
    atomic_fetch_add(&fs->threads_done, 1);
    return NULL;
}

/*
 * NUMA-aware fill (--numa local / --fill-cpus): decide the cpu and the NUMA node of every
 * fill thread and cut the pool into one contiguous slice per node, sized proportionally to
 * the number of threads of that node. Threads then only take work from their node's slice,
 * so every page is first-touched (allocated) by a thread running on that very node.
 */
static int fill_numa_plan(tgt_state_t *st, fill_shared_t *fs, uint32_t nthreads)
{
    int nodes[BR_MAX_NUMA_NODES];
    int cpus[4096];
    int *fill_cpus = NULL;
    int *threads_of = NULL;
    int tmin[BR_MAX_NUMA_NODES];
    int tmax[BR_MAX_NUMA_NODES];
    int nfill_cpus = 0;
    int nnodes;
    int n;
    uint32_t i;
    uint64_t assigned = 0;
    bool numa_fill = numa_is_local(st->cfg.numa) || st->cfg.fill_cpus != NULL;

    for (i = 0; i < nthreads; i++) {
        fs->cpu_of_thread[i] = -1;
        fs->node_of_thread[i] = -1;
    }
    if (!numa_fill) {
        return 0;
    }
    if (st->cfg.fill_cpus != NULL) {
        fill_cpus = (int *)calloc(4096, sizeof(int));
        if (fill_cpus == NULL) {
            goto fail;
        }
        nfill_cpus = br_parse_cpulist(st->cfg.fill_cpus, fill_cpus, 4096);
        if (nfill_cpus <= 0) {
            LOGE("bad --fill-cpus list '%s'", st->cfg.fill_cpus);
            goto fail;
        }
    }
    nnodes = br_numa_node_list(nodes, BR_MAX_NUMA_NODES);
    for (i = 0; i < nthreads; i++) {
        int cpu = -1;
        int node = -1;

        if (fill_cpus != NULL) {
            cpu = fill_cpus[i % (uint32_t)nfill_cpus];
            node = (nnodes > 0) ? br_numa_cpu_node(cpu) : -1;
        } else if (nnodes > 0) {
            int ncpu;
            node = nodes[i % (uint32_t)nnodes];
            ncpu = br_numa_node_cpulist(node, cpus, 4096);
            if (ncpu > 0) {
                cpu = cpus[(i / (uint32_t)nnodes) % (uint32_t)ncpu];
            } else {
                node = -1; /* node without cpus: leave this thread unpinned */
            }
        }
        fs->cpu_of_thread[i] = cpu;
        fs->node_of_thread[i] = node;
    }
    if (nnodes <= 0) {
        LOGW("NUMA topology is not available: fill threads are %s",
             (fill_cpus != NULL) ? "pinned, memory policy left unchanged" : "NOT pinned");
        free(fill_cpus);
        return 0;
    }
    threads_of = (int *)calloc((size_t)nnodes, sizeof(int));
    fs->chunk_lo = (uint64_t *)calloc((size_t)nnodes, sizeof(uint64_t));
    fs->chunk_hi = (uint64_t *)calloc((size_t)nnodes, sizeof(uint64_t));
    fs->chunk_next = (atomic_ullong *)calloc((size_t)nnodes, sizeof(atomic_ullong));
    if (threads_of == NULL || fs->chunk_lo == NULL || fs->chunk_hi == NULL || fs->chunk_next == NULL) {
        goto fail;
    }
    for (n = 0; n < nnodes; n++) {
        tmin[n] = INT_MAX;
        tmax[n] = INT_MIN;
    }
    for (i = 0; i < nthreads; i++) {
        int node = fs->node_of_thread[i];
        for (n = 0; n < nnodes; n++) {
            if (nodes[n] == node) {
                threads_of[n]++;
                if (fs->cpu_of_thread[i] < tmin[n]) {
                    tmin[n] = fs->cpu_of_thread[i];
                }
                if (fs->cpu_of_thread[i] > tmax[n]) {
                    tmax[n] = fs->cpu_of_thread[i];
                }
                break;
            }
        }
    }
    fs->nnodes = (uint32_t)nnodes;
    (void)memcpy(fs->node_ids, nodes, sizeof(int) * (size_t)nnodes);
    for (n = 0; n < nnodes; n++) {
        fs->chunk_lo[n] = assigned * fs->nchunks / nthreads;
        assigned += (uint64_t)threads_of[n];
        fs->chunk_hi[n] = assigned * fs->nchunks / nthreads;
    }
    LOGI("numa-aware fill: %u thread(s) pinned over %d NUMA node(s)%s", (unsigned)nthreads, nnodes,
         (fill_cpus != NULL) ? " (--fill-cpus)" : " (--numa local)");
    for (n = 0; n < nnodes; n++) {
        if (threads_of[n] == 0) {
            LOGI("  node %d: no fill thread, gets no slice of the pool", nodes[n]);
            continue;
        }
        LOGI("  node %d: %d thread(s) on cpu %d..%d, pool slice %.2f GiB (%.1f%%)", nodes[n], threads_of[n], tmin[n],
             tmax[n],
             (double)(fs->chunk_hi[n] - fs->chunk_lo[n]) * (double)fs->vpc * (double)fs->vsize / (double)BR_GB,
             100.0 * (double)(fs->chunk_hi[n] - fs->chunk_lo[n]) / (double)fs->nchunks);
    }
    free(fill_cpus);
    free(threads_of);
    return 0;

fail:
    free(fill_cpus);
    free(threads_of);
    return -1;
}

/*
 * Best-effort placement check: ask the kernel which NUMA node holds the pages of the pool
 * (one page per 64 KiB is sampled) and print the share of every node.
 */
static void report_pool_numa(const tgt_state_t *st)
{
    uint64_t per_node[BR_MAX_NUMA_NODES];
    uint64_t stride;
    uint64_t sampled = 0;
    char line[1024];
    size_t off;
    int n;
    int i;

    switch (st->cfg.huge_mode) {
    case BR_HUGE_1G:
        stride = BR_GB;
        break;
    case BR_HUGE_THP:
    case BR_HUGE_2M:
        stride = 2 * BR_MB;
        break;
    default:
        stride = 16 * BR_PAGE; /* 64 KiB: one 4K page in 16 */
        break;
    }
    (void)memset(per_node, 0, sizeof(per_node));
    n = br_numa_page_distribution(st->base, st->total, stride, per_node, BR_MAX_NUMA_NODES);
    if (n <= 0) {
        LOGI("pool NUMA placement: not measurable on this kernel (move_pages refused or no page is resident)");
        return;
    }
    for (i = 0; i < n; i++) {
        sampled += per_node[i];
    }
    off = (size_t)snprintf(line, sizeof(line), "pool NUMA placement (%s):", st->cfg.numa);
    for (i = 0; i < n && off < sizeof(line); i++) {
        if (per_node[i] == 0) {
            continue;
        }
        off += (size_t)snprintf(line + off, sizeof(line) - off, " node%d %.2f GiB (%.1f%%)", i,
                                (double)per_node[i] / (double)BR_GB,
                                (sampled > 0) ? 100.0 * (double)per_node[i] / (double)sampled : 0.0);
    }
    LOGI("%s", line);
}

static int do_fill(tgt_state_t *st)
{
    fill_shared_t fs;
    fill_arg_t *args;
    pthread_t *tids;
    uint32_t nthreads;
    uint32_t i;
    uint64_t t0;
    uint64_t t1;
    uint64_t t_next;

    (void)memset(&fs, 0, sizeof(fs));
    fs.base = st->base;
    fs.seed = st->cfg.seed;
    fs.vsize = st->cfg.value_size;
    fs.nvalues = st->nvalues;
    fs.vpc = FILL_CHUNK_BYTES / st->cfg.value_size;
    if (fs.vpc == 0) {
        fs.vpc = 1;
    }
    fs.nchunks = (st->nvalues + fs.vpc - 1) / fs.vpc;
    fs.lock_mem = st->cfg.lock_mem;
    fs.fill_mode = st->cfg.fill_mode;
    switch (st->cfg.huge_mode) {
        case BR_HUGE_1G: fs.touch_stride = 1ull << 30; break;
        case BR_HUGE_THP:
        case BR_HUGE_2M: fs.touch_stride = 2ull << 20; break;
        default:         fs.touch_stride = 4096; break;
    }

    nthreads = st->cfg.fill_threads;
    if (nthreads > fs.nchunks) {
        nthreads = (uint32_t)fs.nchunks;
    }
    if (nthreads > 256) {
        nthreads = 256; /* cpu_of_thread[] / node_of_thread[] capacity */
    }
    if (fill_numa_plan(st, &fs, nthreads) != 0) {
        return -1;
    }
    tids = (pthread_t *)calloc(nthreads, sizeof(pthread_t));
    args = (fill_arg_t *)calloc(nthreads, sizeof(fill_arg_t));
    if (tids == NULL || args == NULL) {
        LOGE("out of memory");
        free(tids);
        free(args);
        return -1;
    }
    if (st->cfg.fill_mode == BR_FILL_FULL) {
        LOGI("filling %.2f GiB with random %u-byte values using %u threads (seed 0x%016" PRIx64 ", %s)...",
             (double)st->total / (double)BR_GB, st->cfg.value_size, nthreads, st->cfg.seed,
             br_huge_mode_name(st->cfg.huge_mode));
    } else if (st->cfg.fill_mode == BR_FILL_TOUCH) {
        LOGI("fast init: touching one byte per %" PRIu64 " bytes of %.2f GiB using %u threads;"
             " value contents are NOT random and content checks will be skipped by the client",
             fs.touch_stride, (double)st->total / (double)BR_GB, nthreads);
        if (st->cfg.lock_mem) {
            LOGW("mlock is enabled: it populates every page and cancels most of the speed-up;"
                 " use --no-mlock for the fastest start-up");
        }
    } else {
        LOGI("fast init: no data touching at all (%.2f GiB); pages stay shared/zero until first access",
             (double)st->total / (double)BR_GB);
        if (st->cfg.lock_mem) {
            LOGW("mlock is enabled: it populates every page and cancels most of the speed-up;"
                 " use --no-mlock for the fastest start-up");
        }
    }
    t0 = br_now_ns();
    for (i = 0; i < nthreads; i++) {
        args[i].fs = &fs;
        args[i].idx = i;
        if (pthread_create(&tids[i], NULL, fill_worker, &args[i]) != 0) {
            LOGE("pthread_create(fill) failed");
            atomic_store(&fs.threads_done, nthreads); /* abort the progress loop */
            nthreads = i;
            break;
        }
    }
    /* progress line every 5 s, checked every second so a small pool does not wait */
    t_next = t0 + 5ull * 1000 * 1000 * 1000ull;
    while (atomic_load(&fs.threads_done) < nthreads) {
        uint64_t done;
        uint64_t now = br_now_ns();
        if (now < t_next) {
            (void)br_sleep_until_ns(now + 100ull * 1000 * 1000ull); /* poll 10x per second */
            continue;
        }
        done = atomic_load(&fs.bytes_done);
        LOGI("  fill progress %.1f%% (%.1f / %.1f GiB), %.2f GiB/s", 100.0 * (double)done / (double)st->total,
             (double)done / (double)BR_GB, (double)st->total / (double)BR_GB,
             (double)done / (double)BR_GB / ((double)(now - t0) / 1e9));
        t_next = now + 5ull * 1000 * 1000 * 1000ull;
    }
    for (i = 0; i < nthreads; i++) {
        (void)pthread_join(tids[i], NULL);
    }
    free(tids);
    free(args);
    free(fs.chunk_lo);
    free(fs.chunk_hi);
    free(fs.chunk_next);
    t1 = br_now_ns();
    LOGI("fill done in %.1f s (%.2f GiB/s)", (double)(t1 - t0) / 1e9,
         (double)st->total / (double)BR_GB / ((double)(t1 - t0) / 1e9));

    if (fs.nnodes > 0) {
        uint32_t failed = atomic_load(&fs.bind_failures);
        if (failed != 0) {
            LOGW("%u fill thread binding(s) (cpu affinity / NUMA memory policy) failed:"
                 " part of the pool may sit on a remote node",
                 failed);
        } else {
            LOGI("all fill threads pinned, memory policy bound per NUMA node");
        }
    }

    if (st->cfg.lock_mem) {
        int err = atomic_load(&fs.mlock_err);
        if (err != 0) {
            LOGW("mlock() failed with errno=%d (%s): the pool is NOT locked in memory."
                 " Run as root or raise RLIMIT_MEMLOCK (`ulimit -l unlimited`);"
                 " make sure no swap is active, otherwise values may be swapped out.",
                 err, strerror(err));
        } else {
            LOGI("pool locked in memory (mlock)");
        }
    }
    return 0;
}

static int serve_client(int fd, tgt_state_t *st)
{
    br_req_t req;
    br_hello_t hello;
    br_wire_seg_t ws;
    br_wire_jetty_t *cids = NULL;
    urma_jetty_id_t rid;
    char ans;
    uint32_t njet;
    uint32_t i;
    int rc = 0;

    if (br_tcp_recv_all(fd, &req, sizeof(req)) != 0) {
        LOGW("client went away before sending its request");
        return 0;
    }
    if (req.magic != BR_PROTO_MAGIC || req.version != BR_PROTO_VERSION) {
        LOGE("bad request (magic 0x%x version %u), is the client built from the same tree?", req.magic, req.version);
        return 0;
    }
    njet = req.jetty_cnt;
    if (njet == 0 || njet > st->cfg.jettys) {
    LOGE("client asks for %u jettys but only %u exist; restart the target with --jettys >= client threads x "
         "jettys-per-thread",
         njet, st->cfg.jettys);
        return 0;
    }

    (void)memset(&hello, 0, sizeof(hello));
    hello.magic = BR_PROTO_MAGIC;
    hello.version = BR_PROTO_VERSION;
    hello.seg_cnt = st->cfg.segs;
    hello.jetty_cnt = njet;
    hello.value_size = st->cfg.value_size;
    hello.trans_mode = (uint32_t)st->dev.trans_mode;
    hello.tp_type = (uint32_t)st->dev.tp_type;
    hello.jfs_depth = st->cfg.jfs_depth;
    hello.eid_index = st->dev.eid_index;
    hello.seg_size = st->cfg.seg_size;
    hello.seed = st->cfg.seed;
    hello.huge_mode = (uint32_t)st->cfg.huge_mode;
    hello.reserved = (uint32_t)st->cfg.fill_mode; /* client skips content checks unless FULL */
    if (br_tcp_send_all(fd, &hello, sizeof(hello)) != 0) {
        LOGW("failed to send hello");
        return 0;
    }
    for (i = 0; i < st->cfg.segs; i++) {
        br_wire_seg_from_tseg(st->tsegs[i], &ws);
        if (br_tcp_send_all(fd, &ws, sizeof(ws)) != 0) {
            LOGW("failed to send segment %u info", i);
            return 0;
        }
    }
    for (i = 0; i < njet; i++) {
        br_wire_jetty_t wj;
        br_wire_jetty_from_id(&st->jettys[i].jetty->jetty_id, &wj);
        if (br_tcp_send_all(fd, &wj, sizeof(wj)) != 0) {
            LOGW("failed to send jetty %u info", i);
            return 0;
        }
    }
    LOGI("pool info sent: %u segments x %" PRIu64 " bytes (seed 0x%016" PRIx64 "), %u jettys", st->cfg.segs,
         st->cfg.seg_size, st->cfg.seed, njet);

    /* client jetty ids: both sides bind their own jetty to the peer's one (RC) */
    cids = (br_wire_jetty_t *)calloc(njet, sizeof(br_wire_jetty_t));
    if (cids == NULL || br_tcp_recv_all(fd, cids, (size_t)njet * sizeof(br_wire_jetty_t)) != 0) {
        LOGW("client closed the connection before the bind request");
        free(cids);
        return 0;
    }
    for (i = 0; i < njet; i++) {
        br_jetty_id_from_wire(&cids[i], &rid);
        if (br_jetty_connect(&st->dev, &st->jettys[i], &rid, &st->token) != 0) {
            rc = -1;
            break;
        }
    }
    ans = (rc == 0) ? BR_ANS_OK : BR_ANS_FAIL;
    (void)br_tcp_send_all(fd, &ans, 1);
    if (rc != 0) {
        LOGE("connect to client jetty %u failed", i);
        goto out_disc;
    }
    LOGI(MARK_BOUND " %u jetty pair(s) connected", njet);

    for (;;) {
        char cmd;
        if (br_tcp_recv_all(fd, &cmd, 1) != 0) {
            LOGI("client disconnected");
            break;
        }
        switch (cmd) {
        case BR_CMD_READY:
            LOGI("client verified the data path, waiting for the test");
            break;
        case BR_CMD_BEGIN:
            LOGI("TEST BEGIN");
            break;
        case BR_CMD_END:
            LOGI("TEST END");
            break;
        case BR_CMD_SHUTDOWN:
            LOGI("client requested shutdown");
            g_term = 1;
            break;
        default:
            LOGW("unknown command 0x%02x", (unsigned char)cmd);
            break;
        }
        if (g_term) {
            break;
        }
    }

out_disc:
    for (i = 0; i < njet; i++) {
        br_jetty_disconnect(&st->dev, &st->jettys[i]);
    }
    free(cids);
    return rc;
}

int main(int argc, char **argv)
{
    tgt_state_t st;
    struct sigaction sa;
    uint64_t avail_kb = 0;
    uint64_t need_kb;
    size_t align;
    uint32_t i;
    int rc = EXIT_FAILURE;
    int t;

    (void)memset(&st, 0, sizeof(st));
    st.listen_fd = -1;
    t = parse_args(&st.cfg, argc, argv);
    if (t != 0) {
        usage(argv[0]);
        return (t == 1) ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    (void)memset(&sa, 0, sizeof(sa));
    sa.sa_handler = on_signal;
    (void)sigaction(SIGINT, &sa, NULL);
    (void)sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);

    st.total = st.cfg.segs * st.cfg.seg_size;
    st.vps = st.cfg.seg_size / st.cfg.value_size;
    st.nvalues = (uint64_t)st.cfg.segs * st.vps;
    st.token.token = BR_TOKEN;
    if (st.cfg.seed == 0) {
        st.cfg.seed = br_random_seed();
    }

    LOGI("urma_br_target: dev=%s trans_mode=%s tp_type=%s", st.cfg.dev,
         st.cfg.trans_mode == URMA_TM_RC ? "rc" : "rm",
         st.cfg.tp_type == URMA_CTP ? "ctp" : (st.cfg.tp_type == URMA_UTP ? "utp" : "rtp"));
    LOGI("value pool: %u segments x %" PRIu64 " bytes = %.2f GiB, %u-byte values, %" PRIu64 " values (%" PRIu64
         " per segment), seed 0x%016" PRIx64,
         st.cfg.segs, st.cfg.seg_size, (double)st.total / (double)BR_GB, st.cfg.value_size, st.nvalues, st.vps,
         st.cfg.seed);

    /* ---- memory admission check ---- */
    need_kb = st.total / BR_KB + st.total / BR_KB / 20; /* +5% headroom */
    if (br_proc_kb("/proc/meminfo", "MemAvailable:", &avail_kb) == 0 && avail_kb < need_kb) {
        if (st.cfg.force) {
            LOGW("MemAvailable %" PRIu64 " MiB < required %" PRIu64 " MiB, continuing (--force)", avail_kb / 1024,
                 need_kb / 1024);
        } else {
            LOGE("MemAvailable %" PRIu64 " MiB < required %" PRIu64 " MiB (pool + 5%%); free memory or use --force",
                 avail_kb / 1024, need_kb / 1024);
            return EXIT_FAILURE;
        }
    }
    {
        uint64_t swap_kb = 0;
        if (br_proc_kb("/proc/meminfo", "SwapTotal:", &swap_kb) == 0 && swap_kb > 0) {
            LOGW("swap is enabled (%" PRIu64 " MiB): make sure mlock succeeds, or the pool may be swapped out",
                 swap_kb / 1024);
        }
    }

    /* ---- 1. data initialisation ---- */
    if (!numa_is_local(st.cfg.numa) && br_numa_apply(st.cfg.numa) != 0) {
        LOGE("numa policy '%s' failed", st.cfg.numa);
        return EXIT_FAILURE;
    }
    align = (st.cfg.seg_size <= BR_GB && (st.cfg.seg_size & (st.cfg.seg_size - 1)) == 0) ? (size_t)st.cfg.seg_size
                                                                                         : (size_t)BR_GB;
    st.base = (uint8_t *)br_alloc_aligned((size_t)st.total, align, st.cfg.huge_mode);
    if (st.base == NULL) {
        LOGE("allocating %.2f GiB (%s pages) failed: %s. For 2m/1g reserve a hugetlb pool first "
             "(kernel cmdline default_hugepagesz=1G hugepagesz=1G hugepages=<N>).",
             (double)st.total / (double)BR_GB, br_huge_mode_name(st.cfg.huge_mode), strerror(errno));
        return EXIT_FAILURE;
    }
    if (do_fill(&st) != 0) {
        goto out_mem;
    }
    (void)br_numa_apply("default");
    report_pool_numa(&st);
    {
        uint64_t rss_kb = 0;
        uint64_t anonhuge_kb = 0;
        if (br_proc_kb("/proc/self/smaps_rollup", "Rss:", &rss_kb) == 0) {
            LOGI("pool resident: Rss %.2f GiB", (double)rss_kb / 1024.0 / 1024.0);
        }
        if (br_proc_kb("/proc/self/smaps_rollup", "AnonHugePages:", &anonhuge_kb) == 0) {
            /* transparent huge pages in use; for hugetlb modes (2m/1g) the pool is huge-page backed by design */
            LOGI("AnonHugePages (THP in use): %.2f GiB of %.2f GiB", (double)anonhuge_kb / 1024.0 / 1024.0,
                 (double)st.total / (double)BR_GB);
        }
    }

    /* ---- 2. register the 200 segments ---- */
    if (br_dev_open(&st.dev, st.cfg.dev, st.cfg.eid_index, st.cfg.trans_mode, st.cfg.tp_type, st.cfg.priority) != 0) {
        goto out_mem;
    }
    br_dev_dump(&st.dev);
    if (st.cfg.non_pin && !st.dev.attr.dev_cap.feature.bs.non_pin) {
        LOGW("--non-pin requested but the device does not report the non_pin feature");
    }
    st.tsegs = (urma_target_seg_t **)calloc(st.cfg.segs, sizeof(urma_target_seg_t *));
    if (st.tsegs == NULL) {
        goto out_dev;
    }
    {
        uint64_t t0 = br_now_ns();
        for (i = 0; i < st.cfg.segs; i++) {
            st.tsegs[i] = br_seg_register(&st.dev, (uint64_t)(st.base + (uint64_t)i * st.cfg.seg_size),
                                          st.cfg.seg_size, st.cfg.non_pin, &st.token);
            if (st.tsegs[i] == NULL) {
                LOGE("register_seg failed for segment %u", i);
                goto out_segs;
            }
            if ((i + 1) % 20 == 0 || i + 1 == st.cfg.segs) {
                LOGI("  registered %u / %u segments (%.2f GiB)", i + 1, st.cfg.segs,
                     (double)(i + 1) * (double)st.cfg.seg_size / (double)BR_GB);
            }
        }
        LOGI("all %u segments registered in %.3f s", st.cfg.segs, (double)(br_now_ns() - t0) / 1e9);
    }

    /* ---- 3. read service: jettys + out-of-band channel ---- */
    st.jettys = (br_jetty_t *)calloc(st.cfg.jettys, sizeof(br_jetty_t));
    if (st.jettys == NULL) {
        goto out_segs;
    }
    {
        /* jettys are grouped: every group shares one jfce/jfc/jfr, each jetty keeps its own JFS */
        uint32_t per = (st.cfg.jettys_per_jfc == 0) ? st.cfg.jettys : st.cfg.jettys_per_jfc;
        uint32_t ngrp = (st.cfg.jettys + per - 1) / per;
        uint32_t gi;

        st.grps = (br_jetty_grp_t *)calloc(ngrp, sizeof(br_jetty_grp_t));
        if (st.grps == NULL) {
            goto out_jettys;
        }
        for (gi = 0; gi < ngrp; gi++) {
            uint32_t first = gi * per;
            uint32_t cnt = (st.cfg.jettys - first < per) ? st.cfg.jettys - first : per;
            uint32_t jfc_depth = cnt * 64; /* 64 completions per jetty, same budget as a private JFC */

            if (br_grp_open(&st.dev, &st.grps[gi], jfc_depth, 1) != 0) {
                LOGE("jetty group %u (jfc depth %u) creation failed", gi, jfc_depth);
                goto out_jettys;
            }
            st.ngrps = gi + 1;
            for (i = first; i < first + cnt; i++) {
                if (br_grp_add(&st.dev, &st.grps[gi], &st.jettys[i], st.cfg.jfs_depth, false) != 0) {
                    LOGE("jetty %u (group %u) creation failed", i, gi);
                    goto out_jettys;
                }
                st.njettys = i + 1;
            }
        }
        LOGI("%u jetty(s) in %u jfc group(s): %u jetty(s) per jfce/jfc/jfr, jfs depth %u each", st.cfg.jettys, ngrp,
             per, st.cfg.jfs_depth);
    }
    st.listen_fd = br_tcp_listen(st.cfg.port);
    if (st.listen_fd < 0) {
        LOGE("listen on port %u failed: %s", (unsigned)st.cfg.port, strerror(errno));
        goto out_jettys;
    }
    (void)fprintf(stderr, "%s port=%u segs=%u jettys=%u jfc_groups=%u\n", MARK_READY, (unsigned)st.cfg.port,
                  st.cfg.segs, st.cfg.jettys, st.ngrps);
    (void)fflush(stderr);

    while (!g_term) {
        int fd = accept(st.listen_fd, NULL, NULL);
        if (fd < 0) {
            if (errno == EINTR) {
                if (g_term) {
                    LOGI("terminated by signal %d", (int)g_term_sig);
                }
                continue;
            }
            LOGE("accept failed: %s", strerror(errno));
            break;
        }
        LOGI("client connected");
        (void)serve_client(fd, &st);
        (void)close(fd);
        if (st.cfg.exit_on_disconnect) {
            break;
        }
    }
    LOGI("target stopping");
    rc = EXIT_SUCCESS;

out_jettys:
    if (st.listen_fd >= 0) {
        (void)close(st.listen_fd);
    }
    for (i = 0; i < st.njettys; i++) {
        br_jetty_destroy(&st.dev, &st.jettys[i]);
    }
    for (i = 0; i < st.ngrps; i++) {
        br_grp_close(&st.dev, &st.grps[i]); /* after the jettys of the group */
    }
    free(st.grps);
    free(st.jettys);
out_segs:
    for (i = 0; i < st.cfg.segs; i++) {
        if (st.tsegs != NULL && st.tsegs[i] != NULL) {
            (void)urma_unregister_seg(st.tsegs[i]);
        }
    }
    free(st.tsegs);
out_dev:
    br_dev_close(&st.dev);
out_mem:
    if (st.base != NULL) {
        br_free_aligned(st.base, (size_t)st.total);
    }
    return rc;
}
