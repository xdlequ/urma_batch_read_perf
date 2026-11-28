// SPDX-License-Identifier: MIT
/*
 * urma_br_client.c - "client" node of the URMA batch-read performance test.
 *
 * Every request = one urma batch read = ONE urma_post_jetty_send_wr() call
 * carrying a chain of 33 urma_jfs_wr_t (URMA_OPC_READ, linked by ->next),
 * each READ pulling one 2KB value from a uniformly random position of the
 * target pool. Only the last WR of a batch asks for a completion record
 * (flag.bs.complete_enable, "cq_mod" pattern of urma_perftest), so one CR
 * per batch. JFS depth is qp_depth x 33 and completion is in-order, so the
 * in-flight accounting is exact and the SQ can never overflow.
 *
 * Threading / jetty model
 *   - one worker thread = one poll loop; every worker owns N jettys
 *     (--jettys-per-thread). By default the N jettys of a worker form ONE group:
 *     they share a single jfce/jfc/jfr and only have their own JFS, so a single
 *     urma_poll_jfc() drives all of them (completions are told apart by user_ctx).
 *     --no-share-jfc gives every jetty its own private group instead.
 *   - each worker creates its own urma objects AFTER it has been pinned, so the
 *     jetty resources, the WR templates and the registered landing buffer are
 *     allocated on the NUMA node the worker runs on (--numa auto).
 *
 * Dedicated poller mode (--poller-threads N, the brpc "shared JFC + poller"
 * model)
 *   - N process-wide groups are created in main; every jetty of every worker is
 *     spread round-robin over them (br_grp_add), so each shared JFC carries the
 *     completions of many jettys created by different workers.
 *   - one dedicated poller thread per group runs urma_poll_jfc() and pushes the
 *     harvested CRs (with the poll timestamp) into a single-producer /
 *     single-consumer ring owned by the worker that posted them. Workers never
 *     poll: they post WRs, then drain their rings. user_ctx encodes the global
 *     jetty id so the poller knows the destination worker and ring.
 *   - this keeps the polling cost off the load-generating threads and is what
 *     brpc/ubsocket does with its shared JFC and its poller bthread.
 *
 * Build: make urma_br_client
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <getopt.h>
#include <inttypes.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/mman.h>
#include <unistd.h>

#include "br_urma.h"
#include "br_util.h"

#define BR_SYNC_TIMEOUT_NS (10ull * 1000 * 1000 * 1000)
#define BR_MAX_JPT 64                /* max jettys per worker thread */
#define BR_CTX_JET_SHIFT 40          /* user_ctx = sync | global jetty id << 40 | batch seq */
#define BR_CTX_JET_MASK ((1ull << 23) - 1)
#define BR_CTX_SEQ_MASK ((1ull << 40) - 1)
#define BR_CTX_SYNC (1ull << 63)     /* set on a synchronous verification read */
#define BR_CTX_SYNC_SEQ 0x5a5a5aull
#define BR_DRAIN_BATCH 64            /* completion events consumed per (worker, poller) per round */
#define BR_RING_MIN_CAP 64u
#define BR_RING_MAX_CAP (1u << 16)
#define BR_ERR_INIT 10               /* worker could not create its urma objects */

enum cli_numa { BR_NUMA_OFF = 0, BR_NUMA_AUTO = 1, BR_NUMA_INTERLEAVE = 2 };

typedef struct cli_cfg {
    const char *dev;
    int eid_index;
    int trans_mode; /* INT_MIN = take the target's */
    int tp_type;    /* INT_MIN = take the target's */
    int priority;
    const char *server_ip;
    uint16_t port;
    uint32_t threads;
    uint32_t njet;       /* jettys per worker thread */
    bool share_jfc;     /* the jettys of one worker share jfce/jfc/jfr */
    uint32_t qp_depth;   /* in-flight batches per thread AND per jetty */
    uint32_t cq_mod;     /* one CR per cq_mod WRs, must divide BR_BATCH */
    uint32_t hot_segs;   /* values are drawn from the first hot_segs segments */
    uint32_t duration_s;
    uint32_t warmup_s;
    double target_qps;   /* 0 = closed loop */
    uint32_t verify;
    const char *cpus;
    int numa;            /* enum cli_numa */
    uint32_t pollers;    /* dedicated poller threads, 0 = poll inside the workers */
    const char *poller_cpus;
    const char *csv;
    const char *ts_file;
    uint32_t max_samples;
    bool precheck;
    bool lock_free;
} cli_cfg_t;

typedef struct remote {
    br_hello_t hello;
    br_wire_seg_t *segs;
    br_wire_jetty_t *jettys;
    uint64_t vps;        /* values per segment */
    uint64_t hot_values; /* hot_segs * vps */
} remote_t;

/* per jetty in-flight accounting of one worker */
typedef struct jet_state {
    uint32_t inflight;  /* WRs posted and not yet completed */
    uint64_t next_seq;  /* next batch to post */
    uint64_t done_seq;  /* first batch not yet completed */
} jet_state_t;

/* one completion handed from a dedicated poller thread to the owning worker */
typedef struct cr_evt {
    urma_cr_t cr;
    uint64_t tc; /* time urma_poll_jfc() returned it, used for the batch latency */
} cr_evt_t;

/* single-producer (one poller) / single-consumer (one worker) completion ring */
typedef struct cr_ring {
    cr_evt_t *ev;
    uint32_t cap;      /* power of two, > 0 */
    atomic_uint head;  /* advanced by the poller */
    atomic_uint tail;  /* advanced by the worker */
} cr_ring_t;

/* dedicated poller thread: one process-wide shared jfce/jfc/jfr */
typedef struct poller {
    int id;
    int cpu;
    pthread_t tid;
    br_jetty_grp_t grp;
    bool grp_open;
    uint64_t polled;  /* CRs harvested */
    uint64_t dropped; /* CRs dropped because their worker was already gone */
} poller_t;

typedef struct worker {
    int id;
    int cpu;
    int numa_node; /* node the worker's memory was bound to, -1 = none */
    pthread_t tid;
    atomic_int failed;
    atomic_int init_done;
    atomic_int exited;   /* worker left its poll loop; pollers may drop CRs for it */
    cr_ring_t *rings;    /* g_npollers rings, one per poller (dedicated poller mode only) */
    uint32_t njet;
    bool share_jfc;
    br_jetty_grp_t grp;  /* shared jfce/jfc/jfr of this worker's jettys (share_jfc) */
    bool grp_open;
    br_jetty_t *jets;        /* njet jettys of this worker */
    urma_target_seg_t **segs; /* hot_segs remote segments */
    uint64_t *seg_va;         /* remote va of each hot segment */
    urma_target_seg_t *lseg;  /* local registered buffer */
    uint8_t *buf;
    size_t buf_len;
    urma_jfs_wr_t *wr; /* njet * qp_depth * BR_BATCH, pre-built chains */
    urma_sge_t *src;   /* remote sges  (one per WR) */
    urma_sge_t *dst;   /* local sges   (one per WR) */
    uint64_t *t0;      /* post timestamp per (jetty, slot) */
    br_latbuf_t lat;
    uint64_t posted;         /* batches posted */
    uint64_t completed;      /* batches completed */
    uint64_t in_window;      /* batches completed inside the measurement window */
    uint64_t post_ns;        /* time spent inside urma_post_jetty_send_wr() */
    uint64_t missed_release; /* open loop: rate slots we were late for */
    uint64_t verify_fail;
    uint64_t *sec_cnt;
    unsigned __int128 *sec_sum;
    uint64_t err_code;
    uint64_t err_arg;
    br_rng_t rng;
} worker_t;

static cli_cfg_t g;
static remote_t g_remote;
static br_dev_t g_dev;
static urma_token_t g_token = { .token = BR_TOKEN };
static atomic_int g_stop;
static atomic_int g_recording;
static atomic_ullong g_t_start;
static atomic_ullong g_t_end;
static uint64_t g_rate_interval_ns; /* 0 = closed loop */
static uint32_t g_nsecs;
static uint32_t g_jfs_depth;  /* JFS depth of every jetty = qp_depth * BR_BATCH */
static uint32_t g_jfc_depth; /* JFC depth of every (shared) group */
static uint32_t g_lat_cap;
static uint32_t g_total_jettys; /* threads * njet */
static atomic_int g_go;          /* workers spin on this until everything is connected */
static worker_t *g_workers;
static poller_t *g_pollers;      /* dedicated poller threads and their shared JFCs */
static uint32_t g_npollers;      /* 0 = legacy mode: every worker polls its own JFC */
static uint32_t g_ring_cap;      /* completion events per (worker, poller) ring */
static atomic_int g_poller_stop;
static atomic_int g_poller_error; /* a poller failed (raced with a worker failure) */
static int g_errors; /* fatal conditions: worker failures, data mismatches, output errors */

/* ------------------------------------------------------------------ */
/* completion rings (single producer = poller, single consumer = worker) */
/* ------------------------------------------------------------------ */
static int ring_init(cr_ring_t *r, uint32_t cap)
{
    r->ev = (cr_evt_t *)calloc(cap, sizeof(*r->ev));
    if (r->ev == NULL) {
        return -1;
    }
    r->cap = cap;
    atomic_init(&r->head, 0);
    atomic_init(&r->tail, 0);
    return 0;
}

static void ring_free(cr_ring_t *r)
{
    free(r->ev);
    r->ev = NULL;
    r->cap = 0;
}

static inline bool ring_push(cr_ring_t *r, const urma_cr_t *cr, uint64_t tc)
{
    uint32_t h = atomic_load_explicit(&r->head, memory_order_relaxed);
    uint32_t t = atomic_load_explicit(&r->tail, memory_order_acquire);
    cr_evt_t *e;

    if (h - t >= r->cap) {
        return false;
    }
    e = &r->ev[h & (r->cap - 1)];
    e->cr = *cr;
    e->tc = tc;
    atomic_store_explicit(&r->head, h + 1, memory_order_release);
    return true;
}

static inline bool ring_pop(cr_ring_t *r, cr_evt_t *out)
{
    uint32_t t = atomic_load_explicit(&r->tail, memory_order_relaxed);
    uint32_t h = atomic_load_explicit(&r->head, memory_order_acquire);

    if (t == h) {
        return false;
    }
    *out = r->ev[t & (r->cap - 1)];
    atomic_store_explicit(&r->tail, t + 1, memory_order_release);
    return true;
}

/* after a stop request, in-flight WRs must complete within this time or the worker gives up */
#define BR_DRAIN_TIMEOUT_NS (10ull * 1000 * 1000 * 1000)

/* ------------------------------------------------------------------ */
/* args                                                               */
/* ------------------------------------------------------------------ */
static int parse_trans_mode(const char *s)
{
    if (strcmp(s, "rc") == 0) {
        return URMA_TM_RC;
    }
    if (strcmp(s, "rm") == 0) {
        return URMA_TM_RM;
    }
    return -2;
}

static int parse_tp_type(const char *s)
{
    if (strcmp(s, "rtp") == 0) {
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

static int parse_numa(const char *s)
{
    if (strcmp(s, "off") == 0) {
        return BR_NUMA_OFF;
    }
    if (strcmp(s, "auto") == 0) {
        return BR_NUMA_AUTO;
    }
    if (strcmp(s, "interleave") == 0) {
        return BR_NUMA_INTERLEAVE;
    }
    return -1;
}

static const char *numa_name(int mode)
{
    switch (mode) {
    case BR_NUMA_AUTO:
        return "auto";
    case BR_NUMA_INTERLEAVE:
        return "interleave";
    default:
        return "off";
    }
}

static void usage(const char *prog)
{
    (void)fprintf(stderr,
        "Usage: %s -S <target_ip> [options]   (run on the client node)\n"
        "\n"
        "URMA / transport (defaults: same as the target)\n"
        "  -d, --dev NAME          urma device, e.g. udma2, bonding_dev_0 (default udma2)\n"
        "  -i, --eid-index N       eid index, -1 = first one (default -1)\n"
        "  -m, --trans-mode M      rc | rm (default: target's mode)\n"
        "  -t, --tp-type T         rtp | ctp | utp (default: target's type)\n"
        "  -O, --priority N        JFS priority 0..15, -1 = auto (default -1)\n"
        "  -S, --server IP         target out-of-band IPv4 address (required)\n"
        "  -p, --port N            target out-of-band TCP port (default 18515)\n"
        "\n"
        "Load shape\n"
        "  -T, --threads N         worker threads (poll loops), default 8\n"
        "      --jettys-per-thread N  jettys driven by one worker (default 1); total = threads x N,\n"
        "                          every jetty: qp_depth in-flight batches, JFS depth = qp_depth x 33\n"
        "      --no-share-jfc     every jetty gets its own jfce/jfc/jfr (default: the jettys of one\n"
        "                          worker share one jfce/jfc/jfr and a single poll loop)\n"
        "      --poller-threads N harvest completions on N dedicated poller threads (default 1 = the\n"
        "                          brpc shared-JFC + poller model). Every poller owns one process-wide\n"
        "                          shared jfce/jfc/jfr; all jettys are spread round-robin over them and\n"
        "                          the workers only post WRs and consume the delivered completions.\n"
        "                          0 = legacy: every worker polls the JFC of its own jettys\n"
        "                          (--no-share-jfc also disables the dedicated pollers)\n"
        "      --poller-cpus LIST pin poller i to LIST[i %% n], e.g. \"8-15\" (default: none)\n"
        "  -q, --qp-depth N        max in-flight batches per thread and per jetty (default 8)\n"
        "  -Q, --cq-mod N          generate one CR per N WRs; one of 1, 3, 11, 33 (default 33)\n"
        "  -H, --hot-segs N        draw values from the first N target segments\n"
        "                          (default: all segments reported by the target)\n"
        "  -w, --warmup S          warm-up seconds, excluded from statistics (default 10)\n"
        "  -D, --duration S        measurement window in seconds (default 60)\n"
        "  -R, --target-qps Q      open loop: pace to Q batches/s in total, 0 = closed loop (default 0)\n"
        "      --cpus LIST         pin worker i to LIST[i %% n], e.g. \"0-7\" or \"0-3,32-35\" (default: none)\n"
        "      --numa MODE         off | auto | interleave (default off). auto: bind the memory of each\n"
        "                          worker to the NUMA node of its pinned cpu (needs --cpus); interleave:\n"
        "                          spread it over all nodes. Applies to jettys, WR templates and the\n"
        "                          registered landing buffer, which are created by the worker itself.\n"
        "      --lock-free         create JFS with flag.bs.lock_free (single thread per JFS)\n"
        "\n"
        "Checks and output\n"
        "      --verify N          after the run, read N values and compare with the expected content\n"
        "                          (default 64, 0 = skip)\n"
        "      --no-precheck       skip the 16-value read check done by every jetty before the run\n"
        "      --csv FILE          append one summary row to FILE (header added when new)\n"
        "      --ts-file FILE      write per-second QPS / average latency to FILE\n"
        "      --max-samples N     latency samples kept in memory for percentiles, total (default %u)\n"
        "\n"
        "  -v, --verbose           debug logging\n"
        "  -h, --help              this help\n",
        prog, 20000000u);
}

static int parse_args(cli_cfg_t *c, int argc, char **argv)
{
    static const struct option opts[] = {
        { "dev", required_argument, NULL, 'd' },
        { "eid-index", required_argument, NULL, 'i' },
        { "trans-mode", required_argument, NULL, 'm' },
        { "tp-type", required_argument, NULL, 't' },
        { "priority", required_argument, NULL, 'O' },
        { "server", required_argument, NULL, 'S' },
        { "port", required_argument, NULL, 'p' },
        { "threads", required_argument, NULL, 'T' },
        { "qp-depth", required_argument, NULL, 'q' },
        { "cq-mod", required_argument, NULL, 'Q' },
        { "hot-segs", required_argument, NULL, 'H' },
        { "warmup", required_argument, NULL, 'w' },
        { "duration", required_argument, NULL, 'D' },
        { "target-qps", required_argument, NULL, 'R' },
        { "cpus", required_argument, NULL, 1000 },
        { "lock-free", no_argument, NULL, 1001 },
        { "verify", required_argument, NULL, 1002 },
        { "no-precheck", no_argument, NULL, 1003 },
        { "csv", required_argument, NULL, 1004 },
        { "ts-file", required_argument, NULL, 1005 },
        { "max-samples", required_argument, NULL, 1006 },
        { "jettys-per-thread", required_argument, NULL, 1007 },
        { "no-share-jfc", no_argument, NULL, 1008 },
        { "numa", required_argument, NULL, 1009 },
        { "poller-threads", required_argument, NULL, 1010 },
        { "poller-cpus", required_argument, NULL, 1011 },
        { "verbose", no_argument, NULL, 'v' },
        { "help", no_argument, NULL, 'h' },
        { NULL, 0, NULL, 0 },
    };
    int opt;

    (void)memset(c, 0, sizeof(*c));
    c->dev = "udma2";
    c->eid_index = -1;
    c->trans_mode = INT32_MIN;
    c->tp_type = INT32_MIN;
    c->priority = -1;
    c->port = 18515;
    c->threads = 8;
    c->njet = 1;
    c->share_jfc = true;
    c->pollers = 1; /* brpc-style shared JFC + dedicated poller is the default */
    c->qp_depth = 8;
    c->cq_mod = BR_BATCH;
    c->hot_segs = 0; /* = all */
    c->duration_s = 60;
    c->warmup_s = 10;
    c->target_qps = 0;
    c->verify = 64;
    c->max_samples = 20000000;
    c->precheck = true;
    c->numa = BR_NUMA_OFF;

    while ((opt = getopt_long(argc, argv, "d:i:m:t:O:S:p:T:q:Q:H:w:D:R:vh", opts, NULL)) != -1) {
        switch (opt) {
        case 'd':
            c->dev = optarg;
            break;
        case 'i':
            c->eid_index = atoi(optarg);
            break;
        case 'm':
            c->trans_mode = parse_trans_mode(optarg);
            break;
        case 't':
            c->tp_type = parse_tp_type(optarg);
            break;
        case 'O':
            c->priority = atoi(optarg);
            break;
        case 'S':
            c->server_ip = optarg;
            break;
        case 'p':
            c->port = (uint16_t)strtoul(optarg, NULL, 0);
            break;
        case 'T':
            c->threads = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'q':
            c->qp_depth = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'Q':
            c->cq_mod = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'H':
            c->hot_segs = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'w':
            c->warmup_s = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'D':
            c->duration_s = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 'R':
            c->target_qps = strtod(optarg, NULL);
            break;
        case 1000:
            c->cpus = optarg;
            break;
        case 1001:
            c->lock_free = true;
            break;
        case 1002:
            c->verify = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1003:
            c->precheck = false;
            break;
        case 1004:
            c->csv = optarg;
            break;
        case 1005:
            c->ts_file = optarg;
            break;
        case 1006:
            c->max_samples = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1007:
            c->njet = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1008:
            c->share_jfc = false;
            break;
        case 1009:
            c->numa = parse_numa(optarg);
            if (c->numa < 0) {
                (void)fprintf(stderr, "--numa must be off, auto or interleave\n");
                return -1;
            }
            break;
        case 1010:
            c->pollers = (uint32_t)strtoul(optarg, NULL, 0);
            break;
        case 1011:
            c->poller_cpus = optarg;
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
    if (optind != argc) {
        return -1;
    }
    if (c->server_ip == NULL || c->threads == 0 || c->threads > 4096 || c->njet == 0 || c->njet > BR_MAX_JPT ||
        c->threads > UINT32_MAX / c->njet || c->qp_depth == 0 || c->max_samples == 0 || c->trans_mode == -2 ||
        c->tp_type == -2 || c->priority < -1 || c->priority > 15 || c->target_qps < 0 || c->pollers > 64) {
        return -1;
    }
    if (BR_BATCH % c->cq_mod != 0) {
        (void)fprintf(stderr, "--cq-mod must divide %d (1, 3, 11 or %d)\n", BR_BATCH, BR_BATCH);
        return -1;
    }
    return 0;
}

/* ------------------------------------------------------------------ */
/* worker resources                                                   */
/* ------------------------------------------------------------------ */
/* global jetty id = worker id * jettys-per-thread + jetty of that worker */
static uint64_t batch_ctx(uint32_t gjet, uint64_t seq)
{
    return ((uint64_t)gjet << BR_CTX_JET_SHIFT) | (seq & BR_CTX_SEQ_MASK);
}

static void template_init(const worker_t *w)
{
    const uint32_t vs = g_remote.hello.value_size;
    uint32_t jet;
    uint32_t slot;
    uint32_t k;

    for (jet = 0; jet < w->njet; jet++) {
        for (slot = 0; slot < g.qp_depth; slot++) {
            for (k = 0; k < BR_BATCH; k++) {
                uint32_t idx = (jet * g.qp_depth + slot) * BR_BATCH + k;
                w->wr[idx].opcode = URMA_OPC_READ;
                w->wr[idx].flag.value = 0; /* default place/comp order: in-order completion */
                w->wr[idx].flag.bs.complete_enable =
                    ((k + 1) % g.cq_mod == 0) ? URMA_COMPLETE_ENABLE : URMA_COMPLETE_DISABLE;
                w->wr[idx].tjetty = w->jets[jet].tjetty;
                w->wr[idx].user_ctx = 0;
                w->wr[idx].rw.src.sge = &w->src[idx];
                w->wr[idx].rw.src.num_sge = 1; /* READ: exactly one remote sge */
                w->wr[idx].rw.dst.sge = &w->dst[idx];
                w->wr[idx].rw.dst.num_sge = 1;
                w->wr[idx].rw.target_hint = 0;
                w->wr[idx].rw.notify_data = 0;
                w->wr[idx].next = (k + 1 < BR_BATCH) ? &w->wr[idx + 1] : NULL;
                w->src[idx].len = vs;
                w->src[idx].tseg = NULL; /* filled per batch */
                w->src[idx].user_tseg = NULL;
                w->dst[idx].addr = (uint64_t)(w->buf + (size_t)idx * vs);
                w->dst[idx].len = vs;
                w->dst[idx].tseg = w->lseg;
                w->dst[idx].user_tseg = NULL;
            }
        }
    }
}

static inline void prepare_batch(worker_t *w, uint32_t base, uint64_t seq, uint32_t jet)
{
    const uint32_t vs = g_remote.hello.value_size;
    const uint64_t vps = g_remote.vps;
    urma_jfs_wr_t *wr = &w->wr[base * BR_BATCH];
    urma_sge_t *src = &w->src[base * BR_BATCH];
    uint32_t k;

    for (k = 0; k < BR_BATCH; k++) {
        uint64_t vidx = br_rng_below(&w->rng, g_remote.hot_values);
        uint32_t seg = (uint32_t)(vidx / vps);
        src[k].addr = w->seg_va[seg] + (vidx - (uint64_t)seg * vps) * vs;
        src[k].tseg = w->segs[seg];
        wr[k].user_ctx = batch_ctx((uint32_t)w->id * w->njet + jet, seq);
    }
}

/*
 * Runs INSIDE the worker thread, after pinning and the NUMA memory policy were applied,
 * so that everything allocated here lands on the worker's node.
 */
static int worker_resources(worker_t *w)
{
    const uint32_t vs = g_remote.hello.value_size;
    const size_t nwr = (size_t)w->njet * g.qp_depth * BR_BATCH;
    uint32_t k;
    uint32_t i;

    atomic_init(&w->failed, 0);
    w->jets = (br_jetty_t *)calloc(w->njet, sizeof(br_jetty_t));
    w->segs = (urma_target_seg_t **)calloc(g.hot_segs, sizeof(urma_target_seg_t *));
    w->seg_va = (uint64_t *)calloc(g.hot_segs, sizeof(uint64_t));
    w->buf_len = nwr * vs;
    w->wr = (urma_jfs_wr_t *)calloc(nwr, sizeof(urma_jfs_wr_t));
    w->src = (urma_sge_t *)calloc(nwr, sizeof(urma_sge_t));
    w->dst = (urma_sge_t *)calloc(nwr, sizeof(urma_sge_t));
    w->t0 = (uint64_t *)calloc((size_t)w->njet * g.qp_depth, sizeof(uint64_t));
    w->sec_cnt = (uint64_t *)calloc(g_nsecs, sizeof(uint64_t));
    w->sec_sum = (unsigned __int128 *)calloc(g_nsecs, sizeof(unsigned __int128));
    if (w->jets == NULL || w->segs == NULL || w->seg_va == NULL || w->wr == NULL || w->src == NULL ||
        w->dst == NULL || w->t0 == NULL || w->sec_cnt == NULL || w->sec_sum == NULL ||
        br_latbuf_init(&w->lat, g_lat_cap) != 0) {
        LOGE("worker %d: out of memory", w->id);
        return -1;
    }
    if (g_npollers != 0) {
        /* one ring per poller; the poller produces, this worker consumes */
        w->rings = (cr_ring_t *)calloc(g_npollers, sizeof(cr_ring_t));
        if (w->rings == NULL) {
            LOGE("worker %d: out of memory for the completion rings", w->id);
            return -1;
        }
        for (k = 0; k < g_npollers; k++) {
            if (ring_init(&w->rings[k], g_ring_cap) != 0) {
                LOGE("worker %d: out of memory for the completion rings", w->id);
                return -1;
            }
        }
    }
    for (i = 0; i < g.hot_segs; i++) {
        w->segs[i] = br_seg_import(&g_dev, &g_remote.segs[i], &g_token);
        if (w->segs[i] == NULL) {
            return -1;
        }
        w->seg_va[i] = g_remote.segs[i].va;
    }
    if (g_npollers == 0 && w->share_jfc) {
        if (br_grp_open(&g_dev, &w->grp, g_jfc_depth, 1) != 0) {
            return -1;
        }
        w->grp_open = true;
    }
    for (k = 0; k < w->njet; k++) {
        if (g_npollers != 0) {
            /* dedicated poller mode: the jetty joins one of the process-wide shared JFCs */
            uint32_t gp = ((uint32_t)w->id * w->njet + k) % g_npollers;
            if (br_grp_add(&g_dev, &g_pollers[gp].grp, &w->jets[k], g_jfs_depth, g.lock_free) != 0) {
                return -1;
            }
        } else if (w->share_jfc) {
            if (br_grp_add(&g_dev, &w->grp, &w->jets[k], g_jfs_depth, g.lock_free) != 0) {
                return -1;
            }
        } else if (br_jetty_create(&g_dev, &w->jets[k], g_jfs_depth, g_jfc_depth, 1, g.lock_free) != 0) {
            return -1;
        }
    }
    w->buf = (uint8_t *)br_alloc_aligned(w->buf_len + BR_PAGE, BR_PAGE, BR_HUGE_NONE);
    if (w->buf == NULL) {
        LOGE("worker %d: local buffer allocation failed", w->id);
        return -1;
    }
    w->lseg = br_seg_register(&g_dev, (uint64_t)(uintptr_t)w->buf, (uint64_t)w->buf_len, false, &g_token);
    if (w->lseg == NULL) {
        return -1;
    }
    template_init(w);
    return 0;
}

static void worker_destroy(worker_t *w)
{
    uint32_t i;

    if (w->jets != NULL) {
        for (i = 0; i < w->njet; i++) {
            br_jetty_destroy(&g_dev, &w->jets[i]);
        }
    }
    if (w->grp_open) {
        br_grp_close(&g_dev, &w->grp); /* must follow br_jetty_destroy() of every jetty */
        w->grp_open = false;
    }
    if (w->lseg != NULL) {
        (void)urma_unregister_seg(w->lseg);
        w->lseg = NULL;
    }
    for (i = 0; i < g.hot_segs; i++) {
        if (w->segs != NULL && w->segs[i] != NULL) {
            (void)urma_unimport_seg(w->segs[i]);
        }
    }
    if (w->buf != NULL) {
        br_free_aligned(w->buf, w->buf_len + BR_PAGE);
    }
    free(w->jets);
    free(w->segs);
    free(w->seg_va);
    free(w->wr);
    free(w->src);
    free(w->dst);
    free(w->t0);
    free(w->sec_cnt);
    free(w->sec_sum);
    if (w->rings != NULL) {
        for (i = 0; i < g_npollers; i++) {
            ring_free(&w->rings[i]);
        }
        free(w->rings);
        w->rings = NULL;
    }
    br_latbuf_free(&w->lat);
}

/* ------------------------------------------------------------------ */
/* synchronous read + content check (precheck / post-verify)          */
/* ------------------------------------------------------------------ */
/* reads `count` values one by one through jetty number `jet` of worker w */
static int sync_read_check(worker_t *w, uint32_t jet, uint32_t count, uint64_t *fails)
{
    const uint32_t vs = g_remote.hello.value_size;
    urma_jfs_wr_t *wr = &w->wr[(jet * g.qp_depth) * BR_BATCH];
    urma_sge_t *src = &w->src[(jet * g.qp_depth) * BR_BATCH];
    urma_sge_t *dst = &w->dst[(jet * g.qp_depth) * BR_BATCH];
    uint8_t *landing = w->buf + (size_t)(jet * g.qp_depth) * BR_BATCH * vs;
    uint8_t *tmp = (uint8_t *)malloc(vs);
    const uint32_t gjet = (uint32_t)w->id * w->njet + jet;
    const uint32_t owner = (g_npollers != 0) ? (gjet % g_npollers) : 0;
    urma_cr_t cr = {0};
    uint32_t k;

    *fails = 0;
    if (tmp == NULL) {
        return -1;
    }
    for (k = 0; k < count; k++) {
        uint64_t vidx = br_rng_below(&w->rng, g_remote.hot_values);
        uint32_t seg = (uint32_t)(vidx / g_remote.vps);
        uint64_t t0;
        urma_jfs_wr_t *bad = NULL;

        src[0].addr = w->seg_va[seg] + (vidx - (uint64_t)seg * g_remote.vps) * vs;
        src[0].tseg = w->segs[seg];
        dst[0].addr = (uint64_t)(uintptr_t)landing;
        wr[0].flag.value = 0;
        wr[0].flag.bs.complete_enable = URMA_COMPLETE_ENABLE;
        wr[0].user_ctx = BR_CTX_SYNC | ((uint64_t)gjet << BR_CTX_JET_SHIFT) | BR_CTX_SYNC_SEQ;
        wr[0].next = NULL;
        (void)memset(landing, 0, vs);
        t0 = br_now_ns();
        if (urma_post_jetty_send_wr(w->jets[jet].jetty, wr, &bad) != URMA_SUCCESS) {
            LOGE("worker %d jetty %u: post of verification read failed", w->id, jet);
            goto fail;
        }
        if (g_npollers != 0) {
            /* a dedicated poller harvests the shared JFC and queues the CR in our ring */
            cr_evt_t ev;
            bool got = false;
            for (;;) {
                while (ring_pop(&w->rings[owner], &ev)) {
                    if ((ev.cr.user_ctx & BR_CTX_SYNC) != 0) {
                        cr = ev.cr;
                        got = true;
                        break;
                    }
                }
                if (got) {
                    break;
                }
                if (br_now_ns() - t0 > BR_SYNC_TIMEOUT_NS) {
                    LOGE("worker %d jetty %u: verification read timed out after 10 s (seg %u, vidx %" PRIu64 ")",
                         w->id, jet, seg, vidx);
                    goto fail;
                }
                br_cpu_relax();
            }
        } else {
            for (;;) {
                int n = urma_poll_jfc(w->jets[jet].jfc, 1, &cr);
                if (n < 0) {
                    LOGE("worker %d jetty %u: urma_poll_jfc failed during verification", w->id, jet);
                    goto fail;
                }
                if (n > 0) {
                    if ((cr.user_ctx & BR_CTX_SYNC) != 0) {
                        break;
                    }
                    continue;
                }
                if (br_now_ns() - t0 > BR_SYNC_TIMEOUT_NS) {
                    LOGE("worker %d jetty %u: verification read timed out after 10 s (seg %u, vidx %" PRIu64 ")",
                         w->id, jet, seg, vidx);
                    goto fail;
                }
                br_cpu_relax();
            }
        }
        if (cr.status != URMA_CR_SUCCESS) {
            LOGE("worker %d jetty %u: verification read completed with CR status %d", w->id, jet, (int)cr.status);
            goto fail;
        }
        if (br_value_check(landing, vs, g_remote.hello.seed, vidx, tmp) != 0) {
            (*fails)++;
            if (*fails <= 4) {
                LOGE("worker %d jetty %u: DATA MISMATCH seg=%u vidx=%" PRIu64 " remote_addr=0x%" PRIx64, w->id, jet,
                     seg, vidx, src[0].addr);
            }
        }
    }
    template_init(w);
    free(tmp);
    return 0;

fail:
    template_init(w);
    free(tmp);
    return -1;
}

/* ------------------------------------------------------------------ */
/* worker thread                                                      */
/* ------------------------------------------------------------------ */
static void worker_fail(worker_t *w, int code, uint64_t arg, const char *why)
{
    if (atomic_exchange(&w->failed, 1) == 0) {
        w->err_code = (uint64_t)code;
        w->err_arg = arg;
        LOGE("worker %d: %s (code=%d arg=0x%" PRIx64 "), stopping the test", w->id, why, code, arg);
        atomic_store(&g_stop, 1);
    }
}

/* pin the worker and apply the NUMA memory policy; called first in the worker thread */
static void worker_locality(worker_t *w)
{
    if (w->cpu >= 0) {
        if (br_thread_set_affinity(&w->cpu, 1) != 0) {
            LOGW("worker %d: failed to pin to cpu %d", w->id, w->cpu);
            w->cpu = -1;
        }
    }
    w->numa_node = -1;
    if (g.numa == BR_NUMA_AUTO) {
        if (w->cpu < 0) {
            LOGI("worker %d: --numa auto without --cpus, memory policy left unchanged", w->id);
        } else {
            w->numa_node = br_numa_cpu_node(w->cpu);
            if (w->numa_node < 0) {
                LOGW("worker %d: NUMA node of cpu %d unknown, memory policy left unchanged", w->id, w->cpu);
            } else if (br_mempolicy_set(&w->numa_node, 1) != 0) {
                LOGW("worker %d: bind to NUMA node %d failed: %s", w->id, w->numa_node, strerror(errno));
                w->numa_node = -1;
            }
        }
    } else if (g.numa == BR_NUMA_INTERLEAVE) {
        int nodes[BR_MAX_NUMA_NODES];
        int n = br_numa_node_list(nodes, BR_MAX_NUMA_NODES);
        if (n <= 1) {
            LOGI("worker %d: %d NUMA node(s) found, interleave has no effect", w->id, n);
        } else if (br_mempolicy_set(nodes, n) != 0) {
            LOGW("worker %d: interleave memory policy failed: %s", w->id, strerror(errno));
        } else {
            LOGI("worker %d: memory interleaved over %d NUMA node(s)", w->id, n);
        }
    }
    if (w->numa_node >= 0) {
        LOGI("worker %d: pinned to cpu %d, memory bound to NUMA node %d", w->id, w->cpu, w->numa_node);
    }
}

static uint64_t inflight_sum(const jet_state_t *js, uint32_t njet)
{
    uint64_t sum = 0;
    uint32_t j;

    for (j = 0; j < njet; j++) {
        sum += js[j].inflight;
    }
    return sum;
}

/*
 * Handle n completion records polled at time tc. jfixed >= 0: all CRs belong to that jetty
 * (private JFC); otherwise the jetty is taken from user_ctx (shared JFC).
 * Returns the number of WRs retired.
 */
static uint64_t process_crs(worker_t *w, jet_state_t *js, const urma_cr_t *cr, int n, int jfixed, uint64_t tc)
{
    const uint32_t batch = BR_BATCH;
    const uint32_t cq_mod = g.cq_mod;
    const uint32_t nslots = g.qp_depth;
    const uint64_t nsecs = g_nsecs;
    bool rec = atomic_load_explicit(&g_recording, memory_order_relaxed) != 0;
    uint64_t retired = 0;
    int i;

    for (i = 0; i < n; i++) {
        uint64_t seq = cr[i].user_ctx & BR_CTX_SEQ_MASK;
        uint32_t j;
        uint64_t new_done;
        jet_state_t *s;

        if (cr[i].status != URMA_CR_SUCCESS) {
            worker_fail(w, 3, (uint64_t)cr[i].status, "completion record with error status");
            return retired;
        }
        if (jfixed >= 0) {
            j = (uint32_t)jfixed;
        } else {
            /* shared JFC: user_ctx carries the global jetty id, map it back to this worker */
            uint32_t gjet = (uint32_t)((cr[i].user_ctx >> BR_CTX_JET_SHIFT) & BR_CTX_JET_MASK);
            uint32_t base = (uint32_t)w->id * w->njet;
            if (gjet < base || gjet - base >= w->njet) {
                worker_fail(w, 4, cr[i].user_ctx, "completion record of an unknown jetty");
                return retired;
            }
            j = gjet - base;
        }
        s = &js[j];
        /* in-order completion: the CR must be exactly the next batch of this jetty */
        if (seq != s->done_seq || seq >= s->next_seq) {
            worker_fail(w, 4, cr[i].user_ctx, "unexpected completion record (user_ctx out of order)");
            return retired;
        }
        if (s->inflight < cq_mod) {
            worker_fail(w, 5, cr[i].user_ctx, "completion accounting underflow");
            return retired;
        }
        s->inflight -= cq_mod; /* every CR stands for cq_mod completed WRs */
        retired += cq_mod;
        new_done = (s->next_seq * batch - s->inflight) / batch;
        while (s->done_seq < new_done) {
            uint32_t slot = (uint32_t)(s->done_seq % nslots);
            uint64_t lat = tc - w->t0[j * nslots + slot];
            if (rec) {
                uint64_t t_start = atomic_load_explicit(&g_t_start, memory_order_acquire);
                uint64_t t_end = atomic_load_explicit(&g_t_end, memory_order_acquire);
                if (tc >= t_start && tc < t_end) {
                    uint64_t sec = (tc - t_start) / 1000000000ull;
                    br_latbuf_add(&w->lat, lat);
                    w->in_window++;
                    if (sec < nsecs) {
                        w->sec_cnt[sec]++;
                        w->sec_sum[sec] += lat;
                    }
                }
            }
            s->done_seq++;
        }
    }
    return retired;
}

/* consume events delivered by one poller (each event keeps its own poll timestamp) */
static uint64_t process_evts(worker_t *w, jet_state_t *js, const cr_evt_t *ev, int n)
{
    uint64_t retired = 0;
    int i;

    for (i = 0; i < n; i++) {
        retired += process_crs(w, js, &ev[i].cr, 1, -1, ev[i].tc);
        if (atomic_load(&w->failed) != 0) {
            break;
        }
    }
    return retired;
}

/*
 * Dedicated poller thread: the ONLY consumer of one process-wide shared JFC.
 * It harvests completions and hands them to the worker that posted the batch,
 * exactly like brpc's UbsEventDispatcher bthread does for its shared JFC.
 */
static void *poller_main(void *arg)
{
    poller_t *p = (poller_t *)arg;
    urma_cr_t cr[BR_POLL_CR_MAX];
    uint64_t idle = 0;
    uint32_t i;

    if (p->cpu >= 0 && br_thread_set_affinity(&p->cpu, 1) != 0) {
        LOGW("poller %d: failed to pin to cpu %d", p->id, p->cpu);
        p->cpu = -1;
    }
    while (!atomic_load_explicit(&g_poller_stop, memory_order_relaxed)) {
        int n = urma_poll_jfc(p->grp.jfc, BR_POLL_CR_MAX, cr);
        uint64_t tc = br_now_ns();

        if (n < 0) {
            LOGE("poller %d: urma_poll_jfc failed", p->id);
            atomic_store(&g_poller_error, 1);
            atomic_store(&g_stop, 1);
            break;
        }
        if (n > 0) {
            idle = 0;
            for (i = 0; i < (uint32_t)n; i++) {
                uint32_t gjet = (uint32_t)((cr[i].user_ctx >> BR_CTX_JET_SHIFT) & BR_CTX_JET_MASK);
                uint32_t wi;
                worker_t *w;

                if (gjet >= g_total_jettys) {
                    LOGE("poller %d: completion for unknown jetty %u", p->id, gjet);
                    atomic_store(&g_poller_error, 1);
                    atomic_store(&g_stop, 1);
                    return NULL;
                }
                wi = gjet / g.njet;
                w = &g_workers[wi];
                if (w->rings == NULL) {
                    LOGE("poller %d: worker %u has no completion ring", p->id, wi);
                    atomic_store(&g_poller_error, 1);
                    atomic_store(&g_stop, 1);
                    return NULL;
                }
                while (!ring_push(&w->rings[p->id], &cr[i], tc)) {
                    if (atomic_load_explicit(&w->exited, memory_order_acquire) != 0) {
                        if (p->dropped++ == 0) {
                            LOGW("poller %d: worker %u is gone, dropping its completions", p->id, wi);
                        }
                        break;
                    }
                    br_cpu_relax();
                }
            }
            p->polled += (uint64_t)n;
        } else if (++idle > 100000) {
            /* no traffic for a while: do not burn a full core, wake up in 50 us */
            (void)br_sleep_until_ns(br_now_ns() + 50000);
            idle = 0;
        } else {
            br_cpu_relax();
        }
    }
    return NULL;
}

static void *worker_main(void *arg)
{
    worker_t *w = (worker_t *)arg;
    urma_cr_t cr[BR_POLL_CR_MAX];
    cr_evt_t ev[BR_DRAIN_BATCH];
    jet_state_t js[BR_MAX_JPT];
    const uint32_t batch = BR_BATCH;
    const uint32_t depth = g.qp_depth * BR_BATCH; /* == JFS depth of every jetty */
    const uint32_t nslots = g.qp_depth;
    const uint32_t njet = w->njet;
    uint32_t next_jet = 0;
    uint64_t next_release = 0;
    uint64_t stop_seen_ns = 0;
    uint64_t inflight;
    uint32_t j;

    worker_locality(w);
    (void)memset(js, 0, sizeof(js));
    if (worker_resources(w) != 0) {
        worker_fail(w, BR_ERR_INIT, 0, "resource creation failed");
        atomic_store(&w->init_done, 1);
        atomic_store(&w->exited, 1);
        return NULL;
    }
    atomic_store(&w->init_done, 1);
    /* released by main once every worker is connected and checked (or told to give up) */
    while (!atomic_load_explicit(&g_go, memory_order_acquire)) {
        if (atomic_load_explicit(&g_stop, memory_order_relaxed)) {
            goto out;
        }
        br_cpu_relax();
    }
    next_release = br_now_ns();

    while (!(atomic_load_explicit(&g_stop, memory_order_relaxed) && inflight_sum(js, njet) == 0)) {
        bool idle = true;

        if (atomic_load_explicit(&g_stop, memory_order_relaxed) && stop_seen_ns == 0) {
            stop_seen_ns = br_now_ns();
        }
        /* ---- post: keep the JFS of every jetty filled up to depth ---- */
        if (!atomic_load_explicit(&g_stop, memory_order_relaxed)) {
            for (;;) {
                uint32_t posted_round = 0;

                for (j = 0; j < njet; j++) {
                    uint32_t jet = next_jet;
                    jet_state_t *s = &js[jet];
                    urma_jfs_wr_t *bad = NULL;
                    urma_status_t ret;
                    uint64_t t0;
                    uint64_t t1;

                    next_jet = (next_jet + 1) % njet;
                    if (s->inflight + batch > depth) {
                        continue;
                    }
                    if (g_rate_interval_ns != 0) {
                        uint64_t now = br_now_ns();
                        if (now < next_release) {
                            goto do_poll; /* not yet released, poll meanwhile */
                        }
                        if (next_release + g_rate_interval_ns < now) {
                            w->missed_release++; /* fell behind the target rate */
                            next_release = now;
                        }
                        next_release += g_rate_interval_ns;
                    }
                    prepare_batch(w, jet * nslots + (uint32_t)(s->next_seq % nslots), s->next_seq, jet);
                    t0 = br_now_ns();
                    ret = urma_post_jetty_send_wr(w->jets[jet].jetty,
                                                  &w->wr[(jet * nslots + (uint32_t)(s->next_seq % nslots)) * batch],
                                                  &bad);
                    t1 = br_now_ns();
                    w->post_ns += t1 - t0;
                    if (ret != URMA_SUCCESS) {
                        /* cannot happen while inflight + batch <= depth: fail fast */
                        worker_fail(w, 1, (uint64_t)(int64_t)ret, "urma_post_jetty_send_wr failed");
                        goto out;
                    }
                    w->t0[jet * nslots + (uint32_t)(s->next_seq % nslots)] = t0;
                    s->inflight += batch;
                    s->next_seq++;
                    w->posted++;
                    posted_round++;
                    idle = false;
                }
                if (posted_round == 0 || atomic_load_explicit(&g_stop, memory_order_relaxed)) {
                    break; /* every JFS is full (or stop): poll for completions */
                }
            }
        }

do_poll:
        /* ---- drain completions delivered by the dedicated pollers ---- */
        if (w->rings != NULL) {
            uint32_t p;

            for (p = 0; p < g_npollers; p++) {
                uint32_t cnt = 0;

                while (cnt < BR_DRAIN_BATCH && ring_pop(&w->rings[p], &ev[cnt])) {
                    cnt++;
                }
                if (cnt > 0) {
                    (void)process_evts(w, js, ev, (int)cnt);
                    if (atomic_load(&w->failed) != 0) {
                        goto out;
                    }
                    idle = false;
                }
            }
        } else if (w->share_jfc) {
            int n = urma_poll_jfc(w->jets[0].jfc, BR_POLL_CR_MAX, cr);
            if (n < 0) {
                worker_fail(w, 2, 0, "urma_poll_jfc failed");
                goto out;
            }
            if (n > 0) {
                (void)process_crs(w, js, cr, n, -1, br_now_ns());
                if (atomic_load(&w->failed) != 0) {
                    goto out;
                }
                idle = false;
            }
        } else {
            for (j = 0; j < njet; j++) {
                int n = urma_poll_jfc(w->jets[j].jfc, BR_POLL_CR_MAX, cr);
                if (n < 0) {
                    worker_fail(w, 2, 0, "urma_poll_jfc failed");
                    goto out;
                }
                if (n > 0) {
                    (void)process_crs(w, js, cr, n, (int)j, br_now_ns());
                    if (atomic_load(&w->failed) != 0) {
                        goto out;
                    }
                    idle = false;
                }
            }
        }
        inflight = inflight_sum(js, njet);
        {
            uint64_t done = 0;
            for (j = 0; j < njet; j++) {
                done += js[j].done_seq;
            }
            w->completed = done;
        }

        if (idle) {
            if (stop_seen_ns != 0 && br_now_ns() - stop_seen_ns > BR_DRAIN_TIMEOUT_NS) {
                worker_fail(w, 6, inflight, "in-flight WRs did not complete within 10 s after the stop request");
                goto out;
            }
            if (inflight == 0 && g_rate_interval_ns != 0) {
                uint64_t now = br_now_ns();
                if (next_release > now + 50000) {
                    (void)br_sleep_until_ns(next_release - 20000); /* wake up 20us before release */
                }
            }
            br_cpu_relax();
        }
    }

out:
    {
        uint64_t done = 0;
        for (j = 0; j < njet; j++) {
            done += js[j].done_seq;
        }
        w->completed = done;
    }
    atomic_store(&w->exited, 1);
    return NULL;
}

/* ------------------------------------------------------------------ */
/* out-of-band exchange                                               */
/* ------------------------------------------------------------------ */
static int exchange_pool_info(int fd)
{
    remote_t *r = &g_remote;
    size_t seg_bytes;
    size_t jetty_bytes;

    br_req_t req;
    (void)memset(&req, 0, sizeof(req));
    req.magic = BR_PROTO_MAGIC;
    req.version = BR_PROTO_VERSION;
    req.jetty_cnt = g_total_jettys; /* threads x jettys-per-thread */
    if (br_tcp_send_all(fd, &req, sizeof(req)) != 0 || br_tcp_recv_all(fd, &r->hello, sizeof(r->hello)) != 0) {
        LOGE("failed to exchange request/hello with the target: %s", strerror(errno));
        return -1;
    }
    if (r->hello.magic != BR_PROTO_MAGIC || r->hello.version != BR_PROTO_VERSION) {
        LOGE("bad hello from target (magic 0x%x version %u)", r->hello.magic, r->hello.version);
        return -1;
    }
    if (r->hello.seg_cnt == 0 || r->hello.jetty_cnt != g_total_jettys || r->hello.value_size == 0 ||
        r->hello.seg_size < r->hello.value_size || r->hello.trans_mode > UINT16_MAX || r->hello.tp_type > 256) {
        LOGE("inconsistent hello: seg_cnt=%u jetty_cnt=%u value_size=%u seg_size=%" PRIu64, r->hello.seg_cnt,
             r->hello.jetty_cnt, r->hello.value_size, r->hello.seg_size);
        return -1;
    }
    /* target in touch/none mode does not generate deterministic value content */
    if ((r->hello.reserved & 0xffu) != 0u) {
        if (g.precheck || g.verify != 0) {
            LOGI("target fast-init mode %u: value contents are not generated, skipping precheck/verification",
                 r->hello.reserved & 0xffu);
        }
        g.precheck = false;
        g.verify = 0;
    }
    seg_bytes = (size_t)r->hello.seg_cnt * sizeof(br_wire_seg_t);
    jetty_bytes = (size_t)r->hello.jetty_cnt * sizeof(br_wire_jetty_t);
    r->segs = (br_wire_seg_t *)malloc(seg_bytes);
    r->jettys = (br_wire_jetty_t *)malloc(jetty_bytes);
    if (r->segs == NULL || r->jettys == NULL || br_tcp_recv_all(fd, r->segs, seg_bytes) != 0 ||
        br_tcp_recv_all(fd, r->jettys, jetty_bytes) != 0) {
        LOGE("failed to receive pool info: %s", strerror(errno));
        return -1;
    }
    r->vps = r->hello.seg_size / r->hello.value_size;
    if (g.hot_segs == 0 || g.hot_segs > r->hello.seg_cnt) {
        g.hot_segs = r->hello.seg_cnt;
    }
    r->hot_values = (uint64_t)g.hot_segs * r->vps;

    LOGI("target pool: %u segments x %" PRIu64 " bytes (%s pages), value=%u bytes, %" PRIu64 " values, seed=0x%016" PRIx64,
         r->hello.seg_cnt, r->hello.seg_size, br_huge_mode_name((int)r->hello.huge_mode), r->hello.value_size,
         (uint64_t)r->hello.seg_cnt * r->vps, r->hello.seed);
    LOGI("hot set: first %u segment(s) = %.2f GiB (%" PRIu64 " values); transport mode 0x%x, tp type %u", g.hot_segs,
         (double)g.hot_segs * (double)r->hello.seg_size / (double)BR_GB, r->hot_values, r->hello.trans_mode,
         r->hello.tp_type);
    br_mock_on_hello(r->hello.seed, r->hello.value_size);
    return 0;
}

/* ------------------------------------------------------------------ */
/* results                                                            */
/* ------------------------------------------------------------------ */
typedef struct run_result {
    const br_lat_stat_t *st;
    uint64_t batches;
    double win_s;
    uint64_t post_ns;
    uint64_t verify_fail;
} run_result_t;

static void per_thread_qps(double *lo, double *hi, double win_s)
{
    uint32_t i;

    *lo = (win_s > 0) ? (double)g_workers[0].in_window / win_s : 0;
    *hi = *lo;
    for (i = 1; i < g.threads; i++) {
        double v = (win_s > 0) ? (double)g_workers[i].in_window / win_s : 0;
        if (v < *lo) {
            *lo = v;
        }
        if (v > *hi) {
            *hi = v;
        }
    }
}

static void print_summary(FILE *out, const run_result_t *r)
{
    const uint32_t vs = g_remote.hello.value_size;
    const double bytes_per_batch = (double)BR_BATCH * (double)vs;
    const double qps = (r->win_s > 0) ? (double)r->batches / r->win_s : 0;
    const double post_us = (r->batches > 0) ? (double)r->post_ns / 1e3 / (double)r->batches : 0;
    double lo;
    double hi;

    per_thread_qps(&lo, &hi, r->win_s);
    (void)fprintf(out, "==== urma batch read: result ====\n");
    (void)fprintf(out,
        "config: dev=%s trans_mode=0x%x tp_type=%u threads=%u jettys_per_thread=%u share_jfc=%s pollers=%u numa=%s "
        "qp_depth=%u cq_mod=%u batch=%d value_size=%u hot_segs=%u(%.0f GiB) warmup=%us duration=%us rate=%s\n",
        g.dev, (unsigned)g_dev.trans_mode, (unsigned)g_dev.tp_type, (unsigned)g.threads, (unsigned)g.njet,
        g.share_jfc ? "yes" : "no", g_npollers, numa_name(g.numa), (unsigned)g.qp_depth, (unsigned)g.cq_mod, BR_BATCH,
        vs,
        (unsigned)g.hot_segs, (double)g.hot_segs * (double)g_remote.hello.seg_size / (double)BR_GB, (unsigned)g.warmup_s,
        (unsigned)g.duration_s, (g.target_qps > 0) ? "open-loop" : "closed-loop");
    (void)fprintf(out, "window: %.3f s, batches=%" PRIu64 ", worker_errors=%u, verify_fail=%" PRIu64 "\n", r->win_s,
                  r->batches, (unsigned)g_errors, r->verify_fail);
    (void)fprintf(out, "throughput: QPS=%.2f batch/s  value_reads=%.2f M/s  %.3f GiB/s  (%.3f Gbit/s)\n", qps,
                  qps * BR_BATCH / 1e6, qps * bytes_per_batch / (double)BR_GB, qps * bytes_per_batch * 8 / 1e9);
    (void)fprintf(out,
        "latency per batch (%d values, %.0f B): avg=%.3f us  min=%.3f  p50=%.3f  p90=%.3f  p95=%.3f  "
        "p99=%.3f  p99.9=%.3f  max=%.3f us\n",
        BR_BATCH, bytes_per_batch, r->st->avg_ns / 1e3, (double)r->st->min_ns / 1e3, r->st->p50_ns / 1e3,
        r->st->p90_ns / 1e3, r->st->p95_ns / 1e3, r->st->p99_ns / 1e3, r->st->p999_ns / 1e3,
        (double)r->st->max_ns / 1e3);
    (void)fprintf(out,
        "samples=%" PRIu64 " (retained %" PRIu64 " for percentiles, %u compaction(s)), "
        "avg post cost=%.3f us/batch\n",
        r->st->n, r->st->retained, (unsigned)r->st->compactions, post_us);
    (void)fprintf(out, "per-thread QPS: min=%.2f max=%.2f (max/min=%.2f)\n", lo, hi, (lo > 0) ? hi / lo : 0);
    (void)fflush(out);
}

static void write_csv_row(FILE *csv, const run_result_t *r)
{
    const uint32_t vs = g_remote.hello.value_size;
    const double bytes_per_batch = (double)BR_BATCH * (double)vs;
    const double qps = (r->win_s > 0) ? (double)r->batches / r->win_s : 0;
    const double post_us = (r->batches > 0) ? (double)r->post_ns / 1e3 / (double)r->batches : 0;

    if (ftell(csv) == 0) {
        (void)fprintf(csv,
            "time,dev,trans_mode,tp_type,threads,jettys_per_thread,share_jfc,pollers,numa,qp_depth,cq_mod,batch,value_size,"
            "hot_segs,hot_gib,warmup_s,duration_s,target_qps,batches,qps,value_ops,gib_s,gbps,avg_us,p50_us,p90_us,"
            "p95_us,p99_us,p999_us,min_us,max_us,post_us,verify_fail,errors\n");
    }
    (void)fprintf(csv,
        "%u,%s,%u,%u,%u,%u,%u,%u,%s,%u,%u,%d,%u,%u,%.1f,%u,%u,%.2f,%" PRIu64 ",%.2f,%.2f,%.4f,%.4f,%.3f,%.3f,%.3f,%.3f,"
        "%.3f,%.3f,%.3f,%.3f,%.3f,%" PRIu64 ",%u\n",
        (unsigned)time(NULL), g.dev, (unsigned)g_dev.trans_mode, (unsigned)g_dev.tp_type, (unsigned)g.threads,
        (unsigned)g.njet, g.share_jfc ? 1 : 0, g_npollers, numa_name(g.numa), (unsigned)g.qp_depth, (unsigned)g.cq_mod,
        BR_BATCH,
        vs, (unsigned)g.hot_segs, (double)g.hot_segs * (double)g_remote.hello.seg_size / (double)BR_GB,
        (unsigned)g.warmup_s, (unsigned)g.duration_s, g.target_qps, r->batches, qps, qps * BR_BATCH,
        qps * bytes_per_batch / (double)BR_GB, qps * bytes_per_batch * 8 / 1e9, r->st->avg_ns / 1e3,
        r->st->p50_ns / 1e3, r->st->p90_ns / 1e3, r->st->p95_ns / 1e3, r->st->p99_ns / 1e3, r->st->p999_ns / 1e3,
        (double)r->st->min_ns / 1e3, (double)r->st->max_ns / 1e3, post_us, r->verify_fail, (unsigned)g_errors);
    (void)fflush(csv);
}

static int write_ts_file(const char *path)
{
    FILE *ts = fopen(path, "w");
    uint32_t sec;
    uint32_t i;

    if (ts == NULL) {
        LOGE("cannot open ts-file '%s': %s", path, strerror(errno));
        return -1;
    }
    (void)fprintf(ts, "sec,qps,avg_us\n");
    for (sec = 0; sec < g.duration_s; sec++) {
        uint64_t cnt = 0;
        unsigned __int128 sum = 0;
        for (i = 0; i < g.threads; i++) {
            cnt += g_workers[i].sec_cnt[sec];
            sum += g_workers[i].sec_sum[sec];
        }
        (void)fprintf(ts, "%u,%.2f,%.3f\n", sec, (double)cnt, (cnt > 0) ? (double)(sum / cnt) / 1e3 : 0);
    }
    (void)fclose(ts);
    LOGI("per-second series written to %s", path);
    return 0;
}

/* ------------------------------------------------------------------ */
/* main                                                               */
/* ------------------------------------------------------------------ */
int main(int argc, char **argv)
{
    br_latbuf_t *bufs = NULL;
    br_lat_stat_t st;
    run_result_t res;
    br_wire_jetty_t *cids = NULL;
    int *cpus = NULL;
    int ncpus = 0;
    int *pcpus = NULL;
    int npcpus = 0;
    int fd = -1;
    bool dev_opened = false;
    uint32_t nthreads = 0; /* worker threads created and not yet joined */
    uint32_t npollers_started = 0;
    uint32_t i;
    int t;
    int rc = EXIT_FAILURE;
    worker_t *ws = NULL;
    bool run_started = false;
    uint64_t t0;
    uint64_t t_start = 0;
    uint64_t t_end = 0;
    uint64_t batches = 0;        /* batches completed inside the window */
    uint64_t post_ns = 0;
    uint64_t missed = 0;
    uint64_t verify_fail = 0;
    uint64_t posted_total = 0;
    uint64_t completed_total = 0;
    double win_s = 0;
    uint32_t k;

    (void)memset(&st, 0, sizeof(st));
    (void)memset(&res, 0, sizeof(res));
    res.st = &st;

    t = parse_args(&g, argc, argv);
    if (t != 0) {
        usage(argv[0]);
        return (t == 1) ? EXIT_SUCCESS : EXIT_FAILURE;
    }
    signal(SIGPIPE, SIG_IGN);
    if (g.pollers != 0 && !g.share_jfc) {
        /* private JFC per jetty cannot be owned by a process-wide poller: fall back to
         * the legacy model where every worker polls its own JFCs */
        LOGI("--no-share-jfc: dedicated pollers disabled, every worker polls its own JFC(s)");
        g.pollers = 0;
    }

    g_nsecs = g.duration_s + 2;
    g_total_jettys = g.threads * g.njet;
    if (g_total_jettys > (uint32_t)BR_CTX_JET_MASK) {
        LOGE("%u jettys exceed the user_ctx jetty id space (%u)", g_total_jettys, (uint32_t)BR_CTX_JET_MASK);
        goto out;
    }
    g_jfs_depth = g.qp_depth * BR_BATCH;
    /*
     * CRs in flight per JFC <= (jettys per JFC) x qp_depth x (33 / cq_mod); keep 2x headroom.
     * Legacy mode: a JFC carries the completions of one worker (or of one jetty).
     * Dedicated poller mode: each process-wide JFC carries the completions of every jetty
     * assigned to its poller.
     */
    if (g.pollers != 0) {
        uint32_t per = (g_total_jettys + g.pollers - 1) / g.pollers;
        g_jfc_depth = per * g.qp_depth * (BR_BATCH / g.cq_mod) * 2;
    } else {
        g_jfc_depth = (g.share_jfc ? g.njet : 1) * g.qp_depth * (BR_BATCH / g.cq_mod) * 2;
    }
    if (g_jfc_depth < 64) {
        g_jfc_depth = 64;
    }
    {
        /* a worker must be able to buffer every completion of its jettys on one poller */
        uint64_t need = (uint64_t)g.njet * g.qp_depth * (BR_BATCH / g.cq_mod) + 16;
        uint32_t cap = BR_RING_MIN_CAP;
        while ((uint64_t)cap < need && cap < BR_RING_MAX_CAP) {
            cap <<= 1;
        }
        g_ring_cap = cap;
    }
    g_lat_cap = g.max_samples / g.threads;
    if (g_lat_cap == 0) {
        g_lat_cap = 1;
    }

    if (g.cpus != NULL) {
        cpus = (int *)calloc(4096, sizeof(int));
        if (cpus == NULL) {
            return EXIT_FAILURE;
        }
        ncpus = br_parse_cpulist(g.cpus, cpus, 4096);
        if (ncpus <= 0) {
            (void)fprintf(stderr, "bad --cpus list '%s'\n", g.cpus);
            goto out;
        }
    }
    if (g.poller_cpus != NULL) {
        pcpus = (int *)calloc(4096, sizeof(int));
        if (pcpus == NULL) {
            return EXIT_FAILURE;
        }
        npcpus = br_parse_cpulist(g.poller_cpus, pcpus, 4096);
        if (npcpus <= 0) {
            (void)fprintf(stderr, "bad --poller-cpus list '%s'\n", g.poller_cpus);
            goto out;
        }
    }
    if (g.numa == BR_NUMA_AUTO && ncpus == 0) {
        LOGI("--numa auto needs --cpus: workers are not pinned, memory policy left unchanged");
    }

    /* ---- out-of-band: fetch the pool description from the target ---- */
    fd = br_tcp_connect(g.server_ip, g.port);
    if (fd < 0) {
        LOGE("cannot connect to target %s:%u: %s", g.server_ip, (unsigned)g.port, strerror(errno));
        goto out;
    }
    if (exchange_pool_info(fd) != 0) {
        goto out;
    }
    if (g.trans_mode == INT32_MIN) {
        g.trans_mode = (int)g_remote.hello.trans_mode;
    }
    if (g.tp_type == INT32_MIN) {
        g.tp_type = (int)g_remote.hello.tp_type;
    }

    /* ---- urma device ---- */
    if (br_dev_open(&g_dev, g.dev, g.eid_index, g.trans_mode, g.tp_type, g.priority) != 0) {
        goto out;
    }
    dev_opened = true;
    br_dev_dump(&g_dev);
    if (g_jfs_depth > g_dev.attr.dev_cap.max_jfs_depth) {
        LOGE("JFS depth %u (qp_depth %u x %d) exceeds device max_jfs_depth %u", g_jfs_depth, (unsigned)g.qp_depth,
             BR_BATCH, g_dev.attr.dev_cap.max_jfs_depth);
        goto out;
    }
    if (g_total_jettys > g_dev.attr.dev_cap.max_jetty) {
        LOGE("%u jettys (threads %u x jettys-per-thread %u) exceed device max_jetty %u", g_total_jettys,
             (unsigned)g.threads, (unsigned)g.njet, g_dev.attr.dev_cap.max_jetty);
        goto out;
    }
    if (g.pollers != 0) {
        /* dedicated poller mode: N process-wide shared jfce/jfc/jfr, one poller each */
        g_npollers = g.pollers;
        if (g_npollers > g_total_jettys) {
            g_npollers = g_total_jettys; /* a group without any jetty would be useless */
        }
        if (g_dev.attr.dev_cap.max_jfc != 0 && g_npollers > g_dev.attr.dev_cap.max_jfc) {
            LOGW("POLLER_THREADS=%u exceeds the device max_jfc=%u, clamped", g_npollers,
                 g_dev.attr.dev_cap.max_jfc);
            g_npollers = g_dev.attr.dev_cap.max_jfc;
        }
        {
            uint32_t per = (g_total_jettys + g_npollers - 1) / g_npollers;
            g_jfc_depth = per * g.qp_depth * (BR_BATCH / g.cq_mod) * 2;
            if (g_jfc_depth < 64) {
                g_jfc_depth = 64;
            }
        }
        g_pollers = (poller_t *)calloc(g_npollers, sizeof(*g_pollers));
        if (g_pollers == NULL) {
            goto out;
        }
        for (i = 0; i < g_npollers; i++) {
            g_pollers[i].id = (int)i;
            g_pollers[i].cpu = (pcpus != NULL) ? pcpus[i % (uint32_t)npcpus] : -1;
            if (br_grp_open(&g_dev, &g_pollers[i].grp, g_jfc_depth, 1) != 0) {
                LOGE("cannot create the shared JFC of poller %u", i);
                goto out;
            }
            g_pollers[i].grp_open = true;
        }
        LOGI("dedicated poller mode: %u poller thread(s), one shared JFC each, jfc_depth=%u, ring capacity=%u",
             g_npollers, g_jfc_depth, g_ring_cap);
    }
    LOGI("jfs_depth=%u per jetty, jfc_depth=%u per %s, %u worker(s) x %u jetty(s) = %u jetty(s), jfc sharing %s",
         g_jfs_depth, g_jfc_depth, g.share_jfc ? "worker group" : "jetty", (unsigned)g.threads, (unsigned)g.njet,
         (unsigned)g_total_jettys, g.share_jfc ? "on" : "off");

    /* ---- start the workers: each creates its own jettys and buffer on its own node ---- */
    ws = (worker_t *)calloc(g.threads, sizeof(worker_t));
    bufs = (br_latbuf_t *)calloc(g.threads, sizeof(br_latbuf_t));
    if (ws == NULL || bufs == NULL) {
        goto out;
    }
    g_workers = ws;
    atomic_store(&g_stop, 0);
    atomic_store(&g_go, 0);
    atomic_store(&g_recording, 0);
    atomic_store(&g_t_start, 0);
    atomic_store(&g_t_end, UINT64_MAX);
    for (i = 0; i < g.threads; i++) {
        ws[i].id = (int)i;
        ws[i].cpu = (cpus != NULL) ? cpus[i % (uint32_t)ncpus] : -1;
        ws[i].njet = g.njet;
        ws[i].share_jfc = g.share_jfc;
        atomic_init(&ws[i].init_done, 0);
        atomic_init(&ws[i].exited, 0);
        br_rng_seed(&ws[i].rng, br_random_seed());
        if (pthread_create(&ws[i].tid, NULL, worker_main, &ws[i]) != 0) {
            LOGE("pthread_create(worker %u) failed", i);
            break;
        }
        nthreads = i + 1;
    }
    if (nthreads != g.threads) {
        atomic_store(&g_stop, 1);
    }
    /* wait until every worker either built its resources or gave up */
    for (;;) {
        uint32_t ready = 0;
        for (i = 0; i < nthreads; i++) {
            ready += (uint32_t)atomic_load_explicit(&ws[i].init_done, memory_order_acquire);
        }
        if (ready == nthreads) {
            break;
        }
        usleep(200);
    }
    if (nthreads != g.threads) {
        goto out_run; /* the workers already created exit on g_stop without being released */
    }
    for (i = 0; i < g.threads; i++) {
        if (atomic_load(&ws[i].failed) != 0) {
            LOGE("worker %u could not create its resources", i);
            atomic_store(&g_stop, 1);
            goto out_run;
        }
    }
    LOGI("%u worker(s) ready with %u jetty(s) in total, connecting them to the target", (unsigned)g.threads,
         (unsigned)g_total_jettys);

    /* ---- connection: both sides bind their own jetty to the peer's one ---- */
    cids = (br_wire_jetty_t *)calloc(g_total_jettys, sizeof(br_wire_jetty_t));
    if (cids == NULL) {
        goto out;
    }
    for (i = 0; i < g.threads; i++) {
        for (k = 0; k < g.njet; k++) {
            br_wire_jetty_from_id(&ws[i].jets[k].jetty->jetty_id, &cids[i * g.njet + k]);
        }
    }
    /* The target binds its side as soon as it has our ids; we bind ours concurrently. */
    if (br_tcp_send_all(fd, cids, (size_t)g_total_jettys * sizeof(br_wire_jetty_t)) != 0) {
        LOGE("failed to send jetty ids: %s", strerror(errno));
        atomic_store(&g_stop, 1);
        goto out_run;
    }
    for (i = 0; i < g.threads; i++) {
        for (k = 0; k < g.njet; k++) {
            urma_jetty_id_t rid;
            br_jetty_id_from_wire(&g_remote.jettys[i * g.njet + k], &rid);
            if (br_jetty_connect(&g_dev, &ws[i].jets[k], &rid, &g_token) != 0) {
                LOGE("connect of jetty %u of worker %u to the target failed", k, i);
                atomic_store(&g_stop, 1);
                goto out_run;
            }
        }
    }
    {
        char ans = 0;
        if (br_tcp_recv_all(fd, &ans, 1) != 0 || ans != BR_ANS_OK) {
            LOGE("target could not bind its side (answer '%c')", ans);
            atomic_store(&g_stop, 1);
            goto out_run;
        }
    }
    LOGI("all %u jetty pair(s) connected", (unsigned)g_total_jettys);

    /* the WR templates were built before the connect: re-arm them with the remote jetty */
    for (i = 0; i < g.threads; i++) {
        template_init(&ws[i]);
    }

    /* ---- start the dedicated pollers before the first synchronous read ---- */
    if (g_npollers != 0) {
        atomic_store(&g_poller_stop, 0);
        for (i = 0; i < g_npollers; i++) {
            if (pthread_create(&g_pollers[i].tid, NULL, poller_main, &g_pollers[i]) != 0) {
                LOGE("pthread_create(poller %u) failed", i);
                atomic_store(&g_stop, 1);
                goto out_run;
            }
            npollers_started = i + 1;
        }
        LOGI("%u dedicated poller thread(s) started; the workers only post WRs from now on", npollers_started);
    }

    /* ---- data path check before the run: every jetty reads 16 values ---- */
    if (g.precheck) {
        uint64_t fails = 0;
        for (i = 0; i < g.threads; i++) {
            for (k = 0; k < g.njet; k++) {
                if (sync_read_check(&ws[i], k, 16, &fails) != 0 || fails != 0) {
                    LOGE("precheck failed on worker %u jetty %u (%" PRIu64 " mismatches)", i, k, fails);
                    atomic_store(&g_stop, 1);
                    goto out_run;
                }
            }
        }
        LOGI("precheck passed: every jetty read 16 values with the correct content");
    }
    {
        char cmd = BR_CMD_READY;
        if (br_tcp_send_all(fd, &cmd, 1) != 0) {
            LOGE("target lost");
            atomic_store(&g_stop, 1);
            goto out_run;
        }
    }

    /* ---- run ---- */
    if (g.target_qps > 0) {
        g_rate_interval_ns = (uint64_t)((double)g.threads * 1e9 / g.target_qps);
        if (g_rate_interval_ns == 0) {
            LOGE("--target-qps is too high");
            atomic_store(&g_stop, 1);
            goto out_run;
        }
    }
    LOGI("starting: %u worker(s), warmup %u s, measurement %u s", (unsigned)g.threads, (unsigned)g.warmup_s,
         (unsigned)g.duration_s);
    run_started = true;
    t0 = br_now_ns();
    atomic_store(&g_go, 1); /* releases every worker */
    if (g.warmup_s != 0) {
        (void)br_sleep_until_ns(t0 + (uint64_t)g.warmup_s * 1000000000ull);
    }
    t_start = br_now_ns();
    atomic_store(&g_t_start, t_start);
    {
        char cmd = BR_CMD_BEGIN;
        (void)br_tcp_send_all(fd, &cmd, 1);
    }
    atomic_store(&g_recording, 1);
    (void)br_sleep_until_ns(t_start + (uint64_t)g.duration_s * 1000000000ull);
    t_end = br_now_ns();
    atomic_store(&g_recording, 0);
    atomic_store(&g_t_end, t_end);
    atomic_store(&g_stop, 1);
    {
        char cmd = BR_CMD_END;
        (void)br_tcp_send_all(fd, &cmd, 1);
    }
    win_s = (double)(t_end - t_start) / 1e9;

out_run:
    for (i = 0; i < nthreads; i++) {
        (void)pthread_join(ws[i].tid, NULL);
        if (atomic_load(&ws[i].failed) != 0) {
            g_errors++;
            LOGE("worker %u failed: code=%" PRIu64 " arg=0x%" PRIx64, i, ws[i].err_code, ws[i].err_arg);
        }
    }
    nthreads = 0;
    if (!run_started) {
        goto out; /* run never started */
    }

    /* ---- statistics ---- */
    for (i = 0; i < g.threads; i++) {
        bufs[i] = ws[i].lat;
        batches += ws[i].in_window;
        post_ns += ws[i].post_ns;
        missed += ws[i].missed_release;
        posted_total += ws[i].posted;
        completed_total += ws[i].completed;
    }
    LOGI("run finished: %" PRIu64 " batches posted, %" PRIu64 " completed, %" PRIu64 " inside the window",
         posted_total, completed_total, batches);
    if (br_latbuf_summary(bufs, (int)g.threads, &st) != 0) {
        LOGE("out of memory while summarising");
        goto out;
    }

    /* ---- post verification: read N values through urma and compare ---- */
    if (g.verify != 0) {
        uint64_t fails = 0;
        if (sync_read_check(&ws[0], 0, g.verify, &fails) != 0) {
            LOGE("post-run verification could not complete");
            g_errors++;
        }
        verify_fail = fails;
        if (fails != 0) {
            g_errors++;
        }
        LOGI("post-run verification: %u values read on worker 0 jetty 0, %" PRIu64 " mismatch(es)", (unsigned)g.verify,
             fails);
    }
    if (missed != 0) {
        LOGW("open loop: %" PRIu64 " rate slot(s) missed, the target rate was not sustained", missed);
    }

    res.batches = batches;
    res.win_s = win_s;
    res.post_ns = post_ns;
    res.verify_fail = verify_fail;
    print_summary(stdout, &res);
    if (g.csv != NULL) {
        FILE *csv = fopen(g.csv, "a");
        if (csv == NULL) {
            LOGE("cannot open csv '%s': %s", g.csv, strerror(errno));
            g_errors++;
        } else {
            write_csv_row(csv, &res);
            (void)fclose(csv);
            LOGI("summary row appended to %s", g.csv);
        }
    }
    if (g.ts_file != NULL && write_ts_file(g.ts_file) != 0) {
        g_errors++;
    }
    rc = (g_errors == 0) ? EXIT_SUCCESS : EXIT_FAILURE;

out:
    atomic_store(&g_stop, 1);
    for (i = 0; i < nthreads; i++) {
        (void)pthread_join(ws[i].tid, NULL);
    }
    nthreads = 0;
    /* the pollers may still be draining the shared JFCs; they can only stop after every
     * worker has left its loop (their rings are the only consumers) */
    atomic_store(&g_poller_stop, 1);
    for (i = 0; i < npollers_started; i++) {
        (void)pthread_join(g_pollers[i].tid, NULL);
    }
    npollers_started = 0;
    if (atomic_load(&g_poller_error) != 0) {
        g_errors++;
    }
    if (ws != NULL) {
        for (i = 0; i < g.threads; i++) {
            worker_destroy(&ws[i]);
        }
    }
    if (g_pollers != NULL) {
        /* the shared groups own jfce/jfc/jfr: close them after every jetty is gone */
        for (i = 0; i < g_npollers; i++) {
            if (g_pollers[i].grp_open) {
                br_grp_close(&g_dev, &g_pollers[i].grp);
                g_pollers[i].grp_open = false;
            }
        }
        free(g_pollers);
        g_pollers = NULL;
    }
    if (dev_opened) {
        br_dev_close(&g_dev);
    }
    if (fd >= 0) {
        (void)close(fd);
    }
    free(cids);
    free(cpus);
    free(pcpus);
    free(bufs);
    free(g_remote.segs);
    free(g_remote.jettys);
    free(ws);
    return rc;
}
