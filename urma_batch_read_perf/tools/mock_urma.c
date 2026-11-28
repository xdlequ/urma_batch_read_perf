// SPDX-License-Identifier: MIT
/*
 * mock_urma.c - user-space stand-in for liburma, used ONLY to validate the
 * test programs on machines without URMA hardware (smoke test, CI).
 *
 * It implements the small subset of the urma_* API the programs use and
 * reproduces the constraints of the real udma provider that matter here:
 *   - READ: exactly 1 remote sge, local sge count <= jfs max_sge
 *   - one WR chain per post, every WR consumes JFS depth, overflow -> EAGAIN
 *   - a CR only for WRs with flag.bs.complete_enable, in-order completion
 *
 * Data path ("BR_MOCK_MODE"):
 *   vm        READ is executed with process_vm_readv() against the target
 *             process, whose pid + segment table are published in a shared
 *             memory file (BR_MOCK_SHM, default /dev/shm/urma_br_mock.shm).
 *             Needs both processes on the same host / same container.
 *   synthetic data is regenerated from (seed, value index) instead of being
 *             read from the target; validates the client's checking logic only.
 *
 * Artificial latency: BR_MOCK_LATENCY_US (default 2.0) base + exponential tail
 * of the same mean, per completion record.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <math.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/mman.h>
#include <sys/uio.h>
#include <unistd.h>

#include "br_urma.h"

#define MOCK_SHM_DEFAULT "/dev/shm/urma_br_mock.shm"
#define MOCK_SHM_MAGIC 0x4d4f434bu /* "MOCk" */
#define MOCK_MAX_SEGS 4096
#define MOCK_MAX_JFC 4096
#define MOCK_MAX_JETTY 4096
#define MOCK_MAX_TSEG 65536

typedef struct mock_shm_seg {
    uint64_t va;
    uint64_t len;
} mock_shm_seg_t;

typedef struct mock_shm {
    uint32_t magic;
    uint32_t version;
    int32_t pid;
    uint32_t seg_cnt;
    uint32_t value_size;
    uint32_t reserved;
    uint64_t seg_size;
    uint64_t seed;
    mock_shm_seg_t segs[MOCK_MAX_SEGS];
} mock_shm_t;

typedef struct mock_cr {
    uint64_t ready_ns;
    uint64_t user_ctx;
    uint32_t wr_cnt;
    uint32_t jetty; /* handle of the jetty whose WRs this CR accounts for (JFC may be shared) */
    urma_cr_status_t status;
} mock_cr_t;

typedef struct mock_jetty mock_jetty_t;

typedef struct mock_jfc {
    urma_jfc_t *pub;
    mock_cr_t *ring;
    uint32_t depth;
    uint32_t head;
    uint32_t count;
    uint32_t nsharers; /* jettys whose JFS report to this JFC */
    pthread_mutex_t mu;
} mock_jfc_t;

typedef struct mock_jetty {
    urma_jetty_t *pub;
    mock_jfc_t *jfc;
    uint32_t inflight;
    pthread_mutex_t mu;
} mock_jetty_t;

typedef struct mock_tseg {
    uint64_t va;
    uint64_t len;
    uint32_t ordinal; /* import order on this (client) process */
} mock_tseg_t;

static urma_device_t g_dev;
static atomic_uint g_next_jetty_id = 1;
static atomic_uint g_next_uasid = 0x5150;
static atomic_uint g_next_token_id = 0x100;
static mock_jfc_t *g_jfcs[MOCK_MAX_JFC];
static mock_jetty_t *g_jettys[MOCK_MAX_JETTY];
static mock_tseg_t g_tsegs[MOCK_MAX_TSEG];
static uint32_t g_njfcs;
static uint32_t g_njettys;
static uint32_t g_ntsegs;
static uint32_t g_tseg_ordinal;
static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;

/* target role: shm file we publish to */
static mock_shm_t *g_pub;
static int g_pub_fd = -1;
/* client role: shm file of the target */
static mock_shm_t *g_peer;
static pid_t g_peer_pid;
static int g_mode = 0; /* 0 = vm, 1 = synthetic */
static bool g_hello_seen; /* br_mock_on_hello() was called: this process is the client */
static bool g_debug;      /* BR_MOCK_DEBUG: log every emulated READ */
static uint64_t g_seed;
static uint32_t g_vsize;
static double g_lat_us = 2.0;
static uint64_t g_mock_reads;
static uint64_t g_mock_bytes;
static br_rng_t g_rng;

/* ------------------------------------------------------------------ */
/* helpers                                                            */
/* ------------------------------------------------------------------ */
static const char *mock_shm_path(void)
{
    const char *p = getenv("BR_MOCK_SHM");
    return (p != NULL && p[0] != '\0') ? p : MOCK_SHM_DEFAULT;
}

static void mock_cfg_init(void)
{
    static bool done = false;
    const char *e;
    if (done) {
        return;
    }
    done = true;
    e = getenv("BR_MOCK_LATENCY_US");
    if (e != NULL) {
        g_lat_us = strtod(e, NULL);
        if (g_lat_us < 0) {
            g_lat_us = 0;
        }
    }
    e = getenv("BR_MOCK_MODE");
    if (e != NULL && strcmp(e, "synthetic") == 0) {
        g_mode = 1;
    }
    g_debug = (getenv("BR_MOCK_DEBUG") != NULL);
    br_rng_seed(&g_rng, br_random_seed());
}

static uint64_t mock_latency_ns(void)
{
    /* exponential tail: -ln(U) * mean, mean = base latency */
    double u;
    uint64_t r;
    do {
        r = br_rng_next(&g_rng) >> 11; /* 53 random bits */
        u = (double)r / 9007199254740992.0;
    } while (u <= 0.0);
    return (uint64_t)((double)g_lat_us * 1000.0 * (1.0 - log(u)));
}

static int mock_shm_publish(uint64_t va, uint64_t len)
{
    if (g_hello_seen) {
        return 0; /* this process is the client: its local segments are not part of the target pool */
    }
    if (g_pub == NULL) {
        const char *path = mock_shm_path();
        g_pub_fd = open(path, O_RDWR | O_CREAT | O_TRUNC, 0600);
        if (g_pub_fd < 0) {
            LOGE("mock: cannot create %s: %s", path, strerror(errno));
            return -1;
        }
        if (ftruncate(g_pub_fd, (off_t)sizeof(mock_shm_t)) != 0) {
            LOGE("mock: ftruncate(%s) failed: %s", path, strerror(errno));
            return -1;
        }
        g_pub = (mock_shm_t *)mmap(NULL, sizeof(mock_shm_t), PROT_READ | PROT_WRITE, MAP_SHARED, g_pub_fd, 0);
        if (g_pub == MAP_FAILED) {
            g_pub = NULL;
            LOGE("mock: mmap(%s) failed: %s", path, strerror(errno));
            return -1;
        }
        g_pub->magic = 0;
        g_pub->version = BR_PROTO_VERSION;
        g_pub->pid = (int32_t)getpid();
        g_pub->seg_cnt = 0;
    }
    if (g_pub->seg_cnt >= MOCK_MAX_SEGS) {
        LOGE("mock: too many segments for the mock table");
        return -1;
    }
    g_pub->segs[g_pub->seg_cnt].va = va;
    g_pub->segs[g_pub->seg_cnt].len = len;
    g_pub->seg_cnt++;
    __atomic_store_n(&g_pub->magic, MOCK_SHM_MAGIC, __ATOMIC_RELEASE); /* published */
    return 0;
}

static void mock_shm_attach(void)
{
    const char *path = mock_shm_path();
    int fd;
    int tries;

    if (g_mode != 0 || g_peer != NULL) {
        return;
    }
    for (tries = 0; tries < 50; tries++) {
        fd = open(path, O_RDONLY);
        if (fd >= 0) {
            break;
        }
        usleep(100000);
    }
    if (fd < 0) {
        LOGW("mock: %s not found, falling back to synthetic data", path);
        g_mode = 1;
        return;
    }
    g_peer = (mock_shm_t *)mmap(NULL, sizeof(mock_shm_t), PROT_READ, MAP_SHARED, fd, 0);
    (void)close(fd);
    if (g_peer == MAP_FAILED || __atomic_load_n(&g_peer->magic, __ATOMIC_ACQUIRE) != MOCK_SHM_MAGIC) {
        g_peer = NULL;
        LOGW("mock: %s has no published pool, falling back to synthetic data", path);
        g_mode = 1;
        return;
    }
    g_peer_pid = (pid_t)g_peer->pid;
    if (kill(g_peer_pid, 0) != 0) {
        LOGW("mock: target pid %d is not visible from this process (%s), falling back to synthetic data",
             (int)g_peer_pid, strerror(errno));
        g_mode = 1;
        return;
    }
    {
        char line[512];
        uint32_t k;
        size_t off = (size_t)snprintf(line, sizeof(line), "mock: vm mode, target pid %d, %u segment(s) published:",
                                      (int)g_peer_pid, g_peer->seg_cnt);
        for (k = 0; k < g_peer->seg_cnt && off + 40 < sizeof(line); k++) {
            off += (size_t)snprintf(line + off, sizeof(line) - off, " [0x%" PRIx64 "+%" PRIx64 "]", g_peer->segs[k].va,
                                    g_peer->segs[k].len);
        }
        LOGI("%s", line);
    }
}

static int mock_remote_read(void *dst, uint64_t remote_va, uint32_t len)
{
    struct iovec liov = { .iov_base = dst, .iov_len = len };
    struct iovec riov = { .iov_base = (void *)(uintptr_t)remote_va, .iov_len = len };
    uint32_t i;

    for (i = 0; i < g_peer->seg_cnt; i++) {
        if (remote_va >= g_peer->segs[i].va && remote_va + len <= g_peer->segs[i].va + g_peer->segs[i].len) {
            ssize_t n = process_vm_readv(g_peer_pid, &liov, 1, &riov, 1, 0);
            if (n != (ssize_t)len) {
                if (errno == EPERM || errno == EACCES) {
                    return -EPERM; /* sandbox forbids ptrace-like access: caller falls back to synthetic */
                }
                LOGE("mock: process_vm_readv(remote 0x%" PRIx64 ", %u bytes) failed: %s", remote_va, len,
                     strerror(errno));
                return -1;
            }
            return 0;
        }
    }
    LOGE("mock: remote address 0x%" PRIx64 " (+%u) is outside every published target segment", remote_va, len);
    return -1;
}

static void mock_read_value(urma_target_seg_t *tseg, uint64_t remote_addr, void *dst, uint32_t len)
{
    if (tseg->handle >= MOCK_MAX_TSEG) {
        LOGE("mock: bad tseg");
        return;
    }
    if (g_mode == 0) {
        int rc = mock_remote_read(dst, remote_addr, len);
        if (rc == 0) {
            g_mock_reads++;
            g_mock_bytes += len;
            return;
        }
        if (rc != -EPERM) {
            return;
        }
        LOGW("mock: process_vm_readv is not permitted here (sandbox without ptrace access), "
             "falling back to synthetic data");
        g_mode = 1;
    }
    {
        /* global value index = segment ordinal (import order of the first worker) x values per segment + offset */
        const mock_tseg_t *ts = &g_tsegs[tseg->handle];
        uint64_t ordinal = 0;
        uint64_t vidx;
        uint32_t k;
        for (k = 0; k < tseg->handle; k++) {
            if (g_tsegs[k].va == ts->va) {
                ordinal = k;
                break;
            }
        }
        if (k == tseg->handle) {
            ordinal = tseg->handle; /* first import of this segment: its own import rank is the ordinal */
        }
        vidx = ordinal * (ts->len / g_vsize) + (remote_addr - ts->va) / g_vsize;
        br_value_fill(dst, g_vsize, g_seed, vidx);
        if (len > g_vsize) {
            (void)memset((uint8_t *)dst + g_vsize, 0, len - g_vsize);
        }
    }
    g_mock_reads++;
    g_mock_bytes += len;
    if (g_debug) {
        LOGI("mock: read tseg=%u remote=0x%" PRIx64 " -> %p [%016" PRIx64 "] mode=%d", (unsigned)tseg->handle,
             remote_addr, dst, *(uint64_t *)dst, g_mode);
    }
}

/* ------------------------------------------------------------------ */
/* device / context                                                   */
/* ------------------------------------------------------------------ */
urma_status_t urma_init(urma_init_attr_t *conf)
{
    (void)conf;
    mock_cfg_init();
    return URMA_SUCCESS;
}

urma_status_t urma_uninit(void)
{
    if (g_pub != NULL) {
        (void)munmap(g_pub, sizeof(mock_shm_t));
        g_pub = NULL;
    }
    if (g_pub_fd >= 0) {
        (void)close(g_pub_fd);
        g_pub_fd = -1;
    }
    if (g_peer != NULL) {
        (void)munmap(g_peer, sizeof(mock_shm_t));
        g_peer = NULL;
    }
    LOGI("mock: %llu read(s), %.3f MiB moved", (unsigned long long)g_mock_reads, (double)g_mock_bytes / 1048576.0);
    return URMA_SUCCESS;
}

urma_device_t *urma_get_device_by_name(char *dev_name)
{
    (void)memset(&g_dev, 0, sizeof(g_dev));
    (void)snprintf(g_dev.name, sizeof(g_dev.name), "%s", dev_name);
    g_dev.type = URMA_TRANSPORT_UB;
    return &g_dev;
}

urma_eid_info_t *urma_get_eid_list(urma_device_t *dev, uint32_t *cnt)
{
    urma_eid_info_t *l = (urma_eid_info_t *)calloc(1, sizeof(urma_eid_info_t));
    (void)dev;
    if (l == NULL) {
        return NULL;
    }
    l->eid.raw[0] = 0xfe;
    l->eid.raw[1] = 0xac;
    l->eid.raw[2] = 0x11;
    l->eid.raw[3] = 0x22;
    l->eid.raw[4] = 0x33;
    l->eid.raw[5] = 0x44;
    l->eid_index = 0;
    *cnt = 1;
    return l;
}

void urma_free_eid_list(urma_eid_info_t *eid_list)
{
    free(eid_list);
}

urma_status_t urma_query_device(urma_device_t *dev, urma_device_attr_t *dev_attr)
{
    urma_device_cap_t *c;
    uint32_t i;

    (void)memset(dev_attr, 0, sizeof(*dev_attr));
    c = &dev_attr->dev_cap;
    c->max_jetty = 1 << 16;
    c->max_jfs = 1 << 16;
    c->max_jfr = 1 << 16;
    c->max_jfc = 1 << 16;
    c->max_jfc_depth = 1 << 16;
    c->max_jfs_depth = 1 << 15; /* same order as real hardware */
    c->max_jfr_depth = 1 << 15;
    c->max_jfs_sge = 6;
    c->max_jfs_rsge = 1;
    c->max_jfs_inline_len = 64;
    c->max_msg_size = 1ull << 30;
    c->max_read_size = 1ull << 20;
    c->max_write_size = 1ull << 20;
    c->trans_mode = URMA_TM_RC | URMA_TM_RM;
    c->page_size_cap = 1ull << 12;
    c->feature.bs.non_pin = 1;
    c->feature.bs.oor = 1;
    c->feature.bs.outorder_comp = 0; /* default ordering: in-order completion, like udma */
    for (i = 0; i < URMA_MAX_PRIORITY_CNT; i++) {
        c->priority_info[i].SL = i;
        c->priority_info[i].tp_type.bs.rtp = 1;
        c->priority_info[i].tp_type.bs.ctp = 1;
    }
    (void)dev;
    return URMA_SUCCESS;
}

urma_context_t *urma_create_context(urma_device_t *dev, uint32_t eid_index)
{
    urma_context_t *ctx = (urma_context_t *)calloc(1, sizeof(urma_context_t));
    if (ctx == NULL) {
        return NULL;
    }
    ctx->dev = dev;
    ctx->eid_index = eid_index;
    ctx->eid.raw[0] = 0xfe;
    ctx->eid.raw[1] = 0xac;
    ctx->eid.raw[2] = 0x11;
    ctx->eid.raw[3] = 0x22;
    ctx->eid.raw[4] = 0x33;
    ctx->eid.raw[5] = 0x44;
    ctx->uasid = atomic_fetch_add(&g_next_uasid, 1u);
    return ctx;
}

urma_status_t urma_delete_context(urma_context_t *ctx)
{
    free(ctx);
    return URMA_SUCCESS;
}

/* ------------------------------------------------------------------ */
/* jfce / jfc / jfr / jetty                                           */
/* ------------------------------------------------------------------ */
urma_jfce_t *urma_create_jfce(urma_context_t *ctx)
{
    urma_jfce_t *e = (urma_jfce_t *)calloc(1, sizeof(urma_jfce_t));
    if (e != NULL) {
        e->urma_ctx = ctx;
    }
    return e;
}

urma_status_t urma_delete_jfce(urma_jfce_t *jfce)
{
    free(jfce);
    return URMA_SUCCESS;
}

urma_jfc_t *urma_create_jfc(urma_context_t *ctx, urma_jfc_cfg_t *cfg)
{
    urma_jfc_t *jfc = (urma_jfc_t *)calloc(1, sizeof(urma_jfc_t));
    mock_jfc_t *m;
    urma_jfc_t *ret = NULL;

    if (jfc == NULL) {
        return NULL;
    }
    m = (mock_jfc_t *)calloc(1, sizeof(mock_jfc_t));
    if (m == NULL) {
        free(jfc);
        return NULL;
    }
    m->ring = (mock_cr_t *)calloc(cfg->depth, sizeof(mock_cr_t));
    if (m->ring == NULL) {
        free(m);
        free(jfc);
        return NULL;
    }
    jfc->urma_ctx = ctx;
    jfc->jfc_cfg = *cfg;
    m->pub = jfc;
    m->depth = cfg->depth;
    (void)pthread_mutex_init(&m->mu, NULL);
    (void)pthread_mutex_lock(&g_mu);
    if (g_njfcs < MOCK_MAX_JFC) {
        jfc->handle = g_njfcs;
        g_jfcs[g_njfcs++] = m;
        ret = jfc;
    }
    (void)pthread_mutex_unlock(&g_mu);
    if (ret == NULL) {
        (void)pthread_mutex_destroy(&m->mu);
        free(m->ring);
        free(m);
        free(jfc);
    }
    return ret;
}

urma_status_t urma_delete_jfc(urma_jfc_t *jfc)
{
    mock_jfc_t *m;
    if (jfc == NULL) {
        return URMA_SUCCESS;
    }
    m = g_jfcs[jfc->handle];
    (void)pthread_mutex_lock(&g_mu);
    g_jfcs[jfc->handle] = NULL;
    (void)pthread_mutex_unlock(&g_mu);
    (void)pthread_mutex_destroy(&m->mu);
    free(m->ring);
    free(m);
    free(jfc);
    return URMA_SUCCESS;
}

urma_jfr_t *urma_create_jfr(urma_context_t *ctx, urma_jfr_cfg_t *cfg)
{
    urma_jfr_t *jfr = (urma_jfr_t *)calloc(1, sizeof(urma_jfr_t));
    if (jfr == NULL) {
        return NULL;
    }
    jfr->urma_ctx = ctx;
    jfr->jfr_cfg = *cfg;
    jfr->jfr_id.id = atomic_fetch_add(&g_next_jetty_id, 1u);
    jfr->jfr_id.uasid = ctx->uasid;
    jfr->jfr_id.eid = ctx->eid;
    return jfr;
}

urma_status_t urma_delete_jfr(urma_jfr_t *jfr)
{
    free(jfr);
    return URMA_SUCCESS;
}

urma_jetty_t *urma_create_jetty(urma_context_t *ctx, urma_jetty_cfg_t *cfg)
{
    urma_jetty_t *jetty = (urma_jetty_t *)calloc(1, sizeof(urma_jetty_t));
    mock_jetty_t *m;
    urma_jetty_t *ret = NULL;

    if (jetty == NULL) {
        return NULL;
    }
    if (cfg->jfs_cfg.depth == 0 || cfg->jfs_cfg.depth > 1u << 15) {
        free(jetty);
        return NULL;
    }
    m = (mock_jetty_t *)calloc(1, sizeof(mock_jetty_t));
    if (m == NULL) {
        free(jetty);
        return NULL;
    }
    jetty->urma_ctx = ctx;
    jetty->jetty_cfg = *cfg;
    jetty->jetty_id.id = atomic_fetch_add(&g_next_jetty_id, 1u);
    jetty->jetty_id.uasid = ctx->uasid;
    jetty->jetty_id.eid = ctx->eid;
    m->pub = jetty;
    m->jfc = g_jfcs[cfg->jfs_cfg.jfc->handle];
    (void)pthread_mutex_lock(&m->jfc->mu);
    m->jfc->nsharers++;
    (void)pthread_mutex_unlock(&m->jfc->mu);
    (void)pthread_mutex_init(&m->mu, NULL);
    (void)pthread_mutex_lock(&g_mu);
    if (g_njettys < MOCK_MAX_JETTY) {
        jetty->handle = g_njettys;
        g_jettys[g_njettys++] = m;
        ret = jetty;
    }
    (void)pthread_mutex_unlock(&g_mu);
    if (ret == NULL) {
        (void)pthread_mutex_destroy(&m->mu);
        free(m);
        free(jetty);
    }
    return ret;
}

urma_status_t urma_delete_jetty(urma_jetty_t *jetty)
{
    mock_jetty_t *m;
    if (jetty == NULL) {
        return URMA_SUCCESS;
    }
    m = g_jettys[jetty->handle];
    (void)pthread_mutex_lock(&g_mu);
    g_jettys[jetty->handle] = NULL;
    (void)pthread_mutex_unlock(&g_mu);
    (void)pthread_mutex_destroy(&m->mu);
    free(m);
    free(jetty);
    return URMA_SUCCESS;
}

urma_target_jetty_t *urma_import_jetty(urma_context_t *ctx, urma_rjetty_t *rjetty, urma_token_t *token)
{
    urma_target_jetty_t *t = (urma_target_jetty_t *)calloc(1, sizeof(urma_target_jetty_t));
    (void)token;
    if (t == NULL) {
        return NULL;
    }
    t->urma_ctx = ctx;
    t->id = rjetty->jetty_id;
    t->trans_mode = rjetty->trans_mode;
    t->type = rjetty->type;
    t->tp_type = rjetty->tp_type;
    return t;
}

urma_status_t urma_unimport_jetty(urma_target_jetty_t *tjetty)
{
    free(tjetty);
    return URMA_SUCCESS;
}

urma_status_t urma_bind_jetty(urma_jetty_t *jetty, urma_target_jetty_t *tjetty)
{
    if (jetty->remote_jetty != NULL) {
        return URMA_EEXIST;
    }
    jetty->remote_jetty = tjetty;
    return URMA_SUCCESS;
}

urma_status_t urma_unbind_jetty(urma_jetty_t *jetty)
{
    jetty->remote_jetty = NULL;
    return URMA_SUCCESS;
}

urma_status_t urma_advise_jetty(urma_jetty_t *jetty, urma_target_jetty_t *tjetty)
{
    jetty->remote_jetty = tjetty;
    return URMA_SUCCESS;
}

urma_status_t urma_unadvise_jetty(urma_jetty_t *jetty, urma_target_jetty_t *tjetty)
{
    (void)tjetty;
    jetty->remote_jetty = NULL;
    return URMA_SUCCESS;
}

/* ------------------------------------------------------------------ */
/* segments                                                           */
/* ------------------------------------------------------------------ */
urma_target_seg_t *urma_register_seg(urma_context_t *ctx, urma_seg_cfg_t *cfg)
{
    urma_target_seg_t *t = (urma_target_seg_t *)calloc(1, sizeof(urma_target_seg_t));

    if (t == NULL) {
        return NULL;
    }
    if (mock_shm_publish(cfg->va, cfg->len) != 0) {
        free(t);
        return NULL;
    }
    t->urma_ctx = ctx;
    t->seg.ubva.eid = ctx->eid;
    t->seg.ubva.uasid = ctx->uasid;
    t->seg.ubva.va = cfg->va;
    t->seg.len = cfg->len;
    t->seg.attr.value = cfg->flag.value;
    t->seg.token_id = atomic_fetch_add(&g_next_token_id, 1u);
    return t;
}

urma_status_t urma_unregister_seg(urma_target_seg_t *target_seg)
{
    free(target_seg);
    return URMA_SUCCESS;
}

urma_target_seg_t *urma_import_seg(urma_context_t *ctx, urma_seg_t *seg, urma_token_t *token, uint64_t addr,
                                   urma_import_seg_flag_t flag)
{
    urma_target_seg_t *t = (urma_target_seg_t *)calloc(1, sizeof(urma_target_seg_t));
    (void)token;
    (void)flag;
    if (t == NULL) {
        return NULL;
    }
    (void)pthread_mutex_lock(&g_mu);
    if (g_ntsegs >= MOCK_MAX_TSEG) {
        (void)pthread_mutex_unlock(&g_mu);
        free(t);
        return NULL;
    }
    t->handle = g_ntsegs;
    g_tsegs[g_ntsegs].va = seg->ubva.va;
    g_tsegs[g_ntsegs].len = seg->len;
    g_tsegs[g_ntsegs].ordinal = g_tseg_ordinal++;
    g_ntsegs++;
    (void)pthread_mutex_unlock(&g_mu);
    t->urma_ctx = ctx;
    t->seg = *seg;
    t->mva = (flag.bs.mapping == URMA_SEG_NOMAP) ? seg->ubva.va : addr;
    return t;
}

urma_status_t urma_unimport_seg(urma_target_seg_t *tseg)
{
    free(tseg);
    return URMA_SUCCESS;
}

/* ------------------------------------------------------------------ */
/* data path                                                          */
/* ------------------------------------------------------------------ */
urma_status_t urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad_wr)
{
    mock_jetty_t *m;
    mock_jfc_t *jfc;
    urma_jfs_wr_t *w;
    uint32_t n = 0;
    uint32_t since_cr = 0;
    uint32_t max_sge;
    urma_cr_status_t status = URMA_CR_SUCCESS;
    uint64_t now = br_now_ns();
    urma_status_t ret = URMA_SUCCESS;

    if (bad_wr != NULL) {
        *bad_wr = NULL;
    }
    if (jetty == NULL || wr == NULL || jetty->remote_jetty == NULL) {
        if (bad_wr != NULL) {
            *bad_wr = wr;
        }
        return URMA_EINVAL;
    }
    m = g_jettys[jetty->handle];
    jfc = m->jfc;
    max_sge = (jetty->jetty_cfg.jfs_cfg.max_sge == 0) ? 1 : jetty->jetty_cfg.jfs_cfg.max_sge;

    (void)pthread_mutex_lock(&m->mu);
    for (w = wr; w != NULL; w = w->next) {
        n++;
    }
    if (m->inflight + n > jetty->jetty_cfg.jfs_cfg.depth) {
        LOGE("mock: SQ overflow (inflight %u + %u > depth %u)", m->inflight, n, jetty->jetty_cfg.jfs_cfg.depth);
        m->inflight = 0; /* the test must treat this as fatal */
        (void)pthread_mutex_unlock(&m->mu);
        if (bad_wr != NULL) {
            *bad_wr = wr;
        }
        return URMA_EAGAIN;
    }

    (void)pthread_mutex_lock(&jfc->mu);
    for (w = wr; w != NULL; w = w->next) {
        if (w->opcode != URMA_OPC_READ) {
            LOGE("mock: only URMA_OPC_READ is supported (opcode 0x%x)", (unsigned)w->opcode);
            status = URMA_CR_UNSUPPORTED_OPCODE_ERR;
            break;
        }
        if (w->rw.src.num_sge != 1 || w->rw.dst.num_sge == 0 || w->rw.dst.num_sge > max_sge) {
            LOGE("mock: READ with src.num_sge=%u dst.num_sge=%u (max_sge %u)", w->rw.src.num_sge, w->rw.dst.num_sge,
                 max_sge);
            status = URMA_CR_LOC_OPERATION_ERR;
            break;
        }
        if (w->rw.src.sge[0].len != w->rw.dst.sge[0].len) {
            LOGE("mock: src len %u != dst len %u", w->rw.src.sge[0].len, w->rw.dst.sge[0].len);
            status = URMA_CR_LOC_LEN_ERR;
            break;
        }
        mock_read_value(w->rw.src.sge[0].tseg, w->rw.src.sge[0].addr, (void *)(uintptr_t)w->rw.dst.sge[0].addr,
                        w->rw.src.sge[0].len);
        since_cr++;
        if (w->flag.bs.complete_enable == URMA_COMPLETE_ENABLE) {
            if (jfc->count >= jfc->depth) {
                LOGE("mock: CQ overflow (depth %u)", jfc->depth);
                status = URMA_CR_LOC_OPERATION_ERR;
                break;
            }
            mock_cr_t *cr = &jfc->ring[(jfc->head + jfc->count) % jfc->depth];
            cr->ready_ns = now + mock_latency_ns();
            cr->user_ctx = w->user_ctx;
            cr->wr_cnt = since_cr;
            cr->jetty = jetty->handle;
            cr->status = status;
            jfc->count++;
            since_cr = 0;
            if (status != URMA_CR_SUCCESS) {
                break;
            }
        }
    }
    if (w != NULL && bad_wr != NULL) {
        *bad_wr = w;
    }
    m->inflight += n;
    (void)pthread_mutex_unlock(&jfc->mu);
    (void)pthread_mutex_unlock(&m->mu);
    if (status != URMA_CR_SUCCESS) {
        ret = URMA_EINVAL;
    }
    return ret;
}

int urma_poll_jfc(urma_jfc_t *jfc, int cr_cnt, urma_cr_t *cr)
{
    mock_jfc_t *m;
    int n = 0;
    uint64_t now = br_now_ns();

    if (jfc == NULL || cr_cnt <= 0) {
        return -1;
    }
    m = g_jfcs[jfc->handle];
    for (;;) {
        /* take at most 16 CRs per round (same bound as real RDMA devices) */
        urma_cr_t out[16];
        uint32_t wr[16];
        uint32_t jh[16];
        int taken = 0;
        int i;

        (void)pthread_mutex_lock(&m->mu);
        while (m->count > 0 && taken < 16 && n + taken < cr_cnt && m->ring[m->head].ready_ns <= now) {
            mock_cr_t *src = &m->ring[m->head];
            (void)memset(&out[taken], 0, sizeof(out[taken]));
            out[taken].status = src->status;
            out[taken].user_ctx = src->user_ctx;
            out[taken].completion_len = 0;
            wr[taken] = src->wr_cnt;
            jh[taken] = src->jetty;
            m->head = (m->head + 1) % m->depth;
            m->count--;
            taken++;
        }
        (void)pthread_mutex_unlock(&m->mu);
        if (taken == 0) {
            break;
        }
        /* JFC may be shared: give the WRs back to the jetty that posted them */
        for (i = 0; i < taken; i++) {
            mock_jetty_t *jm = g_jettys[jh[i]];
            if (jm != NULL) {
                (void)pthread_mutex_lock(&jm->mu);
                jm->inflight = (jm->inflight >= wr[i]) ? jm->inflight - wr[i] : 0;
                (void)pthread_mutex_unlock(&jm->mu);
            }
            cr[n + i] = out[i];
        }
        n += taken;
        if (taken < 16 || n >= cr_cnt) {
            break;
        }
    }
    return n;
}

/* ------------------------------------------------------------------ */
/* client hook: called by the client once it knows the target's pool   */
/* ------------------------------------------------------------------ */
void br_mock_on_hello(uint64_t seed, uint32_t value_size)
{
    mock_cfg_init();
    g_hello_seen = true;
    g_seed = seed;
    g_vsize = value_size;
    mock_shm_attach();
    LOGI("mock: mode=%s seed=0x%016" PRIx64 " value_size=%u latency=%.2f us", (g_mode == 0) ? "vm" : "synthetic",
         seed, value_size, g_lat_us);
}
