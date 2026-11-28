// SPDX-License-Identifier: MIT
/*
 * br_urma.c - URMA helpers. The object graph mirrors the official example
 * src/urma/examples/urma_sample.c:
 *   urma_init -> get_device_by_name -> query_device -> get_eid_list -> create_context
 *   -> create_jfce -> create_jfc -> create_jfr -> (create_jetty with jfs_cfg + shared jfr)
 *   -> register_seg / import_seg(NOMAP) -> import_jetty -> bind_jetty (RC)
 */
#include "br_urma.h"

#include <inttypes.h>

static int g_urma_init_ref;

int br_dev_open(br_dev_t *d, const char *dev_name, int eid_index, int trans_mode, int tp_type, int priority)
{
    urma_init_attr_t init_attr = { .uasid = 0 };
    urma_eid_info_t *eid_list = NULL;
    uint32_t eid_cnt = 0;
    uint32_t i;

    (void)memset(d, 0, sizeof(*d));
    if (dev_name == NULL || strlen(dev_name) >= sizeof(d->name)) {
        LOGE("invalid device name");
        return -1;
    }
    (void)snprintf(d->name, sizeof(d->name), "%s", dev_name);
    d->trans_mode = (trans_mode < 0) ? URMA_TM_RC : (urma_transport_mode_t)trans_mode;
    d->tp_type = (tp_type < 0) ? URMA_RTP : (urma_tp_type_t)tp_type;

    if (g_urma_init_ref == 0 && urma_init(&init_attr) != URMA_SUCCESS) {
        LOGE("urma_init failed, is the ubcore/uburma driver loaded?");
        return -1;
    }
    g_urma_init_ref++;

    d->dev = urma_get_device_by_name(d->name);
    if (d->dev == NULL) {
        LOGE("urma_get_device_by_name(%s) failed, check `urma_admin show`", d->name);
        goto out_uninit;
    }
    if (urma_query_device(d->dev, &d->attr) != URMA_SUCCESS) {
        LOGE("urma_query_device(%s) failed", d->name);
        goto out_uninit;
    }
    if ((d->attr.dev_cap.trans_mode & (uint16_t)d->trans_mode) == 0) {
        LOGW("device %s reports trans_mode cap 0x%x without bit 0x%x; continue and let create_jetty decide",
             d->name, (unsigned)d->attr.dev_cap.trans_mode, (unsigned)d->trans_mode);
    }

    eid_list = urma_get_eid_list(d->dev, &eid_cnt);
    if (eid_list == NULL || eid_cnt == 0) {
        LOGE("device %s has no eid", d->name);
        goto out_uninit;
    }
    if (eid_index < 0) {
        d->eid_index = eid_list[0].eid_index;
    } else {
        for (i = 0; i < eid_cnt; i++) {
            if (eid_list[i].eid_index == (uint32_t)eid_index) {
                d->eid_index = eid_list[i].eid_index;
                break;
            }
        }
        if (i == eid_cnt) {
            LOGE("eid index %d not found on device %s", eid_index, d->name);
            urma_free_eid_list(eid_list);
            goto out_uninit;
        }
    }
    urma_free_eid_list(eid_list);

    /* priority: JFS priority <-> SL, must support the requested tp type */
    if (priority < 0) {
        union urma_tp_type_en want;
        want.value = 0;
        if (d->tp_type == URMA_CTP) {
            want.bs.ctp = 1;
        } else if (d->tp_type == URMA_UTP) {
            want.bs.utp = 1;
        } else {
            want.bs.rtp = 1;
        }
        for (i = 0; i < URMA_MAX_PRIORITY_CNT; i++) {
            if ((d->attr.dev_cap.priority_info[i].tp_type.value & want.value) != 0) {
                d->priority = (uint8_t)i;
                break;
            }
        }
        if (i == URMA_MAX_PRIORITY_CNT) {
            LOGE("no priority supports tp_type %d on device %s", (int)d->tp_type, d->name);
            goto out_uninit;
        }
    } else {
        d->priority = (uint8_t)priority;
    }

    d->ctx = urma_create_context(d->dev, d->eid_index);
    if (d->ctx == NULL) {
        LOGE("urma_create_context(%s, eid_index %u) failed", d->name, d->eid_index);
        goto out_uninit;
    }
    return 0;

out_uninit:
    g_urma_init_ref--;
    if (g_urma_init_ref == 0) {
        (void)urma_uninit();
    }
    (void)memset(d, 0, sizeof(*d));
    return -1;
}

void br_dev_close(br_dev_t *d)
{
    if (d->ctx != NULL) {
        (void)urma_delete_context(d->ctx);
        d->ctx = NULL;
    }
    if (g_urma_init_ref > 0 && --g_urma_init_ref == 0) {
        (void)urma_uninit();
    }
}

void br_dev_dump(const br_dev_t *d)
{
    const urma_device_cap_t *c = &d->attr.dev_cap;
    uint32_t i;

    LOGI("device=%s type=%d eid_index=%u ctx.eid=" EID_FMT " uasid=0x%x", d->name, (int)d->dev->type, d->eid_index,
         EID_ARGS(d->ctx->eid), d->ctx->uasid);
    LOGI("cap: trans_mode=0x%x max_jetty=%u max_jfs_depth=%u max_jfc_depth=%u max_jfr_depth=%u max_jfs_sge=%u "
         "max_jfs_rsge=%u max_read_size=%u max_msg_size=%" PRIu64,
         (unsigned)c->trans_mode, c->max_jetty, c->max_jfs_depth, c->max_jfc_depth, c->max_jfr_depth, c->max_jfs_sge,
         c->max_jfs_rsge, c->max_read_size, c->max_msg_size);
    LOGI("cap: feature=0x%x (non_pin=%u oor=%u jetty_grp=%u outorder_comp=%u) page_size_cap=0x%" PRIx64,
         (unsigned)c->feature.value, c->feature.bs.non_pin, c->feature.bs.oor, c->feature.bs.jetty_grp,
         c->feature.bs.outorder_comp, c->page_size_cap);
    LOGI("using: trans_mode=0x%x tp_type=%d priority=%u", (unsigned)d->trans_mode, (int)d->tp_type,
         (unsigned)d->priority);
    for (i = 0; i < URMA_MAX_PRIORITY_CNT; i++) {
        LOGD("priority[%u]: SL=%u tp_type=0x%x", i, d->attr.dev_cap.priority_info[i].SL,
             (unsigned)d->attr.dev_cap.priority_info[i].tp_type.value);
    }
}

int br_grp_open(const br_dev_t *d, br_jetty_grp_t *g, uint32_t jfc_depth, uint32_t jfr_depth)
{
    const urma_device_cap_t *cap = &d->attr.dev_cap;
    urma_token_t token = { .token = BR_TOKEN };
    urma_jfc_cfg_t jfc_cfg;
    urma_jfr_cfg_t jfr_cfg;

    (void)memset(g, 0, sizeof(*g));
    if (jfc_depth == 0) {
        jfc_depth = 64;
    }
    if (jfc_depth > cap->max_jfc_depth) {
        LOGW("jfc_depth %u exceeds max_jfc_depth %u, clamped: lower the number of jettys sharing this JFC",
             jfc_depth, cap->max_jfc_depth);
        jfc_depth = cap->max_jfc_depth;
    }
    if (jfr_depth == 0 || jfr_depth > cap->max_jfr_depth) {
        jfr_depth = 1; /* no receive traffic in this test, 1 RQE is enough (same as urma_perftest) */
    }
    if (pthread_mutex_init(&g->lock, NULL) != 0) {
        return -1;
    }
    g->lock_init = true;
    g->jfce = urma_create_jfce(d->ctx);
    if (g->jfce == NULL) {
        LOGE("urma_create_jfce failed");
        goto fail;
    }
    (void)memset(&jfc_cfg, 0, sizeof(jfc_cfg));
    jfc_cfg.depth = jfc_depth;
    jfc_cfg.jfce = g->jfce;
    g->jfc = urma_create_jfc(d->ctx, &jfc_cfg);
    if (g->jfc == NULL) {
        LOGE("urma_create_jfc(depth=%u) failed", jfc_depth);
        goto fail;
    }
    (void)memset(&jfr_cfg, 0, sizeof(jfr_cfg));
    jfr_cfg.depth = jfr_depth;
    jfr_cfg.flag.bs.tag_matching = URMA_NO_TAG_MATCHING;
    jfr_cfg.trans_mode = d->trans_mode;
    jfr_cfg.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
    jfr_cfg.jfc = g->jfc;
    jfr_cfg.token_value = token;
    jfr_cfg.max_sge = 1;
    g->jfr = urma_create_jfr(d->ctx, &jfr_cfg);
    if (g->jfr == NULL) {
        LOGE("urma_create_jfr failed");
        goto fail;
    }
    return 0;

fail:
    br_grp_close(d, g);
    return -1;
}

int br_grp_add(const br_dev_t *d, br_jetty_grp_t *g, br_jetty_t *j, uint32_t jfs_depth, bool lock_free)
{
    const urma_device_cap_t *cap = &d->attr.dev_cap;
    urma_jfs_cfg_t jfs_cfg;
    urma_jetty_cfg_t jetty_cfg;

    (void)memset(j, 0, sizeof(*j));
    j->grp = g;
    j->jfce = g->jfce;
    j->jfc = g->jfc;
    j->jfr = g->jfr;
    if (jfs_depth == 0 || jfs_depth > cap->max_jfs_depth) {
        LOGE("jfs_depth %u out of range (1..%u)", jfs_depth, cap->max_jfs_depth);
        return -1;
    }
    (void)memset(&jfs_cfg, 0, sizeof(jfs_cfg));
    jfs_cfg.depth = jfs_depth;
    jfs_cfg.flag.bs.lock_free = lock_free ? 1 : 0; /* default ordering, in-order completion */
    jfs_cfg.trans_mode = d->trans_mode;
    jfs_cfg.priority = d->priority;
    jfs_cfg.max_sge = 1;   /* READ: 1 local dst sge is enough for one value */
    jfs_cfg.max_rsge = 1;  /* READ: only 1 remote src sge allowed by the UB protocol */
    jfs_cfg.max_inline_data = 0;
    jfs_cfg.rnr_retry = URMA_TYPICAL_RNR_RETRY;
    jfs_cfg.err_timeout = URMA_TYPICAL_ERR_TIMEOUT;
    jfs_cfg.jfc = g->jfc; /* shared completion queue of the group */
    (void)memset(&jetty_cfg, 0, sizeof(jetty_cfg));
    jetty_cfg.flag.bs.share_jfr = 1;
    jetty_cfg.jfs_cfg = jfs_cfg;
    jetty_cfg.shared.jfr = g->jfr; /* shared receive queue of the group */
    j->jetty = urma_create_jetty(d->ctx, &jetty_cfg);
    if (j->jetty == NULL) {
        LOGE("urma_create_jetty(jfs_depth=%u, jetty %u of the group) failed", jfs_depth, g->njettys);
        return -1;
    }
    (void)pthread_mutex_lock(&g->lock);
    g->njettys++;
    (void)pthread_mutex_unlock(&g->lock);
    return 0;
}

void br_grp_close(const br_dev_t *d, br_jetty_grp_t *g)
{
    if (g->njettys != 0) {
        LOGW("closing a group that still has %u jetty(s)", g->njettys);
    }
    if (g->jfr != NULL) {
        (void)urma_delete_jfr(g->jfr);
        g->jfr = NULL;
    }
    if (g->jfc != NULL) {
        (void)urma_delete_jfc(g->jfc);
        g->jfc = NULL;
    }
    if (g->jfce != NULL) {
        (void)urma_delete_jfce(g->jfce);
        g->jfce = NULL;
    }
    if (g->lock_init) {
        (void)pthread_mutex_destroy(&g->lock);
        g->lock_init = false;
    }
    (void)d;
}

int br_jetty_create(const br_dev_t *d, br_jetty_t *j, uint32_t jfs_depth, uint32_t jfc_depth, uint32_t jfr_depth,
                    bool lock_free)
{
    br_jetty_grp_t *g = (br_jetty_grp_t *)calloc(1, sizeof(*g));

    (void)memset(j, 0, sizeof(*j));
    if (g == NULL) {
        LOGE("out of memory");
        return -1;
    }
    g->own = true;
    if (br_grp_open(d, g, jfc_depth, jfr_depth) != 0) {
        free(g);
        return -1;
    }
    if (br_grp_add(d, g, j, jfs_depth, lock_free) != 0) {
        br_grp_close(d, g);
        free(g);
        (void)memset(j, 0, sizeof(*j));
        return -1;
    }
    return 0;
}

int br_jetty_connect(const br_dev_t *d, br_jetty_t *j, const urma_jetty_id_t *remote_id, const urma_token_t *token)
{
    urma_rjetty_t rjetty;
    urma_status_t ret;

    (void)memset(&rjetty, 0, sizeof(rjetty));
    rjetty.jetty_id = *remote_id;
    rjetty.trans_mode = d->trans_mode;
    rjetty.type = URMA_JETTY;
    rjetty.tp_type = d->tp_type;
    j->tjetty = urma_import_jetty(d->ctx, &rjetty, (urma_token_t *)token);
    if (j->tjetty == NULL) {
        LOGE("urma_import_jetty(eid=" EID_FMT ", id=%u) failed", EID_ARGS(remote_id->eid), remote_id->id);
        return -1;
    }
    if (d->trans_mode == URMA_TM_RC) {
        ret = urma_bind_jetty(j->jetty, j->tjetty);
        if (ret != URMA_SUCCESS && ret != URMA_EEXIST) {
            LOGE("urma_bind_jetty failed, ret=%d (jetty id %u)", ret, j->jetty->jetty_id.id);
            goto fail;
        }
        j->bound = true;
    } else if (d->trans_mode == URMA_TM_RM && d->dev->type != URMA_TRANSPORT_UB) {
        ret = urma_advise_jetty(j->jetty, j->tjetty);
        if (ret != URMA_SUCCESS && ret != URMA_EEXIST) {
            LOGE("urma_advise_jetty failed, ret=%d", ret);
            goto fail;
        }
        j->advised = true;
    }
    return 0;

fail:
    (void)urma_unimport_jetty(j->tjetty);
    j->tjetty = NULL;
    return -1;
}

void br_jetty_disconnect(const br_dev_t *d, br_jetty_t *j)
{
    if (j->tjetty == NULL) {
        return;
    }
    if (j->bound) {
        (void)urma_unbind_jetty(j->jetty);
        j->bound = false;
    }
    if (j->advised) {
        (void)urma_unadvise_jetty(j->jetty, j->tjetty);
        j->advised = false;
    }
    (void)d;
    (void)urma_unimport_jetty(j->tjetty);
    j->tjetty = NULL;
}

void br_jetty_destroy(const br_dev_t *d, br_jetty_t *j)
{
    br_jetty_grp_t *g = j->grp;

    if (j->tjetty != NULL) {
        br_jetty_disconnect(d, j);
    }
    if (j->jetty != NULL) {
        (void)urma_delete_jetty(j->jetty);
        j->jetty = NULL;
        if (g != NULL) {
            (void)pthread_mutex_lock(&g->lock);
            if (g->njettys > 0) {
                g->njettys--;
            }
            (void)pthread_mutex_unlock(&g->lock);
        }
    }
    /* a jetty owns only its JFS: the jfce/jfc/jfr belong to the group */
    if (g != NULL && g->own) {
        br_grp_close(d, g);
        free(g);
    }
    j->grp = NULL;
    j->jfce = NULL;
    j->jfc = NULL;
    j->jfr = NULL;
}

urma_target_seg_t *br_seg_register(const br_dev_t *d, uint64_t va, uint64_t len, bool non_pin,
                                   const urma_token_t *token)
{
    urma_reg_seg_flag_t flag;
    urma_seg_cfg_t cfg;
    urma_target_seg_t *tseg;

    (void)memset(&flag, 0, sizeof(flag));
    flag.bs.token_policy = URMA_TOKEN_NONE;
    flag.bs.cacheable = URMA_NON_CACHEABLE;
    flag.bs.access = URMA_ACCESS_READ; /* remote side only needs RDMA READ */
    flag.bs.non_pin = non_pin ? 1 : 0;
    (void)memset(&cfg, 0, sizeof(cfg));
    cfg.va = va;
    cfg.len = len;
    cfg.token_id = NULL; /* UB device: token id is allocated by urma */
    cfg.token_value = *token;
    cfg.flag = flag;
    tseg = urma_register_seg(d->ctx, &cfg);
    if (tseg == NULL) {
        LOGE("urma_register_seg(va=0x%" PRIx64 ", len=%" PRIu64 ") failed", va, len);
    }
    return tseg;
}

urma_target_seg_t *br_seg_import(const br_dev_t *d, const br_wire_seg_t *ws, const urma_token_t *token)
{
    urma_import_seg_flag_t flag;
    urma_seg_t seg;
    urma_target_seg_t *tseg;

    (void)memset(&flag, 0, sizeof(flag));
    flag.bs.cacheable = URMA_NON_CACHEABLE;
    flag.bs.access = URMA_ACCESS_READ;
    flag.bs.mapping = URMA_SEG_NOMAP; /* keep using remote va (ubva.va) in the WR */
    (void)memset(&seg, 0, sizeof(seg));
    (void)memcpy(seg.ubva.eid.raw, ws->eid, sizeof(seg.ubva.eid.raw));
    seg.ubva.uasid = ws->uasid;
    seg.ubva.va = ws->va;
    seg.len = ws->len;
    seg.attr.value = ws->attr;
    seg.token_id = ws->token_id;
    tseg = urma_import_seg(d->ctx, &seg, (urma_token_t *)token, 0, flag);
    if (tseg == NULL) {
        LOGE("urma_import_seg(eid=" EID_FMT ", va=0x%" PRIx64 ", len=%" PRIu64 ") failed",
             EID_RAW_ARGS(ws->eid), ws->va, ws->len);
    }
    return tseg;
}

void br_wire_seg_from_tseg(const urma_target_seg_t *tseg, br_wire_seg_t *ws)
{
    (void)memset(ws, 0, sizeof(*ws));
    (void)memcpy(ws->eid, tseg->seg.ubva.eid.raw, sizeof(ws->eid));
    ws->uasid = tseg->seg.ubva.uasid;
    ws->token_id = tseg->seg.token_id;
    ws->va = tseg->seg.ubva.va;
    ws->len = tseg->seg.len;
    ws->attr = tseg->seg.attr.value;
}

void br_wire_jetty_from_id(const urma_jetty_id_t *id, br_wire_jetty_t *wj)
{
    (void)memset(wj, 0, sizeof(*wj));
    (void)memcpy(wj->eid, id->eid.raw, sizeof(wj->eid));
    wj->uasid = id->uasid;
    wj->id = id->id;
}

void br_jetty_id_from_wire(const br_wire_jetty_t *wj, urma_jetty_id_t *id)
{
    (void)memset(id, 0, sizeof(*id));
    (void)memcpy(id->eid.raw, wj->eid, sizeof(id->eid.raw));
    id->uasid = wj->uasid;
    id->id = wj->id;
}
