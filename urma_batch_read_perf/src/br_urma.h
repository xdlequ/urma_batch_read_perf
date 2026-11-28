// SPDX-License-Identifier: MIT
/*
 * br_urma.h - thin wrappers around the URMA API used by the batch-read test.
 *
 * URMA version in the analysed tree: URMA_API_VERSION 0.9
 * (src/urma/lib/urma/core/include/urma_api.h / urma_types.h).
 */
#ifndef BR_URMA_H
#define BR_URMA_H

#include "br_util.h"
#include "urma_api.h"

#ifdef __cplusplus
extern "C" {
#endif

/* urma context + the transport parameters shared by all jettys of a process */
typedef struct br_dev {
    char name[URMA_MAX_NAME];
    urma_device_t *dev;
    urma_device_attr_t attr;
    urma_context_t *ctx;
    uint32_t eid_index;
    urma_transport_mode_t trans_mode;
    urma_tp_type_t tp_type;
    uint8_t priority;
} br_dev_t;

/*
 * A group is ONE jfce + jfc + jfr shared by any number of jettys: every jetty of the
 * group has its own JFS (send queue) but reports its completions to the same JFC, so a
 * single poll loop drives all of them and the completion-queue resources are shared.
 * Completions arriving on a shared JFC are mixed: user_ctx must identify the jetty.
 */
typedef struct br_jetty_grp {
    urma_jfce_t *jfce;
    urma_jfc_t *jfc;
    urma_jfr_t *jfr;
    uint32_t njettys;
    bool own;        /* private group of a single jetty created by br_jetty_create() */
    bool lock_init;  /* lock has been initialised */
    pthread_mutex_t lock;
} br_jetty_grp_t;

typedef struct br_jetty {
    urma_jfce_t *jfce; /* = grp->jfce (kept for logging convenience) */
    urma_jfc_t *jfc;   /* = grp->jfc: completions of jfs (and jfr) are polled from here */
    urma_jfr_t *jfr;   /* = grp->jfr */
    br_jetty_grp_t *grp;
    urma_jetty_t *jetty;
    urma_target_jetty_t *tjetty; /* remote jetty, set by br_jetty_connect() */
    bool bound;                  /* RC: bind done, unbind needed on disconnect */
    bool advised;                /* RM on non-UB devices: advise done */
} br_jetty_t;

/*
 * trans_mode: -1 (default RC) or an urma_transport_mode_t value;
 * tp_type:    -1 (default RTP) or an urma_tp_type_t value;
 * priority:   -1 = first priority supporting tp_type, else 0..15.
 * Returns 0 on success.
 */
int br_dev_open(br_dev_t *d, const char *dev_name, int eid_index, int trans_mode, int tp_type, int priority);
void br_dev_close(br_dev_t *d);
void br_dev_dump(const br_dev_t *d);

/*
 * Shared group: br_grp_open() creates jfce + jfc + jfr, then br_grp_add() may be called
 * any number of times to add a jetty (own JFS, same JFC/JFR). jfc_depth is the TOTAL
 * completion depth of the group (clamped to the device max_jfc_depth).
 */
int br_grp_open(const br_dev_t *d, br_jetty_grp_t *g, uint32_t jfc_depth, uint32_t jfr_depth);
int br_grp_add(const br_dev_t *d, br_jetty_grp_t *g, br_jetty_t *j, uint32_t jfs_depth, bool lock_free);
/* call after every jetty of the group has been destroyed with br_jetty_destroy() */
void br_grp_close(const br_dev_t *d, br_jetty_grp_t *g);

/* creates a private group (jfce + jfc + jfr) + one jetty, the same way as urma_sample.c */
int br_jetty_create(const br_dev_t *d, br_jetty_t *j, uint32_t jfs_depth, uint32_t jfc_depth, uint32_t jfr_depth,
                    bool lock_free);
/* urma_import_jetty() + urma_bind_jetty() (RC) / urma_advise_jetty() (RM, non-UB) */
int br_jetty_connect(const br_dev_t *d, br_jetty_t *j, const urma_jetty_id_t *remote_id, const urma_token_t *token);
void br_jetty_disconnect(const br_dev_t *d, br_jetty_t *j);
void br_jetty_destroy(const br_dev_t *d, br_jetty_t *j);

urma_target_seg_t *br_seg_register(const br_dev_t *d, uint64_t va, uint64_t len, bool non_pin,
                                   const urma_token_t *token);
urma_target_seg_t *br_seg_import(const br_dev_t *d, const br_wire_seg_t *ws, const urma_token_t *token);

void br_wire_seg_from_tseg(const urma_target_seg_t *tseg, br_wire_seg_t *ws);
void br_wire_jetty_from_id(const urma_jetty_id_t *id, br_wire_jetty_t *wj);
void br_jetty_id_from_wire(const br_wire_jetty_t *wj, urma_jetty_id_t *id);

#ifdef __cplusplus
}
#endif

#endif /* BR_URMA_H */
