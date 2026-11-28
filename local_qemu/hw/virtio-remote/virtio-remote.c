#include "qemu/osdep.h"
#include "qapi/error.h"
#include "qapi/qapi-commands-virtio.h"
#include "qemu/defer-call.h"
#include "qemu/error-report.h"
#include "qemu/log.h"
#include "qemu/main-loop.h"
#include "qemu/module.h"
#include "qemu/target-info.h"
#include "qom/object_interfaces.h"
#include "hw/core/cpu.h"
#include "hw/virtio/virtio.h"
#include "hw/virtio/vhost.h"
#include "migration/qemu-file-types.h"
#include "qemu/atomic.h"
#include "hw/virtio/virtio-bus.h"
#include "hw/core/qdev-properties.h"
#include "hw/virtio/virtio-access.h"
#include "system/dma.h"
#include "system/iothread.h"
#include "system/memory.h"
#include "system/runstate.h"
#include "qemu/aio.h"
#include "qemu/host-utils.h"
#include "qemu/thread.h"
#include "qemu/rcu.h"

#include "standard-headers/linux/virtio_ids.h"
#include "standard-headers/linux/vhost_types.h"
#include "standard-headers/linux/virtio_blk.h"
#include "standard-headers/linux/virtio_console.h"
#include "standard-headers/linux/virtio_gpu.h"
#include "standard-headers/linux/virtio_net.h"
#include "standard-headers/linux/virtio_scsi.h"
#include "standard-headers/linux/virtio_i2c.h"
#include "standard-headers/linux/virtio_balloon.h"
#include "standard-headers/linux/virtio_iommu.h"
#include "standard-headers/linux/virtio_mem.h"
#include "standard-headers/linux/virtio_vsock.h"
#include "standard-headers/linux/virtio_spi.h"

#include "hw/virtio-remote/virtio-remote.h"
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <linux/errqueue.h>
#include <stdbool.h>


int env_tag;

void chenv(int new_env)
{
    if (new_env != VIRTIO_LOCAL_ENV && new_env != VIRTIO_REMOTE_ENV)
        return;
    env_tag = new_env;
}

int check_env(int tar_env)
{
    return env_tag == tar_env;
}

static GHashTable *mosaic;

void register_mosaic(VirtIODevice *vdev)
{
    if (!mosaic)
        mosaic = g_hash_table_new(g_direct_hash, g_direct_equal);
    g_hash_table_insert(mosaic, vdev, GINT_TO_POINTER(1));
}

bool is_mosaic(VirtIODevice *vdev)
{
    return vdev && mosaic &&
           g_hash_table_lookup(mosaic, vdev);
}


static GHashTable *aio_ctxs;

void register_aio_ctx(VirtIODevice *vdev, AioContext *aio_ctx)
{
    if (!aio_ctxs)
        aio_ctxs = g_hash_table_new(g_direct_hash, g_direct_equal);
    g_hash_table_insert(aio_ctxs, vdev, aio_ctx);
}

AioContext * local_search_aio_ctx(VirtIODevice *vdev)
{
    return aio_ctxs ? g_hash_table_lookup(aio_ctxs, vdev) : NULL;
}

static AioContext *vq_get_aio_ctx(VirtQueue *vq)
{
    return local_search_aio_ctx(virtqueue_get_vdev(vq));
}


typedef struct ZcPending {
    uint32_t serial;
    void **bufs;
    unsigned int n_bufs;
    unsigned int push_len;
    bool len_known;
} ZcPending;

typedef struct InflightSlot {
    void *elem;
    unsigned int seq;
    bool is_zc;
    ZcPending zc;
} InflightSlot;

typedef struct Inflight {
    uint32_t size;
    uint32_t mask;
    InflightSlot *slots;
    uint32_t head;
    uint32_t tail;
    GCond *full_cond;
    GMutex *full_lock;
} Inflight;

#define DBG_RING_N 65536
typedef struct {
    uint32_t seq, ohead, otail, newhead, tail_after;
    unsigned long tid;
} DbgClear;
static DbgClear dbg_ring[DBG_RING_N];
static int dbg_idx;

#define VR_EV_N 262144
typedef struct {
    int64_t ts;
    uint16_t type;
    uint16_t vq;
    uint32_t a, b, c;
} VrEv;
static VrEv vr_ev[VR_EV_N];
static uint64_t vr_ev_pos;
static inline void vr_ev_log(uint16_t type, VirtQueue *vq,
                             uint32_t a, uint32_t b, uint32_t c)
{
    unsigned int p = (unsigned int)qatomic_fetch_add(&vr_ev_pos, 1) % VR_EV_N;
    VrEv *e = &vr_ev[p];
    e->ts = g_get_monotonic_time();
    e->type = type;
    e->vq = vq ? (uint16_t)virtio_get_queue_index(vq) : 0xffff;
    e->a = a; e->b = b; e->c = c;
}

void vr_ev_log_ext(uint16_t type, VirtQueue *vq,
                   uint32_t a, uint32_t b, uint32_t c)
{
    vr_ev_log(type, vq, a, b, c);
}

static GMutex vr_ev_dump_lock;
static void vr_ev_dump_handler(int sig)
{
    bool from_thread = (sig == 0);
    if (from_thread) {
        g_mutex_lock(&vr_ev_dump_lock);
    }
    const char *path = check_env(VIRTIO_REMOTE_ENV)
                       ? "/tmp/vr_ring_dump_stub.txt"
                       : "/tmp/vr_ring_dump_local.txt";
    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        if (from_thread) {
            g_mutex_unlock(&vr_ev_dump_lock);
        }
        return;
    }
    char buf[256];
    uint64_t pos = vr_ev_pos;
    int n = snprintf(buf, sizeof(buf), "vr_ev_pos=%llu\n",
                     (unsigned long long)pos);
    write(fd, buf, n);
    unsigned int maxn = 131072;
    uint64_t start = pos > maxn ? pos - maxn : 0;
    for (unsigned int k = 0; k < maxn; k++) {
        VrEv *e = &vr_ev[(unsigned int)((start + k) % VR_EV_N)];
        if (!e->type) {
            continue;
        }
        n = snprintf(buf, sizeof(buf),
                     "E type=%u vq=%u a=%u b=%u c=%u ts=%ld\n",
                     e->type, e->vq, e->a, e->b, e->c, (long)e->ts);
        write(fd, buf, n);
    }
    for (unsigned int k = 0; k < VR_EV_N; k++) {
        VrEv *e = &vr_ev[(unsigned int)((pos + k) % VR_EV_N)];
        uint16_t t = e->type;
        if (t != VR_EV_LHDR && t != VR_EV_SHDR) {
            continue;
        }
        n = snprintf(buf, sizeof(buf),
                     "H type=%u vq=%u a=%u b=%u c=%u ts=%ld\n",
                     t, e->vq, e->a, e->b, e->c, (long)e->ts);
        write(fd, buf, n);
    }
    close(fd);
    if (from_thread) {
        g_mutex_unlock(&vr_ev_dump_lock);
    }
}

static void vr_ev_dump_lhdr_stderr(unsigned int n)
{
    uint64_t pos = vr_ev_pos;
    unsigned int found = 0;
    for (unsigned int k = 1; k <= VR_EV_N && found < n; k++) {
        VrEv *e = &vr_ev[(unsigned int)((pos - k) % VR_EV_N)];
        if (!e->type || e->type != VR_EV_LHDR) {
            continue;
        }
        error_report("last-LHDR[%u]: vq_nr=%u seq=%u len=%u ts=%ld",
                     found, e->a, e->b, e->c, (long)e->ts);
        found++;
    }
}


static inline InflightSlot *inflight_slot(Inflight *inf, unsigned int seq)
{
    return &inf->slots[seq & inf->mask];
}

static void *inflight_lookup(Inflight *inf, unsigned int seq)
{
    InflightSlot *slot;

    if (!inf) {
        return NULL;
    }
    uint32_t tail = qatomic_load_acquire(&inf->tail);
    if (seq >= tail) {
        return NULL;
    }
    slot = inflight_slot(inf, seq);
    return (slot->seq == seq) ? slot->elem : NULL;
}

static void inflight_publish(Inflight *inf, unsigned int seq, void *elem,
                             ZcPending *zc)
{
    InflightSlot *slot;

    vr_debug("vremote: inflight pub seq=%u head=%u tail=%u",
             seq, qatomic_load_acquire(&inf->head),
             qatomic_load_acquire(&inf->tail));
    if (inf->full_cond) {
        while (inflight_slot(inf, seq)->elem != NULL) {
            g_cond_wait(inf->full_cond, inf->full_lock);
        }
    }
    assert(inf && inflight_slot(inf, seq)->elem == NULL);
    slot = inflight_slot(inf, seq);
    slot->elem = elem;
    slot->seq = seq;
    slot->is_zc = zc != NULL;
    if (zc) {
        slot->zc = *zc;
    }
    qatomic_store_release(&inf->tail, seq + 1);
}

static void inflight_free_bufs(InflightSlot *slot)
{
    if (slot->zc.bufs) {
        for (unsigned int i = 0; i < slot->zc.n_bufs; i++) {
            if (slot->zc.bufs[i]) {
                free(slot->zc.bufs[i]);
            }
        }
        g_free(slot->zc.bufs);
        slot->zc.bufs = NULL;
    }
}

static void inflight_clear(Inflight *inf, unsigned int seq)
{
    InflightSlot *slot = inflight_slot(inf, seq);
    uint32_t head, tail;

    if (!slot->elem) {
        return;
    }
    inflight_free_bufs(slot);
    slot->elem = NULL;
    slot->is_zc = false;

    tail = qatomic_load_acquire(&inf->tail);
    head = qatomic_load_acquire(&inf->head);
    uint32_t ohead = head, otail = tail;
    while (head < tail) {
        InflightSlot *s = inflight_slot(inf, head);
        if (s->elem != NULL && s->seq == head) {
            break;
        }
        head++;
    }
    int di = qatomic_fetch_add(&dbg_idx, 1) & (DBG_RING_N - 1);
    dbg_ring[di].seq = seq;
    dbg_ring[di].ohead = ohead;
    dbg_ring[di].otail = otail;
    dbg_ring[di].newhead = head;
    qatomic_store_release(&inf->head, head);
    dbg_ring[di].tail_after = qatomic_load_acquire(&inf->tail);
    dbg_ring[di].tid = (unsigned long)pthread_self();
    if (inf->full_cond) {
        g_cond_signal(inf->full_cond);
    }
    vr_debug("vremote: inflight clear seq=%u head->%u tail=%u", seq, head,
             tail);
}

static void inflight_reset(Inflight *inf)
{
    uint32_t head, tail;

    if (!inf) {
        return;
    }
    head = qatomic_load_acquire(&inf->head);
    tail = qatomic_load_acquire(&inf->tail);
    while (head < tail) {
        InflightSlot *slot = inflight_slot(inf, head);
        inflight_free_bufs(slot);
        if (slot->elem) {
            g_free(slot->elem);
            slot->elem = NULL;
        }
        slot->is_zc = false;
        head++;
    }
    qatomic_store_release(&inf->head, tail);
}



static uint32_t vr_zc_send_min;
static unsigned vr_workers;
static unsigned vr_inflight_size;
static unsigned vr_local_batch_n;
static unsigned vr_local_batch_m;
static unsigned vr_stub_batch_n;
static unsigned vr_stub_batch_m;
static unsigned vr_stub_queue_max;
static unsigned vr_stub_merge_m;
static bool vr_buf_pool_on;

static void buf_pool_init(void);

#define VR_CONFIG_PATH "/home/waiai/svm/local_qemu/hw/virtio-remote/vr.conf"

static void vr_config_init(void)
{
    static bool inited;
    FILE *fp;
    char line[256];

    if (inited) {
        return;
    }
    inited = true;
    signal(SIGUSR1, vr_ev_dump_handler);
    if (check_env(VIRTIO_REMOTE_ENV)) {
        signal(SIGUSR2, vr_ev_dump_handler);
    }
    vr_zc_send_min   = 1024 * 1024;
    vr_workers       = 4;
    vr_inflight_size = 256;
    vr_local_batch_n = 16;
    vr_local_batch_m = 64 * 1024;
    vr_stub_batch_n  = 16;
    vr_stub_batch_m  = 64 * 1024;
    vr_stub_queue_max = 0;
    vr_stub_merge_m   = 0;
    vr_buf_pool_on   = false;

    fp = fopen(VR_CONFIG_PATH, "r");
    if (!fp) {
        return;
    }
    while (fgets(line, sizeof(line), fp)) {
        char *eq, *key, *val, *e;

        key = line;
        while (*key == ' ' || *key == '\t') {
            key++;
        }
        if (*key == '#' || *key == '\n' || *key == '\0') {
            continue;
        }
        eq = strchr(key, '=');
        if (!eq) {
            continue;
        }
        *eq = '\0';
        val = eq + 1;
        for (e = key + strlen(key); e > key &&
             (e[-1] == ' ' || e[-1] == '\t'); e--) {
            *e = '\0';
        }
        for (e = val + strlen(val); e > val &&
             (e[-1] == ' ' || e[-1] == '\t' || e[-1] == '\n' ||
              e[-1] == '\r'); e--) {
            *e = '\0';
        }

        if (strcmp(key, "zc_send_min") == 0) {
            vr_zc_send_min = strtoul(val, NULL, 0);
        } else if (strcmp(key, "workers") == 0) {
            vr_workers = strtoul(val, NULL, 0);
        } else if (strcmp(key, "inflight_size") == 0) {
            vr_inflight_size = strtoul(val, NULL, 0);
        } else if (strcmp(key, "local_batch_n") == 0) {
            vr_local_batch_n = strtoul(val, NULL, 0);
        } else if (strcmp(key, "local_batch_m") == 0) {
            vr_local_batch_m = strtoul(val, NULL, 0);
        } else if (strcmp(key, "stub_batch_n") == 0) {
            vr_stub_batch_n = strtoul(val, NULL, 0);
        } else if (strcmp(key, "stub_batch_m") == 0) {
            vr_stub_batch_m = strtoul(val, NULL, 0);
        } else if (strcmp(key, "stub_queue_max") == 0) {
            vr_stub_queue_max = strtoul(val, NULL, 0);
        } else if (strcmp(key, "stub_merge_m") == 0) {
            vr_stub_merge_m = strtoul(val, NULL, 0);
        } else if (strcmp(key, "buf_pool") == 0) {
            vr_buf_pool_on = (*val == '1' ||
                              g_ascii_strncasecmp(val, "on", 2) == 0 ||
                              g_ascii_strncasecmp(val, "yes", 3) == 0 ||
                              g_ascii_strncasecmp(val, "true", 4) == 0);
        }
    }
    fclose(fp);

    if (vr_workers == 0) {
        vr_workers = 1;
    }
    if (vr_local_batch_n > VR_BATCH_MAX) {
        vr_local_batch_n = VR_BATCH_MAX;
    }
    if (vr_stub_batch_n > VR_BATCH_MAX) {
        vr_stub_batch_n = VR_BATCH_MAX;
    }
    buf_pool_init();
}

#define VR_BUF_POOL_PGMAX    512
#define VR_BUF_POOL_MAXFREE  1024

typedef struct BufPool {
    GMutex lock;
    GSList *free[VR_BUF_POOL_PGMAX];
    unsigned int n_free;
    GHashTable *pages;
    uint64_t hits, allocs, releases, reallocs;
} BufPool;

static BufPool *buf_pool;

static void buf_pool_init(void)
{
    if (!vr_buf_pool_on || buf_pool) {
        return;
    }
    buf_pool = g_new0(BufPool, 1);
    g_mutex_init(&buf_pool->lock);
    buf_pool->pages = g_hash_table_new(g_direct_hash, g_direct_equal);
}

static void *buf_pool_alloc(size_t len)
{
    void *p;
    unsigned int pages;

    if (len == 0) {
        return NULL;
    }
    pages = QEMU_ALIGN_UP(len, getpagesize()) / getpagesize();
    if (pages > VR_BUF_POOL_PGMAX) {
        pages = VR_BUF_POOL_PGMAX;
    }
    if (buf_pool) {
        uint64_t total;
        g_mutex_lock(&buf_pool->lock);
        GSList *l = buf_pool->free[pages - 1];
        if (l) {
            buf_pool->free[pages - 1] = l->next;
            p = l->data;
            g_slist_free_1(l);
            buf_pool->n_free--;
            g_hash_table_insert(buf_pool->pages, p, GINT_TO_POINTER(pages));
            buf_pool->hits++;
            total = buf_pool->hits + buf_pool->allocs;
            if (total % 65536 == 0) {
                vr_debug("buf pool: hits=%llu allocs=%llu releases=%llu "
                         "reallocs=%llu n_free=%u",
                         (unsigned long long)buf_pool->hits,
                         (unsigned long long)buf_pool->allocs,
                         (unsigned long long)buf_pool->releases,
                         (unsigned long long)buf_pool->reallocs,
                         buf_pool->n_free);
            }
            g_mutex_unlock(&buf_pool->lock);
            return p;
        }
        buf_pool->allocs++;
        total = buf_pool->hits + buf_pool->allocs;
        if (total % 65536 == 0) {
            vr_debug("buf pool: hits=%llu allocs=%llu releases=%llu "
                     "reallocs=%llu n_free=%u",
                     (unsigned long long)buf_pool->hits,
                     (unsigned long long)buf_pool->allocs,
                     (unsigned long long)buf_pool->releases,
                     (unsigned long long)buf_pool->reallocs,
                     buf_pool->n_free);
        }
        g_mutex_unlock(&buf_pool->lock);
    }
    if (posix_memalign(&p, getpagesize(),
                       QEMU_ALIGN_UP(len, getpagesize())) != 0) {
        return NULL;
    }
    if (buf_pool) {
        g_mutex_lock(&buf_pool->lock);
        g_hash_table_insert(buf_pool->pages, p, GINT_TO_POINTER(pages));
        g_mutex_unlock(&buf_pool->lock);
    }
    return p;
}

static void buf_pool_free(void *p)
{
    gpointer pages_key;

    if (!p) {
        return;
    }
    if (!buf_pool) {
        free(p);
        return;
    }
    g_mutex_lock(&buf_pool->lock);
    pages_key = g_hash_table_lookup(buf_pool->pages, p);
    if (!pages_key) {
        g_mutex_unlock(&buf_pool->lock);
        free(p);
        return;
    }
    unsigned int pages = GPOINTER_TO_INT(pages_key);
    g_hash_table_remove(buf_pool->pages, p);
    if (buf_pool->n_free < VR_BUF_POOL_MAXFREE) {
        buf_pool->free[pages - 1] =
            g_slist_prepend(buf_pool->free[pages - 1], p);
        buf_pool->n_free++;
        buf_pool->releases++;
    } else {
        free(p);
        buf_pool->reallocs++;
    }
    g_mutex_unlock(&buf_pool->lock);
}

typedef struct ZcFdState {
    bool enabled;
    uint32_t serial;
    GSList *pending;
} ZcFdState;

static ZcFdState *zc_enable(int fd)
{
    ZcFdState *st = g_new0(ZcFdState, 1);
    int one = 1;
    st->enabled = setsockopt(fd, SOL_SOCKET, SO_ZEROCOPY, &one, sizeof(one)) == 0;
    return st;
}

static void local_drain_wake(VirtQueue *vq);

static bool local_zc_complete_one(RemoteVQueueCtx *ctx, VirtQueue *vq,
                                  InflightSlot *slot)
{
    g_mutex_lock(&ctx->zc_lock);
    VirtQueueElement *elem = slot->elem;

    inflight_free_bufs(slot);

    if (!slot->zc.len_known) {
        g_mutex_unlock(&ctx->zc_lock);
        return false;
    }

    g_mutex_lock(&ctx->vq_lock);
    virtqueue_push(vq, elem, slot->zc.push_len);
    virtio_notify(virtqueue_get_vdev(vq), vq);
    inflight_clear(ctx->inflight, slot->seq);
    g_mutex_unlock(&ctx->vq_lock);
    g_mutex_unlock(&ctx->zc_lock);
    g_free(elem);
    vr_ev_log(VR_EV_ZC, vq, slot->seq, 0, 0);
    local_drain_wake(vq);
    return true;
}

static void local_zc_drain(RemoteVQueueCtx *ctx, VirtQueue *vq)
{
    ZcFdState *st = ctx->zc;
    Inflight *inf = ctx->inflight;
    char ctrl[CMSG_SPACE(sizeof(struct sock_extended_err)) * 16];
    char data[128];

    if (!st || !inf) {
        return;
    }
    for (;;) {
        struct iovec iov = { data, sizeof(data) };
        struct msghdr m = { 0 };
        m.msg_iov = &iov;
        m.msg_iovlen = 1;
        m.msg_control = ctrl;
        m.msg_controllen = sizeof(ctrl);
        ssize_t n = recvmsg(ctx->resp_fd, &m, MSG_ERRQUEUE);
        if (n < 0) {
            break;
        }
        struct cmsghdr *cm;
        for (cm = CMSG_FIRSTHDR(&m); cm; cm = CMSG_NXTHDR(&m, cm)) {
            struct sock_extended_err *serr = (void *)CMSG_DATA(cm);
            if (serr->ee_origin != SO_EE_ORIGIN_ZEROCOPY) {
                continue;
            }
            uint32_t first = serr->ee_info;
            uint32_t last = serr->ee_data;
            uint32_t head = qatomic_load_acquire(&inf->head);
            uint32_t tail = qatomic_load_acquire(&inf->tail);
            vr_debug("vremote: zc comp first=%u last=%u scan head=%u tail=%u",
                     first, last, head, tail);
            for (uint32_t seq = head; seq < tail; seq++) {
                InflightSlot *slot = inflight_slot(inf, seq);
                bool hit;
                if (!slot->is_zc) {
                    continue;
                }
                if (first <= last) {
                    hit = slot->zc.serial >= first && slot->zc.serial <= last;
                } else {
                    hit = slot->zc.serial >= first || slot->zc.serial <= last;
                }
                if (hit) {
                    local_zc_complete_one(ctx, vq, slot);
                }
            }
        }
    }
}

static void stub_zc_drain(RemoteVQueueCtx *ctx, VirtQueue *vq)
{
    ZcFdState *st = ctx->zc;
    char ctrl[CMSG_SPACE(sizeof(struct sock_extended_err)) * 16];
    char data[128];

    if (!st) {
        return;
    }
    for (;;) {
        struct iovec iov = { data, sizeof(data) };
        struct msghdr m = { 0 };
        m.msg_iov = &iov;
        m.msg_iovlen = 1;
        m.msg_control = ctrl;
        m.msg_controllen = sizeof(ctrl);
        ssize_t n = recvmsg(ctx->resp_fd, &m, MSG_ERRQUEUE);
        if (n < 0) {
            break;
        }
        struct cmsghdr *cm;
        for (cm = CMSG_FIRSTHDR(&m); cm; cm = CMSG_NXTHDR(&m, cm)) {
            struct sock_extended_err *serr = (void *)CMSG_DATA(cm);
            if (serr->ee_origin != SO_EE_ORIGIN_ZEROCOPY) {
                continue;
            }
            uint32_t first = serr->ee_info;
            uint32_t last = serr->ee_data;
            vr_ev_log(VR_EV_SZC, vq, first, last, 0);
            GSList *it = st->pending;
            while (it) {
                ZcPending *zp = it->data;
                GSList *next = it->next;
                bool hit;
                if (first <= last) {
                    hit = zp->serial >= first && zp->serial <= last;
                } else {
                    hit = zp->serial >= first || zp->serial <= last;
                }
                if (hit) {
                    st->pending = g_slist_delete_link(st->pending, it);
                    if (zp->bufs) {
                        for (unsigned int i = 0; i < zp->n_bufs; i++) {
                            if (zp->bufs[i]) {
                                buf_pool_free(zp->bufs[i]);
                            }
                        }
                        g_free(zp->bufs);
                    }
                    g_free(zp);
                }
                it = next;
            }
        }
    }
}

static void local_zc_fd_teardown(RemoteVQueueCtx *ctx)
{
    g_mutex_lock(&ctx->vq_lock);
    inflight_reset(ctx->inflight);
    g_free(ctx->zc);
    ctx->zc = NULL;
    g_mutex_unlock(&ctx->vq_lock);
}

static void stub_zc_fd_teardown(RemoteVQueueCtx *ctx)
{
    ZcFdState *st = ctx->zc;
    GSList *list;

    if (!st) {
        return;
    }
    list = st->pending;
    st->pending = NULL;
    for (GSList *it = list; it; it = it->next) {
        ZcPending *zp = it->data;
        if (zp->bufs) {
            for (unsigned int i = 0; i < zp->n_bufs; i++) {
                if (zp->bufs[i]) {
                    buf_pool_free(zp->bufs[i]);
                }
            }
            g_free(zp->bufs);
        }
        g_free(zp);
    }
    g_slist_free(list);
    g_free(st);
    ctx->zc = NULL;
}


typedef struct Task {
    VirtQueue *vq;
    void (*fn)(void *opaque);
} Task;

typedef struct WorkerPool WorkerPool;

typedef bool (*PoolDispatch)(WorkerPool *pool, VirtQueue *vq,
                             void (*fn)(void *opaque), void *opaque);

typedef struct Worker {
    AioContext *ctx;
    QEMUBH *bh;
    QemuThread thread;
    Task task;
    int busy;
    WorkerPool *pool;
    VirtQueue **vqs;
    unsigned int n_vqs;
    unsigned int vqs_cap;
} Worker;

struct WorkerPool {
    Worker *workers;
    bool is_send;
    PoolDispatch dispatch;
    QEMUBHFunc *bh;
    const char *name;
};

static WorkerPool send_pool;
static WorkerPool recv_pool;

static void *workflow(void *opaque)
{
    Worker *w = opaque;

    rcu_register_thread();
    qemu_set_current_aio_context(w->ctx);
    while (true) {
        aio_poll(w->ctx, true);
    }
    return NULL;
}

static void worker_pool_start(WorkerPool *pool)
{
    vr_config_init();
    pool->workers = g_new0(Worker, vr_workers);
    for (int i = 0; i < vr_workers; i++) {
        Worker *w = &pool->workers[i];
        w->ctx = aio_context_new(&error_abort);
        aio_context_set_poll_params(w->ctx, 0, 0, 0, &error_abort);
        w->busy = 0;
        w->pool = pool;
        w->bh = aio_bh_new(w->ctx, pool->bh, w);
        qemu_thread_create(&w->thread, pool->name, workflow, w, QEMU_THREAD_JOINABLE);
    }
}

static inline void worker_pool_init(WorkerPool *pool, const char *name, bool is_send,
                             PoolDispatch dispatch, QEMUBHFunc bh)
{
    pool->name = name;
    pool->is_send = is_send;
    pool->dispatch = dispatch;
    pool->bh = bh;
    worker_pool_start(pool);
}

static inline Worker *worker_pool_worker(WorkerPool *pool, VirtQueue *vq)
{
    return &pool->workers[virtio_get_queue_index(vq) % vr_workers];
}

static void worker_pool_register_vq(WorkerPool *pool, VirtQueue *vq)
{
    Worker *w = worker_pool_worker(pool, vq);

    for (unsigned int i = 0; i < w->n_vqs; i++) {
        if (w->vqs[i] == vq) {
            return;
        }
    }
    if (w->n_vqs == w->vqs_cap) {
        w->vqs_cap = w->vqs_cap ? w->vqs_cap * 2 : 4;
        w->vqs = g_renew(VirtQueue *, w->vqs, w->vqs_cap);
    }
    w->vqs[w->n_vqs++] = vq;
}

static bool worker_pool_dispatch(WorkerPool *pool, VirtQueue *vq,
                                 void (*fn)(void *opaque), void *opaque)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (!ctx) {
        return false;
    }
    return pool->dispatch(pool, vq, fn, opaque);
}


static void enable_tcp_keepalive(int fd)
{
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &opt, sizeof(opt));
    int keep_idle = 30;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &keep_idle, sizeof(keep_idle));
    int keep_intvl = 5;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &keep_intvl, sizeof(keep_intvl));
    int keep_cnt = 5;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &keep_cnt, sizeof(keep_cnt));
}

static void enable_tcp_nodelay(int fd)
{
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

#define CONNECT_RETRY_TIMES 3
#define CONNECT_RETRY_DELAY_MS 500
#define CONNECT_TIMEOUT_SEC 1

#define LOCAL_NEGO_MAGIC 0x4c52434e

static int write_all(int fd, const void *buf, size_t len)
{
    size_t off = 0;
    while (off < len) {
        ssize_t n = write(fd, (const char *)buf + off, len - off);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            errno = EPIPE;
            return -1;
        }
        off += n;
    }
    return 0;
}

static int read_all(int fd, void *buf, size_t len)
{
    size_t off = 0;
    while (off < len) {
        ssize_t n = read(fd, (char *)buf + off, len - off);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            errno = ECONNRESET;
            return -1;
        }
        off += n;
    }
    return 0;
}

static int connect_with_retry(int *fdp, const struct sockaddr_in *addr,
                              bool recreate, Error **errp)
{
    int last_errno = 0;

    for (int attempt = 0; attempt < CONNECT_RETRY_TIMES; attempt++) {
        struct timeval tv = { .tv_sec = CONNECT_TIMEOUT_SEC };
        setsockopt(*fdp, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        if (connect(*fdp, (struct sockaddr *)addr, sizeof(*addr)) == 0) {
            return 0;
        }
        last_errno = errno;

        if (attempt + 1 < CONNECT_RETRY_TIMES) {
            if (recreate) {
                close(*fdp);
                *fdp = socket(AF_INET, SOCK_STREAM, 0);
                if (*fdp < 0) {
                    last_errno = errno;
                    break;
                }
            }
            g_usleep(CONNECT_RETRY_DELAY_MS * 1000);
        }
    }

    if (recreate) {
        close(*fdp);
    }
    char ipstr[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &addr->sin_addr, ipstr, sizeof(ipstr));
    error_setg_errno(errp, last_errno,
                     "failed to connect to %s:%d after %d attempts",
                     ipstr, ntohs(addr->sin_port), CONNECT_RETRY_TIMES);
    return -1;
}

int local_connect_socket(const char *ip_port, int vq_nt, int *sockets,
                         struct sockaddr_in *dst, Error **errp)
{
    char ip[64];
    int port;
    const char *at_pos = strchr(ip_port, '@');
    if (!at_pos) {
        error_setg(errp, "invalid ip_port format, expected ip@port");
        return -1;
    }
    size_t ip_len = at_pos - ip_port;
    if (ip_len >= sizeof(ip)) {
        error_setg(errp, "ip address too long");
        return -1;
    }
    memcpy(ip, ip_port, ip_len);
    ip[ip_len] = '\0';
    port = atoi(at_pos + 1);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) <= 0) {
        error_setg(errp, "invalid ip address: %s", ip);
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        error_setg_errno(errp, errno, "failed to create socket");
        return -1;
    }
    if (connect_with_retry(&fd, &addr, true, errp) < 0) {
        return -1;
    }

    int last_errno = 0;
    if (vq_nt > VIRTIO_QUEUE_MAX) {
        last_errno = EINVAL;
        goto err;
    }

    g_autofree uint16_t *src_ports = g_new(uint16_t, vq_nt);
    g_autofree uint16_t *dst_ports = g_new(uint16_t, vq_nt);
    g_autofree char *msg = g_new(char, 8 + vq_nt * 2);
    int sock_count = 0;

    for (int i = 0; i < vq_nt; i++) {
        int s = socket(AF_INET, SOCK_STREAM, 0);
        if (s < 0) {
            last_errno = errno;
            goto neg_fail;
        }
        struct sockaddr_in sin = { 0 };
        sin.sin_family = AF_INET;
        sin.sin_addr.s_addr = htonl(INADDR_ANY);
        sin.sin_port = 0;
        if (bind(s, (struct sockaddr *)&sin, sizeof(sin)) < 0) {
            last_errno = errno;
            close(s);
            goto neg_fail;
        }
        socklen_t slen = sizeof(sin);
        if (getsockname(s, (struct sockaddr *)&sin, &slen) < 0) {
            last_errno = errno;
            close(s);
            goto neg_fail;
        }
        sockets[sock_count++] = s;
        src_ports[i] = ntohs(sin.sin_port);
    }

    uint32_t magic = htonl(LOCAL_NEGO_MAGIC);
    uint32_t cnt = htonl(vq_nt);
    memcpy(msg, &magic, 4);
    memcpy(msg + 4, &cnt, 4);
    for (int i = 0; i < vq_nt; i++) {
        uint16_t p = htons(src_ports[i]);
        memcpy(msg + 8 + i * 2, &p, 2);
    }
    if (write_all(fd, msg, 8 + vq_nt * 2) < 0) {
        last_errno = errno;
        goto neg_fail;
    }

    if (read_all(fd, msg, 8) < 0) {
        last_errno = errno;
        goto neg_fail;
    }
    memcpy(&magic, msg, 4);
    memcpy(&cnt, msg + 4, 4);
    if (ntohl(magic) != LOCAL_NEGO_MAGIC || ntohl(cnt) != vq_nt) {
        last_errno = EPROTO;
        goto neg_fail;
    }
    if (read_all(fd, msg, vq_nt * 2) < 0) {
        last_errno = errno;
        goto neg_fail;
    }
    for (int i = 0; i < vq_nt; i++) {
        uint16_t p;
        memcpy(&p, msg + i * 2, 2);
        dst_ports[i] = ntohs(p);
    }

    for (int i = 0; i < vq_nt; i++) {
        dst[i] = addr;
        dst[i].sin_port = htons(dst_ports[i]);
    }

    return fd;

neg_fail:
    close(fd);
    fd = -1;
    for (int i = 0; i < sock_count; i++) {
        close(sockets[i]);
        sockets[i] = -1;
    }

err:
    if (fd >= 0) {
        close(fd);
    }
    error_setg_errno(errp, last_errno,
                     "failed to set up %d remote connections to %s:%d",
                     vq_nt, ip, port);
    return -1;
}

bool local_connect_vq(int socket, const struct sockaddr_in *addr, Error **errp)
{
    if (connect_with_retry(&socket, addr, false, errp) < 0) {
        return false;
    }
    enable_tcp_keepalive(socket);
    enable_tcp_nodelay(socket);
    return true;
}

static void local_send_handler(void *opaque);
static bool local_send_resume_park_zc(VirtQueue *vq, VirtQueueElement *elem,
                                      int *header, int *lens, uint32_t seq,
                                      unsigned int off, ssize_t total);
static bool local_send_resume_park_copy(VirtQueue *vq, VirtQueueElement *elem,
                                        int *header, int *lens, uint32_t seq,
                                        unsigned int off, ssize_t total,
                                        bool no_in);
static void local_retry_send(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (ctx && qatomic_load_acquire(&ctx->dead)) {
        return;
    }
    if (!worker_pool_dispatch(&send_pool, vq, local_send_handler, NULL)) {
        return;
    }
    AioContext *ctx_aio = vq_get_aio_ctx(vq);
    if (ctx_aio) {
        aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                           local_response_distributor, NULL, NULL, NULL, vq);
    }
}

static bool local_send_msg(VirtQueue *vq, VirtQueueElement *elem)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    if (!ctx) {
        return false;
    }
    int vq_nr = virtio_get_queue_index(vq);
    int seq = ctx->elem_index++;
    vr_debug("vremote: local send vq %d seq %d out=%u in=%u", vq_nr, seq,
                 elem->out_num, elem->in_num);
    bool no_in_bufs = (elem->in_num == 0);

    iovec *msg_sg = g_new0(iovec, elem->out_num + 2);
    int *header = g_new0(int, 4);
    header[0] = vq_nr;
    header[1] = seq;
    header[2] = elem->out_num;
    header[3] = elem->in_num;
    ssize_t total = 0;

    int *lens = g_new0(int, elem->out_num + elem->in_num);
    for (unsigned int i = 0; i < elem->out_num; i++) {
        lens[i] = elem->out_sg[i].iov_len;
        total += lens[i];
    }
    for (unsigned int i = 0; i < elem->in_num; i++) {
        lens[i + elem->out_num] = elem->in_sg[i].iov_len;
    }

    msg_sg[0].iov_base = header;
    msg_sg[0].iov_len = 4 * sizeof(int);
    msg_sg[1].iov_base = lens;
    msg_sg[1].iov_len = (elem->out_num + elem->in_num) * sizeof(int);
    memcpy(msg_sg + 2, elem->out_sg, elem->out_num * sizeof(iovec));
    total += msg_sg[0].iov_len + msg_sg[1].iov_len;

    struct msghdr msg = {
        .msg_iov = msg_sg,
        .msg_iovlen = elem->out_num + 2,
    };

    if (!ctx->zc) {
        ctx->zc = zc_enable(ctx->resp_fd);
    }
    ZcFdState *st = ctx->zc;
    ssize_t ret;
    bool used_zc = false;
    bool zc_eligible = st && st->enabled && total >= vr_zc_send_min;
    uint32_t zc_serial = 0;

    if (zc_eligible) {
        void **zc_bufs = g_new(void *, 3);
        zc_bufs[0] = header;
        zc_bufs[1] = lens;
        zc_bufs[2] = msg_sg;
        ZcPending zc = {
            .bufs = zc_bufs,
            .n_bufs = 3,
            .push_len = 0,
            .len_known = elem->in_num == 0,
        };
        g_mutex_lock(&ctx->vq_lock);
        zc.serial = st->serial++;
        inflight_publish(ctx->inflight, seq, elem, &zc);
        g_mutex_unlock(&ctx->vq_lock);
        zc_serial = zc.serial;

        g_mutex_lock(&ctx->zc_lock);
        ret = sendmsg(ctx->resp_fd, &msg, MSG_ZEROCOPY | MSG_NOSIGNAL);
        if (ret < 0 && (errno == ENOBUFS || errno == EINVAL)) {
            ret = sendmsg(ctx->resp_fd, &msg, MSG_NOSIGNAL);
        } else if (ret > 0) {
            used_zc = true;
        }
        if (used_zc && ret > 0 && (unsigned int)ret < (unsigned int)total) {
            if (!local_send_resume_park_zc(vq, elem, header, lens, seq,
                                           (unsigned int)ret, total)) {
                error_report("local qemu: zc short-write seq %u: resume state "
                             "full, request truncated", seq);
            }
            g_mutex_unlock(&ctx->zc_lock);
            AioContext *ctx_aio = vq_get_aio_ctx(vq);
            if (ctx_aio) {
                aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                                   local_response_distributor, local_retry_send,
                                   NULL, NULL, vq);
            }
            return false;
        }
        if (!used_zc && ret > 0 && (unsigned int)ret < (unsigned int)total) {
            g_mutex_lock(&ctx->vq_lock);
            InflightSlot *s = inflight_slot(ctx->inflight, seq);
            inflight_free_bufs(s);
            s->zc = (ZcPending){0};
            s->is_zc = false;
            st->serial = zc_serial;
            g_mutex_unlock(&ctx->vq_lock);
            if (!local_send_resume_park_copy(vq, elem, header, lens, seq,
                                             (unsigned int)ret, total,
                                             no_in_bufs)) {
                error_report("local qemu: copy short-write seq %u: resume "
                             "state full, request truncated", seq);
            }
            g_mutex_unlock(&ctx->zc_lock);
            AioContext *ctx_aio = vq_get_aio_ctx(vq);
            if (ctx_aio) {
                aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                                   local_response_distributor, local_retry_send,
                                   NULL, NULL, vq);
            }
            return false;
        }
        g_mutex_unlock(&ctx->zc_lock);
    } else {
        g_mutex_lock(&ctx->vq_lock);
        inflight_publish(ctx->inflight, seq, elem, NULL);
        g_mutex_unlock(&ctx->vq_lock);

        ret = sendmsg(ctx->resp_fd, &msg, MSG_NOSIGNAL);
    }

    vr_debug("vremote: local sent vq %d seq %d total=%zd ret=%zd %s",
                 vq_nr, seq, total, ret, used_zc ? "zc" : "copy");

    if (ret < 0) {
        g_mutex_lock(&ctx->vq_lock);
        InflightSlot *s = inflight_slot(ctx->inflight, seq);
        inflight_free_bufs(s);
        s->elem = NULL;
        s->seq = 0;
        s->is_zc = false;
        s->zc = (ZcPending){0};
        if (zc_eligible) {
            st->serial = zc_serial;
        }
        g_mutex_unlock(&ctx->vq_lock);

        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            g_mutex_lock(&ctx->vq_lock);
            virtqueue_unpop(vq, elem, 0);
            g_mutex_unlock(&ctx->vq_lock);
            g_free(elem);
            AioContext *ctx_aio = vq_get_aio_ctx(vq);
            if (ctx_aio) {
                aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                                   local_response_distributor, local_retry_send,
                                   NULL, NULL, vq);
            }
            return false;
        }
        error_report("local qemu: sendmsg to stub failed: %s", strerror(errno));
        return false;
    }

    if (used_zc) {
        return true;
    }

    if (zc_eligible) {
        g_mutex_lock(&ctx->vq_lock);
        InflightSlot *s = inflight_slot(ctx->inflight, seq);
        inflight_free_bufs(s);
        s->zc = (ZcPending){0};
        s->is_zc = false;
        st->serial = zc_serial;
        g_mutex_unlock(&ctx->vq_lock);
    } else {
        g_free(lens);
        g_free(header);
        g_free(msg_sg);
    }

    if (no_in_bufs) {
        g_mutex_lock(&ctx->vq_lock);
        virtqueue_push(vq, elem, 0);
        virtio_notify(virtqueue_get_vdev(vq), vq);
        inflight_clear(ctx->inflight, seq);
        g_mutex_unlock(&ctx->vq_lock);
        g_free(elem);
        return true;
    }

    return true;
}

static ssize_t local_elem_total(const VirtQueueElement *elem)
{
    ssize_t total = 4 * sizeof(int) +
                    (elem->out_num + elem->in_num) * sizeof(int);
    for (unsigned int i = 0; i < elem->out_num; i++) {
        total += elem->out_sg[i].iov_len;
    }
    return total;
}

typedef struct LocalSendResume {
    VirtQueueElement *elems[VR_BATCH_MAX];
    int *headers[VR_BATCH_MAX];
    int *lens[VR_BATCH_MAX];
    uint32_t seqs[VR_BATCH_MAX];
    unsigned int off[VR_BATCH_MAX];
    bool zc[VR_BATCH_MAX];
    bool no_in[VR_BATCH_MAX];
    void *tail[VR_BATCH_MAX];
    size_t tail_len[VR_BATCH_MAX];
    ssize_t total[VR_BATCH_MAX];
    unsigned int n;
} LocalSendResume;

static void local_send_resume_free(RemoteVQueueCtx *ctx)
{
    LocalSendResume *r = ctx->send_resume;

    if (!r) {
        return;
    }
    for (unsigned int i = 0; i < r->n; i++) {
        if (r->zc[i]) {
            g_free(r->tail[i]);
        } else {
            g_free(r->headers[i]);
            g_free(r->lens[i]);
        }
    }
    g_free(r);
    ctx->send_resume = NULL;
}

static bool local_send_resume(VirtQueue *vq)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    LocalSendResume *r = ctx->send_resume;
    int vq_nr = virtio_get_queue_index(vq);

    if (!r || r->n == 0) {
        return true;
    }
    while (r->n > 0) {
        unsigned int off = r->off[0];
        ssize_t total = r->total[0];
        ssize_t payload = total - off;
        struct iovec *sg;
        unsigned int k;
        if (r->zc[0]) {
            size_t base = (size_t)total - r->tail_len[0];
            size_t idx = (size_t)off - base;
            sg = g_new(struct iovec, 1);
            sg[0].iov_base = (char *)r->tail[0] + idx;
            sg[0].iov_len = r->tail_len[0] - idx;
            k = 1;
        } else {
            VirtQueueElement *e = r->elems[0];
            unsigned int outn = e->out_num, inn = e->in_num;
            sg = g_new(struct iovec, 2 + outn);
            k = 0;
            unsigned int seg_off = 0;
            size_t hlen = 4 * sizeof(int);
            if (off < seg_off + hlen) {
                size_t in_seg = (off > seg_off) ? (off - seg_off) : 0;
                sg[k].iov_base = (char *)r->headers[0] + in_seg;
                sg[k].iov_len = hlen - in_seg;
                k++;
            }
            seg_off += hlen;
            size_t llen = (outn + inn) * sizeof(int);
            if (off < seg_off + llen) {
                size_t in_seg = (off > seg_off) ? (off - seg_off) : 0;
                sg[k].iov_base = (char *)r->lens[0] + in_seg;
                sg[k].iov_len = llen - in_seg;
                k++;
            }
            seg_off += llen;
            for (unsigned int i = 0; i < outn; i++) {
                size_t olen = e->out_sg[i].iov_len;
                if (off < seg_off + olen) {
                    size_t in_seg = (off > seg_off) ? (off - seg_off) : 0;
                    sg[k].iov_base = (char *)e->out_sg[i].iov_base + in_seg;
                    sg[k].iov_len = olen - in_seg;
                    k++;
                }
                seg_off += olen;
            }
        }
        struct msghdr msg = { .msg_iov = sg, .msg_iovlen = k };
        ssize_t ret = sendmsg(ctx->resp_fd, &msg, MSG_NOSIGNAL);
        if (ret < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                g_free(sg);
                AioContext *ctx_aio = vq_get_aio_ctx(vq);
                if (ctx_aio) {
                    aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                                       local_response_distributor, local_retry_send,
                                       NULL, NULL, vq);
                }
                return false;
            }
            error_report("local qemu: sendmsg resume failed: %s "
                         "vq=%d off=%u total=%zd k=%u zc=%d payload=%zd",
                         strerror(errno), vq_nr, off, total, k, r->zc[0],
                         payload);
            for (unsigned int d = 0; d < k && d < 64; d++) {
                error_report("  resume iov[%u] len=%zu", d, sg[d].iov_len);
            }
            g_free(sg);
            local_send_resume_free(ctx);
            return true;
        }
        g_free(sg);
        if (ret < payload) {
            r->off[0] = off + (unsigned int)ret;
            AioContext *ctx_aio = vq_get_aio_ctx(vq);
            if (ctx_aio) {
                aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                                   local_response_distributor, local_retry_send,
                                   NULL, NULL, vq);
            }
            return false;
        }
        vr_debug("vremote: local resume vq %d seq %u", vq_nr, r->seqs[0]);
        if (r->zc[0]) {
            g_free(r->tail[0]);
        } else {
            if (r->no_in[0]) {
                g_mutex_lock(&ctx->vq_lock);
                virtqueue_push(vq, r->elems[0], 0);
                virtio_notify(virtqueue_get_vdev(vq), vq);
                inflight_clear(ctx->inflight, r->seqs[0]);
                g_mutex_unlock(&ctx->vq_lock);
                g_free(r->elems[0]);
            }
            g_free(r->headers[0]);
            g_free(r->lens[0]);
        }
        for (unsigned int i = 1; i < r->n; i++) {
            r->elems[i - 1] = r->elems[i];
            r->headers[i - 1] = r->headers[i];
            r->lens[i - 1] = r->lens[i];
            r->seqs[i - 1] = r->seqs[i];
            r->off[i - 1] = r->off[i];
            r->zc[i - 1] = r->zc[i];
            r->no_in[i - 1] = r->no_in[i];
            r->tail[i - 1] = r->tail[i];
            r->tail_len[i - 1] = r->tail_len[i];
            r->total[i - 1] = r->total[i];
        }
        r->n--;
    }
    return true;
}

static bool local_send_resume_park_zc(VirtQueue *vq, VirtQueueElement *elem,
                                      int *header, int *lens, uint32_t seq,
                                      unsigned int off, ssize_t total)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    LocalSendResume *r = ctx->send_resume;

    if (!r) {
        r = g_new0(LocalSendResume, 1);
        ctx->send_resume = r;
    }
    if (r->n >= VR_BATCH_MAX) {
        return false;
    }
    size_t hlen = 4 * sizeof(int);
    size_t llen = ((size_t)elem->out_num + (size_t)elem->in_num) * sizeof(int);
    size_t tail_len = (size_t)total - off;
    char *tail = g_malloc(tail_len);
    size_t w = 0;
    size_t seg_off = 0;
    if (off < seg_off + hlen) {
        size_t c = MIN(hlen - off, tail_len);
        memcpy(tail, (char *)header + (off - seg_off), c);
        w += c;
    }
    seg_off += hlen;
    if (off < seg_off + llen) {
        size_t l_off = off > seg_off ? off - seg_off : 0;
        size_t c = MIN(seg_off + llen - off, tail_len - w);
        memcpy(tail + w, (char *)lens + l_off, c);
        w += c;
    }
    seg_off += llen;
    for (unsigned int i = 0; i < elem->out_num && w < tail_len; i++) {
        size_t olen = elem->out_sg[i].iov_len;
        if (off < seg_off + olen) {
            size_t o_off = off > seg_off ? off - seg_off : 0;
            size_t c = MIN(seg_off + olen - off, tail_len - w);
            memcpy(tail + w, (char *)elem->out_sg[i].iov_base + o_off, c);
            w += c;
        }
        seg_off += olen;
    }
    r->elems[r->n] = elem;
    r->headers[r->n] = header;
    r->lens[r->n] = lens;
    r->seqs[r->n] = seq;
    r->off[r->n] = off;
    r->zc[r->n] = true;
    r->no_in[r->n] = false;
    r->tail[r->n] = tail;
    r->tail_len[r->n] = tail_len;
    r->total[r->n] = total;
    r->n++;
    return true;
}

static bool local_send_resume_park_copy(VirtQueue *vq, VirtQueueElement *elem,
                                        int *header, int *lens, uint32_t seq,
                                        unsigned int off, ssize_t total,
                                        bool no_in)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    LocalSendResume *r = ctx->send_resume;

    if (!r) {
        r = g_new0(LocalSendResume, 1);
        ctx->send_resume = r;
    }
    if (r->n >= VR_BATCH_MAX) {
        return false;
    }
    r->elems[r->n] = elem;
    r->headers[r->n] = header;
    r->lens[r->n] = lens;
    r->seqs[r->n] = seq;
    r->off[r->n] = off;
    r->zc[r->n] = false;
    r->no_in[r->n] = no_in;
    r->tail[r->n] = NULL;
    r->tail_len[r->n] = 0;
    r->total[r->n] = total;
    r->n++;
    return true;
}

static bool local_send_batch(VirtQueue *vq, VirtQueueElement **elems,
                             unsigned int n)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    int vq_nr = virtio_get_queue_index(vq);
    unsigned int n_iov = 0;
    ssize_t total = 0;
    int **headers, **lens_arr;
    uint32_t *seqs;
    struct iovec *msg_sg;
    unsigned int k = 0;
    ssize_t ret;

    if (!ctx) {
        return false;
    }
    ssize_t *elen_arr = g_new(ssize_t, n);
    bool *no_in = g_new(bool, n);
    for (unsigned int i = 0; i < n; i++) {
        VirtQueueElement *e = elems[i];
        n_iov += 2 + e->out_num;
        elen_arr[i] = local_elem_total(e);
        no_in[i] = (e->in_num == 0);
        total += elen_arr[i];
    }

    msg_sg = g_new(struct iovec, n_iov);
    headers = g_new(int *, n);
    lens_arr = g_new(int *, n);
    seqs = g_new(uint32_t, n);

    for (unsigned int i = 0; i < n; i++) {
        VirtQueueElement *e = elems[i];
        int *header = g_new0(int, 4);
        int *lens;
        uint32_t seq = ctx->elem_index++;

        header[0] = vq_nr;
        header[1] = seq;
        header[2] = e->out_num;
        header[3] = e->in_num;
        headers[i] = header;

        lens = g_new0(int, e->out_num + e->in_num);
        for (unsigned int j = 0; j < e->out_num; j++) {
            lens[j] = e->out_sg[j].iov_len;
        }
        for (unsigned int j = 0; j < e->in_num; j++) {
            lens[e->out_num + j] = e->in_sg[j].iov_len;
        }
        lens_arr[i] = lens;
        seqs[i] = seq;

        msg_sg[k].iov_base = header;
        msg_sg[k].iov_len = 4 * sizeof(int);
        k++;
        msg_sg[k].iov_base = lens;
        msg_sg[k].iov_len = (e->out_num + e->in_num) * sizeof(int);
        k++;
        memcpy(msg_sg + k, e->out_sg, e->out_num * sizeof(iovec));
        k += e->out_num;

        vr_debug("vremote: local send vq %d seq %u out=%u in=%u", vq_nr, seq,
                 e->out_num, e->in_num);

        g_mutex_lock(&ctx->vq_lock);
        inflight_publish(ctx->inflight, seq, e, NULL);
        g_mutex_unlock(&ctx->vq_lock);
    }

    struct msghdr msg = {
        .msg_iov = msg_sg,
        .msg_iovlen = n_iov,
    };
    ret = sendmsg(ctx->resp_fd, &msg, MSG_NOSIGNAL);

    if (ret < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            g_mutex_lock(&ctx->vq_lock);
            for (unsigned int i = 0; i < n; i++) {
                InflightSlot *s = inflight_slot(ctx->inflight, seqs[i]);
                inflight_free_bufs(s);
                s->elem = NULL;
                s->seq = 0;
                s->is_zc = false;
                s->zc = (ZcPending){0};
            }
            for (unsigned int i = n; i > 0; i--) {
                virtqueue_unpop(vq, elems[i - 1], 0);
            }
            g_mutex_unlock(&ctx->vq_lock);
            for (unsigned int i = 0; i < n; i++) {
                g_free(elems[i]);
            }
            AioContext *ctx_aio = vq_get_aio_ctx(vq);
            if (ctx_aio) {
                aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                                   local_response_distributor, local_retry_send,
                                   NULL, NULL, vq);
            }
            goto out_free;
        }
        error_report("local qemu: sendmsg batch to stub failed: %s",
                     strerror(errno));
        goto out_free;
    }
    if (ret < total) {
        unsigned int abs = (unsigned int)ret;
        unsigned int cum = 0;
        unsigned int i;
        for (i = 0; i < n; i++) {
            ssize_t elen = elen_arr[i];
            if (cum + elen <= abs) {
                VirtQueueElement *e = elems[i];
                if (no_in[i]) {
                    g_mutex_lock(&ctx->vq_lock);
                    virtqueue_push(vq, e, 0);
                    virtio_notify(virtqueue_get_vdev(vq), vq);
                    inflight_clear(ctx->inflight, seqs[i]);
                    g_mutex_unlock(&ctx->vq_lock);
                    g_free(e);
                }
                cum += elen;
            } else {
                break;
            }
        }
        LocalSendResume *r = ctx->send_resume;
        if (!r) {
            r = g_new0(LocalSendResume, 1);
            ctx->send_resume = r;
        }
        for (unsigned int j = i; j < n; j++) {
            unsigned int rj = j - i;
            r->elems[rj] = elems[j];
            r->headers[rj] = headers[j];
            r->lens[rj] = lens_arr[j];
            r->seqs[rj] = seqs[j];
            r->off[rj] = (j == i) ? abs - cum : 0;
            r->zc[rj] = false;
            r->no_in[rj] = no_in[j];
            r->tail[rj] = NULL;
            r->tail_len[rj] = 0;
            r->total[rj] = elen_arr[j];
            r->n = rj + 1;
        }
        AioContext *ctx_aio = vq_get_aio_ctx(vq);
        if (ctx_aio) {
            aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                               local_response_distributor, local_retry_send,
                               NULL, NULL, vq);
        }
        for (unsigned int k = 0; k < i; k++) {
            g_free(headers[k]);
            g_free(lens_arr[k]);
        }
        g_free(headers);
        g_free(lens_arr);
        g_free(seqs);
        g_free(msg_sg);
        g_free(elen_arr);
        g_free(no_in);
        return false;
    }

    for (unsigned int i = 0; i < n; i++) {
        VirtQueueElement *e = elems[i];
        if (no_in[i]) {
            g_mutex_lock(&ctx->vq_lock);
            virtqueue_push(vq, e, 0);
            virtio_notify(virtqueue_get_vdev(vq), vq);
            inflight_clear(ctx->inflight, seqs[i]);
            g_mutex_unlock(&ctx->vq_lock);
            g_free(e);
        }
    }

out_free:
    for (unsigned int i = 0; i < n; i++) {
        g_free(headers[i]);
        g_free(lens_arr[i]);
    }
    g_free(headers);
    g_free(lens_arr);
    g_free(seqs);
    g_free(msg_sg);
    g_free(elen_arr);
    g_free(no_in);
    return ret >= 0;
}

static void local_send_handler(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    VirtQueueElement *elem;
    VirtQueueElement *batch[VR_BATCH_MAX];
    unsigned int n_batch = 0;
    ssize_t batch_bytes = 0;
    unsigned int pops = 0;

    if (!ctx) {
        return;
    }
    if (qatomic_load_acquire(&ctx->dead)) {
        return;
    }
    vr_ev_log(VR_EV_DRAIN, vq, 0, 0, 0);
    if (ctx->send_resume) {
        if (!local_send_resume(vq)) {
            return;
        }
    }
    if (!ctx->zc) {
        ctx->zc = zc_enable(ctx->resp_fd);
    }
    ZcFdState *st = ctx->zc;

    while (true) {
        Inflight *inf = ctx->inflight;
        if (inf && inflight_slot(inf, ctx->elem_index)->elem != NULL) {
            vr_ev_log(VR_EV_BREAK, vq, 1 , pops,
                      qatomic_load_acquire(&inf->head));
            break;
        }
        g_mutex_lock(&ctx->vq_lock);
        elem = virtqueue_pop(vq, sizeof(VirtQueueElement));
        g_mutex_unlock(&ctx->vq_lock);
        if (!elem) {
            vr_ev_log(VR_EV_BREAK, vq, 0 , pops,
                      virtio_queue_get_last_avail_idx(virtqueue_get_vdev(vq),
                                                      virtio_get_queue_index(vq)));
            break;
        }
        pops++;
        vr_ev_log(VR_EV_POP, vq,
                  virtio_queue_get_last_avail_idx(virtqueue_get_vdev(vq),
                                                  virtio_get_queue_index(vq)),
                  inf ? (uint32_t)(qatomic_load_acquire(&inf->tail) -
                                   qatomic_load_acquire(&inf->head)) : 0,
                  0);
        if (st && st->enabled &&
            local_elem_total(elem) >= vr_zc_send_min) {
            if (n_batch) {
                if (!local_send_batch(vq, batch, n_batch)) {
                    n_batch = 0;
                    batch_bytes = 0;
                    g_mutex_lock(&ctx->vq_lock);
                    virtqueue_unpop(vq, elem, 0);
                    g_mutex_unlock(&ctx->vq_lock);
                    g_free(elem);
                    break;
                }
                n_batch = 0;
                batch_bytes = 0;
            }
            if (!local_send_msg(vq, elem)) { 
                vr_ev_log(VR_EV_BREAK, vq, 2 , pops, 0);
                break;
            }
            continue;
        }
        batch[n_batch++] = elem;
        batch_bytes += local_elem_total(elem);
        if (n_batch >= vr_local_batch_n || batch_bytes >= vr_local_batch_m) {
            if (!local_send_batch(vq, batch, n_batch)) {
                n_batch = 0;
                batch_bytes = 0;
                vr_ev_log(VR_EV_BREAK, vq, 3 , pops, 0);
                break;
            }
            n_batch = 0;
            batch_bytes = 0;
        }
    }
    if (n_batch) {
        local_send_batch(vq, batch, n_batch);
    }
    if (pops == 0) {
        vr_ev_log(VR_EV_BREAK, vq, 4 , pops, 0);
    }
}

static void local_drain_wake(VirtQueue *vq)
{
    bool ok = worker_pool_dispatch(&send_pool, vq, local_send_handler, NULL);
    vr_ev_log(VR_EV_WAKE, vq, ok ? 1 : 0, 0, 0);
}

typedef struct LocalRecvState {
    int stage;
    unsigned int hdr_off;
    uint8_t hdr[12];
    VirtQueueElement *cur;
    unsigned int cur_seq;
    unsigned int cur_off;
    unsigned int need_len;
} LocalRecvState;


static void local_shutdown_bh(void *opaque)
{
    qemu_system_shutdown_request(SHUTDOWN_CAUSE_HOST_ERROR);
}

static void local_conn_lost_bh(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (ctx && ctx->resp_fd >= 0) {
        AioContext *aio_ctx = vq_get_aio_ctx(vq);
        if (aio_ctx) {
            aio_set_fd_handler(aio_ctx, ctx->resp_fd,
                               NULL, NULL, NULL, NULL, NULL);
        }
        close(ctx->resp_fd);
        ctx->resp_fd = -1;
    }
}

static void local_conn_lost(VirtQueue *vq)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (!ctx) {
        return;
    }
    if (qatomic_xchg(&ctx->dead, 1)) {
        return;
    }
    vr_ev_dump_lhdr_stderr(8);
    vr_ev_dump_handler(0);
    AioContext *aio_ctx = vq_get_aio_ctx(vq);
    if (aio_ctx) {
        aio_bh_schedule_oneshot(aio_ctx, local_conn_lost_bh, vq);
    }
    aio_bh_schedule_oneshot(qemu_get_aio_context(), local_shutdown_bh, NULL);
}

static void local_response_handler(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    int fd = ctx->resp_fd;

    local_zc_drain(ctx, vq);

    LocalRecvState *rs = ctx->recv;
    if (!rs) {
        rs = g_new0(LocalRecvState, 1);
        ctx->recv = rs;
    }

    while (true) {
        if (qatomic_load_acquire(&ctx->dead)) {
            return;
        }
        if (rs->stage == 0) {
            ssize_t n = recv(fd, rs->hdr + rs->hdr_off,
                             sizeof(rs->hdr) - rs->hdr_off, 0);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    return;
                }
                error_report("local qemu: recv resp header failed: %s",
                             strerror(errno));
                goto conn_err;
            }
            if (n == 0) {
                error_report("local qemu: stub closed vq connection");
                goto conn_err;
            }
            rs->hdr_off += n;
            vr_ev_log(VR_EV_LHDRR, vq, rs->hdr_off - n, n, rs->hdr_off);
            if (rs->hdr_off < sizeof(rs->hdr)) {
                return;
            }
            int vq_nr, seq, len;
            memcpy(&vq_nr, rs->hdr, 4);
            memcpy(&seq, rs->hdr + 4, 4);
            memcpy(&len, rs->hdr + 8, 4);
            vr_ev_log(VR_EV_LHDR, vq, vq_nr, seq, len);
            if (vq_nr != virtio_get_queue_index(vq)) {
                error_report("local qemu: resp vq_nr %d, expected %d "
                             "(hdr=[%d %d %d] hdr_off=%d stage=%d cur_seq=%d "
                             "cur_off=%d need=%d fd=%d)",
                             vq_nr, virtio_get_queue_index(vq),
                             ((int *)rs->hdr)[0], ((int *)rs->hdr)[1],
                             ((int *)rs->hdr)[2], rs->hdr_off, rs->stage,
                             rs->cur_seq, rs->cur_off, rs->need_len, fd);
                goto conn_err;
            }
            rs->cur = inflight_lookup(ctx->inflight, seq);
            if (!rs->cur) {
                error_report("local qemu: no pending elem for seq %d", seq);
                goto conn_err;
            }
            rs->cur_seq = seq;
            rs->need_len = len;
            rs->cur_off = 0;
            rs->stage = 1;
            if (seq == 0) {
                vr_debug("vremote: vq %d first resp len=%d", vq_nr, len);
            }
        }

        if (rs->stage == 1) {
            VirtQueueElement *elem = rs->cur;
            if (rs->cur_off < rs->need_len) {
                unsigned int off = 0;
                unsigned int i;
                for (i = 0; i < elem->in_num; i++) {
                    if (rs->cur_off < off + elem->in_sg[i].iov_len) {
                        break;
                    }
                    off += elem->in_sg[i].iov_len;
                }
                ssize_t n;
                if (i >= elem->in_num) {
                    unsigned int want = rs->need_len - rs->cur_off;
                    char drop[256];
                    n = recv(fd, drop, MIN(sizeof(drop), want), 0);
                } else {
                    unsigned int iov_off = rs->cur_off - off;
                    unsigned int want = MIN(elem->in_sg[i].iov_len - iov_off,
                                            rs->need_len - rs->cur_off);
                    n = recv(fd, (char *)elem->in_sg[i].iov_base + iov_off,
                             want, 0);
                }
                if (n < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        return;
                    }
                    error_report("local qemu: recv resp data failed: %s",
                                 strerror(errno));
                    goto conn_err;
                }
                if (n == 0) {
                    error_report("local qemu: stub closed vq connection mid-data");
                    goto conn_err;
                }
                rs->cur_off += n;
                vr_ev_log(VR_EV_LDATA, vq, rs->cur_seq, rs->cur_off - n, n);
            }
            if (rs->cur_off >= rs->need_len) {
                rs->stage = 2;
            }
        }

        if (rs->stage == 2) {
            VirtQueueElement *elem = rs->cur;
            vr_debug("vremote: local resp vq %d seq %d len=%d",
                         virtio_get_queue_index(vq), rs->cur_seq, rs->need_len);
            Inflight *inf = ctx->inflight;
            InflightSlot *slot = inf ? inflight_slot(inf, rs->cur_seq) : NULL;
            if (slot && slot->is_zc) {
                slot->zc.push_len = rs->need_len;
                slot->zc.len_known = true;
                if (!slot->zc.bufs) {
                    g_mutex_lock(&ctx->vq_lock);
                    virtqueue_push(vq, elem, rs->need_len);
                    virtio_notify(virtqueue_get_vdev(vq), vq);
                    inflight_clear(ctx->inflight, rs->cur_seq);
                    g_mutex_unlock(&ctx->vq_lock);
                    g_free(elem);
                    local_drain_wake(vq);
                }
            } else {
                g_mutex_lock(&ctx->vq_lock);
                virtqueue_push(vq, elem, rs->need_len);
                virtio_notify(virtqueue_get_vdev(vq), vq);
                inflight_clear(ctx->inflight, rs->cur_seq);
                g_mutex_unlock(&ctx->vq_lock);
                g_free(elem);
                vr_ev_log(VR_EV_RESP, vq, rs->cur_seq, 0, 0);
                local_drain_wake(vq);
            }
            rs->stage = 0;
            rs->hdr_off = 0;
            rs->cur = NULL;
            rs->cur_off = 0;
            rs->need_len = 0;
        }
    }

conn_err:
    Inflight *inf = ctx->inflight;
    InflightSlot *slot = inf ? inflight_slot(inf, rs->cur_seq) : NULL;
    bool cur_in_flight = slot && slot->elem == rs->cur;
    local_zc_fd_teardown(ctx);
    if (rs->cur) {
        if (!cur_in_flight) {
            g_free(rs->cur);
        }
        rs->cur = NULL;
    }
    rs->stage = 0;
    rs->hdr_off = 0;
    rs->cur_off = 0;
    rs->need_len = 0;
    local_conn_lost(vq);
}


int virtio_device_start_ioeventfd_impl_local(VirtIODevice *vdev, AioContext *aio_ctx)
{
    VirtioBusState *qbus = VIRTIO_BUS(qdev_get_parent_bus(DEVICE(vdev)));
    int i, r;
    vr_ev_log_ext(VR_EV_ISTART, virtio_get_queue(vdev, 0), 1, 0, 0);
    vr_debug("vremote: start_ioeventfd_impl_local");
    memory_region_transaction_begin();
    for (i = 0; i < VIRTIO_QUEUE_MAX; i++) {
        if (!virtio_queue_get_num(vdev, i))
            continue;
        r = virtio_bus_set_host_notifier(qbus, i, true);
        if (r != 0) {
            fprintf(stderr, "virtio-blk failed to set host notifier (%d)\n", r);
            goto assign_err;
        }
    }
    memory_region_transaction_commit();
    for (i = 0; i < VIRTIO_QUEUE_MAX; i++) {
        if (!virtio_queue_get_num(vdev, i))
            continue;
        VirtQueue *vq = virtio_get_queue(vdev, i);
        virtio_queue_aio_attach_host_notifier(vq, aio_ctx);
    }

    return 0;

assign_err:
    memory_region_transaction_commit();
    for (i = 0; i < VIRTIO_QUEUE_MAX; i++) {
        if (!virtio_queue_get_num(vdev, i))
            continue;
        virtio_bus_set_host_notifier(qbus, i, false);
    }
    memory_region_transaction_commit();
    for (i = 0; i < VIRTIO_QUEUE_MAX; i++) {
        if (!virtio_queue_get_num(vdev, i))
            continue;
        virtio_bus_cleanup_host_notifier(qbus, i);
    }
    return 0;
}

void remote_virtio_device_stop_ioeventfd_impl(VirtIODevice *vdev)
{
    VirtioBusState *qbus = VIRTIO_BUS(qdev_get_parent_bus(DEVICE(vdev)));
    AioContext *aio_ctx = local_search_aio_ctx(vdev);
    int n, r;

    vr_ev_log_ext(VR_EV_ISTOP, virtio_get_queue(vdev, 0), 1, 0, 0);

    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        VirtQueue *vq = virtio_get_queue(vdev, n);
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        virtio_queue_aio_detach_host_notifier(vq, aio_ctx);
    }

    memory_region_transaction_begin();
    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        r = virtio_bus_set_host_notifier(qbus, n, false);
        assert(r >= 0);
    }
    memory_region_transaction_commit();

    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        virtio_bus_cleanup_host_notifier(qbus, n);
    }
}

void local_notifier_distributor(EventNotifier *n)
{
    VirtQueue *vq = host_notifier_to_vq(n);
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (ctx && qatomic_load_acquire(&ctx->dead)) {
        event_notifier_test_and_clear(n);
        return;
    }
    vr_ev_log(VR_EV_KICK, vq, ctx ? (uint32_t)ctx->kick_pending : 0, 0,
              (uint32_t)event_notifier_get_fd(n));
    vr_debug("vremote: kick vq %d", virtio_get_queue_index(vq));
    worker_pool_dispatch(&send_pool, vq, local_send_handler,
                         GINT_TO_POINTER(1));
}

void local_response_distributor(void *opaque)
{
    VirtQueue *vq = opaque;

    worker_pool_dispatch(&recv_pool, vq, local_response_handler, NULL);
}


static void local_worker_bh(void *opaque)
{
    Worker *w = opaque;

    if (w->task.fn) {
        w->task.fn(w->task.vq);
    }
    qatomic_set(&w->busy, 0);
    if (w->pool->is_send) {
        for (unsigned int i = 0; i < w->n_vqs; i++) {
            VirtQueue *vq = w->vqs[i];
            RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
            if (ctx && qatomic_xchg(&ctx->kick_pending, 0)) {
                vr_ev_log(VR_EV_REPLAY, vq, 1, 0, 0);
                w->task.fn(vq);
            }
        }
    }
}

static bool local_dispatch(WorkerPool *pool, VirtQueue *vq,
                           void (*fn)(void *opaque), void *opaque)
{
    bool clear_kick = opaque != NULL;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    Worker *w = worker_pool_worker(pool, vq);

    if (clear_kick) {
        event_notifier_test_and_clear(virtqueue_get_host_notifier(vq));
        qatomic_set(&ctx->kick_pending, 1);
    }
    if (qatomic_cmpxchg(&w->busy, 0, 1) != 0) {
        if (pool->is_send) {
            qatomic_set(&ctx->kick_pending, 1);
        }
        return false;
    }
    if (clear_kick) {
        qatomic_set(&ctx->kick_pending, 0);
    }
    w->task.vq = vq;
    w->task.fn = fn;
    vr_ev_log(VR_EV_CLAIM, vq, clear_kick ? 1 : 0, 1, 0);
    qemu_bh_schedule(w->bh);
    return true;
}

void local_register_vq(VirtQueue *vq)
{
    worker_pool_register_vq(&send_pool, vq);
}


int remote_accept(const char *ip_port, Error **errp)
{
    char ip[64];
    int port;
    const char *at_pos = strchr(ip_port, '@');
    if (!at_pos) {
        error_setg(errp, "invalid ip_port format, expected ip@port");
        return -1;
    }
    size_t ip_len = at_pos - ip_port;
    if (ip_len >= sizeof(ip)) {
        error_setg(errp, "ip address too long");
        return -1;
    }
    memcpy(ip, ip_port, ip_len);
    ip[ip_len] = '\0';
    port = atoi(at_pos + 1);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        error_setg_errno(errp, errno, "failed to create listen socket");
        return -1;
    }
    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        error_setg_errno(errp, errno, "failed to bind %s:%d", ip, port);
        close(listen_fd);
        return -1;
    }
    if (listen(listen_fd, 8) < 0) {
        error_setg_errno(errp, errno, "failed to listen on %s:%d", ip, port);
        close(listen_fd);
        return -1;
    }
    return listen_fd;
}

void remote_accept_handler(void *opaque)
{
    RemoteAccept *sctx = opaque;
    int *vq_listen = NULL;
    uint16_t *dst_ports = NULL;
    char *msg = NULL;
    int vq_nt = 0;
    int ctl_fd = -1;

    ctl_fd = accept(sctx->listen_fd, NULL, NULL);
    if (ctl_fd < 0) {
        error_report("remote stub: accept control connection failed: %s",
                     strerror(errno));
        goto fail;
    }

    char hdr[8];
    if (read_all(ctl_fd, hdr, sizeof(hdr)) < 0) {
        error_report("remote stub: read_all ctl header failed (errno=%d %s)",
                     errno, strerror(errno));
        goto fail;
    }
    uint32_t magic;
    uint32_t cnt;
    memcpy(&magic, hdr, 4);
    memcpy(&cnt, hdr + 4, 4);
    magic = ntohl(magic);
    cnt = ntohl(cnt);
    if (magic != LOCAL_NEGO_MAGIC || cnt == 0 || cnt > VIRTIO_QUEUE_MAX) {
        error_report("remote stub: bad negotiation header (magic %x, vq %u)",
                     magic, cnt);
        goto fail;
    }
    vq_nt = cnt;
    msg = g_new(char, 8 + vq_nt * 2);
    if (read_all(ctl_fd, msg, vq_nt * 2) < 0) {
        error_report("remote stub: read_all ctl src_ports failed (errno=%d %s)",
                     errno, strerror(errno));
        goto fail;
    }

    vq_listen = g_new(int, vq_nt);
    dst_ports = g_new(uint16_t, vq_nt);
    for (int i = 0; i < vq_nt; i++) {
        vq_listen[i] = -1;
    }
    int opt = 1;
    for (int i = 0; i < vq_nt; i++) {
        struct sockaddr_in vaddr;
        memset(&vaddr, 0, sizeof(vaddr));
        vaddr.sin_family = AF_INET;
        vaddr.sin_addr.s_addr = htonl(INADDR_ANY);
        vaddr.sin_port = 0;
        vq_listen[i] = socket(AF_INET, SOCK_STREAM, 0);
        if (vq_listen[i] < 0 ||
            setsockopt(vq_listen[i], SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0 ||
            bind(vq_listen[i], (struct sockaddr *)&vaddr, sizeof(vaddr)) < 0 ||
            listen(vq_listen[i], 1) < 0) {
            error_report("remote stub: allocate vq listen socket failed: %s",
                         strerror(errno));
            goto fail;
        }
        socklen_t slen = sizeof(vaddr);
        if (getsockname(vq_listen[i], (struct sockaddr *)&vaddr, &slen) < 0) {
            error_report("remote stub: getsockname failed: %s", strerror(errno));
            goto fail;
        }
        dst_ports[i] = ntohs(vaddr.sin_port);
    }

    uint32_t rep_magic = htonl(LOCAL_NEGO_MAGIC);
    uint32_t rep_cnt = htonl(vq_nt);
    memcpy(msg, &rep_magic, 4);
    memcpy(msg + 4, &rep_cnt, 4);
    for (int i = 0; i < vq_nt; i++) {
        uint16_t p = htons(dst_ports[i]);
        memcpy(msg + 8 + i * 2, &p, 2);
    }
    if (write_all(ctl_fd, msg, 8 + vq_nt * 2) < 0) {
        error_report("remote stub: write_all ctl reply failed (errno=%d %s)",
                     errno, strerror(errno));
        goto fail;
    }

    int vq_idx = 0;
    for (int n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        VirtQueue *vq = virtio_get_queue(sctx->vdev, n);
        if (!virtio_queue_get_num(sctx->vdev, n)) {
            continue;
        }
        if (vq_idx >= vq_nt) {
            error_report("remote stub: more active vqs than negotiated");
            goto fail;
        }
        int vq_fd = accept(vq_listen[vq_idx], NULL, NULL);
        close(vq_listen[vq_idx]);
        vq_listen[vq_idx] = -1;
        if (vq_fd < 0) {
            error_report("remote stub: accept vq connection failed: %s",
                         strerror(errno));
            goto fail;
        }
        int flags = fcntl(vq_fd, F_GETFL, 0);
        if (flags >= 0) {
            fcntl(vq_fd, F_SETFL, flags | O_NONBLOCK);
        }
        enable_tcp_nodelay(vq_fd);
        RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
        if (!ctx) {
            ctx = g_new0(RemoteVQueueCtx, 1);
            virtqueue_set_remote_ctx(vq, ctx);
        }
        ctx->resp_fd = vq_fd;
        ctx->vq_nr = n;
        remote_vq_ctx_init(ctx, virtio_queue_get_num(sctx->vdev, n), false);
        ctx->zc = zc_enable(vq_fd);
        stub_register_vq(vq);
        aio_set_fd_handler(sctx->aio_ctx, vq_fd,
                           stub_distributor, NULL, NULL, NULL, vq);
        vq_idx++;
    }
    if (vq_idx != vq_nt) {
        error_report("remote stub: negotiated %d vqs, accepted %d",
                     vq_nt, vq_idx);
        goto fail;
    }

    close(ctl_fd);
    return;

fail:
    if (vq_listen) {
        for (int i = 0; i < vq_nt; i++) {
            if (vq_listen[i] >= 0) {
                close(vq_listen[i]);
            }
        }
    }
    for (int n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        VirtQueue *vq = virtio_get_queue(sctx->vdev, n);
        RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
        if (ctx && ctx->resp_fd > 0) {
            aio_set_fd_handler(sctx->aio_ctx, ctx->resp_fd,
                               NULL, NULL, NULL, NULL, NULL);
            stub_teardown_vq(vq);
            remote_vq_ctx_destroy(ctx);
            virtqueue_set_remote_ctx(vq, NULL);
            g_free(ctx);
        }
    }
    if (ctl_fd >= 0) {
        close(ctl_fd);
    }
}

typedef struct StubResp {
    int *header;
    struct iovec *iov;
    int iov_cnt;
    unsigned int len;
    void **in_bufs;
    unsigned int n_in_sg;
    unsigned int sent;
    bool zc_deferred;
    unsigned int total;
    void *tail;
    unsigned int tail_base;
} StubResp;

static void stub_resp_free(StubResp *sr, unsigned int sent_sgs,
                           bool zc_deferred)
{
    g_free(sr->tail);
    if (zc_deferred) {
        for (unsigned int i = sent_sgs; i < sr->n_in_sg; i++) {
            buf_pool_free(sr->in_bufs[i]);
        }
    } else {
        g_free(sr->header);
        g_free(sr->iov);
        for (unsigned int i = 0; i < sr->n_in_sg; i++) {
            buf_pool_free(sr->in_bufs[i]);
        }
    }
    g_free(sr->in_bufs);
    g_free(sr);
}

typedef struct StubReq {
    unsigned int elem_index;
    unsigned int out_num, in_num;
    struct iovec *out_sg;
    struct iovec *in_sg;
    bool handed;
} StubReq;

static void stub_req_free(StubReq *req, bool free_bufs)
{
    if (free_bufs) {
        for (unsigned int i = 0; i < req->out_num; i++) {
            g_free(req->out_sg[i].iov_base);
        }
        for (unsigned int i = 0; i < req->in_num; i++) {
            buf_pool_free(req->in_sg[i].iov_base);
        }
    }
    g_free(req->out_sg);
    g_free(req->in_sg);
    g_free(req);
}

static void stub_send_detach(VirtQueue *vq)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (ctx && ctx->send_full && ctx->resp_fd >= 0) {
        AioContext *ctx_aio = vq_get_aio_ctx(vq);
        if (ctx_aio) {
            aio_set_fd_handler(ctx_aio, ctx->resp_fd, NULL, NULL,
                               NULL, NULL, NULL);
        }
        ctx->send_full = false;
    }
}

static void stub_send_writable(void *opaque);

static unsigned int stub_resp_len(const StubResp *sr)
{
    unsigned int total = 0;

    for (unsigned int i = 0; i < sr->iov_cnt; i++) {
        total += sr->iov[i].iov_len;
    }
    return total;
}

static unsigned int stub_resp_iov_tail(const StubResp *sr, unsigned int from,
                                       struct iovec *out, unsigned int cap)
{
    unsigned int n = 0, off = 0;
    bool started = false;

    for (unsigned int i = 0; i < sr->iov_cnt && n < cap; i++) {
        unsigned int len = sr->iov[i].iov_len;
        if (from >= off + len) {
            off += len;
            continue;
        }
        if (!started) {
            out[n].iov_base = (char *)sr->iov[i].iov_base + (from - off);
            out[n].iov_len = len - (from - off);
            started = true;
        } else {
            out[n].iov_base = sr->iov[i].iov_base;
            out[n].iov_len = len;
        }
        n++;
        off += len;
    }
    return n;
}

static unsigned int stub_resp_copy_range(const StubResp *sr, unsigned int from,
                                         void *dst, unsigned int n)
{
    unsigned int off = 0, done = 0;
    char *out = dst;

    for (unsigned int i = 0; i < sr->iov_cnt && done < n; i++) {
        unsigned int len = sr->iov[i].iov_len;
        if (from + done >= off + len) {
            off += len;
            continue;
        }
        unsigned int start = (from + done) - off;
        unsigned int take = MIN(len - start, n - done);
        memcpy(out + done, (char *)sr->iov[i].iov_base + start, take);
        done += take;
        off += len;
    }
    return done;
}

static bool stub_send_batch(int fd, StubResp **batch, unsigned int n,
                            Inflight *win, VirtQueue *vq, Worker *w)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    unsigned int seq0 = qatomic_load_acquire(&win->head);
    unsigned int n_iov = 0, k = 0;
    struct iovec *msg_sg;
    unsigned int total = 0;
    ssize_t ret;
    unsigned int i;

    for (i = 0; i < n; i++) {
        total += stub_resp_len(batch[i]);
        n_iov += batch[i]->iov_cnt;
    }
    msg_sg = g_new(struct iovec, n_iov);
    for (i = 0; i < n; i++) {
        if (i == 0 && batch[0]->sent > 0) {
            k += stub_resp_iov_tail(batch[0], batch[0]->sent, msg_sg + k,
                                    n_iov - k);
        } else {
            memcpy(msg_sg + k, batch[i]->iov,
                   batch[i]->iov_cnt * sizeof(struct iovec));
            k += batch[i]->iov_cnt;
        }
    }
    struct msghdr msg = { .msg_iov = msg_sg, .msg_iovlen = k };
    if (k > 0 && batch[0]->header[0] == 0 && batch[0]->header[1] == 0 &&
        batch[0]->header[2] == 0) {
        error_report("remote stub: BATCH HEAD ZERO HDR seq0=%u sent=%u "
                     "iov_base=%p total=%u", seq0, batch[0]->sent,
                     batch[0]->iov[0].iov_base, batch[0]->total);
        for (unsigned int h = 0; h < 4 && h < k; h++) {
            unsigned char *p = msg_sg[h].iov_base;
            error_report("  iov[%u] base=%p len=%llu: %02x %02x %02x %02x "
                         "%02x %02x %02x %02x %02x %02x %02x %02x",
                         h, p, (unsigned long long)msg_sg[h].iov_len,
                         p[0], p[1], p[2], p[3], p[4], p[5], p[6], p[7],
                         p[8], p[9], p[10], p[11]);
        }
    }
    ret = sendmsg(fd, &msg, MSG_NOSIGNAL);
    g_free(msg_sg);

    if (ret < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        ctx->send_full = true;
        aio_set_fd_handler(vq_get_aio_ctx(vq), fd,
                           stub_distributor, stub_send_writable,
                           NULL, NULL, vq);
        return false;
    }
    if (ret < 0) {
        static unsigned int efa_probe;
        if (efa_probe++ < 3) {
            error_report("remote stub: sendmsg resp batch failed: %s "
                         "(n=%u k=%u total=%u seq0=%u)",
                         strerror(errno), n, k, total, seq0);
            for (unsigned int j = 0; j < n && j < 8; j++) {
                error_report("  batch[%u]: seq=%u sent=%u iov_cnt=%u total=%u "
                             "header=%p iov=%p", j, seq0 + j, batch[j]->sent,
                             batch[j]->iov_cnt, batch[j]->total, batch[j]->header,
                             batch[j]->iov);
                for (unsigned int v = 0; v < batch[j]->iov_cnt; v++) {
                    error_report("    iov[%u]: base=%p len=%llu",
                                 v, batch[j]->iov[v].iov_base,
                                 (unsigned long long)batch[j]->iov[v].iov_len);
                }
            }
        }
        return false;
    }

    unsigned int abs = batch[0]->sent + (unsigned int)ret;
    unsigned int cum = 0;
    for (i = 0; i < n; i++) {
        unsigned int blen = stub_resp_len(batch[i]);
        if (cum + blen <= abs) {
            stub_resp_free(batch[i], batch[i]->iov_cnt - 1, false);
            inflight_clear(win, seq0 + i);
            cum += blen;
        } else {
            break;
        }
    }
    if (i < n) {
        batch[i]->sent = abs - cum;
        ctx->send_full = true;
        aio_set_fd_handler(vq_get_aio_ctx(vq), fd,
                           stub_distributor, stub_send_writable,
                           NULL, NULL, vq);
        return false;
    }
    return true;
}


static void stub_send_err_teardown(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (!ctx) {
        return;
    }
    AioContext *ctx_aio = vq_get_aio_ctx(vq);
    if (ctx_aio && ctx->resp_fd >= 0) {
        aio_set_fd_handler(ctx_aio, ctx->resp_fd, NULL, NULL, NULL, NULL, NULL);
    }
    stub_teardown_vq(vq);
}

static void stub_log_send_probe(VirtQueue *vq, unsigned int seq,
                                unsigned int sent, const struct msghdr *msg)
{
    unsigned int req = 0;
    for (unsigned int i = 0; i < msg->msg_iovlen; i++) {
        req += msg->msg_iov[i].iov_len;
    }
    vr_ev_log(VR_EV_SRES, vq, seq, sent, req);
    if (msg->msg_iovlen > 0 && msg->msg_iov[0].iov_base) {
        const unsigned char *p = msg->msg_iov[0].iov_base;
        uint32_t b0, b1;
        memcpy(&b0, p, 4);
        memcpy(&b1, p + 4, 4);
        vr_ev_log(VR_EV_SRDMP, vq, seq, b0, b1);
    }
}

static void stub_send_task(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    Worker *w = worker_pool_worker(&send_pool, vq);
    Inflight *win;
    int fd;

    if (!ctx) {
        return;
    }
    qatomic_set(&ctx->send_busy, 1);
    if (qatomic_load_acquire(&ctx->dead)) {
        stub_send_detach(vq);
        goto out;
    }
    stub_zc_drain(ctx, vq);
    vr_ev_log(VR_EV_SDRAIN, vq, 0, 0, 0);

    win = ctx->inflight;
    fd = ctx->resp_fd;
    if (!win || fd < 0) {
        goto out;
    }
    for (;;) {
        StubResp *batch[VR_BATCH_MAX];
        unsigned int n = 0;
        ssize_t bytes = 0;
        ZcFdState *st = ctx->zc;

        while (n < vr_stub_batch_n && bytes < vr_stub_batch_m) {
            unsigned int seq = qatomic_load_acquire(&win->head) + n;
            StubResp *sr = inflight_lookup(win, seq);
            if (!sr) {
                break;
            }
            if (ctx->send_full) {
                break;
            }
            if (st && st->enabled && sr->len >= vr_zc_send_min) {
                break;
            }
            batch[n++] = sr;
            bytes += sr->len;
        }
        if (n > 0) {
            if (ctx->send_full) {
                goto out;
            }
            unsigned int seq0 = qatomic_load_acquire(&win->head);
            vr_ev_log(VR_EV_SBHD, vq, batch[0]->header[0], batch[0]->header[1],
                      batch[0]->header[2]);
            if (!stub_send_batch(fd, batch, n, win, vq, w)) {
                goto out;
            }
            vr_ev_log(VR_EV_SSEND, vq, seq0, n, 0);
            continue;
        }

        unsigned int seq = qatomic_load_acquire(&win->head);
        StubResp *sr = inflight_lookup(win, seq);
        if (!sr) {
            break;
        }
        vr_ev_log(VR_EV_SRPT, vq, seq, (uint32_t)(uintptr_t)sr, sr->total);
        if (ctx->send_full) {
            goto out;
        }
        if (sr->sent == 0) {
            vr_ev_log(VR_EV_SHDR, vq, sr->header[0], sr->header[1],
                      sr->header[2]);
        }

        struct iovec *tail_sg = NULL;
        struct msghdr msg;
        bool used_zc = false;
        ssize_t ret;
        if (sr->sent > 0) {
            if (sr->tail) {
                struct iovec tail_io = {
                    .iov_base = (char *)sr->tail + (sr->sent - sr->tail_base),
                    .iov_len = sr->total - sr->sent,
                };
                msg = (struct msghdr){ .msg_iov = &tail_io, .msg_iovlen = 1 };
                vr_ev_log(VR_EV_SRBT, vq, seq, 1, msg.msg_iovlen);
                vr_ev_log(VR_EV_SRTA, vq, seq,
                          (uint32_t)(uintptr_t)sr->tail, sr->tail_base);
            } else {
                tail_sg = g_new(struct iovec, sr->iov_cnt);
                unsigned int n_tail = stub_resp_iov_tail(sr, sr->sent, tail_sg,
                                                         sr->iov_cnt);
                msg = (struct msghdr){ .msg_iov = tail_sg, .msg_iovlen = n_tail };
                vr_ev_log(VR_EV_SRBT, vq, seq, 0, msg.msg_iovlen);
            }
            stub_log_send_probe(vq, seq, sr->sent, &msg);
            ret = sendmsg(fd, &msg, MSG_NOSIGNAL);
        } else if (st && st->enabled && sr->len >= vr_zc_send_min) {
            msg = (struct msghdr){ .msg_iov = sr->iov,
                                   .msg_iovlen = sr->iov_cnt };
            stub_log_send_probe(vq, seq, sr->sent, &msg);
            ret = sendmsg(fd, &msg, MSG_ZEROCOPY | MSG_NOSIGNAL);
            if (ret < 0 && (errno == ENOBUFS || errno == EINVAL)) {
                ret = sendmsg(fd, &msg, MSG_NOSIGNAL);
            } else if (ret > 0) {
                used_zc = true;
            }
        } else {
            msg = (struct msghdr){ .msg_iov = sr->iov,
                                   .msg_iovlen = sr->iov_cnt };
            stub_log_send_probe(vq, seq, sr->sent, &msg);
            ret = sendmsg(fd, &msg, MSG_NOSIGNAL);
        }
        g_free(tail_sg);
        if (ret < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            ctx->send_full = true;
            aio_set_fd_handler(vq_get_aio_ctx(vq), fd,
                               stub_distributor, stub_send_writable,
                               NULL, NULL, vq);
            goto out;
        }
        if (ret < 0) {
            error_report("remote stub: sendmsg resp failed: %s",
                         strerror(errno));
            AioContext *ctx_aio = vq_get_aio_ctx(vq);
            if (ctx_aio) {
                aio_bh_schedule_oneshot(ctx_aio, stub_send_err_teardown, vq);
            }
            goto out;
        }
        vr_debug("vremote: stub send vq %d seq %u len %u",
                     virtio_get_queue_index(vq), seq, sr->len);
        vr_ev_log(VR_EV_SSEND, vq, seq, 1, 0);
        vr_ev_log(VR_EV_SSND, vq, seq, (unsigned int)ret,
                  sr->total - sr->sent);

        unsigned int payload = sr->total - sr->sent;
        if ((unsigned int)ret < payload) {
            sr->sent += (unsigned int)ret;
            vr_ev_log(VR_EV_SSWR, vq, seq, sr->sent, sr->total - sr->sent);
            if (used_zc) {
                unsigned int tail_len = sr->total - sr->sent;
                sr->tail = g_malloc(tail_len);
                sr->tail_base = sr->sent;
                unsigned int copied = stub_resp_copy_range(sr, sr->sent,
                                                           sr->tail, tail_len);
                vr_ev_log(VR_EV_SRSN, vq, seq, tail_len, copied);
                unsigned int sgs = sr->iov_cnt - 1;
                void **bufs = g_new(void *, 2 + sgs);
                unsigned int m = 0;
                bufs[m++] = sr->header;
                bufs[m++] = sr->iov;
                for (unsigned int i = 0; i < sgs; i++) {
                    bufs[m++] = sr->in_bufs[i];
                }
                ZcPending *zp = g_new0(ZcPending, 1);
                zp->serial = st->serial++;
                zp->bufs = bufs;
                zp->n_bufs = m;
                st->pending = g_slist_prepend(st->pending, zp);
                sr->zc_deferred = true;
            }
            ctx->send_full = true;
            aio_set_fd_handler(w->ctx, fd, NULL, stub_send_writable,
                               NULL, NULL, vq);
            goto out;
        }

        unsigned int sgs = sr->iov_cnt - 1;
        if (used_zc) {
            void **bufs = g_new(void *, 2 + sgs);
            unsigned int m = 0;
            bufs[m++] = sr->header;
            bufs[m++] = sr->iov;
            for (unsigned int i = 0; i < sgs; i++) {
                bufs[m++] = sr->in_bufs[i];
            }
            ZcPending *zp = g_new0(ZcPending, 1);
            zp->serial = st->serial++;
            zp->bufs = bufs;
            zp->n_bufs = m;
            st->pending = g_slist_prepend(st->pending, zp);
        }
        if (sr->zc_deferred) {
            g_free(sr->tail);
            g_free(sr->in_bufs);
            g_free(sr);
        } else {
            stub_resp_free(sr, sgs, used_zc);
        }
        inflight_clear(win, seq);
    }
    g_mutex_lock(&ctx->push_lock);
    g_cond_broadcast(&ctx->push_cond);
    g_mutex_unlock(&ctx->push_lock);
out:
    qatomic_set(&ctx->send_busy, 0);
}

static void stub_send_writable(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);

    if (!ctx) {
        return;
    }
    ctx->send_full = false;
    AioContext *ctx_aio = vq_get_aio_ctx(vq);
    if (ctx_aio && ctx->resp_fd >= 0) {
        aio_set_fd_handler(ctx_aio, ctx->resp_fd,
                           stub_distributor, NULL, NULL, NULL, vq);
    }
    if (qatomic_load_acquire(&ctx->dead)) {
        return;
    }
    worker_pool_dispatch(&send_pool, vq, stub_send_task, NULL);
}

typedef struct StubRecvState {
    int stage;
    unsigned int hdr_off;
    uint8_t hdr[16];
    unsigned int seq;
    unsigned int out_num, in_num;
    unsigned int lens_off;
    int *lens;
    unsigned int out_total;
    unsigned int data_off;
    struct iovec *out_sg;
    struct iovec *in_sg;
} StubRecvState;

static void stub_recv_state_reset(StubRecvState *rs)
{
    if (!rs) {
        return;
    }
    g_free(rs->lens);
    rs->lens = NULL;
    if (rs->out_sg) {
        for (unsigned int i = 0; i < rs->out_num && rs->out_sg[i].iov_base; i++) {
            g_free(rs->out_sg[i].iov_base);
        }
        g_free(rs->out_sg);
        rs->out_sg = NULL;
    }
    if (rs->in_sg) {
        for (unsigned int i = 0; i < rs->in_num && rs->in_sg[i].iov_base; i++) {
            buf_pool_free(rs->in_sg[i].iov_base);
        }
        g_free(rs->in_sg);
        rs->in_sg = NULL;
    }
    rs->stage = 0;
    rs->hdr_off = 0;
    rs->lens_off = 0;
    rs->data_off = 0;
    rs->out_total = 0;
    rs->out_num = 0;
    rs->in_num = 0;
    rs->seq = 0;
}

static void stub_recv_state_free(StubRecvState *rs)
{
    if (!rs) {
        return;
    }
    stub_recv_state_reset(rs);
    g_free(rs);
}

static StubReq *stub_recv_req(RemoteVQueueCtx *ctx, int fd)
{
    StubRecvState *rs = ctx->recv;

    if (!rs) {
        rs = g_new0(StubRecvState, 1);
        ctx->recv = rs;
    }

    while (true) {
        if (rs->stage == 0) {
            ssize_t n = recv(fd, rs->hdr + rs->hdr_off,
                             sizeof(rs->hdr) - rs->hdr_off, 0);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    return NULL;
                }
                error_report("remote stub: recv req header failed: %s",
                             strerror(errno));
                stub_recv_state_reset(rs);
                return NULL;
            }
            if (n == 0) {
                error_report("remote stub: local qemu closed vq connection");
                stub_recv_state_reset(rs);
                return NULL;
            }
            rs->hdr_off += n;
            if (rs->hdr_off < sizeof(rs->hdr)) {
                return NULL;
            }
            int vq_nr;
            memcpy(&vq_nr, rs->hdr, 4);
            memcpy(&rs->seq, rs->hdr + 4, 4);
            memcpy(&rs->out_num, rs->hdr + 8, 4);
            memcpy(&rs->in_num, rs->hdr + 12, 4);
            if (vq_nr != ctx->vq_nr) {
                error_report("remote stub: req vq_nr %d, expected %d",
                             vq_nr, ctx->vq_nr);
                stub_recv_state_reset(rs);
                return NULL;
            }
            if (rs->out_num > VIRTQUEUE_MAX_SIZE ||
                rs->in_num > VIRTQUEUE_MAX_SIZE) {
                error_report("remote stub: bogus out_num %u in_num %u",
                             rs->out_num, rs->in_num);
                stub_recv_state_reset(rs);
                return NULL;
            }
            rs->lens = g_new0(int, rs->out_num + rs->in_num);
            rs->out_sg = g_new0(struct iovec, rs->out_num);
            rs->in_sg = g_new0(struct iovec, rs->in_num);
            rs->stage = 1;
            vr_debug("vremote: stub recv vq %d seq %d out=%u in=%u",
                         vq_nr, rs->seq, rs->out_num, rs->in_num);
        }

        if (rs->stage == 1) {
            size_t lens_bytes = (rs->out_num + rs->in_num) * sizeof(int);
            unsigned int in_total = 0;
            ssize_t n = recv(fd, (char *)rs->lens + rs->lens_off,
                             lens_bytes - rs->lens_off, 0);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    return NULL;
                }
                error_report("remote stub: recv req lens failed: %s",
                             strerror(errno));
                stub_recv_state_reset(rs);
                return NULL;
            }
            if (n == 0) {
                error_report("remote stub: local qemu closed vq mid-lens");
                stub_recv_state_reset(rs);
                return NULL;
            }
            rs->lens_off += n;
            if (rs->lens_off < lens_bytes) {
                return NULL;
            }
            rs->out_total = 0;
            for (unsigned int i = 0; i < rs->out_num; i++) {
                rs->out_sg[i].iov_len = rs->lens[i];
                rs->out_sg[i].iov_base = g_new(char, rs->out_sg[i].iov_len);
                rs->out_total += rs->out_sg[i].iov_len;
            }
            for (unsigned int i = 0; i < rs->in_num; i++) {
                in_total += rs->lens[rs->out_num + i];
            }
            if (vr_stub_merge_m > 0 && rs->in_num > 1 &&
                in_total > 0 && in_total <= vr_stub_merge_m) {
                rs->in_sg[0].iov_len = in_total;
                rs->in_sg[0].iov_base = buf_pool_alloc(in_total);
                if (!rs->in_sg[0].iov_base) {
                    error_report("remote stub: buf_pool_alloc(%u) failed: %s",
                                 in_total, strerror(errno));
                    stub_recv_state_reset(rs);
                    return NULL;
                }
                rs->in_num = 1;
            } else {
                for (unsigned int i = 0; i < rs->in_num; i++) {
                    rs->in_sg[i].iov_len = rs->lens[rs->out_num + i];
                    if (rs->in_sg[i].iov_len == 0) {
                        rs->in_sg[i].iov_base = NULL;
                    } else {
                        rs->in_sg[i].iov_base = buf_pool_alloc(rs->in_sg[i].iov_len);
                        if (!rs->in_sg[i].iov_base) {
                            error_report("remote stub: buf_pool_alloc failed: %s",
                                         strerror(errno));
                            stub_recv_state_reset(rs);
                            return NULL;
                        }
                    }
                }
            }
            rs->stage = 2;
        }

        if (rs->stage == 2) {
            if (rs->data_off < rs->out_total) {
                unsigned int off = 0, i;
                for (i = 0; i < rs->out_num; i++) {
                    if (rs->data_off < off + rs->out_sg[i].iov_len) {
                        break;
                    }
                    off += rs->out_sg[i].iov_len;
                }
                unsigned int iov_off = rs->data_off - off;
                ssize_t n = recv(fd, (char *)rs->out_sg[i].iov_base + iov_off,
                                 rs->out_sg[i].iov_len - iov_off, 0);
                if (n < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK) {
                        return NULL;
                    }
                    error_report("remote stub: recv req data failed: %s",
                                 strerror(errno));
                    stub_recv_state_reset(rs);
                    return NULL;
                }
                if (n == 0) {
                    error_report("remote stub: local qemu closed vq mid-data");
                    stub_recv_state_reset(rs);
                    return NULL;
                }
                rs->data_off += n;
                if (rs->data_off < rs->out_total) {
                    continue;
                }
            }

            StubReq *req = g_new0(StubReq, 1);
            req->elem_index = rs->seq;
            req->out_num = rs->out_num;
            req->in_num = rs->in_num;
            req->out_sg = rs->out_sg;
            req->in_sg = rs->in_sg;
            rs->out_sg = NULL;
            rs->in_sg = NULL;
            vr_debug("vremote: stub req complete vq %d seq %d out=%u in=%u",
                         ctx->vq_nr, rs->seq, req->out_num, req->in_num);
            stub_recv_state_reset(rs);
            return req;
        }
    }
}

static void stub_drive_queue(VirtQueue *vq, RemoteVQueueCtx *ctx)
{
    int before;

    qatomic_set(&ctx->in_handle, 1);
    while ((before = qatomic_load_acquire(&ctx->req_count)) > 0) {
        virtqueue_call_handle_output(vq);
        if (qatomic_load_acquire(&ctx->dead)) {
            break;
        }
        if (qatomic_load_acquire(&ctx->req_count) >= before) {
            break;
        }
    }
}

static void stub_handle_task(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    int fd;

    if (!ctx) {
        return;
    }
    qatomic_set(&ctx->handle_busy, 1);
    if (qatomic_load_acquire(&ctx->dead)) {
        goto out;
    }
    fd = ctx->resp_fd;
    if (fd < 0) {
        goto out;
    }
    for (;;) {
        if (vr_stub_queue_max > 0 &&
            qatomic_load_acquire(&ctx->req_count) >= vr_stub_queue_max &&
            qatomic_load_acquire(&ctx->in_handle)) {
            break;
        }
        if (qatomic_load_acquire(&ctx->req_count) > 0 &&
            !qatomic_load_acquire(&ctx->in_handle)) {
            stub_drive_queue(vq, ctx);
            if (qatomic_load_acquire(&ctx->dead)) {
                break;
            }
        }
        StubReq *req = stub_recv_req(ctx, fd);
        if (!req) {
            break;
        }
        if (qatomic_load_acquire(&ctx->dead)) {
            stub_req_free(req, true);
            break;
        }
        vr_ev_log(VR_EV_SREQ, vq, req->elem_index, 0, 0);
        g_queue_push_tail(ctx->req_queue, req);
        qatomic_store_release(&ctx->req_count,
                              g_queue_get_length(ctx->req_queue));
        if (qatomic_load_acquire(&ctx->in_handle)) {
            continue;
        }
        stub_drive_queue(vq, ctx);
        if (qatomic_load_acquire(&ctx->dead)) {
            break;
        }
    }
    if (qatomic_load_acquire(&ctx->dead)) {
        StubReq *r;
        while ((r = g_queue_pop_head(ctx->req_queue))) {
            stub_req_free(r, !r->handed);
        }
        qatomic_store_release(&ctx->req_count, 0);
        qatomic_store_release(&ctx->in_handle, 0);
    }
out:
    qatomic_set(&ctx->handle_busy, 0);
}


void stub_distributor(void *opaque)
{
    VirtQueue *vq = opaque;
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    int fd = ctx->resp_fd;
    char probe;

    ssize_t n = recv(fd, &probe, 1, MSG_PEEK);
    if (n == 0) {
        error_report("remote stub: local qemu closed vq connection");
        goto conn_err;
    }
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            vr_ev_log(VR_EV_SDISP, vq, 1, 0, 0);
            if (!qatomic_load_acquire(&ctx->dead)) {
                worker_pool_dispatch(&send_pool, vq, stub_send_task, NULL);
            }
            return;
        }
        error_report("remote stub: recv req probe failed: %s", strerror(errno));
        goto conn_err;
    }
    vr_ev_log(VR_EV_SDISP, vq, 0, 0, 0);
    if (!qatomic_load_acquire(&ctx->dead) &&
        !(vr_stub_queue_max > 0 &&
          qatomic_load_acquire(&ctx->req_count) >= vr_stub_queue_max &&
          qatomic_load_acquire(&ctx->in_handle))) {
        worker_pool_dispatch(&recv_pool, vq, stub_handle_task, NULL);
    }
    return;

conn_err:
    AioContext *ctx_aio = vq_get_aio_ctx(vq);
    if (ctx_aio) {
        aio_set_fd_handler(ctx_aio, fd, NULL, NULL, NULL, NULL, NULL);
    }
    stub_teardown_vq(vq);
}

bool remote_virtio_queue_empty(void *opaque)
{
    RemoteVQueueCtx *ctx = opaque;
    return qatomic_load_acquire(&ctx->req_count) == 0;
}

static VirtQueueElement *remote_stub_virtqueue_alloc_element(size_t sz,
                                                             unsigned int out_num,
                                                             unsigned int in_num)
{
    VirtQueueElement *elem;
    size_t in_addr_ofs = QEMU_ALIGN_UP(sz, __alignof__(elem->in_addr[0]));
    size_t out_addr_ofs = in_addr_ofs + in_num * sizeof(elem->in_addr[0]);
    size_t out_addr_end = out_addr_ofs + out_num * sizeof(elem->out_addr[0]);
    size_t in_sg_ofs = QEMU_ALIGN_UP(out_addr_end, __alignof__(elem->in_sg[0]));
    size_t out_sg_ofs = in_sg_ofs + in_num * sizeof(elem->in_sg[0]);
    size_t out_sg_end = out_sg_ofs + out_num * sizeof(elem->out_sg[0]);

    assert(sz >= sizeof(VirtQueueElement));
    elem = g_malloc(out_sg_end);
    elem->out_num = out_num;
    elem->in_num = in_num;
    elem->in_addr = (void *)elem + in_addr_ofs;
    elem->out_addr = (void *)elem + out_addr_ofs;
    elem->in_sg = (void *)elem + in_sg_ofs;
    elem->out_sg = (void *)elem + out_sg_ofs;
    return elem;
}

void *remote_stub_virtqueue_pop(VirtQueue *vq, size_t sz)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    StubReq *req;
    VirtQueueElement *ret;
    int out_num, in_num;

    if (!ctx) {
        return NULL;
    }
    req = g_queue_pop_head(ctx->req_queue);
    if (!req) {
        return NULL;
    }
    qatomic_store_release(&ctx->req_count, g_queue_get_length(ctx->req_queue));
    out_num = req->out_num;
    in_num = req->in_num;
    ret = remote_stub_virtqueue_alloc_element(sz, out_num, in_num);
    ret->index = req->elem_index;
    vr_ev_log(VR_EV_SPOP, vq, req->elem_index, out_num, in_num);
    ret->ndescs = 1;
    ret->in_order_filled = false;
    ret->len = 0;
    for (int i = 0; i < out_num; i++) {
        ret->out_addr[i] = 0;
        ret->out_sg[i] = req->out_sg[i];
    }
    for (int i = 0; i < in_num; i++) {
        ret->in_addr[i] = 0;
        ret->in_sg[i] = req->in_sg[i];
    }
    stub_req_free(req, false);
    return ret;
}

void remote_stub_virtqueue_push(VirtQueue *vq, const VirtQueueElement *elem,
                                unsigned int len)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    StubResp *sr = NULL;

    if (ctx && elem->in_num > 0) {
        int *resp_header = g_new0(int, 3);
        resp_header[0] = ctx->vq_nr;
        resp_header[1] = elem->index;
        resp_header[2] = len;

        unsigned int sgs = 0, cnt = 0;
        while (cnt < len && sgs < elem->in_num) {
            cnt += elem->in_sg[sgs++].iov_len;
        }
        if (cnt < len) {
            error_report("remote stub: resp len %u exceeds in_sg capacity %u",
                         len, cnt);
            g_free(resp_header);
        } else {
            iovec *resp_iov = g_new0(iovec, sgs + 1);
            resp_iov[0].iov_base = resp_header;
            resp_iov[0].iov_len = 3 * sizeof(int);
            memcpy(resp_iov + 1, elem->in_sg, sizeof(iovec) * sgs);
            resp_iov[sgs].iov_len -= (cnt - len);

            sr = g_new0(StubResp, 1);
            sr->header = resp_header;
            sr->iov = resp_iov;
            sr->iov_cnt = sgs + 1;
            sr->len = len;
            sr->total = resp_iov[0].iov_len + len;
            sr->n_in_sg = elem->in_num;
            sr->in_bufs = g_new(void *, elem->in_num);
            for (unsigned int i = 0; i < elem->in_num; i++) {
                sr->in_bufs[i] = elem->in_sg[i].iov_base;
            }
            vr_debug("vremote: stub push vq %d elem %u len %u",
                         ctx->vq_nr, elem->index, len);
        }
    }

    for (unsigned int i = 0; i < elem->out_num && elem->out_sg[i].iov_base; i++) {
        g_free(elem->out_sg[i].iov_base);
    }

    g_mutex_lock(&ctx->push_lock);
    if (qatomic_load_acquire(&ctx->dead)) {
        g_mutex_unlock(&ctx->push_lock);
        if (sr) {
            stub_resp_free(sr, sr->iov_cnt - 1, false);
        } else {
            for (unsigned int i = 0; i < elem->in_num && elem->in_sg[i].iov_base; i++) {
                buf_pool_free(elem->in_sg[i].iov_base);
            }
        }
        return;
    }
    if (sr) {
        Inflight *win = ctx->inflight;
        if (!win) {
            g_mutex_unlock(&ctx->push_lock);
            stub_resp_free(sr, sr->iov_cnt - 1, false);
            return;
        }
        while (win->tail - qatomic_load_acquire(&win->head) >=
               win->size) {
            vr_ev_log(VR_EV_SPUSHW, vq, win->tail, win->head, 0);
            g_cond_wait(&ctx->push_cond, &ctx->push_lock);
            if (qatomic_load_acquire(&ctx->dead)) {
                g_mutex_unlock(&ctx->push_lock);
                stub_resp_free(sr, sr->iov_cnt - 1, false);
                return;
            }
        }
        inflight_publish(win, win->tail, sr, NULL);
        vr_ev_log(VR_EV_SPUSH, vq, win->tail - 1, 0, 0);
    } else {
        for (unsigned int i = 0; i < elem->in_num && elem->in_sg[i].iov_base; i++) {
            buf_pool_free(elem->in_sg[i].iov_base);
        }
    }
    qatomic_store_release(&ctx->in_handle, 0);
    Inflight *win = ctx->inflight;
    bool want_send = win && !ctx->send_full &&
                     qatomic_load_acquire(&win->head) <
                         qatomic_load_acquire(&win->tail);
    g_mutex_unlock(&ctx->push_lock);
    if (qatomic_load_acquire(&ctx->req_count) > 0) {
        worker_pool_dispatch(&recv_pool, vq, stub_handle_task, NULL);
    }
    if (want_send) {
        worker_pool_dispatch(&send_pool, vq, stub_send_task, NULL);
    }
}


static void stub_worker_bh(void *opaque)
{
    Worker *w = opaque;

    if (w->task.fn) {
        w->task.fn(w->task.vq);
    }
    qatomic_set(&w->busy, 0);
    for (unsigned int i = 0; i < w->n_vqs; i++) {
        VirtQueue *vq = w->vqs[i];
        RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
        Inflight *win;
        if (!ctx || qatomic_load_acquire(&ctx->dead)) {
            continue;
        }
        win = ctx->inflight;
        if (win && !ctx->send_full &&
            qatomic_load_acquire(&win->head) <
                qatomic_load_acquire(&win->tail)) {
            uint32_t h = qatomic_load_acquire(&win->head);
            if (inflight_slot(win, h)->elem != NULL) {
                worker_pool_dispatch(&send_pool, vq, stub_send_task, NULL);
            }
        }
        if (!w->pool->is_send &&
            qatomic_load_acquire(&ctx->req_count) > 0 &&
            !qatomic_load_acquire(&ctx->in_handle)) {
            worker_pool_dispatch(&recv_pool, vq, stub_handle_task, NULL);
        }
    }
}

static bool stub_dispatch(WorkerPool *pool, VirtQueue *vq,
                          void (*fn)(void *opaque), void *opaque)
{
    Worker *w = worker_pool_worker(pool, vq);

    w->task.vq = vq;
    w->task.fn = fn;
    qemu_bh_schedule(w->bh);
    return true;
}

void stub_register_vq(VirtQueue *vq)
{
    worker_pool_register_vq(&recv_pool, vq);
    worker_pool_register_vq(&send_pool, vq);
}

static void stub_win_release(Inflight *win)
{
    uint32_t head = qatomic_load_acquire(&win->head);
    uint32_t tail = qatomic_load_acquire(&win->tail);

    for (uint32_t seq = head; seq < tail; seq++) {
        InflightSlot *slot = inflight_slot(win, seq);
        if (!slot->elem) {
            continue;
        }
        StubResp *sr = slot->elem;
        stub_resp_free(sr, sr->iov_cnt - 1, sr->zc_deferred);
        slot->elem = NULL;
    }
    g_free(win->slots);
    g_free(win);
}

void stub_teardown_vq(VirtQueue *vq)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    int fd;

    if (!ctx) {
        return;
    }
    fd = ctx->resp_fd;
    qatomic_set(&ctx->dead, 1);
    g_mutex_lock(&ctx->push_lock);
    g_cond_broadcast(&ctx->push_cond);
    g_mutex_unlock(&ctx->push_lock);
    while (qatomic_load_acquire(&ctx->handle_busy) ||
           qatomic_load_acquire(&ctx->send_busy)) {
        g_usleep(1000);
    }
    stub_send_detach(vq);
    stub_zc_fd_teardown(ctx);
    {
        StubReq *r;
        while ((r = g_queue_pop_head(ctx->req_queue))) {
            stub_req_free(r, !r->handed);
        }
        qatomic_store_release(&ctx->req_count, 0);
    }
    stub_recv_state_free(ctx->recv);
    ctx->recv = NULL;
    g_mutex_lock(&ctx->push_lock);
    if (ctx->inflight) {
        stub_win_release(ctx->inflight);
        ctx->inflight = NULL;
    }
    g_mutex_unlock(&ctx->push_lock);
    if (fd >= 0) {
        close(fd);
        ctx->resp_fd = -1;
    }
}


void start_local_env(void)
{
    worker_pool_init(&send_pool, "v-send", true, local_dispatch, local_worker_bh);
    worker_pool_init(&recv_pool, "v-recv", false, local_dispatch, local_worker_bh);
}

void start_remote_env(void)
{
    worker_pool_init(&send_pool, "s-send", false, stub_dispatch, stub_worker_bh);
    worker_pool_init(&recv_pool, "s-recv", false, stub_dispatch, stub_worker_bh);
}


void remote_vq_ctx_init(RemoteVQueueCtx *ctx, unsigned int vring_num,
                        bool local_side)
{
    vr_config_init();
    g_mutex_init(&ctx->vq_lock);
    g_mutex_init(&ctx->zc_lock);
    g_mutex_init(&ctx->push_lock);
    g_cond_init(&ctx->push_cond);
    g_cond_init(&ctx->inflight_cond);
    ctx->inflight = NULL;
    ctx->req_queue = g_queue_new();
    ctx->in_handle = 0;
    ctx->req_count = 0;
    ctx->dead = 0;
    ctx->handle_busy = 0;
    ctx->send_busy = 0;
    ctx->send_full = false;
    if (vring_num > 0) {
        Inflight *inf = g_new0(Inflight, 1);
        inf->size = vr_inflight_size ? pow2ceil(vr_inflight_size)
                                     : pow2ceil(vring_num);
        inf->mask = inf->size - 1;
        inf->slots = g_new0(InflightSlot, inf->size);
        ctx->inflight = inf;
        if (local_side) {
            inf->full_cond = &ctx->inflight_cond;
            inf->full_lock = &ctx->vq_lock;
        }
    }
}

void remote_vq_ctx_destroy(RemoteVQueueCtx *ctx)
{
    g_mutex_lock(&ctx->vq_lock);
    if (check_env(VIRTIO_LOCAL_ENV) && ctx->inflight) {
        Inflight *inf = ctx->inflight;
        inflight_reset(inf);
        g_free(inf->slots);
        g_free(inf);
        ctx->inflight = NULL;
    }
    if (check_env(VIRTIO_LOCAL_ENV)) {
        g_free(ctx->recv);
        ctx->recv = NULL;
        g_free(ctx->zc);
        ctx->zc = NULL;
        local_send_resume_free(ctx);
    }
    g_mutex_unlock(&ctx->vq_lock);
    if (check_env(VIRTIO_REMOTE_ENV)) {
        stub_recv_state_free(ctx->recv);
        ctx->recv = NULL;
        if (ctx->inflight) {
            stub_win_release(ctx->inflight);
            ctx->inflight = NULL;
        }
        StubReq *r;
        while ((r = g_queue_pop_head(ctx->req_queue))) {
            stub_req_free(r, !r->handed);
        }
        qatomic_store_release(&ctx->req_count, 0);
    }
    g_queue_free(ctx->req_queue);
    ctx->req_queue = NULL;
    g_mutex_clear(&ctx->push_lock);
    g_cond_clear(&ctx->push_cond);
    g_cond_clear(&ctx->inflight_cond);
    g_mutex_clear(&ctx->zc_lock);
    g_mutex_clear(&ctx->vq_lock);
}