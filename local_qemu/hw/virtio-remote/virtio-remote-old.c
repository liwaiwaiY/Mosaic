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
#include <sys/uio.h>
#include <poll.h>
#include <liburing.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdarg.h>
#include <stdatomic.h>


#define IO_URING_DEPTH 32 
#define RING_SIZE (IO_URING_DEPTH * 4)









#define LOCAL_LOG_DIR  "/home/waiai/SvmExp/local/svm/log"
#define REMOTE_LOG_DIR "/home/waiai/SvmExp/remote/log"



GHashTable *gsi_stubs = NULL;

GHashTable *gsi_ctxes = NULL;

GHashTable *set_aio = NULL;

GHashTable* ids = NULL;

static struct io_uring send_uring_data;
static struct io_uring *send_uring = &send_uring_data;

static struct io_uring resp_uring_data;
static struct io_uring *resp_uring = &resp_uring_data;

typedef struct CommCTX {
    bool used;
    bool sending;
    bool recving;
    int sent;
    int recved;
    int notified;
    sem_t sem1;
    sem_t sem2;
    VirtQueueElement **ring;
} CommCTX;

bool check_virtio_device_remote(VirtIODevice *vdev)
{
    if (!gsi_stubs) 
        return false;

    if (!DEVICE(vdev)->id) 
        return false;

    return g_hash_table_contains(ids, DEVICE(vdev)->id);
}

bool check_origin_qemu_in_iothread(VirtIODevice *vdev)
{
    if (!set_aio)
        return false;
    return g_hash_table_contains(set_aio, DEVICE(vdev)->id);
}

void remote_virtio_register_aio(VirtIODevice *vdev)
{
    if (!set_aio)
        set_aio = g_hash_table_new(g_str_hash, g_str_equal);
    g_hash_table_insert(set_aio, DEVICE(vdev)->id, GINT_TO_POINTER(0));
}

static VirtQueue *lookup_vq(VirtIODevice *vdev, int vq_nr)
{
    if (vq_nr < 0 || vq_nr >= VIRTIO_QUEUE_MAX) {
        return NULL;
    }
    return virtio_get_queue(vdev, vq_nr);
}

int remote_uring_init(bool remote_stub)
{
    if (gsi_stubs)
        return 0;

    gsi_stubs = g_hash_table_new(g_str_hash, g_str_equal);

    if (!remote_stub) { 
        gsi_ctxes = g_hash_table_new(g_str_hash, g_str_equal);
        int ret = io_uring_queue_init(IO_URING_DEPTH, send_uring, 0);
        if (ret < 0) {
            fprintf(stderr, "send_uring init failed\n");
            return -1;
        }
        ret = io_uring_queue_init(IO_URING_DEPTH, resp_uring, 0);
        if (ret < 0) {
            fprintf(stderr, "resp_uring init failed\n");
            io_uring_queue_exit(send_uring);
            return -1;
        }
        
    } else {
        int ret = io_uring_queue_init(IO_URING_DEPTH, send_uring, 0);
        if (ret < 0) {
            fprintf(stderr, "send_uring init failed\n");
            return -1;
        }
        ret = io_uring_queue_init(IO_URING_DEPTH, resp_uring, 0);
        if (ret < 0) {
            fprintf(stderr, "resp_uring init failed\n");
            io_uring_queue_exit(send_uring);
            return -1;
        }
    }
    return 0;
}


static int seq = 0;

void remote_register_id(Object *obj, const char *id, Error **errp)
{
    if (!ids)
        ids = g_hash_table_new(g_str_hash, g_str_equal);
    if (g_hash_table_lookup(ids, id)) { 
        error_setg(errp, "Duplicate device ID '%s'", id);
        return;
    } else if (id) {
        DEVICE(obj)->id = g_strdup(id);
    } else { 
        DEVICE(obj)->id = g_strdup_printf("remote%d", seq++);
    }
    g_hash_table_insert(ids, DEVICE(obj)->id, GINT_TO_POINTER(0));
}

static int reconnect_tcp_socket(int fd)
{
    return 0;
}

static int enable_tcp_keepalive(int fd)
{
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &opt, sizeof(opt));
    int keep_idle = 30;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &keep_idle, sizeof(keep_idle));
    int keep_intvl = 5;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &keep_intvl, sizeof(keep_intvl));
    int keep_cnt = 5;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &keep_cnt, sizeof(keep_cnt));
    return 0;
}

static void *remote_stub_virtqueue_alloc_element(size_t sz, unsigned out_num, unsigned in_num)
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

bool remote_virtio_queue_empty(void *opaque)
{
    RemoteVQueueCtx *remote_ctx = (RemoteVQueueCtx *)opaque;
    return remote_ctx->elem; 
}

void *remote_stub_virtqueue_pop(VirtQueue *vq, size_t sz)
{
    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    if (ctx->elem) { 
        return NULL;
    }

    int out_num = ctx->out_num, in_num = ctx->in_num;
    VirtQueueElement *ret = remote_stub_virtqueue_alloc_element(sz, out_num, in_num);
    ret->index = ctx->elem_index;
    ret->ndescs = 1;
    ret->in_order_filled = false;
    ret->len = 0;
    for (int i = 0; i < out_num; i++) {
        ret->out_addr[i] = 0;
        ret->out_sg[i] = ctx->out_sg[i];
    }
    for (int i = 0; i < in_num; i++) {
        ret->in_addr[i] = 0;
        ret->in_sg[i] = ctx->in_sg[i];
    }
    ctx->elem = (void *)ret;
    return ret;
}

void remote_stub_virtqueue_push(VirtQueue *vq, const VirtQueueElement *elem, unsigned int len)
{
    if (elem->in_num == 0) {
        goto free;
    }

    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    struct io_uring_sqe *sqe;
    struct io_uring_cqe *cqe;
    int sgs = 0, cnt = 0;

    int *resp_header = g_new0(int, 3);

    resp_header[0] = ctx->vq_nr;
    resp_header[1] = elem->index;
    resp_header[2] = len;

    while (cnt < len && sgs < elem->in_num)
        cnt += elem->in_sg[sgs++].iov_len;
    if (sgs >= elem->in_num) 
        return;

    iovec *resp_iov = g_new0(iovec, sgs + 1);
    resp_iov[0].iov_base = resp_header;
    resp_iov[0].iov_len = sizeof(int) * 3;
    memcpy(resp_iov + 1, elem->in_sg, sizeof(iovec) * sgs);
    resp_iov[sgs - 1].iov_len -= (cnt - len);

    struct msghdr msg = {
        .msg_iov = resp_iov,
        .msg_iovlen = sgs + 1,
    };


    sqe = io_uring_get_sqe(send_uring);
    io_uring_prep_sendmsg_zc(sqe, ctx->resp_fd, &msg, 0);
    sqe->ioprio |= IORING_SEND_ZC_REPORT_USAGE;
    io_uring_submit(send_uring);

    io_uring_wait_cqe(send_uring, &cqe);
    io_uring_cqe_seen(send_uring, cqe);

    if (cqe->flags & IORING_CQE_F_MORE) {
        io_uring_wait_cqe(send_uring, &cqe);
        io_uring_cqe_seen(send_uring, cqe);
    }

    g_free(resp_header);
    g_free(resp_iov);
free:
    for (int i = 0; i < elem->out_num&& elem->out_sg[i].iov_base; i++) {
        g_free(elem->out_sg[i].iov_base);
    }
    for (int i = 0; i < elem->in_num && elem->in_sg[i].iov_base; i++) {
        g_free(elem->in_sg[i].iov_base);
    }
}

bool remote_virtio_notify_skip(VirtIODevice *vdev)
{
    int n;
    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        if (virtqueue_get_remote_ctx(virtio_get_queue(vdev, n))) {
            return true;
        }
    }
    return false;
}

void init_remote_virtio_device_sockets(VirtIODevice *vdev, const char *ip_port, Error **errp)
{

    char ip[64];
    int port;
    const char *at_pos = strchr(ip_port, '@');
    if (!at_pos) {
        error_setg(errp, "invalid ip_port format, expected ip@port");
        goto err_option;
    }
    size_t ip_len = at_pos - ip_port;
    if (ip_len >= sizeof(ip)) {
        error_setg(errp, "ip address too long");
        goto err_option;
    }
    memcpy(ip, ip_port, ip_len);
    ip[ip_len] = '\0';
    port = atoi(at_pos + 1);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        error_setg_errno(errp, errno, "failed to create socket");
        goto err_sock;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) <= 0) {
        error_setg(errp, "invalid ip address: %s", ip);
        goto err_sock2;
    }
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        error_setg_errno(errp, errno, "failed to connect to %s:%d", ip, port);
        goto err_connect;
    }
    enable_tcp_keepalive(fd);
    g_hash_table_insert(gsi_stubs, DEVICE(vdev)->id, GUINT_TO_POINTER(fd));
    CommCTX *comm_ctx = g_new0(CommCTX, 1);
    g_hash_table_insert(gsi_ctxes, (gpointer)DEVICE(vdev)->id, comm_ctx);

    return;

err_connect:
err_sock2:
    close(fd);
err_option:
err_sock:
    return;
}

static void remote_stub_read_handler(void *opaque)
{
    VirtIODevice *vdev = opaque;

    int fd = GPOINTER_TO_UINT(g_hash_table_lookup(gsi_stubs, DEVICE(vdev)->id));
    if (fd < 0) {
        return;
    }

    struct io_uring_sqe *sqe;
    struct io_uring_cqe *cqe;
    uint8_t req_header[4 * sizeof(int)];
    iovec *out_sg, *in_sg;
    int read_cnt, vq_nr, sent, out_num, in_num;

    if (!resp_uring) {
        return;
    }


    read_cnt = 0;
    while (read_cnt < (int)sizeof(req_header)) {
        sqe = io_uring_get_sqe(resp_uring);
        io_uring_prep_recv(sqe, fd, req_header + read_cnt,
                           sizeof(req_header) - read_cnt, 0);
        io_uring_submit(resp_uring);
        io_uring_wait_cqe(resp_uring, &cqe);
        if (cqe->res <= 0) {
            io_uring_cqe_seen(resp_uring, cqe);
            goto link_err;
        }
        read_cnt += cqe->res;
        io_uring_cqe_seen(resp_uring, cqe);
    }


    vq_nr  = req_header[0] | (req_header[1] << 8) |
             (req_header[2] << 16) | (req_header[3] << 24);
    sent  = req_header[4] | (req_header[5] << 8) |
             (req_header[6] << 16) | (req_header[7] << 24);
    out_num = req_header[8] | (req_header[9] << 8) |
              (req_header[10] << 16) | (req_header[11] << 24);
    in_num  = req_header[12] | (req_header[13] << 8) |
              (req_header[14] << 16) | (req_header[15] << 24);

    out_sg = g_new0(iovec, out_num);
    in_sg = g_new0(iovec, in_num);
    uint8_t tmp[sizeof(int)];
    
    for (int i = 0; i < out_num; i++) {
        sqe = io_uring_get_sqe(resp_uring);
        io_uring_prep_recv(sqe, fd, &tmp, sizeof(int), MSG_WAITALL);
        io_uring_submit(resp_uring);
        io_uring_wait_cqe(resp_uring, &cqe);
        if (cqe->res <= 0) {
            io_uring_cqe_seen(resp_uring, cqe);
            goto data_err;
        }
        out_sg[i].iov_len = tmp[0] | (tmp[1] << 8) | (tmp[2] << 16) | (tmp[3] << 24);
        out_sg[i].iov_base = g_new(char, out_sg[i].iov_len);
        io_uring_cqe_seen(resp_uring, cqe);
    }

    for (int i = 0; i < in_num; i++) {
        sqe = io_uring_get_sqe(resp_uring);
        io_uring_prep_recv(sqe, fd, &tmp, sizeof(int), MSG_WAITALL);
        io_uring_submit(resp_uring);
        io_uring_wait_cqe(resp_uring, &cqe);
        if (cqe->res <= 0) {
            io_uring_cqe_seen(resp_uring, cqe);
            goto data_err;
        }
        in_sg[i].iov_len = tmp[0] | (tmp[1] << 8) | (tmp[2] << 16) | (tmp[3] << 24);
        in_sg[i].iov_base = g_new(char, in_sg[i].iov_len);
        io_uring_cqe_seen(resp_uring, cqe);
    }

    for (int i = 0; i < out_num; i++) { 
        sqe = io_uring_get_sqe(resp_uring);
        io_uring_prep_recv(sqe, fd, out_sg[i].iov_base,
                           out_sg[i].iov_len, MSG_WAITALL);
        io_uring_submit(resp_uring);
        io_uring_wait_cqe(resp_uring, &cqe);
        if (cqe->res <= 0) {
            io_uring_cqe_seen(resp_uring, cqe);
            goto data_err;
        }
        io_uring_cqe_seen(resp_uring, cqe);
    }


    VirtQueue *vq = lookup_vq(vdev, vq_nr);
    if (!vq) {
        goto data_err;
    }

    RemoteVQueueCtx *ctx = virtqueue_get_remote_ctx(vq);
    if (!ctx) {
        exit(0);
    }
    if (!ctx->resp_fd) { 
        ctx->resp_fd = fd;
        ctx->vq_nr = vq_nr;
    }

    ctx->elem_index = sent;
    ctx->out_num = out_num;
    ctx->in_num = in_num;
    ctx->out_sg = out_sg;
    ctx->in_sg = in_sg;




    virtqueue_call_handle_output(vq);
    aio_bh_poll(qemu_get_aio_context());

    ctx->elem = NULL;
    ctx->elem_index = 0;
    ctx->out_num = 0;
    ctx->in_num = 0;
    g_free(out_sg);
    g_free(in_sg);
    ctx->out_sg = NULL;
    ctx->in_sg = NULL;

    return;

link_err:
    qemu_set_fd_handler(fd, NULL, NULL, NULL);
    close(fd);
    g_hash_table_remove(gsi_stubs, DEVICE(vdev)->id);
    exit(0);
data_err:
    for (int i = 0; i < out_num && out_sg[i].iov_base; i++)
        g_free(out_sg[i].iov_base);
    for (int i = 0; i < in_num && in_sg[i].iov_base; i++)
        g_free(in_sg[i].iov_base);
    g_free(out_sg);
    g_free(in_sg);
    exit(0);
}

static void remote_stub_accept_handler(void *opaque)
{

    VirtIODevice *vdev = opaque;
    int listen_fd = GPOINTER_TO_UINT(g_hash_table_lookup(gsi_stubs, DEVICE(vdev)->id));

    if (listen_fd < 0) {
        return;
    }

    int fd = accept(listen_fd, NULL, NULL);
    if (fd < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            error_report("remote stub accept failed for vdev %s: %s",
                         DEVICE(vdev)->id, strerror(errno));
        }
        return;
    }

    qemu_set_fd_handler(listen_fd, NULL, NULL, NULL);
    g_hash_table_remove(gsi_stubs, DEVICE(vdev)->id);
    close(listen_fd);
    enable_tcp_keepalive(fd);
    g_hash_table_insert(gsi_stubs, DEVICE(vdev)->id, GUINT_TO_POINTER(fd));

    qemu_set_fd_handler(fd, remote_stub_read_handler, NULL, vdev);
}

void init_remote_stub_socket(VirtIODevice *vdev, const char *str_port, Error **errp)
{

    int port = atoi(str_port);

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) {
        error_setg_errno(errp, errno, "failed to create listen socket");
        return;
    }

    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(listen_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        error_setg_errno(errp, errno, "failed to bind listen socket port %d", port);
        close(listen_fd);
        return;
    }

    if (listen(listen_fd, 1) < 0) {
        error_setg_errno(errp, errno, "failed to listen on socket");
        close(listen_fd);
        return;
    }

    int flags = fcntl(listen_fd, F_GETFL, 0);
    if (flags >= 0) {
        fcntl(listen_fd, F_SETFL, flags | O_NONBLOCK);
    }

    for (int n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        RemoteVQueueCtx *ctx = g_new0(RemoteVQueueCtx, 1);
        virtqueue_set_remote_ctx(virtio_get_queue(vdev, n), ctx);
    }

    g_hash_table_insert(gsi_stubs, DEVICE(vdev)->id, GUINT_TO_POINTER(listen_fd));
    qemu_set_fd_handler(listen_fd, remote_stub_accept_handler, NULL, vdev);
}

static void remote_device_clean_up_hash_table(VirtIODevice *vdev)
{
    if (g_hash_table_lookup(gsi_stubs, DEVICE(vdev)->id)) {
        g_hash_table_remove(gsi_stubs, DEVICE(vdev)->id);
    }
    if (g_hash_table_lookup(gsi_ctxes, DEVICE(vdev)->id)) {
        g_free(g_hash_table_lookup(gsi_ctxes, DEVICE(vdev)->id));
        g_hash_table_remove(gsi_ctxes, DEVICE(vdev)->id);
    }
    if (set_aio && g_hash_table_contains(set_aio, DEVICE(vdev)->id))
        g_hash_table_remove(set_aio, DEVICE(vdev)->id);
}

static void close_remote_virtio_device_sockets(VirtIODevice *vdev)
{
    int fd = GPOINTER_TO_UINT(g_hash_table_lookup(gsi_stubs, DEVICE(vdev)->id));
    if (fd >= 0) {
        qemu_set_fd_handler(fd, NULL, NULL, NULL);
        close(fd);
    }

    for (int n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        RemoteVQueueCtx *remote_ctx = virtqueue_get_remote_ctx(virtio_get_queue(vdev, n));
        if (remote_ctx) {
            g_free(remote_ctx);
            virtqueue_set_remote_ctx(virtio_get_queue(vdev, n), NULL);
        }
    }
}

typedef struct ListenerParam {
    VirtIODevice *vdev;
    VirtQueue *vq;
    int stub;
    CommCTX *comm_ctx;
} ListenerParam;

static void* resp_listener(void *opaque)
{
    ListenerParam *param = (ListenerParam *)opaque;
    VirtIODevice *vdev = param->vdev;
    VirtQueue *vq = param->vq;
    int stub = param->stub;
    CommCTX *comm_ctx = param->comm_ctx;
    g_free(opaque);
    struct io_uring_sqe *sqe;
    struct io_uring_cqe *cqe;
    uint8_t resp_header[3 * sizeof(int)];
    int vq_nr, sent, len, tmp_recved;
    int read_cnt, phase; 
    VirtQueueElement *elem;
    GHashTable *mapping = g_hash_table_new(g_direct_hash, g_direct_equal);


    while (true) {
listen_begin:
        phase = 0;

        while (qatomic_read(&comm_ctx->sending) && (qatomic_read(&comm_ctx->recved) >= qatomic_read(&comm_ctx->sent)))
            sem_wait(&comm_ctx->sem1);
        if (!qatomic_read(&comm_ctx->sending) && (qatomic_read(&comm_ctx->recved) >= qatomic_read(&comm_ctx->sent)))
            break;

        tmp_recved = qatomic_read(&comm_ctx->recved);
        elem = comm_ctx->ring[tmp_recved % RING_SIZE];
        if (elem->in_num == 0) {
            elem->len = 0;
            goto done;
        }

        read_cnt = 0;
listen_header:
        phase = 1;
        while (read_cnt < (int)sizeof(resp_header)) {
            sqe = io_uring_get_sqe(resp_uring);
            io_uring_prep_recv(sqe, stub, resp_header + read_cnt,
                               sizeof(resp_header) - read_cnt, 0);
            io_uring_submit(resp_uring);
            io_uring_wait_cqe(resp_uring, &cqe);
            if (cqe->res <= 0) {
                io_uring_cqe_seen(resp_uring, cqe);
                goto link_err;
            }
            read_cnt += cqe->res;
            io_uring_cqe_seen(resp_uring, cqe);
        }
        vq_nr = resp_header[0] | (resp_header[1] << 8) |
                (resp_header[2] << 16) | (resp_header[3] << 24);
        sent = resp_header[4] | (resp_header[5] << 8) |
                (resp_header[6] << 16) | (resp_header[7] << 24);
        len   = resp_header[8] | (resp_header[9] << 8) |
                (resp_header[10] << 16) | (resp_header[11] << 24);

        while (g_hash_table_contains(mapping, GINT_TO_POINTER(sent))) {
            int tmp = GPOINTER_TO_INT(g_hash_table_lookup(mapping, GINT_TO_POINTER(sent)));
            g_hash_table_remove(mapping, GINT_TO_POINTER(sent));
            sent = tmp;
        }
        elem = comm_ctx->ring[sent % RING_SIZE];

        vq = lookup_vq(vdev, vq_nr);
        if (!vq) {
            goto elem_err;
        }

listen_data:
        read_cnt = 0;
        for (int i = 0; i < elem->in_num && read_cnt < len; i++) {
            sqe = io_uring_get_sqe(resp_uring);
            io_uring_prep_recv(sqe, stub, elem->in_sg[i].iov_base,
                               MIN(elem->in_sg[i].iov_len, len - read_cnt),
                               MSG_WAITALL);
            io_uring_submit(resp_uring);
            io_uring_wait_cqe(resp_uring, &cqe);
            if (cqe->res <= 0) {
                io_uring_cqe_seen(resp_uring, cqe);
                goto link_err;
            }
            read_cnt += cqe->res;
            io_uring_cqe_seen(resp_uring, cqe);
        }


        elem->len = len;
        if (sent != tmp_recved) { 
            VirtQueueElement *tmp = comm_ctx->ring[sent % RING_SIZE];
            comm_ctx->ring[sent % RING_SIZE] = comm_ctx->ring[tmp_recved % RING_SIZE];
            comm_ctx->ring[tmp_recved % RING_SIZE] = tmp;
            g_hash_table_insert(mapping, GINT_TO_POINTER(tmp_recved), GINT_TO_POINTER(sent));
        }

done:
        virtqueue_push(vq, elem, elem->len);
        qatomic_fetch_inc(&comm_ctx->recved);
        sem_post(&comm_ctx->sem2);
    }

    g_hash_table_destroy(mapping);
    qatomic_set(&comm_ctx->recving, false);
    sem_post(&comm_ctx->sem2);
    return NULL;

link_err:
    if (!reconnect_tcp_socket(stub)) {
        exit(0);
    }
    switch (phase) {
    case 0:
        goto listen_begin;
    case 1:
        goto listen_header;
    case 2:
        goto listen_data;
    default:
        return NULL;
    }
elem_err:
    return NULL;
}

typedef struct SenderParam {
    VirtQueue *vq;
    int stub;
    CommCTX *comm_ctx;
} SenderParam;

static void* route_to_remote(void *opaque)
{
    SenderParam *param = (SenderParam*) opaque;
    VirtQueue *vq = param->vq;
    int stub = param->stub;
    CommCTX *comm_ctx = param->comm_ctx;
    g_free(opaque);
    VirtQueueElement *elem;
    struct io_uring_sqe *sqe;
    struct io_uring_cqe *cqe;
    int vq_nr = virtio_get_queue_index(vq);


    while ((elem = virtqueue_pop(vq, sizeof(VirtQueueElement)))) {

        iovec *msg_sg = g_new0(iovec, elem->out_num + 2);
        int tmp_sent = qatomic_read(&comm_ctx->sent);
        comm_ctx->ring[tmp_sent % RING_SIZE] = elem;
        qatomic_fetch_inc(&comm_ctx->sent);


        int *header = g_new0(int, 4);
        header[0] = vq_nr;
        header[1] = tmp_sent;
        header[2] = elem->out_num;
        header[3] = elem->in_num;
        int *lens = g_new0(int, header[2] + header[3]);
        for (int i = 0; i < elem->out_num; i++)
            lens[i] = elem->out_sg[i].iov_len;
        for (int i = 0; i < elem->in_num; i++)
            lens[i + elem->out_num] = elem->in_sg[i].iov_len;
        msg_sg[0].iov_base = header;
        msg_sg[0].iov_len = sizeof(int) * 4;
        msg_sg[1].iov_base = lens;
        msg_sg[1].iov_len = sizeof(int) * (header[2] + header[3]);
        memcpy(msg_sg + 2, elem->out_sg, elem->out_num * sizeof(iovec));
        struct msghdr msg = {
            .msg_iov = msg_sg,
            .msg_iovlen = elem->out_num + 2,
        };
        sqe = io_uring_get_sqe(send_uring);
        io_uring_prep_sendmsg_zc(sqe, stub, &msg, 0);
        io_uring_sqe_set_data(sqe, msg_sg[0].iov_base);
        io_uring_submit(send_uring);



        io_uring_wait_cqe(send_uring, &cqe);
        if (cqe->res < 0)
            return NULL; 
        io_uring_cqe_seen(send_uring, cqe);

        if (cqe->flags & IORING_CQE_F_MORE) {
            io_uring_wait_cqe(send_uring, &cqe);
            if (cqe->res < 0)
                return NULL; 
            io_uring_cqe_seen(send_uring, cqe);
        }

        g_free(lens);
        g_free(header);
        g_free(msg_sg);


        
        sem_post(&comm_ctx->sem1);
    }

    qatomic_set(&comm_ctx->sending, false);
    sem_post(&comm_ctx->sem1);

    return NULL;
}

static void remote_virtio_queue_notify_vq(VirtQueue *vq)
{
    if (virtqueue_get_vring_desc(vq)) {
        VirtIODevice *vdev = virtqueue_get_vdev(vq);
        int stub = GPOINTER_TO_UINT(g_hash_table_lookup(gsi_stubs, DEVICE(vdev)->id));

        if (unlikely(vdev->broken)) {
            return;
        }

        CommCTX *comm_ctx = g_hash_table_lookup(gsi_ctxes, DEVICE(vdev)->id);

        if (qatomic_cmpxchg(&comm_ctx->used, false, true)) {
            return;
        }

        comm_ctx->ring = g_new0(VirtQueueElement *, RING_SIZE);
        comm_ctx->sending = comm_ctx->recving = true;
        comm_ctx->sent = comm_ctx->recved  = comm_ctx->notified = 0;
        sem_init(&comm_ctx->sem1, 0, 0); sem_init(&comm_ctx->sem2, 0, 0);

        QemuThread listener;
        ListenerParam *listen_param = g_new0(ListenerParam, 1);
        listen_param->vdev = vdev;
        listen_param->stub = stub;
        listen_param->comm_ctx = comm_ctx;

        QemuThread sender;
        SenderParam *sender_param = g_new0(SenderParam, 1);
        sender_param->vq = vq;
        sender_param->stub = stub;
        sender_param->comm_ctx = comm_ctx;

        qemu_thread_create(&listener, "remote_virtqueue_listener",
                           resp_listener, listen_param, QEMU_THREAD_DETACHED);
        qemu_thread_create(&sender, "remote_virtqueue_sender",
                           route_to_remote, sender_param, QEMU_THREAD_DETACHED);

        while (true) {
            while (qatomic_read(&comm_ctx->recving) && (comm_ctx->notified >= qatomic_read(&comm_ctx->recved))) {
                sem_wait(&comm_ctx->sem2);
            }
            if (!qatomic_read(&comm_ctx->recving) && (comm_ctx->notified >= qatomic_read(&comm_ctx->recved)))
                break;
            virtio_notify(virtqueue_get_vdev(vq), vq);
            g_free(comm_ctx->ring[comm_ctx->notified % RING_SIZE]);

            comm_ctx->notified++;
        }

        sem_destroy(&comm_ctx->sem1);
        sem_destroy(&comm_ctx->sem2);
        g_free(comm_ctx->ring);
        comm_ctx->ring = NULL;
        qatomic_set(&comm_ctx->used, false);

        if (unlikely(vdev->start_on_kick)) {
            virtio_set_started(vdev, true);
        }
    }
}

void remote_virtio_queue_host_notifier_read(EventNotifier *n)
{
    VirtQueue *vq = host_notifier_to_vq(n);
    if (event_notifier_test_and_clear(n)) {
        remote_virtio_queue_notify_vq(vq);
    }
}

void remote_virtio_queue_host_notifier_aio_poll_ready(EventNotifier *n)
{
    VirtQueue *vq = host_notifier_to_vq(n);

    remote_virtio_queue_notify_vq(vq);
}

int remote_virtio_device_start_ioeventfd_impl(VirtIODevice *vdev)
{

    VirtioBusState *qbus = VIRTIO_BUS(qdev_get_parent_bus(DEVICE(vdev)));
    int i, n, r, err;

    memory_region_transaction_begin();
    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        VirtQueue *vq = virtio_get_queue(vdev, n);
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        r = virtio_bus_set_host_notifier(qbus, n, true);
        if (r < 0) {
            err = r;
            goto assign_error;
        }
        virtqueue_set_remote_ctx(vq, NULL);
        event_notifier_set_handler(virtqueue_get_host_notifier(vq),
                                   remote_virtio_queue_host_notifier_read);
    }

    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        VirtQueue *vq = virtio_get_queue(vdev, n);
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        event_notifier_set(virtqueue_get_host_notifier(vq));
    }

    memory_region_transaction_commit();
    return 0;

assign_error:
    i = n;
    while (--n >= 0) {
        VirtQueue *vq = virtio_get_queue(vdev, n);
        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }

        event_notifier_set_handler(virtqueue_get_host_notifier(vq), NULL);
        r = virtio_bus_set_host_notifier(qbus, n, false);
        assert(r >= 0);
    }
    memory_region_transaction_commit();

    while (--i >= 0) {
        if (!virtio_queue_get_num(vdev, i)) {
            continue;
        }
        virtio_bus_cleanup_host_notifier(qbus, i);
    }
    return err;
}

void remote_virtio_device_stop_ioeventfd_impl(VirtIODevice *vdev)
{
    VirtioBusState *qbus = VIRTIO_BUS(qdev_get_parent_bus(DEVICE(vdev)));
    int n, r;

    memory_region_transaction_begin();
    for (n = 0; n < VIRTIO_QUEUE_MAX; n++) {
        VirtQueue *vq = virtio_get_queue(vdev, n);

        if (!virtio_queue_get_num(vdev, n)) {
            continue;
        }
        event_notifier_set_handler(virtqueue_get_host_notifier(vq), NULL);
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

    close_remote_virtio_device_sockets(vdev);
    remote_device_clean_up_hash_table(vdev);
}

