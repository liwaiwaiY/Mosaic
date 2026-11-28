#ifndef VIRTIO_REMOTE
#define VIRTIO_REMOTE

typedef struct VirtQueue VirtQueue;

#define VR_EV_KICK   1
#define VR_EV_CLAIM  2
#define VR_EV_DRAIN  3
#define VR_EV_POP    4
#define VR_EV_BREAK  5
#define VR_EV_WAKE   6
#define VR_EV_REPLAY 7
#define VR_EV_RESP   8
#define VR_EV_ZC     9
#define VR_EV_ATTACH 10
#define VR_EV_DETACH 11
#define VR_EV_DRAINB 12
#define VR_EV_DRAINE 13
#define VR_EV_ISTART 14
#define VR_EV_ISTOP  15
#define VR_EV_SREQ   20
#define VR_EV_SPOP   21
#define VR_EV_SPUSH  22
#define VR_EV_SSEND  23
#define VR_EV_SDRAIN 24
#define VR_EV_SDISP  25
#define VR_EV_SZC    26
#define VR_EV_SPUSHW 27
#define VR_EV_SSWR   28
#define VR_EV_LHDR   29
#define VR_EV_SHDR   30
#define VR_EV_SBHD   31
#define VR_EV_LHDRR  32
#define VR_EV_LDATA  33
#define VR_EV_SSND   34
#define VR_EV_SRES   35
#define VR_EV_SRDMP  36
#define VR_EV_SRSN   37
#define VR_EV_SRPT   38
#define VR_EV_SRBT   39
#define VR_EV_SRTA   40
void vr_ev_log_ext(uint16_t type, VirtQueue *vq,
                   uint32_t a, uint32_t b, uint32_t c);

#include "hw/virtio/virtio.h"
#include "hw/virtio/vhost.h"
#include "qemu/osdep.h"
#include <sys/uio.h>
#include <liburing.h>
#include <glib.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <string.h>
#include <stdlib.h>

#ifndef VR_DEBUG
#define VR_DEBUG 0
#endif

#if VR_DEBUG
#define vr_debug(...) error_report(__VA_ARGS__)
#else
#define vr_debug(...) do { } while (0)
#endif

typedef struct VirtQueue VirtQueue;
typedef struct VirtIODevice VirtIODevice;
typedef struct VirtQueueElement VirtQueueElement;
typedef struct iovec iovec;


#define VR_BATCH_MAX 64

typedef struct RemoteVQueueCtx {
    int resp_fd;
    int vq_nr;
    unsigned int elem_index;
    int kick_pending;

    GQueue *req_queue;
    int in_handle;
    int req_count;
    GMutex push_lock;
    GCond push_cond;
    bool dead;
    bool handle_busy;
    bool send_busy;
    bool send_full;

    GMutex vq_lock;
    GMutex zc_lock;
    GCond inflight_cond;
    void *inflight;
    void *recv;
    void *zc;
    void *send_resume;
} RemoteVQueueCtx;


void register_mosaic(VirtIODevice *vdev);

bool is_mosaic(VirtIODevice *vdev);


void register_aio_ctx(VirtIODevice *vdev, AioContext *aio_ctx);

AioContext * local_search_aio_ctx(VirtIODevice *vdev);


#define VIRTIO_LOCAL_ENV 0
#define VIRTIO_REMOTE_ENV 1

extern int env_tag;

void chenv(int new_env);

int check_env(int tar_env);

void start_local_env(void);
void start_remote_env(void);

void remote_vq_ctx_init(RemoteVQueueCtx *ctx, unsigned int vring_num,
                        bool local_side);

void remote_vq_ctx_destroy(RemoteVQueueCtx *ctx);


int local_connect_socket(const char *ip_port, int vq_nt, int *sockets,
                         struct sockaddr_in *dst, Error **errp);

bool local_connect_vq(int socket, const struct sockaddr_in *addr, Error **errp);


int virtio_device_start_ioeventfd_impl_local(VirtIODevice *vdev, AioContext *ctx);

void remote_virtio_device_stop_ioeventfd_impl(VirtIODevice *vdev);

void local_notifier_distributor(EventNotifier *n);

void local_response_distributor(void *opaque);


void local_register_vq(VirtQueue *vq);

typedef struct RemoteAccept {
    int listen_fd;
    AioContext *aio_ctx;
    VirtIODevice *vdev;
} RemoteAccept;

int remote_accept(const char *ip_port, Error **errp);

void remote_accept_handler(void *opaque);


void stub_distributor(void *opaque);


bool remote_virtio_queue_empty(void *opaque);

void *remote_stub_virtqueue_pop(VirtQueue *vq, size_t sz);

void remote_stub_virtqueue_push(VirtQueue *vq, const VirtQueueElement *elem,
                                unsigned int len);


void stub_register_vq(VirtQueue *vq);

void stub_teardown_vq(VirtQueue *vq);

#endif
