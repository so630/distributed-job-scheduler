#ifndef SCHEDULER_CONN_H
#define SCHEDULER_CONN_H

#include <arpa/inet.h>
#include <pthread.h>
#include <stdint.h>

#include "protocol.h"
#include "types.h"

typedef enum {
    CONN_UNKNOWN = 0,
    CONN_WORKER,
    CONN_CLIENT
} ConnRole;

typedef struct OutboxMessage {
    struct OutboxMessage *next;
    uint32_t type;
    uint32_t request_id;
    uint32_t job_id;
    uint32_t length;
    uint8_t *payload;
} OutboxMessage;

#define OUTBOX_MAX_MESSAGES 4096u
#define OUTBOX_MAX_BYTES (4u * 1024u * 1024u)

typedef struct Connection {
    int fd;
    ConnRole role;
    uint32_t worker_id;
    char username[USERNAME_MAX + 1];
    pthread_mutex_t send_lock;
    pthread_mutex_t transfer_lock;
    size_t pending_assignments;
    uint32_t drain_request_id;
    char peer[INET_ADDRSTRLEN + 8];

    pthread_mutex_t ref_lock;
    unsigned refcount;
    int closed;

    pthread_mutex_t out_lock;
    pthread_cond_t out_ready;
    OutboxMessage *out_head, *out_tail;
    size_t out_count;
    size_t out_bytes;
    int out_stop;
    int out_started;
} Connection;

int conn_listen(uint16_t tcp_port);

void conn_accept_loop(int listen_fd);

void conn_ref(Connection *conn);
void conn_unref(Connection *conn);

int conn_start_outbox(Connection *conn);

int conn_queue_message(Connection *conn, uint32_t type, uint32_t request_id, uint32_t job_id,
                       const void *payload, uint32_t length);

void conn_queue_event(Connection *conn, uint32_t job_id, const char *text);

int conn_send_ordered(Connection *conn, const Message *message);

#endif
