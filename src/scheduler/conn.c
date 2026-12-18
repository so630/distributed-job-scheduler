#include "conn.h"

#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "handlers.h"
#include "log.h"
#include "net.h"

int conn_listen(uint16_t tcp_port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;

    int yes = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes) < 0)
        goto fail;

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(tcp_port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0)
        goto fail;
    if (listen(fd, SOMAXCONN) < 0)
        goto fail;
    return fd;

fail:;
    int saved = errno;
    close(fd);
    errno = saved;
    return -1;
}

static Connection *conn_create(int fd, const struct sockaddr_in *peer)
{
    Connection *conn = calloc(1, sizeof *conn);
    if (conn == NULL)
        return NULL;

    conn->fd = fd;
    conn->refcount = 1;
    pthread_mutex_init(&conn->send_lock, NULL);
    pthread_mutex_init(&conn->transfer_lock, NULL);
    pthread_mutex_init(&conn->ref_lock, NULL);
    pthread_mutex_init(&conn->out_lock, NULL);
    pthread_cond_init(&conn->out_ready, NULL);

    char ip[INET_ADDRSTRLEN] = "?";
    inet_ntop(AF_INET, &peer->sin_addr, ip, sizeof ip);
    snprintf(conn->peer, sizeof conn->peer, "%s:%u", ip, (unsigned)ntohs(peer->sin_port));
    return conn;
}

void conn_ref(Connection *conn)
{
    pthread_mutex_lock(&conn->ref_lock);
    conn->refcount++;
    pthread_mutex_unlock(&conn->ref_lock);
}

void conn_unref(Connection *conn)
{
    pthread_mutex_lock(&conn->ref_lock);
    unsigned remaining = --conn->refcount;
    pthread_mutex_unlock(&conn->ref_lock);
    if (remaining > 0)
        return;

    close(conn->fd);
    while (conn->out_head != NULL) {
        OutboxMessage *item = conn->out_head;
        conn->out_head = item->next;
        free(item->payload);
        free(item);
    }
    pthread_mutex_destroy(&conn->send_lock);
    pthread_mutex_destroy(&conn->transfer_lock);
    pthread_mutex_destroy(&conn->ref_lock);
    pthread_mutex_destroy(&conn->out_lock);
    pthread_cond_destroy(&conn->out_ready);
    free(conn);
}

static void conn_shutdown(Connection *conn)
{
    pthread_mutex_lock(&conn->ref_lock);
    conn->closed = 1;
    pthread_mutex_unlock(&conn->ref_lock);

    pthread_mutex_lock(&conn->out_lock);
    conn->out_stop = 1;
    pthread_cond_signal(&conn->out_ready);
    pthread_mutex_unlock(&conn->out_lock);

    shutdown(conn->fd, SHUT_RDWR);
}

static int send_outbox_message(Connection *conn, const OutboxMessage *item)
{
    Message message = {0};
    message.type = item->type;
    message.request_id = item->request_id;
    message.job_id = item->job_id;
    message.payload = item->payload;
    message.payload_length = item->length;
    return send_message(conn->fd, &message, &conn->send_lock);
}

static void *outbox_thread(void *arg)
{
    Connection *conn = arg;
    pthread_mutex_lock(&conn->out_lock);
    for (;;) {
        while (conn->out_head == NULL && !conn->out_stop)
            pthread_cond_wait(&conn->out_ready, &conn->out_lock);
        if (conn->out_stop)
            break;

        OutboxMessage *item = conn->out_head;
        conn->out_head = item->next;
        if (conn->out_head == NULL)
            conn->out_tail = NULL;
        conn->out_count--;
        conn->out_bytes -= item->length;
        pthread_mutex_unlock(&conn->out_lock);

        int result = send_outbox_message(conn, item);
        free(item->payload);
        free(item);

        pthread_mutex_lock(&conn->out_lock);
        if (result < 0) {
            conn->out_stop = 1;
            shutdown(conn->fd, SHUT_RDWR);
            break;
        }
    }
    pthread_mutex_unlock(&conn->out_lock);
    conn_unref(conn);
    return NULL;
}

int conn_start_outbox(Connection *conn)
{
    conn_ref(conn);
    pthread_t thread;
    if (pthread_create(&thread, NULL, outbox_thread, conn) != 0) {
        conn_unref(conn);
        return -1;
    }
    pthread_detach(thread);
    pthread_mutex_lock(&conn->out_lock);
    conn->out_started = 1;
    pthread_mutex_unlock(&conn->out_lock);
    return 0;
}

int conn_queue_message(Connection *conn, uint32_t type, uint32_t request_id, uint32_t job_id,
                       const void *payload, uint32_t length)
{
    pthread_mutex_lock(&conn->out_lock);
    if (conn->out_stop || !conn->out_started) {
        pthread_mutex_unlock(&conn->out_lock);
        return -1;
    }
    if (conn->out_count >= OUTBOX_MAX_MESSAGES || conn->out_bytes + length > OUTBOX_MAX_BYTES) {
        conn->out_stop = 1;
        pthread_cond_signal(&conn->out_ready);
        pthread_mutex_unlock(&conn->out_lock);
        log_line("SCHEDULER", 0, "Client %s at %s is not reading its messages; disconnecting it",
                 conn->username, conn->peer);
        shutdown(conn->fd, SHUT_RDWR);
        return -1;
    }

    OutboxMessage *item = malloc(sizeof *item);
    uint8_t *copy = item != NULL ? malloc(length > 0 ? length : 1u) : NULL;
    if (copy == NULL) {
        free(item);
        pthread_mutex_unlock(&conn->out_lock);
        return -1;
    }
    if (length > 0)
        memcpy(copy, payload, length);
    item->next = NULL;
    item->type = type;
    item->request_id = request_id;
    item->job_id = job_id;
    item->length = length;
    item->payload = copy;
    if (conn->out_tail != NULL)
        conn->out_tail->next = item;
    else
        conn->out_head = item;
    conn->out_tail = item;
    conn->out_count++;
    conn->out_bytes += length;
    pthread_cond_signal(&conn->out_ready);
    pthread_mutex_unlock(&conn->out_lock);
    return 0;
}

void conn_queue_event(Connection *conn, uint32_t job_id, const char *text)
{
    size_t length = strlen(text);
    if (length > MAX_PAYLOAD_BYTES - 4u)
        return;
    uint8_t *payload = malloc(4u + length);
    if (payload == NULL)
        return;
    Writer writer;
    writer_init(&writer, payload, 4u + length);
    put_string(&writer, text);
    if (writer.error == 0)
        conn_queue_message(conn, MSG_EVENT, 0, job_id, payload, (uint32_t)writer.position);
    free(payload);
}

int conn_send_ordered(Connection *conn, const Message *message)
{
    pthread_mutex_lock(&conn->transfer_lock);
    int result = send_message(conn->fd, message, &conn->send_lock);
    pthread_mutex_unlock(&conn->transfer_lock);
    return result;
}

static void *conn_handler_thread(void *arg)
{
    Connection *conn = arg;

    for (;;) {
        Message message;
        int result = recv_message(conn->fd, &message);
        if (result == 0) {
            if (conn->role == CONN_UNKNOWN)
                log_line("SCHEDULER", 0, "Connection from %s closed", conn->peer);
            break;
        }
        if (result < 0) {
            log_line("SCHEDULER", 0, "Dropping connection from %s: %s", conn->peer,
                     errno != 0 ? strerror(errno) : "protocol error");
            break;
        }

        int keep = handle_message(conn, &message);
        message_free(&message);
        if (keep < 0)
            break;
    }

    conn_shutdown(conn);
    handle_disconnect(conn);
    conn_unref(conn);
    return NULL;
}

void conn_accept_loop(int listen_fd)
{
    for (;;) {
        struct sockaddr_in peer;
        socklen_t peer_len = sizeof peer;
        int fd = accept(listen_fd, (struct sockaddr *)&peer, &peer_len);
        if (fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED)
                continue;
            if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS || errno == ENOMEM) {
                log_line("SCHEDULER", 0, "accept failed: %s", strerror(errno));
                usleep(100 * 1000);
                continue;
            }
            log_line("SCHEDULER", 0, "Listening socket failed: %s", strerror(errno));
            return;
        }

        int yes = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);

        Connection *conn = conn_create(fd, &peer);
        if (conn == NULL) {
            log_line("SCHEDULER", 0, "Out of memory accepting a connection");
            close(fd);
            continue;
        }

        pthread_t thread;
        int err = pthread_create(&thread, NULL, conn_handler_thread, conn);
        if (err != 0) {
            log_line("SCHEDULER", 0, "Cannot start handler for %s: %s", conn->peer,
                     strerror(err));
            conn_unref(conn);
            continue;
        }
        pthread_detach(thread);
    }
}
