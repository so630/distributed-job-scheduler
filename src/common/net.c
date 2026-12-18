#include "../../include/net.h"

#include <errno.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

int net_init(void)
{
    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = SIG_IGN;
    if (sigemptyset(&action.sa_mask) < 0)
        return -1;
    return sigaction(SIGPIPE, &action, NULL);
}

static int send_exact(int fd, const uint8_t *data, size_t length)
{
    size_t position = 0;
    while (position < length) {
        ssize_t sent = send(fd, data + position, length - position, 0);
        if (sent < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (sent == 0) {
            errno = EPIPE;
            return -1;
        }
        position += (size_t)sent;
    }
    return 0;
}

static int recv_exact(int fd, uint8_t *data, size_t length, int clean_eof)
{
    size_t position = 0;
    while (position < length) {
        ssize_t received = recv(fd, data + position, length - position, 0);
        if (received < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (received == 0) {
            if (position == 0 && clean_eof)
                return 0;
            errno = EPROTO;
            return -1;
        }
        position += (size_t)received;
    }
    return 1;
}

int send_message(int fd, const Message *message, pthread_mutex_t *send_lock)
{
    uint8_t header[PROTOCOL_HEADER_BYTES];
    Writer writer;
    if (message == NULL || message->type == 0 ||
        (message->payload_length != 0 && message->payload == NULL)) {
        errno = EINVAL;
        return -1;
    }
    if (message->payload_length > MAX_PAYLOAD_BYTES) {
        errno = EMSGSIZE;
        return -1;
    }
    writer_init(&writer, header, sizeof(header));
    put_u64(&writer, PROTOCOL_MAGIC);
    put_u32(&writer, message->type);
    put_u32(&writer, message->request_id);
    put_u32(&writer, message->job_id);
    put_u32(&writer, message->payload_length);
    if (send_lock != NULL) {
        int error = pthread_mutex_lock(send_lock);
        if (error != 0) {
            errno = error;
            return -1;
        }
    }
    int result = send_exact(fd, header, sizeof(header));
    if (result == 0 && message->payload_length != 0)
        result = send_exact(fd, message->payload, message->payload_length);
    int saved_error = errno;
    if (send_lock != NULL) {
        int error = pthread_mutex_unlock(send_lock);
        if (result == 0 && error != 0) {
            result = -1;
            saved_error = error;
        }
    }
    errno = saved_error;
    return result;
}

int recv_message(int fd, Message *message)
{
    uint8_t header[PROTOCOL_HEADER_BYTES];
    Reader reader;
    if (message == NULL) {
        errno = EINVAL;
        return -1;
    }
    memset(message, 0, sizeof(*message));
    int result = recv_exact(fd, header, sizeof(header), 1);
    if (result <= 0)
        return result;
    reader_init(&reader, header, sizeof(header));
    uint64_t magic = get_u64(&reader);
    message->type = get_u32(&reader);
    message->request_id = get_u32(&reader);
    message->job_id = get_u32(&reader);
    message->payload_length = get_u32(&reader);
    if (magic != PROTOCOL_MAGIC || message->type == 0 ||
        message->payload_length > MAX_PAYLOAD_BYTES) {
        memset(message, 0, sizeof(*message));
        errno = EPROTO;
        return -1;
    }
    if (message->payload_length == 0)
        return 1;
    message->payload = malloc(message->payload_length);
    if (message->payload == NULL) {
        memset(message, 0, sizeof(*message));
        return -1;
    }
    if (recv_exact(fd, message->payload, message->payload_length, 0) < 0) {
        int saved_error = errno;
        message_free(message);
        errno = saved_error;
        return -1;
    }
    return 1;
}
