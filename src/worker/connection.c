#include "connection.h"
#include "cache.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include "../../include/net.h"

#define REGISTRATION_REQUEST_ID 1u
#define REGISTRATION_TIMEOUT_SECONDS 10

int worker_connect(const Endpoint *scheduler)
{
    struct sockaddr_in address = {0};
    address.sin_family = AF_INET;
    address.sin_port = htons(scheduler->port);
    if (inet_pton(AF_INET, scheduler->ipv4, &address.sin_addr) != 1) {
        errno = EINVAL;
        return -1;
    }

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    if (fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) {
        int error = errno;
        close(fd);
        errno = error;
        return -1;
    }
    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        int error = errno;
        close(fd);
        errno = error;
        return -1;
    }
    return fd;
}

int worker_register(int fd, const Resources *resources, uint32_t *worker_id, int cache_fd)
{
    struct timeval timeout = {0};
    timeout.tv_sec = REGISTRATION_TIMEOUT_SECONDS;
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0)
        return -1;

    char (*hashes)[HASH_HEX_LENGTH + 1] = NULL;
    uint32_t count = 0;
    if (worker_cache_inventory(cache_fd, &hashes, &count) < 0)
        return -1;
    size_t size = 16 + (size_t)count * (4 + HASH_HEX_LENGTH);
    uint8_t *payload = malloc(size);
    if (payload == NULL) {
        free(hashes);
        return -1;
    }
    Writer writer;
    writer_init(&writer, payload, size);
    put_resources(&writer, resources);
    put_u32(&writer, count);
    for (uint32_t i = 0; i < count; i++)
        put_string(&writer, hashes[i]);
    free(hashes);
    if (writer.error != 0) {
        free(payload);
        errno = writer.error;
        return -1;
    }

    Message request = {0};
    request.type = MSG_REGISTER;
    request.request_id = REGISTRATION_REQUEST_ID;
    request.payload = payload;
    request.payload_length = (uint32_t)writer.position;
    int sent = send_message(fd, &request, NULL);
    int error = errno;
    free(payload);
    if (sent < 0) {
        errno = error;
        return -1;
    }

    Message reply;
    int result = recv_message(fd, &reply);
    if (result < 0)
        return -1;
    if (result == 0) {
        errno = ECONNRESET;
        return -1;
    }

    if (reply.type == MSG_ERROR) {
        fprintf(stderr, "Scheduler rejected worker registration.\n");
        message_free(&reply);
        errno = EACCES;
        return -1;
    }
    if (reply.type != MSG_REGISTER_OK ||
        reply.request_id != REGISTRATION_REQUEST_ID || reply.job_id != 0 ||
        reply.payload_length != 4) {
        message_free(&reply);
        errno = EPROTO;
        return -1;
    }

    Reader reader;
    reader_init(&reader, reply.payload, reply.payload_length);
    uint32_t assigned_id = get_u32(&reader);
    int valid = reader_finished(&reader) && assigned_id != 0;
    message_free(&reply);
    if (!valid) {
        errno = EPROTO;
        return -1;
    }

    timeout.tv_sec = 0;
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0)
        return -1;

    *worker_id = assigned_id;
    return 0;
}

