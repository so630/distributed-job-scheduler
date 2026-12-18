#include "responder.h"

#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "discovery.h"
#include "log.h"

typedef struct {
    int fd;
    char reply[6];
    size_t reply_length;
} Responder;

static int responder_open(uint16_t discovery_port)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0)
        return -1;

    int enabled = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) < 0)
        goto failed;
#ifdef SO_REUSEPORT
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)) < 0)
        goto failed;
#endif

    struct sockaddr_in local = {0};
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_ANY);
    local.sin_port = htons(discovery_port);
    if (bind(fd, (struct sockaddr *)&local, sizeof(local)) < 0)
        goto failed;
    return fd;

failed:;
    int error = errno;
    close(fd);
    errno = error;
    return -1;
}

static void *responder_loop(void *argument)
{
    Responder *responder = argument;
    const size_t request_length = sizeof(DISCOVERY_REQUEST) - 1;

    for (;;) {
        char request[sizeof(DISCOVERY_REQUEST)];
        struct sockaddr_in sender = {0};
        socklen_t sender_size = sizeof(sender);
        ssize_t count = recvfrom(responder->fd, request, sizeof(request), 0,
                                 (struct sockaddr *)&sender, &sender_size);
        if (count < 0) {
            if (errno == EINTR)
                continue;
            log_line("SCHEDULER", 0, "Discovery responder receive failed: %s",
                     strerror(errno));
            continue;
        }
        if ((size_t)count != request_length ||
            memcmp(request, DISCOVERY_REQUEST, request_length) != 0)
            continue;

        char sender_ip[INET_ADDRSTRLEN] = "?";
        inet_ntop(AF_INET, &sender.sin_addr, sender_ip, sizeof(sender_ip));
        if (sendto(responder->fd, responder->reply, responder->reply_length, 0,
                   (struct sockaddr *)&sender, sender_size) < 0) {
            log_line("SCHEDULER", 0, "Discovery reply to %s:%u failed: %s", sender_ip,
                     (unsigned)ntohs(sender.sin_port), strerror(errno));
            continue;
        }
        log_line("SCHEDULER", 0, "Discovery request from %s:%u, replied with TCP port %s",
                 sender_ip, (unsigned)ntohs(sender.sin_port), responder->reply);
    }
    return NULL;
}

int responder_start(uint16_t discovery_port, uint16_t tcp_port)
{
    Responder *responder = malloc(sizeof(*responder));
    if (responder == NULL)
        return -1;
    int length = snprintf(responder->reply, sizeof(responder->reply), "%u",
                          (unsigned)tcp_port);
    responder->reply_length = (size_t)length;

    responder->fd = responder_open(discovery_port);
    if (responder->fd < 0) {
        int error = errno;
        free(responder);
        errno = error;
        return -1;
    }

    pthread_t thread;
    int error = pthread_create(&thread, NULL, responder_loop, responder);
    if (error != 0) {
        close(responder->fd);
        free(responder);
        errno = error;
        return -1;
    }
    pthread_detach(thread);
    return 0;
}
