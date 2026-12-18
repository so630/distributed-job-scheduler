#include "../../include/discovery.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

int64_t discovery_now_ms(void)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) < 0)
        return -1;
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

int discovery_configure_socket(int fd)
{
    int enabled = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &enabled, sizeof(enabled)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) < 0)
        return -1;
#ifdef SO_REUSEPORT
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &enabled, sizeof(enabled)) < 0)
        return -1;
#endif
    struct sockaddr_in local = {0};
    local.sin_family = AF_INET;
    local.sin_addr.s_addr = htonl(INADDR_ANY);
    return bind(fd, (struct sockaddr *)&local, sizeof(local));
}

int discovery_wait_reply(int fd, Endpoint *scheduler)
{
    int64_t now = discovery_now_ms();
    if (now < 0)
        return -1;
    int64_t deadline = now + DISCOVERY_TIMEOUT_MS;
    for (;;) {
        now = discovery_now_ms();
        if (now < 0)
            return -1;
        if (now >= deadline)
            return 0;

        struct pollfd waiting = {fd, POLLIN, 0};
        int ready = poll(&waiting, 1, (int)(deadline - now));
        if (ready < 0 && errno == EINTR)
            continue;
        if (ready < 0)
            return -1;
        if (ready == 0)
            return 0;
        if (!(waiting.revents & POLLIN)) {
            errno = EIO;
            return -1;
        }

        char reply[6];
        struct sockaddr_in sender = {0};
        socklen_t sender_size = sizeof(sender);
        ssize_t count = recvfrom(fd, reply, sizeof(reply), MSG_DONTWAIT,
                                 (struct sockaddr *)&sender, &sender_size);
        if (count < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
                continue;
            return -1;
        }
        if (count < 1 || count > 5 || sender_size < sizeof(sender) ||
            sender.sin_family != AF_INET)
            continue;
        int valid = 1;
        for (ssize_t i = 0; i < count; ++i) {
            if (reply[i] < '0' || reply[i] > '9') {
                valid = 0;
                break;
            }
        }
        if (!valid)
            continue;
        reply[count] = '\0';
        unsigned long tcp_port = strtoul(reply, NULL, 10);
        if (tcp_port == 0 || tcp_port > UINT16_MAX)
            continue;
        if (inet_ntop(AF_INET, &sender.sin_addr, scheduler->ipv4,
                      sizeof(scheduler->ipv4)) == NULL)
            return -1;
        scheduler->port = (uint16_t)tcp_port;
        return 1;
    }
}

int discovery_broadcast(int fd, uint16_t port, Endpoint *scheduler)
{
    struct sockaddr_in broadcast = {0};
    broadcast.sin_family = AF_INET;
    broadcast.sin_port = htons(port);
    broadcast.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    const char request[] = DISCOVERY_REQUEST;
    for (unsigned attempt = 0; attempt < DISCOVERY_ATTEMPTS; ++attempt) {
        if (sendto(fd, request, sizeof(request) - 1, 0,
                   (struct sockaddr *)&broadcast, sizeof(broadcast)) < 0)
            return -1;
        int result = discovery_wait_reply(fd, scheduler);
        if (result == 1)
            return 0;
        if (result == -1)
            return -1;
    }
    errno = ETIMEDOUT;
    return -1;
}

int discover_scheduler(uint16_t port, Endpoint *scheduler)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0)
        return -1;
    int result = discovery_configure_socket(fd);
    if (result == 0)
        result = discovery_broadcast(fd, port, scheduler);
    int error = errno;
    close(fd);
    errno = error;
    return result;
}

