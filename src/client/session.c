#include "session.h"

#include <arpa/inet.h>
#include <errno.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "discovery.h"
#include "log.h"
#include "net.h"
#include "render.h"

/* socket timeouts stop a half sent or half received message from blocking the client forever */
#define SOCKET_TIMEOUT_SEC 10

static int64_t monotonic_ms(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

/* hands out request ids, skipping 0 because 0 is left for messages that answer no request */
static uint32_t take_request_id(Session *session)
{
    uint32_t id = session->next_request_id++;
    if (id == 0)
        id = session->next_request_id++;
    return id;
}

/* discovery always runs first, the command line address is only a fallback, same rule as the worker */
static int find_scheduler(const ClientConfig *config, Endpoint *scheduler)
{
    log_line("CLIENT", 0, "Looking for scheduler via UDP discovery (port %u)",
             (unsigned)config->discovery_port);
    if (discover_scheduler(config->discovery_port, scheduler) == 0) {
        log_line("CLIENT", 0, "Scheduler found at %s:%u", scheduler->ipv4,
                 (unsigned)scheduler->port);
        return 0;
    }
    if (!config->has_fallback) {
        log_line("CLIENT", 0, "Discovery failed and no fallback address was supplied");
        return -1;
    }
    *scheduler = config->fallback;
    log_line("CLIENT", 0, "No discovery reply, using fallback %s:%u", scheduler->ipv4,
             (unsigned)scheduler->port);
    return 0;
}

/* opens a tcp connection with send and receive timeouts set, returns the fd or -1 with errno */
static int connect_to(const Endpoint *endpoint)
{
    struct sockaddr_in address = {0};
    address.sin_family = AF_INET;
    address.sin_port = htons(endpoint->port);
    if (inet_pton(AF_INET, endpoint->ipv4, &address.sin_addr) != 1) {
        errno = EINVAL;
        return -1;
    }
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
        return -1;
    struct timeval timeout = {SOCKET_TIMEOUT_SEC, 0};
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0 ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0 ||
        connect(fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        int error = errno;
        close(fd);
        errno = error;
        return -1;
    }
    return fd;
}

int session_send(Session *session, uint32_t type, uint32_t job_id, const void *payload,
                 uint32_t payload_length, uint32_t *request_id)
{
    Message request = {0};
    request.type = type;
    request.request_id = take_request_id(session);
    request.job_id = job_id;
    request.payload = (uint8_t *)payload;
    request.payload_length = payload_length;
    if (request_id != NULL)
        *request_id = request.request_id;
    /* only this thread sends on the socket, so no send lock is needed */
    if (session->fd < 0 || send_message(session->fd, &request, NULL) < 0)
        return SESSION_IO_ERROR;
    return SESSION_OK;
}

int session_request(Session *session, uint32_t type, uint32_t job_id, const void *payload,
                    uint32_t payload_length, Message *reply)
{
    Message request = {0};
    memset(reply, 0, sizeof(*reply));
    if (session_send(session, type, job_id, payload, payload_length, &request.request_id) < 0)
        return SESSION_IO_ERROR;

    int64_t deadline = monotonic_ms() + REQUEST_TIMEOUT_MS;
    /* keep reading until our reply shows up, events that arrive first are shown on the way */
    for (;;) {
        int64_t left = deadline - monotonic_ms();
        if (left <= 0) {
            errno = ETIMEDOUT;
            return SESSION_IO_ERROR;
        }
        struct pollfd waiting = {session->fd, POLLIN, 0};
        int ready = poll(&waiting, 1, (int)left);
        if (ready < 0 && errno == EINTR)
            continue;
        if (ready <= 0) {
            if (ready == 0)
                errno = ETIMEDOUT;
            return SESSION_IO_ERROR;
        }

        Message message;
        int result = recv_message(session->fd, &message);
        if (result <= 0) {
            if (result == 0)
                errno = ECONNRESET;
            return SESSION_IO_ERROR;
        }
        /* a matching request id is our answer unless it is an event, events never answer requests */
        if (message.request_id == request.request_id && message.type != MSG_EVENT) {
            *reply = message;
            return SESSION_OK;
        }
        if (session->on_unsolicited != NULL)
            session->on_unsolicited(&message);
        message_free(&message);
    }
}

/* sends login with the configured username, a login_ok means success and an error reply is a refusal */
static int login(Session *session)
{
    uint8_t payload[4u + USERNAME_MAX];
    Writer writer;
    writer_init(&writer, payload, sizeof(payload));
    put_string(&writer, session->config.username);
    if (writer.error != 0) {
        errno = writer.error;
        return SESSION_IO_ERROR;
    }

    Message reply;
    if (session_request(session, MSG_LOGIN, 0, payload, (uint32_t)writer.position, &reply) < 0)
        return SESSION_IO_ERROR;

    int result = SESSION_OK;
    if (reply.type == MSG_LOGIN_OK && reply.payload_length == 0) {
        log_line("CLIENT", 0, "Logged in as %s", session->config.username);
    } else if (reply.type == MSG_ERROR) {
        uint32_t code;
        char text[CLIENT_TEXT_MAX] = "malformed error";
        decode_error(&reply, &code, text, sizeof(text));
        log_line("CLIENT", 0, "Login rejected: %s", text);
        result = SESSION_REJECTED;
    } else {
        log_line("CLIENT", 0, "Unexpected login reply type %u", (unsigned)reply.type);
        errno = EPROTO;
        result = SESSION_IO_ERROR;
    }
    message_free(&reply);
    return result;
}

int session_open(Session *session, const ClientConfig *config, UnsolicitedHandler handler)
{
    memset(session, 0, sizeof(*session));
    session->fd = -1;
    session->next_request_id = 1;
    session->config = *config;
    session->on_unsolicited = handler;

    if (find_scheduler(&session->config, &session->scheduler) < 0)
        return SESSION_IO_ERROR;
    session->fd = connect_to(&session->scheduler);
    if (session->fd < 0) {
        log_line("CLIENT", 0, "Cannot connect to scheduler at %s:%u: %s",
                 session->scheduler.ipv4, (unsigned)session->scheduler.port, strerror(errno));
        return SESSION_IO_ERROR;
    }
    int result = login(session);
    if (result != SESSION_OK) {
        if (result == SESSION_IO_ERROR)
            log_line("CLIENT", 0, "Login failed: %s", strerror(errno));
        session_close(session);
    }
    return result;
}

int session_reconnect(Session *session)
{
    ClientConfig config = session->config;
    UnsolicitedHandler handler = session->on_unsolicited;
    unsigned delay = 1;
    int result = SESSION_IO_ERROR;

    session_close(session);
    /* exponential backoff so a restarting scheduler is not flooded, a refused login stops right away */
    for (unsigned attempt = 1; attempt <= RECONNECT_ATTEMPTS; attempt++) {
        log_line("CLIENT", 0, "Reconnecting in %u s (attempt %u of %u)", delay, attempt,
                 (unsigned)RECONNECT_ATTEMPTS);
        sleep(delay);
        result = session_open(session, &config, handler);
        if (result == SESSION_OK || result == SESSION_REJECTED)
            return result;
        if (delay < RECONNECT_MAX_DELAY_SEC)
            delay *= 2;
    }
    log_line("CLIENT", 0, "Giving up after %u reconnect attempts", (unsigned)RECONNECT_ATTEMPTS);
    return result;
}

void session_close(Session *session)
{
    if (session->fd >= 0)
        close(session->fd);
    session->fd = -1;
}

int session_read_unsolicited(Session *session)
{
    Message message;
    int result = recv_message(session->fd, &message);
    /* 0 is a clean close by the scheduler, -1 is a broken or malformed stream, both end the connection */
    if (result <= 0) {
        if (result == 0)
            errno = ECONNRESET;
        return SESSION_IO_ERROR;
    }
    if (session->on_unsolicited != NULL)
        session->on_unsolicited(&message);
    message_free(&message);
    return SESSION_OK;
}
