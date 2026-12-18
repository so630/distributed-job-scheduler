#ifndef CLIENT_SESSION_H
#define CLIENT_SESSION_H

#include <stdint.h>

#include "config.h"
#include "protocol.h"
#include "types.h"

/* how long a request waits for its reply before the connection is treated as broken */
#define REQUEST_TIMEOUT_MS 10000
/* reconnect attempts after a drop, with the delay doubling from 1 second up to the cap */
#define RECONNECT_ATTEMPTS 5u
#define RECONNECT_MAX_DELAY_SEC 8u

/* results shared by the session functions, rejected means the scheduler refused the login itself */
#define SESSION_OK 0
#define SESSION_IO_ERROR (-1)
#define SESSION_REJECTED (-2)

/* called for every message that is not the reply being waited for, such as events */
typedef void (*UnsolicitedHandler)(const Message *message);

/* one logged in tcp connection to the scheduler, single threaded so no locks are needed */
typedef struct {
    int fd;
    uint32_t next_request_id;
    Endpoint scheduler;
    ClientConfig config;
    UnsolicitedHandler on_unsolicited;
} Session;

/* finds the scheduler (discovery, then fallback), connects and logs in */
int session_open(Session *session, const ClientConfig *config, UnsolicitedHandler handler);

/* closes the old socket and retries session_open with backoff, returns session_ok or the last failure */
int session_reconnect(Session *session);

void session_close(Session *session);

/* sends one message without waiting, request_id may be null, used where replies come as a stream */
int session_send(Session *session, uint32_t type, uint32_t job_id, const void *payload,
                 uint32_t payload_length, uint32_t *request_id);

/* sends one request and waits for the reply with the same request id, handing other messages to the handler */
int session_request(Session *session, uint32_t type, uint32_t job_id, const void *payload,
                    uint32_t payload_length, Message *reply);

/* reads one waiting message while idle and hands it to the handler, session_io_error when the link is gone */
int session_read_unsolicited(Session *session);

#endif
