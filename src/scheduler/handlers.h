#ifndef SCHEDULER_HANDLERS_H
#define SCHEDULER_HANDLERS_H

#include "conn.h"
#include "protocol.h"
#include "state.h"

int handle_message(Connection *conn, const Message *message);

void handle_disconnect(Connection *conn);

void report_worker_death(WorkerDeath *death, const char *why);

#endif
