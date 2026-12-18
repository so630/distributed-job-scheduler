#ifndef CLIENT_FOLLOW_H
#define CLIENT_FOLLOW_H

#include <stdint.h>
#include <stdio.h>

#include "session.h"

/* sends logs with follow 1 and prints logs_data to out until logs_end, an error reply or ctrl+c */
/* interrupt_fd is the read end from interrupt_init, or -1 when ctrl+c should not be watched */
/* returns session_ok when following ended normally and session_io_error when the connection broke */
int follow_logs(Session *session, uint32_t job_id, int interrupt_fd, FILE *out);

#endif
