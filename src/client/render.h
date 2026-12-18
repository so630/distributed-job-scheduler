#ifndef CLIENT_RENDER_H
#define CLIENT_RENDER_H

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include "protocol.h"
#include "types.h"

/* the status detail flag that asks for telemetry and the checkpoint fields, as rishabh's scheduler reads it */
#define CLIENT_STATUS_DETAIL 2u

/* room for reason and error strings, larger than what the scheduler sends today */
#define CLIENT_TEXT_MAX 1024u

/* one worker row from a nodes reply */
typedef struct {
    uint32_t id;
    uint32_t state;
    Resources free;
    Resources total;
    uint32_t running_jobs;
} NodeInfo;

/* a decoded status reply, worker_id is 0 while the job has never been placed */
typedef struct {
    uint32_t state;
    uint32_t worker_id;
    char owner[USERNAME_MAX + 1u];
    char reason[CLIENT_TEXT_MAX];
    /* 1 when the reply carried the milestone 2 telemetry block, 0 for a milestone 1 scheduler */
    int has_telemetry;
    JobTelemetry telemetry;
    /* 1 when the reply also carried the checkpoint fields, all zero there means no checkpoint yet */
    int has_checkpoint;
    uint32_t checkpoint_number;
    uint32_t checkpoint_bytes;
    uint32_t checkpoint_age_ms;
} StatusInfo;

/* decoders return 0 when the payload has exactly the expected layout and -1 otherwise */
int decode_submit_ok(const Message *message, uint32_t *job_id);
/* reads either form of submit_ok, the extended one adds the state and the jobs it waits on */
int decode_submit_result(const Message *message, SubmitResult *result);
/* allocates *nodes with malloc, the caller frees it, nodes stays null when count is 0 */
int decode_nodes(const Message *message, NodeInfo **nodes, uint32_t *count);
int decode_status(const Message *message, StatusInfo *status);
/* points data into the message payload, valid until message_free */
int decode_logs(const Message *message, const uint8_t **data, uint32_t *length);
int decode_error(const Message *message, uint32_t *code, char *text, size_t text_size);
/* points text into the message payload, valid until message_free */
int decode_event(const Message *message, const uint8_t **text, uint32_t *length);

const char *job_state_name(uint32_t state);
const char *worker_state_name(uint32_t state);
const char *error_code_name(uint32_t code);

void print_nodes(FILE *stream, const NodeInfo *nodes, uint32_t count);
void print_status(FILE *stream, uint32_t job_id, const StatusInfo *status);
void print_logs(FILE *stream, uint32_t job_id, const uint8_t *data, uint32_t length);
void print_error(FILE *stream, uint32_t code, const char *text);
void print_submit_result(FILE *stream, const SubmitResult *result);

/* decodes any reply to a client request and prints it, returns 0 if understood and -1 for a malformed reply */
int render_reply(FILE *stream, const Message *reply);

#endif
