#ifndef CLIENT_COMMANDS_H
#define CLIENT_COMMANDS_H

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include "protocol.h"
#include "types.h"

/* gpu is the only optional submit flag, requires -core -ram -time -time and -prio */
#define SUBMIT_DEFAULT_GPUS 0u

/* longest line accepted at the prompt, enough for a full path plus every flag */
#define COMMAND_LINE_MAX (EXECUTABLE_PATH_MAX + 256u)

typedef enum {
    CMD_EMPTY = 0,
    CMD_HELP,
    CMD_QUIT,
    CMD_NODES,
    CMD_SUBMIT,
    CMD_STATUS,
    CMD_LOGS,
    CMD_CANCEL,
    CMD_CRONS,
    CMD_CANCEL_CRON,
    CMD_MIGRATE
} CommandKind;

/* one parsed prompt line, job_id is set for status, logs and cancel and holds the template id for cancel-cron */
typedef struct {
    CommandKind kind;
    uint32_t job_id;
    JobSpec spec;
    /* milestone 3 submit flags, all zero unless the user typed them */
    SubmitOptions options;
    int follow;
} Command;

/* parses one line into command, returns 0 on success or -1 with a readable reason in error */
int command_parse(const char *line, Command *command, char *error, size_t error_size);

/* prints the list of prompt commands */
void command_help(FILE *stream);

#endif
