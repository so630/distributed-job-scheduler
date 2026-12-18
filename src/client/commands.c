#include "commands.h"

#include <errno.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>

#define MAX_TOKENS 32

/* writes a formatted reason into the caller's error buffer and returns -1 so callers can return it directly */
static int fail(char *error, size_t error_size, const char *format, ...)
{
    if (error != NULL && error_size > 0) {
        va_list arguments;
        va_start(arguments, format);
        vsnprintf(error, error_size, format, arguments);
        va_end(arguments);
    }
    return -1;
}

/* strict unsigned 32 bit parser, digits only, so "-1", "1x" and "" are all rejected */
static int parse_u32(const char *text, uint32_t *value)
{
    if (text == NULL || text[0] < '0' || text[0] > '9')
        return -1;
    errno = 0;
    char *end;
    unsigned long long parsed = strtoull(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || parsed > UINT32_MAX)
        return -1;
    *value = (uint32_t)parsed;
    return 0;
}

/* splits on spaces and tabs in place, returns the token count or -1 when there are too many */
static int tokenize(char *buffer, char **tokens)
{
    int count = 0;
    char *save = NULL;
    /* strtok_r keeps state in save so this stays safe if threads are added later */
    for (char *token = strtok_r(buffer, " \t\r\n", &save); token != NULL;
         token = strtok_r(NULL, " \t\r\n", &save)) {
        if (count == MAX_TOKENS)
            return -1;
        tokens[count++] = token;
    }
    return count;
}

/* checks a dependency list such as 1,2,g3, every item is a job id or g plus a group id, none of them 0 */
static int check_depends_on(const char *list, char *error, size_t size)
{
    if (list[0] == '\0' || strlen(list) > DEPENDS_ON_MAX)
        return fail(error, size, "-depends-on needs a list like 1,2,g3 of at most %u characters",
                    (unsigned)DEPENDS_ON_MAX);
    const char *item = list;
    /* walk the list one comma separated item at a time */
    while (*item != '\0') {
        const char *digits = *item == 'g' ? item + 1 : item;
        size_t length = strspn(digits, "0123456789");
        uint32_t value = 0;
        char number[16];
        if (length == 0 || length >= sizeof(number))
            return fail(error, size, "-depends-on takes job ids and groups like 1,2,g3, got '%s'", list);
        memcpy(number, digits, length);
        number[length] = '\0';
        if (parse_u32(number, &value) < 0 || value == 0)
            return fail(error, size, "-depends-on ids must be positive numbers, got '%s'", list);
        const char *next = digits + length;
        /* after an item comes either the end or a comma followed by another item */
        if (*next == ',' && next[1] != '\0')
            next++;
        else if (*next != '\0')
            return fail(error, size, "-depends-on takes job ids and groups like 1,2,g3, got '%s'", list);
        item = next;
    }
    return 0;
}

/* reads the single job id argument shared by status and logs */
static int parse_job_id(char **tokens, int count, Command *command, char *error, size_t size)
{
    if (count != 2)
        return fail(error, size, "usage: %s <job_id>", tokens[0]);
    if (parse_u32(tokens[1], &command->job_id) < 0 || command->job_id == 0)
        return fail(error, size, "job id must be a positive number, got '%s'", tokens[1]);
    return 0;
}

/* parses submit <executable> -cores n -ram mib [-gpu n] [-time sec] [-priority 1-3] */
static int parse_submit(char **tokens, int count, Command *command, char *error, size_t size)
{
    JobSpec *spec = &command->spec;
    int have_cores = 0, have_ram = 0, have_time = 0, have_prio = 0;

    if (count < 2)
        return fail(error, size, "usage: submit <executable> -cores N -ram MiB "
                                 "[-gpu N] -time SEC -prio 1-3");
    if (strlen(tokens[1]) > EXECUTABLE_PATH_MAX)
        return fail(error, size, "executable path is longer than %u characters",
                    (unsigned)EXECUTABLE_PATH_MAX);
    if (tokens[1][0] == '-')
        return fail(error, size, "the executable must come right after submit");
    snprintf(spec->executable, sizeof(spec->executable), "%s", tokens[1]);
    spec->resources.gpus = SUBMIT_DEFAULT_GPUS;

    /* flags come in name value pairs after the executable, in any order */
    for (int i = 2; i < count; i += 2) {
        const char *flag = tokens[i];
        /* -preemptible is the one flag without a value, so the loop moves on by one word for it */
        if (strcmp(flag, "-preemptible") == 0) {
            command->options.preemptible = 1;
            i--;
            continue;
        }
        if (i + 1 >= count)
            return fail(error, size, "option %s needs a value", flag);
        /* -depends-on takes a list, not a number, so it is handled before the number parser */
        if (strcmp(flag, "-depends-on") == 0) {
            if (check_depends_on(tokens[i + 1], error, size) < 0)
                return -1;
            snprintf(command->options.depends_on, sizeof(command->options.depends_on), "%s",
                     tokens[i + 1]);
            continue;
        }
        uint32_t value;
        if (parse_u32(tokens[i + 1], &value) < 0)
            return fail(error, size, "option %s needs a number, got '%s'", flag, tokens[i + 1]);
        if (strcmp(flag, "-cores") == 0) {
            spec->resources.cores = value;
            have_cores = 1;
        } else if (strcmp(flag, "-ram") == 0) {
            spec->resources.ram_mb = value;
            have_ram = 1;
        } else if (strcmp(flag, "-gpu") == 0) {
            spec->resources.gpus = value;
         } else if (strcmp(flag, "-time") == 0) {
            spec->time_limit_sec = value;
            have_time = 1;
        } else if (strcmp(flag, "-prio") == 0) {
            spec->priority = value;
            have_prio = 1;
        } else if (strcmp(flag, "-group") == 0) {
            if (value == 0)
                return fail(error, size, "-group must be at least 1");
            command->options.group = value;
        } else if (strcmp(flag, "-every") == 0) {
            if (value == 0)
                return fail(error, size, "-every must be at least 1 second");
            command->options.every_sec = value;
        } else if (strcmp(flag, "-priority") == 0) {
            /* the old flag name gets a pointer to the spec name instead of a bare unknown option */
            return fail(error, size, "unknown submit option -priority, use -prio");
        } else {
            return fail(error, size, "unknown submit option %s", flag);
        }
    }

    /* same limits the scheduler enforces, checked here so the user gets a quick and clear message */
    /* every flag except -gpu is required by spec 3, so name the first one that is missing */
    if (!have_cores)
        return fail(error, size, "submit needs -cores");
    if (!have_ram)
        return fail(error, size, "submit needs -ram");
    if (!have_time)
        return fail(error, size, "submit needs -time");
    if (!have_prio)
        return fail(error, size, "submit needs -prio");
    if (spec->resources.cores == 0)
        return fail(error, size, "cores must be at least 1");
    if (spec->resources.ram_mb == 0)
        return fail(error, size, "RAM must be at least 1 MiB");
    if (spec->time_limit_sec == 0)
        return fail(error, size, "time limit must be at least 1 second");
    if (spec->priority < 1 || spec->priority > 3)
        return fail(error, size, "-prio must be 1, 2 or 3 (1 is highest)");
    /* a repeating job cannot wait for other jobs, spec 12 asks for this to be refused */
    if (command->options.every_sec != 0 && command->options.depends_on[0] != '\0')
        return fail(error, size, "-every cannot be combined with -depends-on");
    return 0;
}

int command_parse(const char *line, Command *command, char *error, size_t error_size)
{
    char buffer[COMMAND_LINE_MAX + 1u];
    char *tokens[MAX_TOKENS];

    memset(command, 0, sizeof(*command));
    if (error != NULL && error_size > 0)
        error[0] = '\0';
    if (strlen(line) > COMMAND_LINE_MAX)
        return fail(error, error_size, "line is too long");
    snprintf(buffer, sizeof(buffer), "%s", line);

    int count = tokenize(buffer, tokens);
    if (count < 0)
        return fail(error, error_size, "too many words on one line");
    /* a blank line is not an error, the caller just shows the prompt again */
    if (count == 0) {
        command->kind = CMD_EMPTY;
        return 0;
    }

    const char *name = tokens[0];
    if (strcmp(name, "help") == 0) {
        command->kind = CMD_HELP;
    } else if (strcmp(name, "quit") == 0 || strcmp(name, "exit") == 0) {
        command->kind = CMD_QUIT;
    } else if (strcmp(name, "nodes") == 0) {
        if (count != 1)
            return fail(error, error_size, "usage: nodes");
        command->kind = CMD_NODES;
    } else if (strcmp(name, "submit") == 0) {
        command->kind = CMD_SUBMIT;
        return parse_submit(tokens, count, command, error, error_size);
    } else if (strcmp(name, "status") == 0) {
        command->kind = CMD_STATUS;
        return parse_job_id(tokens, count, command, error, error_size);
    } else if (strcmp(name, "logs") == 0) {
        command->kind = CMD_LOGS;
        /* logs <id> -f follows the output live, the flag comes after the job id as in spec 6 */
        if (count == 3 && strcmp(tokens[2], "-f") == 0) {
            command->follow = 1;
            count = 2;
        }
        return parse_job_id(tokens, count, command, error, error_size);
    } else if (strcmp(name, "crons") == 0) {
        if (count != 1)
            return fail(error, error_size, "usage: crons");
        command->kind = CMD_CRONS;
    } else if (strcmp(name, "cancel-cron") == 0) {
        /* a cron id is numbered on its own from 1, it is not a job id */
        command->kind = CMD_CANCEL_CRON;
        if (count != 2)
            return fail(error, error_size, "usage: cancel-cron <cron_id>");
        if (parse_u32(tokens[1], &command->job_id) < 0 || command->job_id == 0)
            return fail(error, error_size, "cron id must be a positive number, got '%s'", tokens[1]);
    } else if (strcmp(name, "migrate") == 0) {
        /* the scheduler decides whether the job is running and can move, the client only checks the id */
        command->kind = CMD_MIGRATE;
        return parse_job_id(tokens, count, command, error, error_size);
    } else if (strcmp(name, "cancel") == 0) {
        /* cancel takes exactly one job id, the scheduler decides whether that job can still be cancelled */
        command->kind = CMD_CANCEL;
        return parse_job_id(tokens, count, command, error, error_size);
    } else {
        return fail(error, error_size, "unknown command '%s', type help", name);
    }
    return 0;
}

void command_help(FILE *stream)
{
    fprintf(stream,
            "Commands:\n"
            "  nodes                                   list workers and free resources\n"
            "  submit <exe> -cores N -ram MiB [-gpu N] -time SEC -prio 1-3\n"
            "                                          queue a job (gpu defaults to %u, prio 1 is highest)\n"
            "         [-depends-on 1,2,g3] [-group N] [-preemptible] [-every SEC]\n"
            "                                          wait for jobs or groups, join group N, allow\n"
            "                                          preemption, or repeat every SEC seconds\n"
            "  status <job_id>                         show a job's state\n"
            "  logs <job_id>                           show the last %u KiB of a job's output\n"
            "  logs <job_id> -f                        follow a job's output live, Ctrl+C stops\n"
            "  cancel <job_id>                         stop a queued or running job\n"
            "  crons                                   list repeating jobs made with -every\n"
            "  cancel-cron <cron_id>                   stop a repeating job from starting again\n"
            "  migrate <job_id>                        move a running job to another worker\n"
            "  help                                    show this list\n"
            "  quit                                    leave the client\n",
            (unsigned)SUBMIT_DEFAULT_GPUS, (unsigned)(LOG_TAIL_BYTES / 1024u));
}
