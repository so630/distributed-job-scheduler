#include <errno.h>
#include <limits.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "commands.h"
#include "config.h"
#include "events.h"
#include "follow.h"
#include "input.h"
#include "interrupt.h"
#include "log.h"
#include "net.h"
#include "render.h"
#include "session.h"

/* read end of the ctrl+c pipe, -1 if it could not be set up, then ctrl+c simply ends the client */
static int interrupt_fd = -1;

/* asks for a username on stdin when -user was not given, keeps asking until a valid one or end of input */
static int ask_username(ClientConfig *config, LineReader *input, int interactive)
{
    char line[COMMAND_LINE_MAX + 1u];
    for (;;) {
        if (interactive) {
            fputs("Username: ", stdout);
            fflush(stdout);
        }
        int got;
        /* read until a full line is ready or input ends */
        while ((got = line_reader_next(input, line, sizeof(line))) == 0) {
            if (input->eof || line_reader_fill(input) <= 0)
                return -1;
        }
        if (got == 1 && client_valid_username(line)) {
            memcpy(config->username, line, strlen(line) + 1u);
            config->has_username = 1;
            return 0;
        }
        fprintf(stderr, "Invalid username: use 1-%u characters from A-Z a-z 0-9 _ . -\n",
                (unsigned)USERNAME_MAX);
    }
}

/* the scheduler opens paths on its own disk, so a path with a slash is made absolute when it exists here */
static void resolve_executable(JobSpec *spec)
{
    if (strchr(spec->executable, '/') == NULL)
        return;
    char resolved[PATH_MAX];
    if (realpath(spec->executable, resolved) != NULL && strlen(resolved) <= EXECUTABLE_PATH_MAX)
        snprintf(spec->executable, sizeof(spec->executable), "%s", resolved);
}

/* turns a parsed command into one request, waits for the reply and prints it, returns -1 if the link broke */
static int run_request(Session *session, Command *command)
{
    /* room for the jobspec plus the milestone 3 tail of three numbers and the depends_on string */
    uint8_t payload[4u + EXECUTABLE_PATH_MAX + 32u + 16u + DEPENDS_ON_MAX];
    Writer writer;
    uint32_t type = 0, job_id = 0;
    writer_init(&writer, payload, sizeof(payload));

    /* status and logs put the job id in the header and send an empty payload */
    switch (command->kind) {
    case CMD_NODES:
        type = MSG_NODES;
        break;
    case CMD_SUBMIT:
        type = MSG_SUBMIT;
        resolve_executable(&command->spec);
        put_job_spec(&writer, &command->spec);
        /* the scheduler expects all four milestone 3 fields on every submit, zero or empty when unused */
        put_submit_options(&writer, &command->options);
        break;
    case CMD_STATUS:
        type = MSG_STATUS;
        job_id = command->job_id;
        /* detail 2 asks for telemetry and the checkpoint fields, the job id stays in the header */
        put_u32(&writer, CLIENT_STATUS_DETAIL);
        break;
    case CMD_LOGS:
        type = MSG_LOGS;
        job_id = command->job_id;
        break;
    case CMD_CANCEL:
        type = MSG_CANCEL;
        job_id = command->job_id;
        break;
    case CMD_CRONS:
        type = MSG_CRONS;
        break;
    case CMD_MIGRATE:
        type = MSG_MIGRATE;
        job_id = command->job_id;
        break;
    case CMD_CANCEL_CRON:
        /* the template id travels in the header's job id field, as agreed in step 0 */
        type = MSG_CANCEL_CRON;
        job_id = command->job_id;
        break;
    default:
        return 0;
    }
    if (writer.error != 0) {
        fprintf(stderr, "Cannot encode request: %s\n", strerror(writer.error));
        return 0;
    }

    Message reply;
    if (session_request(session, type, job_id, payload, (uint32_t)writer.position, &reply) < 0)
        return -1;
    /* a reply that leaves the header job id empty is still about the job we asked for */
    if (reply.job_id == 0)
        reply.job_id = job_id;
    if (render_reply(stdout, &reply) < 0)
        fprintf(stderr, "Malformed reply from scheduler (type %u)\n", (unsigned)reply.type);
    fflush(stdout);
    message_free(&reply);
    return 0;
}

/* called after any connection failure, exits the program if the scheduler cannot be reached again */
static void recover(Session *session, int during_request)
{
    log_line("CLIENT", 0, "Connection to scheduler lost: %s", strerror(errno));
    if (session_reconnect(session) != SESSION_OK) {
        session_close(session);
        exit(EXIT_FAILURE);
    }
    /* a request may or may not have reached the scheduler, resending a submit could queue it twice */
    if (during_request)
        fprintf(stderr, "The last command may not have completed; check with status before retrying.\n");
}

/* handles one complete input line, returns 1 when the user asked to quit */
static int handle_line(Session *session, const char *line)
{
    Command command;
    char error[256];
    if (command_parse(line, &command, error, sizeof(error)) < 0) {
        fprintf(stderr, "%s\n", error);
        return 0;
    }
    switch (command.kind) {
    case CMD_EMPTY:
        return 0;
    case CMD_HELP:
        command_help(stdout);
        return 0;
    case CMD_QUIT:
        return 1;
    case CMD_LOGS:
        /* follow mode keeps the terminal until the job ends or ctrl+c, events still print in between */
        if (command.follow) {
            if (follow_logs(session, command.job_id, interrupt_fd, stdout) < 0)
                recover(session, 1);
            return 0;
        }
        if (run_request(session, &command) < 0)
            recover(session, 1);
        return 0;
    default:
        if (run_request(session, &command) < 0)
            recover(session, 1);
        return 0;
    }
}

int main(int argc, char *argv[])
{
    ClientConfig config;
    int parsed = client_config_parse(argc, argv, &config);
    if (parsed == 1) {
        client_usage(stdout, argv[0]);
        return EXIT_SUCCESS;
    }
    if (parsed < 0) {
        client_usage(stderr, argv[0]);
        return EXIT_FAILURE;
    }
    if (net_init() < 0) {
        perror("Cannot ignore SIGPIPE");
        return EXIT_FAILURE;
    }
    /* without the handler logs -f still works, but ctrl+c would end the whole client */
    interrupt_fd = interrupt_init();
    if (interrupt_fd < 0)
        perror("Cannot catch Ctrl+C");

    int interactive = isatty(STDIN_FILENO) && isatty(STDOUT_FILENO);
    LineReader input;
    line_reader_init(&input, STDIN_FILENO);
    if (!config.has_username && ask_username(&config, &input, interactive) < 0) {
        fprintf(stderr, "No username given.\n");
        return EXIT_FAILURE;
    }

    Session session;
    if (session_open(&session, &config, event_show) != SESSION_OK)
        return EXIT_FAILURE;
    prompt_init(interactive);
    if (interactive)
        fputs("Type help for commands.\n", stdout);

    char line[COMMAND_LINE_MAX + 1u];
    int quit = 0;
    /* one thread waits on both stdin and the socket, so events print while idle and nothing needs locks */
    while (!quit) {
        int got;
        /* drain every complete line already buffered before waiting again, piped input often arrives in bulk */
        while (!quit && (got = line_reader_next(&input, line, sizeof(line))) != 0) {
            prompt_consumed();
            if (got == 2)
                fprintf(stderr, "Line too long, ignored.\n");
            else
                quit = handle_line(&session, line);
        }
        if (quit || input.eof)
            break;

        prompt_show();
        /* poll skips a negative fd, so a missing ctrl+c pipe needs no special case */
        struct pollfd waiting[3] = {
            {STDIN_FILENO, POLLIN, 0},
            {session.fd, POLLIN, 0},
            {interrupt_fd, POLLIN, 0},
        };
        int ready = poll(waiting, 3, -1);
        if (ready < 0) {
            if (errno == EINTR)
                continue;
            perror("poll");
            break;
        }
        /* socket first so an event that arrived together with input is shown before the command runs */
        if (waiting[1].revents & (POLLIN | POLLHUP | POLLERR)) {
            if (session_read_unsolicited(&session) < 0)
                recover(&session, 0);
        }
        /* ctrl+c at the prompt behaves like a shell, the typed line is dropped and a fresh prompt is shown */
        if ((waiting[2].revents & POLLIN) && interrupt_take(interrupt_fd)) {
            if (interactive)
                fputc('\n', stdout);
            prompt_consumed();
            continue;
        }
        if (waiting[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            if (line_reader_fill(&input) < 0) {
                perror("stdin");
                break;
            }
        }
    }

    if (interactive && input.eof)
        fputc('\n', stdout);
    session_close(&session);
    return EXIT_SUCCESS;
}
