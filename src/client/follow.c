#include "follow.h"

#include <errno.h>
#include <poll.h>

#include "interrupt.h"
#include "net.h"
#include "render.h"

/* job output rarely ends exactly at a line break, so footers and events first move to a fresh line */
static void finish_line(FILE *out, int *at_line_start)
{
    if (!*at_line_start)
        fputc('\n', out);
    *at_line_start = 1;
}

/* handles one message while following, returns 1 when following is over and 0 to keep going */
static int handle_message(Session *session, const Message *message, uint32_t job_id,
                          uint32_t request_id, FILE *out, int *at_line_start)
{
    /* output for our job is written raw as it arrives, it may hold any bytes */
    if (message->type == MSG_LOGS_DATA && message->job_id == job_id) {
        const uint8_t *data;
        uint32_t length;
        if (decode_logs(message, &data, &length) == 0 && length > 0) {
            fwrite(data, 1, length, out);
            *at_line_start = data[length - 1] == '\n';
            fflush(out);
        }
        return 0;
    }
    /* the job ended, so print the footer spec 6 asks for and give the prompt back */
    if (message->type == MSG_LOGS_END && message->job_id == job_id) {
        finish_line(out, at_line_start);
        fprintf(out, "-- Job %u finished --\n", (unsigned)job_id);
        fflush(out);
        return 1;
    }
    /* an error or a one time snapshot answering our request also ends following, for example an unknown job */
    if (message->request_id == request_id &&
        (message->type == MSG_ERROR || message->type == MSG_LOGS_REPLY)) {
        finish_line(out, at_line_start);
        if (render_reply(out, message) < 0)
            fprintf(out, "Malformed reply from scheduler (type %u)\n", (unsigned)message->type);
        fflush(out);
        return 1;
    }
    /* events and anything else go to the normal handler on their own line */
    finish_line(out, at_line_start);
    if (session->on_unsolicited != NULL)
        session->on_unsolicited(message);
    return 0;
}

int follow_logs(Session *session, uint32_t job_id, int interrupt_fd, FILE *out)
{
    uint8_t payload[4];
    Writer writer;
    writer_init(&writer, payload, sizeof(payload));
    put_u32(&writer, LOGS_FOLLOW_ON);
    uint32_t request_id;
    if (session_send(session, MSG_LOGS, job_id, payload, (uint32_t)writer.position,
                     &request_id) < 0)
        return SESSION_IO_ERROR;

    int at_line_start = 1;
    /* wait on the socket and on ctrl+c together, there is no timeout because a job may print nothing for long */
    for (;;) {
        struct pollfd waiting[2] = {{session->fd, POLLIN, 0}, {interrupt_fd, POLLIN, 0}};
        int ready = poll(waiting, interrupt_fd >= 0 ? 2 : 1, -1);
        if (ready < 0) {
            if (errno == EINTR)
                continue;
            return SESSION_IO_ERROR;
        }
        /* ctrl+c ends only the follow, logs_stop takes us off the scheduler's follower list */
        if (interrupt_fd >= 0 && (waiting[1].revents & POLLIN) && interrupt_take(interrupt_fd)) {
            finish_line(out, &at_line_start);
            fprintf(out, "Stopped following job %u.\n", (unsigned)job_id);
            fflush(out);
            return session_send(session, MSG_LOGS_STOP, job_id, NULL, 0, NULL);
        }
        if (!(waiting[0].revents & (POLLIN | POLLHUP | POLLERR)))
            continue;

        Message message;
        int result = recv_message(session->fd, &message);
        if (result <= 0) {
            if (result == 0)
                errno = ECONNRESET;
            return SESSION_IO_ERROR;
        }
        int done = handle_message(session, &message, job_id, request_id, out, &at_line_start);
        message_free(&message);
        if (done)
            return SESSION_OK;
    }
}
