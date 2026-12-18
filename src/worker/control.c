#include "runtime.h"
#include "../../include/log.h"

#include <errno.h>
#include <poll.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

volatile sig_atomic_t drain_requested = 0;

void worker_interrupt(int signal_number)
{
    (void)signal_number;
    drain_requested = 1;
}

int worker_install_signals(void)
{
    struct sigaction action = {0};
    action.sa_handler = worker_interrupt;
    sigemptyset(&action.sa_mask);
    return sigaction(SIGINT, &action, NULL);
}

int worker_begin_drain(WorkerSession *session)
{
    pthread_mutex_lock(&session->lock);
    int already_draining = session->draining;
    size_t active = session->job_count;
    session->draining = 1;
    pthread_mutex_unlock(&session->lock);
    if (already_draining)
        return 0;
    Message message = {0};
    message.type = MSG_DRAIN;
    message.request_id = DRAIN_REQUEST_ID;
    if (worker_send_message(session, &message) < 0)
        return -1;
    pthread_mutex_lock(&session->lock);
    session->drain_sent = 1;
    pthread_mutex_unlock(&session->lock);
    log_line("WORKER", session->connection->worker_id,
             "Drain requested (%zu active jobs). Waiting for jobs to finish.", active);
    return 0;
}

void worker_read_command(WorkerSession *session, char *line)
{
    size_t length = strlen(line);
    while (length > 0 && (line[length - 1] == '\r' || line[length - 1] == ' ' ||
                          line[length - 1] == '\t'))
        line[--length] = '\0';
    while (*line == ' ' || *line == '\t')
        line++;
    if (strcmp(line, "drain") == 0)
        drain_requested = 1;
    else if (*line != '\0')
        log_line("WORKER", session->connection->worker_id, "Unknown command. Use drain.");
}

void *worker_control_thread(void *argument)
{
    WorkerSession *session = argument;
    struct pollfd input = {STDIN_FILENO, POLLIN, 0};
    char line[64];
    size_t length = 0;
    int too_long = 0;
    for (;;) {
        pthread_mutex_lock(&session->lock);
        int stopping = session->stopping || session->failed;
        pthread_mutex_unlock(&session->lock);
        if (stopping)
            return NULL;
        if (drain_requested && worker_begin_drain(session) < 0)
            return NULL;
        pthread_mutex_lock(&session->lock);
        int complete = session->drain_sent && session->drain_confirmed &&
                       session->job_count == 0 && !session->failed;
        if (complete) {
            session->drained = 1;
            session->stopping = 1;
        }
        pthread_mutex_unlock(&session->lock);
        if (complete) {
            shutdown(session->connection->fd, SHUT_RD);
            return NULL;
        }
        int ready = poll(&input, 1, 100);
        if (ready < 0) {
            if (errno != EINTR)
                input.fd = -1;
            continue;
        }
        if (ready == 0)
            continue;
        if (input.revents & POLLNVAL) {
            input.fd = -1;
            continue;
        }
        if (!(input.revents & (POLLIN | POLLHUP | POLLERR)))
            continue;
        char bytes[128];
        ssize_t count = read(input.fd, bytes, sizeof(bytes));
        if (count < 0 && (errno == EINTR || errno == EAGAIN))
            continue;
        if (count <= 0) {
            if (length > 0 && !too_long) {
                line[length] = '\0';
                worker_read_command(session, line);
            }
            input.fd = -1;
            continue;
        }
        for (ssize_t i = 0; i < count; i++) {
            if (bytes[i] == '\n') {
                if (!too_long) {
                    line[length] = '\0';
                    worker_read_command(session, line);
                }
                length = 0;
                too_long = 0;
            } else if (length < sizeof(line) - 1)
                line[length++] = bytes[i];
            else
                too_long = 1;
        }
    }
}
