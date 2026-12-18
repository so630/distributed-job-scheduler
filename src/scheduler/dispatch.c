#include "dispatch.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

#include "events.h"
#include "log.h"
#include "net.h"
#include "sha1.h"

#define ASSIGN_PAYLOAD_MAX (4u + EXECUTABLE_PATH_MAX + 5u * 4u + 4u + 8u)
#define ASSIGN_EXTRA_MAX (4u + CACHE_HASH_HEX + 4u + 4u + CHECKPOINT_MAX_BYTES)

static void fail_job(const Assignment *a, const char *reason)
{
    int changed = 0;
    EventList events = {0};
    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(a->job_id);
    if (job != NULL && job->state == JOB_RUNNING && job->worker_id == a->worker_id &&
        job->attempts == a->attempt) {
        snprintf(job->reason, sizeof job->reason, "%s", reason);
        state_release_job(job);
        job_set_state(job, JOB_FAILED);
        state_wake();
        events_add(&events, job->owner, job->id, "[Event] Job %u FAILED. Reason: %s.",
                   (unsigned)job->id, reason);
        changed = 1;
    }
    pthread_mutex_unlock(&g_state.lock);

    if (changed)
        log_line("SCHEDULER", 0, "Job %u RUNNING -> FAILED (%s)", (unsigned)a->job_id, reason);
    events_send(&events);
}

static int still_assigned(const Assignment *a)
{
    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(a->job_id);
    int assigned = job != NULL && job->state == JOB_RUNNING && job->worker_id == a->worker_id &&
                   job->attempts == a->attempt;
    pthread_mutex_unlock(&g_state.lock);
    return assigned;
}

typedef struct {
    uint8_t *data;
    uint32_t length;
    uint32_t number;
} CheckpointCopy;

static int claim_assignment(const Assignment *a, const char *hash, uint64_t file_size,
                            CheckpointCopy *checkpoint)
{
    checkpoint->data = NULL;
    checkpoint->length = 0;
    checkpoint->number = 0;
    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(a->job_id);
    int assigned = job != NULL && job->state == JOB_RUNNING && job->worker_id == a->worker_id &&
                   job->attempts == a->attempt;
    if (assigned) {
        snprintf(job->hash, sizeof job->hash, "%s", hash);
        job->sent_size = file_size;
        checkpoint->number = job->checkpoint_number;
        if (job->checkpoint_len > 0) {
            checkpoint->data = malloc(job->checkpoint_len);
            if (checkpoint->data != NULL) {
                memcpy(checkpoint->data, job->checkpoint, job->checkpoint_len);
                checkpoint->length = job->checkpoint_len;
            }
        }
    }
    pthread_mutex_unlock(&g_state.lock);
    return assigned;
}

static void remember_program(const Assignment *a, const char *hash)
{
    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_find_worker(a->worker_id);
    if (worker != NULL && worker->state != WORKER_DEAD)
        worker_add_program(worker, hash);
    pthread_mutex_unlock(&g_state.lock);
}

static int send_assign(const Assignment *a, uint64_t file_size, const char *hash, int cached,
                       const CheckpointCopy *checkpoint)
{
    size_t capacity = ASSIGN_PAYLOAD_MAX + (a->extended ? ASSIGN_EXTRA_MAX : 0u);
    uint8_t *payload = malloc(capacity);
    if (payload == NULL) {
        errno = ENOMEM;
        return -1;
    }
    Writer writer;
    writer_init(&writer, payload, capacity);
    put_job_spec(&writer, &a->spec);
    put_u32(&writer, (uint32_t)a->kind);
    put_u64(&writer, file_size);
    if (a->extended) {
        put_string(&writer, hash);
        put_u32(&writer, cached ? 1u : 0u);
        put_blob(&writer, checkpoint->data, checkpoint->length);
    }
    if (writer.error != 0) {
        free(payload);
        errno = writer.error;
        return -1;
    }

    Message message = {0};
    message.type = MSG_JOB_ASSIGN;
    message.request_id = a->attempt;
    message.job_id = a->job_id;
    message.payload = payload;
    message.payload_length = (uint32_t)writer.position;
    int result = send_message(a->conn->fd, &message, &a->conn->send_lock);
    free(payload);
    return result;
}

static ssize_t read_full(int fd, uint8_t *buffer, size_t length)
{
    size_t total = 0;
    while (total < length) {
        ssize_t n = read(fd, buffer + total, length - total);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            break;
        total += (size_t)n;
    }
    return (ssize_t)total;
}

static int send_file(const Assignment *a, int fd, uint64_t file_size)
{
    uint8_t *data = malloc(TRANSFER_CHUNK_BYTES);
    uint8_t *payload = malloc(TRANSFER_CHUNK_BYTES + 4u);
    if (data == NULL || payload == NULL) {
        free(data);
        free(payload);
        errno = ENOMEM;
        return -1;
    }

    Message message = {0};
    message.request_id = a->attempt;
    message.job_id = a->job_id;
    int result = 0;
    uint64_t sent = 0;

    while (sent < file_size) {
        uint64_t left = file_size - sent;
        size_t want = left < TRANSFER_CHUNK_BYTES ? (size_t)left : TRANSFER_CHUNK_BYTES;
        ssize_t got = read_full(fd, data, want);
        if (got != (ssize_t)want) {
            result = -2;
            break;
        }

        Writer writer;
        writer_init(&writer, payload, TRANSFER_CHUNK_BYTES + 4u);
        put_blob(&writer, data, (uint32_t)want);
        message.type = MSG_FILE_CHUNK;
        message.payload = payload;
        message.payload_length = (uint32_t)writer.position;
        if (send_message(a->conn->fd, &message, &a->conn->send_lock) < 0) {
            result = -1;
            break;
        }
        sent += want;
    }

    if (result == 0) {
        message.type = MSG_FILE_END;
        message.payload = NULL;
        message.payload_length = 0;
        if (send_message(a->conn->fd, &message, &a->conn->send_lock) < 0)
            result = -1;
    }

    free(data);
    free(payload);
    return result;
}

static void send_kills(const Assignment *a)
{
    if (a->victim_count == 0)
        return;
    pthread_mutex_lock(&a->conn->transfer_lock);
    for (uint32_t v = 0; v < a->victim_count; v++) {
        Message kill = {0};
        kill.type = MSG_KILL_JOB;
        kill.request_id = a->victim_attempts[v];
        kill.job_id = a->victims[v];
        if (send_message(a->conn->fd, &kill, &a->conn->send_lock) < 0) {
            log_line("SCHEDULER", 0, "Could not send kill for preempted Job %u to Worker %u",
                     (unsigned)a->victims[v], (unsigned)a->worker_id);
            break;
        }
        log_line("SCHEDULER", 0, "Job %u: kill sent to Worker %u (preempted by Job %u)",
                 (unsigned)a->victims[v], (unsigned)a->worker_id, (unsigned)a->job_id);
    }
    pthread_mutex_unlock(&a->conn->transfer_lock);
}

static int open_program(const Assignment *a, uint64_t *file_size)
{
    struct stat info;
    int fd = open(a->spec.executable, O_RDONLY);
    if (fd < 0 || fstat(fd, &info) < 0 || !S_ISREG(info.st_mode)) {
        char reason[JOB_REASON_MAX];
        snprintf(reason, sizeof reason, "cannot read %.200s: %s", a->spec.executable,
                 fd < 0 ? strerror(errno) : "not a regular file");
        if (fd >= 0)
            close(fd);
        fail_job(a, reason);
        return -1;
    }
    *file_size = (uint64_t)info.st_size;
    return fd;
}

static void report_send_failure(const Assignment *a, int result)
{
    if (result == -2) {
        char reason[JOB_REASON_MAX];
        snprintf(reason, sizeof reason, "%.200s changed while being sent", a->spec.executable);
        log_line("SCHEDULER", 0, "Job %u: %s; closing connection to Worker %u",
                 (unsigned)a->job_id, reason, (unsigned)a->worker_id);
        fail_job(a, reason);
        shutdown(a->conn->fd, SHUT_RDWR);
    } else {
        log_line("SCHEDULER", 0, "Job %u: could not send to Worker %u: %s",
                 (unsigned)a->job_id, (unsigned)a->worker_id, strerror(errno));
    }
}

static void resend(const Assignment *a)
{
    uint64_t file_size = 0;
    int fd = open_program(a, &file_size);
    if (fd < 0)
        return;
    char hash[CACHE_HASH_HEX + 1];
    if (file_size != a->resend_size || sha1_file(fd, hash) < 0 || strcmp(hash, a->hash) != 0) {
        close(fd);
        char reason[JOB_REASON_MAX];
        snprintf(reason, sizeof reason, "%.200s changed before it could be sent again",
                 a->spec.executable);
        log_line("SCHEDULER", 0, "Job %u: %s", (unsigned)a->job_id, reason);
        fail_job(a, reason);
        return;
    }

    pthread_mutex_lock(&a->conn->transfer_lock);
    int result = still_assigned(a) ? send_file(a, fd, file_size) : 1;
    pthread_mutex_unlock(&a->conn->transfer_lock);
    close(fd);

    if (result == 0) {
        remember_program(a, hash);
        log_line("SCHEDULER", 0, "Job %u: sent %s (%llu bytes, sha1 %.4s...) -> Worker %u "
                 "(cache miss, not counted as an attempt)",
                 (unsigned)a->job_id, a->spec.executable, (unsigned long long)file_size, hash,
                 (unsigned)a->worker_id);
    } else if (result < 0) {
        report_send_failure(a, result);
    }
}

static void dispatch(const Assignment *a)
{
    const char *path = a->spec.executable;
    int fd = -1;
    uint64_t file_size = 0;
    char hash[CACHE_HASH_HEX + 1] = "";
    int cached = 0;

    send_kills(a);

    if (a->kind == EXEC_TRANSFER) {
        fd = open_program(a, &file_size);
        if (fd < 0)
            return;
        if (sha1_file(fd, hash) < 0)
            hash[0] = '\0';
        cached = a->cached && hash[0] != '\0' && strcmp(hash, a->hash) == 0;
        if (a->hash[0] != '\0' && strcmp(hash, a->hash) != 0)
            log_line("SCHEDULER", 0, "Job %u: %s changed since submit (sha1 %.4s... -> %.4s...)",
                     (unsigned)a->job_id, path, a->hash, hash);
    }

    CheckpointCopy checkpoint;
    pthread_mutex_lock(&a->conn->transfer_lock);
    if (!claim_assignment(a, hash, file_size, &checkpoint)) {
        pthread_mutex_unlock(&a->conn->transfer_lock);
        if (fd >= 0)
            close(fd);
        log_line("SCHEDULER", 0, "Job %u: no longer assigned to Worker %u, not sending it",
                 (unsigned)a->job_id, (unsigned)a->worker_id);
        return;
    }
    int result = send_assign(a, file_size, hash, cached, &checkpoint);
    if (result == 0 && a->kind == EXEC_TRANSFER && !cached)
        result = send_file(a, fd, file_size);
    pthread_mutex_unlock(&a->conn->transfer_lock);
    if (fd >= 0)
        close(fd);
    free(checkpoint.data);

    if (result != 0) {
        report_send_failure(a, result);
        return;
    }
    if (a->kind == EXEC_PATH)
        log_line("SCHEDULER", 0, "Job %u: %s runs by PATH lookup, nothing sent -> Worker %u",
                 (unsigned)a->job_id, path, (unsigned)a->worker_id);
    else if (cached)
        log_line("SCHEDULER", 0, "Job %u: %s already cached (sha1 %.4s...) on Worker %u, not sending",
                 (unsigned)a->job_id, path, hash, (unsigned)a->worker_id);
    else
        log_line("SCHEDULER", 0, "Job %u: sent %s (%llu bytes, sha1 %.4s...) -> Worker %u",
                 (unsigned)a->job_id, path, (unsigned long long)file_size,
                 hash[0] != '\0' ? hash : "none", (unsigned)a->worker_id);
    if (a->kind == EXEC_TRANSFER && !cached && a->extended && hash[0] != '\0')
        remember_program(a, hash);

    if (checkpoint.number > 0 && a->extended && checkpoint.length > 0)
        log_line("SCHEDULER", 0, "Job %u: resuming from checkpoint #%u (%u bytes) on Worker %u",
                 (unsigned)a->job_id, (unsigned)checkpoint.number, (unsigned)checkpoint.length,
                 (unsigned)a->worker_id);
    else if (checkpoint.number > 0)
        log_line("SCHEDULER", 0, "Job %u: Worker %u cannot take checkpoints; checkpoint #%u not sent, "
                 "job restarts from scratch",
                 (unsigned)a->job_id, (unsigned)a->worker_id, (unsigned)checkpoint.number);
}

int dispatch_confirm_drain(Connection *conn)
{
    pthread_mutex_lock(&g_state.lock);
    uint32_t request_id = 0;
    if (conn->pending_assignments == 0) {
        request_id = conn->drain_request_id;
        conn->drain_request_id = 0;
    }
    pthread_mutex_unlock(&g_state.lock);
    if (request_id == 0)
        return 0;
    Message reply = {0};
    reply.type = MSG_DRAIN;
    reply.request_id = request_id;
    int status = conn_send_ordered(conn, &reply);
    if (status < 0)
        shutdown(conn->fd, SHUT_RDWR);
    return status;
}

void dispatch_finish(const Assignment *assignment)
{
    if (!assignment->resend) {
        pthread_mutex_lock(&g_state.lock);
        if (assignment->conn->pending_assignments > 0)
            assignment->conn->pending_assignments--;
        pthread_mutex_unlock(&g_state.lock);
        dispatch_confirm_drain(assignment->conn);
    }
    conn_unref(assignment->conn);
}

static void *dispatch_thread(void *arg)
{
    Assignment *a = arg;
    if (a->resend)
        resend(a);
    else
        dispatch(a);
    dispatch_finish(a);
    free(a);
    return NULL;
}

void dispatch_start(const Assignment *assignment)
{
    Assignment *copy = malloc(sizeof *copy);
    if (copy != NULL) {
        *copy = *assignment;
        pthread_t thread;
        if (pthread_create(&thread, NULL, dispatch_thread, copy) == 0) {
            pthread_detach(thread);
            return;
        }
        free(copy);
    }
    if (assignment->resend)
        resend(assignment);
    else
        dispatch(assignment);
    dispatch_finish(assignment);
}
