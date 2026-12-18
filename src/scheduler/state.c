#include "state.h"

#include "log.h"
#include "protocol.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

SchedulerState g_state;

void state_init(SchedulingAlgorithm algorithm)
{
    memset(&g_state, 0, sizeof g_state);
    pthread_mutex_init(&g_state.lock, NULL);
    pthread_cond_init(&g_state.wake, NULL);
    g_state.algorithm = algorithm;
    g_state.next_worker_id = FIRST_WORKER_ID;
    g_state.next_job_id = FIRST_JOB_ID;
}

int64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

void state_wake(void)
{
    g_state.pass_requested = 1;
    pthread_cond_signal(&g_state.wake);
}

static int reserve_slot(void ***items, size_t count, size_t *capacity)
{
    if (count < *capacity)
        return 0;
    size_t new_capacity = *capacity == 0 ? 16 : *capacity * 2;
    void **grown = realloc(*items, new_capacity * sizeof *grown);
    if (grown == NULL)
        return -1;
    *items = grown;
    *capacity = new_capacity;
    return 0;
}

Worker *state_add_worker(uint32_t id, Connection *conn, const Resources *total)
{
    if (reserve_slot((void ***)&g_state.workers, g_state.worker_count,
                     &g_state.worker_capacity) < 0)
        return NULL;
    Worker *worker = calloc(1, sizeof *worker);
    if (worker == NULL)
        return NULL;

    worker->id = id;
    worker->state = WORKER_ALIVE;
    worker->conn = conn;
    conn_ref(conn);
    worker->total = *total;
    worker->free = *total;
    worker->last_heartbeat_ms = now_ms();
    g_state.workers[g_state.worker_count++] = worker;
    return worker;
}

Worker *state_find_worker(uint32_t id)
{
    for (size_t i = 0; i < g_state.worker_count; i++)
        if (g_state.workers[i]->id == id)
            return g_state.workers[i];
    return NULL;
}

Job *state_add_job(const JobSpec *spec, ExecutableKind kind, const char *owner)
{
    if (reserve_slot((void ***)&g_state.jobs, g_state.job_count, &g_state.job_capacity) < 0)
        return NULL;
    Job *job = calloc(1, sizeof *job);
    if (job == NULL)
        return NULL;

    job->id = g_state.next_job_id++;
    job->state = JOB_QUEUED;
    job->spec = *spec;
    job->kind = kind;
    strncpy(job->owner, owner, USERNAME_MAX);
    job->submitted_ms = now_ms();
    job->queued_ms = job->submitted_ms;
    g_state.jobs[g_state.job_count++] = job;
    g_state.queued_count++;
    return job;
}

Job *state_find_job(uint32_t id)
{
    if (id < FIRST_JOB_ID || id - FIRST_JOB_ID >= g_state.job_count)
        return NULL;
    return g_state.jobs[id - FIRST_JOB_ID];
}

static void end_follows(Job *job)
{
    uint8_t payload[4];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, (uint32_t)job->state);
    while (job->followers != NULL) {
        Follower *follower = job->followers;
        job->followers = follower->next;
        conn_queue_message(follower->conn, MSG_LOGS_END, follower->request_id, job->id, payload,
                           (uint32_t)writer.position);
        conn_unref(follower->conn);
        free(follower);
    }
}

static _Thread_local EventList deferred_events;

EventList *state_deferred_events(void)
{
    return &deferred_events;
}

static _Thread_local char **deferred_logs;
static _Thread_local size_t deferred_log_count, deferred_log_capacity;

static void defer_log(const char *format, ...) __attribute__((format(printf, 1, 2)));

static void defer_log(const char *format, ...)
{
    char text[256];
    va_list args;
    va_start(args, format);
    vsnprintf(text, sizeof text, format, args);
    va_end(args);
    if (deferred_log_count == deferred_log_capacity) {
        size_t capacity = deferred_log_capacity == 0 ? 8 : deferred_log_capacity * 2;
        char **grown = realloc(deferred_logs, capacity * sizeof *grown);
        if (grown == NULL) {
            log_line("SCHEDULER", 0, "%s", text);
            return;
        }
        deferred_logs = grown;
        deferred_log_capacity = capacity;
    }
    char *copy = strdup(text);
    if (copy == NULL) {
        log_line("SCHEDULER", 0, "%s", text);
        return;
    }
    deferred_logs[deferred_log_count++] = copy;
}

void state_flush_logs(void)
{
    for (size_t i = 0; i < deferred_log_count; i++) {
        log_line("SCHEDULER", 0, "%s", deferred_logs[i]);
        free(deferred_logs[i]);
    }
    free(deferred_logs);
    deferred_logs = NULL;
    deferred_log_count = deferred_log_capacity = 0;
}

static void resolve_dependents(const Job *finished);

void job_set_state(Job *job, JobState state)
{
    if (job->state == JOB_QUEUED && state != JOB_QUEUED)
        g_state.queued_count--;
    else if (job->state != JOB_QUEUED && state == JOB_QUEUED)
        g_state.queued_count++;
    job->state = state;
    if (job_is_finished(job)) {
        end_follows(job);
        resolve_dependents(job);
    }
}

void state_notify_owner(const char *owner, uint32_t job_id, const char *format, ...)
{
    char text[EVENT_TEXT_MAX];
    va_list args;
    va_start(args, format);
    vsnprintf(text, sizeof text, format, args);
    va_end(args);
    for (size_t s = 0; s < g_state.session_count; s++)
        if (strcmp(g_state.sessions[s]->username, owner) == 0)
            conn_queue_event(g_state.sessions[s]->conn, job_id, text);
}

uint32_t job_counted_attempts(const Job *job)
{
    return job->attempts - job->preemptions - job->migrations;
}

int worker_has_program(const Worker *worker, const char *hash)
{
    if (hash == NULL || hash[0] == '\0')
        return 0;
    for (size_t i = 0; i < worker->cached_count; i++)
        if (strcmp(worker->cached[i], hash) == 0)
            return 1;
    return 0;
}

void worker_add_program(Worker *worker, const char *hash)
{
    if (hash[0] == '\0' || worker_has_program(worker, hash) ||
        worker->cached_count == CACHE_HASHES_MAX)
        return;
    if (worker->cached_count == worker->cached_capacity) {
        size_t capacity = worker->cached_capacity == 0 ? 16 : worker->cached_capacity * 2;
        char (*grown)[CACHE_HASH_HEX + 1] = realloc(worker->cached, capacity * sizeof *grown);
        if (grown == NULL)
            return;
        worker->cached = grown;
        worker->cached_capacity = capacity;
    }
    snprintf(worker->cached[worker->cached_count++], CACHE_HASH_HEX + 1, "%s", hash);
}

void worker_remove_program(Worker *worker, const char *hash)
{
    for (size_t i = 0; i < worker->cached_count; i++)
        if (strcmp(worker->cached[i], hash) == 0) {
            worker->cached_count--;
            if (i != worker->cached_count)
                memcpy(worker->cached[i], worker->cached[worker->cached_count], CACHE_HASH_HEX + 1);
            return;
        }
}

void worker_clear_programs(Worker *worker)
{
    worker->cached_count = 0;
}

int state_group_exists(uint32_t group)
{
    for (size_t i = 0; i < g_state.job_count; i++)
        if (g_state.jobs[i]->group == group)
            return 1;
    return 0;
}

static int depends_on(const Job *job, uint32_t id)
{
    for (uint32_t d = 0; d < job->dep_count; d++)
        if (job->deps[d] == id)
            return 1;
    return 0;
}

static int all_deps_completed(const Job *job)
{
    for (uint32_t d = 0; d < job->dep_count; d++) {
        Job *dep = state_find_job(job->deps[d]);
        if (dep == NULL || dep->state != JOB_COMPLETED)
            return 0;
    }
    return 1;
}

static void resolve_dependents(const Job *finished)
{
    for (size_t i = 0; i < g_state.job_count; i++) {
        Job *waiting = g_state.jobs[i];
        if (waiting->state != JOB_WAITING || !depends_on(waiting, finished->id))
            continue;
        if (finished->state == JOB_COMPLETED) {
            if (!all_deps_completed(waiting))
                continue;
            waiting->queued_ms = now_ms();
            job_set_state(waiting, JOB_QUEUED);
            defer_log("Job %u WAITING -> QUEUED (dependencies satisfied)", (unsigned)waiting->id);
            events_add(&deferred_events, waiting->owner, waiting->id,
                       "[Event] Job %u moved from WAITING to QUEUED (dependency satisfied).",
                       (unsigned)waiting->id);
            state_wake();
        } else {
            snprintf(waiting->reason, sizeof waiting->reason, "Dependency Job %u ended %s",
                     (unsigned)finished->id, job_state_name(finished->state));
            defer_log("Job %u WAITING -> CANCELLED (dependency Job %u %s)", (unsigned)waiting->id,
                      (unsigned)finished->id, job_state_name(finished->state));
            events_add(&deferred_events, waiting->owner, waiting->id,
                       "[Event] Job %u WAITING -> CANCELLED (dependency Job %u %s).",
                       (unsigned)waiting->id, (unsigned)finished->id,
                       job_state_name(finished->state));
            job_set_state(waiting, JOB_CANCELLED);
        }
    }
}

const char *job_state_name(JobState state)
{
    switch (state) {
    case JOB_QUEUED: return "QUEUED";
    case JOB_RUNNING: return "RUNNING";
    case JOB_COMPLETED: return "COMPLETED";
    case JOB_FAILED: return "FAILED";
    case JOB_CANCELLED: return "CANCELLED";
    case JOB_WAITING: return "WAITING";
    case JOB_LOST: return "LOST";
    case JOB_FAILED_PERMANENT: return "FAILED_PERMANENT";
    }
    return "UNKNOWN";
}

int job_is_finished(const Job *job)
{
    return job->state == JOB_COMPLETED || job->state == JOB_FAILED ||
           job->state == JOB_CANCELLED || job->state == JOB_FAILED_PERMANENT;
}

int job_add_follower(Job *job, Connection *conn, uint32_t request_id)
{
    Follower *follower = malloc(sizeof *follower);
    if (follower == NULL)
        return -1;
    conn_ref(conn);
    follower->conn = conn;
    follower->request_id = request_id;
    follower->next = job->followers;
    job->followers = follower;
    return 0;
}

int job_remove_follower(Job *job, Connection *conn)
{
    int removed = 0;
    for (Follower **link = &job->followers; *link != NULL;) {
        Follower *follower = *link;
        if (follower->conn == conn) {
            *link = follower->next;
            conn_unref(follower->conn);
            free(follower);
            removed = 1;
        } else {
            link = &follower->next;
        }
    }
    return removed;
}

void job_send_to_followers(Job *job, const uint8_t *data, size_t length)
{
    if (job->followers == NULL || length == 0 || length > MAX_PAYLOAD_BYTES - 4u)
        return;
    uint8_t *payload = malloc(4u + length);
    if (payload == NULL)
        return;
    Writer writer;
    writer_init(&writer, payload, 4u + length);
    put_blob(&writer, data, (uint32_t)length);
    for (Follower *follower = job->followers; follower != NULL; follower = follower->next)
        conn_queue_message(follower->conn, MSG_LOGS_DATA, follower->request_id, job->id, payload,
                           (uint32_t)writer.position);
    free(payload);
}

void state_remove_follows(Connection *conn)
{
    for (size_t i = 0; i < g_state.job_count; i++)
        job_remove_follower(g_state.jobs[i], conn);
}

void state_release_job(Job *job)
{
    Worker *worker = state_find_worker(job->worker_id);
    if (worker == NULL)
        return;
    worker->free.cores += job->spec.resources.cores;
    worker->free.ram_mb += job->spec.resources.ram_mb;
    worker->free.gpus += job->spec.resources.gpus;
    if (worker->running_jobs > 0)
        worker->running_jobs--;
}

size_t state_rescue_worker_jobs(uint32_t worker_id, EventList *events, RescuedJob **rescued)
{
    *rescued = NULL;
    size_t count = 0, capacity = 0;
    for (size_t i = 0; i < g_state.job_count; i++) {
        Job *job = g_state.jobs[i];
        if (job->state != JOB_RUNNING || job->worker_id != worker_id)
            continue;

        state_release_job(job);
        job_set_state(job, JOB_LOST);
        int permanent = job_counted_attempts(job) >= RETRY_LIMIT;
        if (permanent) {
            snprintf(job->reason, sizeof job->reason,
                     "Worker lost on all %u attempts", (unsigned)RETRY_LIMIT);
            job_set_state(job, JOB_FAILED_PERMANENT);
            events_add(events, job->owner, job->id, "[Event] Job %u FAILED_PERMANENT. Reason: %s.",
                       (unsigned)job->id, job->reason);
        } else {
            job->worker_id = 0;
            job->queued_ms = now_ms();
            job_set_state(job, JOB_QUEUED);
            events_add(events, job->owner, job->id,
                       "[Event] Job %u (attempt %u) moved back to QUEUED.",
                       (unsigned)job->id, (unsigned)job_counted_attempts(job));
        }

        if (count == capacity) {
            size_t grown_capacity = capacity == 0 ? 8 : capacity * 2;
            RescuedJob *grown = realloc(*rescued, grown_capacity * sizeof *grown);
            if (grown == NULL)
                continue;
            *rescued = grown;
            capacity = grown_capacity;
        }
        (*rescued)[count++] = (RescuedJob){job->id, job_counted_attempts(job), permanent};
    }
    if (count > 0)
        state_wake();
    return count;
}

void state_warn_job_owners(uint32_t worker_id, EventList *events, const char *text)
{
    size_t first = events->count;
    for (size_t i = 0; i < g_state.job_count; i++) {
        Job *job = g_state.jobs[i];
        if (job->state != JOB_RUNNING || job->worker_id != worker_id)
            continue;
        int warned = 0;
        for (size_t e = first; e < events->count; e++)
            if (strcmp(events->items[e].user, job->owner) == 0)
                warned = 1;
        if (!warned)
            events_add(events, job->owner, 0, "%s", text);
    }
}

void state_mark_worker_dead(Worker *worker, EventList *events, WorkerDeath *death)
{
    char text[EVENT_TEXT_MAX];
    death->worker_id = worker->id;
    death->running = worker->running_jobs;
    death->dropped = worker->conn;
    worker->conn = NULL;
    worker->state = WORKER_DEAD;
    worker_clear_programs(worker);
    snprintf(text, sizeof text, "[Event] WARNING: Worker %u DEAD.", (unsigned)worker->id);
    state_warn_job_owners(worker->id, events, text);
    death->rescued_count = state_rescue_worker_jobs(worker->id, events, &death->rescued);
}

void job_append_output(Job *job, const uint8_t *data, size_t length)
{
    const size_t cap = LOG_TAIL_BYTES;
    if (length == 0)
        return;
    if (job->out == NULL) {
        job->out = malloc(cap);
        if (job->out == NULL)
            return;
    }
    if (length >= cap) {
        memcpy(job->out, data + (length - cap), cap);
        job->out_start = 0;
        job->out_len = cap;
        return;
    }

    size_t end = (job->out_start + job->out_len) % cap;
    size_t first = length < cap - end ? length : cap - end;
    memcpy(job->out + end, data, first);
    memcpy(job->out, data + first, length - first);

    if (job->out_len + length > cap) {
        job->out_start = (job->out_start + (job->out_len + length - cap)) % cap;
        job->out_len = cap;
    } else {
        job->out_len += length;
    }
}

size_t job_copy_output(const Job *job, uint8_t *out)
{
    const size_t cap = LOG_TAIL_BYTES;
    if (job->out == NULL || job->out_len == 0)
        return 0;
    size_t first = job->out_len < cap - job->out_start ? job->out_len : cap - job->out_start;
    memcpy(out, job->out + job->out_start, first);
    memcpy(out + first, job->out, job->out_len - first);
    return job->out_len;
}

Session *state_add_session(Connection *conn, const char *username)
{
    if (reserve_slot((void ***)&g_state.sessions, g_state.session_count,
                     &g_state.session_capacity) < 0)
        return NULL;
    Session *session = calloc(1, sizeof *session);
    if (session == NULL)
        return NULL;

    session->conn = conn;
    conn_ref(conn);
    strncpy(session->username, username, USERNAME_MAX);
    g_state.sessions[g_state.session_count++] = session;
    return session;
}

Connection *state_remove_session(Connection *conn)
{
    for (size_t i = 0; i < g_state.session_count; i++) {
        Session *session = g_state.sessions[i];
        if (session->conn != conn)
            continue;
        g_state.sessions[i] = g_state.sessions[--g_state.session_count];
        free(session);
        return conn;
    }
    return NULL;
}
