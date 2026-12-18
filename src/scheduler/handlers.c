#include "handlers.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#include "cron.h"
#include "dispatch.h"
#include "events.h"
#include "log.h"
#include "net.h"
#include "sha1.h"
#include "state.h"

#define ERROR_PAYLOAD_MAX 512u
#define CLIENT_SEND_TIMEOUT_SEC 5
#define LOGIN_NAME_READ_MAX 256u

static int send_reply(Connection *conn, const Message *request, uint32_t type,
                      uint32_t job_id, const void *payload, size_t length)
{
    Message reply = {0};
    reply.type = type;
    reply.request_id = request->request_id;
    reply.job_id = job_id;
    reply.payload = (uint8_t *)payload;
    reply.payload_length = (uint32_t)length;
    return send_message(conn->fd, &reply, &conn->send_lock);
}

static void send_error(Connection *conn, const Message *request, ErrorCode code,
                       const char *text)
{
    uint8_t payload[ERROR_PAYLOAD_MAX];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, (uint32_t)code);
    put_string(&writer, text);
    if (writer.error == 0)
        send_reply(conn, request, MSG_ERROR, request->job_id, payload, writer.position);
}

typedef char ProgramHash[CACHE_HASH_HEX + 1];

static int read_program_list(Reader *reader, ProgramHash **hashes, uint32_t *count)
{
    *hashes = NULL;
    *count = get_u32(reader);
    if (reader->error != 0 || *count > CACHE_HASHES_MAX ||
        (uint64_t)*count * (4u + CACHE_HASH_HEX) > reader->length - reader->position)
        return -1;
    if (*count == 0)
        return 0;
    *hashes = malloc(*count * sizeof **hashes);
    if (*hashes == NULL)
        return -1;
    for (uint32_t i = 0; i < *count; i++) {
        char text[CACHE_HASH_HEX + 8];
        if (get_string(reader, text, sizeof text) < 0 || !sha1_valid_hex(text)) {
            free(*hashes);
            *hashes = NULL;
            return -1;
        }
        memcpy((*hashes)[i], text, CACHE_HASH_HEX + 1);
    }
    return 0;
}

static int handle_register(Connection *conn, const Message *message)
{
    Resources total;
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_resources(&reader, &total);
    int extended = reader.error == 0 && reader.position < reader.length;
    ProgramHash *hashes = NULL;
    uint32_t hash_count = 0;
    if (extended && read_program_list(&reader, &hashes, &hash_count) < 0)
        reader.error = EPROTO;
    if (!reader_finished(&reader)) {
        free(hashes);
        log_line("SCHEDULER", 0, "Malformed registration from %s", conn->peer);
        send_error(conn, message, ERROR_PROTOCOL, "malformed REGISTER payload");
        return -1;
    }
    if (total.cores == 0 || total.ram_mb == 0) {
        free(hashes);
        log_line("SCHEDULER", 0, "Rejected worker at %s: needs at least 1 core and 1 MiB RAM",
                 conn->peer);
        send_error(conn, message, ERROR_BAD_REQUEST, "cores and RAM must be positive");
        return -1;
    }

    pthread_mutex_lock(&g_state.lock);
    uint32_t worker_id = g_state.next_worker_id++;
    pthread_mutex_unlock(&g_state.lock);

    uint8_t payload[4];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, worker_id);
    if (send_reply(conn, message, MSG_REGISTER_OK, 0, payload, writer.position) < 0) {
        free(hashes);
        log_line("SCHEDULER", 0, "Cannot confirm registration to %s", conn->peer);
        return -1;
    }

    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_add_worker(worker_id, conn, &total);
    if (worker != NULL) {
        worker->extended = extended;
        for (uint32_t i = 0; i < hash_count; i++)
            worker_add_program(worker, hashes[i]);
        state_wake();
    }
    pthread_mutex_unlock(&g_state.lock);
    free(hashes);
    if (worker == NULL) {
        log_line("SCHEDULER", 0, "Out of memory registering worker from %s", conn->peer);
        return -1;
    }

    conn->role = CONN_WORKER;
    conn->worker_id = worker_id;
    log_line("SCHEDULER", 0, "Worker %u connected. Cores: %u, RAM: %uMB, GPU: %u",
             (unsigned)worker_id, (unsigned)total.cores, (unsigned)total.ram_mb,
             (unsigned)total.gpus);
    if (extended)
        log_line("SCHEDULER", 0, "Worker %u has %u programs cached", (unsigned)worker_id,
                 (unsigned)hash_count);
    return 0;
}

static Job *reported_job(Connection *conn, const Message *message)
{
    Job *job = state_find_job(message->job_id);
    if (job == NULL || job->state != JOB_RUNNING || job->worker_id != conn->worker_id)
        return NULL;
    if (message->request_id != job->attempts)
        return NULL;
    return job;
}

static Job *migrating_job(Connection *conn, const Message *message)
{
    Job *job = state_find_job(message->job_id);
    if (job == NULL || job->migrate_from == 0 || job->migrate_from != conn->worker_id ||
        job->migrate_attempt != message->request_id)
        return NULL;
    return job;
}

static void ignore_report(Connection *conn, const Message *message, const char *what)
{
    log_line("SCHEDULER", 0, "Ignoring %s from Worker %u for Job %u attempt %u (not running there)",
             what, (unsigned)conn->worker_id, (unsigned)message->job_id,
             (unsigned)message->request_id);
}

static int handle_job_started(Connection *conn, const Message *message)
{
    pthread_mutex_lock(&g_state.lock);
    int known = reported_job(conn, message) != NULL;
    pthread_mutex_unlock(&g_state.lock);

    if (known)
        log_line("SCHEDULER", 0, "Job %u started on Worker %u", (unsigned)message->job_id,
                 (unsigned)conn->worker_id);
    else
        ignore_report(conn, message, "JOB_STARTED");
    return 0;
}

static int handle_output(Connection *conn, const Message *message)
{
    const uint8_t *data;
    uint32_t length;
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_blob(&reader, &data, &length);
    if (!reader_finished(&reader)) {
        log_line("SCHEDULER", 0, "Malformed OUTPUT from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }

    pthread_mutex_lock(&g_state.lock);
    Job *job = reported_job(conn, message);
    if (job == NULL) {
        job = migrating_job(conn, message);
        if (job != NULL && job_is_finished(job))
            job = NULL;
    }
    if (job != NULL) {
        job_append_output(job, data, length);
        job_send_to_followers(job, data, length);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL)
        ignore_report(conn, message, "OUTPUT");
    return 0;
}

static int end_migration(Connection *conn, const Message *message)
{
    pthread_mutex_lock(&g_state.lock);
    Job *job = migrating_job(conn, message);
    if (job != NULL) {
        job->migrate_from = 0;
        state_wake();
    }
    pthread_mutex_unlock(&g_state.lock);
    if (job != NULL)
        log_line("SCHEDULER", 0, "Job %u: old run on Worker %u has stopped (migration)",
                 (unsigned)message->job_id, (unsigned)conn->worker_id);
    return job != NULL;
}

static JobState describe_result(uint32_t kind, uint32_t code, const char *worker_reason,
                                const Job *job, char *reason, size_t size)
{
    int has_text = worker_reason[0] != '\0';
    switch (kind) {
    case RESULT_EXITED:
        if (code == 0) {
            reason[0] = '\0';
            return JOB_COMPLETED;
        }
        if (has_text)
            snprintf(reason, size, "%s", worker_reason);
        else
            snprintf(reason, size, "Exited with code %u", (unsigned)code);
        return JOB_FAILED;
    case RESULT_SIGNALED:
        if (has_text)
            snprintf(reason, size, "%s", worker_reason);
        else
            snprintf(reason, size, "Terminated by signal %u", (unsigned)code);
        return JOB_FAILED;
    case RESULT_TIMEOUT:
        snprintf(reason, size, "Wall-clock timeout exceeded (%us limit)",
                 (unsigned)(code != 0 ? code : job->spec.time_limit_sec));
        return JOB_FAILED;
    case RESULT_SETUP_FAILED:
        if (has_text)
            snprintf(reason, size, "Could not start: %.200s", worker_reason);
        else
            snprintf(reason, size, "Could not start (worker error %u)", (unsigned)code);
        return JOB_FAILED;
    default:
        snprintf(reason, size, "Unknown result kind %u from worker", (unsigned)kind);
        return JOB_FAILED;
    }
}

static int handle_job_result(Connection *conn, const Message *message)
{
    char worker_reason[JOB_REASON_MAX];
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    uint32_t kind = get_u32(&reader);
    uint32_t code = get_u32(&reader);
    get_string(&reader, worker_reason, sizeof worker_reason);
    if (!reader_finished(&reader)) {
        log_line("SCHEDULER", 0, "Malformed JOB_RESULT from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }

    char reason[JOB_REASON_MAX];
    JobState final_state = JOB_FAILED;
    EventList events = {0};
    pthread_mutex_lock(&g_state.lock);
    Job *job = reported_job(conn, message);
    if (job != NULL) {
        final_state = describe_result(kind, code, worker_reason, job, reason, sizeof reason);
        snprintf(job->reason, sizeof job->reason, "%s", reason);
        state_release_job(job);
        job_set_state(job, final_state);
        state_wake();
        if (final_state == JOB_COMPLETED)
            events_add(&events, job->owner, job->id, "[Event] Job %u COMPLETED successfully.",
                       (unsigned)job->id);
        else
            events_add(&events, job->owner, job->id, "[Event] Job %u FAILED. Reason: %s.",
                       (unsigned)job->id, reason);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL && end_migration(conn, message))
        return 0;
    if (job == NULL)
        ignore_report(conn, message, "JOB_RESULT");
    else if (final_state == JOB_COMPLETED)
        log_line("SCHEDULER", 0, "Job %u RUNNING -> COMPLETED", (unsigned)message->job_id);
    else
        log_line("SCHEDULER", 0, "Job %u RUNNING -> FAILED (%s)", (unsigned)message->job_id,
                 reason);
    events_send(&events);
    return 0;
}

static int handle_worker_error(Connection *conn, const Message *message)
{
    char text[JOB_REASON_MAX];
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    uint32_t code = get_u32(&reader);
    get_string(&reader, text, sizeof text);
    if (!reader_finished(&reader)) {
        log_line("SCHEDULER", 0, "Malformed ERROR from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }

    char reason[JOB_REASON_MAX];
    if (text[0] != '\0')
        snprintf(reason, sizeof reason, "%s", text);
    else
        snprintf(reason, sizeof reason, "Worker could not run the job (error %u)", (unsigned)code);

    EventList events = {0};
    pthread_mutex_lock(&g_state.lock);
    Job *job = message->job_id != 0 ? reported_job(conn, message) : NULL;
    if (job != NULL) {
        snprintf(job->reason, sizeof job->reason, "%s", reason);
        state_release_job(job);
        job_set_state(job, JOB_FAILED);
        state_wake();
        events_add(&events, job->owner, job->id, "[Event] Job %u FAILED. Reason: %s.",
                   (unsigned)job->id, reason);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL && message->job_id != 0 && end_migration(conn, message))
        return 0;
    if (job != NULL)
        log_line("SCHEDULER", 0, "Job %u RUNNING -> FAILED (%s)", (unsigned)message->job_id,
                 reason);
    else
        log_line("SCHEDULER", 0, "Worker %u reported an error (job %u): %s",
                 (unsigned)conn->worker_id, (unsigned)message->job_id, reason);
    events_send(&events);
    return 0;
}

#define HEARTBEAT_HEADER_BYTES 12u
#define HEARTBEAT_ENTRY_BYTES 20u

static int heartbeat_well_formed(const Message *message, uint32_t *load, uint32_t *count)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    *load = get_u32(&reader);
    get_u32(&reader);
    *count = get_u32(&reader);
    if (reader.error != 0 || *load > 100 || message->job_id != 0 || message->request_id != 0 ||
        *count > (MAX_PAYLOAD_BYTES - HEARTBEAT_HEADER_BYTES) / HEARTBEAT_ENTRY_BYTES ||
        message->payload_length != HEARTBEAT_HEADER_BYTES + *count * HEARTBEAT_ENTRY_BYTES)
        return 0;
    for (uint32_t i = 0; i < *count; i++) {
        if (get_u32(&reader) == 0)
            return 0;
        for (int field = 0; field < 4; field++)
            get_u32(&reader);
    }
    return reader_finished(&reader);
}

static int handle_heartbeat(Connection *conn, const Message *message)
{
    uint32_t load, count;
    if (!heartbeat_well_formed(message, &load, &count)) {
        log_line("SCHEDULER", 0, "Malformed HEARTBEAT from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }

    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_u32(&reader);
    get_u32(&reader);
    get_u32(&reader);

    EventList events = {0};
    int recovered = 0;
    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_find_worker(conn->worker_id);
    if (worker != NULL && worker->state != WORKER_DEAD) {
        worker->cpu_load = load;
        worker->last_heartbeat_ms = now_ms();
        if (worker->state == WORKER_SUSPECTED) {
            worker->state = WORKER_ALIVE;
            recovered = 1;
            char text[EVENT_TEXT_MAX];
            snprintf(text, sizeof text, "[Event] Worker %u is ALIVE again.", (unsigned)worker->id);
            state_warn_job_owners(worker->id, &events, text);
        }
        for (uint32_t i = 0; i < count; i++) {
            uint32_t job_id = get_u32(&reader);
            uint32_t rss = get_u32(&reader), peak = get_u32(&reader);
            uint32_t faults = get_u32(&reader), cpu = get_u32(&reader);
            Job *job = state_find_job(job_id);
            if (job == NULL || job->worker_id != worker->id)
                continue;
            job->has_usage = 1;
            job->rss_mb = rss;
            job->peak_rss_mb = peak > job->peak_rss_mb ? peak : job->peak_rss_mb;
            job->page_faults = faults;
            job->cpu_time_ms = cpu;
        }
        state_wake();
    }
    pthread_mutex_unlock(&g_state.lock);

    if (recovered)
        log_line("SCHEDULER", 0, "Worker %u SUSPECTED -> ALIVE (heartbeat received)",
                 (unsigned)conn->worker_id);
    events_send(&events);
    return 0;
}

static int handle_drain(Connection *conn, const Message *message)
{
    if (message->payload_length != 0 || message->job_id != 0) {
        log_line("SCHEDULER", 0, "Malformed DRAIN from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }
    EventList events = {0};
    WorkerState before = WORKER_DEAD;
    uint32_t running = 0;
    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_find_worker(conn->worker_id);
    conn->drain_request_id = message->request_id;
    if (worker != NULL && (worker->state == WORKER_ALIVE || worker->state == WORKER_SUSPECTED)) {
        before = worker->state;
        worker->state = WORKER_DRAINING;
        running = worker->running_jobs;
        char text[EVENT_TEXT_MAX];
        snprintf(text, sizeof text, "[Event] Worker %u DRAINING: it finishes its jobs, then leaves.",
                 (unsigned)worker->id);
        state_warn_job_owners(worker->id, &events, text);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (before != WORKER_DEAD)
        log_line("SCHEDULER", 0, "Worker %u %s -> DRAINING (drain requested, %u running jobs)",
                 (unsigned)conn->worker_id, before == WORKER_ALIVE ? "ALIVE" : "SUSPECTED",
                 (unsigned)running);
    events_send(&events);
    return dispatch_confirm_drain(conn);
}

static int handle_cache_list(Connection *conn, const Message *message)
{
    ProgramHash *hashes = NULL;
    uint32_t count = 0;
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    if (message->job_id != 0 || read_program_list(&reader, &hashes, &count) < 0 ||
        !reader_finished(&reader)) {
        free(hashes);
        log_line("SCHEDULER", 0, "Malformed CACHE_LIST from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }

    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_find_worker(conn->worker_id);
    if (worker != NULL && worker->state != WORKER_DEAD) {
        worker_clear_programs(worker);
        for (uint32_t i = 0; i < count; i++)
            worker_add_program(worker, hashes[i]);
    }
    pthread_mutex_unlock(&g_state.lock);
    free(hashes);
    log_line("SCHEDULER", 0, "Worker %u cache now holds %u programs", (unsigned)conn->worker_id,
             (unsigned)count);
    return 0;
}

static int handle_cache_miss(Connection *conn, const Message *message)
{
    char hash[CACHE_HASH_HEX + 8];
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_string(&reader, hash, sizeof hash);
    if (!reader_finished(&reader) || !sha1_valid_hex(hash)) {
        log_line("SCHEDULER", 0, "Malformed CACHE_MISS from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }

    Assignment resend = {0};
    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_find_worker(conn->worker_id);
    if (worker != NULL)
        worker_remove_program(worker, hash);
    Job *job = reported_job(conn, message);
    int usable = job != NULL && job->kind == EXEC_TRANSFER && strcmp(job->hash, hash) == 0;
    if (usable) {
        resend.job_id = job->id;
        resend.worker_id = job->worker_id;
        resend.attempt = job->attempts;
        resend.kind = job->kind;
        resend.spec = job->spec;
        resend.extended = 1;
        resend.resend = 1;
        resend.resend_size = job->sent_size;
        snprintf(resend.hash, sizeof resend.hash, "%s", job->hash);
        snprintf(resend.owner, sizeof resend.owner, "%s", job->owner);
        resend.conn = conn;
        conn_ref(conn);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (!usable) {
        ignore_report(conn, message, "CACHE_MISS");
        return 0;
    }
    log_line("SCHEDULER", 0, "Job %u: Worker %u no longer has %s (sha1 %.4s...); sending the full file",
             (unsigned)resend.job_id, (unsigned)resend.worker_id, resend.spec.executable, hash);
    dispatch_start(&resend);
    return 0;
}

static int handle_checkpoint(Connection *conn, const Message *message)
{
    const uint8_t *data;
    uint32_t length;
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_blob(&reader, &data, &length);
    if (!reader_finished(&reader)) {
        log_line("SCHEDULER", 0, "Malformed CHECKPOINT from Worker %u; closing",
                 (unsigned)conn->worker_id);
        return -1;
    }
    if (length > CHECKPOINT_MAX_BYTES) {
        log_line("SCHEDULER", 0, "Job %u: checkpoint from Worker %u is %u bytes (limit %u); ignored",
                 (unsigned)message->job_id, (unsigned)conn->worker_id, (unsigned)length,
                 (unsigned)CHECKPOINT_MAX_BYTES);
        return 0;
    }

    uint32_t number = 0;
    pthread_mutex_lock(&g_state.lock);
    Job *job = reported_job(conn, message);
    if (job == NULL) {
        job = migrating_job(conn, message);
        if (job != NULL && job_is_finished(job))
            job = NULL;
    }
    if (job != NULL) {
        uint8_t *copy = length > 0 ? malloc(length) : NULL;
        if (length == 0 || copy != NULL) {
            if (length > 0)
                memcpy(copy, data, length);
            free(job->checkpoint);
            job->checkpoint = copy;
            job->checkpoint_len = length;
            job->checkpoint_ms = now_ms();
            number = ++job->checkpoint_number;
        }
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL)
        ignore_report(conn, message, "CHECKPOINT");
    else if (number > 0)
        log_line("SCHEDULER", 0, "Job %u: checkpoint #%u saved (%u bytes) from Worker %u",
                 (unsigned)message->job_id, (unsigned)number, (unsigned)length,
                 (unsigned)conn->worker_id);
    return 0;
}

static int handle_worker_message(Connection *conn, const Message *message)
{
    switch (message->type) {
    case MSG_HEARTBEAT:
        return handle_heartbeat(conn, message);
    case MSG_DRAIN:
        return handle_drain(conn, message);
    case MSG_JOB_STARTED:
        return handle_job_started(conn, message);
    case MSG_OUTPUT:
        return handle_output(conn, message);
    case MSG_JOB_RESULT:
        return handle_job_result(conn, message);
    case MSG_ERROR:
        return handle_worker_error(conn, message);
    case MSG_CACHE_LIST:
        return handle_cache_list(conn, message);
    case MSG_CACHE_MISS:
        return handle_cache_miss(conn, message);
    case MSG_CHECKPOINT:
        return handle_checkpoint(conn, message);
    default:
        log_line("SCHEDULER", 0, "Worker %u sent unexpected message type %u; closing",
                 (unsigned)conn->worker_id, (unsigned)message->type);
        send_error(conn, message, ERROR_PROTOCOL, "unexpected message type from worker");
        return -1;
    }
}

static int valid_username(const char *name)
{
    size_t length = strlen(name);
    if (length == 0 || length > USERNAME_MAX)
        return 0;
    for (size_t i = 0; i < length; i++) {
        char c = name[i];
        int ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                 (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-';
        if (!ok)
            return 0;
    }
    return 1;
}

static int handle_login(Connection *conn, const Message *message)
{
    char name[LOGIN_NAME_READ_MAX];
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_string(&reader, name, sizeof name);
    if (!reader_finished(&reader) || !valid_username(name)) {
        log_line("SCHEDULER", 0, "Rejected login from %s: invalid username", conn->peer);
        send_error(conn, message, ERROR_BAD_REQUEST,
                   "username must be 1-31 characters from A-Z a-z 0-9 _ . -");
        return -1;
    }

    conn->role = CONN_CLIENT;
    snprintf(conn->username, sizeof conn->username, "%s", name);

    struct timeval timeout = {CLIENT_SEND_TIMEOUT_SEC, 0};
    setsockopt(conn->fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout);

    if (send_reply(conn, message, MSG_LOGIN_OK, 0, NULL, 0) < 0)
        return -1;
    if (conn_start_outbox(conn) < 0)
        log_line("SCHEDULER", 0, "Cannot start event sender for %s; it will get no events",
                 name);

    pthread_mutex_lock(&g_state.lock);
    Session *session = state_add_session(conn, name);
    pthread_mutex_unlock(&g_state.lock);
    if (session == NULL) {
        log_line("SCHEDULER", 0, "Out of memory logging in %s", name);
        return -1;
    }
    log_line("SCHEDULER", 0, "User %s logged in from %s", name, conn->peer);
    return 0;
}

static int classify_executable(const char *path, ExecutableKind *kind, const char **problem)
{
    if (strchr(path, '/') == NULL) {
        *kind = EXEC_PATH;
        return 0;
    }
    struct stat info;
    if (stat(path, &info) < 0 || access(path, R_OK) < 0) {
        *problem = strerror(errno);
        return -1;
    }
    if (!S_ISREG(info.st_mode)) {
        *problem = "not a regular file";
        return -1;
    }
    *kind = EXEC_TRANSFER;
    return 0;
}

#define DEPENDS_TEXT_MAX 1024u
#define DEPENDS_MAX 256u

static int add_dep(uint32_t *deps, uint32_t *count, uint32_t id)
{
    for (uint32_t i = 0; i < *count; i++)
        if (deps[i] == id)
            return 0;
    if (*count == DEPENDS_MAX)
        return -1;
    deps[(*count)++] = id;
    return 0;
}

static int parse_number(const char **text, uint32_t *out)
{
    const char *p = *text;
    uint64_t value = 0;
    if (*p < '0' || *p > '9')
        return -1;
    while (*p >= '0' && *p <= '9') {
        value = value * 10u + (uint64_t)(*p - '0');
        if (value > UINT32_MAX)
            return -1;
        p++;
    }
    *text = p;
    *out = (uint32_t)value;
    return value == 0 ? -1 : 0;
}

static int resolve_depends(const char *text, uint32_t *deps, uint32_t *count, char *problem,
                           size_t size)
{
    *count = 0;
    const char *p = text;
    while (*p == ' ')
        p++;
    if (*p == '\0')
        return 0;
    for (;;) {
        while (*p == ' ')
            p++;
        int is_group = *p == 'g' || *p == 'G';
        if (is_group)
            p++;
        uint32_t id;
        if (parse_number(&p, &id) < 0) {
            snprintf(problem, size, "bad -depends-on list (use e.g. 1,2,g3)");
            return -1;
        }
        if (is_group) {
            if (!state_group_exists(id)) {
                snprintf(problem, size, "group %u does not exist", (unsigned)id);
                return -1;
            }
            for (size_t i = 0; i < g_state.job_count; i++)
                if (g_state.jobs[i]->group == id && add_dep(deps, count, g_state.jobs[i]->id) < 0) {
                    snprintf(problem, size, "too many dependencies");
                    return -1;
                }
        } else {
            if (state_find_job(id) == NULL) {
                snprintf(problem, size, "job %u does not exist", (unsigned)id);
                return -1;
            }
            if (add_dep(deps, count, id) < 0) {
                snprintf(problem, size, "too many dependencies");
                return -1;
            }
        }
        while (*p == ' ')
            p++;
        if (*p == '\0')
            return 0;
        if (*p != ',') {
            snprintf(problem, size, "bad -depends-on list (use e.g. 1,2,g3)");
            return -1;
        }
        p++;
    }
}

static int submit_cron(Connection *conn, const Message *message, const JobSpec *spec,
                       ExecutableKind kind, const char *hash, uint32_t group, uint32_t preemptible,
                       uint32_t every)
{
    pthread_mutex_lock(&g_state.lock);
    CronTemplate *t = cron_add(spec, kind, conn->username, hash, group, (int)preemptible, every,
                               now_ms());
    uint32_t id = t != NULL ? t->id : 0;
    if (t != NULL)
        state_wake();
    pthread_mutex_unlock(&g_state.lock);

    if (t == NULL) {
        send_error(conn, message, ERROR_QUEUE_FULL, "too many cron templates");
        return 0;
    }
    log_line("SCHEDULER", 0, "Cron %u registered by %s: %s every %us", (unsigned)id,
             conn->username, spec->executable, (unsigned)every);
    uint8_t payload[4];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, id);
    return send_reply(conn, message, MSG_CRON_OK, 0, payload, writer.position) < 0 ? -1 : 0;
}

static int handle_submit(Connection *conn, const Message *message)
{
    JobSpec spec;
    uint32_t group = 0, preemptible = 0, every = 0;
    char depends_text[DEPENDS_TEXT_MAX];
    depends_text[0] = '\0';
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    get_job_spec(&reader, &spec);
    int extended = reader.error == 0 && reader.position < reader.length;
    if (extended) {
        group = get_u32(&reader);
        preemptible = get_u32(&reader);
        every = get_u32(&reader);
        get_string(&reader, depends_text, sizeof depends_text);
    }
    if (!reader_finished(&reader)) {
        send_error(conn, message, ERROR_PROTOCOL, "malformed SUBMIT payload");
        return 0;
    }

    const char *problem = NULL;
    if (spec.executable[0] == '\0')
        problem = "executable is empty";
    else if (spec.priority < 1 || spec.priority > 3)
        problem = "priority must be 1, 2 or 3";
    else if (spec.resources.cores == 0)
        problem = "cores must be at least 1";
    else if (spec.resources.ram_mb == 0)
        problem = "RAM must be at least 1 MiB";
    else if (spec.time_limit_sec == 0)
        problem = "time limit must be at least 1 second";
    else if (preemptible > 1)
        problem = "preemptible must be 0 or 1";
    else if (every > 0 && depends_text[0] != '\0')
        problem = "-every cannot be combined with -depends-on";
    if (problem != NULL) {
        send_error(conn, message, ERROR_BAD_REQUEST, problem);
        return 0;
    }

    ExecutableKind kind;
    if (classify_executable(spec.executable, &kind, &problem) < 0) {
        char text[ERROR_PAYLOAD_MAX - 16];
        snprintf(text, sizeof text, "cannot read %.200s: %s", spec.executable, problem);
        send_error(conn, message, ERROR_BAD_REQUEST, text);
        return 0;
    }

    char hash[CACHE_HASH_HEX + 1] = "";
    if (kind == EXEC_TRANSFER) {
        int fd = open(spec.executable, O_RDONLY);
        if (fd < 0 || sha1_file(fd, hash) < 0)
            hash[0] = '\0';
        if (fd >= 0)
            close(fd);
    }

    if (every > 0)
        return submit_cron(conn, message, &spec, kind, hash, group, preemptible, every);

    uint32_t deps[DEPENDS_MAX], dep_count = 0;
    uint32_t pending[DEPENDS_MAX], pending_count = 0;
    char dep_problem[128] = "";
    uint32_t failed_dep = 0;
    JobState initial = JOB_QUEUED;
    Job *job = NULL;
    int full = 0;

    pthread_mutex_lock(&g_state.lock);
    if (resolve_depends(depends_text, deps, &dep_count, dep_problem, sizeof dep_problem) == 0) {
        for (uint32_t d = 0; d < dep_count; d++) {
            Job *dep = state_find_job(deps[d]);
            if (dep->state == JOB_FAILED || dep->state == JOB_FAILED_PERMANENT ||
                dep->state == JOB_CANCELLED) {
                if (failed_dep == 0)
                    failed_dep = dep->id;
                initial = JOB_CANCELLED;
            } else if (dep->state != JOB_COMPLETED) {
                pending[pending_count++] = dep->id;
                if (initial == JOB_QUEUED)
                    initial = JOB_WAITING;
            }
        }
        full = initial == JOB_QUEUED && g_state.queued_count >= QUEUE_CAPACITY;
        if (!full)
            job = state_add_job(&spec, kind, conn->username);
        if (job != NULL) {
            job->group = group;
            job->preemptible = (int)preemptible;
            snprintf(job->hash, sizeof job->hash, "%s", hash);
            if (dep_count > 0) {
                job->deps = malloc(dep_count * sizeof *job->deps);
                if (job->deps != NULL) {
                    memcpy(job->deps, deps, dep_count * sizeof *deps);
                    job->dep_count = dep_count;
                }
            }
            if (initial == JOB_CANCELLED) {
                Job *dep = state_find_job(failed_dep);
                snprintf(job->reason, sizeof job->reason, "Dependency Job %u ended %s",
                         (unsigned)failed_dep, job_state_name(dep->state));
                job_set_state(job, JOB_CANCELLED);
            } else if (initial == JOB_WAITING) {
                job_set_state(job, JOB_WAITING);
            } else {
                state_wake();
            }
        }
    }
    uint32_t job_id = job != NULL ? job->id : 0;
    char reason[JOB_REASON_MAX];
    snprintf(reason, sizeof reason, "%s", job != NULL ? job->reason : "");
    pthread_mutex_unlock(&g_state.lock);

    if (dep_problem[0] != '\0') {
        send_error(conn, message, ERROR_BAD_REQUEST, dep_problem);
        return 0;
    }
    if (full) {
        log_line("SCHEDULER", 0, "Rejected job from %s: queue full (%u jobs)",
                 conn->username, (unsigned)QUEUE_CAPACITY);
        send_error(conn, message, ERROR_QUEUE_FULL, "queue is full, try again later");
        return 0;
    }
    if (job == NULL) {
        send_error(conn, message, ERROR_IO, "scheduler out of memory");
        return 0;
    }

    log_line("SCHEDULER", 0, "Job %u SUBMITTED by %s", (unsigned)job_id, conn->username);
    if (initial == JOB_WAITING) {
        char list[256] = "";
        size_t used = 0;
        for (uint32_t i = 0; i < pending_count && used < sizeof list - 16; i++)
            used += (size_t)snprintf(list + used, sizeof list - used, "%sJob %u", i ? ", " : "",
                                     (unsigned)pending[i]);
        log_line("SCHEDULER", 0, "Job %u -> WAITING (on %s)", (unsigned)job_id, list);
    } else if (initial == JOB_CANCELLED) {
        log_line("SCHEDULER", 0, "Job %u -> CANCELLED (%s)", (unsigned)job_id, reason);
        EventList events = {0};
        events_add(&events, conn->username, job_id, "[Event] Job %u CANCELLED. Reason: %s.",
                   (unsigned)job_id, reason);
        events_send(&events);
    }

    uint8_t payload[12u + 4u * DEPENDS_MAX];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, job_id);
    if (extended) {
        put_u32(&writer, (uint32_t)initial);
        put_u32(&writer, pending_count);
        for (uint32_t i = 0; i < pending_count; i++)
            put_u32(&writer, pending[i]);
    }
    return send_reply(conn, message, MSG_SUBMIT_OK, job_id, payload, writer.position) < 0
               ? -1 : 0;
}

#define NODE_ENTRY_BYTES (4u + 4u + 12u + 12u + 4u)

static int handle_nodes(Connection *conn, const Message *message)
{
    if (message->payload_length != 0) {
        send_error(conn, message, ERROR_PROTOCOL, "NODES takes no payload");
        return 0;
    }

    pthread_mutex_lock(&g_state.lock);
    size_t count = g_state.worker_count;
    Worker *copy = count > 0 ? malloc(count * sizeof *copy) : NULL;
    if (copy != NULL)
        for (size_t i = 0; i < count; i++)
            copy[i] = *g_state.workers[i];
    pthread_mutex_unlock(&g_state.lock);

    if (count > 0 && copy == NULL) {
        send_error(conn, message, ERROR_IO, "scheduler out of memory");
        return 0;
    }
    size_t max_entries = (MAX_PAYLOAD_BYTES - 4u) / NODE_ENTRY_BYTES;
    if (count > max_entries)
        count = max_entries;

    size_t size = 4u + count * NODE_ENTRY_BYTES;
    uint8_t *payload = malloc(size);
    if (payload == NULL) {
        free(copy);
        send_error(conn, message, ERROR_IO, "scheduler out of memory");
        return 0;
    }
    Writer writer;
    writer_init(&writer, payload, size);
    put_u32(&writer, (uint32_t)count);
    for (size_t i = 0; i < count; i++) {
        put_u32(&writer, copy[i].id);
        put_u32(&writer, (uint32_t)copy[i].state);
        put_resources(&writer, &copy[i].free);
        put_resources(&writer, &copy[i].total);
        put_u32(&writer, copy[i].running_jobs);
    }
    int result = send_reply(conn, message, MSG_NODES_REPLY, 0, payload, writer.position);
    free(payload);
    free(copy);
    return result < 0 ? -1 : 0;
}

static int handle_status(Connection *conn, const Message *message)
{
    uint32_t detail = 0;
    if (message->payload_length != 0) {
        Reader reader;
        reader_init(&reader, message->payload, message->payload_length);
        detail = get_u32(&reader);
        if (!reader_finished(&reader) || detail > STATUS_DETAIL_CHECKPOINT) {
            send_error(conn, message, ERROR_PROTOCOL, "STATUS takes no payload or one u32 detail flag");
            return 0;
        }
    }

    char owner[USERNAME_MAX + 1];
    char reason[JOB_REASON_MAX];
    uint32_t state = 0, worker_id = 0, attempts = 0;
    uint32_t rss = 0, peak = 0, faults = 0, cpu = 0, ram_limit = 0;
    uint32_t checkpoint_number = 0, checkpoint_bytes = 0, checkpoint_age = 0;
    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(message->job_id);
    if (job != NULL) {
        checkpoint_number = job->checkpoint_number;
        checkpoint_bytes = job->checkpoint_len;
        if (checkpoint_number > 0) {
            int64_t age = now_ms() - job->checkpoint_ms;
            checkpoint_age = age < 0 ? 0u : age > (int64_t)UINT32_MAX ? UINT32_MAX : (uint32_t)age;
        }
        state = (uint32_t)job->state;
        worker_id = job->worker_id;
        attempts = job_counted_attempts(job);
        rss = job->rss_mb;
        peak = job->peak_rss_mb;
        faults = job->page_faults;
        cpu = job->cpu_time_ms;
        ram_limit = job->spec.resources.ram_mb;
        snprintf(owner, sizeof owner, "%s", job->owner);
        snprintf(reason, sizeof reason, "%s", job->reason);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL) {
        send_error(conn, message, ERROR_NOT_FOUND, "no such job");
        return 0;
    }

    uint8_t payload[4u + 4u + 4u + USERNAME_MAX + 4u + JOB_REASON_MAX + JOB_TELEMETRY_BYTES +
                    CHECKPOINT_INFO_BYTES];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, state);
    put_u32(&writer, worker_id);
    put_string(&writer, owner);
    put_string(&writer, reason);
    JobTelemetry telemetry = {attempts, {rss, peak, faults, cpu}, ram_limit};
    put_job_telemetry(&writer, &telemetry);
    if (detail == STATUS_DETAIL_CHECKPOINT) {
        put_u32(&writer, checkpoint_number);
        put_u32(&writer, checkpoint_bytes);
        put_u32(&writer, checkpoint_age);
    }
    return send_reply(conn, message, MSG_STATUS_REPLY, message->job_id, payload,
                      writer.position) < 0 ? -1 : 0;
}

static int handle_logs(Connection *conn, const Message *message)
{
    uint32_t follow = 0;
    if (message->payload_length != 0) {
        Reader reader;
        reader_init(&reader, message->payload, message->payload_length);
        follow = get_u32(&reader);
        if (!reader_finished(&reader) || follow > 1) {
            send_error(conn, message, ERROR_PROTOCOL, "LOGS takes no payload or one u32 follow flag");
            return 0;
        }
    }

    uint8_t *payload = malloc(4u + LOG_TAIL_BYTES);
    if (payload == NULL) {
        send_error(conn, message, ERROR_IO, "scheduler out of memory");
        return 0;
    }

    size_t length = 0;
    int following = 0;
    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(message->job_id);
    if (job != NULL) {
        length = job_copy_output(job, payload + 4u);
        Writer writer;
        writer_init(&writer, payload, 4u);
        put_u32(&writer, (uint32_t)length);
        if (follow) {
            if (length > 0)
                conn_queue_message(conn, MSG_LOGS_DATA, message->request_id, job->id, payload,
                                   (uint32_t)(4u + length));
            if (job_is_finished(job)) {
                uint8_t end[4];
                writer_init(&writer, end, sizeof end);
                put_u32(&writer, (uint32_t)job->state);
                conn_queue_message(conn, MSG_LOGS_END, message->request_id, job->id, end,
                                   sizeof end);
            } else if (job_add_follower(job, conn, message->request_id) == 0) {
                following = 1;
            }
        }
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL) {
        free(payload);
        send_error(conn, message, ERROR_NOT_FOUND, "no such job");
        return 0;
    }
    if (following)
        log_line("SCHEDULER", 0, "Client '%s' following Job %u logs", conn->username,
                 (unsigned)message->job_id);
    int result = 0;
    if (!follow)
        result = send_reply(conn, message, MSG_LOGS_REPLY, message->job_id, payload, 4u + length);
    free(payload);
    return result < 0 ? -1 : 0;
}

static int handle_logs_stop(Connection *conn, const Message *message)
{
    if (message->payload_length != 0) {
        send_error(conn, message, ERROR_PROTOCOL, "LOGS_STOP takes no payload");
        return 0;
    }
    int removed = 0;
    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(message->job_id);
    if (job != NULL) {
        removed = job_remove_follower(job, conn);
        uint8_t end[4];
        Writer writer;
        writer_init(&writer, end, sizeof end);
        put_u32(&writer, (uint32_t)job->state);
        conn_queue_message(conn, MSG_LOGS_END, message->request_id, job->id, end, sizeof end);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL) {
        send_error(conn, message, ERROR_NOT_FOUND, "no such job");
        return 0;
    }
    if (removed)
        log_line("SCHEDULER", 0, "Client '%s' stopped following Job %u logs", conn->username,
                 (unsigned)message->job_id);
    return 0;
}

static int handle_cancel(Connection *conn, const Message *message)
{
    if (message->payload_length != 0) {
        send_error(conn, message, ERROR_PROTOCOL, "CANCEL takes no payload");
        return 0;
    }

    char problem[96] = "";
    JobState before = JOB_QUEUED;
    Connection *worker_conn = NULL;
    uint32_t worker_id = 0, attempt = 0;
    EventList events = {0};

    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(message->job_id);
    if (job == NULL) {
        snprintf(problem, sizeof problem, "no such job");
    } else if (job_is_finished(job)) {
        snprintf(problem, sizeof problem, "job %u already finished (%s)", (unsigned)job->id,
                 job_state_name(job->state));
    } else {
        before = job->state;
        if (before == JOB_RUNNING) {
            worker_id = job->worker_id;
            attempt = job->attempts;
            Worker *worker = state_find_worker(worker_id);
            if (worker != NULL && worker->conn != NULL) {
                worker_conn = worker->conn;
                conn_ref(worker_conn);
            }
            state_release_job(job);
            state_wake();
        }
        snprintf(job->reason, sizeof job->reason, "Cancelled by %s", conn->username);
        state_notify_owner(job->owner, job->id, "[Event] Job %u %s -> CANCELLED (requested by %s).",
                           (unsigned)job->id, job_state_name(before), conn->username);
        job_set_state(job, JOB_CANCELLED);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (job == NULL || problem[0] != '\0') {
        send_error(conn, message, job == NULL ? ERROR_NOT_FOUND : ERROR_BAD_REQUEST, problem);
        return 0;
    }

    if (before == JOB_RUNNING) {
        log_line("SCHEDULER", 0, "Job %u RUNNING -> CANCELLED (kill sent, requested by %s)",
                 (unsigned)message->job_id, conn->username);
        if (worker_conn != NULL) {
            Message kill = {0};
            kill.type = MSG_KILL_JOB;
            kill.request_id = attempt;
            kill.job_id = message->job_id;
            if (conn_send_ordered(worker_conn, &kill) < 0)
                log_line("SCHEDULER", 0, "Job %u: could not send kill to Worker %u",
                         (unsigned)message->job_id, (unsigned)worker_id);
            conn_unref(worker_conn);
        }
    } else {
        log_line("SCHEDULER", 0, "Job %u %s -> CANCELLED (requested by %s)",
                 (unsigned)message->job_id, job_state_name(before), conn->username);
    }
    int result = send_reply(conn, message, MSG_CANCEL_OK, message->job_id, NULL, 0);
    events_send(&events);
    return result < 0 ? -1 : 0;
}

#define MIGRATE_HOLD_MS ((int64_t)MIGRATE_GRACE_SEC * 1000 + 1000)

static int handle_migrate(Connection *conn, const Message *message)
{
    if (message->payload_length != 0) {
        send_error(conn, message, ERROR_PROTOCOL, "MIGRATE takes no payload");
        return 0;
    }

    char problem[96] = "";
    Connection *worker_conn = NULL;
    uint32_t worker_id = 0, attempt = 0, checkpoint = 0;
    int graceful = 0;

    pthread_mutex_lock(&g_state.lock);
    Job *job = state_find_job(message->job_id);
    if (job == NULL) {
        snprintf(problem, sizeof problem, "no such job");
    } else if (job->state != JOB_RUNNING) {
        snprintf(problem, sizeof problem, "job %u is not RUNNING (%s)", (unsigned)job->id,
                 job_state_name(job->state));
    } else {
        worker_id = job->worker_id;
        attempt = job->attempts;
        checkpoint = job->checkpoint_number;
        Worker *worker = state_find_worker(worker_id);
        if (worker != NULL && worker->conn != NULL) {
            worker_conn = worker->conn;
            graceful = worker->extended;
            conn_ref(worker_conn);
        }
        state_release_job(job);
        int64_t now = now_ms();
        job->migrations++;
        job->avoid_worker = worker_id;
        job->migrate_from = worker_conn != NULL ? worker_id : 0;
        job->migrate_attempt = attempt;
        job->migrate_until_ms = now + MIGRATE_HOLD_MS;
        job->worker_id = 0;
        job->queued_ms = now;
        if (checkpoint > 0)
            state_notify_owner(job->owner, job->id,
                               "[Event] Job %u stopped on Worker %u and moved back to QUEUED; "
                               "it resumes from checkpoint #%u.",
                               (unsigned)job->id, (unsigned)worker_id, (unsigned)checkpoint);
        else
            state_notify_owner(job->owner, job->id,
                               "[Event] Job %u stopped on Worker %u and moved back to QUEUED; "
                               "no checkpoint yet, it restarts from the beginning.",
                               (unsigned)job->id, (unsigned)worker_id);
        job_set_state(job, JOB_QUEUED);
        state_wake();
    }
    pthread_mutex_unlock(&g_state.lock);

    if (problem[0] != '\0') {
        send_error(conn, message, job == NULL ? ERROR_NOT_FOUND : ERROR_BAD_REQUEST, problem);
        return 0;
    }

    log_line("SCHEDULER", 0, "Job %u RUNNING -> QUEUED (migrating off Worker %u, requested by %s, "
             "checkpoint #%u, not counted as an attempt)",
             (unsigned)message->job_id, (unsigned)worker_id, conn->username, (unsigned)checkpoint);
    if (worker_conn != NULL) {
        uint8_t grace[4];
        Writer writer;
        writer_init(&writer, grace, sizeof grace);
        put_u32(&writer, MIGRATE_GRACE_SEC);
        Message kill = {0};
        kill.type = MSG_KILL_JOB;
        kill.request_id = attempt;
        kill.job_id = message->job_id;
        if (graceful) {
            kill.payload = grace;
            kill.payload_length = (uint32_t)writer.position;
        }
        if (conn_send_ordered(worker_conn, &kill) < 0)
            log_line("SCHEDULER", 0, "Job %u: could not send stop to Worker %u",
                     (unsigned)message->job_id, (unsigned)worker_id);
        else
            log_line("SCHEDULER", 0, "Job %u: %s sent to Worker %u", (unsigned)message->job_id,
                     graceful ? "SIGTERM, then SIGKILL after 2 s," : "kill (old worker, no grace)",
                     (unsigned)worker_id);
        conn_unref(worker_conn);
    }

    uint8_t payload[8];
    Writer writer;
    writer_init(&writer, payload, sizeof payload);
    put_u32(&writer, worker_id);
    put_u32(&writer, checkpoint);
    return send_reply(conn, message, MSG_MIGRATE_OK, message->job_id, payload, writer.position) < 0
               ? -1 : 0;
}

static int handle_crons(Connection *conn, const Message *message)
{
    if (message->payload_length != 0) {
        send_error(conn, message, ERROR_PROTOCOL, "CRONS takes no payload");
        return 0;
    }
    CronTemplate *list = malloc(CRON_TEMPLATES_MAX * sizeof *list);
    if (list == NULL) {
        send_error(conn, message, ERROR_IO, "scheduler out of memory");
        return 0;
    }
    pthread_mutex_lock(&g_state.lock);
    size_t count = cron_active(list, CRON_TEMPLATES_MAX);
    pthread_mutex_unlock(&g_state.lock);

    uint8_t *payload = malloc(MAX_PAYLOAD_BYTES);
    if (payload == NULL) {
        free(list);
        send_error(conn, message, ERROR_IO, "scheduler out of memory");
        return 0;
    }
    size_t used = 4, fit = 0;
    while (fit < count) {
        size_t entry = 12u + 4u + strlen(list[fit].owner) + 4u + strlen(list[fit].spec.executable);
        if (used + entry > MAX_PAYLOAD_BYTES)
            break;
        used += entry;
        fit++;
    }
    Writer writer;
    writer_init(&writer, payload, MAX_PAYLOAD_BYTES);
    put_u32(&writer, (uint32_t)fit);
    for (size_t i = 0; i < fit; i++) {
        put_u32(&writer, list[i].id);
        put_u32(&writer, list[i].every_sec);
        put_u32(&writer, list[i].runs);
        put_string(&writer, list[i].owner);
        put_string(&writer, list[i].spec.executable);
    }
    int result = send_reply(conn, message, MSG_CRONS_REPLY, 0, payload, writer.position);
    free(payload);
    free(list);
    return result < 0 ? -1 : 0;
}

static int handle_cancel_cron(Connection *conn, const Message *message)
{
    if (message->payload_length != 0) {
        send_error(conn, message, ERROR_PROTOCOL, "CANCEL_CRON takes no payload");
        return 0;
    }
    char problem[96];
    CronTemplate cancelled;
    pthread_mutex_lock(&g_state.lock);
    int result = cron_cancel(message->job_id, &cancelled, problem, sizeof problem);
    if (result == 0)
        state_notify_owner(cancelled.owner, 0,
                           "[Event] Cron %u cancelled by %s after %u runs; no more copies.",
                           (unsigned)cancelled.id, conn->username, (unsigned)cancelled.runs);
    pthread_mutex_unlock(&g_state.lock);

    if (result < 0) {
        int unknown = strncmp(problem, "no such", 7) == 0;
        send_error(conn, message, unknown ? ERROR_NOT_FOUND : ERROR_BAD_REQUEST, problem);
        return 0;
    }
    log_line("SCHEDULER", 0, "Cron %u cancelled by %s after %u runs (queued and running copies left alone)",
             (unsigned)cancelled.id, conn->username, (unsigned)cancelled.runs);
    return send_reply(conn, message, MSG_CANCEL_CRON_OK, message->job_id, NULL, 0) < 0 ? -1 : 0;
}

static int handle_client_message(Connection *conn, const Message *message)
{
    switch (message->type) {
    case MSG_SUBMIT:
        return handle_submit(conn, message);
    case MSG_NODES:
        return handle_nodes(conn, message);
    case MSG_STATUS:
        return handle_status(conn, message);
    case MSG_LOGS:
        return handle_logs(conn, message);
    case MSG_LOGS_STOP:
        return handle_logs_stop(conn, message);
    case MSG_CANCEL:
        return handle_cancel(conn, message);
    case MSG_MIGRATE:
        return handle_migrate(conn, message);
    case MSG_CRONS:
        return handle_crons(conn, message);
    case MSG_CANCEL_CRON:
        return handle_cancel_cron(conn, message);
    default:
        log_line("SCHEDULER", 0, "User %s sent unexpected message type %u; closing",
                 conn->username, (unsigned)message->type);
        send_error(conn, message, ERROR_PROTOCOL, "unexpected message type from client");
        return -1;
    }
}

static int handle_first_message(Connection *conn, const Message *message)
{
    switch (message->type) {
    case MSG_REGISTER:
        return handle_register(conn, message);
    case MSG_LOGIN:
        return handle_login(conn, message);
    default:
        log_line("SCHEDULER", 0, "Connection from %s started with message type %u; closing",
                 conn->peer, (unsigned)message->type);
        send_error(conn, message, ERROR_PROTOCOL, "expected REGISTER or LOGIN first");
        return -1;
    }
}

int handle_message(Connection *conn, const Message *message)
{
    switch (conn->role) {
    case CONN_UNKNOWN:
        return handle_first_message(conn, message);
    case CONN_WORKER:
        return handle_worker_message(conn, message);
    case CONN_CLIENT:
        return handle_client_message(conn, message);
    }
    return -1;
}

void report_worker_death(WorkerDeath *death, const char *why)
{
    log_line("SCHEDULER", 0, "Worker %u -> DEAD (%s, %u running jobs)", (unsigned)death->worker_id,
             why, (unsigned)death->running);
    for (size_t i = 0; i < death->rescued_count; i++)
        log_line("SCHEDULER", 0, "Job %u RUNNING -> LOST -> %s (attempt %u lost)",
                 (unsigned)death->rescued[i].job_id,
                 death->rescued[i].permanent ? "FAILED_PERMANENT" : "QUEUED",
                 (unsigned)death->rescued[i].attempt);
    free(death->rescued);
    death->rescued = NULL;
    shutdown(death->dropped->fd, SHUT_RDWR);
    conn_unref(death->dropped);
    death->dropped = NULL;
}

static void worker_disconnected(Connection *conn)
{
    EventList events = {0};
    WorkerDeath death = {0};
    Connection *drained = NULL;
    pthread_mutex_lock(&g_state.lock);
    Worker *worker = state_find_worker(conn->worker_id);
    if (worker != NULL && worker->state == WORKER_DRAINING && worker->running_jobs == 0) {
        worker->state = WORKER_DEAD;
        worker_clear_programs(worker);
        drained = worker->conn;
        worker->conn = NULL;
    } else if (worker != NULL && worker->state != WORKER_DEAD) {
        state_mark_worker_dead(worker, &events, &death);
    }
    pthread_mutex_unlock(&g_state.lock);

    if (drained != NULL) {
        conn_unref(drained);
        log_line("SCHEDULER", 0, "Worker %u DRAINING -> DEAD (drained and left; nothing to rescue)",
                 (unsigned)conn->worker_id);
        return;
    }
    if (death.dropped == NULL)
        return;
    report_worker_death(&death, "connection lost");
    events_send(&events);
}

static void client_disconnected(Connection *conn)
{
    pthread_mutex_lock(&g_state.lock);
    Connection *dropped = state_remove_session(conn);
    state_remove_follows(conn);
    pthread_mutex_unlock(&g_state.lock);

    if (dropped == NULL)
        return;
    conn_unref(dropped);
    log_line("SCHEDULER", 0, "User %s disconnected", conn->username);
}

void handle_disconnect(Connection *conn)
{
    if (conn->role == CONN_WORKER)
        worker_disconnected(conn);
    else if (conn->role == CONN_CLIENT)
        client_disconnected(conn);
}
