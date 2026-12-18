#include "render.h"

#include <stdlib.h>
#include <string.h>

/* u32 id, u32 state, resources free, resources total, u32 running jobs, matches the scheduler encoder */
#define NODE_ENTRY_BYTES (4u + 4u + 12u + 12u + 4u)

int decode_submit_ok(const Message *message, uint32_t *job_id)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    uint32_t id = get_u32(&reader);
    if (!reader_finished(&reader) || id == 0)
        return -1;
    *job_id = id;
    return 0;
}

int decode_submit_result(const Message *message, SubmitResult *result)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    if (get_submit_result(&reader, result) < 0 || !reader_finished(&reader) || result->job_id == 0)
        return -1;
    return 0;
}

int decode_nodes(const Message *message, NodeInfo **nodes, uint32_t *count)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    uint32_t total = get_u32(&reader);
    *nodes = NULL;
    *count = 0;
    /* check the size before malloc so a bogus count can never trigger a huge allocation */
    if (reader.error != 0 ||
        (uint64_t)message->payload_length != 4u + (uint64_t)total * NODE_ENTRY_BYTES)
        return -1;
    if (total == 0)
        return 0;

    NodeInfo *list = calloc(total, sizeof(*list));
    if (list == NULL)
        return -1;
    /* fields are read in the same order handle_nodes writes them */
    for (uint32_t i = 0; i < total; i++) {
        list[i].id = get_u32(&reader);
        list[i].state = get_u32(&reader);
        get_resources(&reader, &list[i].free);
        get_resources(&reader, &list[i].total);
        list[i].running_jobs = get_u32(&reader);
    }
    if (!reader_finished(&reader)) {
        free(list);
        return -1;
    }
    *nodes = list;
    *count = total;
    return 0;
}

int decode_status(const Message *message, StatusInfo *status)
{
    Reader reader;
    memset(status, 0, sizeof(*status));
    reader_init(&reader, message->payload, message->payload_length);
    status->state = get_u32(&reader);
    status->worker_id = get_u32(&reader);
    if (get_string(&reader, status->owner, sizeof(status->owner)) < 0 ||
        get_string(&reader, status->reason, sizeof(status->reason)) < 0)
        return -1;
    /* stopping after the reason is the milestone 1 layout, so both schedulers work during the switch */
    if (reader_finished(&reader))
        return 0;
    if (get_job_telemetry(&reader, &status->telemetry) < 0)
        return -1;
    status->has_telemetry = 1;
    if (reader_finished(&reader))
        return 0;
    /* detail 2 adds checkpoint number, size in bytes and age in ms after the telemetry */
    status->checkpoint_number = get_u32(&reader);
    status->checkpoint_bytes = get_u32(&reader);
    status->checkpoint_age_ms = get_u32(&reader);
    if (!reader_finished(&reader))
        return -1;
    status->has_checkpoint = 1;
    return 0;
}

int decode_logs(const Message *message, const uint8_t **data, uint32_t *length)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    /* the payload is one blob, an empty log is four zero bytes, not an empty payload */
    if (get_blob(&reader, data, length) < 0 || !reader_finished(&reader))
        return -1;
    return 0;
}

int decode_error(const Message *message, uint32_t *code, char *text, size_t text_size)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    *code = get_u32(&reader);
    if (get_string(&reader, text, text_size) < 0 || !reader_finished(&reader))
        return -1;
    return 0;
}

int decode_event(const Message *message, const uint8_t **text, uint32_t *length)
{
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    if (get_blob(&reader, text, length) < 0 || !reader_finished(&reader))
        return -1;
    return 0;
}

const char *job_state_name(uint32_t state)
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
    default: return "UNKNOWN";
    }
}

const char *worker_state_name(uint32_t state)
{
    switch (state) {
    case WORKER_ALIVE: return "ALIVE";
    case WORKER_SUSPECTED: return "SUSPECTED";
    case WORKER_DEAD: return "DEAD";
    case WORKER_DRAINING: return "DRAINING";
    default: return "UNKNOWN";
    }
}

const char *error_code_name(uint32_t code)
{
    switch (code) {
    case ERROR_BAD_REQUEST: return "BAD_REQUEST";
    case ERROR_NOT_FOUND: return "NOT_FOUND";
    case ERROR_QUEUE_FULL: return "QUEUE_FULL";
    case ERROR_UNSUPPORTED: return "UNSUPPORTED";
    case ERROR_IO: return "IO";
    case ERROR_PROTOCOL: return "PROTOCOL";
    default: return "UNKNOWN";
    }
}

void print_nodes(FILE *stream, const NodeInfo *nodes, uint32_t count)
{
    if (count == 0) {
        fprintf(stream, "No workers registered.\n");
        return;
    }
    /* resource columns are shown as free/total so a busy worker is obvious at a glance */
    fprintf(stream, "%-8s %-10s %-11s %-17s %-9s %s\n", "WORKER", "STATE", "CORES",
            "RAM (MiB)", "GPUS", "JOBS");
    for (uint32_t i = 0; i < count; i++) {
        char cores[24], ram[24], gpus[24];
        snprintf(cores, sizeof(cores), "%u/%u", (unsigned)nodes[i].free.cores,
                 (unsigned)nodes[i].total.cores);
        snprintf(ram, sizeof(ram), "%u/%u", (unsigned)nodes[i].free.ram_mb,
                 (unsigned)nodes[i].total.ram_mb);
        snprintf(gpus, sizeof(gpus), "%u/%u", (unsigned)nodes[i].free.gpus,
                 (unsigned)nodes[i].total.gpus);
        fprintf(stream, "%-8u %-10s %-11s %-17s %-9s %u\n", (unsigned)nodes[i].id,
                worker_state_name(nodes[i].state), cores, ram, gpus,
                (unsigned)nodes[i].running_jobs);
    }
}

void print_status(FILE *stream, uint32_t job_id, const StatusInfo *status)
{
    fprintf(stream, "Job %u: %s", (unsigned)job_id, job_state_name(status->state));
    /* worker id 0 means the job was never placed, so there is no worker to mention */
    if (status->worker_id != 0)
        fprintf(stream, " on worker %u", (unsigned)status->worker_id);
    fprintf(stream, " (owner %s)\n", status->owner);
    if (status->reason[0] != '\0')
        fprintf(stream, "  Reason: %s\n", status->reason);
    if (!status->has_telemetry)
        return;

    const JobTelemetry *t = &status->telemetry;
    if (t->attempts > 0)
        fprintf(stream, "  Attempts: %u\n", (unsigned)t->attempts);
    /* a running job shows its live ram as in spec 5d, a finished one shows the peak it reached */
    if (status->state == JOB_RUNNING)
        fprintf(stream, "  Current RAM: %uMB / %uMB Limit (peak %uMB)\n", (unsigned)t->usage.rss_mb,
                (unsigned)t->ram_limit_mb, (unsigned)t->usage.peak_rss_mb);
    else if (t->usage.peak_rss_mb > 0)
        fprintf(stream, "  Peak RAM: %uMB / %uMB Limit\n", (unsigned)t->usage.peak_rss_mb,
                (unsigned)t->ram_limit_mb);
    /* faults and cpu time mean nothing before the job first ran, so a never started job skips them */
    if (status->state == JOB_RUNNING || t->usage.page_faults > 0 || t->usage.cpu_time_ms > 0) {
        fprintf(stream, "  Page faults: %u\n", (unsigned)t->usage.page_faults);
        fprintf(stream, "  CPU time: %u.%03us\n", (unsigned)(t->usage.cpu_time_ms / 1000u),
                (unsigned)(t->usage.cpu_time_ms % 1000u));
    }
    if (!status->has_checkpoint)
        return;
    if (status->checkpoint_number == 0) {
        fprintf(stream, "  Checkpoint: none yet\n");
        return;
    }
    /* size reads in bytes, kb or mb and age in seconds, so a reader can tell how fresh it is at a glance */
    char size[32];
    uint32_t bytes = status->checkpoint_bytes;
    if (bytes < 1024u)
        snprintf(size, sizeof(size), "%u bytes", (unsigned)bytes);
    else if (bytes < 1024u * 1024u)
        snprintf(size, sizeof(size), "%.1f KB", bytes / 1024.0);
    else
        snprintf(size, sizeof(size), "%.1f MB", bytes / (1024.0 * 1024.0));
    fprintf(stream, "  Checkpoint: #%u, %s, saved %u.%us ago\n", (unsigned)status->checkpoint_number, size,
            (unsigned)(status->checkpoint_age_ms / 1000u), (unsigned)(status->checkpoint_age_ms % 1000u / 100u));
}

void print_logs(FILE *stream, uint32_t job_id, const uint8_t *data, uint32_t length)
{
    if (length == 0) {
        fprintf(stream, "Job %u has no output yet.\n", (unsigned)job_id);
        return;
    }
    fprintf(stream, "--- output of job %u (last %u bytes) ---\n", (unsigned)job_id,
            (unsigned)length);
    /* output is binary safe, so write the raw bytes instead of treating them as a c string */
    fwrite(data, 1, length, stream);
    if (data[length - 1] != '\n')
        fputc('\n', stream);
    fprintf(stream, "--- end of output ---\n");
}

void print_submit_result(FILE *stream, const SubmitResult *result)
{
    unsigned id = (unsigned)result->job_id;
    /* a plain reply or a queued job needs nothing more than the id */
    if (!result->extended || result->state == JOB_QUEUED) {
        fprintf(stream, "Job %u submitted.\n", id);
        return;
    }
    if (result->state == JOB_CANCELLED) {
        fprintf(stream, "Job %u submitted but CANCELLED (a dependency already failed).\n", id);
        return;
    }
    if (result->state != JOB_WAITING) {
        fprintf(stream, "Job %u submitted (%s).\n", id, job_state_name(result->state));
        return;
    }
    /* waiting on one job reads as in spec 8, several are listed in order */
    fprintf(stream, "Job %u submitted (WAITING", id);
    for (uint32_t i = 0; i < result->wait_count; i++)
        fprintf(stream, "%s Job %u", i == 0 ? " on" : ",", (unsigned)result->waits_on[i]);
    fprintf(stream, ").\n");
}

/* prints crons_reply as a table, the command gets the rest of the line so long paths are not cut */
static int print_crons(FILE *stream, const Message *reply)
{
    Reader reader;
    uint32_t count;
    reader_init(&reader, reply->payload, reply->payload_length);
    if (get_list_count(&reader, CRON_ENTRY_MIN_BYTES, &count) < 0)
        return -1;
    if (count == 0) {
        if (!reader_finished(&reader))
            return -1;
        fprintf(stream, "No cron templates.\n");
        return 0;
    }
    fprintf(stream, "%-6s %-9s %-6s %-12s %s\n", "CRON", "EVERY", "RUNS", "USER", "COMMAND");
    /* each entry is read and printed in turn, a malformed one stops the table with an error */
    for (uint32_t i = 0; i < count; i++) {
        CronEntry entry;
        char every[16];
        if (get_cron_entry(&reader, &entry) < 0)
            return -1;
        snprintf(every, sizeof(every), "%us", (unsigned)entry.every_sec);
        fprintf(stream, "%-6u %-9s %-6u %-12s %s\n", (unsigned)entry.id, every, (unsigned)entry.runs,
                entry.user, entry.command);
    }
    return reader_finished(&reader) ? 0 : -1;
}

void print_error(FILE *stream, uint32_t code, const char *text)
{
    fprintf(stream, "Error (%s): %s\n", error_code_name(code), text);
}

int render_reply(FILE *stream, const Message *reply)
{
    /* each reply type has its own decoder, a decode failure means the scheduler sent something unexpected */
    switch (reply->type) {
    case MSG_SUBMIT_OK: {
        SubmitResult result;
        if (decode_submit_result(reply, &result) < 0)
            return -1;
        print_submit_result(stream, &result);
        return 0;
    }
    case MSG_CRON_OK: {
        /* a submit with -every makes a template instead of a job, its first copy starts right away */
        uint32_t template_id;
        if (decode_submit_ok(reply, &template_id) < 0)
            return -1;
        fprintf(stream, "Cron %u created, its first job starts now.\n", (unsigned)template_id);
        return 0;
    }
    case MSG_NODES_REPLY: {
        NodeInfo *nodes;
        uint32_t count;
        if (decode_nodes(reply, &nodes, &count) < 0)
            return -1;
        print_nodes(stream, nodes, count);
        free(nodes);
        return 0;
    }
    case MSG_STATUS_REPLY: {
        StatusInfo status;
        if (decode_status(reply, &status) < 0)
            return -1;
        print_status(stream, reply->job_id, &status);
        return 0;
    }
    case MSG_CRONS_REPLY:
        return print_crons(stream, reply);
    case MSG_MIGRATE_OK: {
        /* migrate_ok is the old worker id and the checkpoint the job will resume from, 0 means none yet */
        Reader reader;
        reader_init(&reader, reply->payload, reply->payload_length);
        uint32_t worker = get_u32(&reader);
        uint32_t checkpoint = get_u32(&reader);
        if (!reader_finished(&reader))
            return -1;
        fprintf(stream, "Migrating Job %u off Worker %u. ", (unsigned)reply->job_id, (unsigned)worker);
        if (checkpoint != 0)
            fprintf(stream, "It will resume from checkpoint #%u.\n", (unsigned)checkpoint);
        else
            fprintf(stream, "It has no checkpoint yet, so it will restart from the beginning.\n");
        return 0;
    }
    case MSG_CANCEL_CRON_OK:
        /* the reply is empty, the template id comes back in the header */
        if (reply->payload_length != 0 || reply->job_id == 0)
            return -1;
        fprintf(stream, "Cron %u cancelled.\n", (unsigned)reply->job_id);
        return 0;
    case MSG_CANCEL_OK:
        /* cancel_ok is empty, the job id comes from the header the scheduler echoed */
        if (reply->payload_length != 0 || reply->job_id == 0)
            return -1;
        fprintf(stream, "Job %u cancelled.\n", (unsigned)reply->job_id);
        return 0;
    case MSG_LOGS_REPLY: {
        const uint8_t *data;
        uint32_t length;
        if (decode_logs(reply, &data, &length) < 0)
            return -1;
        print_logs(stream, reply->job_id, data, length);
        return 0;
    }
    case MSG_ERROR: {
        uint32_t code;
        char text[CLIENT_TEXT_MAX];
        if (decode_error(reply, &code, text, sizeof(text)) < 0)
            return -1;
        print_error(stream, code, text);
        return 0;
    }
    default:
        return -1;
    }
}
