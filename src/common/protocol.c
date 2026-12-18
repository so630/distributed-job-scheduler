#include "../../include/protocol.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

static int writer_room(Writer *writer, size_t length)
{
    if (writer->error != 0)
        return 0;
    if (length > writer->capacity - writer->position) {
        writer->error = EMSGSIZE;
        return 0;
    }
    return 1;
}

static int reader_room(Reader *reader, size_t length)
{
    if (reader->error != 0)
        return 0;
    if (length > reader->length - reader->position) {
        reader->error = EPROTO;
        return 0;
    }
    return 1;
}

void writer_init(Writer *writer, void *data, size_t capacity)
{
    *writer = (Writer){data, capacity, 0, data == NULL && capacity != 0 ? EINVAL : 0};
}

void put_u32(Writer *writer, uint32_t value)
{
    if (!writer_room(writer, 4))
        return;
    for (size_t i = 0; i < 4; ++i)
        writer->data[writer->position++] = (uint8_t)(value >> (24u - 8u * i));
}

void put_u64(Writer *writer, uint64_t value)
{
    put_u32(writer, (uint32_t)(value >> 32u));
    put_u32(writer, (uint32_t)value);
}

void put_blob(Writer *writer, const void *data, uint32_t length)
{
    if (data == NULL && length != 0) {
        writer->error = EINVAL;
        return;
    }
    put_u32(writer, length);
    if (!writer_room(writer, length))
        return;
    if (length != 0)
        memcpy(writer->data + writer->position, data, length);
    writer->position += length;
}

void put_string(Writer *writer, const char *value)
{
    if (value == NULL) {
        writer->error = EINVAL;
        return;
    }
    size_t length = strlen(value);
    if (length > UINT32_MAX) {
        writer->error = EMSGSIZE;
        return;
    }
    put_blob(writer, value, (uint32_t)length);
}

void put_resources(Writer *writer, const Resources *resources)
{
    put_u32(writer, resources->cores);
    put_u32(writer, resources->ram_mb);
    put_u32(writer, resources->gpus);
}

void put_job_spec(Writer *writer, const JobSpec *spec)
{
    put_string(writer, spec->executable);
    put_resources(writer, &spec->resources);
    put_u32(writer, spec->time_limit_sec);
    put_u32(writer, spec->priority);
}

void put_resource_usage(Writer *writer, const ResourceUsage *usage)
{
    put_u32(writer, usage->rss_mb);
    put_u32(writer, usage->peak_rss_mb);
    put_u32(writer, usage->page_faults);
    put_u32(writer, usage->cpu_time_ms);
}

void put_heartbeat(Writer *writer, uint32_t cpu_load, uint32_t running_jobs,
                   const HeartbeatJob *jobs, uint32_t count)
{
    put_u32(writer, cpu_load);
    put_u32(writer, running_jobs);
    put_u32(writer, count);
    /* each job is its id followed by its usage, in the order the worker lists them */
    for (uint32_t i = 0; i < count; ++i) {
        put_u32(writer, jobs[i].job_id);
        put_resource_usage(writer, &jobs[i].usage);
    }
}

void put_job_telemetry(Writer *writer, const JobTelemetry *telemetry)
{
    put_u32(writer, telemetry->attempts);
    put_resource_usage(writer, &telemetry->usage);
    put_u32(writer, telemetry->ram_limit_mb);
}

int submit_options_used(const SubmitOptions *options)
{
    return options->group != 0 || options->preemptible != 0 || options->every_sec != 0 ||
           options->depends_on[0] != '\0';
}

void put_submit_options(Writer *writer, const SubmitOptions *options)
{
    put_u32(writer, options->group);
    put_u32(writer, options->preemptible);
    put_u32(writer, options->every_sec);
    put_string(writer, options->depends_on);
}

void put_submit_result(Writer *writer, const SubmitResult *result)
{
    put_u32(writer, result->job_id);
    put_u32(writer, result->state);
    put_u32(writer, result->wait_count);
    for (uint32_t i = 0; i < result->wait_count && i < SUBMIT_WAITS_MAX; ++i)
        put_u32(writer, result->waits_on[i]);
}

void put_cron_entry(Writer *writer, const CronEntry *entry)
{
    put_u32(writer, entry->id);
    put_u32(writer, entry->every_sec);
    put_u32(writer, entry->runs);
    put_string(writer, entry->user);
    put_string(writer, entry->command);
}

void put_cache_info(Writer *writer, const CacheInfo *info)
{
    put_string(writer, info->hash);
    put_u32(writer, info->cached);
}

void reader_init(Reader *reader, const void *data, size_t length)
{
    *reader = (Reader){data, length, 0, data == NULL && length != 0 ? EINVAL : 0};
}

uint32_t get_u32(Reader *reader)
{
    uint32_t value = 0;
    if (!reader_room(reader, 4))
        return 0;
    for (size_t i = 0; i < 4; ++i)
        value = (value << 8u) | reader->data[reader->position++];
    return value;
}

uint64_t get_u64(Reader *reader)
{
    uint64_t high = get_u32(reader);
    uint64_t low = get_u32(reader);
    return (high << 32u) | low;
}

int get_blob(Reader *reader, const uint8_t **data, uint32_t *length)
{
    uint32_t size = get_u32(reader);
    if (!reader_room(reader, size))
        return -1;
    *data = reader->data + reader->position;
    *length = size;
    reader->position += size;
    return 0;
}

int get_string(Reader *reader, char *out, size_t capacity)
{
    const uint8_t *data;
    uint32_t length;
    if (get_blob(reader, &data, &length) < 0)
        return -1;
    if (out == NULL || length >= capacity || memchr(data, '\0', length) != NULL) {
        reader->error = EPROTO;
        return -1;
    }
    if (length != 0)
        memcpy(out, data, length);
    out[length] = '\0';
    return 0;
}

int get_resources(Reader *reader, Resources *out)
{
    out->cores = get_u32(reader);
    out->ram_mb = get_u32(reader);
    out->gpus = get_u32(reader);
    return reader->error == 0 ? 0 : -1;
}

int get_job_spec(Reader *reader, JobSpec *out)
{
    memset(out, 0, sizeof(*out));
    if (get_string(reader, out->executable, sizeof(out->executable)) < 0)
        return -1;
    get_resources(reader, &out->resources);
    out->time_limit_sec = get_u32(reader);
    out->priority = get_u32(reader);
    return reader->error == 0 ? 0 : -1;
}

int get_resource_usage(Reader *reader, ResourceUsage *out)
{
    out->rss_mb = get_u32(reader);
    out->peak_rss_mb = get_u32(reader);
    out->page_faults = get_u32(reader);
    out->cpu_time_ms = get_u32(reader);
    return reader->error == 0 ? 0 : -1;
}

int get_heartbeat_header(Reader *reader, uint32_t *cpu_load, uint32_t *running_jobs, uint32_t *count)
{
    *cpu_load = get_u32(reader);
    *running_jobs = get_u32(reader);
    *count = get_u32(reader);
    if (reader->error != 0)
        return -1;
    /* the jobs must fill the rest exactly, so a bogus count is refused before the caller loops on it */
    if ((uint64_t)*count * HEARTBEAT_JOB_BYTES != reader->length - reader->position) {
        reader->error = EPROTO;
        return -1;
    }
    return 0;
}

int get_heartbeat_job(Reader *reader, HeartbeatJob *out)
{
    out->job_id = get_u32(reader);
    return get_resource_usage(reader, &out->usage);
}

int get_job_telemetry(Reader *reader, JobTelemetry *out)
{
    out->attempts = get_u32(reader);
    get_resource_usage(reader, &out->usage);
    out->ram_limit_mb = get_u32(reader);
    return reader->error == 0 ? 0 : -1;
}

int get_submit_options(Reader *reader, SubmitOptions *out)
{
    memset(out, 0, sizeof(*out));
    /* nothing after the jobspec is a milestone 2 submit, so every option stays at its default */
    if (reader->error == 0 && reader->position == reader->length)
        return 0;
    out->group = get_u32(reader);
    out->preemptible = get_u32(reader);
    out->every_sec = get_u32(reader);
    if (get_string(reader, out->depends_on, sizeof(out->depends_on)) < 0)
        return -1;
    if (out->preemptible > 1) {
        reader->error = EPROTO;
        return -1;
    }
    return 0;
}

int get_submit_result(Reader *reader, SubmitResult *out)
{
    memset(out, 0, sizeof(*out));
    out->job_id = get_u32(reader);
    out->state = JOB_QUEUED;
    if (reader->error != 0)
        return -1;
    if (reader->position == reader->length)
        return 0;
    out->extended = 1;
    out->state = get_u32(reader);
    out->wait_count = get_u32(reader);
    /* the id list must fill the rest exactly and fit the array, checked before reading it */
    if (reader->error != 0 || out->wait_count > SUBMIT_WAITS_MAX ||
        (uint64_t)out->wait_count * 4u != reader->length - reader->position) {
        reader->error = EPROTO;
        return -1;
    }
    for (uint32_t i = 0; i < out->wait_count; ++i)
        out->waits_on[i] = get_u32(reader);
    return reader->error == 0 ? 0 : -1;
}

int get_cron_entry(Reader *reader, CronEntry *out)
{
    out->id = get_u32(reader);
    out->every_sec = get_u32(reader);
    out->runs = get_u32(reader);
    if (get_string(reader, out->user, sizeof(out->user)) < 0 ||
        get_string(reader, out->command, sizeof(out->command)) < 0)
        return -1;
    return 0;
}

int get_list_count(Reader *reader, uint32_t min_entry_bytes, uint32_t *count)
{
    *count = get_u32(reader);
    if (reader->error != 0)
        return -1;
    /* each entry needs at least min_entry_bytes, so a larger count can only be corrupt */
    if ((uint64_t)*count * min_entry_bytes > reader->length - reader->position) {
        reader->error = EPROTO;
        return -1;
    }
    return 0;
}

int get_cache_info(Reader *reader, CacheInfo *out)
{
    memset(out, 0, sizeof(*out));
    if (get_string(reader, out->hash, sizeof(out->hash)) < 0)
        return -1;
    out->cached = get_u32(reader);
    if (reader->error == 0 && out->cached > 1)
        reader->error = EPROTO;
    return reader->error == 0 ? 0 : -1;
}

int reader_finished(const Reader *reader)
{
    return reader->error == 0 && reader->position == reader->length;
}

void message_free(Message *message)
{
    free(message->payload);
    memset(message, 0, sizeof(*message));
}
