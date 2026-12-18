#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE
#endif

#include "runtime.h"
#include "../../include/log.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define HEARTBEAT_INTERVAL_MS 2000
#define HEARTBEAT_HEADER_BYTES 12u
#define HEARTBEAT_JOB_BYTES 20u
#define BYTES_PER_MIB UINT64_C(1048576)

uint32_t worker_metric_u32(uint64_t value)
{
    if (value > UINT32_MAX)
        return UINT32_MAX;
    return (uint32_t)value;
}

uint32_t worker_memory_mb(uint64_t bytes)
{
    uint64_t megabytes = bytes / BYTES_PER_MIB;
    if (bytes % BYTES_PER_MIB != 0)
        megabytes++;
    return worker_metric_u32(megabytes);
}

int worker_cpu_load(void)
{
    double load;
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    if (cores <= 0 || getloadavg(&load, 1) != 1) {
        errno = EIO;
        return -1;
    }
    double percent = load / (double)cores * 100;
    if (percent >= 100)
        return 100;
    if (percent <= 0)
        return 0;
    return (int)percent;
}

int worker_send_heartbeat(WorkerSession *session)
{
    int load = worker_cpu_load();
    if (load < 0)
        return -1;
    pthread_mutex_lock(&session->lock);
    size_t count = 0;
    uint32_t running = 0;
    for (WorkerTask *task = session->jobs; task != NULL; task = task->next) {
        if (task->job.pid > 0)
            running++;
        if (task->job.pid > 0 || task->job.exited)
            count++;
    }
    if (count > (MAX_PAYLOAD_BYTES - HEARTBEAT_HEADER_BYTES) / HEARTBEAT_JOB_BYTES) {
        pthread_mutex_unlock(&session->lock);
        errno = EMSGSIZE;
        return -1;
    }
    size_t size = HEARTBEAT_HEADER_BYTES + count * HEARTBEAT_JOB_BYTES;
    uint8_t *payload = malloc(size);
    if (payload == NULL) {
        pthread_mutex_unlock(&session->lock);
        return -1;
    }
    Writer writer;
    writer_init(&writer, payload, size);
    put_u32(&writer, (uint32_t)load);
    put_u32(&writer, running);
    put_u32(&writer, (uint32_t)count);
    for (WorkerTask *task = session->jobs; task != NULL; task = task->next) {
        WorkerJob *job = &task->job;
        if (job->pid <= 0 && !job->exited)
            continue;
        put_u32(&writer, job->id);
        put_u32(&writer, worker_memory_mb(job->stats.resident_bytes));
        put_u32(&writer, worker_memory_mb(job->stats.peak_resident_bytes));
        put_u32(&writer, worker_metric_u32(job->stats.page_faults));
        put_u32(&writer, worker_metric_u32(job->stats.cpu_time_ms));
    }
    pthread_mutex_unlock(&session->lock);
    Message message = {0};
    message.type = MSG_HEARTBEAT;
    message.payload = payload;
    message.payload_length = (uint32_t)writer.position;
    int status = worker_send_message(session, &message);
    int error = errno;
    free(payload);
    errno = error;
    return status;
}

void *worker_heartbeat_thread(void *argument)
{
    WorkerSession *session = argument;
    int64_t next = worker_time_ms();
    for (;;) {
        pthread_mutex_lock(&session->lock);
        int stopping = session->stopping;
        pthread_mutex_unlock(&session->lock);
        if (stopping)
            return NULL;
        int64_t now = worker_time_ms();
        if (now < 0 || (now >= next && worker_send_heartbeat(session) < 0)) {
            log_line("WORKER", session->connection->worker_id, "Cannot send heartbeat: %s",
                     strerror(errno));
            worker_connection_failed(session);
            return NULL;
        }
        if (now >= next)
            next = now + HEARTBEAT_INTERVAL_MS;
        struct timespec delay = {0, 100000000};
        while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {
        }
    }
}
