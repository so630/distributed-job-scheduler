#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE
#endif

#include "runtime.h"
#include "cache.h"
#include "../../include/log.h"
#include "../../include/net.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <signal.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>

void *worker_monitor_jobs(void *argument)
{
    WorkerSession *session = argument;
    for (;;) {
        int64_t now = worker_time_ms();
        if (now < 0) {
            worker_connection_failed(session);
            return NULL;
        }
        pthread_mutex_lock(&session->lock);
        int stopping = session->stopping;
        for (WorkerTask *task = session->jobs; task != NULL; task = task->next) {
            WorkerJob *job = &task->job;
            if (job->pid <= 0)
                continue;
            worker_read_stats(job->pid, &job->stats);
            struct rusage usage = {0};
            pid_t finished = wait4(job->pid, &job->status, WNOHANG, &usage);
            if (finished == job->pid || (finished < 0 && errno != EINTR)) {
                if (finished < 0)
                    job->wait_error = errno;
                else
                    worker_final_stats(&job->stats, &usage);
                job->pid = 0;
                job->exited = 1;
                continue;
            }
            if (job->cancelled && job->kill_deadline > 0 && now >= job->kill_deadline) {
                if (kill(-job->pid, SIGKILL) < 0)
                    kill(job->pid, SIGKILL);
                job->kill_deadline = 0;
                job->stop_signal = SIGKILL;
            }
            if (job->limit != 0)
                continue;
            if (now >= job->deadline)
                job->limit = RESULT_TIMEOUT;
#ifdef __APPLE__
            if (job->limit == 0) {
                if (job->stats.resident_bytes > (uint64_t)job->spec.resources.ram_mb * 1024 * 1024)
                    job->limit = RESULT_SIGNALED;
            }
#endif
            if (job->limit != 0 && kill(-job->pid, SIGKILL) < 0)
                kill(job->pid, SIGKILL);
        }
        pthread_mutex_unlock(&session->lock);
        if (stopping)
            return NULL;
        struct timespec delay = {0, 100000000};
        while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {
        }
    }
}

void worker_connection_failed(WorkerSession *session)
{
    pthread_mutex_lock(&session->lock);
    session->failed = 1;
    pthread_cond_broadcast(&session->idle);
    pthread_mutex_unlock(&session->lock);
    shutdown(session->connection->fd, SHUT_RDWR);
}

int worker_send_message(WorkerSession *session, const Message *message)
{
    int status = send_message(session->connection->fd, message, &session->send_lock);
    if (status < 0) {
        int error = errno;
        worker_connection_failed(session);
        errno = error;
    }
    return status;
}

int worker_send_job_error(WorkerSession *session, const Message *request, int error)
{
    uint8_t payload[256];
    Writer writer;
    writer_init(&writer, payload, sizeof(payload));
    put_u32(&writer, ERROR_BAD_REQUEST);
    put_string(&writer, strerror(error));
    Message reply = {0};
    reply.type = MSG_ERROR;
    reply.job_id = request->job_id;
    reply.request_id = request->request_id;
    reply.payload = payload;
    reply.payload_length = (uint32_t)writer.position;
    return worker_send_message(session, &reply);
}

int worker_send_result(WorkerSession *session, const WorkerJob *job, const JobResult *result)
{
    uint8_t payload[256];
    Writer writer;
    writer_init(&writer, payload, sizeof(payload));
    put_u32(&writer, result->kind);
    put_u32(&writer, result->code);
    put_string(&writer, result->reason);
    if (writer.error != 0) {
        errno = writer.error;
        return -1;
    }
    Message reply = {0};
    reply.type = MSG_JOB_RESULT;
    reply.job_id = job->id;
    reply.request_id = job->request_id;
    reply.payload = payload;
    reply.payload_length = (uint32_t)writer.position;
    return worker_send_message(session, &reply);
}

void worker_release_resources(WorkerTask *task)
{
    WorkerSession *session = task->session;
    pthread_mutex_lock(&session->lock);
    if (task->reserved) {
        session->available.cores += task->job.spec.resources.cores;
        session->available.ram_mb += task->job.spec.resources.ram_mb;
        session->available.gpus += task->job.spec.resources.gpus;
        task->reserved = 0;
        pthread_cond_broadcast(&session->idle);
    }
    pthread_mutex_unlock(&session->lock);
}

void worker_finish_task(WorkerTask *task)
{
    WorkerSession *session = task->session;
    int error = errno;
    if (worker_cleanup_job(&task->job) < 0)
        log_line("WORKER", session->connection->worker_id, "Cannot fully remove %s: %s",
                 task->job.directory, strerror(errno));
    worker_cache_release(session, &task->job);
    worker_release_resources(task);
    pthread_mutex_lock(&session->lock);
    WorkerTask **position = &session->jobs;
    while (*position != NULL && *position != task)
        position = &(*position)->next;
    if (*position == task) {
        *position = task->next;
        session->job_count--;
    }
    free(task);
    pthread_cond_signal(&session->idle);
    pthread_mutex_unlock(&session->lock);
    errno = error;
}

int worker_cancel_job(WorkerSession *session, const Message *message)
{
    if (message->job_id == 0 || (message->payload_length != 0 && message->payload_length != 4))
        return worker_send_job_error(session, message, EINVAL);
    uint32_t grace = 0;
    int graceful = message->payload_length == 4;
    if (graceful) {
        Reader reader;
        reader_init(&reader, message->payload, message->payload_length);
        grace = get_u32(&reader);
    }
    int64_t now = graceful ? worker_time_ms() : 0;
    if (now < 0)
        return worker_send_job_error(session, message, errno);
    int error = 0;
    WorkerTask *pending = NULL;
    pthread_mutex_lock(&session->lock);
    for (WorkerTask *task = session->jobs; task != NULL; task = task->next) {
        WorkerJob *job = &task->job;
        if (job->id != message->job_id || job->request_id != message->request_id)
            continue;
        if (!job->exited && job->limit == 0 && (!job->cancelled || !graceful)) {
            int stop_signal = graceful ? SIGTERM : SIGKILL;
            int stopped = job->pid <= 0 || kill(-job->pid, stop_signal) == 0 ||
                          kill(job->pid, stop_signal) == 0;
            if (stopped) {
                job->cancelled = 1;
                job->graceful_stop = graceful;
                job->stop_signal = stop_signal;
                job->kill_deadline = graceful ? now + (int64_t)grace * 1000 : 0;
                if (job->cache_waiting) {
                    job->cache_waiting = 0;
                    pending = task;
                }
            } else if (errno != ESRCH)
                error = errno;
        }
        break;
    }
    pthread_mutex_unlock(&session->lock);
    if (pending != NULL) {
        JobResult result = {RESULT_SIGNALED, (uint32_t)(graceful ? SIGTERM : SIGKILL), ""};
        snprintf(result.reason, sizeof(result.reason), "%s", graceful ? "Stopped by scheduler" : "cancelled");
        worker_release_resources(pending);
        int status = worker_send_result(session, &pending->job, &result);
        worker_finish_task(pending);
        return status;
    }
    if (error != 0)
        return worker_send_job_error(session, message, error);
    return 0;
}

void *worker_job_thread(void *argument)
{
    WorkerTask *task = argument;
    WorkerSession *session = task->session;
    JobResult result;
    int status = worker_execute_job(session, &task->job, &result);
    if (status < 0 && result.kind != RESULT_SETUP_FAILED) {
        int error = errno;
        log_line("WORKER", session->connection->worker_id, "Job %u stopped: %s",
                 (unsigned)task->job.id, strerror(error));
        worker_connection_failed(session);
        worker_finish_task(task);
        return NULL;
    }
    if (status < 0) {
        result.code = (uint32_t)errno;
        snprintf(result.reason, sizeof(result.reason), "Cannot start job: %s", strerror(errno));
    }
    status = worker_send_output(session, &task->job);
    if (status == 0)
        status = worker_send_checkpoint(session, &task->job);
    if (status == 0)
        status = worker_send_heartbeat(session);
    if (status == 0) {
        worker_release_resources(task);
        status = worker_send_result(session, &task->job, &result);
    }
    if (status < 0)
        worker_connection_failed(session);
    if (result.kind == RESULT_EXITED && result.code == 0)
        log_line("WORKER", session->connection->worker_id, "Job %u COMPLETED",
                 (unsigned)task->job.id);
    else
        log_line("WORKER", session->connection->worker_id, "Job %u FAILED: %s",
                 (unsigned)task->job.id, result.reason);
    worker_finish_task(task);
    return NULL;
}

int worker_reserve_job(WorkerSession *session, WorkerTask *task)
{
    pthread_mutex_lock(&session->lock);
    int error = session->draining && session->drain_confirmed ? EBUSY : 0;
    for (WorkerTask *running = session->jobs; running != NULL; running = running->next) {
        if (running->job.id == task->job.id) {
            error = EEXIST;
            break;
        }
    }
    Resources needed = task->job.spec.resources;
    while (error == 0 && (needed.cores > session->available.cores ||
                         needed.ram_mb > session->available.ram_mb ||
                         needed.gpus > session->available.gpus)) {
        Resources freeing = session->available;
        for (WorkerTask *running = session->jobs; running != NULL; running = running->next) {
            if (running->reserved && running->job.cancelled) {
                freeing.cores += running->job.spec.resources.cores;
                freeing.ram_mb += running->job.spec.resources.ram_mb;
                freeing.gpus += running->job.spec.resources.gpus;
            }
        }
        if (session->failed)
            error = ECONNRESET;
        else if (needed.cores > freeing.cores || needed.ram_mb > freeing.ram_mb ||
                 needed.gpus > freeing.gpus)
            error = ENOSPC;
        else
            pthread_cond_wait(&session->idle, &session->lock);
    }
    if (error == 0) {
        session->available.cores -= needed.cores;
        session->available.ram_mb -= needed.ram_mb;
        session->available.gpus -= needed.gpus;
        task->reserved = 1;
        task->next = session->jobs;
        session->jobs = task;
        session->job_count++;
    }
    pthread_mutex_unlock(&session->lock);
    if (error != 0) {
        errno = error;
        return -1;
    }
    return 0;
}

int worker_prepare_task(WorkerSession *session, WorkerTask *task, Message *first)
{
    int status = worker_prepare_job(session, &task->job, first);
    if (status > 0)
        return 0;
    if (status < 0) {
        int error = errno;
        int complete = task->job.transfer_complete;
        JobResult result = {RESULT_SETUP_FAILED, (uint32_t)error, ""};
        snprintf(result.reason, sizeof(result.reason), "Job preparation failed: %s", strerror(error));
        worker_release_resources(task);
        status = worker_send_result(session, &task->job, &result);
        worker_finish_task(task);
        errno = error;
        return complete ? status : -1;
    }
    uint32_t job_id = task->job.id;
    pthread_t thread;
    int error = pthread_create(&thread, NULL, worker_job_thread, task);
    if (error != 0) {
        JobResult result = {RESULT_SETUP_FAILED, (uint32_t)error, ""};
        snprintf(result.reason, sizeof(result.reason), "Cannot start job thread: %s", strerror(error));
        worker_release_resources(task);
        int status = worker_send_result(session, &task->job, &result);
        worker_finish_task(task);
        return status;
    }
    pthread_detach(thread);
    pthread_mutex_lock(&session->lock);
    for (;;) {
        WorkerTask *starting = session->jobs;
        while (starting != NULL && starting->job.id != job_id)
            starting = starting->next;
        if (starting == NULL || starting->job.pid > 0 || starting->job.exited)
            break;
        pthread_cond_wait(&session->idle, &session->lock);
    }
    pthread_mutex_unlock(&session->lock);
    return 0;
}

int worker_start_job(WorkerSession *session, const Message *message, const Resources *capacity)
{
    WorkerTask *task = calloc(1, sizeof(*task));
    if (task == NULL)
        return -1;
    task->session = session;
    int status = worker_read_job(message, capacity, &task->job);
    if (status < 0) {
        int error = errno;
        worker_send_job_error(session, message, error);
        worker_cleanup_job(&task->job);
        free(task);
        errno = error;
        return -1;
    }
    log_line("WORKER", session->connection->worker_id, "Job %u ASSIGNED, preparing executable",
             (unsigned)task->job.id);
    if (worker_reserve_job(session, task) < 0) {
        int error = errno;
        status = worker_receive_executable(session, -1, &task->job, NULL);
        int complete = task->job.transfer_complete;
        if (status < 0 && !complete)
            error = errno;
        JobResult result = {RESULT_SETUP_FAILED, (uint32_t)error, ""};
        snprintf(result.reason, sizeof(result.reason), "Job cannot be assigned: %s", strerror(error));
        status = worker_send_result(session, &task->job, &result);
        worker_finish_task(task);
        errno = error;
        return complete ? status : -1;
    }
    return worker_prepare_task(session, task, NULL);
}

int worker_resume_file(WorkerSession *session, Message *message)
{
    WorkerTask *pending = NULL;
    pthread_mutex_lock(&session->lock);
    for (WorkerTask *task = session->jobs; task != NULL; task = task->next) {
        if (task->job.id == message->job_id && task->job.request_id == message->request_id &&
            task->job.cache_waiting) {
            pending = task;
            task->job.cache_waiting = 0;
            task->job.cached = 0;
            task->job.transfer_complete = 0;
            break;
        }
    }
    pthread_mutex_unlock(&session->lock);
    if (pending == NULL) {
        errno = EPROTO;
        return -1;
    }
    return worker_prepare_task(session, pending, message);
}

int worker_wait(const WorkerConnection *connection, const Resources *capacity,
                int cache_fd, uint64_t cache_limit_bytes)
{
    WorkerSession session = {0};
    session.connection = connection;
    session.cache_fd = cache_fd;
    session.cache_limit_bytes = cache_limit_bytes;
    session.available = *capacity;
    if (worker_execution_user(&session.user, &session.group) < 0)
        return -1;
    int error = pthread_mutex_init(&session.lock, NULL);
    if (error != 0) {
        errno = error;
        return -1;
    }
    error = pthread_mutex_init(&session.send_lock, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&session.lock);
        errno = error;
        return -1;
    }
    error = pthread_mutex_init(&session.spawn_lock, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&session.send_lock);
        pthread_mutex_destroy(&session.lock);
        errno = error;
        return -1;
    }
    error = pthread_mutex_init(&session.cache_lock, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&session.spawn_lock);
        pthread_mutex_destroy(&session.send_lock);
        pthread_mutex_destroy(&session.lock);
        errno = error;
        return -1;
    }
    error = pthread_mutex_init(&session.inventory_lock, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&session.cache_lock);
        pthread_mutex_destroy(&session.spawn_lock);
        pthread_mutex_destroy(&session.send_lock);
        pthread_mutex_destroy(&session.lock);
        errno = error;
        return -1;
    }
    error = pthread_cond_init(&session.idle, NULL);
    if (error != 0) {
        pthread_mutex_destroy(&session.inventory_lock);
        pthread_mutex_destroy(&session.cache_lock);
        pthread_mutex_destroy(&session.spawn_lock);
        pthread_mutex_destroy(&session.send_lock);
        pthread_mutex_destroy(&session.lock);
        errno = error;
        return -1;
    }
    if (worker_cache_trim(&session) < 0)
        log_line("WORKER", connection->worker_id, "Cannot trim executable cache: %s", strerror(errno));
    struct timeval timeout = {10, 0};
    int status = setsockopt(connection->fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    pthread_t monitor;
    pthread_t heartbeat;
    pthread_t control;
    int monitor_started = 0;
    int heartbeat_started = 0;
    int control_started = 0;
    if (status == 0) {
        error = pthread_create(&monitor, NULL, worker_monitor_jobs, &session);
        if (error != 0) {
            errno = error;
            status = -1;
        } else
            monitor_started = 1;
    }
    if (status == 0) {
        error = pthread_create(&heartbeat, NULL, worker_heartbeat_thread, &session);
        if (error != 0) {
            errno = error;
            status = -1;
        } else
            heartbeat_started = 1;
    }
    if (status == 0)
        status = worker_cache_send_list(&session, 0);
    if (status == 0) {
        error = pthread_create(&control, NULL, worker_control_thread, &session);
        if (error != 0) {
            errno = error;
            status = -1;
        } else
            control_started = 1;
    }
    while (status == 0) {
        Message message;
        int received = recv_message(connection->fd, &message);
        if (received <= 0) {
            if (received == 0)
                errno = ECONNRESET;
            break;
        }
        if (message.type == MSG_JOB_ASSIGN)
            status = worker_start_job(&session, &message, capacity);
        else if (message.type == MSG_KILL_JOB)
            status = worker_cancel_job(&session, &message);
        else if (message.type == MSG_FILE_CHUNK || message.type == MSG_FILE_END)
            status = worker_resume_file(&session, &message);
        else if (message.type == MSG_DRAIN) {
            pthread_mutex_lock(&session.lock);
            if (session.draining && message.request_id == DRAIN_REQUEST_ID &&
                message.job_id == 0 && message.payload_length == 0)
                session.drain_confirmed = 1;
            else {
                errno = EPROTO;
                status = -1;
            }
            pthread_mutex_unlock(&session.lock);
        } else {
            errno = EPROTO;
            status = -1;
        }
        error = errno;
        message_free(&message);
        errno = error;
    }
    error = errno;
    pthread_mutex_lock(&session.lock);
    int drained = session.drained && !session.failed;
    session.failed = !drained;
    pthread_mutex_unlock(&session.lock);
    shutdown(connection->fd, SHUT_RDWR);
    for (;;) {
        WorkerTask *pending = NULL;
        pthread_mutex_lock(&session.lock);
        for (WorkerTask *task = session.jobs; task != NULL; task = task->next) {
            if (task->job.cache_waiting) {
                task->job.cache_waiting = 0;
                pending = task;
                break;
            }
        }
        pthread_mutex_unlock(&session.lock);
        if (pending == NULL)
            break;
        worker_finish_task(pending);
    }
    pthread_mutex_lock(&session.lock);
    while (session.job_count != 0)
        pthread_cond_wait(&session.idle, &session.lock);
    session.stopping = 1;
    pthread_mutex_unlock(&session.lock);
    if (monitor_started)
        pthread_join(monitor, NULL);
    if (heartbeat_started)
        pthread_join(heartbeat, NULL);
    if (control_started)
        pthread_join(control, NULL);
    pthread_cond_destroy(&session.idle);
    pthread_mutex_destroy(&session.inventory_lock);
    pthread_mutex_destroy(&session.cache_lock);
    pthread_mutex_destroy(&session.spawn_lock);
    pthread_mutex_destroy(&session.send_lock);
    pthread_mutex_destroy(&session.lock);
    errno = error;
    return drained ? 0 : -1;
}
