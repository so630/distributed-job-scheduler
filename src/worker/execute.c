#ifndef _DEFAULT_SOURCE
#define _DEFAULT_SOURCE
#endif
#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE
#endif

#include "runtime.h"
#include "cache.h"
#include "../../include/log.h"

#include <errno.h>
#include <fcntl.h>
#include <grp.h>
#include <poll.h>
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define PROCESS_LIMIT 64
#define JOB_CHECK_MS 100
#define OUTPUT_INTERVAL_MS 500

int64_t worker_time_ms(void)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) < 0)
        return -1;
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

typedef struct {
    int code;
    int exec_failed;
} StartError;

void worker_setup_failed(int error_pipe, int error, int exec_failed)
{
    StartError failure = {error, exec_failed};
    size_t sent = 0;
    while (sent < sizeof(failure)) {
        ssize_t count = write(error_pipe, (char *)&failure + sent, sizeof(failure) - sent);
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0)
            break;
        sent += (size_t)count;
    }
    _exit(127);
}

int worker_set_limit(int resource, uint64_t soft, uint64_t hard)
{
    struct rlimit limit;
    limit.rlim_cur = (rlim_t)soft;
    limit.rlim_max = (rlim_t)hard;
    if ((uint64_t)limit.rlim_cur != soft || (uint64_t)limit.rlim_max != hard) {
        errno = EOVERFLOW;
        return -1;
    }
    return setrlimit(resource, &limit);
}

void worker_run_child(int scheduler_fd, const WorkerJob *job, int output,
                      int error_pipe, uid_t user, gid_t group)
{
    close(scheduler_fd);
    if (setpgid(0, 0) < 0 || fchdir(job->directory_fd) < 0 ||
        dup2(output, STDOUT_FILENO) < 0 || dup2(output, STDERR_FILENO) < 0)
        worker_setup_failed(error_pipe, errno, 0);
    if (output > STDERR_FILENO)
        close(output);

    int input = open("/dev/null", O_RDONLY);
    if (input < 0 || dup2(input, STDIN_FILENO) < 0)
        worker_setup_failed(error_pipe, errno, 0);
    if (input > STDERR_FILENO)
        close(input);

    if (geteuid() == 0) {
        if (fchown(job->directory_fd, user, group) < 0 ||
            chown("output.log", user, group) < 0 ||
            (job->kind == EXEC_TRANSFER && chown("program", user, group) < 0) ||
            fchown(job->checkpoint_fd, user, group) < 0 ||
            (job->checkpoint_length > 0 &&
             fchownat(job->checkpoint_fd, "state", user, group, AT_SYMLINK_NOFOLLOW) < 0) ||
            setgroups(0, NULL) < 0 || setgid(group) < 0 || setuid(user) < 0)
            worker_setup_failed(error_pipe, errno, 0);
    }
    close(job->directory_fd);
    close(job->checkpoint_fd);
    char checkpoint_directory[160];
    snprintf(checkpoint_directory, sizeof(checkpoint_directory), "%s/checkpoint", job->directory);
    if (setenv("OSN_CHECKPOINT_DIR", checkpoint_directory, 1) < 0)
        worker_setup_failed(error_pipe, errno, 0);

    uint64_t seconds = job->spec.time_limit_sec;
    uint64_t memory_bytes = (uint64_t)job->spec.resources.ram_mb * 1024 * 1024;
    if (worker_set_limit(RLIMIT_CPU, seconds, seconds + 1) < 0 ||
        worker_set_limit(RLIMIT_AS, memory_bytes, memory_bytes) < 0 ||
        worker_set_limit(RLIMIT_NPROC, PROCESS_LIMIT, PROCESS_LIMIT) < 0)
        worker_setup_failed(error_pipe, errno, 0);

    struct sigaction action = {0};
    action.sa_handler = SIG_DFL;
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGPIPE, &action, NULL) < 0)
        worker_setup_failed(error_pipe, errno, 0);

    char *program = (char *)job->spec.executable;
    if (job->kind == EXEC_TRANSFER)
        program = "./program";
    char *arguments[] = {program, NULL};
    execvp(program, arguments);
    worker_setup_failed(error_pipe, errno, 1);
}

void worker_stop_job(WorkerSession *session, WorkerJob *job, pid_t child)
{
    pthread_mutex_lock(&session->lock);
    int exited = job->exited;
    job->pid = 0;
    if (!exited && kill(-child, SIGKILL) < 0)
        kill(child, SIGKILL);
    pthread_mutex_unlock(&session->lock);
    if (!exited) {
        while (waitpid(child, NULL, 0) < 0 && errno == EINTR) {
        }
    }
}

int worker_watch_job(WorkerSession *session, WorkerJob *job, int64_t started, int *status)
{
    int scheduler_fd = session->connection->fd;
    int64_t last_output = started;
    for (;;) {
        pthread_mutex_lock(&session->lock);
        int exited = job->exited;
        int error = job->wait_error;
        *status = job->status;
        pthread_mutex_unlock(&session->lock);
        if (error != 0) {
            errno = error;
            return -1;
        }
        if (exited)
            return 0;
        int64_t now = worker_time_ms();
        if (now < 0)
            return -1;
        if (now - last_output >= OUTPUT_INTERVAL_MS) {
            if (worker_send_output(session, job) < 0)
                return -1;
            if (worker_send_checkpoint(session, job) < 0)
                return -1;
            last_output = now;
        }

        struct pollfd socket = {scheduler_fd, 0, 0};
        int ready = poll(&socket, 1, JOB_CHECK_MS);
        if (ready < 0 && errno != EINTR)
            return -1;
        if (ready > 0 && (socket.revents & (POLLERR | POLLHUP | POLLNVAL))) {
            errno = ECONNRESET;
            return -1;
        }
        char byte;
        ssize_t received = recv(scheduler_fd, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
        if (received == 0) {
            errno = ECONNRESET;
            return -1;
        }
        if (received < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
            return -1;
    }
}

int worker_execution_user(uid_t *user, gid_t *group)
{
    *user = geteuid();
    *group = getegid();
    if (*user == 0) {
        errno = 0;
        struct passwd *account = getpwnam("nobody");
        if (account == NULL) {
            if (errno == 0)
                errno = ENOENT;
            return -1;
        }
        *user = account->pw_uid;
        *group = account->pw_gid;
        if (*user == 0 || *group == 0) {
            errno = EPERM;
            return -1;
        }
    }
    return 0;
}

int worker_stopped_result(WorkerSession *session, WorkerJob *job, JobResult *result)
{
    pthread_mutex_lock(&session->lock);
    int limit = job->limit;
    int cancelled = job->cancelled;
    int graceful_stop = job->graceful_stop;
    int stop_signal = job->stop_signal;
    pthread_mutex_unlock(&session->lock);
    if (cancelled) {
        result->kind = RESULT_SIGNALED;
        result->code = stop_signal == 0 ? SIGKILL : (uint32_t)stop_signal;
        snprintf(result->reason, sizeof(result->reason), "%s",
                 graceful_stop ? "Stopped by scheduler" : "cancelled");
        return 1;
    }
    if (limit == RESULT_TIMEOUT) {
        result->kind = RESULT_TIMEOUT;
        result->code = job->spec.time_limit_sec;
        snprintf(result->reason, sizeof(result->reason), "Wall-clock timeout exceeded");
        return 1;
    }
    if (limit == RESULT_SIGNALED) {
        result->kind = RESULT_SIGNALED;
        result->code = SIGKILL;
        snprintf(result->reason, sizeof(result->reason), "Memory limit exceeded");
        return 1;
    }
    return 0;
}

const char *worker_signal_reason(int signal_number)
{
    switch (signal_number) {
    case SIGSEGV: return "SIGSEGV - Segmentation Fault";
    case SIGFPE: return "SIGFPE - Floating Point Exception";
    case SIGILL: return "SIGILL - Illegal Instruction";
    case SIGABRT: return "SIGABRT - Aborted";
    case SIGBUS: return "SIGBUS - Bus Error";
    case SIGTERM: return "SIGTERM - Terminated";
    case SIGINT: return "SIGINT - Interrupted";
    case SIGKILL: return "SIGKILL - Killed";
    case SIGPIPE: return "SIGPIPE - Broken Pipe";
    case SIGHUP: return "SIGHUP - Hangup";
    case SIGXFSZ: return "SIGXFSZ - File Size Limit Exceeded";
    default: return NULL;
    }
}

int worker_execute_job(WorkerSession *session, WorkerJob *job, JobResult *result)
{
    int scheduler_fd = session->connection->fd;
    memset(result, 0, sizeof(*result));
    result->kind = RESULT_SETUP_FAILED;
    pthread_mutex_lock(&session->lock);
    int cancelled = job->cancelled;
    if (cancelled)
        job->exited = 1;
    pthread_mutex_unlock(&session->lock);
    if (cancelled) {
        worker_stopped_result(session, job, result);
        return 0;
    }

    int output = openat(job->directory_fd, "output.log",
                        O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (output < 0)
        return -1;
    job->output_fd = output;
    int error = pthread_mutex_lock(&session->spawn_lock);
    if (error != 0) {
        errno = error;
        return -1;
    }
    int errors[2];
    if (pipe(errors) < 0) {
        error = errno;
        pthread_mutex_unlock(&session->spawn_lock);
        errno = error;
        return -1;
    }
    if (fcntl(errors[0], F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(errors[1], F_SETFD, FD_CLOEXEC) < 0) {
        error = errno;
        close(errors[0]);
        close(errors[1]);
        pthread_mutex_unlock(&session->spawn_lock);
        errno = error;
        return -1;
    }
    int64_t started_ms = worker_time_ms();
    if (started_ms < 0) {
        error = errno;
        close(errors[0]);
        close(errors[1]);
        pthread_mutex_unlock(&session->spawn_lock);
        errno = error;
        return -1;
    }
    pid_t child = fork();
    if (child == 0) {
        close(errors[0]);
        worker_run_child(scheduler_fd, job, output, errors[1], session->user, session->group);
        _exit(127);
    }
    error = errno;
    pthread_mutex_unlock(&session->spawn_lock);
    close(errors[1]);
    if (child < 0) {
        close(errors[0]);
        errno = error;
        return -1;
    }

    if (setpgid(child, child) < 0 && errno != EACCES && errno != ESRCH) {
        error = errno;
        worker_stop_job(session, job, child);
        close(errors[0]);
        errno = error;
        return -1;
    }
    pthread_mutex_lock(&session->lock);
    job->pid = child;
    job->deadline = started_ms + (int64_t)job->spec.time_limit_sec * 1000;
    if (job->cancelled && kill(-child, SIGKILL) < 0)
        kill(child, SIGKILL);
    pthread_cond_signal(&session->idle);
    pthread_mutex_unlock(&session->lock);
    StartError child_error = {0};
    size_t received = 0;
    while (received < sizeof(child_error)) {
        ssize_t count = read(errors[0], (char *)&child_error + received,
                             sizeof(child_error) - received);
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0) {
            error = errno;
            worker_stop_job(session, job, child);
            close(errors[0]);
            errno = error;
            return -1;
        }
        if (count == 0)
            break;
        received += (size_t)count;
    }
    close(errors[0]);
    if (received != 0) {
        worker_stop_job(session, job, child);
        if (worker_stopped_result(session, job, result))
            return 0;
        if (received != sizeof(child_error)) {
            child_error.code = EIO;
            child_error.exec_failed = 0;
        }
        if (child_error.exec_failed &&
            (child_error.code == ENOENT || child_error.code == ENOTDIR)) {
            result->kind = RESULT_EXITED;
            result->code = 127;
            snprintf(result->reason, sizeof(result->reason), "Exited with code 127 (command not found)");
        } else {
            result->code = (uint32_t)child_error.code;
            snprintf(result->reason, sizeof(result->reason), "%s: %s",
                     child_error.exec_failed ? "Cannot execute job" : "Cannot start job",
                     strerror(child_error.code));
        }
        return 0;
    }

    worker_cache_used(session, job);
    Message started = {0};
    started.type = MSG_JOB_STARTED;
    started.job_id = job->id;
    started.request_id = job->request_id;
    int status = 0;
    result->kind = RESULT_EXITED;
    int outcome = worker_send_message(session, &started);
    if (outcome == 0) {
        log_line("WORKER", session->connection->worker_id, "Job %u RUNNING",
                 (unsigned)job->id);
        outcome = worker_watch_job(session, job, started_ms, &status);
    }
    if (outcome < 0) {
        error = errno;
        worker_stop_job(session, job, child);
        errno = error;
        return -1;
    }

    kill(-child, SIGKILL);
    if (worker_stopped_result(session, job, result))
        return 0;
    if (WIFEXITED(status)) {
        result->kind = RESULT_EXITED;
        result->code = (uint32_t)WEXITSTATUS(status);
        if (result->code == 127)
            snprintf(result->reason, sizeof(result->reason), "Exited with code 127 (command not found)");
        else
            snprintf(result->reason, sizeof(result->reason), "Exited with code %u", result->code);
    } else if (WIFSIGNALED(status)) {
        result->kind = RESULT_SIGNALED;
        result->code = (uint32_t)WTERMSIG(status);
        const char *reason = worker_signal_reason(WTERMSIG(status));
        if (reason != NULL)
            snprintf(result->reason, sizeof(result->reason), "Terminated by signal %u (%s)",
                     result->code, reason);
        else
            snprintf(result->reason, sizeof(result->reason), "Terminated by signal %u", result->code);
        if (WTERMSIG(status) == SIGXCPU) {
            result->kind = RESULT_TIMEOUT;
            result->code = job->spec.time_limit_sec;
            snprintf(result->reason, sizeof(result->reason), "Wall-clock timeout exceeded");
        }
    }
    return 0;
}

int worker_send_output(WorkerSession *session, WorkerJob *job)
{

    int output = job->output_fd;
    if (output < 0)
        return 0;
    struct stat info;
    if (fstat(output, &info) < 0)
        return -1;
    if (info.st_size < job->output_offset)
        job->output_offset = 0;
    uint8_t payload[4 + TRANSFER_CHUNK_BYTES];
    while (job->output_offset < info.st_size) {
        size_t available = TRANSFER_CHUNK_BYTES;
        if (info.st_size - job->output_offset < (off_t)available)
            available = (size_t)(info.st_size - job->output_offset);
        ssize_t length = pread(output, payload + 4, available, job->output_offset);
        if (length < 0 && errno == EINTR)
            continue;
        if (length < 0)
            return -1;
        if (length == 0)
            break;
        Writer writer;
        writer_init(&writer, payload, 4);
        put_u32(&writer, (uint32_t)length);
        Message message = {0};
        message.type = MSG_OUTPUT;
        message.job_id = job->id;
        message.request_id = job->request_id;
        message.payload = payload;
        message.payload_length = 4 + (uint32_t)length;
        if (worker_send_message(session, &message) < 0)
            return -1;
        job->output_offset += length;
    }
    return 0;
}
