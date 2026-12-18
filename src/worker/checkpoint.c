#include "runtime.h"
#include "../../include/log.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

int worker_prepare_checkpoint(WorkerJob *job)
{
    if (mkdirat(job->directory_fd, "checkpoint", 0700) < 0)
        return -1;
    job->checkpoint_fd = openat(job->directory_fd, "checkpoint",
                                O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (job->checkpoint_fd < 0)
        return -1;
    if (job->checkpoint_length == 0)
        return 0;
    int file = openat(job->checkpoint_fd, "state", O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (file < 0)
        return -1;
    int status = worker_write_bytes(file, job->checkpoint, job->checkpoint_length);
    int error = errno;
    if (status == 0 && fstat(file, &job->checkpoint_stat) < 0) {
        status = -1;
        error = errno;
    }
    if (close(file) < 0 && status == 0) {
        status = -1;
        error = errno;
    }
    if (status == 0)
        job->checkpoint_sent = 1;
    free(job->checkpoint);
    job->checkpoint = NULL;
    errno = error;
    return status;
}

int worker_checkpoint_changed(const struct stat *before, const struct stat *after)
{
    if (before->st_dev != after->st_dev || before->st_ino != after->st_ino ||
        before->st_size != after->st_size)
        return 1;
#ifdef __APPLE__
    return before->st_mtimespec.tv_sec != after->st_mtimespec.tv_sec ||
           before->st_mtimespec.tv_nsec != after->st_mtimespec.tv_nsec;
#else
    return before->st_mtim.tv_sec != after->st_mtim.tv_sec ||
           before->st_mtim.tv_nsec != after->st_mtim.tv_nsec;
#endif
}

int worker_send_checkpoint(WorkerSession *session, WorkerJob *job)
{
    if (job->checkpoint_fd < 0)
        return 0;
    int file = openat(job->checkpoint_fd, "state", O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
    if (file < 0)
        return 0;
    struct stat info;
    if (fstat(file, &info) < 0 || !S_ISREG(info.st_mode) || info.st_size < 0) {
        close(file);
        return 0;
    }
    if ((uint64_t)info.st_size > CHECKPOINT_MAX_BYTES) {
        close(file);
        if (!job->checkpoint_oversize)
            log_line("WORKER", session->connection->worker_id, "Job %u checkpoint exceeds 64 KiB; ignored",
                     (unsigned)job->id);
        job->checkpoint_oversize = 1;
        return 0;
    }
    job->checkpoint_oversize = 0;
    if (job->checkpoint_sent && !worker_checkpoint_changed(&job->checkpoint_stat, &info)) {
        close(file);
        return 0;
    }
    uint8_t payload[4 + CHECKPOINT_MAX_BYTES];
    size_t length = (size_t)info.st_size;
    size_t received = 0;
    while (received < length) {
        ssize_t count = read(file, payload + 4 + received, length - received);
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0) {
            close(file);
            return 0;
        }
        received += (size_t)count;
    }
    struct stat current;
    int stable = fstat(file, &current) == 0 && !worker_checkpoint_changed(&info, &current);
    close(file);
    if (!stable)
        return 0;
    Writer writer;
    writer_init(&writer, payload, 4);
    put_u32(&writer, (uint32_t)length);
    Message message = {0};
    message.type = MSG_CHECKPOINT;
    message.job_id = job->id;
    message.request_id = job->request_id;
    message.payload = payload;
    message.payload_length = 4 + (uint32_t)length;
    if (worker_send_message(session, &message) < 0)
        return -1;
    job->checkpoint_stat = info;
    job->checkpoint_sent = 1;
    return 0;
}
