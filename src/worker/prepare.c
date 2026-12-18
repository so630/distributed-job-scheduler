#include "runtime.h"
#include "cache.h"

#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

#include "../../include/net.h"

int worker_read_job(const Message *message, const Resources *capacity, WorkerJob *job)
{
    memset(job, 0, sizeof(*job));
    job->directory_fd = -1;
    job->output_fd = -1;
    job->checkpoint_fd = -1;
    if (message->type != MSG_JOB_ASSIGN || message->job_id == 0) {
        errno = EPROTO;
        return -1;
    }
    Reader reader;
    reader_init(&reader, message->payload, message->payload_length);
    if (get_job_spec(&reader, &job->spec) < 0) {
        errno = EPROTO;
        return -1;
    }
    uint32_t kind = get_u32(&reader);
    job->file_size = get_u64(&reader);
    const uint8_t *checkpoint = NULL;
    uint32_t checkpoint_length = 0;
    if (reader.position < reader.length) {
        if (get_string(&reader, job->hash, sizeof(job->hash)) < 0) {
            errno = EPROTO;
            return -1;
        }
        uint32_t cached = get_u32(&reader);
        if (cached > 1 || get_blob(&reader, &checkpoint, &checkpoint_length) < 0 ||
            checkpoint_length > CHECKPOINT_MAX_BYTES ||
            (kind == EXEC_PATH && (job->hash[0] != '\0' || cached)) ||
            (kind == EXEC_TRANSFER && strlen(job->hash) != HASH_HEX_LENGTH)) {
            errno = EPROTO;
            return -1;
        }
        job->cached = (int)cached;
        for (size_t i = 0; job->hash[i] != '\0'; i++) {
            if (!((job->hash[i] >= '0' && job->hash[i] <= '9') ||
                  (job->hash[i] >= 'a' && job->hash[i] <= 'f'))) {
                errno = EPROTO;
                return -1;
            }
        }
    }
    if (!reader_finished(&reader) || (kind != EXEC_PATH && kind != EXEC_TRANSFER) ||
        job->spec.executable[0] == '\0' || job->spec.resources.cores == 0 ||
        job->spec.resources.ram_mb == 0 || job->spec.time_limit_sec == 0 ||
        job->spec.priority < 1 || job->spec.priority > 3) {
        errno = EPROTO;
        return -1;
    }
    if (job->spec.resources.cores > capacity->cores ||
        job->spec.resources.ram_mb > capacity->ram_mb ||
        job->spec.resources.gpus > capacity->gpus) {
        errno = ENOSPC;
        return -1;
    }
    if ((kind == EXEC_PATH && job->file_size != 0) ||
        (kind == EXEC_TRANSFER && job->file_size == 0)) {
        errno = EPROTO;
        return -1;
    }
    if (kind == EXEC_PATH && job->spec.executable[0] != '/' &&
        strchr(job->spec.executable, '/') != NULL) {
        errno = EINVAL;
        return -1;
    }
    job->id = message->job_id;
    job->request_id = message->request_id;
    job->kind = (ExecutableKind)kind;
    job->transfer_complete = kind == EXEC_PATH || job->cached;
    if (checkpoint_length > 0) {
        job->checkpoint = malloc(checkpoint_length);
        if (job->checkpoint == NULL)
            return -1;
        memcpy(job->checkpoint, checkpoint, checkpoint_length);
        job->checkpoint_length = checkpoint_length;
    }
    return 0;
}

int worker_write_bytes(int file, const uint8_t *data, uint32_t length)
{
    uint32_t written = 0;
    while (written < length) {
        ssize_t count = write(file, data + written, length - written);
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0)
            return -1;
        if (count == 0) {
            errno = EIO;
            return -1;
        }
        written += (uint32_t)count;
    }
    return 0;
}

int worker_receive_file(WorkerSession *session, int file, WorkerJob *job, Message *first)
{
    uint64_t received = 0;
    int file_error = 0;
    for (;;) {
        Message message;
        int status;
        if (first != NULL) {
            message = *first;
            memset(first, 0, sizeof(*first));
            first = NULL;
            status = 1;
        } else
            status = recv_message(session->connection->fd, &message);
        if (status < 0)
            return -1;
        if (status == 0) {
            errno = ECONNRESET;
            return -1;
        }
        if (message.type == MSG_KILL_JOB) {
            status = worker_cancel_job(session, &message);
            int error = errno;
            message_free(&message);
            if (status < 0) {
                errno = error;
                return -1;
            }
            continue;
        }
        if (message.job_id != job->id || message.request_id != job->request_id) {
            message_free(&message);
            errno = EPROTO;
            return -1;
        }
        if (message.type == MSG_FILE_END) {
            int complete = message.payload_length == 0 && received == job->file_size;
            message_free(&message);
            if (!complete) {
                errno = EPROTO;
                return -1;
            }
            job->transfer_complete = 1;
            if (file_error != 0) {
                errno = file_error;
                return -1;
            }
            return 0;
        }
        Reader reader;
        reader_init(&reader, message.payload, message.payload_length);
        const uint8_t *bytes;
        uint32_t length;
        if (message.type != MSG_FILE_CHUNK || get_blob(&reader, &bytes, &length) < 0 ||
            !reader_finished(&reader) || length == 0 || length > TRANSFER_CHUNK_BYTES ||
            length > job->file_size - received) {
            message_free(&message);
            errno = EPROTO;
            return -1;
        }
        if (file >= 0 && file_error == 0 && worker_write_bytes(file, bytes, length) < 0)
            file_error = errno;
        received += length;
        message_free(&message);
    }
}

int worker_prepare_directory(WorkerJob *job)
{
    int jobs_fd = open("/tmp", O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (jobs_fd < 0)
        return -1;

    char name[32];
    snprintf(name, sizeof(name), "osn_job_%" PRIu32, job->id);
    snprintf(job->directory, sizeof(job->directory), "/tmp/%s", name);
    int status = mkdirat(jobs_fd, name, 0700);
    if (status < 0 && errno == EEXIST) {
        WorkerJob old = {0};
        old.output_fd = -1;
        old.checkpoint_fd = -1;
        snprintf(old.directory, sizeof(old.directory), "%s", job->directory);
        old.directory_fd = openat(jobs_fd, name,
                                 O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (old.directory_fd >= 0 && worker_cleanup_job(&old) == 0)
            status = mkdirat(jobs_fd, name, 0700);
    }
    if (status < 0) {
        int error = errno;
        close(jobs_fd);
        errno = error;
        return -1;
    }
    job->directory_fd = openat(jobs_fd, name,
                               O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (job->directory_fd < 0) {
        int error = errno;
        unlinkat(jobs_fd, name, AT_REMOVEDIR);
        close(jobs_fd);
        errno = error;
        return -1;
    }
    close(jobs_fd);
    return 0;
}

int worker_receive_executable(WorkerSession *session, int file, WorkerJob *job, Message *first)
{
    if (job->kind == EXEC_PATH || job->cached)
        return 0;
    int scheduler_fd = session->connection->fd;
    struct timeval timeout = {10, 0};
    if (setsockopt(scheduler_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0)
        return -1;
    int status = worker_receive_file(session, file, job, first);
    int error = errno;
    timeout.tv_sec = 0;
    if (setsockopt(scheduler_fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0) {
        status = -1;
        error = errno;
        job->transfer_complete = 0;
    }
    errno = error;
    return status;
}

int worker_prepare_job(WorkerSession *session, WorkerJob *job, Message *first)
{
    int status = job->directory_fd >= 0 ? 0 : worker_prepare_directory(job);
    if (status == 0 && job->checkpoint_fd < 0)
        status = worker_prepare_checkpoint(job);
    int error = status < 0 ? errno : 0;
    if (job->kind == EXEC_PATH)
        return status;

    if (status == 0 && job->cached)
        return worker_cache_hit(session, job);
    if (status == 0)
        return worker_cache_program(session, job, first);
    if (worker_receive_executable(session, -1, job, first) < 0)
        error = errno;
    errno = error;
    return -1;
}

int worker_remove_files(int directory_fd)
{
    int copy = dup(directory_fd);
    if (copy < 0)
        return -1;
    DIR *directory = fdopendir(copy);
    if (directory == NULL) {
        int error = errno;
        close(copy);
        errno = error;
        return -1;
    }
    int status = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(directory);
        if (entry == NULL) {
            if (errno != 0)
                status = -1;
            break;
        }
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
            continue;
        struct stat info;
        if (fstatat(directory_fd, entry->d_name, &info, AT_SYMLINK_NOFOLLOW) < 0) {
            status = -1;
            break;
        }
        if (S_ISDIR(info.st_mode)) {

            if (fchmodat(directory_fd, entry->d_name, 0700, 0) < 0) {
                status = -1;
                break;
            }
            int child = openat(directory_fd, entry->d_name,
                               O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
            if (child < 0) {
                status = -1;
                break;
            }
            status = worker_remove_files(child);
            int error = errno;
            close(child);
            errno = error;
            if (status == 0)
                status = unlinkat(directory_fd, entry->d_name, AT_REMOVEDIR);
        } else
            status = unlinkat(directory_fd, entry->d_name, 0);
        if (status < 0)
            break;
    }
    int error = errno;
    closedir(directory);
    errno = error;
    return status;
}

int worker_cleanup_job(WorkerJob *job)
{
    free(job->checkpoint);
    job->checkpoint = NULL;
    if (job->checkpoint_fd >= 0) {
        close(job->checkpoint_fd);
        job->checkpoint_fd = -1;
    }
    if (job->output_fd >= 0) {
        close(job->output_fd);
        job->output_fd = -1;
    }
    if (job->directory_fd < 0)
        return 0;
    int status = fchmod(job->directory_fd, 0700);
    if (status == 0)
        status = worker_remove_files(job->directory_fd);
    if (status == 0) {
        struct stat original, current;
        if (fstat(job->directory_fd, &original) < 0 || lstat(job->directory, &current) < 0)
            status = -1;
        else if (original.st_dev != current.st_dev || original.st_ino != current.st_ino) {
            errno = ESTALE;
            status = -1;
        } else
            status = rmdir(job->directory);
    }
    int error = errno;
    close(job->directory_fd);
    job->directory_fd = -1;
    errno = error;
    return status;
}
