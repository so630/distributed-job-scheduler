#include "cache.h"
#include "runtime.h"
#include "../../include/log.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

int worker_cache_limit(uint64_t *limit)
{
    const uint64_t megabyte = UINT64_C(1048576);
    const char *text = getenv("OSN_CACHE_SIZE_MB");
    if (text == NULL) {
        *limit = 512 * megabyte;
        return 0;
    }
    if (*text < '0' || *text > '9') {
        errno = EINVAL;
        return -1;
    }
    errno = 0;
    char *end;
    unsigned long long value = strtoull(text, &end, 10);
    if (errno == ERANGE || value > UINT64_MAX / megabyte) {
        errno = ERANGE;
        return -1;
    }
    if (*end != '\0' || value == 0) {
        errno = EINVAL;
        return -1;
    }
    *limit = (uint64_t)value * megabyte;
    return 0;
}

int worker_cache_open(void)
{
    const char *directory = getenv("OSN_CACHE_DIR");
    if (directory == NULL)
        directory = "cache";
    if (*directory == '\0') {
        errno = EINVAL;
        return -1;
    }
    if (mkdir(directory, 0700) < 0 && errno != EEXIST)
        return -1;
    return open(directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
}

int worker_cache_hash(WorkerSession *session, int file, char hash[HASH_HEX_LENGTH + 1])
{
    int error = pthread_mutex_lock(&session->spawn_lock);
    if (error != 0) {
        errno = error;
        return -1;
    }
    int status = worker_hash_file(file, hash);
    error = errno;
    pthread_mutex_unlock(&session->spawn_lock);
    errno = error;
    return status;
}

void worker_cache_name(const WorkerJob *job, char name[128])
{
    const char *base = strrchr(job->spec.executable, '/');
    base = base == NULL ? job->spec.executable : base + 1;
    char short_name[81];
    size_t length = 0;
    while (base[length] != '\0' && length < sizeof(short_name) - 1) {
        char letter = base[length];
        if (!((letter >= 'a' && letter <= 'z') || (letter >= 'A' && letter <= 'Z') ||
              (letter >= '0' && letter <= '9') || letter == '-' || letter == '_' || letter == '.'))
            letter = '_';
        short_name[length++] = letter;
    }
    short_name[length] = '\0';
    snprintf(name, 128, "%s.%s", length == 0 ? "program" : short_name, job->hash);
}

const char *worker_cache_entry_hash(const char *name)
{
    size_t length = strlen(name);
    if (length <= HASH_HEX_LENGTH + 1 || name[length - HASH_HEX_LENGTH - 1] != '.')
        return NULL;
    const char *hash = name + length - HASH_HEX_LENGTH;
    for (size_t i = 0; i < HASH_HEX_LENGTH; i++) {
        if (!((hash[i] >= '0' && hash[i] <= '9') || (hash[i] >= 'a' && hash[i] <= 'f')))
            return NULL;
    }
    return hash;
}

int worker_cache_pinned(WorkerSession *session, const char *hash)
{
    int pinned = 0;
    pthread_mutex_lock(&session->lock);
    for (WorkerTask *task = session->jobs; task != NULL; task = task->next) {
        if (task->job.cache_pinned && strcmp(task->job.hash, hash) == 0) {
            pinned = 1;
            break;
        }
    }
    pthread_mutex_unlock(&session->lock);
    return pinned;
}

int worker_cache_oldest(WorkerSession *session, uint64_t *used, char oldest[256])
{
    int directory_fd = openat(session->cache_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory_fd < 0)
        return -1;
    DIR *directory = fdopendir(directory_fd);
    if (directory == NULL) {
        int error = errno;
        close(directory_fd);
        errno = error;
        return -1;
    }
    *used = 0;
    *oldest = '\0';
    struct timespec oldest_time = {0};
    int error = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(directory);
        if (entry == NULL) {
            error = errno;
            break;
        }
        const char *hash = worker_cache_entry_hash(entry->d_name);
        if (hash == NULL)
            continue;
        struct stat info;
        if (fstatat(session->cache_fd, entry->d_name, &info, AT_SYMLINK_NOFOLLOW) < 0) {
            if (errno == ENOENT)
                continue;
            error = errno;
            break;
        }
        if (!S_ISREG(info.st_mode) || info.st_size < 0)
            continue;
        if ((uint64_t)info.st_size > UINT64_MAX - *used) {
            error = EOVERFLOW;
            break;
        }
        *used += (uint64_t)info.st_size;
        if (worker_cache_pinned(session, hash))
            continue;
#ifdef __APPLE__
        struct timespec last_used = info.st_mtimespec;
#else
        struct timespec last_used = info.st_mtim;
#endif
        if (*oldest == '\0' || last_used.tv_sec < oldest_time.tv_sec ||
            (last_used.tv_sec == oldest_time.tv_sec && last_used.tv_nsec < oldest_time.tv_nsec) ||
            (last_used.tv_sec == oldest_time.tv_sec && last_used.tv_nsec == oldest_time.tv_nsec &&
             strcmp(entry->d_name, oldest) < 0)) {
            snprintf(oldest, 256, "%s", entry->d_name);
            oldest_time = last_used;
        }
    }
    closedir(directory);
    if (error != 0) {
        errno = error;
        return -1;
    }
    return 0;
}

int worker_cache_trim_locked(WorkerSession *session)
{
    int removed = 0;
    for (;;) {
        uint64_t used;
        char oldest[256];
        if (worker_cache_oldest(session, &used, oldest) < 0)
            return -1;
        if (used <= session->cache_limit_bytes || *oldest == '\0')
            return removed;
        if (unlinkat(session->cache_fd, oldest, 0) < 0) {
            if (errno == ENOENT)
                continue;
            return -1;
        }
        removed++;
        session->cache_changed = 1;
        log_line("WORKER", session->connection->worker_id, "Evicted cached executable %s", oldest);
    }
}

int worker_cache_trim(WorkerSession *session)
{
    pthread_mutex_lock(&session->cache_lock);
    int status = worker_cache_trim_locked(session);
    int error = errno;
    pthread_mutex_unlock(&session->cache_lock);
    errno = error;
    return status;
}

void worker_cache_used(WorkerSession *session, WorkerJob *job)
{
    if (!job->cache_pinned)
        return;
    int saved_error = errno;
    pthread_mutex_lock(&session->cache_lock);
    int file = openat(session->cache_fd, job->cache_name, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    int error = file < 0 ? errno : 0;
    struct timespec times[2] = {{0, UTIME_OMIT}, {0, 0}};
    if (file >= 0) {
        if (clock_gettime(CLOCK_REALTIME, &times[1]) < 0 || futimens(file, times) < 0)
            error = errno;
        close(file);
    }
    pthread_mutex_unlock(&session->cache_lock);
    if (error != 0)
        log_line("WORKER", session->connection->worker_id, "Cannot update cache usage: %s", strerror(error));
    errno = saved_error;
}

void worker_cache_release(WorkerSession *session, WorkerJob *job)
{
    if (!job->cache_pinned)
        return;
    int saved_error = errno;
    pthread_mutex_lock(&session->cache_lock);
    pthread_mutex_lock(&session->lock);
    job->cache_pinned = 0;
    pthread_mutex_unlock(&session->lock);
    int status = worker_cache_trim_locked(session);
    int error = errno;
    pthread_mutex_unlock(&session->cache_lock);
    if (status < 0)
        log_line("WORKER", session->connection->worker_id, "Cannot trim executable cache: %s", strerror(error));
    worker_cache_send_list(session, 0);
    errno = saved_error;
}

int worker_cache_find(WorkerSession *session, WorkerJob *job)
{
    int directory_fd = openat(session->cache_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory_fd < 0)
        return -1;
    DIR *directory = fdopendir(directory_fd);
    if (directory == NULL) {
        int error = errno;
        close(directory_fd);
        errno = error;
        return -1;
    }
    int cached = -1;
    int error = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(directory);
        if (entry == NULL) {
            error = errno;
            break;
        }
        const char *entry_hash = worker_cache_entry_hash(entry->d_name);
        if (entry_hash == NULL || strcmp(entry_hash, job->hash) != 0)
            continue;
        int file = openat(session->cache_fd, entry->d_name,
                          O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
        if (file < 0)
            continue;
        struct stat info;
        char hash[HASH_HEX_LENGTH + 1];
        if (fstat(file, &info) == 0 && S_ISREG(info.st_mode) &&
            info.st_size >= 0 && (uint64_t)info.st_size == job->file_size &&
            worker_cache_hash(session, file, hash) == 0 && strcmp(hash, job->hash) == 0) {
            cached = file;
            snprintf(job->cache_name, sizeof(job->cache_name), "%s", entry->d_name);
            break;
        }
        close(file);
    }
    closedir(directory);
    errno = cached >= 0 ? 0 : (error == 0 ? ENOENT : error);
    return cached;
}

int worker_cache_copy(int source, WorkerJob *job)
{
    if (lseek(source, 0, SEEK_SET) < 0)
        return -1;
    int target = openat(job->directory_fd, "program",
                        O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (target < 0)
        return -1;
    int error = 0;
    uint8_t bytes[TRANSFER_CHUNK_BYTES];
    for (;;) {
        ssize_t count = read(source, bytes, sizeof(bytes));
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0) {
            if (count < 0)
                error = errno;
            break;
        }
        if (worker_write_bytes(target, bytes, (uint32_t)count) < 0) {
            error = errno;
            break;
        }
    }
    if (error == 0 && fchmod(target, 0700) < 0)
        error = errno;
    if (close(target) < 0 && error == 0)
        error = errno;
    if (error != 0) {
        errno = error;
        return -1;
    }
    return 0;
}

int worker_cache_program(WorkerSession *session, WorkerJob *job, Message *first)
{
    char temporary[80];
    snprintf(temporary, sizeof(temporary), ".incoming_%ld_%u", (long)getpid(), (unsigned)job->id);
    int file = openat(session->cache_fd, temporary,
                      O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    int error = file < 0 ? errno : 0;
    int status = worker_receive_executable(session, file, job, first);
    if (status < 0)
        error = errno;
    if (file >= 0) {
        if (close(file) < 0 && error == 0)
            error = errno;
    }
    if (error != 0) {
        if (file >= 0)
            unlinkat(session->cache_fd, temporary, 0);
        errno = error;
        return -1;
    }
    file = openat(session->cache_fd, temporary, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (file < 0) {
        error = errno;
        unlinkat(session->cache_fd, temporary, 0);
        errno = error;
        return -1;
    }
    char actual_hash[HASH_HEX_LENGTH + 1];
    status = worker_cache_hash(session, file, actual_hash);
    if (status == 0 && job->hash[0] != '\0' && strcmp(actual_hash, job->hash) != 0) {
        status = -1;
        errno = EBADMSG;
    }
    if (status < 0) {
        error = errno;
        close(file);
        unlinkat(session->cache_fd, temporary, 0);
        errno = error;
        return -1;
    }
    memcpy(job->hash, actual_hash, sizeof(job->hash));
    pthread_mutex_lock(&session->cache_lock);
    int cached = -1;
    int reused = 0;
    if (status == 0) {
        cached = worker_cache_find(session, job);
        if (cached >= 0)
            reused = 1;
        else if (errno != ENOENT)
            status = -1;
        else {
            char name[128];
            worker_cache_name(job, name);
            struct timespec unused[2] = {{0, UTIME_OMIT}, {0, 0}};
            status = fchmod(file, 0500);
            if (status == 0)
                status = futimens(file, unused);
            if (status == 0)
                status = renameat(session->cache_fd, temporary, session->cache_fd, name);
            if (status == 0) {
                cached = file;
                file = -1;
                snprintf(job->cache_name, sizeof(job->cache_name), "%s", name);
                session->cache_changed = 1;
            }
        }
    }
    if (cached >= 0) {
        pthread_mutex_lock(&session->lock);
        job->cache_pinned = 1;
        pthread_mutex_unlock(&session->lock);
    }
    if (status == 0)
        status = worker_cache_copy(cached, job);
    error = errno;
    if (file >= 0)
        close(file);
    if (cached >= 0)
        close(cached);
    unlinkat(session->cache_fd, temporary, 0);
    int trimmed = worker_cache_trim_locked(session);
    int trim_error = errno;
    pthread_mutex_unlock(&session->cache_lock);
    if (trimmed < 0)
        log_line("WORKER", session->connection->worker_id, "Cannot trim executable cache: %s", strerror(trim_error));
    if (status == 0)
        log_line("WORKER", session->connection->worker_id, "Job %u: %s cached executable (sha1 %s)",
                 (unsigned)job->id, reused ? "reused" : "stored", job->hash);
    if (worker_cache_send_list(session, 0) < 0 && status == 0) {
        status = -1;
        error = errno;
    }
    errno = error;
    return status;
}

int worker_cache_hit(WorkerSession *session, WorkerJob *job)
{
    pthread_mutex_lock(&session->cache_lock);
    int file = worker_cache_find(session, job);
    int error = errno;
    if (file < 0) {
        pthread_mutex_unlock(&session->cache_lock);
        if (error != ENOENT) {
            errno = error;
            return -1;
        }
        pthread_mutex_lock(&session->lock);
        job->cache_waiting = 1;
        pthread_mutex_unlock(&session->lock);
        uint8_t payload[4 + HASH_HEX_LENGTH];
        Writer writer;
        writer_init(&writer, payload, sizeof(payload));
        put_string(&writer, job->hash);
        Message message = {0};
        message.type = MSG_CACHE_MISS;
        message.job_id = job->id;
        message.request_id = job->request_id;
        message.payload = payload;
        message.payload_length = (uint32_t)writer.position;
        if (worker_send_message(session, &message) < 0)
            return -1;
        log_line("WORKER", session->connection->worker_id, "Job %u: cache miss, requesting %s",
                 (unsigned)job->id, job->hash);
        return 1;
    }
    pthread_mutex_lock(&session->lock);
    job->cache_pinned = 1;
    pthread_mutex_unlock(&session->lock);
    int status = worker_cache_copy(file, job);
    error = errno;
    close(file);
    pthread_mutex_unlock(&session->cache_lock);
    if (status == 0)
        log_line("WORKER", session->connection->worker_id, "Job %u: using cached executable (sha1 %s)",
                 (unsigned)job->id, job->hash);
    errno = error;
    return status;
}
