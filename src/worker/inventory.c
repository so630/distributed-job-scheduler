    #include "cache.h"
#include "runtime.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

int worker_cache_inventory(int cache_fd, char (**hashes)[HASH_HEX_LENGTH + 1], uint32_t *count)
{
    *hashes = NULL;
    *count = 0;
    int directory_fd = openat(cache_fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (directory_fd < 0)
        return -1;
    DIR *directory = fdopendir(directory_fd);
    if (directory == NULL) {
        int error = errno;
        close(directory_fd);
        errno = error;
        return -1;
    }
    char (*list)[HASH_HEX_LENGTH + 1] = malloc(CACHE_HASHES_MAX * sizeof(*list));
    if (list == NULL) {
        closedir(directory);
        return -1;
    }
    int error = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(directory);
        if (entry == NULL) {
            error = errno;
            break;
        }
        const char *expected = worker_cache_entry_hash(entry->d_name);
        if (expected == NULL)
            continue;
        int file = openat(cache_fd, entry->d_name, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC);
        if (file < 0)
            continue;
        struct stat info;
        char hash[HASH_HEX_LENGTH + 1];
        int valid = fstat(file, &info) == 0 && S_ISREG(info.st_mode) && info.st_size > 0 &&
                    worker_hash_file(file, hash) == 0 && strcmp(hash, expected) == 0;
        close(file);
        if (!valid)
            continue;
        uint32_t i = 0;
        while (i < *count && strcmp(list[i], hash) != 0)
            i++;
        if (i < *count)
            continue;
        if (*count == CACHE_HASHES_MAX) {
            error = EOVERFLOW;
            break;
        }
        memcpy(list[(*count)++], hash, sizeof(hash));
    }
    closedir(directory);
    if (error != 0) {
        free(list);
        *count = 0;
        errno = error;
        return -1;
    }
    *hashes = list;
    return 0;
}

int worker_cache_send_list(WorkerSession *session, int force)
{
    pthread_mutex_lock(&session->inventory_lock);
    pthread_mutex_lock(&session->lock);
    int failed = session->failed;
    pthread_mutex_unlock(&session->lock);
    if (failed) {
        pthread_mutex_unlock(&session->inventory_lock);
        return 0;
    }
    pthread_mutex_lock(&session->cache_lock);
    if (!force && !session->cache_changed) {
        pthread_mutex_unlock(&session->cache_lock);
        pthread_mutex_unlock(&session->inventory_lock);
        return 0;
    }
    char (*hashes)[HASH_HEX_LENGTH + 1] = NULL;
    uint32_t count = 0;
    pthread_mutex_lock(&session->spawn_lock);
    int status = worker_cache_inventory(session->cache_fd, &hashes, &count);
    int error = errno;
    pthread_mutex_unlock(&session->spawn_lock);
    size_t size = 4 + (size_t)count * (4 + HASH_HEX_LENGTH);
    uint8_t *payload = status == 0 ? malloc(size) : NULL;
    if (status == 0 && payload == NULL) {
        status = -1;
        error = errno;
    }
    if (status == 0) {
        Writer writer;
        writer_init(&writer, payload, size);
        put_u32(&writer, count);
        for (uint32_t i = 0; i < count; i++)
            put_string(&writer, hashes[i]);
        session->cache_changed = 0;
    }
    free(hashes);
    pthread_mutex_unlock(&session->cache_lock);
    if (status == 0) {
        Message message = {0};
        message.type = MSG_CACHE_LIST;
        message.payload = payload;
        message.payload_length = (uint32_t)size;
        status = worker_send_message(session, &message);
        error = errno;
    } else
        worker_connection_failed(session);
    free(payload);
    pthread_mutex_unlock(&session->inventory_lock);
    errno = error;
    return status;
}
