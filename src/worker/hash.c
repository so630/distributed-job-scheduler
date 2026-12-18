#include "hash.h"

#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

int worker_hash_file(int file, char hash[HASH_HEX_LENGTH + 1])
{
    if (lseek(file, 0, SEEK_SET) < 0)
        return -1;
    int output[2];
    if (pipe(output) < 0)
        return -1;
    if (fcntl(output[0], F_SETFD, FD_CLOEXEC) < 0 ||
        fcntl(output[1], F_SETFD, FD_CLOEXEC) < 0) {
        int error = errno;
        close(output[0]);
        close(output[1]);
        errno = error;
        return -1;
    }
    pid_t child = fork();
    if (child == 0) {
        close(output[0]);
        if (setpgid(0, 0) < 0 || dup2(file, STDIN_FILENO) < 0 ||
            dup2(output[1], STDOUT_FILENO) < 0)
            _exit(126);
        close(output[1]);
#ifdef __APPLE__
        execlp("shasum", "shasum", "-a", "1", (char *)NULL);
#else
        execlp("sha1sum", "sha1sum", (char *)NULL);
#endif
        _exit(127);
    }
    int error = errno;
    close(output[1]);
    if (child < 0) {
        close(output[0]);
        errno = error;
        return -1;
    }
    char text[128];
    size_t length = 0;
    error = 0;
    for (;;) {
        char bytes[128];
        ssize_t count = read(output[0], bytes, sizeof(bytes));
        if (count < 0 && errno == EINTR)
            continue;
        if (count <= 0) {
            if (count < 0)
                error = errno;
            break;
        }
        size_t keep = (size_t)count;
        if (keep > sizeof(text) - length)
            keep = sizeof(text) - length;
        memcpy(text + length, bytes, keep);
        length += keep;
    }
    close(output[0]);
    int status = 0;
    pid_t finished;
    do {
        finished = waitpid(child, &status, 0);
    } while (finished < 0 && errno == EINTR);
    if (finished < 0 && error == 0)
        error = errno;
    if (error == 0 && (!WIFEXITED(status) || WEXITSTATUS(status) != 0))
        error = WIFEXITED(status) && WEXITSTATUS(status) == 127 ? ENOENT : EIO;
    if (error == 0 && (length <= HASH_HEX_LENGTH || text[HASH_HEX_LENGTH] != ' '))
        error = EIO;
    for (size_t i = 0; error == 0 && i < HASH_HEX_LENGTH; i++) {
        if (!((text[i] >= '0' && text[i] <= '9') || (text[i] >= 'a' && text[i] <= 'f')))
            error = EIO;
    }
    if (error != 0) {
        errno = error;
        return -1;
    }
    memcpy(hash, text, HASH_HEX_LENGTH);
    hash[HASH_HEX_LENGTH] = '\0';
    return 0;
}
