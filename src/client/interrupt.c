#include "interrupt.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <string.h>
#include <unistd.h>

/* self pipe trick: a signal handler may only do tiny safe things, so it writes one byte for poll to notice */
static int pipe_fds[2] = {-1, -1};

static void on_sigint(int signal_number)
{
    (void)signal_number;
    int saved = errno;
    /* the pipe is nonblocking, so a full pipe after many presses just drops the extra byte */
    if (write(pipe_fds[1], "x", 1) < 0) {
    }
    errno = saved;
}

/* sets nonblocking and close on exec so the pipe never blocks the handler or leaks into jobs */
static int prepare(int fd)
{
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        return -1;
    return fcntl(fd, F_SETFD, FD_CLOEXEC);
}

int interrupt_init(void)
{
    if (pipe(pipe_fds) < 0)
        return -1;
    if (prepare(pipe_fds[0]) < 0 || prepare(pipe_fds[1]) < 0) {
        int error = errno;
        close(pipe_fds[0]);
        close(pipe_fds[1]);
        errno = error;
        return -1;
    }
    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = on_sigint;
    sigemptyset(&action.sa_mask);
    /* restart plain reads and writes, poll still wakes up with eintr so every wait sees the byte */
    action.sa_flags = SA_RESTART;
    if (sigaction(SIGINT, &action, NULL) < 0)
        return -1;
    return pipe_fds[0];
}

int interrupt_take(int fd)
{
    char bytes[16];
    int pressed = 0;
    /* read until empty, several quick presses count as one interrupt */
    for (;;) {
        ssize_t count = read(fd, bytes, sizeof(bytes));
        if (count > 0) {
            pressed = 1;
            continue;
        }
        if (count < 0 && errno == EINTR)
            continue;
        return pressed;
    }
}
