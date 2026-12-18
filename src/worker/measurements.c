#include "measurements.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#ifdef __APPLE__
#include <libproc.h>
#else
int worker_read_process_file(const char *path, char *buffer, size_t capacity)
{
    int file = open(path, O_RDONLY | O_CLOEXEC);
    if (file < 0)
        return -1;
    size_t used = 0;
    while (used + 1 < capacity) {
        ssize_t count = read(file, buffer + used, capacity - used - 1);
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0) {
            int error = errno;
            close(file);
            errno = error;
            return -1;
        }
        if (count == 0)
            break;
        used += (size_t)count;
    }
    buffer[used] = '\0';
    close(file);
    if (used == 0) {
        errno = EIO;
        return -1;
    }
    return 0;
}
#endif

int worker_read_stats(pid_t pid, ProcessStats *stats)
{
    ProcessStats current = {0};
#ifdef __APPLE__
    struct proc_taskinfo info;
    int size = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &info, sizeof(info));
    if (size != (int)sizeof(info)) {
        if (size >= 0)
            errno = EIO;
        return -1;
    }
    current.resident_bytes = info.pti_resident_size;
    current.page_faults = info.pti_faults;
    current.cpu_time_ms = info.pti_total_user / 1000000 + info.pti_total_system / 1000000;
#else
    char path[64];
    char buffer[4096];
    snprintf(path, sizeof(path), "/proc/%ld/stat", (long)pid);
    if (worker_read_process_file(path, buffer, sizeof(buffer)) < 0)
        return -1;
    char *fields = strrchr(buffer, ')');
    unsigned long long minor_faults, major_faults, user_ticks, system_ticks;
    if (fields == NULL ||
        sscanf(fields + 1, "%*s %*s %*s %*s %*s %*s %*s %llu %*s %llu %*s %llu %llu",
               &minor_faults, &major_faults, &user_ticks, &system_ticks) != 4) {
        errno = EIO;
        return -1;
    }
    snprintf(path, sizeof(path), "/proc/%ld/statm", (long)pid);
    if (worker_read_process_file(path, buffer, sizeof(buffer)) < 0)
        return -1;
    unsigned long long pages, resident_pages;
    if (sscanf(buffer, "%llu %llu", &pages, &resident_pages) != 2) {
        errno = EIO;
        return -1;
    }
    long page_size = sysconf(_SC_PAGESIZE);
    long ticks_per_second = sysconf(_SC_CLK_TCK);
    if (page_size <= 0 || ticks_per_second <= 0 ||
        resident_pages > UINT64_MAX / (uint64_t)page_size) {
        errno = EIO;
        return -1;
    }
    uint64_t ticks = user_ticks + system_ticks;
    current.resident_bytes = resident_pages * (uint64_t)page_size;
    current.page_faults = minor_faults + major_faults;
    current.cpu_time_ms = ticks / (uint64_t)ticks_per_second * 1000 +
                          ticks % (uint64_t)ticks_per_second * 1000 / (uint64_t)ticks_per_second;
#endif
    current.peak_resident_bytes = stats->peak_resident_bytes;
    if (current.resident_bytes > current.peak_resident_bytes)
        current.peak_resident_bytes = current.resident_bytes;
    *stats = current;
    return 0;
}

void worker_final_stats(ProcessStats *stats, const struct rusage *usage)
{
    uint64_t peak = (uint64_t)usage->ru_maxrss;
#ifndef __APPLE__
    peak *= 1024;
#endif
    if (peak > stats->peak_resident_bytes)
        stats->peak_resident_bytes = peak;
    stats->page_faults = (uint64_t)usage->ru_minflt + (uint64_t)usage->ru_majflt;
    stats->cpu_time_ms = (uint64_t)usage->ru_utime.tv_sec * 1000 +
                         (uint64_t)usage->ru_utime.tv_usec / 1000 +
                         (uint64_t)usage->ru_stime.tv_sec * 1000 +
                         (uint64_t)usage->ru_stime.tv_usec / 1000;
    stats->resident_bytes = 0;
}
