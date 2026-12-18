#ifndef WORKER_MEASUREMENTS_H
#define WORKER_MEASUREMENTS_H

#include <stdint.h>
#include <sys/types.h>
#include <sys/resource.h>

typedef struct {
    uint64_t resident_bytes;
    uint64_t peak_resident_bytes;
    uint64_t page_faults;
    uint64_t cpu_time_ms;
} ProcessStats;

int worker_read_stats(pid_t pid, ProcessStats *stats);
void worker_final_stats(ProcessStats *stats, const struct rusage *usage);

#endif
