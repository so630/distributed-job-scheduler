#ifndef SCHEDULER_CRON_H
#define SCHEDULER_CRON_H

#include <stddef.h>
#include <stdint.h>

#include "events.h"
#include "state.h"

typedef struct {
    uint32_t id;
    JobSpec spec;
    ExecutableKind kind;
    char owner[USERNAME_MAX + 1];
    char hash[CACHE_HASH_HEX + 1];
    uint32_t group;
    int preemptible;
    uint32_t every_sec;
    uint32_t runs;
    int cancelled;
    int64_t next_due_ms;
} CronTemplate;

CronTemplate *cron_add(const JobSpec *spec, ExecutableKind kind, const char *owner,
                       const char *hash, uint32_t group, int preemptible, uint32_t every_sec,
                       int64_t now);

void cron_tick(int64_t now, EventList *events);

size_t cron_active(CronTemplate *out, size_t max);

int cron_cancel(uint32_t id, CronTemplate *out, char *problem, size_t size);

#endif
