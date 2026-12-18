#ifndef SCHEDULER_SCHED_H
#define SCHEDULER_SCHED_H

#include <stddef.h>
#include <stdint.h>

#include "state.h"

#define PREEMPT_VICTIMS_MAX 16

typedef struct {
    uint32_t job_id;
    uint32_t worker_id;
    uint32_t attempt;
    uint32_t shown_attempt;
    uint32_t victim_count;
    uint32_t victims[PREEMPT_VICTIMS_MAX];
    uint32_t victim_attempts[PREEMPT_VICTIMS_MAX];
    uint32_t priority;
    uint32_t effective_priority;
    ExecutableKind kind;
    JobSpec spec;
    char owner[USERNAME_MAX + 1];
    char why[128];
    char hash[CACHE_HASH_HEX + 1];
    int cached;
    int extended;
    int resend;
    uint64_t resend_size;
    Connection *conn;
} Assignment;

typedef struct {
    Assignment *items;
    size_t count, capacity;
} AssignmentList;

int sched_start(void);

void sched_pass(int64_t now, AssignmentList *placed);

void assignments_clear(AssignmentList *placed);

#endif
