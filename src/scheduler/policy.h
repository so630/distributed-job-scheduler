#ifndef SCHEDULER_POLICY_H
#define SCHEDULER_POLICY_H

#include <stddef.h>
#include <stdint.h>

#include "state.h"

#define AGING_INTERVAL_MS 10000

typedef struct {
    Job *job;
    uint32_t effective_priority;
} RankedJob;

uint32_t policy_effective_priority(const Job *job, int64_t now_ms);

size_t policy_order_jobs(Job *const *jobs, size_t count, SchedulingAlgorithm algorithm,
                         int64_t now_ms, RankedJob *out);

int policy_fits(const Resources *free, const Resources *need);

int policy_compare_workers(const Worker *a, const Worker *b, const char *hash);

Worker *policy_pick_worker(Worker *const *workers, size_t count, const Resources *need,
                           const char *hash, uint32_t avoid, Worker **runner_up);

void policy_explain_choice(const Worker *chosen, const Worker *runner_up, const char *hash,
                           char *out, size_t size);

#endif
