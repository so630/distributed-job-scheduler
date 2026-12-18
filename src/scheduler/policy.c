#include "policy.h"

#include <stdio.h>
#include <stdlib.h>

uint32_t policy_effective_priority(const Job *job, int64_t now_ms)
{
    uint32_t priority = job->spec.priority;
    int64_t waited = now_ms - job->queued_ms;
    if (waited <= 0 || priority <= 1)
        return priority;
    int64_t steps = waited / AGING_INTERVAL_MS;
    return steps >= (int64_t)(priority - 1) ? 1u : priority - (uint32_t)steps;
}

static int compare_fifo(const void *a, const void *b)
{
    const RankedJob *x = a, *y = b;
    return (x->job->id > y->job->id) - (x->job->id < y->job->id);
}

static int compare_priority(const void *a, const void *b)
{
    const RankedJob *x = a, *y = b;
    if (x->effective_priority != y->effective_priority)
        return x->effective_priority < y->effective_priority ? -1 : 1;
    return compare_fifo(a, b);
}

size_t policy_order_jobs(Job *const *jobs, size_t count, SchedulingAlgorithm algorithm,
                         int64_t now_ms, RankedJob *out)
{
    size_t n = 0;
    for (size_t i = 0; i < count; i++) {
        if (jobs[i]->state != JOB_QUEUED)
            continue;
        out[n].job = jobs[i];
        out[n].effective_priority = algorithm == PRIORITY
                                        ? policy_effective_priority(jobs[i], now_ms)
                                        : jobs[i]->spec.priority;
        n++;
    }
    qsort(out, n, sizeof *out, algorithm == PRIORITY ? compare_priority : compare_fifo);
    return n;
}

int policy_fits(const Resources *free, const Resources *need)
{
    return free->cores >= need->cores && free->ram_mb >= need->ram_mb &&
           free->gpus >= need->gpus;
}

int policy_compare_workers(const Worker *a, const Worker *b, const char *hash)
{
    int a_idle = a->running_jobs == 0, b_idle = b->running_jobs == 0;
    if (a_idle != b_idle)
        return a_idle ? -1 : 1;
    int a_cached = worker_has_program(a, hash), b_cached = worker_has_program(b, hash);
    if (a_cached != b_cached)
        return a_cached ? -1 : 1;
    if (a->cpu_load != b->cpu_load)
        return a->cpu_load < b->cpu_load ? -1 : 1;
    if (a->running_jobs != b->running_jobs)
        return a->running_jobs < b->running_jobs ? -1 : 1;
    return (a->id > b->id) - (a->id < b->id);
}

static Worker *pick(Worker *const *workers, size_t count, const Resources *need,
                    const char *hash, uint32_t skip, Worker **runner_up)
{
    Worker *best = NULL, *second = NULL;
    for (size_t i = 0; i < count; i++) {
        Worker *w = workers[i];
        if (w->state != WORKER_ALIVE || w->id == skip || !policy_fits(&w->free, need))
            continue;
        if (best == NULL || policy_compare_workers(w, best, hash) < 0) {
            second = best;
            best = w;
        } else if (second == NULL || policy_compare_workers(w, second, hash) < 0) {
            second = w;
        }
    }
    *runner_up = second;
    return best;
}

Worker *policy_pick_worker(Worker *const *workers, size_t count, const Resources *need,
                           const char *hash, uint32_t avoid, Worker **runner_up)
{
    Worker *second = NULL;
    Worker *best = NULL;
    if (avoid != 0)
        best = pick(workers, count, need, hash, avoid, &second);
    if (best == NULL)
        best = pick(workers, count, need, hash, 0, &second);
    if (runner_up != NULL)
        *runner_up = second;
    return best;
}

void policy_explain_choice(const Worker *chosen, const Worker *runner_up, const char *hash,
                           char *out, size_t size)
{
    if (runner_up == NULL) {
        snprintf(out, size, "only qualifying worker");
        return;
    }
    int c_idle = chosen->running_jobs == 0, r_idle = runner_up->running_jobs == 0;
    int c_cached = worker_has_program(chosen, hash), r_cached = worker_has_program(runner_up, hash);
    if (c_idle != r_idle)
        snprintf(out, size, "chosen over %u: idle vs busy", (unsigned)runner_up->id);
    else if (c_cached != r_cached)
        snprintf(out, size, "chosen over %u: binary cached vs not cached, both %s",
                 (unsigned)runner_up->id, c_idle ? "idle" : "busy");
    else if (chosen->cpu_load != runner_up->cpu_load)
        snprintf(out, size, "chosen over %u: CPU %u%% vs %u%%", (unsigned)runner_up->id,
                 (unsigned)chosen->cpu_load, (unsigned)runner_up->cpu_load);
    else if (chosen->running_jobs != runner_up->running_jobs)
        snprintf(out, size, "chosen over %u: %u vs %u running jobs", (unsigned)runner_up->id,
                 (unsigned)chosen->running_jobs, (unsigned)runner_up->running_jobs);
    else
        snprintf(out, size, "chosen over %u: equal, lower ID", (unsigned)runner_up->id);
}
