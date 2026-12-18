#include "sched.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "cron.h"
#include "dispatch.h"
#include "events.h"
#include "handlers.h"
#include "log.h"
#include "policy.h"

#define PASS_INTERVAL_MS 1000
#define HEARTBEAT_INTERVAL_MS 2000
#define HEARTBEAT_GRACE_MS 500

typedef struct {
    uint32_t suspected[64];
    size_t suspected_count;
    WorkerDeath deaths[64];
    size_t death_count;
    EventList events;
} HealthChanges;

static uint32_t missed_heartbeats(const Worker *worker, int64_t now)
{
    int64_t silent = now - worker->last_heartbeat_ms;
    if (silent < HEARTBEAT_INTERVAL_MS + HEARTBEAT_GRACE_MS)
        return 0;
    return 1u + (uint32_t)((silent - HEARTBEAT_INTERVAL_MS - HEARTBEAT_GRACE_MS) /
                           HEARTBEAT_INTERVAL_MS);
}

static void check_heartbeats(int64_t now, HealthChanges *changes)
{
    for (size_t i = 0; i < g_state.worker_count; i++) {
        Worker *worker = g_state.workers[i];
        if (worker->state == WORKER_DEAD)
            continue;
        uint32_t missed = missed_heartbeats(worker, now);
        if (missed >= HEARTBEAT_DEAD_MISSES) {
            if (changes->death_count == sizeof changes->deaths / sizeof changes->deaths[0])
                return;
            state_mark_worker_dead(worker, &changes->events,
                                   &changes->deaths[changes->death_count++]);
        } else if (missed >= 1 && worker->state == WORKER_ALIVE) {
            if (changes->suspected_count == sizeof changes->suspected / sizeof changes->suspected[0])
                return;
            worker->state = WORKER_SUSPECTED;
            changes->suspected[changes->suspected_count++] = worker->id;
            char text[EVENT_TEXT_MAX];
            snprintf(text, sizeof text, "[Event] WARNING: Worker %u SUSPECTED (missed heartbeat).",
                     (unsigned)worker->id);
            state_warn_job_owners(worker->id, &changes->events, text);
        }
    }
}

static void report_health(HealthChanges *changes)
{
    for (size_t i = 0; i < changes->suspected_count; i++)
        log_line("SCHEDULER", 0, "Worker %u ALIVE -> SUSPECTED (missed heartbeat)",
                 (unsigned)changes->suspected[i]);
    for (size_t i = 0; i < changes->death_count; i++)
        report_worker_death(&changes->deaths[i], "3 missed heartbeats");
    events_send(&changes->events);
    changes->suspected_count = 0;
    changes->death_count = 0;
}

static int assignments_push(AssignmentList *list, const Assignment *item)
{
    if (list->count == list->capacity) {
        size_t capacity = list->capacity == 0 ? 8 : list->capacity * 2;
        Assignment *grown = realloc(list->items, capacity * sizeof *grown);
        if (grown == NULL)
            return -1;
        list->items = grown;
        list->capacity = capacity;
    }
    list->items[list->count++] = *item;
    return 0;
}

void assignments_clear(AssignmentList *placed)
{
    for (size_t i = 0; i < placed->count; i++)
        conn_unref(placed->items[i].conn);
    placed->count = 0;
}

static uint32_t last_blocked_job;

static void reserve(Resources *free, const Resources *need)
{
    free->cores -= need->cores;
    free->ram_mb -= need->ram_mb;
    free->gpus -= need->gpus;
}

#define QUOTA_USERS_MAX 256

typedef struct {
    char user[USERNAME_MAX + 1];
    uint32_t cores;
} UserCores;

typedef struct {
    UserCores users[QUOTA_USERS_MAX];
    size_t count;
    uint32_t cluster_cores;
} QuotaTable;

static UserCores *quota_entry(QuotaTable *table, const char *user)
{
    for (size_t i = 0; i < table->count; i++)
        if (strcmp(table->users[i].user, user) == 0)
            return &table->users[i];
    if (table->count == QUOTA_USERS_MAX)
        return NULL;
    UserCores *entry = &table->users[table->count++];
    snprintf(entry->user, sizeof entry->user, "%s", user);
    entry->cores = 0;
    return entry;
}

static void quota_build(QuotaTable *table)
{
    table->count = 0;
    table->cluster_cores = 0;
    for (size_t i = 0; i < g_state.worker_count; i++)
        if (g_state.workers[i]->state != WORKER_DEAD)
            table->cluster_cores += g_state.workers[i]->total.cores;
    for (size_t i = 0; i < g_state.job_count; i++) {
        Job *job = g_state.jobs[i];
        if (job->state != JOB_RUNNING)
            continue;
        UserCores *entry = quota_entry(table, job->owner);
        if (entry != NULL)
            entry->cores += job->spec.resources.cores;
    }
}

static int over_quota(QuotaTable *table, const char *user)
{
    UserCores *entry = quota_entry(table, user);
    return entry != NULL && table->cluster_cores > 0 &&
           (uint64_t)entry->cores * 2u > table->cluster_cores;
}

static Job *quota_rival(QuotaTable *table, const RankedJob *order, size_t n, const Job *job)
{
    for (size_t k = 0; k < n; k++) {
        Job *other = order[k].job;
        if (other->state == JOB_QUEUED && strcmp(other->owner, job->owner) != 0 &&
            !over_quota(table, other->owner))
            return other;
    }
    return NULL;
}

static int victim_before(const Job *a, const Job *b)
{
    if (a->spec.priority != b->spec.priority)
        return a->spec.priority > b->spec.priority;
    return a->id > b->id;
}

static int fits_after(const Resources *free, const Resources *freed, const Resources *need)
{
    return free->cores + freed->cores >= need->cores && free->ram_mb + freed->ram_mb >= need->ram_mb &&
           free->gpus + freed->gpus >= need->gpus;
}

static size_t plan_victims(const Worker *worker, const Job *job, Job **victims)
{
    Job *candidates[PREEMPT_VICTIMS_MAX * 4];
    size_t count = 0;
    for (size_t i = 0; i < g_state.job_count && count < sizeof candidates / sizeof candidates[0]; i++) {
        Job *other = g_state.jobs[i];
        if (other->state == JOB_RUNNING && other->worker_id == worker->id && other->preemptible &&
            other->spec.priority > job->spec.priority)
            candidates[count++] = other;
    }
    for (size_t a = 1; a < count; a++)
        for (size_t b = a; b > 0 && victim_before(candidates[b], candidates[b - 1]); b--) {
            Job *swap = candidates[b];
            candidates[b] = candidates[b - 1];
            candidates[b - 1] = swap;
        }

    Resources freed = {0, 0, 0};
    size_t chosen = 0;
    for (size_t k = 0; k < count && chosen < PREEMPT_VICTIMS_MAX; k++) {
        if (fits_after(&worker->free, &freed, &job->spec.resources))
            break;
        victims[chosen++] = candidates[k];
        freed.cores += candidates[k]->spec.resources.cores;
        freed.ram_mb += candidates[k]->spec.resources.ram_mb;
        freed.gpus += candidates[k]->spec.resources.gpus;
    }
    return fits_after(&worker->free, &freed, &job->spec.resources) ? chosen : SIZE_MAX;
}

static Worker *find_preemption(const Job *job, Job **victims, size_t *victim_count)
{
    Worker *best = NULL;
    size_t best_count = SIZE_MAX;
    Job *plan[PREEMPT_VICTIMS_MAX];
    for (size_t i = 0; i < g_state.worker_count; i++) {
        Worker *worker = g_state.workers[i];
        if (worker->state != WORKER_ALIVE)
            continue;
        size_t count = plan_victims(worker, job, plan);
        if (count == SIZE_MAX || count == 0)
            continue;
        if (best == NULL || count < best_count ||
            (count == best_count && policy_compare_workers(worker, best, job->hash) < 0)) {
            best = worker;
            best_count = count;
            memcpy(victims, plan, count * sizeof *plan);
        }
    }
    *victim_count = best == NULL ? 0 : best_count;
    return best;
}

static void preempt(Job *victim, const Job *by, int64_t now)
{
    state_release_job(victim);
    victim->preemptions++;
    victim->held_for = by->id;
    victim->worker_id = 0;
    victim->queued_ms = now;
    log_line("SCHEDULER", 0, "Job %u RUNNING -> QUEUED (preempted by priority 1 Job %u)",
             (unsigned)victim->id, (unsigned)by->id);
    events_add(state_deferred_events(), victim->owner, victim->id,
               "[Event] Job %u preempted by Job %u; back to QUEUED (not counted as an attempt).",
               (unsigned)victim->id, (unsigned)by->id);
    job_set_state(victim, JOB_QUEUED);
}

void sched_pass(int64_t now, AssignmentList *placed)
{
    if (g_state.queued_count == 0 || g_state.worker_count == 0)
        return;

    RankedJob *order = malloc(g_state.queued_count * sizeof *order);
    if (order == NULL)
        return;
    size_t n = policy_order_jobs(g_state.jobs, g_state.job_count, g_state.algorithm, now,
                                 order);
    QuotaTable *quota = malloc(sizeof *quota);
    if (quota == NULL) {
        free(order);
        return;
    }
    quota_build(quota);

    for (size_t i = 0; i < n; i++) {
        Job *job = order[i].job;
        const Resources *need = &job->spec.resources;
        if (job->held_for != 0) {
            Job *holder = state_find_job(job->held_for);
            if (holder != NULL && holder->state == JOB_QUEUED)
                continue;
            job->held_for = 0;
        }
        if (job->migrate_from != 0) {
            Worker *old = state_find_worker(job->migrate_from);
            if (old != NULL && old->state != WORKER_DEAD && now < job->migrate_until_ms)
                continue;
            job->migrate_from = 0;
        }
        if (over_quota(quota, job->owner)) {
            Job *rival = quota_rival(quota, order, n, job);
            if (rival != NULL) {
                if (job->quota_logged_for != rival->id) {
                    job->quota_logged_for = rival->id;
                    log_line("SCHEDULER", 0,
                             "Skipping Job %u (user %s, quota exceeded) in favor of Job %u (user %s)",
                             (unsigned)job->id, job->owner, (unsigned)rival->id, rival->owner);
                }
                continue;
            }
        }
        Worker *runner_up = NULL;
        Worker *worker = policy_pick_worker(g_state.workers, g_state.worker_count, need,
                                            job->hash, job->avoid_worker, &runner_up);
        Job *victims[PREEMPT_VICTIMS_MAX];
        size_t victim_count = 0;
        if (worker == NULL && job->spec.priority == 1)
            worker = find_preemption(job, victims, &victim_count);

        if (worker == NULL) {
            if (g_state.algorithm == FIFO) {
                if (last_blocked_job != job->id) {
                    last_blocked_job = job->id;
                    log_line("SCHEDULER", 0,
                             "Job %u waiting: no worker has %u cores, %uMB RAM, %u GPU free "
                             "(FIFO holds later jobs)",
                             (unsigned)job->id, (unsigned)need->cores,
                             (unsigned)need->ram_mb, (unsigned)need->gpus);
                }
                break;
            }
            continue;
        }

        Assignment item = {
            .job_id = job->id,
            .worker_id = worker->id,
            .attempt = job->attempts + 1,
            .shown_attempt = job_counted_attempts(job) + 1,
            .priority = job->spec.priority,
            .effective_priority = order[i].effective_priority,
            .kind = job->kind,
            .spec = job->spec,
            .cached = worker->extended && job->kind == EXEC_TRANSFER &&
                      worker_has_program(worker, job->hash),
            .extended = worker->extended,
            .conn = worker->conn,
        };
        snprintf(item.hash, sizeof item.hash, "%s", job->hash);
        snprintf(item.owner, sizeof item.owner, "%s", job->owner);
        if (victim_count > 0) {
            size_t used = (size_t)snprintf(item.why, sizeof item.why, "preempting");
            for (size_t v = 0; v < victim_count; v++) {
                item.victims[v] = victims[v]->id;
                item.victim_attempts[v] = victims[v]->attempts;
                if (used < sizeof item.why)
                    used += (size_t)snprintf(item.why + used, sizeof item.why - used, "%s Job %u",
                                             v ? "," : "", (unsigned)victims[v]->id);
            }
            item.victim_count = (uint32_t)victim_count;
        } else {
            Worker *avoided = state_find_worker(job->avoid_worker);
            if (avoided != NULL && avoided != worker && avoided->state == WORKER_ALIVE &&
                policy_fits(&avoided->free, need))
                snprintf(item.why, sizeof item.why, "chosen over %u: job was migrated off it",
                         (unsigned)avoided->id);
            else
                policy_explain_choice(worker, runner_up, job->hash, item.why, sizeof item.why);
        }
        if (assignments_push(placed, &item) < 0)
            break;
        for (size_t v = 0; v < victim_count; v++)
            preempt(victims[v], job, now);

        conn_ref(worker->conn);
        worker->conn->pending_assignments++;
        reserve(&worker->free, need);
        worker->running_jobs++;
        job->worker_id = worker->id;
        job->attempts++;
        job->quota_logged_for = 0;
        job->avoid_worker = 0;
        job->migrate_from = 0;
        job_set_state(job, JOB_RUNNING);
        UserCores *held = quota_entry(quota, job->owner);
        if (held != NULL)
            held->cores += need->cores;
        if (last_blocked_job == job->id)
            last_blocked_job = 0;
    }
    free(quota);
    free(order);
}

static void act_on_assignments(AssignmentList *placed)
{
    EventList events = {0};
    for (size_t i = 0; i < placed->count; i++) {
        Assignment *a = &placed->items[i];
        log_line("SCHEDULER", 0, "Job %u -> Worker %u (%s)", (unsigned)a->job_id,
                 (unsigned)a->worker_id, a->why);
        if (a->effective_priority != a->priority)
            log_line("SCHEDULER", 0, "Job %u QUEUED -> RUNNING on Worker %u (priority %u aged to %u)",
                     (unsigned)a->job_id, (unsigned)a->worker_id, (unsigned)a->priority,
                     (unsigned)a->effective_priority);
        else if (a->shown_attempt > 1)
            log_line("SCHEDULER", 0, "Job %u QUEUED -> RUNNING on Worker %u (attempt %u)",
                     (unsigned)a->job_id, (unsigned)a->worker_id, (unsigned)a->shown_attempt);
        else
            log_line("SCHEDULER", 0, "Job %u QUEUED -> RUNNING on Worker %u",
                     (unsigned)a->job_id, (unsigned)a->worker_id);
        if (a->shown_attempt > 1)
            events_add(&events, a->owner, a->job_id,
                       "[Event] Job %u (attempt %u) RUNNING on Worker %u.",
                       (unsigned)a->job_id, (unsigned)a->shown_attempt, (unsigned)a->worker_id);
        else
            events_add(&events, a->owner, a->job_id, "[Event] Job %u RUNNING on Worker %u.",
                       (unsigned)a->job_id, (unsigned)a->worker_id);
    }
    events_send(&events);

    for (size_t i = 0; i < placed->count; i++)
        dispatch_start(&placed->items[i]);
    placed->count = 0;
}

static void *sched_thread(void *arg)
{
    (void)arg;
    AssignmentList placed = {0};

    pthread_mutex_lock(&g_state.lock);
    for (;;) {
        struct timespec deadline;
        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += PASS_INTERVAL_MS / 1000;

        while (!g_state.pass_requested) {
            int err = pthread_cond_timedwait(&g_state.wake, &g_state.lock, &deadline);
            if (err == ETIMEDOUT)
                break;
        }
        g_state.pass_requested = 0;

        int64_t now = now_ms();
        HealthChanges health = {0};
        check_heartbeats(now, &health);
        cron_tick(now, &health.events);
        sched_pass(now, &placed);

        if (placed.count > 0 || health.suspected_count > 0 || health.death_count > 0 ||
            health.events.count > 0) {
            pthread_mutex_unlock(&g_state.lock);
            report_health(&health);
            act_on_assignments(&placed);
            pthread_mutex_lock(&g_state.lock);
        }
    }
    return NULL;
}

int sched_start(void)
{
    pthread_t thread;
    int err = pthread_create(&thread, NULL, sched_thread, NULL);
    if (err != 0) {
        errno = err;
        return -1;
    }
    pthread_detach(thread);
    return 0;
}
