#include "cron.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "log.h"

#define FIRST_CRON_ID 1u

static CronTemplate *templates;
static size_t template_count, template_capacity;
static uint32_t next_cron_id = FIRST_CRON_ID;

CronTemplate *cron_add(const JobSpec *spec, ExecutableKind kind, const char *owner,
                       const char *hash, uint32_t group, int preemptible, uint32_t every_sec,
                       int64_t now)
{
    if (template_count == CRON_TEMPLATES_MAX)
        return NULL;
    if (template_count == template_capacity) {
        size_t capacity = template_capacity == 0 ? 16 : template_capacity * 2;
        CronTemplate *grown = realloc(templates, capacity * sizeof *grown);
        if (grown == NULL)
            return NULL;
        templates = grown;
        template_capacity = capacity;
    }
    CronTemplate *t = &templates[template_count++];
    memset(t, 0, sizeof *t);
    t->id = next_cron_id++;
    t->spec = *spec;
    t->kind = kind;
    snprintf(t->owner, sizeof t->owner, "%s", owner);
    snprintf(t->hash, sizeof t->hash, "%s", hash);
    t->group = group;
    t->preemptible = preemptible;
    t->every_sec = every_sec;
    t->next_due_ms = now;
    return t;
}

static void inject(CronTemplate *t, int64_t now, EventList *events)
{
    if (g_state.queued_count >= QUEUE_CAPACITY) {
        log_line("SCHEDULER", 0, "Cron %u: queue full (%u jobs), skipping this run",
                 (unsigned)t->id, (unsigned)QUEUE_CAPACITY);
        return;
    }
    Job *job = state_add_job(&t->spec, t->kind, t->owner);
    if (job == NULL) {
        log_line("SCHEDULER", 0, "Cron %u: out of memory, skipping this run", (unsigned)t->id);
        return;
    }
    job->group = t->group;
    job->preemptible = t->preemptible;
    snprintf(job->hash, sizeof job->hash, "%s", t->hash);
    job->queued_ms = now;
    t->runs++;
    log_line("SCHEDULER", 0, "Cron %u injected Job %u (run #%u, user %s, every %us)",
             (unsigned)t->id, (unsigned)job->id, (unsigned)t->runs, t->owner,
             (unsigned)t->every_sec);
    events_add(events, t->owner, job->id, "[Event] Cron %u injected Job %u (run #%u).",
               (unsigned)t->id, (unsigned)job->id, (unsigned)t->runs);
}

void cron_tick(int64_t now, EventList *events)
{
    for (size_t i = 0; i < template_count; i++) {
        CronTemplate *t = &templates[i];
        if (t->cancelled || now < t->next_due_ms)
            continue;
        inject(t, now, events);
        int64_t every_ms = (int64_t)t->every_sec * 1000;
        t->next_due_ms += every_ms;
        if (t->next_due_ms <= now)
            t->next_due_ms = now + every_ms;
    }
}

size_t cron_active(CronTemplate *out, size_t max)
{
    size_t n = 0;
    for (size_t i = 0; i < template_count && n < max; i++)
        if (!templates[i].cancelled)
            out[n++] = templates[i];
    return n;
}

int cron_cancel(uint32_t id, CronTemplate *out, char *problem, size_t size)
{
    for (size_t i = 0; i < template_count; i++) {
        CronTemplate *t = &templates[i];
        if (t->id != id)
            continue;
        if (t->cancelled) {
            snprintf(problem, size, "cron %u is already cancelled", (unsigned)id);
            return -1;
        }
        t->cancelled = 1;
        *out = *t;
        return 0;
    }
    snprintf(problem, size, "no such cron template %u", (unsigned)id);
    return -1;
}
