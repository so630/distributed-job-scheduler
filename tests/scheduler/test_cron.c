#include <stdlib.h>
#include <string.h>

#include "../check.h"
#include "../../src/scheduler/cron.h"
#include "../../src/scheduler/state.h"

static JobSpec make_spec(const char *exe)
{
    JobSpec spec;
    memset(&spec, 0, sizeof spec);
    snprintf(spec.executable, sizeof spec.executable, "%s", exe);
    spec.resources = (Resources){1, 64, 0};
    spec.time_limit_sec = 10;
    spec.priority = 2;
    return spec;
}

static void clear(EventList *events)
{
    free(events->items);
    *events = (EventList){0};
}

static uint32_t add(const char *exe, const char *owner, uint32_t group, int preemptible,
                    uint32_t every, int64_t now)
{
    JobSpec spec = make_spec(exe);
    CronTemplate *t = cron_add(&spec, EXEC_PATH, owner, "", group, preemptible, every, now);
    CHECK(t != NULL);
    return t != NULL ? t->id : 0;
}

static CronTemplate find(uint32_t id)
{
    CronTemplate list[16];
    size_t n = cron_active(list, 16);
    for (size_t i = 0; i < n; i++)
        if (list[i].id == id)
            return list[i];
    CronTemplate none;
    memset(&none, 0, sizeof none);
    return none;
}

static void test_first_copy_and_interval(void)
{
    EventList events = {0};
    uint32_t id = add("healthcheck", "kaush", 3, 1, 30, 1000);
    CHECK(id == 1);

    cron_tick(1000, &events);
    CHECK(g_state.job_count == 1);
    Job *job = state_find_job(1);
    CHECK(job != NULL && job->state == JOB_QUEUED);
    CHECK(job != NULL && strcmp(job->owner, "kaush") == 0);
    CHECK(job != NULL && strcmp(job->spec.executable, "healthcheck") == 0);
    CHECK(job != NULL && job->group == 3 && job->preemptible == 1);
    CHECK(events.count == 1);
    CHECK(events.count == 1 && strcmp(events.items[0].user, "kaush") == 0);
    CHECK(events.count == 1 &&
          strcmp(events.items[0].text, "[Event] Cron 1 injected Job 1 (run #1).") == 0);
    clear(&events);

    cron_tick(30999, &events);
    CHECK(g_state.job_count == 1 && events.count == 0);
    cron_tick(31000, &events);
    CHECK(g_state.job_count == 2);
    CHECK(events.count == 1 &&
          strcmp(events.items[0].text, "[Event] Cron 1 injected Job 2 (run #2).") == 0);
    CHECK(find(id).runs == 2);
    clear(&events);
}

static void test_no_burst_after_a_long_gap(void)
{
    EventList events = {0};
    size_t before = g_state.job_count;
    cron_tick(500000, &events);
    CHECK(g_state.job_count == before + 1);
    cron_tick(500500, &events);
    CHECK(g_state.job_count == before + 1);
    cron_tick(530000, &events);
    CHECK(g_state.job_count == before + 2);
    clear(&events);
}

static void test_templates_are_independent(void)
{
    EventList events = {0};
    uint32_t id = add("backup", "mdot", 0, 0, 5, 600000);
    CHECK(id == 2);
    size_t before = g_state.job_count;
    cron_tick(600000, &events);
    CHECK(g_state.job_count == before + 2);
    Job *job = state_find_job((uint32_t)g_state.job_count);
    CHECK(job != NULL && strcmp(job->owner, "mdot") == 0 && job->group == 0 && !job->preemptible);
    CHECK(find(2).runs == 1 && find(2).every_sec == 5);
    clear(&events);
}

static void test_cancel(void)
{
    EventList events = {0};
    CronTemplate copy;
    char problem[96];
    CHECK(cron_cancel(1, &copy, problem, sizeof problem) == 0);
    CHECK(copy.id == 1 && copy.runs >= 4 && strcmp(copy.owner, "kaush") == 0);
    CHECK(cron_cancel(1, &copy, problem, sizeof problem) < 0);
    CHECK(strstr(problem, "already cancelled") != NULL);
    CHECK(cron_cancel(99, &copy, problem, sizeof problem) < 0);
    CHECK(strstr(problem, "no such cron template 99") != NULL);

    CronTemplate list[16];
    size_t n = cron_active(list, 16);
    CHECK(n == 1 && list[0].id == 2);

    Job *queued = state_find_job(1);
    CHECK(queued != NULL && queued->state == JOB_QUEUED);

    size_t before = g_state.job_count;
    cron_tick(700000, &events);
    CHECK(g_state.job_count == before + 1);
    Job *job = state_find_job((uint32_t)g_state.job_count);
    CHECK(job != NULL && strcmp(job->owner, "mdot") == 0);
    clear(&events);
}

static void test_queue_full_skips_a_run(void)
{
    EventList events = {0};
    size_t saved = g_state.queued_count;
    uint32_t runs = find(2).runs;
    size_t before = g_state.job_count;
    g_state.queued_count = QUEUE_CAPACITY;
    cron_tick(800000, &events);
    CHECK(g_state.job_count == before && events.count == 0);
    CHECK(find(2).runs == runs);
    g_state.queued_count = saved;
    cron_tick(805000, &events);
    CHECK(g_state.job_count == before + 1);
    clear(&events);
}

static void test_template_limit(void)
{
    JobSpec spec = make_spec("ls");
    size_t added = 0;
    while (cron_add(&spec, EXEC_PATH, "kg", "", 0, 0, 60, 900000) != NULL)
        added++;
    CHECK(added + 2 == CRON_TEMPLATES_MAX);
}

int main(void)
{
    state_init(FIFO);
    printf("cron tests\n");
    RUN(test_first_copy_and_interval);
    RUN(test_no_burst_after_a_long_gap);
    RUN(test_templates_are_independent);
    RUN(test_cancel);
    RUN(test_queue_full_skips_a_run);
    RUN(test_template_limit);
    return check_report("cron");
}
