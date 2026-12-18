#ifndef SCHEDULER_STATE_H
#define SCHEDULER_STATE_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>

#include "conn.h"
#include "events.h"
#include "protocol.h"
#include "types.h"

#define FIRST_WORKER_ID 1001u
#define FIRST_JOB_ID 1u
#define JOB_REASON_MAX 256u

typedef struct {
    uint32_t id;
    WorkerState state;
    Connection *conn;
    Resources total;
    Resources free;
    uint32_t running_jobs;
    uint32_t cpu_load;
    int64_t last_heartbeat_ms;
    int extended;
    char (*cached)[CACHE_HASH_HEX + 1];
    size_t cached_count, cached_capacity;
} Worker;

typedef struct Follower {
    struct Follower *next;
    Connection *conn;
    uint32_t request_id;
} Follower;

typedef struct {
    uint32_t id;
    JobState state;
    JobSpec spec;
    ExecutableKind kind;
    char owner[USERNAME_MAX + 1];
    int64_t submitted_ms;
    int64_t queued_ms;
    uint32_t worker_id;
    uint32_t attempts;
    char reason[JOB_REASON_MAX];

    int has_usage;
    uint32_t rss_mb;
    uint32_t peak_rss_mb;
    uint32_t page_faults;
    uint32_t cpu_time_ms;

    uint8_t *out;
    size_t out_len;
    size_t out_start;

    Follower *followers;

    uint32_t group;
    uint32_t *deps;
    uint32_t dep_count;
    int preemptible;
    uint32_t quota_logged_for;
    uint32_t preemptions;
    uint32_t held_for;

    char hash[CACHE_HASH_HEX + 1];
    uint64_t sent_size;

    uint8_t *checkpoint;
    uint32_t checkpoint_len;
    uint32_t checkpoint_number;
    int64_t checkpoint_ms;
    uint32_t migrations;
    uint32_t avoid_worker;
    uint32_t migrate_from;
    uint32_t migrate_attempt;
    int64_t migrate_until_ms;
} Job;

typedef struct {
    Connection *conn;
    char username[USERNAME_MAX + 1];
} Session;

typedef struct {
    pthread_mutex_t lock;
    pthread_cond_t wake;
    int pass_requested;
    SchedulingAlgorithm algorithm;

    uint32_t next_worker_id;
    uint32_t next_job_id;

    Worker **workers;
    size_t worker_count, worker_capacity;
    Job **jobs;
    size_t job_count, job_capacity;
    size_t queued_count;
    Session **sessions;
    size_t session_count, session_capacity;
} SchedulerState;

extern SchedulerState g_state;

void state_init(SchedulingAlgorithm algorithm);

int64_t now_ms(void);

void state_wake(void);

Worker *state_add_worker(uint32_t id, Connection *conn, const Resources *total);
Worker *state_find_worker(uint32_t id);

Job *state_add_job(const JobSpec *spec, ExecutableKind kind, const char *owner);
Job *state_find_job(uint32_t id);
void job_set_state(Job *job, JobState state);
void state_release_job(Job *job);

typedef struct {
    uint32_t job_id;
    uint32_t attempt;
    int permanent;
} RescuedJob;

size_t state_rescue_worker_jobs(uint32_t worker_id, EventList *events, RescuedJob **rescued);

typedef struct {
    uint32_t worker_id;
    uint32_t running;
    Connection *dropped;
    RescuedJob *rescued;
    size_t rescued_count;
} WorkerDeath;

void state_warn_job_owners(uint32_t worker_id, EventList *events, const char *text);
void state_mark_worker_dead(Worker *worker, EventList *events, WorkerDeath *death);

void job_append_output(Job *job, const uint8_t *data, size_t length);

const char *job_state_name(JobState state);
int job_is_finished(const Job *job);
int job_add_follower(Job *job, Connection *conn, uint32_t request_id);
int job_remove_follower(Job *job, Connection *conn);
void job_send_to_followers(Job *job, const uint8_t *data, size_t length);
void state_remove_follows(Connection *conn);

void state_notify_owner(const char *owner, uint32_t job_id, const char *format, ...)
    __attribute__((format(printf, 3, 4)));
int state_group_exists(uint32_t group);
uint32_t job_counted_attempts(const Job *job);
EventList *state_deferred_events(void);
void state_flush_logs(void);
size_t job_copy_output(const Job *job, uint8_t *out);

int worker_has_program(const Worker *worker, const char *hash);
void worker_add_program(Worker *worker, const char *hash);
void worker_remove_program(Worker *worker, const char *hash);
void worker_clear_programs(Worker *worker);

Session *state_add_session(Connection *conn, const char *username);
Connection *state_remove_session(Connection *conn);

#endif
