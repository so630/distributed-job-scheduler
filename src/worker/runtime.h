#ifndef WORKER_RUNTIME_H
#define WORKER_RUNTIME_H

#include "connection.h"
#include "job.h"
#include <pthread.h>
#include <signal.h>

extern volatile sig_atomic_t drain_requested;

#define DRAIN_REQUEST_ID 1u

typedef struct WorkerTask WorkerTask;

typedef struct WorkerSession {
    const WorkerConnection *connection;
    int cache_fd;
    uint64_t cache_limit_bytes;
    pthread_mutex_t cache_lock;
    pthread_mutex_t inventory_lock;
    int cache_changed;
    Resources available;
    pthread_mutex_t lock;
    pthread_mutex_t send_lock;
    pthread_mutex_t spawn_lock;
    pthread_cond_t idle;
    WorkerTask *jobs;
    size_t job_count;
    int stopping;
    int draining;
    int drain_sent;
    int drain_confirmed;
    int drained;
    int failed;
    uid_t user;
    gid_t group;
} WorkerSession;

struct WorkerTask {
    WorkerSession *session;
    WorkerJob job;
    int reserved;
    WorkerTask *next;
};

int worker_send_message(WorkerSession *session, const Message *message);
int worker_execution_user(uid_t *user, gid_t *group);
int64_t worker_time_ms(void);
int worker_send_heartbeat(WorkerSession *session);
void *worker_heartbeat_thread(void *argument);
int worker_cancel_job(WorkerSession *session, const Message *message);
int worker_install_signals(void);
void *worker_control_thread(void *argument);
void worker_connection_failed(WorkerSession *session);

#endif
