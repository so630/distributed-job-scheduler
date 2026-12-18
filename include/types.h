#ifndef TYPES_H
#define TYPES_H

#include <stdint.h>

#define USERNAME_MAX 31u
#define EXECUTABLE_PATH_MAX 4095u
#define QUEUE_CAPACITY 1024u
#define LOG_TAIL_BYTES 65536u
#define DISCOVERY_PORT 9999u
#define DISCOVERY_ATTEMPTS 3u
#define DISCOVERY_TIMEOUT_MS 2000u
#define TRANSFER_CHUNK_BYTES 65536u
#define RETRY_LIMIT 3u
/* heartbeat timing for 4c, one missed beat means suspected and three missed beats mean dead */
#define HEARTBEAT_INTERVAL_SEC 2u
#define HEARTBEAT_SUSPECT_MISSES 1u
#define HEARTBEAT_DEAD_MISSES 3u
/* milestone 3 limits: a depends_on list like 1,2,g3, the ids a submit can wait on, a hex sha-256 */
#define DEPENDS_ON_MAX 255u
#define SUBMIT_WAITS_MAX 256u
#define CACHE_HASH_MAX 64u

typedef enum {
    JOB_QUEUED = 1,
    JOB_RUNNING = 2,
    JOB_COMPLETED = 3,
    JOB_FAILED = 4,
    JOB_CANCELLED = 5,
    JOB_WAITING = 6,
    JOB_LOST = 7,
    JOB_FAILED_PERMANENT = 8
} JobState;

typedef enum {
    WORKER_ALIVE = 1,
    WORKER_SUSPECTED = 2,
    WORKER_DEAD = 3,
    WORKER_DRAINING = 4
} WorkerState;

typedef enum {
    FIFO = 1,
    PRIORITY = 2
} SchedulingAlgorithm;

typedef enum {
    EXEC_PATH = 1,
    EXEC_TRANSFER = 2
} ExecutableKind;

typedef enum {
    RESULT_EXITED = 1,
    RESULT_SIGNALED = 2,
    RESULT_TIMEOUT = 3,
    RESULT_SETUP_FAILED = 4
} ResultKind;

typedef struct {
    uint32_t cores;
    uint32_t ram_mb;
    uint32_t gpus;
} Resources;

typedef struct {
    char executable[EXECUTABLE_PATH_MAX + 1u];
    Resources resources;
    uint32_t time_limit_sec;
    uint32_t priority;
} JobSpec;

typedef struct {
    char ipv4[16];
    uint16_t port;
} Endpoint;

/* live usage of one running job, measured by the worker and shown by status, ram in mib */
typedef struct {
    uint32_t rss_mb;
    uint32_t peak_rss_mb;
    uint32_t page_faults;
    uint32_t cpu_time_ms;
} ResourceUsage;

#endif
