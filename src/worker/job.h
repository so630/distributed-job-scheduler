#ifndef WORKER_JOB_H
#define WORKER_JOB_H

#include "../../include/protocol.h"
#include "measurements.h"
#include "hash.h"
#include <sys/types.h>
#include <sys/stat.h>

typedef struct {
    uint32_t id;
    uint32_t request_id;
    JobSpec spec;
    ExecutableKind kind;
    uint64_t file_size;
    char hash[HASH_HEX_LENGTH + 1];
    int cached;
    int cache_waiting;
    char cache_name[256];
    int cache_pinned;
    char directory[128];
    int directory_fd;
    int output_fd;
    off_t output_offset;
    pid_t pid;
    int exited;
    int status;
    int wait_error;
    int limit;
    int cancelled;
    int graceful_stop;
    int stop_signal;
    int64_t kill_deadline;
    uint8_t *checkpoint;
    uint32_t checkpoint_length;
    int checkpoint_fd;
    int checkpoint_sent;
    int checkpoint_oversize;
    struct stat checkpoint_stat;
    int transfer_complete;
    int64_t deadline;
    ProcessStats stats;
} WorkerJob;

typedef struct {
    ResultKind kind;
    uint32_t code;
    char reason[160];
} JobResult;

struct WorkerSession;

int worker_read_job(const Message *message, const Resources *capacity, WorkerJob *job);
int worker_prepare_job(struct WorkerSession *session, WorkerJob *job, Message *first);
int worker_receive_executable(struct WorkerSession *session, int file, WorkerJob *job, Message *first);
int worker_write_bytes(int file, const uint8_t *data, uint32_t length);
int worker_cleanup_job(WorkerJob *job);
int worker_execute_job(struct WorkerSession *session, WorkerJob *job, JobResult *result);
int worker_send_output(struct WorkerSession *session, WorkerJob *job);
int worker_prepare_checkpoint(WorkerJob *job);
int worker_send_checkpoint(struct WorkerSession *session, WorkerJob *job);

#endif
