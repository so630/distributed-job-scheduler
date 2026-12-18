#ifndef WORKER_CACHE_H
#define WORKER_CACHE_H

#include "job.h"

struct WorkerSession;

int worker_cache_open(void);
int worker_cache_limit(uint64_t *limit);
int worker_cache_program(struct WorkerSession *session, WorkerJob *job, Message *first);
int worker_cache_hit(struct WorkerSession *session, WorkerJob *job);
int worker_cache_inventory(int cache_fd, char (**hashes)[HASH_HEX_LENGTH + 1], uint32_t *count);
int worker_cache_send_list(struct WorkerSession *session, int force);
const char *worker_cache_entry_hash(const char *name);
int worker_cache_trim(struct WorkerSession *session);
void worker_cache_used(struct WorkerSession *session, WorkerJob *job);
void worker_cache_release(struct WorkerSession *session, WorkerJob *job);

#endif
