#ifndef WORKER_CONNECTION_H
#define WORKER_CONNECTION_H

#include "../../include/types.h"

typedef struct {
    int fd;
    uint32_t worker_id;
} WorkerConnection;

int worker_connect(const Endpoint *scheduler);
int worker_register(int fd, const Resources *resources, uint32_t *worker_id, int cache_fd);
int worker_wait(const WorkerConnection *connection, const Resources *capacity,
                int cache_fd, uint64_t cache_limit_bytes);

#endif
