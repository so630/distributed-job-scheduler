#ifndef WORKER_CONFIG_H
#define WORKER_CONFIG_H

#include <stdio.h>
#include "../../include/types.h"

typedef struct {
    Resources capacity;
    Resources advertised;
    Endpoint scheduler;
    uint16_t discovery_port;
    int has_fallback;
} WorkerConfig;

int worker_config_parse(int argc, char *argv[], WorkerConfig *config);
void worker_usage(FILE *stream, const char *program);

#endif
