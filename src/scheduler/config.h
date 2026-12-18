#ifndef SCHEDULER_CONFIG_H
#define SCHEDULER_CONFIG_H

#include <stdint.h>
#include <stdio.h>
#include "types.h"

typedef struct {
    uint16_t tcp_port;
    uint16_t discovery_port;
    SchedulingAlgorithm algorithm;
} SchedulerConfig;

int scheduler_config_parse(int argc, char *argv[], SchedulerConfig *config);
void scheduler_usage(FILE *stream, const char *program);
const char *algorithm_name(SchedulingAlgorithm algorithm);

#endif
