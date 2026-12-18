#ifndef CLUSTER_DISCOVERY_H
#define CLUSTER_DISCOVERY_H

#include "types.h"

#define DISCOVERY_REQUEST "DISCOVER_SCHEDULER"

int discover_scheduler(uint16_t discovery_port, Endpoint *scheduler);

#endif
