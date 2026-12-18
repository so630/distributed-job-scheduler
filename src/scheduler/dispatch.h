#ifndef SCHEDULER_DISPATCH_H
#define SCHEDULER_DISPATCH_H

#include "sched.h"

void dispatch_start(const Assignment *assignment);
int dispatch_confirm_drain(Connection *conn);

#endif
