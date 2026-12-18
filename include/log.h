#ifndef LOG_H
#define LOG_H

#include <stdint.h>

void log_line(const char *component, uint32_t worker_id, const char *format, ...);

#endif
