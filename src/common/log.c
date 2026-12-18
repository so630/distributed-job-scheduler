#include "../../include/log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <time.h>

static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;

void log_line(const char *component, uint32_t worker_id, const char *format, ...)
{
    char timestamp[9] = "00:00:00";
    struct tm local;
    va_list arguments;
    pthread_mutex_lock(&log_lock);
    time_t now = time(NULL);
    if (localtime_r(&now, &local) != NULL)
        strftime(timestamp, sizeof(timestamp), "%H:%M:%S", &local);
    fprintf(stdout, "[%s] [%s", timestamp, component);
    if (worker_id != 0)
        fprintf(stdout, " %u", (unsigned)worker_id);
    fputs("] ", stdout);
    va_start(arguments, format);
    vfprintf(stdout, format, arguments);
    va_end(arguments);
    fputc('\n', stdout);
    fflush(stdout);
    pthread_mutex_unlock(&log_lock);
}
