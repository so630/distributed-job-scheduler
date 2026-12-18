#ifndef SCHEDULER_EVENTS_H
#define SCHEDULER_EVENTS_H

#include <stddef.h>
#include <stdint.h>

#include "types.h"

#define EVENT_TEXT_MAX 320u

typedef struct {
    char user[USERNAME_MAX + 1];
    uint32_t job_id;
    char text[EVENT_TEXT_MAX];
} Event;

typedef struct {
    Event *items;
    size_t count, capacity;
} EventList;

void events_add(EventList *list, const char *user, uint32_t job_id, const char *format, ...)
    __attribute__((format(printf, 4, 5)));

void events_send(EventList *list);

#endif
