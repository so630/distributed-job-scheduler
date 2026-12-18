#include "events.h"

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "state.h"

void events_add(EventList *list, const char *user, uint32_t job_id, const char *format, ...)
{
    if (list->count == list->capacity) {
        size_t capacity = list->capacity == 0 ? 4 : list->capacity * 2;
        Event *grown = realloc(list->items, capacity * sizeof *grown);
        if (grown == NULL)
            return;
        list->items = grown;
        list->capacity = capacity;
    }
    Event *event = &list->items[list->count++];
    snprintf(event->user, sizeof event->user, "%s", user);
    event->job_id = job_id;
    va_list args;
    va_start(args, format);
    vsnprintf(event->text, sizeof event->text, format, args);
    va_end(args);
}

static void queue_list(const EventList *list)
{
    for (size_t e = 0; e < list->count; e++)
        for (size_t s = 0; s < g_state.session_count; s++) {
            Session *session = g_state.sessions[s];
            if (strcmp(session->username, list->items[e].user) == 0)
                conn_queue_event(session->conn, list->items[e].job_id, list->items[e].text);
        }
}

void events_send(EventList *list)
{
    state_flush_logs();
    EventList *deferred = state_deferred_events();
    if (list->count > 0 || deferred->count > 0) {
        pthread_mutex_lock(&g_state.lock);
        queue_list(list);
        queue_list(deferred);
        pthread_mutex_unlock(&g_state.lock);
    }
    free(list->items);
    *list = (EventList){0};
    free(deferred->items);
    *deferred = (EventList){0};
}
