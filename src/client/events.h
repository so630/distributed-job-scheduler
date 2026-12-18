#ifndef CLIENT_EVENTS_H
#define CLIENT_EVENTS_H

#include <stdint.h>

#include "protocol.h"

/* interactive means stdin and stdout are terminals, only then is a prompt drawn and redrawn */
void prompt_init(int interactive);

/* prints the prompt if it is not already on screen */
void prompt_show(void);

/* records that the user pressed enter, so the prompt line is no longer the current line */
void prompt_consumed(void);

/* how loud an event is shown, decided by the words the scheduler put in it */
typedef enum {
    EVENT_INFO = 0,
    EVENT_WARNING,
    EVENT_CRITICAL
} EventLevel;

/* suspected is a warning, dead, lost and failed_permanent are critical, everything else is info */
EventLevel event_level(const uint8_t *text, uint32_t length);

/* prints a message that arrived without a request, keeping the prompt usable afterwards */
void event_show(const Message *message);

#endif
