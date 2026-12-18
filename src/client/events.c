#include "events.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "render.h"

#define PROMPT_TEXT "> "

static int prompt_interactive;
static int prompt_visible;

void prompt_init(int interactive)
{
    prompt_interactive = interactive;
    prompt_visible = 0;
}

void prompt_show(void)
{
    if (!prompt_interactive || prompt_visible)
        return;
    fputs(PROMPT_TEXT, stdout);
    fflush(stdout);
    prompt_visible = 1;
}

void prompt_consumed(void)
{
    prompt_visible = 0;
}

/* wipes the current prompt line with a carriage return and an erase-line escape so async text starts clean */
static int prompt_hide(void)
{
    if (!prompt_interactive || !prompt_visible)
        return 0;
    fputs("\r\033[K", stdout);
    prompt_visible = 0;
    return 1;
}

/* true when word appears in the first length bytes of text, which need not end in a nul */
static int contains(const uint8_t *text, uint32_t length, const char *word)
{
    size_t size = strlen(word);
    /* slide over every start position where the whole word still fits */
    for (uint32_t i = 0; size <= length && i <= length - size; i++)
        if (memcmp(text + i, word, size) == 0)
            return 1;
    return 0;
}

EventLevel event_level(const uint8_t *text, uint32_t length)
{
    if (contains(text, length, "DEAD") || contains(text, length, "LOST") ||
        contains(text, length, "FAILED_PERMANENT"))
        return EVENT_CRITICAL;
    if (contains(text, length, "SUSPECTED"))
        return EVENT_WARNING;
    return EVENT_INFO;
}

/* prints one event line, yellow or red only on a terminal and never when no_color is set */
static void print_event(const uint8_t *text, uint32_t length)
{
    EventLevel level = event_level(text, length);
    const char *colour = level == EVENT_CRITICAL ? "\033[31m" : level == EVENT_WARNING ? "\033[33m" : NULL;
    if (!prompt_interactive || getenv("NO_COLOR") != NULL)
        colour = NULL;
    /* trailing newlines are dropped so the colour reset lands before the line break */
    while (length > 0 && (text[length - 1] == '\n' || text[length - 1] == '\r'))
        length--;
    if (colour != NULL)
        fputs(colour, stdout);
    /* every event should start with [event], one that does not gets it so all event lines look alike */
    if (length < 7 || memcmp(text, "[Event]", 7) != 0)
        fputs("[Event] ", stdout);
    fwrite(text, 1, length, stdout);
    if (colour != NULL)
        fputs("\033[0m", stdout);
    fputc('\n', stdout);
}

void event_show(const Message *message)
{
    /* logs_data and logs_end can still arrive just after ctrl+c stopped a follow, they are dropped quietly */
    if (message->type == MSG_LOGS_DATA || message->type == MSG_LOGS_END)
        return;
    int had_prompt = prompt_hide();
    const uint8_t *text;
    uint32_t length;

    if (message->type == MSG_EVENT && decode_event(message, &text, &length) == 0) {
        print_event(text, length);
    } else if (message->type == MSG_ERROR) {
        uint32_t code;
        char reason[CLIENT_TEXT_MAX];
        if (decode_error(message, &code, reason, sizeof(reason)) == 0)
            print_error(stdout, code, reason);
        else
            fputs("[Client] Malformed error message from scheduler\n", stdout);
    } else {
        /* anything else unrequested is reported but ignored so one odd message never kills the session */
        printf("[Client] Ignoring unexpected message type %u (request %u)\n",
               (unsigned)message->type, (unsigned)message->request_id);
    }
    fflush(stdout);
    if (had_prompt)
        prompt_show();
}
