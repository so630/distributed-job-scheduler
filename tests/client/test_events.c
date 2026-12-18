#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "../check.h"
#include "events.h"

/* event_show writes to stdout, so stdout is pointed at a temp file while it runs and read back after */
static char printed[512];
static void show_and_capture(const Message *message)
{
    fflush(stdout);
    int saved = dup(STDOUT_FILENO);
    FILE *capture = tmpfile();
    dup2(fileno(capture), STDOUT_FILENO);
    event_show(message);
    fflush(stdout);
    dup2(saved, STDOUT_FILENO);
    close(saved);
    rewind(capture);
    size_t count = fread(printed, 1, sizeof(printed) - 1, capture);
    printed[count] = '\0';
    fclose(capture);
}

/* builds an event message whose string payload is text */
static Message event_message(uint8_t *buffer, size_t size, const char *text)
{
    Writer writer;
    writer_init(&writer, buffer, size);
    put_string(&writer, text);
    Message message = {MSG_EVENT, 0, 0, (uint32_t)writer.position, buffer};
    return message;
}

static int level_of(const char *text)
{
    return event_level((const uint8_t *)text, (uint32_t)strlen(text));
}

/* the wording of rishabh's events decides the colour, plain progress events stay uncoloured */
static void test_event_levels(void)
{
    CHECK(level_of("[Event] Worker 1002 SUSPECTED (missed heartbeat)") == EVENT_WARNING);
    CHECK(level_of("[Event] Worker 1002 DEAD, rescuing its jobs") == EVENT_CRITICAL);
    CHECK(level_of("[Event] Job 2 RUNNING -> LOST -> QUEUED") == EVENT_CRITICAL);
    CHECK(level_of("[Event] Job 2 FAILED_PERMANENT after 3 attempts") == EVENT_CRITICAL);
    CHECK(level_of("[Event] Job 2 (attempt 2) RUNNING on Worker 1002") == EVENT_INFO);
    CHECK(level_of("[Event] Job 3 RUNNING -> CANCELLED (requested by mdot).") == EVENT_INFO);
    CHECK(level_of("") == EVENT_INFO);
    /* only the first length bytes count, so a match past the end must not be seen */
    CHECK(event_level((const uint8_t *)"Worker DEAD", 6) == EVENT_INFO);
}

/* without a terminal there is no colour and no prompt, so the text comes out exactly as sent */
static void test_event_printed_plainly(void)
{
    uint8_t buffer[128];
    prompt_init(0);
    Message message = event_message(buffer, sizeof(buffer), "[Event] Worker 1002 DEAD");
    show_and_capture(&message);
    CHECK(strcmp(printed, "[Event] Worker 1002 DEAD\n") == 0);
}

/* an event without the agreed prefix gets it, so every event line looks the same */
static void test_missing_prefix_added(void)
{
    uint8_t buffer[128];
    prompt_init(0);
    Message message = event_message(buffer, sizeof(buffer), "Job 4 COMPLETED\n");
    show_and_capture(&message);
    CHECK(strcmp(printed, "[Event] Job 4 COMPLETED\n") == 0);
}

/* on a terminal a warning is wrapped in yellow and the prompt comes back after it */
static void test_colour_and_prompt_redraw(void)
{
    uint8_t buffer[128];
    unsetenv("NO_COLOR");
    prompt_init(1);
    prompt_show();
    Message message = event_message(buffer, sizeof(buffer), "[Event] Worker 7 SUSPECTED");
    show_and_capture(&message);
    CHECK(strcmp(printed, "\r\033[K\033[33m[Event] Worker 7 SUSPECTED\033[0m\n> ") == 0);
    /* no_color turns the colour off but keeps the prompt handling */
    setenv("NO_COLOR", "1", 1);
    show_and_capture(&message);
    CHECK(strcmp(printed, "\r\033[K[Event] Worker 7 SUSPECTED\n> ") == 0);
    unsetenv("NO_COLOR");
    prompt_consumed();
    prompt_init(0);
}

/* stray follow output after ctrl+c is dropped, other odd messages are reported in one line */
static void test_stray_messages(void)
{
    uint8_t buffer[16];
    prompt_init(0);
    Message data = event_message(buffer, sizeof(buffer), "late output");
    data.type = MSG_LOGS_DATA;
    show_and_capture(&data);
    CHECK(printed[0] == '\0');
    Message odd = {MSG_NODES_REPLY, 9, 0, 0, NULL};
    show_and_capture(&odd);
    CHECK(strstr(printed, "Ignoring unexpected message type 13") != NULL);
}

int main(void)
{
    RUN(test_event_levels);
    RUN(test_event_printed_plainly);
    RUN(test_missing_prefix_added);
    RUN(test_colour_and_prompt_redraw);
    RUN(test_stray_messages);
    return check_report("test_events");
}
