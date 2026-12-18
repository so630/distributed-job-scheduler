#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "../check.h"
#include "follow.h"
#include "interrupt.h"
#include "net.h"

/* the fake scheduler side of each test runs in a thread on the other end of a socket pair */
typedef struct {
    int fd;
    int interrupt_write_fd;
    int scenario;
    Message first;
    Message second;
} Fake;

static int unsolicited_count;
static void count_unsolicited(const Message *message)
{
    (void)message;
    unsolicited_count++;
}

/* sends one message whose payload is a single blob or string, which covers logs_data and event */
static void send_blob(int fd, uint32_t type, uint32_t request, uint32_t job, const char *text)
{
    uint8_t buffer[128];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_blob(&writer, text, (uint32_t)strlen(text));
    Message message = {type, request, job, (uint32_t)writer.position, buffer};
    send_message(fd, &message, NULL);
}

static void send_u32(int fd, uint32_t type, uint32_t request, uint32_t job, uint32_t value)
{
    uint8_t buffer[4];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, value);
    Message message = {type, request, job, 4, buffer};
    send_message(fd, &message, NULL);
}

/* reads the follow request, then plays one scenario, scenario numbers match the tests below */
static void *fake_scheduler(void *argument)
{
    Fake *fake = argument;
    if (recv_message(fake->fd, &fake->first) != 1)
        return NULL;
    uint32_t request = fake->first.request_id;
    if (fake->scenario == 1) {
        send_blob(fake->fd, MSG_LOGS_DATA, request, 5, "hello ");
        send_blob(fake->fd, MSG_EVENT, 0, 0, "[Event] Worker 1002 SUSPECTED");
        send_blob(fake->fd, MSG_LOGS_DATA, request, 5, "world\n");
        send_blob(fake->fd, MSG_LOGS_DATA, 77, 9, "other job");
        send_u32(fake->fd, MSG_LOGS_END, request, 5, JOB_COMPLETED);
    } else if (fake->scenario == 2) {
        send_blob(fake->fd, MSG_LOGS_DATA, request, 5, "partial");
        /* give the client time to print, then press ctrl+c by writing to its pipe */
        usleep(50000);
        if (write(fake->interrupt_write_fd, "x", 1) != 1)
            return NULL;
        recv_message(fake->fd, &fake->second);
    } else if (fake->scenario == 3) {
        uint8_t buffer[64];
        Writer writer;
        writer_init(&writer, buffer, sizeof(buffer));
        put_u32(&writer, ERROR_NOT_FOUND);
        put_string(&writer, "no such job");
        Message error = {MSG_ERROR, request, 5, (uint32_t)writer.position, buffer};
        send_message(fake->fd, &error, NULL);
    }
    /* scenario 4 sends nothing, closing the socket below looks like a dead scheduler */
    close(fake->fd);
    return NULL;
}

/* runs follow_logs for job 5 against the fake, capturing what it prints */
static int run_follow(Fake *fake, int interrupt_read_fd, char *printed, size_t size)
{
    int fds[2];
    CHECK(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    fake->fd = fds[1];
    Session session = {0};
    session.fd = fds[0];
    session.next_request_id = 1;
    session.on_unsolicited = count_unsolicited;
    unsolicited_count = 0;

    pthread_t thread;
    pthread_create(&thread, NULL, fake_scheduler, fake);
    FILE *out = tmpfile();
    int result = follow_logs(&session, 5, interrupt_read_fd, out);
    pthread_join(thread, NULL);
    rewind(out);
    size_t count = fread(printed, 1, size - 1, out);
    printed[count] = '\0';
    fclose(out);
    close(fds[0]);
    return result;
}

/* the follow request is logs for job 5 with payload u32 1, as agreed in step 0 */
static void check_follow_request(const Message *request)
{
    CHECK(request->type == MSG_LOGS && request->job_id == 5);
    CHECK(request->payload_length == 4 && request->payload != NULL && request->payload[3] == 1);
}

static void test_streams_output_until_logs_end(void)
{
    Fake fake = {0};
    fake.scenario = 1;
    char printed[256];
    CHECK(run_follow(&fake, -1, printed, sizeof(printed)) == SESSION_OK);
    check_follow_request(&fake.first);
    /* the event in the middle forces a line break, and the footer follows the last line */
    CHECK(strcmp(printed, "hello \nworld\n-- Job 5 finished --\n") == 0);
    /* the event and the other job's output went to the normal handler, not into this output */
    CHECK(unsolicited_count == 2);
    message_free(&fake.first);
}

static void test_ctrl_c_sends_logs_stop(void)
{
    int pipe_fds[2];
    CHECK(pipe(pipe_fds) == 0);
    /* nonblocking like the real pipe from interrupt_init, or interrupt_take would wait for more bytes */
    fcntl(pipe_fds[0], F_SETFL, O_NONBLOCK);
    Fake fake = {0};
    fake.scenario = 2;
    fake.interrupt_write_fd = pipe_fds[1];
    char printed[256];
    CHECK(run_follow(&fake, pipe_fds[0], printed, sizeof(printed)) == SESSION_OK);
    CHECK(strcmp(printed, "partial\nStopped following job 5.\n") == 0);
    /* the second message the scheduler saw is logs_stop for the same job with an empty payload */
    CHECK(fake.second.type == MSG_LOGS_STOP && fake.second.job_id == 5);
    CHECK(fake.second.payload_length == 0);
    message_free(&fake.first);
    message_free(&fake.second);
    close(pipe_fds[0]);
    close(pipe_fds[1]);
}

static void test_error_reply_ends_follow(void)
{
    Fake fake = {0};
    fake.scenario = 3;
    char printed[256];
    CHECK(run_follow(&fake, -1, printed, sizeof(printed)) == SESSION_OK);
    CHECK(strcmp(printed, "Error (NOT_FOUND): no such job\n") == 0);
    message_free(&fake.first);
}

static void test_closed_connection_is_io_error(void)
{
    Fake fake = {0};
    fake.scenario = 4;
    char printed[64];
    CHECK(run_follow(&fake, -1, printed, sizeof(printed)) == SESSION_IO_ERROR);
    message_free(&fake.first);
}

/* a real sigint must reach the pipe instead of killing the test, and several presses read as one */
static void test_sigint_handler(void)
{
    int fd = interrupt_init();
    CHECK(fd >= 0);
    CHECK(interrupt_take(fd) == 0);
    raise(SIGINT);
    raise(SIGINT);
    CHECK(interrupt_take(fd) == 1);
    CHECK(interrupt_take(fd) == 0);
}

int main(void)
{
    if (net_init() < 0)
        return 1;
    RUN(test_streams_output_until_logs_end);
    RUN(test_ctrl_c_sends_logs_stop);
    RUN(test_error_reply_ends_follow);
    RUN(test_closed_connection_is_io_error);
    RUN(test_sigint_handler);
    return check_report("test_follow");
}
