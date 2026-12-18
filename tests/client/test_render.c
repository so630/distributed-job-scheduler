#include <stdlib.h>
#include <string.h>

#include "../check.h"
#include "render.h"

/* wraps an encoded payload in a message the way recv_message would hand it over */
static Message wrap(uint32_t type, uint32_t job_id, uint8_t *payload, size_t length)
{
    Message message = {type, 1, job_id, (uint32_t)length, length ? payload : NULL};
    return message;
}

/* prints into a temporary file and reads it back so the exact output text can be checked */
static char printed[4096];
static FILE *capture_start(void)
{
    FILE *stream = tmpfile();
    CHECK(stream != NULL);
    return stream;
}

static const char *capture_end(FILE *stream)
{
    rewind(stream);
    size_t count = fread(printed, 1, sizeof(printed) - 1, stream);
    printed[count] = '\0';
    fclose(stream);
    return printed;
}

static void test_submit_ok(void)
{
    uint8_t buffer[8];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, 17);
    Message message = wrap(MSG_SUBMIT_OK, 17, buffer, writer.position);
    uint32_t job_id = 0;
    CHECK(decode_submit_ok(&message, &job_id) == 0 && job_id == 17);

    /* job id 0 is never valid and a payload with extra bytes is malformed */
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, 0);
    message = wrap(MSG_SUBMIT_OK, 0, buffer, writer.position);
    CHECK(decode_submit_ok(&message, &job_id) == -1);
    message = wrap(MSG_SUBMIT_OK, 0, buffer, 8);
    CHECK(decode_submit_ok(&message, &job_id) == -1);
}

/* encodes a nodes reply the same way handle_nodes does in the scheduler */
static size_t encode_nodes(uint8_t *buffer, size_t size, uint32_t claimed_count, uint32_t real_count)
{
    Writer writer;
    writer_init(&writer, buffer, size);
    put_u32(&writer, claimed_count);
    for (uint32_t i = 0; i < real_count; i++) {
        put_u32(&writer, 1001 + i);
        put_u32(&writer, WORKER_ALIVE);
        put_resources(&writer, &(Resources){1, 256, 0});
        put_resources(&writer, &(Resources){4, 1024, 1});
        put_u32(&writer, 3);
    }
    return writer.position;
}

/* renders an extended submit_ok with the given state and waits, returning the printed text */
static const char *render_submit(uint32_t state, uint32_t count, uint32_t first, uint32_t second)
{
    SubmitResult result = {0};
    result.job_id = 7;
    result.state = state;
    result.wait_count = count;
    result.waits_on[0] = first;
    result.waits_on[1] = second;
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_submit_result(&writer, &result);
    Message message = wrap(MSG_SUBMIT_OK, 7, buffer, writer.position);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    return capture_end(stream);
}

static void test_submit_waiting_and_cancelled(void)
{
    CHECK(strcmp(render_submit(JOB_WAITING, 1, 1, 0), "Job 7 submitted (WAITING on Job 1).\n") == 0);
    CHECK(strcmp(render_submit(JOB_WAITING, 2, 1, 4), "Job 7 submitted (WAITING on Job 1, Job 4).\n") == 0);
    CHECK(strcmp(render_submit(JOB_QUEUED, 0, 0, 0), "Job 7 submitted.\n") == 0);
    CHECK(strstr(render_submit(JOB_CANCELLED, 0, 0, 0), "CANCELLED (a dependency already failed)") != NULL);
}

static void test_cron_ok(void)
{
    uint8_t buffer[4] = {0, 0, 0, 2};
    Message message = wrap(MSG_CRON_OK, 0, buffer, 4);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream), "Cron 2 created, its first job starts now.\n") == 0);
    message = wrap(MSG_CRON_OK, 0, buffer, 0);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == -1);
    capture_end(stream);
}

/* a crons reply prints one row per template, an empty one says so, a bad count is malformed */
static void test_crons_reply(void)
{
    CronEntry entry = {1, 60, 4, "mdot", "/bin/date"};
    uint8_t buffer[96];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, 1);
    put_cron_entry(&writer, &entry);
    Message message = wrap(MSG_CRONS_REPLY, 0, buffer, writer.position);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    const char *text = capture_end(stream);
    CHECK(strstr(text, "CRON") != NULL && strstr(text, "COMMAND") != NULL);
    CHECK(strstr(text, "1      60s       4      mdot         /bin/date") != NULL);

    uint8_t empty[4] = {0};
    message = wrap(MSG_CRONS_REPLY, 0, empty, 4);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream), "No cron templates.\n") == 0);
    buffer[3] = 9;
    message = wrap(MSG_CRONS_REPLY, 0, buffer, writer.position);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == -1);
    capture_end(stream);

    message = wrap(MSG_CANCEL_CRON_OK, 3, NULL, 0);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream), "Cron 3 cancelled.\n") == 0);
}

/* migrate_ok prints the exact line from the remaining work split, or the restart wording for checkpoint 0 */
static void test_migrate_ok(void)
{
    uint8_t buffer[8] = {0, 0, 0x03, 0xe9, 0, 0, 0, 5};
    Message message = wrap(MSG_MIGRATE_OK, 1, buffer, 8);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream),
                 "Migrating Job 1 off Worker 1001. It will resume from checkpoint #5.\n") == 0);
    buffer[7] = 0;
    stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strstr(capture_end(stream), "restart from the beginning") != NULL);
    message = wrap(MSG_MIGRATE_OK, 1, buffer, 4);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == -1);
    capture_end(stream);
}

static void test_nodes_decode_and_print(void)
{
    uint8_t buffer[256];
    size_t length = encode_nodes(buffer, sizeof(buffer), 2, 2);
    Message message = wrap(MSG_NODES_REPLY, 0, buffer, length);
    NodeInfo *nodes = NULL;
    uint32_t count = 0;
    CHECK(decode_nodes(&message, &nodes, &count) == 0 && count == 2);
    CHECK(nodes[1].id == 1002 && nodes[1].free.ram_mb == 256 && nodes[1].total.cores == 4);

    FILE *stream = capture_start();
    print_nodes(stream, nodes, count);
    const char *text = capture_end(stream);
    CHECK(strstr(text, "WORKER") != NULL && strstr(text, "1002") != NULL);
    CHECK(strstr(text, "ALIVE") != NULL && strstr(text, "1/4") != NULL);
    CHECK(strstr(text, "256/1024") != NULL);
    free(nodes);
}

/* a count that does not match the payload size is refused before any allocation happens */
static void test_nodes_count_mismatch(void)
{
    uint8_t buffer[256];
    NodeInfo *nodes = NULL;
    uint32_t count = 0;
    size_t length = encode_nodes(buffer, sizeof(buffer), 3, 2);
    Message message = wrap(MSG_NODES_REPLY, 0, buffer, length);
    CHECK(decode_nodes(&message, &nodes, &count) == -1 && nodes == NULL);
    length = encode_nodes(buffer, sizeof(buffer), 0xffffffffu, 0);
    message = wrap(MSG_NODES_REPLY, 0, buffer, length);
    CHECK(decode_nodes(&message, &nodes, &count) == -1 && nodes == NULL);
}

static void test_nodes_empty(void)
{
    uint8_t buffer[8];
    size_t length = encode_nodes(buffer, sizeof(buffer), 0, 0);
    Message message = wrap(MSG_NODES_REPLY, 0, buffer, length);
    NodeInfo *nodes = NULL;
    uint32_t count = 9;
    CHECK(decode_nodes(&message, &nodes, &count) == 0 && count == 0 && nodes == NULL);
    FILE *stream = capture_start();
    print_nodes(stream, nodes, count);
    CHECK(strstr(capture_end(stream), "No workers") != NULL);
}

static void test_status_decode_and_print(void)
{
    uint8_t buffer[128];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, JOB_FAILED);
    put_u32(&writer, 1001);
    put_string(&writer, "soham");
    put_string(&writer, "exited with code 2");
    Message message = wrap(MSG_STATUS_REPLY, 5, buffer, writer.position);

    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    const char *text = capture_end(stream);
    CHECK(strstr(text, "Job 5: FAILED on worker 1001 (owner soham)") != NULL);
    CHECK(strstr(text, "Reason: exited with code 2") != NULL);
}

/* a queued job has worker 0 and no reason, so neither should appear in the output */
static void test_status_unplaced_job(void)
{
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, JOB_QUEUED);
    put_u32(&writer, 0);
    put_string(&writer, "ana");
    put_string(&writer, "");
    Message message = wrap(MSG_STATUS_REPLY, 2, buffer, writer.position);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    const char *text = capture_end(stream);
    CHECK(strcmp(text, "Job 2: QUEUED (owner ana)\n") == 0);
}

/* encodes a status reply, with the telemetry block only when telemetry is not null */
static size_t encode_status(uint8_t *buffer, size_t size, uint32_t state, const JobTelemetry *telemetry)
{
    Writer writer;
    writer_init(&writer, buffer, size);
    put_u32(&writer, state);
    put_u32(&writer, 1001);
    put_string(&writer, "mdot");
    put_string(&writer, "");
    if (telemetry != NULL)
        put_job_telemetry(&writer, telemetry);
    return writer.position;
}

/* a running job prints the exact ram line from spec 5d plus faults, cpu time and attempts */
static void test_status_running_telemetry(void)
{
    uint8_t buffer[128];
    JobTelemetry telemetry = {2, {45, 60, 812, 1530}, 1024};
    size_t length = encode_status(buffer, sizeof(buffer), JOB_RUNNING, &telemetry);
    Message message = wrap(MSG_STATUS_REPLY, 5, buffer, length);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream),
                 "Job 5: RUNNING on worker 1001 (owner mdot)\n"
                 "  Attempts: 2\n"
                 "  Current RAM: 45MB / 1024MB Limit (peak 60MB)\n"
                 "  Page faults: 812\n"
                 "  CPU time: 1.530s\n") == 0);
}

/* a finished job shows its peak instead of a current value, and a queued one shows only attempts */
static void test_status_finished_and_queued_telemetry(void)
{
    uint8_t buffer[128];
    JobTelemetry done = {1, {0, 70, 900, 2001}, 512};
    size_t length = encode_status(buffer, sizeof(buffer), JOB_COMPLETED, &done);
    Message message = wrap(MSG_STATUS_REPLY, 6, buffer, length);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    const char *text = capture_end(stream);
    CHECK(strstr(text, "  Peak RAM: 70MB / 512MB Limit\n") != NULL);
    CHECK(strstr(text, "Current RAM") == NULL && strstr(text, "CPU time: 2.001s") != NULL);

    JobTelemetry queued = {1, {0, 0, 0, 0}, 256};
    length = encode_status(buffer, sizeof(buffer), JOB_QUEUED, &queued);
    message = wrap(MSG_STATUS_REPLY, 7, buffer, length);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream), "Job 7: QUEUED on worker 1001 (owner mdot)\n  Attempts: 1\n") == 0);
}

/* the milestone 1 layout still decodes, and a cut off telemetry block is malformed */
static void test_status_layouts(void)
{
    uint8_t buffer[128];
    StatusInfo status;
    size_t length = encode_status(buffer, sizeof(buffer), JOB_RUNNING, NULL);
    Message message = wrap(MSG_STATUS_REPLY, 5, buffer, length);
    CHECK(decode_status(&message, &status) == 0 && status.has_telemetry == 0);
    JobTelemetry telemetry = {1, {1, 1, 1, 1}, 64};
    length = encode_status(buffer, sizeof(buffer), JOB_RUNNING, &telemetry);
    message = wrap(MSG_STATUS_REPLY, 5, buffer, length);
    CHECK(decode_status(&message, &status) == 0 && status.has_telemetry == 1);
    message = wrap(MSG_STATUS_REPLY, 5, buffer, length - 4);
    CHECK(decode_status(&message, &status) == -1);
}

/* encodes a running job's status with telemetry and the three checkpoint numbers */
static size_t encode_checkpoint_status(uint8_t *buffer, size_t size, uint32_t number, uint32_t bytes,
                                       uint32_t age_ms)
{
    JobTelemetry telemetry = {1, {10, 12, 5, 900}, 64};
    size_t length = encode_status(buffer, size, JOB_RUNNING, &telemetry);
    Writer writer;
    writer_init(&writer, buffer + length, size - length);
    put_u32(&writer, number);
    put_u32(&writer, bytes);
    put_u32(&writer, age_ms);
    return length + writer.position;
}

/* the checkpoint line shows number, size and age, all zero says none yet, a cut field is malformed */
static void test_status_checkpoint(void)
{
    uint8_t buffer[160];
    size_t length = encode_checkpoint_status(buffer, sizeof(buffer), 5, 2458, 3250);
    Message message = wrap(MSG_STATUS_REPLY, 1, buffer, length);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strstr(capture_end(stream), "  Checkpoint: #5, 2.4 KB, saved 3.2s ago\n") != NULL);

    length = encode_checkpoint_status(buffer, sizeof(buffer), 2, 700, 40);
    message = wrap(MSG_STATUS_REPLY, 1, buffer, length);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strstr(capture_end(stream), "  Checkpoint: #2, 700 bytes, saved 0.0s ago\n") != NULL);

    length = encode_checkpoint_status(buffer, sizeof(buffer), 0, 0, 0);
    message = wrap(MSG_STATUS_REPLY, 1, buffer, length);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strstr(capture_end(stream), "  Checkpoint: none yet\n") != NULL);

    message = wrap(MSG_STATUS_REPLY, 1, buffer, length - 4);
    StatusInfo status;
    CHECK(decode_status(&message, &status) == -1);
}

static void test_logs_binary_and_empty(void)
{
    uint8_t buffer[32];
    const uint8_t output[4] = {'h', 0, 'i', '\n'};
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_blob(&writer, output, sizeof(output));
    Message message = wrap(MSG_LOGS_REPLY, 3, buffer, writer.position);
    const uint8_t *data;
    uint32_t length;
    CHECK(decode_logs(&message, &data, &length) == 0);
    CHECK(length == 4 && memcmp(data, output, 4) == 0);

    /* an empty log is a four byte blob, an empty payload is a malformed reply */
    writer_init(&writer, buffer, sizeof(buffer));
    put_blob(&writer, NULL, 0);
    message = wrap(MSG_LOGS_REPLY, 3, buffer, writer.position);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strstr(capture_end(stream), "no output yet") != NULL);
    message = wrap(MSG_LOGS_REPLY, 3, buffer, 0);
    CHECK(decode_logs(&message, &data, &length) == -1);
}

static void test_error_reply(void)
{
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, ERROR_QUEUE_FULL);
    put_string(&writer, "queue is full, try again later");
    Message message = wrap(MSG_ERROR, 0, buffer, writer.position);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream), "Error (QUEUE_FULL): queue is full, try again later\n") == 0);
}

static void test_event_payload(void)
{
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_string(&writer, "[Event] Job 4 COMPLETED");
    Message message = wrap(MSG_EVENT, 0, buffer, writer.position);
    const uint8_t *text;
    uint32_t length;
    CHECK(decode_event(&message, &text, &length) == 0);
    CHECK(length == 23 && memcmp(text, "[Event] Job 4 COMPLETED", 23) == 0);
}

/* unknown numbers must map to a name instead of crashing or printing garbage */
static void test_names(void)
{
    CHECK(strcmp(job_state_name(JOB_RUNNING), "RUNNING") == 0);
    CHECK(strcmp(job_state_name(999), "UNKNOWN") == 0);
    CHECK(strcmp(worker_state_name(WORKER_DEAD), "DEAD") == 0);
    CHECK(strcmp(error_code_name(ERROR_NOT_FOUND), "NOT_FOUND") == 0);
    CHECK(strcmp(error_code_name(0), "UNKNOWN") == 0);
}

/* a reply type the client never asked for is reported as not understood */
/* cancel_ok prints the job id from the header, a payload or a missing job id is malformed */
static void test_cancel_ok(void)
{
    uint8_t extra[4] = {0};
    Message message = wrap(MSG_CANCEL_OK, 3, NULL, 0);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == 0);
    CHECK(strcmp(capture_end(stream), "Job 3 cancelled.\n") == 0);
    message = wrap(MSG_CANCEL_OK, 3, extra, 4);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == -1);
    capture_end(stream);
    message = wrap(MSG_CANCEL_OK, 0, NULL, 0);
    stream = capture_start();
    CHECK(render_reply(stream, &message) == -1);
    capture_end(stream);
}

static void test_unknown_reply_type(void)
{
    Message message = wrap(MSG_JOB_RESULT, 0, NULL, 0);
    FILE *stream = capture_start();
    CHECK(render_reply(stream, &message) == -1);
    capture_end(stream);
}

int main(void)
{
    RUN(test_submit_ok);
    RUN(test_submit_waiting_and_cancelled);
    RUN(test_cron_ok);
    RUN(test_crons_reply);
    RUN(test_migrate_ok);
    RUN(test_nodes_decode_and_print);
    RUN(test_nodes_count_mismatch);
    RUN(test_nodes_empty);
    RUN(test_status_decode_and_print);
    RUN(test_status_unplaced_job);
    RUN(test_status_running_telemetry);
    RUN(test_status_finished_and_queued_telemetry);
    RUN(test_status_layouts);
    RUN(test_status_checkpoint);
    RUN(test_logs_binary_and_empty);
    RUN(test_error_reply);
    RUN(test_event_payload);
    RUN(test_names);
    RUN(test_cancel_ok);
    RUN(test_unknown_reply_type);
    return check_report("test_render");
}
