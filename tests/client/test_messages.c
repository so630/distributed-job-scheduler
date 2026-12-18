#include <errno.h>
#include <string.h>

#include "../check.h"
#include "protocol.h"

/* the new message numbers must not collide with each other or with milestone 1 numbers */
static void test_message_numbers_are_distinct(void)
{
    const uint32_t numbers[] = {
        MSG_LOGIN, MSG_LOGIN_OK, MSG_REGISTER, MSG_REGISTER_OK, MSG_SUBMIT, MSG_SUBMIT_OK,
        MSG_NODES, MSG_NODES_REPLY, MSG_STATUS, MSG_STATUS_REPLY, MSG_LOGS, MSG_LOGS_REPLY,
        MSG_CANCEL, MSG_CANCEL_OK, MSG_LOGS_DATA, MSG_LOGS_END, MSG_LOGS_STOP,
        MSG_JOB_ASSIGN, MSG_FILE_CHUNK, MSG_FILE_END, MSG_JOB_STARTED, MSG_OUTPUT,
        MSG_JOB_RESULT, MSG_HEARTBEAT, MSG_KILL_JOB, MSG_DRAIN, MSG_EVENT, MSG_ERROR,
        MSG_CRON_OK, MSG_CRONS, MSG_CRONS_REPLY, MSG_CANCEL_CRON, MSG_CANCEL_CRON_OK,
        MSG_CACHE_LIST, MSG_CACHE_MISS};
    size_t count = sizeof(numbers) / sizeof(numbers[0]);
    int clash = 0;
    /* compare every pair once */
    for (size_t i = 0; i < count; i++)
        for (size_t j = i + 1; j < count; j++)
            if (numbers[i] == numbers[j])
                clash = 1;
    CHECK(!clash);
}

/* a heartbeat with two jobs is 12 header bytes plus 20 bytes per job and reads back field for field */
static void test_heartbeat_round_trip(void)
{
    HeartbeatJob jobs[2] = {{5, {45, 52, 1200, 3400}}, {9, {1, 2, 3, 4}}};
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_heartbeat(&writer, 61, 2, jobs, 2);
    CHECK(writer.error == 0 && writer.position == 12 + 2 * HEARTBEAT_JOB_BYTES);

    Reader reader;
    uint32_t load, running, count;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_heartbeat_header(&reader, &load, &running, &count) == 0);
    CHECK(load == 61 && running == 2 && count == 2);
    HeartbeatJob back;
    CHECK(get_heartbeat_job(&reader, &back) == 0);
    CHECK(back.job_id == 5 && back.usage.rss_mb == 45 && back.usage.peak_rss_mb == 52);
    CHECK(back.usage.page_faults == 1200 && back.usage.cpu_time_ms == 3400);
    CHECK(get_heartbeat_job(&reader, &back) == 0 && back.job_id == 9);
    CHECK(reader_finished(&reader));
}

/* an idle worker sends a heartbeat with no jobs, which is exactly the 12 header bytes */
static void test_heartbeat_without_jobs(void)
{
    uint8_t buffer[16];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_heartbeat(&writer, 3, 0, NULL, 0);
    CHECK(writer.error == 0 && writer.position == 12);
    Reader reader;
    uint32_t load, running, count;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_heartbeat_header(&reader, &load, &running, &count) == 0 && count == 0);
    CHECK(reader_finished(&reader));
}

/* a count that does not match the bytes that follow is refused before any job is read */
static void test_heartbeat_bad_count(void)
{
    HeartbeatJob job = {1, {1, 1, 1, 1}};
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_heartbeat(&writer, 10, 1, &job, 1);
    /* overwrite the count field, the third u32, with 3 while only one job follows */
    buffer[11] = 3;
    Reader reader;
    uint32_t load, running, count;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_heartbeat_header(&reader, &load, &running, &count) == -1);
    CHECK(reader.error == EPROTO);
    /* a huge count must fail the same way instead of overflowing the size check */
    buffer[8] = buffer[9] = buffer[10] = buffer[11] = 0xff;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_heartbeat_header(&reader, &load, &running, &count) == -1);
}

/* the status telemetry block is attempts, four usage numbers, then the ram limit */
static void test_job_telemetry_round_trip(void)
{
    JobTelemetry sent = {2, {45, 60, 812, 1530}, 1024};
    uint8_t buffer[32];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_job_telemetry(&writer, &sent);
    CHECK(writer.error == 0 && writer.position == JOB_TELEMETRY_BYTES);
    /* the first byte group is attempts and the last is the ram limit, checked raw to pin the order */
    CHECK(buffer[3] == 2 && buffer[22] == 0x04 && buffer[23] == 0x00);

    JobTelemetry back;
    Reader reader;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_job_telemetry(&reader, &back) == 0);
    CHECK(back.attempts == 2 && back.usage.rss_mb == 45 && back.usage.peak_rss_mb == 60);
    CHECK(back.usage.page_faults == 812 && back.usage.cpu_time_ms == 1530);
    CHECK(back.ram_limit_mb == 1024);
    CHECK(reader_finished(&reader));
}

static void test_job_telemetry_too_short(void)
{
    uint8_t buffer[JOB_TELEMETRY_BYTES - 4] = {0};
    JobTelemetry back;
    Reader reader;
    reader_init(&reader, buffer, sizeof(buffer));
    CHECK(get_job_telemetry(&reader, &back) == -1);
}

/* the submit tail is group, preemptible, every_sec, depends_on, and a plain submit reads back as all zero */
static void test_submit_options_round_trip(void)
{
    SubmitOptions sent = {3, 1, 60, "1,2,g3"}, back;
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_submit_options(&writer, &sent);
    CHECK(writer.error == 0 && writer.position == 12 + 4 + 6);
    CHECK(submit_options_used(&sent));

    Reader reader;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_submit_options(&reader, &back) == 0 && reader_finished(&reader));
    CHECK(back.group == 3 && back.preemptible == 1 && back.every_sec == 60);
    CHECK(strcmp(back.depends_on, "1,2,g3") == 0);

    /* an empty tail is the milestone 2 layout and must not count as used */
    reader_init(&reader, buffer, 0);
    CHECK(get_submit_options(&reader, &back) == 0 && !submit_options_used(&back));
    /* preemptible is a yes or no flag, anything above 1 is refused */
    buffer[7] = 2;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_submit_options(&reader, &back) == -1);
}

/* submit_ok is either a lone job id or the extended form with the ids it waits on */
static void test_submit_result_both_forms(void)
{
    SubmitResult sent = {0}, back;
    sent.job_id = 7;
    sent.state = JOB_WAITING;
    sent.wait_count = 2;
    sent.waits_on[0] = 1;
    sent.waits_on[1] = 4;
    uint8_t buffer[64];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_submit_result(&writer, &sent);
    CHECK(writer.error == 0 && writer.position == 12 + 8);

    Reader reader;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_submit_result(&reader, &back) == 0 && reader_finished(&reader));
    CHECK(back.extended && back.job_id == 7 && back.state == JOB_WAITING);
    CHECK(back.wait_count == 2 && back.waits_on[0] == 1 && back.waits_on[1] == 4);

    /* the plain form is just the id and reads back as queued */
    reader_init(&reader, buffer, 4);
    CHECK(get_submit_result(&reader, &back) == 0 && !back.extended);
    CHECK(back.job_id == 7 && back.state == JOB_QUEUED && back.wait_count == 0);

    /* a wait count that does not match the bytes left is refused */
    buffer[11] = 3;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_submit_result(&reader, &back) == -1);
}

/* crons_reply is a count then entries, a count larger than the bytes can hold is refused up front */
static void test_cron_list(void)
{
    CronEntry entries[2] = {{1, 60, 4, "mdot", "/bin/date"}, {2, 5, 0, "kaush", "./backup.sh"}};
    uint8_t buffer[128];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_u32(&writer, 2);
    put_cron_entry(&writer, &entries[0]);
    put_cron_entry(&writer, &entries[1]);
    CHECK(writer.error == 0);

    Reader reader;
    uint32_t count;
    CronEntry back;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_list_count(&reader, CRON_ENTRY_MIN_BYTES, &count) == 0 && count == 2);
    CHECK(get_cron_entry(&reader, &back) == 0);
    CHECK(back.id == 1 && back.every_sec == 60 && back.runs == 4);
    CHECK(strcmp(back.user, "mdot") == 0 && strcmp(back.command, "/bin/date") == 0);
    CHECK(get_cron_entry(&reader, &back) == 0 && strcmp(back.command, "./backup.sh") == 0);
    CHECK(reader_finished(&reader));

    buffer[3] = 200;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_list_count(&reader, CRON_ENTRY_MIN_BYTES, &count) == -1);
}

/* the job_assign cache tail is a hash string and a 0 or 1 flag */
static void test_cache_info(void)
{
    CacheInfo sent = {"9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08", 1}, back;
    uint8_t buffer[96];
    Writer writer;
    writer_init(&writer, buffer, sizeof(buffer));
    put_cache_info(&writer, &sent);
    CHECK(writer.error == 0 && writer.position == 4 + 64 + 4);

    Reader reader;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_cache_info(&reader, &back) == 0 && reader_finished(&reader));
    CHECK(strcmp(back.hash, sent.hash) == 0 && back.cached == 1);

    buffer[writer.position - 1] = 2;
    reader_init(&reader, buffer, writer.position);
    CHECK(get_cache_info(&reader, &back) == -1);
}

int main(void)
{
    RUN(test_message_numbers_are_distinct);
    RUN(test_heartbeat_round_trip);
    RUN(test_heartbeat_without_jobs);
    RUN(test_heartbeat_bad_count);
    RUN(test_job_telemetry_round_trip);
    RUN(test_job_telemetry_too_short);
    RUN(test_submit_options_round_trip);
    RUN(test_submit_result_both_forms);
    RUN(test_cron_list);
    RUN(test_cache_info);
    return check_report("test_messages");
}
