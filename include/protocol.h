#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stddef.h>
#include <stdint.h>
#include "types.h"

#define PROTOCOL_MAGIC UINT64_C(0x444f4f4d53444159)
#define PROTOCOL_HEADER_BYTES 24u
#define MAX_PAYLOAD_BYTES 1048576u

/* milestone 2 payloads, every integer is a big endian u32 written with put_u32 */
/* heartbeat, worker to scheduler every 2 s: cpu_load 0-100, running_jobs, n, then n heartbeat jobs */
/* cancel and kill_job carry the job id in the header and an empty payload, cancel_ok is empty */
/* logs: empty or follow 0 means a one time logs_reply, follow 1 starts logs_data until logs_end */
/* logs_data is one blob of new output, logs_end is final_state, logs_stop is empty with the job id */
/* logs_data and logs_end repeat the job id and the follow request id in their header */
/* drain is empty, status_reply adds job telemetry after the reason string */
#define LOGS_FOLLOW_OFF 0u
#define LOGS_FOLLOW_ON 1u
/* bytes per heartbeat job and per job telemetry block, used to check counts before reading */
#define HEARTBEAT_JOB_BYTES 20u
#define JOB_TELEMETRY_BYTES 24u
#define CACHE_HASH_HEX 40u
#define CACHE_HASHES_MAX 4096u
#define CHECKPOINT_MAX_BYTES 65536u
#define MIGRATE_GRACE_SEC 2u
#define STATUS_DETAIL_CHECKPOINT 2u
#define CHECKPOINT_INFO_BYTES 12u
#define CRON_TEMPLATES_MAX 1024u

/* milestone 3 payloads, all optional parts are only sent when used so milestone 2 peers keep working */
/* submit: jobspec, then optionally group, preemptible, every_sec and the depends_on string */
/* submit_ok: job_id, then for an extended submit only state, n and n job ids it waits on */
/* cron_ok: template_id, sent instead of submit_ok when the submit used -every */
/* crons is empty, crons_reply is n then n cron entries, cancel_cron carries the template id in the header */
/* job_assign: jobspec, kind, file_size, hash, cached, then a checkpoint blob, cached 1 means no file chunks follow */
/* cache_list: n then n hash strings, cache_miss carries the job id in the header and the hash string */
/* smallest possible cron entry and cache list entry, used to refuse a bogus count before reading */
#define CRON_ENTRY_MIN_BYTES 20u
#define CACHE_HASH_MIN_BYTES 4u

typedef enum {
    MSG_LOGIN = 1,
    MSG_LOGIN_OK = 2,
    MSG_REGISTER = 3,
    MSG_REGISTER_OK = 4,
    MSG_SUBMIT = 10,
    MSG_SUBMIT_OK = 11,
    MSG_NODES = 12,
    MSG_NODES_REPLY = 13,
    MSG_STATUS = 14,
    MSG_STATUS_REPLY = 15,
    MSG_LOGS = 16,
    MSG_LOGS_REPLY = 17,
    MSG_CANCEL = 18,
    MSG_CANCEL_OK = 19,
    MSG_LOGS_DATA = 20,
    MSG_LOGS_END = 21,
    MSG_LOGS_STOP = 22,
    MSG_CRON_OK = 23,
    MSG_CRONS = 24,
    MSG_CRONS_REPLY = 25,
    MSG_CANCEL_CRON = 26,
    MSG_CANCEL_CRON_OK = 27,
    MSG_MIGRATE = 28,
    MSG_MIGRATE_OK = 29,
    MSG_JOB_ASSIGN = 30,
    MSG_FILE_CHUNK = 31,
    MSG_FILE_END = 32,
    MSG_JOB_STARTED = 33,
    MSG_OUTPUT = 34,
    MSG_JOB_RESULT = 35,
    MSG_HEARTBEAT = 36,
    MSG_KILL_JOB = 37,
    MSG_DRAIN = 38,
    MSG_CACHE_LIST = 39,
    MSG_EVENT = 40,
    MSG_ERROR = 41,
    MSG_CACHE_MISS = 42,
    MSG_CHECKPOINT = 43
} MessageType;

typedef enum {
    ERROR_BAD_REQUEST = 1,
    ERROR_NOT_FOUND = 2,
    ERROR_QUEUE_FULL = 3,
    ERROR_UNSUPPORTED = 4,
    ERROR_IO = 5,
    ERROR_PROTOCOL = 6
} ErrorCode;

typedef struct {
    uint32_t type;
    uint32_t request_id;
    uint32_t job_id;
    uint32_t payload_length;
    uint8_t *payload;
} Message;

/* one job inside a heartbeat: u32 job_id, then rss_mb, peak_rss_mb, page_faults, cpu_time_ms */
typedef struct {
    uint32_t job_id;
    ResourceUsage usage;
} HeartbeatJob;

/* status_reply tail: attempts, the four usage numbers, then ram_limit_mb for the limit shown by status */
typedef struct {
    uint32_t attempts;
    ResourceUsage usage;
    uint32_t ram_limit_mb;
} JobTelemetry;

/* the optional tail of submit, group 0 means none, every_sec 0 means not a cron job */
typedef struct {
    uint32_t group;
    uint32_t preemptible;
    uint32_t every_sec;
    char depends_on[DEPENDS_ON_MAX + 1u];
} SubmitOptions;

/* submit_ok in either form, extended is 0 when only the job id was sent */
typedef struct {
    uint32_t job_id;
    int extended;
    uint32_t state;
    uint32_t wait_count;
    uint32_t waits_on[SUBMIT_WAITS_MAX];
} SubmitResult;

/* one cron template as listed by crons_reply, runs counts the jobs it has started so far */
typedef struct {
    uint32_t id;
    uint32_t every_sec;
    uint32_t runs;
    char user[USERNAME_MAX + 1u];
    char command[EXECUTABLE_PATH_MAX + 1u];
} CronEntry;

/* the cache tail of job_assign, the hash names the program and cached 1 means the worker has it */
typedef struct {
    char hash[CACHE_HASH_MAX + 1u];
    uint32_t cached;
} CacheInfo;

typedef struct {
    uint8_t *data;
    size_t capacity;
    size_t position;
    int error;
} Writer;

typedef struct {
    const uint8_t *data;
    size_t length;
    size_t position;
    int error;
} Reader;

void writer_init(Writer *writer, void *data, size_t capacity);
void put_u32(Writer *writer, uint32_t value);
void put_u64(Writer *writer, uint64_t value);
void put_blob(Writer *writer, const void *data, uint32_t length);
void put_string(Writer *writer, const char *value);
void put_resources(Writer *writer, const Resources *resources);
void put_job_spec(Writer *writer, const JobSpec *spec);
void reader_init(Reader *reader, const void *data, size_t length);
uint32_t get_u32(Reader *reader);
uint64_t get_u64(Reader *reader);
int get_blob(Reader *reader, const uint8_t **data, uint32_t *length);
int get_string(Reader *reader, char *out, size_t capacity);
int get_resources(Reader *reader, Resources *out);
int get_job_spec(Reader *reader, JobSpec *out);
void put_resource_usage(Writer *writer, const ResourceUsage *usage);
int get_resource_usage(Reader *reader, ResourceUsage *out);
/* writes the whole heartbeat payload, count jobs follow the three header numbers */
void put_heartbeat(Writer *writer, uint32_t cpu_load, uint32_t running_jobs,
                   const HeartbeatJob *jobs, uint32_t count);
/* reads the three header numbers and checks count against the bytes left, then call get_heartbeat_job count times */
int get_heartbeat_header(Reader *reader, uint32_t *cpu_load, uint32_t *running_jobs, uint32_t *count);
int get_heartbeat_job(Reader *reader, HeartbeatJob *out);
void put_job_telemetry(Writer *writer, const JobTelemetry *telemetry);
int get_job_telemetry(Reader *reader, JobTelemetry *out);
/* 1 when any milestone 3 submit option is set, only then is the extended submit sent */
int submit_options_used(const SubmitOptions *options);
void put_submit_options(Writer *writer, const SubmitOptions *options);
/* reads the tail after the jobspec, a submit that ends right after the jobspec gives all zero options */
int get_submit_options(Reader *reader, SubmitOptions *out);
/* writes the whole extended submit_ok, the plain one is still just put_u32 of the job id */
void put_submit_result(Writer *writer, const SubmitResult *result);
/* reads either form of submit_ok and must reach the end of the payload */
int get_submit_result(Reader *reader, SubmitResult *out);
void put_cron_entry(Writer *writer, const CronEntry *entry);
int get_cron_entry(Reader *reader, CronEntry *out);
/* reads n for crons_reply or cache_list and refuses a count the remaining bytes cannot hold */
int get_list_count(Reader *reader, uint32_t min_entry_bytes, uint32_t *count);
void put_cache_info(Writer *writer, const CacheInfo *info);
int get_cache_info(Reader *reader, CacheInfo *out);
int reader_finished(const Reader *reader);
void message_free(Message *message);

#endif
