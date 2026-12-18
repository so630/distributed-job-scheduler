#include <fcntl.h>
#include <string.h>
#include <unistd.h>

#include "../check.h"
#include "commands.h"
#include "config.h"
#include "input.h"

/* hides stderr while on is 1 so expected parser complaints do not clutter the output, failures still print after */
static void quiet_stderr(int on)
{
    static int saved = -1;
    fflush(stderr);
    if (on && saved < 0) {
        saved = dup(STDERR_FILENO);
        int null_fd = open("/dev/null", O_WRONLY);
        dup2(null_fd, STDERR_FILENO);
        close(null_fd);
    } else if (!on && saved >= 0) {
        dup2(saved, STDERR_FILENO);
        close(saved);
        saved = -1;
    }
}

/* runs client_config_parse on a fixed argument list, the program name is added in front */
static int parse_args(int count, const char **args, ClientConfig *config)
{
    char *argv[8] = {"client"};
    for (int i = 0; i < count; i++)
        argv[i + 1] = (char *)args[i];
    return client_config_parse(count + 1, argv, config);
}

static void test_config_defaults(void)
{
    ClientConfig config;
    CHECK(parse_args(0, NULL, &config) == 0);
    CHECK(!config.has_username && !config.has_fallback);
    CHECK(config.discovery_port == DISCOVERY_PORT);
}

static void test_config_full(void)
{
    const char *args[] = {"10.0.0.5", "8080", "-user", "soham", "-discovery-port", "9100"};
    ClientConfig config;
    CHECK(parse_args(6, args, &config) == 0);
    CHECK(config.has_fallback && strcmp(config.fallback.ipv4, "10.0.0.5") == 0);
    CHECK(config.fallback.port == 8080);
    CHECK(config.has_username && strcmp(config.username, "soham") == 0);
    CHECK(config.discovery_port == 9100);
}

/* flags may come before the address, the order on the command line should not matter */
static void test_config_flags_first(void)
{
    const char *args[] = {"-user", "a.b-c_d", "127.0.0.1", "9000"};
    ClientConfig config;
    CHECK(parse_args(4, args, &config) == 0);
    CHECK(config.fallback.port == 9000 && strcmp(config.username, "a.b-c_d") == 0);
}

/* every one of these must be refused, each covers a different mistake a user could make */
static void test_config_rejects_bad_input(void)
{
    ClientConfig config;
    const char *ip_only[] = {"10.0.0.5"};
    const char *bad_ip[] = {"10.0.0.300", "8080"};
    const char *bad_port[] = {"10.0.0.5", "70000"};
    const char *zero_port[] = {"10.0.0.5", "0"};
    const char *bad_user[] = {"-user", "bad name"};
    const char *no_value[] = {"-user"};
    const char *unknown[] = {"-verbose"};
    const char *extra[] = {"10.0.0.5", "8080", "9090"};
    int results[8];
    quiet_stderr(1);
    results[0] = parse_args(1, ip_only, &config);
    results[1] = parse_args(2, bad_ip, &config);
    results[2] = parse_args(2, bad_port, &config);
    results[3] = parse_args(2, zero_port, &config);
    results[4] = parse_args(2, bad_user, &config);
    results[5] = parse_args(1, no_value, &config);
    results[6] = parse_args(1, unknown, &config);
    results[7] = parse_args(3, extra, &config);
    quiet_stderr(0);
    /* checked after stderr is back so a failure is still visible */
    for (int i = 0; i < 8; i++)
        CHECK(results[i] == -1);
}

static void test_config_help(void)
{
    const char *args[] = {"--help"};
    ClientConfig config;
    CHECK(parse_args(1, args, &config) == 1);
}

/* the rule must match the scheduler exactly, 1 to 31 of letters, digits, _ . - */
static void test_username_rules(void)
{
    CHECK(client_valid_username("a"));
    CHECK(client_valid_username("Soham_01.x-y"));
    CHECK(client_valid_username("abcdefghijklmnopqrstuvwxyz01234"));
    CHECK(!client_valid_username(""));
    CHECK(!client_valid_username("abcdefghijklmnopqrstuvwxyz012345"));
    CHECK(!client_valid_username("has space"));
    CHECK(!client_valid_username("semi;colon"));
    CHECK(!client_valid_username("slash/name"));
}

/* cancel takes one positive job id and nothing else */
static void test_cancel_command(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("cancel 3", &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_CANCEL && command.job_id == 3);
    CHECK(command_parse("cancel", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "usage: cancel") != NULL);
    CHECK(command_parse("cancel 0", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("cancel 3 4", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("cancel x", &command, error, sizeof(error)) == -1);
}

/* logs <id> -f follows, the flag only works after the id and nothing else is accepted there */
static void test_logs_follow_flag(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("logs 5 -f", &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_LOGS && command.job_id == 5 && command.follow == 1);
    CHECK(command_parse("logs 5", &command, error, sizeof(error)) == 0 && command.follow == 0);
    CHECK(command_parse("logs -f 5", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("logs 5 -x", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("logs 5 -f -f", &command, error, sizeof(error)) == -1);
}

/* the milestone 3 flags in any order, -preemptible takes no value */
static void test_submit_milestone3_flags(void)
{
    Command command;
    char error[160];
    CHECK(command_parse("submit a -preemptible -cores 1 -ram 8 -time 5 -prio 2 -group 4 "
                        "-depends-on 1,2,g3", &command, error, sizeof(error)) == 0);
    CHECK(command.options.preemptible == 1 && command.options.group == 4);
    CHECK(strcmp(command.options.depends_on, "1,2,g3") == 0 && command.options.every_sec == 0);
    CHECK(command.spec.resources.cores == 1 && command.spec.priority == 2);
    CHECK(command_parse("submit a -cores 1 -ram 8 -time 5 -prio 2 -every 60", &command, error,
                        sizeof(error)) == 0);
    CHECK(command.options.every_sec == 60 && submit_options_used(&command.options));
    CHECK(command_parse("submit a -cores 1 -ram 8 -time 5 -prio 2", &command, error,
                        sizeof(error)) == 0);
    CHECK(!submit_options_used(&command.options));
}

/* bad dependency lists, zero values and -every with -depends-on are all refused with a reason */
static void test_submit_milestone3_rejections(void)
{
    const char *bad[] = {"1,,2", "1,", ",1", "g", "gg3", "1;2", "0", "g0", "x", "1,2,",
                         "99999999999"};
    Command command;
    char line[160], error[160];
    for (size_t i = 0; i < sizeof(bad) / sizeof(bad[0]); i++) {
        snprintf(line, sizeof(line), "submit a -cores 1 -ram 8 -time 5 -prio 2 -depends-on %s", bad[i]);
        CHECK(command_parse(line, &command, error, sizeof(error)) == -1);
    }
    CHECK(command_parse("submit a -cores 1 -ram 8 -time 5 -prio 2 -depends-on", &command, error,
                        sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 8 -time 5 -prio 2 -group 0", &command, error,
                        sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 8 -time 5 -prio 2 -every 0", &command, error,
                        sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 8 -time 5 -prio 2 -every 5 -depends-on 1", &command,
                        error, sizeof(error)) == -1);
    CHECK(strstr(error, "-every cannot be combined with -depends-on") != NULL);
}

/* crons takes nothing, cancel-cron takes one positive template id */
static void test_cron_commands(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("crons", &command, error, sizeof(error)) == 0 && command.kind == CMD_CRONS);
    CHECK(command_parse("crons 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("cancel-cron 2", &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_CANCEL_CRON && command.job_id == 2);
    CHECK(command_parse("cancel-cron", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "usage: cancel-cron <cron_id>") != NULL);
    CHECK(command_parse("cancel-cron 0", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "cron id") != NULL);
}

/* migrate takes one positive job id and nothing else */
static void test_migrate_command(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("migrate 1", &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_MIGRATE && command.job_id == 1);
    CHECK(command_parse("migrate", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "usage: migrate") != NULL);
    CHECK(command_parse("migrate 0", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("migrate 1 2", &command, error, sizeof(error)) == -1);
}

static void test_simple_commands(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("nodes", &command, error, sizeof(error)) == 0 && command.kind == CMD_NODES);
    CHECK(command_parse("  help  ", &command, error, sizeof(error)) == 0 && command.kind == CMD_HELP);
    CHECK(command_parse("quit", &command, error, sizeof(error)) == 0 && command.kind == CMD_QUIT);
    CHECK(command_parse("exit", &command, error, sizeof(error)) == 0 && command.kind == CMD_QUIT);
    CHECK(command_parse("", &command, error, sizeof(error)) == 0 && command.kind == CMD_EMPTY);
    CHECK(command_parse(" \t ", &command, error, sizeof(error)) == 0 && command.kind == CMD_EMPTY);
    CHECK(command_parse("status 42", &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_STATUS && command.job_id == 42);
    CHECK(command_parse("logs 7", &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_LOGS && command.job_id == 7);
}

static void test_bad_commands_give_reasons(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("frobnicate", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "unknown command") != NULL);
    CHECK(command_parse("nodes extra", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("status", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("status 0", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("status -3", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("logs 12x", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("logs 99999999999", &command, error, sizeof(error)) == -1);
    CHECK(error[0] != '\0');
}

/* the example from spec 3 word for word, it must parse and leave -gpu at its default */
static void test_submit_spec_example(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("submit ./matrix_multiply -cores 2 -ram 1024 -time 10 -prio 1",
                        &command, error, sizeof(error)) == 0);
    CHECK(command.kind == CMD_SUBMIT);
    CHECK(strcmp(command.spec.executable, "./matrix_multiply") == 0);
    CHECK(command.spec.resources.cores == 2 && command.spec.resources.ram_mb == 1024);
    CHECK(command.spec.resources.gpus == SUBMIT_DEFAULT_GPUS);
    CHECK(command.spec.time_limit_sec == 10 && command.spec.priority == 1);
}

/* -time and -prio are required by spec 3, leaving either out must be refused and named */
static void test_submit_requires_time_and_prio(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("submit a -cores 1 -ram 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "-time") != NULL);
    CHECK(command_parse("submit a -cores 1 -ram 1 -time 5", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "-prio") != NULL);
    CHECK(command_parse("submit a -cores 1 -ram 1 -time 5 -priority 1", &command, error,
                        sizeof(error)) == -1);
    CHECK(strstr(error, "use -prio") != NULL);
}

static void test_submit_all_flags_any_order(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("submit job.sh -prio 1 -time 30 -gpu 1 -ram 64 -cores 4",
                        &command, error, sizeof(error)) == 0);
    CHECK(command.spec.resources.cores == 4 && command.spec.resources.ram_mb == 64);
    CHECK(command.spec.resources.gpus == 1 && command.spec.time_limit_sec == 30);
    CHECK(command.spec.priority == 1);
}

/* the same limits the scheduler enforces, so the client never sends something it knows will be refused */
static void test_submit_rejections(void)
{
    Command command;
    char error[128];
    CHECK(command_parse("submit", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit -cores 1 -ram 1 -time 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -time 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -ram 1 -time 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 0 -ram 1 -time 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 0 -time 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 1 -time 0 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 1 -time 1 -prio 4", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 1 -time 1 -prio 0", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores x -ram 1 -time 1 -prio 1", &command, error, sizeof(error)) == -1);
    CHECK(command_parse("submit a -cores 1 -ram 1 -time 1 -prio 1 -nice 3", &command, error, sizeof(error)) == -1);
    CHECK(strstr(error, "-nice") != NULL);
}

/* writes text into a pipe and returns a reader on its read end, the write end is closed so eof follows */
static void reader_from_text(LineReader *reader, const char *text, size_t length)
{
    int fds[2];
    CHECK(pipe(fds) == 0);
    CHECK(write(fds[1], text, length) == (ssize_t)length);
    close(fds[1]);
    line_reader_init(reader, fds[0]);
    while (!reader->eof)
        CHECK(line_reader_fill(reader) >= 0);
    close(fds[0]);
}

/* several lines arriving in one read must all come out, which is the reason the reader exists */
static void test_reader_splits_lines(void)
{
    LineReader reader;
    char line[64];
    reader_from_text(&reader, "nodes\r\nstatus 1\nlast", 21);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 1 && strcmp(line, "nodes") == 0);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 1 && strcmp(line, "status 1") == 0);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 1 && strcmp(line, "last") == 0);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 0);
}

static void test_reader_flags_long_line(void)
{
    LineReader reader;
    char line[8];
    reader_from_text(&reader, "much too long\nok\n", 17);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 2);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 1 && strcmp(line, "ok") == 0);
    CHECK(line_reader_next(&reader, line, sizeof(line)) == 0);
}

int main(void)
{
    RUN(test_config_defaults);
    RUN(test_config_full);
    RUN(test_config_flags_first);
    RUN(test_config_rejects_bad_input);
    RUN(test_config_help);
    RUN(test_username_rules);
    RUN(test_simple_commands);
    RUN(test_cron_commands);
    RUN(test_migrate_command);
    RUN(test_submit_milestone3_flags);
    RUN(test_submit_milestone3_rejections);
    RUN(test_logs_follow_flag);
    RUN(test_cancel_command);
    RUN(test_bad_commands_give_reasons);
    RUN(test_submit_spec_example);
    RUN(test_submit_requires_time_and_prio);
    RUN(test_submit_all_flags_any_order);
    RUN(test_submit_rejections);
    RUN(test_reader_splits_lines);
    RUN(test_reader_flags_long_line);
    return check_report("test_client");
}
