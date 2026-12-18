#include "config.h"

#include <errno.h>
#include <stdlib.h>
#include <string.h>

static int parse_port(const char *text, uint16_t *port)
{
    if (text[0] < '0' || text[0] > '9')
        return -1;

    errno = 0;
    char *end;
    unsigned long value = strtoul(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || value == 0 || value > UINT16_MAX)
        return -1;

    *port = (uint16_t)value;
    return 0;
}

void scheduler_usage(FILE *stream, const char *program)
{
    fprintf(stream,
            "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n"
            "       %s --help\n", program, program);
}

const char *algorithm_name(SchedulingAlgorithm algorithm)
{
    return algorithm == FIFO ? "FIFO" : "PRIORITY";
}

int scheduler_config_parse(int argc, char *argv[], SchedulerConfig *config)
{
    if (argc == 2 && strcmp(argv[1], "--help") == 0)
        return 1;

    if (argc != 3 && argc != 5) {
        fprintf(stderr, "Expected a port, an algorithm and an optional -discovery-port.\n");
        return -1;
    }

    SchedulerConfig parsed = {0};
    parsed.discovery_port = DISCOVERY_PORT;

    if (parse_port(argv[1], &parsed.tcp_port) < 0) {
        fprintf(stderr, "Invalid port '%s': use a number from 1 to 65535.\n", argv[1]);
        return -1;
    }

    if (strcmp(argv[2], "FIFO") == 0) {
        parsed.algorithm = FIFO;
    } else if (strcmp(argv[2], "PRIORITY") == 0) {
        parsed.algorithm = PRIORITY;
    } else {
        fprintf(stderr, "Unknown scheduling algorithm '%s': use FIFO or PRIORITY.\n", argv[2]);
        return -1;
    }

    if (argc == 5) {
        if (strcmp(argv[3], "-discovery-port") != 0) {
            fprintf(stderr, "Unknown option: %s\n", argv[3]);
            return -1;
        }
        if (parse_port(argv[4], &parsed.discovery_port) < 0) {
            fprintf(stderr, "Invalid discovery port '%s': use a number from 1 to 65535.\n",
                    argv[4]);
            return -1;
        }
    }

    *config = parsed;
    return 0;
}
