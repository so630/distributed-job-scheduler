#include "config.h"
#include "../../include/log.h"

#include <arpa/inet.h>
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#ifdef __APPLE__
#include <sys/types.h>
#include <sys/sysctl.h>
#endif

uint64_t get_memory_bytes(void)
{
#ifdef __APPLE__
    uint64_t bytes = 0;
    size_t bytes_size = sizeof(bytes);
    if (sysctlbyname("hw.memsize", &bytes, &bytes_size, NULL, 0) < 0)
        return 0;
    return bytes;
#else
    long page_count = sysconf(_SC_PHYS_PAGES);
    long page_size = sysconf(_SC_PAGESIZE);
    if (page_count <= 0 || page_size <= 0)
        return 0;

    uint64_t pages = (uint64_t)page_count;
    uint64_t bytes_per_page = (uint64_t)page_size;
    if (pages > UINT64_MAX / bytes_per_page)
        return 0;
    return pages * bytes_per_page;
#endif
}

int machine_capacity(Resources *capacity)
{
    long cores = sysconf(_SC_NPROCESSORS_ONLN);
    if (cores <= 0) {
        fprintf(stderr, "Cannot determine the number of online CPU cores.\n");
        return -1;
    }

    uint64_t memory_bytes = get_memory_bytes();
    uint64_t memory_mb = memory_bytes / (1024 * 1024);
    if (memory_mb == 0) {
        fprintf(stderr, "Cannot determine physical memory in MiB.\n");
        return -1;
    }

    if ((uint64_t)cores > UINT32_MAX)
        capacity->cores = UINT32_MAX;
    else
        capacity->cores = (uint32_t)cores;

    if (memory_mb > UINT32_MAX)
        capacity->ram_mb = UINT32_MAX;
    else
        capacity->ram_mb = (uint32_t)memory_mb;

    capacity->gpus = 0;
    return 0;
}

int parse_number(const char *text, uint32_t *number)
{
    if (text[0] < '0' || text[0] > '9')
        return -1;

    errno = 0;
    char *end;
    unsigned long value = strtoul(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || value > UINT32_MAX)
        return -1;

    *number = (uint32_t)value;
    return 0;
}

void worker_usage(FILE *stream, const char *program)
{
    fprintf(stream,
            "Usage: %s [scheduler_ip scheduler_port] -cores N -ram MiB "
            "[-gpu N] [-discovery-port N]\n"
            "       %s --help\n", program, program);
}

int worker_config_parse(int argc, char *argv[], WorkerConfig *config)
{
    if (argc == 2 && strcmp(argv[1], "--help") == 0)
        return 1;

    WorkerConfig parsed = {0};
    parsed.discovery_port = DISCOVERY_PORT;
    int first_option = 1;
    if (argc > 1 && argv[1][0] != '-') {
        struct in_addr address;
        uint32_t port;
        if (argc < 3 || strlen(argv[1]) >= sizeof(parsed.scheduler.ipv4) ||
            inet_pton(AF_INET, argv[1], &address) != 1 ||
            parse_number(argv[2], &port) < 0 || port == 0 || port > UINT16_MAX) {
            fprintf(stderr, "Fallback requires an IPv4 address and port from 1 to 65535.\n");
            return -1;
        }
        strcpy(parsed.scheduler.ipv4, argv[1]);
        parsed.scheduler.port = (uint16_t)port;
        parsed.has_fallback = 1;
        first_option = 3;
    }

    int cores_given = 0;
    int ram_given = 0;
    int gpu_given = 0;
    int discovery_given = 0;
    for (int i = first_option; i < argc; i += 2) {
        const char *option = argv[i];
        if (strcmp(option, "-cores") != 0 && strcmp(option, "-ram") != 0 &&
            strcmp(option, "-gpu") != 0 && strcmp(option, "-discovery-port") != 0) {
            fprintf(stderr, "Unknown option: %s\n", option);
            return -1;
        }
        uint32_t number;
        if (i + 1 >= argc || parse_number(argv[i + 1], &number) < 0) {
            fprintf(stderr, "Missing or invalid number for %s\n", option);
            return -1;
        }
        if (number == 0 && strcmp(option, "-gpu") != 0) {
            fprintf(stderr, "%s must be greater than zero.\n", option);
            return -1;
        }
        if (strcmp(option, "-cores") == 0) {
            if (cores_given) {
                fprintf(stderr, "Repeated option: -cores\n");
                return -1;
            }
            parsed.advertised.cores = number;
            cores_given = 1;
        } else if (strcmp(option, "-ram") == 0) {
            if (ram_given) {
                fprintf(stderr, "Repeated option: -ram\n");
                return -1;
            }
            parsed.advertised.ram_mb = number;
            ram_given = 1;
        } else if (strcmp(option, "-gpu") == 0) {
            if (gpu_given) {
                fprintf(stderr, "Repeated option: -gpu\n");
                return -1;
            }
            parsed.advertised.gpus = number;
            gpu_given = 1;
        } else {
            if (discovery_given || number > UINT16_MAX) {
                fprintf(stderr, "Supply -discovery-port once, from 1 to 65535.\n");
                return -1;
            }
            parsed.discovery_port = (uint16_t)number;
            discovery_given = 1;
        }
    }
    if (!cores_given || !ram_given) {
        fprintf(stderr, "Both -cores and -ram are required.\n");
        return -1;
    }
    if (machine_capacity(&parsed.capacity) < 0)
        return -1;
    if (parsed.advertised.cores > parsed.capacity.cores) {
        log_line("WORKER", 0, "Warning: clamping cores from %u to %u",
                (unsigned)parsed.advertised.cores, (unsigned)parsed.capacity.cores);
        parsed.advertised.cores = parsed.capacity.cores;
    }
    if (parsed.advertised.ram_mb > parsed.capacity.ram_mb) {
        log_line("WORKER", 0, "Warning: clamping RAM from %u to %u MiB",
                (unsigned)parsed.advertised.ram_mb, (unsigned)parsed.capacity.ram_mb);
        parsed.advertised.ram_mb = parsed.capacity.ram_mb;
    }
    *config = parsed;
    return 0;
}
