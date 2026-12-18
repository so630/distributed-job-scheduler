#include "config.h"
#include "runtime.h"
#include "cache.h"
#include "../../include/discovery.h"

#include <inttypes.h>
#include <errno.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>

#include "../../include/log.h"
#include "../../include/net.h"

int worker_find_scheduler(const WorkerConfig *config, Endpoint *scheduler)
{
    log_line("WORKER", 0, "Looking for scheduler via UDP discovery (port %u)",
             (unsigned)config->discovery_port);
    if (discover_scheduler(config->discovery_port, scheduler) == 0) {
        log_line("WORKER", 0, "Scheduler found at %s:%u", scheduler->ipv4,
                 (unsigned)scheduler->port);
        return 0;
    }
    if (!config->has_fallback) {
        log_line("WORKER", 0, "Discovery failed and no fallback address was supplied");
        return -1;
    }
    *scheduler = config->scheduler;
    log_line("WORKER", 0, "No discovery reply, using fallback %s:%u",
             scheduler->ipv4, (unsigned)scheduler->port);
    return 0;
}

int main(int argc, char *argv[])
{
    WorkerConfig config;
    int result = worker_config_parse(argc, argv, &config);
    if (result == 1) {
        worker_usage(stdout, argv[0]);
        return EXIT_SUCCESS;
    }
    if (result == -1) {
        worker_usage(stderr, argv[0]);
        return EXIT_FAILURE;
    }

    log_line("WORKER", 0, "Host capacity: %" PRIu32 " cores, %" PRIu32 " MiB RAM",
             config.capacity.cores, config.capacity.ram_mb);
    log_line("WORKER", 0, "Configured resources: %" PRIu32 " cores, %" PRIu32
             " MiB RAM, %" PRIu32 " GPUs",
             config.advertised.cores, config.advertised.ram_mb,
             config.advertised.gpus);
    if (net_init() < 0) {
        perror("Network initialization failed");
        return EXIT_FAILURE;
    }
    if (worker_install_signals() < 0) {
        perror("Cannot install signal handler");
        return EXIT_FAILURE;
    }
    if (geteuid() != 0)
        log_line("WORKER", 0,
                 "Warning: running without root; jobs run as your user without privilege dropping");

    uint64_t cache_limit_bytes;
    if (worker_cache_limit(&cache_limit_bytes) < 0) {
        perror("Invalid OSN_CACHE_SIZE_MB");
        return EXIT_FAILURE;
    }
    int cache_fd = worker_cache_open();
    if (cache_fd < 0) {
        perror("Cannot open executable cache");
        return EXIT_FAILURE;
    }
    log_line("WORKER", 0, "Executable cache limit: %" PRIu64 " MiB",
             cache_limit_bytes / UINT64_C(1048576));

    int reconnecting = 0;
    for (;;) {
        Endpoint scheduler;
        if (worker_find_scheduler(&config, &scheduler) < 0) {
            if (!reconnecting) {
                close(cache_fd);
                return EXIT_FAILURE;
            }
            sleep(1);
            continue;
        }
        WorkerConnection connection;
        connection.worker_id = 0;
        connection.fd = worker_connect(&scheduler);
        if (connection.fd < 0) {
            log_line("WORKER", 0, "Cannot connect to scheduler: %s", strerror(errno));
            if (!reconnecting) {
                close(cache_fd);
                return EXIT_FAILURE;
            }
            sleep(1);
            continue;
        }
        if (worker_register(connection.fd, &config.advertised, &connection.worker_id, cache_fd) < 0) {
            log_line("WORKER", 0, "Worker registration failed: %s", strerror(errno));
            close(connection.fd);
            if (!reconnecting) {
                close(cache_fd);
                return EXIT_FAILURE;
            }
            sleep(1);
            continue;
        }
        log_line("WORKER", connection.worker_id,
                 "Registered successfully. ID: %" PRIu32 ". Capacity: %" PRIu32
                 " Cores, %" PRIu32 "MB RAM, %" PRIu32 " GPU.",
                 connection.worker_id, config.advertised.cores,
                 config.advertised.ram_mb, config.advertised.gpus);
        int status = worker_wait(&connection, &config.advertised, cache_fd, cache_limit_bytes);
        int error = errno;
        close(connection.fd);
        if (status == 0) {
            log_line("WORKER", connection.worker_id,
                     "Drain complete (0 active jobs). Exiting gracefully.");
            close(cache_fd);
            return EXIT_SUCCESS;
        }
        if (drain_requested) {
            log_line("WORKER", connection.worker_id, "Connection lost while draining: %s",
                     strerror(error));
            close(cache_fd);
            return EXIT_FAILURE;
        }
        log_line("WORKER", connection.worker_id, "Connection ended: %s; finding scheduler again",
                 strerror(error));
        reconnecting = 1;
        sleep(1);
    }
}
