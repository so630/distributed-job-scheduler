#include "config.h"
#include "conn.h"
#include "responder.h"
#include "sched.h"
#include "state.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "log.h"
#include "net.h"

int main(int argc, char *argv[])
{
    SchedulerConfig config;
    int result = scheduler_config_parse(argc, argv, &config);
    if (result == 1) {
        scheduler_usage(stdout, argv[0]);
        return EXIT_SUCCESS;
    }
    if (result < 0) {
        scheduler_usage(stderr, argv[0]);
        return EXIT_FAILURE;
    }

    if (net_init() < 0) {
        perror("Network initialization failed");
        return EXIT_FAILURE;
    }

    state_init(config.algorithm);

    log_line("SCHEDULER", 0, "Started on port %u. Algorithm: %s",
             (unsigned)config.tcp_port, algorithm_name(config.algorithm));

    int listen_fd = conn_listen(config.tcp_port);
    if (listen_fd < 0) {
        log_line("SCHEDULER", 0, "Cannot listen on TCP port %u: %s",
                 (unsigned)config.tcp_port, strerror(errno));
        return EXIT_FAILURE;
    }

    if (responder_start(config.discovery_port, config.tcp_port) < 0) {
        log_line("SCHEDULER", 0, "Cannot start discovery responder on UDP port %u: %s",
                 (unsigned)config.discovery_port, strerror(errno));
        return EXIT_FAILURE;
    }
    log_line("SCHEDULER", 0, "Discovery responder listening on UDP port %u.",
             (unsigned)config.discovery_port);

    if (sched_start() < 0) {
        log_line("SCHEDULER", 0, "Cannot start scheduling thread: %s", strerror(errno));
        return EXIT_FAILURE;
    }

    log_line("SCHEDULER", 0, "Listening for incoming connections...");
    conn_accept_loop(listen_fd);
    return EXIT_FAILURE;
}
