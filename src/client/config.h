#ifndef CLIENT_CONFIG_H
#define CLIENT_CONFIG_H

#include <stdint.h>
#include <stdio.h>

#include "types.h"

/* settings read from the command line, the fallback address is only used when discovery fails */
typedef struct {
    char username[USERNAME_MAX + 1u];
    int has_username;
    Endpoint fallback;
    int has_fallback;
    uint16_t discovery_port;
} ClientConfig;

/* returns 0 on success, 1 when --help was asked for, -1 after printing the problem to stderr */
int client_config_parse(int argc, char *argv[], ClientConfig *config);

/* prints the client command line summary */
void client_usage(FILE *stream, const char *program);

/* returns 1 for 1 to USERNAME_MAX letters, digits, underscores, dots or dashes, the same rule as the scheduler */
int client_valid_username(const char *name);

/* parses a decimal port from 1 to 65535, returns 0 on success and -1 otherwise */
int client_parse_port(const char *text, uint16_t *port);

#endif
