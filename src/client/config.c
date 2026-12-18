#include "config.h"

#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>

/* strict port parser, rejects signs, spaces, trailing junk, zero and anything above 65535 */
int client_parse_port(const char *text, uint16_t *port)
{
    if (text == NULL || text[0] < '0' || text[0] > '9')
        return -1;
    errno = 0;
    char *end;
    unsigned long value = strtoul(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || value == 0 || value > UINT16_MAX)
        return -1;
    *port = (uint16_t)value;
    return 0;
}

/* mirrors valid_username in the scheduler so bad names are caught before connecting */
int client_valid_username(const char *name)
{
    size_t length = strlen(name);
    if (length == 0 || length > USERNAME_MAX)
        return 0;
    /* every character must be a letter, a digit, underscore, dot or dash */
    for (size_t i = 0; i < length; i++) {
        char c = name[i];
        int ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                 (c >= '0' && c <= '9') || c == '_' || c == '.' || c == '-';
        if (!ok)
            return 0;
    }
    return 1;
}

void client_usage(FILE *stream, const char *program)
{
    fprintf(stream,
            "Usage: %s [scheduler_ip scheduler_port] [-user NAME] [-discovery-port N]\n"
            "       %s --help\n"
            "Discovery runs first; the address, if given, is the fallback.\n"
            "Without -user the client asks for a username.\n",
            program, program);
}

int client_config_parse(int argc, char *argv[], ClientConfig *config)
{
    ClientConfig parsed;
    memset(&parsed, 0, sizeof(parsed));
    parsed.discovery_port = DISCOVERY_PORT;
    const char *positional[2];
    int positional_count = 0;

    if (argc == 2 && strcmp(argv[1], "--help") == 0)
        return 1;

    /* walk the arguments once, flags take the next argument as their value, anything else is positional */
    for (int i = 1; i < argc; i++) {
        const char *arg = argv[i];
        if (strcmp(arg, "-user") == 0 || strcmp(arg, "-discovery-port") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "Option %s needs a value.\n", arg);
                return -1;
            }
            const char *value = argv[++i];
            if (strcmp(arg, "-user") == 0) {
                if (!client_valid_username(value)) {
                    fprintf(stderr, "Invalid username '%s': use 1-%u characters from "
                                    "A-Z a-z 0-9 _ . -\n", value, (unsigned)USERNAME_MAX);
                    return -1;
                }
                snprintf(parsed.username, sizeof(parsed.username), "%s", value);
                parsed.has_username = 1;
            } else if (client_parse_port(value, &parsed.discovery_port) < 0) {
                fprintf(stderr, "Invalid discovery port '%s': use 1 to 65535.\n", value);
                return -1;
            }
        } else if (arg[0] == '-') {
            fprintf(stderr, "Unknown option: %s\n", arg);
            return -1;
        } else {
            if (positional_count == 2) {
                fprintf(stderr, "Too many arguments: %s\n", arg);
                return -1;
            }
            positional[positional_count++] = arg;
        }
    }

    /* the fallback address is all or nothing, an ip without a port is a mistake */
    if (positional_count == 1) {
        fprintf(stderr, "Give both a scheduler IP and a port, or neither.\n");
        return -1;
    }
    if (positional_count == 2) {
        struct in_addr address;
        if (strlen(positional[0]) >= sizeof(parsed.fallback.ipv4) ||
            inet_pton(AF_INET, positional[0], &address) != 1) {
            fprintf(stderr, "Invalid scheduler IPv4 address '%s'.\n", positional[0]);
            return -1;
        }
        if (client_parse_port(positional[1], &parsed.fallback.port) < 0) {
            fprintf(stderr, "Invalid scheduler port '%s': use 1 to 65535.\n", positional[1]);
            return -1;
        }
        snprintf(parsed.fallback.ipv4, sizeof(parsed.fallback.ipv4), "%s", positional[0]);
        parsed.has_fallback = 1;
    }

    *config = parsed;
    return 0;
}
