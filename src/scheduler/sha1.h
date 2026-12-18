#ifndef SCHEDULER_SHA1_H
#define SCHEDULER_SHA1_H

#include "protocol.h"

int sha1_file(int fd, char hex[CACHE_HASH_HEX + 1]);

int sha1_valid_hex(const char *hex);

#endif
