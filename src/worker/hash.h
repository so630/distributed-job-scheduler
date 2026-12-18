#ifndef WORKER_HASH_H
#define WORKER_HASH_H

#define HASH_HEX_LENGTH 40

int worker_hash_file(int file, char hash[HASH_HEX_LENGTH + 1]);

#endif
