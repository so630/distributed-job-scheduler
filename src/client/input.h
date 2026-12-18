#ifndef CLIENT_INPUT_H
#define CLIENT_INPUT_H

#include <stddef.h>

#include "types.h"

/* longest line kept, a full executable path plus room for every submit flag */
#define INPUT_LINE_MAX (EXECUTABLE_PATH_MAX + 256u)

/* our own buffer instead of stdio, so poll on the fd never misses lines that stdio already pulled in */
typedef struct {
    int fd;
    char data[INPUT_LINE_MAX + 2u];
    size_t length;
    int eof;
    int discarding;
} LineReader;

void line_reader_init(LineReader *reader, int fd);

/* does one read into the buffer, returns bytes read, 0 at end of input, -1 on error */
long line_reader_fill(LineReader *reader);

/* takes the next full line without its newline, returns 1 for a line, 2 for a too long line, 0 when none is ready */
int line_reader_next(LineReader *reader, char *out, size_t out_size);

#endif
