#include "input.h"

#include <errno.h>
#include <string.h>
#include <unistd.h>

void line_reader_init(LineReader *reader, int fd)
{
    memset(reader, 0, sizeof(*reader));
    reader->fd = fd;
}

long line_reader_fill(LineReader *reader)
{
    size_t room = sizeof(reader->data) - reader->length;
    /* a full buffer with no newline is handled by line_reader_next, which drops it as too long */
    if (room == 0)
        return 1;
    for (;;) {
        ssize_t count = read(reader->fd, reader->data + reader->length, room);
        if (count < 0 && errno == EINTR)
            continue;
        if (count < 0)
            return -1;
        if (count == 0)
            reader->eof = 1;
        reader->length += (size_t)count;
        return (long)count;
    }
}

/* removes the first count bytes from the buffer and shifts the rest to the front */
static void consume(LineReader *reader, size_t count)
{
    memmove(reader->data, reader->data + count, reader->length - count);
    reader->length -= count;
}

int line_reader_next(LineReader *reader, char *out, size_t out_size)
{
    /* loop because dropping the tail of an over long line can uncover a complete line behind it */
    for (;;) {
        char *newline = memchr(reader->data, '\n', reader->length);
        if (newline == NULL) {
            /* buffer full without a newline means the line is too long, drop it and keep dropping until its end */
            if (reader->length == sizeof(reader->data)) {
                reader->length = 0;
                if (!reader->discarding) {
                    reader->discarding = 1;
                    return 2;
                }
                return 0;
            }
            /* at end of input a last line without a newline still counts */
            if (reader->eof && reader->length > 0 && !reader->discarding) {
                newline = reader->data + reader->length;
            } else {
                if (reader->eof)
                    reader->length = 0;
                return 0;
            }
        }

        size_t line_length = (size_t)(newline - reader->data);
        size_t used = line_length < reader->length ? line_length + 1 : line_length;
        if (reader->discarding) {
            reader->discarding = 0;
            consume(reader, used);
            continue;
        }
        if (line_length >= out_size) {
            consume(reader, used);
            return 2;
        }
        memcpy(out, reader->data, line_length);
        out[line_length] = '\0';
        /* drop a windows style carriage return so pasted lines parse the same */
        if (line_length > 0 && out[line_length - 1] == '\r')
            out[line_length - 1] = '\0';
        consume(reader, used);
        return 1;
    }
}
