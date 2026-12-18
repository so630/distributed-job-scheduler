#include "sha1.h"

#include <errno.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>

#define SHA1_READ_BYTES 65536u

typedef struct {
    uint32_t h[5];
    uint64_t length;
    uint8_t block[64];
    size_t used;
} Sha1;

static uint32_t rotl(uint32_t value, unsigned bits)
{
    return (value << bits) | (value >> (32u - bits));
}

static void sha1_block(Sha1 *s, const uint8_t *p)
{
    uint32_t w[80];
    for (int i = 0; i < 16; i++)
        w[i] = (uint32_t)p[4 * i] << 24 | (uint32_t)p[4 * i + 1] << 16 |
               (uint32_t)p[4 * i + 2] << 8 | (uint32_t)p[4 * i + 3];
    for (int i = 16; i < 80; i++)
        w[i] = rotl(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);

    uint32_t a = s->h[0], b = s->h[1], c = s->h[2], d = s->h[3], e = s->h[4];
    for (int i = 0; i < 80; i++) {
        uint32_t f, k;
        if (i < 20) {
            f = (b & c) | (~b & d);
            k = 0x5A827999u;
        } else if (i < 40) {
            f = b ^ c ^ d;
            k = 0x6ED9EBA1u;
        } else if (i < 60) {
            f = (b & c) | (b & d) | (c & d);
            k = 0x8F1BBCDCu;
        } else {
            f = b ^ c ^ d;
            k = 0xCA62C1D6u;
        }
        uint32_t t = rotl(a, 5) + f + e + k + w[i];
        e = d;
        d = c;
        c = rotl(b, 30);
        b = a;
        a = t;
    }
    s->h[0] += a;
    s->h[1] += b;
    s->h[2] += c;
    s->h[3] += d;
    s->h[4] += e;
}

static void sha1_init(Sha1 *s)
{
    s->h[0] = 0x67452301u;
    s->h[1] = 0xEFCDAB89u;
    s->h[2] = 0x98BADCFEu;
    s->h[3] = 0x10325476u;
    s->h[4] = 0xC3D2E1F0u;
    s->length = 0;
    s->used = 0;
}

static void sha1_update(Sha1 *s, const uint8_t *data, size_t length)
{
    s->length += length;
    while (length > 0) {
        size_t take = 64u - s->used;
        if (take > length)
            take = length;
        memcpy(s->block + s->used, data, take);
        s->used += take;
        data += take;
        length -= take;
        if (s->used == 64u) {
            sha1_block(s, s->block);
            s->used = 0;
        }
    }
}

static void sha1_finish(Sha1 *s, char hex[CACHE_HASH_HEX + 1])
{
    uint64_t bits = s->length * 8u;
    uint8_t pad = 0x80;
    sha1_update(s, &pad, 1);
    pad = 0;
    while (s->used != 56u)
        sha1_update(s, &pad, 1);
    uint8_t tail[8];
    for (int i = 0; i < 8; i++)
        tail[i] = (uint8_t)(bits >> (56 - 8 * i));
    sha1_update(s, tail, 8);

    static const char digits[] = "0123456789abcdef";
    for (int i = 0; i < 5; i++)
        for (int j = 0; j < 4; j++) {
            uint8_t byte = (uint8_t)(s->h[i] >> (24 - 8 * j));
            hex[8 * i + 2 * j] = digits[byte >> 4];
            hex[8 * i + 2 * j + 1] = digits[byte & 15u];
        }
    hex[CACHE_HASH_HEX] = '\0';
}

int sha1_file(int fd, char hex[CACHE_HASH_HEX + 1])
{
    static _Thread_local uint8_t buffer[SHA1_READ_BYTES];
    Sha1 s;
    sha1_init(&s);
    off_t offset = 0;
    for (;;) {
        ssize_t n = pread(fd, buffer, sizeof buffer, offset);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            hex[0] = '\0';
            return -1;
        }
        if (n == 0)
            break;
        sha1_update(&s, buffer, (size_t)n);
        offset += n;
    }
    sha1_finish(&s, hex);
    return 0;
}

int sha1_valid_hex(const char *hex)
{
    if (strlen(hex) != CACHE_HASH_HEX)
        return 0;
    for (size_t i = 0; i < CACHE_HASH_HEX; i++)
        if (!((hex[i] >= '0' && hex[i] <= '9') || (hex[i] >= 'a' && hex[i] <= 'f')))
            return 0;
    return 1;
}
