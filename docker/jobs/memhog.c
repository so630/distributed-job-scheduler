/* touches 200 mib and holds it for 30 s, so status shows real ram use, and a -ram below 200 shows the limit */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
int main(void)
{
    size_t size = 200u * 1024u * 1024u;
    char *block = malloc(size);
    if (block == NULL)
        return 1;
    /* writing every page makes the memory count as used, malloc alone does not */
    memset(block, 1, size);
    printf("holding 200 MiB\n");
    fflush(stdout);
    sleep(30);
    free(block);
    return 0;
}
