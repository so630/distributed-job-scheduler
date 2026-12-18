/* raises sigfpe directly, a plain 1/0 does not trap on arm cpus */
#include <signal.h>
int main(void)
{
    raise(SIGFPE);
    return 0;
}
