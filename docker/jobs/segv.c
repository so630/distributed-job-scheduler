/* reads through a null pointer so the job dies with sigsegv */
int main(void)
{
    volatile int *p = 0;
    return *p;
}
