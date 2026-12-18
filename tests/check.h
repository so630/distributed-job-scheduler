#ifndef TESTS_CHECK_H
#define TESTS_CHECK_H

#include <stdio.h>
#include <stdlib.h>

/* minimal test helpers, a failed check prints its line and is counted, the program exits nonzero at the end */
static int check_failures;
static int check_total;

/* records one condition, printing the file, line and expression text when it does not hold */
#define CHECK(condition)                                                              \
    do {                                                                              \
        check_total++;                                                                \
        if (!(condition)) {                                                           \
            check_failures++;                                                         \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);      \
        }                                                                             \
    } while (0)

/* runs one test function and names it in the output */
#define RUN(test)                    \
    do {                             \
        printf("  %s\n", #test);     \
        test();                      \
    } while (0)

/* prints the summary and returns the process exit status */
static inline int check_report(const char *suite)
{
    printf("%s: %d checks, %d failed\n", suite, check_total, check_failures);
    return check_failures == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
}

#endif
