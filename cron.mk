# build rule for the cron module test, use on its own with make -f cron.mk test-cron
#
#   make -f cron.mk test-cron    builds and runs the cron module tests
#   make -f cron.mk clean-cron   removes build/cron

CC ?= cc
CRON_CFLAGS = -std=c11 -D_DEFAULT_SOURCE -Wall -Wextra -Wpedantic -O2 -g \
              -Iinclude -pthread

CRON_TEST_SRCS = tests/scheduler/test_cron.c \
                 $(filter-out src/scheduler/main.c,$(wildcard src/scheduler/*.c)) \
                 src/common/protocol.c src/common/log.c src/common/net.c

build/cron/test_cron: $(CRON_TEST_SRCS) $(wildcard src/scheduler/*.h) tests/check.h $(wildcard include/*.h)
	@mkdir -p $(dir $@)
	$(CC) $(CRON_CFLAGS) -o $@ $(CRON_TEST_SRCS)

test-cron: build/cron/test_cron
	./build/cron/test_cron

clean-cron:
	rm -rf build/cron

.PHONY: test-cron clean-cron
