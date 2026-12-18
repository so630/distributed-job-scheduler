# Build rule for the scheduler. Use on its own with:  make -f scheduler.mk
# or include it from the top-level Makefile.

CC ?= cc
SCHEDULER_CFLAGS = -std=c11 -D_DEFAULT_SOURCE -Wall -Wextra -Wpedantic -O2 -g \
                   -Iinclude -pthread

SCHEDULER_SRCS = $(wildcard src/scheduler/*.c) \
                 src/common/log.c src/common/net.c src/common/protocol.c
SCHEDULER_OBJS = $(patsubst src/%.c,build/scheduler/%.o,$(SCHEDULER_SRCS))

scheduler: $(SCHEDULER_OBJS)
	$(CC) $(SCHEDULER_CFLAGS) -o $@ $^

build/scheduler/%.o: src/%.c $(wildcard include/*.h src/scheduler/*.h)
	@mkdir -p $(dir $@)
	$(CC) $(SCHEDULER_CFLAGS) -c -o $@ $<

clean-scheduler:
	rm -rf build/scheduler scheduler

.PHONY: clean-scheduler
