CC ?= cc
WORKER_CFLAGS = -std=c11 -D_POSIX_C_SOURCE=200809L -Wall -Wextra -Wpedantic -O2 -g \
                -Iinclude -pthread

WORKER_SRCS = $(wildcard src/worker/*.c) \
              src/common/discovery.c src/common/log.c src/common/net.c src/common/protocol.c
WORKER_OBJS = $(patsubst src/%.c,build/worker/%.o,$(WORKER_SRCS))

worker: $(WORKER_OBJS)
	$(CC) $(WORKER_CFLAGS) $(CFLAGS) $(LDFLAGS) -o $@ $^ $(LDLIBS)

build/worker/%.o: src/%.c $(wildcard include/*.h src/worker/*.h)
	@mkdir -p $(dir $@)
	$(CC) $(CPPFLAGS) $(WORKER_CFLAGS) $(CFLAGS) -c -o $@ $<

clean-worker:
	rm -rf build/worker worker

.PHONY: clean-worker
