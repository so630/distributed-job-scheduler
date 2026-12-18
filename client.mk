# build rule for the client, use on its own with make -f client.mk or include it from the top-level makefile
#
#   make -f client.mk                builds ./client
#   make -f client.mk test-client    builds and runs the client unit tests
#   make -f client.mk clean-client   removes ./client and build/client

CC ?= cc
CLIENT_CFLAGS = -std=c11 -D_DEFAULT_SOURCE -Wall -Wextra -Wpedantic -O2 -g \
                -Iinclude -pthread

# the client needs discovery.c as well as the transport, unlike the scheduler
CLIENT_SRCS = $(wildcard src/client/*.c) \
              src/common/discovery.c src/common/log.c src/common/net.c src/common/protocol.c
CLIENT_OBJS = $(patsubst src/%.c,build/client/%.o,$(CLIENT_SRCS))
# every client object except main.o, so unit tests can link the client code with their own main
CLIENT_LIB_OBJS = $(filter-out build/client/client/main.o,$(CLIENT_OBJS))

client: $(CLIENT_OBJS)
	$(CC) $(CLIENT_CFLAGS) -o $@ $^

# any header change rebuilds the client objects, simple and safe for a project this size
build/client/%.o: src/%.c $(wildcard include/*.h src/client/*.h)
	@mkdir -p $(dir $@)
	$(CC) $(CLIENT_CFLAGS) -c -o $@ $<

# each test links the client objects minus main.o, -Isrc/client lets it include the client headers
CLIENT_TESTS = build/client/test_client build/client/test_render build/client/test_messages \
               build/client/test_follow build/client/test_events

build/client/test_%: tests/client/test_%.c tests/check.h $(CLIENT_LIB_OBJS)
	@mkdir -p $(dir $@)
	$(CC) $(CLIENT_CFLAGS) -Isrc/client -o $@ $< $(CLIENT_LIB_OBJS)

# runs every client test, stopping at the first that fails
test-client: $(CLIENT_TESTS)
	@set -e; for t in $(CLIENT_TESTS); do ./$$t; done

clean-client:
	rm -rf build/client client

.PHONY: test-client clean-client
