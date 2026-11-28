# URMA batch-read performance test (urma_br_*)
#
#   make            build build/urma_br_target and build/urma_br_client against liburma
#   make mock       build build/mock/* linked with tools/mock_urma.c (no urma hardware needed)
#   make selftest   build and run unit tests of the helper code
#   make clean
#
# Paths
URMA_INC ?= $(firstword $(wildcard /usr/include/ub/umdk/urma \
                              $(HOME)/umdk/src/urma/lib/urma/core/include \
                              ./umdk/src/urma/lib/urma/core/include))
URMA_LIBDIR ?=          # extra -L for liburma.so if it is not in the default path

CC      ?= gcc
CFLAGS  ?= -O2 -g -std=gnu11 -Wall -Wextra -Werror -D_GNU_SOURCE -pthread
LDLIBS   = -lpthread

ifeq ($(URMA_INC),)
  $(error urma_api.h not found: run "make URMA_INC=<dir containing urma_api.h>", e.g. the umdk tree's src/urma/lib/urma/core/include or /usr/include/ub/umdk/urma)
endif

HDRS      := src/br_util.h src/br_urma.h
COMMON    := build/br_util.o build/br_urma.o

.PHONY: all mock selftest clean
all: build/urma_br_target build/urma_br_client

build/urma_br_target: build/urma_br_target.o $(COMMON) | build
	$(CC) $(CFLAGS) $(URMA_LIBDIR:%=-L%) -o $@ $^ -lurma $(LDLIBS)

build/urma_br_client: build/urma_br_client.o $(COMMON) | build
	$(CC) $(CFLAGS) $(URMA_LIBDIR:%=-L%) -o $@ $^ -lurma $(LDLIBS)

mock: build/mock/urma_br_target build/mock/urma_br_client

build/mock/urma_br_target: build/urma_br_target.o $(COMMON) build/mock_urma.o | build/mock
	$(CC) $(CFLAGS) -o $@ $^ $(LDLIBS) -lm

build/mock/urma_br_client: build/urma_br_client.o $(COMMON) build/mock_urma.o | build/mock
	$(CC) $(CFLAGS) -o $@ $^ $(LDLIBS) -lm

selftest: build/selftest
	./build/selftest

build/%.o: src/%.c $(HDRS) | build
	$(CC) $(CFLAGS) -I$(URMA_INC) -Isrc -c $< -o $@

build/mock_urma.o: tools/mock_urma.c $(HDRS) | build
	$(CC) $(CFLAGS) -I$(URMA_INC) -Isrc -c $< -o $@

build/selftest: build/br_selftest.o build/br_util.o | build
	$(CC) $(CFLAGS) -o $@ $^ $(LDLIBS) -lm

build/br_selftest.o: src/br_selftest.c src/br_util.h | build
	$(CC) $(CFLAGS) -Isrc -c $< -o $@

build build/mock:
	mkdir -p $@

clean:
	rm -rf build
