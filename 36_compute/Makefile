# 36_compute/Makefile -- placing compute next to a loop (offload) and
# admitting it to a shared device budget (batch).
#
#   make        offload, and batch (needs a libxtc configured
#               --enable-sched-policy; without it batch says so, exits 0)
#   make test   both, against their expected output
XTC_BUILD ?= ../../build_unix
XTC_INC   ?= ../../src/inc
CC     ?= cc
CFLAGS ?= -O2 -g
CFLAGS += -std=c11 -D_DEFAULT_SOURCE -Wall -Wextra -Wpedantic
LIBS_X := $(shell sed -n 's/^LIBS[[:space:]]*=[[:space:]]*//p' $(XTC_BUILD)/Makefile)
LIBXTC  = $(XTC_BUILD)/libxtc.a -pthread $(LIBS_X)

.PHONY: all test clean
all: offload batch

offload: offload.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ offload.c $(LIBXTC)

batch: batch.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ batch.c $(LIBXTC)

# batch needs --enable-sched-policy; elsewhere it prints one line and
# exits 0, so it is compared with expected_batch.txt only where it runs.
test: offload batch
	./offload > offload.out
	diff -u expected_offload.txt offload.out
	./offload --help >/dev/null
	./batch > batch.out
	if grep -q 'not a --enable-sched-policy build' batch.out; then \
		cat batch.out; else diff -u expected_batch.txt batch.out; fi
	./batch --help >/dev/null
	@rm -f offload.out batch.out

clean:
	rm -f offload batch *.out
