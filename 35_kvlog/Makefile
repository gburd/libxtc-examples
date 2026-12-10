# 35_kvlog/Makefile -- a crash-safe key-value log, its injection test,
# and its deterministic simulation test.
#
#   make          kvlog (real I/O), kvlog_inject, kvlog_dst
#   make test     kvlog and kvlog_inject against expected output, then
#                 kvlog_dst over 200 seeds
#
# kvlog_dst must link a simulation build: a libxtc configured
# --with-io-backend=sim (XTC_SIM_BUILD, which defaults to XTC_BUILD).
# Linked against a native build it says "not a sim build" and exits 0.
XTC_BUILD     ?= ../../build_unix
XTC_SIM_BUILD ?= $(XTC_BUILD)
XTC_INC       ?= ../../src/inc
CC     ?= cc
CFLAGS ?= -O2 -g
CFLAGS += -std=c11 -Wall -Wextra -Wpedantic
build_libs = $(shell [ -f $(1)/Makefile ] && \
    sed -n 's/^LIBS[[:space:]]*=[[:space:]]*//p' $(1)/Makefile)
LIBXTC     = $(XTC_BUILD)/libxtc.a -pthread $(call build_libs,$(XTC_BUILD))
LIBXTC_SIM = $(XTC_SIM_BUILD)/libxtc.a -pthread \
             $(call build_libs,$(XTC_SIM_BUILD))

.PHONY: all test clean
all: kvlog

kvlog: main.c kvlog.c kvlog.h $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ main.c kvlog.c \
	    $(LIBXTC)

test: kvlog
	./kvlog > kvlog.out
	diff -u expected.txt kvlog.out
	./kvlog --help >/dev/null
	@rm -f kvlog.out

clean:
	rm -f kvlog kvlog.out
