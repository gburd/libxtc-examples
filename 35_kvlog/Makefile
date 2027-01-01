# 35_kvlog/Makefile -- a crash-safe key-value log, its injection test,
# and its deterministic simulation test.
#
#   make              kvlog (real I/O), kvlog_inject, kvlog_dst
#   make test         kvlog and kvlog_inject against expected output, then
#                     kvlog_dst over 40 seeds (each fsync is a real one
#                     on the temporary directory: about 0.2 s a seed) and
#                     over the pinned seeds
#   make sweep        SEEDS seeds (default 2000) from BASE (default 0)
#   make check-plant  each planted bug, which the harness must catch
#
# kvlog_dst must link a simulation build: a libxtc configured
# --with-io-backend=sim (XTC_SIM_BUILD, which defaults to XTC_BUILD).
# Linked against a native build it says "not a sim build" and exits 0.
#
# kvlog_dst builds the store with a replay block of 4 records
# (KV_REPLAY_RECS; 128 in kvlog and kvlog_inject): a writer makes at most
# 64 puts, so with the real block no replay under the simulator would
# ever read a second one.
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

SEEDS ?= 2000
BASE  ?= 0
PLANTS = 1 2 3
# Seeds that failed once, kept as reproducers: `make test` replays each.
# 70 and 3050 made the harness report "the fsync frontier N is short of
# the M acknowledged bytes" for a log that had lost nothing, before dst.c
# waited for a put on the descriptor it asks about.  165 is the first
# that fails when kv_open leaves what follows a bad record in the file
# (planted bug 3).  NB: a seed fixes the store's exact sequence of reads
# and writes, so a change to that sequence retires a pin.  Check then
# that each still fails with its fix taken out, and search for
# successors if not; a pin that passes without its fix guards nothing.
PINNED = 70 165 3050
DST_CFLAGS = -D_GNU_SOURCE -DKV_REPLAY_RECS=4

.PHONY: all test sweep check-plant clean
all: kvlog kvlog_inject kvlog_dst

kvlog: main.c kvlog.c kvlog.h $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ main.c kvlog.c \
	    $(LIBXTC)

kvlog_inject: inject.c kvlog.c kvlog.h $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ inject.c kvlog.c \
	    $(LIBXTC)

kvlog_dst: dst.c kvlog.c kvlog.h $(XTC_SIM_BUILD)/libxtc.a
	$(CC) $(CFLAGS) $(DST_CFLAGS) -I$(XTC_INC) -I$(XTC_SIM_BUILD) -o $@ \
	    dst.c kvlog.c $(LIBXTC_SIM)

test: kvlog kvlog_inject kvlog_dst
	./kvlog > kvlog.out
	diff -u expected.txt kvlog.out
	./kvlog_inject > kvlog_inject.out
	diff -u expected_inject.txt kvlog_inject.out
	./kvlog --help >/dev/null
	./kvlog_inject --help >/dev/null
	./kvlog_dst 0 40
	for s in $(PINNED); do ./kvlog_dst --replay $$s || exit 1; done
	./kvlog_dst --help >/dev/null
	@rm -f kvlog.out kvlog_inject.out

sweep: kvlog_dst
	./kvlog_dst $(BASE) $(SEEDS)

# Each planted bug must make a seed fail.
check-plant:
	@for p in $(PLANTS); do \
		$(CC) $(CFLAGS) $(DST_CFLAGS) -DXTC_DST_INJECT_BUG=$$p \
		    -I$(XTC_INC) -I$(XTC_SIM_BUILD) -o kvlog_plant$$p \
		    dst.c kvlog.c $(LIBXTC_SIM) || exit 1; \
		if ./kvlog_plant$$p 0 250 >kvlog_plant$$p.out; then \
			echo "plant $$p: NOT caught in 250 seeds"; exit 1; \
		fi; \
		echo "plant $$p: caught: $$(head -1 kvlog_plant$$p.out)"; \
		rm -f kvlog_plant$$p kvlog_plant$$p.out; \
	done

clean:
	rm -f kvlog kvlog_inject kvlog_dst kvlog_plant* *.out
