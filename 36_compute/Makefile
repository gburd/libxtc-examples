# 36_compute/Makefile -- placing compute next to a loop (offload) and
# admitting it to a shared device budget (batch).
#
#   make        offload, and batch (needs a libxtc configured
#               --enable-sched-policy; without it batch says so, exits 0)
#   make test   both, against their expected output, then compute_dst
#               over 100 seeds (needs a --with-io-backend=sim libxtc in
#               XTC_SIM_BUILD; against any other it says so, exits 0)
#   make check-plant  the planted bug, which compute_dst must catch
XTC_BUILD     ?= ../../build_unix
XTC_SIM_BUILD ?= $(XTC_BUILD)
XTC_INC       ?= ../../src/inc
CC     ?= cc
CFLAGS ?= -O2 -g
CFLAGS += -std=c11 -D_DEFAULT_SOURCE -Wall -Wextra -Wpedantic
LIBS_X := $(shell sed -n 's/^LIBS[[:space:]]*=[[:space:]]*//p' $(XTC_BUILD)/Makefile)
LIBXTC  = $(XTC_BUILD)/libxtc.a -pthread $(LIBS_X)
LIBS_S := $(shell sed -n 's/^LIBS[[:space:]]*=[[:space:]]*//p' $(XTC_SIM_BUILD)/Makefile)
LIBXTC_SIM = $(XTC_SIM_BUILD)/libxtc.a -pthread $(LIBS_S)

.PHONY: all test check-plant clean
all: offload batch compute_dst

offload: offload.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ offload.c $(LIBXTC)

batch: batch.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_BUILD) -o $@ batch.c $(LIBXTC)

compute_dst: dst.c $(XTC_SIM_BUILD)/libxtc.a
	$(CC) $(CFLAGS) -I$(XTC_INC) -I$(XTC_SIM_BUILD) -o $@ dst.c \
	    $(LIBXTC_SIM)

check-plant:
	$(CC) $(CFLAGS) -DXTC_DST_INJECT_BUG=1 -I$(XTC_INC) \
	    -I$(XTC_SIM_BUILD) -o compute_plant1 dst.c $(LIBXTC_SIM)
	@if ./compute_plant1 0 100 > compute_plant1.out; then \
		echo "plant 1: NOT caught in 100 seeds"; exit 1; fi; \
	echo "plant 1: caught: $$(head -1 compute_plant1.out)"; \
	rm -f compute_plant1 compute_plant1.out

# batch needs --enable-sched-policy; elsewhere it prints one line and
# exits 0, so it is compared with expected_batch.txt only where it runs.
# offload's never-yielding section runs only where involuntary
# preemption does (Linux x86-64 and aarch64, no sanitizer): elsewhere its
# two lines read "skipped", which the comparison allows.
test: offload batch compute_dst
	./offload > offload.out
	if grep -q '^skipped: involuntary' offload.out; then \
		grep -v 'vouched-for\|never yielding\|^skipped: involuntary' \
		    expected_offload.txt > offload.want; \
		grep -v '^skipped: involuntary' offload.out > offload.got; \
		diff -u offload.want offload.got; \
	else diff -u expected_offload.txt offload.out; fi
	./offload --help >/dev/null
	./batch > batch.out
	if grep -q 'not a --enable-sched-policy build' batch.out; then \
		cat batch.out; else diff -u expected_batch.txt batch.out; fi
	./batch --help >/dev/null
	./compute_dst 0 100
	./compute_dst --help >/dev/null
	@rm -f offload.out offload.want offload.got batch.out

clean:
	rm -f offload batch compute_dst compute_plant1 *.out
