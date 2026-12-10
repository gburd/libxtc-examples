# Build libxtc first.  The root `make check` also builds and runs these as
# 30_sandbox and 30_ocrd (check-examples).
XTC_BUILD ?= ../../build_unix
XTC_INC ?= ../../src/inc
CC = cc
CFLAGS ?= -O2 -g
CPPFLAGS += -I$(XTC_INC) -I$(XTC_BUILD)
XTC_LDFLAGS := $(shell sed -n 's/^LDFLAGS[[:space:]]*=[[:space:]]*//p' $(XTC_BUILD)/Makefile)
XTC_LIBS := $(shell sed -n 's/^LIBS[[:space:]]*=[[:space:]]*//p' $(XTC_BUILD)/Makefile)

.PHONY: all test clean
all: sandbox ocrd
sandbox: sandbox.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -Wall -Wextra -Wpedantic -o $@ \
	    sandbox.c $(XTC_BUILD)/libxtc.a $(LDFLAGS) $(XTC_LDFLAGS) \
	    $(XTC_LIBS) -pthread

ocrd: ocrd.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -Wall -Wextra -Wpedantic -o $@ \
	    ocrd.c $(XTC_BUILD)/libxtc.a $(LDFLAGS) $(XTC_LDFLAGS) \
	    $(XTC_LIBS) -pthread

test: sandbox ocrd
	./sandbox > sandbox.out
	diff -u expected.txt sandbox.out
	./ocrd > ocrd.out
	diff -u ocrd-expected.txt ocrd.out
	./sandbox --help >/dev/null
	./ocrd --help >/dev/null
	@rm -f sandbox.out ocrd.out

clean:
	rm -f sandbox sandbox.out ocrd ocrd.out
