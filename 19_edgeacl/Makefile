# Build libxtc first.  The root `make check` also builds and runs this as
# 19_edgeacl (check-examples).
XTC_BUILD ?= ../../build_unix
XTC_INC ?= ../../src/inc
CC = cc
CFLAGS ?= -O2 -g
CPPFLAGS += -I$(XTC_INC) -I$(XTC_BUILD)
XTC_LDFLAGS := $(shell sed -n 's/^LDFLAGS[[:space:]]*=[[:space:]]*//p' $(XTC_BUILD)/Makefile)
XTC_LIBS := $(shell sed -n 's/^LIBS[[:space:]]*=[[:space:]]*//p' $(XTC_BUILD)/Makefile)

.PHONY: all test clean
all: edgeacl
edgeacl: edgeacl.c $(XTC_BUILD)/libxtc.a
	$(CC) $(CPPFLAGS) $(CFLAGS) -std=c11 -Wall -Wextra -Wpedantic -o $@ \
	    edgeacl.c $(XTC_BUILD)/libxtc.a $(LDFLAGS) $(XTC_LDFLAGS) \
	    $(XTC_LIBS) -pthread

test: edgeacl
	./edgeacl > edgeacl.out
	diff -u expected.txt edgeacl.out
	./edgeacl --help >/dev/null
	./edgeacl 1 >/dev/null
	./edgeacl -v 6 640 > edgeacl.out
	grep -q '^edgeacl: 6 loops, 12 sessions' edgeacl.out
	grep -q 'million a second' edgeacl.out
	@for a in 17 64 200000 4x '4 63' '4 640x' '4 1000001'; do \
		./edgeacl $$a >/dev/null 2>&1; \
		[ $$? = 2 ] || { echo "edgeacl $$a: not refused"; exit 1; }; \
	done
	@rm -f edgeacl.out

clean:
	rm -f edgeacl edgeacl.out
