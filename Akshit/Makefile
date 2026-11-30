CC       ?= cc
CFLAGS   ?= -std=gnu11 -Wall -Wextra -O2 -g
CPPFLAGS += -Icommon -Iworker
LDLIBS   += -pthread

COMMON_SRC = common/log.c common/job.c
WORKER_SRC = worker/sandbox.c worker/telemetry.c worker/diagnosis.c worker/job_runner.c

COMMON_HDR = $(wildcard common/*.h)
WORKER_HDR = $(wildcard worker/*.h)

TEST_PROGS = hello infinite_loop sleeper memleak segfault fpe exit_code escape forker
TEST_BINS  = $(addprefix tests/bin/,$(TEST_PROGS))

.PHONY: all tests clean check

all: jobctl tests

# Local harness for the worker's job runner (Section 5).
jobctl: tools/jobctl.c $(COMMON_SRC) $(WORKER_SRC) $(COMMON_HDR) $(WORKER_HDR)
	$(CC) $(CPPFLAGS) $(CFLAGS) -o $@ tools/jobctl.c $(COMMON_SRC) $(WORKER_SRC) $(LDLIBS)

tests: $(TEST_BINS)

# -O0 so the compiler keeps the deliberate crashes (NULL write, divide by zero).
tests/bin/%: tests/progs/%.c | tests/bin
	$(CC) -std=gnu11 -O0 -g -o $@ $<

tests/bin:
	mkdir -p $@

check: all
	./tests/run_tests.sh

clean:
	rm -rf jobctl tests/bin *.dSYM
