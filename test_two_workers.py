#!/usr/bin/env python3
"""Spread test: long job on one worker, short job must land on the other.

  1. start the scheduler (as you)
  2. start two workers through sudo, so jobs drop privileges to `nobody`
  3. start a client, submit build/test1 (sleep 60), then build/test2 (hello)
  4. check the scheduler sent the two jobs to different workers

The FIFO scheduler picks the first worker that fits, and each worker
advertises every core on the machine. So test1 asks for all cores
(--long-cores, default nproc); otherwise worker 1 would take both jobs.

usage: ./test_two_workers.py [--no-build] [--long-cores N] [--port P]
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
BUILD = os.path.join(ROOT, "build")


class Proc:
    """A child process whose merged stdout/stderr is collected line by line."""

    def __init__(self, name, argv):
        self.name = name
        self.lines = []
        self.cond = threading.Condition()
        # stdbuf: the C programs printf into a pipe, which would be
        # fully buffered and never show up until exit
        self.p = subprocess.Popen(
            argv,
            cwd=BUILD,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.p.stdout:
            line = line.rstrip("\n")
            print(f"  [{self.name}] {line}", flush=True)
            with self.cond:
                self.lines.append(line)
                self.cond.notify_all()
        with self.cond:
            self.cond.notify_all()

    def mark(self):
        with self.cond:
            return len(self.lines)

    def wait_for(self, pattern, timeout, since=0):
        """Return the first match of `pattern` in lines[since:], or None."""
        rx = re.compile(pattern)
        deadline = time.monotonic() + timeout
        i = since
        with self.cond:
            while True:
                while i < len(self.lines):
                    m = rx.search(self.lines[i])
                    i += 1
                    if m:
                        return m
                left = deadline - time.monotonic()
                if left <= 0 or self.p.poll() is not None:
                    return None
                self.cond.wait(left)

    def send(self, line):
        print(f"  [{self.name}] <<< {line}", flush=True)
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()

    def stop(self, timeout=5):
        if self.p.poll() is None:
            self.p.terminate()  # sudo relays SIGTERM to the worker
            try:
                self.p.wait(timeout)
            except subprocess.TimeoutExpired:
                self.p.kill()
                self.p.wait()


def need(m, what):
    if m is None:
        raise RuntimeError(f"timed out waiting for {what}")
    return m


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--no-build", action="store_true",
                    help="skip `meson compile -C build`")
    ap.add_argument("--long-cores", type=int, default=os.cpu_count(),
                    help="cores test1 requests (default: all, %(default)s)")
    ap.add_argument("--port", type=int, default=4242,
                    help="scheduler TCP port (default %(default)s)")
    ap.add_argument("--timeout", type=float, default=15,
                    help="seconds to wait for each step (default %(default)s)")
    args = ap.parse_args()

    if not args.no_build:
        subprocess.run(["meson", "compile", "-C", BUILD], check=True)

    test1 = os.path.join(BUILD, "test1")
    test2 = os.path.join(BUILD, "test2")
    for f in ("scheduler", "worker", "client", "test1", "test2"):
        if not os.access(os.path.join(BUILD, f), os.X_OK):
            sys.exit(f"missing executable build/{f}")
    stdbuf = shutil.which("stdbuf")
    if not stdbuf:
        sys.exit("stdbuf (coreutils) not found")

    # ask for the sudo password now, not halfway through the test
    subprocess.run(["sudo", "-v"], check=True)

    procs = []
    passed = False
    try:
        print("== starting scheduler")
        sched = Proc("sched", [stdbuf, "-oL", "./scheduler",
                               str(args.port), "FIFO"])
        procs.append(sched)
        need(sched.wait_for(r"tcp listener", args.timeout),
             "scheduler to listen")

        # start workers one at a time so worker ids are deterministic
        for wid in (1, 2):
            print(f"== starting worker {wid} as root (jobs run as nobody)")
            w = Proc(f"worker{wid}",
                     ["sudo", "-n", stdbuf, "-oL", "./worker"])
            procs.append(w)
            need(sched.wait_for(rf"worker {wid} registered", args.timeout),
                 f"worker {wid} to register")

        print("== starting client")
        client = Proc("client", [stdbuf, "-oL", "./client"])
        procs.append(client)
        need(client.wait_for(r"logged in as", args.timeout), "client login")

        print(f"== submitting long job test1 (-c {args.long_cores})")
        mark = sched.mark()
        client.send(f"submit {test1} -c {args.long_cores}")
        job1 = int(need(client.wait_for(r"submitted job (\d+)", args.timeout),
                        "test1 submit reply").group(1))
        if job1 == 0:
            raise RuntimeError("scheduler rejected test1 (job id 0)")
        w1 = int(need(sched.wait_for(rf"sent job {job1} to worker (\d+)",
                                     args.timeout, mark),
                      "test1 dispatch").group(1))
        need(client.wait_for(rf"\[job {job1}\] RUNNING", args.timeout),
             "test1 to start running")

        print("== submitting short job test2 (-c 1)")
        mark_s, mark_c = sched.mark(), client.mark()
        client.send(f"submit {test2} -c 1")
        job2 = int(need(client.wait_for(r"submitted job (\d+)", args.timeout,
                                        mark_c),
                        "test2 submit reply").group(1))
        if job2 == 0:
            raise RuntimeError("scheduler rejected test2 (job id 0)")
        w2 = int(need(sched.wait_for(rf"sent job {job2} to worker (\d+)",
                                     args.timeout, mark_s),
                      "test2 dispatch").group(1))
        done = client.wait_for(rf"\[job {job2}\] (COMPLETED|FAILED)",
                               args.timeout, mark_c)

        # job 1 must still hold its worker, or the spread proves nothing
        still_running = client.wait_for(
            rf"\[job {job1}\] (?!RUNNING)", 0) is None

        client.send("nodes")
        client.wait_for(r"worker 2 \[", args.timeout, mark_c)

        print()
        print(f"test1 (job {job1}) -> worker {w1}")
        print(f"test2 (job {job2}) -> worker {w2}")
        print(f"test2 finished: {done.group(1) if done else 'no event seen'}")
        if not still_running:
            print("FAIL: test1 stopped before test2 was scheduled")
        elif w1 == w2:
            print("FAIL: both jobs went to the same worker")
        else:
            print("PASS: the short job went to the other worker")
            passed = True
    except RuntimeError as e:
        print(f"FAIL: {e}")
    finally:
        print("== shutting down")
        # client first, then the scheduler: workers exit when it disconnects,
        # which also tears down the still-running sleep job
        order = ([p for p in procs if p.name == "client"] +
                 [p for p in procs if p.name == "sched"] +
                 [p for p in procs if p.name.startswith("worker")])
        for p in order:
            if p.name == "client" and p.p.poll() is None:
                try:
                    p.send("quit")
                except BrokenPipeError:
                    pass
            p.stop()
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()
