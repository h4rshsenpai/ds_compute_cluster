# Job Limits Implementation Status

This document breaks `limits-spec.txt` into independent work units and records what the current worker code implements.

Status is based on static code inspection, not a fresh runtime or root-mode test run.

- `[x] Complete`: the requested behavior is present in code.
- `[ ] Partial`: some behavior or supporting machinery exists, but the work unit is incomplete.
- `[ ] Not started`: no implementation of the work unit was found.

The current executable, `jobctl`, is an in-process local test harness. It has no scheduler networking. Where the spec refers to sending output or a final report to the scheduler, the runner currently exposes a callback; actual network delivery is listed separately as an integration dependency.

## 1. Ordered child setup and failure handling

Spec: perform five setup operations in the child, in order, before `execvp()` (`limits-spec.txt:2-3`). The five operations are working directory, privilege dropping, CPU limit, memory limit, and process-count limit.

- [x] **Complete — Run setup in the forked child before `execvp()`.**
  - `run_child()` performs setup and then calls `execvp()`; it never returns to the parent worker path.
  - References: `worker/job_runner.c:124-164`, `worker/job_runner.c:251-254`.

- [x] **Complete — Preserve the specified setup order.**
  - The order is directory/binary setup, privilege drop, `RLIMIT_CPU`, `RLIMIT_AS`, `RLIMIT_NPROC`, output redirection, and `execvp()`.
  - References: `worker/job_runner.c:133-163`, `worker/sandbox.h:6-19`.

- [x] **Complete — Check setup failures and do not execute the job after a failure.**
  - Each required setup step checks its return value and calls `child_fail()` on error. `child_fail()` reports the setup stage and `errno`, then terminates the child with `_exit()`.
  - The close-on-exec error pipe lets the parent distinguish successful `execvp()` from setup failure.
  - References: `worker/job_runner.c:116-122`, `worker/job_runner.c:133-164`, `worker/job_runner.c:232-240`, `worker/job_runner.c:259-288`.

- [x] **Complete — Keep the implementation within the spec's sandbox boundary.**
  - No `chroot`, container, or system-call filtering is implemented or required. The requested limits are not presented as a full sandbox.
  - References: `limits-spec.txt:22-23`, `worker/sandbox.h:6-19`.

## 2. Independent working directory and binary staging

Spec: create and enter `/tmp/osn_job_<JobID>`, copy a transferred binary into it, skip copying when nothing was transferred, and give the directory to `nobody` (`limits-spec.txt:4-8`).

- [x] **Complete — Construct the required per-job directory path.**
  - The path format is `/tmp/osn_job_%d`, using the job ID.
  - References: `worker/sandbox.h:21`, `worker/sandbox.c:57-60`, `worker/job_runner.c:216-219`.

- [x] **Complete — Create a separate directory for each job.**
  - The child calls `mkdir(..., 0755)` before executing the job. The parent removes stale contents from an earlier attempt before forking.
  - References: `worker/sandbox.c:79-85`, `worker/job_runner.c:133-135`, `worker/job_runner.c:216-220`.

- [x] **Complete — Change the child's working directory to the job directory.**
  - `chdir(dir)` immediately follows directory creation, and either failure aborts setup.
  - References: `worker/job_runner.c:133-135`.

- [x] **Complete — Copy a binary when the job specification says one was transferred.**
  - `copy_binary` controls copying. The source is made absolute before `fork()`, and the child copies it into the working directory, marks it executable, and executes it as `./<binary-name>`.
  - References: `common/job.h:40-44`, `worker/job_runner.c:209-226`, `worker/sandbox.c:87-132`.

- [x] **Complete — Allow PATH commands to run without a binary copy.**
  - When `copy_binary` is false, the runner leaves the program name unchanged and uses `execvp()`, which performs PATH lookup.
  - `jobctl` sets `copy_binary` for paths containing `/` and clears it for bare command names or `-nocopy`. In the eventual worker protocol, this flag should be set from whether a binary was actually transferred rather than inferred from the command string.
  - References: `worker/job_runner.c:221-230`, `worker/job_runner.c:162-163`, `tools/jobctl.c:183-185`.

- [x] **Complete — Change ownership of the job directory and staged binary to `nobody` when privileged.**
  - The child calls `chown()` on `.` and on the copied binary, if present. At this point the directory contains at most that binary, so these calls cover the directory's current contents.
  - References: `worker/job_runner.c:138-140`, `worker/sandbox.c:134-145`.

- [x] **Complete — Make the job's files usable after the user switch.**
  - The directory and staged binary are owned by the same UID/GID to which the child subsequently switches.
  - References: `worker/sandbox.c:42-49`, `worker/sandbox.c:138-155`.

## 3. Privilege dropping and OS file permissions

Spec: look up an unprivileged dummy user, call `setgid()` before `setuid()`, check all return values, abort on failure, and rely on OS permissions to prevent writes to unowned locations (`limits-spec.txt:9-13`). Non-root behavior is specified separately in section 7 below.

- [x] **Complete — Select and look up the unprivileged dummy user.**
  - The configured user is `nobody`; `getpwnam()` is called in the parent before jobs are forked.
  - References: `worker/sandbox.h:23`, `worker/sandbox.c:35-49`.

- [x] **Complete — Refuse privileged job execution if the dummy user cannot be resolved.**
  - `sandbox_init()` returns an error and `job_runner_init()` refuses to run jobs when root cannot find `nobody`.
  - References: `worker/sandbox.c:42-44`, `worker/job_runner.c:479-486`.

- [x] **Complete — Clear supplementary groups before changing GID/UID.**
  - `setgroups(0, NULL)` prevents retained supplementary-group access. This is an additional hardening step beyond the explicit minimum.
  - References: `worker/sandbox.c:147-155`.

- [x] **Complete — Call `setgid()` before `setuid()`.**
  - Both calls use the dummy user's IDs and both return values are checked.
  - References: `worker/sandbox.c:147-155`.

- [x] **Complete — Abort job setup if any privilege-dropping operation fails.**
  - A failure returns to `run_child()`, which reports `STAGE_PRIVS` and exits without reaching `execvp()`.
  - References: `worker/sandbox.c:148-161`, `worker/job_runner.c:142-144`.

- [x] **Complete — Verify that the UID/GID switch took effect and root cannot be regained.**
  - The child attempts `setuid(0)` and verifies the resulting real UID and GID. This is additional validation beyond the spec minimum.
  - References: `worker/sandbox.c:157-161`.

- [x] **Complete — Preserve execution of world-executable programs and PATH lookup.**
  - After the user switch, the runner still uses ordinary `execvp()` and imposes no filesystem namespace restriction.
  - References: `worker/job_runner.c:142-163`, `worker/sandbox.c:208-225`.

- [x] **Complete — Rely on ordinary OS ownership and permissions to block unowned writes in root mode.**
  - Running as `nobody` provides the requested behavior; there is no separate path-based access-control layer. This does not apply when privilege dropping is intentionally skipped in non-root development mode.
  - References: `worker/sandbox.c:147-163`, `tests/progs/escape.c:1-49`.

## 4. CPU-time and wall-clock time limits

Spec: apply `time` through `RLIMIT_CPU`, also enforce a real-time deadline with `SIGKILL`, and report either form of timeout as `Wall-clock timeout exceeded` (`limits-spec.txt:14-17`, `limits-spec.txt:39-46`).

- [x] **Complete — Convert the job's `time_sec` value into a CPU resource limit.**
  - The runner passes the job specification's `time_sec` to `sandbox_limit_cpu()` before `execvp()`.
  - References: `common/job.h:47-49`, `worker/job_runner.c:146-148`, `worker/sandbox.c:175-180`.

- [x] **Complete — Set `RLIMIT_CPU` and provide a hard-limit backstop.**
  - The soft limit is `time_sec`, at which the kernel can send `SIGXCPU`; the hard limit is `time_sec + 1`.
  - References: `worker/sandbox.c:165-180`.

- [x] **Complete — Maintain a wall-clock start timestamp independently of CPU usage.**
  - The parent records a monotonic timestamp after the child setup/`exec` handshake. Consequently, execution is timed independently of sleeping or CPU activity; pre-`exec` setup time is not included.
  - References: `worker/job_runner.c:74-78`, `worker/job_runner.c:259-275`.

- [x] **Complete — Periodically compare elapsed real time with `time_sec`.**
  - The monitor runs every 100 ms and checks whether the wall-clock deadline has passed.
  - References: `worker/job_runner.c:25`, `worker/job_runner.c:302-316`, `worker/job_runner.c:421-467`.

- [x] **Complete — Kill a job that remains running after its wall-clock deadline.**
  - The monitor records `KILL_TIMEOUT` and sends `SIGKILL` to both the job's process group and its main PID.
  - References: `worker/job_runner.c:100-110`, `worker/job_runner.c:313-316`.

- [x] **Complete — Report worker-enforced wall-clock timeouts with the required diagnosis.**
  - `KILL_TIMEOUT` produces `Wall-clock timeout exceeded (<n>s limit)` and a failed final state.
  - References: `worker/diagnosis.c:42-47`, `worker/job_runner.c:375-385`.

- [x] **Complete — Reconcile CPU-limit and wall-clock timeout races in the diagnosis.**
  - `SIGXCPU`, or `SIGKILL` with CPU usage at the configured limit, receives the same wall-clock-timeout diagnosis instead of only a bare signal number.
  - References: `worker/diagnosis.c:97-109`.

- [x] **Complete — Exercise both sleeping and CPU-bound deadline paths in the smoke tests.**
  - The test harness includes a sleeping job and an infinite-loop job, both expected to receive the wall-clock-timeout diagnosis.
  - References: `tests/run_tests.sh:16-17`, `tests/run_tests.sh:46-48`, `tests/progs/infinite_loop.c:1-8`, `tests/progs/sleeper.c:3-17`.

## 5. Memory limits

Spec: set `RLIMIT_AS` from `ram` in MB, use address-space limiting on Linux, and periodically enforce resident memory through `proc_pidinfo()` plus `SIGKILL` on macOS (`limits-spec.txt:18-19`, `limits-spec.txt:47-49`).

- [x] **Complete — Convert RAM from MB to bytes.**
  - `sandbox_limit_memory()` computes `megabytes * 1024 * 1024`.
  - References: `worker/sandbox.c:187-192`.

- [x] **Complete — Apply `RLIMIT_AS` before `execvp()`.**
  - The runner calls `sandbox_limit_memory()` after the CPU limit and before the process-count limit.
  - References: `worker/job_runner.c:150-152`, `worker/sandbox.c:187-197`.

- [x] **Complete — Enforce virtual address space as the Linux memory limit.**
  - On non-Apple platforms, the result of `setrlimit(RLIMIT_AS, bytes, bytes)` is returned to the child setup path, and failure aborts execution.
  - References: `worker/sandbox.c:187-197`, `worker/job_runner.c:150-152`.

- [x] **Complete — Tolerate ineffective `RLIMIT_AS` behavior on macOS.**
  - The return code is explicitly ignored under `__APPLE__`, allowing the resident-memory watchdog to provide enforcement instead.
  - References: `worker/sandbox.c:182-197`.

- [x] **Complete — Sample resident memory with `proc_pidinfo()` on macOS.**
  - `PROC_PIDTASKINFO` supplies `pti_resident_size`, which is converted to KB.
  - References: `worker/telemetry.c:7-28`.

- [x] **Complete — Periodically inspect each running job's RSS.**
  - The 100 ms monitor loop calls `telemetry_sample()` for every running job and updates current and peak RSS.
  - References: `worker/job_runner.c:302-311`, `worker/job_runner.c:421-467`.

- [x] **Complete — Kill a macOS job whose RSS exceeds `ram`.**
  - The watchdog compares RSS in KB with `ram_mb * 1024`, records `KILL_MEMORY`, and sends `SIGKILL`. The check is platform-independent and also acts as a secondary watchdog on Linux.
  - References: `worker/job_runner.c:100-110`, `worker/job_runner.c:318-320`.

- [x] **Complete — Diagnose a resident-memory-limit kill.**
  - The result reports resident memory at the kill and the configured MB limit.
  - References: `worker/diagnosis.c:48-51`, `worker/job_runner.c:375-385`.

- [x] **Complete — Include a memory-limit exercise in the smoke tests.**
  - The fixture allocates and touches memory in 10 MB increments; the test accepts either the watchdog diagnosis or allocation failure caused by `RLIMIT_AS`.
  - References: `tests/progs/memleak.c:4-23`, `tests/run_tests.sh:19`, `tests/run_tests.sh:50`.

Implementation caveat: the watchdog samples the main job PID, not aggregate RSS across all descendants. The spec's minimal `proc_pidinfo()` requirement is present, but per-process-tree memory accounting would be additional work if desired.

## 6. Fork-bomb guard and shared process budget

Spec: set a low `RLIMIT_NPROC`, with 64 as a reasonable starting point, and account for the limit being shared per user rather than per job (`limits-spec.txt:20-21`, `limits-spec.txt:33-38`).

- [x] **Complete — Set `RLIMIT_NPROC` before `execvp()`.**
  - The child applies the limit after CPU and memory setup and aborts if `setrlimit()` fails.
  - References: `worker/job_runner.c:154-156`, `worker/sandbox.c:203-206`.

- [x] **Complete — Use 64 as the process-count limit.**
  - `JOB_NPROC_LIMIT` is defined as 64 and passed to the limit function.
  - References: `worker/sandbox.h:24`, `worker/job_runner.c:154-156`.

- [x] **Complete — Use one acceptable shared dummy user for all jobs.**
  - Every privileged job switches to the same `nobody` account.
  - References: `worker/sandbox.h:23`, `worker/sandbox.c:138-155`.

- [x] **Complete — Document the shared-per-user limitation.**
  - The code explicitly notes that all jobs running as `nobody` share the process budget, matching the spec's warning.
  - References: `worker/sandbox.c:199-205`.

- [ ] **Partial — Provide repeatable validation of the process-count guard.**
  - A `forker` fixture attempts 200 children and observes `fork()` failure, and `make tests` builds it. However, `tests/run_tests.sh` does not run it or assert the `RLIMIT_NPROC` behavior automatically.
  - References: `tests/progs/forker.c:1-30`, `Makefile:12-13`, `tests/run_tests.sh:10-25`.

## 7. Root and non-root operating modes

Spec: normally run the worker under `sudo`; if it is not root, clearly warn that `chown` and privilege dropping are skipped, then continue (`limits-spec.txt:24-27`).

- [x] **Complete — Detect whether the process has root privileges.**
  - `sandbox_init()` checks `geteuid()` and enables privileged behavior only for UID 0.
  - References: `worker/sandbox.c:35-49`, `worker/sandbox.c:52-55`.

- [x] **Complete — Skip `chown` and all UID/GID switching in non-root mode.**
  - Both operations are guarded by `sandbox_privileged()`; resource limits and the rest of job execution still run.
  - References: `worker/job_runner.c:138-144`.

- [x] **Complete — Print a clear non-root warning.**
  - The warning states that jobs run without privilege dropping and that `chown`/`setuid` are skipped, and suggests `sudo`.
  - References: `worker/job_runner.c:487-491`.

- [x] **Complete — Continue initialization and job execution in non-root mode.**
  - A non-root result is not treated as an initialization error; the monitor thread is still started.
  - References: `worker/job_runner.c:475-501`.

- [ ] **Not started — Provide the actual standalone `worker` entrypoint launchable as `sudo ./worker ...`.**
  - Root-aware worker machinery exists, but the only executable entrypoint and build target are for the local `jobctl` harness. There is no `worker/main.c`, worker-service `main()`, or `worker` binary target.
  - References: `tools/jobctl.c:1-15`, `tools/jobctl.c:204-269`, `Makefile:17-21`.

- [ ] **Partial — Add explicit automated root-mode verification.**
  - The `escape` fixture checks whether writes outside the job directory are denied, and the test script can be invoked with `sudo`. The standard test script does not execute `escape` or assert that jobs have UID `nobody`, however.
  - References: `tests/progs/escape.c:1-49`, `tests/run_tests.sh:1-4`, `tests/run_tests.sh:38-70`.

## 8. Scope of resource enforcement and scheduler bookkeeping

Spec: only `-time` and `-ram` receive OS enforcement; `-cores` and `-gpu` remain scheduler bookkeeping, with no core pinning, per-process GPU limit, or advance machine reservation (`limits-spec.txt:28-30`).

- [x] **Complete — Apply OS enforcement to time and RAM.**
  - Time reaches `RLIMIT_CPU` and the wall-clock watchdog; RAM reaches `RLIMIT_AS` and the RSS watchdog.
  - References: `worker/job_runner.c:146-152`, `worker/job_runner.c:313-320`.

- [x] **Complete — Keep cores as bookkeeping only.**
  - `cores` is stored in `job_spec_t`, but the worker never uses it to pin CPUs or configure a resource limit.
  - References: `common/job.h:45`, `tools/jobctl.c:157`, `worker/job_runner.c:183-185`.

- [x] **Complete — Keep GPUs as bookkeeping only.**
  - `gpus` is stored in `job_spec_t`, but no GPU enforcement or reservation is attempted.
  - References: `common/job.h:46`, `tools/jobctl.c:158`, `worker/job_runner.c:183-185`.

- [x] **Complete — Avoid advance resource reservation in the worker.**
  - Starting a job only reserves a runner slot and creates child-process state; it does not reserve cores, GPUs, RAM, or time on the machine.
  - References: `worker/job_runner.c:183-207`, `worker/job_runner.c:216-289`.

## 9. Output completion, final report, and directory cleanup

Spec: remove `/tmp/osn_job_<JobID>` after the job has finished and all output has been sent; immediately after the final scheduler report is a suitable point (`limits-spec.txt:31-32`).

- [x] **Complete — Wait until the child has been reaped before final cleanup.**
  - `wait4()` moves a terminated job to `SLOT_FINISHING`, after which `finish_job()` handles final output, the result, and cleanup.
  - References: `worker/job_runner.c:350-419`, `worker/job_runner.c:430-464`.

- [x] **Complete — Drain all remaining job output before the final result.**
  - `finish_job()` first calls `pump_output(s, 0)`, where zero means no byte limit, and then closes the output file.
  - References: `worker/job_runner.c:323-356`.

- [x] **Complete — Invoke the final-report callback before deleting the directory.**
  - `on_finished()` is called before `sandbox_remove_dir()`, providing the required ordering at the runner's scheduler-integration boundary.
  - References: `worker/job_runner.c:408-418`.

- [x] **Complete — Recursively remove the job directory.**
  - `nftw()` with `FTW_DEPTH | FTW_PHYS` removes files and then directories; an already-missing directory is accepted.
  - References: `worker/sandbox.c:227-244`, `worker/job_runner.c:411-418`.

- [x] **Complete — Free the runner slot only after output, reporting, and cleanup.**
  - The slot becomes reusable after the cleanup attempt and any cleanup error log.
  - References: `worker/job_runner.c:411-418`.

- [ ] **Not started — Actually deliver streamed output and the final report to a remote scheduler.**
  - The local callback ordering is implemented, but `jobctl` only prints events locally and explicitly has no networking. Consequently, delivery to an actual scheduler remains an integration task outside the current limit machinery.
  - References: `tools/jobctl.c:1-6`, `tools/jobctl.c:44-82`, `worker/job_runner.h:20-30`.

- [x] **Complete — Include directory cleanup in the smoke-test assertions.**
  - The test script checks that the exercised `/tmp/osn_job_<id>` directories no longer exist.
  - References: `tests/run_tests.sh:60-64`.

## 10. Additional isolation already present

These are implemented supporting measures, not extra spec requirements.

- [x] **Complete — Give each job its own process group.**
  - Both child and parent call `setpgid()`, allowing cancellation and limit enforcement to target descendants as well as the main PID.
  - References: `worker/job_runner.c:100-110`, `worker/job_runner.c:128-131`, `worker/job_runner.c:256`.

- [x] **Complete — Close inherited worker file descriptors in the child.**
  - The child retains only the setup-error pipe while closing other inherited descriptors before `execvp()`.
  - References: `worker/sandbox.c:62-77`, `worker/job_runner.c:130-132`.

- [x] **Complete — Redirect job standard input, output, and error.**
  - Stdout/stderr go to the job's `output.log`, and stdin comes from `/dev/null`.
  - References: `worker/sandbox.c:208-225`.

## Overall assessment

The core minimum required by `limits-spec.txt` is implemented: ordered pre-`exec` setup, per-job directories, optional binary copying, root-mode privilege dropping, CPU and wall-clock deadlines, Linux address-space limits, macOS RSS enforcement, a 64-process limit, non-root fallback, bookkeeping-only cores/GPUs, and ordered local cleanup.

Remaining work is primarily integration and validation rather than the basic limit mechanisms:

1. Add the actual standalone worker-service entrypoint.
2. Connect output and final-result callbacks to real scheduler networking.
3. Automate explicit root-mode privilege/file-permission and `RLIMIT_NPROC` assertions.
4. Optionally account for aggregate process-tree RSS if stronger memory accounting than the spec minimum is wanted.
