#define _GNU_SOURCE
#include "job_runner.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "diagnosis.h"
#include "log.h"
#include "sandbox.h"
#include "telemetry.h"

#define MONITOR_TICK_MS 100
#define OUTPUT_POLL_MS 500
#define OUTPUT_PUMP_LIMIT (256 * 1024) /* max bytes forwarded per job per tick */
#define MAX_ARGV 64

typedef enum {
    SLOT_FREE,
    SLOT_STARTING,  /* reserved, fork in progress: monitor ignores it */
    SLOT_RUNNING,
    SLOT_FINISHING  /* reaped: monitor sends output/result, then frees it */
} slot_state_t;

typedef struct {
    slot_state_t state;
    job_spec_t spec;
    pid_t pid;
    char dir[PATH_MAX];

    uint64_t start_ms;
    uint64_t last_output_ms;

    kill_reason_t kill_reason;
    uint64_t rss_at_kill_kb;

    int setup_stage;  /* setup_stage_t reported by the child, STAGE_NONE on success */
    int setup_errno;

    int out_fd;       /* output.log, opened lazily by the monitor */
    off_t out_offset;

    job_telemetry_t tel;

    int wait_status;
    struct rusage rusage;
} job_slot_t;

static job_slot_t g_slots[MAX_RUNNING_JOBS];
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;

/* ------------------------------------------------------------------ */
/* helpers                                                             */
/* ------------------------------------------------------------------ */

static uint64_t now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + (uint64_t)ts.tv_nsec / 1000000;
}

static void sleep_ms(int ms)
{
    struct timespec ts = { .tv_sec = ms / 1000, .tv_nsec = (long)(ms % 1000) * 1000000L };
    while (nanosleep(&ts, &ts) < 0 && errno == EINTR)
        ;
}

static job_slot_t *find_slot(int job_id)
{
    for (int i = 0; i < MAX_RUNNING_JOBS; i++) {
        if (g_slots[i].state != SLOT_FREE && g_slots[i].spec.job_id == job_id)
            return &g_slots[i];
    }
    return NULL;
}

static const char *base_name(const char *path)
{
    const char *slash = strrchr(path, '/');
    return slash ? slash + 1 : path;
}

/* Call with g_lock held. Kills the whole process group, then the pid itself. */
static void kill_slot(job_slot_t *s, kill_reason_t reason)
{
    if (s->kill_reason != KILL_NONE)
        return;
    s->kill_reason = reason;
    s->rss_at_kill_kb = s->tel.rss_kb;
    log_line(NULL, "Job %d killed with SIGKILL (%s)", s->spec.job_id, kill_reason_name(reason));
    kill(-s->pid, SIGKILL);
    kill(s->pid, SIGKILL);
}

/* ------------------------------------------------------------------ */
/* child                                                               */
/* ------------------------------------------------------------------ */

/* Tell the parent which step failed (and errno), then die. */
static void child_fail(int err_fd, setup_stage_t stage, int exit_code)
{
    int msg[2] = { (int)stage, errno };
    ssize_t ignored = write(err_fd, msg, sizeof msg);
    (void)ignored;
    _exit(exit_code);
}

/*
 * Runs in the forked child. The five steps of 5A in order, then the 5B
 * redirect, then execvp(). Never returns.
 */
static void run_child(const job_spec_t *spec, const char *dir, const char *binary_name,
                      char *const argv[], int err_fd)
{
    setpgid(0, 0); /* own process group, so a kill reaches its children too */
    sandbox_close_fds(err_fd);

    /* 1. own working directory (+ binary copy, + chown to nobody) */
    if (sandbox_create_dir(dir) < 0 || chdir(dir) < 0)
        child_fail(err_fd, STAGE_WORKDIR, 126);
    if (spec->copy_binary && sandbox_copy_binary(spec->program, binary_name) < 0)
        child_fail(err_fd, STAGE_COPY, 126);
    if (sandbox_privileged() &&
        sandbox_chown_dir(spec->copy_binary ? binary_name : NULL) < 0)
        child_fail(err_fd, STAGE_CHOWN, 126);

    /* 2. drop privileges: setgid, then setuid */
    if (sandbox_privileged() && sandbox_drop_privileges() < 0)
        child_fail(err_fd, STAGE_PRIVS, 126);

    /* 3. CPU time */
    if (sandbox_limit_cpu(spec->time_sec) < 0)
        child_fail(err_fd, STAGE_RLIMIT_CPU, 126);

    /* 4. memory */
    if (sandbox_limit_memory(spec->ram_mb) < 0)
        child_fail(err_fd, STAGE_RLIMIT_AS, 126);

    /* 5. fork bombs */
    if (sandbox_limit_nproc(JOB_NPROC_LIMIT) < 0)
        child_fail(err_fd, STAGE_RLIMIT_NPROC, 126);

    /* 5B. nothing the job prints reaches the worker's terminal */
    if (sandbox_redirect_output() < 0)
        child_fail(err_fd, STAGE_REDIRECT, 126);

    execvp(argv[0], argv);
    child_fail(err_fd, STAGE_EXEC, errno == ENOENT ? 127 : 126);
}

/* ------------------------------------------------------------------ */
/* starting a job                                                      */
/* ------------------------------------------------------------------ */

/* Splits spec->args into argv (pointing into `storage`). */
static void build_argv(const job_spec_t *spec, const char *argv0, char *storage,
                       size_t storage_len, char *argv[MAX_ARGV])
{
    int argc = 0;
    snprintf(storage, storage_len, "%s", spec->args);

    argv[argc++] = (char *)argv0;
    for (char *tok = strtok(storage, " \t"); tok && argc < MAX_ARGV - 1;
         tok = strtok(NULL, " \t"))
        argv[argc++] = tok;
    argv[argc] = NULL;
}

int job_runner_start(const job_spec_t *spec_in)
{
    job_spec_t spec = *spec_in;
    job_slot_t *slot = NULL;

    /* Reserve a slot. */
    pthread_mutex_lock(&g_lock);
    if (find_slot(spec.job_id) != NULL) {
        pthread_mutex_unlock(&g_lock);
        log_line("ERROR", "Job %d is already running on this worker", spec.job_id);
        return -1;
    }
    for (int i = 0; i < MAX_RUNNING_JOBS; i++) {
        if (g_slots[i].state == SLOT_FREE) {
            slot = &g_slots[i];
            memset(slot, 0, sizeof *slot);
            slot->state = SLOT_STARTING;
            slot->spec.job_id = spec.job_id;
            break;
        }
    }
    pthread_mutex_unlock(&g_lock);
    if (slot == NULL) {
        log_line("ERROR", "Job %d rejected: worker job table is full", spec.job_id);
        return -1;
    }

    /* The child chdir()s before copying, so it needs an absolute source path. */
    if (spec.copy_binary) {
        char abs[PATH_MAX];
        if (realpath(spec.program, abs) != NULL)
            snprintf(spec.program, sizeof spec.program, "%s", abs);
    }

    /* Everything the child needs is prepared here, before fork(). */
    char dir[PATH_MAX];
    sandbox_job_dir(spec.job_id, dir, sizeof dir);
    sandbox_remove_dir(dir); /* leftovers from an earlier attempt */

    const char *binary_name = base_name(spec.program);
    char argv0[JOB_PROGRAM_MAX + 2];
    if (spec.copy_binary)
        snprintf(argv0, sizeof argv0, "./%s", binary_name);
    else
        snprintf(argv0, sizeof argv0, "%s", spec.program);

    char arg_storage[JOB_ARGS_MAX];
    char *argv[MAX_ARGV];
    build_argv(&spec, argv0, arg_storage, sizeof arg_storage, argv);

    /* Close-on-exec pipe: EOF means execvp() succeeded, data means setup failed. */
    int err_pipe[2];
    if (pipe(err_pipe) < 0) {
        log_line("ERROR", "Job %d: pipe failed: %s", spec.job_id, strerror(errno));
        goto release;
    }
    fcntl(err_pipe[0], F_SETFD, FD_CLOEXEC);
    fcntl(err_pipe[1], F_SETFD, FD_CLOEXEC);

    log_line(NULL, "Job %d ASSIGNED, forking...", spec.job_id);

    pid_t pid = fork();
    if (pid < 0) {
        log_line("ERROR", "Job %d: fork failed: %s", spec.job_id, strerror(errno));
        close(err_pipe[0]);
        close(err_pipe[1]);
        goto release;
    }
    if (pid == 0) {
        close(err_pipe[0]);
        run_child(&spec, dir, binary_name, argv, err_pipe[1]);
    }

    setpgid(pid, pid); /* also set from the parent to avoid a race */
    close(err_pipe[1]);

    int msg[2] = { STAGE_NONE, 0 };
    ssize_t n;
    do {
        n = read(err_pipe[0], msg, sizeof msg);
    } while (n < 0 && errno == EINTR);
    close(err_pipe[0]);

    pthread_mutex_lock(&g_lock);
    slot->spec = spec;
    slot->pid = pid;
    snprintf(slot->dir, sizeof slot->dir, "%s", dir);
    slot->start_ms = now_ms();
    slot->last_output_ms = slot->start_ms;
    slot->out_fd = -1;
    slot->tel.job_id = spec.job_id;
    slot->tel.pid = pid;
    slot->tel.ram_limit_mb = spec.ram_mb;
    if (n == (ssize_t)sizeof msg) {
        slot->setup_stage = msg[0];
        slot->setup_errno = msg[1];
    }
    slot->state = SLOT_RUNNING;
    pthread_mutex_unlock(&g_lock);

    if (n == (ssize_t)sizeof msg && msg[0] != STAGE_EXEC)
        log_line("ERROR", "Job %d setup failed while %s: %s", spec.job_id,
                 setup_stage_name((setup_stage_t)msg[0]), strerror(msg[1]));
    else if (n != (ssize_t)sizeof msg)
        log_line(NULL, "Job %d RUNNING (pid %d, dir %s, limits: %ds, %dMB)",
                 spec.job_id, (int)pid, dir, spec.time_sec, spec.ram_mb);
    return 0;

release:
    pthread_mutex_lock(&g_lock);
    slot->state = SLOT_FREE;
    pthread_mutex_unlock(&g_lock);
    return -1;
}

/* ------------------------------------------------------------------ */
/* monitor thread                                                      */
/* ------------------------------------------------------------------ */

/* Call with g_lock held. Updates live telemetry, enforces limits. */
static void check_running_job(job_slot_t *s, uint64_t now)
{
    proc_usage_t u;
    if (telemetry_sample(s->pid, &u) == 0) {
        s->tel.rss_kb = u.rss_kb;
        s->tel.page_faults = u.page_faults;
        s->tel.cpu_ms = u.cpu_ms;
        if (u.rss_kb > s->tel.peak_rss_kb)
            s->tel.peak_rss_kb = u.rss_kb;
    }

    /* RLIMIT_CPU does not see sleeping jobs: enforce -time on wall-clock. */
    if (s->spec.time_sec > 0 && now - s->start_ms >= (uint64_t)s->spec.time_sec * 1000)
        kill_slot(s, KILL_TIMEOUT);

    /* macOS ignores RLIMIT_AS, so watch resident memory (harmless on Linux). */
    if (s->spec.ram_mb > 0 && s->tel.rss_kb > (uint64_t)s->spec.ram_mb * 1024)
        kill_slot(s, KILL_MEMORY);
}

/*
 * Forwards new bytes of output.log. Only the monitor thread touches
 * out_fd/out_offset, so no lock is needed. limit == 0 means "everything".
 */
static void pump_output(job_slot_t *s, size_t limit)
{
    char buf[4096];
    size_t sent = 0;

    if (s->out_fd < 0) {
        char path[PATH_MAX + 32];
        snprintf(path, sizeof path, "%s/%s", s->dir, JOB_OUTPUT_FILE);
        s->out_fd = open(path, O_RDONLY | O_CLOEXEC);
        if (s->out_fd < 0)
            return; /* not created yet (or setup failed before redirect) */
    }

    while (limit == 0 || sent < limit) {
        ssize_t n = pread(s->out_fd, buf, sizeof buf, s->out_offset);
        if (n <= 0)
            break;
        s->out_offset += n;
        sent += (size_t)n;
        if (g_cb.on_output)
            g_cb.on_output(s->spec.job_id, buf, (size_t)n, g_cb.ctx);
    }
}

/* The child has been reaped: send the rest of the output, then the result. */
static void finish_job(job_slot_t *s)
{
    pump_output(s, 0);
    if (s->out_fd >= 0) {
        close(s->out_fd);
        s->out_fd = -1;
    }

    job_result_t res;
    memset(&res, 0, sizeof res);
    res.job_id = s->spec.job_id;
    res.kill_reason = s->kill_reason;
    res.wall_ms = now_ms() - s->start_ms;
    res.exited = WIFEXITED(s->wait_status);
    res.exit_code = res.exited ? WEXITSTATUS(s->wait_status) : -1;
    res.term_signal = WIFSIGNALED(s->wait_status) ? WTERMSIG(s->wait_status) : 0;

    /* Final usage: rusage from wait4(), but keep the sampled peak if higher. */
    proc_usage_t final;
    telemetry_from_rusage(&s->rusage, &final);
    res.peak_rss_kb = final.rss_kb > s->tel.peak_rss_kb ? final.rss_kb : s->tel.peak_rss_kb;
    res.cpu_ms = final.cpu_ms ? final.cpu_ms : s->tel.cpu_ms;
    res.page_faults = final.page_faults ? final.page_faults : s->tel.page_faults;

    exit_info_t info = {
        .wait_status = s->wait_status,
        .kill_reason = s->kill_reason,
        .setup_stage = s->setup_stage,
        .setup_errno = s->setup_errno,
        .time_limit_sec = s->spec.time_sec,
        .ram_limit_mb = s->spec.ram_mb,
        .rss_at_kill_kb = s->rss_at_kill_kb,
        .cpu_ms = res.cpu_ms,
    };
    res.state = diagnose_exit(&info, res.diagnosis, sizeof res.diagnosis);

    switch (res.state) {
    case JOB_COMPLETED:
        log_line(NULL, "Job %d RUNNING -> COMPLETED (peak RAM %lluKB, CPU %.2fs, wall %.2fs)",
                 res.job_id, (unsigned long long)res.peak_rss_kb, res.cpu_ms / 1000.0,
                 res.wall_ms / 1000.0);
        break;
    case JOB_CANCELLED:
        log_line(NULL, "Job %d RUNNING -> CANCELLED (%s)", res.job_id, res.diagnosis);
        break;
    case JOB_QUEUED:
        log_line(NULL, "Job %d stopped: %s", res.job_id, res.diagnosis);
        break;
    default:
        log_line("ERROR", "Job %d Failed. Diagnosis: %s.", res.job_id, res.diagnosis);
        break;
    }

    if (g_cb.on_finished)
        g_cb.on_finished(&res, g_cb.ctx);

    /* All output and the final report are out: clean up the job directory. */
    if (sandbox_remove_dir(s->dir) < 0)
        log_line("ERROR", "Job %d: could not remove %s: %s", res.job_id, s->dir, strerror(errno));

    pthread_mutex_lock(&g_lock);
    s->state = SLOT_FREE;
    pthread_mutex_unlock(&g_lock);
}

static void *monitor_main(void *arg)
{
    (void)arg;

    while (g_monitor_running) {
        job_slot_t *active[MAX_RUNNING_JOBS];
        job_slot_t *finished[MAX_RUNNING_JOBS];
        int n_active = 0, n_finished = 0;
        uint64_t now = now_ms();

        pthread_mutex_lock(&g_lock);
        for (int i = 0; i < MAX_RUNNING_JOBS; i++) {
            job_slot_t *s = &g_slots[i];
            if (s->state != SLOT_RUNNING)
                continue;

            int status;
            struct rusage ru;
            pid_t r = wait4(s->pid, &status, WNOHANG, &ru);
            if (r == s->pid || (r < 0 && errno == ECHILD)) {
                if (r < 0) { /* someone else reaped it; nothing to report */
                    status = 0;
                    memset(&ru, 0, sizeof ru);
                }
                s->wait_status = status;
                s->rusage = ru;
                s->state = SLOT_FINISHING;
                finished[n_finished++] = s;
                continue;
            }

            check_running_job(s, now);
            active[n_active++] = s;
        }
        pthread_mutex_unlock(&g_lock);

        /* Outside the lock: file I/O and callbacks. Only we free slots. */
        for (int i = 0; i < n_active; i++) {
            if (now - active[i]->last_output_ms >= OUTPUT_POLL_MS) {
                pump_output(active[i], OUTPUT_PUMP_LIMIT);
                active[i]->last_output_ms = now;
            }
        }
        for (int i = 0; i < n_finished; i++)
            finish_job(finished[i]);

        sleep_ms(MONITOR_TICK_MS);
    }
    return NULL;
}

/* ------------------------------------------------------------------ */
/* public API                                                          */
/* ------------------------------------------------------------------ */

int job_runner_init(const job_callbacks_t *callbacks)
{
    if (callbacks)
        g_cb = *callbacks;

    int rc = sandbox_init();
    if (rc < 0) {
        log_line("ERROR", "Running as root but user '%s' does not exist; refusing to run jobs",
                 SANDBOX_USER);
        return -1;
    }
    if (rc == 0)
        log_line(NULL, "WARNING: not running as root. Jobs will run WITHOUT privilege "
                       "dropping (chown and setuid to '%s' are skipped). Use sudo.",
                 SANDBOX_USER);
    else
        log_line(NULL, "Jobs will run as user '%s'.", SANDBOX_USER);

    g_monitor_running = 1;
    if (pthread_create(&g_monitor, NULL, monitor_main, NULL) != 0) {
        g_monitor_running = 0;
        log_line("ERROR", "Could not start job monitor thread");
        return -1;
    }
    return 0;
}

int job_runner_kill(int job_id, kill_reason_t reason)
{
    int rc = -1;
    pthread_mutex_lock(&g_lock);
    job_slot_t *s = find_slot(job_id);
    if (s != NULL && s->state == SLOT_RUNNING) {
        kill_slot(s, reason);
        rc = 0;
    }
    pthread_mutex_unlock(&g_lock);
    return rc;
}

void job_runner_kill_all(kill_reason_t reason)
{
    pthread_mutex_lock(&g_lock);
    for (int i = 0; i < MAX_RUNNING_JOBS; i++) {
        if (g_slots[i].state == SLOT_RUNNING)
            kill_slot(&g_slots[i], reason);
    }
    pthread_mutex_unlock(&g_lock);
}

int job_runner_get_telemetry(int job_id, job_telemetry_t *out)
{
    int rc = -1;
    pthread_mutex_lock(&g_lock);
    job_slot_t *s = find_slot(job_id);
    if (s != NULL && s->state == SLOT_RUNNING) {
        *out = s->tel;
        rc = 0;
    }
    pthread_mutex_unlock(&g_lock);
    return rc;
}

int job_runner_snapshot(job_telemetry_t *out, int max)
{
    int n = 0;
    pthread_mutex_lock(&g_lock);
    for (int i = 0; i < MAX_RUNNING_JOBS && n < max; i++) {
        if (g_slots[i].state == SLOT_RUNNING)
            out[n++] = g_slots[i].tel;
    }
    pthread_mutex_unlock(&g_lock);
    return n;
}

int job_runner_active_count(void)
{
    int n = 0;
    pthread_mutex_lock(&g_lock);
    for (int i = 0; i < MAX_RUNNING_JOBS; i++) {
        if (g_slots[i].state != SLOT_FREE)
            n++;
    }
    pthread_mutex_unlock(&g_lock);
    return n;
}

void job_runner_shutdown(void)
{
    if (!g_monitor_running)
        return;

    job_runner_kill_all(KILL_SHUTDOWN);
    for (int waited = 0; job_runner_active_count() > 0 && waited < 5000; waited += 50)
        sleep_ms(50);

    g_monitor_running = 0;
    pthread_join(g_monitor, NULL);
}
