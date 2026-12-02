#include "common.h"
#include "job_runner.h"
#include "log.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#ifdef __APPLE__
#include <sys/sysctl.h>
#else
#include <sys/sysinfo.h>
#endif
#include <sys/time.h>
#include <unistd.h>

#define DISCOVERY_ID 42
#define DISCOVERY_TIMEOUT_SEC 2
#define DISCOVERY_BUF_SIZE 1024
#define MSG_BUF_SIZE 4096

struct WorkerState {
  int worker_id;
  in_addr_t scheduler_addr;
  in_port_t scheduler_port;
  in_port_t discovery_port;
  int scheduler_socket;
  bool running;
  // resources advertised in WorkerRegister
  int cores;
  int ram; // MB
  int gpu;
};

// job_runner callbacks run on its monitor thread, so sends to the scheduler
// can happen from two threads at once
static pthread_mutex_t send_lock = PTHREAD_MUTEX_INITIALIZER;

static bool send_to_scheduler(struct WorkerState *w, enum MessageType type,
                              const uint8_t *payload, size_t len) {
  pthread_mutex_lock(&send_lock);
  bool ok = send_message(w->scheduler_socket, type, payload, len);
  pthread_mutex_unlock(&send_lock);
  return ok;
}

// job_runner's job_state_t -> the shared enum JobState
static enum JobState to_job_state(job_state_t s) {
  switch (s) {
  case JOB_WAITING:          return WAITING;
  case JOB_QUEUED:           return QUEUED;
  case JOB_RUNNING:          return RUNNING;
  case JOB_COMPLETED:        return COMPLETED;
  case JOB_FAILED:           return FAILED;
  case JOB_CANCELLED:        return CANCELLED;
  case JOB_LOST:             return LOST;
  case JOB_FAILED_PERMANENT: return FAILED_PERMANENT;
  }
  return FAILED;
}

/* ---------------- setup ---------------- */

static void parse_cli_args(int argc, char **argv, struct WorkerState *w) {
  if (argc != 1 && argc != 3) {
    die("[WORKER] usage: ./worker [-gpu <count>]");
  }
  w->gpu = 0;
  if (argc == 3) {
    char *end;
    long gpu = strtol(argv[2], &end, 10);
    if (strcmp(argv[1], "-gpu") != 0 || argv[2][0] == '\0' || *end != '\0' ||
        gpu < 0 || gpu > INT_MAX) {
      die("[WORKER] usage: ./worker [-gpu <count>]");
    }
    w->gpu = (int)gpu;
  }

  w->discovery_port = htons(9999);
  w->cores = sysconf(_SC_NPROCESSORS_ONLN);
#ifdef __APPLE__
  uint64_t total_ram = 0;
  size_t total_ram_size = sizeof total_ram;
  if (sysctlbyname("hw.memsize", &total_ram, &total_ram_size, NULL, 0) == 0) {
    w->ram = total_ram / (1024 * 1024);
  }
#else
  struct sysinfo si;
  sysinfo(&si);
  w->ram = (uint64_t)si.totalram * si.mem_unit / (1024 * 1024);
#endif
}

// broadcast a DiscoveryRequest and wait for the scheduler's DiscoveryResponse;
// retries until a valid response arrives
static bool attempt_discovery(struct WorkerState *w) {
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock == -1) {
    perror("socket");
    return false;
  }
  int on = 1;
  setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
  struct timeval timeout = {.tv_sec = DISCOVERY_TIMEOUT_SEC};
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);

  struct sockaddr_in bcast = {};
  bcast.sin_family = AF_INET;
  bcast.sin_port = w->discovery_port;
  bcast.sin_addr.s_addr = htonl(INADDR_BROADCAST);

  uint8_t buf[DISCOVERY_BUF_SIZE];
  for (;;) {
    memset(buf, 0, sizeof buf);
    buf[0] = DISCOVERY_REQUEST;
    buf[1] = DISCOVERY_ID;
    if (sendto(sock, buf, sizeof buf, 0, (struct sockaddr *)&bcast,
               sizeof bcast) == -1) {
      perror("sendto");
      close(sock);
      return false;
    }
    printf("sent discovery request, waiting for scheduler...\n");

    struct sockaddr_in sched = {};
    socklen_t sched_len = sizeof sched;
    ssize_t n = recvfrom(sock, buf, sizeof buf, 0, (struct sockaddr *)&sched,
                         &sched_len);
    if (n == -1) {
      printf("no discovery response, retrying\n");
      continue;
    }
    if (n < 2 + (ssize_t)sizeof(in_port_t) || buf[0] != DISCOVERY_RESPONSE ||
        buf[1] != DISCOVERY_ID) {
      printf("bad discovery response, retrying\n");
      continue;
    }

    in_port_t port;
    memcpy(&port, buf + 2, sizeof port); // already network byte order
    w->scheduler_addr = sched.sin_addr.s_addr;
    w->scheduler_port = port;
    printf("discovered scheduler at %s:%d\n", inet_ntoa(sched.sin_addr),
           ntohs(port));
    close(sock);
    return true;
  }
}

static bool init_sched_sock(struct WorkerState *w) {
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == -1) {
    perror("socket");
    return false;
  }

  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = w->scheduler_addr;
  addr.sin_port = w->scheduler_port;
  if (connect(sock, (struct sockaddr *)&addr, sizeof addr) == -1) {
    perror("connect");
    close(sock);
    return false;
  }

  w->scheduler_socket = sock;
  return true;
}

/* ---------------- talking to the scheduler ---------------- */

// payload: job_id, state, ram, page_fault_count, cpu_time, failure_reason, logs
static void send_job_event(struct WorkerState *w, int job_id,
                           enum JobState state, int ram, int page_faults,
                           int cpu_time, const char *failure_reason) {
  uint8_t buf[MSG_BUF_SIZE];
  size_t off = 0;
  put_u32(buf, &off, job_id);
  put_u32(buf, &off, state);
  put_u32(buf, &off, ram);
  put_u32(buf, &off, page_faults);
  put_u32(buf, &off, cpu_time);
  put_str(buf, &off, failure_reason);
  put_str(buf, &off, "");
  send_to_scheduler(w, WORKER_JOB_EVENT, buf, off);
}

// called by job_runner (monitor thread) once a job has been reaped
static void on_job_finished(const job_result_t *res, void *ctx) {
  struct WorkerState *w = ctx;
  enum JobState state = to_job_state(res->state);
  send_job_event(w, res->job_id, state, res->peak_rss_kb / 1024,
                 res->page_faults, res->cpu_ms,
                 state == COMPLETED ? "" : res->diagnosis);
}

// send WorkerRegister and wait for the scheduler to assign us an id
static bool register_with_scheduler(struct WorkerState *w) {
  uint8_t buf[12];
  size_t off = 0;
  put_u32(buf, &off, w->cores);
  put_u32(buf, &off, w->ram);
  put_u32(buf, &off, w->gpu);
  if (!send_to_scheduler(w, WORKER_REGISTER, buf, off)) {
    return false;
  }

  struct Message reply;
  if (!recv_message(w->scheduler_socket, &reply)) {
    return false;
  }
  if (reply.type != WORKER_REGISTER_RESPONSE) {
    printf("expected register response, got message type %d\n", reply.type);
    free_message(&reply);
    return false;
  }
  off = 0;
  w->worker_id = get_u32(reply.data, &off);
  free_message(&reply);
  printf("registered as worker %d (cores %d, ram %dMB, gpu %d)\n",
         w->worker_id, w->cores, w->ram, w->gpu);
  return true;
}

static bool stage_executable(const char *file_path, const uint8_t *data,
                             size_t size, char *staging_dir,
                             char *staged_path, size_t staged_path_cap) {
  if (mkdtemp(staging_dir) == NULL) {
    return false;
  }

  const char *name = strrchr(file_path, '/');
  name = name ? name + 1 : file_path;
  int path_len =
      snprintf(staged_path, staged_path_cap, "%s/%s", staging_dir, name);
  if (name[0] == '\0' || path_len < 0 || (size_t)path_len >= staged_path_cap) {
    rmdir(staging_dir);
    return false;
  }

  int fd = open(staged_path, O_WRONLY | O_CREAT | O_EXCL, 0755);
  if (fd == -1) {
    rmdir(staging_dir);
    return false;
  }

  size_t off = 0;
  while (off < size) {
    ssize_t n = write(fd, data + off, size - off);
    if (n > 0) {
      off += (size_t)n;
      continue;
    }
    if (n == -1 && errno == EINTR) {
      continue;
    }
    close(fd);
    unlink(staged_path);
    rmdir(staging_dir);
    return false;
  }

  bool ok = fchmod(fd, 0755) == 0;
  if (close(fd) == -1) {
    ok = false;
  }
  if (!ok) {
    unlink(staged_path);
    rmdir(staging_dir);
  }
  return ok;
}

// payload: state, job_id, priority, cores, ram, max_time, gpu, executable_path,
// executable_size, executable_data
static void handle_start_job(struct WorkerState *w, const struct Message *m) {
  const uint8_t *data = m->data;
  size_t off = 0;
  job_spec_t spec = {};
  (void)get_u32(data, &off); // state
  spec.job_id = get_u32(data, &off);
  spec.prio = get_u32(data, &off);
  spec.cores = get_u32(data, &off);
  spec.ram_mb = get_u32(data, &off);
  spec.time_sec = get_u32(data, &off);
  spec.gpus = get_u32(data, &off);
  char *path = get_str(data, &off);
  uint32_t executable_size;
  const uint8_t *executable_data = get_bytes(data, &off, &executable_size);
  char staging_dir[] = "/tmp/osn_job_XXXXXX";
  char staged_path[JOB_PROGRAM_MAX];
  if (off != m->data_len ||
      !stage_executable(path, executable_data, executable_size, staging_dir,
                        staged_path, sizeof staged_path)) {
    free(path);
    send_job_event(w, spec.job_id, FAILED, 0, 0, 0,
                   "worker could not stage executable");
    return;
  }
  free(path);

  snprintf(spec.program, sizeof spec.program, "%s", staged_path);
  spec.copy_binary = 1;

  printf("starting job %d: %s\n", spec.job_id, spec.program);
  int started = job_runner_start(&spec);
  unlink(staged_path);
  rmdir(staging_dir);
  if (started == 0) {
    send_job_event(w, spec.job_id, RUNNING, 0, 0, 0, "");
  } else {
    send_job_event(w, spec.job_id, FAILED, 0, 0, 0,
                   "worker could not start job");
  }
}

/* ---------------- event loop ---------------- */

static void handle_message(struct WorkerState *w, struct Message *m) {
  switch (m->type) {
  case WORKER_START_JOB:
    handle_start_job(w, m);
    break;
  default:
    printf("unhandled message type %d from scheduler\n", m->type);
    break;
  }
  free_message(m);
}

static void run_event_loop(struct WorkerState *w) {
  w->running = true;
  while (w->running) {
    struct Message m;
    if (!recv_message(w->scheduler_socket, &m)) {
      printf("scheduler disconnected\n");
      break;
    }
    handle_message(w, &m);
  }
  job_runner_shutdown();
  close(w->scheduler_socket);
}

int main(int argc, char **argv) {
  struct WorkerState worker = {.worker_id = -1, .scheduler_socket = -1};

  parse_cli_args(argc, argv, &worker);

  signal(SIGPIPE, SIG_IGN);
  log_set_component("WORKER");
  job_callbacks_t cb = {.on_finished = on_job_finished, .ctx = &worker};
  if (job_runner_init(&cb) < 0) {
    die("failed to start job runner");
  }

  if (!attempt_discovery(&worker)) {
    die("discovery failed");
  }
  if (!init_sched_sock(&worker)) {
    die("failed to connect to scheduler");
  }
  printf("connected to scheduler\n");

  if (!register_with_scheduler(&worker)) {
    die("failed to register with scheduler");
  }

  run_event_loop(&worker);
}
