#define _POSIX_C_SOURCE 200809L
#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>
#include <sys/sysinfo.h>

constexpr int DISCOVERY_PORT_DEFAULT = 9999;
constexpr int MAX_CLIENTS = 64;
constexpr int MAX_JOBS = 64;
constexpr int MAX_WORKERS = 64;
constexpr uint64_t PRIORITY_AGE_INTERVAL_MS = 10000;

enum scheduler_algorithm { FIFO, PRIORITY };

struct scheduler_args {
  in_port_t port;
  enum scheduler_algorithm alg;
  in_port_t discovery_port;
};

struct worker_slot {
  int socket;
  struct WorkerInfo info;
};

struct sched_state {
  int discovery_socket;
  in_port_t discovery_port;
  in_port_t port;
  int sched_socket;
  enum scheduler_algorithm alg;
  uint64_t last_priority_age_ms;

  int client_sockets[MAX_CLIENTS];
  char *client_usernames[MAX_CLIENTS];
  int client_count;
  struct Job jobs[MAX_JOBS];
  int job_worker_ids[MAX_JOBS]; // worker each job ran on, 0 if never sent
  int job_count;
  int next_job_id;

  // workers are never removed, only marked WORKER_DEAD
  struct worker_slot workers[MAX_WORKERS];
  int worker_count;
};

static uint64_t monotonic_ms(void) {
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000;
}

struct scheduler_args parse_cli(int argc, char **argv) {
  if (!(argc == 3 || argc == 5)) {
    die("[SCHEDULER] bad cli syntax expected `./scheduler <port> "
        "<scheduling_algorithm> [-discovery-port <port>`");
  }

  int port = strtol(argv[1], NULL, 10);
  if (port == 0) {
    die("[SCHEDULER] bad cli argument for port");
  }

  enum scheduler_algorithm alg;

  char *cli_alg = argv[2];
  if (strcmp(cli_alg, "PRIORITY") == 0) {
    alg = PRIORITY;
  } else if (strcmp(cli_alg, "FIFO") == 0) {
    alg = FIFO;
  } else {
    die("[SCHEDULER] bad cli argument for scheduling_algorithm");
  }

  int dport = DISCOVERY_PORT_DEFAULT;

  if (argc == 5) {
    if (strcmp(argv[3], "-discovery-port") != 0) {
      die("[SCHEDULER] bad cli syntax. expected `-discovery-port <port>`");
    }
    dport = strtol(argv[4], NULL, 10);
    if (dport == 0) {
      die("[SCHEDULER] bad cli argument for discovery-port");
    }
  }

  struct scheduler_args retval = {htons(port), alg, htons(dport)};

  return retval;
}

void print_startup_header(struct scheduler_args args) {
  char *alg_name = args.alg == FIFO ? "FIFO" : "PRIORITY";

  printf("[SCHEDULER] Started on port %d. Algorithm %s\n", args.port, alg_name);
  printf("[SCHEDULER] Discovery responder listening on UDP port %d.\n",
         args.discovery_port);
  printf("[SCHEDULER] Listening for incoming connections...");
}

void init_discovery_socket(struct sched_state *st) {
  st->discovery_socket = socket(PF_INET, SOCK_DGRAM, 0);
  if (st->discovery_socket == -1) {
    die("[SCHEDULER] failed to create discovery socket");
  }
  // allow rebinding the port right after a restart
  int on = 1;
  if (setsockopt(st->discovery_socket, SOL_SOCKET, SO_REUSEADDR, &on,
                 sizeof on) != 0) {
    die("[SCHEDULER] failed to set SO_REUSEADDR on discovery socket");
  }
  struct sockaddr_in sa = {0};
  sa.sin_family = AF_INET;
  sa.sin_port = st->discovery_port;
  sa.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(st->discovery_socket, (struct sockaddr *)&sa, sizeof sa) != 0) {
    die("[SCHEDULER] failed to bind discovery socket");
  }
  // bind(st->discovery_socket, const struct sockaddr *, socklen_t)
}

void handle_discovery_messages(struct sched_state *st) {
  uint8_t *buf = malloc(1024);
  struct sockaddr_in addr = {};
  socklen_t address_len = sizeof addr;
  printf("listening for messages\n");
  auto message_len = recvfrom(st->discovery_socket, buf, 1024, 0,
                              (struct sockaddr *)&addr, &address_len);

  printf("address_len %d\n", address_len);
  if (message_len == -1) {
    perror(NULL);
    free(buf);
    return;
  }

  auto message_type = buf[0];
  uint8_t id = buf[1];
  if (message_type != DISCOVERY_REQUEST) {
    die("bad message type");
  }

  printf("received discovery message from %s %d\n", inet_ntoa(addr.sin_addr),
         ntohs(addr.sin_port));

  buf[0] = DISCOVERY_RESPONSE;
  buf[1] = id;
  memcpy(buf + 2, &(st->port), sizeof st->port);

  sendto(st->discovery_socket, buf, 1024, 0, (struct sockaddr *)&addr,
         sizeof addr);
  free(buf);
}

bool init_scheduler_socket(struct sched_state *st) {
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == -1) {
    perror(NULL);
    return false;
  }
  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = st->port;
  // int ret = connect(sock, (struct sockaddr *)&addr, sizeof addr);
  int ret = bind(sock, (struct sockaddr *)&addr, sizeof addr);
  if (ret == -1) {
    perror(NULL);
    return false;
  }
  ret = listen(sock, 1024);
  if (ret == -1) {
    perror(NULL);
    return false;
  }
  st->sched_socket = sock;
  printf("connected scheduler tcp listener\n");
  return true;
}

/* ---------------- client messages ---------------- */

static int find_client_index(struct sched_state *st, int client_socket) {
  for (int i = 0; i < st->client_count; i++) {
    if (st->client_sockets[i] == client_socket) {
      return i;
    }
  }
  return -1;
}

static char *copy_string(const char *value) {
  size_t size = strlen(value) + 1;
  char *copy = malloc(size);
  memcpy(copy, value, size);
  return copy;
}

static void handle_login_request(struct sched_state *st, int client_socket,
                                 const struct Message *m) {
  size_t off = 0;
  char *username = get_str(m->data, &off);
  int client_index = find_client_index(st, client_socket);
  uint8_t response = client_index != -1;
  if (client_index != -1) {
    free(st->client_usernames[client_index]);
    st->client_usernames[client_index] = username;
  } else {
    free(username);
  }

  send_message(client_socket, LOGIN_RESPONSE, &response, sizeof response);
}

static void handle_nodes_request(struct sched_state *st, int client_socket) {
  size_t response_cap =
      1 + st->worker_count * (7 * sizeof(uint32_t) + sizeof(uint8_t)) +
      (size_t)st->worker_count * st->job_count * sizeof(uint32_t);
  uint8_t *response = malloc(response_cap);
  size_t off = 0;
  put_u8(response, &off, st->worker_count);

  for (int i = 0; i < st->worker_count; i++) {
    const struct WorkerInfo *w = &st->workers[i].info;
    put_u32(response, &off, w->worker_id);
    put_u32(response, &off, w->worker_status);
    put_u32(response, &off, w->free_cores);
    put_u32(response, &off, w->total_cores);
    put_u32(response, &off, w->free_ram);
    put_u32(response, &off, w->total_ram);
    put_u32(response, &off, w->free_gpu);

    int running_jobs = 0;
    for (int j = 0; j < st->job_count; j++) {
      if (st->jobs[j].state == RUNNING &&
          st->job_worker_ids[j] == w->worker_id) {
        running_jobs++;
      }
    }
    put_u8(response, &off, running_jobs);
    for (int j = 0; j < st->job_count; j++) {
      if (st->jobs[j].state == RUNNING &&
          st->job_worker_ids[j] == w->worker_id) {
        put_u32(response, &off, st->jobs[j].job_id);
      }
    }
  }

  send_message(client_socket, NODES_RESPONSE, response, off);
  free(response);
}

static bool load_executable(const char *path, uint8_t **data, uint32_t *len) {
  *data = NULL;
  *len = 0;

  int fd = open(path, O_RDONLY);
  if (fd == -1) {
    return false;
  }

  struct stat info;
  if (fstat(fd, &info) == -1 || !S_ISREG(info.st_mode) || info.st_size < 0 ||
      (uint64_t)info.st_size > UINT32_MAX) {
    close(fd);
    return false;
  }

  size_t size = (size_t)info.st_size;
  uint8_t *contents = malloc(size == 0 ? 1 : size);
  size_t off = 0;
  while (off < size) {
    size_t chunk = size - off;
    if (chunk > 1024 * 1024) {
      chunk = 1024 * 1024;
    }
    ssize_t n = read(fd, contents + off, chunk);
    if (n > 0) {
      off += (size_t)n;
      continue;
    }
    if (n == -1 && errno == EINTR) {
      continue;
    }
    free(contents);
    close(fd);
    return false;
  }
  close(fd);

  *data = contents;
  *len = (uint32_t)size;
  return true;
}

static void handle_submit_job(struct sched_state *st, int client_socket,
                              const struct Message *m) {
  const uint8_t *data = m->data;
  size_t off = 0;
  char *file_path = get_str(data, &off);
  int priority = get_u32(data, &off);
  if (priority < 1) {
    priority = 1;
  }
  int cores = get_u32(data, &off);
  int ram = get_u32(data, &off);
  int max_time = get_u32(data, &off);
  int gpu = get_u32(data, &off);
  uint8_t argc = get_u8(data, &off);
  for (int i = 0; i < argc; i++) {
    char *arg = get_str(data, &off);
    free(arg);
  }

  int owner_index = find_client_index(st, client_socket);
  const char *owner_username =
      owner_index == -1 ? NULL : st->client_usernames[owner_index];
  int job_id = 0;
  uint8_t *executable_data = NULL;
  uint32_t executable_size = 0;
  bool loaded = st->job_count < MAX_JOBS &&
                load_executable(file_path, &executable_data, &executable_size);
  uint64_t start_payload_size = 9 * sizeof(uint32_t) + strlen(file_path) +
                                executable_size;
  if (loaded && start_payload_size < UINT32_MAX) {
    job_id = st->next_job_id++;
    st->jobs[st->job_count++] = (struct Job){
        .state = QUEUED,
        .job_id = job_id,
        .priority = priority,
        .cores = cores,
        .ram = ram,
        .max_time = max_time,
        .gpu = gpu,
        .executable_path = file_path,
        .executable_size = executable_size,
        .executable_data = executable_data,
        .owner_username =
            owner_username ? copy_string(owner_username) : NULL,
        .enqueue_time_ms = monotonic_ms(),
    };
  } else {
    free(file_path);
    free(executable_data);
  }

  uint8_t response[4];
  off = 0;
  put_u32(response, &off, job_id);
  send_message(client_socket, SUBMIT_JOB_RESPONSE, response, off);
}

static struct Job *find_job(struct sched_state *st, int job_id) {
  for (int i = 0; i < st->job_count; i++) {
    if (st->jobs[i].job_id == job_id) {
      return &st->jobs[i];
    }
  }
  return NULL;
}

/* ---------------- worker messages ---------------- */

static struct worker_slot *find_worker(struct sched_state *st, int worker_id) {
  for (int i = 0; i < st->worker_count; i++) {
    if (st->workers[i].info.worker_id == worker_id) {
      return &st->workers[i];
    }
  }
  return NULL;
}

static struct worker_slot *find_worker_by_socket(struct sched_state *st,
                                                 int sock) {
  for (int i = 0; i < st->worker_count; i++) {
    if (st->workers[i].socket == sock &&
        st->workers[i].info.worker_status != WORKER_DEAD) {
      return &st->workers[i];
    }
  }
  return NULL;
}

static bool worker_fits(const struct WorkerInfo *w, const struct Job *job) {
  return w->worker_status == WORKER_ALIVE && w->free_cores >= job->cores &&
         w->free_ram >= job->ram && w->free_gpu >= job->gpu;
}

static bool job_has_fit(struct sched_state *st, const struct Job *job) {
  for (int i = 0; i < st->worker_count; i++) {
    if (worker_fits(&st->workers[i].info, job)) {
      return true;
    }
  }
  return false;
}

static struct Job *fifo_next_job(struct sched_state *st) {
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state == QUEUED) {
      return job_has_fit(st, job) ? job : NULL;
    }
  }
  return NULL;
}

static struct Job *priority_next_job(struct sched_state *st) {
  struct Job *best = NULL;
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != QUEUED || !job_has_fit(st, job)) {
      continue;
    }
    if (!best || job->priority < best->priority ||
        (job->priority == best->priority &&
         (job->enqueue_time_ms < best->enqueue_time_ms ||
          (job->enqueue_time_ms == best->enqueue_time_ms &&
           job->job_id < best->job_id)))) {
      best = job;
    }
  }
  return best;
}

static void age_queued_jobs(struct sched_state *st) {
  uint64_t now = monotonic_ms();
  uint64_t elapsed = now - st->last_priority_age_ms;
  if (elapsed < PRIORITY_AGE_INTERVAL_MS) {
    return;
  }

  uint64_t steps = elapsed / PRIORITY_AGE_INTERVAL_MS;
  for (int i = 0; i < st->job_count; i++) {
    struct Job *job = &st->jobs[i];
    if (job->state != QUEUED || job->priority <= 1) {
      continue;
    }
    if (steps >= (uint64_t)(job->priority - 1)) {
      job->priority = 1;
    } else {
      job->priority -= (int)steps;
    }
  }
  st->last_priority_age_ms += steps * PRIORITY_AGE_INTERVAL_MS;
}

static struct timeval priority_age_timeout(struct sched_state *st) {
  uint64_t elapsed = monotonic_ms() - st->last_priority_age_ms;
  uint64_t remaining = elapsed >= PRIORITY_AGE_INTERVAL_MS
                           ? 0
                           : PRIORITY_AGE_INTERVAL_MS - elapsed;
  return (struct timeval){
      .tv_sec = remaining / 1000,
      .tv_usec = (remaining % 1000) * 1000,
  };
}

static struct Job *next_scheduled_job(struct sched_state *st) {
  age_queued_jobs(st);
  return st->alg == PRIORITY ? priority_next_job(st) : fifo_next_job(st);
}

// payload: state, job_id, priority, cores, ram, max_time, gpu, executable_path,
// executable_size, executable_data
static bool send_start_job(int worker_socket, const struct Job *job) {
  size_t size = 9 * sizeof(uint32_t) + strlen(job->executable_path) +
                job->executable_size;
  uint8_t *buf = malloc(size);
  size_t off = 0;
  put_u32(buf, &off, job->state);
  put_u32(buf, &off, job->job_id);
  put_u32(buf, &off, job->priority);
  put_u32(buf, &off, job->cores);
  put_u32(buf, &off, job->ram);
  put_u32(buf, &off, job->max_time);
  put_u32(buf, &off, job->gpu);
  put_str(buf, &off, job->executable_path);
  put_bytes(buf, &off, job->executable_data, job->executable_size);
  bool sent = send_message(worker_socket, WORKER_START_JOB, buf, off);
  free(buf);
  return sent;
}

static bool push_job_to_worker(struct sched_state *st, struct Job *job) {
  for (int i = 0; i < st->worker_count; i++) {
    struct worker_slot *w = &st->workers[i];
    if (!worker_fits(&w->info, job) || !send_start_job(w->socket, job)) {
      continue;
    }
    job->state = RUNNING;
    st->job_worker_ids[job - st->jobs] = w->info.worker_id;
    w->info.free_cores -= job->cores;
    w->info.free_ram -= job->ram;
    w->info.free_gpu -= job->gpu;
    printf("sent job %d to worker %d\n", job->job_id, w->info.worker_id);
    return true;
  }
  return false;
}

// give a job's cores/ram/gpu back to the worker it ran on
static void release_job(struct sched_state *st, struct Job *job) {
  struct worker_slot *w = find_worker(st, st->job_worker_ids[job - st->jobs]);
  if (w) {
    w->info.free_cores += job->cores;
    w->info.free_ram += job->ram;
    w->info.free_gpu += job->gpu;
  }
}

// payload: cores, ram, gpu
static void handle_worker_register(struct sched_state *st, int sock,
                                   const struct Message *m) {
  size_t off = 0;
  int cores = get_u32(m->data, &off);
  int ram = get_u32(m->data, &off);
  int gpu = get_u32(m->data, &off);

  int worker_id = 0;
  if (st->worker_count < MAX_WORKERS) {
    worker_id = st->worker_count + 1;
    st->workers[st->worker_count++] = (struct worker_slot){
        .socket = sock,
        .info = {.worker_id = worker_id,
                 .worker_status = WORKER_ALIVE,
                 .free_cores = cores,
                 .total_cores = cores,
                 .free_ram = ram,
                 .total_ram = ram,
                 .free_gpu = gpu},
    };
    printf("worker %d registered (cores %d, ram %d, gpu %d)\n", worker_id,
           cores, ram, gpu);
  }

  uint8_t response[4];
  off = 0;
  put_u32(response, &off, worker_id);
  send_message(sock, WORKER_REGISTER_RESPONSE, response, off);
}

static void forward_job_event(struct sched_state *st, const struct Job *job,
                              const struct Message *m) {
  if (job->owner_username == NULL) {
    return;
  }
  for (int i = 0; i < st->client_count; i++) {
    const char *username = st->client_usernames[i];
    if (username && strcmp(username, job->owner_username) == 0) {
      send_message(st->client_sockets[i], JOB_EVENT, m->data, m->data_len);
    }
  }
}

// payload: job_id, state, ram, page_fault_count, cpu_time, failure_reason, logs
static void handle_worker_job_event(struct sched_state *st,
                                    const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  enum JobState state = get_u32(m->data, &off);
  (void)get_u32(m->data, &off); // ram
  (void)get_u32(m->data, &off); // page faults
  (void)get_u32(m->data, &off); // cpu time
  char *failure_reason = get_str(m->data, &off);
  char *logs = get_str(m->data, &off);

  printf("job %d is now %d %s\n", job_id, state, failure_reason);
  struct Job *job = find_job(st, job_id);
  if (job && job->state == RUNNING) {
    job->state = state;
    if (state != RUNNING) {
      release_job(st, job);
    }
    forward_job_event(st, job, m);
  }
  free(failure_reason);
  free(logs);
}

// worker connection dropped: its running jobs are lost
static void handle_worker_disconnect(struct sched_state *st,
                                     struct worker_slot *w) {
  printf("worker %d disconnected\n", w->info.worker_id);
  w->info.worker_status = WORKER_DEAD;
  for (int j = 0; j < st->job_count; j++) {
    if (st->job_worker_ids[j] == w->info.worker_id &&
        st->jobs[j].state == RUNNING) {
      st->jobs[j].state = LOST;
    }
  }
}

static void handle_status_request(struct sched_state *st, int client_socket,
                                  const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  enum JobState state = job ? job->state : FAILED;
  const char *failure_reason = job ? "" : "job not found";

  uint8_t response[64];
  off = 0;
  put_u32(response, &off, state);
  put_u32(response, &off, job ? st->job_worker_ids[job - st->jobs] : 0);
  put_u32(response, &off, job_id);
  put_u32(response, &off, state);
  put_u32(response, &off, 0);
  put_u32(response, &off, 0);
  put_u32(response, &off, 0);
  put_str(response, &off, failure_reason);
  put_str(response, &off, "");
  send_message(client_socket, STATUS_RESPONSE, response, off);
}

static void handle_logs_request(int client_socket, const struct Message *m) {
  size_t off = 0;
  (void)get_u32(m->data, &off);

  uint8_t response[5];
  off = 0;
  put_u8(response, &off, 0);
  put_str(response, &off, "");
  send_message(client_socket, LOGS_RESPONSE, response, off);
}

static void handle_log_subscribe_request(int client_socket,
                                         const struct Message *m) {
  size_t off = 0;
  (void)get_u32(m->data, &off);

  uint8_t response = 0;
  send_message(client_socket, LOG_SUBSCRIBE_RESPONSE, &response,
               sizeof response);
}

static void handle_cancel_job(struct sched_state *st, int client_socket,
                              const struct Message *m) {
  size_t off = 0;
  int job_id = get_u32(m->data, &off);
  struct Job *job = find_job(st, job_id);
  bool cancelled = job && job->state == QUEUED;
  if (cancelled) {
    job->state = CANCELLED;
  }

  uint8_t response = cancelled;
  send_message(client_socket, CANCEL_JOB_RESPONSE, &response, sizeof response);
}

static void handle_client_message(struct sched_state *st, int client_socket,
                                  struct Message *m) {
  switch (m->type) {
  case LOGIN_REQUEST:
    handle_login_request(st, client_socket, m);
    break;
  case NODES_REQUEST:
    handle_nodes_request(st, client_socket);
    break;
  case SUBMIT_JOB:
    handle_submit_job(st, client_socket, m);
    break;
  case STATUS_REQUEST:
    handle_status_request(st, client_socket, m);
    break;
  case LOGS_REQUEST:
    handle_logs_request(client_socket, m);
    break;
  case LOG_SUBSCRIBE_REQUEST:
    handle_log_subscribe_request(client_socket, m);
    break;
  case CANCEL_JOB:
    handle_cancel_job(st, client_socket, m);
    break;
  case CLIENT_HEARTBEAT:
    send_message(client_socket, CLIENT_HEARTBEAT, NULL, 0);
    break;
  // workers share the listening socket; they identify themselves by
  // sending WORKER_REGISTER first
  case WORKER_REGISTER:
    handle_worker_register(st, client_socket, m);
    break;
  case WORKER_JOB_EVENT:
    handle_worker_job_event(st, m);
    break;
  default:
    printf("unexpected message type %d from client\n", m->type);
    break;
  }
  free_message(m);
}

/* ---------------- event loop ---------------- */

static void accept_client(struct sched_state *st) {
  int client_socket = accept(st->sched_socket, NULL, NULL);
  if (client_socket == -1) {
    perror("accept");
    return;
  }
  int client_index = st->client_count++;
  st->client_sockets[client_index] = client_socket;
  st->client_usernames[client_index] = NULL;
}

static void run_event_loop(struct sched_state *st) {
  while (true) {
    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(st->discovery_socket, &fds);
    int max_fd = st->discovery_socket;

    if (st->client_count < MAX_CLIENTS) {
      FD_SET(st->sched_socket, &fds);
    }
    if (st->sched_socket > max_fd) {
      max_fd = st->sched_socket;
    }

    for (int i = 0; i < st->client_count; i++) {
      int client_socket = st->client_sockets[i];
      FD_SET(client_socket, &fds);
      if (client_socket > max_fd) {
        max_fd = client_socket;
      }
    }

    struct timeval timeout = priority_age_timeout(st);
    if (select(max_fd + 1, &fds, NULL, NULL, &timeout) == -1) {
      if (errno == EINTR) {
        continue;
      }
      perror("select");
      break;
    }

    if (FD_ISSET(st->discovery_socket, &fds)) {
      handle_discovery_messages(st);
    }

    if (st->client_count < MAX_CLIENTS &&
        FD_ISSET(st->sched_socket, &fds)) {
      accept_client(st);
    }

    for (int i = 0; i < st->client_count;) {
      int client_socket = st->client_sockets[i];
      if (!FD_ISSET(client_socket, &fds)) {
        i++;
        continue;
      }

      struct Message m;
      if (!recv_message(client_socket, &m)) {
        struct worker_slot *w = find_worker_by_socket(st, client_socket);
        if (w) {
          handle_worker_disconnect(st, w);
        } else {
          printf("client disconnected\n");
        }
        close(client_socket);
        int last_client = --st->client_count;
        free(st->client_usernames[i]);
        st->client_sockets[i] = st->client_sockets[last_client];
        st->client_usernames[i] = st->client_usernames[last_client];
        st->client_usernames[last_client] = NULL;
        continue;
      }
      handle_client_message(st, client_socket, &m);
      i++;
    }

    struct Job *job;
    while ((job = next_scheduled_job(st)) != NULL) {
      if (!push_job_to_worker(st, job)) {
        break;
      }
    }
  }

  for (int i = 0; i < st->client_count; i++) {
    close(st->client_sockets[i]);
    free(st->client_usernames[i]);
  }
  close(st->discovery_socket);
  close(st->sched_socket);
}

int main(int argc, char **argv) {
  struct scheduler_args args = parse_cli(argc, argv);

  print_startup_header(args);

  struct sched_state state = {};
  state.discovery_port = args.discovery_port;
  state.port = args.port;
  state.alg = args.alg;
  state.last_priority_age_ms = monotonic_ms();
  state.next_job_id = 1;
  init_discovery_socket(&state);
  init_scheduler_socket(&state);

  run_event_loop(&state);
}
