#define _DEFAULT_SOURCE // getline, clock_gettime under -std=c23

#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MSG_BUF_SIZE (128 * 1024)
#define REPLY_TIMEOUT_MS 2000
#define MAX_CLIENT_JOBS 256
#define MSG_QUEUE_CAP 64
#define MAX_TOKENS 64

struct ClientArgs {
  in_addr_t scheduler_ip;
  in_port_t scheduler_port;
  char *username;
  in_port_t discovery_port;
};

struct ClientJob {
  int job_id;
  enum JobState state;
};

// a scheduler message received while a handler was waiting for a different
// reply; handled by the main loop after the handler returns
struct QueuedMsg {
  uint8_t *data;
  size_t len;
};

struct ClientState {
  char *username;
  in_addr_t scheduler_addr;
  in_port_t scheduler_port;
  in_port_t discovery_port;
  int scheduler_socket;

  bool running;
  bool logged_in;
  int subscribed_job_id; // -1 if none

  struct ClientJob jobs[MAX_CLIENT_JOBS]; // jobs submitted this session
  int n_jobs;

  struct QueuedMsg msg_queue[MSG_QUEUE_CAP]; // ring buffer
  size_t q_head;
  size_t q_len;
};

/* ---------------- encoding ---------------- */

static void put_u8(uint8_t *buf, size_t *off, uint8_t v) {
  buf[*off] = v;
  *off += 1;
}

static void put_u32(uint8_t *buf, size_t *off, uint32_t v) {
  uint32_t n = htonl(v);
  memcpy(buf + *off, &n, sizeof n);
  *off += sizeof n;
}

static void put_str(uint8_t *buf, size_t *off, const char *s) {
  uint32_t len = strlen(s);
  put_u32(buf, off, len);
  memcpy(buf + *off, s, len);
  *off += len;
}

/* ---------------- decoding ---------------- */

// cursor over a received message; ok goes false on any out-of-bounds read
struct Reader {
  const uint8_t *buf;
  size_t len;
  size_t off;
  bool ok;
};

static uint8_t get_u8(struct Reader *r) {
  if (!r->ok || r->off + 1 > r->len) {
    r->ok = false;
    return 0;
  }
  return r->buf[r->off++];
}

static uint32_t get_u32(struct Reader *r) {
  uint32_t n = 0;
  if (!r->ok || r->off + sizeof n > r->len) {
    r->ok = false;
    return 0;
  }
  memcpy(&n, r->buf + r->off, sizeof n);
  r->off += sizeof n;
  return ntohl(n);
}

// returns a malloc'd NUL-terminated copy (empty string on error)
static char *get_str(struct Reader *r) {
  uint32_t len = get_u32(r);
  if (!r->ok || r->off + len > r->len) {
    r->ok = false;
    len = 0;
  }
  char *s = malloc(len + 1);
  if (len > 0) {
    memcpy(s, r->buf + r->off, len);
    r->off += len;
  }
  s[len] = '\0';
  return s;
}

static struct JobEvent get_job_event(struct Reader *r) {
  struct JobEvent ev = {};
  ev.job_id = (int)get_u32(r);
  ev.state = (enum JobState)get_u32(r);
  ev.ram = (int)get_u32(r);
  ev.page_fault_count = (int)get_u32(r);
  ev.cpu_time = (int)get_u32(r);
  ev.failure_reason = get_str(r);
  ev.logs = get_str(r);
  return ev;
}

static void free_job_event(struct JobEvent *ev) {
  free((char *)ev->failure_reason);
  free((char *)ev->logs);
}

static const char *job_state_str(enum JobState s) {
  switch (s) {
  case QUEUED: return "QUEUED";
  case RUNNING: return "RUNNING";
  case COMPLETED: return "COMPLETED";
  case FAILED: return "FAILED";
  case CANCELLED: return "CANCELLED";
  case WAITING: return "WAITING";
  case LOST: return "LOST";
  case FAILED_PERMANENT: return "FAILED_PERMANENT";
  }
  return "UNKNOWN";
}

static const char *worker_state_str(enum WorkerState s) {
  switch (s) {
  case WORKER_ALIVE: return "ALIVE";
  case WORKER_SUSPECTED: return "SUSPECTED";
  case WORKER_DEAD: return "DEAD";
  case WORKER_DRAINING: return "DRAINING";
  }
  return "UNKNOWN";
}

static bool is_terminal(enum JobState s) {
  return s == COMPLETED || s == FAILED || s == CANCELLED ||
         s == FAILED_PERMANENT;
}

/* ---------------- client state helpers ---------------- */

static struct ClientJob *find_job(struct ClientState *st, int job_id) {
  for (int i = 0; i < st->n_jobs; i++) {
    if (st->jobs[i].job_id == job_id) {
      return &st->jobs[i];
    }
  }
  return NULL;
}

static void set_job_state(struct ClientState *st, int job_id,
                          enum JobState state) {
  struct ClientJob *job = find_job(st, job_id);
  if (job) {
    job->state = state;
  }
  if (is_terminal(state) && st->subscribed_job_id == job_id) {
    st->subscribed_job_id = -1;
  }
}

static void queue_push(struct ClientState *st, const uint8_t *buf,
                       size_t len) {
  if (st->q_len == MSG_QUEUE_CAP) {
    printf("warning: message queue full, dropping message type %d\n", buf[0]);
    return;
  }
  struct QueuedMsg *m = &st->msg_queue[(st->q_head + st->q_len) % MSG_QUEUE_CAP];
  m->data = malloc(len);
  memcpy(m->data, buf, len);
  m->len = len;
  st->q_len++;
}

static bool queue_pop(struct ClientState *st, struct QueuedMsg *out) {
  if (st->q_len == 0) {
    return false;
  }
  *out = st->msg_queue[st->q_head];
  st->q_head = (st->q_head + 1) % MSG_QUEUE_CAP;
  st->q_len--;
  return true;
}

/* ---------------- socket I/O ---------------- */

static bool send_msg(struct ClientState *st, const uint8_t *buf, size_t len) {
  ssize_t n = send(st->scheduler_socket, buf, len, 0);
  if (n != (ssize_t)len) {
    perror("send");
    printf("failed to send message to scheduler\n");
    st->running = false;
    return false;
  }
  return true;
}

// one recv == one message (buffer is large enough for any message)
static bool recv_msg(struct ClientState *st, uint8_t *buf, size_t *len) {
  ssize_t n = recv(st->scheduler_socket, buf, MSG_BUF_SIZE, 0);
  if (n <= 0) {
    if (n < 0) {
      perror("recv");
    }
    printf("scheduler disconnected\n");
    st->running = false;
    return false;
  }
  *len = (size_t)n;
  return true;
}

static long now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return ts.tv_sec * 1000L + ts.tv_nsec / 1000000L;
}

// Wait up to REPLY_TIMEOUT_MS for a message of type `expected`. Messages of
// other types are queued for the main loop. Returns false on timeout or
// disconnect.
static bool recv_reply(struct ClientState *st, enum MessageType expected,
                       uint8_t *buf, size_t *len) {
  long deadline = now_ms() + REPLY_TIMEOUT_MS;
  while (st->running) {
    long remaining = deadline - now_ms();
    if (remaining <= 0) {
      return false;
    }
    fd_set rfds;
    FD_ZERO(&rfds);
    FD_SET(st->scheduler_socket, &rfds);
    struct timeval tv = {.tv_sec = remaining / 1000,
                         .tv_usec = (remaining % 1000) * 1000};
    int ret = select(st->scheduler_socket + 1, &rfds, NULL, NULL, &tv);
    if (ret == -1) {
      if (errno == EINTR) {
        continue;
      }
      perror("select");
      return false;
    }
    if (ret == 0) {
      return false;
    }
    if (!recv_msg(st, buf, len)) {
      return false;
    }
    if (buf[0] == expected) {
      return true;
    }
    queue_push(st, buf, *len);
  }
  return false;
}

// send a request and wait for its reply; `reply`/`reply_len` receive the reply
static bool request(struct ClientState *st, const uint8_t *req, size_t req_len,
                    enum MessageType expected, uint8_t *reply,
                    size_t *reply_len) {
  if (!send_msg(st, req, req_len)) {
    return false;
  }
  return recv_reply(st, expected, reply, reply_len);
}

// helper for the many requests whose payload is a single job id
static bool job_id_request(struct ClientState *st, enum MessageType type,
                           int job_id, enum MessageType expected,
                           uint8_t *reply, size_t *reply_len) {
  uint8_t req[16];
  size_t off = 0;
  put_u8(req, &off, type);
  put_u32(req, &off, (uint32_t)job_id);
  return request(st, req, off, expected, reply, reply_len);
}

/* ---------------- commands ---------------- */

static bool cmd_login(struct ClientState *st) {
  static uint8_t req[MSG_BUF_SIZE], reply[MSG_BUF_SIZE];
  size_t off = 0, len = 0;
  put_u8(req, &off, LOGIN_REQUEST);
  put_str(req, &off, st->username);
  if (!request(st, req, off, LOGIN_RESPONSE, reply, &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  bool ok = get_u8(&r);
  if (!r.ok) {
    printf("malformed login response\n");
    return false;
  }
  st->logged_in = ok;
  if (ok) {
    printf("logged in as %s\n", st->username);
  } else {
    printf("login failed\n");
    st->running = false;
  }
  return true;
}

static void print_submit_usage(void) {
  printf("usage: submit <file> [-p prio] [-c cores] [-m ram] [-t time] "
         "[-g gpu] [-- args...]\n");
}

static bool parse_int(const char *s, int *out) {
  if (!s) {
    return false;
  }
  char *end;
  long v = strtol(s, &end, 10);
  if (*s == '\0' || *end != '\0') {
    return false;
  }
  *out = (int)v;
  return true;
}

// returns false only if the scheduler did not respond
static bool cmd_submit(struct ClientState *st, int ntok, char **tok) {
  if (ntok < 2) {
    print_submit_usage();
    return true;
  }
  const char *file = tok[1];
  int priority = 0, cores = 1, ram = 0, max_time = 0, gpu = 0;
  int i = 2;
  for (; i < ntok; i++) {
    if (strcmp(tok[i], "--") == 0) {
      i++;
      break;
    }
    int *target = NULL;
    if (strcmp(tok[i], "-p") == 0) target = &priority;
    else if (strcmp(tok[i], "-c") == 0) target = &cores;
    else if (strcmp(tok[i], "-m") == 0) target = &ram;
    else if (strcmp(tok[i], "-t") == 0) target = &max_time;
    else if (strcmp(tok[i], "-g") == 0) target = &gpu;
    if (!target || i + 1 >= ntok || !parse_int(tok[i + 1], target)) {
      print_submit_usage();
      return true;
    }
    i++;
  }
  int argc = ntok - i;
  if (argc > 255) {
    printf("too many job arguments (max 255)\n");
    return true;
  }
  if (st->n_jobs == MAX_CLIENT_JOBS) {
    printf("job limit for this session reached\n");
    return true;
  }

  static uint8_t req[MSG_BUF_SIZE], reply[MSG_BUF_SIZE];
  size_t off = 0, len = 0;
  put_u8(req, &off, SUBMIT_JOB);
  put_str(req, &off, file);
  put_u32(req, &off, (uint32_t)priority);
  put_u32(req, &off, (uint32_t)cores);
  put_u32(req, &off, (uint32_t)ram);
  put_u32(req, &off, (uint32_t)max_time);
  put_u32(req, &off, (uint32_t)gpu);
  put_u8(req, &off, (uint8_t)argc);
  for (int a = i; a < ntok; a++) {
    put_str(req, &off, tok[a]);
  }

  if (!request(st, req, off, SUBMIT_JOB_RESPONSE, reply, &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  int job_id = (int)get_u32(&r);
  if (!r.ok) {
    printf("malformed submit response\n");
    return true;
  }
  st->jobs[st->n_jobs++] = (struct ClientJob){job_id, QUEUED};
  printf("submitted job %d\n", job_id);
  return true;
}

static bool cmd_status(struct ClientState *st, int job_id) {
  static uint8_t reply[MSG_BUF_SIZE];
  size_t len = 0;
  if (!job_id_request(st, STATUS_REQUEST, job_id, STATUS_RESPONSE, reply,
                      &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  enum JobState state = (enum JobState)get_u32(&r);
  int worker_id = (int)get_u32(&r);
  struct JobEvent ev = get_job_event(&r);
  if (r.ok) {
    set_job_state(st, job_id, state);
    printf("job %d: %s on worker %d | ram %d | page faults %d | cpu time %d\n",
           job_id, job_state_str(state), worker_id, ev.ram,
           ev.page_fault_count, ev.cpu_time);
    if (ev.failure_reason[0] != '\0') {
      printf("  failure: %s\n", ev.failure_reason);
    }
  } else {
    printf("malformed status response\n");
  }
  free_job_event(&ev);
  return true;
}

static bool cmd_logs(struct ClientState *st, int job_id) {
  static uint8_t reply[MSG_BUF_SIZE];
  size_t len = 0;
  if (!job_id_request(st, LOGS_REQUEST, job_id, LOGS_RESPONSE, reply, &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  bool ok = get_u8(&r);
  char *logs = get_str(&r);
  if (!r.ok) {
    printf("malformed logs response\n");
  } else if (!ok) {
    printf("no logs for job %d\n", job_id);
  } else {
    printf("---- logs for job %d ----\n%s", job_id, logs);
    if (logs[0] != '\0' && logs[strlen(logs) - 1] != '\n') {
      printf("\n");
    }
    printf("---- end logs ----\n");
  }
  free(logs);
  return true;
}

static bool cmd_follow(struct ClientState *st, int job_id) {
  static uint8_t reply[MSG_BUF_SIZE];
  size_t len = 0;
  if (!job_id_request(st, LOG_SUBSCRIBE_REQUEST, job_id,
                      LOG_SUBSCRIBE_RESPONSE, reply, &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  bool ok = get_u8(&r);
  if (r.ok && ok) {
    st->subscribed_job_id = job_id;
    printf("following logs for job %d\n", job_id);
  } else {
    printf("could not follow job %d\n", job_id);
  }
  return true;
}

static bool cmd_cancel(struct ClientState *st, int job_id) {
  static uint8_t reply[MSG_BUF_SIZE];
  size_t len = 0;
  if (!job_id_request(st, CANCEL_JOB, job_id, CANCEL_JOB_RESPONSE, reply,
                      &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  bool ok = get_u8(&r);
  if (r.ok && ok) {
    set_job_state(st, job_id, CANCELLED);
    printf("cancelled job %d\n", job_id);
  } else {
    printf("could not cancel job %d\n", job_id);
  }
  return true;
}

static bool cmd_nodes(struct ClientState *st) {
  static uint8_t reply[MSG_BUF_SIZE];
  uint8_t req[1];
  size_t off = 0, len = 0;
  put_u8(req, &off, NODES_REQUEST);
  if (!request(st, req, off, NODES_RESPONSE, reply, &len)) {
    return false;
  }
  struct Reader r = {reply, len, 1, true};
  uint8_t n_workers = get_u8(&r);
  printf("%d worker(s)\n", n_workers);
  for (int w = 0; w < n_workers && r.ok; w++) {
    int id = (int)get_u32(&r);
    enum WorkerState ws = (enum WorkerState)get_u32(&r);
    int free_cores = (int)get_u32(&r);
    int total_cores = (int)get_u32(&r);
    int free_ram = (int)get_u32(&r);
    int total_ram = (int)get_u32(&r);
    int free_gpu = (int)get_u32(&r);
    uint8_t n_running = get_u8(&r);
    printf("  worker %d [%s] cores %d/%d ram %d/%d gpu %d jobs:", id,
           worker_state_str(ws), free_cores, total_cores, free_ram, total_ram,
           free_gpu);
    for (int j = 0; j < n_running && r.ok; j++) {
      printf(" %d", (int)get_u32(&r));
    }
    printf("\n");
  }
  if (!r.ok) {
    printf("malformed nodes response\n");
  }
  return true;
}

static void cmd_jobs(struct ClientState *st) {
  if (st->n_jobs == 0) {
    printf("no jobs submitted this session\n");
    return;
  }
  for (int i = 0; i < st->n_jobs; i++) {
    printf("  job %d: %s%s\n", st->jobs[i].job_id,
           job_state_str(st->jobs[i].state),
           st->jobs[i].job_id == st->subscribed_job_id ? " (following)" : "");
  }
}

static void print_help(void) {
  printf("commands:\n"
         "  submit <file> [-p prio] [-c cores] [-m ram] [-t time] [-g gpu] "
         "[-- args...]\n"
         "  status <job_id>\n"
         "  logs <job_id>\n"
         "  follow <job_id>     stream logs of a running job\n"
         "  cancel <job_id>\n"
         "  nodes               list workers\n"
         "  jobs                list jobs submitted this session\n"
         "  help\n"
         "  quit\n");
}

static void handle_stdin_line(struct ClientState *st, char *line) {
  char *tok[MAX_TOKENS];
  int ntok = 0;
  for (char *t = strtok(line, " \t\r\n"); t && ntok < MAX_TOKENS;
       t = strtok(NULL, " \t\r\n")) {
    tok[ntok++] = t;
  }
  if (ntok == 0) {
    return;
  }
  const char *cmd = tok[0];

  bool responded = true;
  if (strcmp(cmd, "submit") == 0) {
    responded = cmd_submit(st, ntok, tok);
  } else if (strcmp(cmd, "status") == 0 || strcmp(cmd, "logs") == 0 ||
             strcmp(cmd, "follow") == 0 || strcmp(cmd, "cancel") == 0) {
    int job_id;
    if (ntok != 2 || !parse_int(tok[1], &job_id)) {
      printf("usage: %s <job_id>\n", cmd);
      return;
    }
    if (strcmp(cmd, "status") == 0) responded = cmd_status(st, job_id);
    else if (strcmp(cmd, "logs") == 0) responded = cmd_logs(st, job_id);
    else if (strcmp(cmd, "follow") == 0) responded = cmd_follow(st, job_id);
    else responded = cmd_cancel(st, job_id);
  } else if (strcmp(cmd, "nodes") == 0) {
    responded = cmd_nodes(st);
  } else if (strcmp(cmd, "jobs") == 0) {
    cmd_jobs(st);
  } else if (strcmp(cmd, "help") == 0) {
    print_help();
  } else if (strcmp(cmd, "quit") == 0 || strcmp(cmd, "exit") == 0) {
    st->running = false;
  } else {
    printf("unknown command '%s' (try 'help')\n", cmd);
  }

  if (!responded && st->running) {
    printf("scheduler did not respond to '%s'\n", cmd);
  }
}

/* ---------------- unsolicited scheduler messages ---------------- */

static void handle_job_event(struct ClientState *st, struct Reader *r) {
  struct JobEvent ev = get_job_event(r);
  if (!r->ok) {
    printf("malformed job event\n");
    free_job_event(&ev);
    return;
  }
  printf("[job %d] %s", ev.job_id, job_state_str(ev.state));
  if (ev.failure_reason[0] != '\0') {
    printf(" (%s)", ev.failure_reason);
  }
  printf("\n");
  if (ev.logs[0] != '\0') {
    printf("%s", ev.logs);
    if (ev.logs[strlen(ev.logs) - 1] != '\n') {
      printf("\n");
    }
  }
  set_job_state(st, ev.job_id, ev.state);
  free_job_event(&ev);
}

static void dispatch_message(struct ClientState *st, const uint8_t *buf,
                             size_t len) {
  struct Reader r = {buf, len, 1, true};
  switch (buf[0]) {
  case JOB_EVENT:
    handle_job_event(st, &r);
    break;
  case CLIENT_HEARTBEAT: {
    uint8_t hb = CLIENT_HEARTBEAT;
    send_msg(st, &hb, 1);
    break;
  }
  default:
    printf("unexpected message type %d from scheduler\n", buf[0]);
    break;
  }
}

static void handle_scheduler_message(struct ClientState *st) {
  static uint8_t buf[MSG_BUF_SIZE];
  size_t len = 0;
  if (recv_msg(st, buf, &len)) {
    dispatch_message(st, buf, len);
  }
}

static void drain_queue(struct ClientState *st) {
  struct QueuedMsg m;
  while (queue_pop(st, &m)) {
    dispatch_message(st, m.data, m.len);
    free(m.data);
  }
}

/* ---------------- setup ---------------- */

bool attempt_discovery(struct ClientState *st) {
  auto sock = socket(AF_INET, SOCK_DGRAM, 0);
  int on = 1;
  setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
  uint8_t *buf = malloc(1024);
  buf[0] = DISCOVERY_REQUEST;
  buf[1] = 42;

  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_port = st->discovery_port;
  addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);
  auto ret = sendto(sock, buf, 1024, 0, (struct sockaddr *)&addr, sizeof addr);
  if (ret == -1) {
    perror(NULL);
    die("discovery failed");
  }
  printf("sent discovery packet %zd\n", ret);

  printf("waiting to receive discovery ack\n");

  struct sockaddr_in sched_address = {};
  socklen_t address_len = sizeof sched_address;
  memset(buf, 0, 1024);

  ret = recvfrom(sock, buf, 1024, 0, (struct sockaddr *)&sched_address,
                 &address_len);
  if (ret == -1) {
    perror(NULL);
    die("discovery failed");
  }

  if (buf[0] != DISCOVERY_RESPONSE || buf[1] != 42) {
    printf("bad discovery ack\n");
    return false;
  }

  in_port_t scheduler_port = 0;
  memcpy(&scheduler_port, buf + 2, sizeof scheduler_port);

  printf("received discovery ack from %s %d\n",
         inet_ntoa(sched_address.sin_addr), ntohs(sched_address.sin_port));
  printf("discovered scheduler port at %d\n", ntohs(scheduler_port));

  st->scheduler_addr = sched_address.sin_addr.s_addr;
  st->scheduler_port = scheduler_port;
  return true;
}

void parse_cli_args(int argc, char **argv, struct ClientState *st) {
  // TODO
  (void)argc;
  (void)argv;
  st->username = "test";
  st->scheduler_addr = inet_addr("10.0.0.1");
  st->scheduler_port = htons(4242);
  st->discovery_port = htons(9999);
}

bool init_sched_sock(struct ClientState *st) {
  int sock = socket(AF_INET, SOCK_STREAM, 0);
  if (sock == -1) {
    perror(NULL);
    return false;
  }

  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = st->scheduler_addr;
  addr.sin_port = st->scheduler_port;

  int ret = connect(sock, (struct sockaddr *)&addr, sizeof addr);
  if (ret == -1) {
    perror(NULL);
    return false;
  }
  st->scheduler_socket = sock;
  return true;
}

/* ---------------- event loop ---------------- */

static void run_event_loop(struct ClientState *st) {
  st->running = true;
  st->subscribed_job_id = -1;

  if (!cmd_login(st) && st->running) {
    printf("warning: scheduler did not respond to login\n");
  }
  drain_queue(st);

  char *line = NULL;
  size_t line_cap = 0;

  while (st->running) {
    printf("> ");
    fflush(stdout);

    fd_set rfds;
    FD_ZERO(&rfds);
    FD_SET(STDIN_FILENO, &rfds);
    FD_SET(st->scheduler_socket, &rfds);
    int maxfd = st->scheduler_socket > STDIN_FILENO ? st->scheduler_socket
                                                    : STDIN_FILENO;
    int ret = select(maxfd + 1, &rfds, NULL, NULL, NULL);
    if (ret == -1) {
      if (errno == EINTR) {
        continue;
      }
      perror("select");
      break;
    }

    if (FD_ISSET(STDIN_FILENO, &rfds)) {
      if (getline(&line, &line_cap, stdin) == -1) {
        printf("\n");
        st->running = false;
        break;
      }
      handle_stdin_line(st, line);
      drain_queue(st);
      // the handler may have consumed the socket's pending data; let the
      // next select() re-check it
      continue;
    }

    if (FD_ISSET(st->scheduler_socket, &rfds)) {
      printf("\n");
      handle_scheduler_message(st);
    }
  }

  free(line);
  drain_queue(st); // free anything left
  close(st->scheduler_socket);
}

int main(int argc, char **argv) {
  struct ClientState state = {};

  parse_cli_args(argc, argv, &state);

  auto ret = attempt_discovery(&state);
  if (!ret) {
    die("discovery failed");
  }

  if (!init_sched_sock(&state)) {
    die("failed to connect to scheduler\n");
  }
  printf("connected to scheduler\n");

  run_event_loop(&state);
}
