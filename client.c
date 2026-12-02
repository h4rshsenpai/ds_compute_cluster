#define _DEFAULT_SOURCE // getline under -std=c23

#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define REPLY_TIMEOUT_SEC 2
#define MSG_QUEUE_CAP 64
#define MAX_TOKENS 64
#define REQ_BUF_SIZE 4096
#define USERNAME_MAX 31

struct ClientArgs {
  in_addr_t scheduler_ip;
  in_port_t scheduler_port;
  char *username;
  in_port_t discovery_port;
};

struct ClientState {
  char username[USERNAME_MAX + 1]; // empty until set by -user or the prompt
  in_addr_t scheduler_addr;
  in_port_t scheduler_port;
  in_port_t discovery_port;
  int scheduler_socket;

  bool running;
  // messages received by a handler while it waited for its own reply;
  // processed by the main loop after the handler returns
  struct Message queue[MSG_QUEUE_CAP];
  int queue_len;
};

static const char *job_state_str(uint32_t s) {
  static const char *names[] = {"QUEUED",    "RUNNING", "COMPLETED",
                                "FAILED",    "CANCELLED", "WAITING",
                                "LOST",      "FAILED_PERMANENT"};
  return s < sizeof names / sizeof names[0] ? names[s] : "UNKNOWN";
}

static const char *worker_state_str(uint32_t s) {
  static const char *names[] = {"ALIVE", "SUSPECTED", "DEAD", "DRAINING"};
  return s < sizeof names / sizeof names[0] ? names[s] : "UNKNOWN";
}

/* ---------------- talking to the scheduler ---------------- */

static void queue_push(struct ClientState *st, struct Message m) {
  if (st->queue_len == MSG_QUEUE_CAP) {
    printf("warning: message queue full, dropping message type %d\n", m.type);
    free_message(&m);
    return;
  }
  st->queue[st->queue_len++] = m;
}

// poll recv_message until a message of `type` arrives; queue everything else
static bool wait_for(struct ClientState *st, enum MessageType type,
                     struct Message *out) {
  struct Message m;
  while (recv_message(st->scheduler_socket, &m)) {
    if (m.type == type) {
      *out = m;
      return true;
    }
    queue_push(st, m);
  }
  return false; // timeout or disconnect
}

// send a request and wait for its reply
static bool request(struct ClientState *st, enum MessageType type,
                    const uint8_t *payload, size_t len,
                    enum MessageType reply_type, struct Message *reply) {
  if (!send_message(st->scheduler_socket, type, payload, len) ||
      !wait_for(st, reply_type, reply)) {
    printf("no response from scheduler\n");
    return false;
  }
  return true;
}

/* ---------------- commands ---------------- */

static void cmd_login(struct ClientState *st) {
  uint8_t buf[REQ_BUF_SIZE];
  size_t off = 0;
  put_str(buf, &off, st->username);

  struct Message reply;
  if (!request(st, LOGIN_REQUEST, buf, off, LOGIN_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  if (get_u8(reply.data, &off)) {
    printf("Logged in as %s.\n", st->username);
  } else {
    printf("login failed\n");
    st->running = false;
  }
  free_message(&reply);
}

static bool parse_int(const char *s, int *out) {
  char *end;
  long v = strtol(s, &end, 10);
  if (*s == '\0' || *end != '\0') {
    return false;
  }
  *out = (int)v;
  return true;
}

static void cmd_submit(struct ClientState *st, int ntok, char **tok) {
  const char *usage = "usage: submit <file> [-p prio] [-c cores] [-m ram] "
                      "[-t time] [-g gpu] [-- args...]\n";
  if (ntok < 2) {
    printf("%s", usage);
    return;
  }
  int priority = 0, cores = 1, ram = 0, max_time = 0, gpu = 0;
  int i = 2;
  for (; i < ntok && strcmp(tok[i], "--") != 0; i += 2) {
    int *field = NULL;
    if (strcmp(tok[i], "-p") == 0) field = &priority;
    else if (strcmp(tok[i], "-c") == 0) field = &cores;
    else if (strcmp(tok[i], "-m") == 0) field = &ram;
    else if (strcmp(tok[i], "-t") == 0) field = &max_time;
    else if (strcmp(tok[i], "-g") == 0) field = &gpu;
    if (!field || i + 1 >= ntok || !parse_int(tok[i + 1], field)) {
      printf("%s", usage);
      return;
    }
  }
  if (i < ntok) {
    i++; // skip "--"
  }

  uint8_t buf[REQ_BUF_SIZE];
  size_t off = 0;
  put_str(buf, &off, tok[1]);
  put_u32(buf, &off, priority);
  put_u32(buf, &off, cores);
  put_u32(buf, &off, ram);
  put_u32(buf, &off, max_time);
  put_u32(buf, &off, gpu);
  put_u8(buf, &off, ntok - i); // argc
  for (; i < ntok; i++) {
    put_str(buf, &off, tok[i]);
  }

  struct Message reply;
  if (!request(st, SUBMIT_JOB, buf, off, SUBMIT_JOB_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  printf("submitted job %u\n", get_u32(reply.data, &off));
  free_message(&reply);
}

// payload: job_id, state, ram, page_fault_count, cpu_time, failure_reason, logs
static void print_job_event(const uint8_t *buf, size_t *off) {
  uint32_t job_id = get_u32(buf, off);
  uint32_t state = get_u32(buf, off);
  uint32_t ram = get_u32(buf, off);
  uint32_t page_faults = get_u32(buf, off);
  uint32_t cpu_time = get_u32(buf, off);
  char *failure = get_str(buf, off);
  char *logs = get_str(buf, off);

  printf("[job %u] %s | ram %u | page faults %u | cpu time %u\n", job_id,
         job_state_str(state), ram, page_faults, cpu_time);
  if (failure[0]) {
    printf("  failure: %s\n", failure);
  }
  if (logs[0]) {
    printf("%s\n", logs);
  }
  free(failure);
  free(logs);
}

static void cmd_status(struct ClientState *st, int job_id) {
  uint8_t buf[4];
  size_t off = 0;
  put_u32(buf, &off, job_id);

  struct Message reply;
  if (!request(st, STATUS_REQUEST, buf, off, STATUS_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  uint32_t state = get_u32(reply.data, &off);
  uint32_t worker_id = get_u32(reply.data, &off);
  printf("job %d: %s on worker %u\n", job_id, job_state_str(state), worker_id);
  print_job_event(reply.data, &off);
  free_message(&reply);
}

static void cmd_logs(struct ClientState *st, int job_id) {
  uint8_t buf[4];
  size_t off = 0;
  put_u32(buf, &off, job_id);

  struct Message reply;
  if (!request(st, LOGS_REQUEST, buf, off, LOGS_RESPONSE, &reply)) {
    return;
  }
  off = 0;
  bool ok = get_u8(reply.data, &off);
  char *logs = get_str(reply.data, &off);
  if (ok) {
    printf("%s\n", logs);
  } else {
    printf("no logs for job %d\n", job_id);
  }
  free(logs);
  free_message(&reply);
}

// for requests whose payload is a job id and reply is a single status byte
static void job_status_cmd(struct ClientState *st, enum MessageType type,
                           enum MessageType reply_type, int job_id,
                           const char *ok_msg, const char *fail_msg) {
  uint8_t buf[4];
  size_t off = 0;
  put_u32(buf, &off, job_id);

  struct Message reply;
  if (!request(st, type, buf, off, reply_type, &reply)) {
    return;
  }
  off = 0;
  printf("%s job %d\n", get_u8(reply.data, &off) ? ok_msg : fail_msg, job_id);
  free_message(&reply);
}

static void cmd_nodes(struct ClientState *st) {
  struct Message reply;
  if (!request(st, NODES_REQUEST, NULL, 0, NODES_RESPONSE, &reply)) {
    return;
  }
  size_t off = 0;
  const uint8_t *d = reply.data;
  uint8_t n_workers = get_u8(d, &off);
  printf("%d worker(s)\n", n_workers);
  for (int w = 0; w < n_workers; w++) {
    uint32_t id = get_u32(d, &off);
    uint32_t state = get_u32(d, &off);
    uint32_t free_cores = get_u32(d, &off);
    uint32_t total_cores = get_u32(d, &off);
    uint32_t free_ram = get_u32(d, &off);
    uint32_t total_ram = get_u32(d, &off);
    uint32_t free_gpu = get_u32(d, &off);
    uint8_t n_jobs = get_u8(d, &off);
    printf("  worker %u [%s] cores %u/%u ram %u/%u gpu %u jobs:", id,
           worker_state_str(state), free_cores, total_cores, free_ram,
           total_ram, free_gpu);
    for (int j = 0; j < n_jobs; j++) {
      printf(" %u", get_u32(d, &off));
    }
    printf("\n");
  }
  free_message(&reply);
}

static void print_help(void) {
  printf("commands:\n"
         "  submit <file> [-p prio] [-c cores] [-m ram] [-t time] [-g gpu] "
         "[-- args...]\n"
         "  status <job_id>\n"
         "  logs <job_id> [-f]\n"
         "  cancel <job_id>\n"
         "  nodes\n"
         "  help\n"
         "  quit\n");
}

static void handle_command(struct ClientState *st, char *line) {
  char *tok[MAX_TOKENS];
  int ntok = 0;
  for (char *t = strtok(line, " \t\n"); t && ntok < MAX_TOKENS;
       t = strtok(NULL, " \t\n")) {
    tok[ntok++] = t;
  }
  if (ntok == 0) {
    return;
  }
  const char *cmd = tok[0];

  if (strcmp(cmd, "submit") == 0) {
    cmd_submit(st, ntok, tok);
    return;
  }
  if (strcmp(cmd, "nodes") == 0) {
    cmd_nodes(st);
    return;
  }
  if (strcmp(cmd, "help") == 0) {
    print_help();
    return;
  }
  if (strcmp(cmd, "quit") == 0) {
    st->running = false;
    return;
  }

  int job_id;
  if (strcmp(cmd, "logs") == 0) {
    bool follow = ntok == 3 && strcmp(tok[2], "-f") == 0;
    if (!(ntok == 2 || follow) || !parse_int(tok[1], &job_id)) {
      printf("usage: logs <job_id> [-f]\n");
      return;
    }
    if (follow) {
      job_status_cmd(st, LOG_SUBSCRIBE_REQUEST, LOG_SUBSCRIBE_RESPONSE, job_id,
                     "following", "could not follow");
    } else {
      cmd_logs(st, job_id);
    }
    return;
  }

  bool takes_id = strcmp(cmd, "status") == 0 || strcmp(cmd, "cancel") == 0;
  if (!takes_id) {
    printf("unknown command '%s' (try 'help')\n", cmd);
    return;
  }
  if (ntok != 2 || !parse_int(tok[1], &job_id)) {
    printf("usage: %s <job_id>\n", cmd);
    return;
  }
  if (strcmp(cmd, "status") == 0) {
    cmd_status(st, job_id);
  } else {
    job_status_cmd(st, CANCEL_JOB, CANCEL_JOB_RESPONSE, job_id, "cancelled",
                   "could not cancel");
  }
}

/* ---------------- messages not tied to a command ---------------- */

static void handle_message(struct ClientState *st, struct Message *m) {
  size_t off = 0;
  switch (m->type) {
  case JOB_EVENT:
    print_job_event(m->data, &off);
    break;
  case CLIENT_HEARTBEAT:
    send_message(st->scheduler_socket, CLIENT_HEARTBEAT, NULL, 0);
    break;
  default:
    printf("unexpected message type %d from scheduler\n", m->type);
    break;
  }
  free_message(m);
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

// 1 to USERNAME_MAX characters from letters, digits, '_', '-' and '.'
static bool valid_username(const char *s) {
  size_t len = strlen(s);
  if (len < 1 || len > USERNAME_MAX) {
    return false;
  }
  for (size_t i = 0; i < len; i++) {
    if (!isalnum((unsigned char)s[i]) && s[i] != '_' && s[i] != '-' &&
        s[i] != '.') {
      return false;
    }
  }
  return true;
}

// ask for a username until a valid one is entered
static void prompt_username(struct ClientState *st) {
  char *line = NULL;
  size_t cap = 0;
  for (;;) {
    printf("Username: ");
    fflush(stdout);
    if (getline(&line, &cap, stdin) == -1) {
      die("no username given");
    }
    line[strcspn(line, "\r\n")] = '\0';
    if (valid_username(line)) {
      strcpy(st->username, line);
      free(line);
      return;
    }
    printf("Invalid username: use 1-%d letters, digits, '_', '-' or '.'\n",
           USERNAME_MAX);
  }
}

void parse_cli_args(int argc, char **argv, struct ClientState *st) {
  // TODO: scheduler ip/port
  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "-user") == 0 && i + 1 < argc) {
      i++;
      if (valid_username(argv[i])) {
        strcpy(st->username, argv[i]);
      } else {
        printf("Invalid username '%s', you will be asked for one\n", argv[i]);
      }
    }
  }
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

  // the scheduler should reply almost instantly; if it doesn't, recv fails
  struct timeval timeout = {.tv_sec = REPLY_TIMEOUT_SEC};
  setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);

  st->scheduler_socket = sock;
  return true;
}

/* ---------------- event loop ---------------- */

static void run_event_loop(struct ClientState *st) {
  st->running = true;
  cmd_login(st);

  char *line = NULL;
  size_t cap = 0;
  while (st->running) {
    // messages that arrived while a command was waiting for its reply
    for (int i = 0; i < st->queue_len; i++) {
      handle_message(st, &st->queue[i]);
    }
    st->queue_len = 0;

    printf("> ");
    fflush(stdout);

    fd_set fds;
    FD_ZERO(&fds);
    FD_SET(STDIN_FILENO, &fds);
    FD_SET(st->scheduler_socket, &fds);
    if (select(st->scheduler_socket + 1, &fds, NULL, NULL, NULL) == -1) {
      if (errno == EINTR) {
        continue;
      }
      perror("select");
      break;
    }

    if (FD_ISSET(STDIN_FILENO, &fds)) {
      if (getline(&line, &cap, stdin) == -1) {
        break; // EOF
      }
      handle_command(st, line);
    } else if (FD_ISSET(st->scheduler_socket, &fds)) {
      struct Message m;
      if (!recv_message(st->scheduler_socket, &m)) {
        printf("\nscheduler disconnected\n");
        break;
      }
      printf("\n");
      handle_message(st, &m);
    }
  }

  free(line);
  close(st->scheduler_socket);
}

int main(int argc, char **argv) {
  struct ClientState state = {};

  parse_cli_args(argc, argv, &state);

  if (!attempt_discovery(&state)) {
    die("discovery failed");
  }

  if (!init_sched_sock(&state)) {
    die("failed to connect to scheduler\n");
  }
  printf("[Client] Connected to Scheduler.\n");

  // with -user we already have a name; otherwise ask. cmd_login (the first
  // message sent) always uses st->username, so a reconnect can reuse it
  if (state.username[0] == '\0') {
    prompt_username(&state);
  }

  run_event_loop(&state);
}
