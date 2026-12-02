#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <netinet/in.h>
#include <string.h>
#include <sys/socket.h>

constexpr int DISCOVERY_PORT_DEFAULT = 9999;

enum scheduler_algorithm { FIFO, PRIORITY };

struct scheduler_args {
  in_port_t port;
  enum scheduler_algorithm alg;
  in_port_t discovery_port;
};

struct sched_state {
  int discovery_socket;
  in_port_t port;
  int sched_socket;
};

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
  struct sockaddr_in sa = {0};
  sa.sin_family = AF_INET;
  sa.sin_port = htons(9999);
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

int main(int argc, char **argv) {
  struct scheduler_args args = parse_cli(argc, argv);

  print_startup_header(args);

  struct sched_state state = {};
  state.port = args.port;
  init_discovery_socket(&state);
  init_scheduler_socket(&state);

  while (true) {
    handle_discovery_messages(&state);
  }
}
