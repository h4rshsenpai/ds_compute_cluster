#include "common.c"
#include <netinet/in.h>
#include <string.h>
#include <sys/socket.h>

constexpr int DISCOVERY_PORT_DEFAULT = 9999;

struct scheduler_args {
  int port;
  enum scheduler_algorithm alg;
  int discovery_port;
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

  struct scheduler_args retval = {port, alg, dport};

  return retval;
}

void print_startup_header(struct scheduler_args args) {
  char *alg_name = args.alg == FIFO ? "FIFO" : "PRIORITY";

  printf("[SCHEDULER] Started on port %d. Algorithm %s\n", args.port, alg_name);
  printf("[SCHEDULER] Discovery responder listening on UDP port %d.\n",
         args.discovery_port);
  printf("[SCHEDULER] Listening for incoming connections...");
}

struct sched_state {
  int discovery_socket;
};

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

int main(int argc, char **argv) {
  struct scheduler_args args = parse_cli(argc, argv);

  print_startup_header(args);

  struct sched_state state = {};
  init_discovery_socket(&state);
}
