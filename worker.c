#include "common.c"
#include <arpa/inet.h>
#include <stdlib.h>
#include <string.h>

struct worker_args {
  in_addr_t scheduler_ip;
  int scheduler_port;
  int cores;
  int ram;
  int gpu;
  int dport;
};

struct worker_args parse_cli(int argc, char **argv) {
  struct worker_args args = {};

  if (argc < 5) {
    die("[WORKER] bad cli format");
  }

  int arg_idx = 1;

  if (inet_pton(AF_INET, argv[arg_idx], &args.scheduler_ip) == 1) {
    args.scheduler_port = strtol(argv[arg_idx + 1], NULL, 10);
    if (args.scheduler_port == 0) {
      die("[WORKER] bad cli args. expected port after IP");
    }
    arg_idx += 2;
  }

  if (arg_idx + 4 > argc) {
    die("[WORKER] bad cli arg count");
  }

  if (strcmp(argv[arg_idx], "-cores") == 0 &&
      strcmp(argv[arg_idx + 2], "-ram") == 0) {
    args.cores = strtol(argv[arg_idx + 1], NULL, 10);
    if (args.cores == 0) {
      die("[WORKER] bad cli args");
    }
    args.ram = strtol(argv[arg_idx + 3], NULL, 10);
    if (args.ram == 0) {
      die("[WORKER] bad cli args");
    }
    arg_idx += 4;
  } else {
    die("[WORKER] bad cli arg format");
  }

  if (arg_idx + 1 < argc) {
    // TODO: handle gpu = 0
    if (strcmp(argv[arg_idx], "-gpu") == 0) {
      args.gpu = strtol(argv[arg_idx + 1], NULL, 10);
      if (args.gpu == 0) {
        die("[WORKER] bad gpu count");
      }
      arg_idx += 2;
    }
  }

  if (arg_idx + 1 < argc) {
    if (strcmp(argv[arg_idx], "-discovery-port") == 0) {
      args.dport = strtol(argv[arg_idx + 1], NULL, 10);
      if (args.dport == 0) {
        die("[WORKER] bad discovery port");
      }
      arg_idx += 2;
    }
  }

  if (arg_idx != argc) {
    die("[WORKER] bad cli arg format");
  }

  return args;
}

int main(int argc, char **argv) {
  struct worker_args args = parse_cli(argc, argv);
  printf("%d %d\n", args.cores, args.ram);

  char *buf = malloc(INET_ADDRSTRLEN);
  inet_ntop(AF_INET, &args.scheduler_ip, buf, INET_ADDRSTRLEN);

  printf("%s %d\n", buf, args.scheduler_port);

  printf("%d %d\n", args.gpu, args.dport);
}
