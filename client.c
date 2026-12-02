#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>

struct ClientArgs {
  in_addr_t scheduler_ip;
  in_port_t scheduler_port;
  char *username;
  in_port_t discovery_port;
};

struct ClientState {
  char *username;
  in_addr_t scheduler_addr;
  in_port_t scheduler_port;
  in_port_t discovery_port;
  int scheduler_socket;
};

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
  st->username = "test";
  st->scheduler_addr = inet_addr("10.0.0.1");
  st->scheduler_port = htons(4242);
  st->discovery_port = htons(9999);
}

void login(struct ClientState *st) {}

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
}
