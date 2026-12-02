#include "common.h"
#include "messages.h"
#include <errno.h>
#include <stdlib.h>
#include <sys/socket.h>

void attempt_discovery(in_port_t port) {
  auto sock = socket(AF_INET, SOCK_DGRAM, 0);
  int on = 1;
  setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
  uint8_t *buf = malloc(1024);
  buf[0] = DISCOVERY_REQUEST;

  struct sockaddr_in addr = {};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);
  auto ret = sendto(sock, buf, 1024, 0, (struct sockaddr *)&addr, sizeof addr);
  if (ret == -1) {
    perror(NULL);
    die("discovery failed");
  }
  printf("sent discovery packet %zd\n", ret);
}

int main(int argc, char **argv) { attempt_discovery(9999); }
