#include "common.h"
#include "messages.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>

void attempt_discovery(in_port_t port) {
  auto sock = socket(AF_INET, SOCK_DGRAM, 0);
  int on = 1;
  setsockopt(sock, SOL_SOCKET, SO_BROADCAST, &on, sizeof on);
  uint8_t *buf = malloc(1024);
  buf[0] = DISCOVERY_REQUEST;
  buf[1] = 42;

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
    return;
  }

  in_port_t scheduler_port = 0;
  memcpy(&scheduler_port, buf + 2, sizeof scheduler_port);

  printf("received discovery ack from %s %d\n",
         inet_ntoa(sched_address.sin_addr), ntohs(sched_address.sin_port));
  printf("discovered scheduler port at %d\n", ntohs(scheduler_port));
}

int main(int argc, char **argv) { attempt_discovery(9999); }
