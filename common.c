#include <stdio.h>
#include <stdlib.h>
enum scheduler_algorithm { FIFO, PRIORITY };

[[noreturn]] void die(char *msg) {
  printf("%s\n", msg);
  exit(1);
}
