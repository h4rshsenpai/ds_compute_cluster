#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

[[noreturn]] void die(char *msg) {
  printf("%s\n", msg);
  exit(1);
}
enum JobState {
  QUEUED,
  RUNNING,
  COMPLETED,
  FAILED,
  CANCELLED,
  WAITING,
  LOST,
  FAILED_PERMANENT
};

struct Job {
  enum JobState state;
  int job_id;
  int priority;
  int cores;
  int ram;
  int max_time;
  int gpu;
  const char *executable_path;
};

struct JobEvent {
  int job_id;
  enum JobState state;
  int ram;
  int page_fault_count;
  int cpu_time;
  const char *failure_reason;
  const char *logs;
};
