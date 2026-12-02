#ifndef COMMON_H
#define COMMON_H

#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

[[noreturn]] void die(char *msg);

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

enum WorkerState { WORKER_ALIVE, WORKER_SUSPECTED, WORKER_DEAD, WORKER_DRAINING };

struct WorkerInfo {
  int worker_id;
  enum WorkerState worker_state;
  int free_cores;
  int total_cores;
  int free_ram;
  int total_ram;
  int free_gpu;
  uint32_t n_running_jobs;
  int *running_job_ids;
};

/* ---------------- wire encoding ----------------
 * Byte 0 of every message is the MessageType. Fields follow in a fixed order:
 *   u8   1 byte (bools, array counts)
 *   u32  4 bytes, network byte order (ints, enums, ids)
 *   str  u32 length + bytes, no NUL
 * Encoders write at buf + *off and advance *off; no bounds checking, the
 * caller provides a buffer big enough for the message.
 */
void put_u8(uint8_t *buf, size_t *off, uint8_t v);
void put_u32(uint8_t *buf, size_t *off, uint32_t v);
void put_str(uint8_t *buf, size_t *off, const char *s);

/* ---------------- wire decoding ----------------
 * Cursor over a received message. Any out-of-bounds read sets ok = false and
 * every later read returns 0 / "", so callers can read all fields and check
 * ok once at the end. Start with off = 1 to skip the type byte.
 */
struct Reader {
  const uint8_t *buf;
  size_t len;
  size_t off;
  bool ok;
};

uint8_t get_u8(struct Reader *r);
uint32_t get_u32(struct Reader *r);
// malloc'd NUL-terminated copy (empty string on error); caller frees
char *get_str(struct Reader *r);
// job_id, state, ram, page_fault_count, cpu_time, failure_reason, logs
struct JobEvent get_job_event(struct Reader *r);
void free_job_event(struct JobEvent *ev);

#endif
