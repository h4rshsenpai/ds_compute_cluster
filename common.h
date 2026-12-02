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
  uint32_t executable_size;
  const uint8_t *executable_data;
  const char *owner_username;
  uint64_t enqueue_time_ms;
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

enum WorkerStatus { WORKER_ALIVE, WORKER_SUSPECTED, WORKER_DEAD, WORKER_DRAINING };

struct WorkerInfo {
  int worker_id;
  enum WorkerStatus worker_status;
  int free_cores;
  int total_cores;
  int free_ram;
  int total_ram;
  int free_gpu;
  uint32_t n_running_jobs;
  int *running_job_ids;
};

/* ---------------- wire format ----------------
 * Every message on the socket is:
 *   u32 len | u8 type | payload          (len = 1 + payload size)
 * Payload fields, in a fixed order per message type:
 *   u8   1 byte (bools, array counts)
 *   u32  4 bytes (ints, enums, ids)
 *   str  u32 length + bytes, no NUL
 *   blob u32 length + raw bytes
 * All multi-byte values are in network byte order.
 */
struct Message; // messages.h

// send one message: len | type | payload
bool send_message(int sock, uint8_t type, const uint8_t *payload, uint32_t len);
// receive exactly one message; msg->data is a malloc'd copy of the payload.
// false on disconnect, error or timeout (SO_RCVTIMEO)
bool recv_message(int sock, struct Message *msg);
void free_message(struct Message *msg);

// encoders/decoders: read or write at buf + *off and advance *off
void put_u8(uint8_t *buf, size_t *off, uint8_t v);
void put_u32(uint8_t *buf, size_t *off, uint32_t v);
void put_str(uint8_t *buf, size_t *off, const char *s);
void put_bytes(uint8_t *buf, size_t *off, const void *data, uint32_t len);
uint8_t get_u8(const uint8_t *buf, size_t *off);
uint32_t get_u32(const uint8_t *buf, size_t *off);
char *get_str(const uint8_t *buf, size_t *off); // malloc'd, NUL-terminated
const uint8_t *get_bytes(const uint8_t *buf, size_t *off, uint32_t *len);

#endif
