#include "common.h"
#include <arpa/inet.h>
#include <string.h>

[[noreturn]] void die(char *msg) {
  printf("%s\n", msg);
  exit(1);
}

/* ---------------- encoding ---------------- */

void put_u8(uint8_t *buf, size_t *off, uint8_t v) {
  buf[*off] = v;
  *off += 1;
}

void put_u32(uint8_t *buf, size_t *off, uint32_t v) {
  uint32_t n = htonl(v);
  memcpy(buf + *off, &n, sizeof n);
  *off += sizeof n;
}

void put_str(uint8_t *buf, size_t *off, const char *s) {
  uint32_t len = strlen(s);
  put_u32(buf, off, len);
  memcpy(buf + *off, s, len);
  *off += len;
}

/* ---------------- decoding ---------------- */

uint8_t get_u8(struct Reader *r) {
  if (!r->ok || r->off + 1 > r->len) {
    r->ok = false;
    return 0;
  }
  return r->buf[r->off++];
}

uint32_t get_u32(struct Reader *r) {
  uint32_t n = 0;
  if (!r->ok || r->off + sizeof n > r->len) {
    r->ok = false;
    return 0;
  }
  memcpy(&n, r->buf + r->off, sizeof n);
  r->off += sizeof n;
  return ntohl(n);
}

char *get_str(struct Reader *r) {
  uint32_t len = get_u32(r);
  if (!r->ok || r->off + len > r->len) {
    r->ok = false;
    len = 0;
  }
  char *s = malloc(len + 1);
  if (len > 0) {
    memcpy(s, r->buf + r->off, len);
    r->off += len;
  }
  s[len] = '\0';
  return s;
}

struct JobEvent get_job_event(struct Reader *r) {
  struct JobEvent ev = {};
  ev.job_id = (int)get_u32(r);
  ev.state = (enum JobState)get_u32(r);
  ev.ram = (int)get_u32(r);
  ev.page_fault_count = (int)get_u32(r);
  ev.cpu_time = (int)get_u32(r);
  ev.failure_reason = get_str(r);
  ev.logs = get_str(r);
  return ev;
}

void free_job_event(struct JobEvent *ev) {
  free((char *)ev->failure_reason);
  free((char *)ev->logs);
}
