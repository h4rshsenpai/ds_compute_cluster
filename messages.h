#include <netinet/in.h>

enum MessageType {
  DISCOVERY_REQUEST,
  DISCOVERY_RESPONSE,
  // client <-> scheduler
  LOGIN_REQUEST,
  LOGIN_RESPONSE,
  NODES_REQUEST,
  NODES_RESPONSE,
  SUBMIT_JOB,
  SUBMIT_JOB_RESPONSE,
  STATUS_REQUEST,
  STATUS_RESPONSE,
  LOGS_REQUEST,
  LOGS_RESPONSE,
  LOG_SUBSCRIBE_REQUEST,
  LOG_SUBSCRIBE_RESPONSE,
  CANCEL_JOB,
  CANCEL_JOB_RESPONSE,
  JOB_EVENT, // scheduler -> client, payload is struct JobEvent
  CLIENT_HEARTBEAT,
};

struct Message {
  enum MessageType type;
  uint32_t data_len;
  void *data;
};

struct DiscoveryRequest {
  uint8_t id;
};

struct DiscoveryResponse {
  uint8_t id;
  in_port_t scheduler_port;
};


/* ---------------- CLIENT <-> SCHEDULER ---------------- */

struct LoginRequest {
  const char *username;
};

struct LoginResponse {
  bool status;
};

enum WorkerState { WORKER_ALIVE, WORKER_SUSPECTED, WORKER_DEAD, WORKER_DRAINING };

// client -> scheduler (no payload)
struct NodesRequest {;
};

// scheduler -> client
struct NodesResponse {
  uint32_t n_workers;
  struct WorkerInfo *workers;
};

// client -> scheduler
struct SubmitJob {
  const char *file_path;
  int priority;
  int cores;
  int ram;
  int max_time;
  int gpu;
  uint32_t argc;
  const char **argv;
};

// scheduler -> client
struct SubmitJobResponse {
  int job_id;
};

// client -> scheduler
struct StatusRequest {
  int job_id;
};

// scheduler -> client
struct StatusResponse {
  enum JobState job_state;
  int worker_id;
  struct JobEvent telemetry;
};

// client -> scheduler
struct LogsRequest {
  int job_id;
};

// scheduler -> client
struct LogsResponse {
  bool status;
  const char *logs;
};

// client -> scheduler
struct LogSubscribeRequest {
  int job_id;
};

// scheduler -> client
struct LogSubscribeResponse {
  bool status;
};

// client -> scheduler
struct CancelJob {
  int job_id;
};

// scheduler -> client
struct CancelJobResponse {
  bool status;
};

// client <-> scheduler (no payload)
struct ClientHeartbeat {
  uint8_t reserved;
};
