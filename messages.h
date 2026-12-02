#include <netinet/in.h>

enum MessageType { DISCOVERY_REQUEST, DISCOVERY_RESPONSE };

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

struct LoginRequest {
  const char *username;
};

struct LoginResponse {
  bool status;
};
