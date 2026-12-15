#include <stdint.h>
#include <stdbool.h>

struct Packet
{
  uint8_t version;
  uint8_t type;
  uint8_t flags;
  uint8_t reserved;
  uint32_t conn_id;
  uint32_t sqn;
  uint32_t txn;
};

struct Connection
{
  bool connected;
  struct sockaddr_in peer;
  struct Packet packet;
};

static inline bool fp_cmp_sockaddr_in(const struct sockaddr_in *a, const struct sockaddr_in *b) {
    if (a->sin_family != b->sin_family) return false;
    if (a->sin_port != b->sin_port) return false;
    if (a->sin_addr.s_addr != b->sin_addr.s_addr) return false;
    return true;
}
