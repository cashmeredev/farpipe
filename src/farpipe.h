#ifndef FARPIPE_H
#define FARPIPE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define FP_VERSION    1
#define FP_SYN        1
#define FP_SYNACK     2
#define FP_DATA       3
#define FP_ACK        4
#define FP_HEADER_LEN 16

struct Fp_Packet
{
  uint8_t version;
  uint8_t type;
  uint8_t flags;
  uint8_t reserved;
  uint32_t conn_id;
  uint32_t seq;
  uint32_t txn;
};

struct Fp_Connection
{
  bool connected;
  uint32_t conn_id;
  struct sockaddr_in peer;
};

static inline bool fp_cmp_sockaddr_in(const struct sockaddr_in *a, const struct sockaddr_in *b)
{
  if (a->sin_family != b->sin_family) return false;
  if (a->sin_port != b->sin_port) return false;
  if (a->sin_addr.s_addr != b->sin_addr.s_addr) return false;
  return true;
}

/* 4 bytes in network byte order into buffer */
static inline void fp_put32(uint8_t *buffer, uint32_t value)
{
  uint32_t net = htonl(value);
  memcpy(buffer, &net, sizeof(net));
}

/* 4 bytes in network byte order out of buffer */
static inline uint32_t fp_get32(const uint8_t *buffer)
{
  uint32_t net;
  memcpy(&net, buffer, sizeof(net));
  return ntohl(net);
}

/* struct Fp_Packet -> 16 header bytes of the datagram */
static inline void fp_packet_write(const struct Fp_Packet *pkt, uint8_t *buffer)
{
  buffer[0] = pkt->version;
  buffer[1] = pkt->type;
  buffer[2] = pkt->flags;
  buffer[3] = pkt->reserved;
  fp_put32(buffer + 4, pkt->conn_id);
  fp_put32(buffer + 8, pkt->seq);
  fp_put32(buffer + 12, pkt->txn);
}

/* 16 header bytes of the datagram -> struct Fp_Packet; false if too short or wrong version */
static inline bool fp_packet_read(const uint8_t *buffer, size_t len, struct Fp_Packet *pkt)
{
  if (len < FP_HEADER_LEN) return false;

  pkt->version  = buffer[0];
  pkt->type     = buffer[1];
  pkt->flags    = buffer[2];
  pkt->reserved = buffer[3];
  pkt->conn_id  = fp_get32(buffer + 4);
  pkt->seq      = fp_get32(buffer + 8);
  pkt->txn      = fp_get32(buffer + 12);

  if (pkt->version != FP_VERSION) return false;
  return true;
}

/* true if the packet belongs to this connection: before the handshake always,
   after it only from the peer with its conn_id */
static inline bool fp_conn_matches(const struct Fp_Connection *conn, const struct Fp_Packet *pkt,
                                   const struct sockaddr_in *from)
{
  if (!conn->connected) return true;
  if (pkt->conn_id != conn->conn_id) return false;
  return fp_cmp_sockaddr_in(from, &conn->peer);
}

#endif
