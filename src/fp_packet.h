#ifndef FP_PACKET_H
#define FP_PACKET_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <arpa/inet.h>

#define FP_VERSION      1
#define FP_SYN          1
#define FP_SYNACK       2
#define FP_DATA         3
#define FP_ACK          4
#define FP_PROBE        5
#define FP_PROBE_ACK    6
#define FP_FIN          1
#define FP_LIMITED      2
#define FP_HEADER_LEN   16
#define FP_ACK_BODY_LEN 20
#define FP_MAX_LINE     65507
#define FP_MAX_PAYLOAD 1456

struct Fp_Packet
{
  uint8_t version;
  uint8_t type;
  uint8_t flags;
  uint8_t reserved;
  uint32_t conn_id;
  uint32_t packet_no;
  uint32_t send_no;
  struct {
    uint32_t missing_packet_no;
    uint32_t limit;
    uint32_t send_no;
    uint32_t delay;
    uint16_t bitmap_bits;
    const uint8_t *bitmap;
  } ack;
  const uint8_t *payload;
  size_t payload_len;
};

static void fp_put16(uint8_t *buffer, uint16_t value)
{
  uint16_t net = htons(value);
  memcpy(buffer, &net, sizeof(net));
}

static uint16_t fp_get16(const uint8_t *buffer) {
  uint16_t net;
  memcpy(&net, buffer, sizeof(net));
  return ntohs(net);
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
static inline void fp_packet_write(const struct Fp_Packet *pkt, uint8_t *data)
{
  data[0] = pkt->version;
  data[1] = pkt->type;
  data[2] = pkt->flags;
  data[3] = pkt->reserved;
  fp_put16(data + 32, pkt->ack.bitmap_bits);
  data[34] = 0;
  data[35] = 0;
  fp_put32(data + 4, pkt->conn_id);
  fp_put32(data + 8, pkt->packet_no);
  fp_put32(data + 12, pkt->send_no);
  fp_put32(data + 16, pkt->ack.missing_packet_no);
  fp_put32(data + 20, pkt->ack.limit);
  fp_put32(data + 24, pkt->ack.send_no);
  fp_put32(data + 28, pkt->ack.delay);
}

/* 16 header bytes of the datagram -> struct Fp_Packet; false if too short or wrong version */
static bool fp_packet_read(const uint8_t *buffer, size_t len, struct Fp_Packet *pkt)
{
  if (len < FP_HEADER_LEN) return false;

  pkt->version      = buffer[0];
  pkt->type         = buffer[1];
  pkt->flags        = buffer[2];
  pkt->reserved     = buffer[3];
  pkt->conn_id      = fp_get32(buffer + 4);
  pkt->packet_no    = fp_get32(buffer + 8);
  pkt->send_no      = fp_get32(buffer + 12);
  pkt->payload      = buffer + FP_HEADER_LEN;
  pkt->payload_len  = len - FP_HEADER_LEN;

  if (pkt->version != FP_VERSION) return false;
  if (pkt->type == FP_ACK) {
    if (len < FP_HEADER_LEN + FP_ACK_BODY_LEN) return false;
    pkt->ack.missing_packet_no = fp_get32(buffer + 16);
    pkt->ack.limit             = fp_get32(buffer + 20);
    pkt->ack.send_no           = fp_get32(buffer + 24);
    pkt->ack.delay             = fp_get32(buffer + 28);
    pkt->ack.bitmap_bits       = fp_get16(buffer + 32);
    if (len < FP_HEADER_LEN + FP_ACK_BODY_LEN + pkt->ack.bitmap_bits / 8) return false;
    pkt->ack.bitmap            = buffer + FP_HEADER_LEN + FP_ACK_BODY_LEN;
  }
  return true;
}
#endif
