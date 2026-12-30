#ifndef FARPIPE_H
#define FARPIPE_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <poll.h>
#include <time.h>
#include <errno.h>
#include <unistd.h>
#include <stdio.h>
#include "fp_packet.h"
#include "fp_conn.h"

#define FP_RECV_MAX_LIMIT 1024

struct Fp_Slot {
  size_t len;
  bool   used;
  bool   fin;
  uint8_t buffer[FP_MAX_PAYLOAD];
};

struct Fp_Incoming {
  struct Fp_Slot *slots;
  uint32_t missing_packet_no;
  uint32_t highest_send_no;
  uint32_t highest_packet_no;
  bool fin_done;
};

static void fp_conn_update(
  struct Fp_Incoming *incoming,
  struct Fp_Packet *pkt
  )
{
  if (pkt->send_no > incoming->highest_send_no) {
    incoming->highest_send_no = pkt->send_no;
  }
  if (pkt->packet_no >= incoming->missing_packet_no && pkt->packet_no < incoming->missing_packet_no + 1024) {
    struct Fp_Slot *slot = &incoming->slots[pkt->packet_no % 1024];
    slot->used           = true;
    slot->len            = pkt->payload_len;
    slot->fin            = pkt->flags & FP_FIN;
    if (pkt->packet_no > incoming->highest_packet_no) {
      incoming->highest_packet_no = pkt->packet_no;
    }
    memcpy(slot->buffer, pkt->payload, pkt->payload_len);
  }
}

static bool fp_send_ack(
  struct Fp_Connection *conn,
  struct Fp_Incoming *incoming
  )
{
  uint16_t bitmap_bits = 0;
  if (incoming->highest_packet_no > incoming->missing_packet_no) {
    bitmap_bits = (uint16_t)((incoming->highest_packet_no - incoming->missing_packet_no + 7) / 8 * 8);
  }

  uint8_t bitmap[128] = {0};
  for (uint32_t i = 0; i < bitmap_bits; ++i) {
    uint32_t packet_no = incoming->missing_packet_no + 1 + i;
    if (incoming->slots[packet_no % 1024].used) {
      bitmap[i / 8] |= (uint8_t)(0x80 >> (i % 8));
    }
  }
  struct Fp_Packet pkt_out = {
    .conn_id   = conn->conn_id,
    .version   = FP_VERSION,
    .type      = FP_ACK,
    .ack       = {
      .missing_packet_no = incoming->missing_packet_no,
      .limit             = incoming->missing_packet_no + FP_RECV_MAX_LIMIT,
      .delay             = 0,
      .send_no           = incoming->highest_send_no,
      .bitmap_bits       = bitmap_bits,
      .bitmap            = bitmap,
    },
  };
  if (!fp_send_packet(conn, &pkt_out, conn->peer)) return false;
  return true;
}

bool fp_send_probe(struct Fp_Connection *conn, size_t size) {
  struct Fp_Packet out = {
    .version = FP_VERSION,
    .type    = FP_PROBE_ACK,
    .conn_id = conn->conn_id,
    .send_no   = conn->next_send_no,
    .packet_no = (uint32_t)size,
  };
  if (!fp_send_packet(conn, &out, conn->peer)) return false;
  return true;
}


static bool fp_recv_data(
  struct Fp_Connection *conn,
  struct Fp_Incoming *incoming,
  struct Fp_Packet pkt
  )
{
  if (conn->conn_id != pkt.conn_id) return false;
  fp_conn_update(incoming, &pkt);

  while (incoming->slots[incoming->missing_packet_no % 1024].used) {
    struct Fp_Slot *slot = &incoming->slots[incoming->missing_packet_no % 1024];
    fwrite(slot->buffer, 1, slot->len, stdout);
    if (slot->fin) {
      incoming->fin_done = true;
    }
    slot->used  = false;
    incoming->missing_packet_no  += 1;
  }
  if (!fp_send_ack(conn, incoming)) return false;
  return true;
}

static int64_t fp_now_ms(void)
{
  struct timespec ts;
  timespec_get(&ts, TIME_UTC);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}
#endif
