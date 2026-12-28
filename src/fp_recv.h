#ifndef FP_RECV_H
#define FP_RECV_H
#include <stdio.h>
#include <stdlib.h>
#include "fp_conn.h"

#define FP_RECV_MAX_LIMIT 1024

struct Fp_Slot {
  size_t len;
  bool   used;
  bool   fin;
  uint8_t buffer[FP_MAX_PAYLOAD];
};

struct Fp_Receiver
{
  struct Fp_Connection conn;
  struct Fp_Slot *slots;
  uint32_t cum;
  uint32_t max_txn;
  uint32_t max_seq;
  bool fin_done;
};

// TODO: check if this function could be reused for fp_send
static inline bool fp_recv_syn(
  struct Fp_Connection *conn,
  struct Fp_Packet pkt,
  struct sockaddr_in client_addr
  )
{
  struct Fp_Packet pkt_out = {
    .version   = pkt.version,
    .type      = FP_SYNACK,
    .flags     = pkt.flags,
    .reserved  = pkt.reserved,
    .conn_id   = pkt.conn_id,
    .seq       = pkt.seq,
    .txn       = pkt.txn,
    .ack_delay = 0,
    .nbits     = 0,
  };
  if (!fp_send_packet(conn, &pkt_out, client_addr)) return false;
  fp_conn_open(conn, &pkt, client_addr);
  return true;
}

static void fp_conn_update(
  struct Fp_Receiver *receiver,
  struct Fp_Packet *pkt
  )
{
  if (pkt->txn > receiver->max_txn) {
    receiver->max_txn = pkt->txn;
  }
  if (pkt->seq >= receiver->cum && pkt->seq < receiver->cum + 1024) {
    struct Fp_Slot *slot = &receiver->slots[pkt->seq % 1024];
    slot->used           = true;
    slot->len            = pkt->payload_len;
    slot->fin            = pkt->flags & FP_FIN;
    if (pkt->seq > receiver->max_seq) {
      receiver->max_seq = pkt->seq;
    }
    memcpy(slot->buffer, pkt->payload, pkt->payload_len);
  }
}

static bool fp_recv_data(
  struct Fp_Receiver *receiver,
  struct Fp_Packet pkt,
  struct sockaddr_in client_addr
  )
{
  struct Fp_Connection *conn = &receiver->conn;
  if (conn->conn_id != pkt.conn_id) return false;
  fp_conn_update(receiver, &pkt);

  while (receiver->slots[receiver->cum % 1024].used) {
    struct Fp_Slot *slot = &receiver->slots[receiver->cum % 1024];
    fwrite(slot->buffer, 1, slot->len, stdout);
    if (slot->fin) {
      receiver->fin_done = true;
    }
    slot->used  = false;
    receiver->cum  += 1;
  }

  uint16_t nbits = 0;
  if (receiver->max_seq > receiver->cum) {
    nbits = (uint16_t)((receiver->max_seq - receiver->cum + 7) / 8 * 8);
  }

  uint8_t bitmap[128] = {0};
  for (uint32_t i = 0; i < nbits; ++i) {
    uint32_t seq = receiver->cum + 1 + i;
    if (receiver->slots[seq % 1024].used) {
      bitmap[i / 8] |= (uint8_t)(0x80 >> (i % 8));
    }
  }

  struct Fp_Packet pkt_out = {
    .conn_id   = pkt.conn_id,
    .version   = FP_VERSION,
    .type      = FP_ACK,
    .cum       = receiver->cum,
    .txn       = pkt.txn,
    .limit     = receiver->cum + FP_RECV_MAX_LIMIT,
    .ack_delay = 0,
    .ack_txn   = receiver->max_txn,
    .nbits     = nbits,
    .payload   = bitmap,
  };
  if (!fp_send_packet(conn, &pkt_out, client_addr)) return false;
  return true;
}

static inline bool fp_recv(struct Fp_Receiver *receiver, int port) {
  struct Fp_Connection *conn = &receiver->conn;
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    perror("socket");
    return false;
  }
  struct sockaddr_in serverAddress = {0};
  serverAddress.sin_family = AF_INET;
  serverAddress.sin_addr.s_addr = INADDR_ANY;
  serverAddress.sin_port = htons(port);

  if (bind(sock, (struct sockaddr*)&serverAddress, sizeof(serverAddress)) < 0) {
    perror("bind");
    return false;
  }
  conn->socket = sock;
  struct Fp_Packet pkt_in;
  struct sockaddr_in client_addr;
  // NOTE: reserve temporary slots for data
  // TODO: change it to it's own fn
  receiver->slots = calloc(1024, sizeof(*receiver->slots));
  if (!receiver->slots) return false;
  int64_t next         = 0;
  bool fin_acked       = false;
  int64_t linger_end   = 0;
  int64_t keepalive_at = 0;
  int64_t idle_at      = 0;
  while (true) {
    int64_t now = fp_now_ms();
    if (conn->connected && now >= idle_at) {
      fprintf(stderr, "ERROR: connection timed out, no packet for 15 s!\n");
      return false;
    }
    if (fin_acked && now >= linger_end) return true;
    if (conn->connected && now >= keepalive_at) {
      struct Fp_Packet ack = {
        .version = FP_VERSION,
        .type    = FP_ACK,
        .conn_id = conn->conn_id,
        .cum     = receiver->cum,
        .limit   = receiver->cum + FP_RECV_MAX_LIMIT,
        .ack_txn = receiver->max_txn,
      };
      if (!fp_send_packet(conn, &ack, conn->peer)) continue;
      keepalive_at = now + 1000;
    };
    uint8_t buffer[FP_MAX_LINE];
    if (now >= next){
      if (receiver->fin_done && !fin_acked) {
        struct Fp_Packet out = {
          .version = FP_VERSION,
          .type    = FP_DATA,
          .flags   = FP_FIN,
          .conn_id = conn->conn_id,
          .txn     = conn->next_txn,
        };
        if (!fp_send_packet(conn, &out, client_addr)) continue;
        keepalive_at = now + 1000;
        conn->next_txn = conn->next_txn+1;
        next = now + 200;
      }
    }
    int timeout_ms = -1;
    if (conn->connected)    timeout_ms = (int)(keepalive_at - now);
    if (receiver->fin_done) timeout_ms = (int)(next - now);
    if (fin_acked) timeout_ms = (int)(linger_end - now);
    if (!fp_recv_packet(buffer, conn, &pkt_in, &client_addr, timeout_ms)) continue;
    idle_at = fp_now_ms() + 15000;
    if (pkt_in.type == FP_SYN) {
      keepalive_at = fp_now_ms() + 1000;
      // TODO: Add logging system
      if (!fp_recv_syn(conn, pkt_in, client_addr)) continue;
    }
    if (pkt_in.type == FP_DATA) {
      if (!fp_recv_data(receiver, pkt_in, client_addr)) continue;
      keepalive_at = fp_now_ms() + 1000;
    }
    if (pkt_in.type == FP_ACK && pkt_in.cum == 1) {
      fin_acked = true;
      linger_end = fp_now_ms() + 100;
    }
  }
}

#endif
