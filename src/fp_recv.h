#ifndef FP_RECV_H
#define FP_RECV_H
#include <stdio.h>
#include <stdlib.h>
#include "fp_conn.h"

struct Fp_Slot {
  size_t len;
  bool   used;
  bool   fin;
  uint8_t buffer[FP_MAX_PAYLOAD];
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

static inline bool fp_conn_update(
  struct Fp_Connection *conn,
  struct Fp_Packet *pkt
  )
{
  if (pkt->txn > conn->max_txn) {
    conn->max_txn = pkt->txn;
  }
  if (conn->cum == pkt->seq) {
    conn->cum = pkt->seq+1;
    return true;
  }
  if (pkt->seq > conn->cum && pkt->seq < conn->cum + 1024) {
    struct Fp_Slot *slot = &conn->slots[pkt->seq % 1024];
    slot->used           = true;
    slot->len            = pkt->payload_len;
    slot->fin            = pkt->flags & FP_FIN;
    memcpy(slot->buffer, pkt->payload, pkt->payload_len);
  }

  return false;
}

static inline bool fp_recv_data(
  struct Fp_Connection *conn,
  struct Fp_Packet pkt,
  struct sockaddr_in client_addr
  )
{
  if (conn->conn_id != pkt.conn_id) return false;
  bool update = fp_conn_update(conn, &pkt);
  if (update && (pkt.flags & FP_FIN)) {
    conn->fin_done = true;
  }
  if (update) fwrite(pkt.payload, 1, pkt.payload_len, stdout);

  while (conn->slots[conn->cum % 1024].used) {
    struct Fp_Slot *slot = &conn->slots[conn->cum % 1024];
    fwrite(slot->buffer, 1, slot->len, stdout);
    if (slot->fin) {
      conn->fin_done = true;
    }
    slot->used  = false;
    conn->cum  += 1;
  }

  struct Fp_Packet pkt_out = {
    .conn_id   = pkt.conn_id,
    .version   = FP_VERSION,
    .type      = FP_ACK,
    .cum       = conn->cum,
    .txn       = pkt.txn,
    .limit     = 1025,
    .ack_delay = 0,
    .ack_txn   = conn->max_txn,
    .nbits     = 0,
  };
  if (!fp_send_packet(conn, &pkt_out, client_addr)) return false;
  return true;
}

static inline bool fp_recv(struct Fp_Connection *conn, int port) {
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
  conn->slots = calloc(1024, sizeof(*conn->slots));
  if (!conn->slots) return false;
  while (true) {

    uint8_t buffer[FP_MAX_LINE];
    if (!fp_recv_packet(buffer, conn, &pkt_in, &client_addr, -1)) continue;
    if (pkt_in.type == FP_SYN) {
      // TODO: Add logging system
      if (!fp_recv_syn(conn, pkt_in, client_addr)) continue;
    }
    if (pkt_in.type == FP_DATA && !(pkt_in.flags & FP_FIN)) {
      if (!fp_recv_data(conn, pkt_in, client_addr)) continue;
      if (conn->fin_done) return true;
    }
    if (pkt_in.flags & FP_FIN) {
      if (!fp_recv_data(conn, pkt_in, client_addr)) continue;
      if (conn->fin_done) return true;
    }
    else {
      continue;
    }
  }
}

#endif
