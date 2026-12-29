#ifndef FP_RECV_H
#define FP_RECV_H
#include <stdio.h>
#include <stdlib.h>
#include "fp_conn.h"

struct Fp_Receiver
{
  struct Fp_Connection conn;
  struct Fp_Incoming   incoming;
  bool fin_acked;
  int64_t next;
  int64_t linger_end;
  int64_t keepalive_at;
  int64_t idle_at;
};

// TODO: check if this function could be reused for fp_send
static bool fp_recv_syn(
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
    .packet_no = pkt.packet_no,
    .send_no   = pkt.send_no,
    .ack       = {
      .delay       = 0,
      .bitmap_bits = 0,
    },
  };
  if (!fp_send_packet(conn, &pkt_out, client_addr)) return false;
  fp_conn_open(conn, &pkt, client_addr);
  return true;
}

static bool fp_send_fin(struct Fp_Connection *conn) {
  struct Fp_Packet out = {
    .version = FP_VERSION,
    .type    = FP_DATA,
    .flags   = FP_FIN,
    .conn_id = conn->conn_id,
    .send_no = conn->next_send_no,
  };
  if (!fp_send_packet(conn, &out, conn->peer)) return false;
  conn->next_send_no = conn->next_send_no+1;
  return true;
}

static bool fp_send_probe(struct Fp_Connection *conn, size_t size) {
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

static bool fp_recv_init(struct Fp_Receiver *receiver, int port) {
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
  // NOTE: reserve temporary slots for data
  receiver->incoming.slots = calloc(1024, sizeof(*receiver->incoming.slots));
  if (!receiver->incoming.slots) return false;
  return true;
}

static bool fp_recv_send_due(struct Fp_Receiver *receiver, int64_t now) {
  struct Fp_Connection *conn = &receiver->conn;
  if (conn->connected && now >= receiver->keepalive_at) {
    if (!fp_send_ack(conn, &receiver->incoming)) return false;
    receiver->keepalive_at = now + 1000;
  }
  if (receiver->incoming.fin_done && !receiver->fin_acked && now >= receiver->next) {
    if (!fp_send_fin(conn)) return false;
    receiver->keepalive_at = now + 1000;
    receiver->next = now + 200;
  }
  return true;
}

static int fp_recv_timeout(struct Fp_Receiver *receiver, int64_t now) {
  int timeout_ms = -1;
  if (receiver->conn.connected) timeout_ms = (int)(receiver->keepalive_at - now);
  if (receiver->incoming.fin_done)       timeout_ms = (int)(receiver->next - now);
  if (receiver->fin_acked)      timeout_ms = (int)(receiver->linger_end - now);
  return timeout_ms;
}

static void fp_recv_handle(
  struct Fp_Receiver *receiver,
  struct Fp_Packet pkt,
  struct sockaddr_in client_addr
  )
{
  struct Fp_Connection *conn = &receiver->conn;
  receiver->idle_at = fp_now_ms() + 15000;
  if (pkt.type == FP_SYN) {
    receiver->keepalive_at = fp_now_ms() + 1000;
    // TODO: Add logging system
    if (!fp_recv_syn(conn, pkt, client_addr)) return;
  }
  if (pkt.type == FP_DATA) {
    if (!fp_recv_data(conn, &receiver->incoming, pkt)) return;
    receiver->keepalive_at = fp_now_ms() + 1000;
  }
  if (pkt.type == FP_ACK && pkt.ack.missing_packet_no == 1) {
    receiver->fin_acked = true;
    receiver->linger_end = fp_now_ms() + 100;
  }
  if (pkt.type == FP_PROBE) {
    if (!fp_send_probe(conn, pkt.payload_len)) return;
  }
}

static bool fp_recv(struct Fp_Receiver *receiver, int port) {
  struct Fp_Connection *conn = &receiver->conn;
  if (!fp_recv_init(receiver, port)) return false;
  struct Fp_Packet pkt_in;
  struct sockaddr_in client_addr;
  while (true) {
    int64_t now = fp_now_ms();
    if (conn->connected && now >= receiver->idle_at) {
      fprintf(stderr, "ERROR: connection timed out, no packet for 15 s!\n");
      return false;
    }
    if (receiver->fin_acked && now >= receiver->linger_end) return true;
    if (!fp_recv_send_due(receiver, now)) continue;
    uint8_t buffer[FP_MAX_LINE];
    int timeout_ms = fp_recv_timeout(receiver, now);
    if (!fp_recv_packet(buffer, conn, &pkt_in, &client_addr, timeout_ms)) continue;
    fp_recv_handle(receiver, pkt_in, client_addr);
  }
}

#endif
