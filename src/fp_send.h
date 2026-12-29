#ifndef FP_SEND_H
#define FP_SEND_H
#include <stdio.h>
#include <stdlib.h>
#include "fp_conn.h"

#define FP_INITIAL_LIMIT 1024
#define FP_SYN_RETRY_FIRST_MS 250
#define FP_MAX_RETRY_MS   8000
#define FP_CONNECT_TIMEOUT_MS 10000

struct Fp_Data {
  uint8_t *buffer;
  size_t len;
};

struct Fp_Sender {
  struct Fp_Connection conn;
  struct Fp_Sent *sent;
  uint32_t cum;
  uint32_t next_seq;
  bool fin_done;
  bool fin_acked;
  int64_t next;
  int64_t retry;
  int64_t start;
  // smoothed round trip time
  int64_t srtt;
  // round trip time variation
  int64_t rttvar;
};

struct Fp_Sent {
  size_t offset;
  size_t len;
  uint32_t txn;
  int64_t sent_at;
  bool acked;
};

static bool fp_read_stdin(struct Fp_Data *data)
{
  size_t cap = FP_MAX_PAYLOAD;
  size_t len = 0;
  uint8_t *buffer = malloc(cap);
  if (!buffer) return false;

  while (true) {
    if (len == cap) {
      uint8_t *bigger = realloc(buffer, cap * 2);
      if (!bigger) {
        free(buffer);
        return false;
      }
      buffer = bigger;
      cap = cap * 2;
    }

    ssize_t bytes = read(STDIN_FILENO, buffer + len, cap - len);
    if (bytes < 0) {
      free(buffer);
      return false;
    }
    if (bytes == 0) break;
    len += (size_t)bytes;
  }

  data->buffer = buffer;
  data->len = len;
  return true;
}

static bool fp_send_data(
  struct Fp_Sender *sender,
  struct Fp_Data *data,
  uint32_t seq
  )
{
  struct Fp_Connection *conn = &sender->conn;
  uint8_t flags = 0;
  uint8_t *payload = (data->buffer + seq * 1200);
  if (seq * 1200 >= data->len) {
    flags = FP_FIN;
    payload = 0;
  }

  size_t len = flags ? 0 : data->len - seq * 1200;
  if (len > 1200) {
    len = 1200;
  }

  struct Fp_Packet pkt = {
    .version     = FP_VERSION,
    .conn_id     = conn->conn_id,
    .type        = FP_DATA,
    .flags       = flags,
    .seq         = seq,
    .txn         = conn->next_txn,
    .payload     = payload,
    .payload_len = len,
  };
  if (!fp_send_packet(conn, &pkt, conn->peer)) return false;

  struct Fp_Sent *sent = &sender->sent[seq];
  sent->offset  = seq * 1200;
  sent->len     = len;
  sent->txn     = pkt.txn;
  sent->sent_at = fp_now_ms();

  conn->next_txn = conn->next_txn+1;
  if (seq == sender->next_seq) sender->next_seq = sender->next_seq+1;
  if (flags & FP_FIN) sender->fin_done = true;
  return true;
}

// retransmission timeout
static int64_t fp_send_rto(struct Fp_Sender *sender) {
  if (sender->srtt == 0) return 200;
  int64_t rto = sender->srtt + 4 * sender->rttvar + 2;
  if (rto < 200) return 200;
  return rto;
}

static void fp_send_handle(
  struct Fp_Sender *sender,
  struct Fp_Data *data,
  struct Fp_Packet pkt
  )
{
  struct Fp_Connection *conn = &sender->conn;

  if (pkt.type == FP_SYNACK) {
    conn->connected = true;
    sender->srtt    = fp_now_ms() - sender->start;
    sender->rttvar  = sender->srtt / 2;
    while (sender->next_seq < FP_INITIAL_LIMIT && !sender->fin_done) {
      sender->next = fp_now_ms() + fp_send_rto(sender);
      if (!fp_send_data(sender, data, sender->next_seq)) break;
    }
  }
  if (pkt.type == FP_ACK) {
    conn->connected = true;
    if (sender->fin_done && pkt.cum == sender->next_seq) {
      sender->fin_acked = true;
      return;
    };
    sender->cum = pkt.cum;
    while (sender->next_seq < FP_INITIAL_LIMIT && !sender->fin_done) {
      if (!fp_send_data(sender, data, sender->next_seq)) break;
    }
  }
  return;
}

static bool fp_send_due(
  struct Fp_Sender *sender,
  struct Fp_Data *data,
  int64_t now
  )
{
  struct Fp_Connection *conn = &sender->conn;
  struct Fp_Packet pkt = {
    .version  = FP_VERSION,
    .type     = FP_SYN,
    .conn_id  = conn->conn_id,
  };

  if (now >= sender->next) {
    if (!conn->connected) {
      // send the first pkt here to recv
      if (!fp_send_packet(conn, &pkt, conn->peer)) {
        // NOTE: check when to break the loop
        fprintf(stderr, "ERROR: could not send data!\n");
      };
      sender->next  = now + sender->retry;
      sender->retry = sender->retry * 2;
      if (sender->retry > FP_MAX_RETRY_MS) {
        sender->retry = FP_MAX_RETRY_MS;
      }
    } else {
      if (sender->cum < sender->next_seq) {
        fp_send_data(sender, data, sender->cum);
      }
      sender->next = now + fp_send_rto(sender);
    }
  }
  return true;
}

static int fp_send_timeout(
  struct Fp_Sender *sender,
  int64_t now
  )
{
  int64_t wake = sender->next < sender->start + FP_CONNECT_TIMEOUT_MS ? sender->next : sender->start + FP_CONNECT_TIMEOUT_MS;
  return (int)(wake - now);
}

static bool fp_send(
  struct Fp_Sender *sender,
  struct Fp_Data *data
  )
{
  struct Fp_Connection *conn = &sender->conn;
  sender->start = fp_now_ms();
  sender->retry = FP_SYN_RETRY_FIRST_MS;
  sender->next  = sender->start;
  struct Fp_Packet pkt_in;

  while (true) {

    int64_t now   = fp_now_ms();

    if (now - sender->start >= FP_CONNECT_TIMEOUT_MS && !conn->connected) {
      fprintf(stderr, "ERROR: connection to server timed out!\n");
      return false;
    }

    if (!fp_send_due(sender, data, now)) continue;
    int timeout_ms = fp_send_timeout(sender, now);
    uint8_t buffer[FP_MAX_LINE];
    if (!fp_recv_packet(buffer, conn, &pkt_in, &conn->peer, timeout_ms)) continue;
    if (pkt_in.conn_id != conn->conn_id) continue;
    fp_send_handle(sender, data, pkt_in);
    if (sender->fin_acked) return true;
  }
  return true;
}

#endif
