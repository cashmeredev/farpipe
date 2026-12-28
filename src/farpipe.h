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
#include "fp_packet.h"
#include "fp_conn.h"
#include "fp_recv.h"

#define FP_INITIAL_LIMIT 1024

#define FP_SYN_RETRY_FIRST_MS 250
#define FP_MAX_RETRY_MS   8000
#define FP_CONNECT_TIMEOUT_MS 10000


struct Fp_Data {
  uint8_t *buffer;
  size_t len;
};

static inline int64_t fp_now_ms(void)
{
  struct timespec ts;
  timespec_get(&ts, TIME_UTC);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static inline bool fp_read_stdin(struct Fp_Data *data)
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

static inline bool fp_send_data(
  struct Fp_Connection *conn,
  struct Fp_Data *data,
  uint32_t seq
  )
{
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
  conn->next_txn = conn->next_txn+1;
  if (seq == conn->next_seq) conn->next_seq = conn->next_seq+1;
  if (flags & FP_FIN) conn->fin_done = true;
  return true;
}

static inline bool fp_send(
  struct Fp_Connection *conn,
  struct Fp_Data *data
  )
{

  int64_t start = fp_now_ms();
  int64_t retry = FP_SYN_RETRY_FIRST_MS;
  int64_t next  = start;
  struct Fp_Packet pkt_in;
  struct Fp_Packet pkt_out = {
    .version  = FP_VERSION,
    .type     = FP_SYN,
    .conn_id  = conn->conn_id,
  };

  while (true) {

    int64_t now   = fp_now_ms();

    if (now - start >= FP_CONNECT_TIMEOUT_MS) {
      fprintf(stderr, "ERROR: connection to server timed out!\n");
      return false;
    }

    if (now >= next) {
      if (!conn->connected) {
        // send the first pkt here to recv
        if (!fp_send_packet(conn, &pkt_out, conn->peer)) {
          // NOTE: check when to break the loop
          fprintf(stderr, "ERROR: could not send data!\n");
        };
        next  = now + retry;
        retry = retry * 2;
        if (retry > FP_MAX_RETRY_MS) {
          retry = FP_MAX_RETRY_MS;
        }
      } else {
        for (uint32_t seq = conn->cum; seq < conn->next_seq; seq++) {
          fp_send_data(conn, data, seq);
        }
        next = now + 200;
      }
    }
    int64_t wake = next < start + FP_CONNECT_TIMEOUT_MS ? next : start + FP_CONNECT_TIMEOUT_MS;
    uint8_t buffer[FP_MAX_LINE];
    if (!fp_recv_packet(buffer, conn, &pkt_in, &conn->peer, (int)(wake - now))) continue;
    if (pkt_in.conn_id != conn->conn_id) continue;
    if (pkt_in.type == FP_SYNACK) {
      conn->connected = true;
      while (conn->next_seq < FP_INITIAL_LIMIT && !conn->fin_done) {
        if (!fp_send_data(conn, data, conn->next_seq)) continue;
      }
    }
    if (pkt_in.type == FP_ACK) {
      if (conn->fin_done && pkt_in.cum == conn->next_seq) return true;
      conn->cum = pkt_in.cum;
      while (conn->next_seq < FP_INITIAL_LIMIT && !conn->fin_done) {
        if (!fp_send_data(conn, data, conn->next_seq)) break;
      }
    }
  }
  return true;
}

#endif
