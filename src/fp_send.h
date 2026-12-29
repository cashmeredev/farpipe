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
  struct Fp_Incoming incoming;
  uint32_t missing_packet_no;
  uint32_t next_packet_no;
  uint32_t limit;
  uint32_t rate;
  int64_t resend_at;
  int64_t send_at_us;
  uint32_t timeouts;
  struct {
    int64_t started_at;
    int64_t retry_at;
    int64_t retry_wait;
  } connect;
  struct {
    int64_t average;
    int64_t variation;
  } round_trip;
  struct {
    bool sent;
    bool acked;
  } fin;
};

struct Fp_Sent {
  size_t offset;
  size_t len;
  uint32_t send_no;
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

static int64_t fp_now_us(void)
{
  struct timespec ts;
  timespec_get(&ts, TIME_UTC);
  return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}


static bool fp_send_is_allowed(
  struct Fp_Sender *sender
  )
{
  if (sender->rate == 0) return true;
  return fp_now_us() >= sender->send_at_us;
}

static bool fp_send_data(
  struct Fp_Sender *sender,
  struct Fp_Data *data,
  uint32_t packet_no
  )
{
  struct Fp_Connection *conn = &sender->conn;
  uint8_t flags = 0;
  uint8_t *payload = (data->buffer + packet_no * 1200);
  if (packet_no * 1200 >= data->len) {
    flags = FP_FIN;
    payload = 0;
  }

  size_t len = flags ? 0 : data->len - packet_no * 1200;
  if (len > 1200) {
    len = 1200;
  }

  if (packet_no + 1 == sender->limit && !(flags & FP_FIN)) {
    flags |= FP_LIMITED;
  }

  struct Fp_Packet pkt = {
    .version     = FP_VERSION,
    .conn_id     = conn->conn_id,
    .type        = FP_DATA,
    .flags       = flags,
    .packet_no   = packet_no,
    .send_no     = conn->next_send_no,
    .payload     = payload,
    .payload_len = len,
  };
  if (!fp_send_packet(conn, &pkt, conn->peer)) return false;

  struct Fp_Sent *sent = &sender->sent[packet_no];
  sent->offset  = packet_no * 1200;
  sent->len     = len;
  sent->send_no = pkt.send_no;
  sent->sent_at = fp_now_ms();

  if (sender->rate != 0) {
    int64_t duration_us = (int64_t)((FP_HEADER_LEN + len) * 8 * 1000000 / sender->rate);
    int64_t burst_us = 1000;
    if (duration_us > burst_us) {
      burst_us = duration_us;
    }
    int64_t earliest_us = fp_now_us() - burst_us;
    if (sender->send_at_us < earliest_us) {
      sender->send_at_us = earliest_us;
    }
    sender->send_at_us += duration_us;
  }

  conn->next_send_no = conn->next_send_no+1;
  if (packet_no == sender->next_packet_no) sender->next_packet_no = sender->next_packet_no+1;
  if (flags & FP_FIN) sender->fin.sent = true;
  return true;
}


static bool fp_send_is_acked(struct Fp_Packet pkt, uint32_t packet_no) {
  if (packet_no < pkt.ack.missing_packet_no) return true;
  if (packet_no == pkt.ack.missing_packet_no) return false;
  uint32_t bit = packet_no - pkt.ack.missing_packet_no - 1;
  if (bit >= pkt.ack.bitmap_bits) return false;
  return (pkt.ack.bitmap[bit / 8] & (0x80 >> (bit % 8))) != 0;
}

static bool fp_send_is_lost(struct Fp_Sender *sender, struct Fp_Packet pkt, uint32_t packet_no) {
  if (fp_send_is_acked(pkt, packet_no)) return false;
  struct Fp_Sent *sent = &sender->sent[packet_no];
  return pkt.ack.send_no >= sent->send_no + 3;
}

// retransmission timeout
static int64_t fp_send_rto(struct Fp_Sender *sender) {
  int64_t rto = 200; // initial start value
  if (sender->round_trip.average != 0) {
    rto = sender->round_trip.average + 4 * sender->round_trip.variation + 2;
    if (rto < 200 ) rto = 200;
  }
  uint32_t doublings = sender->timeouts;
  if (doublings > 6) doublings = 6;
  rto = rto << doublings;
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
    sender->round_trip.average   = fp_now_ms() - sender->connect.started_at;
    sender->round_trip.variation = sender->round_trip.average / 2;
    while (sender->next_packet_no < sender->limit && !sender->fin.sent && fp_send_is_allowed(sender)) {
      sender->resend_at = fp_now_ms() + fp_send_rto(sender);
      if (!fp_send_data(sender, data, sender->next_packet_no)) break;
    }
  }
  if (pkt.type == FP_DATA) {
    fp_recv_data(conn, &sender->incoming, pkt);
  }
  if (pkt.type == FP_ACK) {
    if (pkt.ack.missing_packet_no > sender->next_packet_no) return;
    if (!conn->connected) {
      conn->connected   = true;
      sender->resend_at = fp_now_ms() + fp_send_rto(sender);
    }
    if (pkt.ack.send_no >= conn->next_send_no) return;

    if (sender->fin.sent && pkt.ack.missing_packet_no == sender->next_packet_no) {
      sender->fin.acked = true;
      return;
    };

    sender->missing_packet_no = pkt.ack.missing_packet_no;
    sender->limit             = pkt.ack.limit;

    for (uint32_t packet_no = sender->missing_packet_no; packet_no < sender->next_packet_no; ++packet_no) {
      if (fp_send_is_lost(sender, pkt, packet_no)) {
        fp_send_data(sender, data, packet_no);
      }
    }

    while (sender->next_packet_no < sender->limit && !sender->fin.sent && fp_send_is_allowed(sender)) {
      if (!fp_send_data(sender, data, sender->next_packet_no)) break;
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

  if (!conn->connected) {
    if (now >= sender->connect.retry_at) {
      // send the first pkt here to recv
      if (!fp_send_packet(conn, &pkt, conn->peer)) {
        // NOTE: check when to break the loop
        fprintf(stderr, "ERROR: could not send data!\n");
      };
      sender->connect.retry_at   = now + sender->connect.retry_wait;
      sender->connect.retry_wait = sender->connect.retry_wait * 2;
      if (sender->connect.retry_wait > FP_MAX_RETRY_MS) {
        sender->connect.retry_wait = FP_MAX_RETRY_MS;
      }
    }
  } else {
    if (now >= sender->resend_at) {
      if (sender->missing_packet_no < sender->next_packet_no) {
        sender->timeouts = sender->timeouts+1;
        fp_send_data(sender, data, sender->missing_packet_no);
      }
      sender->resend_at = now + fp_send_rto(sender);
    }
    while (sender->next_packet_no < sender->limit && !sender->fin.sent && fp_send_is_allowed(sender)) {
      if (!fp_send_data(sender, data, sender->next_packet_no)) break;
    }
  }
  return true;
}

static int fp_send_timeout(
  struct Fp_Sender *sender,
  int64_t now
  )
{
  int64_t wake = sender->resend_at;
  if (!sender->conn.connected) {
    int64_t give_up_at = sender->connect.started_at + FP_CONNECT_TIMEOUT_MS;
    wake = sender->connect.retry_at < give_up_at ? sender->connect.retry_at : give_up_at;
  }

  if (sender->conn.connected && sender->rate != 0 && !sender->fin.sent && sender->next_packet_no < sender->limit)
  {
    int64_t send_at_ms = sender->send_at_us / 1000;
    if (send_at_ms < wake) wake = send_at_ms;
  }

  return (int)(wake - now);
}

static bool fp_send(
  struct Fp_Sender *sender,
  struct Fp_Data *data
  )
{
  struct Fp_Connection *conn = &sender->conn;
  sender->limit              = FP_INITIAL_LIMIT;
  sender->connect.started_at = fp_now_ms();
  sender->connect.retry_wait = FP_SYN_RETRY_FIRST_MS;
  sender->connect.retry_at   = sender->connect.started_at;
  struct Fp_Packet pkt_in;

  while (true) {

    int64_t now   = fp_now_ms();

    if (now - sender->connect.started_at >= FP_CONNECT_TIMEOUT_MS && !conn->connected) {
      fprintf(stderr, "ERROR: connection to server timed out!\n");
      return false;
    }

    if (!fp_send_due(sender, data, now)) continue;
    int timeout_ms = fp_send_timeout(sender, now);
    uint8_t buffer[FP_MAX_LINE];
    if (!fp_recv_packet(buffer, conn, &pkt_in, &conn->peer, timeout_ms)) continue;
    if (pkt_in.conn_id != conn->conn_id) continue;
    fp_send_handle(sender, data, pkt_in);
    if (sender->fin.acked) return true;
  }
  return true;
}

#endif
