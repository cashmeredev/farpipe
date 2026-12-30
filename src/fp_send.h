#ifndef FP_SEND_H
#define FP_SEND_H
#include <stdio.h>
#include <stdlib.h>
#include "fp_conn.h"
#include "farpipe.h"

#define FP_INITIAL_LIMIT 1024
#define FP_SYN_RETRY_FIRST_MS 250
#define FP_MAX_RETRY_MS   8000
#define FP_CONNECT_TIMEOUT_MS 10000
#define FP_FULL_PACKET (FP_HEADER_LEN + 1200)
#define FP_REMEASURE_AFTER_US 10000000
#define FP_REMEASURE_FOR_US   200000
#define FP_REMEASURE_IN_FLIGHT 4
#define FP_START_PERCENT 290
#define FP_DRAIN_PERCENT 35

enum Fp_Phase {
  FP_PHASE_START,
  FP_PHASE_DRAIN,
  FP_PHASE_PROBE,
};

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
  size_t next_offset;
  uint32_t limit;
  uint32_t rate;
  bool measure_rate;
  uint32_t in_flight;
  uint64_t delivered;
  int64_t delivered_at_us;
  int64_t delivered_sent_at_us;
  struct {
    uint64_t now;
    uint64_t before;
    int64_t started_at_us;
  } delivery_rate;
  struct {
    uint32_t step;
    int64_t started_at_us;
  } probe;
  enum Fp_Phase phase;
  struct {
    uint32_t round_end;
    uint64_t rate_before;
    uint32_t rounds_without_growth;
  } start;
  int64_t resend_at;
  int64_t probe_resend_at;
  bool probe_acked;
  uint32_t probe_tries;
  uint32_t probe_size;
  uint32_t probe_confirmed;
  uint32_t probe_failed;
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
    int64_t shortest_us;
    int64_t shortest_at_us;
  } round_trip;
  struct {
    bool active;
    int64_t started_at_us;
    int64_t shortest_us;
  } remeasure;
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
  int64_t sent_at_us;
  bool acked;
  uint64_t delivered;
  int64_t delivered_at_us;
  int64_t delivered_sent_at_us;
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


static uint64_t fp_send_best_rate(struct Fp_Sender *sender) {
  uint64_t best = sender->delivery_rate.now;
  if (sender->delivery_rate.before > best) best = sender->delivery_rate.before;
  if (best == 0) {
    best = (uint64_t)(10 * FP_FULL_PACKET * 8) * 1000000 / (uint64_t)sender->round_trip.shortest_us;
  }
  return best;
}

static uint64_t fp_send_fits_in_pipe(struct Fp_Sender *sender) {
  return fp_send_best_rate(sender) / 8 * (uint64_t)sender->round_trip.shortest_us / 1000000;
}

static uint64_t fp_send_in_flight_bytes(struct Fp_Sender *sender) {
  return (uint64_t)sender->in_flight * (FP_HEADER_LEN + sender->probe_confirmed);
}

static bool fp_send_in_flight_is_full(struct Fp_Sender *sender) {
  if (!sender->measure_rate) return false;
  if (sender->remeasure.active) return sender->in_flight >= FP_REMEASURE_IN_FLIGHT;
  uint64_t allowed = 2 * fp_send_fits_in_pipe(sender);
  if (sender->phase == FP_PHASE_START) allowed = fp_send_fits_in_pipe(sender) * FP_START_PERCENT / 100;
  if (allowed < 4 * FP_FULL_PACKET) allowed = 4 * FP_FULL_PACKET;
  return fp_send_in_flight_bytes(sender) >= allowed;
}

static bool fp_send_is_allowed(
  struct Fp_Sender *sender
  )
{
  if (fp_send_in_flight_is_full(sender)) return false;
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
  size_t offset = sender->sent[packet_no].offset;
  size_t len    = sender->sent[packet_no].len;
  if (packet_no == sender->next_packet_no) {
    offset = sender->next_offset;
    len = data->len - offset;
    if (len > sender->probe_confirmed) len = sender->probe_confirmed;
  }
  uint8_t flags = 0;
  uint8_t *payload = (data->buffer + offset);
  if (offset >= data->len) {
    flags = FP_FIN;
    payload = 0;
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
  sent->offset  = offset;
  sent->len     = len;
  sent->send_no = pkt.send_no;
  sent->sent_at = fp_now_ms();
  sent->sent_at_us      = fp_now_us();
  sent->delivered       = sender->delivered;
  sent->delivered_at_us = sender->delivered_at_us;
  sent->delivered_sent_at_us = sender->delivered_sent_at_us;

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
  if (packet_no == sender->next_packet_no) {
    sender->next_offset     += len;
    sender->next_packet_no   = sender->next_packet_no+1;
    sender->in_flight        = sender->in_flight+1;
  }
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

static uint64_t fp_send_delivery_rate(struct Fp_Sender *sender, struct Fp_Sent *sent) {
  if (sent->delivered == 0) return 0;
  int64_t elapsed_us = sender->delivered_at_us - sent->delivered_at_us;
  int64_t sending_us = sent->sent_at_us - sent->delivered_sent_at_us;
  if (sent->delivered_sent_at_us != 0 && sending_us > elapsed_us) elapsed_us = sending_us;
  if (elapsed_us <= 0) return 0;
  uint64_t bytes = sender->delivered - sent->delivered;
  return bytes * 8 * 1000000 / (uint64_t)elapsed_us;
}

static void fp_send_keep_rate(struct Fp_Sender *sender, uint64_t rate, int64_t now_us) {
  if (now_us - sender->delivery_rate.started_at_us >= 10 * sender->round_trip.shortest_us) {
    sender->delivery_rate.before        = sender->delivery_rate.now;
    sender->delivery_rate.now           = 0;
    sender->delivery_rate.started_at_us = now_us;
  }
  if (rate > sender->delivery_rate.now) sender->delivery_rate.now = rate;
}

static void fp_send_keep_round_trip(struct Fp_Sender *sender, struct Fp_Sent *sent, int64_t now_us) {
  int64_t round_trip_us = now_us - sent->sent_at_us;
  if (round_trip_us <= sender->round_trip.shortest_us) {
    sender->round_trip.shortest_us    = round_trip_us;
    sender->round_trip.shortest_at_us = now_us;
  }
  if (round_trip_us <= sender->round_trip.shortest_us + sender->round_trip.shortest_us / 8) {
    sender->round_trip.shortest_at_us = now_us;
  }
  if (sender->remeasure.started_at_us == 0) return;
  if (sent->sent_at_us < sender->remeasure.started_at_us) return;
  if (sender->remeasure.shortest_us == 0 || round_trip_us < sender->remeasure.shortest_us) {
    sender->remeasure.shortest_us = round_trip_us;
  }
}

static void fp_send_remeasure(struct Fp_Sender *sender) {
  if (!sender->measure_rate) return;
  int64_t now_us = fp_now_us();
  if (!sender->remeasure.active) {
    if (now_us - sender->round_trip.shortest_at_us < FP_REMEASURE_AFTER_US) return;
    sender->remeasure.active        = true;
    sender->remeasure.started_at_us = 0;
    sender->remeasure.shortest_us   = 0;
  }
  if (sender->remeasure.started_at_us == 0) {
    if (sender->in_flight <= FP_REMEASURE_IN_FLIGHT) sender->remeasure.started_at_us = now_us;
    return;
  }
  if (now_us - sender->remeasure.started_at_us < FP_REMEASURE_FOR_US) return;
  if (sender->remeasure.shortest_us == 0) return;
  sender->round_trip.shortest_us    = sender->remeasure.shortest_us;
  sender->round_trip.shortest_at_us = now_us;
  sender->remeasure.active          = false;
  sender->remeasure.started_at_us   = 0;
}

static void fp_send_count_delivered(struct Fp_Sender *sender, struct Fp_Packet pkt) {
  int64_t now_us = fp_now_us();
  for (uint32_t packet_no = sender->missing_packet_no; packet_no < sender->next_packet_no; ++packet_no) {
    struct Fp_Sent *sent = &sender->sent[packet_no];
    if (sent->acked) continue;
    if (!fp_send_is_acked(pkt, packet_no)) continue;
    sent->acked = true;
    sender->in_flight       = sender->in_flight-1;
    sender->delivered      += FP_HEADER_LEN + sent->len;
    sender->delivered_at_us = now_us;
    if (sent->sent_at_us > sender->delivered_sent_at_us) sender->delivered_sent_at_us = sent->sent_at_us;

    if (sent->send_no == pkt.ack.send_no) fp_send_keep_round_trip(sender, sent, now_us);

    fp_send_keep_rate(sender, fp_send_delivery_rate(sender, sent), now_us);
  }
}

static const uint32_t FP_PROBE_PERCENT[8] = {125, 75, 100, 100, 100, 100, 100, 100};

static bool fp_send_probe_step_is_over(struct Fp_Sender *sender, int64_t now_us) {
  int64_t lasted_us = now_us - sender->probe.started_at_us;
  if (FP_PROBE_PERCENT[sender->probe.step] < 100) {
    if (lasted_us >= 4 * sender->round_trip.shortest_us) return true;
    return fp_send_in_flight_bytes(sender) <= fp_send_fits_in_pipe(sender);
  }
  return lasted_us >= sender->round_trip.shortest_us;
}

static void fp_send_leave_start(struct Fp_Sender *sender, struct Fp_Packet pkt) {
  if (!sender->measure_rate) return;
  if (sender->phase == FP_PHASE_DRAIN) {
    if (fp_send_in_flight_bytes(sender) > fp_send_fits_in_pipe(sender)) return;
    sender->phase               = FP_PHASE_PROBE;
    sender->probe.started_at_us = fp_now_us();
    return;
  }
  if (sender->phase != FP_PHASE_START) return;
  if (pkt.ack.send_no < sender->start.round_end) return;
  sender->start.round_end = sender->conn.next_send_no;
  uint64_t rate = fp_send_best_rate(sender);
  if (rate >= sender->start.rate_before + sender->start.rate_before / 4) {
    sender->start.rate_before           = rate;
    sender->start.rounds_without_growth = 0;
    return;
  }
  sender->start.rounds_without_growth = sender->start.rounds_without_growth+1;
  if (sender->start.rounds_without_growth >= 3) sender->phase = FP_PHASE_DRAIN;
}

static void fp_send_set_rate(struct Fp_Sender *sender) {
  if (!sender->measure_rate) return;
  uint32_t percent = FP_START_PERCENT;
  if (sender->phase == FP_PHASE_DRAIN) percent = FP_DRAIN_PERCENT;
  if (sender->phase == FP_PHASE_PROBE) {
    int64_t now_us = fp_now_us();
    if (fp_send_probe_step_is_over(sender, now_us)) {
      sender->probe.step          = (sender->probe.step + 1) % 8;
      sender->probe.started_at_us = now_us;
    }
    percent = FP_PROBE_PERCENT[sender->probe.step];
  }
  sender->rate = (uint32_t)(fp_send_best_rate(sender) * percent / 100);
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

static bool fp_send_search_is_over(
  struct Fp_Sender *sender
  )
{
  return sender->probe_failed - 1 - sender->probe_confirmed < 8;
}

static bool fp_send_try_handle(
  struct Fp_Sender *sender
  )
{
  struct Fp_Connection *conn = &sender->conn;

  struct Fp_Packet pkt_probe = {
    .version   = FP_VERSION,
    .type      = FP_PROBE,
    .conn_id   = conn->conn_id,
    .packet_no = sender->probe_size,
  };

  if (!fp_send_packet(conn, &pkt_probe, conn->peer)) return false;
  sender->probe_tries = sender->probe_tries+1;

  int64_t wait_ms = 2 * sender->round_trip.average + 2;
  if (wait_ms < 100) wait_ms = 100;
  sender->probe_resend_at = fp_now_ms() + wait_ms;
  return true;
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
    if (!fp_send_try_handle(sender)) return;
    sender->round_trip.shortest_us = sender->round_trip.average > 0 ? sender->round_trip.average * 1000 : 1000;
    sender->round_trip.shortest_at_us = fp_now_us();
    sender->delivered_at_us      = fp_now_us();
    fp_send_set_rate(sender);
    while (sender->next_packet_no < sender->limit && !sender->fin.sent && fp_send_is_allowed(sender)) {
      sender->resend_at = fp_now_ms() + fp_send_rto(sender);
      if (!fp_send_data(sender, data, sender->next_packet_no)) break;
    }
  }

  if (pkt.type == FP_DATA) {
    fp_recv_data(conn, &sender->incoming, pkt);
  }
  if (pkt.type == FP_PROBE) {
    if (!fp_send_probe(conn, pkt.payload_len)) return;
  }
  if (pkt.type == FP_PROBE_ACK) {
    if (pkt.packet_no == sender->probe_size) {
      sender->probe_acked = true;
      sender->probe_confirmed = sender->probe_size;
      if (sender->probe_failed != 0 && !fp_send_search_is_over(sender)) {
        sender->probe_size = (sender->probe_confirmed + sender->probe_failed) / 2;
        sender->probe_tries = 0;
        sender->probe_acked = false;
        if (!fp_send_try_handle(sender)) return;
      }
    }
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

    uint64_t delivered_before = sender->delivered;
    fp_send_count_delivered(sender, pkt);
    if (sender->delivered > delivered_before) {
      sender->timeouts  = 0;
      sender->resend_at = fp_now_ms() + fp_send_rto(sender);
    }
    fp_send_remeasure(sender);
    fp_send_leave_start(sender, pkt);
    fp_send_set_rate(sender);
    sender->missing_packet_no = pkt.ack.missing_packet_no;
    if (pkt.ack.limit > sender->limit) sender->limit = pkt.ack.limit;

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
        if (sender->timeouts >= 3 && sender->probe_confirmed > 1200) sender->probe_confirmed = 1200;
        sender->delivered_at_us      = fp_now_us();
        sender->delivered_sent_at_us = sender->delivered_at_us;
        fp_send_data(sender, data, sender->missing_packet_no);
      }
      sender->resend_at = now + fp_send_rto(sender);
    }
    if (!sender->probe_acked && now >= sender->probe_resend_at) {
      if (sender->probe_tries == 3) {
        sender->probe_failed = sender->probe_size;
        sender->probe_size   = (sender->probe_confirmed + sender->probe_failed) / 2;
        sender->probe_tries  = 0;
        if (fp_send_search_is_over(sender)) sender->probe_acked = true;
      }
      if (!sender->probe_acked) fp_send_try_handle(sender);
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

  if (sender->conn.connected && !sender->probe_acked && sender->probe_resend_at < wake) {
    wake = sender->probe_resend_at;
  }

  if (sender->conn.connected && sender->rate != 0 && !sender->fin.sent && sender->next_packet_no < sender->limit
      && !fp_send_in_flight_is_full(sender))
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
  sender->measure_rate       = sender->rate == 0;
  sender->connect.started_at = fp_now_ms();
  sender->probe_confirmed    = 1200;
  sender->probe_size         = FP_MAX_PAYLOAD;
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
