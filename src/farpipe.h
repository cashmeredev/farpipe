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

#define FP_VERSION    1
#define FP_SYN        1
#define FP_SYNACK     2
#define FP_DATA       3
#define FP_ACK        4
#define FP_FIN        1
#define FP_HEADER_LEN 16
#define FP_MAX_LINE   65507
#define FP_MAX_PAYLOAD 1456
#define FP_INITIAL_LIMIT 1024

#define FP_SYN_RETRY_FIRST_MS 250
#define FP_MAX_RETRY_MS   8000
#define FP_CONNECT_TIMEOUT_MS 10000

struct Fp_Packet
{
  uint8_t version;
  uint8_t type;
  uint8_t flags;
  uint8_t reserved;
  uint32_t conn_id;
  uint32_t seq;
  uint32_t txn;
  uint32_t cum;
  uint32_t limit;
  uint32_t ack_txn;
  uint32_t ack_delay;
  uint8_t nbits;
  const uint8_t *payload;
  size_t payload_len;
};

struct Fp_Slot {
  size_t len;
  bool   used;
  bool   fin;
  uint8_t buffer[FP_MAX_PAYLOAD];
};

struct Fp_Connection
{
  bool connected;
  uint32_t conn_id;
  struct sockaddr_in peer;
  int socket;
  uint32_t cum;
  uint32_t max_txn;
  uint32_t fin_done;
  uint32_t next_txn;
  uint32_t next_seq;
  struct Fp_Slot *slots;
};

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
static inline void fp_packet_write(const struct Fp_Packet *pkt, uint8_t *data)
{
  data[0] = pkt->version;
  data[1] = pkt->type;
  data[2] = pkt->flags;
  data[3] = pkt->reserved;
  // NOTE: this is for nbits, change later!!
  data[32] = 0;
  data[33] = 0;
  data[34] = 0;
  data[35] = 0;
  fp_put32(data + 4, pkt->conn_id);
  fp_put32(data + 8, pkt->seq);
  fp_put32(data + 12, pkt->txn);
  fp_put32(data + 16, pkt->cum);
  fp_put32(data + 20, pkt->limit);
  fp_put32(data + 24, pkt->ack_txn);
  fp_put32(data + 28, pkt->ack_delay);
}

/* 16 header bytes of the datagram -> struct Fp_Packet; false if too short or wrong version */
static inline bool fp_packet_read(const uint8_t *buffer, size_t len, struct Fp_Packet *pkt)
{
  if (len < FP_HEADER_LEN) return false;

  pkt->version      = buffer[0];
  pkt->type         = buffer[1];
  pkt->flags        = buffer[2];
  pkt->reserved     = buffer[3];
  pkt->conn_id      = fp_get32(buffer + 4);
  pkt->seq          = fp_get32(buffer + 8);
  pkt->txn          = fp_get32(buffer + 12);
  pkt->cum          = fp_get32(buffer + 16);
  pkt->payload      = buffer + FP_HEADER_LEN;
  pkt->payload_len  = len - FP_HEADER_LEN;

  if (pkt->version != FP_VERSION) return false;
  return true;
}

static inline bool fp_connect(
  struct Fp_Connection *conn,
  struct sockaddr_in *server
  ) {
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    fprintf(stderr, "ERROR: could not create to socket!\n");
    return false;
  }
  conn->socket = sock;

  if (connect(conn->socket, (struct sockaddr *) server, sizeof(*server)) < 0) {
    fprintf(stderr, "ERROR: could not establish connection to server!\n");
    return false;
  }
  conn->peer = *server;
  return true;
}

static inline bool fp_send_packet(
  struct Fp_Connection *conn,
  struct Fp_Packet *pkt,
  struct sockaddr_in client_addr
  ) {

  uint8_t data[FP_HEADER_LEN + FP_MAX_PAYLOAD];
  size_t len = 36;
  fp_packet_write(pkt, data);
  if (pkt->type == FP_DATA) {
    memcpy(data + FP_HEADER_LEN, pkt->payload, pkt->payload_len);
    len = FP_HEADER_LEN + pkt->payload_len;
  }
  if (sendto(conn->socket, data, len, 0,
             (struct sockaddr*)&client_addr, sizeof(client_addr)) < 0) {
    perror("sendto");
    return false;
  }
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

static inline bool fp_recv_packet(
  uint8_t *buffer,
  struct Fp_Connection *conn,
  struct Fp_Packet *pkt,
  struct sockaddr_in *from,
  int timeout_ms
  ) {

  struct pollfd pfd = { .fd = conn->socket, .events = POLLIN };
  if (poll(&pfd, 1, timeout_ms) <= 0) {
    return false;
  }

  /* uint8_t buffer[FP_MAX_LINE]; */
  socklen_t addressLength = sizeof(*from);

  ssize_t bytes = recvfrom(conn->socket, buffer, FP_MAX_LINE, 0,
                           (struct sockaddr*)from, &addressLength);
  if (bytes < 0) {
    fprintf(stderr, "ERROR: could not receive incoming bytes.\n");
    return false;
  }
  if (bytes > FP_MAX_PAYLOAD + FP_HEADER_LEN) {
    return false;
  }

  if (!fp_packet_read(buffer, (size_t)bytes, pkt)) {
    return false;
  }
  if (!fp_conn_matches(conn, pkt, from)) {
    return false;
  }
  return true;
}

static inline void fp_conn_open(
  struct Fp_Connection *conn,
  struct Fp_Packet *pkt,
  struct sockaddr_in client_addr
  )
{
  conn->connected = true;
  conn->conn_id   = pkt->conn_id;
  conn->peer      = client_addr;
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
