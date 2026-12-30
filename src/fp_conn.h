#ifndef FP_CONN_H
#define FP_CONN_H
#include <stdio.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <poll.h>
#include "fp_packet.h"

struct Fp_Connection
{
  bool connected;
  uint32_t conn_id;
  struct sockaddr_in peer;
  int socket;
  uint32_t next_send_no;
};

static inline bool fp_cmp_sockaddr_in(const struct sockaddr_in *a, const struct sockaddr_in *b)
{
  if (a->sin_family != b->sin_family) return false;
  if (a->sin_port != b->sin_port) return false;
  if (a->sin_addr.s_addr != b->sin_addr.s_addr) return false;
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

  int pmtu = IP_PMTUDISC_PROBE;
  if (setsockopt(sock, IPPROTO_IP, IP_MTU_DISCOVER, &pmtu, sizeof(pmtu)) < 0) {
    fprintf(stderr, "ERROR: could not set the don't fragment bit!\n");
    return false;
  }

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
  size_t len = FP_HEADER_LEN;
  fp_packet_write(pkt, data);
  if (pkt->type == FP_DATA) {
    memcpy(data + FP_HEADER_LEN, pkt->payload, pkt->payload_len);
    len = FP_HEADER_LEN + pkt->payload_len;
  }
  if (pkt->type == FP_PROBE) {
    memset(data + FP_HEADER_LEN, 0, pkt->packet_no);
    len = FP_HEADER_LEN + pkt->packet_no;
  }
  if (pkt->type == FP_ACK) {
    memcpy(data + 36, pkt->ack.bitmap, pkt->ack.bitmap_bits / 8);
    len = 36 + pkt->ack.bitmap_bits / 8;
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

#endif
