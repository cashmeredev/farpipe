#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>
#include <sys/random.h>
#include <errno.h>

#include "farpipe.h"

#define MAXLINE 65507

#define SYN_RETRY_FIRST_MS 250
#define SYN_RETRY_MAX_MS   8000
#define CONNECT_TIMEOUT_MS 10000

static int64_t now_ms(void)
{
  struct timespec ts;
  timespec_get(&ts, TIME_UTC);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int main(int argc, char **argv)
{
  if (argc != 3) {
    fprintf(stderr, "usage: %s <host> <port>\n", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[2]);

  struct sockaddr_in server = {
    .sin_family = AF_INET,
    .sin_port   = htons(port),
  };

  if (inet_pton(AF_INET, argv[1], &server.sin_addr) != 1) {
    fprintf(stderr, "invalid address: %s\n", argv[1]);
    return 1;
  }

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    fprintf(stderr, "ERROR: could not create to socket!\n");
    return 1;
  }

  if (connect(sock, (struct sockaddr *) &server, sizeof(server)) < 0) {
    fprintf(stderr, "ERROR: could not establish connection to server!\n");
    return 1;
  }

  // TODO: add fn to set random conn_id
  struct Fp_Connection conn = {0};
  if (getrandom(&conn.conn_id, sizeof(conn.conn_id), 0) != (ssize_t) sizeof(conn.conn_id)) {
    fprintf(stderr, "ERROR: could not set random conn_id!\n");
    return 1;
  };
  conn.peer = server;

  struct Fp_Packet syn = {
    .version  = FP_VERSION,
    .type    = FP_SYN,
    .conn_id = conn.conn_id,
  };
  uint8_t syn_data[FP_HEADER_LEN];
  fp_packet_write(&syn, syn_data);

  int64_t start = now_ms();
  int64_t retry_in = SYN_RETRY_FIRST_MS;
  int64_t next_syn = start;
  /* uint8_t message[MAXLINE]; */

  while (!conn.connected) {
    int64_t now = now_ms();

    if (now - start >= CONNECT_TIMEOUT_MS) {
      fprintf(stderr, "ERROR: no response from server!\n");
      return 1;
    }

    if (now >= next_syn) {
      // TODO: fp_socket_send
      if (send(sock, syn_data, sizeof(syn_data), 0) && errno != ECONNREFUSED) {
        fprintf(stderr, "ERROR: could not send data!\n");
      };
      next_syn = now + retry_in;
      retry_in = retry_in * 2;
      if (retry_in > SYN_RETRY_MAX_MS) {
        retry_in = SYN_RETRY_MAX_MS;
      }
    }
  }

  return 0;
}
