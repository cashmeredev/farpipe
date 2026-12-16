#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include "farpipe.h"

#define MAXLINE 65507

int main(int argc, char **argv)
{
  if (argc != 2)
  {
    fprintf(stderr, "Usage: %s <port>\n", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[1]);

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    perror("socket");
    return 1;
  }

  struct sockaddr_in serverAddress = {0};
  serverAddress.sin_family = AF_INET;
  serverAddress.sin_addr.s_addr = INADDR_ANY;
  serverAddress.sin_port = htons(port);

  if (bind(sock, (struct sockaddr*)&serverAddress, sizeof(serverAddress)) < 0) {
    perror("bind");
    return 1;
  }

  struct Fp_Connection conn = {0};
  uint8_t message[MAXLINE];

  while (1) {
    struct sockaddr_in clientAddress;
    socklen_t addressLength = sizeof(clientAddress);

    ssize_t bytes = recvfrom(sock, message, sizeof(message), 0,
                              (struct sockaddr*)&clientAddress, &addressLength);
    if (bytes < 0) {
      fprintf(stderr, "ERROR: could not receive incoming bytes.\n");
      continue;
    }

    struct Fp_Packet pkt;
    if (!fp_packet_read(message, (size_t)bytes, &pkt)) {
      continue;
    }
    if (!fp_conn_matches(&conn, &pkt, &clientAddress)) {
      continue;
    }
    if (pkt.type != FP_SYN) {
      continue;
    }

    /* only a valid SYN opens the connection */
    if (!conn.connected) {
      conn.connected = true;
      conn.conn_id = pkt.conn_id;
      conn.peer = clientAddress;
    }

    struct Fp_Packet synack = {
      .version = FP_VERSION,
      .type    = FP_SYNACK,
      .conn_id = pkt.conn_id,
    };

    uint8_t out[FP_HEADER_LEN];
    fp_packet_write(&synack, out);

    if (sendto(sock, out, sizeof(out), 0,
               (struct sockaddr*)&clientAddress, addressLength) < 0) {
      perror("sendto");
    }
  }
  return 0;
}
