#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <string.h>
#include <stdbool.h>
#include "farpipe.h"

#define MAXLINE 65507

int main(int argc, char **argv){

  if (argc != 2)
  {
    fprintf(stderr, "Usage: %s <port>", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[1]);
  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  socklen_t addressLength;
  char message[MAXLINE];

  struct sockaddr_in  serverAddress, clientAddress;
  serverAddress.sin_family = AF_INET;
  serverAddress.sin_addr.s_addr = INADDR_ANY;
  serverAddress.sin_port = htons(port);

  struct Connection conn = {0};
  bool connected = false;

  bind(sock, (struct sockaddr*)&serverAddress, sizeof(serverAddress));

  printf("\nServer Started ...\n");

  while(1) {
    printf("\n");
    addressLength = sizeof(clientAddress);

    ssize_t number = recvfrom(sock, message, MAXLINE, 0,
                           (struct sockaddr*)&clientAddress, &addressLength);
    if (number < 0) {
      perror("recvfrom");
      continue;
    }

    if ((size_t)number < sizeof(struct Packet)) {
      fprintf(stderr, "short datagram: (%zd bytes) ignored\n", number);
      continue;
    }

    struct Packet syn;
    memcpy(&syn, message, sizeof(syn));

    if (!connected) {
      conn.peer = clientAddress;
      conn.packet = syn;
      connected = true;
    }
    if (syn.version != 1 || syn.type != 1 || conn.packet.conn_id != syn.conn_id) {
      continue;
    }
    if (!fp_cmp_sockaddr_in(&clientAddress, &conn.peer)) {
      continue;
    }

    struct Packet synack = {
      .version  = 1,
      .type     = 2,
      .flags    = syn.flags,
      .reserved = 0,
      .conn_id  = syn.conn_id,
      .sqn      = syn.sqn,
      .txn      = syn.txn,
    };


    printf("\n Client's Message: %s ",message);

    if(number<6)
      perror("send error");

    sendto(sock, &synack, sizeof(synack), 0,
           (struct sockaddr*)&clientAddress, addressLength);
  }
  return 0;
}
