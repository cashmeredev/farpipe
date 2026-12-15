#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <string.h>
#include <stdbool.h>

#define MAXLINE 65507

struct Packet
{
  uint8_t version;
  uint8_t type;
  uint8_t flags;
  uint8_t reserved;
  uint32_t conn_id;
  uint32_t sqn;
  uint32_t txn;
};

bool compare_sockaddr_in(const struct sockaddr_in *a, const struct sockaddr_in *b) {
    if (a->sin_family != b->sin_family) return false;
    if (a->sin_port != b->sin_port) return false;
    if (a->sin_addr.s_addr != b->sin_addr.s_addr) return false;
    return true;
}

int main(int argc, char **argv){

  if (argc != 2)
  {
    fprintf(stderr, "Usage: %s <port>", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[1]);
  int socketDescriptor = socket(AF_INET, SOCK_DGRAM, 0);
  socklen_t addressLength;
  char message[MAXLINE];

  struct Packet pkt = {0};
  pkt.version = 1;
  pkt.type = 2;

  struct sockaddr_in  serverAddress, clientAddress;
  serverAddress.sin_family = AF_INET;
  serverAddress.sin_addr.s_addr = INADDR_ANY;
  serverAddress.sin_port = htons(port);

  struct sockaddr_in peer = {0};
  struct Packet peer_pkt = {0};
  bool connected = false;

  bind(socketDescriptor, (struct sockaddr*)&serverAddress, sizeof(serverAddress));

  printf("\nServer Started ...\n");

  while(1){
    printf("\n");
    addressLength = sizeof(clientAddress);

    ssize_t number = recvfrom(socketDescriptor, message, MAXLINE, 0,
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
      peer = clientAddress;
      peer_pkt = syn;
      connected = true;
    }
    if (syn.version != 1 || syn.type != 1 || peer_pkt.conn_id != syn.conn_id) {
      continue;
    }
    if (!compare_sockaddr_in(&clientAddress, &peer)) {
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

    sendto(socketDescriptor, &synack, sizeof(synack), 0,
           (struct sockaddr*)&clientAddress, addressLength);
  }
  return 0;
}
