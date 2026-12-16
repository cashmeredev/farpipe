#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include "farpipe.h"

#define MAXLINE 65507

int main(int argc, char **argv)
{
  if (argc != 3)
  {
    fprintf(stderr, "Usage: %s <host> <port>\n", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[2]);

  struct sockaddr_in serverAddress = {0};
  serverAddress.sin_family = AF_INET;
  serverAddress.sin_port = htons(port);
  if (inet_pton(AF_INET, argv[1], &serverAddress.sin_addr) != 1) {
    fprintf(stderr, "invalid address: %s\n", argv[1]);
    return 1;
  }

  int sock = socket(AF_INET, SOCK_DGRAM, 0);
  if (sock < 0) {
    perror("socket");
    return 1;
  }

  if (connect(sock, (struct sockaddr *)&serverAddress, sizeof(serverAddress)) < 0) {
    perror("connect");
    return 1;
  }

  close(sock);
  return 0;
}
