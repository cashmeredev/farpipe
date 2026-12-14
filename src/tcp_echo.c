#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <poll.h>

static const int MAX_PENDING = 5;
#define MAX_CONNS 256

void handle_tcp_connection(int sock)
{
  char buffer[BUFSIZ];

  ssize_t bytes_received = recv(sock, buffer, BUFSIZ, 0);
  if (bytes_received < 0) {
    fprintf(stderr, "could not handle_tcp_connection\n");
    close(sock);
    return;
  }
  while (bytes_received > 0) {
    ssize_t bytes_sent = send(sock, buffer, (size_t)bytes_received, 0);
    if (bytes_sent < 0)  {
      fprintf(stderr, "could not echo the receivers message\n");
      close(sock);
      return;
    }
    bytes_received = recv(sock, buffer, BUFSIZ, 0);
    if (bytes_received < 0) {
      fprintf(stderr, "could not receive the message\n");
      close(sock);
      return;
    }
  }
  close(sock);
}

int main(int argc, char *argv[])
{
  if (argc != 2)
  {
    fprintf(stderr, "Usage: %s <port>", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[1]);

  int sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
  if (sock < 0) {
    fprintf(stderr, "could not create socket\n");
    return 1;
  }

  struct sockaddr_in addr = {
    .sin_family = AF_INET,
    .sin_addr.s_addr = htonl(INADDR_ANY),
    .sin_port = htons(port),
  };

  if (bind(sock, (struct sockaddr*) &addr, sizeof(addr)) < 0) {
    fprintf(stderr, "could not bind address\n");
    return 1;
  }

  if (listen(sock, MAX_PENDING) < 0) {
    fprintf(stderr, "could not listen to address\n");
    return 1;
  }

  // run forever
  struct pollfd fds[MAX_CONNS];
  fds[0].fd = sock;
  fds[0].events = POLLIN;
  nfds_t v = 1;
  for (;;) {
    int ret = poll(fds, v, -1);
    if (ret < 0) {
      return 1;
    }
    if (fds[0].revents & POLLIN) {

      struct sockaddr_in client_addr;

      // set length of client socket address
      socklen_t client_addr_len = sizeof(client_addr);

      int client_sock = accept(sock, (struct sockaddr*) &client_addr, &client_addr_len);

      if (client_sock < 0) {
        fprintf(stderr, "could not accept incoming client client connection\n");
        return 1;
      }

      // client_sock is connected to a client!

      char client_name[INET_ADDRSTRLEN];
      if (inet_ntop(AF_INET, &client_addr.sin_addr.s_addr,
                    client_name, sizeof(client_name)) != NULL) {
        printf("Handling client %s/%d\n", client_name, ntohs(client_addr.sin_port));
      }
      else {
        puts("Unable to get client address");
      }
      handle_tcp_connection(client_sock);
    }
  }

  return 0;
}
