#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/random.h>

#include "farpipe.h"
#include "fp_send.h"

// TODO: read and pass stdin data
int main(int argc, char **argv)
{
  const char *host;
  in_port_t port;
  uint32_t rate = 0;
  if (argc == 3) {
    // NOTE: host is argv[1]
    host = argv[1];
    port = (in_port_t)atoi(argv[2]);
  }
  else if (argc == 5) {
    rate = (uint32_t)atoi(argv[2]);
    host = argv[3];
    port = (in_port_t)atoi(argv[4]);
  }
  else {
    fprintf(stderr, "usage: %s --rate <RATE> <host> <port> < input\n", argv[0]);
    return 1;
  }
  struct Fp_Data data;
  if (!fp_read_stdin(&data)) return 1;


  struct sockaddr_in server = {
    .sin_family = AF_INET,
    .sin_port   = htons(port),
  };

  if (inet_pton(AF_INET, host, &server.sin_addr) != 1) {
    fprintf(stderr, "invalid address: %s\n", argv[1]);
    return 1;
  }

  struct Fp_Sender sender = {0};
  sender.rate = rate;
  sender.sent = calloc(data.len / 1200 + 2, sizeof(*sender.sent));
  if (!sender.sent) {
    free(sender.sent);
    return 1;
  }

  sender.incoming.window = FP_RECV_WINDOW;
  sender.incoming.slots  = calloc(FP_RECV_WINDOW, sizeof(*sender.incoming.slots));
  if (!sender.incoming.slots) {
    free(sender.sent);
    return 1;
  }

  if (!fp_connect(&sender.conn, &server)) {
    return 1;
  }
  // CONNECT END
  // TODO: add fn to set random conn_id
  if (getrandom(&sender.conn.conn_id, sizeof(sender.conn.conn_id), 0) != (ssize_t) sizeof(sender.conn.conn_id)) {
    fprintf(stderr, "ERROR: could not set random conn_id!\n");
    return 1;
  };

  if (!fp_send(&sender, &data)) {
    free(data.buffer);
    free(sender.sent);
    free(sender.incoming.slots);
    return 1;
  }

  free(data.buffer);
  free(sender.sent);
  free(sender.incoming.slots);

  return 0;
}
