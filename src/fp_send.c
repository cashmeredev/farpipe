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
  if (argc != 3) {
    // NOTE: host is argv[1]
    fprintf(stderr, "usage: %s <host> <port> < input\n", argv[0]);
    return 1;
  }
  struct Fp_Data data;
  if (!fp_read_stdin(&data)) return 1;

  in_port_t port = (in_port_t)atoi(argv[2]);

  struct sockaddr_in server = {
    .sin_family = AF_INET,
    .sin_port   = htons(port),
  };

  if (inet_pton(AF_INET, argv[1], &server.sin_addr) != 1) {
    fprintf(stderr, "invalid address: %s\n", argv[1]);
    return 1;
  }

  struct Fp_Connection conn = {0};
  if (!fp_connect(&conn, &server)) {
    return 1;
  }
  // CONNECT END
  // TODO: add fn to set random conn_id
  if (getrandom(&conn.conn_id, sizeof(conn.conn_id), 0) != (ssize_t) sizeof(conn.conn_id)) {
    fprintf(stderr, "ERROR: could not set random conn_id!\n");
    return 1;
  };

  fp_send(&conn, &data);
  free(data.buffer);

  return 0;
}
