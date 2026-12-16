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
  struct Fp_Connection conn = {0};

  // LISTEN START
  if (!fp_listen(&conn, port)) {
    return 1;
  }
  // LISTEN END
  return 0;
}
