#include <stdio.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include "farpipe.h"
#include "fp_recv.h"

int main(int argc, char **argv)
{
  if (argc != 2)
  {
    fprintf(stderr, "Usage: %s <port>\n", argv[0]);
    return 1;
  }

  in_port_t port = (in_port_t)atoi(argv[1]);
  struct Fp_Receiver receiver = {0};

  // LISTEN START
  if (!fp_recv(&receiver, port)) {
    return 1;
  }
  // TODO: add `fn fp_recv_free`
  free(receiver.incoming.slots);
  // LISTEN END
  return 0;
}
