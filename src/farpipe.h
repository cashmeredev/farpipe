#ifndef FARPIPE_H
#define FARPIPE_H
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <poll.h>
#include <time.h>
#include <errno.h>
#include <unistd.h>
#include "fp_packet.h"
#include "fp_conn.h"

struct Fp_Slot {
  size_t len;
  bool   used;
  bool   fin;
  uint8_t buffer[FP_MAX_PAYLOAD];
};

struct Fp_Incoming {
  struct Fp_Slot *slots;
  uint32_t missing_packet_no;
  uint32_t highest_send_no;
  uint32_t highest_packet_no;
  bool fin_done;
};

static int64_t fp_now_ms(void)
{
  struct timespec ts;
  timespec_get(&ts, TIME_UTC);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}
#endif
