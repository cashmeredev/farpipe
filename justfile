CC := "clang"
CFLAGS := "-Wall -Wextra -O2 -Wpedantic -Wshadow -Wconversion -Wformat=2 -Wvla -std=c11 -Werror -g -fsanitize=address"
SRC := "src/farpipe.h"
FPT := env_var("HOME") / "farpipe-testsuite/fpt"
PROGRAMS := "tcp_echo udp_echo fp_receiver fp_send"

build:
    mkdir -p build
    for program in {{PROGRAMS}}; do {{CC}} {{CFLAGS}} src/$program.c -o build/$program || exit 1; done

test *cases: build
    {{FPT}} run {{cases}}

next *case: build
    {{FPT}} next {{case}}

clean:
    rm -rf build reports
