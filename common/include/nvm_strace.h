#ifndef NVMDB_STRACE_H
#define NVMDB_STRACE_H

#include <sys/sdt.h>

#define STRACE_NARG_(_0, _1, _2, _3, _4, _5, _6, _7, _8, _9, N, ...) N

#define STRACE_NARG(...) STRACE_NARG_(__VA_ARGS__, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0)

#define STRACE_N(provider, name, N, ...) _SDT_PROBE(provider, name, N, (__VA_ARGS__))

#define STRACE(provider, name, ...) STRACE_N(provider, name, STRACE_NARG(0, ##__VA_ARGS__), ##__VA_ARGS__)

#endif