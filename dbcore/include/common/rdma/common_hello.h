//
// Created by 胡中波 on 2024/5/10.
//

#ifndef NVM_RDMA_CLIENT_COMMON_HELLO_H
#define NVM_RDMA_CLIENT_COMMON_HELLO_H 1

#include <cstdio>
#include <cstdint>
#include <libpmemobj.h>


#define HELLO_STR_SIZE 1024

struct my_root {
    int oid_num;
    PMEMoid oids[10];
};

enum lang_t {en, es};

struct hello_t {
    enum lang_t lang;
    char str[HELLO_STR_SIZE];
};

#define HELLO_STR_OFFSET offsetof(struct hello_t, str)
#define HELLO_T_SIZE (sizeof(struct hello_t))

void write_hello_str(struct hello_t *hello, enum lang_t lang);
void translate(struct hello_t *hello);
ssize_t init_hello(char *pmem_data, size_t size);

uint64_t strtoul_noerror(const char *in);

#endif //NVM_RDMA_CLIENT_COMMON_HELLO_H
