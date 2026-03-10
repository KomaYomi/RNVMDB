//
// Created by 胡中波 on 2024/5/10.
//

#include <cstdio>
#include <cstring>
#include <cerrno>
#include <cstdlib>
#include <climits>
#include "common/rdma/common_hello.h"

static const char *hello_str[] = {
        [en] = "Hello world!",
        [es] = "¡Hola Mundo!"
};

#define LANG_NUM	(sizeof(hello_str) / sizeof(hello_str[0]))

void
write_hello_str(struct hello_t *hello, enum lang_t lang)
{
    hello->lang = lang;
    strncpy(hello->str, hello_str[hello->lang], HELLO_STR_SIZE - 1);
    hello->str[HELLO_STR_SIZE - 1] = '\0';
}

void
translate(struct hello_t *hello)
{
    printf("translating...\n");
    enum lang_t lang = (enum lang_t)((hello->lang + 1) % LANG_NUM);
    write_hello_str(hello, lang);
}

ssize_t
init_hello(char *pmem_data, size_t size)
{
    if (size < HELLO_T_SIZE) {
        (void) fprintf(stderr, "PMem has too small size (%zu < %zu)\n",
                       size, HELLO_T_SIZE);
        return -1;
    }

    write_hello_str((struct hello_t *)pmem_data, en);

    return HELLO_T_SIZE;
}

// 将字符串数字安全的转化为uint_64类型
uint64_t
strtoul_noerror(const char *in)
{
    uint64_t out = strtoul(in, NULL, 10);
    if (out == ULONG_MAX && errno == ERANGE) {
        (void) fprintf(stderr, "strtoul(%s) overflowed\n", in);
        exit(-1);
    }
    return out;
}