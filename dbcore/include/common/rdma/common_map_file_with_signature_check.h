//
// Created by 胡中波 on 2024/5/10.
//

#ifndef NVM_RDMA_CLIENT_COMMON_MAP_FILE_WITH_SIGNATURE_CHECK_H
#define NVM_RDMA_CLIENT_COMMON_MAP_FILE_WITH_SIGNATURE_CHECK_H

#include "common_pmem_map_file.h"

typedef ssize_t (*common_init_func_t)(char *pmem_data, size_t size);

int common_pmem_map_file_with_signature_check(const char *path, size_t size, struct common_mem *mem,
                                              common_init_func_t init_pmem);


#endif //NVM_RDMA_CLIENT_COMMON_MAP_FILE_WITH_SIGNATURE_CHECK_H
