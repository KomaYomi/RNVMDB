//
// Created by 胡中波 on 2024/5/10.
//

#ifndef NVM_RDMA_CLIENT_COMMON_PMEM_MAP_FILE_H
#define NVM_RDMA_CLIENT_COMMON_PMEM_MAP_FILE_H 1
#include <libpmem.h>
typedef void (*persist_fn)(const void *ptr, size_t size);

struct common_mem {
    /* memory buffer */
    char *mr_ptr;
    /* size of the mapped persistent memory */
    size_t mr_size;
    /* offset of the beginning of the used persistent memory */
    size_t offset;
    /* offset of user data after the pmem signature */
    size_t data_offset;
    int is_pmem;
    persist_fn persist;

#ifdef USE_LIBPMEM2
    /* libpmem2 structure used for mapping PMem */
	struct pmem2_map *map;
#endif
};

int common_pmem_map_file(const char *path, size_t min_size, struct common_mem *mem);

void common_pmem_unmap_file(struct common_mem *mem);


#endif //NVM_RDMA_CLIENT_COMMON_PMEM_MAP_FILE_H
