//
// Created by 胡中波 on 2024/5/10.
//

#include <cstdio>
#include "common/rdma/common_pmem_map_file.h"

// 创建映射文件
int
common_pmem_map_file(const char *path, size_t min_size, struct common_mem *mem)
{
    mem->is_pmem = 0;

    // 映射文件
    mem->mr_ptr = static_cast<char *>(pmem_map_file(path, PMEM_MIN_PART, PMEM_FILE_CREATE, 0666, &mem->mr_size, &mem->is_pmem));

     // 检查映射是否错误
    if (mem->mr_ptr == NULL) {
        (void) fprintf(stderr, "pmem_map_file() for %s failed\n", path);
        return -1;
    }

    if (mem->mr_size < min_size) {
        (void) fprintf(stderr,
                       "mapped size for %s is too small (actual:%zu < expected:%zu)\n",
                       path, mem->mr_size, min_size);
        (void) pmem_unmap(mem->mr_ptr, mem->mr_size);
        return -1;
    }

    // 查看是否为持久内存
    if (!mem->is_pmem) {
        (void) fprintf(stderr, "%s is not an actual PMEM\n", path);
        (void) pmem_unmap(mem->mr_ptr, mem->mr_size);
        return -1;
    }

    if (mem->is_pmem)
        mem->persist = pmem_persist;

    return 0;
}

// 卸载映射
void
common_pmem_unmap_file(struct common_mem *mem)
{
    if (mem->is_pmem) {
        (void) pmem_unmap(mem->mr_ptr, mem->mr_size);
        mem->mr_ptr = NULL;
        mem->is_pmem = 0;
    }
}