//
// Created by yt on 8/22/24.
//
#include "common/nvm_lru.h"
#include "common/nvm_directory.h"
#include "nvm_cfg.h"
namespace NVMDB {

std::vector<std::shared_ptr<NVMDB::lru_cache<uint64_t, uint32_t>>> g_lrucaches;

void initialize_lru_caches(uint32_t num) {
        g_lrucaches.resize(num);
        for (size_t i = 0; i < num; i++) {
            g_lrucaches[i] = std::make_shared<NVMDB::lru_cache<uint64_t, uint32_t>>(LRU_SIZE); // 假设最大大小为3
        }
    }

} //namespace NVMDB