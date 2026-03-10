
#ifndef LRU_TEST_LRU_HASHMAP_H
#define LRU_TEST_LRU_HASHMAP_H

#include <unordered_map>
#include <list>
#include <mutex>
#include <cstddef>
#include <stdexcept>
#include <functional>
#include <memory>
#include <iostream>
#include <fstream>
#include <chrono>
#include <vector>
namespace NVMDB {

template<typename key_t, typename value_t>
class lru_cache {
public:
    typedef typename std::pair<key_t, value_t> key_value_pair_t;
    typedef typename std::list<key_value_pair_t>::iterator list_iterator_t;

    lru_cache(size_t max_size) :
          _max_size(max_size) {
    }
    std::mutex& get_mutex() {
        return _mutex;
    }

    void lock_cache() {
        _mutex.lock();
    }

    void unlock_cache() {
        _mutex.unlock();
    }

    void put( key_t& key,  value_t& value) {
        auto it = _cache_items_map.find(key);
        _cache_items_list.push_front(key_value_pair_t(key, value));
        if (it != _cache_items_map.end()) {
            _cache_items_list.erase(it->second);
            _cache_items_map.erase(it);
        }
        _cache_items_map[key] = _cache_items_list.begin();
        // if (_cache_items_map.size() > _max_size) {
        //     auto last = _cache_items_list.end();
        //     last--;
        //     _cache_items_map.erase(last->first);
        //     _cache_items_list.pop_back();
        // }
    }

  // 移动到头部操作
    void move_to_head(key_t& key) {
        auto it = _cache_items_map.find(key);
        if (it == _cache_items_map.end()) {
            throw std::range_error("There is no such key in cache");
        } else {
            _cache_items_list.splice(_cache_items_list.begin(), _cache_items_list, it->second);
        }
    }

    // 移除末尾操作
    void remove_last() {
        if (_cache_items_list.empty()) {
            throw std::range_error("Cache is empty");
        } else {
            auto last = _cache_items_list.end();
            last--;
            _cache_items_map.erase(last->first);
            _cache_items_list.pop_back();
        }
    }

    value_t& get( key_t& key) {
        auto it = _cache_items_map.find(key);
        if (it == _cache_items_map.end()) {
            throw std::range_error("There is no such key in cache");
        } else {
            _cache_items_list.splice(_cache_items_list.begin(), _cache_items_list, it->second);
            value_t& val = it->second->second;
            return val;
        }
    }

    bool exists( key_t& key)  {
        bool result = _cache_items_map.find(key) != _cache_items_map.end();
        return result;
    }

    size_t size()  {
        size_t result = _cache_items_map.size();
        return result;
    }

    size_t max_size()  {
        return _max_size;
    }

    uint64_t combine_uint32(uint32_t a, uint32_t b) {
        return ((uint64_t)a << 32) | b;
    }

    uint32_t Get_tableId(uint64_t combined) {
        uint32_t a = (uint32_t)(combined >> 32);
        return a;
    }

    uint32_t Get_extentId(uint64_t combined) {
        uint32_t b = (uint32_t)(combined & 0xFFFFFFFF);
        return b;
    }

    key_value_pair_t get_last() {
        if (_cache_items_list.empty()) {
            throw std::range_error("Cache is empty");
        }
        auto last = _cache_items_list.end();
        last--;
        return *last;
    }

private:
    mutable std::mutex _mutex; 
    std::list<key_value_pair_t> _cache_items_list;
    std::unordered_map<key_t, list_iterator_t> _cache_items_map;
    size_t _max_size;
};

extern std::vector<std::shared_ptr<NVMDB::lru_cache<uint64_t, uint32_t>>> g_lrucaches;

extern void initialize_lru_caches(uint32_t num);
} //namespace NVMDB

#endif 