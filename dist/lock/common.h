//
// Created by Pauli on 2024/7/29.
//

#ifndef COMMON_H
#define COMMON_H
#include <mutex>
#include <iostream>
#include <atomic>
#include <thread>
#include "nvm_cfg.h"

extern std::mutex coutMutex;
extern std::chrono::time_point<std::chrono::system_clock> globalStartTime;

#define WAIT_TIME_MS 100
#define INFINTE_TIME 0xFFFFFFFFFFFFFFFF
#define WAIT_TIME_WHEN_MIG 200      // 遇到迁移时的每轮查询等待时间
#define MAX_WAIT_TIME_MS 3000
#define EXTENT_MAX_WAIT_TIME 1000000
#define USE_DEBUG 1
#define ROWS_PER_NODE 500
#define EXTENTS_PER_NODE (512 * 1024)
#define MAX_EXTENTS (512 * 1024)
#define ROWS_PER_EXTENT (ROWS_PER_NODE / EXTENTS_PER_NODE)
#define NODES 2
#define ROWS_PER_TH 200       // 事务模拟线程中每个线程请求的数据数量
#define TASKS 0x7fffffff      // 每个事务模拟线程执行的事务数量
#define MAX_DELAY_TIME_MS 50  // 同一事务每个动作之间最大的延迟时间
#define INVALID_ROWID 0xFFFFFFFF
static constexpr size_t MAX_NODES = NVMDB::NVMDB_LOCK_SUPPORT_MAX_NODE; // 锁表使用了bitset来记录锁持有者，该参数指示bitset的长度，代表支持的最大节点数

// using RowId = uint64_t;
// using NodeID = uint32_t;
template <typename... Args>
void DEBUG_PRINT(Args... args)
{
    if (USE_DEBUG) {
        std::lock_guard<std::mutex> guard(coutMutex);
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::high_resolution_clock::now() - globalStartTime);
        printf("%ld ms: ", duration.count());
        printf(args...);
    }
}

class LightMutex {
    // std::atomic<int> m{0};
    //std::atomic<bool> flag{false};

public:
    std::atomic<bool> flag{false};
    LightMutex() {};
    void lock() {
        while (flag.exchange(true, std::memory_order_acquire)) 
            std::this_thread::yield();
        return;
    }
    void unlock() {
        if(!flag.load(std::memory_order_relaxed)) 
            throw std::runtime_error("解锁失败：无锁！");
        flag.store(false, std::memory_order_release);
        return;
    }
    bool try_lock(){
        return !flag.exchange(true, std::memory_order_acquire);
    }
    LightMutex(const LightMutex &o) = delete;
    LightMutex &operator=(const LightMutex &o) = delete;
};

class LightLock {
    LightMutex &mtx;
    bool locked;

public:
    LightLock(LightMutex &_mtx, bool lock_with_construct = true, bool try_lock = false) : mtx(_mtx), locked(false)
    {
        if (lock_with_construct) {
            if (try_lock) {
                locked = mtx.try_lock();
            } else {
                mtx.lock();
                locked = true;
            }
        }
    }

    void lock()
    {
        if (locked) {
            throw std::runtime_error("重复加锁");
        }
        mtx.lock();
        locked = true;
        return;
    }

    bool try_lock()
    {
        if (locked) {
            throw std::runtime_error("重复加锁");
        }
        locked = mtx.try_lock();
        return locked;
    }

    bool own_lock()
    {
        return locked;
    }

    void unlock()
    {
        if (!locked) {
            throw std::runtime_error("无锁");
        }
        mtx.unlock();
        locked = false;
        return;
    }

    ~LightLock()
    {
        if (locked)
            mtx.unlock();
    }

    LightLock(const LightLock &o) = delete;
    LightLock &operator=(const LightLock &o) = delete;
};

class LightSharedMutex
{
    std::atomic<int> m{0}, w{0};

public:
    LightSharedMutex() {};
    void lockX()
    {
        int exp = m.load(std::memory_order_acquire);
        w.fetch_add(1, std::memory_order_relaxed);
        while (exp != 0)
        {
            std::this_thread::yield();
            exp = m.load(std::memory_order_acquire);
        }
        while (!m.compare_exchange_weak(exp, -1, std::memory_order_acq_rel))
        {
            std::this_thread::yield();
            while (exp != 0)
            {
                std::this_thread::yield();
                exp = m.load(std::memory_order_acquire);
            }
        }
        w.fetch_add(-1, std::memory_order_relaxed);
        return;
    }
    bool try_lockX()
    {
        int exp = m.load(std::memory_order_acquire);
        if (exp != 0)
        {
            return false;
        }
        if (!m.compare_exchange_weak(exp, -1, std::memory_order_acq_rel))
        {
            return false;
        }
        return true;
    }
    void unlockX()
    {
        if (m.load(std::memory_order_acquire) != -1)
        {
            throw std::runtime_error("解锁失败：无锁！");
        }
        m.store(0, std::memory_order_release);
        return;
    }
    void lockS()
    {
        int exp = m.load(std::memory_order_acquire);
        int wait = w.load(std::memory_order_acquire);
        while (wait != 0 || exp < 0)
        {
            std::this_thread::yield();
            wait = w.load(std::memory_order_acquire);
            exp = m.load(std::memory_order_acquire);
        }
        while (!m.compare_exchange_weak(exp, exp + 1, std::memory_order_acq_rel))
        {
            std::this_thread::yield();
            while (exp < 0)
            {
                std::this_thread::yield();
                exp = m.load(std::memory_order_acquire);
            }
        }
        return;
    }
    bool try_lockS()
    {
        int exp = m.load(std::memory_order_acquire);
        int wait = w.load(std::memory_order_acquire);
        if (wait != 0 || exp < 0)
        {
            return false;
        }
        if (!m.compare_exchange_weak(exp, exp + 1, std::memory_order_acq_rel))
        {
            return false;
        }
        return true;
    }
    void unlockS()
    {
        if (m.fetch_add(-1, std::memory_order_acq_rel) < 0)
        {
            throw std::runtime_error("解锁失败：无锁！");
        }
    }
    void status()
    {
        if (m >= 0)
        {
            std::cout << "S:" << m << std::endl;
            std::cout << "X:" << 0 << std::endl;
        }
        else
        {
            std::cout << "S:" << 0 << std::endl;
            std::cout << "X:" << -m << std::endl;
        }
    }
    LightSharedMutex(const LightSharedMutex &o) = delete;
    LightSharedMutex &operator=(const LightSharedMutex &o) = delete;
};

class LightSharedLock {
    LightSharedMutex &mtx;
    bool locked, isX;

public:
    LightSharedLock(LightSharedMutex &_mtx, bool lockX, bool lock_with_construct = true, bool try_lock = false) : mtx(_mtx), locked(false), isX(lockX)
    {
        if (lock_with_construct) {
            if (try_lock) {
                if(lockX)
                    locked = mtx.try_lockX();
                else
                    locked = mtx.try_lockS();
            } else {
                if(lockX)
                    mtx.lockX();
                else
                    mtx.lockS();
                locked = true;
            }
        }
    }

    void lock()
    {
        if (locked) {
            throw std::runtime_error("重复加锁");
        }
        if(isX)
            mtx.lockX();
        else
            mtx.lockS();
        locked = true;
        return;
    }

    bool try_lock()
    {
        if (locked) {
            throw std::runtime_error("重复加锁");
        }
        if(isX)
            locked = mtx.try_lockX();
        else
            locked = mtx.try_lockS();
        return locked;
    }

    bool own_lock()
    {
        return locked;
    }

    void unlock()
    {
        if (!locked) {
            throw std::runtime_error("无锁");
        }
        if(isX)
            mtx.unlockX();
        else
            mtx.unlockS();
        locked = false;
        return;
    }

    ~LightSharedLock()
    {
        if (locked)
            if(isX)
                mtx.unlockX();
            else
                mtx.unlockS();
    }

    LightSharedLock(const LightSharedLock &o) = delete;
    LightSharedLock &operator=(const LightSharedLock &o) = delete;
};
#endif  // COMMON_H
