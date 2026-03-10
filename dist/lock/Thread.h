#pragma once

#include <iostream>
#include <thread>
#include <algorithm>
#include <queue>
#include <mutex>
#include <condition_variable>
#include "Message.h"
#include <random>
#include <map>
#include "Metas.h"
#include <vector>
#include <fstream>
#include <chrono>
#include <sstream>
namespace Lock {
    class Node;

    inline bool checkConflictForS(LockRow* row) {
        return row->lockItems.count() > 0 && row->isX;
    }

    inline bool checkConflictForX(LockRow* row) // 上X
    {
        return row->lockItems.count() > 0;
    }

    class BaseThread {
    public:
        BaseThread(Node *n) : node(n) {
        }

        BaseThread(BaseThread &&other) noexcept {
            node = other.node;
            other.node = nullptr;
            work_thread = std::move(other.work_thread);
        }

        BaseThread &operator=(BaseThread &&other) noexcept {
            node = other.node;
            other.node = nullptr;
            work_thread = std::move(other.work_thread);
            return *this;
        }

        virtual void start() {
            std::cout << "BaseStart";
            work_thread = std::thread(&BaseThread::run, this);
        }

        void join() {
            work_thread.join();
        }

        static thread_local std::shared_ptr<Flags> flags;

    protected:
        Node *node;
        std::thread work_thread;

        virtual void run() {
            std::cout << "Hello111\n";
        }
    };

    // 接收消息线程类
    class ReceiveThread : public BaseThread {
    public:
        ReceiveThread(Node *node);

        void start();

        Message handleMessage(const Message msg);

    protected:
        void run();

    };

    class MainThread : public BaseThread {
    public:
        MainThread(Node *n, std::vector<TaskUnit> &&_tasks, int _id);

        void start();

    protected:
        void run();

        std::vector<TaskUnit> tasks;
        int id;
    };

    // 模拟Extent落盘的线程类
    class EvictThread : public BaseThread {
    public:
        EvictThread(Node *n, uint32_t _extentID, int _start_delay, int _last_time);

        void start();

    protected:
        void run();

        uint32_t extentID;
        int start_delay;
        int last_time;
    };

    // 模拟真实数据读写的线程类
    class ReadWriteThread : public BaseThread {
    public:
        ReadWriteThread(Node *n, uint32_t _tableID, NVMDB::RowId _rowID, int _count, int _id);

        void start();

    protected:
        void run();

        uint32_t tableID;
        NVMDB::RowId rowID;
        int count;
        int id;
    };
}