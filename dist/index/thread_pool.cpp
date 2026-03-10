#include <vector>
#include <queue>
#include <memory>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <future>
#include <functional>
#include <stdexcept>
#include "thread_pool.h"
#include "index/nvm_index_iter.h"
#include "nvmdb_thread.h"
#include "lock/Thread.h"
namespace Lock{
    extern ReceiveThread *receiveThread;
}
namespace NVMDB {
std::shared_ptr<ThreadPool> g_threadPool = nullptr;
// the constructor just launches some amount of workers
ThreadPool::ThreadPool(size_t threads, int groupNum) : stop(false)
{
    for (size_t i = 0; i < threads; ++i) {
        workers.emplace_back([this] {
            if (NVMDB::Cfg::Instance().isIndexScatter() || NVMDB::Cfg::Instance().HasIndex()) {
                LOG(INFO) << "线程注册到 NVMDB";
                InitThreadLocalStorage();
                auto *pt = GetGlobalPACTree();
                pt->registerThread(GetCurrentGroupId());
            }
            for (;;) {
                std::function<void()> task;

                {
                    std::unique_lock<std::mutex> lock(this->queue_mutex);
                    this->condition.wait(lock, [this] { return this->stop || !this->tasks.empty(); });
                    if (this->stop && this->tasks.empty())
                        return;
                    task = std::move(this->tasks.front());
                    this->tasks.pop();
                }

                task();
                // 在线程退出前，将线程名称恢复为默认状态
                char threadName[16]; // 16字节限制
                snprintf(threadName, sizeof(threadName), "Worker");
                pthread_setname_np(pthread_self(), threadName);

                // 处理完成后清空本线程的flags
                Lock::receiveThread->flags->reset();
            }
        });
    }
}

// add new work item to the pool

// the destructor joins all threads
ThreadPool::~ThreadPool()
{
    {
        std::unique_lock<std::mutex> lock(queue_mutex);
        stop = true;
    }
    condition.notify_all();
    for (std::thread &worker : workers)
        worker.join();
}
}  // namespace NVMDB