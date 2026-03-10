#include "rdma/connection_manager.h"
#include <iostream>
#include <unistd.h>

using namespace std;

void printQPStateThread(Rdma::Worker* worker, std::atomic<bool>& exit) {
    while (!exit.load(std::memory_order_seq_cst)) {
        sleep(1);
        worker->printQPState();
    }
}

void testMsgRateThread(int threadID, const NodeID remoteID, const char* remoteIP, const int remotePort,
                         std::atomic<int>& unstarted, std::atomic<bool>& init, std::promise<double>& res) {
    DEBUG_LOG("线程已启动！")
    // 初始化连接管理器
    Rdma::ConnectionManager *manager = Rdma::ConnectionManager::getInstance();
    Rdma::Worker *worker = nullptr;
    // 发起连接
    while (!worker) {
        worker = manager->addWorker(remoteID, remoteIP, remotePort);
        sleep(1);
    }
    // 准备数据结构
    std::atomic<bool> interrupt;
    interrupt.store(false, std::memory_order_seq_cst);
    RDMAMessage* response;
    const int requestNum = 1000;
    RDMAMessage msg;    int idx,  j;
    //FIXME
    // msg.status = MESSAGE_STATUS::ONFLIGHT;
    // msg.type = MESSAGE_TYPE::TRX;

    unstarted.fetch_sub(1, std::memory_order_seq_cst); // 通知父线程：线程已启动
    DEBUG_LOG("Worker已增加！")
    while (!init.load(std::memory_order_seq_cst));  // 等待开始
    DEBUG_LOG("线程测试开始！")
    // 开始测试
    auto start = std::chrono::high_resolution_clock().now();
    for (size_t i=0; i<requestNum; i++) {
        idx = worker->request(&msg);
        response = worker->busyWaitingForReply(idx, interrupt);
        response->status = MESSAGE_STATUS::AVAILABLE;
        std::this_thread::sleep_for(std::chrono::microseconds(10));
//        if (i % 100 == 0)
//        cout << i << ", thread" << threadID << endl;
        for(int j=0; j<5000; j++);
    }
    auto end = std::chrono::high_resolution_clock().now();
    auto duration = std::chrono::duration_cast<std::chrono::duration<double>>(end - start);
    // 返回结果
    res.set_value(duration.count() / requestNum);
}


// TODO: 申请大量Worker时，对端出现死锁
// TODO: 同时高并发访问同一个worker时，无法再次发送
void testMsgRate(const NodeID remoteID, const char* remoteIP, const int remotePort) {
    const int THREAD_NUM = 160;

    std::atomic<bool> init;
    std::atomic<int> unstarted;
    init.store(false, std::memory_order_seq_cst);
    unstarted.store(THREAD_NUM, std::memory_order_seq_cst);

    std::thread* threads[THREAD_NUM];
    std::promise<double> results[THREAD_NUM];
    double averRate = 0;
    double rate[THREAD_NUM];
    for(auto i=0; i<THREAD_NUM; i++) {
        threads[i] = new std::thread(testMsgRateThread, i, remoteID, remoteIP, remotePort,
                std::ref(unstarted), std::ref(init), std::ref(results[i]));
        threads[i]->detach();
    }

    while (unstarted.load(std::memory_order_seq_cst) > 0);
    init.store(true, std::memory_order_seq_cst);

    for (auto i=0; i<THREAD_NUM; i++) {
        rate[i] = results[i].get_future().get();
        cout << "Thread " << i << ", msgRate = " << rate[i] << endl;
        averRate += rate[i];
    }
    averRate /= THREAD_NUM;
    cout << "Average MsgRate = " << averRate << endl;
}

void testMsgRate2(const NodeID remoteID, const char* remoteIP, const int remotePort) {
    const size_t REQUEST_NUM = 100000;
    const size_t WORKER_NUM = 1;
    const size_t BATCH_NUM = 1;

    Rdma::ConnectionManager *manager = Rdma::ConnectionManager::getInstance();
    RDMAMessage msgs[MAILBOX_SLOT_NUM];
    Rdma::Worker* workers[WORKER_NUM];
    // 初始化Worker
    for (int i=0; i<WORKER_NUM; i++) {
        while (!(workers[i] = manager->getInstance()->addWorker(remoteID, remoteIP, remotePort))) {
            sleep(1);
        }
    }

    // 启动测试
    std::atomic<bool> interrupt;
    interrupt.store(false, std::memory_order_seq_cst);
    auto start = std::chrono::high_resolution_clock().now();

//    // 单发一个worker
//    int it = 0;
//    for(size_t i=0; i<REQUEST_NUM / BATCH_NUM; i++) {
//        workers[it]->requestBatch(msgs, BATCH_NUM);
//        workers[it]->busyWaitingForAllReply(interrupt);
//        it++;
//        it %= WORKER_NUM;
//        if (i % 32 == 0)
//            DEBUG_LOG(i)
//    }

    // 所有worker轮流发
    size_t i = 0;   int j;
    while (i < REQUEST_NUM) {
        for (j=0; j<WORKER_NUM; j++) {
            workers[j]->requestBatch(msgs, BATCH_NUM);
        }
        for (j=0; j<WORKER_NUM; j++) {
            workers[j]->busyWaitingForAllReply(interrupt);
        }
        i += WORKER_NUM * BATCH_NUM;
    }
    auto end = std::chrono::high_resolution_clock().now();
    auto duration = std::chrono::duration_cast<std::chrono::duration<double>>(end - start);
    DEBUG_LOG("消息速率：" << duration.count() / REQUEST_NUM)
    DEBUG_LOG("1秒能发消息：" << REQUEST_NUM / duration.count() << "条")
}


// 参数分别是 本地ip、本地端口、对方ip、对方端口
int main(int argc, char* argv[]) {
    if (argc != 7) {
        cout << "格式：本地nodeID 本地ip, 本地端口 对方nodeID 对方ip 对方端口" << endl;
        return 1;
    }
    const NodeID localID = atoi(argv[1]);
    const char* localIP = argv[2];
    const int localPort = atoi(argv[3]);
    const NodeID remoteID = atoi(argv[4]);
    const char* remoteIP = argv[5];
    const int remotePort = atoi(argv[6]);

    try {
        // 初始化CM
        Rdma::ConnectionManager *manager = Rdma::ConnectionManager::getInstance(localID, localIP, localPort);

        for(int i=0; i<5; i++) {
            testMsgRate2(remoteID, remoteIP, remotePort);
            sleep(1);
        }

//        testMsgRate(remoteID, remoteIP, remotePort);

////        sleep(5);
//        // 发起连接
//        Rdma::Worker *worker = nullptr;
//        while (!worker) {
//            worker = manager->addWorker(remoteID, remoteIP, remotePort);
//            sleep(1);
//        }
//
//        std::atomic<bool> interrupt;
////        // 另开一个线程，打印QP状态
////        std::thread logQPStateThread(printQPStateThread, worker, std::ref(interrupt));
////        logQPStateThread.detach();
////        sleep(2);
//
//        interrupt.store(false, std::memory_order_seq_cst);
//        Message* response;
//        const int requestNum = 1000 * MAILBOX_SLOT_NUM;
//        Message msg;    int idx,  j;
//        msg.status = MESSAGE_STATUS::ONFLIGHT;
//        msg.type = MESSAGE_TYPE::TRX;
//
//        auto start = std::chrono::high_resolution_clock().now();
////        for (size_t i=0; i*MAILBOX_SLOT_NUM<requestNum; i++) {
////            for(j=0; j<MAILBOX_SLOT_NUM; j++) {
////                worker->request(&msg);
////            }
////            for (j=0; j<MAILBOX_SLOT_NUM; j++) {
////                response = worker->busyWaitingForReply(j, interrupt);
////                response->status = MESSAGE_STATUS::AVAILABLE;
////            }
////            if (i % 10)
////                cout << i * MAILBOX_SLOT_NUM << endl;
////        }
//        for (size_t i=0; i<requestNum; i++) {
//            idx = worker->request(&msg);
//            response = worker->busyWaitingForReply(idx, interrupt);
//            response->status = MESSAGE_STATUS::AVAILABLE;
//            cout << i << endl;
//        }
//        auto end = std::chrono::high_resolution_clock().now();
//        // 将纳秒转换为秒
//        auto duration = std::chrono::duration_cast<std::chrono::duration<double>>(end - start);
//        cout << "耗时: " << duration.count() << " 秒" << endl;
//        // 计算速率（请求数/秒）
//        double rate = static_cast<double>(requestNum) / duration.count();
//        cout << "速率: " << rate << " 请求/秒" << endl;
//        interrupt.store(true, std::memory_order_seq_cst);
        sleep(100);
    } catch (const std::exception &e) {
        cout << e.what() << endl;
    }

}