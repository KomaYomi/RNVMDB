//
// Created by Pauli on 2024/8/11.
//
#include "rdma/connection_manager.h"
#include <iostream>
#include <unistd.h>

#include "lock/Metas.h"

using namespace std;

std::mutex mtx;

void func(void *msg, void *res) {
    // std::cout<<"收到数据："<< std::to_string(static_cast<RDMAMessage *>(msg)->payload.data[0]) << std::endl;
    static_cast<RDMAMessage *>(res)->payload.data[0] = static_cast<RDMAMessage *>(msg)->payload.data[0] + 1;
}

void sendAndCheck(int id, Rdma::Worker *worker) {
    RDMAMessage msg;
    RDMAMessage *response;
    for (int i = 0; i < 50000; i++) {
        // std::unique_lock<std::mutex> lock(mtx);
        // if(i%100==0) cout << id << ":" << i << endl;
        // lock.unlock();
        msg.status = MESSAGE_STATUS::ONFLIGHT;
        msg.payload.data[0] = i;
        int idx = worker->request(&msg);
        response = worker->busyWaitingForReply(idx, 10000000);
        ensure(response->payload.data[0]==(i+1)%256);
        response->status = MESSAGE_STATUS::AVAILABLE;
    }
}

// 参数分别是 本地ip、本地端口、对方ip、对方端口
int main(int argc, char *argv[]) {
    if (argc != 7) {
        cout << "格式：本地nodeID 本地ip, 本地端口 对方nodeID 对方ip 对方端口" << endl;
        return 1;
    }
    const NodeID localID = atoi(argv[1]);
    const char *localIP = argv[2];
    const int localPort = atoi(argv[3]);
    const NodeID remoteID = atoi(argv[4]);
    const char *remoteIP = argv[5];
    const int remotePort = atoi(argv[6]);

    RDMAMessage msgs[5];
    int idxs[5];
    RDMAMessage *responses[5];

    try {
        // 初始化CM
        Rdma::ConnectionManager *manager = Rdma::ConnectionManager::getInstance(localID, localIP, localPort, func);

        std::this_thread::sleep_for(std::chrono::seconds(5));

        Rdma::Worker *workers[50];
        // 初始化Worker
        for (int i = 0; i < 50; i++) {
            while (!(workers[i] = manager->getInstance()->addWorker(remoteID, remoteIP, remotePort))) {
                sleep(1);
            }
        }
        std::thread workerThread[50];
        for (int i = 0; i < 50; i++) {
            workerThread[i] = std::thread(&sendAndCheck, i, workers[i]);
        }
        for (int i = 0; i < 50; i++) {
            workerThread[i].join();
        }
        std::cout << "线程已全部正常退出\n";
        // 发送消息
        /*for (int j = 0; j < 100000; ++j) {
            std::cout << j << std::endl;
            for (int i = 0; i < 5; i++) {
                msgs[i].payload.data[0] = j + i;
                msgs[i].status = MESSAGE_STATUS::ONFLIGHT;
                // DEBUG_LOG("1")
                idxs[i] = workers[i]->request(&msgs[i]);
                // DEBUG_LOG("2")
                // std::this_thread::sleep_for(std::chrono::milliseconds(500));
            }
            // atomic<bool> interrupt{false};
            // 等待回复
            for (int i = 0; i < 5; i++) {
                // DEBUG_LOG("3")
                responses[i] = workers[i]->busyWaitingForReply(idxs[i], 10000000000);
                // DEBUG_LOG("4")
            }
            // 打印结果
            for (int i = 0; i < 5; i++) {
                // cout << "msg.data[0] = " << to_string(responses[i]->payload.data[0]) << endl;
                ensure(responses[i]->payload.data[0]==(j+i+1)%256);
            }
            for (int i = 0; i < 5; i++) {
                responses[i]->status = MESSAGE_STATUS::AVAILABLE;
            }
        }*/

        // sleep(100);
        while (1);
    } catch (const std::exception &e) {
        cout << e.what() << endl;
    }
}
