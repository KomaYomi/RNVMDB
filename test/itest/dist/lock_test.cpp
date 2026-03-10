#include <iostream>
#include <map>
#include <set>
#include <vector>
#include <string>
#include "lock/Message.h"
#include "lock/Metas.h"
#include "lock/Thread.h"
#include "lock/lock_Agent.h"
#include "lock/common.h"
#include "lock/Node.h"

using namespace Lock;

ReceiveThread *receiveThread;

void func(void *msg, void *res) {
    Message request, response;
    memcpy(&request, &static_cast<RDMAMessage *>(msg)->payload.data[0], sizeof(Message));
    response = receiveThread->handleMessage(request);
    if (response.type == MESSAGE_TYPE::Empty) static_cast<RDMAMessage *>(res)->status = MESSAGE_STATUS::AVAILABLE;
    else static_cast<RDMAMessage *>(res)->status = MESSAGE_STATUS::REPLIED;
    memcpy(&static_cast<RDMAMessage *>(res)->payload.data[0], &response, sizeof(Message));
}

int main(int argc, char *argv[]) {
    if (argc != 7) {
        std::cout << "格式：本地nodeID 本地ip, 本地端口 对方nodeID 对方ip 对方端口" << std::endl;
        return 1;
    }
    const NodeID localID = atoi(argv[1]);
    const char *localIP = argv[2];
    const int localPort = atoi(argv[3]);
    const NodeID remoteID = atoi(argv[4]);
    const char *remoteIP = argv[5];
    const int remotePort = atoi(argv[6]);

    std::map<uint32_t, uint32_t> extentID2Node;
    Node *node;
    std::vector<Agent *> agents;
    std::vector<ReceiveThread *> receiveThreads;
    std::set<uint32_t> usableTableIDs;
    usableTableIDs.insert(0);
    char s[100];

    // 程序开始时间点
    auto programStartTime = std::chrono::high_resolution_clock::now();
    globalStartTime = programStartTime;

    // 初始化Nodes
    for (int i = 0; i < EXTENTS_PER_NODE * NODES; ++i) {
        extentID2Node.emplace(i, i / EXTENTS_PER_NODE);
    }

    // 设定每个节点管理的前一半row有数据，后一半可以自由分配
    std::set<int> usableRowID;
    std::set<int> occupiedRowID;
    for (int j = 0; j < ROWS_PER_NODE / 2; ++j) {
        occupiedRowID.insert(localID * ROWS_PER_NODE + j);
    }
    for (int j = ROWS_PER_NODE / 2; j < ROWS_PER_NODE; ++j) {
        usableRowID.insert(localID * ROWS_PER_NODE + j);
    }
    sprintf(s, "../node%d.log", localID);
    node = new Node(localID, std::string(s), usableTableIDs, extentID2Node, occupiedRowID, usableRowID,
                    programStartTime);

    // for (int i = 0; i < NODES; ++i) {
    //     std::map<int, std::shared_ptr<ThreadSafeQueue<Message> > > othersQueue;
    //     for (int j = 0; j < NODES; ++j) {
    //         // if (i == j)
    //         //     continue;
    //         othersQueue.emplace(j, std::shared_ptr<ThreadSafeQueue<Message> >(nodes[j]->getQueue()));
    //     }
    //     nodes[i]->setOutboundNodeQueue(std::move(othersQueue));
    // }

    // 初始化Agents

    auto table = node->getTable(0);
    Agent *a = new Agent(node, table.get());
    agents.emplace_back(a);
    table->setAgent(a);
    //        a->startReceiverThread();

    receiveThread = new ReceiveThread(node);

    // 初始化CM
    Rdma::ConnectionManager *manager = Rdma::ConnectionManager::getInstance(localID, localIP, localPort, &func);

    std::this_thread::sleep_for(std::chrono::seconds(5));
    std::vector<std::shared_ptr<Rdma::Worker> > workers;

    for (int i = 0; i < 5; i++) {
        // 初始化Worker
        Rdma::Worker* worker;
        while (!(worker = manager->getInstance()->addWorker(remoteID, remoteIP, remotePort))) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        workers.emplace_back(std::shared_ptr<Rdma::Worker>(worker));
    }

    std::cout << "Worker初始化完成" << std::endl;

    //node->setWorkers(remoteID, workers);

    //    dis(gen);
    std::vector<Lock::TaskUnit> task00;
    // task00.push_back(TaskUnit(0, 50, TaskType::AC_S));
    // task00.push_back(TaskUnit(0, 0, TaskType::AC_X));
    // task00.push_back(TaskUnit(100, 0, TaskType::RE_X));
    // task00.push_back(TaskUnit(100, 50, TaskType::RE_S));

    // std::vector<TaskUnit> task01;
    // task01.push_back(TaskUnit(0, 50, TaskType::AC_S));
    // task01.push_back(TaskUnit(5000, 50, TaskType::RE_S));


    // std::vector<Lock::TaskUnit> task10;
    // task10.push_back(TaskUnit(0, 0, TaskType::AC_S));
    // task10.push_back((TaskUnit(0, 50, TaskType::AC_X)));
    // task10.push_back(TaskUnit(100, 0, TaskType::RE_S));
    // task10.push_back((TaskUnit(100, 50, TaskType::RE_X)));


    // std::vector<TaskUnit> task11;
    // task11.push_back(TaskUnit(100, 50, TaskType::AC_X));
    // task11.push_back((TaskUnit(200, 50, TaskType::RE_X)));

    // std::vector<TaskUnit> task20;
    // task20.push_back(TaskUnit(300, 0, TaskType::AC_X));
    // task20.push_back((TaskUnit(300, 0, TaskType::RE_X)));
    //
    // std::vector<TaskUnit> task30;
    // task30.push_back(TaskUnit(300, 0, TaskType::AC_X));
    // task30.push_back(TaskUnit(300, 0, TaskType::RE_X));
    //
    // std::vector<TaskUnit> task31;
    // task31.push_back(TaskUnit(400, 0, TaskType::AC_X));
    // task31.push_back(TaskUnit(300, 0, TaskType::RE_X));

    /*std::vector<TaskUnit> task00;
    task00.push_back(TaskUnit(100, 0, TaskType::AC_X));
    task00.push_back(TaskUnit(300, 0, TaskType::RE_X));*/

    // std::vector<TaskUnit> task01;
    // task01.push_back(TaskUnit(200, 0, TaskType::AC_X));
    // task01.push_back(TaskUnit(200, 0, TaskType::RE_X));


    /*std::vector<TaskUnit> task10;
    task10.push_back(TaskUnit(0, 0, TaskType::AC_S));
    task10.push_back((TaskUnit(5000, 0, TaskType::RE_S)));*/


    // std::vector<TaskUnit> task11;
    // task11.push_back(TaskUnit(200, 0, TaskType::AC_S));
    // task11.push_back((TaskUnit(300, 0, TaskType::RE_S)));
    //
    /*std::vector<TaskUnit> task20;
    task20.push_back(TaskUnit(100, 0, TaskType::AC_X));
    task20.push_back((TaskUnit(300, 0, TaskType::RE_X)));*/
    //
    // std::vector<TaskUnit> task30;
    // task30.push_back(TaskUnit(300, 0, TaskType::AC_S));
    // task30.push_back(TaskUnit(200, 0, TaskType::RE_S));
    //
    // std::vector<TaskUnit> task31;
    // task31.push_back(TaskUnit(500, 0, TaskType::AC_X));
    // task31.push_back(TaskUnit(300, 0, TaskType::RE_X));


    MainThread m00(node, std::move(task00), 0);
    std::cout << "开启N0主线程" << std::endl;
    m00.start();

    // MainThread m01(nodes[0], std::move(task01), 1);
    // std::cout << "开启N0主线程" << std::endl;
    // m01.start();


    // 启动模拟驱逐Extent的线程
    /*std::vector<std::shared_ptr<EvictThread> > evictThreads;
    for (int i = 0; i < NODES; ++i) {
        // 驱逐每个Node的第一个Extent
        evictThreads.emplace_back(std::make_shared<EvictThread>(nodes[i], i * EXTENTS_PER_NODE, 10000, 5000));
        evictThreads[i]->start();
    }*/

    // MainThread m11(nodes[1], std::move(task11), 1);
    // std::cout << "开启N1主线程" << std::endl;
    // m11.start();

    // MainThread m20(nodes[2], std::move(task20), 0);
    // std::cout << "开启N2主线程" << std::endl;
    // m20.start();
    // //
    // MainThread m30(nodes[3], std::move(task30), 0);
    // std::cout << "开启N3主线程" << std::endl;
    // m30.start();
    //
    // MainThread m31(nodes[3], std::move(task31), 1);
    // std::cout << "开启N3主线程" << std::endl;
    // m31.start();
    // nodes[1]->putThreads(std::move(m1));


    // nodes[0]->putThreads(std::move(m0));
    while (true);
    return 0;
}
