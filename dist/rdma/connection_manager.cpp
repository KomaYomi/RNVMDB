#include "connection_manager.h"
#include <iostream>
#include <cstring>
#include <sys/time.h>
#include <rdma/rdma_cma.h>
#include <infiniband/verbs.h>
#include <iostream>
#include <vector>
#include <stdexcept>
#include <arpa/inet.h>
#include <iostream>
#include <cstring>
#include <sys/time.h>
#include <thread>
#include <algorithm>
#include <iomanip> 
#include <fstream>
#include <sstream>
#include <thread>
#include <future>
#include <cassert>
#include <unistd.h>
#include <glog/logging.h>
#include "index/thread_pool.h"
#include "nvm_utils.h"
#include <atomic>
#include "error_code.h"
#include "nvm_cfg.h"


#undef LOG
#include "miscadmin.h"
#undef LOG
#undef INFO
#undef FATAL

// 保护opengauss内核的WARNING和ERROR宏定义
#pragma push_macro("WARNING")
#pragma push_macro("ERROR")

#ifdef WARNING
#undef WARNING
#endif
#ifdef ERROR
#undef ERROR
#endif

#include <glog/logging.h>  // 重新加载 glog 头文件

#define LOG(severity) google::LogMessage(__FILE__, __LINE__, google::GLOG_ ## severity).stream()



Rdma::ConnectionManager *g_connectionManager = nullptr;

namespace Rdma {
std::atomic<int> threadnum;
ConnectionManager* ConnectionManager::instance = nullptr;
std::mutex Rdma::ConnectionManager::instanceMutex;

Connection::Connection(rdma_cm_id* id)
    : cmID(id), cm(ConnectionManager::getInstance()), qp(id->qp), cq(id->qp->send_cq) {
    sendQpRemainCapacity = QP_MAX_SEND_WR - 1;
    // 分配必要的MR资源，包括建立连接时的各发送、接收缓冲区。
    remoteInfo = (RdmaInfo *)malloc(sizeof(RdmaInfo));
    localInfo = (RdmaInfo *)malloc(sizeof(RdmaInfo));
    if (!(localInfo && remoteInfo)) {
        throw std::runtime_error("Failed to malloc");
    }
    localInfoMR = ibv_reg_mr(cm->pd, localInfo, sizeof(RdmaInfo), IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
    remoteInfoMR = ibv_reg_mr(cm->pd, remoteInfo, sizeof(RdmaInfo), IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);

    if (!(localInfoMR && remoteInfoMR)) {
        throw std::runtime_error("Failed to register MR for remteInfo");
    }
}

void Worker::disconnect() {
    DLOG(INFO)<<("Worker::disconnect():尝试断开连接...");
    int retryCnt = 0;
    // 发送断开连接请求
    if (rdma_disconnect(cmID)) {
        throw std::runtime_error("Failed to invoke rdma_disconnect().");
    }
    DLOG(INFO)<<("Worker::disconnect()断连成功");
}

Connection::~Connection() {
    rdma_destroy_qp(cmID);
    ibv_destroy_cq(cq);
    //        rdma_destroy_id(cmID);
}

void Connection::printQPState() {
    struct ibv_qp_attr attr;
    struct ibv_qp_init_attr init_attr;
    int attr_mask = IBV_QP_STATE; // 我们只对状态感兴趣
    ibv_query_qp(qp, &attr, attr_mask, &init_attr);
    std::cout << "QP State: ";

    switch (attr.qp_state) {
        case IBV_QPS_RTS:
            std::cout << "RTS" << std::endl;
            break;
        case IBV_QPS_RESET:
            std::cout << "RESET" << std::endl;
            break;
        case IBV_QPS_INIT:
            std::cout << "INIT" << std::endl;
            break;
        case IBV_QPS_RTR:
            std::cout << "RTR" << std::endl;
            break;
        case IBV_QPS_SQD:
            std::cout << "SQD" << std::endl;
            break;
        case IBV_QPS_SQE:
            std::cout << "SQE" << std::endl;
            break;
        case IBV_QPS_ERR:
            std::cout << "ERR" << std::endl;
            break;
        default:
            std::cout << "Unknown state" << std::endl;
            break;
    }
}

void Connection::printSQDrain() {
    struct ibv_qp_attr attr;
    struct ibv_qp_init_attr init_attr;
    int attr_mask = IBV_QP_STATE; // 我们只对状态感兴趣
    ibv_query_qp(qp, &attr, attr_mask, &init_attr);
    std::cout << "QP State: ";
    switch (attr.qp_state) {
        case IBV_QPS_RTS:
            std::cout << "RTS" << std::endl;
            break;
        case IBV_QPS_RESET:
            std::cout << "RESET" << std::endl;
            break;
        case IBV_QPS_INIT:
            std::cout << "INIT" << std::endl;
            break;
        case IBV_QPS_RTR:
            std::cout << "RTR" << std::endl;
            break;
        case IBV_QPS_SQD:
            std::cout << "SQD" << std::endl;
            break;
        case IBV_QPS_SQE:
            std::cout << "SQE" << std::endl;
            break;
        case IBV_QPS_ERR:
            std::cout << "ERR" << std::endl;
            break;
        default:
            std::cout << "Unknown state" << std::endl;
            break;
    }
}

void Connection::postSend(void *memAddr, size_t size, ibv_mr* mr, bool notifyOnCompletion) {
    sendQpRemainCapacity--; // 先排队
    while (sendQpRemainCapacity <= 0) {
        // 没有QP容量剩余了，就直接忙等待
    }

    struct ibv_sge sge = {};
    sge.addr = reinterpret_cast<uint64_t>(memAddr);
    sge.length = size;
    sge.lkey = mr->lkey;

    struct ibv_send_wr wr = {};
    wr.wr_id = reinterpret_cast<uint64_t>(memAddr);
    wr.next = NULL;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_SEND;
    wr.send_flags = notifyOnCompletion ? IBV_SEND_SIGNALED : 0;

    struct ibv_send_wr *bad_wr;
    // 错误处理代码 ...

    int ret = ibv_post_send(cmID->qp, &wr, &bad_wr);
    if (ret) {
        sendQpRemainCapacity ++;
        throw std::runtime_error("Failed to post send");
    }
}

void Connection::postReceive(void *memAddr, size_t size, ibv_mr* mr) {
    (cm->srqRemainCapacity).fetch_sub(1, std::memory_order_seq_cst); // 先排队
    while (cm->srqRemainCapacity.load(std::memory_order_seq_cst) <= 0) {
        // 没有QP容量剩余了，就直接忙等待
    }
    struct ibv_sge sge = {};
    sge.addr = reinterpret_cast<uint64_t>(memAddr);
    sge.length = size;
    sge.lkey = mr->lkey;

    struct ibv_recv_wr wr = {};
    wr.wr_id = reinterpret_cast<uint64_t>(memAddr);
    wr.next = nullptr;
    wr.sg_list = &sge;
    wr.num_sge = 1;

    struct ibv_recv_wr *bad_wr;
    // 错误处理代码 ...
    int ret;
    if (USE_SRQ) {
        ret = ibv_post_srq_recv(cmID->qp->srq, &wr, &bad_wr);
    } else {
        ret = ibv_post_recv(cmID->qp, &wr, &bad_wr);
    }

//      int ret = ibv_post_srq_recv(cmID->qp->srq, &wr, &bad_wr);
    if (ret) {
        cm->srqRemainCapacity.fetch_add(1, std::memory_order_seq_cst);
        throw std::runtime_error("Failed to post receive");
    }
}

void Connection::addSendQpRemainCapacity(){
    sendQpRemainCapacity++;
}
void Connection::postWriteForIndex(void *memAddr, size_t size, ibv_mr* mr, size_t rkey, size_t remoteAddr, bool onCompletionNotify) {
    sendQpRemainCapacity--;
    while (sendQpRemainCapacity <= 0) {
        // QP没有空闲了，忙等待
    }
    struct ibv_sge sge = {};
    sge.addr = reinterpret_cast<uint64_t>(memAddr);
    sge.length = size;
    if (mr)
        sge.lkey = mr->lkey;

    struct ibv_send_wr wr = {};
    wr.wr_id = reinterpret_cast<uint64_t>(memAddr);
    wr.next = NULL;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_RDMA_WRITE;
    if (onCompletionNotify)
        wr.send_flags = IBV_SEND_SIGNALED;
    else if (sendQpRemainCapacity % 16 == 0)
        wr.send_flags = IBV_SEND_SIGNALED;
    //        wr.send_flags = onCompletionNotify ? IBV_SEND_SIGNALED : 0;
    if (size <= MAX_INLINE_SIZE)
        wr.send_flags |= IBV_SEND_INLINE;
    wr.wr.rdma.remote_addr = remoteAddr;
    wr.wr.rdma.rkey = rkey;


    struct ibv_send_wr *bad_wr;
    // 错误处理代码 ...
    int ret = ibv_post_send(cmID->qp, &wr, &bad_wr);
    if (ret) {
        sendQpRemainCapacity++;
        throw std::runtime_error("Failed to post write");
    }
}

void Connection::postWrite(void *memAddr, size_t size, ibv_mr* mr, size_t rkey, size_t remoteAddr, bool onCompletionNotify) {
    sendQpRemainCapacity--;
    while (sendQpRemainCapacity <= 0) {
        // QP没有空闲了，忙等待
    }
    struct ibv_sge sge = {};
    sge.addr = reinterpret_cast<uint64_t>(memAddr);
    sge.length = size;
    if (mr)
        sge.lkey = mr->lkey;

    struct ibv_send_wr wr = {};
    wr.wr_id = reinterpret_cast<uint64_t>(memAddr);
    wr.next = NULL;
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_RDMA_WRITE;
    if (onCompletionNotify)
        wr.send_flags = IBV_SEND_SIGNALED;
    else if (sendQpRemainCapacity % 16 == 0)
        wr.send_flags = IBV_SEND_SIGNALED;
    //        wr.send_flags = onCompletionNotify ? IBV_SEND_SIGNALED : 0;
    if (size <= MAX_INLINE_SIZE)
        wr.send_flags |= IBV_SEND_INLINE;
    wr.wr.rdma.remote_addr = remoteAddr;
    wr.wr.rdma.rkey = rkey;


    struct ibv_send_wr *bad_wr;
    // 错误处理代码 ...
    int ret = ibv_post_send(cmID->qp, &wr, &bad_wr);
    if (ret) {
        sendQpRemainCapacity++;
        throw std::runtime_error("Failed to post write");
    }
}

void Connection::postRead(void *memAddr, size_t size, ibv_mr *mr,bool notifyOnCompletion,
                              size_t rkey, size_t remoteOffset, size_t wcId = 0) {
        sendQpRemainCapacity--; // 先排队
        while (sendQpRemainCapacity <= 0) {
            // 没有QP容量剩余了，就直接忙等待
        }
        struct ibv_sge sge = {};
        sge.addr = reinterpret_cast<uint64_t>(memAddr);
        sge.length = size;
        if (mr)
            sge.lkey = mr->lkey;

        struct ibv_send_wr wr = {};
        wr.opcode = IBV_WR_RDMA_READ;
        if(notifyOnCompletion)
            wr.send_flags = IBV_SEND_SIGNALED;
        else
            wr.send_flags = 0;
        wr.sg_list = &sge;
        wr.num_sge = 1;
        wr.wr.rdma.rkey = rkey;
        wr.wr.rdma.remote_addr = remoteOffset;
        wr.wr_id = reinterpret_cast<uint64_t>(memAddr);
        wr.next = nullptr; // do not forget to set this otherwise it  crashes
        struct ibv_send_wr *bad_wr;

        auto ret = ibv_post_send(cmID->qp, &wr, &bad_wr);
        if (ret)
            throw std::runtime_error("Failed to post send request" +
                                     std::to_string(ret) + " " + std::to_string(errno));
    }
    
void Connection::postWriteBatch(void **memAddrs, size_t *sizes, ibv_mr **mrs, size_t *rkeys, size_t *remoteAddrs, bool notifyOnComplete, int count) {
    if (count == 0) {
        return;
    }
    sendQpRemainCapacity -= count;
    while (sendQpRemainCapacity <= 0) {
        // QP没有空闲了，忙等待
    }

    // 创建一个SGE数组，每个请求一个SGE
    ibv_sge sgeList[count];
    // 创建一个WR数组，每个请求一个WR
    ibv_send_wr wrList[count];

    for (int i = count-1; i >= 0; --i) {
        sgeList[i].addr = reinterpret_cast<uint64_t>(memAddrs[i]);
        sgeList[i].length = sizes[i];
        if (mrs[i]) //内联发送时可能不需要填写lkey
            sgeList[i].lkey = mrs[i]->lkey;

        wrList[i].wr_id = reinterpret_cast<uint64_t>(memAddrs[i]);
        wrList[i].next = (i < count - 1) ? &wrList[i + 1] : NULL; // 设置链表的next指针
        wrList[i].sg_list = &sgeList[i];
        wrList[i].num_sge = 1;
        wrList[i].opcode = IBV_WR_RDMA_WRITE;
        if (notifyOnComplete)
            wrList[i].send_flags = IBV_SEND_SIGNALED;
        if (sizes[i] <= MAX_INLINE_SIZE)
            wrList[i].send_flags |= IBV_SEND_INLINE;
        wrList[i].wr.rdma.remote_addr = remoteAddrs[i];
        wrList[i].wr.rdma.rkey = rkeys[i];
    }

    struct ibv_send_wr *bad_wr;
    int ret = ibv_post_send(cmID->qp, wrList, &bad_wr); // 发送第一个WR，它指向整个链表
    if (ret) {
        sendQpRemainCapacity += count;
        throw std::runtime_error("Failed to post write batch");
    }
}

// FAA 单边原子操作
void Connection::postSendFaa(void *memAddr, size_t size, ibv_mr *mr,bool notifyOnCompletion,size_t rkey, size_t remoteOffset)
{
       sendQpRemainCapacity--;
       while (sendQpRemainCapacity <= 0) {
           // QP没有空闲了，忙等待
       }
    struct ibv_sge sge = {};
    sge.lkey = mr->lkey;
    sge.addr = reinterpret_cast<uint64_t>(memAddr);
    sge.length = size;

    struct ibv_send_wr *bad_wr, wr = {};
    wr.wr_id = reinterpret_cast<uint64_t>(memAddr);
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_ATOMIC_FETCH_AND_ADD;
    wr.wr.atomic.remote_addr = remoteOffset,
    wr.wr.atomic.rkey = rkey,
    wr.wr.atomic.compare_add = 1,
    wr.next = nullptr; // do not forget to set this otherwise it  crashes
    if(notifyOnCompletion)
        wr.send_flags = IBV_SEND_SIGNALED;
    else
        wr.send_flags = 0;
    // 发送WR
    auto ret = ibv_post_send(cmID->qp, &wr, &bad_wr);
    if (ret)
        throw std::runtime_error("Failed to post atomic fetch and add" +
                                    std::to_string(ret) + " " + std::to_string(errno));
    // 处理错误
}

ConnectionManager::ConnectionManager(const NodeID localId,const char* localIp, int localPort, void (*_funcPtr)(void *, void *))
: localID(localId),localIP(localIp), funcPtr(_funcPtr) {

    //创建rdma事件通道
    if (!(incomingChannel = rdma_create_event_channel()))
        throw std::runtime_error("Failed to create event incomingChannel");

    if (!(outgoingChannel = rdma_create_event_channel()))
        throw std::runtime_error("Failed to create event outgoingChannel");

    //创建作为服务端用于监听的ID
    if (rdma_create_id(incomingChannel, &idForListening, NULL, RDMA_PORT_TYPE))
        throw std::runtime_error("Failed to create RDMA CM ID for listening");

    // 绑定本地ip和端口
    struct sockaddr_in *addr = new sockaddr_in;
    memset(addr, 0, sizeof(*addr));
    addr->sin_family = AF_INET;
    addr->sin_port = htons(localPort);
    inet_pton(AF_INET, localIP, &addr->sin_addr);
    localAddr = (sockaddr_in *)addr;
    if (rdma_bind_addr(idForListening, (sockaddr *)localAddr)) {
        rdma_destroy_id(idForListening);
        rdma_destroy_event_channel(outgoingChannel);
        rdma_destroy_event_channel(incomingChannel);
        throw std::runtime_error("Failed to invoke bind cm_id to local ip and port");
    }

    // 开始监听
    if (rdma_listen(idForListening, NODE_NUM)) {
        rdma_destroy_id(idForListening);
        rdma_destroy_event_channel(outgoingChannel);
        rdma_destroy_event_channel(incomingChannel);
        throw std::runtime_error("Failed to invoke bind cm_id to local ip and port");
    }

    //申请全局pd：用服务端用于监听的id的context
    if (!(pd = ibv_alloc_pd(idForListening->verbs))) {
        rdma_destroy_id(idForListening);
        rdma_destroy_event_channel(outgoingChannel);
        rdma_destroy_event_channel(incomingChannel);
        throw std::runtime_error("Failed to allocate PD");
    }

    // 创建全局共享接收队列（SRQ）
    if (USE_SRQ) {
        struct ibv_srq_init_attr srq_init_attr;
        memset(&srq_init_attr, 0, sizeof(srq_init_attr));
        srq_init_attr.attr.max_wr = GLOBAL_SRQ_SIZE;
        srq_init_attr.attr.max_sge = GLOBAL_SRQ_MAX_SGE;
        srq = ibv_create_srq(pd, &srq_init_attr);
        if (!srq) {
            throw std::runtime_error("Failed to create global shared receive queue");
        }
        srqRemainCapacity.store(GLOBAL_SRQ_SIZE-1, std::memory_order_seq_cst);
    } else {
        srq = nullptr;
    }

    // 开启一个线程去处理RDMA CM事件
    start.store(false, std::memory_order_seq_cst); //把原子变量设为false。使用原子变量是为了多线程同步
    exit.store(false, std::memory_order_acquire); //把原子变量设为false。使用原子变量是为了多线程同步
    init.store(false);
    std::thread cmEventThread(&ConnectionManager::handleIncomingCMEvent, this);

    // 等待CM监听线程的开始
    DLOG(INFO)<<("等待CM事件监听线程启动...");
    std::unique_lock<std::mutex> lock(handlerMutex);
    cmEventThread.detach();
    handlerCv.wait_for(lock, std::chrono::milliseconds(5000), [this]() {
        return start.load(std::memory_order_seq_cst); ;
    });
    if (start) {
        DLOG(INFO)<<("CM事件监听线程启动成功！");
        //线程已启动，让它开始监听CM event
        init.store(true);
        DLOG(INFO)<<("ConnectionManager初始化完成！");
    } else {
        rdma_destroy_id(idForListening);
        rdma_destroy_event_channel(outgoingChannel);
        rdma_destroy_event_channel(incomingChannel);
        throw std::runtime_error("Failed to run thread to handle incoming CMEvent");
    }
}

void ConnectionManager::handleIncomingCMEvent() {
    // 通知CM已经开始监听
    start.store(true, std::memory_order_seq_cst);
    handlerCv.notify_one();

    while (!init.load(std::memory_order_seq_cst)) {}
    DLOG(INFO)<<("CM事件监听线程开始循环");
    if (!this) {
        DLOG(INFO)<<("cm指针为空！");
    }
    //std::unique_lock<std::mutex> serverLock(inMutex, std::defer_lock);
    struct rdma_cm_event *event;    ibv_cq* cq;     ibv_qp* qp; int retryCnt = 0;
    while (!exit.load(std::memory_order_acquire)) {
        // 阻塞并监听CM事件
        if (rdma_get_cm_event(incomingChannel, &event)){
            throw std::runtime_error("Failed to get rdma cm event");
        }

        Worker* worker; MessageHandlerPartition* partition;   ibv_cq* cq;
        NodeID remoteID; sockaddr* remoteAddr;
        struct rdma_conn_param conn_param;
        switch (event->event) {
            case RDMA_CM_EVENT_CONNECT_REQUEST:
                DLOG(INFO)<<("RDMA CM:received connect request");
                DLOG(INFO)<<("为了新增MessageHandlerPartition，尝试获取连接锁");
                //serverLock.lock();
                // 为某一远端Worker分配MR资源，并将其绑定给cmID
                cq = createCQ(event->id);
                qp = createQP(event->id, cq);
                partition = new MessageHandlerPartition(event->id, funcPtr);
                partition->localID = localID;
                event->id->context = (void *)partition;
                // 将partition放入mailbox中
                // 通过postReceive的方式准备好接收远端RdmaInfo
                partition->postReceive((void *)(partition->remoteInfo), sizeof(RdmaInfo), partition->remoteInfoMR);
                DLOG(INFO)<<"postReceive as a MessageHandlerPartition: wr_id=" << reinterpret_cast<uint64_t>(partition->remoteInfo);

                // 设置连接参数
                memset(&conn_param, 0, sizeof conn_param);
                conn_param.responder_resources = RDMA_MAX_RESP_RES;
                conn_param.initiator_depth = RDMA_MAX_INIT_DEPTH;
                //响应连接
                rdma_accept(event->id, &conn_param);
                DLOG(INFO)<<("RDMA CM:作为Server响应连接...");
                // 连接建立完成
                break;
            case RDMA_CM_EVENT_ESTABLISHED:
            {
                DLOG(INFO)<<("RDMA CM:Connection established as a server.");
                // 与远端Worker交换各rkey、addr

                exchangeRdmaInfo(event->id);
                // 等待交换完信息，解析对端的IP
                remoteID = ((MessageHandlerPartition*)event->id->context)->remoteID;
                auto *sock = rdma_get_peer_addr(event->id);
                std::string ip(inet_ntoa(((sockaddr_in *)sock)->sin_addr));
                uint16_t port = ((sockaddr_in *)sock)->sin_port;
                // 等待交换完信息保存
                LOG(INFO) << "Connection established with remote node :" << remoteID << " remoteIP: " << ip << "port:" << port;
                addRemoteNodeInfo(remoteID, ip.c_str(), port);
                if(mailboxes.find(remoteID) == mailboxes.end()){
                    mailboxes.emplace(remoteID, 1);
                }else{
                    ++mailboxes[remoteID];
                }
                //serverLock.unlock();
                DLOG(INFO)<<("新增MessageHandlerPartition成功，释放连接锁");
                printMailboxNum();
                break;
            }
            case RDMA_CM_EVENT_REJECTED:
                // if (serverLock.owns_lock())
                //     serverLock.unlock();
                break;
            case RDMA_CM_EVENT_DISCONNECTED: {
                DLOG(INFO)<<("RDMA CM:Disconnected from remote node(from incoming channel).");
                //                    retryCnt = 0;

                partition = (MessageHandlerPartition *)event->id->context;
                partition->stop();
                // 删除mailboxs
                //mailboxes.erase(std::remove(mailboxes.begin(), mailboxes.end(), partition), mailboxes.end());
                if(--mailboxes[partition->remoteID] == 0){
                    DLOG(INFO)<<("mailboxes为空，删除连接的worker");
                    // 删除与对端建立的workers
                    auto it = workerMap.find(partition->remoteID);
                    if(it != workerMap.end())
                        deleteWorker(partition->remoteID, it->second->workerNum);
                }
//                    workerMap.erase(it);
                    // 删除分区释放资源
                    delete partition;

                    rdma_disconnect(event->id);
                    break;
                }
                case RDMA_CM_EVENT_DEVICE_REMOVAL:{
                    // 与事件关联的本地设备移除时，释放资源
                    DLOG(INFO)<<("RDMA CM:device removal.");
                    partition = (MessageHandlerPartition *)event->id->context;
                    delete partition;  // 释放资源
                    break;
                }
                case RDMA_CM_EVENT_TIMEWAIT_EXIT: {
                    // 队列对 (QP) 已经退出了它的 timewait 状态，现在可以被重用。
                    DLOG(INFO)<<("RDMA CM:timewait exit.");
                    break;
                }
                default:
                    DLOG(INFO)<<("unhandled cm event received");
//                    throw std::runtime_error("unhandled cm event received");
            }
            rdma_ack_cm_event(event);
        }
        DLOG(INFO)<<("CM事件处理线程结束");
    }

    ConnectionManager* ConnectionManager::getInstance(const NodeID localId, const char* localIP, int localPort, void (*funcPtr)(void *, void *)) {
        std::lock_guard<std::mutex> lock(instanceMutex);
        if (instance == nullptr && localPort >= 0) {
            instance = new ConnectionManager(localId, localIP, localPort, funcPtr);
        }
        return instance;
    }

    ConnectionManager::~ConnectionManager() {
        DLOG(INFO)<<("~ConnectionManager" );
        exit.store(true, std::memory_order_acquire);
        disconnectCv.notify_all();

        // for (auto& mr : mrList) {
        //     ibv_dereg_mr(mr);
        // }
        // for(auto addr: mrMemoryList) {
        //     free(addr);
        // }
        if (srq) {
            ibv_destroy_srq(srq);
        }
        if (pd)
            ibv_dealloc_pd(pd);
        if (incomingChannel)
            rdma_destroy_event_channel(incomingChannel);
        if (outgoingChannel)
            rdma_destroy_event_channel(outgoingChannel);
    }

    // 建立连接时用来创建理解是建立好连接池
    void ConnectionManager::initWorker(NodeID remoteNodeID, const char *remoteNodeIP, const int remoteNodePort,int initNum){
        // 只有初始化时才需要创建Worker数组
        // 创建Worker数组
        // 初始化CM
        // 确保对端的服务已启动
        for (int i = 0; i < initNum; i++) {
            // 初始化Worker
            Rdma::Worker *worker;
            // 创建worker连接
            do {
#ifdef GAUSSDB_CORE
                // 使用该编译宏包围，保证在itest utest中不会编译与内核相关的代码
                CHECK_FOR_INTERRUPTS();
#endif
                try {
                    worker = instance->addWorker(remoteNodeID, remoteNodeIP, remoteNodePort);
                } catch (std::runtime_error& e) {
                    worker = nullptr;
                    LOG(INFO) << "runtime error in initworker " << (e.what());
                } catch (std::exception &e) {
                    worker = nullptr;
                    LOG(INFO) << "catch exception in initworker " << (e.what());
                }
                if(!worker) sleep(1);
            } while (!worker);
        }
    }

    // 获取Worker
    std::shared_ptr<Rdma::Worker> ConnectionManager::getWorker(NodeID remoteNodeID){
        bool retry = false;
        again:
#ifdef GAUSSDB_CORE
        // 使用该编译宏包围，保证在itest utest中不会编译与内核相关的代码
        CHECK_FOR_INTERRUPTS();
#endif
        std::unique_lock<std::mutex> lock(outMutex);
        auto it = workerMap.find(remoteNodeID);
        // 对端可能未建立连接或者连接已删除
        // TODO 考虑负载问题
        if (it == workerMap.end()) {
            // 重新创建与该节点的连接
            auto remoteNodeInfo = remoteNodeInfos[remoteNodeID];
            // const char *remoteNodeIP = remoteNodeInfo->remoteNodeIP;
            // const int remoteNodePort = remoteNodeInfo->remoteNodePort;
            ::NVMDB::ClusterCfg clusterInfo = ::NVMDB::Cfg::Instance().ClusterInfo();
            for (const auto &pair : clusterInfo) {
                const ::NVMDB::NodeCfg &nodeCfg = pair.second;
                uint32_t nodeId = nodeCfg.m_nodeId;
                std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
                uint16_t rdmaPort = nodeCfg.m_rdmaCfg.m_rdmaPort;
                if (nodeId == remoteNodeID) {
                    LOG(INFO) << "Workers为空，尝试重建与节点" << remoteNodeID << "连接"<< "其使用的IP为" << rdmaIp << "端口为" << rdmaPort;
                    std::vector<std::shared_ptr<Rdma::Worker>> workers;
                    workerMap.emplace(remoteNodeID,std::make_shared<Workers>(workers, 0, 0));
                    lock.unlock();
                    initWorker(nodeId, rdmaIp.c_str(), rdmaPort, 5);
                    std::this_thread::sleep_for(std::chrono::seconds(1));
                }
            }

            //initWorker当前实现中会阻塞，因此需要释放锁，
            // 若能打印出retry说明重建连接成功,这里提前释放只会导致有个小间隙会导致需要建立的线程较多
            // initWorker(remoteNodeID, remoteNodeIP, remoteNodePort, 5);
            LOG(INFO) << "重建与节点 " << remoteNodeID << " 的连接成功";
            retry = true;
            goto again;
        }
        if(it->second->workerNum.load() == 0){
            lock.unlock();
            goto again;
        }
        return it->second->workers[it->second->currID++ % it->second->workerNum];
    }

    bool ConnectionManager::isDisConnection(NodeID remoteNodeID){
        if (workerMap.find(remoteNodeID) == workerMap.end() || workerMap.find(remoteNodeID)->second->workerNum == 0) {
            return true;
        }
        return false;
    }

    // 1. 建立连接时
    Rdma::Worker* ConnectionManager::addWorker(NodeID remoteNodeID, const char *ip, const int port) {
        // DLOG(INFO)<<("为了新增Worker，尝试获取连接锁...")
        std::unique_lock<std::mutex> lock(outMutex);
        // DLOG(INFO)<<("为了新增Worker，已获取连接锁...")

        // 将需要建立的对端信息保存
        addRemoteNodeInfo(remoteNodeID, ip, port);
        // 创建CM_ID
        struct rdma_cm_id* outgoingId;
        int ret = rdma_create_id(outgoingChannel, &outgoingId, nullptr, RDMA_PORT_TYPE);
        if (ret) {
            throw std::runtime_error("Failed to create RDMA CM ID");
        }

        // 解析本地地址
        struct sockaddr_in workerAddr;
        memset(&workerAddr, 0,sizeof(sockaddr_in));
        workerAddr.sin_family = AF_INET;
        workerAddr.sin_port = htons(0);
        inet_pton(AF_INET, localIP, &(workerAddr.sin_addr));
        // 绑定到建立连接的ID上
        if (rdma_bind_addr(outgoingId, (sockaddr *)&workerAddr) < 0 ) {
            rdma_destroy_id(outgoingId);
            throw std::runtime_error("Failed to invoke bind outgoingId to local ip and port!");
        }

        // 解析远端地址
        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(sockaddr_in));
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        inet_pton(AF_INET, ip, &(addr.sin_addr));
        ret = rdma_resolve_addr(outgoingId, (sockaddr *)&workerAddr, (sockaddr *)&addr, 4000);
        if (ret) {
            rdma_destroy_id(outgoingId);
            throw std::runtime_error("Failed to invoke rdma_resolve_addr");
        }

        // 判断解析地址是否成功
        rdma_cm_event* event;
        rdma_get_cm_event(outgoingChannel, &event);
        if (event->id != outgoingId || event->event != RDMA_CM_EVENT_ADDR_RESOLVED) {
            rdma_ack_cm_event(event);
            rdma_destroy_id(outgoingId);
            throw std::runtime_error("Failed to get RDMA_CM_EVENT_ADDR_RESOLVED event.");
        }
        rdma_ack_cm_event(event);

        // 解析路由
        rdma_resolve_route(outgoingId, 2000);

        // 判断解析路由是否成功
        rdma_get_cm_event(outgoingChannel, &event);
        if (event->id != outgoingId || event->event != RDMA_CM_EVENT_ROUTE_RESOLVED) {
            rdma_ack_cm_event(event);
            rdma_destroy_id(outgoingId);
            throw std::runtime_error("Failed to get RDMA_CM_EVENT_ROUTE_RESOLVED event.");
        }
        rdma_ack_cm_event(event);

        // 为连接创建QP
        ibv_cq* cq = createCQ(outgoingId);
        createQP(outgoingId, cq);

        // 提前发送receive用于接收MessageHandler信息。用mailbox充当临时的接收区
        Worker* worker = new Worker(outgoingId);
        // 等待对端的MailBoxPartition进行exchangeRdmaInfo
        worker->postReceive((void *)(worker->remoteInfo), sizeof(RdmaInfo), worker->remoteInfoMR);    // 用mailbox作为临时的接收缓冲区

        outgoingId->context = (void *) worker;
        worker->localID = localID;
        worker->remoteID = remoteNodeID;

        // 建立连接
        rdma_conn_param conn_param;
        memset(&conn_param, 0, sizeof conn_param);
        conn_param.responder_resources = RDMA_MAX_RESP_RES;
        conn_param.initiator_depth = RDMA_MAX_INIT_DEPTH;
        rdma_connect(outgoingId, &conn_param);

        // 判断建立连接是否成功
        rdma_get_cm_event(outgoingChannel, &event);
        // 远端设备未开收到是 RDMA_CM_EVENT_REJECTED
        if (event->id != outgoingId || event->event != RDMA_CM_EVENT_ESTABLISHED) {
            rdma_ack_cm_event(event);
            rdma_destroy_qp(outgoingId);
            ibv_destroy_cq(cq);
            rdma_destroy_id(outgoingId);

            DLOG(INFO)<<("Failed to get RDMA_CM_EVENT_ESTABLISHED event.");
            return nullptr;
        }

//        // 等待对端的MailBoxPartition进行exchangeRdmaInfo
//        worker->postReceive(workerRecvBuf, sizeof(RdmaInfo), workerRecvBufMR);    // 用mailbox作为临时的接收缓冲区
//        DLOG(INFO)<<("postReceive as a Worker: wr_id=" << reinterpret_cast<uint64_t>(workerRecvBuf))

        rdma_ack_cm_event(event);

        // 向对端发送Worker自身的信息
        exchangeRdmaInfo(outgoingId);

        // 判断workers是否为空
        if(workerMap.find(remoteNodeID) == workerMap.end()){
            std::vector<std::shared_ptr<Rdma::Worker>> workers;
            workers.emplace_back(std::shared_ptr<Rdma::Worker>(worker));
            workerMap.emplace(remoteNodeID,std::make_shared<Workers>(workers, 0, 0));
            //sleep(1);
        }else{
            // 添加worker到workerMap
            workerMap[remoteNodeID]->workers.emplace_back(std::shared_ptr<Rdma::Worker>(worker));
        }
        assert(workerMap.find(remoteNodeID)->second != nullptr);
        workerMap[remoteNodeID]->workerNum++;

        lock.unlock();
        DLOG(INFO)<<("新增Worker成功，连接锁释放");
        return worker;
    }

    // 2. 删除worker（断开连接时回收连接中的Woreker）
    void ConnectionManager::deleteWorker(NodeID remoteNodeID, const int num) {
        DLOG(INFO)<<("为了删除Worker，尝试获取连接锁...");
        std::unique_lock<std::mutex> lock(outMutex);
        DLOG(INFO)<<("为了删除Worker，已获取连接锁...");
        auto workers = workerMap.find(remoteNodeID);
        if (workers == workerMap.end())
            return;
        // 删除指定个数的worker
        for(auto i=0; i<num; i++) {
            // 返回最后一个worker
            auto worker = workers->second->workers.back();
            // 将该Worker从map中移出，从而停止对于它发送请求
            --workers->second->workerNum;
            workers->second->workers.pop_back();
            // 断开连接
            worker->disconnect();
            
            DLOG(INFO)<<("删除Worker成功");
            // 删除完所有worker后，删除该workerMap中的workers
            if (workers->second->workerNum == 0)
            {
                if (workers != workerMap.end()) {
                    workerMap.erase(workers);
                }
                return;
            }
        }
    }


    // low level wrapper; once returned every wc need to be checked for success
    inline int pollCompletion(ibv_cq *cq, size_t expected, ibv_wc *wcReturn) {
        int numCompletions{0};
        numCompletions = ibv_poll_cq(cq, expected, wcReturn);
        if (numCompletions < 0)
            throw std::runtime_error("Poll cq failed");
        return numCompletions;
    }

    void Connection::pollCompletionForIndex(int expected) {
        while(!pollCompletion(cq, expected, &wc));
    }

    // 获取对端Worker或MessageHandler的RdmaInfo
    void ConnectionManager::exchangeRdmaInfo(rdma_cm_id* cmID) {
        Connection* conn = (Connection *)cmID->context;
        if (conn->localType == WORKER) {
            memset(conn->localInfo, 0, sizeof (RdmaInfo));
            conn->localInfo->type = WORKER;
        }
        else {
            memset(conn->localInfo, 0, sizeof (RdmaInfo));
            conn->localInfo->type = MESSAGE_HANDLER;
        }

        conn->localInfo->mailboxAddr = conn->localMailbox;
        conn->localInfo->mailboxRKey = conn->localMailboxMR->rkey;
        conn->localInfo->nodeID = conn->localID;

        conn->postSend((void *)(conn->localInfo), sizeof(RdmaInfo), conn->localInfoMR, true);

        // 轮询CQ以等待交换完成
        int completions{0};
        ibv_wc wcs[2];
        while (completions != 2) {
            auto expected = 2 - completions; // prevents over polling the q and
            // draining it from next phase
            auto comp = pollCompletion(
                cmID->qp->send_cq, expected,
                wcs); // assumes that the completion qs are the same for send and recv
            for (int i = 0; i < comp; i++) {
                /* verify the completion status */
                if (wcs[i].status != IBV_WC_SUCCESS) {
                    throw;
                }
            }
            completions += comp;
        }
        conn->remoteMailboxRKey = conn->remoteInfo->mailboxRKey;
        conn->remoteMailbox = conn->remoteInfo->mailboxAddr;
        conn->remoteID = conn->remoteInfo->nodeID;

        if (conn->localType == WORKER) {
            DLOG(INFO)<<"RdmaInfo Exchange Succeeded as a Worker, send wr_id=" << reinterpret_cast<uint64_t>(conn->localInfo);
        } else {
            DLOG(INFO)<<"RdmaInfo Exchange Succeeded as a MessageHandlerPartition, send wr_id=" << reinterpret_cast<uint64_t>(conn->localInfo);
        }
        DLOG(INFO)<<"localMailboxAddr=" << (size_t)conn->localMailbox << ", localMailboxRKey=" << conn->localMailboxMR->rkey;
        DLOG(INFO)<<"remoteMailboxAddr=" << (size_t)conn->remoteMailbox << ", remoteMailboxRKey=" << conn->remoteMailboxRKey;
        free(conn->localInfo);
        free(conn->remoteInfo);
        deleteMR(conn->localInfoMR);
        deleteMR(conn->remoteInfoMR);
    }

    Worker::Worker(rdma_cm_id *id): Connection(id) {
        localType = WORKER;
        remoteType = MESSAGE_HANDLER;
        it = MAILBOX_SLOT_NUM-1;

        // 分配接收全局CSN
        lastCSN = (uint64_t*)malloc(sizeof(uint64_t));
        *lastCSN = 0;
        lastCSNMR =cm->createMR(lastCSN, sizeof(uint64_t));

        // 分配发送缓冲区（用于存放待发出的消息）
        sendBufMR = cm->createMR((void**)&sendBuf, sizeof(RDMAMessage));

        // 分配邮箱（用于存放接收到的信息）
        localMailboxMR = cm->createMR((void**)&localMailbox, MAILBOX_SLOT_NUM * sizeof(RDMAMessage));
    }
    Worker::~Worker() {
    //std::cout << "worker析构@@@@@!!!! 地址: " << std::hex << std::setw(16) << std::setfill('0') << reinterpret_cast<uintptr_t>(this->cmID->context) << std::endl;
    DLOG(INFO) << "worker析构@@@@@!!!! 地址: " << std::hex << std::setw(16) << std::setfill('0') << reinterpret_cast<uintptr_t>(this->cmID->context);
    // 释放全局CSN的内存
    if (lastCSN) {
        free(lastCSN);
        lastCSN = nullptr;
    }
    // 销毁全局CSN的RDMA内存区域
    if (lastCSNMR) {
        cm->deleteMR(lastCSNMR);
        lastCSNMR = nullptr;
    }
    // 销毁localMailbox中内存区域
    if(localMailbox){
        free(localMailbox);
        localMailbox = nullptr;
    }
    // 销毁remoteMailbox中内存区域
    if(remoteMailbox){
        remoteMailbox = nullptr;
    }
    if (cm){
        cm = nullptr;
    }
    // 销毁发送缓冲区的内存区域
    if(sendBuf) {
        free(sendBuf);
        sendBuf = nullptr;
    }
    // 销毁发送缓冲区的RDMA内存区域
    if (sendBufMR) {
        cm->deleteMR(sendBufMR);
        sendBufMR = nullptr;
    }
    // 销毁邮箱的RDMA内存区域
    if (localMailboxMR) {
        cm->deleteMR(localMailboxMR);
        localMailboxMR = nullptr;
    }
}

    int Worker::request(RDMAMessage *msg) {
        again:
        std::unique_lock<std::mutex> lock(sendLockMutex);
        it = (it+1) % MAILBOX_SLOT_NUM;
        while (localMailbox[it].status != MESSAGE_STATUS::AVAILABLE) {
            // 寻找可用的被远端MessageHandler所轮询的Mailbox槽位
            it = (it+1) % MAILBOX_SLOT_NUM;
        }
        localMailbox[it].status = MESSAGE_STATUS::ONFLIGHT;
        msg->status = MESSAGE_STATUS::ONFLIGHT;
        size_t res = it;
        lock.unlock();
        std::atomic_thread_fence(std::memory_order_seq_cst);
        try {
            if (sizeof(RDMAMessage) > MAX_INLINE_SIZE) {
                // 大消息不使用内联发送
                memcpy(localMailbox + res, msg, sizeof(RDMAMessage));
                postWrite(localMailbox + res, sizeof(RDMAMessage), localMailboxMR, remoteMailboxRKey, (size_t)(remoteMailbox + res), true);
            } else {
                // 内联发送
                postWrite(msg, sizeof(RDMAMessage), nullptr, remoteMailboxRKey, (size_t)(remoteMailbox + res), true);
            }
            while (!pollCompletion(cq, 1, &wc));    // 轮询CQ直到获取到完成事件
            if (wc.status != IBV_WC_SUCCESS)
                throw std::runtime_error("Failed to postWrite. This error is founded when polling completion.");
            sendQpRemainCapacity++;
        } catch (const std::exception& e) {
            LOG(INFO) << "RDMA request postwrite failed" << (e.what());
            localMailbox[res].status = MESSAGE_STATUS::AVAILABLE;
            // return -1;
            // 由于连接断开导致无法发送消息在这等待3秒重启后再重试发送
            // NOTE 此处重新发送会使用旧的worker，会导致wc.status永远不为success无限循环 当前方案：直接退出 让外部重试获取新连接
            // std::this_thread::sleep_for(std::chrono::seconds(3));
            // goto again;
        }
        return res;
    }

    //FIXME:添加优雅推出，或者引用计数，放置connection释放后的段错误问题
    RDMAMessage* Worker::busyWaitingForReply(int mailboxId, size_t milliseconds) {
        //        DLOG(INFO)<<("等待MessageHandler将数据回写到rkey=" << localMailboxMR->rkey << ", addr=" << localMailbox + mailboxId << ", mailboxIdx=" << mailboxId)
        // 忙等待，直至MessageHandler处理好消息。若超时则退出
        auto start = std::chrono::high_resolution_clock ::now();
        std::chrono::milliseconds duration;
        do {
            duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock ::now() - start);
        } while (duration.count() < milliseconds && localMailbox[mailboxId].status != MESSAGE_STATUS::REPLIED);
        //        DLOG(INFO)<<("Worker:" << this << ", mailbox:" << mailboxId << " , gets reply")

        // DCHECK(duration.count() < milliseconds);
        if (likely(duration.count() < milliseconds)) {
            sendQpRemainCapacity++;
            return localMailbox + mailboxId;
        } else {
            return nullptr;
        }
    }


    /**
     * Worker 等待远程回复的函数。
     * 
     * 检查本地邮箱的状态，直到收到回复或者超时。同时，它还会检查对端连接是否有效。
     * 
     * @param mailboxId 邮箱的ID，标识本地邮箱的索引。
     * @param replyAddr 指向回复消息的地址（RDMAMessage 类型）。
     * @param milliseconds 超时时间，以毫秒为单位。
     * 
     * @return 返回 REPLIED_TYPE 枚举值：
     *         - REPLIED_TYPE::ACCEPT：在超时时间内收到回复。
     *         - REPLIED_TYPE::DISCONNECT：对端连接已断开。
     *         - REPLIED_TYPE::TIMEOUTS：超时未收到回复。
     */    
     REPLIED_TYPE Worker::busyWaitingForReply(int mailboxId, RDMAMessage** replyAddr, size_t milliseconds) {

        auto start = std::chrono::high_resolution_clock ::now();
        std::chrono::milliseconds duration;
        do {
#ifdef GAUSSDB_CORE
            // 使用该编译宏包围，保证在itest utest中不会编译与内核相关的代码
            CHECK_FOR_INTERRUPTS();
#endif
            duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock ::now() - start);
        } while (duration.count() < milliseconds && localMailbox[mailboxId].status != MESSAGE_STATUS::REPLIED);
        //        DLOG(INFO)<<("Worker:" << this << ", mailbox:" << mailboxId << " , gets reply")

        if (likely(duration.count() < milliseconds)) {
            *replyAddr = (localMailbox + mailboxId);
            sendQpRemainCapacity++;
            return REPLIED_TYPE::ACCEPT;
        } else {
            // 对端连接已删除
            if (cm->isDisConnection(remoteID)) {
                DLOG(INFO)<<("连接已经断！！！");
                *replyAddr = nullptr;
                sendQpRemainCapacity++;
                return REPLIED_TYPE::DISCONNECT;
            }else{
                *replyAddr = nullptr;
                sendQpRemainCapacity++;
                return REPLIED_TYPE::TIMEOUTS;
            }
        }
    }

    void Worker::requestBatch(RDMAMessage* msgs, const int num) {
        std::unique_lock<std::mutex> lock(sendLockMutex);
        void *memAddrs[num];
        size_t sizes[num];
        ibv_mr *mrs[num];
        size_t rkeys[num];
        size_t remoteAddrs[num];
        int slots[num];
        for(int i=0; i<num; i++) {
            memAddrs[i] = (void *)(msgs + i);
            sizes[i] = sizeof(RDMAMessage);
            mrs[i] = nullptr;   //全部使用内联发送，不需要mrs[i]->lkey
            rkeys[i] = remoteMailboxRKey;

            // 寻找槽位
            it = (it+1) % MAILBOX_SLOT_NUM;
            while (localMailbox[it].status != MESSAGE_STATUS::AVAILABLE) {
                // 寻找可用的被远端MessageHandler所轮询的Mailbox槽位
                it = (it+1) % MAILBOX_SLOT_NUM;
            }
            remoteAddrs[i] = (size_t)(remoteMailbox + it);

            // 占用槽位并发送
            msgs[i].status = MESSAGE_STATUS::ONFLIGHT;
            localMailbox[it].status = MESSAGE_STATUS::ONFLIGHT;
            slots[i] = it; // 记录发送消息msgs[i]所使用的槽位slots[i]，用于异常处理
        }

        try {
            postWriteBatch(memAddrs, sizes, mrs, rkeys, remoteAddrs, true, num);

            // 轮询CQ以等待单边写全部完成
            int completions{0};
            ibv_wc wcs[num];
            while (completions != num) {
                auto expected = num - completions; // prevents over polling the q and
                // draining it from next phase
                auto comp = pollCompletion(
                    cmID->qp->send_cq, expected,
                    wcs); // assumes that the completion qs are the same for send and recv
                for (int i = 0; i < comp; i++) {
                    /* verify the completion status */
                    if (wcs[i].status != IBV_WC_SUCCESS) {
                        throw std::runtime_error("Failed to requestBatch.");
                    }
                }
                completions += comp;
                sendQpRemainCapacity += comp;
            }
        } catch (const std::exception& e) {
            DLOG(INFO)<<(e.what());
            for (int i=0; i<num; i++)
                localMailbox[slots[i]].status = MESSAGE_STATUS::AVAILABLE;
        }
    }

    RDMAMessage* Worker::busyWaitingForAllReply(size_t milliseconds) {
        bool allMsgGetsReply;
        auto start = std::chrono::high_resolution_clock ::now();
        std::chrono::milliseconds duration; // 记录等待时间
        do {
            allMsgGetsReply = true;
            for(int i=0; i<MAILBOX_SLOT_NUM; i++) {
                if (localMailbox[i].status == MESSAGE_STATUS::ONFLIGHT) {
                    allMsgGetsReply = false;
                    break;
                }
            }
            duration = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::high_resolution_clock ::now() - start);
        } while (!(allMsgGetsReply || duration.count() > milliseconds));
        return localMailbox;
    }

    /**
    * 函数名称：Worker::atomicFAA
    * 功能描述：通过RDMA原子将对端的数据增加一
    * 输入参数：
    * size_t rkey remoteOffset注册的MR
    * size_t remoteOffset 远端内存地址（CSN地址<mate Clint>中保存）
    * uint64_t &csn 返回全局版本CSN
    * 输出参数：
    * bool
    */
    bool Worker::atomicFAA(uintptr_t remoteOffset,size_t rkey, uint64_t &csn)
    {
        postSendFaa(lastCSN, sizeof(uint64_t), lastCSNMR, true, rkey, (uintptr_t)remoteOffset);
        while (!pollCompletion(cq, 1, &wc));
        if (wc.status != IBV_WC_SUCCESS)
        {
            sendQpRemainCapacity++;
            return false;
        }
        sendQpRemainCapacity++;
        csn = *lastCSN;
        return true;
    }


 // -----------------------------------------------------------------------------------------------------------------
    /*
     * postRead Example
     * */
    void Worker::postReadUndo(char *msg, ibv_mr* msgMR){
        std::cout << "开始write" << std::endl;
        std::strcpy(msg, "undo-test:postWrite");
        postWrite(msg, sizeof(msg), msgMR, remoteMailboxRKey, (size_t)remoteMailbox, true);
        while (!pollCompletion(cq, 1, &wc));
        if (wc.status != IBV_WC_SUCCESS)
            throw std::runtime_error("Failed to postRead. This error is founzd when polling completion.");
        addSendQpRemainCapacity();
        std::cout << "结束write" << std::endl;

        std::cout << "开始read" << std::endl;
        postRead(localMailbox, sizeof(msg), localMailboxMR, true, remoteMailboxRKey, (size_t)remoteMailbox);
        while (!pollCompletion(cq, 1, &wc));
        if (wc.status != IBV_WC_SUCCESS)
            throw std::runtime_error("Failed to postRead. This error is founded when polling completion.");
        addSendQpRemainCapacity();
        std::cout << "结束read" << std::endl;
    }

    /*
     *  FetchAdd  Example
     *  */
    void Worker::addCSNExample(size_t rkey, uintptr_t remoteOffset){
        Rdma::ConnectionManager *CM = Rdma::ConnectionManager::getInstance();
        // 临时接收上一个版本的CSN
        uint64_t * tmp = (uint64_t*)malloc(sizeof(uint64_t));
        uint64_t CSN;
        *tmp = 0;
        ibv_mr* tmpMR = cm->createMR(tmp, sizeof(uint64_t));
        std::cout << "开始read" << std::endl;
        postRead(tmp, sizeof(uint64_t), tmpMR, true, rkey, (size_t)remoteOffset);
        while (!pollCompletion(cq, 1, &wc));
        if (wc.status != IBV_WC_SUCCESS)
            throw std::runtime_error("Failed to postRead. This error is founded when polling completion.");
        sendQpRemainCapacity++;
        std::cout << "tmp:" << *tmp << std::endl;
        std::cout << "结束read" << std::endl;

        std::cout << "开始对远端地址原子增加" << std::endl;
        atomicFAA(remoteOffset, rkey, CSN);
        std::cout << "CSN:" <<CSN  << std::endl;

        std::cout << "开始read" << std::endl;
        postRead(tmp, sizeof(uint64_t), tmpMR, true, rkey, (size_t)remoteOffset);
        while (!pollCompletion(cq, 1, &wc));
        if (wc.status != IBV_WC_SUCCESS)
            throw std::runtime_error("Failed to postRead. This error is founded when polling completion.");
        sendQpRemainCapacity++;
        std::cout << "CSN-tmp:" << *tmp << std::endl;
        std::cout << "结束read" << std::endl;
    }
// -----------------------------------------------------------------------------------------------------------------

    MessageHandlerPartition::MessageHandlerPartition(rdma_cm_id *cmID, void (*_funcPtr)(void *, void *)): Connection(cmID),funcPtr(_funcPtr) {
        localType = MESSAGE_HANDLER;
        remoteType = WORKER;

        // 分配发送缓冲区（用于存放待发出的消息）
        sendBufMR = cm->createMR((void**)&sendBuf,  MAILBOX_SLOT_NUM * sizeof(RDMAMessage));

        bool hit = false;   // 是否找到
        for(auto it = cm->handlers.begin(); it != cm->handlers.end(); ++it) {
            handler = *it;
            for(partitionID = 0; partitionID < MESSAGE_HANDLER_MAILBOX_NUM; partitionID++) {
                if (!handler->isPartitionBusy[partitionID].load(std::memory_order_seq_cst)) {
                    hit = true;
                    break;
                }
            }
            if (hit)
                break;
        }

        if (hit) {
            // 有空闲邮箱，分派给此次建立连接的远端Worker
            localMailboxMR = handler->memoryMR;
            localMailbox = handler->memory + partitionID * MAILBOX_SLOT_NUM;
            memset(localMailbox, 0, MAILBOX_SLOT_NUM * sizeof(RDMAMessage));
            handler->isPartitionBusy[partitionID].store(true, std::memory_order_seq_cst);
            handler->partitions[partitionID] = this;
        } else {
            // 没有空闲邮箱，需新增MessageHandler（包括若干个邮箱以及一个轮询邮箱的线程）
            partitionID = 0;
            handler = new MessageHandler();
            localMailboxMR = handler->memoryMR;
            localMailbox = handler->memory;
            memset(localMailbox, 0, MAILBOX_SLOT_NUM * sizeof(RDMAMessage));
            handler->isPartitionBusy[partitionID].store(true, std::memory_order_seq_cst);
            handler->partitions[partitionID] = this;
            cm->handlers.push_back(handler);
            handler->run();
        }
    }

    MessageHandler::MessageHandler() {
        memoryMR = ConnectionManager::getInstance()->createMR((void **)&memory, MESSAGE_HANDLER_MAILBOX_NUM * MAILBOX_SLOT_NUM * sizeof(RDMAMessage));
        memset(memory, 0,  MESSAGE_HANDLER_MAILBOX_NUM * MAILBOX_SLOT_NUM * sizeof(RDMAMessage));
        for(int i=0; i<MESSAGE_HANDLER_MAILBOX_NUM; i++)
            isPartitionBusy[i].store(false, std::memory_order_seq_cst);
    }

    MessageHandler::~MessageHandler() {

    }

    void MessageHandlerPartition::stop() {
        //        int i;
        //        bool noMsgRemain = false;
        //        while (!noMsgRemain) {
        //            noMsgRemain = true;
        //            for(i=0; i<MAILBOX_SLOT_NUM; i++) {
        //                if (localMailbox[i].status) {
        //                    noMsgRemain = false;
        //                    break;
        //                }
        //            }
        //        }
        // 将邮箱标志位重置为false，防止由于意外断连而造成本地mailbox中还有消息（此时连接已经断开，不可能处理这些消息了）
        for (int j=0; j<MAILBOX_SLOT_NUM; j++) {
            localMailbox[j].status = MESSAGE_STATUS::AVAILABLE;
        }
        handler->isPartitionBusy[partitionID].store(false, std::memory_order_seq_cst);

        // 检查handler里所有的邮箱是否都空闲，若都空闲则取消该线程
        bool handlerBusy = false;
        for(int j=0; j<MESSAGE_HANDLER_MAILBOX_NUM; j++) {
            if (handler->isPartitionBusy[j].load(std::memory_order_seq_cst)) {
                handlerBusy = true;
                break;
            }
        }
        if (!handlerBusy) {
            // 让handler不能被新的连接所获取到
            cm->handlers.erase(std::remove(cm->handlers.begin(), cm->handlers.end(), handler), cm->handlers.end());
            // 再次检查是否所有邮箱都空闲。这样做是为了防止在erase之前有新的连接占用了handler的邮箱
            for(int j=0; j<MESSAGE_HANDLER_MAILBOX_NUM; j++) {
                if (handler->isPartitionBusy[j].load(std::memory_order_seq_cst)) {
                    handlerBusy = true;
                    break;
                }
            }
            if (!handlerBusy) {
                // 所有邮箱都断开时，释放handler
                handler->stop();
                delete handler;
            } else {
                cm->handlers.push_back(handler);
            }
        }
    }

    void MessageHandler::run() {
        std::promise<bool> prom;
        std::future<bool> fut = prom.get_future(); // 用于等待线程启动
        exit.store(false, std::memory_order_seq_cst); // 用于设置线程什么时候结束
        threadStop.store(false, std::memory_order_seq_cst);
        std::thread pollMsgThread(&MessageHandler::handle, this, std::ref(prom));
        th = &pollMsgThread;
        pollMsgThread.detach();
        fut.get(); // 等待线程启动
    }

    void MessageHandler::handle(std::promise<bool>& prom) {
        prom.set_value(true); // 通知run()方法线程运行成功
        DLOG(INFO)<<("MessageHandler线程启动成功");
        int idx = 0, i;
        const int capacity = MESSAGE_HANDLER_MAILBOX_NUM * MAILBOX_SLOT_NUM;
        bool receivedMsg;
        // exit 等于false时表示不退出 只有hander停止时改为ture以及再次检查一边邮箱是否处理完
        while (receivedMsg || !exit.load(std::memory_order_acquire)) {
            // 轮询所有mailbox并返回找到的第一个消息，如果轮询一圈没找到则返回-1。（mailbox里的标志变量和payload里的Message是一一对应的，即下标相等）
            receivedMsg = false;
            for(i=0; i<capacity; i++) {

                if (memory[idx].status == MESSAGE_STATUS::ONFLIGHT) {
                    receivedMsg = true;
                     // 现在用多线程异步处理消息，所以要立刻改回已处理状态
                    memory[idx].status = MESSAGE_STATUS::AVAILABLE;
                    break;
                }
                idx = (idx + 1) % capacity;
            }
            if (receivedMsg) {
                // partitions[idx / MAILBOX_SLOT_NUM]->process(idx % MAILBOX_SLOT_NUM);
                // std::thread(&MessageHandlerPartition::process, partitions[idx / MAILBOX_SLOT_NUM], idx % MAILBOX_SLOT_NUM).detach();
                NVMDB::g_threadPool->enqueue(&MessageHandlerPartition::process, partitions[idx / MAILBOX_SLOT_NUM], idx % MAILBOX_SLOT_NUM);
            }
        }
        threadStop.store(true, std::memory_order_seq_cst);  // 通知stop方法：此线程已停止
        DLOG(INFO)<<("MessageHandler线程成功停止工作");
    }

    void MessageHandlerPartition::process(int idx) {
        // 设置线程名称
        char threadName[16]; // 16字节限制
        snprintf(threadName, sizeof(threadName), "RDMAHandler_%d", idx);
        pthread_setname_np(pthread_self(), threadName);
        funcPtr(&localMailbox[idx], &sendBuf[idx]);
        // std::cout<<"发送数据："<<std::to_string(sendBuf->payload.data[0])<<std::endl;
        postWrite(sendBuf + idx, sizeof(RDMAMessage), sendBufMR, remoteMailboxRKey, (size_t)(remoteMailbox + idx), true);
        // 轮询CQ直到获取到完成事件
        while (!pollCompletion(cq, 1, &wc));    
        if (wc.status != IBV_WC_SUCCESS)
            throw std::runtime_error("MH Failed to postWrite. This error is founded when polling completion.");
        // 重新将mailbox对应位置的标志位设置为false，表示此处没有待处理的消息
        sendQpRemainCapacity++;
    }

    void MessageHandler::stop() {
        exit.store(true, std::memory_order_release);

        // 先等线程停止工作
        while (!threadStop.load(std::memory_order_seq_cst)) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }

    void ConnectionManager::deleteMR(ibv_mr *mr)
    {
        // 销毁注册的mr内存
        ibv_dereg_mr(mr);
        // cm->mrList.remove(mr);
    }

    ibv_mr* ConnectionManager::createMR(void* buffer, size_t size) {
        ConnectionManager* cm = ConnectionManager::getInstance();
        ibv_mr* mr = ibv_reg_mr(cm->pd, buffer, size, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_ATOMIC);
        if (!mr) {
            throw std::runtime_error("Failed to register MR");
        }
        // std::lock_guard<std::mutex> lock(cm->mrMutex);
        // cm->mrList.push_back(mr);
        return mr;
    }

    ibv_mr* ConnectionManager::createMR(void** buffer, size_t size) {
        if (!buffer || !size) {
            return nullptr;
        }
        ConnectionManager* cm = ConnectionManager::getInstance();
        *buffer = malloc(size);
        memset(*buffer, 0, size);
        ibv_mr* mr = ibv_reg_mr(cm->pd, *buffer, size, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_ATOMIC);
        if (!mr) {
            throw std::runtime_error("Failed to register MR");
        }
        // std::lock_guard<std::mutex> lock(cm->mrMutex);
        // cm->mrList.push_back(mr);
        // cm->mrMemoryList.push_back(*buffer);
        return mr;
    }

    ibv_qp* ConnectionManager::createQP(rdma_cm_id* cmID, ibv_cq* cq) {
        //为连接创建qp，使用全局cq和srq
        struct ibv_qp_init_attr init_attr;
        memset(&init_attr, 0, sizeof(ibv_qp_init_attr));
        init_attr.cap.max_send_wr = QP_MAX_SEND_WR; // 2048;
        init_attr.cap.max_recv_wr = QP_MAX_RECV_WR; // 2048;
        init_attr.cap.max_recv_sge = QP_MAX_SEND_SGE;
        init_attr.cap.max_send_sge = QP_MAX_RECV_SGE;
#ifdef USE_INLINE
        init_attr.cap.max_inline_data = MAX_INLINE_SIZE;
#endif
        init_attr.qp_type = IBV_QPT_RC; //使用Reliable Connection
        init_attr.send_cq = cq;
        init_attr.recv_cq = cq;
        init_attr.srq = srq;
        init_attr.sq_sig_all = 0;

        ibv_qp* qp;
        if (cmID) {
            if (rdma_create_qp(cmID, pd, &init_attr)) {
                std::cerr << "创建qp失败: " << strerror(errno) << std::endl;
                throw std::runtime_error("Failed to create QP for Connection");
            }
            qp = cmID->qp;
        } else {
            qp = ibv_create_qp(pd, &init_attr);
            if (!qp) {
                throw std::runtime_error("Failed to create QP for ConnectionManager");
            }
        }
        // qpList.push_back(qp);
        return qp;
    }

    ibv_cq* ConnectionManager::createCQ(rdma_cm_id* cmID) {
        struct ibv_cq *cq = ibv_create_cq(cmID->verbs, CQ_CQE, nullptr, nullptr, 0);
        if (!cq)
            throw std::runtime_error("Could not create cq");
        else
            // cqList.push_back(cq);
        if (ibv_req_notify_cq(cq, 0)) {
            DLOG(INFO)<<("Could not request CQ notification\\n");
        }
        return cq;
    }

    void ConnectionManager::printMailboxNum() {
        for (auto it = mailboxes.begin(); it != mailboxes.end(); ++it) {
            std::cout << "RemoteNodeID: " << it->first << ", MailboxNum: " << it->second << std::endl;
    }
    }

    void ConnectionManager::addRemoteNodeInfo(NodeID remoteNodeID, const char *remoteNodeIP, const int remoteNodePort) {
        // 可能会重复添加所以需要判断是否已经存在
        std::unique_lock<std::mutex> lock(nodeMutex);
        auto it = remoteNodeInfos.find(remoteNodeID);
        if (it == remoteNodeInfos.end())
        {
            // 创建节点信息
            remoteNodeInfos.emplace(remoteNodeID,std::make_shared<RemoteNodeInfo>(remoteNodeID, remoteNodeIP, remoteNodePort));
        }
        assert(remoteNodeInfos.size() <= NODE_NUM);
    }

    /**
     * 用于给单例的ConnectionManager释放资源
     */
    class ConnectionManager::ResourceRelease {
    public:
        ~ResourceRelease() {
            ConnectionManager* cm = ConnectionManager::getInstance();
            if (cm) {
                DLOG(INFO)<<("执行ConnectionManager的析构函数...");
                delete cm;
            }
        }
    };
    ConnectionManager::ResourceRelease release;
}