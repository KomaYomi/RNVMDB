#pragma once

#include <rdma/rdma_cma.h>
#include <infiniband/verbs.h>
#include <iostream>
#include <vector>
#include <stdexcept>
#include <arpa/inet.h>
#include <map>
#include <set>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <queue>
#include <future>
#include "message.h"
#include "error_code.h"

typedef uint32_t NodeID;

#define CONNECTION_RECV_BUF_SIZE 1048576
#define CONNECTION_SEND_BUF_SIZE 1048576

#define RDMA_PORT_TYPE rdma_port_space::RDMA_PS_TCP

#define NODE_NUM 1024

#define USE_SRQ false
#define GLOBAL_SRQ_SIZE 512
#define GLOBAL_SRQ_MAX_SGE 16

#define USE_INLINE true
#define MAX_INLINE_SIZE  828 //828

#define DEBUG 1
#define DEBUG_LOG(str) if(DEBUG){std::cout << str << std::endl;}

#define RDMA_MAX_RESP_RES 0xFF
#define RDMA_MAX_INIT_DEPTH 0xFF

#define QP_MAX_SEND_WR 2048
#define QP_MAX_RECV_WR 2048
#define QP_MAX_SEND_SGE 1
#define QP_MAX_RECV_SGE 1
#define CQ_CQE MAILBOX_SLOT_NUM

#define MAILBOX_SLOT_NUM 1024
#define MESSAGE_HANDLER_MAILBOX_NUM 5

#define MAX_DATA_SIZE 4096

namespace Rdma {

class ConnectionManager;
class Connection;
class Worker;
class MessageHandlerPartition;
class MessageHandler;
// 全局申明线程安全的Vector
template<typename T>
class ThreadSafeVector;

enum Type {
    RDMA_CM = 0,
    WORKER = 1,
    MESSAGE_HANDLER = 2,
    DATA_PROVIDER = 3,
};

struct RdmaInfo {
    // 存放消息标志位
    uint32_t mailboxRKey;
    RDMAMessage* mailboxAddr;

    Type type;
    NodeID nodeID;
};

/**
 *  线程安全的动态数组，用于维护基本，连接资源的创建与销毁
 *  返回共享指针
 */
template <typename T>
class ThreadSafeVector {
private:
    std::vector<T> vec;
    mutable std::mutex mtx; // mutable允许在const成员函数中修改

public:
    // 禁止拷贝和赋值操作
    ThreadSafeVector(const ThreadSafeVector& ) = delete;
    ThreadSafeVector& operator=(const ThreadSafeVector& ) = delete;


    // 自定义移动构造函数
    ThreadSafeVector(ThreadSafeVector&& other) noexcept
    : vec(std::move(other.vec)), mtx() {
        // 这里不移动 std::mutex，而是创建一个新的实例
    }

    // 自定义移动赋值操作符
    ThreadSafeVector& operator=(ThreadSafeVector&& other) noexcept {
        if (this != &other) {
            vec = std::move(other.vec);
            mtx = std::mutex(); // 创建一个新的 std::mutex 实例
        }
        return *this;
    }


    // 构造函数
    ThreadSafeVector() = default;

    // 添加元素
    void push_back(const T& value) {
        std::lock_guard<std::mutex> lock(mtx);
        vec.push_back(value);
    }

    void push_back(T&& value) {
        std::lock_guard<std::mutex> lock(mtx);
        vec.push_back(std::move(value));
    }


    template <typename... Args>
    void emplace_back(Args&&... args) {
        std::lock_guard<std::mutex> lock(mtx);
        vec.emplace_back(std::forward<Args>(args)...);
    }

    // 访问元素 - at() 方法
    T& at(size_t index) {
        std::lock_guard<std::mutex> lock(mtx);
        if (index >= vec.size()) {
            throw std::out_of_range("下标越界了！，请注意下标噢");
        }
        return vec[index];
    }

    const T& at(size_t index) const {
        std::lock_guard<std::mutex> lock(mtx);
        if (index >= vec.size()) {
            throw std::out_of_range("下标越界了！，请注意下标噢");
        }
        return vec[index];
    }

    // 访问元素 - operator[] 方法
    T& operator[](size_t index) {
        std::lock_guard<std::mutex> lock(mtx);
        if (index >= vec.size()) {
            throw std::out_of_range("下标越界了！，请注意下标噢");
        }
        return vec[index];
    }

    const T& operator[](size_t index) const {
        std::lock_guard<std::mutex> lock(mtx);
        if (index >= vec.size()) {
            throw std::out_of_range("下标越界了！，请注意下标噢");
        }
        return vec[index];
    }

    // 获取元素数量
    size_t size() const {
        std::lock_guard<std::mutex> lock(mtx);
        return vec.size();
    }

    // 清空容器
    void clear() {
        std::lock_guard<std::mutex> lock(mtx);
        vec.clear();
    }

    // 检查容器是否为空
    bool empty() const {
        std::lock_guard<std::mutex> lock(mtx);
        return vec.empty();
    }

    // 删除元素 - 接受迭代器参数
    void erase(typename std::vector<T>::iterator it) {
        std::lock_guard<std::mutex> lock(mtx);
        vec.erase(it);
    }

    void erase(typename std::vector<T>::iterator first, typename std::vector<T>::iterator last) {
    std::lock_guard<std::mutex> lock(mtx);
    vec.erase(first, last);
    }

    // 删除元素
    void erase(size_t index) {
        std::lock_guard<std::mutex> lock(mtx);
        if (index >= vec.size()) {
            throw std::out_of_range("下标越界了！，请注意下标噢");
        }
        vec.erase(vec.begin() + index);
    }

    // 获取第一个元素的引用（用于队列操作）
    T& front() {
        std::lock_guard<std::mutex> lock(mtx);
        return vec.front();
    }

    const T& front() const {
        std::lock_guard<std::mutex> lock(mtx);
        return vec.front();
    }

    // 获取最后一个元素的引用（用于队列操作）
    T& back() {
        std::lock_guard<std::mutex> lock(mtx);
        return vec.back();
    }

    const T& back() const {
        std::lock_guard<std::mutex> lock(mtx);
        return vec.back();
    }

    // 移除最后一个元素
    void pop_back() {
        std::lock_guard<std::mutex> lock(mtx);
        vec.pop_back();
    }


    // 提供 begin 和 end 方法
    decltype(auto) begin() {
        std::lock_guard<std::mutex> lock(mtx);
        return std::begin(vec);
    }

    decltype(auto) end() {
        std::lock_guard<std::mutex> lock(mtx);
        return std::end(vec);
    }

    decltype(auto) begin() const {
        std::lock_guard<std::mutex> lock(mtx);
        return std::begin(vec);
    }

    decltype(auto) end() const {
        std::lock_guard<std::mutex> lock(mtx);
        return std::end(vec);
    }

};

class Connection {
public:
    Connection(rdma_cm_id* id);
    ~Connection();  // 释放资源
    void printQPState();
    void printSQDrain();
    // -----单边读写---------
    // 1. 提供单边读写时，轮询完成队列后，手动添加QP数量
    void addSendQpRemainCapacity();
    // 2. 提供给index来单边写接口
    void postWriteForIndex(void *memAddr, size_t size, ibv_mr* mr, size_t rkey, size_t remoteAddr, bool onCompletionNotify);
    void pollCompletionForIndex(int exception);
    // 3. 单纯的单边读写接口
    void postWrite(void *memAddr, size_t size, ibv_mr* mr, size_t rkey, size_t remoteAddr, bool onCompletionNotify);
    void postRead(void *memAddr, size_t size, ibv_mr *mr,bool notifyOnCompletion,
                    size_t rkey, size_t remoteOffset, size_t wcId);
    // 4. 原子操作
    void postSendFaa(void *memAddr, size_t size, ibv_mr *mr,bool notifyOnCompletion,size_t rkey, size_t remoteOffset);

    protected:
    void postSend(void *memAddr, size_t size, ibv_mr* mr, bool notifyOnCompletion);
    void postReceive(void *memAddr, size_t size, ibv_mr* mr);
    void postSendWithImm(void *memAddr, size_t size, ibv_mr* mr, bool notifyOnCompletion, NodeID nodeID);
    void postWriteBatch(void **memAddrs, size_t *sizes, ibv_mr **mrs, size_t *rkeys, size_t *remoteAddrs, bool notifyOnComplete, int count);

    //        //删除复制构造函数
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;

    // 该连接对应Worker或MessageHandler的编号
    size_t typeId;
    Type localType;
    Type remoteType;

    //用于实现通信
    friend class ConnectionManager;
    rdma_cm_id* cmID;
    ibv_qp* qp;
    ibv_cq* cq;
    ibv_wc wc;

    //用于消息交换时辨认身份、存储对方信息
    NodeID localID;
    NodeID remoteID;

    //用于获取全局信息
    ConnectionManager* cm;

    // 本地邮箱
    RDMAMessage* localMailbox;
    ibv_mr* localMailboxMR;

    // 发送缓冲区：一个用于发送数据，一个用于发送标志
    RDMAMessage* sendBuf;
    ibv_mr* sendBufMR;

    // 远端交换信息
    RdmaInfo * remoteInfo;
    RdmaInfo * localInfo;
    ibv_mr* remoteInfoMR;
    ibv_mr* localInfoMR;
    
    // 远端邮箱（用于存放标志位）
    uint32_t remoteMailboxRKey;
    RDMAMessage* remoteMailbox;    // 不是整个邮箱的首地址，而是该连接对应的地址

    // 用于防止qp drain
    size_t sendQpRemainCapacity;
};
// Workers类
struct Workers {
    // 存储worker指针
    std::vector<std::shared_ptr<Rdma::Worker> > workers;
    // 包含多少worker
    std::atomic<uint32_t> workerNum;
    // 现在轮询用到那个worker这样worker使用的是对等的
    std::atomic<uint32_t> currID;
    Workers(std::vector<std::shared_ptr<Rdma::Worker> > _workers, int _workerNum,
            int _currID) : workers(std::move(_workers)), workerNum(_workerNum), currID(_currID) {
    }
};

// 保存基本的连接信息
struct RemoteNodeInfo {
    RemoteNodeInfo(NodeID _remoteNodeID,
                   const char *_remoteNodeIP="0.0.0.0",
                   const int _remoteNodePort=0):remoteNodeID(_remoteNodeID), remoteNodeIP(_remoteNodeIP), remoteNodePort(_remoteNodePort){}
    NodeID remoteNodeID;
    const char *remoteNodeIP;
    const int remoteNodePort;
};

class ConnectionManager {
public:
    // 1. 建立连接时
    Worker* addWorker(NodeID remoteNodeID, const char *ip, const int port);
    // 2. 建立连接时用来创建理解是建立好连接池
    void initWorker(NodeID remoteNodeID, const char *remoteNodeIP, const int remoteNodePort, int initNum);
    // 3. 删除worker（断开连接时回收连接中的Woreker）
    void deleteWorker(NodeID remoteNodeID, const int num);
    // 4. 获取worker
    std::shared_ptr<Rdma::Worker> getWorker(NodeID remoteNodeID);

    // 5. 判断是否断开连接
    bool isDisConnection(NodeID remoteNodeID);

    // 节点信息的增加(只增加)
    void addRemoteNodeInfo(NodeID remoteNodeID, const char *remoteNodeIP, const int remoteNodePort);

    void printMailboxNum();

    //自动分配内存空间并创建MR。这些MR在结束时会自动释放，占用的内存也会自动释放。
    ibv_mr* createMR(void** buffer, size_t size);
    //在已分配好的内存空间上创建MR。这些MR在结束时会自动释放（但占用的内存当然不会自动释放）。
    ibv_mr* createMR(void* buffer, size_t size);

    void deleteMR(ibv_mr *mr);
    //单例模式的设置
    ConnectionManager(const ConnectionManager&) = delete;
    ConnectionManager& operator=(const ConnectionManager&) = delete;
    static ConnectionManager* getInstance(const NodeID localId = -1, const char* localIP = nullptr, int localPort = -1, void (*funcPtr)(void *, void *) = nullptr);
    ~ConnectionManager();
    //结束时回收内存、释放资源
    class ResourceRelease;
private:
    //单例模式
    ConnectionManager(const NodeID localId, const char* localIp, int localPort, void (*funcPtr)(void *, void *));

    // 管理远端连接的信息 不对其连接信息删除（1. 主动建立连接添加 2.被动建立连接时也添加到remoteNodeInfo中 3.配置文件初始化时）
    std::map<NodeID, std::shared_ptr<RemoteNodeInfo>> remoteNodeInfos;

    static ConnectionManager* instance;
    static std::mutex instanceMutex;  //防止getInstance在线程间不同步

    //维护本节点信息
    struct sockaddr_in* localAddr;
    // 维护本节点的IP
    const char* localIP;

    //维护远端节点信息、以及到节点的连接信息
    std::map<NodeID, sockaddr_in*>* addrMap;
    // std::map<NodeID, std::vector<Worker*>> workerMap;
    // 修改为共享的Worker指针
    std::map<NodeID, std::shared_ptr<Workers>> workerMap;

    //维护所有的MR、QP、CQ
    std::vector<void*> mrMemoryList;
    std::vector<ibv_mr*> mrList;
    // 由于vector线程不安全所以需加锁防止多线程并发访问
    std::mutex mrMutex;

    // std::vector<ibv_cq*> cqList;
    // std::vector<ibv_qp*> qpList;
    ibv_qp* createQP(rdma_cm_id* cmID, ibv_cq* cq);
    ibv_cq* createCQ(rdma_cm_id* cmID);

    //指定所有连接所使用的网卡设备、事件通道
    rdma_event_channel* incomingChannel = nullptr;
    rdma_event_channel* outgoingChannel = nullptr;
    ibv_pd* pd = nullptr;

    //监听RDMA CM Event、管理连接、出错处理
    void handleIncomingCMEvent();
    std::mutex handlerMutex;
    std::condition_variable handlerCv;
    std::atomic<bool> start; //线程已经开始
    std::atomic<bool> exit;  //程序即将结束
    std::atomic<bool> init;  //初始化已经完成
    friend class Connection;
    friend class Worker;
    friend class MessageHandlerPartition;

    //消息交换
    void handleCompleteEvent();
    rdma_cm_id* idForListening;
    ibv_srq* srq; //连接共用全局共享接收队列

    //用于建立连接时的同步
    std::mutex buildConnectionMutex; //主动或被动发起连接时，保证同时只有一个线程在获取CM Event、使用发送缓冲区(workerSendBuf)交换RdmaInfo

    //用于Worker建立连接时和断开连接时的同步（outgoingChannel）
    std::mutex outMutex;

    //用于建立连接时的同步（incomingChannel）
    std::mutex inMutex; //主动或被动发起连接时，保证同时只有一个线程在获取CM Event、使用发送缓冲区(workerSendBuf)交换RdmaInfo

    // 管理节点信息
    std::mutex nodeMutex;

    //用于断开连接时的同步
    std::mutex disconnectMutex;
    std::condition_variable disconnectCv;

    //用于发消息时标识自己身份
    NodeID localID;

    //用于srq的计数
    std::atomic<size_t> srqRemainCapacity;
 
    // 扩容、缩容
    MessageHandlerPartition* addMessageHandler();
    void deleteMessageHandler(MessageHandlerPartition* mh);
    void exchangeRdmaInfo(rdma_cm_id* cmID);    // 等待RdmaInfo交换的完成

    // 维护MessageHandler（一个handler管多个mailbox）
    std::vector<MessageHandler*> handlers;
    // 维护和远端Worker的连接
    //std::vector<MessageHandlerPartition*> mailboxes;
    std::map<NodeID, int> mailboxes;
    // 消息的具体处理逻辑
    void (*funcPtr)(void *, void *);
};

class Worker: public Connection {
private:
    friend class ConnectionManager;
    size_t it; // 每次从it开始轮询整个mailbox
    std ::mutex sendLockMutex;
    void disconnect();
public:
    Worker(rdma_cm_id* id);
    ~Worker();
    int request(RDMAMessage *msg);    // 返回mailboxID，（0~MAILBOX_SLOT_NUM-1）。如果失败则返回-1
    void requestBatch(RDMAMessage* msgs, const int num);
    RDMAMessage* busyWaitingForReply(int mailboxId, size_t milliseconds);
    REPLIED_TYPE busyWaitingForReply(int mailboxId, RDMAMessage**, size_t milliseconds);
    RDMAMessage* busyWaitingForAllReply(size_t milliseconds);

    // 简短的单边读写示例
    void postReadUndo(char *msg,ibv_mr* msgMR);
    // -------------------------------原子--------------------------------
    void addCSNExample(size_t rkey, size_t remoteOffset);
    bool atomicFAA(size_t remoteOffset, size_t rkey,  uint64_t &csn);
    // 临时接收上一个版本的CSN
    uint64_t * lastCSN;
    ibv_mr* lastCSNMR;
    // -------------------------------------------------------------------

    //删除复制构造函数
    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;
};

class MessageHandlerPartition: public Connection {
    friend class ConnectionManager;
    friend class MessageHandler;
private:
    // 处理消息。
    void process(int idx);
    // 负责轮询它的MessageHandler
    MessageHandler* handler;
    int partitionID; // 这是handler的第几号mailbox，从0开始计
    void (*funcPtr)(void *, void *);
public:
    MessageHandlerPartition(rdma_cm_id* cmID, void (*funcPtr)(void *, void *));

    void stop(); // 释放掉邮箱。因为是Worker侧主动发起disconnect，此处默认没有尚未处理完的消息

    //删除复制构造函数
    MessageHandlerPartition(const MessageHandlerPartition&) = delete;
    MessageHandlerPartition& operator=(const MessageHandlerPartition&) = delete;
};

// MessageHandler包括若干个邮箱以及一个轮询邮箱的线程
class MessageHandler {
private:
    friend class MessageHandlerPartition;
    MessageHandlerPartition* partitions[MESSAGE_HANDLER_MAILBOX_NUM];
    RDMAMessage *memory;    // 为 MESSAGE_HANDLER_MAILBOX_NUM 个 Mailbox 统一分配内存、申请MR
    ibv_mr* memoryMR;

    std::atomic<bool> isPartitionBusy[MESSAGE_HANDLER_MAILBOX_NUM];
    int it;
    std::atomic<bool> exit; // 初始为false，线程需要结束时设置为true
    std::atomic<bool> threadStop; // 初始为false，线程结束后设置为true
    std::thread* th;
public:
    MessageHandler();
    ~MessageHandler();
    void run();
    void handle(std::promise<bool>& prom);
    void stop();
};
extern ConnectionManager *g_connectionManager;
}