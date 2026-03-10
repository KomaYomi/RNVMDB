#include "Node.h"

#include <atomic>
#include <cstring>
#include <utility>

#include "common.h"
#include "Thread.h"
#include "lock_Agent.h"
#include "nvm_cfg.h"
#include "rdma/connection_manager.h"
#include "rdma/message.h"
#include "common_message.h"
#include "index/thread_pool.h"
#include "hash_client.h"
#include "nvm_table.h"
#include "node_state.h"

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

#define LOG(severity) google::LogMessage(__FILE__, __LINE__, google::GLOG_##severity).stream()

// 如果需要使用内核中的级别需要将宏还原回去  暂时还没发现有用到的地方
// #pragma pop_macro("WARNING")
// #pragma pop_macro("ERROR")
namespace Lock {
extern ReceiveThread *receiveThread;
thread_local Table *Table::currentTable = nullptr;
// Node::Node(NodeID id, std::string &&logFileName, std::set<uint32_t> &usableTableIDs,
//            std::map<uint32_t, uint32_t> &_extentID2Node, std::set<int> &_occupiedRowID, std::set<int> &_usableRowID,
//            std::chrono::time_point<std::chrono::system_clock> &_programStartTime)
//     : nodeID(id),
//       logFile(logFileName, std::ios::out),
//       extentID2Node(_extentID2Node),
//       programStartTime(_programStartTime)
// {
//     if (!logFile.is_open()) {
//         throw std::runtime_error("Failed to open log file");
//     }
//     // 创建所有可用的表

//     for (auto it : usableTableIDs) {
//         tables.emplace(it, std::make_shared<Table>(it, this, _occupiedRowID, _usableRowID));
//     }
// }

Node::Node(NodeID id, std::string &&logFileName) : nodeID(id), logFile(logFileName, std::ios::out)
{
    if (!logFile.is_open()) {
        throw std::runtime_error("Failed to open log file");
    }
    programStartTime = std::chrono::high_resolution_clock::now();
    globalStartTime = programStartTime;
}

Node::~Node()
{
    if (logFile.is_open()) {
        logFile.close();
    }
}

// 向文件中写入接收队列
void Node::ThreadSafeLog(const std::string &log)
{
    auto now = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(now - programStartTime);
    std::lock_guard<std::mutex> lock(logMutex);
    logFile << duration.count() << "ms:" << log << std::endl;
}

void Node::setOutboundNodeQueue(std::map<int, std::shared_ptr<ThreadSafeQueue<Message> > > &&_outbound)
{
    outboundQueue = _outbound;
    return;
}

ThreadSafeQueue<Message> *Node::getQueue()
{
    return &queue;
}

std::shared_ptr<Table> Node::getTable(uint32_t tableID)
{
    tablesMutex.lockS();
    auto it = tables.find(tableID);
    tablesMutex.unlockS();
    DCHECK(it != tables.end());
    // TODO 当前node的初始化并不完整，在节点恢复时无法通过tableid获取对应Lock::Table
    // 在Lock::Node::initNode中应当初始化所有table，可以参考fdw中NvmGetTableByOid
    return it->second;
}

void Node::addTable(uint32_t tableID, uint32_t tuplePerExtent, NVMDB::Table *t)
{
    tablesMutex.lockX();
    tables.emplace(tableID, std::make_shared<Table>(tableID, tuplePerExtent, this, t));
    tablesMutex.unlockX();
}

NodeID Node::getNodeID()
{
    return nodeID;
}

uint32_t Table::getTableID()
{
    return tableID;
}

std::shared_ptr<ThreadSafeQueue<Message> > Node::getNodeQueue(NodeID nodeID)
{
    return outboundQueue[nodeID];
}

NodeID Node::extentWhichNode(uint32_t tableID, uint32_t extentID)
{
    // auto it = extentID2Node.find(extentID);
    // DCHECK(it != extentID2Node.end());
    // return it->second;
    std::string ip = hashClient->GetIndex(tableID, extentID);

    if (ip.compare(NVMDB::Cfg::Instance().RdmaIp()) == 0) {
        return NVMDB::Cfg::Instance().NodeId();
    }

    NVMDB::ClusterCfg clusterInfo = NVMDB::Cfg::Instance().ClusterInfo();
    for (const auto &pair : clusterInfo) {
        const NVMDB::NodeCfg &nodeCfg = pair.second;
        if (nodeCfg.m_rdmaCfg.m_rdmaIp == ip) {
            return nodeCfg.m_nodeId;
        }
    }
    CHECK(false);
}

void Node::setWorkers(NodeID nodeID, std::vector<Rdma::Worker *> workers)
{
    this->workers.emplace(nodeID, std::make_shared<WorkerContext>(workers, workers.size(), 0));
}

// MailToken Node::sendMessage(int nodeID, Message msg)
//{
//     RDMAMessage rdmaMsg;
//     rdmaMsg.status = MESSAGE_STATUS::ONFLIGHT;
//     dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(&rdmaMsg.payload.data[0]);
//     com_msg->type = dist::MESSAGE_TYPE::DIST_LOCK;
//     memcpy(&com_msg->data[0], &msg, sizeof(Message));
//     Rdma::Worker = g_connectionManager->getWorker(nodeID);
//
//     auto it = workers.find(nodeID);
//     DCHECK(it != workers.end());
//     uint32_t idx = it->second->nowID++ % it->second->workerNum;
//     auto ret = it->second->workers[idx]->request(&rdmaMsg);
//     // std::this_thread::sleep_for(std::chrono::milliseconds(1));
//     return {idx, ret, nodeID};
// }

MailToken Node::sendMessage(NodeID nodeID, Message &msg)
{
    // if(msg.type == MESSAGE_TYPE::TRS){
    //     LOG(INFO) << "Sending message of type: " << static_cast<int>(msg.type) << " to node: " << nodeID
    //               << " with LRowID: " << msg.msg.TRS.LRowID << " and PRowID: " << msg.msg.TRS.PRowID;
    // }
    RDMAMessage rdmaMsg;
    rdmaMsg.status = MESSAGE_STATUS::ONFLIGHT;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(&rdmaMsg.payload.data[0]);
    com_msg->type = dist::MESSAGE_TYPE::DIST_LOCK;
    memcpy(&com_msg->data[0], &msg, sizeof(Message));
    auto worker = g_connectionManager->getWorker(nodeID);
    int idx = worker->request(&rdmaMsg);
    return {worker, idx};
}

// bool Node::receieveMessage(MailToken token, size_t waitTime, Message *msg)
//{
//     auto it = workers.find(token.nodeID);
//     DCHECK(it != workers.end());
//     auto worker = it->second->workers[token.workerID];
//     RDMAMessage *response = worker->busyWaitingForReply(token.mailboxID, waitTime);
//     if (response->status == MESSAGE_STATUS::ONFLIGHT)
//         return false;
//     dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(&response->payload.data[0]);
//     DCHECK(com_msg->type==dist::MESSAGE_TYPE::DIST_LOCK);
//     memcpy(msg, com_msg->data, sizeof(Message));
//     response->status = MESSAGE_STATUS::AVAILABLE;
//     return true;
// }

bool Node::receieveMessage(MailToken token, size_t waitTime, Message *msg)
{
    RDMAMessage *response = nullptr;
    REPLIED_TYPE res = token.worker->busyWaitingForReply(token.mailboxID, &response, waitTime);
    if (response == nullptr || response->status == MESSAGE_STATUS::ONFLIGHT)
        return false;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(&response->payload.data[0]);
    DCHECK(com_msg->type == dist::MESSAGE_TYPE::DIST_LOCK);
    memcpy(msg, com_msg->data, sizeof(Message));
    std::atomic_thread_fence(std::memory_order_seq_cst);
    response->status = MESSAGE_STATUS::AVAILABLE;
    return true;
}

bool Node::receieveMessageWithRetry(MailToken token, size_t waitTime, Message *msg_receive, Message &msg_has_send,
                                    NodeID nodeId)
{
    RDMAMessage *response = nullptr;
    REPLIED_TYPE res;

    // 查看当前receieveMessage使用方式，部分复用send时的msg，部分使用新的msg 所以这里需要将msg_has_send拷贝到rdmaMsg中
    RDMAMessage rdmaMsg;
    rdmaMsg.status = MESSAGE_STATUS::ONFLIGHT;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(&rdmaMsg.payload.data[0]);
    com_msg->type = dist::MESSAGE_TYPE::DIST_LOCK;
    memcpy(&com_msg->data[0], &msg_has_send, sizeof(Message));
    DLOG(INFO) << "初始message type: " << static_cast<int>(msg_has_send.type);

    bool needRetry = false;
    do {
#ifdef GAUSSDB_CORE
        // 使用该编译宏包围，保证在itest utest中不会编译与内核相关的代码
        CHECK_FOR_INTERRUPTS();
#endif
        if (needRetry) {
            // 在发送前再将RDMA Message中数据转为 分布式锁Message 打印其类型用于比对
            DLOG(INFO) << "Sending message using worker at address: " << token.worker.get();  // 打印worker地址
            dist::CommonMessgae *print_com_msg = reinterpret_cast<dist::CommonMessgae *>(rdmaMsg.payload.data);
            Message *print_Msg = reinterpret_cast<Message *>(print_com_msg->data);
            DLOG(INFO) << "重新发送message type: " << static_cast<int>(print_Msg->type);
            token.mailboxID = token.worker->request(&rdmaMsg);
            needRetry = false;
        }
        res = token.worker->busyWaitingForReply(token.mailboxID, &response, waitTime);
        if (res == REPLIED_TYPE::TIMEOUTS) {
            do {
                token.worker = g_connectionManager->getWorker(nodeId);
                for (int i = 0; i < 100; ++i) {
                    _mm_pause();
                }
            } while (token.worker == NULL);
            assert(token.worker != NULL);
            needRetry = true;
        } else if (res == REPLIED_TYPE::DISCONNECT) {
            LOG(INFO) << "接收消息中识别到连接断开，重新获取worker连接";
            do {
                token.worker = g_connectionManager->getWorker(nodeId);
                for (int i = 0; i < 100; ++i) {
                    _mm_pause();
                }
            } while (token.worker == NULL);
            assert(token.worker != NULL);
            needRetry = true;
            // return false;
        }
    } while (res != REPLIED_TYPE::ACCEPT);

    if (response == nullptr || response->status == MESSAGE_STATUS::ONFLIGHT)
        return false;
    dist::CommonMessgae *com_msg_receive = reinterpret_cast<dist::CommonMessgae *>(&response->payload.data[0]);
    DCHECK(com_msg_receive->type == dist::MESSAGE_TYPE::DIST_LOCK);
    // 此时msg已经不需要再用于发送了，可以直接拷贝
    memcpy(msg_receive, com_msg_receive->data, sizeof(Message));
    std::atomic_thread_fence(std::memory_order_seq_cst);
    response->status = MESSAGE_STATUS::AVAILABLE;
    return true;
}

// void Node::initNode(int id, std::string &&logFileName)
//{
//     DCHECK(instance == nullptr);
//     instance = new Node(id, std::move(logFileName));
//     hashClient = &HashClient::instance();
//     auto workers = g_connectionManager->getWorkers(1);
//     instance->setWorkers(1, workers);
//     receiveThread = new ReceiveThread(instance);
// }

void Node::initNode(NodeID id, std::string &&logFileName)
{
    DCHECK(instance == nullptr);
    instance = new Node(id, std::move(logFileName));
    hashClient = &HashClient::instance();
    //    auto workers = g_connectionManager->getWorkers(1);
    //    instance->setWorkers(1, workers);
    receiveThread = new ReceiveThread(instance);
}

Node *Node::instance = nullptr;

HashClient *Node::hashClient = nullptr;

Node *Node::getInstance()
{
    DCHECK(instance != nullptr);
    return instance;
}

/* Table::Table(uint32_t _tableID, uint32_t _tuplePerExtent, Node *n, std::set<int> &_occupiedRowID,
             std::set<int> &_usableRowID)
    : node(n), tableID(_tableID), rowIDMap(_tableID, _tuplePerExtent)
{
    // 初始化Extent索引数组
    ExtentIDLocks.reserve(MAX_EXTENTS);  // 一张表最大的extent数
    for (int i = 0; i < EXTENTS_PER_NODE * NODES; ++i) {
        // if (node->extentWhichNode(_tableID, i) == node->getNodeID())
            ExtentIDLocks.emplace_back(std::make_shared<ExtentItem>());
        // else
        //     ExtentIDLocks.emplace_back(std::shared_ptr<ExtentItem>());
    }
    // 将可用RowID记录到每个Extent中
    for (int it : _usableRowID) {
        ExtentIDLocks[it / ROWS_PER_EXTENT]->usableRowIDs.insert(it);
    }

    // 为自己管理的数据（Row）创建锁表
    for (int it : _occupiedRowID) {
        std::unique_ptr<std::unique_lock<std::mutex> > lock;
        std::shared_ptr<LockRow> row;
        lockTable.getOrInsertRow(it, lock, row);
        // row->data = std::shared_ptr<uint8_t>(new uint8_t[32]);
        // memset(row->data.get(), 0, 32);
        // row->dataSize = 32;
        registerTmpLogical2PhyRowID(it, it);
        // 作用域结束自动放锁
    }
    // 为自己管理的数据（Row）创建序列号记录
    for (int it : _occupiedRowID) {
        seqMap.emplace(it, 0);
    }
    // 为自己管理的数据（Row）创建请求信息表ReqInfo
    for (int it : _occupiedRowID) {
        createReqInfo(it);
    }
} */

Table::Table(uint32_t _tableID, uint32_t _tuplePerExtent, Node *n, NVMDB::Table *t)
    : node(n), nvmdb_table(t), tableID(_tableID), rowIDMap(_tableID, _tuplePerExtent)
{
    // 初始化Extent索引数组
    ExtentIDLocks.reserve(MAX_EXTENTS);  // 一张表最大的extent数
    for (int i = 0; i < EXTENTS_PER_NODE * NODES; ++i) {
        // if (node->extentWhichNode(_tableID, i) == node->getNodeID())
        ExtentIDLocks.emplace_back(std::make_shared<ExtentItem>());
        // else
        //     ExtentIDLocks.emplace_back(std::shared_ptr<ExtentItem>());
    }
    tuplesPerExtent = 0;
    agent = new Agent(node, this);
    std::cout << "创建了ID为" << _tableID << "的表\n";
}

Table::~Table()
{}

LockTable *Table::getLockTable()
{
    return &lockTable;
}

NodeID Table::getNodeID(){
   return node->getNodeID();
}

bool Table::tryExtentIDLockS(uint32_t ExtentID, bool &isEvicted)
{
    DCHECK(node->extentWhichNode(tableID, ExtentID) == node->getNodeID());
    LightLock ItemLocks(ExtentIDLocksMutex);
    auto it = ExtentIDLocks[ExtentID];
    ItemLocks.unlock();
    DCHECK(it.get() != nullptr);
    LightLock lock(it->ExtentItemMutex);
    isEvicted = it->isEvicted;
    if (it->isEvicted) {
        // 正在落盘加锁阻止后续事务加S锁
        return false;  // 这里返回
    }
    // 这里互斥访问的是Extent的生命周期的锁
    uint32_t stat = it->stat;
    if ((stat >> 31) & 1)
        return false;  // 正在迁移时
    it->stat += 1;
    DLOG(INFO) << "Extent " << ExtentID << "加上了S锁，当前锁计数：" << it->stat << std::endl;
    // std::cout << "ExtentIDLockS: " << ExtentID << "  stat: " << it->stat << std::endl;
    return true;
}

bool Table::releaseExtentIDLockS(uint32_t ExtentID)
{
    // DCHECK(ExtentID >= EXTENTS_PER_NODE * node->getNodeID() &&
    //        ExtentID < EXTENTS_PER_NODE * node->getNodeID() + EXTENTS_PER_NODE);
    DCHECK(node->extentWhichNode(tableID, ExtentID) == node->getNodeID());
    LightLock ItemLocks(ExtentIDLocksMutex);
    auto it = ExtentIDLocks[ExtentID];
    ItemLocks.unlock();
    DCHECK(it.get() != nullptr);
    LightLock lock(it->ExtentItemMutex);
    DCHECK(it->stat > 0);
    it->stat -= 1;
    // if (it->stat == 0)
    //     it->ExtentItemMutexVar.notify_one();
    DLOG(INFO) << "Extent " << ExtentID << "解除了S锁，当前锁计数：" << it->stat << std::endl;
    // std::cout << "releaseExtentIDLockS: " << ExtentID << "  stat: " << it->stat << std::endl;
    return true;
}

/**
 * 尝试对指定的ExtentID进行X锁的锁定，用于处理数据的驱逐操作。优先级高于事务/等待当前事务执行完成。阻断后续事务
 * @param ExtentID 要锁定的ExtentID。
 * @return bool 返回锁获取的结果，true表示成功，false表示失败。
 */
bool Table::tryEvictedExtentIDLockX(uint32_t ExtentID)
{
    DCHECK(node->extentWhichNode(tableID, ExtentID) == node->getNodeID());
    LightLock ItemLocks(ExtentIDLocksMutex);
    auto it = ExtentIDLocks[ExtentID];
    ItemLocks.unlock();
    DCHECK(it.get() != nullptr);
    LightLock lock(it->ExtentItemMutex);
    // 做阻断防止后续事务
    it->isEvicted = true;
    // 通知所有RowID的X锁释放
    if (ExtentIDLocks[ExtentID]->RowIDsWithX.size() != it->stat)
        return false;
    for (auto row : ExtentIDLocks[ExtentID]->RowIDsWithX) {
        // std::thread(&Table::notifyReleaseX, this, row.second).detach();
        NVMDB::g_threadPool->enqueue(&Table::notifyReleaseX, this, row.second);
    }

    int waitTime = 0;
    while (it->stat != 0) {
        if (waitTime >= EXTENT_MAX_WAIT_TIME)
            return false;
        lock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_MS));
        lock.lock();
        waitTime += WAIT_TIME_MS;
    }
    // 设置为X锁
    it->stat |= (1 << 31);
    DLOG(INFO) << "迁移Extent " << ExtentID << "加上了X锁，当前锁计数：" << it->stat << std::endl;
    // 上锁成功
    return true;
}

/**
 * 尝试对指定的ExtentID进行X锁的锁定，用于处理数据的迁移操作。迁移优先级相对较低。需要等待空闲时进行迁移。
 * @param ExtentID 要锁定的ExtentID。
 * @return bool 返回锁获取的结果，true表示成功，false表示失败。
 */
bool Table::tryMigrationExtentIDLockX(uint32_t ExtentID)
{
    DCHECK(node->extentWhichNode(tableID, ExtentID) == node->getNodeID());

    LightLock ItemLocks(ExtentIDLocksMutex);
    auto it = ExtentIDLocks[ExtentID];
    ItemLocks.unlock();

    DCHECK(it.get() != nullptr);
    LightLock lock(it->ExtentItemMutex);
    // 做阻断防止后续事务
    if (ExtentIDLocks[ExtentID]->RowIDsWithX.size() != it->stat)
        return false;
    // 通知所有的RowID的X锁释放（目前采用延迟释放X锁方案）
    for (auto row : ExtentIDLocks[ExtentID]->RowIDsWithX) {
        NVMDB::g_threadPool->enqueue(&Table::notifyReleaseX, this, row.second);
    }
    // 这里使用统一的最大等待时常 若迁移有需要可以按照实际合理的时间设置一个宏时长
    int waitTime = 0;
    while (it->stat != 0) {
        if (waitTime >= EXTENT_MAX_WAIT_TIME)
            return false;
        lock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_MS));
        lock.lock();
        waitTime += WAIT_TIME_MS;
    }
    // 设置为X锁
    it->stat |= (1 << 31);
    DLOG(INFO) << "迁移Extent " << ExtentID << "加上了X锁，当前锁计数：" << it->stat << std::endl;
    // 上锁成功
    return true;
}

/**
 * 主动释放ExtentX，回归正常的事务流程。
 * @param ExtentID 要释放的ExtentID。
 * @return bool 返回锁获取的结果
 */
bool Table::releaseExtentIDLockX(uint32_t ExtentID)
{
    // DCHECK(ExtentID >= EXTENTS_PER_NODE * node->getNodeID() &&
    //        ExtentID < EXTENTS_PER_NODE * node->getNodeID() + EXTENTS_PER_NODE);
    DCHECK(node->extentWhichNode(tableID, ExtentID) == node->getNodeID());
    LightLock ItemLocks(ExtentIDLocksMutex);
    auto it = ExtentIDLocks[ExtentID];
    ItemLocks.unlock();
    DCHECK(it.get() != nullptr);
    LightLock lock(it->ExtentItemMutex);
    // DCHECK((it->stat >> 31) & 1);
    auto ret = (it->stat >> 31) & 1;
    DCHECK(ret);
    // 释放掉X锁
    it->stat = 0;
    //        DEBUG_VAR("releaseExtentIDLockX: " << ExtentID << "stat: "<< ExtentIDLocks.find(ExtentID)->second);
    it->isEvicted = false;
    // it->ExtentItemMutexVar.notify_all();
    // std::cout << "releaseExtentIDLockX: " << ExtentID << "  stat: " << it->stat << std::endl;
    DLOG(INFO) << "Extent " << ExtentID << "解除了X锁，当前锁计数：" << it->stat << std::endl;
    return true;
}

bool Table::registierRowIDXToExtentItem(NVMDB::RowId PRowID, LockRow *row)
{
    auto extentID = whichExtent(PRowID);
    DCHECK(ExtentIDLocks[extentID].get() != nullptr);
    LightLock lock(ExtentIDLocks[extentID]->ExtentItemMutex);
    // it为true表示插入成功，否则代表已经存在该项
    auto it = ExtentIDLocks[extentID]->RowIDsWithX.emplace(PRowID, row).second;
    DCHECK(it);
    return it;
}

bool Table::deleteRowIDXFromExtentItem(NVMDB::RowId PRowID)
{
    auto extentID = whichExtent(PRowID);
    DCHECK(ExtentIDLocks[extentID].get() != nullptr);
    LightLock lock(ExtentIDLocks[extentID]->ExtentItemMutex);

    // it为true表示插入成功，否则代表已经存在该项
    auto it = ExtentIDLocks[extentID]->RowIDsWithX.find(PRowID);
    DCHECK(it != ExtentIDLocks[extentID]->RowIDsWithX.end());
    ExtentIDLocks[extentID]->RowIDsWithX.erase(it);
    return true;
}

// 提供对外线程作为Master释放本地X,是否支持请Master处理冲突RX冲突使用
bool Table::notifyReleaseX(LockRow *row)
{
    char threadName[16];  // 16字节限制
    snprintf(threadName, sizeof(threadName), "RelX_%d", row->rowID);
    pthread_setname_np(pthread_self(), threadName);
    // 互斥节点锁
    LightLock lock(row->mtx);
    // 获取到节点锁了拥有绝对的权限，先检查一波锁本届点拥有所以需要放，远端拥有RX锁释放不掉证明远端还拥有
    if (!row->lockItems.count() || !row->lockItems.test(node->getNodeID())) {
        return false;
    }
    // 是否会出现
    auto ret = agent->releaseExclusiveLock(row);
    DCHECK(ret);
    // Master需要删除锁表项
    row->lockItems.reset(node->getNodeID());
    // X放锁后一定是无锁
    // DCHECK(row->lockItems.count() == 0);
    row->isX = false;
    // 从ExtentItem中删掉锁信息
    deleteRowIDXFromExtentItem(row->rowID); // 告知本地释放
    releaseExtentIDLockS(whichExtent(row->rowID));
    snprintf(threadName, sizeof(threadName), "gaussdb", row->rowID);
    pthread_setname_np(pthread_self(), threadName);
    return ret;
}

RowID2PRowID *Table::getMap()
{
    return &rowIDMap;
}

void Table::setAgent(Agent *agent)
{
    this->agent = agent;
}

Agent *Table::getAgent()
{
    return agent;
}

/*
bool Table::registerTmpLogical2PhyRowID(NVMDB::RowId LRowID, NVMDB::RowId PRowID)
{
    LightLock lock(tmpLogical2PhyMutex, true);
    auto it = tmpLogical2Phy.find(LRowID);
    // auto it = tmpMappingTable.find(LRowID);
    DCHECK(it == tmpLogical2Phy.end());
    tmpLogical2Phy.emplace(LRowID, PRowID);
    return true;
}

bool Table::deleteTmpLogical2PhyRowID(NVMDB::RowId LRowID)
{
    LightLock lock(tmpLogical2PhyMutex, true);
    auto it = tmpLogical2Phy.find(LRowID);
    DCHECK(it != tmpLogical2Phy.end());
    if (it != tmpLogical2Phy.end()) {
        tmpLogical2Phy.erase(it);
    }
    return true;
}

NVMDB::RowId Table::checkTmpLogical2PhyRowID(NVMDB::RowId LRowID)
{
    //LightLock lock(tmpLogical2PhyMutex, true);
    auto it = tmpLogical2Phy.find(LRowID);
    if (it != tmpLogical2Phy.end())
        return it->second.PRowID;
    else
        return -1;
}
*/

/*
bool Table::deleteTmpPhy2LogicalRowID(NVMDB::RowId PRowID)
{
    std::unique_lock<std::mutex> lock(tmpLogical2PhyMutex);
    auto it = tmpPhy2Logical.find(PRowID);
    DCHECK(it != tmpPhy2Logical.end());
    auto iit = tmpLogical2Phy.find(it->second);
    if (--iit->second.count == 0) {
        tmpLogical2Phy.erase(iit);
        tmpPhy2Logical.erase(it);
    }
    return true;
}

NVMDB::RowId Table::checkTmpPhy2LogicalRowID(NVMDB::RowId PRowID)
{
    std::unique_lock<std::mutex> lock(tmpLogical2PhyMutex);
    auto it = tmpPhy2Logical.find(PRowID);
    if (it != tmpPhy2Logical.end())
        return it->second;
    else
        return -1;
} */

bool Table::registerTmpMasterMap(NVMDB::RowId LRowID, NVMDB::RowId PRowID, bool isBootStrap)
{
    // std::unique_lock<std::mutex> lock(tmpMasterMapMutex);
    LightSharedLock lock(tmpMasterMapMutex, true);
    // 属于其它节点迁移过来的，并且不是重启的时候加入
    if ((node->extentWhichNode(getTableID(), whichExtent(PRowID)) == node->getNodeID())
            && !isBootStrap) 
    {
        NVMDB::g_mappingTableManager->insertItemOnly(tableID ^ 0x80000000U, LRowID, PRowID);
    }
    tmpMasterMap[LRowID] = PRowID;
    /* auto it = tmpMasterMap.find(LRowID);
    if (it == tmpMasterMap.end()) {
        tmpMasterMap[LRowID] = PRowID;
        r_tmpMasterMap[PRowID] = LRowID;
    } else {
        auto oldPRowID = it->second;
        auto itt = r_tmpMasterMap.find(oldPRowID);
        DCHECK(itt != r_tmpMasterMap.end());
        if (itt != r_tmpMasterMap.end()) {
            r_tmpMasterMap.erase(itt);
        }
        tmpMasterMap[LRowID] = PRowID;
        r_tmpMasterMap[PRowID] = LRowID;
    } */
    return true;
}

bool Table::deleteTmpMasterMap(NVMDB::RowId LRowID)
{
    // std::unique_lock<std::mutex> lock(tmpMasterMapMutex);
    LightSharedLock lock(tmpMasterMapMutex, true);
    auto it = tmpMasterMap.find(LRowID);
    // DCHECK(it != tmpMasterMap.end());
    if (it == tmpMasterMap.end()) {
        return false;
    }
    /* auto oldPRowID = it->second;
    auto itt = r_tmpMasterMap.find(oldPRowID);
    // DCHECK(itt != r_tmpMasterMap.end());
    if (itt == r_tmpMasterMap.end()) {
        return false;
    } */
    NVMDB::g_mappingTableManager->deleteItem(tableID ^ 0x80000000U, LRowID);
    tmpMasterMap.erase(it);
    // r_tmpMasterMap.erase(itt);
    return true;
}
/*
bool Table::r_deleteTmpMasterMap(NVMDB::RowId PRowID)
{
    std::unique_lock<std::mutex> lock(tmpMasterMapMutex);
    auto it = r_tmpMasterMap.find(PRowID);
    DCHECK(it != r_tmpMasterMap.end());
    if (it == r_tmpMasterMap.end()) {
        return false;
    }
    auto oldLRowID = it->second;
    auto itt = tmpMasterMap.find(oldLRowID);
    DCHECK(itt != tmpMasterMap.end());
    if (itt == tmpMasterMap.end()) {
        return false;
    }
    tmpMasterMap.erase(itt);
    r_tmpMasterMap.erase(it);
    return true;
} */

NVMDB::RowId Table::checkTmpMasterMap(NVMDB::RowId LRowID)
{
    // std::unique_lock<std::mutex> lock(tmpMasterMapMutex);
    LightSharedLock lock(tmpMasterMapMutex, false);
    auto it = tmpMasterMap.find(LRowID);
    if (it != tmpMasterMap.end()) {
        return it->second;
    } else {
        return -1;
    }
}

/* NVMDB::RowId Table::r_checkTmpMasterMap(NVMDB::RowId PRowID)
{
    // std::unique_lock<std::mutex> lock(tmpMasterMapMutex);
    LightSharedLock lock(tmpMasterMapMutex, false);
    auto it = r_tmpMasterMap.find(PRowID);
    if (it != r_tmpMasterMap.end()) {
        return it->second;
    } else {
        return -1;
    }
} */

bool Table::putThreads(BaseThread &&t)
{
    Threads.push_back(std::move(t));
}

NVMDB::RowId Table::allocatePhyRowID()
{
    NVMDB::RowId r = -1;
    // std::unique_lock<std::mutex> lock_guard(ExtentIDLocksMutex);
    // for (uint32_t extentID = EXTENTS_PER_NODE * node->getNodeID();
    //      extentID < EXTENTS_PER_NODE * node->getNodeID() + EXTENTS_PER_NODE; ++
    //      extentID) {
    //     bool tmp;
    //     if (!tryExtentIDLockS(extentID, tmp)) continue;
    //     std::unique_lock<std::mutex> lock(ExtentIDLocks[extentID]->ExtentItemMutex);
    //     if (ExtentIDLocks[extentID]->usableRowIDs.size() > 0) {
    //         auto it = ExtentIDLocks[extentID]->usableRowIDs.begin();
    //         r = *it;
    //         ExtentIDLocks[extentID]->usableRowIDs.erase(it);
    //         break;
    //     }
    //     lock.unlock();
    //     releaseExtentIDLockS(extentID);
    // }
    r = nvmdb_table->m_rowIdMap->getNextEmptyRow();
    uint32_t extentID = whichExtent(r);
    bool tmp;

    // 暂时不考虑迁移的情况，加锁失败一定是因为落盘，重试即可
    while (!tryExtentIDLockS(extentID, tmp))
        DCHECK(tmp);
    DCHECK(r != -1);
    return r;
}

// 检查指定的rowID是否可用，不可用的话再分配新的，用于数据迁回Home时使用
NVMDB::RowId Table::checkAndAllocatePhyRowID(NVMDB::RowId rowID)
{
    // 暂时屏蔽分配指定rowID的功能
    return allocatePhyRowID();
    // uint64_t r = -1;
    // uint32_t extentID = rowID / ROWS_PER_EXTENT;
    // // std::lock_guard<std::mutex> lock_guard(ExtentIDLocksMutex);
    // bool tmp;
    // if (tryExtentIDLockS(extentID, tmp)) {
    //     std::unique_lock<std::mutex> lock(ExtentIDLocks[extentID]->ExtentItemMutex);
    //     auto it = ExtentIDLocks[extentID]->usableRowIDs.find(rowID);
    //     if (it != ExtentIDLocks[extentID]->usableRowIDs.end()) {
    //         r = *it;
    //         ExtentIDLocks[extentID]->usableRowIDs.erase(it);
    //         return r;
    //     }
    //     lock.unlock();
    //     releaseExtentIDLockS(extentID);
    // }
    // // 如果期望的Extent不可用或期望的RowID已被占，则重新分配
    // for (uint32_t candidateID = EXTENTS_PER_NODE * node->getNodeID();
    //      candidateID < EXTENTS_PER_NODE * node->getNodeID() + EXTENTS_PER_NODE; ++candidateID) {
    //     bool tmp;
    //     if (!tryExtentIDLockS(candidateID, tmp))
    //         continue;
    //     std::unique_lock<std::mutex> lock(ExtentIDLocks[candidateID]->ExtentItemMutex);
    //     if (!ExtentIDLocks[candidateID]->usableRowIDs.empty()) {
    //         auto it = ExtentIDLocks[candidateID]->usableRowIDs.begin();
    //         r = *it;
    //         ExtentIDLocks[candidateID]->usableRowIDs.erase(it);
    //         break;
    //     }
    //     lock.unlock();
    //     releaseExtentIDLockS(candidateID);
    // }

    // DCHECK(r != -1);
    // return r;
}

bool Table::freePhyRowID(NVMDB::RowId PhyRowID)
{
    // uint32_t extentID = PhyRowID / ROWS_PER_EXTENT;
    // char *tuple=nvmdb_table->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(PhyRowID,true);
    return true;
}

void Table::setFlags(ReqInfo req, std::shared_ptr<Flags> flag)
{
    LightLock lock(flagsMutex);
    // 确保插入成功，即只有一个线程处理指定请求
    // DCHECK(flagsOfReq.emplace(req, flag).second);
    auto ret = flagsOfReq.emplace(req, flag).second;
    DCHECK(ret);
}

std::shared_ptr<Flags> Table::getFlags(ReqInfo req)
{
    LightLock lock(flagsMutex);
    auto it = flagsOfReq.find(req);
    if (it == flagsOfReq.end())
        return std::shared_ptr<Flags>();
    return it->second;
}

void Table::delFlags(ReqInfo req)
{
    LightLock lock(flagsMutex);
    auto it = flagsOfReq.find(req);

    // 确保删除成功
    DCHECK(it != flagsOfReq.end());
    flagsOfReq.erase(it);
}


/**
 * home节点处理，S操作，获取并递增currentSeq,以及前置RX的seq
 */
bool Table::optim_getSeq(NVMDB::RowId rowID, int& seq, int& preRXSeq, NVMDB::PRowIdAndVersion version) {
    LightLock lock(seqMapMutex);
    auto it = seqMap.find(rowID);
    // 随时建
    if (it == seqMap.end()) {
        if (unlikely(NVMDB::NodeStateManager::getInstance().getHasCrashed())) {
            it = seqMap.emplace(rowID, SequenceInfo(-10000, -10000)).first;
        } else {
            it = seqMap.emplace(rowID, SequenceInfo(0, -1)).first;
        }
    }
    lock.unlock();
    while (version.version == version.realVersion->load()) {
        uint64_t old_packed = it->second.packed.load(std::memory_order_relaxed);
        int now_seq = it->second.getCurrentSeq();
        int now_preRXSeq = it->second.getPreRXSeq();
        uint64_t new_packed = SequenceInfo::pack(now_seq + 1, now_preRXSeq);
        if (it->second.packed.compare_exchange_strong(old_packed, new_packed, std::memory_order_relaxed)) {
            seq = now_seq;
            preRXSeq = now_preRXSeq;
            return true;
        }
    }
    return false;
}

/**
 * home节点处理，RX，获取并递增currentSeq，同时设置preRXSeq为旧currentSeq，原子获取和更新
 * @return seq = 旧currentSeq, preRXSeq = 旧preRXSeq
 */
bool Table::optim_getSeqAndUpdatePreRX(NVMDB::RowId rowID, int &seq, int& preRXSeq, NVMDB::PRowIdAndVersion version) {
    LightLock lock(seqMapMutex);
    auto it = seqMap.find(rowID);
    if (it == seqMap.end()) {
        if (unlikely(NVMDB::NodeStateManager::getInstance().getHasCrashed())) {
            it = seqMap.emplace(rowID, SequenceInfo(-10000, -10000)).first;
        } else {
            it = seqMap.emplace(rowID, SequenceInfo(0, -1)).first;
        }
    }
    lock.unlock();
    while (version.version == version.realVersion->load()) {
        uint64_t old_packed = it->second.packed.load(std::memory_order_relaxed);
        int now_seq = it->second.getCurrentSeq();
        int now_preRXSeq = it->second.getPreRXSeq();
        uint64_t new_packed = SequenceInfo::pack(now_seq + 1, now_seq);  // preRXSeq = 旧now_seq
        if (it->second.packed.compare_exchange_strong(old_packed, new_packed, std::memory_order_relaxed)) {
            seq = now_seq;
            preRXSeq = now_preRXSeq;
            return true;
        }
    }
    return false;
}

/**
 * home节点处理，X操作，获取并重置currentSeq和preRXSeq为0，原子获取和更新
 */
bool Table::optim_getAndResetSeq(NVMDB::RowId rowID, int& seq, int& preRXSeq, NVMDB::PRowIdAndVersion version) {
    LightLock lock(seqMapMutex);
    auto it = seqMap.find(rowID);
    if (it == seqMap.end()) {
        if (unlikely(NVMDB::NodeStateManager::getInstance().getHasCrashed())) {
            it = seqMap.emplace(rowID, SequenceInfo(-10000, -10000)).first;
        } else {
            it = seqMap.emplace(rowID, SequenceInfo(0, -1)).first;
        }
    }
    lock.unlock();
    while (true) {
        uint64_t old_packed = it->second.packed.load(std::memory_order_relaxed);
        int now_seq = it->second.getCurrentSeq();
        int now_preRXSeq = it->second.getPreRXSeq();
        uint64_t new_packed = SequenceInfo::pack(0, -1);
        if (it->second.packed.compare_exchange_strong(old_packed, new_packed, std::memory_order_relaxed)) {
            seq = now_seq;
            preRXSeq = now_preRXSeq;
            uint16_t v = version.realVersion->fetch_add(1);
            DCHECK(v == version.version && v % 2 == 1);
            return true;
        }
    }
}

/**
 * home节点处理，rollback，获取并设置currentSeq和preRXSeq为指定值，原子获取和更新
 */
bool Table::optim_getAndSetSeq(NVMDB::RowId rowID, int &seq, int& preRXSeq, NVMDB::PRowIdAndVersion version) {
    LightLock lock(seqMapMutex);
    auto it = seqMap.find(rowID);
    if (it == seqMap.end()) {
        if (unlikely(NVMDB::NodeStateManager::getInstance().getHasCrashed())) {
            it = seqMap.emplace(rowID, SequenceInfo(-10000, -10000)).first;
        } else {
            it = seqMap.emplace(rowID, SequenceInfo(0, -1)).first;
        }
    }
    lock.unlock();
    while (true) {
        uint64_t old_packed = it->second.packed.load(std::memory_order_relaxed);
        int now_seq = it->second.getCurrentSeq();
        int now_preRXSeq = it->second.getPreRXSeq();
        uint64_t new_packed = SequenceInfo::pack(seq, preRXSeq);  // 使用输入作为新值
        if (it->second.packed.compare_exchange_strong(old_packed, new_packed, std::memory_order_relaxed)) {
            seq = now_seq;  // 将旧值赋回输出
            preRXSeq = now_preRXSeq;
            uint16_t v = version.realVersion->fetch_add(1);
            DCHECK(v == version.version && v % 2 == 1);
            return true;
        }
    }
}

void Table::createReqInfo(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    // DCHECK(it != waitingReq.end());
    if (it == waitingReq.end()) {
        auto ret = waitingReq.emplace(PhyRowID, std::make_shared<WaitingReqInfo>());
        DCHECK(ret.second);
    }
    // DCHECK(waitingReq.emplace(PhyRowID, std::make_shared<WaitingReqInfo>()).second);
}

void Table::setReqInfo(NodeStat stat, NVMDB::RowId PhyRowID, int seq)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    // DCHECK(it != waitingReq.end());
    if (it == waitingReq.end()) {
        auto ret = waitingReq.emplace(PhyRowID, std::make_shared<WaitingReqInfo>());
        DCHECK(ret.second);
        it = ret.first;
    }
    auto ptr = it->second;
    lock.unlock();

    // 如果数据项已无效（即本节点拿到了锁），不再做任何操作
    if (!ptr->valid)
        return;
    ++ptr->count;
    std::unique_lock<std::mutex> lock2(ptr->flagsOfRequestersMutex);
    ptr->flagsOfRequesters.emplace_back(BaseThread::flags);
    if (stat == NodeStat::X_LOCK) {
        // 确保只有一个X请求发到了该节点
        bool exp = false;
        int expSeq = -1;
        // DCHECK(ptr->hasX.compare_exchange_strong(exp, true));
        auto ret = ptr->hasX.compare_exchange_strong(exp, true);
        DCHECK(ret);
        // DCHECK(ptr->finalSeq.compare_exchange_strong(expSeq, seq));
        ret = ptr->finalSeq.compare_exchange_strong(expSeq, seq);
        DCHECK(ret);
    }
}

std::shared_ptr<WaitingReqInfo> Table::getReqInfo(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    DCHECK(it != waitingReq.end());
    DCHECK(it->second->valid);
    return it->second;
}

void Table::delReqInfo(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    DCHECK(it != waitingReq.end());
    waitingReq.erase(it);
}

// 本节点成功拿到锁后调用
void Table::invalidReqInfo(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    DCHECK(it != waitingReq.end());
    bool exp = true;

    // 把对应的WaitReqInfo项置为无效
    // DCHECK(it->second->valid.compare_exchange_strong(exp, false));
    auto ret = it->second->valid.compare_exchange_strong(exp, false);
    DCHECK(ret);
}

void Table::decreaseReqInfoCount(NVMDB::RowId PhyRowID, NodeStat stat)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    if (it == waitingReq.end()) {
        lock.unlock();
        return;
    }
    DCHECK(it != waitingReq.end());
    auto ptr = it->second;
    lock.unlock();
    if (!ptr->valid)
        return;
    --ptr->count;
    auto flag = std::find(ptr->flagsOfRequesters.begin(), ptr->flagsOfRequesters.end(), BaseThread::flags);
    ptr->flagsOfRequesters.erase(flag);
    if (stat == NodeStat::X_LOCK) {
        bool exp = true;
        // DCHECK(ptr->hasX.compare_exchange_strong(exp, false));
        auto ret = ptr->hasX.compare_exchange_strong(exp, false);
        DCHECK(ret);
        ptr->finalSeq = -1;
    }
}

// 如果有后续节点正在执行放弃流程，该函数会一直阻塞到所有后续节点放弃流程完成，如果在此前前置节点回应了本节点的加锁请求
// 可能需要额外判断
bool Table::blockAllGiveUpReq(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    DCHECK(it != waitingReq.end());
    auto ptr = it->second;
    lock.unlock();
    bool exp = false;

    DCHECK(ptr->valid);

    // 本节点准备放弃锁之前设置标志位，避免后续节点的放弃请求被抢先处理
    // DCHECK(ptr->giveUpFlag.compare_exchange_strong(exp, true));
    auto ret = ptr->giveUpFlag.compare_exchange_strong(exp, true);
    DCHECK(ret);
    int expCount = 0;
    while (ptr->countsOfGiveUp.compare_exchange_strong(expCount, -1)) {
        expCount = 0;
        std::this_thread::yield();
    }
    return true;
}

bool Table::unblockAllGiveUpReq(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    DCHECK(it != waitingReq.end());
    auto ptr = it->second;
    lock.unlock();
    DCHECK(ptr->valid);
    bool exp = true;

    // 本节点完成放弃锁的流程后解除标志位
    int expCount = -1;
    ptr->countsOfGiveUp.compare_exchange_strong(expCount, 0);
    ptr->giveUpFlag.compare_exchange_strong(exp, false);
    return true;
}

bool Table::tryToGiveUp(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    if (it == waitingReq.end()) {
        // 如果整个节点重启了而内存中waitingReq已经丢失，认为已经成功释放
        return true;
    }
    DCHECK(it != waitingReq.end());
    auto ptr = it->second;
    lock.unlock();

    if (!ptr->valid)
        return true;

    if (ptr->giveUpFlag) {
        // 如果本节点已经进入放弃锁流程，那后续节点的放弃请求一定会被拒绝，直接返回false
        return false;
    }
    int expCount = ptr->countsOfGiveUp;
    do {
        if (expCount == -1) {
            // 如果本节点已经进入放弃锁流程，那后续节点的放弃请求一定会被拒绝，直接返回false
            return false;
        }
    } while (!ptr->countsOfGiveUp.compare_exchange_strong(expCount, expCount + 1));
    return true;
}

bool Table::finishGiveUp(NVMDB::RowId PhyRowID)
{
    LightLock lock(waitingReqMutex);
    auto it = waitingReq.find(PhyRowID);
    // 在重启后节点上可能会收到其他健康节点发送的TRS消息，此时waitingReq中可能没有对应的RowID暂时修改为认定已经成功释放
    if (it != waitingReq.end()) {
        DCHECK(it != waitingReq.end());
        auto ptr = it->second;
        lock.unlock();
        if (!ptr->valid)
            return true;

        // DCHECK(ptr->countsOfGiveUp-- > 0);
        auto ret = ptr->countsOfGiveUp-- > 0;
        DCHECK(ret);
        return true;
    } else {
        lock.unlock();
        return true;
    }
}
uint32_t Table::whichExtent(NVMDB::RowId rowID)
{
    if (tuplesPerExtent == 0)
        tuplesPerExtent = nvmdb_table->m_rowIdMap->GetRowIdMgr()->getTuplesPerExtent();

    return rowID / tuplesPerExtent;
}

uint64_t Table::getNVMTupleLen()
{
    return NVMDB::RealTupleSize(nvmdb_table->GetRowLen());
}

void Table::memoryClear()
{
    seqMap.clear();
    waitingReq.clear();
    flagsOfReq.clear();
    //tmpLogical2Phy.clear();
    ExtentIDLocks.clear();
    ExtentIDLocks.reserve(MAX_EXTENTS);  // 一张表最大的extent数
    for (int i = 0; i < EXTENTS_PER_NODE * NODES; ++i) {
        // if (node->extentWhichNode(_tableID, i) == node->getNodeID())
        ExtentIDLocks.emplace_back(std::make_shared<ExtentItem>());
        // else
        //     ExtentIDLocks.emplace_back(std::shared_ptr<ExtentItem>());
    }
}

bool Node::recoverLockTableFromOtherNodes(uint32_t tableID)
{
    // auto table = getTable(tableID);
    // if (!table) {
    //     LOG(ERROR) << "节点" << nodeID << "恢复锁表失败：找不到表" << tableID;
    //     return false;
    // }

    DLOG(INFO) << "节点" << nodeID << "开始从其他节点恢复表" << tableID << "的锁表信息";

    Message request;
    request.type = MESSAGE_TYPE::TLI;
    request.msg.TLI.tableID = tableID;
    request.msg.TLI.nodeID = nodeID;

    NVMDB::ClusterCfg clusterInfo = NVMDB::Cfg::Instance().ClusterInfo();

    // 向所有其他节点发送请求
    bool hasValidResponse = false;
    for (const auto &pair : clusterInfo) {
        NodeID targetNodeID = pair.second.m_nodeId;
        if (targetNodeID == nodeID) {
            continue;
        }

        DLOG(INFO) << "节点" << nodeID << "向节点" << targetNodeID << "请求锁表信息";

        auto token = sendMessage(targetNodeID, request);
        Message response;
        if (receieveMessage(token, WAIT_TIME_MS, &response)) {
            if (response.type == MESSAGE_TYPE::TLIR && response.msg.TLIR.lockItemCount > 0) {
                // 应用从其他节点获取的锁表信息
                if (applyRemoteLockInfo(response.msg.TLIR)) {
                    hasValidResponse = true;
                    DLOG(INFO) << "节点" << nodeID << "成功应用来自节点" << targetNodeID << "的"
                               << response.msg.TLIR.lockItemCount << "条锁表记录";
                }
            }
        } else {
            DLOG(WARNING) << "节点" << nodeID << "未收到节点" << targetNodeID << "的响应";
        }
    }

    if (!hasValidResponse) {
        DLOG(ERROR) << "节点" << nodeID << "恢复锁表失败：未能从任何节点获取有效的锁表信息";
        return false;
    }

    DLOG(INFO) << "节点" << nodeID << "完成锁表恢复";
    return true;
}

bool Node::applyRemoteLockInfo(const LockInfoResponse &remoteInfo)
{
    auto table = getTable(remoteInfo.tableID);
    if (!table) {
        return false;
    }

    bool hasAppliedAny = false;
    auto *rowIdMap = table->getNVMTable()->m_rowIdMap;

    for (uint32_t i = 0; i < remoteInfo.lockItemCount; i++) {
        const auto &item = remoteInfo.items[i];
        NVMDB::PRowIdAndVersion rowIdAndVersion = NVMDB::g_mappingTableManager->searchItem(remoteInfo.tableID, item.rowID);
        auto *entry = rowIdMap->ReadEntry(item.rowID);
        // note 调试发现当前entry中valid字段并未使用 会永远为false 故去除isValid的检查
        if (!entry) {
            DLOG(INFO) << "\033[1;31m" << "rowID" << nodeID << "获取Entry失败，跳过该条锁表恢复" << "\033[0m";
            continue;
        }
        // note 经过检查entry初始化时lockRow与agentLockRow必定已经初始化好了不会是空指针 可以直接填充信息使用
        auto *lockRow = entry->lockRow;
        auto *agentLockRow = lockRow->agentLockRow;

        if (item.masterNodeID == nodeID) {
            // 设置锁状态
            lockRow->isX = item.isX;
            lockRow->lockItems = Lock::LightBitSet(item.lockItems);
            agentLockRow->setMasterNodeID(nodeID);
            hasAppliedAny = true;

            DLOG(INFO) << "节点" << nodeID << "恢复了作为Master的RowID " << item.rowID << "的X锁,共有"
                       << lockRow->lockItems.count() << "个S锁持有者";
        }
    }
    return hasAppliedAny;
}
}  // namespace Lock
