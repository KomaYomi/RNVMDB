#ifndef NODE_H
#define NODE_H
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
#include <utility>
#include <vector>
#include <fstream>
#include <chrono>
#include "rdma/connection_manager.h"
#include <sstream>
#include "common.h"
#include <tsl/sparse_map.h>
#include <boost/bimap.hpp>
#include <boost/bimap/set_of.hpp>

namespace NVMDB{
    class Table;
}
class HashClient;
extern Rdma::ConnectionManager *g_connectionManager;
namespace Lock {
    class BaseThread;
    class Agent;
    class Table;

//    struct MailToken {
//        uint32_t _workerID;
//        int mailboxID;
//        int nodeID;
//
//        MailToken(uint32_t _workerID, int _mailboxID, int _nodeID): workerID(_workerID), mailboxID(_mailboxID), nodeID(_nodeID) {
//        }
//        MailToken(){}
//    };


    struct MailToken {
    std::shared_ptr<Rdma::Worker> worker;
    int mailboxID;

    // 修改构造函数以接受 std::shared_ptr<Rdma::Worker>
    MailToken(std::shared_ptr<Rdma::Worker> _worker, int _mailboxID)
        : worker(_worker), mailboxID(_mailboxID) {}

    // 默认构造函数
    MailToken() : worker(nullptr), mailboxID(-1) {}
};

    struct WorkerContext {
        std::vector<Rdma::Worker*> workers;
        std::atomic<uint32_t> workerNum;
        std::atomic<uint32_t> nowID;

        WorkerContext(std::vector<Rdma::Worker* > _workers, int _workerNum,
                      int _nowID): workers(std::move(_workers)), workerNum(_workerNum), nowID(_nowID) {
        }
    };

    template<typename T>
    class ThreadSafeQueue {
    public:
        ThreadSafeQueue() = default;

        ~ThreadSafeQueue() = default;

        // 禁止复制构造和赋值
        ThreadSafeQueue(const ThreadSafeQueue &other) = delete;

        ThreadSafeQueue &operator=(const ThreadSafeQueue &other) = delete;

        // 向队列中添加元素
        void enqueue(T value) {
            std::lock_guard<std::mutex> lock(mtx);
            queue.push(std::move(value));
            cond_var.notify_one();
        }

        // 从队列中取出元素
        bool dequeue(T &value) {
            std::unique_lock<std::mutex> lock(mtx);
            cond_var.wait(lock, [this] { return !queue.empty(); });
            value = std::move(queue.front());
            queue.pop();
            return true;
        }

        // 支持超时退出的阻塞式取元素
        bool dequeue_wait_for_ms(T &value, int ms) {
            std::unique_lock<std::mutex> lock(mtx);
            while (queue.empty()) {
                if (cond_var.wait_for(lock, std::chrono::milliseconds(ms)) == std::cv_status::timeout && queue.
                    empty()) {
                    return false;
                }
            }
            value = std::move(queue.front());
            queue.pop();
            return true;
        }

    private:
        std::queue<T> queue;
        std::mutex mtx;
        std::condition_variable cond_var;
    };

    struct WaitingReqInfo {
        //该数据结构实质上只在本节点还未拿到锁时有效，本节点拿到锁后，后续请求将无需再注册信息
        std::atomic<bool> valid{true};
        std::atomic<int> count{0}; //表示当前正在等待的请求数
        std::atomic<int> finalSeq{-1}; //表示当前请求的最终序列号
        std::atomic<bool> hasX{false}; //表示当前是否已收到X请求，与上面的同步设置
        std::vector<std::shared_ptr<Flags> > flagsOfRequesters; //记录所有处理这些请求的线程的flags
        std::mutex flagsOfRequestersMutex; //保护flagsOfRequesters的互斥量

        //表示当前正在准备放弃锁的请求数，相当于一个锁，置为-1表示当前本节点进入了放弃锁的流程，大于0则代表后置节点进入了放弃锁的流程
        std::atomic<int> countsOfGiveUp{0};
        //本节点准备放弃锁时将标志位置为true，会阻塞掉其他节点放弃锁的请求
        std::atomic<bool> giveUpFlag{false};
    };

    struct ExtentItem {
        ExtentItem(): stat(0) {
        };
        // ExtentItem(int n):stat(n){};
        uint32_t stat;
        // std::mutex ExtentItemMutex;
        LightMutex ExtentItemMutex;
        // std::condition_variable ExtentItemMutexVar;
        // std::condition_variable ExtentIDLockXVar;
        // std::mutex ExtentIDLockXMutex;
        bool isEvicted = false; // 若为false表示没有落盘, 若为true表示有落盘
        std::set<uint64_t> usableRowIDs;
        // 记录那些被持有X锁的RowID对应的锁行
        //std::map<uint64_t, LockRow*> RowIDsWithX;
        tsl::sparse_map<NVMDB::RowId, LockRow*> RowIDsWithX;
    };

    class Node {
    public:
        // Node(NodeID id, std::string &&logFileName, std::set<uint32_t> &usableTableIDs,
        //      std::map<uint32_t, uint32_t> &_extentID2Node, std::set<int> &_occupiedRowID, std::set<int> &_usableRowID,
        //      std::chrono::time_point<std::chrono::system_clock> &_programStartTime);
        Node(NodeID id, std::string &&logFileName);

        Node(Node &&) = delete;

        Node &operator=(Node &&) = delete;

        ~Node();

        // 向文件中写入接收队列
        void ThreadSafeLog(const std::string &log);

        void setOutboundNodeQueue(std::map<int, std::shared_ptr<ThreadSafeQueue<Message> > > &&_outbound);

        ThreadSafeQueue<Message> *getQueue();

        std::shared_ptr<Table> getTable(uint32_t tableID);

        void addTable(uint32_t tableID, uint32_t tuplePerExtent, NVMDB::Table *t);

        NodeID getNodeID();

        std::shared_ptr<ThreadSafeQueue<Message> > getNodeQueue(NodeID nodeID);

        uint32_t extentWhichNode(uint32_t tableID, uint32_t extentID);

        void setWorkers(NodeID nodeID, std::vector<Rdma::Worker*>);

        MailToken sendMessage(NodeID nodeID, Message &msg);

        bool receieveMessage(MailToken token, size_t waitTime, Message *msg);

        bool receieveMessageWithRetry(MailToken token, size_t waitTime, Message *msg_receive, Message &msg_has_send, NodeID nodeId);

        static void initNode(NodeID id, std::string &&logFileName);

        static Node *getInstance();    // 分布式环境下Node为单例模式

        static HashClient* hashClient;  // 用于查找extent所属的节点的一致性哈希实例

        // 从其他节点恢复锁表信息
        bool recoverLockTableFromOtherNodes(uint32_t tableID);

    private:
        std::map<int, std::shared_ptr<WorkerContext> > workers;
        NodeID nodeID;
        std::map<uint32_t, std::shared_ptr<Table> > tables;
        LightSharedMutex tablesMutex;
        ThreadSafeQueue<Message> queue; // 本节点用于接收消息的队列
        std::map<int, std::shared_ptr<ThreadSafeQueue<Message> > > outboundQueue; // 其他节点用于接收消息的队列
        std::mutex logMutex;
        std::ofstream logFile;
        std::map<uint32_t, uint32_t> extentID2Node;

        // 程序开始运行的时间戳，用于日志打印
        std::chrono::time_point<std::chrono::system_clock> programStartTime;

        static Node* instance;

        // 将其他节点的锁表信息应用到本地
        bool applyRemoteLockInfo(const LockInfoResponse& remoteInfo);
    };

    class Table {
    public:
        // Table(uint32_t _tableID, uint32_t _tuplePerExtent, Node *n, std::set<int> &_occupiedRowID, std::set<int> &_usableRowID);

        Table(uint32_t _tableID, uint32_t _tuplePerExtent, Node *n, NVMDB::Table *t);

        Table(Table &&) = delete;

        Table &operator=(Table &&) = delete;

        ~Table();

        LockTable *getLockTable();

        RowID2PRowID *getMap();

        NodeID getNodeID();

        uint32_t getTableID();

        void setAgent(Agent *agent);

        Agent *getAgent();

        // Extent锁相关
        uint32_t findOrInsertExtentIDLockStat(uint32_t ExtentID);

        void deleteExtentIDLockStat(uint32_t ExtentID);

        bool tryExtentIDLockS(uint32_t ExtentID, bool &isEvicted);

        bool releaseExtentIDLockS(uint32_t ExtentID);

        bool tryMigrationExtentIDLockX(uint32_t ExtentID);

        bool tryEvictedExtentIDLockX(uint32_t ExtentID);

        bool releaseExtentIDLockX(uint32_t ExtentID);

        bool registierRowIDXToExtentItem(NVMDB::RowId PRowID, LockRow* row);

        bool deleteRowIDXFromExtentItem(NVMDB::RowId PRowID);

        // 供为Extent上X锁的方法调用，用于通知所有RowID X锁释放
        bool notifyReleaseX(LockRow* row);

        // int whichExtent(int ProwID);

        //bool registerTmpLogical2PhyRowID(NVMDB::RowId LRowID, NVMDB::RowId PRowID);

        //bool deleteTmpLogical2PhyRowID(NVMDB::RowId LRowID);

        //NVMDB::RowId checkTmpLogical2PhyRowID(NVMDB::RowId LRowID);

        bool deleteTmpPhy2LogicalRowID(NVMDB::RowId PRowID);

        NVMDB::RowId checkTmpPhy2LogicalRowID(NVMDB::RowId PRowID);

        bool registerTmpMasterMap(NVMDB::RowId LRowID, NVMDB::RowId PRrowID, bool isBootStrap = false);

        bool deleteTmpMasterMap(NVMDB::RowId LRowID);

        //bool r_deleteTmpMasterMap(NVMDB::RowId PRowID);

        NVMDB::RowId checkTmpMasterMap(NVMDB::RowId LRowID);

        //NVMDB::RowId r_checkTmpMasterMap(NVMDB::RowId PRowID);


        //bool releaseShareLock(NVMDB::RowId LrowID);

        bool putThreads(BaseThread &&t);

        NVMDB::RowId allocatePhyRowID();

        //检查指定的rowID是否可用，不可用的话再分配新的，用于数据迁回Home时使用
        NVMDB::RowId checkAndAllocatePhyRowID(NVMDB::RowId rowID);

        bool freePhyRowID(NVMDB::RowId PhyRowID);

        void setFlags(ReqInfo, std::shared_ptr<Flags>);

        std::shared_ptr<Flags> getFlags(ReqInfo);

        void delFlags(ReqInfo);

        void createReqInfo(NVMDB::RowId PhyRowID);

        void setReqInfo(NodeStat stat, NVMDB::RowId PhyRowID, int seq);

        std::shared_ptr<WaitingReqInfo> getReqInfo(NVMDB::RowId PhyRowID);

        void delReqInfo(NVMDB::RowId PhyRowID);

        void invalidReqInfo(NVMDB::RowId PhyRowID);

        void decreaseReqInfoCount(NVMDB::RowId PhyRowID, NodeStat stat);

        //本节点请求锁的线程调用，用于在放弃锁之前避免后置节点也想放弃锁
        bool blockAllGiveUpReq(NVMDB::RowId PhyRowID);

        bool unblockAllGiveUpReq(NVMDB::RowId PhyRowID);

        //本节点负责处理其他节点TGN请求的线程调用
        bool tryToGiveUp(NVMDB::RowId PhyRowID);

        bool finishGiveUp(NVMDB::RowId PhyRowID);

        bool optim_getSeq(NVMDB::RowId rowID, int& seq, int& preRXSeq, NVMDB::PRowIdAndVersion version);

        bool optim_getAndResetSeq(NVMDB::RowId rowID, int &seq, int& preRXSeq, NVMDB::PRowIdAndVersion version);

        bool optim_getAndSetSeq(NVMDB::RowId rowID, int &seq, int& preRXSeq, NVMDB::PRowIdAndVersion version);

        bool optim_getSeqAndUpdatePreRX(NVMDB::RowId rowID, int &seq, int& preRXSeq, NVMDB::PRowIdAndVersion version);


        NVMDB::Table* getNVMTable() {return nvmdb_table;}

        uint32_t whichExtent(NVMDB::RowId rowID);

        uint64_t getNVMTupleLen();

        void memoryClear();


        static thread_local Table* currentTable;

        // // 获取当前节点锁表信息
        // std::vector<LockItemInfo> getLockTableInfo();

        std::map<NVMDB::RowId, NVMDB::RowId> tmpMasterMap; // 扩缩容访问 pub
    //    boost::bimap<
    //         boost::bimaps::set_of<NVMDB::RowId>,  // 左键：逻辑行ID
    //         boost::bimaps::set_of<NVMDB::RowId>   // 右键：物理行ID
    //     > tmpMasterMap;
    private:
        // std::map<NVMDB::RowId, NVMDB::RowId> tmpMappingTable;

        uint32_t tableID;
        Node *node;
        LockTable lockTable;
        RowID2PRowID rowIDMap;
        std::vector<BaseThread> Threads;
        // std::set<int> usableRowID;
        // std::mutex usableRowIDMutex;


        // home节点管理全局序号
        struct SequenceInfo {
            std::atomic<uint64_t> packed;  // 打包两个int32_t：低32位为currentSeq，高32位为preRXSeq
            
            // 默认构造函数
            SequenceInfo() : packed(pack(0, -1)) {}
            
            // 接受两个int参数的构造函数
            SequenceInfo(int currSeq, int preSeq) 
                : packed(pack(currSeq, preSeq)) {}
            
            // 拷贝构造函数
            SequenceInfo(const SequenceInfo& other) 
                : packed(other.packed.load()) {}
            
            // 赋值操作符
            SequenceInfo& operator=(const SequenceInfo& other) {
                if (this != &other) {
                    packed.store(other.packed.load());
                }
                return *this;
            }
            
            // 打包函数
            static uint64_t pack(int32_t seq, int32_t preRX) {
                return (static_cast<uint64_t>(static_cast<uint32_t>(preRX)) << 32) | static_cast<uint64_t>(static_cast<uint32_t>(seq));
            }
            
            // 获取currentSeq
            int getCurrentSeq() const {
                uint64_t val = packed.load(std::memory_order_relaxed);
                return static_cast<int32_t>(static_cast<uint32_t>(val & 0xFFFFFFFF));
            }
            
            // 获取preRXSeq
            int getPreRXSeq() const {
                uint64_t val = packed.load(std::memory_order_relaxed);
                return static_cast<int32_t>(static_cast<uint32_t>(val >> 32));
            }
        };

        //记录每个logicalRowID当前的序列号，从映射表中剥离
        std::map<NVMDB::RowId, SequenceInfo> seqMap;
        LightMutex seqMapMutex;

        //记录每个logicalRowID当前的序列号，从映射表中剥离
        // std::map<NVMDB::RowId, std::atomic<int> > seqMap;
        // LightMutex seqMapMutex;

        //记录每个PhyRowID对应的正在等待的请求数，用于放弃X锁时确定后置请求是否都已经到达
        std::map<NVMDB::RowId, std::shared_ptr<WaitingReqInfo> > waitingReq;
        LightMutex waitingReqMutex;

        //针对每个请求（以请求者和请求的rowID作唯一区分）记录是否停止申请锁等信息
        std::map<ReqInfo, std::shared_ptr<Flags> > flagsOfReq;
        LightMutex flagsMutex;
        // std::condition_variable flagsVar;

        // extentID
        // std::mutex ExtentIDLocksMutex; // 表锁
        LightMutex ExtentIDLocksMutex; // 表锁
        std::vector<std::shared_ptr<ExtentItem>> ExtentIDLocks;

        struct IDAndCount {
            IDAndCount(int _ID): PRowID(_ID), count(1) {
            }

            NVMDB::RowId PRowID;
            int count;
        };

        //释放锁的动作指定是logicalRowID，但锁表是PhyRowID，临时记录一下
        //std::map<NVMDB::RowId, IDAndCount> tmpLogical2Phy;
        // std::map<NVMDB::RowId, NVMDB::RowId> tmpPhy2Logical;
        //LightMutex tmpLogical2PhyMutex;
        
        // std::map<NVMDB::RowId, NVMDB::RowId> r_tmpMasterMap;
        LightSharedMutex tmpMasterMapMutex;

        Agent *agent;

        NVMDB::Table *nvmdb_table;   // nvmdb中的Table指针，用于获取可用rowID、读数据等操作

        uint32_t tuplesPerExtent;
    };
}

#endif //NODE_H
