#pragma once

#include <map>
#include <cstdint>
#include <mutex>
#include <mutex>
#include <future>
#include <utility>
#include "Metas.h"
#include "common.h"
#include "Thread.h"
#include "transaction/nvm_transaction.h"
namespace Lock {
    class Table;
    //#ifndef LOCK_TEST_LOCK_AGENT_H
    //#define LOCK_TEST_LOCK_AGENT_H
    //
    //#endif //LOCK_TEST_LOCK_AGENT_H


    

    // 标识数据是在远程还是本地
    enum DATA_POS : uint8_t{
        LOCAL,
        REMOTE,
        UNDEFINED
    };

    // 节点锁申请结果
    struct NodeLockResult {
        NodeLockResult(bool _success, uint8_t* _data, uint16_t _dataSize, NodeID _MasterNodeID, DATA_POS pos): success(_success),
            data(_data),
            dataSize(_dataSize),
            MasterNodeID(_MasterNodeID),
            dataPos(pos) {
        }

        NodeLockResult(): success(false), data(nullptr), dataSize(0), MasterNodeID(-1), dataPos(DATA_POS::UNDEFINED){
        }

        bool success;
        NodeID MasterNodeID;
        uint8_t* data;
        uint16_t dataSize;
        DATA_POS dataPos;
    };

    struct NodeLockReq {
        NodeLockReq(uint8_t* _data, uint16_t _dataSize):data(_data),dataSize(_dataSize) {
        }

        NodeLockReq():data(nullptr), dataSize(0){
        }

        uint8_t* data; // NVMTuple（地址）初始化头部信息 + Tuple
        uint16_t dataSize; // TupleHeader + Tuple
    };

    constexpr static int ssds=sizeof(Lock::LockInfo);
    template<typename T>
    class ThreadQueue {
    public:
        void enqueue(const T &item) {
            std::lock_guard<std::mutex> lock(mtx);
            q.push(item);
            cv.notify_one();
        }

        T dequeue() {
            std::unique_lock<std::mutex> lock(mtx);
            cv.wait(lock, [this] { return !q.empty(); });
            T item = q.front();
            q.pop();
            return item;
        }

    private:
        std::queue<T> q;
        std::mutex mtx;
        std::condition_variable cv;
    };

    struct LockRequest {
        NVMDB::RowId RowID;
        Lock_State state;
        NVMDB::Transaction *tx;
        std::shared_ptr<std::promise<NodeLockResult> > resultPromise;
    };

    class Agent {
    public:
        Agent(Node *n, Table* t);

        /* int checkRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock,
                     std::shared_ptr<LockInfo> &lockRow);

        int checkAndInsertRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock, Lock_State lockStat,
                              std::shared_ptr<LockInfo> &lockRow);

        int deleteRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > rowLock);

        // 修改锁 可能升级锁的时候才会用？？？
        void updateAgentLock(NVMDB::RowId tupleID, Lock_State newLockState, Local_State newTState); */

        //本地事务加锁
        bool prepareSAcquire(Lock_State state, LockInfo* lockRow, bool& needUpgrade);

        bool prepareExclusiveAcquire(Lock_State state, LockInfo* lockRow, bool& needUpgrade);

        void updateAfterSuccess(Lock_State state, LockInfo* lockRow, const NodeLockResult& res);

        void revertAcquire(Lock_State state, LockInfo* lockRow);

        void deleteAcquire(Lock_State state, LockInfo* lockRow);

        bool Lock(NVMDB::RowId RowID, Lock_State state);

        bool Lock(NVMDB::RowId RowID, Lock_State state, uint8_t* &data, uint64_t &dataSize,
                  NVMDB::Transaction *tx = nullptr, NodeLockReq *ReqDataptr = nullptr);

        bool Lock(NVMDB::RowId RowID, Lock_State state, uint8_t* &data, uint64_t &dataSize,
                  bool &isFirstTime, NVMDB::Transaction *tx = nullptr, NodeLockReq *ReqDataptr = nullptr);

        bool unLock(NVMDB::RowId RowID, Lock_State state);

        bool tryUnLock(NVMDB::RowId RowID);

        //void recoverLockRow();

        bool releaseLockRow(NVMDB::RowId RowID,NVMDB::RowId ProwID);

        bool ReleaseLocalLockRow(NVMDB::RowId RowID,NVMDB::RowId ProwID);
        
        void startReceiverThread();

        void receiverThread();

        void handleNodeLockRequest(LockRequest request);

        bool releaseShareLock(NVMDB::RowId LrowID);

        bool releaseExclusiveLock(LockRow* row);

        bool releaseExclusiveRXLock(LockRow* row);

        NodeLockResult AcquireNodeLock(NVMDB::RowId RowID, Lock_State state, NVMDB::Transaction *tx = nullptr);

        NodeLockResult AcquireNodeLockWithDataWrite(NVMDB::RowId RowID, Lock_State state, NVMDB::Transaction *tx = nullptr, NodeLockReq *ReqDataptr = nullptr);
        
        //加节点锁，当前节点没有节点锁权限
        NodeLockResult Node_Lock(NVMDB::RowId RowID, Lock_State state, NVMDB::Transaction *tx = nullptr, NodeLockReq *ReqDataptr = nullptr);

        // 只针对读锁，用于当dramCache被清空后重新获取数据用
        bool getData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID);

        bool flashData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID);

        bool handleTIR(NVMDB::RowId LRowID, NVMDB::RowId PRowID);

        static thread_local LockInfo* agentLockRow;

        static thread_local LockRow* lockRow;

    private:
        // 定义 map，使用 std::shared_ptr 管理 LockInfo 对象
        // std::map<NVMDB::RowId, std::shared_ptr<LockInfo> > agentLockTable;
        // std::mutex tableMutex;
        //    SpinLock m_mutex;
        ThreadQueue<LockRequest> messageQueue;
        //    std::map<int, Tuple> tupleMap;
        Node *node;
        Table* table;
        std::thread receiver;
    };
}