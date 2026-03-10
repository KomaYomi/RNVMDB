#pragma once

#include <cstdint>
#include <iostream>
#include <memory>
#include <thread>
#include <queue>
#include <mutex>
#include <condition_variable>
#include <random>
#include <map>
#include <set>
#include <algorithm>
#include <sstream>
#include <atomic>
#include <bitset>
#include "common.h"
#include "mapping_table/MappingTableManager.h"
#include "rdma/connection_manager.h"
#include "node_state.h"

namespace Lock {
    // -------------------------------------------------------------------------------------
    // ensure is similar to assert except that it is never out compiled
#define always_check(e)                                                      \
do                                                                       \
{                                                                        \
if (__builtin_expect(!(e), 0))                                       \
{                                                                    \
std::stringstream ss;                                            \
ss << __func__ << " in " << __FILE__ << ":" << __LINE__ << '\n'; \
ss << " msg: " << std::string(#e);                               \
throw std::runtime_error(ss.str());                              \
}                                                                    \
} while (0)

#define ENSURE_ENABLED 1
#ifdef ENSURE_ENABLED
#define ensure(e) always_check(e);
#else
#define ensure(e) \
do            \
{             \
} while (0);
#endif
    struct LockInfo;
    enum REQUEST_MODE : uint8_t {
        S,
        X,
        U
    };

    typedef struct ReqInfo {
        ReqInfo(NodeID _nodeID, NVMDB::RowId _rowID) : nodeID(_nodeID), rowID(_rowID) {
        }

        NodeID nodeID;
        NVMDB::RowId rowID;

        bool operator==(const ReqInfo &other) const {
            return nodeID == other.nodeID && rowID == other.rowID;
        }

        bool operator<(const ReqInfo &other) const {
            return nodeID < other.nodeID || (nodeID == other.nodeID && rowID < other.rowID);
        }
    } ReqInfo;

    struct Flags {
        std::atomic<bool> stopWaitForLock{false};
        std::atomic<bool> rejectAllRequests{false};
        std::atomic<bool> rejectTGN{false};
        bool isRX = false;
        int seq = 0;
        // Master回滚，上一个节点的最后一个RX
        int preRXSeq = 0;
        NVMDB::RowId previousPhyRowID = -1;
        void reset(){
            isRX = false;
            stopWaitForLock = false;
            rejectAllRequests = false;
            rejectTGN = false;
        }
    };

    typedef struct MapItem {
        MapItem(NVMDB::RowId _PRowID) : PRowID(_PRowID) {
        }

        NVMDB::RowId PRowID;
        // int seq;
        // std::vector<ReqInfo> ReqList;
    } MapItem;
    class LightBitSet {
        private:
        uint16_t bits;
        public:
        LightBitSet(){
            if(MAX_NODES>16){
                throw std::runtime_error("BitSize is too large for this class!");
            }
            bits=0u;
        }
        LightBitSet(size_t BitSize) {
          if (BitSize>16) {
            throw std::runtime_error("BitSize is too large for this class!");
          }
          bits=0u;
        }
      
        bool any() {
          return bits;
        }
      
        bool test(int index) {
          return bits & (1<<index);
        }
      
      
        uint64_t to_ulong() {
          return static_cast<uint64_t>(bits);
        }
      
        bool reset() {
          bits=0u;
          return true;
        }
        // 从0开始
        bool reset(uint32_t pos) {
            if (pos >= 16) {
                throw std::runtime_error("Position is out of range (0-15)");
            }
            bits &= ~(1 << pos);
            return true;
        }

        int count() {
          uint16_t tmp=bits;
          int count=0;
          while (tmp) {
            tmp &=(tmp-1);
            count++;
          }
          return count;
        }
      
        bool set(int index) {
          bits=bits | 1<<index;
          return true;
        }
    };
    class RowID2PRowID {
    public:
        
        RowID2PRowID(NVMDB::TableId tableId, uint32_t tupleCount);

        // 所有方法初始要检测锁指针，确保没有锁

        NVMDB::RowId findIDForS(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &externLock);

        NVMDB::RowId findIDForX(NVMDB::RowId newPRowID, NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &externLock);

        int rollbackPhyRowID(NVMDB::RowId rowID, NVMDB::RowId currentPhyRowID, NVMDB::RowId previousPhyRowID,
                             std::unique_ptr<std::unique_lock<std::mutex> > &externLock);

        NVMDB::RowId nvm_findIDForS(NVMDB::RowId rowID, NVMDB::PRowIdAndVersion& result);

        NVMDB::RowId nvm_findIDForX(NVMDB::RowId newPRowID, NVMDB::RowId rowID, NVMDB::PRowIdAndVersion& result);

        int nvm_rollbackPhyRowID(NVMDB::RowId rowID, NVMDB::RowId currentPhyRowID, NVMDB::RowId previousPhyRowID,NVMDB::PRowIdAndVersion& result);


    private:
        std::mutex mtx;
        std::map<NVMDB::RowId, MapItem> rowMap;
        uint32_t m_tableId;
    };

    enum NodeStat : uint8_t {
        NO_LOCK,
        WAITING_FOR_RELEASE,
        S_LOCK,
        X_LOCK
    };
    enum Lock_State : uint8_t {
        Node_NO, // Free
        Node_S, // Shared
        Node_X, // Exclusive
        Node_RX, // RemoteX Exclusive
        Node_S2X, // Shared to Exclusive
    };

    //接收到TIR请求，检查是否可以释放节点锁

    enum Local_State : uint8_t {
        useable, // 本地事务可以申请加锁
        wait, // 接收到无效请求，告知后面本地事务，不能加锁
        del, //锁表已删
        inReq // 标记本地真正申请
    };

    // 远程状态枚举（1位存储）
    enum Remote_State : uint8_t {
        REMOTE_NONE,  // 无远程状态
        REMOTE_OCCUPIED, // 远程状态被占用
    };

    // 锁信息结构
    typedef struct LockInfo{
        LightMutex mtx;
        bool canDelete;
        uint8_t waitForLock;
        uint8_t masterNodeID;
        uint8_t attr;//state4,t_state4
        int8_t count;
        uint16_t dataSize;
        uint8_t* data;
        LockInfo(){
            count=0;
            canDelete=false;
            waitForLock=0;
            masterNodeID=-1;
            attr=0;
            dataSize=0;
            data=nullptr;
        }
        LockInfo(const LockInfo&)=delete;
        LockInfo& operator=(const LockInfo&)=delete;
        ~LockInfo(){}
        inline bool getCanDelete(){
            return canDelete;
        }
        inline void setCanDelete(bool _canDelete){
            canDelete=_canDelete;
        }
        inline uint8_t getWaitForLock(){
            return waitForLock;
        }
        inline void setWaitForLock(uint8_t _waitForLock){
            waitForLock=_waitForLock;
        }
        inline void plusWaitForLock(){
            waitForLock++;
        }
        inline void minusWaitForLock(){
            waitForLock--;
        }
        inline uint8_t getMasterNodeID(){
            return masterNodeID;
        }
        inline void setMasterNodeID(uint8_t _masterNodeID){
            masterNodeID=_masterNodeID;
        }
        Lock_State getState(){
            return Lock_State(attr >>4);
        }
        void setState(Lock_State _state){
            attr= (attr & 0x0F) | (_state << 4);
        }
        // Local_State getTState(){
        //     return Local_State(attr & 0x0F);
        // }
        // void setTState(Local_State _t_state){
        //     attr = (attr & 0xF0) | (_t_state);
        // }

        Local_State getTState(){
            return Local_State(attr & 0x07); // 使用低3位
        }
        void setTState(Local_State _t_state){
            attr = (attr & 0xF8) | (_t_state & 0x07); // 保留高5位，设置低3位
        }
        bool getRemote(){
            return (attr & 0x08) != 0; // 第3位（从0开始计数）
        }
        void setRemote(bool remote){
            if (remote) {
                attr |= 0x08;
            } else {
                attr &= ~0x08;
            }
        }
        // 获取远程状态（bit3）
        Remote_State getRemoteTState() {
            return static_cast<Remote_State>((attr >> 3) & 0x01); // 取bit3（0b00001000）
        }

        // 设置远程状态（bit3）
        void setRemoteTState(Remote_State _remote_state) {
            attr = (attr & 0xF7) | (static_cast<uint8_t>(_remote_state) << 3); // 清除bit3，设置新值（0xF7=11110111）
        }
    }LockInfo;
    typedef struct LockRow {
        // 锁表中的一行，记录某个Row的锁情况
        LockRow() {
            agentLockRow = new LockInfo();
            if (NVMDB::NodeStateManager::getInstance().getHasCrashed()) {
                seq = -10000;
            } else {
                seq = 0;
                preRXseq = -2;
            }
            valid = true;
            isX = false;
        }
        // std::shared_ptr<uint8_t> data; // 指向数据
        // uint64_t dataSize;
        bool isX;
        bool valid;
        LightMutex mtx;
        LightBitSet lockItems;
        LightBitSet locksWaitForRelease;
        NVMDB::RowId rowID;
        int seq; // 记录当前应该处理的是第几号
        int preRXseq;
        LockInfo *agentLockRow;
        LockRow(const LockRow&)=delete;
        LockRow& operator=(const LockRow&)=delete;
        ~LockRow(){
            delete agentLockRow;
            agentLockRow = nullptr;
            lockItems.reset();
            locksWaitForRelease.reset();
        }
        //TestL ts;
         // 控制对锁表的并访问
        // std::condition_variable L_var;
        // std::vector<LockItem> items; // 锁表数据项
        //std::bitset<MAX_NODES> lockItems;
        //std::bitset<MAX_NODES> locksWaitForRelease;
    } LockRow;
    constexpr static int sss=sizeof(LockRow);

    class LockTable {
    public:
        // int getOrInsertRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock, std::shared_ptr<LockRow> &row);

        // int getRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock, std::shared_ptr<LockRow> &row);

        // int removeRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > rowLock);
        // std::vector<LockItemInfo> getLockInfo();
        // bool applyLockInfo(const LockItemInfo& info);

    private:
        std::map<NVMDB::RowId, std::shared_ptr<LockRow> > map; // RowID到锁表行的映射
        std::mutex mtx; // 控制对锁表修改的并发
    };

    enum TaskType : uint8_t {
        HALT,
        AC_S,
        AC_X,
        AC_U,
        RE_S,
        RE_X
    };

    typedef struct TaskUnit {
        TaskUnit(uint32_t _delay_ms, NVMDB::RowId _rowID, TaskType _task) : delay_ms(_delay_ms), rowID(_rowID), task(_task) {
        }

        uint32_t delay_ms;
        NVMDB::RowId rowID;
        TaskType task;
    } TaskUnit;

    enum EXType : uint8_t {     
        EVICTED = 0,
        MIGRATION = 1,
    };
}