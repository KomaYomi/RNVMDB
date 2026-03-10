#ifndef NVMDB_ROWID_MAP_H
#define NVMDB_ROWID_MAP_H

#include "common/nvm_types.h"
#include "table_space/nvm_table_space.h"
#include "heap/nvm_tuple.h"
#include "nvm_vecstore.h"
#include "common/nvm_spinlock.h"
#include <atomic>
#include <functional>
#include <gflags/gflags.h>
#include "lock/Node.h"
#include "rdma/connection_manager.h"
#include "transaction/nvm_transaction.h"
#include <iomanip>
#include <sstream>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <libpmem.h>
#include <tsl/sparse_map.h>
#include <tsl/htrie_set.h>
#include <queue>
#include <unistd.h>
#include <index/thread_pool.h>
#define BUCKET_COUNT  1024*1024
#define MAX_SLOTS 8

bool getData(char *dstBuff, size_t bufferLen, NVMDB::RowId RowID);
bool flashData(char *dstBuff, size_t bufferLen, NVMDB::RowId RowID);
namespace NVMDB {

class Transaction;
#pragma pack(8)
class RowIdMapEntry {
public:
    PassiveSpinner42 m_mutex;
    std::atomic<uint8_t> m_referenceCount = {0};
    uint16_t attr;  // tupleisValid1,freeFlag1,cranCacheSize14
    RowId rowID;
    char *m_nvmAddr = nullptr;
    char *m_dramCache = nullptr;
    Lock::LockRow *lockRow;

    inline bool getTupleIsValid()
    {
        return (attr >> 15);
    }
    inline void setTupleIsvalid(bool _tupleIsValid)
    {
        attr = (attr & 0x7FFF) | (_tupleIsValid << 15);
    }
    inline bool getFreeFlag()
    {
        return (attr >> 14) & 0x1;
    }
    inline void setFreeFlag(bool _freeFlag)
    {
        attr = (attr & 0x8FFF) | (_freeFlag << 14);
    }
    uint16_t getDramCacheSize()
    {
        return attr & 0x3FFF;
    }
    void setDramCacheSize(uint16_t _dramCacheSize)
    {
        attr = (attr & 0xC000) | (_dramCacheSize);
    }
    inline void Lock()
    {
        m_mutex.lock();
    }

    [[nodiscard]] inline bool TryLock()
    {
        return m_mutex.try_lock();
    }

    inline void Unlock()
    {
        m_mutex.unlock();
    }

    inline bool IsValid() const
    {
        // bool res=attr>>15;
        return (bool)attr >> 15;
    }

    inline void SetInvalid()
    {
        // m_isTupleValid = false;
        setTupleIsvalid(false);
    }

    bool XLock(Table *table, RowId _rowID, int timeout, Transaction *tx = nullptr);

    bool RXLock(Table *table, RowId _rowID, int timeout, Transaction *tx = nullptr);

    bool RXLock(TableId tableID, RowId _rowID, int timeout, Transaction *tx = nullptr);

    // 通过ID查找table的重载，目前只给undo用
    bool XLock(TableId tableID, RowId _rowID, int timeout, Transaction *tx = nullptr);

    bool SLock(const Table *table, RowId _rowID, int timeout, NVMDB::Transaction *tx = nullptr);

    bool XUnLock();

    bool RXUnLock();

    bool SUnLock();

    bool StryUnlock(TableId tableID, RowId _rowID);

    RowIdMapEntry();
    RowIdMapEntry(const RowIdMapEntry&)=delete;
    RowIdMapEntry& operator=(const RowIdMapEntry&)=delete;

    ~RowIdMapEntry();  // 添加析构函数

    template <typename T = NVMTuple>
    T *loadDRAMCache(size_t tupleSize)
    {
        uint16_t dramCacheSize = getDramCacheSize();
        int i = 0;
        DCHECK(tupleSize <= MAX_TUPLE_LEN);
        Lock();
        if (m_nvmAddr != nullptr) {
            if (dramCacheSize < tupleSize) {
                clearAndShrinkCache();
            }
            // 相当于写到缓存中来，加速读
            if (dramCacheSize == 0 || m_dramCache == nullptr) {
                i = 1;
                clearAndShrinkCache();
                m_dramCache = new char[tupleSize];
                setDramCacheSize(tupleSize);
                errno_t ret = memcpy_s(m_dramCache, tupleSize, m_nvmAddr, tupleSize);
                SecureRetCheck(ret);
            }else
                i = 2;
        } else {
            if (dramCacheSize < tupleSize) {
                clearAndShrinkCache();
            }
            if (dramCacheSize == 0 || m_dramCache == nullptr) {
                i = 3;
                clearAndShrinkCache();
                m_dramCache = new char[tupleSize];
                setDramCacheSize(tupleSize);
                getData(m_dramCache, tupleSize, rowID);
            }
            else
                i = 4;
        }
        // 先将结果保存在局部变量中，此时还在锁的保护下
        T* result = reinterpret_cast<T *>(m_dramCache);
        DCHECK(result != nullptr);
        Unlock();
        //auto tuple = reinterpret_cast<NVMTuple *>(m_dramCache);
        //DCHECK(tuple->m_isUsed);
        return result;
    }

    void flushToNVM()
    {
        Lock();
        uint16_t dramCacheSize = getDramCacheSize();
        if (dramCacheSize == 0) {
            LOG(ERROR) << "DRAM cache is empty!";
            Unlock();
            return;
        }
        // m_nvmAddr = getNVMAddr();
        errno_t ret = memcpy_s(m_nvmAddr, dramCacheSize, m_dramCache, dramCacheSize);
        Unlock();
        SecureRetCheck(ret);
    }

    void flushToRomteNVM(char * dstBuff,  size_t bufferLen){
        // 还是采用消息机制吧
        flashData(dstBuff, bufferLen, rowID);
    }

    void flushHeaderToNVM()
    {
        Lock();
        if (getDramCacheSize() < NVMTupleHeadSize) {
            LOG(ERROR) << "DRAM cache is empty!";
            Unlock();
            return;
        }
        // m_nvmAddr = getNVMAddr();
        errno_t ret = memcpy_s(m_nvmAddr, NVMTupleHeadSize, m_dramCache, NVMTupleHeadSize);
        Unlock();
        SecureRetCheck(ret);
    }

    void writeThroughCache(const std::function<void(char *)> &nvmFunc, size_t syncSize)
    {
        // 如果缓存size不够, 清理缓存
        Lock();
        uint16_t dramCacheSize = getDramCacheSize();
        // 这里
        // if (syncSize < dramCacheSize) {
        //     clearAndShrinkCache();
        // }
        if (syncSize > dramCacheSize) {
            clearAndShrinkCache();
            dramCacheSize = 0;
        }
        // 对于未读缓存的tuple, 直接写NVM,也就是对于插入不加载到dram。
        if (dramCacheSize == 0) {
            nvmFunc(m_nvmAddr);
            Unlock();
            return;
        }
        nvmFunc(m_dramCache);
        errno_t ret = memcpy_s(m_nvmAddr, syncSize, m_dramCache, syncSize);
        Unlock();
        SecureRetCheck(ret);
    }

    void Init(char *nvmAddr)
    {
        m_nvmAddr = nvmAddr;
        clearAndShrinkCache();
        std::atomic_thread_fence(std::memory_order_release);
        // m_isTupleValid = true;
        setTupleIsvalid(true);
    }

    void SetNvmaddr(char *nvmaddr)
    {
        m_nvmAddr = nvmaddr;
    }
    int increaseReference()
    {
        return m_referenceCount.fetch_add(1,std::memory_order_seq_cst);
    }

    int decreaseReference()
    {
        return m_referenceCount.fetch_sub(1,std::memory_order_seq_cst );
    }

    int getReferenceCount(std::memory_order memoryOrder) const
    {
        return m_referenceCount.load(memoryOrder);
    }
    inline void clearAndShrinkCache()
    {
        //Lock();
        if (m_dramCache) {
            delete[] m_dramCache;
            m_dramCache = nullptr;
        }
        // m_dramCacheSize = 0;
        setDramCacheSize(0);
        //Unlock();
    }
    inline void clearCache()
    {
        setDramCacheSize(0);
    }
};
#pragma pack()

class Bucket {
public:
    uint8_t bucketCount;
    std::atomic<uint8_t> bSlotCurr;
    uint32_t bucketId;
    RowIdMapEntry **bucketBuf=nullptr;
    LightMutex bucketMutex;

    Bucket();
    ~Bucket(); 
    void setBucketId(uint32_t _bucketId){bucketId=_bucketId;}
    RowIdMapEntry *getRowIdMapEntry(TableId _tableId,RowId _rowId);
    RowIdMapEntry *readRowIdMapEntry(RowId _rowId);
    void tryFreeBuf(TableId tableId);
    
};
class RowIdMap {
public:
    RowIdMap(TableSpace *tableSpace, uint32 segHead, uint32 rowLen, TableId tableid = 0)
        : m_rowLen(rowLen), tableID(tableid)
    {  // vecstore中需要tableid，所以加了个参数传过去
        m_rowidMgr = new RowIDMgr(tableSpace, segHead, rowLen);
        auto tuplesPerExtent = m_rowidMgr->getTuplesPerExtent();
        m_vecStore = new VecStore(tableSpace, segHead, tuplesPerExtent, tableid);
        size_t BUF_SIZE=sizeof(Bucket*)*BUCKET_COUNT;
        m_entryBuckets=static_cast<Bucket **>(malloc(BUF_SIZE));
        error_t ret=memset_s(m_entryBuckets,BUF_SIZE,0,BUF_SIZE);
        SecureRetCheck(ret);
        for(uint32_t i=0;i<BUCKET_COUNT;i++){
            m_entryBuckets[i]=new Bucket();
            m_entryBuckets[i]->setBucketId(i);
        }
        //g_threadPool->enqueue(&RowIdMap::RecycleBucket,this);
    }
    RowId getNextEmptyRow()
    {
        bool first_step = true;
        while (true) {
            // 尝试在Table对应的 segments 中找到一个空的 rowId
            RowId rowId = m_vecStore->tryNextRowid(first_step);
            // 对应的页面是否存在。以及是否有人占，重启之后需要这种方法来确认。
            char *tuple = m_rowidMgr->getNVMTupleByRowId(rowId, true);
            const auto *tupleHead = reinterpret_cast<NVMTuple *>(tuple);
            DCHECK(tupleHead != nullptr);
            if (tupleHead->m_isUsed) {
                first_step = false;
                continue;  // 重试, row被占用
            }
            // 确定这个RowId对应的 heap 为空
            return rowId;
        }
    }

    TableId GetTableId() const
    {
        return tableID;
    }

    inline uint32 GetRowLen() const
    {
        return m_rowLen;
    }

    RowId getUpperRowId() const
    {
        return m_rowidMgr->getUpperRowId();
    }

    inline uint32_t hash(RowId _rowId)
    {
        return _rowId & (uint32_t)(BUCKET_COUNT-1);
    };

    void RecycleBucket(){
        uint32_t bucketIndex=0u;
        while(true){
            m_entryBuckets[bucketIndex]->tryFreeBuf(tableID);
            bucketIndex=(bucketIndex+1)%BUCKET_COUNT;
            usleep(300000);     
        }
    }


    RowIdMapEntry *GetEntry(RowId rowId, bool isRead, RowId physicalRowId = InvalidRowId);

    RowIdMapEntry *ReadEntry(RowId rowId, RowId physicalRowId=InvalidRowId);

    VecStore *getVecStore() const
    {
        return m_vecStore;
    }

    RowIDMgr *GetRowIdMgr()
    {
        return m_rowidMgr;
    }

    void SetInvalid(RowId beginRowId, RowId endRowId, bool for_scale = false);

    uint32 getTuplesPerExtent() const
    {
        return m_rowidMgr->getTuplesPerExtent();
    };

    // 获取所有持有S锁的Entry的锁信息
    std::vector<Lock::LockItemInfo> getSLockInfo();

    // 清理已失效的RowID记录
    void cleanInvalidSLockRowIDs();

    void _ES_Evicted_Lock(uint32_t tableID, uint32_t ExtentID);

    // 释放ExtentS锁
    void _ES_unLock(uint32_t tableID, uint32_t ExtentID);

    void Drop();

private:

    VecStore *m_vecStore;

    Bucket **m_entryBuckets;

    //std::thread replaceThread;

    // 为 Table 提供进一步抽象 rowId 为一个 Table 中的行 ID
    RowIDMgr *m_rowidMgr = nullptr;
    uint32_t m_rowLen;
    std::mutex m_mutex;

    // 记录表ID，分布式加锁需要用
    TableId tableID;

    // 记录持有S锁的RowID列表
    std::vector<RowId> m_sLockRowIDList;
    std::mutex m_sLockListMutex;  // 保护m_sLockRowIDList的互斥锁
};

RowIdMap *GetRowIdMap(uint32 segHead, uint32 row_len, TableId tableid = 0);

void InitGlobalRowIdMapCache();

void InitLocalRowIdMapCache();

void DestroyGlobalRowIdMapCache();

void DestroyLocalRowIdMapCache();

void ResetGlobalRowIdMapCache(Table **tables);

}  // namespace NVMDB

#endif  // NVMDB_ROWID_MAP_H