#include "heap/nvm_rowid_map.h"
#include "common/nvm_types.h"
#include "glog/logging.h"
#include "heap/nvm_heap.h"
#include <cstdlib>
#include <unordered_map>
#include "lock/interface.h"
#include "lock/lock_Agent.h"
#include "nvm_table.h"

namespace NVMDB {

DEFINE_int64(cache_size, 16384, "the max size of lru cache");
DEFINE_int64(cache_elasticity, 64, "the elasticity of lru cache");

RowIdMapEntry::RowIdMapEntry()
{
    lockRow = new Lock::LockRow();
    m_nvmAddr = nullptr;
    clearAndShrinkCache();
}
RowIdMapEntry::~RowIdMapEntry()
{
    delete lockRow;
    lockRow = nullptr;
    clearAndShrinkCache();
}

bool RowIdMapEntry::XLock(Table *table, RowId _rowID, int timeout, Transaction *tx)
{
    std::pair<uint64_t, uint8_t *> res(0, nullptr);
    bool isFirstTime;
    // 将所需的Agent锁表项和节点锁表项直接传递给加锁函数
    Lock::Agent::agentLockRow = lockRow->agentLockRow;
    Lock::Agent::lockRow = lockRow;
    Lock::Table::currentTable = table->distTable.get();
    int retryCount = 0;
    res = X_Lock(_rowID, 0, isFirstTime, tx);
    // while (res.first == 0) {
    //     res = X_Lock(_rowID, 0, isFirstTime, tx);
    //     retryCount++;
    //     if (retryCount > 1) {
    //         LOG(INFO) << "XLock retryCount: " << retryCount;
    //     }
    // }
    if (res.first == 0) {
        return false;
    }
    Lock();
    rowID = _rowID;
    if (isFirstTime) {
        clearAndShrinkCache();
    }
    m_nvmAddr = reinterpret_cast<char *>(res.second);
    Unlock();
    return true;
}


bool RowIdMapEntry::RXLock(Table *table, RowId _rowID, int timeout, Transaction *tx)
{
    std::pair<uint64_t, uint8_t *> res(0, nullptr);
    bool isFirstTime;
    // 将所需的Agent锁表项和节点锁表项直接传递给加锁函数
    Lock::Agent::agentLockRow = lockRow->agentLockRow;
    Lock::Agent::lockRow = lockRow;
    Lock::Table::currentTable = table->distTable.get();
    int retryCount = 0;
    // while (res.first == 0) {
    //     // res = X_Lock(_rowID, 0, isFirstTime, tx);
    //     res = RX_Lock(_rowID, 0, isFirstTime, tx);
    //     retryCount++;
    //     if (retryCount > 1) {
    //         LOG(INFO) << "XLock retryCount: " << retryCount;
    //     }
    // }
    res = RX_Lock(_rowID, 0, isFirstTime, tx);
    if (res.first == 0) {
        return false;
    }
    Lock();
    rowID = _rowID; // 赋值逻辑rowid
    if (isFirstTime) {
        DCHECK(res.second); //第一次一定有值
        // 只有在首次加上节点锁时才会进这
        clearAndShrinkCache();
        
        // 通过这个判断是不是本地 RX
        if(!(Lock::Agent::agentLockRow->getMasterNodeID() == Lock::Table::currentTable->getNodeID())){
            // 不是本地指向的内存
            DCHECK(!Lock::Agent::agentLockRow->data);
            setDramCacheSize(res.first);
            m_dramCache = reinterpret_cast<char *>(res.second);
            res.second = nullptr;
            SetNvmaddr(nullptr);
        }else{
            // 是本地
            DCHECK(Lock::Agent::agentLockRow->data);
            setDramCacheSize(0);
            m_nvmAddr = reinterpret_cast<char *>(res.second);
        }
    }else{
        if(Lock::Agent::agentLockRow->getMasterNodeID() == Lock::Table::currentTable->getNodeID()) {
            // 本地呢
            DCHECK(Lock::Agent::agentLockRow->data);
            DCHECK(res.second);
            DCHECK(m_nvmAddr);
            m_nvmAddr = reinterpret_cast<char *>(res.second);
        }else{
            // 远端不存在
            DCHECK(!Lock::Agent::agentLockRow->data);
            DCHECK(!m_nvmAddr);
        }
    } // 不是第一次的话重置一下nvmaddr地址，防止其他流程污染
    // if (res.second) {
    //     // 只有在首次加上节点锁时才会进这
    //     DCHECK(isFirstTime);
    //     clearAndShrinkCache();
    //     m_dramCache = new char[res.first];
    //     setDramCacheSize(res.first);
    //     auto ret = memcpy_s(m_dramCache, RealTupleSize(table->GetRowLen()), res.second, res.first);
    //     DCHECK(ret ==  EOK);
    //     if(!(Lock::Agent::agentLockRow->data)){
    //         delete[] res.second;
    //         res.second = nullptr;
    //     }else{
    //         m_nvmAddr = reinterpret_cast<char *>(res.second);
    //     }
    //     // m_nvmAddr =(char*)res.second.get();
    // }
    // DCHECK(m_dramCache);
    // m_nvmAddr = reinterpret_cast<char *>(res.second);
    Unlock();
    return true;
}

bool RowIdMapEntry::RXLock(TableId tableID, RowId _rowID, int timeout, Transaction *tx)
{
    auto table = Lock::Node::getInstance()->getTable(tableID);
    return RXLock(table->getNVMTable(), _rowID, timeout, tx);
}

bool RowIdMapEntry::XLock(TableId tableID, RowId _rowID, int timeout, Transaction *tx)
{
    auto table = Lock::Node::getInstance()->getTable(tableID);
    return XLock(table->getNVMTable(), _rowID, timeout, tx);
}

bool RowIdMapEntry::SLock(const Table *table, RowId _rowID, int timeout, Transaction *tx)
{
    std::pair<uint64_t, uint8_t *> res(0, nullptr);
    // 将所需的Agent锁表项和节点锁表项直接传递给加锁函数
    Lock::Agent::agentLockRow = lockRow->agentLockRow;
    Lock::Agent::lockRow = lockRow;
    Lock::Table::currentTable = table->distTable.get();
    // 读的时候由于版本和冲突导致未获取到数据重新申请就好
    while (res.first == 0) {
        res = S_Lock(_rowID, 0, tx);
    }
    // res = S_Lock(_rowID, 0, tx);
    if(res.first == 0)
        return false;
    Lock();
    rowID = _rowID;
    if (res.second) {
        // 只有在首次加上节点锁时才会进这
        clearAndShrinkCache();
        if(!(Lock::Agent::agentLockRow->data)){
            setDramCacheSize(res.first);
            m_dramCache = reinterpret_cast<char *>(res.second);
            res.second = nullptr;
            // 重置一下
            SetNvmaddr(nullptr);
            //auto tuple = reinterpret_cast<NVMTuple *>(m_dramCache);
            //DCHECK(tuple->m_isUsed);
        }else{
            // 本地将m_nvmAddr赋值上看是否从NVM中获取
            setDramCacheSize(0);
            m_nvmAddr = reinterpret_cast<char *>(res.second);
        }
    }
    // if (res.second) {
    //     // 只有在首次加上节点锁时才会进这
    //     clearAndShrinkCache();
    //     m_dramCache = new char[res.first];
    //     // m_dramCacheSize = res.first;
    //     setDramCacheSize(res.first);
    //     memcpy(m_dramCache, res.second, res.first);
    //     if(!(Lock::Agent::agentLockRow->data)){
    //         delete[] res.second;
    //         res.second = nullptr;
    //     }
    //     // m_nvmAddr =(char*)res.second.get();
    // }
    Unlock();
    return true;
}

bool RowIdMapEntry::XUnLock()
{
    // X_Unlock(reinterpret_cast<Lock::LockRow*>(lockRow)->rowID);
    X_Unlock(rowID);
    // m_nvmAddr = nullptr;
    return true;
}

bool RowIdMapEntry::RXUnLock()
{
    RX_Unlock(rowID);
    return true;
}

bool RowIdMapEntry::SUnLock()
{
    // S_Unlock(reinterpret_cast<Lock::LockRow*>(lockRow)->rowID);
    S_Unlock(rowID);
    return true;
}

bool RowIdMapEntry::StryUnlock(TableId tableID, RowId _rowID)
{
    auto table = Lock::Node::getInstance()->getTable(tableID);
    Lock::Agent::agentLockRow = lockRow->agentLockRow;
    Lock::Agent::lockRow = lockRow;
    Lock::Table::currentTable = table.get();
    S_tryUnlock(rowID);
    return true;
}

Bucket::Bucket()
{
    bucketId = 0u;
    // bucketCount = 0u;
    bSlotCurr = 0u; // max MaxSlot
    size_t BUF_SIZE = sizeof(RowIdMapEntry *) * MAX_SLOTS;
    bucketBuf = static_cast<RowIdMapEntry **>(malloc(BUF_SIZE));
    error_t ret = memset_s(bucketBuf, BUF_SIZE, 0, BUF_SIZE);
    SecureRetCheck(ret);
}
Bucket::~Bucket()
{
    for (uint16_t i = 0; i < MAX_SLOTS; i++) {
        if (bucketBuf[i] != nullptr) {
            delete bucketBuf[i];
            bucketBuf[i] = nullptr;
        }
    }
    delete bucketBuf;
    bucketBuf = nullptr;
}

RowIdMapEntry *Bucket::getRowIdMapEntry(TableId _tableId, RowId _rowId)
{
    LightLock lock(bucketMutex);
    RowIdMapEntry *res = nullptr;
    for (uint8_t i = 0; i < MAX_SLOTS; i++) {
        if (bucketBuf[i] != nullptr && bucketBuf[i]->rowID==_rowId) {
            res = bucketBuf[i];
            res->increaseReference();
            return res;
        }
    }
    for (uint8_t i = 0; i < MAX_SLOTS; i++) {
        if (bucketBuf[i] == nullptr) {
            bucketBuf[i]=new RowIdMapEntry();
            res=bucketBuf[i];
            res->rowID = _rowId;
            // bucketCount=i+1;
            res->increaseReference();
            return res;
        }
    }
    // 找可以放弃桶的锁，按序找对桶1的替换太平凡，导致update不正确行为，减少这种冲突尽量选择后续桶
    int i = bSlotCurr.fetch_add(1, std::memory_order_relaxed) % MAX_SLOTS;
    for (; i < MAX_SLOTS; i = bSlotCurr.fetch_add(1, std::memory_order_relaxed) % MAX_SLOTS) {
        if (bucketBuf[i] != nullptr) {
            if (bucketBuf[i]->getReferenceCount(std::memory_order_seq_cst) == 0 && bucketBuf[i]->lockRow->agentLockRow->count==0) {
                if (likely(bucketBuf[i]->StryUnlock(_tableId, bucketBuf[i]->rowID))) {
                    delete bucketBuf[i];
                    bucketBuf[i] = nullptr;
                    bucketBuf[i] = new RowIdMapEntry();
                    res = bucketBuf[i];
                    res->rowID = _rowId;
                    res->increaseReference();
                    return res;
                }
                
            } 
        }
    }
    std::cout<<"Error: No free slot in bucket and cant free it"<<bucketId<<" for rowId "<<_rowId<<std::endl;
    return res;
}
void Bucket::tryFreeBuf(TableId tableId)
{
    LightLock lock(bucketMutex);
    for (uint16_t i = 0; i < MAX_SLOTS; i++) {
        if (bucketBuf[i] != nullptr) {
            bucketBuf[i]->TryLock();
            if (bucketBuf[i]->getReferenceCount(std::memory_order_seq_cst) == 0) {
                bucketBuf[i]->StryUnlock(tableId, bucketBuf[i]->rowID);
                bucketBuf[i]->Unlock();
                delete bucketBuf[i];
                bucketBuf[i] = nullptr;
            } else {
                bucketBuf[i]->Unlock();
            }
        }
    }
}


RowIdMapEntry *Bucket::readRowIdMapEntry(RowId _rowId)
{
    RowIdMapEntry *res = nullptr;
    for (uint16_t i = 0; i < MAX_SLOTS; i++) {
        if (bucketBuf[i] != nullptr) {
            if (bucketBuf[i]->rowID == _rowId) {
                res = bucketBuf[i];
                break;
            }
        }
    }
    return res;
}

RowIdMapEntry *RowIdMap::GetEntry(RowId rowId, bool isRead, RowId physicalRowId)
{
    RowIdMapEntry *res = nullptr;
    uint32_t bucketId = hash(rowId);
    res = m_entryBuckets[bucketId]->getRowIdMapEntry(tableID, rowId);
    while(res==nullptr){
        res = m_entryBuckets[bucketId]->getRowIdMapEntry(tableID, rowId);
        if(res == nullptr)
            usleep(100);
    }
    return res;
}

RowIdMapEntry *RowIdMap::ReadEntry(RowId rowId, RowId physicalRowId)
{
    RowIdMapEntry *res = nullptr;
    uint32_t bucketId = hash(rowId);
    res = m_entryBuckets[bucketId]->readRowIdMapEntry(rowId);
    return res;
}

void RowIdMap::Drop()
{
    /*
    auto &fileDirs = g_dir_config->getDirPaths();

    std::lock_guard<std::mutex> lockGuard(m_mutex);
    size_t fileCount = m_fileCount.load();
    CHECK(fileCount == m_fileAddr.size());

    for (size_t i = 0; i < m_fileAddr.size(); i++) {
        std::string rootFilePath = fileDirs[i % 2] + "/segments/" + std::to_string(tableID);
        CHECK(access(rootFilePath.c_str(), F_OK) == 0);
        std::string entryFilePath = rootFilePath + "/" + std::to_string(i);
        //LOG(INFO) << "Now drop table " << tableID << " file " << entryFilePath;
        if (unlikely(pmem_unmap(m_fileAddr[i], SizePerFile) != 0)) {
            LOG(ERROR) << "pmem_unmap file " << entryFilePath << " error: " << strerror(errno);
        }
        if (unlikely(remove(entryFilePath.c_str()) != 0)) {
            LOG(ERROR) << "remove file " << entryFilePath << " error: " << strerror(errno);
        }
    }

    for (const auto &dir : fileDirs) {
        std::string rootFilePath = dir + "/segments/" + std::to_string(tableID);
        if (access(rootFilePath.c_str(), F_OK) == 0) {
            if (unlikely(remove(rootFilePath.c_str()) != 0)) {
                LOG(ERROR) << "remove dir " << rootFilePath << " error: " << strerror(errno);
            }
        }
    }

    m_fileAddr.clear();
    delete [] m_segments;
    */
    return;
}

std::vector<Lock::LockItemInfo> RowIdMap::getSLockInfo()
{
    std::vector<Lock::LockItemInfo> result;
    std::lock_guard<std::mutex> lock(m_sLockListMutex);

    for (const auto &rowId : m_sLockRowIDList) {
        PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(this->tableID, rowId);
        RowIdMapEntry *entry = GetEntry(rowId, false, rowIdAndVersion.PRowId);
        if (!entry) {
            continue;
        }

        auto lockRow = entry->lockRow;
        auto agentLockRow = lockRow->agentLockRow;

        Lock::LockItemInfo info;
        info.rowID = rowId;
        info.isX = lockRow->isX;
        info.lockItems = lockRow->lockItems.to_ulong();
        info.masterNodeID = agentLockRow->getMasterNodeID();
        result.push_back(info);
    }
    return result;
}

// 清理已失效的RowID记录
void RowIdMap::cleanInvalidSLockRowIDs()
{
    std::lock_guard<std::mutex> lock(m_sLockListMutex);
    m_sLockRowIDList.erase(std::remove_if(m_sLockRowIDList.begin(), m_sLockRowIDList.end(),
                                          [this](RowId rowId) {
                                              PRowIdAndVersion rowIdAndVersion =
                                                  g_mappingTableManager->searchItem(this->tableID, rowId);
                                              auto *entry = GetEntry(rowId, false, rowIdAndVersion.PRowId);
                                              return !entry || !entry->IsValid();
                                          }),
                           m_sLockRowIDList.end());
}

// 在此函数运行时，需要保证其他线程不会访问rowid在区间[beginRowId, endRowId)的entry
void RowIdMap::SetInvalid(RowId beginRowId, RowId endRowId, bool for_scale)
{

    for (RowId rowId = beginRowId; rowId < endRowId; ++rowId) {
        PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(this->tableID, rowId);
        RowIdMapEntry *entry = GetEntry(rowId, false, rowIdAndVersion.PRowId);
        entry->SetInvalid();  // 因为没有其他线程访问该entry，不必加锁

        // 搬迁后nvm地址无效
        if (for_scale) {
            entry->SetNvmaddr(nullptr);
            entry->clearAndShrinkCache();
        }
    }
}

void RowIdMap::_ES_Evicted_Lock(uint32_t tableID, uint32_t ExtentID)
{
    ES_Evicted_Lock(tableID, ExtentID);
}
// 释放ExtentS锁
void RowIdMap::_ES_unLock(uint32_t tableID, uint32_t ExtentID)
{
    ES_unLock(tableID, ExtentID);
}

static std::unordered_map<uint32, RowIdMap *> g_globalRowidMaps;
static std::mutex g_grimMtx;
thread_local std::unordered_map<uint32, RowIdMap *> g_localRowidMaps;

RowIdMap *GetRowIdMap(uint32 segHead, uint32 rowLen, TableId tableid)
{  // vecstore中需要tableid，所以加了个参数传过去
    if (g_localRowidMaps.find(segHead) == g_localRowidMaps.end()) {
        // 本地缓存不存在对应表的segHead (page ID), 从全局中找 RowIdMap
        std::lock_guard<std::mutex> lockGuard(g_grimMtx);
        if (g_globalRowidMaps.find(segHead) == g_globalRowidMaps.end()) {
            // 为这张 table 创建 RowidMap, row id 为 table 中的行 id, 可以通过 row id 查找对应的 nvm tuple
            g_globalRowidMaps[segHead] =
                new RowIdMap(g_heapSpace, segHead, rowLen, tableid);  // vecstore中需要tableid，所以加了个参数传过去
        }
        g_localRowidMaps[segHead] = g_globalRowidMaps[segHead];
    }
    RowIdMap *result = g_localRowidMaps[segHead];
    DCHECK(result->GetRowLen() == rowLen);  // rowLen 为表中一行的长度
    return result;
}

void InitGlobalRowIdMapCache()
{
    g_globalRowidMaps.clear();
}

void InitLocalRowIdMapCache()
{
    g_localRowidMaps.clear();
}

void DestroyGlobalRowIdMapCache()
{
    for (auto entry : g_globalRowidMaps) {
        delete entry.second;
    }
    g_globalRowidMaps.clear();
}
void ResetGlobalRowIdMapCache(Table **tables)
{
    auto &fileDirs=g_dir_config->getDirPaths();
    for (auto &entry : g_globalRowidMaps) {
        TableId table_id = entry.second->GetTableId();
        tables[table_id]->m_rowIdMap->Drop();
        LOG(INFO) << "m_rowIdMap drop table_id: " << table_id;
    }
    // for(auto dir:fileDirs){
    //     std::string segmentfiles = dir+"/segments/*";
    //     std::string command = "rm -rf " + segmentfiles;
    //     system(command.c_str());
    // }
    for (auto &entry : g_globalRowidMaps) {
        uint32 segHead = entry.first;
        uint32 rowLen = entry.second->GetRowLen();
        TableId table_id = entry.second->GetTableId();
        auto new_entry = new RowIdMap(g_heapSpace, segHead, rowLen, table_id);
        delete entry.second;
        entry.second = new_entry;
        tables[table_id]->m_rowIdMap = new_entry;
        LOG(INFO)<< "ResetGlobalRowIdMapCache table_id: " << table_id;
        tables[table_id]->distTable->memoryClear();
    }
}
void DestroyLocalRowIdMapCache()
{
    g_localRowidMaps.clear();
}



}  // namespace NVMDB