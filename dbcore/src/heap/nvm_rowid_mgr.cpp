#include "common/nvm_types.h"
#include "heap/nvm_rowid_map.h"
#include "heap/nvm_rowid_mgr.h"
#include "heap/nvm_heap_undo.h"
#include "table_space/nvm_table_space.h"
#include <glog/logging.h>
#include "heap/nvm_heap.h"
#include "lock/interface.h"

namespace NVMDB {
char *RowIDMgr::getNVMTupleByRowId(RowId rowId, bool append)
{
    if (m_tableId == UNINITIALIZED_TABLEID) {
        m_tableId = m_tableSpace->SearchTableBySegHead(m_segHead);
    }
    // pageId, page_offset
    const uint32 leafExtentId = rowId / m_tuplesPerExtent;
    const uint32 leafPageOffset = rowId % m_tuplesPerExtent;
    auto spaceId =leafExtentId % g_dir_config->size();
#ifdef ENABLE_LRU
    g_lrucaches[spaceId]->lock_cache();
    if (m_tableId != 0) {
        // 如果tableId为0，那么表未被创建，可能在运行单元测试
        PhysicalTupleAccess(this, m_tableId, rowId, leafExtentId, m_segHead, m_tupleLen - NVMTupleHeadSize,
                            append ? AccessType::Write : AccessType::Read);
        // 统计EXTENT访问频率
        this->DataInNVM(leafExtentId);
    }
#endif
    // std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
    uint32 *extentIds = GetLeafPageExtentIds();

    // 判断extent是否被换出，被换出直接返回null
    if (NVMPageIdIsEvicted(extentIds[leafExtentId])) {
        return nullptr;
    }
    /* check leaf page existing. If not, try to allocate a new page */
    if (!NVMPageIdIsValid(extentIds[leafExtentId])) {  // pageId
        if (!append) {                                 // 只读请求, 不需要创建 leafPage
            return nullptr;
        }
        UpdateMaxPageId(leafExtentId);
        tryAllocNewPage(leafExtentId);
        if (leafExtentId > MaxExtentCountPerTable) {
            LOG(ERROR) << "leafExtentId: " << leafExtentId
                       << " is larger than MaxExtentCountPerTable: " << MaxExtentCountPerTable;
            abort();
        }
    }
    uint32 pageId = extentIds[leafExtentId];
   #ifdef ENABLE_LRU
   g_lrucaches[spaceId]->unlock_cache();
   #endif
    DCHECK(NVMPageIdIsValid(pageId));
    char *leafPage = m_tableSpace->getNvmAddrByPageId(pageId);
    char *leafData = (char *)GetExtentAddr(leafPage);
    char *tuple = leafData + leafPageOffset * m_tupleLen;
    return tuple;
}


/**
 * 通过RowId获取元组数据并执行可见性判断，返回一个可见的版本
 * @param rowId 要查找的tuple Logic RowID
 * @param append 是否追加模式
 * @param isRead 是否为读操作
 * @param buffer 输出缓冲区，用于存储可见的元组数据
 * @param tupleSize 元组的大小，用于数据复制和验证
 * @param CSN 请求者的事务的CSN（远端携带）
 * @return 如果成功找到可见版本并复制到buffer中则返回true，否则返回false
 */
 bool RowIDMgr::getTupleByRowId(RowId rowId, bool append, bool isRead, char* buffer, uint64_t tupleSize, uint64_t CSN){
    int i = 0;
    char* NVMAddr; 
    NVMDB::NVMTuple* tuple;
    // do{
    //     NVMAddr = getNVMTupleByRowId(rowId, append);
    //     // 将 tuple 复制到提供的缓冲区，以避免修改原始 NVM 数据
    //     auto ret = memcpy_s(buffer, tupleSize, NVMAddr, tupleSize);
    //     SecureRetCheck(ret);
    //     tuple = (NVMDB::NVMTuple*) buffer;
    //     i++;
    // }while(!tuple->m_isUsed);
    NVMAddr = getNVMTupleByRowId(rowId, append);
    // 将 tuple 复制到提供的缓冲区，以避免修改原始 NVM 数据
    auto ret = memcpy_s(buffer, tupleSize, NVMAddr, tupleSize);
    SecureRetCheck(ret);
    tuple = (NVMDB::NVMTuple*) buffer;
    //DCHECK(tuple->m_isUsed || i < 50);
    // 不需要检查可见性的申请
    if(CSN == 0){
        return true;
    }
    bool VISIBLE = false;
    bool commit = false;
    uint64 version_csn;
    char *undoRecordCache = new char[MAX_UNDO_RECORD_CACHE_SIZE];
    
    do{ // 什么情况会循环在这里，一直IN_PROGRESS，互相死锁。我处理线程等待放锁。其他等待这个线程。
        // 首先TX1 采用写，TX2读导致卡死TX1，TX2等待TX1完成死锁了
        commit = false;
        VISIBLE = false;
        if(TxInfoIsCSN(tuple->m_txInfo)){
            version_csn = tuple->m_txInfo;
            commit = true;
        }else{
            NVMDB::TxSlotPtr txSlotPtr = (NVMDB::TxSlotPtr)tuple->m_txInfo;
            
            int segId = (int)TxSlotPtrGetSegment(txSlotPtr);
            int nodeId = (int)TxSlotPtrGetNode(txSlotPtr); 

            // RX操作
            if (nodeId != Cfg::Instance().NodeId()){
                // 远程事务，直接返回当前版本（可能不可见）
                // DCHECK(NVMDB::TxInfoIsCSN(tuple->m_txInfo));
                delete[] undoRecordCache; // 释放内存
                return true;
            }
            
            UndoSegment *undo_segment = GetUndoSegment(segId);

            auto slotId = static_cast<uint32>(txSlotPtr & TSP_SLOT_ID_MASK);

            TransactionInfo txInfo{};

            bool Recycled = !undo_segment->getTransactionInfo(slotId, &txInfo);

            if (Recycled){
                // 数据可用
                delete[] undoRecordCache; // 释放内存
                tuple->m_txInfo = NVMDB::MIN_TX_CSN; // 改成当前的CSN
                DCHECK(NVMDB::TxInfoIsCSN(tuple->m_txInfo));
                return true;
            }
            
            // 根据事务状态确定 commit
            switch (txInfo.status) {

                case TxSlotStatus::IN_PROGRESS:
                    // VISIBLE 保持 false 读需要等待，写就直接冲突回滚
                    commit = false;
                    break;
                case TxSlotStatus::ROLL_BACKED:
                case TxSlotStatus::ABORTED:
                // 这种状态支持写/ 但是不支持读，读需要找前驱版本 对于现在的CSN是不对的
                    if(!isRead)
                        VISIBLE = true;
                    tuple->m_txInfo = txInfo.csn; // 已经回滚完的状态
                    version_csn = NVMDB::MAX_TX_CSN; // 不可见的CSN
                    commit = true;
                    break;
                case TxSlotStatus::COMMITTED:
                    version_csn = txInfo.csn;
                    commit = true;
                    break;
                case TxSlotStatus::EMPTY:
                default:
                    CHECK(false);
            }
        }
        // 已提交可见和自己线程，如何解决自己事务的到来导致错误的不可见
        if ((commit && version_csn < CSN)) {
            VISIBLE = true; 
            tuple->m_txInfo = version_csn;
        }
        // 出口
        if (VISIBLE) {
            delete[] undoRecordCache;
            DCHECK(NVMDB::TxInfoIsCSN(tuple->m_txInfo));
            return true;
        }

        // 对于读取，如果不可见，通过 undo 遍历到先前版本。不可见执行找前置的，要不然一直做不可见的读不完成
        if (isRead) {
            // DCHECK(!UndoRecPtrIsInValid(tuple->m_prev));
            
            if (UndoRecPtrIsInValid(tuple->m_prev)) { //什么情况下前驱的版本空了，第一次插入
                //DCHECK(false);
                //delete[] undoRecordCache; // 释放内存
                //return false;  
                delete[] undoRecordCache; // 释放内存
                return true;
                auto ret = memcpy_s(buffer, tupleSize, NVMAddr, tupleSize);
                SecureRetCheck(ret);
                NVMDB::NVMTuple* tuple = (NVMDB::NVMTuple*) buffer;
            }
            else{
                int nodeId = (int)UndoRecPtrGetNode(tuple->m_prev);
                int segId = (int)UndoRecPtrGetSegment(tuple->m_prev);
    
                if(nodeId == Cfg::Instance().NodeId()){
                    // 获取 undo 段。
                    UndoSegment *segment = GetUndoSegment(segId);
    
                    segment->getUndoRecord(tuple->m_prev, reinterpret_cast<NVMDB::UndoRecord*>(undoRecordCache));
                    
                    if (((NVMDB::UndoRecord*)undoRecordCache)->m_undoType == HeapUpdateUndo) {
                        // 应用增量更新 undo
                        UndoUpdate(reinterpret_cast<NVMDB::UndoRecord*>(undoRecordCache), tuple, ((char *)tuple) + NVMTupleHeadSize);
                    } else {
                        DCHECK(tupleSize == ((NVMDB::UndoRecord *)undoRecordCache)->m_payload);
                        // 将先前版本完整复制到 tuple 缓冲区
                        auto ret = memcpy_s(tuple, tupleSize, reinterpret_cast<NVMDB::UndoRecord*>(undoRecordCache)->data, reinterpret_cast<NVMDB::UndoRecord*>(undoRecordCache)->m_payload);
                        SecureRetCheck(ret);
                    }
                }else{
                    // 对于远程 undo，返回当前（可能不可见）tuple 而无需遍历。
                    //DCHECK(!NVMDB::TxInfoIsCSN(tuple->m_txInfo));
                    delete[] undoRecordCache; // 释放内存
                    return true;
                }
            }
        }
    }while(isRead && !VISIBLE);  // 对于读取，循环直到找到可见版本
    
    // 对于写入，如果无可见版本，返回 false（例如，冲突或未找到）
    DCHECK(!isRead && !VISIBLE);
    delete[] undoRecordCache; // 释放内存
    return false;
}

static bool EvictedmyCallback(const char *nvmData, size_t size, TableId tableId,
                              uint32 ssd_Id)  // 驱逐接口的回调函数，驱逐动作
{
    uint64_t SSD_offset = (uint64_t)ssd_Id * 2 * 1024 * 1024;  // 根据ssdId获取在ssd文件中的偏移
    std::string filePath = generateFilePath(tableId);
    if (!writeFile(filePath, nvmData, size, SSD_offset)) {
        return false;
    }
    return true;
}

static bool ReclaimmyCallback(char *nvmData, size_t size, TableId tableId,
                              uint32_t ssd_Id)  // 回调接口的回调函数，回调动作
{
    uint64_t SSD_offset = (uint64_t)ssd_Id * 2 * 1024 * 1024;  // 根据ssdId获取在ssd文件中的偏移
    std::string filePath = generateFilePath(tableId);
    if (!readFile(filePath, nvmData, size, SSD_offset)) {
        return false;
    }
    return true;
}

void PhysicalTupleAccess(RowIDMgr *mgr, TableId tableId, RowId rowId, uint32 extentId, uint32 segHead, uint32 tupleLen,
                         AccessType accessType)  // 用于统计extent访问频率
{
     auto spaceId = extentId % g_dir_config->size();
        uint64_t GlobextentId = g_lrucaches[spaceId]->combine_uint32(tableId, extentId);
        if (g_lrucaches[spaceId]->exists(GlobextentId)) {
            g_lrucaches[spaceId]->move_to_head(GlobextentId);
        } else {
            while (g_lrucaches[spaceId]->size() == g_lrucaches[spaceId]->max_size()) {
                uint64_t _GlobextentId = g_lrucaches[spaceId]->get_last().first;
                uint32_t _tableId = g_lrucaches[spaceId]->Get_tableId(_GlobextentId);
                uint32_t _extentId = g_lrucaches[spaceId]->Get_extentId(_GlobextentId);
                uint32_t _tupleLen =g_lrucaches[spaceId]->get_last().second;
                if (!EX_Lock(_tableId, _extentId, Lock::EXType::EVICTED)) {
                    g_lrucaches[spaceId]->move_to_head(_GlobextentId);
                    continue;
                }
                uint32_t m_seghead = g_heapSpace->SearchTable(_tableId);  // 获取被驱逐的extent所在的表入口地址
                RowIdMap *_MAP = GetRowIdMap(m_seghead, _tupleLen);  // 获取被驱逐的extent对应的表的rowIdMap
                RowIDMgr *_MGR = _MAP->GetRowIdMgr();                // 获取被驱逐的extent对应的表的rowIdMgr
                _MGR->_evict(_extentId, _tableId);
                EX_unLock(_tableId, _extentId);
                g_lrucaches[spaceId]->remove_last();
                break;
            }
            g_lrucaches[spaceId]->put(GlobextentId, tupleLen);
    } 
     return;
}

bool RowIDMgr::_Reclaim(RowIDMgr *mgr, uint32_t extentId, TableId tableId)
{
   return mgr->_reclaim(extentId, tableId);
}

bool RowIDMgr::_reclaim(uint32_t extentId, TableId tableId)
{
    return reclaim(ReclaimmyCallback, extentId, tableId);
}

bool RowIDMgr::_evict(uint32_t extentId, TableId tableId)
{
    return evict(EvictedmyCallback, extentId, tableId);
}
// 释放extent的空间 (但是不删除extent id), 供课题二将extent从NVM换出到SSD.
bool RowIDMgr::evict(std::function<bool(const char *nvmData, size_t size, TableId tableId, uint32 ssd_Id)> func,
                     uint32 extentId, TableId tableId, bool for_scale)  // 驱逐时调用
{
    std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
    uint32 *extentIds = GetLeafPageExtentIds();
    uint32 pageId = extentIds[extentId];
    if (pageId != NVMInvalidPageId) {
        // 如果该extent已经被驱逐了，不应该再被驱逐
        if (NVMPageIdIsEvicted(pageId)) {
            return false;
        }
        char *page = m_tableSpace->getNvmAddrByPageId(pageId);
        if (!func(GetExtentAddr(page), GetExtentSize(HEAP_EXTENT_SIZE), tableId, extentId)) {
            return false;
        }
        // 将extentIds链表对应ententId位标记为已换出再释放空间
        if (!for_scale) {
            NVMEvictedPageIdSetSSDId(&extentIds[extentId], extentId);
        } else {
            extentIds[extentId] = NVMInvalidPageId;
        }
        m_tableSpace->freeExtent(&pageId);
        // 标记extent内所有RowIdMapEntry无效

        RowIdMap *rowIdMap = GetRowIdMap(m_segHead, m_tupleLen - NVMTupleHeadSize,tableId);
        rowIdMap->SetInvalid(BeginRowIdOfExtent(extentId), BeginRowIdOfExtent(extentId + 1), for_scale);
        return true;
    }
    if(pageId == NVMInvalidPageId && for_scale){
        return true;
    }
}

bool RowIDMgr::reclaim(std::function<bool(char *nvmData, size_t size, TableId tableId, uint32_t ssd_offset)> func,
                       uint32 extentId, TableId tableId, bool for_scale)
{
    // std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
    uint32 *extentIds = GetLeafPageExtentIds();
    uint32 oldPageId = extentIds[extentId];
    // scale时oldPageId为NVMInvalidPageId
    // 检查extent是否是被驱逐状态，未被驱逐则不应写入
    if (!NVMPageIdIsEvicted(oldPageId) && !for_scale) {
        return false;
    }
    // 扩缩容时需要分配新extentid，可能大于MaxPageID，此处需要Update
    if (for_scale) {
        UpdateMaxPageId(extentId);
    }

    // 分配一块extent以供func写入
    uint32 pageId = m_tableSpace->allocNewExtent(HEAP_EXTENT_SIZE, m_segHead, extentId);
    DCHECK(NVMPageIdIsValid(pageId));
    // 调用func写入，写入失败则释放extent
    char *page = m_tableSpace->getNvmAddrByPageId(pageId);
    if (!func(GetExtentAddr(page), GetExtentSize(HEAP_EXTENT_SIZE), tableId, NVMEvictedPageIdGetSSDId(oldPageId))) {
        m_tableSpace->freeExtent(&pageId);
        return false;
    }
    // 将extentIds链表对应extentId设置为分配的extent id.
    extentIds[extentId] = pageId;
    return true;
}

// todo: 课题2实现
void AddExtentToLruCache(RowIDMgr *mgr, TableId tableId, uint32 extentId, uint32 segHead,
                         uint32 tupleLen)  // 用于重启后重构LRU
{
    auto spaceId = extentId % g_dir_config->size();
        uint64_t GlobextentId = g_lrucaches[spaceId]->combine_uint32(tableId, extentId);
        if (g_lrucaches[spaceId]->exists(GlobextentId)) {
            g_lrucaches[spaceId]->move_to_head(GlobextentId);
        } else {
            while (g_lrucaches[spaceId]->size() == g_lrucaches[spaceId]->max_size()) {
                uint64_t _GlobextentId = g_lrucaches[spaceId]->get_last().first;
                uint32_t _tableId = g_lrucaches[spaceId]->Get_tableId(_GlobextentId);
                uint32_t _extentId = g_lrucaches[spaceId]->Get_extentId(_GlobextentId);
                uint32_t _tupleLen =g_lrucaches[spaceId]->get_last().second;
                if (!EX_Lock(_tableId, _extentId, Lock::EXType::EVICTED)) {
                    g_lrucaches[spaceId]->move_to_head(_GlobextentId);
                    continue;
                }
                uint32_t m_seghead = g_heapSpace->SearchTable(_tableId);  // 获取被驱逐的extent所在的表入口地址
                RowIdMap *_MAP = GetRowIdMap(m_seghead, _tupleLen);  // 获取被驱逐的extent对应的表的rowIdMap
                RowIDMgr *_MGR = _MAP->GetRowIdMgr();                // 获取被驱逐的extent对应的表的rowIdMgr
                _MGR->_evict(_extentId, _tableId);
                EX_unLock(_tableId, _extentId);
                g_lrucaches[spaceId]->remove_last();
                break;
            }
            g_lrucaches[spaceId]->put(GlobextentId, tupleLen);
    } 
     return;
}

void BootStrapLruCache(TableSpace *tableSpace)  // 重启后重构LRU链表
{
    std::vector<TableSegMetaData> tableMetas = tableSpace->getTableSegMetaDatas();
    for (TableSegMetaData meta : tableMetas) {
        TableId tableId = meta.m_oid;
        uint32 segHead = meta.m_seg;
        TableSegmentHeader *header = NVMGetTableSegmentHeader(tableSpace, segHead);
        uint32 tupleLen = header->m_rowLength;
        uint32 maxPageNum = header->m_maxPageNum;
        uint32 *extentIds = header->m_leafPageExtentIds;
        RowIdMap *rowIdMap = GetRowIdMap(segHead, tupleLen);
        RowIDMgr *mgr = rowIdMap->GetRowIdMgr();
        for (uint32 extentId = 0; extentId <= maxPageNum; ++extentId) {
            if (NVMPageIdIsValid(extentIds[extentId]) && !NVMPageIdIsEvicted(extentIds[extentId])) {
                AddExtentToLruCache(mgr, tableId, extentId, segHead, tupleLen);
            }
        }
    }
}
}  // namespace NVMDB