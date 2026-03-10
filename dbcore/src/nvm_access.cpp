#include "nvm_access.h"
#include "glog/logging.h"
#include "heap/nvm_heap_undo.h"
#include "heap/nvm_heap_cache.h"
#include "pindata/pin_node.h"
namespace NVMDB {

// 标记当前加X锁操作是否是从远程节点获取的数据，应该在调用XLock且加锁成功后访问，否则数据值无意义
thread_local bool isFromRemote;

static inline bool CheckTxStatus(const Transaction *tx) {
    return tx->GetTxStatus() == TxStatus::WAIT_ABORT;
}

RowId HeapUpperRowId(const Table *table) {
    DCHECK(table->Ready());
    RowIdMap *rowIdMap = table->m_rowIdMap;
    return rowIdMap->getUpperRowId();
}

RowId HeapInsert(Transaction *tx, Table *table, RAMTuple *tuple) {
    DCHECK(table->GetRowLen() == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        LOG(ERROR) << "Insert cannot fail by default!";
        return InvalidRowId;
    }

    tx->PrepareUndo();
    DCHECK(table->Ready());
    RowIdMap *rowIdMap = table->m_rowIdMap;
    //rowIdMap->tupleNum++;
    //分配一个RowId，这时候只是内存中的元数据修改了， NVM上的 NVMTUPLE_USED 标志位还没设上 
    RowId rowId = rowIdMap->getNextEmptyRow();
    //PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);

    PrepareInsertUndo(tx, table->SegmentHead(), rowId, tuple->getRowLen());

    // rowEntry->Lock();
    //INSERT操作XLock不会失败 故不做判断
    // rowEntry->XLock(table, rowId, 0);
    rowEntry->SetNvmaddr(rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(rowId, false));
    // Write tuple to NVM; note marking head as used
    tuple->InitHead(tx->GetTxSlotLocation(), InvalidUndoRecPtr, true, false);
    // 如能写回DRAM cache, 写回 cache, 否则直接写入nvm
    const auto nvmFunc = [&](char* addr) {
        tuple->Serialize(addr, RealTupleSize(tuple->getRowLen()));
    };
    rowEntry->writeThroughCache(nvmFunc, RealTupleSize(tuple->getRowLen()));
    // 写操作不需要加入到LRU
    // TLTupleCache::Touch(table->SegmentHead(), rowId, rowEntry);
    // rowEntry->XUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    //rowEntry->setFreeFlag(true);
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry);
    return rowId;
}

/*
RowId HeapInsert(Transaction *tx, Table *table, RAMTuple *tuple) {
    DCHECK(table->GetRowLen() == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        LOG(ERROR) << "Insert cannot fail by default!";
        return InvalidRowId;
    }

    tx->PrepareUndo();
    DCHECK(table->Ready());
    RowIdMap *rowIdMap = table->m_rowIdMap;
    //rowIdMap->tupleNum++;
    // 分配一个RowId，这时候只是内存中的元数据修改了， NVM上的 NVMTUPLE_USED 标志位还没设上 
    RowId rowId = rowIdMap->getNextEmptyRow();
    //PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);

    PrepareInsertUndo(tx, table->SegmentHead(), rowId, tuple->getRowLen());

    // rowEntry->Lock();
    //INSERT操作XLock不会失败 故不做判断
    rowEntry->RXLock(table, rowId, 0);
    // Write tuple to NVM; note marking head as used
    tuple->InitHead(tx->GetTxSlotLocation(), InvalidUndoRecPtr, true, false);
    // 如能写回DRAM cache, 写回 cache, 否则直接写入nvm
    const auto nvmFunc = [&](char* addr) {
        tuple->Serialize(addr, RealTupleSize(tuple->getRowLen()));
    };
    rowEntry->writeThroughCache(nvmFunc, RealTupleSize(tuple->getRowLen()));
    // 写操作不需要加入到LRU
    // TLTupleCache::Touch(table->SegmentHead(), rowId, rowEntry);
    rowEntry->RXUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    //rowEntry->setFreeFlag(true);
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry);
    return rowId;
}
*/

static void PrintUndoRecord(UndoRecord *ur) {
		static std::map<uint16, std::string> mp = {{0, "InvalidUndoRecordType"},
									 {1, "HeapInsertUndo"},
									 {2, "HeapUpdateUndo"},
									 {3, "HeapDeleteUndo"}};
        DLOG(INFO) << "\033[32mGetUndoRecord: {\n\t" << "m_undoType: " << mp[ur->m_undoType] << "\n\t"
                   << "m_rowLen: " << ur->m_rowLen << "\n\t" << "m_deltaLen: " << ur->m_deltaLen << "\n\t"
                   << "m_segHead: " << ur->m_segHead << "\n\t" << "m_rowId: " << ur->m_rowId << "\n\t"
                   << "m_payload: " << ur->m_payload << "\n\t";
#ifndef NDEBUG
        DLOG(INFO) << "nodeId: " << (ur->undo_ptr >> 60) << "\n}\033[0m";
#endif
}

static void PrintTMResult(TMResult tmr) {
		static std::map<TMResult, std::string> mp = {{TMResult::OK, "OK"},
									{TMResult::INVISIBLE, "INVISIBLE"},
									{TMResult::SELF_MODIFIED, "SELF_MODIFIED"},
									{TMResult::UPDATED, "UPDATED"},
									{TMResult::DELETED, "DELETED"},
									{TMResult::BEING_MODIFIED, "BEING_MODIFIED"},
									{TMResult::SELF_CREATED, "SELF_CREATED"},
									{TMResult::SELF_UPDATED, "SELF_UPDATED"},
									{TMResult::ABORTED, "ABORTED"}};
        DLOG(INFO) << "\033[32mHeapRead: TMResult = " << mp[tmr] << "\033[0m\n";
}

HamStatus HeapRead(Transaction *tx, const Table *table, RowId rowId, RAMTuple *tuple) {
    DLOG(INFO) << "\033[32m==>> HeapRead\033[0m" << "\n";
    DCHECK(table->m_rowLen == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }

    RowIdMap *rowIdMap = table->m_rowIdMap;
		DLOG(INFO) << "\033[32mHeapRead: before rowIdMap->GetEntry(rowId, true)\033[0m" << "\n";
    //PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);
		DLOG(INFO) << "\033[32mHeapRead: after  rowIdMap->GetEntry(rowId, true)\033[0m" << "\n";
    if (rowEntry == nullptr) {
        DCHECK(false);
        return HamStatus::READ_ROW_NOT_USED;
    }

    // 只读访问 dramCache
    // rowEntry->Lock();
    // rowEntry->SLock(table, rowId, 0);
    if (!rowEntry->SLock(table, rowId, 0, tx)) {
        return HamStatus::READ_ROW_NOT_USED;
    }
    // 读记录, 加入到LRU
    //rowEntry->Lock();
    //TLTupleCache::Touch(table->SegmentHead(), rowId, rowEntry);
    //rowEntry->Unlock();
    const auto* dramCache = rowEntry->loadDRAMCache<char>(RealTupleSize(tuple->getRowLen()));
    DCHECK(dramCache != nullptr);
    tuple->Deserialize(dramCache);
    DLOG(INFO) << "\033[32mHeapRead: before rowEntry->SUnLock()\033[0m" << "\n";
    rowEntry->SUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    DLOG(INFO) << "\033[32mHeapRead: after  rowEntry->SUnLock()\033[0m" << "\n";

    if (!tuple->IsUsed()) {
        //DCHECK(false);
        return HamStatus::READ_ROW_NOT_USED;
    }

    while (true) {
        TMResult result = tx->VersionIsVisible(tuple->getNVMTuple());
				PrintTMResult(result);  // 测试专用
        if (result == TMResult::OK || result == TMResult::SELF_UPDATED) {
            if (tuple->IsDeleted()) {
                return HamStatus::ROW_DELETED;
            }
            return HamStatus::OK;
        }
        if (result == TMResult::INVISIBLE || result == TMResult::ABORTED || result == TMResult::BEING_MODIFIED) {
            DLOG(INFO) << "\033[32mHeapRead: tuple->HasPreVersion() = " << tuple->HasPreVersion() << "\033[0m\n";
            if (!tuple->HasPreVersion()) {
                //DCHECK(false);
                return HamStatus::NO_VISIBLE_VERSION;
            }
            tuple->FetchPreVersion(tx->undoRecordCache);
			// PrintUndoRecord(reinterpret_cast<UndoRecord*>(tx->undoRecordCache));  // 测试专用
            continue;
        }

        // if (result == TMResult::BEING_MODIFIED) {
        //     continue;
        // }
        CHECK(false) << "should not enter here!";
    }
}

HamStatus HeapRead2(const Transaction *tx, const Table *table, RowId rowId, RAMTuple *tuple) {
    DLOG(INFO) << "\033[32m==>> HeapRead\033[0m" << "\n";
    DCHECK(table->m_rowLen == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }

    RowIdMap *rowIdMap = table->m_rowIdMap;
		DLOG(INFO) << "\033[32mHeapRead: before rowIdMap->GetEntry(rowId, true)\033[0m" << "\n";
    //PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);
		DLOG(INFO) << "\033[32mHeapRead: after  rowIdMap->GetEntry(rowId, true)\033[0m" << "\n";
    if (rowEntry == nullptr) {
        DCHECK(false);
        return HamStatus::READ_ROW_NOT_USED;
    }

    // 只读访问 dramCache
    // rowEntry->Lock();
    rowEntry->SLock(table, rowId, 0);
    // if (!rowEntry->SLock(table, rowId, 0)) {
    //     return HamStatus::READ_ROW_NOT_USED;
    // }
    // 读记录, 加入到LRU
    //rowEntry->Lock();
    //TLTupleCache::Touch(table->SegmentHead(), rowId, rowEntry);
    //rowEntry->Unlock();
    const auto* dramCache = rowEntry->loadDRAMCache<char>(RealTupleSize(tuple->getRowLen()));
    tuple->Deserialize(dramCache);
    DLOG(INFO) << "\033[32mHeapRead: before rowEntry->SUnLock()\033[0m" << "\n";
    rowEntry->SUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    DLOG(INFO) << "\033[32mHeapRead: after  rowEntry->SUnLock()\033[0m" << "\n";

    if (!tuple->IsUsed()) {
        //DCHECK(false);
        return HamStatus::READ_ROW_NOT_USED;
    }

    while (true) {
        TMResult result = tx->VersionIsVisible(tuple->getNVMTuple());
				PrintTMResult(result);  // 测试专用
        if (result == TMResult::OK || result == TMResult::SELF_UPDATED) {
            if (tuple->IsDeleted()) {
                return HamStatus::ROW_DELETED;
            }
            // 数据亲和，后续沟通后启用
            // NVMDB::PinNode::getInstance().addRecord(std::to_string(rowId));
            return HamStatus::OK;
        }
        if (result == TMResult::INVISIBLE || result == TMResult::ABORTED) {
            DLOG(INFO) << "\033[32mHeapRead: tuple->HasPreVersion() = " << tuple->HasPreVersion() << "\033[0m\n";
            if (!tuple->HasPreVersion()) {
                return HamStatus::NO_VISIBLE_VERSION;
            }
            tuple->FetchPreVersion(tx->undoRecordCache);
			// PrintUndoRecord(reinterpret_cast<UndoRecord*>(tx->undoRecordCache));  // 测试专用
            continue;
        }

        if (result == TMResult::BEING_MODIFIED) {
            continue;
        }
        CHECK(false) << "should not enter here!";
    }
}

HamStatus HeapUpdate(Transaction *tx, Table *table, RowId rowId, RAMTuple *tuple) {
    DCHECK(table->GetRowLen() == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }

    tx->PrepareUndo();
    RowIdMap *rowIdMap = table->m_rowIdMap;
    //PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);
    isFromRemote = false;
    if (!rowEntry->XLock(table, rowId, 0, tx)) {
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();// 当前去除了XLock内部失败死循环重试的逻辑
        LOG(INFO) <<  "HeapUpdate: XLock failed!";
        return HamStatus::WAIT_ABORT;
    }
    // 更新时读记录, 加入到LRU
    const auto* dramCache = rowEntry->loadDRAMCache<NVMTuple>(RealTupleSize(tuple->getRowLen()));
    // 此时已经完成了数据迁移，应早于可见性检查构造MOVE的undo日志，
    // 避免因为可见性检查失败导致abort后，仍需要rollback映射表做逻辑上的数据迁移

    //提前讲迁移过来的tuple前序undo txinfo 写入head 是错误的
    UndoRecPtr undo_ptr_for_move;
    if (isFromRemote) {
        //undo_ptr_for_move = PrepareMoveUndo(tx, table->SegmentHead(), rowId, *dramCache);
        // tuple->InitHead(tx->GetTxSlotLocation(), undo_ptr, dramCache->m_isUsed, dramCache->m_isDeleted);
    }

    TMResult result = tx->SatisfiedUpdate(*dramCache); // 检查上一个版本的可见性，而不是现在数据的可见性
    if (result == TMResult::INVISIBLE || result == TMResult::BEING_MODIFIED) {
        DCHECK(!isFromRemote);
        rowEntry->XUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();
        return HamStatus::UPDATE_CONFLICT;
    }

    DCHECK(result == TMResult::OK);
    if (dramCache->m_isDeleted) {
        rowEntry->XUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        // 一个”可见“的删除操作，说明尝试更新一个被删除的 tuple，需要报 error 
        tx->WaitAbort();
        return HamStatus::ROW_DELETED;
    }

    UndoColumnDesc *updatedCols = nullptr;
    uint32 updateCnt = 0;
    uint64 updateLen = 0;
    tuple->GetUpdatedCols(updatedCols, updateCnt, updateLen);
    if (!isFromRemote) {
        UndoRecPtr undo_ptr = PrepareUpdateUndo(tx, table->SegmentHead(), rowId, *dramCache,
                                                UndoUpdatePara{updatedCols, updateCnt, updateLen});
        tuple->InitHead(tx->GetTxSlotLocation(), undo_ptr, dramCache->m_isUsed, dramCache->m_isDeleted);
    }else{
        undo_ptr_for_move = PrepareMoveUndo(tx, table->SegmentHead(), rowId, *dramCache);
        tuple->InitHead(tx->GetTxSlotLocation(), undo_ptr_for_move, dramCache->m_isUsed, dramCache->m_isDeleted);
    }
    // inplace update
    auto* dramCacheAddr = rowEntry->loadDRAMCache<char>(RealTupleSize(tuple->getRowLen()));
    tuple->Serialize(dramCacheAddr, RealTupleSize(table->GetRowLen()));
    rowEntry->flushToNVM();
    rowEntry->XUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry);
    return HamStatus::OK;
}

// 统一入口
HamStatus HeapUpdate2(Transaction *tx, Table *table, RowId rowId, RAMTuple *tuple) {
    DCHECK(table->GetRowLen() == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }
    tx->PrepareUndo();
    RowIdMap *rowIdMap = table->m_rowIdMap;
    //PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);
    isFromRemote = false;
    if (!rowEntry->RXLock(table, rowId, 0, tx)) {
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();// 当前去除了XLock内部失败死循环重试的逻辑
        LOG(INFO) <<  "HeapUpdate: RXLock failed!";
        return HamStatus::WAIT_ABORT;
    }
    // 更新时读记录, 加入到LRU，并加载到DramCache
    const auto* dramCache = rowEntry->loadDRAMCache<NVMTuple>(RealTupleSize(tuple->getRowLen()));
    // 此时已经完成了数据迁移，应早于可见性检查构造MOVE的undo日志，
    // 避免因为可见性检查失败导致abort后，仍需要rollback映射表做逻辑上的数据迁移

    // 提前将迁移过来的tuple前序undo txinfo 写入head 是错误的 （将前序版本值做个记录）
    UndoRecPtr undo_ptr_for_move;
    // if (isFromRemote) {
    //     undo_ptr_for_move = PrepareMoveRUndo(tx, table->SegmentHead(), rowId, *dramCache);
    // }

    TMResult result = tx->SatisfiedUpdate(*dramCache); // 检查上一个版本的可见性，而不是现在数据的可见性
    if (result == TMResult::INVISIBLE || result == TMResult::BEING_MODIFIED) {
        rowEntry->RXUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();
        return HamStatus::UPDATE_CONFLICT;
    }

    DCHECK(result == TMResult::OK);
    if (dramCache->m_isDeleted) {
        rowEntry->RXUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        // 一个”可见“的删除操作，说明尝试更新一个被删除的 tuple，需要报 error 
        tx->WaitAbort();
        return HamStatus::ROW_DELETED;
    }

    UndoColumnDesc *updatedCols = nullptr;
    uint32 updateCnt = 0;
    uint64 updateLen = 0;
    tuple->GetUpdatedCols(updatedCols, updateCnt, updateLen);
    if (!isFromRemote) {
        // 本地增量 远端全量
        UndoRecPtr undo_ptr = PrepareUpdateUndo(tx, table->SegmentHead(), rowId, *dramCache,
                                                UndoUpdatePara{updatedCols, updateCnt, updateLen});
        tuple->InitHead(tx->GetTxSlotLocation(), undo_ptr, dramCache->m_isUsed, dramCache->m_isDeleted);
    }else{
        undo_ptr_for_move = PrepareMoveRUndo(tx, table->SegmentHead(), rowId, *dramCache);
        tuple->InitHead(tx->GetTxSlotLocation(), undo_ptr_for_move, dramCache->m_isUsed, dramCache->m_isDeleted);
    }
    // inplace update
    auto* dramCacheAddr = rowEntry->loadDRAMCache<char>(RealTupleSize(tuple->getRowLen()));
    tuple->Serialize(dramCacheAddr, RealTupleSize(table->GetRowLen()));
    rowEntry->flushToRomteNVM(dramCacheAddr, RealTupleSize(table->GetRowLen()));
    // 解锁
    rowEntry->RXUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry); // 这个作用还没利用上
    return HamStatus::OK;
}

HamStatus HeapDelete(Transaction *tx, Table *table, RowId rowId) {
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }

    tx->PrepareUndo();
    RowIdMap *rowIdMap = table->m_rowIdMap;
    // PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);
    isFromRemote = false;
    if (!rowEntry->XLock(table, rowId, 0, tx)) {
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();  // 当前去除了XLock内部失败死循环重试的逻辑
        return HamStatus::UPDATE_CONFLICT;
    }
    // 删除时读记录, 加入到LRU
    //rowEntry->Lock();
    //TLTupleCache::Touch(table->SegmentHead(), rowId, rowEntry);
    //rowEntry->Unlock();
    auto* dramCache = rowEntry->loadDRAMCache<NVMTuple>(RealTupleSize(table->GetRowLen()));
    
    UndoRecPtr undo_ptr_for_move;
    if (isFromRemote) {
        //undo_ptr_for_move = PrepareMoveUndo(tx, table->SegmentHead(), rowId, *dramCache);
    }
    
    TMResult result = tx->SatisfiedUpdate(*dramCache);
    if (result == TMResult::INVISIBLE || result == TMResult::BEING_MODIFIED) {
        rowEntry->XUnLock();
        tx->WaitAbort();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        return HamStatus::WAIT_ABORT;
    }

    DCHECK(result == TMResult::OK);
    if (dramCache->m_isDeleted) {
        rowEntry->XUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();
        return HamStatus::ROW_DELETED;
    }

    if (!isFromRemote) {
        // 记录delete的undo日志
        UndoRecPtr undo_ptr = PrepareDeleteUndo(tx, table->SegmentHead(), rowId, *dramCache);
        // 更新dramCache的header
        dramCache->m_isDeleted = true;
        dramCache->m_txInfo = tx->GetTxSlotLocation();
        dramCache->m_prev = undo_ptr;
    }else{
        undo_ptr_for_move = PrepareMoveUndo(tx, table->SegmentHead(), rowId, *dramCache);
        dramCache->m_isDeleted = true;
        dramCache->m_txInfo = tx->GetTxSlotLocation();
        dramCache->m_prev = undo_ptr_for_move;
    }
    // 只用落盘header就可以, 因为data是空的
    rowEntry->flushHeaderToNVM();
    rowEntry->XUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry);
    return HamStatus::OK;
}

HamStatus HeapDelete2(Transaction *tx, Table *table, RowId rowId) {
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }

    tx->PrepareUndo();
    RowIdMap *rowIdMap = table->m_rowIdMap;
    // PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);
    isFromRemote = false;
    if (!rowEntry->RXLock(table, rowId, 0, tx)) {
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();  // 当前去除了XLock内部失败死循环重试的逻辑
        return HamStatus::WAIT_ABORT;
    }
    // 删除时读记录, 加入到LRU
    //rowEntry->Lock();
    //TLTupleCache::Touch(table->SegmentHead(), rowId, rowEntry);
    //rowEntry->Unlock();
    auto* dramCache = rowEntry->loadDRAMCache<NVMTuple>(RealTupleSize(table->GetRowLen()));
    
    UndoRecPtr undo_ptr_for_move;
    // if (isFromRemote) {
    //     undo_ptr_for_move = PrepareMoveRUndo(tx, table->SegmentHead(), rowId, *dramCache);
    // }
    
    TMResult result = tx->SatisfiedUpdate(*dramCache);
    if (result == TMResult::INVISIBLE || result == TMResult::BEING_MODIFIED) {
        rowEntry->RXUnLock();
        tx->WaitAbort();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        return HamStatus::UPDATE_CONFLICT;
    }

    DCHECK(result == TMResult::OK);
    if (dramCache->m_isDeleted) {
        rowEntry->RXUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();
        return HamStatus::ROW_DELETED;
    }

    if (!isFromRemote) {
        // 记录delete的undo日志
        UndoRecPtr undo_ptr = PrepareDeleteUndo(tx, table->SegmentHead(), rowId, *dramCache);
        // 更新dramCache的header
        dramCache->m_isDeleted = true;
        dramCache->m_txInfo = tx->GetTxSlotLocation();
        dramCache->m_prev = undo_ptr;
    }else{
        undo_ptr_for_move = PrepareMoveRUndo(tx, table->SegmentHead(), rowId, *dramCache);
        dramCache->m_isDeleted = true;
        dramCache->m_txInfo = tx->GetTxSlotLocation();
        dramCache->m_prev = undo_ptr_for_move;
    }
    // 只用落盘header就可以, 因为data是空的
    rowEntry->flushToRomteNVM((char *)dramCache, NVMTupleHeadSize);
    rowEntry->RXUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry);
    return HamStatus::OK;
}

// 数据亲和数据迁移时加X锁
HamStatus HeapTxPin(Transaction *tx, Table *table, RowId rowId, RAMTuple *tuple) {
    DCHECK(table->GetRowLen() == tuple->getRowLen());
    if (CheckTxStatus(tx)) {
        return HamStatus::WAIT_ABORT;
    }

    tx->PrepareUndo();
    RowIdMap *rowIdMap = table->m_rowIdMap;
    // PRowIdAndVersion rowIdAndVersion = g_mappingTableManager->searchItem(table->Id(), rowId);
    RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowId, false);

    // rowEntry->XLock(table->Id(), rowId, 0, tx);
    if (!rowEntry->XLock(table->Id(), rowId, 0, tx)) {
        tx->WaitAbort();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();  // 当前去除了XLock内部失败死循环重试的逻辑
        return HamStatus::WAIT_ABORT;
    }
    const auto* dramCache = rowEntry->loadDRAMCache<NVMTuple>(RealTupleSize(tuple->getRowLen()));
    TMResult result = tx->SatisfiedUpdate(*dramCache);
    if (result == TMResult::INVISIBLE || result == TMResult::BEING_MODIFIED) {
        rowEntry->XUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();
        return HamStatus::UPDATE_CONFLICT;
    }

    DCHECK(result == TMResult::OK);
    if (dramCache->m_isDeleted) {
        rowEntry->XUnLock();
        rowEntry->TryLock();
        rowEntry->decreaseReference();
        rowEntry->Unlock();
        tx->WaitAbort();
        return HamStatus::ROW_DELETED;
    }
    rowEntry->XUnLock();
    rowEntry->TryLock();
    rowEntry->decreaseReference();
    rowEntry->Unlock();
    tx->PushWriteSet(rowEntry);
    return HamStatus::OK;
}
}  // namespace NVMDB
