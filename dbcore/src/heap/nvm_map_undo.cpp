#include "heap/nvm_map_undo.h"
#include "common/nvm_types.h"
#include "glog/logging.h"
#include "heap/nvm_tuple.h"
#include "heap/nvm_rowid_map.h"
#include "transaction/nvm_transaction.h"
#include "mapping_table_undo/map_undo_message.h"
#include "mapping_table/MappingTableManager.h"
#include "lock/lock_Agent.h"
namespace NVMDB {

UndoRecPtr PrepareMapUpdateUndo(Transaction *tx, const MapTuple &oldMapTuple ,const RowId localPhyRowID){
    auto *undo = reinterpret_cast<UndoRecord *>(tx->undoRecordCache);
    undo->m_undoType = MapUpdateUndo;
    /*
    struct MapTuple{uint64 version;int op;char m_data[0];}
    */

    undo->m_pre = 0;
    undo->m_payload =  sizeof(RowId) * 3 + sizeof(uint32_t);
    undo->op = oldMapTuple.op;
    assert(undo->op == 0 || undo->op==1);
    undo->PRowId = oldMapTuple.PRowId;
    undo->RowID = oldMapTuple.RowID;
    undo->TableId = oldMapTuple.tableid;
    undo->localPhyRowID = localPhyRowID;
    // encodeMapUndoRecord(*undo,oldMapTuple.op,oldMapTuple.PRowId,oldMapTuple.RowID,oldMapTuple.tableid);

    UndoRecPtr undoPtr = tx->insertUndoRecord(undo);
    return undoPtr;
}

// 操作映射表
void UndoMapUpdate(const UndoRecord *undo)
{
    bool success;
    RowId op;
    RowId PRowId;
    RowId RowID;
    uint32_t TableId;
    RowId localPhyRowID;
    // decodeMapUndoRecord(*undo, op, PRowId, RowID, TableId);
    op = undo->op;
    PRowId = undo->PRowId;
    RowID = undo->RowID;
    TableId = undo->TableId;
    localPhyRowID = undo->localPhyRowID;
    DLOG(INFO) << "\033[33m" << "Operation: " << op << "\033[0m"
                << "\033[33m" << "undo-Operation: " << undo->op << "\033[0m"
                               << "\033[34m" << ", PRowId: " << PRowId << "\033[0m"
                               << "\033[34m" << ", RowID: " << RowID << "\033[0m"
                               << "\033[33m" << ", TableId: " << TableId << "\033[0m";
    // 判断是否需要跨节点操作
    auto node = Lock::Node::getInstance();
    auto table = node->getTable(TableId);

    //本地清理临时映射表
    table->deleteTmpMasterMap(RowID);

    // 向Home节点修改映射表 并修改home上的临时映射表
    if (node->extentWhichNode(TableId, table->whichExtent(RowID)) == node->getNodeID()) {
        if (op == 0) {
            PRowIdAndVersion rowIdAndVersion = NVMDB::g_mappingTableManager->deleteItem(TableId, RowID);
        } else if (op == 1) {
            PRowIdAndVersion rowIdAndVersion =
                NVMDB::g_mappingTableManager->modifyItem(TableId, RowID, PRowId, false);
        } else {
            DLOG(INFO) << "\033[32m" << "FATAL MAP UNDO RECORD" << "\033[0m" << " - "
                               << "\033[33m" << "Operation: " << op << "\033[0m"
                               << "\033[34m" << ", PRowId: " << PRowId << "\033[0m"
                               << "\033[34m" << ", RowID: " << RowID << "\033[0m"
                               << "\033[33m" << ", TableId: " << TableId << "\033[0m";
            assert(false);
        }
        table->registerTmpMasterMap(RowID, PRowId);
        DCHECK(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowId)) == node->getNodeID());

    } else {
        assert(op == 0 || op == 1);
        success = UndoMapUpdateRemote(op, PRowId, RowID, TableId, node->extentWhichNode(TableId, table->whichExtent(RowID)));
        assert(success);
        success = UndoTmpMapUpdateRemote(op, PRowId, RowID, TableId, node->extentWhichNode(TableId, table->whichExtent(RowID)));
        assert(success);
    }

    // 向Master节点上增加临时映射表
    success =
        UndoTmpMapUpdateRemote(op, PRowId, RowID, TableId, node->extentWhichNode(TableId, table->whichExtent(PRowId)));
    assert(success);

    //将本节点RowidMapEntry中该行的锁信息更新为不可用状态
    auto lockRow = Lock::Agent::agentLockRow;
    auto row = Lock::Agent::lockRow;
    if (NVMDB::NodeStateManager::getInstance().getState() != NodeState::NORMAL) {
        LOG(INFO) << "current node state is :" << static_cast<int>(NVMDB::NodeStateManager::getInstance().getState());
        LOG(INFO) << "lockRow address: " << lockRow << " row address: " << row;
        LOG(INFO) << "lockRow mtx address: " << &lockRow->mtx << " lockRow state address: " << &lockRow->attr;
    } else {
        LOG(INFO) << "current node state is :" << static_cast<int>(NVMDB::NodeStateManager::getInstance().getState());
        LOG(INFO) << "正在执行映射表回滚" << "PROWID" << PRowId << "ROWID" << RowID << "TableID" << TableId
              << "loaclPhyRowID" << localPhyRowID;
        LightLock rowLock(lockRow->mtx);
        lockRow->setState(Lock::Lock_State::Node_NO);
        /*if(table->checkTmpLogical2PhyRowID(RowID) != -1){
            table->deleteTmpLogical2PhyRowID(RowID);
        }*/
        row->isX = false;
        row->lockItems.reset();
        row->locksWaitForRelease.reset();
        DLOG(INFO) << "\033[32mUndo Map Update set current node lockinfo \033[0m" << "\n"
                   << "before update " << lockRow->getState() << "after update" << lockRow->getState() << "\n";
    }
}


// 

}  // namespace NVMDB