#include "undo/nvm_undo_rollback.h"
#include "heap/nvm_heap_undo.h"
#include "index/nvm_index_undo.h"
#include "undo/nvm_undo_record.h"
#include <string>

namespace NVMDB {

using NVMUndoFunc = void (*)(const UndoRecord*);

struct NVMUndoProcedure {
   UndoRecordType type;
   std::string name;
   NVMUndoFunc undoFunc;
};

static NVMUndoProcedure g_nvmUndoFuncs[] = {
   {InvalidUndoRecordType, "", nullptr},
   {HeapInsertUndo, "HeapInsertUndo", UndoInsert},
   {HeapUpdateUndo, "HeapUpdateUndo", UndoUpdate},
   {HeapDeleteUndo, "HeapDeleteUndo", UndoDelete},
   {IndexInsertUndo, "IndexInsertUndo", UndoIndexInsert},
   {IndexDeleteUndo, "IndexDeleteUndo", UndoIndexDelete},
   {MapUpdateUndo, "MapUndo", UndoMapUpdate},
   {MoveUndo, "IndexDeleteUndo", UndoMove},
   {RMoveUndo, "IndexDeleteUndo", RUndoMove},
};

bool ShouldSkipUndoRecord(UndoRecordType lastType, UndoRecordType currentType) {
    return lastType == MoveUndo && currentType == MapUpdateUndo && UndoRecordTypeIsValid(currentType);
}

void UndoRecordRollBack(UndoSegment* segment, TxSlot* txSlot, UndoRecord* undoRecordCache) {
    // RollBack is called during bootstrap
    // the undo log has not been written yet,
    // so no data need to be rollback
    if (UndoRecPtrIsInValid(txSlot->start)) {
        DCHECK(UndoRecPtrIsInValid(txSlot->end));
        return;
    }
    // int count = -1;
    // rollback the data
    UndoRecPtr undoRecPtr = txSlot->end;
    UndoRecordType lastType = MaxUndoRecordType;
    while (!UndoRecPtrIsInValid(undoRecPtr)) {    // iterator from bottom to top
        DCHECK(undoRecPtr >= txSlot->start && undoRecPtr <= txSlot->end);   // prevent overflow
        // 在nvm中读取对应 record, 并保存在cache中
        segment->getUndoRecord(undoRecPtr, undoRecordCache);
        UndoRecordType currentType = (UndoRecordType)undoRecordCache->m_undoType;
        // 回滚对应undo记录
        if(ShouldSkipUndoRecord(lastType, currentType)) {
            undoRecPtr = undoRecordCache->m_pre;
            // segment->getUndoRecord(undoRecPtr, undoRecordCache);
            // do't need to rollback the MapUpdateUndo
            // may be multiple MapUpdateUndo, so don't change the lastType
            lastType = MoveUndo;
            continue;
        }else{
            if (UndoRecordTypeIsValid((UndoRecordType)undoRecordCache->m_undoType)) {
                NVMUndoProcedure *procedure = &g_nvmUndoFuncs[undoRecordCache->m_undoType];
                DCHECK(procedure->type == undoRecordCache->m_undoType);
                procedure->undoFunc(undoRecordCache);
            }
        }
        lastType = currentType;
        undoRecPtr = undoRecordCache->m_pre;
        
    }
    //这里只需要修改加入新增undoRecord类型后的执行情况，判断具体是什么类型（涉及pre->pre->pre/pre->pre）
}

}