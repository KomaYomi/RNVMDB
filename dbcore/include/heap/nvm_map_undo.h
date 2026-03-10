#ifndef NVMDB_MAP_UNDO_H
#define NVMDB_MAP_UNDO_H

#include "undo/nvm_undo_record.h"
#include "transaction/nvm_transaction.h"

namespace NVMDB {

// enum class MapOp : uint8_t {
//     Insert = 0,
//     Update = 1,

//     InvalidMapOp = 255
// };

static constexpr RowId InvalidMapOp =255;

struct MapTuple {
    uint64 version;  // 版本
    RowId op;
    RowId PRowId;
    RowId RowID;
    uint32_t tableid;

    MapTuple() : version(0), op(InvalidMapOp), PRowId(InvalidRowId), RowID(InvalidRowId), tableid(InvalidTableId)
    {}
    MapTuple(RowId pRowid, RowId rowId, uint32_t tableid)
        : PRowId(pRowid), RowID(rowId), version(0), op(InvalidMapOp), tableid(tableid)
    {}
};


// }

void encodeMapUndoRecord(UndoRecord &record, RowId op, RowId PRowId, RowId RowID, uint32_t TableId);

void decodeMapUndoRecord(const UndoRecord &record, RowId &op, RowId &PRowId, RowId &RowID, uint32_t &TableId);

UndoRecPtr PrepareMapUpdateUndo(Transaction *tx, const MapTuple &oldMapTuple, const RowId localPhyRowID);
void PrepareMapUpdatePureUndo(const MapTuple &oldMapTuple, UndoRecord &respRecord);

void UndoMapUpdate(const UndoRecord *undo);

}  // namespace NVMDB

#endif  // NVMDB_MAP_UNDO_H