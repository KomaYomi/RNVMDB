#ifndef MAP_UNDO_MESSAGE_H
#define MAP_UNDO_MESSAGE_H

#include "common/nvm_types.h"
#include "rdma/message.h"
#include "common_message.h"
#include "heap/nvm_map_undo.h"

namespace NVMDB {
    
enum class MAP_UNDO_MESSAGE_TYPE : uint8_t {
    EMPTY = 0,
    MAP_UNDO,
    MAP_UNDO_RES,
    TMP_MAP_UNDO,
    TMP_MAP_UNDO_RES,
    EXTENT_ITEM,
    EXTENT_ITEM_RES,
};

struct MapUndoReq {
    RowId op;
    RowId PRowId;
    RowId RowID;
    uint32_t TableId;
};

struct MapUndoResp {
    bool success;
};

struct MapUndoMessage {
    MapUndoMessage() {
        type = MAP_UNDO_MESSAGE_TYPE::EMPTY;
    }
    MAP_UNDO_MESSAGE_TYPE type;
    union msg {
        MapUndoReq req;
        MapUndoResp resp;
    } msg;
};

RDMAMessage handleMapUndoRequest(MapUndoMessage *request);
bool handleMapUndoResponse(RDMAMessage *resp);
bool UndoMapUpdateRemote(RowId op, RowId PRowId, RowId RowID, uint32_t TableId, int nodeId);
RDMAMessage handleTmpMapUndoRequest(MapUndoMessage *request);
bool handleTmpMapUndoResponse(RDMAMessage *resp);
bool UndoTmpMapUpdateRemote(RowId op, RowId PRowId, RowId RowID, uint32_t TableId, int nodeId);
RDMAMessage handleExtentItemRegisterRequest(MapUndoMessage *request);
bool handleExtentItemResponse(RDMAMessage *resp);
bool ExtentItemRegisterRemote(RowId PRowId, uint32_t TableId, int nodeId);
} // namespace NVMDB

#endif