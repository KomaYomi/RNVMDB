#ifndef UNDO_HANDLER_H
#define UNDO_HANDLER_H

#include "rdma/message.h"
#include "rdma/connection_manager.h"
#include "common/pdl_art/string_key.h"
#include "common/pactree/pactree_snapshot.h"
#include "common/nvm_codec.h"
#include "common/pactree/pactree.h"
#include "common_message.h"
#include "undo/nvm_undo_record.h"

namespace NVMDB {

enum class UNDO_MESSAGE_TYPE : uint8_t {
    EMPTY = 0,
    INSERT,
    INSERT_SUCCESS,
    GET,
    GET_RES,
    DELETE,
    DELETE_RES,
    FAIL
};

struct UndoInsertReq {
    // uint8_t key[64];
    // uint16_t keyLen;
    // uint64_t value;
    // NodeID nodeId;  // 可能是没有用的
};

struct UndoInsertResp {
    // int flag;  // 插入成功返回 true
};

struct UndoGetRes {
    bool flag;
		UndoRecord undoRecord;
};

struct UndoGetReq {
		UndoRecPtr undoRecPtr;
    NodeID nodeId;      // 需要通过 nodeId 获取对应的 worker
};

struct UndoDeleteReq {
    // NVMDB::TxSlotPtr txSlotPtr;  // 事务槽位，取前4位表示节点(暂时)，但是传入的时候需要将前4位置0
};

struct UndoDeleteRes {
    // bool flag;
    // NVMDB::TransactionInfo txInfo;  // 回复信息，事务的状态以及CSN(不需要NodeId因为能在索引节点解析到)
};

struct UndoMessage {
    UndoMessage()
    {
        type = UNDO_MESSAGE_TYPE::EMPTY;
    };
    UNDO_MESSAGE_TYPE type;
    union msg {
        UndoInsertReq IR;
        UndoInsertResp IRS;
        UndoGetReq GR;
        UndoGetRes GRS;
        UndoDeleteReq DR;
        UndoDeleteRes DRS;
    } msg;
};

RDMAMessage handleUndoRequest(UndoMessage *request);
bool handleUndoResponse(RDMAMessage *resp);
void GetRemoteUndoRecord(UndoRecPtr undoRecPtr, UndoRecord* undoRecordCache, int nodeId);

}  // namespace NVMDB

extern Rdma::ConnectionManager *g_connectionManager;
#endif
