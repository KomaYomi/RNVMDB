#ifndef TRANSACTION_HANDLER_H
#define TRANSACTION_HANDLER_H

#include "rdma/message.h"
#include "rdma/connection_manager.h"
#include "common/pdl_art/string_key.h"
#include "common/pactree/pactree_snapshot.h"
#include "common/nvm_codec.h"
#include "common/pactree/pactree.h"
#include "common_message.h"
#include "undo/nvm_undo_segment.h"

namespace NVMDB {

enum class TRANSACTION_MESSAGE_TYPE : uint8_t {
    EMPTY = 0,
    INSERT,
    INSERT_SUCCESS,
    GET,
    GET_RES,
    DELETE,
    DELETE_RES,
    FAIL
};

struct TxInsertReq {
    // uint8_t key[64];
    // uint16_t keyLen;
    // uint64_t value;
    // NodeID nodeId;  // 可能是没有用的
};

struct TxInsertResp {
    // int flag;  // 插入成功返回 true
};

struct TxGetRes {
    bool flag;
		bool notRecycled;
		TransactionInfo txInfo;
};

struct TxGetReq {
		TxSlotPtr txSlotPtr;
    NodeID nodeId;      // 需要通过 nodeId 获取对应的 worker
};

struct TxDeleteReq {
	
};

struct TxDeleteRes {
	
};

struct TxMessage {
    TxMessage()
    {
        type = TRANSACTION_MESSAGE_TYPE::EMPTY;
    };
    TRANSACTION_MESSAGE_TYPE type;
    union msg {
        TxInsertReq IR;
        TxInsertResp IRS;
        TxGetReq GR;
        TxGetRes GRS;
        TxDeleteReq DR;
        TxDeleteRes DRS;
    } msg;
};

RDMAMessage handleTransactionRequest(TxMessage *request);
bool handleTransactionResponse(RDMAMessage *resp);
bool GetRemoteTransactionInfo(TxSlotPtr txSlotPtr, TransactionInfo* txInfo, int nodeId);

}  // namespace NVMDB

extern Rdma::ConnectionManager *g_connectionManager;
#endif
