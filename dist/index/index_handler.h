#ifndef INDEX_HANDLER_H
#define INDEX_HANDLER_H

#include "rdma/message.h"
#include "rdma/connection_manager.h"
#include "common/pdl_art/string_key.h"
#include "common/pactree/pactree_snapshot.h"
#include "common/nvm_codec.h"
#include "common/pactree/pactree.h"
#include "common_message.h"

namespace NVMDB{
    PACTree *GetGlobalPACTree();
}

enum class INDEX_MESSAGE_TYPE : uint8_t {
    EMPTY = 0,
    INSERT,
    INSERT_SUCCESS,
    SCAN,
    SCAN_RES,
    GETTXSLOT,
    TXSLOT_RES,
    FAIL
};

struct InsertReq {
    uint8_t key[64];
    uint16_t keyLen;
    uint64_t value;
    NodeID nodeId;  // 可能是没有用的
};

struct InsertResp {
    int flag;  // 插入成功返回 true
};

struct ScanRes {
    int size;  // 实际查询到的数据，发送到请求节点的 RowId 数为 size - 1，最后一个在这个消息中传
    bool flag;
    uint8_t thisEndKey[64];  // 存储此次请求返回的最后一个 Key
    size_t endKeyLen;
    NVMDB::RowId tempResult[79];
};

struct ScanReq {
    uint8_t startKey[64];
    uint16_t statrKeyLen;
    uint8_t endKey[64];
    uint16_t endKeyLen;
    NVMDB::LookupSnapshot ss;
    int maxSize;   // 查找的条数
    bool reverse;  // 是否需要倒序
    // uintptr_t resAddr;  // 查询结果存放地址，在请求的时候需要开辟并且注册好，使用postWrite传过来；
    // size_t resAddrKey;  // 存放res的mr的key
    NodeID nodeId;      // 需要通过 nodeId 获取对应的 worker
};

struct TxSlotReq {
    NVMDB::TxSlotPtr txSlotPtr;  // 事务槽位，取前4位表示节点(暂时)，但是传入的时候需要将前4位置0
};

struct TxSlotRes {
    bool flag;
    NVMDB::TransactionInfo txInfo;  // 回复信息，事务的状态以及CSN(不需要NodeId因为能在索引节点解析到)
};

struct IndexMessage {
    IndexMessage()
    {
        type = INDEX_MESSAGE_TYPE::EMPTY;
    };
    INDEX_MESSAGE_TYPE type;
    union msg {
        InsertReq IR;
        InsertResp IRS;
        ScanReq SR;
        ScanRes SRS;
        TxSlotReq TR;
        TxSlotRes TRS;
    } msg;
};

// 处理 索引请求函数
RDMAMessage handleIndexRequest(IndexMessage request);

bool handleIndexResponse(RDMAMessage *resp, char *tempResult = nullptr, char *lastKey = nullptr, int *size = nullptr, size_t *lastKeyCharsLen = nullptr);

bool remoteInsertIndex(const char *key, size_t keyLen, uint64_t value, uint32_t indexNodeId);

bool remoteScanIndex(const char *startKey, size_t startKeyLen, const char *endKey, size_t endKeyLen, int maxRange,
                     NVMDB::LookupSnapshot snapshot, bool reverse, std::vector<NVMDB::RowId> &result,
                     char *lastKeyChars, size_t *lastKeyCharsLen, uint32_t indexNodeId);

uint32_t getIndexNode(Key_t key);

extern Rdma::ConnectionManager *g_connectionManager;
#endif  // INDEX_HANDLER_H