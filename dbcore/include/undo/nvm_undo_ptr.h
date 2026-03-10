#ifndef NVMDB_UNDO_PTR_H
#define NVMDB_UNDO_PTR_H

#include "common/nvm_types.h"
#include "glog/logging.h"
#include "nvm_cfg.h"

namespace NVMDB {

/*
 * 前16位， segment id,  后48位，segment 内 tx slot id
 * 但是实际不会有 1<<48 这么多个 tx slot，实际在文件头部存有 UNDO_TX_SLOTS 个 slot， slot id通过求模映射到对应的位置。
 * segment head 中的 m_minSlotId 表示最小的 tx slot id，更小的都被回收掉了。
 * */
using TxSlotPtr = uint64 ;  // 2048 undo segment, with 8k slots in debug mode
static const UndoRecPtr InvalidUndoRecPtr = 0;
static constexpr uint32 TSP_SLOT_ID_BIT = 48;
static constexpr uint32 TSP_SEGMENT_ID_BIT = 11;
static constexpr uint32 TSP_NODE_ID_BIT = 4;
static constexpr uint32 TSP_CSN_FLAG_BIT = 1;
static constexpr uint64 TSP_SLOT_ID_MASK = (1llu << TSP_SLOT_ID_BIT) - 1;
static constexpr int NVMDB_UNDO_PTR_NODE_OFFSET = TSP_SLOT_ID_BIT + TSP_SEGMENT_ID_BIT;
static_assert(TSP_SLOT_ID_BIT + TSP_SEGMENT_ID_BIT + TSP_NODE_ID_BIT + TSP_CSN_FLAG_BIT == sizeof(TxSlotPtr) * 8);

static inline UndoRecPtr AssembleUndoRecPtr(uint64 segId, uint64 offset) {
    DCHECK((offset >> TSP_SLOT_ID_BIT) == 0);
	uint64_t nodeId = Cfg::Instance().NodeId();
    return (nodeId << NVMDB_UNDO_PTR_NODE_OFFSET) | (segId << TSP_SLOT_ID_BIT) | offset;
}

static inline bool UndoRecPtrIsInValid(UndoRecPtr undo) {
    return undo == 0;
}

static inline uint32 UndoRecPtrGetSegment(UndoRecPtr undo) {
    return (undo >> TSP_SLOT_ID_BIT) & ((1 << TSP_SEGMENT_ID_BIT) - 1);
}

static inline uint32 UndoRecPtrGetNode(UndoRecPtr undo) {
    return (undo >> (TSP_SLOT_ID_BIT + TSP_SEGMENT_ID_BIT)) & ((1 << TSP_NODE_ID_BIT) - 1);
}

// 获取一个segment文件中的偏移量
static inline uint64 UndoRecPtrGetOffset(UndoRecPtr undo) {
    return undo & ((1LLU << TSP_SLOT_ID_BIT) - 1);
}

}

#endif