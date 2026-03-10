#ifndef NVMDB_UNDO_SEGMENT_H
#define NVMDB_UNDO_SEGMENT_H

#include "undo/nvm_undo_page.h"
#include "undo/nvm_undo_record.h"
#include "table_space/nvm_logic_file.h"
#include "nvm_cfg.h"
#include <atomic>
#include <iostream>


namespace NVMDB {

static constexpr int UNDO_TX_SLOTS = CompileValue(512 * 1024, 512 * 1024);
static constexpr size_t UNDO_SEGMENT_SIZE = CompileValue(64 * 1024 * 1024, 32 * 1024 * 1024);
static constexpr size_t UNDO_MAX_SEGMENT_NUM = 16;

static inline uint32 TxSlotPtrGetSegment(TxSlotPtr tx) {
    return (tx >> TSP_SLOT_ID_BIT) & ((1 << TSP_SEGMENT_ID_BIT) - 1);
}

static inline uint32 TxSlotPtrGetNode(TxSlotPtr tx) {
    return (tx >> (TSP_SLOT_ID_BIT + TSP_SEGMENT_ID_BIT)) & ((1 << TSP_NODE_ID_BIT) - 1);
}

struct UndoSegmentHead {
    uint64 m_minSnapshot; /* next available csn to boostrap if all slots recycled. */
    uint64 m_freeBegin;  /* next free space for undo record */
    uint64 m_recycledBegin; /* next undo record to be recycled */
    // recovery the Tx slot between recovery_start and recovery_end
    // recovery_start and recovery_end may be bigger than UNDO_TX_SLOTS
    uint64 m_recoveryStart;
    uint64 m_recoveryEnd;
    std::atomic<uint64> m_nextFreeSlot;  /* 下一个可用的 tx slot id; 分配的时候从这里开始 */
    std::atomic<uint64> m_nextRecycleSlot;   /* 下一个需要回收的 slot id;  分配的时候不得超过这个限制，回收的时候会往前推这个下标 */
    std::atomic<uint64> m_minSlotId; /* min transaction slot id; any smaller transactions slot id is recycled */
    TxSlot m_txSlots[UNDO_TX_SLOTS]; /* transaction slots, 2KB, 8192 count */
};

/* ensure the undo segment head can be located in the first segment */
static_assert(UNDO_SEGMENT_SIZE >= sizeof(UndoSegmentHead), "");

static_assert(NVMDB_UNDO_SEGMENT_NUM <= (1 << TSP_SEGMENT_ID_BIT), "");

void UndoRecycle(); // start a thread with this function

class UndoSegment {
public:
    // UNDO_SEGMENT_SIZE 1M for debug 64M for release, UNDO_MAX_SEGMENT_NUM 16
    // 为了NUMA优化, 一条Undo segment只能存在一个path中, 同时应在启动时完成初始化
    // segment 和 segment 同义
    UndoSegment(const std::string& directory, uint32 undoSegmentId)
        : segId(undoSegmentId), // undo segment id
          filename("undo" + std::to_string(undoSegmentId)), // undo0, undo1
          m_logicFile(std::make_shared<DirectoryConfig>(directory), filename, UNDO_SEGMENT_SIZE, UNDO_MAX_SEGMENT_NUM) {
        segHead = (UndoSegmentHead *)m_logicFile.getNvmAddrByPageId(0);
        CHECK(segHead != nullptr) << "mount segment head failed";
    }

    [[nodiscard]] inline auto getSegmentId() const {return segId; }

    // 获取当前 segment 最大的 undo CSN, 小于该CSN的事务都已经被提交了
    uint64 getMaxCSNForRollback();

    // recover this undo segment in background
    // undoRecordCache没有什么用, 用来避免频繁内存分配
    void backgroundRecovery(UndoRecord* undoRecordCache);

    // create a new undo segment
    inline void create() {
        // init the segment head
        // first, clear the data of the UndoSegmentHead
        errno_t ret = memset_s(segHead, sizeof(UndoSegmentHead), 0, sizeof(UndoSegmentHead));
        SecureRetCheck(ret);
        // set free_begin to the offset of segment head
        segHead->m_freeBegin = sizeof(UndoSegmentHead);
        // set recycled_begin to the offset of segment head
        segHead->m_recycledBegin = sizeof(UndoSegmentHead);
        segHead->m_nextFreeSlot = 0;
        segHead->m_nextRecycleSlot = 0;
        segHead->m_minSlotId = 0;
    }

    inline void mount() { m_logicFile.mount(); }

    inline void unmount() { m_logicFile.unmount(); }

    /* take undo record heap into consideration if you loop use it. */
    [[nodiscard]] inline bool isFull() const {
        // transaction slot is full
        return segHead->m_nextFreeSlot.load(std::memory_order_relaxed) ==
               segHead->m_nextRecycleSlot.load(std::memory_order_relaxed) + UNDO_TX_SLOTS;
    }

    [[nodiscard]] inline bool isEmpty() const {
        return segHead->m_nextFreeSlot.load(std::memory_order_relaxed) ==
               segHead->m_nextRecycleSlot.load(std::memory_order_relaxed);
    }

    uint64 getNextTxSlot() {
        DCHECK(!isFull());
        auto nextSlotId = segHead->m_nextFreeSlot.load(std::memory_order_relaxed);
        DCHECK(nextSlotId <= segHead->m_nextRecycleSlot.load(std::memory_order_relaxed) + UNDO_TX_SLOTS);
        return nextSlotId;
    }

    inline void advanceTxSlot() {
        segHead->m_nextFreeSlot.fetch_add(1, std::memory_order_relaxed);
    }

    // Return false means the transaction slot is recycled
    // copy to read tx slot content AS undo recycle runs background.
    // copy txSlot from nvm and return if found
    bool getTransactionInfo(uint64 slotId, TransactionInfo *txInfo) const {
        DLOG(INFO) << "\033[32m==>> getTransactionInfo\033[0m";
        std::atomic_thread_fence(std::memory_order_acquire);
        do {
            const TxSlot* nvmTxSlot = getTxSlot(slotId);
            txInfo->csn = nvmTxSlot->csn;
            txInfo->status = (TxSlotStatus)nvmTxSlot->status;

            if (slotId < segHead->m_minSlotId.load(std::memory_order_acquire)) {
                // already recycled.
                return false;
            }
            /* never load a recycled slot. */
            if (txInfo->status == TxSlotStatus::EMPTY) {
                LOG(WARNING) << "Tx slot is empty, slotId: " << slotId;
                return false;
            }

            if (txInfo->status != TxSlotStatus::COMMITTED) {
                return true;
            }
            // csn is slot or invalid, but tx is committed
            // retry until get the txn csn
        } while (!TxInfoIsCSN(txInfo->csn));
        return true;
    }

protected:
    bool isTxSlotRecyclable(uint64 slotId, uint64 minSnapshot) const {
        TransactionInfo info = {};
        bool ret = getTransactionInfo(slotId, &info);
        CHECK(ret) << "Cannot get tx info from slot!";
        // minSnapshot: min_csn
        if (info.status == TxSlotStatus::ROLL_BACKED) {
            return true;
        }
        // 只回收提交的, 并且一定不会被再次访问的slot
        if (info.status == TxSlotStatus::COMMITTED && info.csn < minSnapshot) {
            return true;
        }
        LOG(INFO) << "slotId :" << slotId << " info.status:  " << static_cast<int>(info.status) << " info.csn: " << info.csn << " minSnapshot:" << minSnapshot;
        return false;
    }

public:
    // return pointer to tx slot when allocated.
    // called when constructing UndoTxContext
    TxSlot *getTxSlot(uint64 slotId) const {
        return &segHead->m_txSlots[slotId % UNDO_TX_SLOTS];
    }

    [[nodiscard]] uint64 getNextFreeSlot() const {
        return segHead->m_nextFreeSlot.load(std::memory_order_relaxed);
    }

    void recycleUndoPages(const uint64&beginSlot, const uint64&endSlot);

    void recycleTxSlot(uint64 minSnapshot);

    UndoRecPtr insertUndoRecord(const UndoRecord *undoRecordCache) {
        auto undoSize = undoRecordCache->m_payload + sizeof(UndoRecord);
        DCHECK(undoSize <= MAX_UNDO_RECORD_CACHE_SIZE);
        // The pointer of the undo record in undo segment
        UndoRecPtr ptr = AssembleUndoRecPtr(segId, segHead->m_freeBegin);
        // write and increase undo segment
        m_logicFile.seekAndWrite(segHead->m_freeBegin, (const char *)undoRecordCache, undoSize);
        segHead->m_freeBegin += undoSize;
        return ptr;
    }

    void getUndoRecord(UndoRecPtr undoRecPtr, UndoRecord* undoRecordCache) {
        DLOG(INFO) << "\033[32m==>> getUndoRecord\033[0m";
        DCHECK(UndoRecPtrGetSegment(undoRecPtr) == segId);
        DCHECK(undoRecordCache != nullptr);
        auto vptr = UndoRecPtrGetOffset(undoRecPtr);
        // 先知道 m_payload 有多长
        UndoRecord undo_head {};
        m_logicFile.seekAndRead(vptr, (char *)&undo_head, sizeof(UndoRecord));
        // 读取真正的 m_payload, 并保存在 undoRecordCache 中
        m_logicFile.seekAndRead(vptr, (char *)undoRecordCache, undo_head.m_payload + sizeof(UndoRecord));
    }

private:
    uint32 segId;
    UndoSegmentHead *segHead{}; /* pointer to segment head, note that it's non-volatile */
    std::string filename;
    LogicFile m_logicFile;
};

void UndoSegmentCreate();

void UndoSegmentMount();

void UndoSegmentUnmount();

// return thread local undo segment
UndoSegment *GetThreadLocalUndoSegment();

void SwitchUndoSegmentIfFull();

UndoSegment *GetUndoSegment(int segId);

// txInfo is the returned value, must be allocated in ram
// 如果成功, 更新txInfo的CSN和提交状态
bool GetTransactionInfo(TxSlotPtr txSlotPtr, TransactionInfo *txInfo);

// 根据 undo ptr 获得具体的 undo record
void GetUndoRecord(UndoRecPtr undoRecPtr, UndoRecord* undoRecordCache);

void InitLocalUndoSegment();

void DestroyLocalUndoSegment();

}

#endif  // NVMDB_UNDO_SEGMENT_H