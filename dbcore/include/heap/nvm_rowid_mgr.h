#ifndef NVMDB_ROWID_MGR_H
#define NVMDB_ROWID_MGR_H

#include "common/nvm_types.h"
#include "table_space/nvm_table_space.h"
#include "heap/nvm_tuple.h"
#include <functional>
#include <iostream>

namespace NVMDB {

// todo: 为课题2预留，物理RowID的访问类型
    enum class AccessType : uint8 { Read, Write, Unknown };

    static const ExtentSizeType HEAP_EXTENT_SIZE = EXT_SIZE_2M;

    static constexpr uint32 NVMEvictedPageIdMask = 1u << 31;

    static inline bool NVMPageIdIsEvicted(uint32 pageId)
    {
        return (pageId & NVMEvictedPageIdMask) != 0;
    }

    static inline uint32 NVMEvictedPageIdGetSSDId(uint32 pageId)
    {
        return (pageId & ~NVMEvictedPageIdMask);
    }

    static inline void NVMEvictedPageIdSetSSDId(uint32 *pageId, uint32 ssdId)
{
    *pageId = ssdId | NVMEvictedPageIdMask;
}

struct TableSegmentHeader{
    uint32 m_rowLength;
    uint32 m_maxPageNum;
    uint32 m_leafPageExtentIds[0];
};

static inline TableSegmentHeader* NVMGetTableSegmentHeader(TableSpace* tableSpace, uint32 segHead) {
    char *rootPage = tableSpace->getNvmAddrByPageId(segHead);
    return (TableSegmentHeader* )GetExtentAddr(rootPage);
}

class RowIDMgr {
friend class Transporter;
public:
    // 为 Table 提供进一步抽象 rowId 为一个 Table 中的行 ID
    // segHead: Table 的入口, 为 Page id 类型, 存储所有 leaf extent 对应的 page ids
    RowIDMgr(TableSpace *tableSpace, uint32 segHead, uint32 tupleLen)
            : m_tableSpace(tableSpace),
              m_segHead(segHead),
              m_tupleLen(tupleLen + NVMTupleHeadSize) {
        // 一个table segment的总逻辑空间 - header 除以每个tuple长度
        m_tuplesPerExtent = GetExtentSize(HEAP_EXTENT_SIZE) / m_tupleLen;
        uint32 rowLength = GetTableSegmentHeader()->m_rowLength;
        if(rowLength == 0) {
            GetTableSegmentHeader()->m_rowLength = tupleLen;
        } else {
            DCHECK(rowLength==tupleLen);
        }
    }

    // 根据 rowid 读取NVM中Table对应的记录
    char *getNVMTupleByRowId(RowId rowId, bool append);

    bool getTupleByRowId(RowId rowId, bool append, bool isRead, char* buffer, uint64_t tupleSize, uint64_t CSN);

    uint64 getExtentOffsetInSegment(uint32 ExtentID) {
        auto *extentIds = GetLeafPageExtentIds();
        uint32 globalPageId = extentIds[ExtentID];
        auto pagesPerSegment = m_tableSpace->getLogicFile().getPagesPerSegment();
        return static_cast<uint64>(globalPageId % pagesPerSegment) * NVM_PAGE_SIZE + (sizeof(NVMPageHeader));
    }

    bool GetPageIdByExtentId(uint32 ExtentID, uint32 *pageID) {
        auto *extentIds = GetLeafPageExtentIds();
        bool if_found = false;
        if(ExtentID > GetMaxPageId()) {
            pageID = NULL;
            if_found = false;
        } else if(NVMPageIdIsValid(extentIds[ExtentID])) {
            *pageID = extentIds[ExtentID];
            if_found = true;
        }
        return if_found;
    }

    // upper bound RowId in highest allocated range
    inline RowId getUpperRowId() const { return (GetMaxPageId() + 1) * m_tuplesPerExtent; }

    // 每个heap page extent能存储的tuple数量
    [[nodiscard]] inline uint32 getTuplesPerExtent() const { return m_tuplesPerExtent; };

    bool  _evict(uint32_t extentId  , TableId tableId);

    bool evict(std::function<bool(const char *nvmData, size_t size, TableId tableId , uint32 ssd_Id)> func,
               uint32 extentId, TableId tableId, bool for_scale = false);

    // 分配一个extent的空间, 并将已经被换出的extentId从SSD换入到NVM时调用.
    // 若func返回false, 或extent不存在, 或extent已经被换入, 返回false.
    // 未考虑宕机恢复
    // 宕机后可以调用isEvicted来判断
    // 添加for_scale判断是否供弹性伸缩使用
    bool  _Reclaim(RowIDMgr *mgr  ,uint32_t extentId  , TableId tableId);

    bool  _reclaim(uint32_t extentId  , TableId tableId);

    bool reclaim(std::function<bool(char *nvmData, size_t size, TableId tableId , uint32_t ssd_offset)> func, uint32 extentId,
                 TableId tableId, bool for_scale = false);

    //如果extent被换出, 返回1
    //如果extent不存在或其他异常情况, 返回-1
    //如果extent未被换出, 返回0
    int isEvicted(uint32 extentId) {
        std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
        uint32 *extentIds = GetLeafPageExtentIds();
        uint32 pageId = extentIds[extentId];
        if(NVMPageIdIsEvicted(pageId)){
            return 1;
        }
        if(NVMPageIdIsValid(pageId)){
            return 0;
        }
        return -1;
    }

    void DataInNVM(uint32 extentId) {
        std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
        uint32 *extentIds = GetLeafPageExtentIds();
        uint32 pageId = extentIds[extentId];
        if(NVMPageIdIsEvicted(pageId)){
           _Reclaim(this , extentId ,m_tableId);
           return ;
        }
        if(NVMPageIdIsValid(pageId)){
            return;
        }
         return;
    }

    //如果extent被换出且已经设置了ssd块号，返回ssd块号,否则返回0
    uint32 getSSDId(uint32 extentId) {
        uint32 *extentIds = GetLeafPageExtentIds();
        uint32 pageId = extentIds[extentId];
        if(NVMPageIdIsEvicted(pageId)){
            return NVMEvictedPageIdGetSSDId(pageId);
        }
        return 0;
    }

    //如果extent被换出,设置了ssd块号,否则返回false
    bool setSSDId(uint32 extentId, uint32 ssdId){
        std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
        uint32 *extentIds = GetLeafPageExtentIds();
        if(NVMPageIdIsEvicted(extentIds[extentId])) {
            NVMEvictedPageIdSetSSDId(&extentIds[extentId], ssdId);
            return true;
        }
        return false;
    }

protected:
    // Table Segment Header 存储 MaxPageNum 和 PageMap
    uint32 *GetLeafPageExtentIds() {
        /* NVMPageHeader + rowLength + MaxPageNum + Page Maps */
        return NVMGetTableSegmentHeader(m_tableSpace, m_segHead)->m_leafPageExtentIds;
    }

    // pageId: 当前 Table 分配的 extent id (不一定最大)
    inline void UpdateMaxPageId(uint32 pageId) {
        uint32& maxPageId = NVMGetTableSegmentHeader(m_tableSpace, m_segHead)->m_maxPageNum;
        if (maxPageId < pageId) {
            maxPageId = pageId;
        }
    }

    inline uint32 GetMaxPageId() const {
        return NVMGetTableSegmentHeader(m_tableSpace, m_segHead)->m_maxPageNum;
    }

    TableSegmentHeader* GetTableSegmentHeader() {
        return NVMGetTableSegmentHeader(m_tableSpace, m_segHead);
    }

    // 基于 m_segHead 分配新的 extent, 并存储在 m_segHead 中
    void tryAllocNewPage(uint32 leafExtentId) {
        std::lock_guard<std::mutex> lock_guard(m_tableSpaceMutex);
        auto *extentIds = GetLeafPageExtentIds();
        if (NVMPageIdIsValid(extentIds[leafExtentId])) {
            return;
        }
        // use leafExtentId as a hint for space idx
        // leaf page idx is logic page number. allocate physical page from space idx.
        extentIds[leafExtentId] = m_tableSpace->allocNewExtent(HEAP_EXTENT_SIZE, m_segHead, leafExtentId);
    }

    RowId BeginRowIdOfExtent(uint32 extentId) const {
        return m_tuplesPerExtent * extentId;
    }

private:
    std::mutex m_tableSpaceMutex;
    TableSpace *m_tableSpace;   // Table space, 保存真正的文件
    const uint32 m_segHead;   // 当前 Table 的 page id 入口
    const uint32 m_tupleLen;  // 实际上每行占用的NVM的长度, 每行定长
    uint32 m_tuplesPerExtent;  // 每个Table segment能保存的数组数量
    static constexpr TableId UNINITIALIZED_TABLEID = 0xFFFFFFFF;
    TableId m_tableId = UNINITIALIZED_TABLEID; // 未初始化时tableid设置为uint32的最大值
};

// 课题2实现
void PhysicalTupleAccess(
        RowIDMgr* mgr,
        TableId tableId,
        RowId rowId,
        uint32 extentId,
        uint32 segHead,
        uint32 tupleLen,
        AccessType accessType
);

// 课题2实现
void AddExtentToLruCache(
        RowIDMgr* mgr,
        TableId tableId,
        uint32 extentId,
        uint32 segHead,
        uint32 tupleLen
);

void BootStrapLruCache(TableSpace *tableSpace);

}  // namespace NVMDB

#endif  // NVMDB_ROWID_MGR_H