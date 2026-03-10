#include "nvm_table.h"
#include "heap/nvm_heap.h"
#include "heap/nvm_rowid_map.h"

namespace NVMDB {

uint32 Table::CreateSegment() {
    // 在Table space中分配跨多个连续 pages 的一段空间, 将首部 page id保存在 m_segHead 中
    m_segHead = g_heapSpace->allocNewExtent(EXT_SIZE_2M);
    // m_rowLen: 每一行的长度
    m_rowIdMap = GetRowIdMap(m_segHead, m_rowLen, m_tableId);
    Lock::Node::getInstance()->addTable(m_tableId, m_rowIdMap->getTuplesPerExtent(), this);
    distTable = Lock::Node::getInstance()->getTable(m_tableId);
    return m_segHead;
}

void Table::Mount(uint32 segHead) {
    m_segHead = segHead;
    m_rowIdMap = GetRowIdMap(segHead, m_rowLen, m_tableId);
    Lock::Node::getInstance()->addTable(m_tableId, m_rowIdMap->getTuplesPerExtent(), this);
    distTable = Lock::Node::getInstance()->getTable(m_tableId);
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> res_me_to_other = g_mappingTableManager->traverseTrieTree(m_tableId);
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> res_other_to_me = g_mappingTableManager->traverseTrieTreeAll(m_tableId ^ 0x80000000U);
    for(auto &pair : res_me_to_other){
        distTable->registerTmpMasterMap(pair.first, pair.second, true);
    }
    for(auto &pair : res_other_to_me){
        distTable->registerTmpMasterMap(pair.first, pair.second, true);
    }
}



uint32 Table::GetColIdByName(const char *name) const {
    uint32 i;
    uint32 max = m_desc.col_cnt;
    if (name == nullptr) {
        return InvalidColId;
    }

    for (i = 0; i < max; i++) {
        if (strcmp(name, m_desc.col_desc[i].m_colName) == 0) {
            break;
        }
    }
    return (i < max ? i : InvalidColId);
}

}  // namespace NVMDB
