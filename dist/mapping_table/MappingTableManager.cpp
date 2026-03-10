#include "MappingTableManager.h"
#include "heap/nvm_rowid_map.h"
#include "heap/nvm_rowid_mgr.h"
#include "heap/nvm_heap.h"
namespace NVMDB {
std::shared_ptr<MappingTableManager> g_mappingTableManager = nullptr;

bool MappingTableManager::addMappingTable(TableId tableId, uint32_t tupleCount)
{
    if (mappingTables.find(tableId) != mappingTables.end()) {
        return false;
    }
    mappingTables[tableId] = new TrieTree(m_nvm_dir, std::to_string(tableId), tupleCount, true);
    return true;
}

void MappingTableManager::bootStrap(TableSpace *tableSpace)
{
    DCHECK(tableSpace != nullptr);
    std::vector<TableSegMetaData> tableMetas = tableSpace->getTableSegMetaDatas();
    for (TableSegMetaData meta : tableMetas) {
        TableId tableId = meta.m_oid;
        uint32_t segHead = meta.m_seg;
        TableSegmentHeader *header = NVMGetTableSegmentHeader(tableSpace, segHead);
        uint32_t tupleLen = header->m_rowLength;
        uint32_t maxPageNum = header->m_maxPageNum;
        RowIdMap *rowIdMap = GetRowIdMap(segHead, tupleLen, meta.m_oid);
        RowIDMgr *mgr = rowIdMap->GetRowIdMgr();
        mountOneMappingTable(tableId, maxPageNum + 1, mgr->getTuplesPerExtent());
        mountOneMappingTable(tableId ^ 0x80000000U, maxPageNum + 1, mgr->getTuplesPerExtent());
    }
}

void MappingTableManager::mountOneMappingTable(TableId tableId, uint32_t extentNum, uint32_t tupleCounts)
{
    mappingTables[tableId] = new TrieTree(m_nvm_dir, std::to_string(tableId), tupleCounts, false, extentNum);
}

PRowIdAndVersion MappingTableManager::insertItem(TableId tableId, NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId,
                                                 bool isNeedLock)
{
    PRowIdAndVersion rowIdAndVersion{};
    if (mappingTables.find(tableId) != mappingTables.end()) {
        rowIdAndVersion = mappingTables[tableId]->insertMap(logicRowId, physicalRowId, isNeedLock);
    } else {
        rowIdAndVersion.isExistRoot = false;
    }
    return rowIdAndVersion;
}

PRowIdAndVersion MappingTableManager::insertItemOnly(TableId tableId, NVMDB::RowId logicRowId,
                                                     NVMDB::RowId physicalRowId, bool isNeedLock)
{
    PRowIdAndVersion rowIdAndVersion{};
    if (mappingTables.find(tableId) != mappingTables.end()) {
        rowIdAndVersion = mappingTables[tableId]->insertMapOnly(logicRowId, physicalRowId, isNeedLock);
    } else {
        rowIdAndVersion.isExistRoot = false;
    }
    return rowIdAndVersion;
}

PRowIdAndVersion MappingTableManager::modifyItem(TableId tableId, NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId,
                                                 bool isNeedLock)
{
    PRowIdAndVersion rowIdAndVersion{};
    if (mappingTables.find(tableId) != mappingTables.end()) {
        rowIdAndVersion = mappingTables[tableId]->modifyMap(logicRowId, physicalRowId, isNeedLock);
    } else {
        rowIdAndVersion.isExistRoot = false;
    }
    return rowIdAndVersion;
}

PRowIdAndVersion MappingTableManager::searchItem(TableId tableId, NVMDB::RowId logicRowId)
{
    PRowIdAndVersion rowIdAndVersion{};
    if (mappingTables.find(tableId) != mappingTables.end()) {
        rowIdAndVersion = mappingTables[tableId]->searchMap(logicRowId);
    } else {
        rowIdAndVersion.isExistRoot = false;
    }
    return rowIdAndVersion;
}

PRowIdAndVersion MappingTableManager::deleteItem(TableId tableId, NVMDB::RowId logicRowId)
{
    PRowIdAndVersion rowIdAndVersion{};
    if (mappingTables.find(tableId) != mappingTables.end()) {
        rowIdAndVersion = mappingTables[tableId]->deleteMap(logicRowId);
    } else {
        rowIdAndVersion.isExistRoot = false;
    }
    return rowIdAndVersion;
}

std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> MappingTableManager::deleteExtent(TableId tableId, uint32_t extentId,
                                                                                     bool isDelete)
{
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> res;
    if (mappingTables.find(tableId) != mappingTables.end()) {
        res = mappingTables[tableId]->deleteExtent(extentId, isDelete);
    }
    return res;
}

std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> MappingTableManager::traverseTrieTree(TableId tableId)
{
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> res;
    if (mappingTables.find(tableId) != mappingTables.end()) {
        res = mappingTables[tableId]->traverseTrieTree();
    }
    return res;
}

std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> MappingTableManager::traverseTrieTreeAll(TableId tableId)
{
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> res;
    if (mappingTables.find(tableId) != mappingTables.end()) {
        res = mappingTables[tableId]->traverseTrieTreeAll();
    }
    return res;
}

PRowIdAndVersion MappingTableManager::rollbackPhysicalRowId(TableId tableId, NVMDB::RowId logicRowId,
                                                            NVMDB::RowId currentPhysicalRowId,
                                                            NVMDB::RowId oldPhysicalRowId)
{
    PRowIdAndVersion rowIdAndVersion{};
    if (mappingTables.find(tableId) != mappingTables.end()) {
        rowIdAndVersion =
            mappingTables[tableId]->rollbackPhysicalRowId(logicRowId, currentPhysicalRowId, oldPhysicalRowId);
    } else {
        rowIdAndVersion.isExistRoot = false;
    }
    return rowIdAndVersion;
}

// 测试函数
TrieTree *MappingTableManager::getTrieTree(uint32_t tableId)
{
    return mappingTables[tableId];
}
}  // namespace NVMDB