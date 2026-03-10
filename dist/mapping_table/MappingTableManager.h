#ifndef MAPPING_TABLE_MANAGER_H
#define MAPPING_TABLE_MANAGER_H

#include "TrieTree.h"
#include <unordered_map>
#include "table_space/nvm_table_space.h"
namespace NVMDB{
class MappingTableManager
{
public:
    /* 
     * init：true->初始化, false->重启，初始化时不需要传入额外参数
     * nvm_driectory：config 中的 nvm_driectory
     * tableSpace：重启时需要传入
     */
    MappingTableManager(bool init, const std::string& nvm_directory, TableSpace *tableSpace = nullptr) 
    {
        m_nvm_dir = std::move(nvm_directory);
        if(!init){
            bootStrap(tableSpace);
        }
    }

    bool addMappingTable(TableId tableId, uint32_t tupleCount);

    void bootStrap(TableSpace *tableSpace);

    /* 
     * 重新挂载某一张表的映射表
     * tableId：重启时需要输入，表的 TableId
     * extentNum：重启时需要输入，对应 Table 大概存的 extent 数，可以从 maxPage 获取
     * tupleCounts：重启时输入，对应 Table 每个 extent 能存的 Tuple 数
     */
    void mountOneMappingTable(TableId tableId, uint32_t extentNum, uint32_t tupleCounts);

    PRowIdAndVersion insertItem(TableId tableId, NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock = false);

    PRowIdAndVersion insertItemOnly(TableId tableId, NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock = false);

    PRowIdAndVersion modifyItem(TableId tableId, NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock = false);

    PRowIdAndVersion searchItem(TableId tableId, NVMDB::RowId logicRowId);

    PRowIdAndVersion deleteItem(TableId tableId, NVMDB::RowId logicRowId);

    PRowIdAndVersion rollbackPhysicalRowId(TableId tableId, NVMDB::RowId logicRowId, NVMDB::RowId currentPhysicalRowId, NVMDB::RowId oldPhysicalRowId);

    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> deleteExtent(TableId tableId, uint32_t extentId, bool isDelete = false);

    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> traverseTrieTree(TableId tableId);

    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> traverseTrieTreeAll(TableId tableId);
    
    ~MappingTableManager()
    {
        for (auto &item : mappingTables)
        {
            delete item.second;
        }
    }

    // 测试函数
    TrieTree *getTrieTree(uint32_t tableId);
private:
    std::string m_nvm_dir;
    // tableId -> Mapping Table
    std::unordered_map<TableId, TrieTree *> mappingTables;
};

extern std::shared_ptr<MappingTableManager> g_mappingTableManager;
}
#endif // MAPPING_TABLE_MANAGER_H