#ifndef NVMDB_TRANS_HELPER_H
#define NVMDB_TRANS_HELPER_H



#include "table_space/nvm_table_space.h"
#include "heap/nvm_tuple.h"
#include "nvm_table.h"
#include <vector>
#include <map>
#include "mapping_table/MappingTableManager.h"

namespace NVMDB {
class Transporter;
struct  MappingItem{
   TableId TableID;
   RowId LogicalRowID;
   RowId PhysicalRowID;

   MappingItem(TableId TableID, RowId LRID, RowId PRID) 
        : TableID(TableID)
        , LogicalRowID(LRID)
        , PhysicalRowID(PRID) 
    {}

    MappingItem() 
        : TableID(0)
        , LogicalRowID(0)
        , PhysicalRowID(0) 
    {}
};
//保存传输所需的所有MR以及映射表项的临时vector等传输数据所需的附加结构
class TransHelper {
public:
    TransHelper(Transporter *transporter);
    ~TransHelper();

    int GetSegmentMRBySegmentId(struct rpma_peer *peer, struct rpma_mr_local **mr, uint32 segmentId, LogicFile *logicfile);//向transporter提供传输所需的segmentMR

    void AddMappingItem(TableId TableID, RowId LogicalRowID, RowId PhysicalRowID);//在map_vec中添加映射项Item
    int GetMappingVecMR(struct rpma_peer *peer, struct rpma_mr_local **mr);//向transporter提供传输map_vec所需的MR
    int GetMappingVecLength();
    void ResizeMappingVec(uint64 size);
    int InsertMappingTable(MappingTableManager *map_mgr);//根据map_vec逐条执行映射表的插入
    int DeleteMappingTable(MappingTableManager *map_mgr);//根据map_vec逐条执行映射表的删除

    void AddTmpMasterMapItem(TableId TableID, RowId LogicalRowID, RowId PhysicalRowID);//在临时映射表中添加映射项Item
    int GetTmpMasterMapVecMR(struct rpma_peer *peer, struct rpma_mr_local **mr);
    int GetTmpMasterMapVecLength();
    void ResizeTmpMasterMapVec(uint64 size);
    int InsertTmpMasterMap(MappingTableManager *map_mgr);//逐条执行临时映射表的插入
    int DeleteTmpMasterMap(MappingTableManager *map_mgr);//逐条执行临时映射表的删除


protected:

private:
    std::map<uint32, struct rpma_mr_local *> segment_MRs;//保存一个transporter传输所需的segmentMR
    std::vector<MappingItem> map_vec;//保存MappingItem
    struct rpma_mr_local *map_MR = NULL;//保存map_vec的MR

    std::vector<MappingItem> tmp_master_map_vec;//保存MappingItem
    struct rpma_mr_local *tmp_master_map_MR = NULL;//保存map_vec的MR
    Transporter *transporter;



private:
    void destroy();
    int DestroySegmentMRs();
    int DestroyMappingVecMR();
    int DestroyTmpMasterMapVecMR();
};

}  // namespace NVMDB

#endif  // NVMDB_Trans_H