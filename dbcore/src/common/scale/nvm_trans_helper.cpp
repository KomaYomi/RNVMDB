#include "common/scale/nvm_trans_helper.h"
#include "common/scale/nvm_trans.h"
#include "common/nvm_types.h"
#include "glog/logging.h"
#include "hash_client.h"
#include "nvm_cfg.h"
#include "securec.h"
#include <cstdint>
#include <cstring>

namespace NVMDB {
TransHelper::TransHelper(Transporter *transporter) : transporter(transporter)
{}
TransHelper::~TransHelper()
{
    destroy();
}
int TransHelper::GetSegmentMRBySegmentId(struct rpma_peer *peer, struct rpma_mr_local **mr, uint32 segmentId,
                                         LogicFile *logicfile)
{
    int ret = 0;
    // TODO get segment MR by segmentID
    // 看map中是否存在 若没有再注册再insert进map
    auto *SegmentAddr = logicfile->nvmAddrFromSegmentId_pub(segmentId);
    auto segmentsize = logicfile->getSegmentSize();

    std::map<uint32, struct rpma_mr_local *>::iterator segment_MR_iter;
    segment_MR_iter = segment_MRs.find(segmentId);

    if (segment_MR_iter != segment_MRs.end()) {
        *mr = segment_MR_iter->second;
    } else {
        ret = rpma_mr_reg(peer, SegmentAddr, segmentsize, RPMA_MR_USAGE_READ_DST | RPMA_MR_USAGE_READ_SRC, mr);
        if (ret) {
            LOG(INFO) << "  PrepareOneExtentByExtentID rpma_mr_reg failed ";
            DCHECK(false);
        } else {
            segment_MRs.insert({segmentId, *mr});
        }
    }
    return ret;
}

int TransHelper::DestroySegmentMRs()
{
    int ret = 0;
    for (auto segment_MR_iter = segment_MRs.begin(); segment_MR_iter != segment_MRs.end(); ++segment_MR_iter) {
        ret = rpma_mr_dereg(&(segment_MR_iter->second));
        if (ret) {
            LOG(INFO) << "  destroy segment_MRs rpma_mr_dereg failed ";
            DCHECK(false);
            return ret;
        }
    }
    std::map<uint32, struct rpma_mr_local *>().swap(segment_MRs);
    return ret;
}

void TransHelper::AddMappingItem(TableId TableID, RowId LogicalRowID, RowId PhysicalRowID)
{
    map_vec.emplace_back(TableID, LogicalRowID, PhysicalRowID);
}

int TransHelper::GetMappingVecLength()
{
    return map_vec.size();
}

void TransHelper::ResizeMappingVec(uint64 size)
{
    map_vec.resize(size);
}

void TransHelper::AddTmpMasterMapItem(TableId TableID, RowId LogicalRowID, RowId PhysicalRowID)
{
    tmp_master_map_vec.emplace_back(TableID, LogicalRowID, PhysicalRowID);
}

int TransHelper::GetTmpMasterMapVecLength()
{
    return tmp_master_map_vec.size();
}

void TransHelper::ResizeTmpMasterMapVec(uint64 size)
{
    tmp_master_map_vec.resize(size);
}

int TransHelper::GetTmpMasterMapVecMR(struct rpma_peer *peer, struct rpma_mr_local **mr)
{
    int ret = 0;
    if (tmp_master_map_MR != NULL) {
        *mr = tmp_master_map_MR;
    } else {
        if (tmp_master_map_vec.size() <= 0) {
            LOG(INFO) << "  map_vec empty";
        } else {
            ret = rpma_mr_reg(peer, tmp_master_map_vec.data(), tmp_master_map_vec.size() * sizeof(MappingItem),
                              RPMA_MR_USAGE_READ_DST | RPMA_MR_USAGE_READ_SRC, &tmp_master_map_MR);
            if (ret) {
                LOG(INFO) << "  GetMappingVecMR rpma_mr_reg failed ";
                DCHECK(false);
            } else {
                *mr = tmp_master_map_MR;
            }
        }
    }
    return ret;
}

int TransHelper::GetMappingVecMR(struct rpma_peer *peer, struct rpma_mr_local **mr)
{
    int ret = 0;
    if (map_MR != NULL) {
        *mr = map_MR;
    } else {
        if (map_vec.size() <= 0) {
            LOG(INFO) << "  map_vec empty";
        } else {
            ret = rpma_mr_reg(peer, map_vec.data(), map_vec.size() * sizeof(MappingItem),
                              RPMA_MR_USAGE_READ_DST | RPMA_MR_USAGE_READ_SRC, &map_MR);
            if (ret) {
                LOG(INFO) << "  GetMappingVecMR rpma_mr_reg failed ";
                DCHECK(false);
            } else {
                *mr = map_MR;
            }
        }
    }
    return ret;
}

// 根据rpma读到的MappingItemsVec进行映射表的插入
int TransHelper::InsertMappingTable(MappingTableManager *map_mgr)
{
    int ret = 0;
    std::vector<MappingItem>::iterator map_item_iter;
    auto node = Lock::Node::getInstance();
    for (map_item_iter = map_vec.begin(); map_item_iter != map_vec.end(); map_item_iter++) {
        // 同时也是临时映射表A1类
        TableId table_id = (*map_item_iter).TableID;
        RowId logical_row_id = (*map_item_iter).LogicalRowID;
        RowId physical_row_id = (*map_item_iter).PhysicalRowID;
        Table *table = transporter->tables[table_id];
        RowIdMap *rowIdMap = table->m_rowIdMap;
        RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
        uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
        uint32 LogicalExtentID = logical_row_id / tuplesPerExtent;
        uint32 PhysicalExtentID = physical_row_id / tuplesPerExtent;

        // hash 判断 是否 Logical physical 都属于DST
        // 是 则写回logical 对应位置 不保留映射项
        // 多节点会有问题 不能直接写回 有可能从另一个搬来的extent位置还不存在，
        // if( HashClient::instance().CheckIfExtentInSameNode((uint16_t)transporter->getTransType(),
        // transporter->getChangeIps(), table_id, LogicalExtentID, table_id, PhysicalExtentID) ){
        //     char *logical_nvm_addr = rowIdmgr->getNVMTupleByRowId(logical_row_id, false);
        //     DCHECK(logical_nvm_addr != nullptr);
        //     char *physical_nvm_addr = rowIdmgr->getNVMTupleByRowId(physical_row_id, false);
        //     DCHECK(physical_nvm_addr != nullptr);
        //     ret = memcpy_s(logical_nvm_addr, RealTupleSize(table->GetRowLen()),physical_nvm_addr,
        //     RealTupleSize(table->GetRowLen())); LOG(INFO) <<" 写回" << " table id = " << table_id<< " lid = "<<
        //     logical_row_id <<" pid = "<<physical_row_id ; SecureRetCheck(ret); bool res =
        //     table->distTable->deleteTmpMasterMap(logical_row_id); if(!res){
        //         LOG(WARNING) << "  deleteTmpMasterMap failed " << " table id = " << table_id<< " lid = "<<
        //         logical_row_id <<" pid = "<<physical_row_id ;
        //     }
        // }else {
        map_mgr->insertItem(table_id, logical_row_id, physical_row_id);
        // 恢复部分临时映射表（源节点迁出部分）
        if (!table->distTable->registerTmpMasterMap(logical_row_id, physical_row_id)) {
            LOG(ERROR) << "  registerTmpMasterMap failed " << " table id = " << table_id
                       << " lid = " << logical_row_id << " pid = " << physical_row_id;
            DCHECK(false);
        }
        // LOG(INFO) << " insert" << " table id = " << table_id << " lid = " << logical_row_id
        //           << " pid = " << physical_row_id;
        // }
    }
    return ret;
}

// 迁移结束后根据MappingItemsVec删除映射表中的项
int TransHelper::DeleteMappingTable(MappingTableManager *map_mgr)
{
    int ret = 0;
    std::vector<MappingItem>::iterator map_item_iter;
    for (map_item_iter = map_vec.begin(); map_item_iter != map_vec.end(); map_item_iter++) {
        TableId table_id = (*map_item_iter).TableID;
        RowId logical_row_id = (*map_item_iter).LogicalRowID;
        RowId physical_row_id = (*map_item_iter).PhysicalRowID;
        map_mgr->deleteItem(table_id, logical_row_id);
        // LOG(INFO) << " delete" << " table id = " << table_id << " lid = " << logical_row_id;
        // Table *table =  transporter->tables[table_id];
        // 删除部分临时映射表（源节点迁出部分）即 临时映射表A1类
        // 删除映射表不一定代表要删临时映射表，可能扩缩前，仅有临时映射表，不能让扩缩后一起删除临时映射表
        // if(!table->distTable->deleteTmpMasterMap(logical_row_id)){
        //     LOG(ERROR) << "  deleteTmpMasterMap failed " << " table id = " << table_id<< " lid = "<<
        //     logical_row_id <<" pid = "<<physical_row_id ; DCHECK(false);
        // }
    }
    return ret;
}

// DST根据rpma读到的tmp_master_map_vec进行映射表的插入
int TransHelper::InsertTmpMasterMap(MappingTableManager *map_mgr)
{
    // 即临时映射表B1类
    int ret = 0;
    std::vector<MappingItem>::iterator map_item_iter;
    auto changed_ips = HashClient::instance().get_changed_ips((uint16_t)transporter->trans_type, transporter->all_change_ips);
    for (map_item_iter = tmp_master_map_vec.begin(); map_item_iter != tmp_master_map_vec.end(); map_item_iter++) {
        TableId table_id = (*map_item_iter).TableID;
        RowId logical_row_id = (*map_item_iter).LogicalRowID;
        RowId physical_row_id = (*map_item_iter).PhysicalRowID;
        Table *table = transporter->tables[table_id];
        RowIdMap *rowIdMap = table->m_rowIdMap;
        RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
        uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
        uint32 LogicalExtentID = logical_row_id / tuplesPerExtent;
        uint32 PhysicalExtentID = physical_row_id / tuplesPerExtent;

        // hash 判断 是否 Logical physical 都属于DST
        // 是 则写回logical 对应位置 不保留映射项
        // 多节点会有问题 不能直接写回 有可能从另一个搬来的extent位置还不存在，
        // if(HashClient::instance().CheckIfExtentInSameNode((uint16_t)transporter->getTransType(),
        // transporter->getChangeIps(), table_id, LogicalExtentID, table_id, PhysicalExtentID)){
        //     char *logical_nvm_addr = rowIdmgr->getNVMTupleByRowId(logical_row_id, false);
        //     DCHECK(logical_nvm_addr != nullptr);
        //     char *physical_nvm_addr = rowIdmgr->getNVMTupleByRowId(physical_row_id, false);
        //     DCHECK(physical_nvm_addr != nullptr);
        //     int ret = memcpy_s(logical_nvm_addr, RealTupleSize(table->GetRowLen()),physical_nvm_addr,
        //     RealTupleSize(table->GetRowLen())); LOG(INFO) <<" 写回" << " table id = " << table_id<< " lid = "<<
        //     logical_row_id <<" pid = "<<physical_row_id ; SecureRetCheck(ret); bool res =
        //     table->distTable->deleteTmpMasterMap(logical_row_id); if(!res){
        //         LOG(WARNING) << "  deleteTmpMasterMap failed " << " table id = " << table_id<< " lid = "<<
        //         logical_row_id <<" pid = "<<physical_row_id ;
        //     }
        //     map_mgr->deleteItem(table_id, logical_row_id);

        // }else {
        // 恢复部分临时映射表（源节点迁入部分）
        if (!HashClient::instance().CheckIfExtentInSpecifyNode(changed_ips, Cfg::Instance().RdmaIp(),
                                                               table_id, LogicalExtentID) &&
            !HashClient::instance().CheckIfExtentInSpecifyNode(changed_ips, Cfg::Instance().RdmaIp(),
                                                               table_id, PhysicalExtentID)) {
            DCHECK(false);
        }
        if (!table->distTable->registerTmpMasterMap(logical_row_id, physical_row_id)) {
            LOG(ERROR) << "  registerTmpMasterMap failed " << " table id = " << table_id
                       << " lid = " << logical_row_id << " pid = " << physical_row_id;
            DCHECK(false);
        }
        // LOG(INFO) << " insert tmp_master_map" << " table id = " << table_id << " lid = " << logical_row_id
        //           << " pid = " << physical_row_id;
        // }

        // 释放 logical_row_id tuple节点锁
        // RowIdMapEntry *rowEntry = rowIdMap->GetEntry(logical_row_id, false);
        // DCHECK(rowEntry != nullptr);
        // if(!rowEntry->StryUnlock(table)){
        //     LOG(ERROR) << "  StryUnlock failed " << " table id = " << table_id<< " lid = "<< logical_row_id <<"
        //     pid = "<<physical_row_id;
        // }
        // rowEntry->Init(nullptr);
    }
    return ret;
}

// 迁移结束后根据MappingItemsVec删除映射表中的项
int TransHelper::DeleteTmpMasterMap(MappingTableManager *map_mgr)
{
    int ret = 0;
    std::vector<MappingItem>::iterator map_item_iter;
    for (map_item_iter = tmp_master_map_vec.begin(); map_item_iter != tmp_master_map_vec.end(); map_item_iter++) {
        TableId table_id = (*map_item_iter).TableID;
        RowId logical_row_id = (*map_item_iter).LogicalRowID;
        RowId physical_row_id = (*map_item_iter).PhysicalRowID;
        Table *table = transporter->tables[table_id];
        // 对logical_row_id 释放tuple节点锁
        RowIdMap *rowIdMap = table->m_rowIdMap;
        // RowIdMapEntry *rowEntry = rowIdMap->GetEntry(logical_row_id, false);
        // DCHECK(rowEntry != nullptr);
        // if(rowEntry->StryUnlock(table, logical_row_id)){
        //     LOG(INFO) << "  StryUnlock " << " table id = " << table_id<< " lid = "<< logical_row_id <<" pid = " << physical_row_id;
        // }
        // rowEntry->Init(nullptr);
    }
    auto changed_ips = HashClient::instance().get_changed_ips((uint16_t)transporter->trans_type, transporter->all_change_ips);
    for (map_item_iter = tmp_master_map_vec.begin(); map_item_iter != tmp_master_map_vec.end(); map_item_iter++) {
        TableId table_id = (*map_item_iter).TableID;
        RowId logical_row_id = (*map_item_iter).LogicalRowID;
        RowId physical_row_id = (*map_item_iter).PhysicalRowID;
        Table *table = transporter->tables[table_id];

        // 删除部分临时映射表（源节点迁出部分）即临时映射表B1类 可能在删A1类对应的临时映射表时就已经删过了
        // 但如果Logicalrowid属于 映射表A2类 则不用删,即logicalrowid不移动
        uint32 LogicalExtentId = logical_row_id / table->m_rowIdMap->getTuplesPerExtent();
        if (!HashClient::instance().CheckIfExtentInSpecifyNode(changed_ips, Cfg::Instance().RdmaIp(),
                                                               table_id, LogicalExtentId)) {
            if (table->distTable->deleteTmpMasterMap(logical_row_id)) {
               // LOG(INFO) << " DeleteTmpMasterMap" << " table id = " << table_id << " lid = " << logical_row_id;
            }
        }
    }
    return ret;
}

int TransHelper::DestroyMappingVecMR()
{
    int ret = 0;
    if (map_MR != NULL) {
        ret = rpma_mr_dereg(&map_MR);
        if (ret) {
            LOG(INFO) << "  destroy DestroyMappingVecMR failed ";
        }
    }
    std::vector<MappingItem>().swap(map_vec);
    return ret;
}

int TransHelper::DestroyTmpMasterMapVecMR()
{
    int ret = 0;
    if (tmp_master_map_MR != NULL) {
        ret = rpma_mr_dereg(&tmp_master_map_MR);
        if (ret) {
            LOG(INFO) << "  destroy DestroyMappingVecMR failed ";
        }
    }
    std::vector<MappingItem>().swap(tmp_master_map_vec);
    return ret;
}

void TransHelper::destroy()
{
    int ret = 0;
    if (0 != (ret = DestroySegmentMRs())) {
        LOG(INFO) << "  destroy DestroySegmentMRs  failed ";
    } else if (0 != (ret = DestroyMappingVecMR())) {
        LOG(INFO) << "  destroy DestroyMappingVecMR  failed ";
    } else if (0 != (ret = DestroyTmpMasterMapVecMR())) {
        LOG(INFO) << "  destroy DestroyTmpMasterMapVecMR  failed";
    }
}

}  // namespace NVMDB
