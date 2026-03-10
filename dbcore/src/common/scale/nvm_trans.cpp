#include "common/nvm_types.h"
#include "common/scale/nvm_scale_mgr.h"
#include "common/scale/nvm_trans.h"
#include "common/scale/nvm_trans_helper.h"
// #include "tpcc.h"
#include <algorithm>
#include <cstdint>
#include <glog/logging.h>
// #include <gtest/gtest.h>
#include <getopt.h>
#include <thread>
#include <zlib.h>
#include "common/rdma/common_pmem_map_file.h"
#include "common/rdma/common_hello.h"
#include "common/rdma/common_map_file_with_signature_check.h"
#include "common/rdma/common_conn.h"
#include "hash_client.h"
#include "nvm_cfg.h"
#include "nvm_errcode.h"
#include "nvm_table.h"
#include <librpma.h>
#include <vector>

namespace NVMDB {

// 计算 CRC32 校验值的函数
uint32_t CalculateCRC32(const char *data, size_t length)
{
    return crc32(0, reinterpret_cast<const unsigned char *>(data), length);
}

Transporter::Transporter(TableSpace *tableSpace, Table **table, TransType type, struct rpma_peer *peer)
    : m_tableSpace(tableSpace), tables(table), trans_type(type), peer(peer)
{
    trans_helper = new TransHelper(this);
}

Transporter::~Transporter()
{
    delete trans_helper;
}

int Transporter::PrepareTransData()
{
    int ret = 0;
    std::vector<TableSegMetaData> tableMetas = m_tableSpace->getTableSegMetaDatas();
    for (TableSegMetaData meta : tableMetas) {
        TableId tableId = meta.m_oid;
        if(Cfg::Instance().isIndexScatter() && (tableId == 16384 ||tableId == 16422)) {
            continue;
        }else {
            ret = PrepareDataForScale(tables[tableId]);
            {
                if (ret) {
                    LOG(WARNING) << "  PrepareDataForScale failed ";
                    return ret;
                }
            }
        }
    }
    ret = RegisterMappingItems();
    if (ret) {
        LOG(ERROR) << "  RegisterMappingItems failed ";
        return ret;
    }
    ret = RegisterTmpMasterMapItems();
    if (ret) {
        LOG(ERROR) << "  RegisterTmpMasterMapItems failed ";
        return ret;
    }
    return ret;
}

int Transporter::GetMrDescriptor(struct rpma_mr_local *mr, struct common_data *data)
{
    int ret = 0;
    size_t mr_desc_size;
    ret = rpma_mr_get_descriptor_size(mr, &mr_desc_size);
    if (ret) {
        // TODO
        LOG(INFO) << "  rpma_mr_get_descriptor_size failed ";
    }
    data->mr_desc_size = mr_desc_size;
    // 获取内存区域的描述符（类似与Key的作用）
    ret = rpma_mr_get_descriptor(mr, &data->descriptors[0]);
    if (ret) {
        // TODO
        LOG(INFO) << "  rpma_mr_get_descriptor failed ";
    }
    return ret;
}

int Transporter::GetWc(struct rpma_conn *conn)
{
    int ret = 0;
    struct ibv_wc wc;

    /* get the connection's main CQ */
    struct rpma_cq *cq = NULL;
    ret = rpma_conn_get_cq(conn, &cq);
    if (ret) {
        LOG(INFO) << "  rpma_conn_get_cq failed ";
    }

    /* wait for the completion to be ready */
    ret = rpma_cq_wait(cq);
    if (ret) {
        LOG(INFO) << "  rpma_cq_wait failed ";
    }

    ret = rpma_cq_get_wc(cq, 1, &wc, NULL);
    if (ret) {
        LOG(INFO) << "  rpma_cq_get_wc failed ";
    }

    if (wc.status != IBV_WC_SUCCESS) {
        ret = -1;
        (void)fprintf(stderr, "rpma_read() failed: %s\n", ibv_wc_status_str(wc.status));
        LOG(INFO) << "rpma_read() failed ";
    }

    if (wc.opcode != IBV_WC_RDMA_READ) {
        ret = -1;
        (void)fprintf(stderr, "unexpected wc.opcode value (%d != %d)\n", wc.opcode, IBV_WC_RDMA_READ);
        LOG(INFO) << "unexpected wc.opcode value ";
    }
    return ret;
}

int Transporter::RegisterMappingItems()
{
    int ret = 0;
    struct rpma_mr_local *mr = NULL;
    struct common_data data = {0};
    // LOG(INFO) << " MappingVecLength :" << trans_helper->GetMappingVecLength();
    if (trans_helper->GetMappingVecLength() > 0) {
        ret = trans_helper->GetMappingVecMR(peer, &mr);
        if (mr != NULL) {
            ret = GetMrDescriptor(mr, &data);
        } else {
            ret = -1;
            LOG(INFO) << "  GetSegmentMRBySegmentId failed ";
        }

        data.data_offset = 0;
        data.data_length = trans_helper->GetMappingVecLength() * sizeof(MappingItem);
        trans_items.emplace_back(TransItemType::MappingTable, 0, 0, data);
    }

    return ret;
}

int Transporter::RegisterTmpMasterMapItems()
{
    int ret = 0;
    struct rpma_mr_local *mr = NULL;
    struct common_data data = {0};
    int vec_length = trans_helper->GetTmpMasterMapVecLength();
    // LOG(INFO) << " TmpMasterMapVecLength :" << vec_length;
    if (vec_length > 0) {
        ret = trans_helper->GetTmpMasterMapVecMR(peer, &mr);
        if (mr != NULL) {
            ret = GetMrDescriptor(mr, &data);
        } else {
            ret = -1;
            LOG(INFO) << "  GetSegmentMRBySegmentId failed ";
        }

        data.data_offset = 0;
        data.data_length = vec_length * sizeof(MappingItem);
        trans_items.emplace_back(TransItemType::TmpMasterMappingTable, 0, 0, data);
    }

    return ret;
}


int Transporter::ReceiveMappingItems(TransItem &MappingItems, struct rpma_conn *conn)
{
    int ret = 0;
    // TODO get segment MR by segmentID
    struct common_data *src_data = &MappingItems.getRpmaData();
    struct rpma_mr_local *dst_mr = NULL;
    if (src_data->data_length <= 0) {
        LOG(INFO) << "  ReceiveMappingItems map_vec empty";
    } else {
        int map_vec_size = src_data->data_length / sizeof(MappingItem);
        // LOG(INFO) << "  ReceiveMappingItems map_vec size " << map_vec_size;
        trans_helper->ResizeMappingVec(map_vec_size);
        ret = trans_helper->GetMappingVecMR(peer, &dst_mr);
        if (dst_mr == NULL) {
            ret = -1;
            LOG(INFO) << "  ReceiveMappingItems GetMappingVecMR failed ";
        }

        struct rpma_mr_remote *src_mr = NULL;

        ret = rpma_mr_remote_from_descriptor(&src_data->descriptors[0], src_data->mr_desc_size, &src_mr);
        if (ret) {
            // TODO
            LOG(INFO) << "  ReceiveMappingItems rpma_mr_remote_from_descriptor failed ";
        }

        ret = rpma_read(conn, dst_mr, 0, src_mr, src_data->data_offset, src_data->data_length, RPMA_F_COMPLETION_ALWAYS,
                        NULL);
        if (ret) {
            // TODO
            LOG(INFO) << "  ReceiveMappingItems rpma_read failed ";
        }
        ret = GetWc(conn);
        if (ret) {
            LOG(INFO) << "  ReceiveMappingItems GetWc failed ";
        }

        ret = rpma_mr_remote_delete(&src_mr);
        if (ret) {
            LOG(INFO) << "  ReceiveMappingItems rpma_mr_remote_delete failed ";
        }
    }
    return ret;
}

int Transporter::ReceiveTmpMasterMappingItems(TransItem &eTmpMasterMappingItems, struct rpma_conn *conn)
{
    int ret = 0;
    // TODO get segment MR by segmentID
    struct common_data *src_data = &eTmpMasterMappingItems.getRpmaData();
    struct rpma_mr_local *dst_mr = NULL;
    if (src_data->data_length <= 0) {
        LOG(INFO) << "  ReceiveTmpMasterMappingItems map_vec empty";
    } else {
        int map_vec_size = src_data->data_length / sizeof(MappingItem);
        // LOG(INFO) << "  ReceiveTmpMasterMappingItems map_vec size " << map_vec_size;
        trans_helper->ResizeTmpMasterMapVec(map_vec_size);
        ret = trans_helper->GetTmpMasterMapVecMR(peer, &dst_mr);
        if (dst_mr == NULL) {
            ret = -1;
            LOG(INFO) << "  ReceiveTmpMasterMappingItems GetMappingVecMR failed ";
        }

        struct rpma_mr_remote *src_mr = NULL;

        ret = rpma_mr_remote_from_descriptor(&src_data->descriptors[0], src_data->mr_desc_size, &src_mr);
        if (ret) {
            // TODO
            LOG(INFO) << "  ReceiveTmpMasterMappingItems rpma_mr_remote_from_descriptor failed ";
        }

        ret = rpma_read(conn, dst_mr, 0, src_mr, src_data->data_offset, src_data->data_length, RPMA_F_COMPLETION_ALWAYS,
                        NULL);
        if (ret) {
            // TODO
            LOG(INFO) << "  ReceiveTmpMasterMappingItems rpma_read failed ";
        }
        ret = GetWc(conn);
        if (ret) {
            LOG(INFO) << "  ReceiveTmpMasterMappingItems GetWc failed ";
        }

        ret = rpma_mr_remote_delete(&src_mr);
        if (ret) {
            LOG(INFO) << "  ReceiveTmpMasterMappingItems rpma_mr_remote_delete failed ";
        }
    }
    return ret;
}
int Transporter::InsertTmpMasterMappingItems()
{
    int ret = 0;
    ret = trans_helper->InsertTmpMasterMap(map_mgr);
    return ret;
}

int Transporter::DeleteTmpMasterMappingItems()
{
    int ret = 0;
    ret = trans_helper->DeleteTmpMasterMap(map_mgr);
    return ret;
}

int Transporter::InsertMappingItems()
{
    int ret = 0;
    ret = trans_helper->InsertMappingTable(map_mgr);
    return ret;
}

int Transporter::DeleteMappingItems()
{
    int ret = 0;
    ret = trans_helper->DeleteMappingTable(map_mgr);
    return ret;
}

int Transporter::RegisterTransItems(struct rpma_conn_private_data &pdata, struct common_data &data)
{
    int ret = 0;
    /* register the memory */
    if (trans_items.empty()) {
        LOG(WARNING) << "  trans_items is empty。应该是要有数据的";
    } else {
        ret = rpma_mr_reg(peer, trans_items.data(), trans_items.size() * sizeof(TransItem), RPMA_MR_USAGE_READ_SRC,
                          &trans_items_mr);
        if (ret) {
            // TODO
            LOG(INFO) << "  RegisterTransItems rpma_mr_reg failed ";
        }
        ret = GetMrDescriptor(trans_items_mr, &data);
        if (ret) {
            // TODO
            LOG(INFO) << "  RegisterTransItems GetMrDescriptor failed ";
        }
    }
    data.data_offset = 0;
    data.data_length = trans_items.size() * sizeof(TransItem);
    pdata.ptr = &data;
    pdata.len = sizeof(struct common_data);
    return ret;
}

int Transporter::ReceiveTransItems(struct rpma_conn *conn,int &extent_item_size)
{
    int ret = 0;
    struct rpma_mr_remote *src_mr = NULL;

    struct rpma_conn_private_data pdata;
    ret = rpma_conn_get_private_data(conn, &pdata);
    if (ret != 0 || pdata.len < sizeof(struct common_data)) {
        // TODO
        LOG(INFO) << "  ReceiveTransItems rpma_conn_get_private_data failed ";
    }

    struct common_data *src_data = (struct common_data *)pdata.ptr;

    if (src_data->data_length <= 0) {
        LOG(INFO) << "  ReceiveTransItems src trans_items empty";
    } else {
        ret = rpma_mr_remote_from_descriptor(&src_data->descriptors[0], src_data->mr_desc_size, &src_mr);
        if (ret) {
            // TODO
            LOG(INFO) << "  ReceiveTransItems rpma_mr_remote_from_descriptor failed ";
        }

        trans_items.resize(src_data->data_length / sizeof(TransItem));
        ret = rpma_mr_reg(peer, trans_items.data(), src_data->data_length, RPMA_MR_USAGE_READ_DST, &trans_items_mr);
        if (ret) {
            // TODO
            LOG(INFO) << "  ReceiveTransItems rpma_mr_reg failed ";
        }
        ret = rpma_read(conn, trans_items_mr, 0, src_mr, src_data->data_offset, src_data->data_length,
                        RPMA_F_COMPLETION_ALWAYS, NULL);
        if (ret) {
            LOG(INFO) << "  ReceiveTransItems rpma_read failed ";
        }
        ret = GetWc(conn);
        if (ret) {
            LOG(INFO) << "  ReceiveTransItems GetWc failed ";
        }
        LOG(INFO) << "  ReceiveTransItems trans_items size " << trans_items.size();
        int nvmextent_item_size = 0;
        for (auto item : trans_items) {
            if (item.getItemType() == TransItemType::NVMExtent) {
                nvmextent_item_size++;
            }
        }
        LOG(INFO) << "  ReceiveTransItems nvmextent_item_size size " << nvmextent_item_size;
        extent_item_size = nvmextent_item_size;

        ret = rpma_mr_remote_delete(&src_mr);
        if (ret) {
            LOG(INFO) << "  ReceiveTransItems rpma_mr_remote_delete failed ";
        }
    }

    return ret;
}

uint32 Transporter::GetSegmentIdByPageID(LogicFile *logicFile, uint32 globalPageId)
{
    auto pagesPerSegment = logicFile->getPagesPerSegment();
    uint32 segmentId = globalPageId / pagesPerSegment;
    return segmentId;
}

uint32 Transporter::GetPageIdByExtentId(TableId tableID, uint32 ExtentID)
{
    RowIdMap *rowIdMap = tables[tableID]->m_rowIdMap;
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    uint32 pageID = 0;
    if (rowIdmgr->GetPageIdByExtentId(ExtentID, &pageID)) {
        return pageID;
    }
    return NVMInvalidPageId;
}

int Transporter::PrepareOneExtentByExtentID(Table *table, uint32 ExtentID)
{
    int ret = 0;

    RowIdMap *rowIdMap = table->m_rowIdMap;
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    LogicFile logicFile = m_tableSpace->getLogicFile();

    bool in_nvm = true;
    if (!in_nvm) {
        // TODO 通过TbaleID和extentID拉起Extent到NVM中
    }

    uint32 globalPageId = GetPageIdByExtentId(table->Id(), ExtentID);
    if (globalPageId == NVMInvalidPageId) {
        LOG(INFO) << "  PrepareOneExtentByExtentID GetPageIdByExtentId failed ";
        DCHECK(false);
    }
    DCHECK(globalPageId != NVMInvalidPageId);

    uint32 segmentId = GetSegmentIdByPageID(&logicFile, globalPageId);
    struct rpma_mr_local *mr = NULL;
    ret = trans_helper->GetSegmentMRBySegmentId(peer, &mr, segmentId, &logicFile);
    struct common_data data = {0};

    if (mr != NULL) {
        ret = GetMrDescriptor(mr, &data);
    } else {
        ret = -1;
        LOG(INFO) << "  GetSegmentMRBySegmentId failed ";
    }
    DCHECK(mr != NULL);

    // 保留验证一下
    char *ExtentAddr = m_tableSpace->getNvmAddrByPageId(globalPageId);
    char *ExtentDataAddr = (char *)GetExtentAddr(ExtentAddr);
    auto *SegmentAddr = logicFile.nvmAddrFromSegmentId_pub(segmentId);
    uint64_t data_offset_temp = (reinterpret_cast<uint64_t>(ExtentDataAddr) - reinterpret_cast<uint64_t>(SegmentAddr));

    data.data_offset = rowIdmgr->getExtentOffsetInSegment(ExtentID);
    data.data_length = GetExtentSize(HEAP_EXTENT_SIZE);

    if (data_offset_temp != data.data_offset) {
        LOG(INFO) << "  PrepareOneExtentByExtentID data_offset_temp != data.data_offset ";
        DCHECK(false);
    }
    // 计算传输前的 CRC32 校验值
    uint32_t crc_before = CalculateCRC32(static_cast<char *>(SegmentAddr) + data.data_offset, data.data_length);


    trans_items.emplace_back(TransItemType::NVMExtent, table->Id(), ExtentID, data, crc_before);
    return ret;
}

int Transporter::PrepareMappingItemsByExtentID(Table *table, uint32 ExtentID)
{
    int ret = 0;
    TableId table_id = table->Id();
    // std::map<RowId,RowId> map_items;
    std::vector<std::pair<RowId, RowId>> temp_map_items = map_mgr->deleteExtent(table_id, ExtentID, false);

    for (const auto &p : temp_map_items) {
        // 同时也是临时映射表A1类
        trans_helper->AddMappingItem(table_id, p.first, p.second);
        // LOG(INFO) << "AddMappingItem " << "table:" << table_id << " logical :" << p.first << " physical :" << p.second;
    }
    return ret;
}

int Transporter::PrepareLockItemsByExtentID(Table *table, uint32 ExtentID)
{
    int ret = 0;
    return ret;
}

// std::string GetNodePhyIpByExtentID(uint32 ExtentId)
// {
//     return "10.0.0.3";
// }

bool Transporter::TryLockTargetExtent(const std::vector<uint32> &target_extent_ids, Table *table,
                                      const std::vector<uint32> &next_extent_ids)
{
    std::atomic<bool> success(true);  // 初始为true，false则上锁失败
    // 使用unordered_set来存储next_extent_ids以便快速查找
    // std::unordered_set<uint32> next_extent_ids_set(next_extent_ids.begin(), next_extent_ids.end());
    int target_extent_size = target_extent_ids.size();
    // 创建一个局部变量来存储不在next_extent_ids中的target_extent_ids
    // std::vector<uint32> filtered_target_extent_ids;

    // LOG(INFO) << "  target_extent_ids size: " << target_extent_size;
    // filtered_target_extent_ids.reserve(target_extent_size);
    // for (const auto &ExtentID : target_extent_ids) {
    //     if (next_extent_ids_set.find(ExtentID) == next_extent_ids_set.end()) {
    //         filtered_target_extent_ids.push_back(ExtentID);
    //     }
    // }
    // int filter_target_extent_size = filtered_target_extent_ids.size();
    auto hardware = std::thread::hardware_concurrency() / 3;
    size_t thread_count = hardware > target_extent_size ? target_extent_size : hardware;
    // LOG(INFO) << "Start locking target extents, count: " << target_extent_size;
    if (thread_count > 0) {
        auto threadPoolLight = std::make_unique<util::thread_pool_light>(thread_count);
        moodycamel::LightweightSemaphore semaphore(0, 0);
        auto threadFunc = [&](int idxStart, int idxEnd) {
            // LOG(INFO) << "Start: " << idxStart << ", End: " << idxEnd;
            for (int i = idxStart; i < idxEnd; i++) {
                if (!success.load()) {
                    break;
                }
                uint32 ExtentID = target_extent_ids[i];
                // if (std::find(next_extent_ids.begin(), next_extent_ids.end(), ExtentID) == next_extent_ids.end()) {
                //    LOG(INFO) << "  before EX_Lock  TableID = " << table->Id() << " extentID = " << ExtentID;
                if (!EX_Lock(table->Id(), ExtentID, Lock::EXType::MIGRATION)) {
                    LOG(INFO) << "  PrepareOneExtentByExtentID EX_Lock failed TableID = " << table->Id()
                              << " extentID = " << ExtentID;
                    success.store(false);
                }
                //    LOG(INFO) << "  after EX_Lock  TableID = " << table->Id() << " extentID = " << ExtentID;
                // }
            }
            semaphore.signal();
        };
        threadPoolLight->push_loop(0, target_extent_size, threadFunc);
        for (auto i = threadPoolLight->get_thread_count(); i > 0; i -= (int)semaphore.waitMany((ssize_t)i))
            ;
        threadPoolLight.reset(nullptr);
    }
    // if (success.load()) {
    //     LOG(INFO) << "Finish locking target extents";
    // } else {
    //     LOG(WARNING) << "locking target extents failed";
    // }
    return success.load();
}

bool Transporter::TryLockTargetExtentSingleThread(const std::vector<uint32> &target_extent_ids, Table *table,
                                                  const std::vector<uint32> &next_extent_ids)
{
    int target_extent_size = target_extent_ids.size();
    bool success(true);  // 初始为true，false则上锁失败
    LOG(INFO) << "Start locking target extents, count: " << target_extent_size;
    for (auto ExtentID : target_extent_ids) {
        if (!success) {
            break;
        }
        if (std::find(next_extent_ids.begin(), next_extent_ids.end(), ExtentID) == next_extent_ids.end()) {
            LOG(INFO) << "  before EX_Lock  TableID = " << table->Id() << " extentID = " << ExtentID;
            if (!EX_Lock(table->Id(), ExtentID, Lock::EXType::MIGRATION)) {
                LOG(INFO) << "  PrepareOneExtentByExtentID EX_Lock failed TableID = " << table->Id()
                          << " extentID = " << ExtentID;
                success = false;
            }
            LOG(INFO) << "  after EX_Lock  TableID = " << table->Id() << " extentID = " << ExtentID;
        }
    }
    if (success) {
        LOG(INFO) << "Finish locking target extents";
    } else {
        LOG(WARNING) << " locking target extents failed";
    }

    return success;
}
void Transporter::PrepareTransItemForRollBack(const std::vector<uint32> &target_extent_ids, Table *table,
                                              const std::vector<uint32> &next_extent_ids,
                                              const std::vector<bool> &in_target)
{
    // PrepareTransItemForRollBack
    for (const uint32 &ExtentId : target_extent_ids) {
        if (NVMPageIdIsValid((GetPageIdByExtentId(table->Id(), ExtentId)))) {
            LOG(INFO) << " begin prepare ExtentId" << ExtentId;
            if (trans_type == TransType::TransScaleOut || trans_type == TransType::TransScaleDown) {
                TransItem extent_item;
                extent_item.setItemType(TransItemType::NVMExtent);
                extent_item.setExtentId(ExtentId);
                extent_item.setTableId(table->Id());
                trans_items.emplace_back(extent_item);
            }
        } else {
            LOG(WARNING) << "  NVM页不有效 tID: " << table->Id() << " eID" << ExtentId;
        }
    }
    for (int i = 0; i < next_extent_ids.size(); i++) {
        if (!in_target[i]) {
            TransItem fake_extent_item;
            fake_extent_item.setItemType(TransItemType::FakeExtent);
            fake_extent_item.setExtentId(next_extent_ids[i]);
            fake_extent_item.setTableId(table->Id());
            trans_items.emplace_back(fake_extent_item);
        }
    }
}
void Transporter::PrepareTransItemForRollBack(Table *table, const std::vector<uint32> &next_extent_ids)
{
    // PrepareTransItemForRollBack
    for (int i = 0; i < next_extent_ids.size(); i++) {
        TransItem fake_extent_item;
        fake_extent_item.setItemType(TransItemType::FakeExtent);
        fake_extent_item.setExtentId(next_extent_ids[i]);
        fake_extent_item.setTableId(table->Id());
        trans_items.emplace_back(fake_extent_item);
    }
}
int Transporter::PrepareDataForScale(Table *table)
{
    int ret = 0;
    TableId tableID = table->Id();
    RowIdMap *rowIdMap = table->m_rowIdMap;
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    uint32 MaxRowID = rowIdMap->getUpperRowId();
    uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    uint32 MaxExtentID = (MaxRowID / tuplesPerExtent) - 1;
    // HashClient hash_client;
    // uint32 *extentIds = rowIdmgr->GetLeafPageExtentIds();

    // TODO 避免扩缩容时往新的extent中加数据
    // auto vec_store = rowIdMap->getVecStore();
    std::vector<uint32> next_extent_ids;

    // for (auto next_extent_id : next_extent_ids) {
    //     if (!EX_Lock(table->Id(), next_extent_id, Lock::EXType::MIGRATION)) {
    //         LOG(INFO) << "  PrepareOneExtentByExtentID EX_Lock failed TableID = " << table->Id()
    //                   << " extentID = " << next_extent_id;
    //         LOG(WARNING) << " EX_Lock next_extent_id failed begin PrepareTransItemForRollBack ";
    //         PrepareTransItemForRollBack(table, next_extent_ids);
    //         return -1;
    //     } else {
    //         LOG(INFO) << "  after EX_Lock  TableID = " << table->Id() << " extentID = " << next_extent_id;
    //     }
    // }

    std::vector<uint32> all_extent_ids;
    for (uint32 ExtentId = 0; ExtentId <= MaxExtentID; ExtentId++) {
        if (NVMPageIdIsValid((GetPageIdByExtentId(tableID, ExtentId)))) {
            all_extent_ids.emplace_back(ExtentId);
        }
    }
    // LOG(INFO) << " all_extent_ids size " << all_extent_ids.size();

    // std::vector<std::string> trans_change_ips;
    // if(trans_type == TransType::TransScaleOut){
    //     trans_change_ips.emplace_back(other_node_ip);
    // } else
    // {
    //     trans_change_ips = all_change_ips;
    // }

    uint16_t type = trans_type == TransType::TransScaleOut ? 1 : 2;

    // HashClient::instance().print_hashmap();
    // for (const auto change_ip : all_change_ips) {
    //     LOG(INFO) << " change_ip " << change_ip;
    // }
    // LOG(INFO) << " tableID " << tableID;
    // for (const uint32 &ExtentId : all_extent_ids) {
    //     LOG(INFO) << " all_extent_ids " << ExtentId;
    // }
    // LOG(INFO) << " type " << type;
    // LOG(INFO) << " other_node_ip " << other_node_ip;
    auto changed_ips = HashClient::instance().get_changed_ips(type, all_change_ips);
    std::vector<uint32> target_extent_ids =
        HashClient::instance().GetScaleIndex(changed_ips, tableID, all_extent_ids, other_node_ip);

    // std::vector<bool> in_target(next_extent_ids.size(), false);
    // for (const uint32 &ExtentId : target_extent_ids) {
    //     LOG(INFO) << " target ExtentId" << ExtentId;
    // }
    // LOG(INFO) << " target_extent_ids size " << target_extent_ids.size();

    // for (int i = 0; i < in_target.size(); i++) {
    //     if (std::find(target_extent_ids.begin(), target_extent_ids.end(), next_extent_ids[i]) !=
    //         target_extent_ids.end()) {
    //         in_target[i] = true;
    //     }
    // }

// #ifdef ENABLE_MULTI_LOCK
//     if (!TryLockTargetExtent(target_extent_ids, table, next_extent_ids)) {
//         LOG(WARNING) << " TryLockTargetExtent failed begin PrepareTransItemForRollBack ";
//         PrepareTransItemForRollBack(target_extent_ids, table, next_extent_ids, in_target);
//         return -1;
//     }
// #else
//     if (!TryLockTargetExtentSingleThread(target_extent_ids, table, next_extent_ids)) {
//         // TODO 加锁超时
//         DCHECK(false);
//     }
// #endif

    for (const uint32 &ExtentId : target_extent_ids) {
        if (NVMPageIdIsValid((GetPageIdByExtentId(tableID, ExtentId)))) {
            // LOG(INFO) << " begin prepare ExtentId" << ExtentId;
            if (trans_type == TransType::TransScaleOut || trans_type == TransType::TransScaleDown) {

                // std::string ip = HashClient::instance().GetIndex(table->Id(),ExtentId);
                // LOG(INFO) << "  GetIndex ExtentId = " << ExtentId<< " ip= " << ip;
                // if(ip.compare(other_node_ip) == 0)
                // {
                if (0 != (ret = PrepareOneExtentByExtentID(table, ExtentId))) {
                    LOG(INFO) << "  PrepareOneExtentByExtentID " << ExtentId << "failed";
                } else if (0 != (ret = PrepareMappingItemsByExtentID(table, ExtentId))) {
                    LOG(INFO) << "  PrepareMappingItemsByExtentID " << ExtentId << "failed";
                } 
                // else if (0 != (ret = PrepareLockItemsByExtentID(table, ExtentId))) {
                //     LOG(INFO) << "  PrepareLockItemsByExtentID " << ExtentId << "failed";
                // }

                // for(RowId rowid = tuplesPerExtent * ExtentId ; rowid < tuplesPerExtent * (ExtentId + 1); rowid++)
                // {
                //     ret = PrepareMappingItem(table,rowid);
                //     ret = PrepareLockItem(table,rowid);
                // }
                // }
            }
            // else if(trans_type == TransType::TransScaleDown) //弹性缩
            // {
            //     if(GetNodePhyIpByExtentID(ExtentId).compare(other_node_ip) == 0 || true)
            //     {
            //         ret = PrepareOneExtentByExtentID(table, ExtentId);

            //         for(RowId rowid = tuplesPerExtent * ExtentId ; rowid < tuplesPerExtent * (ExtentId + 1); rowid++)
            //         {
            //             ret = PrepareMappingItem(table,rowid);
            //             ret = PrepareLockItem(table,rowid);
            //         }
            //     }
            //     else
            //     {
            //         return -1; //if TransScaleDown, ExtentHashKey should be < NewNodeHashKey
            //     }
            // }
        } else {
            LOG(WARNING) << "  NVM页不有效 tID: " << tableID << " eID" << ExtentId;
        }
    }

    // for (int i = 0; i < next_extent_ids.size(); i++) {
    //     if (!in_target[i]) {
    //         TransItem fake_extent_item;
    //         fake_extent_item.setItemType(TransItemType::FakeExtent);
    //         fake_extent_item.setExtentId(next_extent_ids[i]);
    //         fake_extent_item.setTableId(table->Id());
    //         trans_items.emplace_back(fake_extent_item);
    //     }
    // }

    // 增加 临时映射表
    if (PrepareTmpMasterMapItems(table)) {
        LOG(ERROR) << "PrepareTmpMasterMapItems failed";
    }

    return ret;
}

int Transporter::PrepareTmpMasterMapItems(Table *table)
{
    int ret = 0;
    RowIdMap *rowIdMap = table->m_rowIdMap;
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    // 读时避免存在修改
    auto changed_ips = HashClient::instance().get_changed_ips((uint16_t)trans_type, all_change_ips);
    for (auto it : table->distTable->tmpMasterMap) {
        uint32 LogicalExtentID = it.first / tuplesPerExtent;
        // 可能既是A2类 也是B1类 (logical属于A2 但physical属于B1)
        // if (HashClient::instance().GetIndex(table->Id(), LogicalExtentID) != Cfg::Instance().RdmaIp()) {
            uint32 PhysicalExtentID = it.second / tuplesPerExtent;
            if (HashClient::instance().CheckIfExtentInSpecifyNode(changed_ips, other_node_ip,
                                                                  table->Id(), PhysicalExtentID)) {
                // 即临时映射表B1类
                trans_helper->AddTmpMasterMapItem(table->Id(), it.first, it.second);
                // LOG(INFO) << "AdddTmpMasterMap" << "table:" << table->Id() << " logical :" << it.first
                //           << " physical :" << it.second;
                // finish delete TmpMasterMapItems时对first释放tuple节点锁
            } else {
                // 即临时映射表B2类 也可能要删
                // LOG(INFO) << "B2 " << "table:" << table->Id() << " logical :" << it.first << " physical :" << it.second;
            }
        // }
    }
    return ret;
}
int Transporter::ReceiveTransData(struct rpma_conn *conn)
{
    int ret = 0;
    for (auto item_iter = trans_items.begin(); item_iter != trans_items.end(); item_iter++) {
        switch (item_iter->getItemType()) {
            case TransItemType::NVMExtent: {
                if (0 != (ret = ReceiveOneExtent((*item_iter), conn))) {
                    LOG(ERROR) << "  ReceiveOneExtent  failed ";
                }
                break;
            }
            case TransItemType::MappingTable: {
                // 开始计时
                LOG(INFO) << "DST FROM :" << getOtherNodeIp().c_str() << " 接收Map Begin" ;
                auto start_time = std::chrono::high_resolution_clock::now();
                if (0 != (ret = ReceiveMappingItems((*item_iter), conn))) {
                    LOG(ERROR) << "  ReceiveMappingItems  failed ";
                } else if (0 != (ret = InsertMappingItems())) {
                    LOG(ERROR) << "  InsertMappingItems  failed ";
                }
                // 结束计时
                auto end_time = std::chrono::high_resolution_clock::now();
                auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
                LOG(INFO) << "DST FROM :" << getOtherNodeIp().c_str() << " 接收Map: " << duration << " 毫秒";
                break;
            }
            case TransItemType::TmpMasterMappingTable: {
                // 开始计时
                LOG(INFO) << "DST FROM :" << getOtherNodeIp().c_str() << " 接收TmpMasterMap Begin" ;
                auto start_time = std::chrono::high_resolution_clock::now();
                if (0 != (ret = ReceiveTmpMasterMappingItems((*item_iter), conn))) {
                    LOG(ERROR) << "  ReceiveTmpMasterMappingItems  failed ";
                } else if (0 != (ret = InsertTmpMasterMappingItems())) {
                    LOG(ERROR) << "  InsertTmpMasterMappingItems  failed ";
                }
                 // 结束计时
                 auto end_time = std::chrono::high_resolution_clock::now();
                 auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
                 LOG(INFO) << "DST FROM :" << getOtherNodeIp().c_str() << " 接收TmpMasterMap: " << duration << " 毫秒";
                break;
            }
            case TransItemType::InvalidType:
            default: {
                break;
            }
        }
    }
    return ret;
}

int Transporter::ReceiveOneExtent(TransItem &ExtentItem, struct rpma_conn *conn)
{
    int ret = 0;
    TableId tableID = ExtentItem.getTableId();
    uint32 ExtentID = ExtentItem.getExtentId();
    RowIdMap *rowIdMap = tables[tableID]->m_rowIdMap;
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    if (!rowIdmgr->reclaim(
            [](char *nvmData, size_t size, TableId tableId, uint32_t ssd_offset) -> bool { return true; }, ExtentID,
            tableID, true)) {
        LOG(INFO) << "  ReceiveOneExtent reclaim failed ";
        DCHECK(false);
    }
    LogicFile logicFile = m_tableSpace->getLogicFile();
    uint32 ExtentGlobalPageId = GetPageIdByExtentId(tableID, ExtentID);
    if (ExtentGlobalPageId == NVMInvalidPageId) {
        LOG(INFO) << "  ReceiveOneExtent GetPageIdByExtentId failed ";
        DCHECK(false);
    }
    DCHECK(ExtentGlobalPageId != NVMInvalidPageId);
    uint32 segmentId = GetSegmentIdByPageID(&logicFile, ExtentGlobalPageId);
    struct rpma_mr_local *dst_mr = NULL;
    ret = trans_helper->GetSegmentMRBySegmentId(peer, &dst_mr, segmentId, &logicFile);

    if (dst_mr == NULL) {
        ret = -1;
        LOG(INFO) << "  ReceiveOneExtent GetSegmentMRBySegmentId failed ";
    }
    DCHECK(dst_mr != NULL);

    struct rpma_mr_remote *src_mr = NULL;
    struct common_data *src_data = &ExtentItem.getRpmaData();
    // TODO 不一定每次都读MR 可优化
    ret = rpma_mr_remote_from_descriptor(&src_data->descriptors[0], src_data->mr_desc_size, &src_mr);
    if (ret) {
        LOG(INFO) << "  ReceiveOneExtent ReceiveOneExtent failed ";
        DCHECK(false);
    }

    // 保留验证一下
    char *ExtentAddr = m_tableSpace->getNvmAddrByPageId(ExtentGlobalPageId);
    char *ExtentDataAddr = (char *)GetExtentAddr(ExtentAddr);
    auto *SegmentAddr = logicFile.nvmAddrFromSegmentId_pub(segmentId);
    uint64_t data_offset_temp = (reinterpret_cast<uint64_t>(ExtentDataAddr) - reinterpret_cast<uint64_t>(SegmentAddr));

    uint64_t data_offset = rowIdmgr->getExtentOffsetInSegment(ExtentID);

    if (data_offset_temp != data_offset) {
        LOG(INFO) << "  ReceiveOneExtent data_offset_temp != data_offset";
        DCHECK(false);
    }
    if (src_data->data_length != GetExtentSize(HEAP_EXTENT_SIZE)) {
        LOG(INFO) << "  ReceiveOneExtent src_data->data_length != GetExtentSize(HEAP_EXTENT_SIZE) ";
        DCHECK(false);
    }

    ret = rpma_read(conn, dst_mr, data_offset, src_mr, src_data->data_offset, src_data->data_length,
                    RPMA_F_COMPLETION_ALWAYS, NULL);

    ret = pmem_msync(ExtentDataAddr, src_data->data_length);
    if (ret) {
        LOG(INFO) << "  pmem_msync failed ";
        DCHECK(false);
    }
    ret = pmem_deep_persist(ExtentDataAddr, src_data->data_length);
    if (ret) {
        LOG(INFO) << "  pmem_deep_persist failed ";
        DCHECK(false);
    }

    // LOG(INFO) << "rpma_read ExtentID= " << ExtentID;
    if (ret) {
        LOG(INFO) << "  ReceiveOneExtent rpma_read failed ";
        DCHECK(false);
    }
    ret = GetWc(conn);
    if (ret) {
        LOG(INFO) << "  ReceiveOneExtent GetWc failed ";
        DCHECK(false);
    }

    // 计算传输后的 CRC32 校验值
    uint32 crc_after = CalculateCRC32(static_cast<char *>(SegmentAddr) + data_offset, src_data->data_length);
    uint32 crc_before = ExtentItem.getCrc();
    if (crc_before != crc_after) {
        LOG(INFO) << "CRC32 after transmission: " << crc_after;
        LOG(INFO) << "CRC32 before transmission: " << crc_before;
        LOG(ERROR) << "Data corruption detected: CRC32 mismatch!";
        DCHECK(false);
    }
    // for(RowId row_id = rowIdmgr->BeginRowIdOfExtent(ExtentID); row_id < rowIdmgr->BeginRowIdOfExtent(ExtentID+1); row_id++)
    // {
    //     // 不判断真实数据是否在本地了
    //     RowIdMapEntry *rowEntry = rowIdMap->GetEntry(row_id, false); // 这里的rowID是逻辑的，而不是物理的entryID
    //     // char *nvm_addr = rowIdmgr->getNVMTupleByRowId(row_id, false);
    //     DCHECK(rowEntry!=nullptr);
    //     rowEntry->Init(nullptr);
    //     // 释放tuple 节点锁
    //     // if(!rowEntry->StryUnlock(tables[tableID])){
    //     //     LOG(ERROR) << "  StryUnlock failed " << " table id = " << tableID<< " rid = " << row_id;
    //     // }
    // }

    ret = rpma_mr_remote_delete(&src_mr);
    if (ret) {
        LOG(INFO) << "  ReceiveOneExtent rpma_mr_remote_delete failed ";
        DCHECK(false);
    }
    return ret;
}

// 仅仅删除NVM中的Extent，不包括对SSD Extent的操作 但是可以包括删除EvictedMap表项,删除Map映射表项
int Transporter::DeleteOneExtent(TransItem &ExtentItem)
{
    int ret = 0;
    TableId tableID = ExtentItem.getTableId();
    uint32 ExtentID = ExtentItem.getExtentId();
    // UnlockXExtent(tableID, ExtentID);
    // 不确定是否需要删除EntryAddr
    RowIdMap *rowIdMap = tables[tableID]->m_rowIdMap;
    // auto vecstore = rowIdMap->getVecStore();
    // vecstore->ClearCahe();
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    if (!rowIdmgr->evict(
            [](const char *data, size_t size, TableId tableId, uint32_t ssd_offset) -> bool { return true; }, ExtentID,
            tableID, true)) {
        LOG(INFO) << "  DeleteOneExtent evict failed tableID = " << tableID << " extentID = " << ExtentID;
        DCHECK(false);
    }
    // LOG(INFO) << "  Delete extent success ;tableID = " << tableID << " extentID = " << ExtentID;
    // try {
    //     EX_unLock(tableID, ExtentID);
    // } catch (const std::runtime_error &e) {
    //     LOG(WARNING) << "   EX_unLock  TableID = " << tableID << " extentID = " << ExtentID
    //                  << " 错误: " << e.what() << " 无锁 ";
    //     return -1;
    // }
    // for (RowId row_id = rowIdmgr->BeginRowIdOfExtent(ExtentID); row_id < rowIdmgr->BeginRowIdOfExtent(ExtentID + 1);
    //      row_id++) {
    //     // PRowIdAndVersion row_id_and_version = map_mgr->searchItem(tableID, row_id);
    //     // uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    //     // uint32 physicalExtentID = row_id_and_version.PRowId / tuplesPerExtent;
    //     // if (!row_id_and_version.isExistRoot ||
    //     //     (row_id_and_version.isExistRoot &&
    //     //      HashClient::instance().GetIndex(tableID, physicalExtentID) == Cfg::Instance().RdmaIp() &&
    //     //      !HashClient::instance().CheckIfExtentInSpecifyNode((uint32_t)trans_type, all_change_ips,
    //     //                                                         Cfg::Instance().RdmaIp(), tableID, physicalExtentID))) {
    //     //     RowIdMapEntry *rowEntry = rowIdMap->GetEntry(row_id, false);
    //     //     char *nvm_addr = rowIdmgr->getNVMTupleByRowId(row_id, false);
    //     //     DCHECK(rowEntry != nullptr);
    //     //     if (!rowEntry->StryUnlock(tables[tableID])) {
    //     //         LOG(ERROR) << "  StryUnlock failed " << " table id = " << tableID << " rid = " << row_id;
    //     //     }
    //     // }
    //     RowIdMapEntry *rowEntry = rowIdMap->GetEntry(row_id, false);
    //     DCHECK(rowEntry!=nullptr);
    //     // rowEntry->StryUnlock(tables[tableID],row_id);
    //     rowEntry->Init(nullptr);
    // }
    // 等于下面的逻辑
    // if (!row_id_and_version.isExistRoot) {
    //     // 释放tuple 节点锁
    //     RowIdMapEntry *rowEntry = rowIdMap->GetEntry(row_id, false);
    //     char *nvm_addr = rowIdmgr->getNVMTupleByRowId(row_id, false);
    //     DCHECK(rowEntry != nullptr);
    //     if (!rowEntry->StryUnlock(tables[tableID])) {
    //         LOG(ERROR) << "  StryUnlock failed " << " table id = " << tableID << " rid = " << row_id;
    //     }
    // } else {
    //     uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    //     uint32 physicalExtentID = row_id_and_version.PRowId / tuplesPerExtent;
    //     if (HashClient::instance().GetIndex(tableID, physicalExtentID) == Cfg::Instance().RdmaIp()) {
    //         if (HashClient::instance().CheckIfExtentInSpecifyNode(
    //                 (uint32_t)trans_type, all_change_ips, Cfg::Instance().RdmaIp(), tableID, physicalExtentID)) {
    //             RowIdMapEntry *rowEntry = rowIdMap->GetEntry(row_id, false);
    //             char *nvm_addr = rowIdmgr->getNVMTupleByRowId(row_id, false);
    //             DCHECK(rowEntry != nullptr);
    //             if (!rowEntry->StryUnlock(tables[tableID])) {
    //                 LOG(ERROR) << "  StryUnlock failed " << " table id = " << tableID << " rid = " << row_id;
    //             }
    //         }
    //     }
    // }

    // LOG(INFO) << "  after EX_unLock  TableID = " << tableID << " extentID = " << ExtentID;

    return ret;
}

int Transporter::RollBackOneExtent(TransItem &ExtentItem)
{
    int ret = 0;
    TableId tableID = ExtentItem.getTableId();
    uint32 ExtentID = ExtentItem.getExtentId();
    // UnlockXExtent(tableID, ExtentID);
    // 不确定是否需要删除EntryAddr
    RowIdMap *rowIdMap = tables[tableID]->m_rowIdMap;
    // auto vecstore = rowIdMap->getVecStore();
    // vecstore->ClearCahe();
    RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    LOG(INFO) << "   before evict  tableID = " << tableID << " extentID = " << ExtentID;
    if (!rowIdmgr->evict(
            [](const char *data, size_t size, TableId tableId, uint32_t ssd_offset) -> bool { return true; }, ExtentID,
            tableID, true)) {
        LOG(INFO) << "  DeleteOneExtent evict failed tableID = " << tableID << " extentID = " << ExtentID;
        DCHECK(false);
    }
    LOG(INFO) << "   after evict  tableID = " << tableID << " extentID = " << ExtentID;
    map_mgr->deleteExtent(tableID, ExtentID, true);
    LOG(INFO) << "   after  map_mgr->deleteExtent tableID = " << tableID << " extentID = " << ExtentID;
    return ret;
}

int Transporter::UnlockExtent(TransItem &ExtentItem)
{
    int ret = 0;
    TableId tableID = ExtentItem.getTableId();
    uint32 ExtentID = ExtentItem.getExtentId();
    LOG(INFO) << "  befroe  UnlockExtent EX_unLock  TableID = " << tableID << " extentID = " << ExtentID;

    try {
        EX_unLock(tableID, ExtentID);
    } catch (const std::runtime_error &e) {
        LOG(WARNING) << "   EX_unLock  TableID = " << tableID << " extentID = " << ExtentID
                     << " 错误: " << e.what() << " 无锁 ";
        return -1;
    }
    LOG(INFO) << "  after UnlockExtent EX_unLock  TableID = " << tableID << " extentID = " << ExtentID;
    return ret;
}

int Transporter::DeleteTransData()
{
    int ret = 0;
    // TODO  delete transitems
    for (auto item_iter = trans_items.begin(); item_iter != trans_items.end(); item_iter++) {
        switch (item_iter->getItemType()) {
            case TransItemType::NVMExtent: {
                ret = DeleteOneExtent((*item_iter));
                if (ret) {
                    LOG(INFO) << "  DeleteOneExtent failed ";
                    DCHECK(false);
                }
                break;
            }
            case NVMDB::TransItemType::FakeExtent: {
                ret = UnlockExtent((*item_iter));
                if (ret) {
                    LOG(INFO) << "  UnlockFakeExtent failed ";
                    DCHECK(false);
                }
                break;
            }
            
            case TransItemType::MappingTable: {
                // 开始计时
                LOG(INFO) << "SRC TO :" << getOtherNodeIp().c_str() << " 删除Map Begin" ;
                auto start_time = std::chrono::high_resolution_clock::now();
                ret = DeleteMappingItems();
                if (ret) {
                    LOG(INFO) << "  DeleteMappingItems failed ";
                    DCHECK(false);
                }
                // 结束计时
                auto end_time = std::chrono::high_resolution_clock::now();
                auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
                LOG(INFO) << "SRC TO :" << getOtherNodeIp().c_str() << " 删除Map: " << duration << " 毫秒";
                break;
            }
            case NVMDB::TransItemType::TmpMasterMappingTable: {
                // 开始计时
                LOG(INFO) << "SRC TO :" << getOtherNodeIp().c_str() << " trans删除部分TmpMasterMap Begin" ;
                auto start_time = std::chrono::high_resolution_clock::now();
                ret = DeleteTmpMasterMappingItems();
                if (ret) {
                    LOG(INFO) << "  DeleteTmpMasterMappingItems failed ";
                    DCHECK(false);
                }
                // 结束计时
                auto end_time = std::chrono::high_resolution_clock::now();
                auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
                LOG(INFO) << "SRC TO :" << getOtherNodeIp().c_str() << " trans删除部分TmpMasterMap: " << duration << " 毫秒";
                break;
            }

            case TransItemType::InvalidType:
            default: {
                break;
            }
        }
    }
    return ret;
}
int Transporter::SrcRollBack()
{
    int ret = 0;
    int temp_ret = 0;
    for (auto item_iter = trans_items.begin(); item_iter != trans_items.end(); item_iter++) {
        switch (item_iter->getItemType()) {
            case TransItemType::NVMExtent:
            case NVMDB::TransItemType::FakeExtent: {
                temp_ret = UnlockExtent((*item_iter));
                if (temp_ret == -1) {
                    // 此处有可能解锁失败，因为对所有target extent解锁，有可能有的还没上锁
                    LOG(INFO) << "  UnlockExtent failed ";
                    ret = -1;
                }
                break;
            }
            case TransItemType::MappingTable:
            case TransItemType::InvalidType:
            default: {
                break;
            }
        }
    }
    return ret;
}
int Transporter::DstRollBack()
{
    int ret = 0;
    for (auto item_iter = trans_items.begin(); item_iter != trans_items.end(); item_iter++) {
        switch (item_iter->getItemType()) {
            case TransItemType::NVMExtent: {
                ret = RollBackOneExtent((*item_iter));
                if (ret) {
                    LOG(INFO) << "  RollBackOneExtent failed ";
                    DCHECK(false);
                }
                break;
            }
            case TransItemType::MappingTable:
            // TODO: RollBackMappingItems
            case TransItemType::FakeExtent:
            case TransItemType::InvalidType:
            default: {
                break;
            }
        }
    }
    return ret;
}

void Transporter::destroy()
{
    int ret = 0;
    if (trans_items_mr != NULL) {
        ret = rpma_mr_dereg(&trans_items_mr);
        if (ret) {
            LOG(INFO) << "  destroy trans_items_mr rpma_mr_dereg failed ";
            DCHECK(false);
        }
    }
    std::vector<TransItem>().swap(trans_items);
    delete trans_helper;
    // return ;
}

}  // namespace NVMDB