#include <climits>
#include <iostream>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include "glog/logging.h"
#include "index/thread_pool.h"
#include "lock/interface.h"
#include "meta.pb.h"
#include <brpc/channel.h>
#include "meta_client.h"
#include <stdio.h>
#include <cstring>
#include <fstream>
#include <thread>
#include <chrono>

#include "nvm_cfg.h"
#include "nvm_init.h"
#include "nvm_access.h"
#include "nvmdb_thread.h"
#include "test_declare.h"
#include "common/scale/nvm_scale_mgr.h"
#include "common/scale/nvm_trans.h"
#include "mapping_table/TrieTree.h"
#include "heap/nvm_heap.h"
#include "common/nvm_types.h"
#include "heap/nvm_rowid_map.h"
#include "mapping_table/MappingTableManager.h"

#include <algorithm>
#include <boost/algorithm/string.hpp>

#define lwm_row_num 500
NVMDB::Table **tables_lwm;
NVMDB::ColumnDesc LwmColDesc[] = {InitColDesc(NVMDB::COL_TYPE_INT)};
NVMDB::TableDesc LwmDesc = {&LwmColDesc[0], sizeof(LwmColDesc) / sizeof(NVMDB::ColumnDesc)};
NVMDB::uint32 LowestRowId = UINT_MAX;

void func_lwm(void *msg, void *res)
{
    static_cast<RDMAMessage *>(res)->payload.data[0] = static_cast<RDMAMessage *>(msg)->payload.data[0] + 1;
}

int createIndex(NVMDB::Table *table)
{
    LOG(INFO) << "begin create index";
    int ret = 0;
    NVMDB::IndexColumnDesc *indexDesc;
    NVMDB::NVMIndex *index = nullptr;
    NVMDB::uint32 i = 0;
    NVMDB::uint32 colCount = 1;
    NVMDB::uint64 index_len = 1;
    do {
        if (unlikely(table == nullptr)) {
            ret = -1;
            break;
        }
        index = new (std::nothrow) NVMDB::NVMIndex(0);
        if (unlikely(index == nullptr)) {
            ret = -1;
            break;
        }
        indexDesc = NVMDB::IndexDescCreate(colCount);
        if (unlikely(indexDesc == nullptr)) {
            ret = -1;
            break;
        }
        if (unlikely(!index->SetNumTableFields(table->GetColCount()))) {
            ret = -1;
            break;
        }
        indexDesc[i].m_colId = 0;
        index->FillBitmap(0);
        i++;
        DCHECK(i == colCount);
        const auto *tabledesc = table->GetColDesc();
        InitIndexDesc(indexDesc, tabledesc, colCount, index_len);
        if (index_len > NVMDB::KEY_DATA_LENGTH) {
            ret = -1;
            goto CREATE_INDEX_OUT;
        }
        index->SetIndexDesc(indexDesc, colCount, index_len);
        table->AddIndex(index);
    } while (false);

CREATE_INDEX_OUT:
    if (ret != 0) {
        delete index;
        IndexDescDelete(indexDesc);
        LOG(INFO) << "create index failed";
    }

    return ret;
}
void initAndInsert(bool insertRows)
{
    NVMDB::enable_hash = true;
    g_connectionManager =
        Rdma::ConnectionManager::getInstance(NVMDB::Cfg::Instance().NodeId(), NVMDB::Cfg::Instance().RdmaIp().c_str(),
                                             NVMDB::Cfg::Instance().RdmaPort(), &func_lwm);
    // 与Meta进行连接
    LOG(INFO) << "cfg nodeid: " << NVMDB::Cfg::Instance().NodeId()
              << "rdmaip: " << NVMDB::Cfg::Instance().RdmaIp().c_str() << ":" << NVMDB::Cfg::Instance().RdmaPort();
    LOG(INFO) << "cfg nodeid: " << NVMDB::Cfg::Instance().NodeId()
              << ", rdmaip: " << NVMDB::Cfg::Instance().RdmaIp().c_str() << ":" << NVMDB::Cfg::Instance().RdmaPort();
    NVMDB::ClusterCfg clusterInfo = NVMDB::Cfg::Instance().ClusterInfo();
    for (const auto &pair : clusterInfo) {
        const NVMDB::NodeCfg &nodeCfg = pair.second;
        uint32_t nodeId = nodeCfg.m_nodeId;
        std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
        uint16_t rdmaPort = nodeCfg.m_rdmaCfg.m_rdmaPort;
        g_connectionManager->initWorker(nodeId, rdmaIp.c_str(), rdmaPort, 5);
        LOG(INFO) << "cluster add nodeid: " << nodeId << " rdmaip: " << rdmaIp.c_str() << ":" << rdmaPort;
    }
    HashClient &ins = HashClient::instance();
    ins.SetVirtualNodeNum(NVMDB::Cfg::Instance().RdmaIp(), 10);
    ins.AddPhysicalNode(NVMDB::Cfg::Instance().RdmaIp());
    for (const auto &pair : clusterInfo) {
        const NVMDB::NodeCfg &nodeCfg = pair.second;
        std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
        ins.SetVirtualNodeNum(rdmaIp, 10);
        ins.AddPhysicalNode(rdmaIp);
    }

    LOG(INFO) << "print_hashmap: ";
    HashClient::instance().print_hashmap();
    // 初始化配置
    NVMDB::g_dir_config = std::make_shared<NVMDB::DirectoryConfig>(NVMDB::Cfg::Instance().DirectoryPath(), true);
    NVMDB::InitGlobalVariables();
    // 初始化索引
    if(NVMDB::Cfg::Instance().isIndexScatter() || NVMDB::Cfg::Instance().HasIndex()){
        NVMDB::IndexBootstrap();
    }
    // 初始化线程池
    NVMDB::g_threadPool = std::make_shared<NVMDB::ThreadPool>(56, NVMDB::g_dir_config->size());
    Lock::Node::initNode(NVMDB::Cfg::Instance().NodeId(), std::string(NVMDB::Cfg::Instance().LockLogPath()));

    InitColumnDesc(LwmDesc.col_desc, LwmDesc.col_cnt, LwmDesc.row_len);

    NVMDB::InitDB(NVMDB::Cfg::Instance().DirectoryPath());
    NVMDB::InitThreadLocalVariables();

    tables_lwm = new NVMDB::Table *[1];
    tables_lwm[0] = new NVMDB::Table(0, LwmDesc);
    tables_lwm[0]->CreateSegment();

    int res = createIndex(tables_lwm[0]);
    if (res == 0) {
        LOG(INFO) << "createIndex success";
    }

    uint32_t table_ids[1];
    uint32_t tuple_counts[1];
    table_ids[0] = 0;
    NVMDB::RowIdMap *rowIdMap = tables_lwm[0]->m_rowIdMap;
    NVMDB::RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    NVMDB::uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    tuple_counts[0] = tuplesPerExtent;
    auto map_mgr = NVMDB::g_mappingTableManager;
    map_mgr->addMappingTable(table_ids[0], tuple_counts[0]);
    if (insertRows) {
        NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
        tx->Begin();

        NVMDB::RAMTuple tuple(LwmDesc.col_desc, LwmDesc.row_len);
        for (int i = 0; i < lwm_row_num; i++) {
            tuple.SetCol(0, (char *)&i);
            NVMDB::RowId rowId = HeapInsert(tx, tables_lwm[0], &tuple);
            if (rowId < LowestRowId) {
                LowestRowId = rowId;
            }
            LOG(INFO) << "rowId: " << rowId << "数值: " << i;
            // if (rowId % (lwm_row_num / 20) == 0) {
            //     uint64_t lrid = rowId;
            //     uint64_t prid = rowId + 100;
            //     map_mgr->insertItem(0, lrid, prid);
            // }
        }
        tx->Commit();
        LOG(INFO) << "insert rows:" << lwm_row_num;
    }
}
void search()
{
    std::cout << " table  " << 0 << " extent " << 2 << " belong " << HashClient::instance().GetIndex(0, 2) << "\n";
    auto tx = NVMDB::GetCurrentTxContext();
    tx->Begin();
    NVMDB::RAMTuple tuple(LwmDesc.col_desc, LwmDesc.row_len);
    int offset = LowestRowId;  // 58253;
    for (NVMDB::RowId fakerowid = 0; fakerowid < lwm_row_num; fakerowid++) {
        if (fakerowid % 100 == 0) {
            int realrowid = fakerowid + offset;
            NVMDB::HamStatus status = HeapRead(tx, tables_lwm[0], realrowid, &tuple);
            if (status == NVMDB::HamStatus::READ_ROW_NOT_USED) {
                LOG(WARNING) << "READ_ROW_NOT_USED at " << realrowid << "fake: " << fakerowid;
            }
            DCHECK(status == NVMDB::HamStatus::OK);
            int balance = 888;
            tuple.GetCol(0, (char *)&balance);
            LOG(INFO) << "结果 = " << balance;
        }
    }
    tx->Commit();
    LOG(INFO) << "search 提交";
}

void locktest()
{
    auto table = tables_lwm[0];
    NVMDB::TableId tableID = table->Id();
    NVMDB::RowIdMap *rowIdMap = table->m_rowIdMap;
    NVMDB::RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    NVMDB::uint32 MaxRowID = rowIdMap->getUpperRowId();
    NVMDB::uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    NVMDB::uint32 MaxExtentID = (MaxRowID / tuplesPerExtent) - 1;
    LOG(INFO) << "MaxRowID: " << MaxRowID << "MaxExtentID: " << MaxExtentID;
    std::vector<NVMDB::uint32> all_extent_ids;
    for (NVMDB::uint32 ExtentId = 0; ExtentId <= MaxExtentID; ExtentId++) {
        NVMDB::uint32 pageID = 0;
        if (rowIdmgr->GetPageIdByExtentId(ExtentId, &pageID)) {
            if (NVMDB::NVMPageIdIsValid(pageID)) {
                all_extent_ids.emplace_back(ExtentId);
                LOG(INFO) << "推入 ExtentId: " << ExtentId;
                // 我们只要第一个
                break;
            }
        }
    }
    auto res = EX_Lock(table->Id(), all_extent_ids[0], Lock::EXType::MIGRATION);
    if (res) {
        // 加锁成功
        LOG(INFO) << "为" << all_extent_ids[0] << "加 Extent X锁成功";
        NVMDB::RowIdMap *rowIdMap = table->m_rowIdMap;
        NVMDB::PRowIdAndVersion rowIdAndVersion = NVMDB::g_mappingTableManager->searchItem(table->Id(), LowestRowId);
        NVMDB::RowIdMapEntry *rowEntry = rowIdMap->GetEntry(LowestRowId, false, rowIdAndVersion.PRowId);
        LOG(INFO) << "试图为 rowid" << LowestRowId << "加 SLock...";
        // EX_unLock(table->Id(), all_extent_ids[0]);
        // 我们现在认为加锁失败的原因只是因为还在迁移中
        while (!rowEntry->SLock(table, LowestRowId, 0)) {
            // 加锁失败了。
            MetaClient client(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp());
        }
        LOG(INFO) << "为" << LowestRowId << "加 SLock成功";
    } else {
        LOG(WARNING) << "为" << all_extent_ids[0] << "加 Extent X锁失败";
    }
}

class ScaleteamTest : public ::testing::Test {
protected:
    void SetUp() override
    {}
    void TearDown() override
    {}
};

// ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.LockWithMetaTest
TEST_F(ScaleteamTest, LockWithMetaTest)
{
    FLAGS_logtostderr = true;
    LOG(INFO) << "cfg nodeid: " << NVMDB::Cfg::Instance().NodeId();
    if (NVMDB::Cfg::Instance().NodeId() == 0) {
        initAndInsert(true);
        search();
        // locktest();
    } else {
        initAndInsert(false);
        while(1) {
            std::this_thread::sleep_for(std::chrono::seconds(5));
        }
    }
    google::ShutdownGoogleLogging();
}