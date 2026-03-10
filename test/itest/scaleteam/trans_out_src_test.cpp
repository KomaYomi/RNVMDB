#include <iostream>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include "glog/logging.h"
#include "meta.pb.h"
#include <brpc/channel.h>
#include "meta_client.h"

#include <stdio.h>
#include <cstring>
#include <fstream>
#include <thread>
#include <chrono>

#include "lock/Message.h"
#include "lock/Thread.h"
#include "nvm_init.h"
#include "nvm_access.h"
#include "nvmdb_thread.h"
#include "test_declare.h"
#include "common/scale/nvm_scale_mgr.h"
#include "common/scale/nvm_trans.h"
#include "mapping_table/TrieTree.h"
#include "heap/nvm_heap.h"
#include "pindata/pin_node.h"
#include <random>
#include "transaction/transaction_handler.h"
#include "rdma/connection_manager.h"
#include "nvm_cfg.h"

#include <algorithm>
#include <boost/algorithm/string.hpp>

using meta::NodeLoadInfo;
using namespace NVMDB;

// DEFINE_string(input_b, "", "Input file");
// DEFINE_int32(num_threads_b, 1, "Number of threads");
#define row_num 500

NVMDB::Table **TransOutTables;
NVMDB::ColumnDesc TransOutColDesc[] = {InitColDesc(NVMDB::COL_TYPE_INT)};
NVMDB::TableDesc TransOutDesc = {&TransOutColDesc[0], sizeof(TransOutColDesc) / sizeof(NVMDB::ColumnDesc)};

void func_out_src(void *msg, void *res)
{
    static_cast<RDMAMessage *>(res)->payload.data[0] = static_cast<RDMAMessage *>(msg)->payload.data[0] + 1;
}
class TransOutSrc {

public:
    TransOutSrc(const char *dir) : dataDir(dir)
    {}

    ~TransOutSrc()
    {}

    int createIndex(NVMDB::Table *table)
    {
        std::cout << "begin create index" << "\n";
        int ret = 0;
        NVMDB::IndexColumnDesc *indexDesc;
        NVMDB::NVMIndex *index = nullptr;
        uint32 i = 0;
        uint32 colCount = 1;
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

            // sNVMIndexRestore(table, index);
        } while (false);

    CREATE_INDEX_OUT:
        if (ret != 0) {
            delete index;
            IndexDescDelete(indexDesc);
            std::cout << "create index failed" << "\n";
        }

        return ret;
    }

    void initDB(bool insertRows)
    {
        enable_hash = true;
        g_connectionManager = Rdma::ConnectionManager::getInstance(NVMDB::Cfg::Instance().NodeId(),
                                                                   NVMDB::Cfg::Instance().RdmaIp().c_str(),
                                                                   NVMDB::Cfg::Instance().RdmaPort(), &func_out_src);
        // 与Meta进行连接
        LOG(INFO) << "cfg nodeid :" << NVMDB::Cfg::Instance().NodeId() << "rdmaip"
                  << NVMDB::Cfg::Instance().RdmaIp().c_str() << "  " << NVMDB::Cfg::Instance().RdmaPort();
        std::cout << "cfg nodeid :" << NVMDB::Cfg::Instance().NodeId() << "rdmaip"
                  << NVMDB::Cfg::Instance().RdmaIp().c_str() << "  " << NVMDB::Cfg::Instance().RdmaPort() << "\n";
        NVMDB::ClusterCfg clusterInfo = NVMDB::Cfg::Instance().ClusterInfo();
        for (const auto &pair : clusterInfo) {
            const NVMDB::NodeCfg &nodeCfg = pair.second;
            uint32_t nodeId = nodeCfg.m_nodeId;
            std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
            uint16_t rdmaPort = nodeCfg.m_rdmaCfg.m_rdmaPort;
            g_connectionManager->initWorker(nodeId, rdmaIp.c_str(), rdmaPort, 5);
            std::cout << "cluster add nodeid :" << nodeId << " rdmaip: " << rdmaIp.c_str() << " rdmaPort: " << rdmaPort
                      << "\n";
        }
        HashClient &ins = HashClient::instance();
        ins.AddPhysicalNode(NVMDB::Cfg::Instance().RdmaIp());
        for (const auto &pair : clusterInfo) {
            const NVMDB::NodeCfg &nodeCfg = pair.second;
            std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
            ins.AddPhysicalNode(std::string(rdmaIp));
        }
        Lock::Node::initNode(NVMDB::Cfg::Instance().NodeId(), std::string(NVMDB::Cfg::Instance().LockLogPath()));

        std::cout << "test hash" << "\n";
        HashClient::instance().print_hashmap();

        std::string nvm_directory = "/mnt/pmem0/ /map";
        InitColumnDesc(TransOutDesc.col_desc, TransOutDesc.col_cnt, TransOutDesc.row_len);

        NVMDB::InitDB(dataDir.c_str());
        NVMDB::InitThreadLocalVariables();

        tables = new NVMDB::Table *[1];
        tables[0] = new NVMDB::Table(0, TransOutDesc);
        tables[0]->CreateSegment();

        int res = createIndex(tables[0]);
        if (res == 0) {
            std::cout << "createIndex success" << "\n";
        }

        uint32_t table_ids[1];
        uint32_t tuple_counts[1];
        table_ids[0] = 0;
        NVMDB::RowIdMap *rowIdMap = tables[0]->m_rowIdMap;
        NVMDB::RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
        NVMDB::uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
        tuple_counts[0] = tuplesPerExtent;
        // map_mgr = new NVMDB::MappingTableManager(false, table_ids, tuple_counts, 1);
        map_mgr = new NVMDB::MappingTableManager(true, nvm_directory);
        map_mgr->addMappingTable(table_ids[0], tuple_counts[0]);
        if (insertRows) {
            NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
            tx->Begin();

            NVMDB::RAMTuple tuple(TransOutDesc.col_desc, TransOutDesc.row_len);
            for (int i = 0; i < row_num; i++) {
                tuple.SetCol(0, (char *)&i);
                NVMDB::RowId rowId = HeapInsert(tx, tables[0], &tuple);
                // if (rowId % (row_num / 20) == 0) {
                //     uint64_t lrid = rowId;
                //     uint64_t prid = rowId + 100;
                //     map_mgr->insertItem(0, lrid, prid);
                // }
            }
            tx->Commit();
            LOG(INFO) << "insert rows:" << row_num;
            std::cout << "insert rows:" << row_num << "\n";
        }
    }

    void search()
    {
        std::cout << " table  " << 0 << " extent " << 2 << " belong " << HashClient::instance().GetIndex(0, 2) << "\n";
        auto tx = GetCurrentTxContext();
        tx->Begin();
        RAMTuple tuple(TransOutDesc.col_desc, TransOutDesc.row_len);
        for (RowId rowid = 116506; rowid < 116506 + row_num; rowid++) {
            if (rowid % 100 == 0) {
                HamStatus status = HeapRead(tx, tables[0], rowid, &tuple);
                // DCHECK(status == HamStatus::OK);
                int balance = 0;
                tuple.GetCol(0, (char *)&balance);
                LOG(INFO) << "  balance = " << balance;
                std::cout << "  balance = " << balance << "\n";
            }
        }
        tx->Commit();
    }

    void BgeinTest()
    {
        initDB(true);
        search();
        LOG(INFO) << "test finish";
        std::cout << "test finish" << "\n";
        while (true) {
        }
    }

private:
    std::string dataDir;
    NVMDB::Table **tables;
    NVMDB::MappingTableManager *map_mgr = NULL;
};

class ScaleteamTest : public ::testing::Test {
protected:
    void SetUp() override
    {}
    void TearDown() override
    {}
};

// ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.TransOutSrcTest
TEST_F(ScaleteamTest, TransOutSrcTest)
{
    TransOutSrc out_src("/mnt/pmem0/ /test");
    LOG(INFO) << "TEST START";
    std::cout << "TEST START" << "\n";
    out_src.BgeinTest();
}