#include <iostream>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include "common/nvm_types.h"
#include "glog/logging.h"
#include <brpc/channel.h>
#include "meta_client.h"

#include <stdio.h>
#include <cstring>
#include <string>
#include <thread>
#include <chrono>

#include <cstdlib>
#include <ctime>
#include "lock/Thread.h"
#include "nvm_init.h"
#include "nvm_access.h"
#include "nvmdb_thread.h"
#include "task_2.pb.h"
#include "test_declare.h"
#include "pindata/pin_node.h"
#include "transaction/transaction_handler.h"
#include "rdma/connection_manager.h"
#include "nvm_cfg.h"
#include <boost/algorithm/string.hpp>

#include <random>

DEFINE_string(input_b, "", "Input file");
DEFINE_int32(num_threads_b, 1, "Number of threads");
#define row_num 50

NVMDB::Table **tables_b;
NVMDB::ColumnDesc RPMAMetaColDesc_b[] = {InitColDesc(NVMDB::COL_TYPE_INT)};
NVMDB::TableDesc RPMAMetaDesc_b = {&RPMAMetaColDesc_b[0], sizeof(RPMAMetaColDesc_b) / sizeof(NVMDB::ColumnDesc)};

void change(NVMDB::MappingTableManager *map_mgr)
{
    std::string nvm_directory = "/mnt/pmem0/yuanab/nvm";
    std::srand(static_cast<unsigned>(std::time(0)));
    tables_b = new NVMDB::Table *[1];
    tables_b[0] = new NVMDB::Table(0, RPMAMetaDesc_b.row_len);
    tables_b[0]->CreateSegment();
    uint32_t table_ids[1];
    uint32_t tuple_counts[1];
    table_ids[0] = 0;
    NVMDB::RowIdMap *rowIdMap = tables_b[0]->m_rowIdMap;
    NVMDB::RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    NVMDB::uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    tuple_counts[0] = tuplesPerExtent;
    // map_mgr = new NVMDB::MappingTableManager(false, table_ids, tuple_counts, 1);
    map_mgr = new NVMDB::MappingTableManager(true, nvm_directory);
    map_mgr->addMappingTable(table_ids[0], tuple_counts[0]);
    NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
    tx->Begin();
    NVMDB::RAMTuple tuple(RPMAMetaDesc_b.col_desc, RPMAMetaDesc_b.row_len);
    for (int i = 0; i < row_num; i++) {
        tuple.SetCol(0, (char *)&i);
        NVMDB::RowId rowId = HeapInsert(tx, tables_b[0], &tuple);
        // for (int i = 0; i < 1 + std::rand() % 100; ++i) {
        //  NVMDB::PinNode::getInstance().addRecord(std::to_string(rowId));
        // NVMDB::HamStatus status = HeapRead(tx, tables_b[0], rowId, &tuple);
        // if (status == NVMDB::HamStatus::OK) {
        //     DCHECK(status == NVMDB::HamStatus::OK);
        // }
        // }
    }
    tx->Commit();
}

void func(void *msg, void *res)
{
    static_cast<RDMAMessage *>(res)->payload.data[0] = static_cast<RDMAMessage *>(msg)->payload.data[0] + 1;
}

void dbPin(bool insertRows, NVMDB::MappingTableManager *&map_mgr)
{

    g_connectionManager =
        Rdma::ConnectionManager::getInstance(NVMDB::Cfg::Instance().NodeId(), NVMDB::Cfg::Instance().RdmaIp().c_str(),
                                             NVMDB::Cfg::Instance().RdmaPort(), &func);
    // 与Meta进行连接
    LOG(INFO) << "cfg nodeid :" << NVMDB::Cfg::Instance().NodeId()
              << "  rdmaip:" << NVMDB::Cfg::Instance().RdmaIp().c_str()
              << "  RdmaPort:" << NVMDB::Cfg::Instance().RdmaPort();
    NVMDB::ClusterCfg clusterInfo = NVMDB::Cfg::Instance().ClusterInfo();
    for (const auto &pair : clusterInfo) {
        const NVMDB::NodeCfg &nodeCfg = pair.second;
        uint32_t nodeId = nodeCfg.m_nodeId;
        std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
        uint16_t rdmaPort = nodeCfg.m_rdmaCfg.m_rdmaPort;
        g_connectionManager->initWorker(nodeId, rdmaIp.c_str(), rdmaPort, 5);
    }
    HashClient &ins = HashClient::instance();
    ins.SetVirtualNodeNum("10.0.1.1", 1);
    ins.SetVirtualNodeNum("10.0.1.2", 2);
    ins.AddPhysicalNode(NVMDB::Cfg::Instance().RdmaIp());
    for (const auto &pair : clusterInfo) {
        const NVMDB::NodeCfg &nodeCfg = pair.second;
        std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
        ins.AddPhysicalNode(std::string(rdmaIp));
    }

    Lock::Node::initNode(NVMDB::Cfg::Instance().NodeId(), std::string(NVMDB::Cfg::Instance().LockLogPath()));
    NVMDB::PinNode::getInstance().setNodeId(NVMDB::Cfg::Instance().NodeId() + 1);
    std::string dataDir = "/mnt/pmem0/yuanab/bench";
    InitColumnDesc(RPMAMetaDesc_b.col_desc, RPMAMetaDesc_b.col_cnt, RPMAMetaDesc_b.row_len);
    NVMDB::enable_hash = true;
    NVMDB::InitDB(dataDir.c_str());
    NVMDB::InitThreadLocalVariables();
}

meta::NodePinData cycledata()
{
    meta::NodePinData data;
    const auto &nodeData = NVMDB::PinNode::getInstance().getSortedData();

    for (const auto &[key, info] : nodeData) {
        auto *kv = data.add_data();
        auto *proto_key = kv->mutable_key();
        proto_key->set_table_id(key.first);
        proto_key->set_row_id(key.second);
        auto *proto_value = kv->mutable_value();
        proto_value->set_access_frequency(info.access_frequency);
    }

    return data;
}
void pindata(MetaClient &client)
{
    NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
    NVMDB::RowIdMap *rowIdMap = tables_b[0]->m_rowIdMap;
    NVMDB::RAMTuple tuple(RPMAMetaDesc_b.col_desc, RPMAMetaDesc_b.row_len);
    std::string result;
    std::vector<meta::KeyPair> responseString;
    // node send
    LOG(INFO) << "Server id: " << NVMDB::PinNode::getInstance().getNodeId() << " ready send";
    for(int i = 0; i < 10000;i++) 
    {
        NVMDB::PinNode::getInstance().addRecord({0, 0});
    }
    NVMDB::PinNode::getInstance().sortData();

    while (!client.PushNodePinData(cycledata(), NVMDB::PinNode::getInstance().getNodeId())) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
    }
    std::this_thread::sleep_for(std::chrono::seconds(10));
    // nodedata:receive
    responseString = client.requestHighFrequencyData(NVMDB::PinNode::getInstance().getNodeId());
    if (responseString.size() == 0) {
        std::this_thread::sleep_for(std::chrono::seconds(10));
        responseString = client.requestHighFrequencyData(NVMDB::PinNode::getInstance().getNodeId());
    } else {
        std::this_thread::sleep_for(std::chrono::seconds(10));
    }
    for (size_t i = 0; i < responseString.size(); ++i) {
        if (responseString.size() == 0) {
            break;
        }
        // need delete
        if (i == 10) {
            break;
        }
        // end
        NVMDB::TableId tableid = responseString[i].table_id();
        NVMDB::RowId rowid = responseString[i].row_id();
        LOG(INFO) << "tid rid: "<< tableid << "," << rowid;
        NVMDB::PRowIdAndVersion rowIdAndVersion = NVMDB::g_mappingTableManager->searchItem(tableid, rowid);
        NVMDB::RowIdMapEntry *rowEntry = rowIdMap->GetEntry(rowid, false, rowIdAndVersion.PRowId);

        // b:
        // tx->Begin();

        // // todo:fix heapreadbig;
        // NVMDB::HamStatus status = HeapRead(tx, tables_b[0], rowid, &tuple);
        // if (status == NVMDB::HamStatus::OK) {
        //     DCHECK(status == NVMDB::HamStatus::OK);
        //     status = HeapTxPin(tx, tables_b[0], rowid, &tuple);
        //     if (status != NVMDB::HamStatus::OK) {
        //         LOG(INFO) << "txpin fail";
        //     }
        // }
        // tx->Commit();
        // e:
    }
    std::this_thread::sleep_for(std::chrono::seconds(20));
}

int startPin(char *serverAddr)
{
    FLAGS_logtostderr = true;
    NVMDB::MappingTableManager *map_mgr = NULL;

    meta::GetServerStatusRequest request;
    brpc::Channel channel;
    LOG(INFO) << "serverAddr:" << serverAddr;
    MetaClient client(serverAddr, NVMDB::Cfg::Instance().RdmaIp());

    FLAGS_log_dir = "./logs";
    LOG(INFO) << "Insert rows";
    dbPin(true, map_mgr);
    LOG(INFO) << "dbPindone";
    change(map_mgr);
    LOG(INFO) << "changedone";
    // need delete
    int random_number = 1000000;
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dist(1, 100000);
    std::vector<int> random_numbers(random_number);
    // end

    while (true) {
        for (int i = 0; i < random_number; ++i) {
            random_numbers[i] = dist(gen);
             NVMDB::PinNode::getInstance().addRecord({0,random_numbers[i]});
        }
        pindata(std::ref(client));
    }

    google::ShutdownGoogleLogging();
    return 0;
}
class ScaleteamTest : public ::testing::Test {
protected:
    void SetUp() override
    {}
    void TearDown() override
    {}
};

// ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.PindataTest
TEST_F(ScaleteamTest, PindataTest)
{

    int ret = startPin("192.168.5.11:56790");
    std::cout << ret << std::endl;
}