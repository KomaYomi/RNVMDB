// #include <iostream>
// #include <gflags/gflags.h>
// #include <gtest/gtest.h>
// #include "glog/logging.h"
// #include "meta.pb.h"
// #include <brpc/channel.h>
// #include "meta_client.h"

// #include <stdio.h>
// #include <cstring>
// #include <fstream>
// #include <thread>
// #include <chrono>

// #include "lock/Message.h"
// #include "lock/Thread.h"
// #include "nvm_init.h"
// #include "nvm_access.h"
// #include "nvmdb_thread.h"
// #include "test_declare.h"
// #include "common/scale/nvm_scale_mgr.h"
// #include "common/scale/nvm_trans.h"
// #include "mapping_table/TrieTree.h"
// #include "heap/nvm_heap.h"
// #include "pindata/pin_node.h"
// #include <random>
// #include "transaction/transaction_handler.h"
// #include "rdma/connection_manager.h"
// #include "nvm_cfg.h"

// #include <algorithm>
// #include <boost/algorithm/string.hpp>

// using meta::NodeLoadInfo;
// using namespace NVMDB;
// // DEFINE_string(input_b, "", "Input file");
// // DEFINE_int32(num_threads_b, 1, "Number of threads");
// #define row_num 500

// NVMDB::Table **TransOutTables_b;
// NVMDB::ColumnDesc TransOutColDesc_b[] = {InitColDesc(NVMDB::COL_TYPE_INT)};
// NVMDB::TableDesc TransOutDesc_b = {&TransOutColDesc_b[0], sizeof(TransOutColDesc_b) / sizeof(NVMDB::ColumnDesc)};

// void func_out_dst(void *msg, void *res)
// {
//     static_cast<RDMAMessage *>(res)->payload.data[0] = static_cast<RDMAMessage *>(msg)->payload.data[0] + 1;
// }

// class TransOutDst {

// public:
//     TransOutDst(const char *dir) : dataDir(dir)
//     {}

//     ~TransOutDst()
//     {}
//     int createIndex(NVMDB::Table *table)
//     {
//         LOG(INFO) << "begin create index";
//         int ret = 0;
//         NVMDB::IndexColumnDesc *indexDesc;
//         NVMDB::NVMIndex *index = nullptr;
//         uint32 i = 0;
//         uint32 colCount = 1;
//         NVMDB::uint64 index_len = 1;

//         do {
//             if (unlikely(table == nullptr)) {
//                 ret = -1;
//                 break;
//             }

//             index = new (std::nothrow) NVMDB::NVMIndex(0);
//             if (unlikely(index == nullptr)) {
//                 ret = -1;
//                 break;
//             }

//             indexDesc = NVMDB::IndexDescCreate(colCount);
//             if (unlikely(indexDesc == nullptr)) {
//                 ret = -1;
//                 break;
//             }

//             if (unlikely(!index->SetNumTableFields(table->GetColCount()))) {
//                 ret = -1;
//                 break;
//             }

//             indexDesc[i].m_colId = 0;

//             index->FillBitmap(0);

//             i++;

//             DCHECK(i == colCount);

//             const auto *tabledesc = table->GetColDesc();

//             InitIndexDesc(indexDesc, tabledesc, colCount, index_len);

//             if (index_len > NVMDB::KEY_DATA_LENGTH) {
//                 ret = -1;
//                 goto CREATE_INDEX_OUT;
//             }

//             index->SetIndexDesc(indexDesc, colCount, index_len);

//             table->AddIndex(index);

//             // sNVMIndexRestore(table, index);
//         } while (false);

//     CREATE_INDEX_OUT:
//         if (ret != 0) {
//             delete index;
//             IndexDescDelete(indexDesc);
//             LOG(INFO) << "create index failed";
//         }

//         return ret;
//     }

//     void initDB(bool insertRows)
//     {
//         enable_hash = true;
//         g_connectionManager = Rdma::ConnectionManager::getInstance(NVMDB::Cfg::Instance().NodeId(),
//                                                                    NVMDB::Cfg::Instance().RdmaIp().c_str(),
//                                                                    NVMDB::Cfg::Instance().RdmaPort(), &func_out_dst);
//         // 与Meta进行连接
//         LOG(INFO) << "cfg nodeid :" << NVMDB::Cfg::Instance().NodeId() << "rdmaip"
//                   << NVMDB::Cfg::Instance().RdmaIp().c_str() << "  " << NVMDB::Cfg::Instance().RdmaPort();
//         NVMDB::ClusterCfg clusterInfo = NVMDB::Cfg::Instance().ClusterInfo();
//         for (const auto &pair : clusterInfo) {
//             const NVMDB::NodeCfg &nodeCfg = pair.second;
//             uint32_t nodeId = nodeCfg.m_nodeId;
//             std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
//             uint16_t rdmaPort = nodeCfg.m_rdmaCfg.m_rdmaPort;
//             g_connectionManager->initWorker(nodeId, rdmaIp.c_str(), rdmaPort, 5);
//             LOG(INFO) << "cluster add nodeid :" << nodeId << " rdmaip: " << rdmaIp.c_str() << " rdmaPort: " << rdmaPort;
//         }
//         HashClient &ins = HashClient::instance();
//         // 旧版本, 即从本地配置文件读，并手动增加到哈希环
//         // 如果标志位为true，即要加入哈希环，方便弹性伸缩，但要提前存好虚拟节点个数
//         ins.SetVirtualNodeNum(NVMDB::Cfg::Instance().RdmaIp(), NVMDB::Cfg::Instance().VirtualNum());
//         if (NVMDB::Cfg::Instance().AddHash()) {
//             // 配置虚拟节点个数
//             ins.AddPhysicalNode(NVMDB::Cfg::Instance().RdmaIp());
//         }
//         for (const auto &pair : clusterInfo) {
//             const NVMDB::NodeCfg &nodeCfg = pair.second;
//             std::string rdmaIp = nodeCfg.m_rdmaCfg.m_rdmaIp;
//             bool is_add_hash = nodeCfg.m_hashCfg.m_is_add_hash;
//             uint16_t virtual_num = nodeCfg.m_hashCfg.m_virtual_num;
//             ins.SetVirtualNodeNum(std::string(rdmaIp), virtual_num);
//             if (is_add_hash) {
//                 ins.AddPhysicalNode(std::string(rdmaIp));
//             }
//         }

//         LOG(INFO) << "test hash";
//         HashClient::instance().print_hashmap();

//         Lock::Node::initNode(NVMDB::Cfg::Instance().NodeId(), std::string(NVMDB::Cfg::Instance().LockLogPath()));

//         string nvm_directory = "/mnt/pmem0/ /map";
//         InitColumnDesc(TransOutDesc_b.col_desc, TransOutDesc_b.col_cnt, TransOutDesc_b.row_len);

//         NVMDB::InitDB(dataDir.c_str());
//         NVMDB::InitThreadLocalVariables();

//         tables = new NVMDB::Table *[1];
//         tables[0] = new NVMDB::Table(0, TransOutDesc_b);
//         tables[0]->CreateSegment();

//         int res = createIndex(tables[0]);
//         if (res == 0) {
//             LOG(INFO) << "createIndex success";
//         }

//         uint32_t table_ids[1];
//         uint32_t tuple_counts[1];
//         table_ids[0] = 0;
//         NVMDB::RowIdMap *rowIdMap = tables[0]->m_rowIdMap;
//         NVMDB::RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
//         NVMDB::uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
//         tuple_counts[0] = tuplesPerExtent;
//         // map_mgr = new NVMDB::MappingTableManager(false, table_ids, tuple_counts, 1);
//         map_mgr = new NVMDB::MappingTableManager(true, nvm_directory);
//         map_mgr->addMappingTable(table_ids[0], tuple_counts[0]);
//         if (insertRows) {
//             NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
//             tx->Begin();

//             NVMDB::RAMTuple tuple(TransOutDesc_b.col_desc, TransOutDesc_b.row_len);
//             for (int i = 0; i < row_num; i++) {
//                 tuple.SetCol(0, (char *)&i);
//                 NVMDB::RowId rowId = HeapInsert(tx, tables[0], &tuple);
//             }
//             tx->Commit();
//             LOG(INFO) << "insert rows:" << row_num;
//         }
//     }

//     void search()
//     {
//         LOG(INFO) << "table  " << 0 << " extent " << 0 << " belong " << HashClient::instance().GetIndex(0, 0) << "\n";
//         auto tx = GetCurrentTxContext();
//         tx->Begin();
//         RAMTuple tuple(TransOutDesc_b.col_desc, TransOutDesc_b.row_len);
//         for (RowId rowid = 116506; rowid < 116506 + row_num; rowid++) {
//             if (rowid % 100 == 0) {
//                 LOG(INFO) << "  before  HeapRead rowid = " << rowid << "\n";
//                 HamStatus status = HeapRead(tx, tables[0], rowid, &tuple);
//                 // DCHECK(status == HamStatus::OK);
//                 int balance = 0;
//                 tuple.GetCol(0, (char *)&balance);
//                 LOG(INFO) << "  balance = " << balance;
//             }
//         }
//         tx->Commit();
//     }

//     void BgeinTest()
//     {
//         // InitGlog();
//         initDB(false);
//         // search();
//         LOG(INFO) << "test finish";
//         // while (true) {
//         //     std::this_thread::sleep_for(std::chrono::seconds(20));
//         //     search();
//         //     std::this_thread::sleep_for(std::chrono::seconds(10));
//         // }
//     }

// private:
//     std::string dataDir;
//     NVMDB::Table **tables;
//     NVMDB::MappingTableManager *map_mgr = NULL;
// };
// class ScaleteamTest : public ::testing::Test {
// protected:
//     void SetUp() override
//     {}
//     void TearDown() override
//     {}
// };

// // ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.ExtentLockDstTest
// TEST_F(ScaleteamTest, ExtentLockDstTest)
// {
//     LOG(INFO) << "TEST START";
//     TransOutDst out_dst("/mnt/pmem0/ /test");
//     out_dst.BgeinTest();
// }