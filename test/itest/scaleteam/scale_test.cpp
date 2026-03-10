#include <iostream>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include "glog/logging.h"
#include "meta.pb.h"
#include <brpc/channel.h>
#include "meta_client.h"
#include<stdio.h>
#include<cstring>
#include<fstream>
#include<thread>
#include<chrono>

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

using namespace std;
using meta::NodeLoadInfo;

DEFINE_string(input, "", "Input file");
DEFINE_int32(num_threads, 1, "Number of threads");
#define row_num 500

NVMDB::Table **tables;
NVMDB::ColumnDesc RPMAMetaColDesc[] = {InitColDesc(NVMDB::COL_TYPE_INT)};
NVMDB::TableDesc RPMAMetaDesc = {&RPMAMetaColDesc[0], sizeof(RPMAMetaColDesc) / sizeof(NVMDB::ColumnDesc)};

// 获得 IB 网卡的 10.x 的 IP 地址
std::string getIbIp()
{
    static char ip[32] = {'\0'};
    FILE *f = popen("ip a | grep 'scope global' | grep -v ':' | awk '{print $2}' | cut -d '/' -f1 | grep '^10'", "r");
    int c, i = 0;
    while ((c = getc(f)) != EOF && c != '\n')
        i += sprintf(ip + i, "%c", c);
    pclose(f);
    return ip;
}

uint64_t updateHashGetVersion(MetaClient &c) {
    c.GetNewHash(HashClient::instance().get_version());
    return HashClient::instance().get_version();
}

void verify(NVMDB::MappingTableManager *map_mgr) {
        NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
        tx->Begin();
        NVMDB::RAMTuple tuple(RPMAMetaDesc.col_desc, RPMAMetaDesc.row_len);
        for(NVMDB::RowId rowid = 0; rowid < row_num * 10 ; rowid++)
        {
            // if(rowid % (row_num / 200) == 0)
            // {   
                int balance = 0;
                NVMDB::HamStatus status = HeapRead(tx, tables[0], rowid, &tuple);
                if(status == NVMDB::HamStatus::OK)
                {
                    DCHECK(status == NVMDB::HamStatus::OK);
                    tuple.GetCol(0, (char *)&balance);

                    balance = balance + 1;
                    tuple.UpdateCol(0, (char *)&balance);
                    status = HeapUpdate(tx, tables[0], rowid, &tuple);
                    if (status != NVMDB::HamStatus::OK) {
                        LOG(INFO) << "HeapUpdate fail"  ;
                    }
                    
                    status = HeapRead(tx, tables[0], rowid, &tuple);
                    DCHECK(status == NVMDB::HamStatus::OK);
                    tuple.GetCol(0, (char *)&balance);

                    if(balance != 0)
                    {
                        LOG(INFO) << "  balance = " << balance ;
                    }
                    NVMDB::PRowIdAndVersion prid_and_version = map_mgr->searchItem(0,rowid);
                    if(prid_and_version.PRowId != NVMDB::InvalidPRowId)
                    {
                        LOG(INFO) << "  lrid = " <<rowid <<" prid = " << prid_and_version.PRowId;
                    }
                }
            //}
        }
        tx->Commit();

        // std::vector<std::pair<uint64_t, uint64_t>> temp_map_items = map_mgr->deleteExtent(0, 2, false);
        // for (const auto& p : temp_map_items) {
        //     LOG(INFO) << "  deleteExtent false lrid = " <<p.first <<" prid = " << p.second;
        // }

        // for(NVMDB::RowId rowid = 0; rowid < row_num ; rowid++)
        // {
        //     if(rowid % 5000 == 0)
        //     {   
        //             PRowIdAndVersion prid_and_version = map_mgr->searchItem(0,rowid);
        //             LOG(INFO) << "  before deleteExtent true lrid = " <<rowid <<" prid = " << prid_and_version.PRowId;
        //     }
        // }

        // std::vector<std::pair<uint64_t, uint64_t>> temp_delete_items = map_mgr->deleteExtent(0, 2, true);
        // for (const auto& p : temp_delete_items) {
        //     LOG(INFO) << "  deleteExtent true lrid  = " <<p.first <<" prid = " << p.second;
        // }

        // for(NVMDB::RowId rowid = 0; rowid < row_num ; rowid++)
        // {
        //     if(rowid % 5000 == 0)
        //     {   
        //             PRowIdAndVersion prid_and_version = map_mgr->searchItem(0,rowid);
        //             LOG(INFO) << "  after deleteExtent true lrid = " <<rowid <<" prid = " << prid_and_version.PRowId;
        //     }
        // }
        LOG(INFO) << "  Server test finish" ;
}

string scaleNodeTypeToStr(ScaleNodeType t) {
    std::vector<std::string> str = 
    {"NO_NEED",
    "SCALE_OUT_DST",
    "SCALE_OUT_SRC",
    "SCALE_DOWN_DST",
    "SCALE_DOWN_SRC"};
    return str[t];
}

void scale(MetaClient &client,NVMDB::MappingTableManager *map_mgr) {
    NVMDB::ScaleMgr *scale_mgr = nullptr;
    while (true) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        ScaleNodeType type;
        std::string another_ip;
        std::string all_change_ips;
        std::vector<std::string> other_ips;
        
        uint64_t hash_version;
        client.GetNodeScaleInfo(HashClient::instance().get_version(), type, another_ip, all_change_ips, hash_version);
        LOG(INFO) << "GetNodeScaleInfo: type: " << scaleNodeTypeToStr(type) << " another_ip: " << another_ip << "remote_hash_version: " << hash_version;
        boost::split(other_ips, another_ip, boost::is_any_of(","), boost::token_compress_on);
        LOG(INFO) << other_ips.size();
        LOG(INFO) << other_ips[0];
        
        if (HashClient::instance().get_version() != hash_version) {
            LOG(INFO) << "fetch new: local hash ver:" << hash_version << ". remote ver:" << HashClient::instance().get_version() <<endl;
            updateHashGetVersion(client);
        }
        if (type == meta::NO_NEED) {
            LOG(INFO) << "NO_NEED" <<std::endl;
            // 不需要弹性伸缩
        } else {
            LOG(INFO) << type <<std::endl;
            std::string this_ip = getIbIp();
            scale_mgr = new NVMDB::ScaleMgr(NVMDB::g_heapSpace, type, tables, other_ips, this_ip, map_mgr);
            auto ret = scale_mgr->StartScale();
            if(ret)
            {
                LOG(INFO) << "  StartScale failed ";
            } else {
                LOG(INFO) << "  StartScale ok";
            }

            if (type == meta::SCALE_DOWN_DST || type == meta::SCALE_OUT_DST) {
                client.SetScaleFinished();
            }
            auto v = updateHashGetVersion(client);
            LOG(INFO) << "finished scale. latest v: " << v << std::endl;
            break;
        }
    }
    while (true) {
        LOG(INFO) << "enter into 2nd loop" << std::endl;
        auto v = HashClient::instance().get_version();;
        LOG(INFO) << "2nd loop: latest v: " << v << std::endl;
        // 此接口废弃。请转为使用 IsFullScaleFinished
        // bool canUnlock = client.CanScaleUnlock();
        // if (canUnlock) {
        //     LOG(INFO) << "2nd loop: can unlock. break to verify" << v << std::endl;
        //     break;
        // } else {
        //     LOG(INFO) << "2nd loop: NOT unlock" << v << std::endl;
        // }
        std::this_thread::sleep_for(std::chrono::seconds(5));
    }
    auto ret = scale_mgr->FinishScale();
    if(ret)
    {
        LOG(INFO) << "  FinishScale failed ";
    } else {
        LOG(INFO) << "  FinishScale ok";
    }

    delete scale_mgr;
    return;
}

/**
 * 收集节点负载
 */
meta::NodeLoadInfo collectNodeLoad()
{
    NodeLoadInfo node_load_info;
    FILE *fp = NULL;
    char buf[1024] = {0};

    // top -n1 | fgrep "Cpu(s)" | awk '{print $8}'//测试完成
    // free -m | fgrep "Mem" | awk '{print $3/$2*100}' //测试完成，输出内存使用率(float)
    // df -h | fgrep "/dev/vda1" | awk '{printf $5}' //测试完成，输出磁盘使用率(带百分号)
    // df -h | fgrep '/dev/pmem' | awk '{printf $5}' //nvm使用率
    // cat /proc/cpuinfo | grep name | cut -f2 -d: | uniq -c | awk '{print $1}' //cpu core num
    // cat /proc/loadavg | awk '{print $1,$2,$3}' //平均负载

    //收集cpu使用率
    if( (fp = popen("top -n1 | fgrep 'Cpu(s)' | awk '{print 100-$8}'" , "r")) == NULL ) {
        LOG(WARNING) << "Can not collect CPU usage!\n";
    }
    while (fgets(buf, sizeof(buf), fp)) {
        node_load_info.set_cpuusage(atoi(buf));
    }
    //收集内存使用率
    if( (fp = popen("free -m | fgrep 'Mem' | awk '{print $3/$2*100}'", "r")) == NULL ) {
        LOG(WARNING) << "Can not collect Mem usage!\n";
    }
    while (fgets(buf, sizeof(buf), fp)) {
        node_load_info.set_mem_usage(atoi(buf));
    }
    //收集磁盘使用率
    if( (fp = popen("df -h | fgrep '/dev/mapper/centos-home' | awk '{print $5}'", "r")) == NULL ) {
        LOG(WARNING) << "Can not collect ssd usage!\n";
    }
    while (fgets(buf, sizeof(buf), fp)) {
        node_load_info.set_ssd_usage(atoi(buf));
    }
    //收集NVM使用率
    if( (fp = popen("df -h | fgrep '/dev/pmem' | awk '{printf $5}'", "r")) == NULL ) {
        LOG(WARNING) << "Can not collect nvm usage!\n";
    }
    while (fgets(buf, sizeof(buf)-1, fp)) {
        char* pmem;
        pmem = strtok(buf,"%");
        uint32_t pmemusage = atof(pmem);
        pmem = strtok(NULL,"%");
        pmemusage = (pmemusage + atof(pmem))/2;
        node_load_info.set_pmem_usage(pmemusage);
    }
    //收集cpu核数
    uint32_t cpu_core_num;
    if( (fp = popen("cat /proc/cpuinfo | grep name | cut -f2 -d: | uniq -c | awk '{print $1}'", "r")) == NULL ) {
        LOG(WARNING) << "Can not collect cpu core num!\n";
    }
    while (fgets(buf, sizeof(buf)-1, fp)) {
        cpu_core_num = atoi(buf);
    }
    //收集平均负载
    if( (fp = popen("cat /proc/loadavg | awk '{print $1,$2,$3}'", "r")) == NULL ) {
        LOG(WARNING) << "Can not collect Loadavg!\n";
    }
    while (fgets(buf, sizeof(buf)-1, fp)) {
        char* loadavg_tmp;
        std::vector<double> loadavg(3);
        loadavg_tmp = strtok(buf," ");
        loadavg[0] = strtod(loadavg_tmp,NULL);//1min内，可以修改为平均负载除以核数代表平均每个cpu的负载
        loadavg_tmp = strtok(NULL," ");
        loadavg[1] = strtod(loadavg_tmp,NULL);//5min内
        loadavg_tmp = strtok(NULL," ");
        loadavg[2] = strtod(loadavg_tmp,NULL);//15min内
        // LOG(INFO) << "loadavg: " << loadavg[0] << " " <<  loadavg[1] <<  " " << loadavg[2];
    }

    pclose(fp);
    return node_load_info;
}

void loadMonitor(MetaClient &client) {
    while(true)
    {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        TestResponseMsg msg;
        msg = client.UpdateNodeLoadInfo(collectNodeLoad());
        LOG(INFO) << "UpdateNodeLoadInfo:Server id: " << msg.server_id;
        LOG(INFO) <<  msg.message;
    }
}

void getHash(MetaClient& client){
    while(true)
    {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        uint64_t is_new = client.GetNewHash(HashClient::instance().get_version());
        if(is_new == 0){
            LOG(INFO) << "UpdateHash success";
        }
        else{
            LOG(INFO) << "Client_Hash has been newest";
        }
    }
}

void db(bool insertRows, NVMDB::MappingTableManager *&map_mgr) {
    std::string dataDir = "/mnt/pmem0/bench";
    std::string nvm_directory = "/mnt/pmem0/nvm";
    InitColumnDesc(RPMAMetaDesc.col_desc, RPMAMetaDesc.col_cnt, RPMAMetaDesc.row_len);
    
    NVMDB::InitDB(dataDir.c_str());
    NVMDB::InitThreadLocalVariables();
    
    tables = new NVMDB::Table *[1];
    tables[0] = new NVMDB::Table(0, RPMAMetaDesc.row_len);
    tables[0]->CreateSegment();
    uint32_t table_ids[1];
    uint32_t tuple_counts[1];
    table_ids[0] = 0;
    NVMDB::RowIdMap *rowIdMap = tables[0]->m_rowIdMap;
    NVMDB::RowIDMgr *rowIdmgr = rowIdMap->GetRowIdMgr();
    NVMDB::uint32 tuplesPerExtent = rowIdmgr->getTuplesPerExtent();
    tuple_counts[0] = tuplesPerExtent;
    //map_mgr = new MappingTableManager(false, table_ids, tuple_counts, 1);
    map_mgr = new NVMDB::MappingTableManager(true, nvm_directory);
    map_mgr->addMappingTable(table_ids[0], tuple_counts[0]);
    if (insertRows) {
        NVMDB::Transaction *tx = NVMDB::GetCurrentTxContext();
        tx->Begin();

        NVMDB::RAMTuple tuple(RPMAMetaDesc.col_desc, RPMAMetaDesc.row_len);
        for (int i = 0; i < row_num; i++) 
        {
            tuple.SetCol(0, (char *)&i);
            NVMDB::RowId rowId = HeapInsert(tx, tables[0], &tuple);
            if(rowId % (row_num / 20) == 0)
            {
                uint64_t lrid = rowId;
                uint64_t prid = rowId + 100;
                map_mgr->insertItem(0, lrid, prid);
            }
        }
        tx->Commit();
    }
   
}

int start(char* serverAddr) {
    FLAGS_logtostderr = true;
    google::InitGoogleLogging("meta_example");
    NVMDB::MappingTableManager *map_mgr = NULL;

    meta::GetServerStatusRequest request;
    brpc::Channel channel;
    LOG(INFO) << "serverAddr:" << serverAddr;
    MetaClient client(serverAddr, NVMDB::Cfg::Instance().RdmaIp());

    //因加入cfg，下面代码全部注释掉不需要了

    // 定义日志目录
    FLAGS_log_dir = "./logs";
    if (getIbIp() == "10.0.0.3") {
        LOG(INFO) << "Insert rows";
        db(true, map_mgr);
    } else {
        LOG(INFO) << "NO Insert rows";
        db(false, map_mgr);
    }

    // std::thread l(loadMonitor, std::ref(client));
    // l.detach();

    // std::thread s(scale, std::ref(client), map_mgr);
    // s.join();

    verify(map_mgr);//verify 需要用到tx，和main保持同一线程

    // std::thread g(getHash, std::ref(client));
    // g.join();
    // uint64_t is_new = client.GetNewHash(0);
    // LOG(INFO) << "hash is new: " << is_new;

    google::ShutdownGoogleLogging();
    
    return 0;
}

class ScaleteamTest : public ::testing::Test {
protected:
    void SetUp() override {
    }
    void TearDown() override {
    }
};

// ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.ScaleTest
TEST_F(ScaleteamTest, ScaleTest) {
    // .2是二号机，.3是一号机
    // 我们假定在一号机的8111端口开meta server
    // meta 不能使用 10.x 的 IB 网卡 IP 连接通讯
    std::string this_ip = getIbIp();
    std:: cout << "machine IP: " << this_ip << std::endl;
    if (this_ip == "10.0.0.3") {
        std:: cout << "start to communicate with: 127.0.0.1:8111" << this_ip << std::endl;
        int ret = start("127.0.0.1:8111");
        std::cout << ret << std::endl;
    } else {
        std:: cout << "start to communicate with: 172.16.11.241:8111" << this_ip << std::endl;
        int ret = start("172.16.11.241:8111");
        std::cout << ret << std::endl;
    }
    
    
}