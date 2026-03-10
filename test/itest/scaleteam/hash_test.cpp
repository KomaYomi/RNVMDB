#include "hash_client.h"
#include "task_2.pb.h"
#include <iostream>
#include <thread>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include "glog/logging.h"
#include <unordered_map>
#include "meta.pb.h"
#include <brpc/channel.h>
#include "meta_client.h"
#include "common/nvm_types.h"

using namespace std;
using namespace NVMDB;

void ReadData(uint32_t extentid)
{
    HashClient &ins = HashClient::instance();
    string ip = ins.GetIndex(16384, extentid);
    // std::this_thread::sleep_for(std::chrono::milliseconds(100));
    LOG(INFO) << "ip: " << ip << endl;
}

void WriteData(int start)
{
    HashClient &ins = HashClient::instance();
    for (int i = start; i < start + 10; i++) {
        std::string IP = "10.0.2." + std::to_string(i);
        ins.SetVirtualNodeNum(IP, 1);
        ins.AddPhysicalNode(IP);
    }

    for (int i = start; i < start + 5; i++) {
        std::string IP = "10.0.2." + std::to_string(i);
        ins.DeletePhysicalNode(IP);
    }
    // std::this_thread::sleep_for(std::chrono::milliseconds(100));
}


// 节点配置结构
// struct NodeConfig {
//     std::string ip;
//     int virtual_nodes;
//     uint32_t counter = 0;
//     uint32_t max_extent = 0;
// };

// // 全局节点列表
// std::vector<NodeConfig> node_list;
// std::unordered_map<std::string, size_t> ip_index_map;

// // 初始化节点配置
// void init_nodes(int total_nodes) {
//     node_list.clear();
//     ip_index_map.clear();
    
    
//     for(int i = 1; i <= total_nodes; ++i) {
//         std::string ip = "10.0.0." + std::to_string(i);
//         node_list.push_back({ip, 1000}); // 虚拟节点数示例：10倍节点序号
//         ip_index_map[ip] = node_list.size() - 1;
        
//         ins.SetVirtualNodeNum(ip, 1000);
//         ins.AddPhysicalNode(ip);
//     }
// }

// // 带批量处理的分布统计
// void batch_distribute(int total_nodes) {
//     constexpr int MAX_EXTENT = 100000000;  // 1亿
//     constexpr int BATCH_SIZE = 50000;      // 调整为更大的批次

//     // 重置统计
//     for(auto& node : node_list) {
//         node.counter = 0;
//         node.max_extent = 0;
//     }

//     for(int extent_batch = 1; extent_batch <= MAX_EXTENT; extent_batch += BATCH_SIZE) {
//         const int end = std::min(extent_batch + BATCH_SIZE - 1, MAX_EXTENT);
        
//         std::vector<std::pair<uint32_t, uint32_t>> batch_counts(total_nodes, {0,0}); // <计数, 最大值>

//         // 处理当前批次
//         for(int extent = extent_batch; extent <= end; ++extent) {
//             const auto& ip = ins.GetIndex(0, extent);  // tableID固定为0
//             const size_t idx = ip_index_map[ip];
            
//             // 更新计数和最大值
//             batch_counts[idx].first++;
//             if(extent > batch_counts[idx].second) {
//                 batch_counts[idx].second = extent;
//             }
//         }

//         // 合并结果
//         for(size_t i = 0; i < node_list.size(); ++i) {
//             node_list[i].counter += batch_counts[i].first;
//             if(batch_counts[i].second > node_list[i].max_extent) {
//                 node_list[i].max_extent = batch_counts[i].second;
//             }
//         }
//     }
// }

class ScaleteamTest : public ::testing::Test {};

// ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.HashTest
TEST_F(ScaleteamTest, HashTest)
{
    FLAGS_logtostderr = true;
    // 测试样例1，弹性缩
    HashClient &ins = HashClient::instance();
    // ins.SetVirtualNodeNum("10.0.2.1", 10);
    // ins.SetVirtualNodeNum("10.0.2.2", 10);

    // ins.AddPhysicalNode("10.0.2.1");
    // ins.AddPhysicalNode("10.0.2.2");

    // ins.set_ip_status_map("10.0.2.1", 1);
    // ins.set_ip_status_map("10.0.2.2", 1);

    std::vector<uint32> all_extent_ids;
    for (uint32 ExtentId = 0; ExtentId <= 10000; ExtentId++) {
        all_extent_ids.emplace_back(ExtentId);
    }
    std::vector<string> change_ips;
    change_ips.emplace_back("10.0.2.2");
    // auto changed_ips = ins.get_changed_ips(2, change_ips);

    TableId tableID = 16384;
    // std::string other_node_ip = "10.0.2.1";
    // std::vector<uint32> target_extent_ids = ins.GetScaleIndex(changed_ips, tableID, all_extent_ids, other_node_ip);

    // LOG(INFO) << "10.0.2.1 extent nums: " << target_extent_ids.size();

    ins.ClearHash();

    // 测试样例2，弹性伸
    ins.SetVirtualNodeNum("10.0.2.1", 10);
    ins.SetVirtualNodeNum("10.0.2.2", 10);
    ins.AddPhysicalNode("10.0.2.1");

    ins.set_ip_status_map("10.0.2.1", 1);

    auto changed_ips = ins.get_changed_ips(1, change_ips);

 
    std::vector<uint32> target_extent_ids = ins.GetScaleIndex(changed_ips, tableID, all_extent_ids, "10.0.2.2");
    LOG(INFO) << "10.0.2.2 extent nums: " << target_extent_ids.size();

    target_extent_ids.clear();
    target_extent_ids = ins.GetScaleIndex(changed_ips, tableID, all_extent_ids, "10.0.2.1");
    LOG(INFO) << "10.0.2.1 extent nums: " << target_extent_ids.size();

    ins.ClearHash();

//     // 测试样例3，虚拟节点数量测试
//     ins.SetVirtualNodeNum("10.0.2.1", 10);
//     ins.SetVirtualNodeNum("10.0.2.2", 5);
//     ins.SetVirtualNodeNum("10.0.2.3", 15);
//     ins.AddPhysicalNode("10.0.2.1");
//     ins.AddPhysicalNode("10.0.2.2");
//     ins.AddPhysicalNode("10.0.2.3");

//     ASSERT_EQ(ins.get_hashmap().size(), 30);

//     ins.DeletePhysicalNode("10.0.2.1");

//     ASSERT_EQ(ins.get_hashmap().size(), 20);

//     ins.SetVirtualNodeNum("10.0.2.1", 15);
//     ins.AddPhysicalNode("10.0.2.1");

//     ASSERT_EQ(ins.get_hashmap().size(), 35);

//     ins.ClearHash();
    

    // 测试样例4， Check接口测试
    // ins.SetVirtualNodeNum("10.0.2.1", 10);
    // ins.SetVirtualNodeNum("10.0.2.2", 10);
    // ins.SetVirtualNodeNum("10.0.2.3", 10);
    // ins.SetVirtualNodeNum("10.0.2.4", 10);
    // ins.AddPhysicalNode("10.0.2.1");
    // ins.AddPhysicalNode("10.0.2.2");
    // ins.AddPhysicalNode("10.0.2.3");
    // ins.AddPhysicalNode("10.0.2.4");
    // std::vector<string> change_ips;
    // change_ips.emplace_back("10.0.2.1");
    // change_ips.emplace_back("10.0.2.2");

    // string key = to_string(16384) + "#" + to_string(1);
    // uint32_t partition = ins.FNVHash(key);
    // LOG(INFO) << partition;

    // bool res = ins.CheckIfExtentInSpecifyNode(2, change_ips, "10.0.2.3", 16384, 
    // 1);
    // LOG(INFO) << res;
    // ASSERT_EQ(res, true);

    //测试样例5，虚拟节点不同时数据分布情况测试，节点数从2到10的变化过程


    // for(int node_count = 2; node_count <= 10; ++node_count) {
    //     // 初始化节点
    //     init_nodes(node_count);
        
    //     // 执行分布统计
    //     batch_distribute(node_count);
        
    //     // 输出结果
    // for(const auto& node : node_list) {
    //     double percent = node.counter * 100.0 / 100000000;
    //     double max_percent = node.max_extent * 100.0 / 100000000;
    //     LOG(INFO) << node.ip << ": "
    //             << "Count=" << node.counter 
    //             << "(" << percent << "%), "
    //             << "MaxExtent=" << node.max_extent 
    //             << "(" << max_percent << "%)";
    // }
    //     LOG(INFO) << "=====================\n" << std::endl;
    //     ins.ClearHash();
    // }

    //测试样例6， 测试缓存表功能正确性
    
    // HashClient &ins = HashClient::instance();
    // ins.SetVirtualNodeNum("10.0.2.1", 10);
    // ins.SetVirtualNodeNum("10.0.2.2", 10);
    // ins.SetVirtualNodeNum("10.0.2.3", 10);
    // ins.SetVirtualNodeNum("10.0.2.4", 10);
    // ins.AddPhysicalNode("10.0.2.1");
    // ins.AddPhysicalNode("10.0.2.2");
    // ins.AddPhysicalNode("10.0.2.3");
    // ins.AddPhysicalNode("10.0.2.4");

    // ins.set_ip_status_map("10.0.2.1", 1);
    // ins.set_ip_status_map("10.0.2.2", 1);
    // ins.set_ip_status_map("10.0.2.3", 1);
    // ins.set_ip_status_map("10.0.2.4", 1);

    // std::vector<string> change_ips;
    // change_ips.emplace_back("10.0.2.1");
    // change_ips.emplace_back("10.0.2.2");

    // std::vector<string> changed_ips;
    // changed_ips = ins.get_changed_ips(2, change_ips);

    // bool res = ins.CheckIfExtentInSpecifyNode(changed_ips, "10.0.2.3", 16384, 1);

    // LOG(INFO) << res;
    // ASSERT_EQ(res, true);
}

// ./tmp_build/src/gausskernel/storage/nvmdb/test/itest/nvmdb_itest --gtest_filter=ScaleteamTest.MutexTest
TEST_F(ScaleteamTest, MutexTest)
{
    FLAGS_logtostderr = true;
    // 多线程测试mutex
    std::vector<std::thread> threads;
    HashClient &ins = HashClient::instance();
    static const int thread_num = 30;

    // auto start = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < thread_num; i++) {
        threads.emplace_back([i]() { WriteData(i * 10); });
    }

    for (auto &t : threads) {
        t.join();
    }

    ASSERT_EQ(ins.get_hashmap().size(), 150);

    // auto end = std::chrono::high_resolution_clock::now();
    // std::chrono::duration<double> diff = end - start;
    // std::cout << "Total time: " << diff.count() << " seconds" << std::endl;
    // ins.print_hashmap();
}