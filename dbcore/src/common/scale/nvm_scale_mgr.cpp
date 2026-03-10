#include "common/scale/nvm_scale_mgr.h"
#include "common/nvm_types.h"
#include "common/scale/nvm_trans.h"
#include "glog/logging.h"
#include "hash_client.h"
#include "nvm_cfg.h"
#include "table_space/nvm_table_space.h"
#include "task_2.pb.h"
#include <atomic>
#include <cstdint>
#include <netdb.h>
#include <thread>
#include <utility>
#include <vector>

namespace NVMDB {
std::atomic<bool> ScaleMgr::running(true);
// void ScaleMgr::UpdateHash(meta::ScaleNodeType node_type, std::vector<std::string> scale_down_src_ips)
// {
//     switch (scale_node_type) {
//         case meta::ScaleNodeType::SCALE_OUT_SRC: {
//             for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
//                 LOG(INFO) << "  UpdateHash SCALE_OUT_SRC" << (*ip_iter);
//             }
//             LOG(INFO) << "UpdateHash test HashClient before HashClient::instance().Out_Update_Hash";
//             HashClient::instance().print_hashmap();

//             HashClient::instance().OutUpdateHash(other_node_ips);

//             LOG(INFO) << "UpdateHash test HashClient after HashClient::instance().Out_Update_Hash";
//             HashClient::instance().print_hashmap();
//             break;
//         }
//         case meta::ScaleNodeType::SCALE_DOWN_SRC: {
//             for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
//                 LOG(INFO) << "  UpdateHash SCALE_DOWN_SRC , other =" << (*ip_iter);
//             }

//             LOG(INFO) << "UpdateHash test HashClient before HashClient::instance().Out_Update_Hash";
//             HashClient::instance().print_hashmap();

//             for (auto ip_iter = scale_down_src_ips.begin(); ip_iter != scale_down_src_ips.end(); ip_iter++) {
//                 // DeleteNode((*ip_iter));
//                 HashClient::instance().DownUpdateHash(scale_down_src_ips);
//             }

//             LOG(INFO) << "UpdateHash test HashClient after HashClient::instance().DownUpdateHash";
//             HashClient::instance().print_hashmap();

//             break;
//         }
//         case meta::ScaleNodeType::SCALE_DOWN_DST:
//         case meta::ScaleNodeType::SCALE_OUT_DST: {
//             // DO NOTHING
//             break;
//         }

//         case meta::ScaleNodeType::NO_NEED:
//         default:
//             break;
//     }
// }

int ScaleMgr::destroy()
{
    int ret = 0;
    int num_of_trnasporter = other_node_ips.size();

    // 释放transporters 其中包括dereg mr
    for (int i = 0; i < num_of_trnasporter; i++) {
        delete transporters[i];
    }
    delete[] transporters;

    // 释放peer
    if (scale_node_type == meta::ScaleNodeType::SCALE_DOWN_SRC ||
        scale_node_type == meta::ScaleNodeType::SCALE_OUT_SRC) {
        for (int i = 0; i < num_of_trnasporter; i++) {
            ret = rpma_peer_delete(&peers[i]);
            if (ret) {
                // LOG(INFO) << "  destroy rpma_peer_delete failed ";
            }
        }
    } else if (scale_node_type == meta::ScaleNodeType::SCALE_DOWN_DST ||
               scale_node_type == meta::ScaleNodeType::SCALE_OUT_DST) {
        ret = rpma_peer_delete(&peers[0]);
        if (ret) {
            // LOG(INFO) << "  destroy rpma_peer_delete failed ";
        }
    }
    delete[] peers;

    std::vector<std::string>().swap(other_node_ips);
    std::vector<std::string>().swap(change_ips);
    return ret;
}

void ScaleMgr::InitTransporters(TableSpace *tableSpace, Table **table, const std::vector<std::string> &ips,
                                std::string &ip, meta::ScaleNodeType type, MappingTableManager *map_mgr)
{
    int num_of_trnasporter = 0;
    num_of_trnasporter = ips.size();
    transporters = new Transporter *[num_of_trnasporter];  // 分配指针数组
    if (type == meta::ScaleNodeType::SCALE_DOWN_SRC || type == meta::ScaleNodeType::SCALE_OUT_SRC) {
        peers = new rpma_peer *[num_of_trnasporter];
    } else if (type == meta::ScaleNodeType::SCALE_DOWN_DST || type == meta::ScaleNodeType::SCALE_OUT_DST) {
        peers = new rpma_peer *[1];
        peers[0] = NULL;
        server_peer_via_address(ip.c_str(), &peers[0]);
    }

    for (size_t i = 0; i < num_of_trnasporter; i++) {
        if (type == meta::ScaleNodeType::SCALE_DOWN_SRC || type == meta::ScaleNodeType::SCALE_OUT_SRC) {
            peers[i] = NULL;
            client_peer_via_address(ips[i].c_str(), &peers[i]);
        }
        size_t peer_idx;
        TransType trans_type = TransType::InvalidType;

        if (type == meta::ScaleNodeType::SCALE_DOWN_SRC || type == meta::ScaleNodeType::SCALE_OUT_SRC) {
            peer_idx = i;
        } else if (type == meta::ScaleNodeType::SCALE_DOWN_DST || type == meta::ScaleNodeType::SCALE_OUT_DST) {
            peer_idx = 0;
        }

        if (type == meta::ScaleNodeType::SCALE_OUT_SRC || type == meta::ScaleNodeType::SCALE_OUT_DST) {
            trans_type = TransType::TransScaleOut;
        } else if (type == meta::ScaleNodeType::SCALE_DOWN_SRC || type == meta::ScaleNodeType::SCALE_DOWN_DST) {
            trans_type = TransType::TransScaleDown;
        }
        transporters[i] = new Transporter(tableSpace, table, trans_type, peers[peer_idx]);  // 创建每个Transporter实例
        transporters[i]->setMapMgr(map_mgr);
        if (type == meta::ScaleNodeType::SCALE_DOWN_SRC || type == meta::ScaleNodeType::SCALE_OUT_SRC) {
            transporters[i]->setOtherNodeIp(ips[i]);
            // LOG(INFO) << "  transporters id " << i << "OtherNodeIp" << transporters[i]->getOtherNodeIp();
        }
    }
}

void ScaleMgr::ExportData(Transporter *transporter, std::promise<int> &&ret_promise)
{
    int ret = 0;
    struct rpma_conn_private_data trans_items_pdata;
    struct common_data data = {0};
    struct rpma_conn *conn = NULL;
    // 开始计时
    LOG(INFO) << "SRC to :" << transporter->getOtherNodeIp().c_str() << " PrepareTransData Begin" ;
    auto start_time = std::chrono::high_resolution_clock::now();

    ret = transporter->PrepareTransData();

    // 结束计时
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    LOG(INFO) << "SRC to :" << transporter->getOtherNodeIp().c_str() << " PrepareTransData: " << duration << " 毫秒";

    if (ret) {
        LOG(WARNING) << "  ExportData PrepareTransData failed ";
    }
    if (!ret) {
        ret = transporter->RegisterTransItems(trans_items_pdata, data);
        if (ret) {
            LOG(WARNING) << "  ExportData RegisterTransItems failed ";
        }
    }
    if (!ret) {
        // client连接时有可能server服务端还没起来 暂时设定为client不断重试连接server
        while (true) {
            if (!running.load()) {  // 全局标志触发退出
                LOG(INFO) << "Src accept interrupted by global flag";
                // TODO 如果还有transporter 在用这个ep接受其他src的数据?
                ret = -1;
                break;
            }
            ret = client_connect(transporter->getRpmaPeer(), transporter->getOtherNodeIp().c_str(),
                                 NVMDB::Cfg::Instance().ScalePort().c_str(), NULL, &trans_items_pdata, &conn);
            if (ret) {
                std::this_thread::sleep_for(std::chrono::seconds(1));
            } else {
                LOG(INFO) << "  client_connect success";
                break;
            }
        }
        (void)common_wait_for_conn_close_and_disconnect(&conn);
    }
    if (!ret) {
        LOG(INFO) << "  Client ExportData finish";
    } else {
        LOG(WARNING) << "  ExportData failed";
    }

    ret_promise.set_value(ret);
}

// void ScaleMgr::ImportData(Transporter *transporter, struct rpma_ep *ep, std::promise<int> &&ret_promise)
// {
//     int ret = 0;
//     struct rpma_conn *conn = NULL;
//     LOG(INFO) << "  SCALE_DOWN_DST server_accept_connection begin";
//     ret = server_accept_connection(ep, NULL, NULL, &conn);
//     LOG(INFO) << "  SCALE_DOWN_DST server_accept_connection end";
//     if (!ret) {
//         ret = transporter->ReceiveTransItems(conn);
//     }
//     if (!ret) {
//         ret = transporter->ReceiveTransData(conn);
//     }
//     (void)common_disconnect_and_wait_for_conn_close(&conn);
//     LOG(INFO) << "  Server ImportData test finish";
//     ret_promise.set_value(ret);
// }

// scale控制标志

void ScaleMgr::CancelScale()
{
    running.store(false);
}
void ScaleMgr::ImportData(Transporter *transporter, struct rpma_conn **conn, std::promise<int> &&ret_promise,std::promise<int> &&extent_size_promise)
{
    int ret = 0;
    int extent_item_size = 0;
    if (!ret) {
        ret = transporter->ReceiveTransItems(*conn,extent_item_size);
    }
    if (!ret) {
        // 开始计时
        LOG(INFO) << "DST FROM :" << transporter->getOtherNodeIp().c_str() << " 接收extent+Map+TmpMasterMap Begin" ;
        auto start_time = std::chrono::high_resolution_clock::now();
        ret = transporter->ReceiveTransData(*conn);
        // 结束计时
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
        LOG(INFO) << "DST FROM :" << transporter->getOtherNodeIp().c_str() << " 接收extent+Map+TmpMasterMap: " << duration << " 毫秒";
    }

    (void)common_disconnect_and_wait_for_conn_close(conn);
    LOG(INFO) << "  Server ImportData test finish";
    extent_size_promise.set_value(extent_item_size);
    ret_promise.set_value(ret);
}

void ScaleMgr::FreeData(Transporter *transporter, std::promise<int> &&ret_promise)
{
    int ret = 0;
     // 开始计时
     LOG(INFO) << "SRC TO :" << transporter->getOtherNodeIp().c_str() << " delete extent+Map+部分TmpMasterMap Begin" ;
     auto start_time = std::chrono::high_resolution_clock::now();

    ret = transporter->DeleteTransData();

    // 结束计时
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    LOG(INFO) << "SRC TO :" << transporter->getOtherNodeIp().c_str() << "delete extent+Map+部分TmpMasterMap: " << duration << " 毫秒";
    ret_promise.set_value(ret);
}

void ScaleMgr::SrcRollBack(Transporter *transporter, std::promise<int> &&ret_promise)
{
    int ret = 0;
    ret = transporter->SrcRollBack();
    ret_promise.set_value(ret);
}

void ScaleMgr::DstRollBack(Transporter *transporter, std::promise<int> &&ret_promise)
{
    int ret = 0;
    ret = transporter->DstRollBack();
    ret_promise.set_value(ret);
}

int ScaleMgr::ExportDataWithoutPromise(Transporter *transporter)
{
    int ret = 0;
    struct rpma_conn_private_data trans_items_pdata;
    struct common_data data = {0};
    struct rpma_conn *conn = NULL;
    ret = transporter->PrepareTransData();
    if (!ret) {
        ret = transporter->RegisterTransItems(trans_items_pdata, data);
        if (ret) {
            LOG(INFO) << "  ExportData RegisterTransItems failed ";
        }
    }
    if (!ret) {
        // client连接时有可能server服务端还没起来 暂时设定为client不断重试连接server
        while (true) {
            ret = client_connect(transporter->getRpmaPeer(), transporter->getOtherNodeIp().c_str(),
                                 NVMDB::Cfg::Instance().ScalePort().c_str(), NULL, &trans_items_pdata, &conn);
            if (ret) {
                std::this_thread::sleep_for(std::chrono::seconds(5));
            } else {
                LOG(INFO) << "  client_connect success";
                break;
            }
        }
    }
    (void)common_wait_for_conn_close_and_disconnect(&conn);
    LOG(INFO) << "  Client ExportData finish";
    return ret;
}

int ScaleMgr::ImportDataWithoutPromise(Transporter *transporter, struct rpma_ep *ep)
{
    int ret = 0;
    struct rpma_conn *conn = NULL;
    LOG(INFO) << "  SCALE_DOWN_DST server_accept_connection begin";
    ret = server_accept_connection(ep, NULL, NULL, &conn);
    LOG(INFO) << "  SCALE_DOWN_DST server_accept_connection end";
    int extent_item_size = 0;
    if (!ret) {
        ret = transporter->ReceiveTransItems(conn,extent_item_size);
    }
    if (!ret) {
        ret = transporter->ReceiveTransData(conn);
    }
    (void)common_disconnect_and_wait_for_conn_close(&conn);
    LOG(INFO) << "  Server ImportData test finish";
    return ret;
}

int ScaleMgr::FreeDataWithoutPromise(Transporter *transporter)
{
    int ret = 0;
    ret = transporter->DeleteTransData();
    return ret;
}

bool ScaleMgr::FoundTransIdxByOtherNodeIp(std::string other_ip, int &trans_id)
{
    bool found = false;
    int idx = 0;
    for (; idx < other_node_ips.size(); idx++) {
        // LOG(INFO) << "  FoundTransIdxByOtherNodeIp compare  " << transporters[idx]->getOtherNodeIp() << "and"
        //           << other_ip;
        if (transporters[idx]->getOtherNodeIp().compare(other_ip) == 0) {
            found = true;
            break;
        }
    }
    if (found) {
        trans_id = idx;
    }
    return found;
}
int ScaleMgr::PrepareScale()
{
    int ret = 0;
    // 开始计时
    LOG(INFO) <<  " Mgr PrepareScale 清理Entry Begin" ;
    auto start_time = std::chrono::high_resolution_clock::now();
    ResetGlobalRowIdMapCache(tables);
    // 结束计时
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    LOG(INFO) << " Mgr PrepareScale 清理Entry " << duration << " 毫秒";
    return ret;
}

int ScaleMgr::StartScale()
{
    int ret = 0;
    std::vector<std::thread> threads;
    std::vector<std::future<int>> futures;
    std::vector<std::future<int>> extent_size_futures;
    std::vector<struct rpma_conn *> rpma_conn_ptrs;
    rpma_conn_ptrs.resize(other_node_ips.size());
    struct rpma_ep *ep = NULL;

    switch (scale_node_type) {
        case meta::ScaleNodeType::SCALE_OUT_SRC:
        case meta::ScaleNodeType::SCALE_DOWN_SRC: {
            // LOG(INFO) << "  SRC before scale DebugPrintTmpMasterMapItems";
            // DebugPrintTmpMasterMapItems();
            for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
                int trans_id = -1;
                bool found = FoundTransIdxByOtherNodeIp(*ip_iter, trans_id);
                if (found) {
                    std::promise<int> promise_ret;
                    futures.emplace_back(promise_ret.get_future());
                    threads.emplace_back(ExportData, transporters[trans_id], std::move(promise_ret));
                }
            }
            break;
        }
        case meta::ScaleNodeType::SCALE_OUT_DST:
        case meta::ScaleNodeType::SCALE_DOWN_DST: {
            // LOG(INFO) << "  DST before scale DebugPrintTmpMasterMapItems";
            // DebugPrintTmpMasterMapItems();
            LOG(INFO) << "  SCALE_DOWN_DST rpma_ep_listen start";
            ret = rpma_ep_listen(peers[0], node_ip.c_str(), NVMDB::Cfg::Instance().ScalePort().c_str(), &ep);
            LOG(INFO) << "  SCALE_DOWN_DST rpma_ep_listen end";
            for (int trans_id = 0; trans_id < other_node_ips.size(); trans_id++) {
                rpma_conn_ptrs[trans_id] = nullptr;
                LOG(INFO) << "  SCALE_DOWN_DST server_accept_connection begin";
                server_accept_connection(ep, nullptr, nullptr, &rpma_conn_ptrs[trans_id]);
                LOG(INFO) << "  SCALE_DOWN_DST server_accept_connection end";
                std::promise<int> promise_ret;
                std::promise<int> promise_extent_size;
                futures.emplace_back(promise_ret.get_future());
                extent_size_futures.emplace_back(promise_extent_size.get_future());
                threads.emplace_back(ImportData, transporters[trans_id], &rpma_conn_ptrs[trans_id], std::move(promise_ret),std::move(promise_extent_size));
            }
            break;
        }

        case meta::ScaleNodeType::NO_NEED:
        default:
            break;
    }

    for (auto &thread : threads) {
        thread.join();
    }
    // if (scale_node_type == meta::ScaleNodeType::SCALE_OUT_SRC ||
    //     scale_node_type == meta::ScaleNodeType::SCALE_DOWN_SRC) {
    //     TryUnlockS();
    // }

    if (ep != NULL) {
        ret = rpma_ep_shutdown(&ep);
        if (ret) {
            LOG(WARNING) << "  SCALE_OUT_SRC rpma_ep_shutdown failed";
            DCHECK(false);
        }
    }

    for (auto &future_ret : futures) {
        if (future_ret.get() != 0) {
            ret = -1;
            LOG(WARNING) << "  StartScale failed";
            break;
        }
    }
    int all_extent_item_size = 0;
    for (auto &extent_size_ret : extent_size_futures) {
        all_extent_item_size += extent_size_ret.get();
        double total_size_gb = all_extent_item_size * 2.0 / 1024; // 2MB 转换为 GB
        LOG(INFO) << "接收extent数量: " << all_extent_item_size 
                  << "; 数据规模: " << std::fixed << std::setprecision(3) << total_size_gb << " GB";
    }

    return ret;
}

int ScaleMgr::RollBackScale()
{
    int ret = 0;
    std::vector<std::thread> threads;
    std::vector<std::future<int>> futures;

    switch (scale_node_type) {
        case meta::ScaleNodeType::SCALE_OUT_SRC:
        case meta::ScaleNodeType::SCALE_DOWN_SRC: {
            for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
                int trans_id = -1;
                bool found = FoundTransIdxByOtherNodeIp(*ip_iter, trans_id);
                if (found) {
                    std::promise<int> promise_ret;
                    futures.emplace_back(promise_ret.get_future());
                    threads.emplace_back(SrcRollBack, transporters[trans_id], std::move(promise_ret));
                }
            }
            break;
        }
        case meta::ScaleNodeType::SCALE_OUT_DST:
        case meta::ScaleNodeType::SCALE_DOWN_DST: {
            for (int trans_id = 0; trans_id < other_node_ips.size(); trans_id++) {
                std::promise<int> promise_ret;
                futures.emplace_back(promise_ret.get_future());
                threads.emplace_back(DstRollBack, transporters[trans_id], std::move(promise_ret));
            }
            break;
        }

        case meta::ScaleNodeType::NO_NEED:
        default:
            break;
    }

    for (auto &thread : threads) {
        thread.join();
    }

    for (auto &future_ret : futures) {
        if (future_ret.get() != 0) {
            ret = -1;
            LOG(INFO) << "  RollBackScale failed";
            DCHECK(false);
            break;
        }
    }
    return ret;
}

int ScaleMgr::StartScaleSingleThreadTest()
{
    int ret = 0;
    struct rpma_ep *ep = NULL;

    switch (scale_node_type) {
        case meta::ScaleNodeType::SCALE_OUT_SRC:
        case meta::ScaleNodeType::SCALE_DOWN_SRC: {
            // todo update hash
            //  UpdateHash(scale_node_type, scale_down_src_ips);

            for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
                int trans_id = -1;
                bool found = FoundTransIdxByOtherNodeIp(*ip_iter, trans_id);
                if (found) {
                    ret = ExportDataWithoutPromise(transporters[trans_id]);
                }
            }
            break;
        }
        case meta::ScaleNodeType::SCALE_OUT_DST:
        case meta::ScaleNodeType::SCALE_DOWN_DST: {
            LOG(INFO) << "  SCALE_DOWN_DST rpma_ep_listen start";
            ret = rpma_ep_listen(peers[0], node_ip.c_str(), NVMDB::Cfg::Instance().ScalePort().c_str(), &ep);
            LOG(INFO) << "  SCALE_DOWN_DST rpma_ep_listen end";
            for (int trans_id = 0; trans_id < other_node_ips.size(); trans_id++) {
                ret = ImportDataWithoutPromise(transporters[trans_id], ep);
            }
            break;
        }

        case meta::ScaleNodeType::NO_NEED:
        default:
            break;
    }

    if (ep != NULL) {
        ret = rpma_ep_shutdown(&ep);
        if (ret) {
            LOG(INFO) << "  SCALE_OUT_SRC rpma_ep_shutdown failed";
            DCHECK(false);
        }
    }

    return ret;
}

int ScaleMgr::FinishScale()
{
    int ret = 0;
    std::vector<std::thread> threads;
    std::vector<std::future<int>> futures;
    switch (scale_node_type) {
        case meta::ScaleNodeType::SCALE_OUT_SRC:
        case meta::ScaleNodeType::SCALE_DOWN_SRC: {
            for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
                int trans_id = -1;
                bool found = FoundTransIdxByOtherNodeIp(*ip_iter, trans_id);
                if (found) {
                    std::promise<int> promise_ret;
                    futures.emplace_back(promise_ret.get_future());
                    threads.emplace_back(FreeData, transporters[trans_id], std::move(promise_ret));
                }
            }
            break;
        }
        case meta::ScaleNodeType::SCALE_DOWN_DST:
        case meta::ScaleNodeType::SCALE_OUT_DST: {
            // TODO 也需要释放X锁（标记）
            break;
        }

        case meta::ScaleNodeType::NO_NEED:
        default:
            break;
    }

    for (auto &thread : threads) {
        thread.join();
    }
    // 开始计时
    LOG(INFO) << " Mgr删除部分TmpMasterMap Begin" ;
    auto start_time = std::chrono::high_resolution_clock::now();
    FilterTmpMaster();
    // 结束计时
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
    LOG(INFO) << " Mgr删除部分TmpMasterMap: " << duration << " 毫秒";
    switch (scale_node_type) {
        case meta::ScaleNodeType::SCALE_OUT_SRC:
        case meta::ScaleNodeType::SCALE_DOWN_SRC: {
            // LOG(INFO) << "  SRC after scale DebugPrintTmpMasterMapItems";
            // DebugPrintTmpMasterMapItems();
            break;
        }
        case meta::ScaleNodeType::SCALE_DOWN_DST:
        case meta::ScaleNodeType::SCALE_OUT_DST: {
            // LOG(INFO) << "  DST after scale DebugPrintTmpMasterMapItems";
            // DebugPrintTmpMasterMapItems();
            break;
        }

        case meta::ScaleNodeType::NO_NEED:
        default:
            break;
    }

    for (auto &future_ret : futures) {
        if (future_ret.get() != 0) {
            ret = -1;
            LOG(INFO) << "  FinishScale failed";
            DCHECK(false);
            break;
        }
    }
    return ret;
}

int ScaleMgr::FinishScaleSingleThreadTest()
{
    int ret = 0;
    std::vector<std::thread> threads;
    std::vector<std::future<int>> futures;
    switch (scale_node_type) {
        case meta::ScaleNodeType::SCALE_OUT_SRC:
        case meta::ScaleNodeType::SCALE_DOWN_SRC: {
            for (auto ip_iter = other_node_ips.begin(); ip_iter != other_node_ips.end(); ip_iter++) {
                int trans_id = -1;
                LOG(INFO) << "  FoundTransIdxByOtherNodeIp begin";
                bool found = FoundTransIdxByOtherNodeIp(*ip_iter, trans_id);
                if (found) {
                    LOG(INFO) << "  FoundTransIdxByOtherNodeIp FOUND! trans_id = " << trans_id;
                } else {
                    LOG(INFO) << "  FoundTransIdxByOtherNodeIp NOT FOUND!";
                }
                if (found) {
                    LOG(INFO) << "  FreeDataWithoutPromise begin,trans_id = " << trans_id;
                    int ret = FreeDataWithoutPromise(transporters[trans_id]);
                }
            }
            break;
        }
        case meta::ScaleNodeType::SCALE_DOWN_DST:
        case meta::ScaleNodeType::SCALE_OUT_DST: {
            // TODO 也需要释放X锁（标记）
            break;
        }

        case meta::ScaleNodeType::NO_NEED:
        default:
            break;
    }
    return ret;
}

// void ScaleMgr::TryUnlockS()
// {
//     std::vector<TableSegMetaData> tableMetas = m_tableSpace->getTableSegMetaDatas();
//     for (TableSegMetaData meta : tableMetas) {
//         TableId tableId = meta.m_oid;
//         Table *table = tables[tableId];
//         RowIdMap *rowIdMap = table->m_rowIdMap;

//         for (auto it : table->distTable->tmpMasterMap) {
//             RowId logical_row_id = it.first;
//             RowIdMapEntry *rowEntry = rowIdMap->GetEntry(logical_row_id, false);
//             DCHECK(rowEntry != nullptr);
//             if (!rowEntry->StryUnlock(table, logical_row_id)) {
//                 LOG(INFO) << "  StryUnlock failed " << " table id = " << tableId << " lid = " << logical_row_id
//                           << " pid = " << it.second;
//             }
//         }
//     }
// }

void ScaleMgr::FilterTmpMaster()
{
    uint16_t type;
    if (scale_node_type == meta::SCALE_OUT_SRC || scale_node_type == meta::SCALE_OUT_DST) {
        type = 1;
    } else if (scale_node_type == meta::SCALE_DOWN_SRC || scale_node_type == meta::SCALE_DOWN_DST) {
        type = 2;
    } else {
        return;
    }
    auto changed_ips = HashClient::instance().get_changed_ips(type, change_ips);
    std::vector<TableSegMetaData> tableMetas = m_tableSpace->getTableSegMetaDatas();
    for (TableSegMetaData meta : tableMetas) {
        TableId tableId = meta.m_oid;
        if (Cfg::Instance().isIndexScatter() && (tableId == 16384 || tableId == 16422)) {
            continue;
        } else {
            Table *table = tables[tableId];
            RowIdMap *rowIdMap = table->m_rowIdMap;
            for (auto it = table->distTable->tmpMasterMap.begin(); it != table->distTable->tmpMasterMap.end();) {
                uint32_t logical_extent = it->first / rowIdMap->getTuplesPerExtent();
                uint32_t physical_extent = it->second / rowIdMap->getTuplesPerExtent();
                if (!HashClient::instance().CheckIfExtentInSpecifyNode(changed_ips, Cfg::Instance().RdmaIp(),
                                                                       tableId, logical_extent) &&
                    !HashClient::instance().CheckIfExtentInSpecifyNode(changed_ips, Cfg::Instance().RdmaIp(),
                                                                       tableId,
                                                                       physical_extent)) {  // 逻辑和物理都不在本节点
                    // LOG(INFO) << "  filter  " << " table id = " << tableId << " lid = " << it->first
                    //           << " pid = " << it->second;
                    it = table->distTable->tmpMasterMap.erase(it);  // 删除元素并更新迭代器
                } else {
                    ++it;  // 仅更新迭代器
                }
            }
        }
    }
}

}  // namespace NVMDB