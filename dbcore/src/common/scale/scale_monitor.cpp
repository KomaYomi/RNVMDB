#include <cassert>
#include <chrono>
#include <iostream>
#include <gflags/gflags.h>
#include "glog/logging.h"
#include "common/scale/scale_monitor.h"
#include "hash_client.h"
#include "meta_client.h"
#include "nvm_cfg.h"
#include "task_2.pb.h"
#include <thread>
#include "common/scale/nvm_scale_mgr.h"
#include "heap/nvm_heap.h"

namespace NVMDB {
// 后台跑的线程，用于和 meta_server 保持通讯
void BackgroundCancel(meta::ScaleNodeType type, NVMDB::ScaleMgr * scaleMgr) {
    // LOG(INFO) << "等待5秒后cancel";
    // LOG(INFO) << scaleMgr->getOtherNodeIps()[0];
    // std::this_thread::sleep_for(std::chrono::seconds(5));
    // scaleMgr->CancelScale();
    // scaleMgr->RollBackScale();
    // LOG(INFO) << "cancel了";
}

void ScaleSrcFunc(NVMDB::Table **tables, std::vector<std::string> other_ips, std::vector<std::string> all_change_ips, meta::ScaleNodeType type)
{
    int ret = 0;

    std::string this_ip = NVMDB::Cfg::Instance().RdmaIp();

    assert(tables != nullptr);
    NVMDB::ScaleMgr *scale_mgr = nullptr;

    scale_mgr =
        new NVMDB::ScaleMgr(NVMDB::g_heapSpace, type, tables, other_ips, this_ip,
        NVMDB::g_mappingTableManager.get());

    scale_mgr->setAllChangeIps(all_change_ips);
    // std::thread bg(BackgroundCancel, type, std::ref(scale_mgr));
    // bg.detach();
    LOG(INFO) << "开始伸缩(StartScale)";
    ret = scale_mgr->StartScale();
    if (ret) {
        LOG(WARNING) << "开始伸缩(StartScale)执行失败！";
    } else {
        LOG(INFO) << "开始伸缩(StartScale)执行成功";
    }

    // src 需要接收到结束信号再执行 FinishScale 删除数据
    MetaClient client(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp());
    while(!client.IsFullScaleFinished(HashClient::instance().get_version())) {
        LOG(INFO) << "集群弹性伸缩核心阶段还未结束, 等待";
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
    LOG(INFO) << "集群弹性伸缩核心阶段已结束";
    LOG(INFO) << "本节点开始执行弹性伸缩收尾阶段";
    ret = scale_mgr->FinishScale();
    delete scale_mgr;
    LOG(INFO) << "弹性伸缩收尾阶段执行结束";
    client.GetNewHash(HashClient::instance().get_version());
    LOG(INFO) << "拉取更新哈希环完毕";
    LOG(INFO) << "【【本节点弹性伸缩结束】】";
    LOG(INFO) << "【【本节点弹性伸缩结束】】";
    LOG(INFO) << "【【本节点弹性伸缩结束】】";
    // HashClient::instance().print_hashmap();
}

void ScaleDstFunc(NVMDB::Table **tables, std::vector<std::string> other_ips, std::vector<std::string> all_change_ips, meta::ScaleNodeType type)
{
    int ret = 0;
    std::string this_ip = NVMDB::Cfg::Instance().RdmaIp();

    NVMDB::ScaleMgr *scale_mgr = nullptr;

    scale_mgr =
        new NVMDB::ScaleMgr(NVMDB::g_heapSpace, type, tables, other_ips, this_ip,
        NVMDB::g_mappingTableManager.get());
    
    scale_mgr->setAllChangeIps(all_change_ips);
    
    LOG(INFO) << "开始伸缩(StartScale)";
    ret = scale_mgr->StartScale();
    if (ret) {
        LOG(WARNING) << "开始伸缩(StartScale)执行失败！";
    } else {
        LOG(INFO) << "开始伸缩(StartScale)执行成功";
    }

    // 联系 meta
    MetaClient client(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp());
    client.SetScaleFinished();
    LOG(INFO) << "本节点弹性伸缩核心步骤结束, 开始执行弹性伸缩收尾阶段";
    ret = scale_mgr->FinishScale();
    delete scale_mgr;
    LOG(INFO) << "弹性伸缩收尾阶段执行结束";
    // dst 需要接收到结束信号再执行 拿取新 哈希环
    while(!client.IsFullScaleFinished(HashClient::instance().get_version())) {
        LOG(INFO) << "集群弹性伸缩核心阶段还未结束, 等待";
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
    LOG(INFO) << "集群弹性伸缩核心阶段已结束";
    client.GetNewHash(HashClient::instance().get_version());
    LOG(INFO) << "拉取更新哈希环完毕";
    LOG(INFO) << "【【本节点弹性伸缩结束】】";
    LOG(INFO) << "【【本节点弹性伸缩结束】】";
    LOG(INFO) << "【【本节点弹性伸缩结束】】";
    // HashClient::instance().print_hashmap();
    
}

void ScalePrepareFunc(NVMDB::Table **tables)
{
    NVMDB::ScaleMgr *scale_mgr = nullptr;
    std::vector<std::string> tmp;
    std::string this_ip = NVMDB::Cfg::Instance().RdmaIp();
    LOG(INFO) << "开始伸缩准备(PrepareScale)";
    // 这边的ips ip type 等都随意
    scale_mgr =
        new NVMDB::ScaleMgr(NVMDB::g_heapSpace, meta::ScaleNodeType::NO_NEED, tables, tmp, this_ip, NVMDB::g_mappingTableManager.get());
    scale_mgr->PrepareScale();
    LOG(INFO) << "伸缩准备(PrepareScale)执行结束";
    delete scale_mgr;
}

ScaleMonitor &ScaleMonitor::getInstance()
{
    static ScaleMonitor instance;
    return instance;
}

ScaleMonitor::ScaleMonitor()
{}

void ScaleMonitor::tiktok(std::function<void(NVMDB::Table **, std::vector<std::string> other_ips, std::vector<std::string> all_change_ips, meta::ScaleNodeType type)> srcFunc,
                          std::function<void(NVMDB::Table **, std::vector<std::string> other_ips, std::vector<std::string> all_change_ips, meta::ScaleNodeType type)> dstFunc,
                          std::function<void(NVMDB::Table **tables)> prepareFunc,
                          std::function<NVMDB::Table **()> getTables_)
{
    assert(getTables_ != nullptr);
    MetaClient client(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp());
    ScaleNodeType type;
    std::string another_ip;
    std::string all_change_ips;
    uint64_t hash_version;
    // 确保弹性伸缩未完成前不能再度触发
    bool isDoing = false;
    // 确保弹性伸缩准备只会有一次
    bool isPrepared = false;
    // 在非弹性伸缩期间的最大轮数
    int max_output_round = 10;
    int cur_output_round = 0;
    while (true) {
        client.GetNodeScaleInfo(HashClient::instance().get_version(), type, another_ip, all_change_ips, hash_version);
        if (type == ScaleNodeType::NO_NEED) {
            isDoing = false;
            isPrepared = false;
            cur_output_round++;
            if (cur_output_round > max_output_round) {
                // 防止上溢
                cur_output_round = max_output_round + 1;
            }
            if (cur_output_round < max_output_round) {
                LOG(INFO) << "type: 无需伸缩(NO_NEED)";
            }
            if (hash_version != HashClient::instance().get_version()) {
                LOG(INFO) << "版本不同, 拉取. server version=" << hash_version << ", local version=" << HashClient::instance().get_version();
                bool is_new = client.GetNewHash(HashClient::instance().get_version());
                if (!is_new) {
                    // HashClient::instance().print_hashmap();
                }
            }
            
        } else if (type == ScaleNodeType::SCALE_OUT_DST) {
            LOG(INFO) << "type: 伸 终点(SCALE_OUT_DST)";
            cur_output_round = 0;
        } else if (type == ScaleNodeType::SCALE_OUT_SRC) {
            LOG(INFO) << "type: 伸 起点(SCALE_OUT_SRC)";
            cur_output_round = 0;
        } else if (type == ScaleNodeType::SCALE_DOWN_DST) {
            LOG(INFO) << "type: 缩 终点(SCALE_DOWN_DST)";
            cur_output_round = 0;
        } else if (type == ScaleNodeType::SCALE_DOWN_SRC) {
            LOG(INFO) << "type: 缩 起点(SCALE_DOWN_SRC)";
            cur_output_round = 0;
        } else if (type == ScaleNodeType::SCALE_PREPARE) {
            LOG(INFO) << "type: 准   备(SCALE_PREPARE), 本机isPrepared="  << isPrepared;
            cur_output_round = 0;
        }
        if (cur_output_round < max_output_round) {
            DLOG(INFO) << "another_ip: " << another_ip << ", hash_ver: " << hash_version;
        }
        std::vector<std::string> another_ips;
        std::vector<std::string> all_change_ips_vec;
        std::string str = another_ip;
        // 将逗号分隔转换为数组
        auto left = str.begin();
        for (auto it = left; it != str.end(); ++it) {
            if (*it == ',') {
                another_ips.emplace_back(&*left, it - left);
                left = it + 1;
            }
        }
        if (left != str.end()) {
            another_ips.emplace_back(&*left, str.end() - left);
        }
        if (cur_output_round < max_output_round) {
            DLOG(INFO) << "another_ip size=" << another_ips.size();
            for (auto it : another_ips) {
                DLOG(INFO) << "--" << it;
            }
        }

        str = all_change_ips;
        // 将逗号分隔转换为数组
        left = str.begin();
        for (auto it = left; it != str.end(); ++it) {
            if (*it == ',') {
                all_change_ips_vec.emplace_back(&*left, it - left);
                left = it + 1;
            }
        }
        if (left != str.end()) {
            all_change_ips_vec.emplace_back(&*left, str.end() - left);
        }
        if (cur_output_round < max_output_round) {
            DLOG(INFO) << "all_change_ips_vec size=" << all_change_ips_vec.size();
            for (auto it : all_change_ips_vec) {
                DLOG(INFO) << "--" << it;
            }
        }

        if (isDoing == false && (type == ScaleNodeType::SCALE_DOWN_SRC || type == ScaleNodeType::SCALE_OUT_SRC)) {
            isDoing = true;
            srcFunc(getTables_(), std::move(another_ips), std::move(all_change_ips_vec), type);
        } else if (isDoing == false && (type == ScaleNodeType::SCALE_DOWN_DST || type == ScaleNodeType::SCALE_OUT_DST)) {
            isDoing = true;
            dstFunc(getTables_(), std::move(another_ips), std::move(all_change_ips_vec), type);
        } else if (isPrepared == false && type == ScaleNodeType::SCALE_PREPARE) {
            isPrepared = true;
            prepareFunc(getTables_());
            client.SetScalePrepared();
        } else if (isPrepared == true && type == ScaleNodeType::SCALE_PREPARE) {
            LOG(INFO) << "远端下发 prepare, 但我们已经做过了, 跳过";
        }
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
}

void ScaleMonitor::StartThread()
{
    std::thread toktik(&ScaleMonitor::tiktok, this, ScaleSrcFunc, ScaleDstFunc, ScalePrepareFunc, getTables);
    toktik.detach();
}
}  // namespace NVMDB