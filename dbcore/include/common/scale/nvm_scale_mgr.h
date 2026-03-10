#ifndef NVMDB_SCALE_MGR_H
#define NVMDB_SCALE_MGR_H

#include "table_space/nvm_table_space.h"
#include "heap/nvm_tuple.h"
#include "nvm_table.h"
#include "nvm_trans.h"
#include <vector>
#include <future> 
#include <thread>
#include "meta.pb.h"
#include "task_2.pb.h"


namespace NVMDB {


//控制一个节点与其他节点弹性伸缩时的数据传输
class ScaleMgr {
public:
    ScaleMgr(TableSpace *tableSpace,  meta::ScaleNodeType type,Table **table, const std::vector<std::string>& ips, std::string &ip,MappingTableManager *map_mgr)
        : scale_node_type(type), other_node_ips(ips.begin(), ips.end()), node_ip(ip),tables(table),m_tableSpace(tableSpace)
          {
            running.store(true);
            InitTransporters(tableSpace, table, ips, ip, type,map_mgr);           
          }

    ~ScaleMgr(){
        destroy();
    }

    void addOtherNodeIp(const std::string& nodeIp) {
        other_node_ips.emplace_back(nodeIp);
    }

    void setOtherNodeIps(const std::vector<std::string> other_ips)
    {
        other_node_ips = other_ips;
    }
    const std::vector<std::string> getOtherNodeIps() const {
        return other_node_ips;
    }

    void setAllChangeIps(const std::vector<std::string> ips)
    {
        change_ips = ips;
        int num_of_trnasporter = other_node_ips.size();
        for(int i = 0;i<num_of_trnasporter;i++){
             transporters[i]->setChangeIps(change_ips);
        }
    }
    const std::vector<std::string> getAllChangeIps() const {
        return change_ips;
    }

    void setTransporters(Transporter **transporters) {
        this->transporters = transporters;
    }
    Transporter **getTransporters() const {
        return transporters;
    }
    int PrepareScale();

    //开始弹性伸缩，多线程形式调用多个具体的transporter执行发送或接收数据
    int StartScale();

    //结束弹性伸缩，多线程形式调用多个具体的transporter执行释放锁以及删除数据等操作，meta准许后再调用该函数
    int FinishScale();

    // 弹性伸缩失败，恢复至原来状态 ， 包括目的节点删除数据，源节点释放锁等
    int RollBackScale();

    int StartScaleSingleThreadTest();
    int FinishScaleSingleThreadTest();
    static void CancelScale();

protected:

private:
    std::vector<std::string> other_node_ips;//记录与其发生数据迁移的其他节点IP 数量与本节点transporter数量一致
    std::vector<std::string> change_ips;// 记录所有变化节点 缩则为scale_down_src_ips，扩则为scale_out_dst_ips
    std::string node_ip;//本节点IP
    meta::ScaleNodeType  scale_node_type;//本节点在弹性伸缩中的角色
    Transporter **transporters;//transporter集合，实际传输的执行者
    rpma_peer **peers;

    TableSpace *m_tableSpace;
    Table **tables;
    static std::atomic<bool> running;
    


private:
    int destroy();

    void InitTransporters(TableSpace *tableSpace, Table **table, 
                                const std::vector<std::string>& ips, std::string &ip ,meta::ScaleNodeType type, MappingTableManager *map_mgr);

    static void ExportData(Transporter *transporter, std::promise<int>&& ret_promise);//发送数据
    static void FreeData(Transporter *transporter, std::promise<int>&& ret_promise);//释放锁、删除旧数据
    static void ImportData(Transporter *transporter, struct rpma_conn **conn, std::promise<int> &&ret_promise,std::promise<int> &&extent_size_promise);//接收数据
    static void SrcRollBack(Transporter *transporter, std::promise<int>&& ret_promise);// 失败回滚
    static void DstRollBack(Transporter *transporter, std::promise<int>&& ret_promise);// 失败回滚

    void TryUnlockS();
    void FilterTmpMaster();

    int ExportDataWithoutPromise(Transporter *transporter);

    int ImportDataWithoutPromise(Transporter *transporter, struct rpma_ep *ep);

    int FreeDataWithoutPromise(Transporter *transporter);


    //src选择extent前更新hash环（根据other_node_ips或scale_down_src_ips），仅供选择extent使用，更新后不一定是完整的新hash环
    void UpdateHash(meta::ScaleNodeType node_type, std::vector<std::string> scale_down_src_ips);
    bool FoundTransIdxByOtherNodeIp(std::string other_ip, int& trans_id);

    void DebugPrintTmpMasterMapItems(){
        LOG(INFO) << "Tmp master map:";
        std::vector<TableSegMetaData> tableMetas = m_tableSpace->getTableSegMetaDatas();
        for (TableSegMetaData meta : tableMetas) {
            TableId tableId = meta.m_oid;
            for (auto it : tables[tableId]->distTable->tmpMasterMap) {
                LOG(INFO) << "Tmp master table:" << tableId << " logical :" << it.first << " physical :" << it.second;
            }
        }
        LOG(INFO) << "Mapping  map:";
        for (TableSegMetaData meta : tableMetas) {
            TableId tableId = meta.m_oid;
            auto map = g_mappingTableManager->traverseTrieTreeAll(tableId);
            for (auto it : map) {
                LOG(INFO) << "Mapping table:" << tableId << " logical :" << it.first << " physical :" << it.second;
            }
        }
    }
};

}  // namespace NVMDB

#endif  // NVMDB_SCALE_MGR_H