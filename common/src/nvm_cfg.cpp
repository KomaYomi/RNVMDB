
#include <nlohmann/json.hpp>
#include <fstream>
#include "nvm_cfg.h"

namespace NVMDB {

std::string Cfg::m_cfgPath{};

/*
cfg example: example.json
{
    "node_id" : 1,
    "index_node_id" : 0,
    "cluster_info" : [
        {
            "node_id" : 0,
            "rdma": {
                "addr":"10.0.0.3",
                "port":12345
            },
            "scale": {
                "port":"12435"
            },
            "hash": {
                "is_add_hash":true,
                "virtual_num":10
            },
            "nvmdb": {
                "directory_path":"/mnt/pmem1/boqi/1;/mnt/pmem1/boqi/2;",
                "log_path":"/mnt/pmem0/boqi/log/node.log"
            }
        },
        {
            "node_id" : 1,
            "rdma": {
                "addr":"10.0.0.2",
                "port":12345
            },
            "scale": {
                "port":"12435"
            },
            "hash": {
                "is_add_hash":true,
                "virtual_num":10
            },
            "nvmdb": {
                "directory_path":"/mnt/pmem1/boqi/1;/mnt/pmem1/boqi/2;",
                "log_path":"/mnt/pmem0/boqi/log/node.log"
            }
        }
    ],
    "meta":{
        "meta_server":"10.0.0.9:18090"
    },
    "my_index":{
        "_comment":"only for tpcc test,if not,set is_index_scatter = 0",
        "is_index_scatter":1,
        "other_indexes":{
            "_comment":"item,config table's indexId",
            "node_id":0,
            "indexIds":[16387,16425]
        },
        "warehouses_alloc":{
            "_comment":"The warehouse Id of each node",
            "nodes":{
                "0": {
                    "ranges": [
                        {"start": 1, "end": 8}
                    ],
                    "individual": []
                },
                "1":{
                    "ranges": [
                        {"start": 9, "end": 16}
                    ],
                    "individual": []
                }
            }
        }
    }
}
*/

void Cfg::ParseCfgFile(const std::string &path)
{
    CHECK(!m_cfgPath.empty());
    nlohmann::json cfgJson;
    std::ifstream jsonfile(path);
    CHECK(jsonfile.is_open());
    jsonfile >> cfgJson;
    CHECK(!cfgJson.is_discarded());

    m_nodeCfg.m_nodeId = cfgJson.at("node_id");
    m_indexNode = cfgJson.at("index_node_id");
    if (m_nodeCfg.m_nodeId == m_indexNode) {
        m_hasIndex = true;
    }

    auto glogCfg = cfgJson.find("glog");
    if (glogCfg != cfgJson.end()) {
        m_glogCfg.m_glogPath = glogCfg->at("log_path");
        m_glogCfg.m_glogName = glogCfg->at("log_name");
        m_glogCfg.m_level = static_cast<GlogLevelType>(glogCfg->at("log_level"));
    }

    auto undoCfg = cfgJson.find("undo");
    if (undoCfg != cfgJson.end()) {
        m_undoCfg.m_undoRecyle = undoCfg->at("undo_recyle");
        m_undoCfg.m_minCsnCalcTimeOut = undoCfg->at("min_csn_calc_timeout");
    } else {
        m_undoCfg.m_undoRecyle = true;
        m_undoCfg.m_minCsnCalcTimeOut = NVMDB_UNDO_RECYLE_TIME_OUT;
    }

    auto clusterCfg = cfgJson.at("cluster_info");
    for (auto &nodeCfg : clusterCfg) {
        uint32_t nodeId = nodeCfg.at("node_id");
        auto rdmaCfg = nodeCfg.at("rdma");
        if (nodeId == m_nodeCfg.m_nodeId) {
            m_nodeCfg.m_rdmaCfg.m_rdmaIp = rdmaCfg.at("addr");
            m_nodeCfg.m_rdmaCfg.m_rdmaPort = rdmaCfg.at("port");
            m_nodeCfg.m_scaleCfg.m_scale_rdmaPort = nodeCfg.at("scale").at("port");
            m_nodeCfg.m_hashCfg.m_is_add_hash = nodeCfg.at("hash").at("is_add_hash");
            m_nodeCfg.m_hashCfg.m_virtual_num = nodeCfg.at("hash").at("virtual_num");
            m_directoryPath = nodeCfg.at("nvmdb").at("directory_path");
            m_nodeLogPath = nodeCfg.at("nvmdb").at("log_path");
        } else {
            m_clusterInfo.insert(
                std::make_pair(nodeId, NodeCfg{nodeId, rdmaCfg.at("addr"), rdmaCfg.at("port"), nodeCfg.at("scale").at("port"),
                                                nodeCfg.at("hash").at("is_add_hash"), nodeCfg.at("hash").at("virtual_num")}));
        }
    }

    auto metaCfg = cfgJson.at("meta");
    m_metaCfg.m_metaServer = metaCfg.at("meta_server");
    CHECK(!m_metaCfg.m_metaServer.empty());

    if (metaCfg.contains("use_server_hash")) {
        m_metaCfg.m_useServerHash = metaCfg.at("use_server_hash");
    } else {
        m_metaCfg.m_useServerHash = false;
    }

    // 临时的分节点索引
    auto indexCfg = cfgJson.at("my_index");
    if(indexCfg.at("is_index_scatter") == 1){
        m_is_index_scatter = true;
    }
    if(m_is_index_scatter){
        m_specialNodeId = indexCfg.at("other_indexes").at("node_id");
        for(const auto& indexId : indexCfg.at("other_indexes").at("indexIds").get<std::vector<int>>()){
            m_specialIndexes.emplace_back(indexId);
        }

        auto nodes = indexCfg.at("warehouses_alloc").at("nodes");
        for(const auto& [nodeId, warehouses] : nodes.items()){
            auto ranges = warehouses["ranges"];
            for (const auto& range : ranges) {
                int start = range["start"];
                int end = range["end"];
                for(int i = start; i <= end; i++){
                    if(m_indexNodeMap.find(i) != m_indexNodeMap.end())
                        throw std::runtime_error("error in warehouses_alloc");
                    m_indexNodeMap[i] = std::stoi(nodeId);
                }
            }
            auto individual = warehouses["individual"].get<std::vector<int>>();
            if(!individual.empty()){
                for(const auto& wId : individual){
                    if(m_indexNodeMap.find(wId) != m_indexNodeMap.end())
                        throw std::runtime_error("error in warehouses_alloc");
                    m_indexNodeMap[wId] = std::stoi(nodeId);
                }
            }
        }
    }
    
    return;
}

}  // namespace NVMDB