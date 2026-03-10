#ifndef NVMDB_CFG_H
#define NVMDB_CFG_H

#include <string>
#include <glog/logging.h>
#include <unordered_map>
#include "nvm_utils.h"

namespace NVMDB {

//关闭落盘功能
// #define ENABLE_LRU
//设置LRU大小
#define LRU_SIZE 3
// 最多四路处理器
static constexpr int NVMDB_MAX_GROUP = 4;

// Always greater than the number of concurrent connections
static constexpr uint32_t NVMDB_MAX_THREAD_NUM = 120;

// for undo
static constexpr int NVMDB_UNDO_SEGMENT_NUM = 150;
static_assert(NVMDB_UNDO_SEGMENT_NUM >= NVMDB_MAX_THREAD_NUM, "");
static constexpr int NVMDB_UNDO_RECYLE_TIME_OUT = 100;

// for pactree oplog
static constexpr int NVMDB_NUM_LOGS_PER_THREAD = 512;
static constexpr int NVMDB_OPLOG_WORKER_THREAD_PER_GROUP = 1;
static constexpr int NVMDB_OPLOG_QUEUE_MAX_CAPACITY = 10000;
static constexpr int NVMDB_DIST_THREAD_POOL_NUM = 56;

// for dist lock
static constexpr int NVMDB_LOCK_SUPPORT_MAX_NODE = 10;

// Whether PACTree is in the node
// static constexpr bool PACTREE_IS_IN_NODE = true;
struct NvmdbCfg {
    std::string m_directoryPath;
};

struct RdmaCfg {
    std::string m_rdmaIp;
    uint16_t m_rdmaPort{0};
};

struct ScaleCfg {
    std::string m_scale_rdmaPort;
};

// 标志是否要加入哈希环，设定虚拟节点数量
struct HashCfg {
    bool m_is_add_hash;
    uint16_t m_virtual_num;
};

//same with glog level
enum class GlogLevelType : int {
    GLOG_LEVEL_INFO = 0,
    GLOG_LEVEL_WARNING = 1,
    GLOG_LEVEL_ERROR = 2,
    GLOG_LEVEL_FATAL = 3,
};

struct GlogCfg {
    std::string m_glogName;
    std::string m_glogPath;
    GlogLevelType m_level{GlogLevelType::GLOG_LEVEL_INFO};
};

struct UndoCfg {
    bool m_undoRecyle;
    uint32_t m_minCsnCalcTimeOut;
};

struct NodeCfg {
    uint32_t m_nodeId{0};
    RdmaCfg m_rdmaCfg;
    ScaleCfg m_scaleCfg;
    HashCfg m_hashCfg;
};

struct MetaCfg {
    std::string m_metaServer;
    bool m_useServerHash;
};

using ClusterCfg = std::unordered_map<uint32_t, NodeCfg>;

class Cfg : public Singleton<Cfg> {
    friend class Singleton<Cfg>;

public:
    // Need call CfgPath first
    static void CfgPath(const std::string &path)
    {
        DCHECK(m_cfgPath.empty() && !path.empty());
        m_cfgPath = path;
    }

    const std::string &DirectoryPath() const noexcept
    {
        return m_directoryPath;
    }

    const std::string &LockLogPath() const noexcept
    {
        return m_nodeLogPath;
    }

    const std::string &RdmaIp() const noexcept
    {
        return m_nodeCfg.m_rdmaCfg.m_rdmaIp;
    }

    uint16_t RdmaPort() const noexcept
    {
        return m_nodeCfg.m_rdmaCfg.m_rdmaPort;
    }

    uint32_t NodeId() const noexcept
    {
        return m_nodeCfg.m_nodeId;
    }

    uint32_t IndexNode() const noexcept
    {
        return m_indexNode;
    }

    bool HasIndex() const noexcept
    {
        return m_hasIndex;
    }

    const ClusterCfg &ClusterInfo() const
    {
        return m_clusterInfo;
    }

    const std::string &MetaServer() const noexcept
    {
        return m_metaCfg.m_metaServer;
    }

    bool UseServerHash() const noexcept
    {
        return m_metaCfg.m_useServerHash;
    }

    const std::string &ScalePort() const noexcept
    {
        return m_nodeCfg.m_scaleCfg.m_scale_rdmaPort;
    }

    bool AddHash() const noexcept
    {
        return m_nodeCfg.m_hashCfg.m_is_add_hash;
    }

    uint16_t VirtualNum() const noexcept
    {
        return m_nodeCfg.m_hashCfg.m_virtual_num;
    }

    const std::string &GlogPath() const noexcept
    {
        return m_glogCfg.m_glogPath;
    }

    const std::string &GlogName() const noexcept
    {
        return m_glogCfg.m_glogName;
    }

    int GlogLevel() const noexcept
    {
        return static_cast<int>(m_glogCfg.m_level);
    }

    bool DisableMapUndo() const noexcept
    {
        return m_disableMapUndo;
    }

    bool isIndexScatter(){
        return m_is_index_scatter;
    }

    bool isSpecialIndexId(uint32_t indexId){
        bool isFound = false;
        for(const auto& id : m_specialIndexes){
            if(id == indexId){
                isFound = true;
                break;
            }
        }
        return isFound;
    }

    uint32_t getSpecialNodeId(){
        return m_specialNodeId;
    }

    uint32_t wIdWhichNode(int wId){
        auto it = m_indexNodeMap.find(wId);
        return it->second;
    }

    bool NeedUndoRecyle() const {
        return m_undoCfg.m_undoRecyle;
    }

    uint32_t MinCsnCalcTimeOut() const {
        return m_undoCfg.m_minCsnCalcTimeOut;
    }

private:
    Cfg()
    {
        ParseCfgFile(m_cfgPath);
    }

    void ParseCfgFile(const std::string &path);

    NodeCfg m_nodeCfg;
    bool m_hasIndex{false};
    uint32_t m_indexNode;
    std::string m_directoryPath;
    std::string m_nodeLogPath;
    ClusterCfg m_clusterInfo;
    MetaCfg m_metaCfg;
    GlogCfg m_glogCfg;
    UndoCfg m_undoCfg;
    bool m_disableMapUndo{true};

    // 临时的分节点索引 warehouseId + node_id
    std::unordered_map<int, uint32_t> m_indexNodeMap;
    std::vector<uint32_t> m_specialIndexes;
    uint32_t m_specialNodeId;
    bool m_is_index_scatter{false};

    static std::string m_cfgPath;
};

}  // namespace NVMDB

#endif
