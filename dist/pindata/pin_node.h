#ifndef PINNODE_H
#define PINNODE_H

#include "common/nvm_types.h"
#include <mutex>
#include <vector>
#include <string>
#include <map>
using NodeKey = std::pair<NVMDB::TableId, NVMDB::RowId>;
struct NodeInfo {
    int access_frequency = 0;
};
using NodeData = std::map<NodeKey, NodeInfo>;
// 周期内节点发送数据的数量
static uint32_t NODESENT_NUM = 10000;
namespace NVMDB {

class PinNode {

public:
    static PinNode &getInstance();
    // 设置节点 ID，只允许设置一次
    void setNodeId(int nodeId);
    int getNodeId() const;
    void addRecord(const NodeKey &key);
    NodeData getSortedData() const;
    void sortData();

private:
    PinNode();
    // 禁止拷贝和赋值
    PinNode(const PinNode &) = delete;
    PinNode &operator=(const PinNode &) = delete;
    mutable std::mutex mutex_;
    NodeData sortedData;
    NodeData tempsortedData;
    std::vector<std::string> responsedata;
    int nodeId_;
};
}  // namespace NVMDB
#endif  // Node_H