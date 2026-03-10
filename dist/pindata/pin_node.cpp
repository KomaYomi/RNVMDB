#include "pin_node.h"
#include <queue>

namespace NVMDB {

// 单例实例获取
PinNode& PinNode::getInstance() {
    static PinNode instance;
    return instance;
}

// 节点ID管理
void PinNode::setNodeId(int nodeId) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (nodeId_ != -1) {
        throw std::runtime_error("Node ID already set");
    }
    nodeId_ = nodeId;
}

int PinNode::getNodeId() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return nodeId_;
}

void PinNode::addRecord(const NodeKey& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& info = sortedData[key]; 
    info.access_frequency++;
}

// 获取排序后数据
NodeData PinNode::getSortedData() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return tempsortedData; 
}

void PinNode::sortData() {
    std::lock_guard<std::mutex> lock(mutex_);
    // 使用优先队列维护TopN
    using Item = std::pair<NodeKey, NodeInfo>;
    auto cmp = [](const Item& a, const Item& b) {
        return a.second.access_frequency > b.second.access_frequency;
    };
    
    std::priority_queue<Item, std::vector<Item>, decltype(cmp)> minHeap(cmp);

    for (const auto& entry : sortedData) {
        minHeap.push(entry);
        if (minHeap.size() > NODESENT_NUM) {
            minHeap.pop();
        }
    }

    NodeData sorted;
    while (!minHeap.empty()) {
        sorted.insert(minHeap.top());
        minHeap.pop();
    }
    sortedData.swap(sorted);
    tempsortedData = sortedData;
    sortedData.clear();
}

PinNode::PinNode() : nodeId_(-1) {}

} // namespace NVMDB

