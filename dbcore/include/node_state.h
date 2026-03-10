#ifndef NVMDB_STATE_H
#define NVMDB_STATE_H
#include <mutex>

namespace NVMDB {

enum class NodeState {
    NORMAL,     // 正常运行状态
    RECOVERY,   // 恢复状态
    WAIT_START,  
    WAIT_END,
    INIT        // 初始化状态
};

class NodeStateManager {
public:
    static NodeStateManager& getInstance() {
        static NodeStateManager instance;
        return instance;
    }

    void setState(NodeState state) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_state = state;
    }

    NodeState getState() {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_state;
    }

    void setHasCrashed(bool hasCrashed) {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_hasCrashed = hasCrashed;
    }

    bool getHasCrashed() {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_hasCrashed;
    }

private:
    NodeStateManager() : m_state(NodeState::INIT) {}
    
    std::mutex m_mutex;
    NodeState m_state;
    bool m_hasCrashed;
};

} // namespace NVMDB

#endif  // NVMDB_STATE_H
