#include "nvm_init.h"
#include "heap/nvm_rowid_mgr.h"
#include "undo/nvm_undo.h"
#include "heap/nvm_heap.h"
#include "index/nvm_index.h"
#include "nvmdb_thread.h"
#include "heap/nvm_vecstore.h"
#include "hash_client.h"
#include "lock/Node.h"
#include "index/thread_pool.h"
#include "nvm_cfg.h"
#include "node_state.h"
#include "storage/nvmdb/nvm_fdw.h"

namespace NVMDB {

// enum class NODE_STATE : uint8_t {
//     INIT = 0,
//     STARTUP,
//     RECOVERY,
//     RUN,
//     DIE,
// };

void InitDB(const std::string& dir) {//默认是关的开关，用于在插入数据时是否要使用一致性哈希，如果关就跑原来的代码没改动，打开才是使用了接口AcquireNextExtent的代码
    //g_dir_config = std::make_shared<DirectoryConfig>(dir, true);
    // InitGlobalVariables();
    UndoCreate();
    HeapCreate(g_dir_config);    // heap is one table space
    // if(NVMDB::Cfg::Instance().isIndexScatter() || NVMDB::Cfg::Instance().HasIndex()){
    //     IndexBootstrap();
    // }
    //g_threadPool = std::make_shared<ThreadPool>(56, g_dir_config->size());
    // 初始化时创建空的锁表
    // 分布式锁
    // 初始化 logicRowId -> physicalRowId 的映射表
    g_mappingTableManager = std::make_shared<MappingTableManager>(true, dir);
    //g_threadPool = std::make_shared<ThreadPool>(56, g_dir_config->size());
    // InitMappingTableManager(dir);
}

void BootStrap(const std::string& dir) {
    // NodeStateManager::getInstance().setState(NodeState::RECOVERY);
    // g_dir_config = std::make_shared<DirectoryConfig>(dir, false);
    // InitGlobalVariables();
    HeapBootStrap(g_dir_config);
    // if(NVMDB::Cfg::Instance().isIndexScatter() || NVMDB::Cfg::Instance().HasIndex()){
    //     IndexBootstrap();
    // }
    // 重启 logicRowId -> physicalRowId 的映射表管理器
    g_mappingTableManager = std::make_shared<MappingTableManager>(false, dir, g_heapSpace);
    // g_threadPool = std::make_shared<ThreadPool>(56, g_dir_config->size());
#ifdef GAUSSDB_CORE
//使用该编译宏包围，保证在itest utest中不会编译与内核相关的代码
    NVMDB_FDW::InitTables();
#endif
    auto nodeId = Cfg::Instance().NodeId();
    auto node = Lock::Node::getInstance();
    bool success = true;
    
    // 使用 g_heapSpace 获取所有表的元数据
    std::vector<TableSegMetaData> tableMetas = g_heapSpace->getTableSegMetaDatas();
    for (const TableSegMetaData& meta : tableMetas) {
        uint32_t tableId = meta.m_oid;
        if (!node->recoverLockTableFromOtherNodes(tableId)) {
            LOG(ERROR) << "节点" << nodeId << "恢复表" << tableId << "的锁表失败";
            success = false;
        }
    }
    
    if (!success) {
        LOG(ERROR) << "节点" << nodeId << "锁表恢复失败";
    }
    NodeStateManager::getInstance().setState(NodeState::WAIT_START);
    UndoBootStrap(); // mount the heap so we can undo the logs
    #ifdef ENABLE_LRU
    BootStrapLruCache(g_heapSpace);
    #endif
    // NodeStateManasger::getInstance().setState(NodeState::NORMAL);
}

void ExitDBProcess() {
    IndexExitProcess();
    HeapExitProcess();
    UndoExitProcess();
    DestroyGlobalVariables();
}


}  // namespace NVMDB