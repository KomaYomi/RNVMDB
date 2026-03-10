//
// Created by cosikng on 2024/7/23.
//
#include "lock_Agent.h"
#include "InterfaceClasses.h"
#include <cstddef>
#include <cstring>
#include <utility>
#include "Thread.h"
#include "common.h"
#include "Node.h"
#include "glog/logging.h"
#include "lock/Metas.h"
#include "nvm_table.h"
#include "heap/nvm_map_undo.h"
#include "meta_client.h"
//#include "entry_logger.hpp"

std::mutex coutMutex;
std::chrono::time_point<std::chrono::system_clock> globalStartTime;

namespace NVMDB{
    extern thread_local bool isFromRemote;
}

namespace Lock {

class HashCircleStatus : public ScaleStatus {
    static HashCircleStatus *instance;
    MetaClient client;
    HashCircleStatus() :client(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp()){
    }
public:
    static HashCircleStatus *getInstance() {
        if (instance == nullptr) {
            instance = new HashCircleStatus();
        }
        return instance;
    }

    bool isDone() override {
        return client.IsFullScaleFinished(HashClient::instance().get_version());
    }
};
HashCircleStatus *HashCircleStatus::instance = nullptr;
thread_local LockInfo* Agent::agentLockRow = nullptr;
thread_local LockRow* Agent::lockRow = nullptr;
Agent::Agent(Node *n, Table *t) : node(n), table(std::move(t))
{
    // startReceiverThread();
}

/* int Agent::checkRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock, std::shared_ptr<LockInfo> &lockRow)
{ 
    // 确保调用时未获得表行的锁
RESTART:
    DCHECK(!lock);
    std::unique_lock<std::mutex> tableGuard(tableMutex);
    auto res = agentLockTable.find(rowID);
    // 表中没有对应的项，直接返回-1
    if (res == agentLockTable.end()) {
        return -1;
    } else {
        lockRow = res->second;
        auto rowLock = std::make_unique<std::unique_lock<std::mutex> >(res->second->mutex, std::try_to_lock);
        if (rowLock->owns_lock()) {
            lock = std::move(rowLock);
        } else {
            goto RESTART;
        }
        return 0;
    }
}

int Agent::checkAndInsertRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock, Lock_State lockStat,
                             std::shared_ptr<LockInfo> &lockRow)
{
    // 确保调用时未获得表行的锁
RESTART:
    //    DCHECK(!lock);
    if (lock) {
        throw std::logic_error("Lock should be null at this point");
    }
    std::unique_lock<std::mutex> tableGuard(tableMutex);
    auto res = agentLockTable.find(rowID);
    // 表中没有对应的项，插入新的表项
    if (res == agentLockTable.end()) {
        auto tmpPtr = std::make_shared<LockInfo>();
        agentLockTable.emplace(rowID, tmpPtr);
        lock = std::make_unique<std::unique_lock<std::mutex> >(tmpPtr->mutex);
        tmpPtr->state = lockStat;
        //TODO:Master信息
        lockRow = tmpPtr;
        return 1;
    } else {
        lockRow = res->second;
        auto rowLock = std::make_unique<std::unique_lock<std::mutex> >(res->second->mutex, std::try_to_lock);
        if (rowLock->owns_lock()) {
            lock = std::move(rowLock);
        } else {
            goto RESTART;
        }
        return 0;
    }
}

int Agent::deleteRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > rowLock)
{
    // 在不持有锁的情况下不能删除行
    DCHECK(rowLock);
    std::unique_lock<std::mutex> tableGuard(tableMutex);  // 加锁保护表结构
    auto it = agentLockTable.find(rowID);

    if (it != agentLockTable.end()) {
        // 临时持有共享指针，避免erase之后锁行数据直接被销毁导致lock放锁错误
        auto tmp = it->second;
        it->second->t_state = del;

        // 唤醒等待锁表删除的线程
        it->second->cond_var.notify_all();

        agentLockTable.erase(it);
        rowLock->unlock();
        //            tableGuard.unlock(); // 函数结束自动放锁
    } else {
        throw std::runtime_error("找不到该RowID的锁");
    }
    return 0;
} */

// 修改锁 可能升级锁的时候才会用？？？
/* void Agent::updateAgentLock(NVMDB::RowId rowID, Lock_State newLockState, Local_State newTState)
{
    // 共享锁保护表结构
    std::unique_lock<std::mutex> tableGuard(tableMutex);
    auto it = agentLockTable.find(rowID);
    if (it != agentLockTable.end()) {
        auto &lockInfo = it->second;
        // 加锁保护行
        std::unique_lock<std::mutex> rowGuard(lockInfo->mutex);
        lockInfo->state = newLockState;
        lockInfo->t_state = newTState;
    } else {
        std::cout << "No lock found for rowID = " << rowID << std::endl;
    }
} */

// 本地事务加锁

bool Agent::Lock(NVMDB::RowId RowID, Lock_State state, uint8_t* &data, uint64_t &dataSize, NVMDB::Transaction *tx, NodeLockReq *ReqDataptr)
{
    bool tmp = false;
    return Lock(RowID, state, data, dataSize, tmp, tx);
}

// bool Agent::Lock(NVMDB::RowId RowID, Lock_State state, uint8_t* &data, uint64_t &dataSize, bool& isFirstTime, NVMDB::Transaction *tx, NodeLockReq *ReqDataptr)
// {
//     isFirstTime = false;
//     // std::unique_ptr<LightLock> rowLock;
//     auto lockRow = Agent::agentLockRow;

//     // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
//     LightLock rowLock(lockRow->mtx);

//     // 判断本地是否有该RowID的节点锁（如果有一定有最新数据）
//     // 通过查找agentLockTable判断？？？
//     // DEBUG_PRINT("节点%d尝试拿逻辑%d的Agent锁表\n", node->getNodeID(), RowID);
//     // auto it = checkAndInsertRow(RowID, rowLock, state, lockRow);
//     // DEBUG_PRINT("节点%d拿到了逻辑%d的Agent锁表\n", node->getNodeID(), RowID);
//     // 本地有节点锁，且可以给本地事务加锁
//     /*
//      * S —— S/X;
//      * X —— X;
//      * */
//     // if (it == 0) {
//     // 之前用是否新插入锁表来判断是否有节点锁，修改后Agent锁表项一直存在，用其中记录的节点锁状态来判断
//     if (lockRow->getState() != Lock_State::Node_NO) {
//         // 判断当前节点锁状态，wait表示收到了S/X或X/X冲突，锁已不再可用，或者RX锁（前置线程正在执行）
//         if (lockRow->getTState() == wait) {
//             // 等待锁表删除
//             DLOG(INFO) << "节点" << node->getNodeID() << "等待逻辑" << RowID << "的Agent锁表就绪或删除\n";
//             while (true) {
//                 // 锁表被置为wait可能是即将被删除或升级成X
//                 // 换掉条件变量，手动检查锁表状态
//                 while((!(lockRow->getTState() == del || lockRow->getTState() == useable))){
//                     rowLock.unlock();
//                     for(int i=0;i<100;++i){
//                         _mm_pause();
//                     }
//                     rowLock.lock();
//                 }
//                 if (lockRow->getState() == Lock_State::Node_NO) {
//                     // 节点锁因为其他原因被删除了，重新获取节点锁
//                     DCHECK(lockRow->getTState()==Local_State::del);
//                     LockRequest request{RowID, state, tx};
//                     NodeLockResult res;
//                     res = Node_Lock(request.RowID, request.state, tx);
//                     if (!res.success) {
//                         // 没有拿到节点锁，返回上锁失败
//                         lockRow->setTState(del);
//                         lockRow->setState(Node_NO);
//                         lockRow->data = nullptr;
//                         lockRow->dataSize = 0;
//                         // 返回后自动解锁
//                         return false;
//                     }
//                     // 到这里能确保拿了正确的节点锁且锁表行的锁由自己持有
//                     lockRow->setMasterNodeID(res.MasterNodeID);
//                     // 记录加锁状态
//                     lockRow->setTState(useable);
//                     lockRow->setState(state);
//                     // 返回申请节点锁获得结果
//                     data = res.data;
//                     dataSize = res.dataSize;
//                     lockRow->dataSize = res.dataSize;
//                     // 记录本地数据的位置可能是缓存可能是在NVM中
//                     lockRow->data = res.data;
//                     isFirstTime = true;
//                     break;
//                 } else {
//                     // 等待锁重新变成可用状态
//                     if (lockRow->getTState() == useable)
//                         break;
//                     else
//                         continue;
//                 }
//             }
//         }

//         // 到这里说明节点锁是可用状态，{Node_X,Node_RX（间接态）
//         // 全部靠线程数保证,Node_S,node_S2X}常态//因为有锁所以数据在缓存中。
//         DCHECK(lockRow->getTState()==Local_State::useable);
//         // 本地有锁， 标志为阻止其他线程申请释放掉X锁需要当前线程处理完成
//         lockRow->plusWaitForLock();
//         if (state == Lock_State::Node_S) {
//             // 加S锁，无论节点锁是什么状态都可以操作，但要确保此时没有本地事务X锁，以及RX锁
//             if (lockRow->count == -1) {
//                 // 等待事务放X锁，以及等待RX线程自动放锁
//                 // 取消条件变量，手动检查
//                 while(lockRow->count < 0){
//                     rowLock.unlock();
//                     for(int i=0;i<100;++i){
//                         _mm_pause();
//                     }
//                     rowLock.lock();
//                 }
//                 lockRow->minusWaitForLock();
//                 ++lockRow->count;
//             } else {
//                 ++lockRow->count;
//             }
//             // 不是第一次，已经获取过
//             if(isFirstTime != true){
//                 data = nullptr;
//                 dataSize = lockRow->dataSize;
//             }
//         } else if(state == Node_RX){
//             // 告知后续的线程，等待我处理完成
//             lockRow->setTState(wait);
//             // 再放掉本地锁之前我已经到来了
//             // 告知释放锁的人
//             // 等待前序线程完成本地线程全部完成
//             while(lockRow->count != 0){
//                 rowLock.unlock();
//                 for(int i=0;i<100;++i){
//                     _mm_pause();
//                 }
//                 rowLock.lock();
//             }
//             // {Node_NO,Node_X,Node_S}
//             // 对于本地来讲只有S锁会有影响所以需要释放掉S锁，以及本地是X锁的话
//             // auto res = Node_Lock(RowID, state, tx, ReqDataptr);
//             // 锁保留无需申请 如果是RX无需申请，X锁无需申请，S需要重新申请{本地以及远端}
//             if(lockRow->getState() == Node_S){
//                 // S锁转为RX锁 ,本地释放S锁
//                 auto res = Node_Lock(RowID, state, tx);
//                 if (res.success) {
//                     DCHECK(lockRow->getState() == Node_S);
//                     // 目前还是持有RX状态
//                     lockRow->setTState(useable);
//                     // 设置成RX锁保证后续的线程需要等待该线程事务做完才能真正的执行
//                     lockRow->setState(Node_RX);
//                     // 锁升级（加RX锁）成功，需要返回接受返回值，放到m_chache中
//                     lockRow->data = res.data;
//                     lockRow->dataSize = res.dataSize;
//                     isFirstTime = true;
//                     DLOG(INFO) << "锁代理加RX成功，数据地址：" << std::showbase << std::hex << (uint64_t)res.data << std::endl;
//                 } else {
//                     lockRow->setState(Node_NO);
//                     lockRow->setTState(del);
//                     DLOG(INFO) << "节点" << node->getNodeID() << "对RowID " << RowID << "升级锁失败\n";
//                     lockRow->minusWaitForLock();
//                     return false;
//                 }
//             }
//             // 目前本地持有NodeRX或者X锁并且本地没有其他线程 无需申请锁在本地缓存中直接读取也得分数据在本地还是远端
//             DCHECK((lockRow->getState() == Node_X) || (lockRow->getState() == Node_RX));
//             lockRow->setTState(useable);
//             lockRow->minusWaitForLock();
//             data = lockRow->data;
//             dataSize = lockRow->dataSize;
//             --lockRow->count;
//         }else if(state == Lock_State::Node_X){
//             // 阻塞本地线程
//             lockRow->setTState(wait);
//             // 等待前置线程处理完成
//             while(lockRow->count != 0){
//                 rowLock.unlock();
//                 for(int i=0;i<100;++i){
//                     _mm_pause();
//                 }
//                 rowLock.lock();
//             }
//             //
//             if(lockRow->getState() == Node_RX || lockRow->getState() == Node_S){
//                 // 再次重新申请锁 RX-X锁告知Home节点Master节点更换，以及告知Master节点处理后续事宜
//                 auto res = Node_Lock(RowID, state, tx);
//                 if (res.success) {
//                     lockRow->setState(Node_X);
//                     DCHECK(res.dataPos == DATA_POS::LOCAL);
//                     // 锁升级（加X锁）成功，需要返回NVM地址
//                     lockRow->data = res.data;
//                     lockRow->dataSize = res.dataSize;
//                     isFirstTime = true;
//                     DLOG(INFO) << "锁代理X成功，数据地址：" << std::showbase << std::hex << (uint64_t)res.data << std::endl;
//                 } else {
//                     lockRow->setState(Node_NO);
//                     lockRow->setTState(del);
//                     DLOG(INFO) << "节点" << node->getNodeID() << "对RowID " << RowID << "升级锁失败\n";
//                     lockRow->minusWaitForLock();
//                     return false;
//                 }
//             }
//             DCHECK(lockRow->getState() == Node_X);
//             --lockRow->count;
//             lockRow->setTState(useable);
//             lockRow->minusWaitForLock();
//             data = lockRow->data;
//             dataSize = lockRow->dataSize;
//         }
//     }
//     // 锁状态是NO，表明当前没有节点锁
//     else {
//         // 该节点没有节点锁
//         LockRequest request{RowID, state, tx};
//         NodeLockResult res;
//         res = Node_Lock(request.RowID, request.state, tx);
//         if (!res.success) {
//             // 没有拿到节点锁，返回上锁失败
//             lockRow->setState(Node_NO);
//             lockRow->setTState(del);
//             return false;
//         }
//         // 记录加锁状态 RX也保存一下状态
//         lockRow->setState(state);
//         lockRow->setTState(useable);
//         lockRow->setMasterNodeID(res.MasterNodeID);
//         data = lockRow->data = res.data;
//         dataSize = lockRow->dataSize = res.dataSize;
//         isFirstTime = true;
//         if (state == Lock_State::Node_S) {
//             lockRow->count++;
//         } else {
//             lockRow->count--;
//         }
//     }

//     return true;
// }


void spinWait(int pauseCount = 50) {
    for (int i = 0; i < pauseCount; ++i) {
        _mm_pause();
    }
}

bool Agent::prepareSAcquire(Lock_State state, LockInfo* lockRow, bool& needUpgrade) {
    bool condLocal;
    while (true) {
        {
            LightLock rowLock(lockRow->mtx);
            DCHECK(state == Lock_State::Node_S);
            condLocal = (lockRow->getTState() != Local_State::wait);
            // 等待到前置条件
            if (condLocal && !lockRow->getRemoteTState()) {
                // 本地和远端线程并没有线程在修改状态
                Lock_State ls = lockRow->getState();
                Local_State ts = lockRow->getTState();
                DCHECK(lockRow->mtx.flag.load(std::memory_order_relaxed));
                DCHECK(ts == Local_State::useable || ts == Local_State::del);
                if (state == Lock_State::Node_S && ls == Lock_State::Node_NO) {
                    // 告知所有线程本线程需要转换状态
                    lockRow->setTState(Local_State::wait);
                    // 等待本地没有线程持有锁
                    while(lockRow->count < 0){
                        rowLock.unlock();
                        for(int i=0;i<50;++i){
                            _mm_pause();
                        }
                        rowLock.lock();
                    }
                    DCHECK(lockRow->getTState() == Local_State::wait);
                    DCHECK(!(lockRow->getState() == Lock_State::Node_S || lockRow->getState() == Lock_State::Node_RX));
                    // 还不能立马设置为持有，要不然阻塞了远端释放线程
                    // ++lockRow->count;
                    needUpgrade = true;
                } else {
                    lockRow->plusWaitForLock();
                    while(lockRow->count < 0){
                        rowLock.unlock();
                        for(int i=0;i<50;++i){
                            _mm_pause();
                        }
                        // 可能被外部线程处理
                        rowLock.lock();
                    }
                    ++lockRow->count;
                    needUpgrade = false;
                    DCHECK(lockRow->dataSize != 0);
                }
                DCHECK(lockRow->mtx.flag.load(std::memory_order_relaxed));
                return true;
            }
        }
        // DCHECK(!lockRow->mtx.flag.load(std::memory_order_relaxed));
        spinWait();
    }
}

bool Agent::prepareExclusiveAcquire(Lock_State state, LockInfo* lockRow, bool& needUpgrade) {
    DCHECK(state != Lock_State::Node_X);
    while (true) {
        {
            LightLock rowLock(lockRow->mtx);
            bool condLocal;
            DCHECK(state == Lock_State::Node_RX || state == Lock_State::Node_X);
            condLocal = (lockRow->getTState() != Local_State::wait);
            // 等待到前置条件
            if (condLocal && !lockRow->getRemoteTState()) {
                // 本地和远端线程并没有线程在修改状态
                Lock_State ls = lockRow->getState();
                if ((state == Lock_State::Node_RX && (ls == Lock_State::Node_NO || ls == Lock_State::Node_S)) ||
                (state == Lock_State::Node_X && (ls == Lock_State::Node_NO || ls == Lock_State::Node_S || ls == Lock_State::Node_RX))) {
                    // 本地需要修改节点锁状态
                    // 先阻塞后续本地线程
                    lockRow->setTState(Local_State::wait);
                    // 等待前置线程都已使用完
                    while(lockRow->count != 0){
                        rowLock.unlock();
                        for(int i=0;i<50;++i){
                            _mm_pause();
                        }
                        rowLock.lock();
                    }
                    DCHECK(lockRow->getTState() == Local_State::wait);
                    DCHECK(!(lockRow->getState() == Lock_State::Node_RX));
                    // lockRow->count--;
                    needUpgrade = true;
                } else if ((state == Lock_State::Node_RX && (ls == Lock_State::Node_RX || ls == Lock_State::Node_X)) ||
                        (state == Lock_State::Node_X && ls == Lock_State::Node_X)) {
                    lockRow->plusWaitForLock();
                    while(lockRow->count != 0){
                        rowLock.unlock();
                        for(int i=0;i<50;++i){
                            _mm_pause();
                        }
                        rowLock.lock();
                    }
                    lockRow->count--;
                    needUpgrade = false;
                }
                return true;
            }
        }
        spinWait();
    }
}

void Agent::updateAfterSuccess(Lock_State state, LockInfo* lockRow, const NodeLockResult& res) {
    LightLock rowLock(lockRow->mtx);
    lockRow->setState(state);
    if(res.dataPos == DATA_POS::LOCAL){
        lockRow->data = res.data; //NVM地址
    }else{lockRow->data = nullptr;}
    lockRow->dataSize = res.dataSize;
    lockRow->setMasterNodeID(res.MasterNodeID);
    // wait生命周期结束前续上线程使用权
    if (state == Lock_State::Node_S) {
        ++lockRow->count;
        DCHECK(lockRow->dataSize != 0);
        DCHECK(lockRow->count > 0);
    } else {
        DCHECK(lockRow->count == 0);
        --lockRow->count;
    }
    // wait 的时候开始 Node_Lock 生命周期结束
    lockRow->setTState(Local_State::useable);
}

// 本地线程申请失败恢复元数据
void Agent::revertAcquire(Lock_State state, LockInfo* lockRow) {
    LightLock rowLock(lockRow->mtx);
    // 只修改状态不修改本地拥有锁的状态。
    lockRow->setTState(Local_State::useable);
}

// 本地线程释放拥有权时
void Agent::deleteAcquire(Lock_State state, LockInfo* lockRow) {
    LightLock rowLock(lockRow->mtx);
    if (state == Lock_State::Node_S) {
        lockRow->count--;
    } else {
        lockRow->count++;
    }
    if (lockRow->count == 0) {
        lockRow->setState(Lock_State::Node_NO);
        DCHECK(lockRow->getTState() == Local_State::useable);
        lockRow->setTState(Local_State::del);
    }
}

bool Agent::Lock(NVMDB::RowId RowID, Lock_State state, uint8_t* &data, uint64_t &dataSize, bool& isFirstTime, NVMDB::Transaction *tx, NodeLockReq *ReqDataptr) {
    isFirstTime = false;
    auto lockRow = Agent::agentLockRow; 

    bool needNodeLock = false;
    if (state == Lock_State::Node_S) {
        // 设置共享的前置条件
        prepareSAcquire(state, lockRow, needNodeLock);
        if (!needNodeLock) {
            {
                LightLock rowLock(lockRow->mtx);
                // 无需修改元数据因为元数据等级高于或等于本次属性
                // 本地缓存有数据
                //++lockRow->count;
                DCHECK(lockRow->count > 0);
                data = nullptr;
                dataSize = lockRow->dataSize;
                lockRow->minusWaitForLock();
                DCHECK(lockRow->dataSize != 0);
                //DCHECK(lockRow->count <= 2);
            }
        }
    } else {
        // 设置独占的前置条件
        prepareExclusiveAcquire(state, lockRow, needNodeLock);
        if (!needNodeLock) {
            {
                LightLock rowLock(lockRow->mtx);
                // 从本地或者缓存中获取（RX记得修改本地缓存中数据）
                //--lockRow->count;
                DCHECK(lockRow->count == -1);
                data = lockRow->data; // 本地拥有X/RX，直接地址
                if(!lockRow->data){NVMDB::isFromRemote = true;}else {NVMDB::isFromRemote = false;}
                dataSize = lockRow->dataSize;
                lockRow->minusWaitForLock();
            }
        }
    }

    if (needNodeLock) {
        // 由于现在数据不立即更新远端所以ReqDataptr暂时不用
        DCHECK((state == Node_S && (lockRow->getState() == Lock_State::Node_NO)) 
        || (state == Node_RX && ! (lockRow->getState() == Lock_State::Node_RX ||lockRow->getState() == Lock_State::Node_X))
        || (state == Node_X && ! (lockRow->getState() == Lock_State::Node_X)));
        NodeLockResult res = Node_Lock(RowID, state, tx);
        // LightLock rowLock(lockRow->mtx); 统一的生命周期
        if (!res.success) {
            return false;
        }
        // 申请节点锁，数据在Dram中或者NVM中
        isFirstTime = true;
        data = res.data;
        dataSize = res.dataSize;
    }
    return true;
}

bool Agent::Lock(NVMDB::RowId RowID, Lock_State state)
{
    uint8_t* data = nullptr;
    uint64_t dataSize = 0;
    return Lock(RowID, state, data, dataSize);
}

bool Agent::unLock(NVMDB::RowId RowID, Lock_State state)
{
    // std::unique_ptr<LightLock> rowLock;
    // 加锁和解锁是同一个线程，可以直接读取加锁时设置的线程局部变量
    // 后续在这加上释放掉ExtentS锁
    auto lockRow = Agent::agentLockRow;

    // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
    LightLock rowLock(lockRow->mtx);
    if (state == Lock_State::Node_S) {
        // auto it = checkRow(RowID, rowLock, lockRow);
        DCHECK(lockRow->getState() != Node_NO);
        DCHECK(lockRow->count > 0);
        --lockRow->count;
        return true;
    } else if (state == Lock_State::Node_RX) {
        // DCHECK(lockRow->getState() == Node_RX);
        DCHECK(lockRow->count == -1);
        // 本地锁代理为No 持有NodeX
        // lockRow->setState(Node_NO);
        ++lockRow->count;
        return true;
    }else if(state == Lock_State::Node_X){
        //DCHECK(lockRow->getState() != Node_NO);
        DCHECK(lockRow->count == -1);
        ++lockRow->count;
        return true;
    }
    return false;
}

/**
 * 尝试对该Extent中Logic释放掉S锁
 * LogicID{1. 1.本地Home（Master）（本Extent） 2. 迁移过来的数据（L-P（P是本Extent））}
 * @param RowID LogicID
 * @return 
 */
bool Agent::tryUnLock(NVMDB::RowId RowID){

    auto lockRow = Agent::agentLockRow;
    auto row = Agent::lockRow;
    if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) { 
        auto ret = table->checkTmpMasterMap(RowID);
        if (ret != -1)
        {
            if (node->extentWhichNode(table->getTableID(), table->whichExtent(ret)) != node->getNodeID()) {
                // 该节点对于row是Home不是Master
                if(ReleaseLocalLockRow(RowID, ret)){
                    return true;
                }else{
                    // 代表本地没有副本
                    return false;
                }
            }
            else {
                // 该节点属于该Logic的Master，迁会的状态
                releaseLockRow(RowID, ret);
                return true;
            }
        }
        else {
            // 没有搬迁动作，所以属于Home也是Master
            releaseLockRow(RowID, ret);
            // lockRow->data = nullptr;
            // lockRow->dataSize = 0;
            return true;
        }
    } else {
        auto ret = table->checkTmpMasterMap(RowID);
        // 这里不存在非Master非Home项Extent迁到Home节点或者Master节点，这是不存在，搬迁的错误
        //DCHECK(ret != -1);
        if (ret != -1){
            // 本地节点是Master，即迁入的
            releaseLockRow(RowID, ret);
            // lockRow->data = nullptr;
            // lockRow->dataSize = 0;
            return true;
        }
        else {
            ReleaseLocalLockRow(RowID, ret);
            return false;
        }
    }
}

/**
 * 作为Owner可能拥有S或者RX （目前不通知Master/后期看是否通知Master更快）
 * RowID : LrowID
 * @return 
 */
bool Agent::ReleaseLocalLockRow(NVMDB::RowId RowID,NVMDB::RowId ProwID){
    // 锁代理信息
    auto lockRow = Agent::agentLockRow;
    // 锁表信息
    auto Row  = Agent::lockRow;
    // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
    LightLock rowLock(Row->mtx,true); // 阻塞申请
    
    LightLock lockRowLock(lockRow->mtx,true);
    // 为了更宽泛的接口，可能是空的entry
    if(lockRow->getState() == Lock::Lock_State::Node_NO)
        return true;
    // 本地有锁 阻塞本地线程申请锁的线程，告知正在释放
    lockRow->setRemoteTState(Remote_State::REMOTE_OCCUPIED);
    // 1. 首先判断节点锁状态
    // 2. 释放该锁项不可能存在事务存在该锁
    while (lockRow->count != 0) {
        lockRowLock.unlock();
        for(int i = 0; i<50; i++){
            _mm_pause();
        }
        lockRowLock.lock();
    }
    //Logger::instance().log("本地释放S锁 RowID:",RowID," table:",table->getTableID(),"--ReleaseLocalLockRow--");
    DCHECK(lockRow->count == 0);
    // 4. 修改本地锁表
    Row->isX = false;
    // 5. 修改掉事务锁
    lockRow->setState(Node_NO);
    DCHECK(lockRow->getTState() == Local_State::useable);
    lockRow->setTState(del);
    lockRow->setRemoteTState(Remote_State::REMOTE_NONE);
    // 6.这里是否需要告知Master节点释放
    // Row->lockItems.reset(node->getNodeID());
    return true;
}

/**
 * 作为Master释放全局节点锁
 * 
 * @return 
 */
bool Agent::releaseLockRow(NVMDB::RowId RowID, NVMDB::RowId ProwID)
{
    // 锁表信息
    auto row  = Agent::lockRow;
    LightLock(row->mtx);
    // 作为Master节点/存在本地锁状态
    if (checkConflictForS(row)) {
        // 能进到这里说明是Master持有X锁,或者RX
        DCHECK(row->lockItems.count() == 1);
        // 等待Master节点本地线程使用完持有X锁,或者RX/ 前提是本地
        if (table->getAgent()->releaseExclusiveLock(row)) {
            // Master需要删除锁表项
            row->lockItems.reset(node->getNodeID());
        }
    }

    // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
    
    // 作为Master 其他节点拥有{S} /远端RX在上面处理完也能到这里
    if(checkConflictForX(row)){
        // 1.封装TIR消息
        Message msg;
        msg.type = MESSAGE_TYPE::TIR;
        msg.msg.TIR.LRowID = RowID;
        msg.msg.TIR.tableID = table->getTableID();
        // 无法分辨是否是RX/S
        // 2.记录正在等待SOwner回复的数量
        int remainedSOwner = 0;
        std::vector<MailToken> tokens;
        for (int i = 0; i < MAX_NODES; ++i) {
            if (row->lockItems.test(i)) {
                // 3. 释放本地锁S
                if (i == node->getNodeID()) {
                    auto ret = table->getAgent()->handleTIR(RowID,ProwID);
                    row->lockItems.reset(i);
                } else {
                    // 4.释放远端锁
                    tokens.push_back(node->sendMessage(i, msg));
                    row->lockItems.reset(i);
                    row->locksWaitForRelease.set(i);
                    ++remainedSOwner;
                }
            }
        }
        // 5.等待回复
        while (remainedSOwner > 0) {
            auto token = tokens.begin();
            while (!node->receieveMessage(*token, WAIT_TIME_MS, &msg)) {
                // 6.超过了最大等待时间,稍后重新接收
                tokens.erase(token);
                tokens.push_back(*token);
            }
            // 7.其他节点必须释放掉S锁
            DCHECK(msg.type == MESSAGE_TYPE::TIRA);
            if (msg.type == MESSAGE_TYPE::TIRA) {
                // 8.节点确定了释放锁
                if(row->isX){ // 远端RX锁
                    table->deleteRowIDXFromExtentItem(row->rowID);
                    table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                    row->isX = false;
                }
                row->locksWaitForRelease.reset(msg.msg.TIRA.nodeID);
                --remainedSOwner;
                tokens.erase(token);
            }
        }
    }
    
    auto entry =  table->getNVMTable()->m_rowIdMap->ReadEntry(RowID);
    DCHECK(entry != nullptr);
    return true;
}

void Agent::startReceiverThread()
{
    receiver = std::thread(&Agent::receiverThread, this);
}

void Agent::receiverThread()
{
    while (true) {
        LockRequest request = messageQueue.dequeue();
        std::thread(&Agent::handleNodeLockRequest, this, request).detach();
    }
}

void Agent::handleNodeLockRequest(LockRequest request)
{
    
    auto result = Node_Lock(request.RowID, request.state, request.tx);
    request.resultPromise->set_value(result);
    // 发送消息通知事务加锁线程加锁结果
    // 具体实现可以是使用另一个队列或者其他线程间通信方式
}

// 释放本地拥有的节点锁S {入口：1.作为Master发生冲突时，Master节点处理本节点S锁/ 2.作为Owner处理无效请求 3. 主动释放线程 同理此处只控制本节点线程状态一致即可}
bool Agent::releaseShareLock(NVMDB::RowId LrowID)
{
    auto lockRow = Agent::agentLockRow;
    auto row = Agent::lockRow;
    // 释放本地S锁
    LightLock rowLock(lockRow->mtx);
    // 前提动作：可能是发生了节点冲突能到这本地节点状态是拥有态,不能有转换态（本地加锁，本地释放锁）（本地释放锁Master不感知）
    if(lockRow->getState() == Node_NO)
        return true;
    DCHECK(lockRow->getState() == Node_S || lockRow->getState() == Node_RX);
    // 关于entry的状态由外部保证
    // 阻塞本地申请锁的线程，告知正在释放
    lockRow->setRemoteTState(Remote_State::REMOTE_OCCUPIED); // wait状态但是没有修改锁状态

    // 等待所有拥有的线程解锁假设本地S需要切换成X或者RX都不影响，只需要等待处理完成即可
    // 本地拥有但不需升级，以及获取到了的
    while ((lockRow->getWaitForLock() != 0) || (lockRow->count != 0)) {
        rowLock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_MS));
        rowLock.lock();
        if (BaseThread::flags->stopWaitForLock) {
            // lockRow->setTState(useable);
            lockRow->setRemoteTState(Remote_State::REMOTE_NONE);
            return false;
        }
    }
    // 处理节点内元数据
    lockRow->setState(Node_NO);
    // 本节点改变之前以及判定为UPLock，所以后续会被修改为正常状态
    if(lockRow->getTState() != Local_State::wait){
        DCHECK(lockRow->getTState() == Local_State::useable);
        lockRow->setTState(del);
    }
    // 锁缓存也消失/ 但内存回交由外部
    lockRow->data = nullptr;
    lockRow->dataSize = 0;
    if(row->isX) // owner RX
        row->isX = false;
    // 如果没找到有效锁表，默认为系统重启，直接返回放锁成功或者其他线程处理完成
    lockRow->setRemoteTState(Remote_State::REMOTE_NONE);
    return true;
}

// 释放本地拥有的节点锁X{入口：1.作为Master发生冲突时，Master节点处理S锁请求处理X锁/ 2.作为Owner处理无效请求 3. 主动释放线程 同理此处只控制本节点线程状态一致即可}
bool Agent::releaseExclusiveLock(LockRow* row)
{
    // 1. 这里不需要判断 wait（通过节点Node_lock 的原子锁保证对节点锁访问互斥。）
    // 2. 这里只需要保证本地拥有线程使用完成
    // 3. 保证只有一个线程进入这里，其他线程应该被节点锁卡住
    auto lockRow = row->agentLockRow;
    // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
    LightLock rowLock(lockRow->mtx);
    // 能到这里不能有锁状态改变，因为调用之前需要加上节点级别的互斥，// 租期到了主动释放减少锁冲突
    if(lockRow->getState() == Node_NO)
        return true;
    DCHECK(lockRow->getState() == Node_X || lockRow->getState() == Node_RX);

    // 阻塞本地申请锁的线程，告知正在释放
    lockRow->setRemoteTState(Remote_State::REMOTE_OCCUPIED);

    // 等待先一步无需锁变化的线程处理完成以及等待本地拥有线程完成释放
    while ((lockRow->getWaitForLock() != 0) || (lockRow->count != 0)) {
        rowLock.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_MS));
        rowLock.lock();
        if (BaseThread::flags->stopWaitForLock) {
            // lockRow->setTState(useable);
            lockRow->setRemoteTState(Remote_State::REMOTE_NONE);
            return false;
        }
    }
    lockRow->setState(Node_NO);
    if(lockRow->getTState() != Local_State::wait){
        DCHECK(lockRow->getTState() == Local_State::useable);
        lockRow->setTState(del);
    }
    // lockRow->setTState(del);
    // 这里即便是Dram空间也交到了Dramcache管理，只需释放掉data指针即可
    lockRow->data = nullptr;
    lockRow->dataSize = 0;
    // 自动放锁
    // 释放对Extent占有，作为Owner（就不需要了）
    table->deleteRowIDXFromExtentItem(row->rowID);
    table->releaseExtentIDLockS(table->whichExtent(row->rowID));
    row->isX =false;
    lockRow->setRemoteTState(Remote_State::REMOTE_NONE);
    return true;
}

bool Agent::getData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID)
{
    auto lockRow = Agent::agentLockRow;
    // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
    LightLock rowLock(lockRow->mtx);
    // auto it = checkAndInsertRow(RowID, rowLock, Lock_State::Node_S, lockRow);
    // 确保存在锁
    DCHECK(lockRow->getState() != Node_NO);
    if(lockRow->data){
        // 指针存在，说明数据在本地
        memcpy_s(dstBuff,bufferLen,lockRow->data,lockRow->dataSize);
        return true;
    }
    else{
        // 数据在远端，需要向远程节点请求
        Message request;

        // 查询物理RowID
        //NVMDB::RowId phyRowID=table->checkTmpLogical2PhyRowID();
        //NVMDB::RowId phyRowID = NVMDB::g_mappingTableManager->searchItem(table->getTableID(),RowID).PRowId;
        NVMDB::RowId phyRowID = Agent::lockRow->rowID;
        request.type = MESSAGE_TYPE::TDR;
        request.msg.TDR.LRowID = RowID;
        request.msg.TDR.PRowID = phyRowID;
        request.msg.TDR.tableID = table->getTableID();
        request.msg.TDR.nodeID = node->getNodeID();
        auto token = node->sendMessage(node->extentWhichNode(table->getTableID(),table->whichExtent(phyRowID)), request);
        Message response;
        node->receieveMessageWithRetry(token, MAX_WAIT_TIME_MS, &response, request,
                                       node->extentWhichNode(table->getTableID(), table->whichExtent(phyRowID)));
        memcpy_s(dstBuff, bufferLen, &response.msg.TDRR.data[0], lockRow->dataSize);
        return true;
        // throw std::runtime_error("待实现向远程节点单独请求数据");
    }
}

// 将需要刷会的数据保存再dstbuff中
bool Agent::flashData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID)
{
    auto lockRow = Agent::agentLockRow;
    // Agent锁表项由rowIDMapEntry直接提供，只需对其加锁
    // 本地RX还没放锁
    // LightLock rowLock(lockRow->mtx);
    // 确保存在锁 RX锁
    // DCHECK(lockRow->getState() == Node_RX);

    // 数据在远端，需要向远程节点请求
    Message request;
    bool ret;
    if(lockRow->data){
        // 指针存在，Master是本地，直接写到本地即可
        auto entry =  table->getNVMTable()->m_rowIdMap->ReadEntry(RowID);
        entry->flushToNVM();
        return true;
    }
    else{
    // 写回时查询物理RowID 
        NVMDB::RowId phyRowID = Agent::lockRow->rowID;
        request.type = MESSAGE_TYPE::TDF;
        request.msg.TDF.request.LRowID = RowID;
        request.msg.TDF.request.PRowID = phyRowID;
        request.msg.TDF.request.tableID = table->getTableID();
        request.msg.TDF.request.nodeID = node->getNodeID();
        request.msg.TDF.dataSize = bufferLen;
        // 拷贝数据 (有的时候完成的，有的时候只有一个头)
        memcpy_s(&request.msg.TDF.data[0], bufferLen, dstBuff, bufferLen);
        int nodeID = node->extentWhichNode(table->getTableID(),table->whichExtent(phyRowID));
        DCHECK(nodeID != node->getNodeID()); // 不可能是本地
        auto token = node->sendMessage(nodeID, request);
        Message response;
        node->receieveMessageWithRetry(token, MAX_WAIT_TIME_MS, &response, request,
                                    node->extentWhichNode(table->getTableID(), table->whichExtent(phyRowID)));
        ret = (response.msg.TDFR.confirmed == EOK);
        DCHECK(ret);
    }
    return ret;
}

// 加节点锁，当前节点没有节点锁权限
NodeLockResult Agent::AcquireNodeLock(NVMDB::RowId RowID, Lock_State state, NVMDB::Transaction *tx)
{
RESTART:
    auto start = std::chrono::high_resolution_clock::now();
    std::chrono::_V2::system_clock::time_point t1, t2, t3, t4, t5;
    std::chrono::microseconds checkMAndLockExtent, getLockRow, checkSLock, waitSLock, checkResult;
    /*
     * 锁表中没有该项有两种情况
     1、自己是Master,已经释放了X节点锁,但是有数据
     2、不是Master，且没有节点锁
    */

    // 已经等待的时间（ms）
    int waitTime = 0;

    MailToken token;
    std::atomic<bool> interrupt{false};

    // 是Master的情况：
    // 1、RowID属于远程节点且Master临时映射表有数据
    // 2、RowID属于自己且Master临时映射表无数据
    // 3、RowID属于自己且Master临时表有数据且是自己的RowID（本地迁移到本地）
    auto isMaster = [&](NVMDB::RowId &PRowID) {
        if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {

            auto ret = table->checkTmpMasterMap(RowID);
            if (ret != -1)  // 自己是Home，临时映射表有映射项，进一步检查映射项中的PRowID是不是本地节点的
            {
                if (node->extentWhichNode(table->getTableID(), table->whichExtent(ret)) != node->getNodeID()) {
                    // 本地节点是Home不是Master
                    PRowID = ret;
                    return false;
                }
                // 有映射项，映射项中PRowID属于本节点，但不是最初的逻辑RowID；本地加锁
                else {
                    PRowID = ret;
                    return true;
                }
            }
            // 没有映射项，本地节点就是Master，本地加锁
            else {
                PRowID = RowID;
                return true;
            }
        } else {
            // Home是远程节点，检查临时映射表，确定本节点是不是Master
            auto ret = table->checkTmpMasterMap(RowID);
            if (ret == -1){
                // 本地节点不是Master
                PRowID = ret;
                return false;
            }  
            // 本地加锁
            else {
                PRowID = ret;
                return true;
            }
        }
    };

    if (state == Lock_State::Node_S) {
        // std::shared_ptr<LockRow> row;
        // std::unique_ptr<std::unique_lock<std::mutex> > rowLock;
        // 直接获取锁表项
        auto row = Agent::lockRow;
        LightLock rowLock(row->mtx, false);
        NVMDB::RowId PRowID;
        // 首先判断自己是不是Master

        if (isMaster(PRowID)) {
            S_LOCAL:
            // 自己是Master，首先加ExtentS锁
            // 尝试加Extent锁
            bool isEvicted;
            if (!table->tryExtentIDLockS(table->whichExtent(PRowID), isEvicted)) {
                if(isEvicted){
                    // Extent上锁失败，遇到了落盘，需要等待Extent锁释放
                    std::this_thread::yield();
                    goto RESTART;
                }
                else{
                    // 遇到了迁移的情况，迁移后本节点可能不再是Master，需要重新定位
                    // 直到此处的代码没有对任何数据做修改，直接等待迁移完成后重新开始
                    while(!HashCircleStatus::getInstance()->isDone()){
                        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                    }
                    // 由于本机是否为master是用临时映射表判断的，所以需要检查当前记录的PhyRowID是否还属于本机，否则需要删除
                    if (node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) != node->getNodeID()) {
                        table->deleteTmpMasterMap(RowID);
                    }
                    goto RESTART;
                }
            }

            // 从进上层if到这儿不是原子的，可能到这一刻自己就不是Master了
            rowLock.lock();
            DCHECK(!(Agent::agentLockRow->getState() == Lock_State::Node_S || Agent::agentLockRow->getState() == Lock_State::Node_X));
            // if (table->getLockTable()->getOrInsertRow(PRowID, rowLock, row) != 0) {
            if (!row->valid) {
                NVMDB::RowId tmp;
                if (!isMaster(tmp)) {
                    // table->getLockTable()->removeRow(PRowID, std::move(rowLock));
                    table->releaseExtentIDLockS(table->whichExtent(PRowID));
                    goto RESTART;
                }
                row->valid = true;
            }
            //DCHECK(row->valid);
            // 进到这里表示当前节点有锁表（是Master）且成功锁住了锁表，阻塞了消息处理线程的加锁过程
            // 自己向自己申请S锁意味着本地不存在Node_X
            // 但其他节点可能存在Node_RX锁
            // DCHECK(!checkConflictForS(row));
            if(checkConflictForS(row)){
                // 证明此时其他节点拥有RX锁 需要通知其节点释放锁将其释放
                // 封装成TIR消息告知持有节点释放掉锁（外部放锁）产生冲突了
                Message msg;
                msg.type = MESSAGE_TYPE::TIR; // 无效掉RX锁是否需要包含类型在其中
                msg.msg.TIR.LRowID = RowID;   // 无效请求的发出者是master
                msg.msg.TIR.PRowID = PRowID ; // 实际的物理rowID
                msg.msg.TIR.tableID = table->getTableID(); // Master节点的TableID
                //msg.msg.TIR.state = Lock_State::Node_RX; // 其实可以不用检查
                DLOG(INFO) << "准备无效RX\n";
                DCHECK(row->lockItems.count() == 1); // 只有一个节点拥有RX锁
                int nodeID = 0;
                for (int i = 0; i < MAX_NODES; ++i) {
                    if (row->lockItems.test(i)) {
                        // 自己不可能持有RX锁，不经过远程通信
                        DCHECK(i != node->getNodeID());
                        nodeID = i;
                        token = node->sendMessage(i, msg);
                        // 更改锁表中的状态
                        row->lockItems.reset(i);
                        row->locksWaitForRelease.set(i);
                    }
                }
                int waitTime = 0;
                while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // 超过了最大等待时间，告知放弃锁
                        // 这个告知相当于“撤回”无效请求，但能否撤回成功要看对方的TIR处理过程
                        msg.type = MESSAGE_TYPE::TGN;
                        msg.msg.TGN.nodeID = -1;
                        msg.msg.TGN.LRowID = RowID;
                        msg.msg.TGN.PRowID = PRowID;
                        msg.msg.TGN.tableID = table->getTableID();

                        // 此时锁表中的持有者应该都被发送了无效请求
                        DCHECK(row->lockItems.count() == 0);
                        node->sendMessage(nodeID, msg);
                    }
                }
                if (msg.type == MESSAGE_TYPE::TIRA) {
                    // 节点确定了释放锁
                    if(row->isX){ // 远端RX锁
                        table->deleteRowIDXFromExtentItem(row->rowID); // 什么情况下释放远端的时候这一项没有注册进去呢
                        table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                        row->isX = false;
                    }
                    row->locksWaitForRelease.reset(msg.msg.TIRA.nodeID);
                } else {
                    //对方拒绝释放锁，但这个拒绝是我自己要求的，可以看作是对我放弃告知的回复
                    DCHECK(msg.type == MESSAGE_TYPE::TIRR);
                    auto ret = row->locksWaitForRelease.test(msg.msg.TIRR.nodeID);
                    DCHECK(ret);
                    row->locksWaitForRelease.reset(msg.msg.TIRR.nodeID);
                    row->lockItems.set(msg.msg.TIRR.nodeID);
                    table->releaseExtentIDLockS(table->whichExtent(PRowID));
                    goto RESTART;
                }
            }
            // 锁表锁消息 
            row->lockItems.set(node->getNodeID());
            row->isX = false;
            // 记录物理RowID
            row->rowID = PRowID;
            // 直接获取NVM地址
            char *data = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(PRowID, false);

            // 加完了S锁，释放ExtentS锁
            table->releaseExtentIDLockS(table->whichExtent(PRowID));

            // 这里逻辑修改了一下，读情况下data可能是空指针，如果是空指针就返回一块全置为0的内存地址表示这块区域没用过，这里应该可以优化
            if(data)
            {
                NodeLockResult result{
                            true, 
                            reinterpret_cast<uint8_t*>(data), // Addr1. 将NVM的地址传出去
                            table->getNVMTupleLen(),
                            node->getNodeID(),
                            DATA_POS::LOCAL
                        };
                // 在拥有修改节点元数据修改时时修改更新的锁代理元数据从而保证一致
                updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                return result;
            }
            else{
                // TODO: 这种情况应该不会遇上这里应该可以优化 占用
                uint8_t *p = new uint8_t[table->getNVMTupleLen()];
                memset_s(p, table->getNVMTupleLen(), 0, table->getNVMTupleLen());
                NodeLockResult result{false, p, table->getNVMTupleLen(), node->getNodeID(), DATA_POS::LOCAL};

                revertAcquire(state, Agent::lockRow->agentLockRow);
                return result;
            }
        } else {
        S_RESTART_WITH_HOME:
            // 进到这里表示当前没有锁表（自己不是Master），走正常的先Home再Master过程
            // 路由到Home节点
            int seq;
            int preRXseq;
            Message msg;
            if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {
                // 自己是Home，直接通过本地请求Master（绕过远程通信）
            RETRY_GETSEQ_S:
                NVMDB::PRowIdAndVersion result;
                PRowID = table->getMap()->nvm_findIDForS(RowID, result);
                if (PRowID == -1)
                    PRowID = RowID;
                if (!table->optim_getSeq(RowID, seq, preRXseq, result))
                    goto RETRY_GETSEQ_S;
            } else {
                // Home是远程节点，向Home节点申请上锁
                msg.type = MESSAGE_TYPE::TRS;
                msg.msg.TRS.nodeID = node->getNodeID();
                msg.msg.TRS.LRowID = RowID;
                msg.msg.TRS.PRowID = INVALID_ROWID;
                msg.msg.TRS.seq = -1;
                msg.msg.TRS.preRXSeq = -1;
                msg.msg.TRS.tableID = table->getTableID();
                if(tx) msg.msg.TRS.CSN = tx->GetSnapshot(); //本地事务的最小快照
                else msg.msg.TRS.CSN = 0;
                DCHECK( msg.msg.TRS.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRS.CSN == 0);
                // 向Home发起请求
                // node->getNodeQueue(node->extentWhichNode(RowID / ROWS_PER_EXTENT))->enqueue(msg);
                bool hasSendTGN = false;
                bool detectedRDMADown = false;
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
                while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                    // 如果是超时退出，累加计时
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // TODO:这里假设Home查映射表的过程不会太慢，因为此时这里无法区分是加不上锁还是Home的映射表太慢
                        // 超过了最大等待时间，告知放弃锁
                        Message tmp_msg;
                        tmp_msg.type = MESSAGE_TYPE::TGN;
                        tmp_msg.msg.TGN.nodeID = node->getNodeID();
                        tmp_msg.msg.TGN.LRowID = RowID;
                        tmp_msg.msg.TGN.PRowID = RowID;
                        tmp_msg.msg.TGN.tableID = table->getTableID();

                        // 向Home告知自己放弃锁
                        // node->getNodeQueue(node->extentWhichNode(RowID / ROWS_PER_EXTENT))->enqueue(msg);
                        MailToken tgnToken = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), tmp_msg);
                        // 该通知没有回复，与上面的发起加锁请求共用一个回复
                        node->receieveMessageWithRetry(
                            tgnToken, MAX_WAIT_TIME_MS, &tmp_msg, tmp_msg,
                            node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)));
                        hasSendTGN = true;
                        if (false) {
                            detectedRDMADown = true;
                        }
                        break;
                    }
                }
                if(hasSendTGN && detectedRDMADown){
                    msg.type = MESSAGE_TYPE::TRS;
                    msg.msg.TRS.nodeID = node->getNodeID();
                    msg.msg.TRS.LRowID = RowID;
                    msg.msg.TRS.PRowID = INVALID_ROWID;
                    msg.msg.TRS.seq = -1;
                    msg.msg.TRS.preRXSeq = -1;
                    msg.msg.TRS.tableID = table->getTableID();
                    if(tx) msg.msg.TRS.CSN = tx->GetSnapshot(); //本地事务的最小快照
                    else msg.msg.TRS.CSN = 0;
                    DCHECK( msg.msg.TRS.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRS.CSN == 0);
                    token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
                    node->receieveMessage(token, MAX_WAIT_TIME_MS, &msg);
                    // node->receieveMessageWithRetry(
                    //         token, MAX_WAIT_TIME_MS, &msg, msg,
                    //         node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)));
                    hasSendTGN = false;
                    detectedRDMADown =false;
                }else if (hasSendTGN && !detectedRDMADown){
                    //这种情况下，链路状态未发生改变，不需要重新发起请求
                    //后续处理逻辑需要TRX的回复 仍然需要无限长等待时间
                    node->receieveMessage(token, INFINTE_TIME, &msg);
                    hasSendTGN = false;
                }
            }
            // 向远程节点既是Home也是Master
            if (msg.type == MESSAGE_TYPE::TRRC) {
                // Home是远程节点且Home即是Master，确认了加锁请求
                // 这里TRRC可能有两种结果，加锁成功或失败（相当于对请求方放弃锁的响应）

                if (msg.msg.TRRC.confirmed) {
                    //table->registerTmpLogical2PhyRowID(RowID, RowID);
                    Agent::lockRow->rowID=RowID;
                    // 分配一块空间来保存传过来的数据
                    // DEBUG_PRINT("申请内存");
                    uint8_t* ptr = new uint8_t[msg.msg.TRRC.dataSize];
                    memcpy(ptr, msg.msg.TRRC.data, msg.msg.TRRC.dataSize);
                    NodeLockResult result{true, ptr, msg.msg.TRRC.dataSize, msg.msg.TRRC.MasterNodeID, DATA_POS::REMOTE};
                    updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                    return result;
                } else {
                    NodeLockResult result{false, nullptr, 0, INVALID_ROWID, DATA_POS::UNDEFINED};
                    revertAcquire(state, Agent::lockRow->agentLockRow);
                    return result;
                }
            }
            else if (msg.type == MESSAGE_TYPE::TRRM) {
                // 前置节点拒绝了放弃请求，这是因为等待链发生了变化，重新等待
                if (msg.msg.TRRM.confirmed == 0) {
                    PRowID = msg.msg.TRRM.PhyRowID;
                    seq = msg.msg.TRRM.seq;
                    preRXseq = msg.msg.TRRM.preRXSeq;
                    goto S_RESTART_WITH_MASTER;
                }
                if (msg.msg.TRRM.seq == -1) {
                    goto S_RESTART_WITH_HOME;
                } else {
                    PRowID = msg.msg.TRRM.PhyRowID;
                    seq = msg.msg.TRRM.seq;
                    preRXseq = msg.msg.TRRM.preRXSeq;
                    goto S_RESTART_WITH_MASTER;
                }
            }
            else if(msg.type == MESSAGE_TYPE::TRRF){
                // 如果本地节点是Home不可能进这块，如果远程节点是Home说明没有收到TRRP而直接收到了TRRF，说明Master节点发生了迁移
                // 不断查询迁移是否完成
                while(!HashCircleStatus::getInstance()->isDone()){
                    std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                }
                // 迁移已经完成，由于已经查询过home，序列号已更新，且能确定rowID未发生变化，直接将Home当作Master重试
                PRowID = RowID;
                seq = msg.msg.TRRF.seq;
                preRXseq = msg.msg.TRRF.preRXSeq;
                goto S_RESTART_WITH_MASTER;
            }
            // 自己是Home||远程Home节点不是Master(有迁移)
            else {
                DCHECK(msg.type == MESSAGE_TYPE::TRRP || msg.type == MESSAGE_TYPE::Empty);
                // Master是其他节点，发消息加锁
                if (msg.type == MESSAGE_TYPE::TRRP) {
                    seq = msg.msg.TRRP.seq;
                    preRXseq = msg.msg.TRRP.preRXSeq;
                    PRowID = msg.msg.TRRP.PhyRowID;
                }
            S_RESTART_WITH_MASTER:

                // PRowID = -1意味着自己是Home也是Master，而之前判断过自己是Master的情况，对同一RowID的加锁应该是
                // 单线程，所以也不会出现当前线程在申请S锁，但被另一个线程抢先申请到了X锁的情况
                
                // 当重启后临时映射表失效，需要支持在此处发现本地加锁的情况
                if(!(PRowID != INVALID_ROWID &&
                       node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) != node->getNodeID())){
                        if(PRowID == INVALID_ROWID) PRowID = RowID;
                        row->valid = true;
                        goto S_LOCAL;
                }
                // 本节点是Home，由于之前只请求了PRowID和序列号，因此要判断Master是谁

                // 向新Master发消息
                msg.type = MESSAGE_TYPE::TRS;
                msg.msg.TRS.nodeID = node->getNodeID();
                msg.msg.TRS.LRowID = RowID;
                msg.msg.TRS.PRowID = PRowID;
                msg.msg.TRS.seq = seq;
                msg.msg.TRS.preRXSeq = preRXseq;
                msg.msg.TRS.tableID = table->getTableID();
                if(tx) msg.msg.TRS.CSN = tx->GetSnapshot(); //本地事务的最小快照
                else msg.msg.TRS.CSN = 0;
                DCHECK( msg.msg.TRS.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRS.CSN == 0);
                // node->getNodeQueue(node->extentWhichNode(PRowID / ROWS_PER_EXTENT))->enqueue(msg);
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), msg);
            S_WAIT_AGAIN:
                waitTime = 0;
                bool hasSendTGN = false;
                bool detectedRDMADown = false;
                while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                    // std::cout << "wait超时" << std::endl;
                    // 如果是超时退出，累加计时
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // 超过了最大等待时间，告知放弃锁
                        Message tmp_msg;
                        tmp_msg.type = MESSAGE_TYPE::TGN;
                        tmp_msg.msg.TGN.nodeID = node->getNodeID();
                        tmp_msg.msg.TGN.LRowID = RowID;
                        tmp_msg.msg.TGN.PRowID = PRowID;
                        tmp_msg.msg.TGN.tableID = table->getTableID();

                        // 向Master告知自己放弃锁
                        MailToken tgnToken = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), tmp_msg);
                        // 该通知没有回复，与上面的发起加锁请求共用一个回复
                        node->receieveMessageWithRetry(
                            tgnToken, MAX_WAIT_TIME_MS, &tmp_msg, tmp_msg,
                            node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)));
                        hasSendTGN = true;
                        if (false) {
                            detectedRDMADown = true;
                        }
                        break;
                    }
                }
                if(hasSendTGN && detectedRDMADown){
                    //note 此间msg并未发生改变 可以直接发送 但考虑while循环有一次标准的receieveMessage使用了msg作为response接收此处再重新填充
                    msg.type = MESSAGE_TYPE::TRS;
                    msg.msg.TRS.nodeID = node->getNodeID();
                    msg.msg.TRS.LRowID = RowID;
                    msg.msg.TRS.PRowID = PRowID;
                    msg.msg.TRS.seq = seq;
                    msg.msg.TRS.preRXSeq = preRXseq;
                    msg.msg.TRS.tableID = table->getTableID();
                    if(tx) msg.msg.TRS.CSN = tx->GetSnapshot(); //本地事务的最小快照
                    else msg.msg.TRS.CSN = 0;
                    DCHECK( msg.msg.TRS.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRS.CSN == 0);
                    token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), msg);
                    // note 重新发送TRS消息后需要重新等待 此等待中若超时会重建连接再次发送TRS消息
                    node->receieveMessage(token, MAX_WAIT_TIME_MS, &msg);
                    // node->receieveMessageWithRetry(
                    //         token, MAX_WAIT_TIME_MS, &msg, msg,
                    //         node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)));
                    hasSendTGN = false;
                    detectedRDMADown =false;
                }else if (hasSendTGN && !detectedRDMADown){
                    //这种情况下，链路状态未发生改变，不需要重新发起请求
                    //后续处理逻辑需要TRX的回复 仍然需要无限长等待时间
                    node->receieveMessage(token, INFINTE_TIME, &msg);
                    hasSendTGN = false;
                }

                if (msg.type == MESSAGE_TYPE::TRRM) {
                    // 前置节点拒绝了放弃请求，这是因为等待链发生了变化，重新等待
                    if (msg.msg.TRRM.confirmed == 0) {
                        PRowID = msg.msg.TRRM.PhyRowID;
                        seq = msg.msg.TRRM.seq;
                        preRXseq = msg.msg.TRRM.preRXSeq;
                        goto S_RESTART_WITH_MASTER;
                    }
                    if (msg.msg.TRRM.seq == -1) {
                        goto S_RESTART_WITH_HOME;
                    } else {
                        PRowID = msg.msg.TRRM.PhyRowID;
                        preRXseq = msg.msg.TRRM.preRXSeq;
                        seq = msg.msg.TRRM.seq;
                        goto S_RESTART_WITH_MASTER;
                    }
                }
                else if(msg.type == MESSAGE_TYPE::TRRF){
                    // 一定是远程Master回复的消息，等待迁移完成直接重新向由哈希环确定的新Master发消息即可
                    while(!HashCircleStatus::getInstance()->isDone()){
                        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                    }
                    goto S_RESTART_WITH_MASTER;
                }

                DCHECK(msg.type == MESSAGE_TYPE::TRRC);

                if (msg.msg.TRRC.confirmed) {
                    //table->registerTmpLogical2PhyRowID(RowID, PRowID);
                    Agent::lockRow->rowID=PRowID;
                    // 分配一块空间来保存传过来的数据
                    // DEBUG_PRINT("准备申请内存");
                    uint8_t* ptr = new uint8_t[msg.msg.TRRC.dataSize];
                    memcpy(ptr, msg.msg.TRRC.data, msg.msg.TRRC.dataSize);
                    NodeLockResult result{true, ptr, msg.msg.TRRC.dataSize, msg.msg.TRRC.MasterNodeID, DATA_POS::REMOTE};
                    updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                    return result;
                } else {
                    // 加锁失败，返回false
                    NodeLockResult result{false, nullptr, 0, INVALID_ROWID, DATA_POS::UNDEFINED};
                    revertAcquire(state, Agent::lockRow->agentLockRow);
                    return result;
                }
            }
        }
    } else {
        NodeLockResult result;
        // state == Lock_State::Node_X
        //  std::cout << "请求了X\n";
        NVMDB::RowId localPhyRowID = NVMDB::InvalidRowId;

        // 直接获取锁表项
        auto row = Agent::lockRow;
        LightLock rowLock(row->mtx, false);
        int seq;
        int preRXSeq;
        bool homeIsMaster = false;
        NVMDB::RowId PRowID;

        // 首先判断自己是不是Master

        if (isMaster(PRowID)) {
            X_LOCAL:
            // 是Master
            // 尝试加Extent锁
            bool isEvicted;
            if (!table->tryExtentIDLockS(table->whichExtent(PRowID), isEvicted)) {
                if(isEvicted){
                    // Extent上锁失败，遇到了落盘，需要等待Extent锁释放
                    std::this_thread::yield();
                    goto RESTART;
                }
                else{
                    // 遇到了迁移的情况，迁移后本节点可能不再是Master，需要重新定位
                    // 直到此处的代码没有对任何数据做修改，直接等待迁移完成后重新开始
                    while(!HashCircleStatus::getInstance()->isDone()){
                        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                    }
                    // 由于本机是否为master是用临时映射表判断的，所以需要检查当前记录的PhyRowID是否还属于本机，否则需要删除
                    if (node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) != node->getNodeID()) {
                        table->deleteTmpMasterMap(RowID);
                    }
                    goto RESTART;
                }
            }
            t1 = std::chrono::high_resolution_clock::now();
            // DEBUG_PRINT("查询%d表的%d的锁表\n",table->getTableID(),PRowID);
            // LOG(INFO) << "getLockTable()->getOrInsertRow is called!";
            rowLock.lock();
            DCHECK(!(Agent::agentLockRow->getState() == Lock_State::Node_X));
            // if (table->getLockTable()->getOrInsertRow(PRowID, rowLock, row) != 0) {
            if (!row->valid) {
                NVMDB::RowId tmp;
                if (!isMaster(tmp)) {
                    // table->getLockTable()->removeRow(PRowID, std::move(rowLock));
                    table->releaseExtentIDLockS(table->whichExtent(PRowID));
                    goto RESTART;
                }
            }
            //DCHECK(row->valid);
            // 进到这里表示当前节点有锁表（是Master）且成功锁住了锁表，阻塞了消息处理线程的加锁过程
            // LOG(INFO) << "getLockTable()->getOrInsertRow is finished called!";
            // DEBUG_PRINT("拿到了%d表的%d的锁表\n",table->getTableID(),PRowID);
            // 自己向自己申请X锁意味着现在绝没有X锁，现在存在RX
            //DCHECK(!checkConflictForS(row));

            // 如果有还未释放的S锁，依次向它们发起释放请求
            Message msg;
            msg.type = MESSAGE_TYPE::TIR;
            msg.msg.TIR.LRowID = RowID;
            msg.msg.TIR.tableID = table->getTableID();

            // 记录我正在等待多少SOwner回复
            int remainedSOwner = 0;
            std::vector<MailToken> tokens;
            for (int i = 0; i < MAX_NODES; ++i) {
                if (row->lockItems.test(i)) {
                    // 检查状态，对于已经发送解锁请求的不能重复发送

                    // 虽然自己申请X锁时一定是已经释放了S锁，但释放锁的动作并没有主动修改锁表，所以还要检查一下
                    if (i == node->getNodeID()) {
                        //Logger::instance().log("本地释放S锁 RowID:",RowID," table:",table->getTableID(),"--NodeLockX--");
                        // 本地S锁不在释放直接等待申请成功即可（能到这证明没有本地线程拥有）
                        //auto ret = table->getAgent()->handleTIR(RowID, PRowID);
                        //Logger::instance().log("本地释放S锁成功 RowID:",RowID," table:",table->getTableID(),"--NodeLockX--");
                        // DCHECK(ret);
                        row->lockItems.reset(i);
                    } else {
                        // node->getNodeQueue(it->nodeID)->enqueue(msg);
                        tokens.push_back(node->sendMessage(i, msg));
                        // 更改锁表中的状态
                        row->lockItems.reset(i);
                        row->locksWaitForRelease.set(i);
                        ++remainedSOwner;
                    }
                }
            }
            // 所有请求解锁消息已发送，等待回复
            waitTime = 0;
            bool waitingForSOwner = true;

            while (remainedSOwner > 0) {
                auto token = tokens.begin();
                while (!node->receieveMessage(*token, WAIT_TIME_MS, &msg)) {
                    // waitingForSOwner为true表示还在等待所有SOwner的回复，为false表示我已决定放弃锁，
                    // 不需要再等待所有人回复，也就不再需要计时，直接继续等待，和一直阻塞等待消息一样
                    if (!waitingForSOwner)
                        continue;
                    // 如果是超时退出，累加计时
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // 超过了最大等待时间，告知放弃锁
                        // 这个告知相当于“撤回”无效请求，但能否撤回成功要看对方的TIR处理过程
                        msg.type = MESSAGE_TYPE::TGN;
                        msg.msg.TGN.nodeID = -1;
                        msg.msg.TGN.LRowID = RowID;
                        msg.msg.TGN.PRowID = PRowID;
                        msg.msg.TGN.tableID = table->getTableID();

                        // 此时锁表中的持有者应该都被发送了无效请求
                        DCHECK(row->lockItems.count() == 0);
                        for (int i = 0; i < MAX_NODES; ++i) {
                            // node->getNodeQueue(it->nodeID)->enqueue(msg);
                            if(row->locksWaitForRelease.test(i))
                                node->sendMessage(i, msg);
                        }
                        waitingForSOwner = false;
                    }
                }
                if (msg.type == MESSAGE_TYPE::TIRA) {
                    // 节点确定了释放锁
                    row->locksWaitForRelease.reset(msg.msg.TIRA.nodeID);
                    --remainedSOwner;
                    if(row->isX){ // 远端RX锁
                        table->deleteRowIDXFromExtentItem(row->rowID);
                        table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                        row->isX = false;
                    }
                    tokens.erase(token);
                } else {
                    // 对方拒绝释放锁，但这个拒绝是我自己要求的，可以看作是对我放弃告知的回复
                    DCHECK(msg.type == MESSAGE_TYPE::TIRR);
                    auto ret = row->locksWaitForRelease.test(msg.msg.TIRR.nodeID);
                    DCHECK(ret);
                    row->locksWaitForRelease.reset(msg.msg.TIRR.nodeID);
                    row->lockItems.set(msg.msg.TIRR.nodeID);
                    --remainedSOwner;
                    tokens.erase(token);
                }
            }
            if (!checkConflictForX(row)) {
                // 冲突解决，即所有S锁都放掉了，可以正常上锁
                row->lockItems.set(node->getNodeID());
                DCHECK(!(row->isX));
                row->isX = true;
                // 记录物理RowID
                row->rowID = PRowID;
                // 记录数据指针
                result.success = true;
                char *data = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(PRowID, true);
                DCHECK(data);
                if(localPhyRowID != NVMDB::InvalidRowId){
                    char *localData = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(localPhyRowID, true);
                    DCHECK(localData);
                    memcpy(localData, data, table->getNVMTupleLen());
                    data = localData;
                }
                result.data=reinterpret_cast<uint8_t*>(data);
                result.dataSize = table->getNVMTupleLen();
                result.MasterNodeID = node->getNodeID();
                result.dataPos = DATA_POS::LOCAL;
                auto it = table->registierRowIDXToExtentItem(PRowID, row);
                DCHECK(it);
                NVMDB::isFromRemote = false;

                updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
            } else {
                // 还有冲突，表明我主动放弃了，加锁失败
                DCHECK(!waitingForSOwner);
                DCHECK(waitTime >= MAX_WAIT_TIME_MS);

                // 未加上X锁，可以释放Extent锁
                table->releaseExtentIDLockS(table->whichExtent(PRowID));

                // 虽然我X加锁失败了，但我还是Master，所以可以正确处理排在我后面的加锁请求
                revertAcquire(state, Agent::lockRow->agentLockRow);
                return NodeLockResult {false, nullptr, 0, INVALID_ROWID, DATA_POS::UNDEFINED};
            }
        } else {
            // 自己已经不是Master，走向Home请求的流程
            // 如果自己是Home（最初的Master），尝试原来的ID是否可用
            if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {
                localPhyRowID = table->checkAndAllocatePhyRowID(RowID);
            } else {
                localPhyRowID = table->allocatePhyRowID();
            }

        X_RESTART_WITH_HOME:

        // 尝试加Extent锁
            bool isEvicted;
            if (!table->tryExtentIDLockS(table->whichExtent(localPhyRowID), isEvicted)) {
                if(isEvicted){
                    // Extent上锁失败，遇到了落盘，需要等待Extent锁释放
                    std::this_thread::yield();
                    goto RESTART;
                }
                else{
                    // 遇到了迁移的情况，迁移后本节点可能不再是Master，需要重新定位
                    // 直到此处的代码没有对任何数据做修改，直接等待迁移完成后重新开始
                    while(!HashCircleStatus::getInstance()->isDone()){
                        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                    }
                    // 由于本机是否为master是用临时映射表判断的，所以需要检查当前记录的PhyRowID是否还属于本机，否则需要删除
                    if (node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) != node->getNodeID()) {
                        table->deleteTmpMasterMap(RowID);
                    }
                    goto RESTART;
                }
            }
            // 在向远程节点请求之前先预留请求计数表，让后面的请求能够找到
            table->createReqInfo(localPhyRowID);

            // 提前分配锁表，因为单线程，如果上面确定了不是Master，这里一定没有锁表
            rowLock.lock();
            // 将锁表改为有效
            row->valid = true;
            // 记录物理RowID
            row->rowID = localPhyRowID;
            // 确保锁表是新分配的
            // DCHECK(ret == 1);
            Message msg;
            if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {
                // 自己是Home，绕过远程通信
                // Master的PRowID
                //  PRowID = node->getMap()->findIDForX(msg.msg.TRX.newRowID, rowID, rowMapLock);
                //  DCHECK(node->getAndResetSeq(rowID, seq, std::move(rowMapLock)));

                //构造映射表undo并插入到segment
                // NVMDB::MapTuple oldMapTuple{};
                // NVMDB::PRowIdAndVersion rowIdAndVersion = NVMDB::g_mappingTableManager->searchItem(table->getTableID(), RowID);
                // if(rowIdAndVersion.PRowId == NVMDB::InvalidPRowId){ //未在当前映射表中找到
                //     oldMapTuple.op = 0;
                // }
                // else{
                //     oldMapTuple.op = 1;
                // }
                // oldMapTuple.version = rowIdAndVersion.version;
                // oldMapTuple.RowID = RowID;
                // oldMapTuple.PRowId = rowIdAndVersion.PRowId;
                // oldMapTuple.tableid = table->getTableID();
                // NVMDB::MapTuple oldMapTuple{};
                // NVMDB::PRowIdAndVersion rowIdAndVersion = NVMDB::g_mappingTableManager->searchItem(table->getTableID(), RowID);
                // if(rowIdAndVersion.PRowId == NVMDB::InvalidPRowId){ //未在当前映射表中找到
                //     oldMapTuple.op = 0;
                // }
                // else{
                //     oldMapTuple.op = 1;
                // }
                // oldMapTuple.version = rowIdAndVersion.version;
                // oldMapTuple.RowID = RowID;
                // oldMapTuple.PRowId = rowIdAndVersion.PRowId;
                // oldMapTuple.tableid = table->getTableID();

                // if (tx != NULL) {
                //     //此时分布式锁流程内申请的localPhyRowID已经记录在锁表中，可以直接使用
                //     auto undoPtr = NVMDB::PrepareMapUpdateUndo(tx, oldMapTuple,row->rowID);
                //     DLOG(INFO) << "\033[32m" << "Prepare Map Update Undo (Home)" << "\033[0m" << " - "
                //                << "\033[33m" << "Operation: " << static_cast<int>(oldMapTuple.op) << "\033[0m"
                //                << "\033[34m" << ", PRowId: " << oldMapTuple.PRowId << "\033[0m"
                //                << "\033[34m" << ", RowID: " << oldMapTuple.RowID << "\033[0m"
                //                << "\033[33m" << ", TableId: " << oldMapTuple.tableid << "\033[0m"
                //                << "\033[33m" << ", LocalPRowId: " << row->rowID << "\033[0m";
                // } else {
                //     DLOG(INFO) << "\033[31m" << "tx is a null pointer! mayebe in rollback skip prepare MapUndo" << "\033[0m";
                // }
                // if (tx != NULL) {
                //     //此时分布式锁流程内申请的localPhyRowID已经记录在锁表中，可以直接使用
                //     auto undoPtr = NVMDB::PrepareMapUpdateUndo(tx, oldMapTuple,row->rowID);
                //     DLOG(INFO) << "\033[32m" << "Prepare Map Update Undo (Home)" << "\033[0m" << " - "
                //                << "\033[33m" << "Operation: " << static_cast<int>(oldMapTuple.op) << "\033[0m"
                //                << "\033[34m" << ", PRowId: " << oldMapTuple.PRowId << "\033[0m"
                //                << "\033[34m" << ", RowID: " << oldMapTuple.RowID << "\033[0m"
                //                << "\033[33m" << ", TableId: " << oldMapTuple.tableid << "\033[0m"
                //                << "\033[33m" << ", LocalPRowId: " << row->rowID << "\033[0m";
                // } else {
                //     DLOG(INFO) << "\033[31m" << "tx is a null pointer! mayebe in rollback skip prepare MapUndo" << "\033[0m";
                // }

                NVMDB::PRowIdAndVersion result;
                PRowID = table->getMap()->nvm_findIDForX(localPhyRowID, RowID, result);
                //
                if (PRowID == -1)
                    PRowID = RowID;
                // DCHECK(table->optim_getAndResetSeq(RowID, seq, result));
                DLOG(INFO) << "Line " << __LINE__ << "当前节点是HOME，在optim_getAndResetSeq前,seq:" << seq
                          << ": PRowID: " << PRowID;
                auto ret = table->optim_getAndResetSeq(RowID, seq, preRXSeq, result);
                DCHECK(ret);
                DLOG(INFO) << "Line " << __LINE__ << "当前节点是HOME，在optim_getAndResetSeq后,seq:" << seq
                          << ": PRowID: " << PRowID;
            } else {
                /* We need to add a new message type TRU here. 
                    1. Construct a message
                    2. Send Message
                    3. Receive Message (this Message contains a UNDO record)
                 */

                // if (tx != NULL) {
                //     auto *undo_record = reinterpret_cast<NVMDB::UndoRecord *>(tx->undoRecordCache);

                //     msg.type = MESSAGE_TYPE::TRU;
                //     msg.msg.TRU.LRowID = RowID;
                //     msg.msg.TRU.tableID = table->getTableID();
                //     msg.msg.TRU.newRowID = localPhyRowID;
                //     token =
                //         node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);

                //     // Hang and wait for response
                //     int TRUwaitTime = 0;
                //     while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                //         TRUwaitTime += WAIT_TIME_MS;
                //         token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)),
                //                                   msg);
                //     }
                //     DLOG(INFO) << "\033[32m" << "Receieve TRRU Message cost::" << TRUwaitTime << "\033[0m";
                //     // node->receieveMessage(token, WAIT_TIME_MS, &msg);
                //     assert(msg.msg.TRRU.op == 0 || msg.msg.TRRU.op == 1);
                //     undo_record->op = msg.msg.TRRU.op;
                //     undo_record->PRowId = msg.msg.TRRU.PRowId;
                //     undo_record->RowID = msg.msg.TRRU.RowID;
                //     undo_record->TableId = msg.msg.TRRU.TableId;
                //     //  encodeMapUndoRecord(
                //     //     *undo_record, msg.msg.TRRU.op, msg.msg.TRRU.PRowId, msg.msg.TRRU.RowID, msg.msg.TRRU.TableId);

                //     DLOG(INFO) << "\033[32m" << "Prepare Map Undo Record" << "\033[0m" << " - "
                //                << "\033[33m" << "Operation: " << static_cast<int>(msg.msg.TRRU.op) << "\033[0m"
                //                << "\033[34m" << ", PRowId: " << msg.msg.TRRU.PRowId << "\033[0m"
                //                << "\033[34m" << ", RowID: " << msg.msg.TRRU.RowID << "\033[0m"
                //                << "\033[33m" << ", TableId: " << msg.msg.TRRU.TableId << "\033[0m"
                //                << "\033[33m" << ", LocalPRowId: " << row->rowID << "\033[0m";
                //     undo_record->m_payload = sizeof(NVMDB::RowId) * 3 + sizeof(uint32_t);
                //     undo_record->m_undoType = NVMDB::MapUpdateUndo;
                //     undo_record->m_pre = 0;
                //     // 此时分布式锁流程内申请的localPhyRowID已经记录在锁表中，可以直接使用
                //     undo_record->localPhyRowID = row->rowID;
                //     tx->insertUndoRecord(undo_record);
                // } else {
                //     DLOG(INFO) << "\033[31m" << "tx is a null pointer! mayebe in rollback skip send TRU message" << "\033[0m";
                // }

                msg.type = MESSAGE_TYPE::TRX;
                msg.msg.TRX.newRowID = localPhyRowID;
                msg.msg.TRX.nodeID = node->getNodeID();
                msg.msg.TRX.LRowID = RowID;
                msg.msg.TRX.PRowID = INVALID_ROWID;
                msg.msg.TRX.seq = -1;
                msg.msg.TRX.preRXSeq = -1;
                msg.msg.TRX.tableID = table->getTableID();
                if(tx) msg.msg.TRX.CSN = tx->GetSnapshot(); //本地事务的最小快照
                else msg.msg.TRS.CSN = 0;
                DCHECK( msg.msg.TRX.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRX.CSN == 0);
                // 发消息给Home
                // node->getNodeQueue(node->extentWhichNode(rowID / ROWS_PER_EXTENT))->enqueue(msg);
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
                DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;
                // TODO:这里假定Home查映射表并回复的时间远小于等待超时的时间阈值，即只要这里卡住，就认为Home同时也是Master
                waitTime = 0;
                bool hasSendTGN = false;
                bool detectedRDMADown = false;
                while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                    // 如果是超时退出，累加计时
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // 超过了最大等待时间，告知放弃锁
                        // 告知之前要确保不能有后置节点同时想放弃
                        // DCHECK(table->blockAllGiveUpReq(localPhyRowID));
                        auto ret = table->blockAllGiveUpReq(localPhyRowID);
                        DCHECK(ret);
                        Message tgnMsg;
                        tgnMsg.type = MESSAGE_TYPE::TGN;
                        tgnMsg.msg.TGN.nodeID = node->getNodeID();
                        tgnMsg.msg.TGN.LRowID = RowID;
                        tgnMsg.msg.TGN.PRowID = RowID;
                        tgnMsg.msg.TGN.tableID = table->getTableID();
                        // node->getNodeQueue(node->extentWhichNode(RowID / ROWS_PER_EXTENT))->enqueue(msg);
                        MailToken tgnToken = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), tgnMsg);
                        // 告知后等待回复
                        //  incoming.dequeue(msg);
                        node->receieveMessageWithRetry(
                            tgnToken, MAX_WAIT_TIME_MS, &tgnMsg, tgnMsg,
                            node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)));
                        hasSendTGN = true;
                        //后续可能增加链路状态检查，在本循环中链路状态发生了改变，需要重新发起请求
                        // 其余超时情况下，链路状态未发生改变，不需要重新发起请求
                        if(false){
                            detectedRDMADown = true;
                            break;
                        }
                        break;
                    }
                }
                if(hasSendTGN && detectedRDMADown){
                    msg.type = MESSAGE_TYPE::TRX;
                    msg.msg.TRX.newRowID = localPhyRowID;
                    msg.msg.TRX.nodeID = node->getNodeID();
                    msg.msg.TRX.LRowID = RowID;
                    msg.msg.TRX.PRowID = INVALID_ROWID;
                    msg.msg.TRX.seq = -1;
                    msg.msg.TRX.preRXSeq = -1;
                    msg.msg.TRX.tableID = table->getTableID();
                    if(tx) msg.msg.TRX.CSN = tx->GetSnapshot(); //本地事务的最小快照
                    else msg.msg.TRX.CSN = 0;
                    DCHECK( msg.msg.TRX.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRX.CSN == 0);
                    token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
                    DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;
                    node->receieveMessage(token, MAX_WAIT_TIME_MS, &msg);
                    // node->receieveMessageWithRetry(
                    //         token, MAX_WAIT_TIME_MS, &msg, msg,
                    //         node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)));
                    hasSendTGN = false;
                    detectedRDMADown =false;
                }else if (hasSendTGN && !detectedRDMADown){
                    //这种情况下，链路状态未发生改变，不需要重新发起请求
                    //后续处理逻辑需要TRX的回复 仍然需要无限长等待时间
                    node->receieveMessage(token, INFINTE_TIME, &msg);
                    hasSendTGN = false;
                }
            }
            if (msg.type == MESSAGE_TYPE::TRRC) {
                if (msg.msg.TRRC.confirmed == 1) {
                    // Home即是Master，确认了加锁请求
                    // 在本地记录加锁结果
                    row->seq = 0;
                    // row->items.push_back(LockItem(node->getNodeID(), NodeStat::X_LOCK));
                    row->lockItems.set(node->getNodeID());
                    row->isX = true;
                    // 记录数据指针
                    // row->data = std::shared_ptr<uint8_t>(new uint8_t[msg.msg.TRRC.dataSize]);
                    // row->dataSize = msg.msg.TRRC.dataSize;
                    uint8_t *nvmAddr = (uint8_t *)table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(
                        localPhyRowID, true);
                    /*result.data = std::shared_ptr<uint8_t>(nvmAddr,[](uint8_t* p){
                        DLOG(INFO) << "释放NVM内存：" << std::showbase << std::hex << (uint64_t)p << std::endl;
                        // delete p;
                    });*/
                    result.data=nvmAddr;
                    // std::shared_ptr<uint8_t> dataPtr(
                    //     (uint8_t*)result.data, 
                    //     [](uint8_t* p) {
                    //         DLOG(INFO) << "释放NVM内存：" << std::showbase << std::hex << (uint64_t)p << std::endl;
                    //         // 这里可以释放内存或者执行其他清理操作
                    //         // delete[] p;  // 根据你的内存分配方式（如 new[]）来释放内存
                    //     }
                    // );
                    result.dataSize = msg.msg.TRRC.dataSize;
                    memcpy(result.data, msg.msg.TRRC.data, result.dataSize);
                    result.success = true;
                    result.dataPos = DATA_POS::LOCAL;
                    result.MasterNodeID = node->getNodeID();
                    // DEBUG_PRINT("拿到了%d表的%d的数据\n",table->getTableID(),PRowID);

                    if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {
                        // 自己原本就是Home
                        if (localPhyRowID == RowID)
                            table->deleteTmpMasterMap(RowID);
                        else
                            table->registerTmpMasterMap(RowID, localPhyRowID);
      
                        DCHECK(node->extentWhichNode(table->getTableID(), table->whichExtent(localPhyRowID
                                                     )) == node->getNodeID());

                    } else {
                        table->registerTmpMasterMap(RowID, localPhyRowID);
                
                        DCHECK(node->extentWhichNode(table->getTableID(), table->whichExtent(localPhyRowID
                                                     )) == node->getNodeID());
                    }

                    // DCHECK(table->registierRowIDXToExtentItem(localPhyRowID, row));
                    auto ret = table->registierRowIDXToExtentItem(localPhyRowID, row);
                    DCHECK(ret);
                    table->invalidReqInfo(localPhyRowID);
                    NVMDB::isFromRemote = true;
                    updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                } else {
                    // Home即是Master，拒绝了加锁请求，即响应了我们的放弃锁的请求
                    // 可能有节点已经在我这儿等着排队了，需要做善后处理

                    // 如果Home同时是Master，请求者是不知道序列号的，但是在后续的处理中如果要向Home发消息，需要知道序列号
                    // 所以由Master返回一个序列号，让请求者记录下来
                    seq = msg.msg.TRRC.seq;
                    preRXSeq = msg.msg.TRRC.preRXSeq;
                    homeIsMaster = true;

                    // 没有成功加上锁，应该放掉ExtentS锁
                    table->releaseExtentIDLockS(table->whichExtent(localPhyRowID));
                    goto ROLLBACK;
                }

                // 好像不需要做什么了？
            } else if (msg.type == MESSAGE_TYPE::TRRM) {
                table->unblockAllGiveUpReq(localPhyRowID);
                // 前置节点拒绝了放弃请求，这是因为等待链发生了变化，重新等待
                if (msg.msg.TRRM.confirmed == 0) {
                    PRowID = msg.msg.TRRM.PhyRowID;
                    seq = msg.msg.TRRM.seq;
                    preRXSeq = msg.msg.TRRM.preRXSeq;
                    DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                    goto X_RESTART_WITH_MASTER;
                }
                if (msg.msg.TRRM.seq == -1) {
                    goto X_RESTART_WITH_HOME;
                } else {
                    PRowID = msg.msg.TRRM.PhyRowID;
                    seq = msg.msg.TRRM.seq;
                    preRXSeq = msg.msg.TRRM.preRXSeq;
                    DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                    goto X_RESTART_WITH_MASTER;
                }
            } 
            else if(msg.type == MESSAGE_TYPE::TRRF){
                // 如果本地节点是Home不可能进这块，如果远程节点是Home说明没有收到TRRP而直接收到了TRRF，说明Master节点发生了迁移
                // 不断查询迁移是否完成
                while(!HashCircleStatus::getInstance()->isDone()){
                    std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                }
                // 迁移已经完成，由于已经查询过home，序列号已更新，且能确定rowID未发生变化，直接将Home当作Master重试
                PRowID = RowID;
                seq = msg.msg.TRRF.seq;
                preRXSeq = msg.msg.TRRF.preRXSeq;
                goto X_RESTART_WITH_MASTER;
            }
            else {
                // TRRP 或 Empty
                DCHECK(msg.type == MESSAGE_TYPE::TRRP || msg.type == MESSAGE_TYPE::Empty);
                if (msg.type == MESSAGE_TYPE::TRRP) {
                    seq = msg.msg.TRRP.seq;
                    preRXSeq = msg.msg.TRRP.preRXSeq;
                    PRowID = msg.msg.TRRP.PhyRowID;
                    DLOG(INFO) << "Line " << __LINE__ << "接受到TRRP消息，PRowID" << PRowID << ", seq被更新为: " << seq;
                }
            X_RESTART_WITH_MASTER:
                // PRowID = -1意味着自己是Home也是Master，而之前判断过自己是Master的情况，对同一RowID的加锁应该是
                // 单线程，所以也不会出现当前线程在申请X锁，但被另一个线程抢先申请到了X锁的情况

                // 当重启后临时映射表失效，需要支持在此处发现本地加锁的情况
                if(!(PRowID != INVALID_ROWID &&
                       node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) != node->getNodeID())){
                        if(PRowID == INVALID_ROWID) PRowID = RowID;
                        row->valid = true;
                        rowLock.unlock();
                        goto X_LOCAL;
                }

                // 向新Master发消息
                msg.type = MESSAGE_TYPE::TRX;
                msg.msg.TRX.nodeID = node->getNodeID();
                msg.msg.TRX.newRowID = localPhyRowID;
                msg.msg.TRX.PRowID = PRowID;
                msg.msg.TRX.LRowID = RowID;
                msg.msg.TRX.seq = seq;
                msg.msg.TRX.preRXSeq = preRXSeq;
                msg.msg.TRX.tableID = table->getTableID();
                if(tx) msg.msg.TRX.CSN = tx->GetSnapshot(); //本地事务的最小快照
                else msg.msg.TRX.CSN = 0;
                DCHECK( msg.msg.TRX.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRX.CSN == 0);
                // node->getNodeQueue(node->extentWhichNode(PRowID / ROWS_PER_EXTENT))->enqueue(msg);
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), msg);
                DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;

            X_WAIT_AGAIN:
                waitTime = 0;
                bool hasSendTGN = false;
                bool detectedRDMADown = false;
                while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                    // 如果是超时退出，累加计时
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // 超过了最大等待时间，告知放弃锁
                        // 告知之前要确保不能有后置节点同时想放弃
                        // DCHECK(table->blockAllGiveUpReq(localPhyRowID));
                        auto ret = table->blockAllGiveUpReq(localPhyRowID);
                        DCHECK(ret);

                        // TGN的消息不需要回复 仅临时发送，不要破坏上次的TRX内容
                        Message tmp_msg;
                        tmp_msg.type = MESSAGE_TYPE::TGN;
                        tmp_msg.msg.TGN.nodeID = node->getNodeID();
                        tmp_msg.msg.TGN.LRowID = RowID;
                        tmp_msg.msg.TGN.PRowID = PRowID;
                        tmp_msg.msg.TGN.tableID = table->getTableID();
                        // node->getNodeQueue(node->extentWhichNode(PRowID / ROWS_PER_EXTENT))->enqueue(msg);
                        MailToken tgnToken = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), tmp_msg);
                        // 告知后等待回复
                        //  incoming.dequeue(msg);
                        //note 此处receieveMessageWithRetry仅用于发送TGN消息，并接收CFR消息 确认该消息已发送成功
                        // 之后会再次发送TRX消息 以获取TRRC请求
                        node->receieveMessageWithRetry(
                            tgnToken, MAX_WAIT_TIME_MS, &tmp_msg, tmp_msg,
                            node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)));
                        hasSendTGN = true;
                        if(false){
                            detectedRDMADown = true;
                            break;
                        }
                        break;
                    }
                }
                if(hasSendTGN && detectedRDMADown){
                    //note 此间msg并未发生改变 可以直接发送 但考虑while循环有一次标准的receieveMessage使用了msg作为response接收此处再重新填充
                    msg.type = MESSAGE_TYPE::TRX;
                    msg.msg.TRX.nodeID = node->getNodeID();
                    msg.msg.TRX.newRowID = localPhyRowID;
                    msg.msg.TRX.PRowID = PRowID;
                    msg.msg.TRX.LRowID = RowID;
                    msg.msg.TRX.seq = seq;
                    msg.msg.TRX.preRXSeq = preRXSeq;
                    msg.msg.TRX.tableID = table->getTableID();
                    if(tx) msg.msg.TRX.CSN = tx->GetSnapshot(); //本地事务的最小快照
                    else msg.msg.TRX.CSN = 0;
                    DCHECK( msg.msg.TRX.CSN > NVMDB::INVALID_CSN ||  msg.msg.TRX.CSN == 0);
                    token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), msg);
                    DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;
                    // note 重新发送TRX消息后需要重新等待 此等待中若超时会重建连接再次发送TRX消息
                    node->receieveMessage(token, MAX_WAIT_TIME_MS, &msg);
                    // node->receieveMessageWithRetry(
                    //         token, MAX_WAIT_TIME_MS, &msg, msg,
                    //         node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)));
                    hasSendTGN = false;
                    detectedRDMADown =false;
                }else if (hasSendTGN && !detectedRDMADown){
                    //这种情况下，链路状态未发生改变，不需要重新发起请求
                    //后续处理逻辑需要TRX的回复 仍然需要无限长等待时间
                    node->receieveMessage(token, INFINTE_TIME, &msg);
                    hasSendTGN = false;
                }

                if (msg.type == MESSAGE_TYPE::TRRM) {
                    // 前置节点拒绝了放弃请求，这是因为等待链发生了变化，重新等待
                    table->unblockAllGiveUpReq(localPhyRowID);
                    if (msg.msg.TRRM.confirmed == 0) {
                        PRowID = msg.msg.TRRM.PhyRowID;
                        seq = msg.msg.TRRM.seq;
                        preRXSeq = msg.msg.TRRM.preRXSeq;
                        DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                        goto X_RESTART_WITH_MASTER;
                    }
                    if (msg.msg.TRRM.seq == -1) {
                        goto X_RESTART_WITH_HOME;
                    } else {
                        PRowID = msg.msg.TRRM.PhyRowID;
                        seq = msg.msg.TRRM.seq;
                        preRXSeq = msg.msg.TRRM.preRXSeq;
                        DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                        goto X_RESTART_WITH_MASTER;
                    }
                }
                else if(msg.type == MESSAGE_TYPE::TRRF){
                    // 一定是远程Master回复的消息，等待迁移完成直接重新向由哈希环确定的新Master发消息即可
                    while(!HashCircleStatus::getInstance()->isDone()){
                        std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                    }
                    goto X_RESTART_WITH_MASTER;
                }
                DCHECK(msg.type == MESSAGE_TYPE::TRRC);
                if (msg.msg.TRRC.confirmed == 1) {
                    // 在本地记录加锁结果
                    row->seq = 0;
                    row->lockItems.set(node->getNodeID());
                    row->isX = true;

                    uint8_t *nvmAddr = (uint8_t *)table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(
                        localPhyRowID, true);
                    result.data=nvmAddr;

                    result.dataSize = msg.msg.TRRC.dataSize;
                    memcpy(result.data, msg.msg.TRRC.data, result.dataSize);
                    result.success = true;
                    result.dataPos = DATA_POS::LOCAL;
                    result.MasterNodeID = node->getNodeID();
                    // DEBUG_PRINT("拿到了%d表的%d的数据\n",table->getTableID(),PRowID);
                    if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {
                        // 自己原本就是Home
                        if (localPhyRowID == RowID)
                            table->deleteTmpMasterMap(RowID);
                        else
                            table->registerTmpMasterMap(RowID, localPhyRowID);
                
                            DCHECK(node->extentWhichNode(table->getTableID(), table->whichExtent(localPhyRowID
                                                     )) == node->getNodeID());
                    } else {
                        table->registerTmpMasterMap(RowID, localPhyRowID);

                        DCHECK(node->extentWhichNode(table->getTableID(), table->whichExtent(localPhyRowID
                                                     )) == node->getNodeID());
                    }
                    // DCHECK(table->registierRowIDXToExtentItem(localPhyRowID, row));
                    auto ret = table->registierRowIDXToExtentItem(localPhyRowID, row);
                    DCHECK(ret);
                    table->invalidReqInfo(localPhyRowID);
                    NVMDB::isFromRemote = true;
                    updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                } else {
                    // Master拒绝了加锁请求，即响应了我们的放弃锁的请求
                    // 可能有节点已经在我这儿等着排队了，需要做善后处理

                    // 这里只是Master，请求者知道序列号，无需再由Master返回
                    //  seq = msg.msg.TRRC.seq;
                    homeIsMaster = false;
                    // 没有成功加上锁，应该放掉ExtentS锁
                    table->releaseExtentIDLockS(table->whichExtent(localPhyRowID));
                    goto ROLLBACK;
                }

                // 好像也不需要做什么了？
            }
            // 临时记录下logical-->Phy的映射
            // table->registerTmpLogical2PhyRowID(RowID, localPhyRowID);

            // 放锁
            //            delete rowLock;
            // DEBUG_PRINT("节点%d拿到了RowID为%d的X锁，在本地的%d\n", node->getNodeID(), RowID, localPhyRowID);
            // LOG(INFO) << "拿到了节点X锁!";
        }
        // checkMAndLockExtent = std::chrono::duration_cast<std::chrono::microseconds>(t1 - start);
        // getLockRow = std::chrono::duration_cast<std::chrono::microseconds>(t2 - t1);
        // checkSLock = std::chrono::duration_cast<std::chrono::microseconds>(t3 - t2);
        // waitSLock = std::chrono::duration_cast<std::chrono::microseconds>(t4 - t3);
        // checkResult = std::chrono::duration_cast<std::chrono::microseconds>(t5 - t4);
        // DEBUG_PRINT("判断Master及获取Extent锁耗时%ld微秒，锁定获取锁表行耗时%ld微秒，检查冲突并发送无效消息耗时%ld微秒，等待冲突解决耗时%ld微秒，检查结果并注册锁表耗时%ld微秒\n",
        //     checkMAndLockExtent.count(), getLockRow.count(), checkSLock.count(), waitSLock.count(), checkResult.count());
        // LOG(INFO) << "判断Master及获取Extent锁耗时" << checkMAndLockExtent.count() << "微秒，锁定获取锁表行耗时" << getLockRow.count() << 
        //     "微秒，检查冲突并发送无效消息耗时" << checkSLock.count() << "微秒，等待冲突解决耗时" << waitSLock.count() << "微秒，检查结果并注册锁表耗时" <<
        //     checkResult.count() << "微秒\n";
        return result;
    ROLLBACK: //回滚的时候
        auto reqInWait = table->getReqInfo(localPhyRowID);
        if (reqInWait->hasX) {
            // 已经有X请求到来了，只需要等待所有在途请求过来
            // DEBUG_PRINT("节点%d: 等待在途请求\n", node->getNodeID());
            DCHECK(reqInWait->count <= reqInWait->finalSeq + 1);
            while (reqInWait->count < reqInWait->finalSeq + 1) {
                std::this_thread::yield();
            }
            // 等待所有在途请求过来后，向它们通报
            bool exp = false;
            for (auto &item : reqInWait->flagsOfRequesters) {
                item->seq += seq; // 更新了seq
                item->preRXSeq = preRXSeq; //Master分配给我的preRXseq
                if (item->isRX)
                    preRXSeq = item->seq; // 将前置序号修改为重置后的序列号
                item->previousPhyRowID = homeIsMaster ? RowID : PRowID;
                // DCHECK(item->rejectAllRequests.compare_exchange_strong(exp, true));
                auto ret = item->rejectAllRequests.compare_exchange_strong(exp, true);
                DCHECK(ret);
            }
            // 等待所有的处理线程检测到标志位并完成拒绝请求者的处理
            while (reqInWait->count > 0) {
                std::this_thread::yield();
            }
            // table->getLockTable()->removeRow(localPhyRowID, std::move(rowLock));
            row->valid = false;
        } else {
            // 当前还没有收到X请求，需要向Home告知
            int finalSeq;
            ThreadSafeQueue<Message> incoming;
            Message msg;
            msg.type = MESSAGE_TYPE::TMR;
            msg.msg.TMR.incoming = &incoming;
            msg.msg.TMR.localPhyRowID = localPhyRowID;
            msg.msg.TMR.rowID = RowID;
            msg.msg.TMR.seq = seq;
            msg.msg.TMR.preRXSeq = preRXSeq;
            msg.msg.TMR.previousPhyRowID = homeIsMaster ? RowID : PRowID;
            msg.msg.TMR.tableID = table->getTableID();
            if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) != node->getNodeID()) {
                // Home不是自己，向Home发消息

                // node->getNodeQueue(node->extentWhichNode(RowID / ROWS_PER_EXTENT))->enqueue(msg);
                // incoming.dequeue(msg);
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
                node->receieveMessageWithRetry(token, MAX_WAIT_TIME_MS, &msg, msg,
                                      node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)));
                DCHECK(msg.type == MESSAGE_TYPE::TMRR);
                finalSeq = msg.msg.TMRR.finalSeq;
            } else {
                // 自己就是Home，绕过远程通信
                //  std::unique_ptr<std::unique_lock<std::mutex> > lock;
                NVMDB::PRowIdAndVersion result;
                auto ret = table->getMap()->nvm_rollbackPhyRowID(msg.msg.TMR.rowID, msg.msg.TMR.localPhyRowID,
                                                                 msg.msg.TMR.previousPhyRowID, result);
                int seq = msg.msg.TMR.seq;
                int preRXSeq = msg.msg.TMR.preRXSeq;
                if (ret == 1) {
                    // node->getAndSetSeq(msg.msg.TMR.rowID, seq, std::move(lock));
                    // DCHECK(table->optim_getAndSetSeq(msg.msg.TMR.rowID, seq, result));
                    auto ret = table->optim_getAndSetSeq(msg.msg.TMR.rowID, seq, preRXSeq, result);
                    DCHECK(ret);
                    finalSeq = seq - 1;
                } else {
                    finalSeq = -2;
                }
            }
            if (finalSeq != -2) {
                while (reqInWait->count < finalSeq + 1) {
                    std::this_thread::yield();
                }
                // 等待所有在途请求过来后，向它们通报
                bool exp = false;
                for (auto &item : reqInWait->flagsOfRequesters) {
                    // 从新向Home节点请求
                    item->seq = -1;
                    // DCHECK(item->rejectAllRequests.compare_exchange_strong(exp, true));
                    auto ret = item->rejectAllRequests.compare_exchange_strong(exp, true);
                    DCHECK(ret);
                }
                // 等待所有的处理线程检测到标志位并完成拒绝请求者的处理
                while (reqInWait->count > 0) {
                    std::this_thread::yield();
                }
            } else {
                // 进这里说明Home那块记录的Master已经不是自己了，自己只要等待X请求过来就可以知道总请求数量
                while (!reqInWait->hasX)
                    std::this_thread::yield();
                // X请求已经来了，继续等待可能在途的其他请求
                while (reqInWait->count < reqInWait->finalSeq + 1) {
                    std::this_thread::yield();
                }
                // 等待所有在途请求过来后，向它们通报
                bool exp = false;
                for (auto &item : reqInWait->flagsOfRequesters) {
                    item->seq += seq;
                    item->previousPhyRowID = homeIsMaster ? RowID : PRowID;
                    // DCHECK(item->rejectAllRequests.compare_exchange_strong(exp, true));
                    auto ret = item->rejectAllRequests.compare_exchange_strong(exp, true);
                    DCHECK(ret);
                }
                // 等待所有的处理线程检测到标志位并完成拒绝请求者的处理
                while (reqInWait->count > 0) {
                    std::this_thread::yield();
                }
            }
            // table->getLockTable()->removeRow(localPhyRowID, std::move(rowLock));
            row->valid = false;
        }
        // 删除用于存储请求信息的ReqInfo
        table->delReqInfo(localPhyRowID);
        // 释放预分配的PhyRowID
        table->freePhyRowID(localPhyRowID);
        revertAcquire(state, Agent::lockRow->agentLockRow);
        return NodeLockResult {false, nullptr, 0, INVALID_ROWID, DATA_POS::UNDEFINED};
    }
}

// 本地和远端都直接写入NVM中 
NodeLockResult Agent::AcquireNodeLockWithDataWrite(NVMDB::RowId RowID, Lock_State state, NVMDB::Transaction *tx, NodeLockReq *ReqDataptr){

    auto isMaster = [&](NVMDB::RowId &PRowID) {
        if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {

            auto ret = table->checkTmpMasterMap(RowID);
            if (ret != -1)  // 自己是Home，临时映射表有映射项，进一步检查映射项中的PRowID是不是本地节点的
            {
                if (node->extentWhichNode(table->getTableID(), table->whichExtent(ret)) != node->getNodeID()) {
                    // 本地节点是Home不是Master
                    return false;
                }
                // 有映射项，映射项中PRowID属于本节点，但不是最初的逻辑RowID；本地加锁
                else {
                    PRowID = ret;
                    return true;
                }
            }
            // 没有映射项，本地节点就是Master，本地加锁
            else {
                PRowID = RowID;
                return true;
            }
        } else {
            // Home是远程节点，检查临时映射表，确定本节点是不是Master
            auto ret = table->checkTmpMasterMap(RowID);
            if (ret == -1)  // 本地节点不是Master
                return false;

            // 本地加锁
            else {
                PRowID = ret;
                return true;
            }
        }
    };

    // 远端加上X锁，本地不保留锁信息，返回结果将锁Node_NO
    // 使用的临时变量
    NodeLockResult result{false, nullptr, 0, 0xFFFFFFFF, DATA_POS::UNDEFINED};
    // 锁表锁
    auto row = Agent::lockRow;
    LightLock rowLock(row->mtx, false);
    // 到达Master的序列号
    int seq;
    int preRXSeq;
    // 回滚找到物理ProwID
    bool homeIsMaster = false;
    // 暂存物理ProwID
    NVMDB::RowId PRowID;
    // 分配的RowID（现在远端写不涉及分配新rowid）可以用来告知Home节点为远端写
    NVMDB::RowId localPhyRowID = NVMDB::InvalidRowId;
    // 用于发送消息
    
    RESTART:
    // 首先判断本节点是否为Master，走本地还是远端处理
    if (isMaster(PRowID)) {
        RX_LOCAL:
        // 是Master
        // 尝试加Extent锁
        bool isEvicted;
        if (!table->tryExtentIDLockS(table->whichExtent(PRowID), isEvicted)) {
            if(isEvicted){
                // Extent上锁失败，遇到了落盘，需要等待Extent锁释放
                std::this_thread::yield();
                goto RESTART;
            }
            else{
                // 遇到了迁移的情况，迁移后本节点可能不再是Master，需要重新定位
                // 直到此处的代码没有对任何数据做修改，直接等待迁移完成后重新开始
                while(!HashCircleStatus::getInstance()->isDone()){
                    std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                }
                // 迁移后会更新更新映射表项
                goto RESTART;
            }
        }
        // LOG(INFO) << "getLockTable()->getOrInsertRow is called!";
        
        // 对本地锁表数据修改
        rowLock.lock();
        // if (table->getLockTable()->getOrInsertRow(PRowID, rowLock, row) != 0) {
        // 检查本地锁表是否有效
        // 进到这里表示当前节点有锁表（是Master）且成功锁住了锁表，阻塞了消息处理线程的加锁过程
        if (!row->valid) {
            NVMDB::RowId tmp;
            if (!isMaster(tmp)) {
                // table->getLockTable()->removeRow(PRowID, std::move(rowLock));
                table->releaseExtentIDLockS(table->whichExtent(PRowID));
                goto RESTART;
            }
            row->valid = true;
        }
        //DCHECK(row->valid);

        // Master节点申请RX锁此时本地线程没有X锁以及没有RX锁状态由外部保证（本质上互斥Node_S）/ 远端可能存在RX
        // DCHECK(!checkConflictForS(row));
        if(checkConflictForX(row)){
            // 如果有还未释放的S锁，依次向它们发起释放请求
            Message msg;
            msg.type = MESSAGE_TYPE::TIR;
            msg.msg.TIR.LRowID = RowID;
            msg.msg.TIR.tableID = table->getTableID();

            // 记录我正在等待多少SOwner回复
            int remainedSOwner = 0;
            std::vector<MailToken> tokens;
            for (int i = 0; i < MAX_NODES; ++i) {
                if (row->lockItems.test(i)) {
                    // 检查状态，对于已经发送解锁请求的不能重复发送

                    // 虽然自己申请X锁时一定是已经释放了S锁，但释放锁的动作并没有主动修改锁表，所以还要检查一下
                    if (i == node->getNodeID()) {
                        //Logger::instance().log("本地释放S锁 RowID:",RowID," table:",table->getTableID(),"--NodeLockRX--");
                        // 已保证本地的线程都处理完成，直接交由锁代理修改并且能进入这里远端线程也许等待处理结束
                        //auto ret = table->getAgent()->handleTIR(RowID, PRowID);
                        //Logger::instance().log("本地释放S锁成功 RowID:",RowID," table:",table->getTableID(),"--NodeLockRX--");
                        row->lockItems.reset(i);
                    } else {
                        // node->getNodeQueue(it->nodeID)->enqueue(msg);
                        tokens.push_back(node->sendMessage(i, msg));
                        // 更改锁表中的状态
                        row->lockItems.reset(i);
                        row->locksWaitForRelease.set(i);
                        ++remainedSOwner;
                    }
                }
            }
            // 所有请求解锁消息已发送，等待回复
            int waitTime = 0;
            bool waitingForSOwner = true;

            while (remainedSOwner > 0) {
                auto token = tokens.begin();
                while (!node->receieveMessage(*token, WAIT_TIME_MS, &msg)) {
                    // waitingForSOwner为true表示还在等待所有SOwner的回复，为false表示我已决定放弃锁，
                    // 不需要再等待所有人回复，也就不再需要计时，直接继续等待，和一直阻塞等待消息一样
                    if (!waitingForSOwner)
                        continue;
                    // 如果是超时退出，累加计时
                    waitTime += WAIT_TIME_MS;
                    if (waitTime >= MAX_WAIT_TIME_MS) {
                        // 超过了最大等待时间，告知放弃锁
                        // 这个告知相当于“撤回”无效请求，但能否撤回成功要看对方的TIR处理过程
                        msg.type = MESSAGE_TYPE::TGN;
                        msg.msg.TGN.nodeID = -1;
                        msg.msg.TGN.LRowID = RowID;
                        msg.msg.TGN.PRowID = PRowID;
                        msg.msg.TGN.tableID = table->getTableID();

                        // 此时锁表中的持有者应该都被发送了无效请求
                        DCHECK(row->lockItems.count() == 0);
                        for (int i = 0; i < MAX_NODES; ++i) {
                            // node->getNodeQueue(it->nodeID)->enqueue(msg);
                            if(row->locksWaitForRelease.test(i))
                                node->sendMessage(i, msg);
                        }
                        waitingForSOwner = false;
                    }
                }
                if (msg.type == MESSAGE_TYPE::TIRA) {
                    // 节点确定了释放锁;
                    row->locksWaitForRelease.reset(msg.msg.TIRA.nodeID);
                    if(row->isX){ // 远端RX锁
                        table->deleteRowIDXFromExtentItem(row->rowID);
                        table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                        row->isX = false;
                    }
                    --remainedSOwner;
                    tokens.erase(token);
                } else {
                    // 对方拒绝释放锁，但这个拒绝是我自己要求的，可以看作是对我放弃告知的回复
                    DCHECK(msg.type == MESSAGE_TYPE::TIRR);
                    auto ret = row->locksWaitForRelease.test(msg.msg.TIRR.nodeID);
                    DCHECK(ret);
                    row->locksWaitForRelease.reset(msg.msg.TIRR.nodeID);
                    row->lockItems.set(msg.msg.TIRR.nodeID);
                    --remainedSOwner;
                    tokens.erase(token);
                }
            }
        }
        
        if (!checkConflictForX(row)) {
            // 冲突解决，即所有S锁都放掉了，可以正常上锁
            row->lockItems.set(node->getNodeID());
            // 表示冲突 让远端节点等待本地释放RX锁作为Master证明有X
            row->isX = true;
            // 记录物理RowID
            row->rowID = PRowID;
            // 记录数据指针
            result.success = true;
            char *data = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(PRowID, true);
            DCHECK(data);
           
            result.data=reinterpret_cast<uint8_t*>(data);
            // std::shared_ptr<uint8_t> dataPtr(
      
            result.dataSize = table->getNVMTupleLen();
            result.dataPos = DATA_POS::LOCAL;
            result.MasterNodeID = node->getNodeID();
            // 将数据直接写入NVM中
            // errno_t ret = memcpy_s(data, ReqDataptr->dataSize, ReqDataptr->data, ReqDataptr->dataSize);
            // DCHECK(ret);
            // 加RX锁不保留锁信息
            // 作为远端也是需要删除的，如果是本地就需要保留/会对误操作 现在不考虑落盘
            auto it = table->registierRowIDXToExtentItem(PRowID, row);
            DCHECK(it);
            NVMDB::isFromRemote = false;
            // 其实这里就应该修改本地锁代理的元数据，保证加锁的生命周期来完成了修改
            updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
        } else {
            // 虽然我X加锁失败了，但我还是Master，所以可以正确处理排在我后面的加锁请求
            table->releaseExtentIDLockS(table->whichExtent(row->rowID));
            revertAcquire(state, Agent::lockRow->agentLockRow);
        }
        // 加完RX锁，不释放ExtentX锁
    } else {
    RX_RESTART_WITH_HOME:

        MailToken token;
        // 本节点不作为Master所以不需要处理后续的回滚
        // table->createReqInfo(localPhyRowID);
        rowLock.lock();

        Message msg;
        if (node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)) == node->getNodeID()) {
            // 自己是Home，绕过远程通信
            // 获取到ProwID 并申请到Seq
            NVMDB::PRowIdAndVersion result;
            // 获取到真实的RowID, 采用S方式
            PRowID = table->getMap()->nvm_findIDForS(RowID, result);
            if (PRowID == -1)
                PRowID = RowID;
            // 记录物理RowID 放X锁使用
            row->rowID = PRowID;
            DLOG(INFO) << "Line " << __LINE__ << "当前节点是HOME，在optim_getAndResetSeq前,seq:" << seq
                        << ": PRowID: " << PRowID;
            auto ret = table->optim_getSeqAndUpdatePreRX(RowID, seq, preRXSeq, result);
            DCHECK(ret);
            DLOG(INFO) << "Line " << __LINE__ << "当前节点是HOME，在optim_getAndResetSeq后,seq:" << seq
                        << ": PRowID: " << PRowID;
        } else {

            msg.type = MESSAGE_TYPE::TRRX;
            msg.msg.TRRX.request.newRowID = INVALID_ROWID; // 向home请求不再更新映射表
            msg.msg.TRRX.request.nodeID = node->getNodeID();
            msg.msg.TRRX.request.LRowID = RowID;
            msg.msg.TRRX.request.PRowID = INVALID_ROWID;
            msg.msg.TRRX.request.seq = -1;
            msg.msg.TRRX.request.preRXSeq = -1;
            msg.msg.TRRX.request.tableID = table->getTableID();
            if(tx) msg.msg.TRRX.request.CSN = tx->GetSnapshot(); //本地事务的最小快照
            else msg.msg.TRRX.request.CSN = 0;
            DCHECK( msg.msg.TRRX.request.CSN > NVMDB::INVALID_CSN || msg.msg.TRRX.request.CSN == 0);
            // 发消息给Home
            token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
            DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;
            int waitTime = 0;
            bool hasSendTGN = false;
            bool detectedRDMADown = false;
            while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                // 如果是超时退出，累加计时
                waitTime += WAIT_TIME_MS;
                if (waitTime >= MAX_WAIT_TIME_MS) {
                    // 超过了最大等待时间，告知放弃锁
                    // 告知之前要确保不能有后置节点同时想放弃
                    // DCHECK(table->blockAllGiveUpReq(localPhyRowID));
                    auto ret = table->blockAllGiveUpReq(localPhyRowID);
                    DCHECK(ret);
                    Message tgnMsg;
                    tgnMsg.type = MESSAGE_TYPE::TGN;
                    tgnMsg.msg.TGN.nodeID = node->getNodeID();
                    tgnMsg.msg.TGN.LRowID = RowID;
                    tgnMsg.msg.TGN.PRowID = RowID;
                    tgnMsg.msg.TGN.tableID = table->getTableID();

                    // node->getNodeQueue(node->extentWhichNode(RowID / ROWS_PER_EXTENT))->enqueue(msg);
                    MailToken tgnToken = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), tgnMsg);
                    // 告知后等待回复
                    //  incoming.dequeue(msg);
                    node->receieveMessageWithRetry(
                        tgnToken, MAX_WAIT_TIME_MS, &tgnMsg, tgnMsg,
                        node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)));
                    hasSendTGN = true;
                    //后续可能增加链路状态检查，在本循环中链路状态发生了改变，需要重新发起请求
                    // 其余超时情况下，链路状态未发生改变，不需要重新发起请求
                    if(false){
                        detectedRDMADown = true;
                        break;
                    }
                    break;
                }
            }
            if(hasSendTGN && detectedRDMADown){
                msg.type = MESSAGE_TYPE::TRRX;
                msg.msg.TRRX.request.newRowID = INVALID_ROWID; // 向home请求不再更新映射表
                msg.msg.TRRX.request.nodeID = node->getNodeID();
                msg.msg.TRRX.request.LRowID = RowID;
                msg.msg.TRRX.request.PRowID = INVALID_ROWID;
                msg.msg.TRRX.request.seq = -1;
                msg.msg.TRRX.request.preRXSeq = -1;
                msg.msg.TRRX.request.tableID = table->getTableID();
                if(tx) msg.msg.TRRX.request.CSN = tx->GetSnapshot(); //本地事务的最小快照
                else msg.msg.TRRX.request.CSN = 0;
                DCHECK( msg.msg.TRRX.request.CSN > NVMDB::INVALID_CSN || msg.msg.TRRX.request.CSN == 0);
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(RowID)), msg);
                DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRRX.request.seq;
                node->receieveMessage(token, MAX_WAIT_TIME_MS, &msg);
                hasSendTGN = false;
                detectedRDMADown =false;
            }else if (hasSendTGN && !detectedRDMADown){
                //这种情况下，链路状态未发生改变，不需要重新发起请求
                //后续处理逻辑需要TRX的回复 仍然需要无限长等待时间
                node->receieveMessage(token, INFINTE_TIME, &msg);
                hasSendTGN = false;
            }
        }
        
        // 第一轮收到的回复消息
        if (msg.type == MESSAGE_TYPE::TRRC) {
            if (msg.msg.TRRC.confirmed == 1) {
                // Home即是Master，确认了加锁请求
                // 在本地记录加锁结果
                row->seq = 0;
                // 无需记录到本地锁表上
                // row->lockItems.set(node->getNodeID());
                // 本地不是Master,区分是S还是RX
                row->isX = true;
                Agent::lockRow->rowID=RowID;
                // 记录数据指针(NVMTuple), 将数据分配一块内存暂存数据
                uint8_t* ptr = new uint8_t[msg.msg.TRRC.dataSize];
                memcpy(ptr, msg.msg.TRRC.data, msg.msg.TRRC.dataSize);
                result.data= ptr;
                result.dataSize = msg.msg.TRRC.dataSize;
                result.success = true;
                result.dataPos = DATA_POS::REMOTE;
                result.MasterNodeID = msg.msg.TRRC.MasterNodeID;
                // 其实这里就应该修改本地锁代理的元数据，保证加锁的生命周期来完成了修改
                updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                NVMDB::isFromRemote = true;
            } else {
                // 即便回滚也当是完成无需处理
                revertAcquire(state, Agent::lockRow->agentLockRow);
            }
        } else if (msg.type == MESSAGE_TYPE::TRRM) {
            // 前置节点拒绝了放弃请求，这是因为等待链发生了变化，重新等待
            if (msg.msg.TRRM.confirmed == 0) {
                PRowID = msg.msg.TRRM.PhyRowID;
                seq = msg.msg.TRRM.seq;
                preRXSeq = msg.msg.TRRM.preRXSeq;
                DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                goto RX_RESTART_WITH_MASTER;
            }
            if (msg.msg.TRRM.seq == -1) {
                goto RX_RESTART_WITH_HOME;
            } else {
                PRowID = msg.msg.TRRM.PhyRowID;
                seq = msg.msg.TRRM.seq;
                preRXSeq = msg.msg.TRRM.preRXSeq;
                DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                goto RX_RESTART_WITH_MASTER;
            }
        }
        else if(msg.type == MESSAGE_TYPE::TRRF){
            // 如果本地节点是Home不可能进这块，如果远程节点是Home说明没有收到TRRP而直接收到了TRRF，说明Master节点发生了迁移
            // 不断查询迁移是否完成
            while(!HashCircleStatus::getInstance()->isDone()){
                std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
            }
            // 迁移已经完成，由于已经查询过home，序列号已更新，且能确定rowID未发生变化，直接将Home当作Master重试
            PRowID = RowID;
            seq = msg.msg.TRRF.seq;
            preRXSeq = msg.msg.TRRF.preRXSeq;
            goto RX_RESTART_WITH_MASTER;
        }
        else {
            // TRRP 或 Empty
            DCHECK(msg.type == MESSAGE_TYPE::TRRP || msg.type == MESSAGE_TYPE::Empty);
            if (msg.type == MESSAGE_TYPE::TRRP) {
                seq = msg.msg.TRRP.seq;
                preRXSeq = msg.msg.TRRP.preRXSeq;
                PRowID = msg.msg.TRRP.PhyRowID;
                DLOG(INFO) << "Line " << __LINE__ << "接受到TRRP消息，PRowID" << PRowID << ", seq被更新为: " << seq;
            }
        RX_RESTART_WITH_MASTER:
            // PRowID = -1意味着自己是Home也是Master，而之前判断过自己是Master的情况，对同一RowID的加锁应该是
            // 单线程，所以也不会出现当前线程在申请X锁，但被另一个线程抢先申请到了X锁的情况

            // 当重启后临时映射表失效，需要支持在此处发现本地加锁的情况
            if(!(PRowID != INVALID_ROWID &&
                    node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) != node->getNodeID())){
                    if(PRowID == INVALID_ROWID) PRowID = RowID;
                    row->valid = true;
                    rowLock.unlock();
                    goto RX_LOCAL;
            }

            // 向新Master发消息
            msg.type = MESSAGE_TYPE::TRRX;
            msg.msg.TRRX.request.newRowID = INVALID_ROWID; // 向home请求不再更新映射表
            msg.msg.TRRX.request.nodeID = node->getNodeID();
            msg.msg.TRRX.request.LRowID = RowID;
            msg.msg.TRRX.request.PRowID = PRowID;
            msg.msg.TRRX.request.seq = seq;
            msg.msg.TRRX.request.preRXSeq = preRXSeq;
            msg.msg.TRRX.request.tableID = table->getTableID();
            if(tx) msg.msg.TRRX.request.CSN = tx->GetSnapshot(); //本地事务的最小快照
            else msg.msg.TRRX.request.CSN = 0;
            DCHECK( msg.msg.TRRX.request.CSN > NVMDB::INVALID_CSN || msg.msg.TRRX.request.CSN == 0);
            // msg.msg.TRRX.dataSize = ReqDataptr->dataSize;
            // if(ReqDataptr->data)
            // {
            //     errno_t ret = memcpy_s(msg.msg.TRRX.data, ReqDataptr->dataSize, ReqDataptr->data, ReqDataptr->dataSize);
            //     DCHECK(ret);
            // }else
            //     memset_s(msg.msg.TRRX.data, ReqDataptr->dataSize, 0, ReqDataptr->dataSize);

            token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), msg);
            DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;

        RX_WAIT_AGAIN:
            int waitTime = 0;
            bool hasSendTGN = false;
            bool detectedRDMADown = false;
            while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                // 如果是超时退出，累加计时
                waitTime += WAIT_TIME_MS;
                if (waitTime >= MAX_WAIT_TIME_MS) {
                    // 超过了最大等待时间，告知放弃锁
                    // 告知之前要确保不能有后置节点同时想放弃
                    // DCHECK(table->blockAllGiveUpReq(localPhyRowID));
                    auto ret = table->blockAllGiveUpReq(localPhyRowID);
                    DCHECK(ret);

                    // TGN的消息不需要回复 仅临时发送，不要破坏上次的TRX内容
                    Message tmp_msg;
                    tmp_msg.type = MESSAGE_TYPE::TGN;
                    tmp_msg.msg.TGN.nodeID = node->getNodeID();
                    tmp_msg.msg.TGN.LRowID = RowID;
                    tmp_msg.msg.TGN.PRowID = PRowID;
                    tmp_msg.msg.TGN.tableID = table->getTableID();
                    // node->getNodeQueue(node->extentWhichNode(PRowID / ROWS_PER_EXTENT))->enqueue(msg);
                    MailToken tgnToken = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), tmp_msg);
                    // 告知后等待回复
                    //  incoming.dequeue(msg);
                    //note 此处receieveMessageWithRetry仅用于发送TGN消息，并接收CFR消息 确认该消息已发送成功
                    // 之后会再次发送TRRX消息 以获取TRRC请求
                    node->receieveMessageWithRetry(
                        tgnToken, MAX_WAIT_TIME_MS, &tmp_msg, tmp_msg,
                        node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)));
                    hasSendTGN = true;
                    if(false){
                        detectedRDMADown = true;
                        break;
                    }
                    break;
                }
            }
            if(hasSendTGN && detectedRDMADown){
                //note 此间msg并未发生改变 可以直接发送 但考虑while循环有一次标准的receieveMessage使用了msg作为response接收此处再重新填充
                msg.type = MESSAGE_TYPE::TRRX;
                msg.msg.TRRX.request.newRowID = INVALID_ROWID; // 向home请求不再更新映射表
                msg.msg.TRRX.request.nodeID = node->getNodeID();
                msg.msg.TRRX.request.LRowID = RowID;
                msg.msg.TRRX.request.PRowID = INVALID_ROWID;
                msg.msg.TRRX.request.seq = -1;
                msg.msg.TRRX.request.seq = preRXSeq;
                msg.msg.TRRX.request.tableID = table->getTableID();
                if(tx) msg.msg.TRRX.request.CSN = tx->GetSnapshot(); //本地事务的最小快照
                else msg.msg.TRRX.request.CSN = 0;
                DCHECK( msg.msg.TRRX.request.CSN > NVMDB::INVALID_CSN || msg.msg.TRRX.request.CSN == 0);
                // msg.msg.TRRX.dataSize = ReqDataptr->dataSize;
                // if(ReqDataptr->data)
                // {
                //     errno_t ret = memcpy_s(msg.msg.TRRX.data, ReqDataptr->dataSize, ReqDataptr->data, ReqDataptr->dataSize);
                //     DCHECK(ret);
                // }else
                //     memset_s(msg.msg.TRRX.data, ReqDataptr->dataSize, 0, ReqDataptr->dataSize);
                token = node->sendMessage(node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)), msg);
                DLOG(INFO) << "Line " << __LINE__ << ": Sent message with seq: " << msg.msg.TRX.seq;
                // note 重新发送TRX消息后需要重新等待 此等待中若超时会重建连接再次发送TRX消息
                node->receieveMessage(token, MAX_WAIT_TIME_MS, &msg);
                hasSendTGN = false;
                detectedRDMADown =false;
            }else if (hasSendTGN && !detectedRDMADown){
                //这种情况下，链路状态未发生改变，不需要重新发起请求
                //后续处理逻辑需要TRRX的回复 仍然需要无限长等待时间
                node->receieveMessage(token, INFINTE_TIME, &msg);
                hasSendTGN = false;
            }
            // 第二轮消息
            if (msg.type == MESSAGE_TYPE::TRRM) {
                // 前置节点拒绝了放弃请求，这是因为等待链发生了变化，重新等待
                table->unblockAllGiveUpReq(localPhyRowID);
                if (msg.msg.TRRM.confirmed == 0) {
                    PRowID = msg.msg.TRRM.PhyRowID;
                    seq = msg.msg.TRRM.seq;
                    preRXSeq = msg.msg.TRRM.preRXSeq;
                    DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                    goto RX_RESTART_WITH_MASTER;
                }
                if (msg.msg.TRRM.seq == -1) {
                    goto RX_RESTART_WITH_HOME;
                } else {
                    PRowID = msg.msg.TRRM.PhyRowID;
                    seq = msg.msg.TRRM.seq;
                    preRXSeq = msg.msg.TRRM.preRXSeq;
                    DLOG(INFO) << "Line " << __LINE__ << "触发goto X_RESTART_WITH_MASTER "<< ": PRowID: " << PRowID << ", seq被更新为: " << seq;
                    goto RX_RESTART_WITH_MASTER;
                }
            }
            else if(msg.type == MESSAGE_TYPE::TRRF){
                // 一定是远程Master回复的消息，等待迁移完成直接重新向由哈希环确定的新Master发消息即可
                while(!HashCircleStatus::getInstance()->isDone()){
                    std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_WHEN_MIG));
                }
                goto RX_RESTART_WITH_MASTER;
            }
            DCHECK(msg.type == MESSAGE_TYPE::TRRC);
            if (msg.msg.TRRC.confirmed == 1) {
                // Home即是Master，确认了加锁请求
                // 在本地记录加锁结果
                row->seq = 0;
                // 无需记录到本地锁表上
                // row->lockItems.set(node->getNodeID());
                // 本地不是Master
                row->isX = true;
                Agent::lockRow->rowID=RowID;
                // 记录数据指针(NVMTuple), 将数据分配一块内存暂存数据
                uint8_t* ptr = new uint8_t[msg.msg.TRRC.dataSize];
                memcpy(ptr, msg.msg.TRRC.data, msg.msg.TRRC.dataSize);
                result.data= ptr;
                result.dataSize = msg.msg.TRRC.dataSize;
                result.success = true;
                result.dataPos = DATA_POS::REMOTE;
                result.MasterNodeID = msg.msg.TRRC.MasterNodeID;
                updateAfterSuccess(state, Agent::lockRow->agentLockRow, result);
                NVMDB::isFromRemote = true;
            }else {
                revertAcquire(state, Agent::lockRow->agentLockRow);
            }
        }
    }
    return result;
}

NodeLockResult Agent::Node_Lock(NVMDB::RowId RowID, Lock_State state, NVMDB::Transaction *tx, NodeLockReq *ReqDataptr){
    NodeLockResult result;
    // 采用数据直接写入NVM
    if(state == Lock_State::Node_RX){
        result = AcquireNodeLockWithDataWrite(RowID, state, tx);
    }else{
        result = AcquireNodeLock(RowID, state, tx);
    }
    return result;
}

// 释放节点锁
// 处理接收到的无效消息
// 不对节点上锁，需要外部保证互斥   只是作为Owner处理锁
bool Agent:: handleTIR(NVMDB::RowId LRowID, NVMDB::RowId PRowID)
{
    /*处理无效请求
     * 1、无效请求接收到的是Master的PhysicalRowid,怎么通过PRowID找到logicalRowid
     * 2、查找agentLockTable,把t_state改为wait,让后面事务重新申请节点锁
     * */
    // 本地已经主动回收（S/RX）是否需要维护一个时钟，根据冲突缩小存续时间
    // 外部已经加上了LowLock，因此不存在更新和并发的删除
    auto entry = table->getNVMTable()->m_rowIdMap->ReadEntry(LRowID, PRowID);
    if(unlikely(entry ==nullptr)){
        return true;
    }
    // 该线程的状态值
    Agent::lockRow = entry->lockRow;
    Agent::agentLockRow = lockRow->agentLockRow;
    bool ret = true;

    // 虽然不上Master可以不够建锁表，复用里面元数据
    ret = releaseShareLock(LRowID);
    return ret;
}
}  // namespace Lock
