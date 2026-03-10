//
// Created by Pauli on 2024/7/29.
//
#include "Metas.h"
#include "Thread.h"
#include "glog/logging.h"
#include "lock/Node.h"
#include "lock_Agent.h"

namespace Lock {
    NVMDB::RowId RowID2PRowID::findIDForS(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &externLock) {
        // 确保当前没有锁
        DCHECK(!externLock);
        externLock = std::make_unique<std::unique_lock<std::mutex> >(mtx);
        auto res = rowMap.find(rowID);

        if (res == rowMap.end())
            return -1;

        // res->second.ReqList.push_back(ReqInfo(nodeID, REQUEST_MODE::S));

        //返回前不再解锁，调用者用这个锁再去找序列号
        // externLock->unlock();
        return res->second.PRowID;
    }

    NVMDB::RowId RowID2PRowID::findIDForX(NVMDB::RowId newPRowID, NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &externLock) {
        // 确保当前没有锁
        DCHECK(!externLock);
        externLock = std::make_unique<std::unique_lock<std::mutex> >(mtx);
        auto res = rowMap.find(rowID);

        NVMDB::RowId oldPRowID;
        if (res == rowMap.end()) {
            // 当前不存在对应的映射项(无迁移)
            rowMap.emplace(rowID, MapItem(newPRowID));
            return -1;
        } else {
            oldPRowID = res->second.PRowID;
            if (newPRowID == rowID) {
                //如果新物理行号和逻辑行号一致，说明之前自己就是Master，数据又迁了回来，那就需要删除映射项
                rowMap.erase(res);
            } else
                res->second.PRowID = newPRowID;
        }
        //返回前不再解锁，调用者用这个锁再去找序列号
        // externLock->unlock();
        return oldPRowID;
    }

    int RowID2PRowID::rollbackPhyRowID(NVMDB::RowId rowID, NVMDB::RowId currentPhyRowID, NVMDB::RowId previousPhyRowID,
                                       std::unique_ptr<std::unique_lock<std::mutex> > &externLock) {
        // 确保当前没有锁
        DCHECK(!externLock);
        externLock = std::make_unique<std::unique_lock<std::mutex> >(mtx);
        auto res = rowMap.find(rowID);
        if (res == rowMap.end()) {
            //没有映射项，说明Home又是Master，这次被撤回的加锁请求是数据回迁
            if(currentPhyRowID == rowID) {
                //没有映射项，说明当前的物理RowID就是逻辑RowID
                // 当前物理行号和映射项中的一致，说明还没有新的X请求到来，需要回滚映射项
                rowMap.emplace(rowID, MapItem(previousPhyRowID));
                return 1;
            }
            return 0;
        }

        if (currentPhyRowID == res->second.PRowID) {
            // 当前物理行号和映射项中的一致，说明还没有新的X请求到来，需要回滚映射项
            if (rowID == previousPhyRowID) {
                //如果逻辑行号和请求者发过来的上一个物理RowID一致，说明之前自己就是Master，那就需要删除映射项
                rowMap.erase(res);
            } else res->second.PRowID = previousPhyRowID;
            return 1;
        }
        // 当前物理行号和映射项中的不一致，说明已经有了新的X请求到来，不需要回滚映射项
        //返回前不再解锁，调用者用这个锁再去找序列号
        // externLock->unlock();
        return 0;
    }

    RowID2PRowID::RowID2PRowID(NVMDB::TableId tableId, uint32_t tupleCount){
        m_tableId = tableId;
        NVMDB::g_mappingTableManager->addMappingTable(tableId, tupleCount);
        // 存放从其它节点迁移到本节点的映射项
        NVMDB::g_mappingTableManager->addMappingTable(tableId ^ 0x80000000U, tupleCount);
    }

    NVMDB::RowId RowID2PRowID::nvm_findIDForS(NVMDB::RowId rowID, NVMDB::PRowIdAndVersion &result) {
        auto res = NVMDB::g_mappingTableManager->searchItem(m_tableId, rowID);
        result = res;
        return res.PRowId;
    }

    NVMDB::RowId RowID2PRowID::nvm_findIDForX(NVMDB::RowId newPRowID, NVMDB::RowId rowID, NVMDB::PRowIdAndVersion &result) {
        auto res = NVMDB::g_mappingTableManager->insertItem(m_tableId, rowID, newPRowID, true);
        result = res;
        return res.PRowId;
    }

    int RowID2PRowID::nvm_rollbackPhyRowID(NVMDB::RowId rowID, NVMDB::RowId currentPhyRowID, NVMDB::RowId previousPhyRowID, NVMDB::PRowIdAndVersion &result) {
        auto res = NVMDB::g_mappingTableManager->rollbackPhysicalRowId(m_tableId, rowID, currentPhyRowID, previousPhyRowID);
        result = res;
        return res.isRollback;
    }

    // std::vector<LockItemInfo> LockTable::getLockInfo()
    // {
    //     std::vector<LockItemInfo> result;
    //     std::unique_lock<std::mutex> lock(mtx);

    //     for (const auto &pair : map) {
    //         auto row = pair.second;
    //         if (!row->valid)
    //             continue;

    //         LockItemInfo info;
    //         info.rowID = row->rowID;
    //         info.isX = row->isX;
    //         info.lockItems = row->lockItems.to_ulong();

    //         // 新增:从agentLockRow获取Master信息
    //         if (row->agentLockRow) {
    //             info.masterNodeID = row->agentLockRow->MasterNodeID;
    //         }

    //         result.push_back(info);
    //     }
    //     return result;
    // }

    // bool LockTable::applyLockInfo(const LockItemInfo &info)
    // {
    //     std::unique_lock<std::mutex> tableLock(mtx);
    //     auto &existingRow = map[info.rowID];

    //     if (existingRow) {
    //         LightLock rowLock(existingRow->mtx);
    //         existingRow->isX = info.isX;
    //         // 当前仅会恢复故障节点上X锁（对应健康节点S锁）
    //         DCHECK(info.isX);
    //         existingRow->lockItems |= std::bitset<MAX_NODES>(info.lockItems);
    //         existingRow->valid = true;
    //     } else {
    //         auto newLockRow = std::make_shared<LockRow>();
    //         newLockRow->rowID = info.rowID;
    //         newLockRow->valid = true;
    //         newLockRow->isX = info.isX;
    //         newLockRow->lockItems = std::bitset<MAX_NODES>(info.lockItems);
    //         existingRow = newLockRow;
    //     }

    //     return true;
    // }

    /* int LockTable::getOrInsertRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock,
                                  std::shared_ptr<LockRow> &row) {
        //确保调用时未获得表行的锁
        DCHECK(!lock);
        while (true) {
            //返回-1代表请求者主动放弃了锁，-2代表我自己放弃了锁，需要告知请求者向新的Master请求
            if (BaseThread::flags->stopWaitForLock) {
                return -1;
            }
            if (BaseThread::flags->rejectAllRequests) {
                return -2;
            }
            //返回-3代表请求者的TGN请求应该被拒绝，因为本节点正在执行放弃锁的流程
            if (BaseThread::flags->rejectTGN) {
                BaseThread::flags->rejectTGN = false;
                return -3;
            }
            std::unique_lock<std::mutex> table_lock(mtx);
            auto res = map.find(rowID);
            if (res == map.end()) {
                auto newRow = new LockRow;
                newRow->rowID = rowID;
                row = std::shared_ptr<LockRow>(newRow);
                map.emplace(rowID, row);

                // 新插入的行，所以肯定能加上
                lock = std::make_unique<std::unique_lock<std::mutex> >(newRow->mtx);
                return 1;
            }

            auto row_lock = std::unique_lock<std::mutex>(res->second->mtx, std::try_to_lock);
            if (!row_lock.owns_lock()) {
                // 当前需要的锁行被其他线程持有，持有的线程可能想删除这行，删除需要获取表锁，所以需要释放表锁避免死锁
                //
                continue;
            }
            lock = std::make_unique<std::unique_lock<std::mutex> >(std::move(row_lock));
            row = res->second;
            return 0;
        }
    }

    int LockTable::getRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > &lock, std::shared_ptr<LockRow> &row) {
        //确保调用时未获得表行的锁
        DCHECK(!lock);
        while (true) {
            std::unique_lock<std::mutex> table_lock(mtx);
            auto res = map.find(rowID);
            //表中没有对应的项，直接返回-1
            if (res == map.end()) {
                return -1;
            }

            auto row_lock = std::unique_lock<std::mutex>(res->second->mtx, std::try_to_lock);
            if (!row_lock.owns_lock()) {
                // 当前需要的锁行被其他线程持有，持有的线程可能想删除这行，删除需要获取表锁，所以需要释放表锁避免死锁
                //
                continue;
            }
            lock = std::make_unique<std::unique_lock<std::mutex> >(std::move(row_lock));
            row = res->second;
            return 0;
        }
    }

    int LockTable::removeRow(NVMDB::RowId rowID, std::unique_ptr<std::unique_lock<std::mutex> > rowLock) {
        //在不持有锁的情况下不能删除行
        DCHECK(rowLock != nullptr);
        std::unique_lock<std::mutex> table_lock(mtx);
        auto res = map.find(rowID);
        if (res == map.end()) {
            return -1;
        }

        //不能删，保证锁释放之前共享指针不能销毁
        auto row = res->second;
        map.erase(res);

        rowLock->unlock();
        return 0;
    } */
}