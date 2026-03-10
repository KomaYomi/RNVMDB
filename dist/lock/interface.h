#ifndef LOCK_TEST_INTERFACE_H
#define LOCK_TEST_INTERFACE_H

#include "common.h"
#include "Node.h"
#include "transaction/nvm_transaction.h"
#include "lock_Agent.h"
#include "Message.h"
#include "Metas.h"
#include "Thread.h"
#include <algorithm>
#include <stdint.h>
#include <set>

namespace Lock{
    class Node;
}

std::pair<uint64_t, uint8_t* > X_Lock(NVMDB::RowId rowID, int timeout, bool& isFirstTime,
                                                      NVMDB::Transaction *tx = nullptr);

std::pair<uint64_t, uint8_t* > RX_Lock(NVMDB::RowId rowID, int timeout, bool& isFirstTime,
NVMDB::Transaction *tx = nullptr, Lock::NodeLockReq *ReqDataptr = nullptr);

std::pair<uint64_t, uint8_t*> S_Lock(NVMDB::RowId rowID, int timeout, NVMDB::Transaction *tx = nullptr);

bool EX_Lock(uint32_t tableID, uint32_t ExtentID, Lock::EXType type);

// bool ES_Lock(uint32_t tableID, uint32_t ExtentID);

void X_Unlock(NVMDB::RowId rowID);

void RX_Unlock(NVMDB::RowId rowID);

void S_Unlock(NVMDB::RowId rowID);

void S_tryUnlock(NVMDB::RowId rowID);

void EX_unLock(uint32_t tableID, uint32_t ExtentID);

void ES_Evicted_Lock(uint32_t tableID, uint32_t ExtentID);

void ES_unLock(uint32_t tableID, uint32_t ExtentID);

// void ES_unLock(uint32_t tableID, uint32_t ExtentID);

// char *getAddr(uint32_t tableID, NVMDB::RowId rowID);

// 只针对读锁，用于当dramCache被清空后重新获取数据用
bool getData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID);

bool flashData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID);

struct DataKey {
    NVMDB::RowId rowID;
    uint32_t tableID;
    DataKey(NVMDB::RowId _rowID, uint32_t _tableID) : rowID(_rowID), tableID(_tableID)
    {}
    bool operator<(const DataKey &other) const
    {
        return tableID < other.tableID || (tableID == other.tableID && rowID < other.rowID);
    }
};
#endif  // LOCK_TEST_INTERFACE_H