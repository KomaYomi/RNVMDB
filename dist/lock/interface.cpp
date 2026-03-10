#include <iostream>
#include "interface.h"
#include <map>
#include <set>
#include <vector>
#include <string>
#include <iomanip>
#include <sstream>


using namespace Lock;

ReceiveThread *receiveThread;

// 临时记录需要的数据，pair的第一项为数据大小，第二项为数据指针
// std::map<DataKey, std::pair<uint64_t, std::shared_ptr<uint8_t> > > tmpDataStore;
// std::mutex tmpDataStoreMutex;

std::pair<uint64_t, uint8_t* > X_Lock(NVMDB::RowId rowID, int timeout, bool& isFirstTime, NVMDB::Transaction *tx)
{
    auto table = Lock::Table::currentTable;
    DLOG(INFO) << "将对" << table->getTableID() << "表的" << rowID << "加X锁\n";
    // auto table = Node::getInstance()->getTable(tableID);
    uint8_t*data;
    uint64_t dataSize;
    auto res = table->getAgent()->Lock(rowID, Lock_State::Node_X, data, dataSize, isFirstTime, tx);
    if (res) {
        // std::lock_guard<std::mutex> guard(tmpDataStoreMutex);
        // tmpDataStore[DataKey(rowID, tableID)] = std::pair<uint64_t, std::shared_ptr<uint8_t> >(dataSize, data);
        return std::pair<uint64_t, uint8_t* >(dataSize, data);
    }
    return std::pair<uint64_t, uint8_t* >(0, nullptr);
}
/**
 * 为指定表的逻辑行ID加RX锁，并将数据写入对应的NVM物理地址，返回上一次的值
    @param rowID 逻辑行ID，用于标识需要加锁的行
    @param timeout 加锁的超时时间（毫秒）
    @param isFirstTime 输出参数，返回是否为该地址的首次加锁
    @param tx 事务状态，指向当前事务的NVMDB::Transaction对象，用于事务管理
    @param ReqDataptr 写入的数据，指向NodeLockReq结构的指针，包含需要写入NVM的数据
    @return std::pair<uint64_t, uint8_t*> 返回上一次的原始值，包含数据大小和数据指针；如果加锁或写入失败，返回 {0, nullptr}
 */
std::pair<uint64_t, uint8_t* > RX_Lock(NVMDB::RowId rowID, int timeout, bool& isFirstTime, NVMDB::Transaction *tx, Lock::NodeLockReq *ReqDataptr)
{   
    auto table = Lock::Table::currentTable;
    DLOG(INFO) << "将对" << table->getTableID() << "表的" << rowID << "加RX锁\n";
    // auto table = Node::getInstance()->getTable(tableID);
    uint8_t* data = nullptr;
    uint64_t dataSize = 0;
    auto res = table->getAgent()->Lock(rowID, Lock_State::Node_RX, data, dataSize, isFirstTime, tx, ReqDataptr);
    if (res) {
        // std::lock_guard<std::mutex> guard(tmpDataStoreMutex);
        // tmpDataStore[DataKey(rowID, tableID)] = std::pair<uint64_t, std::shared_ptr<uint8_t> >(dataSize, data);
        return std::pair<uint64_t, uint8_t* >(dataSize, data);
    }
    return std::pair<uint64_t, uint8_t* >(0, nullptr);
}


std::pair<uint64_t, uint8_t* > S_Lock(NVMDB::RowId rowID, int timeout, NVMDB::Transaction *tx)
{
    auto table = Lock::Table::currentTable;
    DLOG(INFO) << "将对" << table->getTableID() << "表的" << rowID << "加S锁\n";
    // auto table = Node::getInstance()->getTable(tableID);
    uint8_t* data = nullptr;
    uint64_t dataSize = 0;
    auto res = table->getAgent()->Lock(rowID, Lock_State::Node_S, data, dataSize, tx);
    if (res) {
        // std::lock_guard<std::mutex> guard(tmpDataStoreMutex);
        // tmpDataStore[DataKey(rowID, tableID)] = std::pair<uint64_t, std::shared_ptr<uint8_t> >(dataSize, data);
        // std::stringstream ss;
        // ss << "读RowID：" << rowID << " ";
        // for (int i = 0; i < dataSize; ++i) {
        //     ss << std::hex << std::uppercase << std::setw(2) << std::setfill('0')
        //        << static_cast<int>(static_cast<unsigned char>(data.get()[i])) << " ";
        // }
        // ss << std::endl;
        // Lock::Node::getInstance()->ThreadSafeLog(ss.str());
        return std::pair<uint64_t, uint8_t* >(dataSize, data);
    }
    return std::pair<uint64_t, uint8_t* >(0, nullptr);
}

void X_Unlock(NVMDB::RowId rowID)
{
    auto table = Lock::Table::currentTable;
    // table->getAgent()->unLock(rowID, Lock_State::Node_X);
    table->getAgent()->unLock(rowID, Lock_State::Node_X);
}

void RX_Unlock(NVMDB::RowId rowID)
{
    auto table = Lock::Table::currentTable;
    // table->getAgent()->unLock(rowID, Lock_State::Node_X);
    table->getAgent()->unLock(rowID, Lock_State::Node_RX);
}

void S_Unlock(NVMDB::RowId rowID)
{
    auto table = Lock::Table::currentTable;
    table->getAgent()->unLock(rowID, Lock_State::Node_S);
}

void S_tryUnlock(NVMDB::RowId rowID)
{
    auto table = Lock::Table::currentTable;
    table->getAgent()->tryUnLock(rowID);
}

// 加ExtentX锁
/**
 * type ：EXType（0：Evicted ，1 ：Migration）
 * return ： 加锁超时，返回给上一层处理
 */
bool EX_Lock(uint32_t tableID, uint32_t ExtentID, Lock::EXType type)
{
    auto table = Node::getInstance()->getTable(tableID);
    if(type == 0){
        return table->tryEvictedExtentIDLockX(ExtentID);
    }else if (type == 1){
       return table->tryMigrationExtentIDLockX(ExtentID);
    }
    else{
        DCHECK(false);
    }
    return false;
}

// 释放ExtentX锁
void EX_unLock(uint32_t tableID, uint32_t ExtentID)
{
    auto table = Node::getInstance()->getTable(tableID);
    table->releaseExtentIDLockX(ExtentID);
}

// char *getAddr(uint32_t tableID, NVMDB::RowId rowID)
// {
//     std::lock_guard<std::mutex> lock(tmpDataStoreMutex);
//     auto res = tmpDataStore.find(DataKey(rowID, tableID));
//     DCHECK(res != tmpDataStore.end());
//     DEBUG_PRINT("nvmdb获取数据地址，数据地址：0x%lx\n", (uint64_t)res->second.second.get());
//     return (char *)res->second.second.get();
// }
// 加ExtentS锁
void ES_Evicted_Lock(uint32_t tableID, uint32_t ExtentID)
{
    bool isEvicted;
    auto table = Node::getInstance()->getTable(tableID);
    while (!table->tryExtentIDLockS(ExtentID, isEvicted)) {
        std::this_thread::yield();
    }
}
// 释放ExtentS锁
void ES_unLock(uint32_t tableID, uint32_t ExtentID)
{
    auto table = Node::getInstance()->getTable(tableID);
    table->releaseExtentIDLockS(ExtentID);
}


bool getData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID)
{
    auto table = Lock::Table::currentTable;
    return table->getAgent()->getData(dstBuff, bufferLen, RowID);
}

bool flashData(char* dstBuff, size_t bufferLen, NVMDB::RowId RowID)
{
    auto table = Lock::Table::currentTable;
    return table->getAgent()->flashData(dstBuff, bufferLen, RowID);
}