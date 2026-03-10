#include "heap/nvm_vecstore.h"
#include "common/nvm_types.h"
#include "heap/nvm_tuple.h"
#include "heap/nvm_heap_cache.h"
#include "nvmdb_thread.h"
#include <memory>
#include "hash_client.h"

namespace NVMDB {

//  是否开启哈希查本地extent
bool enable_hash = false;

VecStore::VecStore(TableSpace *tableSpace, uint32 segHead, uint32 tuplesPerExtent, TableId tableid)
{
    m_tableid = tableid;                  // 查询一致性哈希需要的table的ID
    m_tableSpace = tableSpace;            // 可以通过 table space 搜索表
    m_segHead = segHead;                  // 一张表的 segment head 对应的 page ID
    m_tuplesPerExtent = tuplesPerExtent;  // 每个extent存的元组数量

    // 一共有多少个目录
    auto spaceCount = m_tableSpace->getDirConfig()->size();
    CHECK(spaceCount > 0);
    m_gbm.resize(spaceCount);
    // 根据表内最多多少行, 换算出每个目录最多能保存多少个 pages
    const uint32 pagesPerDir = MaxRowId / m_tuplesPerExtent;
    for (uint32 i = 0; i < spaceCount; i++) {
        // 内存中, 每个目录初始化一个bit map 并置为0, 每个page一个bit
        m_gbm[i] = std::make_unique<GlobalBitMap>(pagesPerDir);
    }
}

RowId VecStore::tryNextRowid(bool allocFromCache) const
{
    // 在 table中锁定一个 extent (一组连续的pages), 用以写入数据
    auto *localTableCache = TLTableCache::GetThreadLocalTableCache(m_segHead);
    RowId rid;
    uint32 extentId;

    if (allocFromCache) {
        // 1. 从 RowID Cache 中找，是否有自己之前删过的。
        rid = localTableCache->m_rowidCache.pop();
        extentId = rid / m_tuplesPerExtent;
        if (RowIdIsValid(rid)) {
            if (HashClient::instance().GetIndex(m_tableid, extentId).compare(Cfg::Instance().RdmaIp()) == 0) {
                return rid;
            }
        }
    }

    while (true) {
        if (allocFromCache) {
            // 2. 从 Range 中找从来没有用过的。
            rid = localTableCache->m_range.next();
            uint32 extentId = rid / m_tuplesPerExtent;
            if (RowIdIsValid(rid)) {
                if (HashClient::instance().GetIndex(m_tableid, extentId).compare(Cfg::Instance().RdmaIp()) == 0) {
                    return rid;
                }
            }
        }
        // 3. 从 GlobalBitMap中分配一个新的Range
        uint32 globalBit;

        if (NVMDB::enable_hash) {
            // 如果开关打开，走接口AcquireNextExtent，关闭则走原来的代码
            globalBit = AcquireNextExtent();
        } else {
            globalBit = GetGlobalBit();
        }

        localTableCache->m_range.setRange(globalBit * m_tuplesPerExtent, (globalBit + 1) * m_tuplesPerExtent);

        allocFromCache = true;
    }
    CHECK(false);
}

uint32 VecStore::GetGlobalBit() const
{
    // 把原来的几行代码集成到一个函数里
    uint32 globalBit;
    auto spaceCount = m_tableSpace->getDirConfig()->size();
    uint32 dirSeq = GetCurrentGroupId() % spaceCount;
    uint32 localBit = m_gbm[dirSeq]->SyncAcquire();  // 表分区对应的未用过的位，可能有data race存在，优化可能需要修改
    globalBit = dirSeq + spaceCount * localBit;      // 表全局对应的未用过的位
    return globalBit;
}

uint32 VecStore::AcquireNextExtent() const
{
    // 先按原来的方法计算globalBit，然后当作extentid去一致性哈希查询，是本地就返回，不是就循环计算下一个globalBit
    uint32 globalBit;
    while (true) {
        globalBit = GetGlobalBit();
        std::string extent_ip = HashClient::instance().GetIndex(m_tableid, globalBit);
        if (!extent_ip.compare(Cfg::Instance().RdmaIp())) {
            break;
        }
    }
    return globalBit;
}

// 搬迁extent后 避免再分配原extent相关rowID
void VecStore::ClearCahe() const
{

    auto *localTableCache = TLTableCache::GetThreadLocalTableCache(m_segHead);

    // 清空删除的rowID 可能包括原extent的rowID
    localTableCache->m_rowidCache.Clear();

    // 清空最后一次分配extent的残留rowID 可能就是搬迁的extent
    localTableCache->m_range.setRange(InvalidRowId, InvalidRowId);
}

// 搬迁时提前分配下一块extent，阻塞 新增extent
std::vector<uint32> VecStore::GetNextExtents() const
{
    std::vector<uint32> future_extents;
    uint32 globalBit;
    auto spaceCount = m_tableSpace->getDirConfig()->size();
    for (uint32 dirSeq = 0; dirSeq < spaceCount; dirSeq++) {
        while (true) {
            uint32 localBit = m_gbm[dirSeq]->SyncAcquire();
            globalBit = dirSeq + spaceCount * localBit;
            std::string extent_ip = HashClient::instance().GetIndex(m_tableid, globalBit);
            if (!extent_ip.compare(Cfg::Instance().RdmaIp())) {
                m_gbm[dirSeq]->SyncRelease(localBit);
                break;
            }
        }
        future_extents.emplace_back(globalBit);
    }

    return future_extents;
}

}  // namespace NVMDB