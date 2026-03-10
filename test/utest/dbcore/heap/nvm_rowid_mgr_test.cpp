#include "heap/nvm_heap.h"
#include "heap/nvm_rowid_map.h"
#include "heap/nvm_tuple.h"
#include "securec.h"
#include "table_space/nvm_table_space.h"
#include "heap/nvm_rowid_mgr.h"
#include "test_declare.h"
#include "nvm_table.h"
#include <experimental/filesystem>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <utility>

using namespace NVMDB;
class RowIdMgrTest : public ::testing::Test {
protected:
    const size_t TEST_TUPLE_LENGTH = 64;

    TableSpace *space{};
    RowIDMgr *mgr{};
    const std::string test_dir = "/mnt/pmem0/rowid_mgr";

    void SetUp() override
    {
        g_dir_config = std::make_shared<NVMDB::DirectoryConfig>(test_dir, true);
        space = new TableSpace(g_dir_config);
        space->create();
        g_heapSpace = space;
        uint32 segHead = space->allocNewExtent(EXT_SIZE_2M);
        mgr = new RowIDMgr(space, segHead, TEST_TUPLE_LENGTH);
    }

    void Unmount()
    {
        delete mgr;
        space->unmount();
        delete space;
        DestroyGlobalRowIdMapCache();
        DestroyLocalRowIdMapCache();
    }

    void Mount()
    {
        g_dir_config = std::make_shared<NVMDB::DirectoryConfig>(test_dir, false);
        space = new TableSpace(g_dir_config);
        space->mount();
        g_heapSpace = space;
        uint32 segHead = space->allocNewExtent(EXT_SIZE_2M);
        mgr = new RowIDMgr(space, segHead, TEST_TUPLE_LENGTH);
    }

    void TearDown() override
    {
        delete mgr;
        space->unmount();
        delete space;
        DestroyGlobalRowIdMapCache();
        DestroyLocalRowIdMapCache();
        for (const auto &it : g_dir_config->getDirPaths()) {
            std::experimental::filesystem::remove_all(it);
        }
    }

    uint32 RowIdOf(uint32 extentId, uint32 rowNum)
    {
        static const uint32 TuplePerExtent = GetExtentSize(HEAP_EXTENT_SIZE) / (TEST_TUPLE_LENGTH + NVMTupleHeadSize);
        DCHECK(rowNum < TuplePerExtent);
        return TuplePerExtent * extentId + rowNum;
    }
};

TEST_F(RowIdMgrTest, RowIdMgrBasicTest)
{
    for (int i = 0; i < 5; i++) {
        for (int j = 0; j < 5; j++) {
            sprintf(mgr->getNVMTupleByRowId(RowIdOf(i, j), true), "%02d_%02d_data", i, j);
        }
    }
    std::vector<char> buffer(2 << 20);

    {  //测试evict，调用函数func返回false
        DCHECK(!mgr->evict([](const char *data, size_t size, TableId tableId ,uint32_t ssd_offset) -> bool { return false; }, 1, 0));
        DCHECK_EQ(mgr->isEvicted(1), 0);
        DCHECK_EQ(mgr->getSSDId(1), 0);
        char *row_1_1 = mgr->getNVMTupleByRowId(RowIdOf(1, 1), false);
        DCHECK_NOTNULL(row_1_1);
        DCHECK_STREQ(row_1_1, "01_01_data");
    }

    {  //测试evict，调用函数func返回true
        DCHECK(mgr->evict([&buffer](const char *data, size_t size, TableId tableId,uint32_t ssd_offset)
                              -> bool { return memcpy_s(buffer.data(), buffer.size(), data, size) == 0; },
                          2, 0));
       DCHECK_EQ(mgr->isEvicted(2), 1);
       DCHECK_EQ(mgr->getSSDId(2), 2 & ~NVMEvictedPageIdMask);
       DCHECK_EQ(mgr->getNVMTupleByRowId(RowIdOf(2, 1), false), nullptr);
        DCHECK(!mgr->evict([](const char *data, size_t size, TableId tableId ,uint32_t ssd_offset) -> bool { return true; }, 2, 0));
    }

    for (int i = 6; i < 10; i++) {
        for (int j = 0; j < 5; j++) {
            sprintf(mgr->getNVMTupleByRowId(RowIdOf(i, j), true), "%02d_%02d_data", i, j);
        }
    }

    {  //测试对未被驱逐的extent运行setSSDId
        DCHECK(!mgr->setSSDId(1, 666));
        char *row_1_1 = mgr->getNVMTupleByRowId(RowIdOf(1, 1), false);
        DCHECK_NOTNULL(row_1_1);
        DCHECK_STREQ(row_1_1, "01_01_data");
    }

    {  //测试对被驱逐的extent运行setSSDId
        DCHECK(mgr->setSSDId(2, 2 & ~NVMEvictedPageIdMask));
       DCHECK_EQ(mgr->getSSDId(2), 2 & ~NVMEvictedPageIdMask);
       DCHECK_EQ(mgr->isEvicted(2), 1);
    }

    {  // 测试reclaim，调用func返回false
        DCHECK(!mgr->reclaim([](char *data, size_t size, TableId tableId, uint32_t ssd_offset) { return false; }, 2, 0));
       DCHECK_EQ(mgr->isEvicted(2), 1);
       DCHECK_EQ(mgr->getSSDId(2), 2 & ~NVMEvictedPageIdMask);
       DCHECK_EQ(mgr->getNVMTupleByRowId(RowIdOf(2, 1), false), nullptr);
        DCHECK(!mgr->evict([](const char *data, size_t size, TableId tableId ,uint32_t ssd_offset) -> bool { return true; }, 2, 0));
    }

    {  // 测试reclaim，调用func返回true
        DCHECK(mgr->reclaim(
            [&buffer](char *data, size_t size, TableId tableId,  uint32_t ssd_offset) {
               DCHECK_EQ(ssd_offset, 2);
                memcpy_s(data, size, buffer.data(), size);
                return true;
            },
            2, 0));
       DCHECK_EQ(mgr->isEvicted(2), 0);
       DCHECK_EQ(mgr->getSSDId(2), 0);
        char *row_2_1 = mgr->getNVMTupleByRowId(RowIdOf(2, 1), false);
        DCHECK_NOTNULL(row_2_1);
        DCHECK_STREQ(row_2_1, "02_01_data");
    }
}

TEST_F(RowIdMgrTest, PhysicalTupleAccessTest)
{
    TableId tableId = 123;
    auto table = std::make_unique<Table>(tableId, TEST_TUPLE_LENGTH);
    auto testsegHead = table->CreateSegment();
    space->CreateTable(tableId, testsegHead);

    uint32 segHead = table->SegmentHead();
    RowIdMap *rowIdMap = GetRowIdMap(segHead, TEST_TUPLE_LENGTH);
    RowIDMgr *rowIdMgr = rowIdMap->GetRowIdMgr();
    rowIdMgr->getNVMTupleByRowId(RowIdOf(1, 1), true);
}

TEST_F(RowIdMgrTest, BootStrapLruCacheTest)
{
    std::map<TableId, std::unique_ptr<Table>> tables;
    for (TableId tableId = 1; tableId <= 3; tableId++) {
        auto table = std::make_unique<Table>(tableId, TEST_TUPLE_LENGTH);
        auto testsegHead = table->CreateSegment();
        space->CreateTable(tableId, testsegHead);
        tables[tableId] = std::move(table);
    }

    for (uint32 extentId = 0; extentId <= 3; extentId++) {
        for (uint32 rowNum = 0; rowNum < 2; rowNum++) {
            uint32 rowId = RowIdOf(extentId, rowNum);
            for (TableId tableId = 1; tableId <= 3; tableId++) {
                uint32 segHead = tables[tableId]->SegmentHead();
                RowIdMap *rowIdMap = GetRowIdMap(segHead, TEST_TUPLE_LENGTH);
                RowIDMgr *rowIdMgr = rowIdMap->GetRowIdMgr();
                rowIdMgr->getNVMTupleByRowId(RowIdOf(extentId, rowNum), true);
            }
        }
    }

    for (uint32 i = 1; i <= 3; i++) {
        uint32 segHead = tables[i]->SegmentHead();
        RowIdMap *rowIdMap = GetRowIdMap(segHead, TEST_TUPLE_LENGTH);
        RowIDMgr *rowIdMgr = rowIdMap->GetRowIdMgr();
        DCHECK(rowIdMgr->evict([](const char *data, size_t size, TableId tableId ,uint32_t ssd_offset) -> bool { return true; }, i, i));
    }
    for (uint32 extentId = 4; extentId <= 5; extentId++) {
        for (uint32 rowNum = 0; rowNum < 2; rowNum++) {
            uint32 rowId = RowIdOf(extentId, rowNum);
            for (TableId tableId = 1; tableId <= 3; tableId++) {
                uint32 segHead = tables[tableId]->SegmentHead();
                RowIdMap *rowIdMap = GetRowIdMap(segHead, TEST_TUPLE_LENGTH);
                RowIDMgr *rowIdMgr = rowIdMap->GetRowIdMgr();
                rowIdMgr->getNVMTupleByRowId(RowIdOf(extentId, rowNum), true);
            }
        }
    }

    Unmount();
    Mount();

    BootStrapLruCache(space);
    /* 期望：
    1. 表的rowidmgr不同
    2. 表i的第i个extent在AddExtentToLruCache缺失，因为它们被落盘
    */
}

TEST_F(RowIdMgrTest, SetInvalidAfterEvictTest)
{
    uint32 segHead = space->allocNewExtent(EXT_SIZE_2M);
    RowIdMap *mp = GetRowIdMap(segHead, TEST_TUPLE_LENGTH);
    RowIDMgr *rowIdMgr = mp->GetRowIdMgr();
    {  // 创建extent1
        rowIdMgr->getNVMTupleByRowId(RowIdOf(1, 1), true);
        DCHECK_NOTNULL(mp->GetEntry(RowIdOf(1, 1), false, RowIdOf(1, 1)));
    }
    DCHECK(rowIdMgr->evict([](const char *data, size_t size, TableId tableId ,uint32_t ssd_offset) -> bool { return true; }, 1, 0));
    {
        rowIdMgr->getNVMTupleByRowId(RowIdOf(2, 1), true);
        auto entry2 = mp->GetEntry(RowIdOf(2, 1), false, RowIdOf(2, 1));
        entry2->writeThroughCache([](char *data) { memcpy_s(data, 10, "123456789", 10); }, 10);
    }
    auto entry1 = mp->GetEntry(RowIdOf(1, 1), true, RowIdOf(1, 1));
    DCHECK_EQ(entry1, nullptr);
}
