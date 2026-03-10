#ifndef TRIE_TREE_H
#define TRIE_TREE_H

#include <cstdint>
#include <atomic>
#include <thread>
#include <mutex>
#include <set>
#include <utility>
#include <libpmem.h>
#include <cassert>
#include <vector>
#include <unordered_map>
#include <sstream>
#include <experimental/filesystem>
#include "common/nvm_types.h"
#include <glog/logging.h>
namespace NVMDB{

// 树的结构体 72B
struct TrieNode
{
    NVMDB::RowId PRowId[4];                // 4 * 8 B
    uint64_t Offset[4];             // 4 * 4 B 存的是全局的Offset
    std::atomic<uint16_t> locks[4]; // 控制 PRowId 和 Offset 的每一项

    // 自旋锁加锁函数
    void lock_index(uint32_t index)
    {
        // 判断是否上锁;
        uint16_t expected = locks[index].load();
        while ((expected & 0b1) == 0b1)
        {
            expected = locks[index].load();
        }
        while (!locks[index].compare_exchange_weak(expected, expected + 1, std::memory_order_acquire))
        {
            expected = locks[index].load(); // 如果 compare_exchange_weak 失败，需要重置 expected
            while ((expected & 0b1) == 0b1)
            {
                expected = locks[index].load();
            }
            std::this_thread::yield(); // 让出CPU时间片，避免死循环占用CPU资源
        }
    }

    // 自旋锁解锁函数
    void unlock_index(uint32_t index)
    {
        locks[index].store(locks[index].load() + 1, std::memory_order_release);
    }
};

// 操作类型
enum OperationType : uint32_t
{
    NONE = 0,
    INSERT_FROM_FREE,
    INSERT_FROM_USED,
    DELETE,
};

// NVM头部信息(8 MB + 32 B)
struct TreeHead
{
    uint64_t usedOffsetCount;      // 只查找 head[0] 的 usedOffsetCount
    uint32_t fileCount;            // 为这张表映射的文件数,从 0 开始计数
    uint32_t arrayTail;            // 局部的空闲表尾;
    uint32_t freeArray[ArraySize]; // 局部的空闲表; 4 B * 2 * 1024 * 1024 = 8 MB；2 * 1024 * 1024 * 56 = 112 MB
    uint64_t nowOffset;            // 当前操作的 offset(全局)
    int32_t oldArrayTail;          // 未修改前的tail
    OperationType flag;            // flag(标记 0：NO，1：insert from used...，2：insert from free...，3：delete)
};

// #define MAP_INIT_SIZE (152 * 1024 * 1024 + 32)                 // PerFileSize * 72 B = 144 MB、Head大小(8 MB + 32 B)
#define MAP_INIT_SIZE ((PerFileSize * sizeof(TrieNode)) + sizeof(TreeHead))

struct PRowIdAndVersion
{
    uint16_t version;
    std::atomic<uint16_t> *realVersion{};
    NVMDB::RowId PRowId;
    bool isRollback;
    bool isExistRoot; // 不存在返回 false

    PRowIdAndVersion() : version(0), PRowId(InvalidPRowId), isRollback(true), isExistRoot(true) {}
};

struct SpinLock
{
public:
    SpinLock() : flag(false) {}

    void lock()
    {
        while (flag.test_and_set(std::memory_order_acquire))
        {
            // 循环等待，直到能够设置标志
            std::this_thread::yield(); // 让出CPU
        }
    }

    void unlock()
    {
        flag.clear(std::memory_order_release);
    }

private:
    std::atomic_flag flag;
};

// 在第一个映射文件中的 ExtentIndex 结构体
struct ExtentIndex
{
    uint64_t extentIds[MaxExtentCountPerTable]; // 每个逻辑 Extent 号为下标，内容为偏移
};

// 后缀字典树
class TrieTree
{
public:
    // 初始化树 flag = true 重新加载 flag = false
    TrieTree(const std::string &nvm_directory, std::string map_name, uint32_t tupleCounts, bool init, int extentNum = 0) : baseName(std::move(map_name))
    {
        std::stringstream ss(nvm_directory);
        for (std::string dirPath; std::getline(ss, dirPath, ';'); m_nvm_directories.push_back(dirPath))
            ;
        assert(m_nvm_directories.size() > 0);
        
        // 在初始化映射表的时候，存放数据的文件应该在initDB时创建好了
        for (const auto &it : m_nvm_directories)
        {
            if (init && !std::experimental::filesystem::exists(it))
            {
                auto ret = std::experimental::filesystem::create_directories(it);
                if (!ret)
                {
                    throw std::runtime_error("Create failed !");
                }
            }
        }
        void *start = nullptr;
        tuplesPerExtent = tupleCounts;
        digit = highestBitOf64(tuplesPerExtent) / 2 + highestBitOf64(tuplesPerExtent) % 2;
        start = mapNvmFile(m_nvm_directories[0] + "/" + baseName + ".0");
        for (int i = 0; i < MaxExtentCountPerTable; ++i)
        {
            extentIdLocks[i] = new SpinLock();
        }
        m_extentNum = extentNum;
        if (!init)
        {
            head[0] = static_cast<TreeHead *>(start);
            start = static_cast<TreeHead *>(start) + 1;
            extentIndex = static_cast<ExtentIndex *>(start);
            void *otherPmem = nullptr;
            uint32_t fileCount = getFileCount();
            for (int i = 1; i <= fileCount; i++)
            {
                otherPmem = mapNvmFile(m_nvm_directories[i % m_nvm_directories.size()] + "/" + baseName + "." + std::to_string(i));
                head[i] = static_cast<TreeHead *>(otherPmem);
            }
            // 重构 haveFreeFileNum
            for (uint32_t i = 0; i <= head[0]->fileCount; i++)
            {
                if (head[i]->flag != OperationType::NONE)
                {
                    offsetAndHeadIndex.emplace(head[i]->nowOffset, i);
                }
                if (head[i]->arrayTail != LocalInvalidOffset)
                {
                    haveFreeFileNum.insert(i);
                }
            }
            UndoPmemSpace(extentNum); // 是从外部获取的值
        }
        else
        {
            // 初始化 head
            head[0] = static_cast<TreeHead *>(start);
            initHead(head[0]);

            // start_tree 为 ExtentIndex 的起始地址;
            start = static_cast<TreeHead *>(start) + 1;

            // 初始化 ExtentIndex (为了方便取某个 Extent 的 RowId)
            extentIndex = static_cast<ExtentIndex *>(start);
            for (uint64_t &extentId : extentIndex->extentIds)
            {
                extentId = GlobalInvalidOffset;
            }
        }
    }

    // 插入 logicRowId --> physicalRowId
    PRowIdAndVersion insertMap(NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock);

    // 插入 logicRowId --> physicalRowId（PS：应该会替换掉上面的 insertMap 方法）
    PRowIdAndVersion insertMapOnly(NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock);

    // 修改Map
    PRowIdAndVersion modifyMap(NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock);

    // 查找Map
    PRowIdAndVersion searchMap(NVMDB::RowId logicRowId);

    // 删除映射项
    PRowIdAndVersion deleteMap(NVMDB::RowId logicRowId);

    PRowIdAndVersion rollbackPhysicalRowId(NVMDB::RowId logicRowId, NVMDB::RowId currentPhysicalRowId, NVMDB::RowId oldPhysicalRowId);

    // 删除某个 Extent
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> deleteExtent(uint32_t extentId, bool isDelete = false);

    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> traverseTrieTree();

    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> traverseTrieTreeAll();
    
    // 删除结点，加入freeArray
    void deleteNode(uint64_t offset, int &lockIndex);

    uint32_t getFileCount();

    // ----------------------------------------------------------------------
    // 测试使用函数
    uint32_t getUsed()
    {
        return head[0]->usedOffsetCount;
    }

    uint32_t getHeadArrayTail(uint32_t index)
    {
        return head[index]->arrayTail;
    }
    // ----------------------------------------------------------------------

    ~TrieTree()
    {
        // clear; 卸载树
        uint32_t fileCount = head[0]->fileCount;
        for (uint32_t i = 0; i <= fileCount; i++)
        {
            unmapNvmFile((void *)head[i], MAP_INIT_SIZE);
        }
        delete[] extentIdLocks;
        delete[] head;
    }

private:
    // 树的基本信息，重新挂载需要初始化数据
    std::vector<std::string> m_nvm_directories;
    std::string baseName;     // 映射文件名
    uint32_t tuplesPerExtent; // 每个 Extent 最多存放的元组个数; 每个子树最多存放的元组个数
    int m_extentNum;
    // ----------------------------------------------------------------------
    // TreeHead *head[512]{};   // 元数据 最大512
    TreeHead **head = new TreeHead *[512];
    std::mutex headLocks[512];          // head 数据锁
    std::set<uint32_t> haveFreeFileNum; // 空闲列表有数据的文件号
    ExtentIndex *extentIndex;           // 每个 Extent 的逻辑号
    // SpinLock extentIdLocks[MaxExtentCountPerTable]{}; // 锁 extentIds 数组，大小：MaxExtentCountPerTable B
    SpinLock **extentIdLocks = new SpinLock *[MaxExtentCountPerTable]; // 锁 extentIds 数组，大小：MaxExtentCountPerTable B，锁在 DRAM 不需要处理
    uint16_t digit;                                                    // 总位数
    uint32_t firstFileNodeCounts = (MAP_INIT_SIZE - sizeof(TreeHead) - sizeof(ExtentIndex)) / sizeof(TrieNode);

    std::unordered_map<uint64_t, uint32_t> offsetAndHeadIndex;

    // 初始化 Head
    static void initHead(TreeHead *treeHead);

    // 返回新结点Offset，freeList or NVM
    uint64_t findFreeNode(uint64_t preOffset, int &lockIndex);

    // 初始化结点
    void initNewNode(TrieNode *node);

    // 通过 offset 获取结点
    TrieNode *getNodeByOffset(uint64_t offset);

    // 找到 root
    TrieNode *getRoot(NVMDB::RowId logicRowId, uint64_t *rootOffset = nullptr);

    // Undo 空间分配和回收
    void UndoPmemSpace(int extents);

    // ----------------------------------------------------------------------
    // 映射文件
    static void *mapNvmFile(const std::string &name);

    // 卸载文件
    static void unmapNvmFile(void *pmem_addr, size_t len = MAP_INIT_SIZE);

    // 获取最高位 1 所在的位
    static int highestBitOf32(uint32_t x);

    static int highestBitOf64(uint64_t x);

    uint64_t localToGlobalOffset(uint32_t localOffset, int index);

    uint32_t globalTolocalOffset(uint64_t globalOffset);

    // 0、1、2、3 的比特字符串
    static std::string getBitString(uint32_t x);
};
}
#endif // TRIE_TREE_H