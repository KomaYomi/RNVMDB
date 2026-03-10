#include "TrieTree.h"
namespace NVMDB{
void *TrieTree::mapNvmFile(const std::string &name)
{
    void *pmem_addr = nullptr;
    size_t mapped_len{};
    int is_pmem{};
    pmem_addr = pmem_map_file(name.c_str(), MAP_INIT_SIZE, PMEM_FILE_CREATE, 0666, &mapped_len, &is_pmem);
    if (!is_pmem || pmem_addr == nullptr || mapped_len != MAP_INIT_SIZE)
    {
        // 映射错误
        throw std::runtime_error("Can not Map File!");
    }
    return pmem_addr;
}

void TrieTree::unmapNvmFile(void *pmem_addr, size_t len)
{
    if (pmem_unmap(pmem_addr, len) != 0)
    {
        // 解除映射错误
        throw std::runtime_error("Can not Unmap File!");
    }
}

int TrieTree::highestBitOf32(uint32_t x)
{
    if (x == 0)
        return -1; // 特殊情况处理
    return 32 - __builtin_clz(x);
}

int TrieTree::highestBitOf64(uint64_t x)
{
    if (x == 0)
        return -1; // 特殊情况处理
    return 64 - __builtin_clz(x);
}

uint64_t TrieTree::localToGlobalOffset(uint32_t localOffset, int index)
{
    if (index == 0)
    {
        return localOffset;
    }
    else
    {
        return firstFileNodeCounts + (index - 1) * PerFileSize + localOffset;
    }
}

uint32_t TrieTree::globalTolocalOffset(uint64_t globalOffset)
{
    if (globalOffset < firstFileNodeCounts)
    {
        return globalOffset;
    }
    else
    {
        return (globalOffset - firstFileNodeCounts) % PerFileSize;
    }
}

std::string TrieTree::getBitString(uint32_t x)
{
    switch (x)
    {
    case 0:
        return "00";
    case 1:
        return "01";
    case 2:
        return "10";
    case 3:
        return "11";
    default:
        throw std::runtime_error("Invalid input value for getBitString function.");
    }
}

void TrieTree::initHead(TreeHead *treeHead)
{
    treeHead->usedOffsetCount = 0; // 第一个没有使用过的 offset
    treeHead->fileCount = 0;
    treeHead->arrayTail = LocalInvalidOffset;
    treeHead->nowOffset = 0;
    treeHead->flag = OperationType::NONE;
    treeHead->oldArrayTail = -1;
}

/*
 * 返回全局Offset
 * 寻找顺序：空闲 Node
 * 1、当前映射文件的空闲链表;
 * 2、从其它映射文件的空闲链表中找;
 * 3、从usedOffsetCount中分配;
 * （1）空间够用直接分配;
 * （2）空间不够用，先映射新的文件再分配;
 * Undo：每个头最多只有一个在分配，故障重启的时候检查每个头的最后一个即可(需要在外面解锁)
 */
uint64_t TrieTree::findFreeNode(uint64_t preOffset, int &lockIndex)
{
    uint64_t freeOffset;
    uint64_t nowUsedCount;
    // 计算 preOffset 所属的映射文件
    uint32_t index = 0;
    if (preOffset >= firstFileNodeCounts)
    {
        index = (preOffset - firstFileNodeCounts) / PerFileSize + 1;
    }
    // 1、当前映射文件的空闲链表;
    headLocks[index].lock();
    if (head[index]->arrayTail != LocalInvalidOffset)
    {
        head[index]->nowOffset = localToGlobalOffset(head[index]->freeArray[head[index]->arrayTail], index);
        head[index]->oldArrayTail = head[index]->arrayTail;
        head[index]->flag = OperationType::INSERT_FROM_FREE;
        freeOffset = head[index]->nowOffset;
        if (head[index]->arrayTail == 0)
        {
            // freeOffset = head[index]->freeArray[0];
            head[index]->arrayTail = LocalInvalidOffset;
        }
        else
        {
            // freeOffset = head[index]->freeArray[head[index]->arrayTail];
            head[index]->arrayTail--;
        }
        // headLocks[index].unlock();
        lockIndex = index;
        return freeOffset;
    }
    else
    {
        // 2、从其它映射文件的空闲链表中找;
        headLocks[index].unlock();
        // 因为删除，可能存在当前链表有了空闲的;
        for (uint32_t other_index : haveFreeFileNum)
        {
            headLocks[other_index].lock();
            if (head[other_index]->arrayTail != LocalInvalidOffset)
            {
                head[other_index]->nowOffset = localToGlobalOffset(head[other_index]->freeArray[head[other_index]->arrayTail], other_index);
                head[other_index]->oldArrayTail = head[other_index]->arrayTail;
                head[other_index]->flag = OperationType::INSERT_FROM_FREE;
                freeOffset = head[other_index]->nowOffset;
                if (head[other_index]->arrayTail == 0)
                {
                    // freeOffset = head[other_index]->freeArray[0];
                    head[other_index]->arrayTail = LocalInvalidOffset;
                }
                else
                {
                    // freeOffset = head[other_index]->freeArray[head[other_index]->arrayTail];
                    head[other_index]->arrayTail--;
                }
                // headLocks[other_index].unlock();
                lockIndex = other_index;
                return freeOffset;
            }
            headLocks[other_index].unlock();
        }
    }
    // 3、从usedOffsetCount中分配;
    uint32_t fileIndex = 0;
    headLocks[0].lock();
    nowUsedCount = head[0]->usedOffsetCount;
    if (nowUsedCount >= firstFileNodeCounts)
    {
        fileIndex = (nowUsedCount - firstFileNodeCounts) / PerFileSize + 1;
    }
    if (fileIndex > getFileCount())
    {
        // 超出了空间，需要新分配
        void *new_addr = mapNvmFile(m_nvm_directories[fileIndex % m_nvm_directories.size()] + "/" + baseName + "." + std::to_string(fileIndex));
        head[fileIndex] = static_cast<TreeHead *>(new_addr);
        initHead(head[fileIndex]);
        head[0]->fileCount++;
    }
    head[0]->nowOffset = head[0]->usedOffsetCount;
    head[0]->oldArrayTail = -1;
    head[0]->flag = OperationType::INSERT_FROM_USED;
    freeOffset = head[0]->usedOffsetCount++;
    // headLocks[0].unlock();
    lockIndex = 0;
    return freeOffset;
}

// 传入的是全局 offset，在外部解锁
void TrieTree::deleteNode(uint64_t offset, int &lockIndex)
{
    // 计算该 offset 归属的映射文件
    uint32_t index = 0;
    if (offset >= firstFileNodeCounts)
    {
        index = (offset - firstFileNodeCounts) / PerFileSize + 1;
    }
    uint32_t localOffset = globalTolocalOffset(offset);
    headLocks[index].lock();
    head[index]->nowOffset = offset; // check 时需要转为 local
    head[index]->oldArrayTail = head[index]->arrayTail;
    head[index]->flag = OperationType::DELETE;
    if (head[index]->arrayTail == LocalInvalidOffset)
    {
        head[index]->arrayTail = 0;
        head[index]->freeArray[0] = localOffset;
    }
    else
    {
        head[index]->arrayTail++;
        head[index]->freeArray[head[index]->arrayTail] = localOffset;
    }
    lockIndex = index;
}

uint32_t TrieTree::getFileCount()
{
    return head[0]->fileCount;
}

void TrieTree::initNewNode(TrieNode *node)
{
    for (int i = 0; i < 4; i++)
    {
        node->PRowId[i] = InvalidPRowId;
        node->Offset[i] = GlobalInvalidOffset;
        node->locks[i] = 0;
    }
}

// 传入的就是 GlobalOffset
TrieNode *TrieTree::getNodeByOffset(uint64_t offset)
{
    if (offset < firstFileNodeCounts)
    {
        // 在第一个映射文件中
        // return (TrieNode *)((ExtentIndex *)extentIndex + 1) + offset;
        return reinterpret_cast<TrieNode *>(static_cast<ExtentIndex *>(extentIndex) + 1) + offset;
    }
    else
    {
        // 在其他映射文件中
        uint32_t fileIndex = (offset - firstFileNodeCounts) / PerFileSize + 1;
        uint32_t nowOffset = (offset - firstFileNodeCounts) % PerFileSize;
        return reinterpret_cast<TrieNode *>(static_cast<TreeHead *>(head[fileIndex]) + 1) + nowOffset;
    }
}

TrieNode *TrieTree::getRoot(NVMDB::RowId logicRowId, uint64_t *rootOffset)
{
    // 找到对应的 ExtentId
    uint32_t extentId = logicRowId / tuplesPerExtent;
    extentIdLocks[extentId]->lock();
    if (extentIndex->extentIds[extentId] == GlobalInvalidOffset)
    {
        // 没找到 返回 nullptr
        extentIdLocks[extentId]->unlock();
        return nullptr;
    }
    else
    {
        // 找到对应的 root
        uint64_t m_rootOffset = extentIndex->extentIds[extentId];
        if (rootOffset != nullptr)
        {
            *rootOffset = m_rootOffset;
        }
        extentIdLocks[extentId]->unlock();
        return getNodeByOffset(m_rootOffset);
    }
}

/*
 * 插入流程：
 * 1、计算 logicRowId 所属的 Extent 号;
 * 2、根据 Extent 号找到对应的 root;
 * （1）如果 root 不存在，则新建 root;
 * （2）如果 root 存在，则直接找到对应的 root;
 * 3、重新计算 logicRowId，通过该 logicRowId 找对应的 Node;
 * 4、通过后缀寻找到对应的 Node 后插入并放回旧值;
 * （1）如果 Node 存在，则直接找到对应的 Node;
 * （2）如果 Node 不存在，则新建 Node;
 * PS: isNeedLock 分布式锁协议需要内部不释放锁，若为true，则不释放锁，需要外部释放锁！！！默认为false
 */
PRowIdAndVersion TrieTree::insertMap(NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock)
{
    // 在遍历的过程中会对传入的 logicRowId 进行修改，因此需要保存原始的 logicRowId
    NVMDB::RowId previousLogicRowId = logicRowId;
    uint32_t extentId = logicRowId / tuplesPerExtent;
    // nextNode 为当前操作的结点, 获取 root 结点
    TrieNode *nextNode;
    uint64_t preOffset = 0;
    extentIdLocks[extentId]->lock();
    if (extentIndex->extentIds[extentId] == GlobalInvalidOffset)
    {
        // 第一次插入，分配一个 rootNode
        int lockIndex;
        uint64_t rootOffset = findFreeNode(0, lockIndex);
        TrieNode *newRoot = getNodeByOffset(rootOffset);
        initNewNode(newRoot);
        nextNode = newRoot;
        extentIndex->extentIds[extentId] = rootOffset;
        head[lockIndex]->flag = OperationType::NONE;
        headLocks[lockIndex].unlock();
    }
    else
    {
        // 找到对应的 root
        preOffset = extentIndex->extentIds[extentId];
        nextNode = getNodeByOffset(preOffset);
    }
    extentIdLocks[extentId]->unlock();
    logicRowId %= tuplesPerExtent;
    // 用做删除
    TrieNode *preNode = nextNode;
    uint32_t pre_low2bits = logicRowId & 0b11;
    // 依次检查，不存在则 insertNode
    PRowIdAndVersion pRowIdAndVersion{};
    for (size_t i = 0; i < digit; i++)
    {
        uint32_t low2bits = logicRowId & 0b11;
        // 找到logicRowId所属结点
        if (logicRowId >> 2 == 0)
        {
            // 锁住父结点
            preNode->lock_index(pre_low2bits);
            // 如果结点相等，那么肯定被锁住了，且不可能等于 InvalidOffset ，因此可以这样判断
            bool isEqual = (preNode->Offset[pre_low2bits] == nextNode->Offset[low2bits]);
            if (!isEqual)
            {
                // 结点不相等，加锁
                nextNode->lock_index(low2bits);
            }
            pRowIdAndVersion.version = nextNode->locks[low2bits].load();
            bool isDelete = true; // true 代表结点被删除
            NVMDB::RowId oldPhysicalRowId = nextNode->PRowId[low2bits];
            if (oldPhysicalRowId != InvalidPRowId)
            {
                // 有旧值，返回旧值
                pRowIdAndVersion.PRowId = oldPhysicalRowId;
                if (physicalRowId == previousLogicRowId)
                {
                    // 被迁回，删除
                    if (!isEqual)
                    {
                        // 不是树的 root 删除
                        for (uint32_t j = 0; j < 4; j++)
                        {
                            // 当前分支已经被锁住了
                            if (j != low2bits)
                            {
                                nextNode->lock_index(j);
                                // 判断是否还有其它分支，以及PRowId
                                if (nextNode->Offset[j] != GlobalInvalidOffset || nextNode->PRowId[j] != InvalidPRowId)
                                {
                                    isDelete = false;
                                    nextNode->unlock_index(j);
                                    break;
                                }
                                nextNode->unlock_index(j);
                            }
                        }
                        // 还需要判断当前分支是否没有子结点
                        if (isDelete)
                        {
                            // 没有子结点了，删除(回收)
                            if (nextNode->Offset[low2bits] == GlobalInvalidOffset)
                            {
                                // 回收到对应的映射文件, nextNode 要被删除
                                int lockIndex;
                                deleteNode(preNode->Offset[pre_low2bits], lockIndex);
                                preNode->Offset[pre_low2bits] = GlobalInvalidOffset;
                                haveFreeFileNum.insert(lockIndex);
                                head[lockIndex]->flag = OperationType::NONE;
                                headLocks[lockIndex].unlock();
                            }
                        }
                    }
                    else
                    {
                        // 树的 root 不删除结点，但是需要设置 InvalidPRowId
                        isDelete = false;
                    }
                    nextNode->PRowId[low2bits] = InvalidPRowId;
                }
                else
                {
                    // 不是迁回，直接覆盖
                    isDelete = false;
                    nextNode->PRowId[low2bits] = physicalRowId;
                }
            }
            else
            {
                // 插入
                isDelete = false;
                nextNode->PRowId[low2bits] = physicalRowId;
            }
            // 需要把锁传出去
            if (isNeedLock)
            {
                if (isDelete)
                { // 传父结点的锁
                    pRowIdAndVersion.version = preNode->locks[pre_low2bits].load();
                    pRowIdAndVersion.realVersion = &preNode->locks[pre_low2bits]; // 父结点外部解锁
                    if (!isEqual)
                    {
                        // nextNode->unlock_index(low2bits); // 子结点被删除了
                        nextNode->locks[low2bits] = ~nextNode->locks[low2bits];
                    }
                }
                else
                { // 没被删除，传当前结点的锁
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                    if (!isEqual)
                    {
                        pRowIdAndVersion.realVersion = &nextNode->locks[low2bits]; // 子结点外部解锁
                        preNode->unlock_index(pre_low2bits);                       // 结点不相等，父结点必须解锁
                    }
                    else
                    {
                        pRowIdAndVersion.realVersion = &preNode->locks[pre_low2bits]; // 外部解锁
                    }
                }
                return pRowIdAndVersion;
            }
            // 正常解锁流程
            if (!isEqual)
            {
                // 结点不相等，解锁（被 delete 不会影响）
                nextNode->unlock_index(low2bits);
            }
            preNode->unlock_index(pre_low2bits);
            return pRowIdAndVersion;
        }
        else
        {
            // 还没到，判断是否需要插入结点
            uint64_t globalOffset;
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                globalOffset = nextNode->Offset[low2bits];
                // 需要插新的 Node
                if (globalOffset == GlobalInvalidOffset)
                {
                    nextNode->lock_index(low2bits);
                    // 再次判断 offset 防止分配多余空间
                    globalOffset = nextNode->Offset[low2bits];
                    if (globalOffset == GlobalInvalidOffset)
                    {
                        // 最近的 freeNode 所在的偏移 globalOffset
                        int lockIndex;
                        globalOffset = findFreeNode(preOffset, lockIndex);
                        // global 转 local
                        TrieNode *newNode = getNodeByOffset(globalOffset);
                        initNewNode(newNode);
                        nextNode->Offset[low2bits] = globalOffset;
                        head[lockIndex]->flag = OperationType::NONE;
                        headLocks[lockIndex].unlock();
                    }
                    else
                    {
                        preOffset = globalOffset;
                    }
                    nextNode->unlock_index(low2bits);
                    break;
                }
                else
                {
                    preOffset = globalOffset;
                }
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());
            preNode = nextNode;
            pre_low2bits = low2bits;
            // global 转 local
            nextNode = getNodeByOffset(globalOffset);
        }
        logicRowId >>= 2;
    }
}

/*
 * 插入流程：
 * 1、计算 logicRowId 所属的 Extent 号;
 * 2、根据 Extent 号找到对应的 root;
 * （1）如果 root 不存在，则新建 root;
 * （2）如果 root 存在，则直接找到对应的 root;
 * 3、重新计算 logicRowId，通过该 logicRowId 找对应的 Node;
 * 4、通过后缀寻找到对应的 Node 后插入并返回旧值;
 * （1）如果 Node 存在，则直接找到对应的 Node;
 * （2）如果 Node 不存在，则新建 Node;
 * PS: isNeedLock 分布式锁协议需要内部不释放锁，若为true，则不释放锁，需要外部释放锁！！！默认为false
 */
PRowIdAndVersion TrieTree::insertMapOnly(NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock)
{
    uint32_t extentId = logicRowId / tuplesPerExtent;
    // nextNode 为当前操作的结点, 获取 root 结点
    TrieNode *nextNode;
    uint64_t preOffset = 0;
    extentIdLocks[extentId]->lock();
    if (extentIndex->extentIds[extentId] == GlobalInvalidOffset)
    {
        // 第一次插入，分配一个 rootNode
        int lockIndex;
        uint64_t rootOffset = findFreeNode(0, lockIndex);
        TrieNode *newRoot = getNodeByOffset(rootOffset);
        initNewNode(newRoot);
        nextNode = newRoot;
        extentIndex->extentIds[extentId] = rootOffset;
        head[lockIndex]->flag = OperationType::NONE;
        headLocks[lockIndex].unlock();
    }
    else
    {
        // 找到对应的 root
        preOffset = extentIndex->extentIds[extentId];
        nextNode = getNodeByOffset(preOffset);
    }
    extentIdLocks[extentId]->unlock();
    logicRowId %= tuplesPerExtent;
    // 依次检查，不存在则 insertNode
    PRowIdAndVersion pRowIdAndVersion{};
    pRowIdAndVersion.PRowId = InvalidPRowId;
    for (size_t i = 0; i < digit; i++)
    {
        uint32_t low2bits = logicRowId & 0b11;
        // 找到logicRowId所属结点
        if (logicRowId >> 2 == 0)
        {
            nextNode->lock_index(low2bits);
            pRowIdAndVersion.version = nextNode->locks[low2bits].load();
            // 有旧值，返回旧值；没有旧值返回 InvalidPRowId
            if (nextNode->PRowId[low2bits] != InvalidPRowId)
            {
                pRowIdAndVersion.PRowId = nextNode->PRowId[low2bits];
            }
            nextNode->PRowId[low2bits] = physicalRowId;
            if (isNeedLock) // 需要外部解锁
            {
                pRowIdAndVersion.realVersion = &nextNode->locks[low2bits];
            }
            else
            {
                nextNode->unlock_index(low2bits);
            }
            return pRowIdAndVersion;
        }
        else // 还没到相应的结点，判断是否需要插入结点
        {
            uint64_t globalOffset;
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                globalOffset = nextNode->Offset[low2bits];
                // 需要插新的 Node
                if (globalOffset == GlobalInvalidOffset)
                {
                    nextNode->lock_index(low2bits);
                    // 再次判断 offset 防止分配多余空间
                    globalOffset = nextNode->Offset[low2bits];
                    if (globalOffset == GlobalInvalidOffset)
                    {
                        // 最近的 freeNode 所在的偏移 globalOffset
                        int lockIndex;
                        globalOffset = findFreeNode(preOffset, lockIndex);
                        // global 转 local
                        TrieNode *newNode = getNodeByOffset(globalOffset);
                        initNewNode(newNode);
                        nextNode->Offset[low2bits] = globalOffset;
                        head[lockIndex]->flag = OperationType::NONE;
                        headLocks[lockIndex].unlock();
                    }
                    else
                    {
                        preOffset = globalOffset;
                    }
                    nextNode->unlock_index(low2bits);
                    break;
                }
                else
                {
                    preOffset = globalOffset;
                }
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());
            // global 转 local
            nextNode = getNodeByOffset(globalOffset);
        }
        logicRowId >>= 2;
    }
}

/*
 * 修改流程：
 * 能调用这个函数就确保映射项已经存在，即：输入一个logicRowId一定能找到对应的结点
 * 与插入的流程类似，区别在于不需要路径上的结点一定存在
 */
PRowIdAndVersion TrieTree::modifyMap(NVMDB::RowId logicRowId, NVMDB::RowId physicalRowId, bool isNeedLock)
{
    PRowIdAndVersion pRowIdAndVersion{};
    // nextNode 为当前操作的结点, 获取 root 结点
    TrieNode *nextNode = getRoot(logicRowId);
    if (nextNode == nullptr)
    {
        pRowIdAndVersion.isExistRoot = false;
        return pRowIdAndVersion;
    }
    logicRowId %= tuplesPerExtent;
    // 依次检查，不存在则直接返回 InvalidPRowId
    for (int i = 0; i < digit; i++)
    {
        uint32_t low2bits = logicRowId & 0b11;
        // 找到logicRowId所属结点
        if (logicRowId >> 2 == 0)
        {
            nextNode->lock_index(low2bits);
            pRowIdAndVersion.version = nextNode->locks[low2bits].load();
            // 返回旧值
            pRowIdAndVersion.PRowId = nextNode->PRowId[low2bits];
            // 修改
            nextNode->PRowId[low2bits] = physicalRowId;
            if (isNeedLock) // 需要外部解锁
            {
                pRowIdAndVersion.realVersion = &nextNode->locks[low2bits];
            }
            else
            {
                nextNode->unlock_index(low2bits);
            }

            return pRowIdAndVersion;
        }
        else // 没到所属结点
        {
            uint64_t globalOffset;
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    // 获取父结点的 version
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                globalOffset = nextNode->Offset[low2bits];
                // 获取父结点的 realVersion
                pRowIdAndVersion.realVersion = &nextNode->locks[low2bits];
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());

            // 没有子结点 一定不存在
            if (globalOffset == GlobalInvalidOffset)
            {
                pRowIdAndVersion.PRowId = InvalidPRowId;
                pRowIdAndVersion.isExistRoot = false;
                return pRowIdAndVersion;
            }
            nextNode = getNodeByOffset(globalOffset);
        }
        logicRowId >>= 2;
    }
}

/*
 * 查找流程：
 * 1、获取当前 logicRowId 的 root;
 * （1）不存在则返回，isExistRoot = false 相对于 version 优先级最高;
 * 2、重新计算 logicRowId，通过该 logicRowId 找对应的 Node;
 * PS: 返回了 version，没有加锁的 version，不需要任何解锁操作！！！
 */
PRowIdAndVersion TrieTree::searchMap(NVMDB::RowId logicRowId)
{
    // ---------- new add ----------
    uint32_t extentId = logicRowId / tuplesPerExtent;
    // nextNode 为当前操作的结点, 获取 root 结点
    TrieNode *nextNode;
    uint64_t preOffset = 0;
    extentIdLocks[extentId]->lock();
    if (extentIndex->extentIds[extentId] == GlobalInvalidOffset)
    {
        // 第一次插入，分配一个 rootNode
        int lockIndex;
        uint64_t rootOffset = findFreeNode(0, lockIndex);
        TrieNode *newRoot = getNodeByOffset(rootOffset);
        initNewNode(newRoot);
        nextNode = newRoot;
        extentIndex->extentIds[extentId] = rootOffset;
        head[lockIndex]->flag = OperationType::NONE;
        headLocks[lockIndex].unlock();
    }
    else
    {
        // 找到对应的 root
        preOffset = extentIndex->extentIds[extentId];
        nextNode = getNodeByOffset(preOffset);
    }
    extentIdLocks[extentId]->unlock();
    PRowIdAndVersion pRowIdAndVersion{};
    // ---------- new add end ----------
    logicRowId %= tuplesPerExtent;
    // 依次检查，不存在则直接返回 InvalidPRowId
    for (int i = 0; i < digit; i++)
    {
        uint32_t low2bits = logicRowId & 0b11;
        // 找到logicRowId所属结点
        if (logicRowId >> 2 == 0)
        {
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                pRowIdAndVersion.PRowId = nextNode->PRowId[low2bits];
                // 获取结点的 realVersion
                pRowIdAndVersion.realVersion = &nextNode->locks[low2bits];
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());
            return pRowIdAndVersion;
        }
        else
        {
            // 没到所属结点
            uint64_t globalOffset;
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    // 获取父结点的 version
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                globalOffset = nextNode->Offset[low2bits];
                // 获取父结点的 realVersion
                pRowIdAndVersion.realVersion = &nextNode->locks[low2bits];
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());

            // 没有子结点 一定不存在
            if (globalOffset == GlobalInvalidOffset)
            {
                pRowIdAndVersion.PRowId = InvalidPRowId;
                pRowIdAndVersion.isExistRoot = false;
                return pRowIdAndVersion;
            }
            nextNode = getNodeByOffset(globalOffset);
        }
        logicRowId >>= 2;
    }
}

/*
 * 删除流程：
 * 1、获取当前 logicRowId 的 root;
 * （1）不存在则返回，isExistRoot = false，返回 InvalidPRowId;
 * 2、重新计算 logicRowId，通过该 logicRowId 找对应的 Node;
 * 3、不会递归删除父结点(root 结点在此方法中不会被删除);
 * PS：在删除前需要查询一下
 */
PRowIdAndVersion TrieTree::deleteMap(NVMDB::RowId logicRowId)
{
    PRowIdAndVersion pRowIdAndVersion{};
    pRowIdAndVersion.PRowId = InvalidPRowId;
    uint64_t rootOffset = 0;
    // nextNode 为当前操作的结点, 获取 root 结点
    TrieNode *nextNode = getRoot(logicRowId, &rootOffset);
    if (nextNode == nullptr)
    {
        pRowIdAndVersion.isExistRoot = false;
        return pRowIdAndVersion;
    }
    logicRowId %= tuplesPerExtent;
    TrieNode *preNode = nextNode;
    // 依次检查
    uint32_t pre_low2bits = logicRowId & 0b11;
    uint32_t low2bits;
    uint64_t globalOffset;
    for (size_t i = 0; i < digit; i++)
    {
        low2bits = logicRowId & 0b11;
        // 找到 logicRowId 所属结点
        if (logicRowId >> 2 == 0)
        {
            // 锁住父结点
            preNode->lock_index(pre_low2bits);
            // 如果结点相等，那么肯定被锁住了，且不可能等于 InvalidOffset ，因此可以这样判断
            bool isEqual = (preNode->Offset[pre_low2bits] == nextNode->Offset[low2bits]);
            // 锁 logicRowId 所属结点 (判断是否是同一个，相同不能重复加锁)
            if (isEqual)
            {
                // 只有需要删除的 logicRowId 在 root 时才可能相等
                pRowIdAndVersion.PRowId = nextNode->PRowId[low2bits];
                nextNode->PRowId[low2bits] = InvalidPRowId;
            }
            else
            {
                // 不相等则对当前结点加锁
                nextNode->lock_index(low2bits);
                pRowIdAndVersion.PRowId = nextNode->PRowId[low2bits];
                nextNode->PRowId[low2bits] = InvalidPRowId;
                // 判断该结点的其它分支
                bool isDelete = true;
                for (uint32_t j = 0; j < 4; j++)
                {
                    // 当前分支已经被锁住了
                    if (j != low2bits)
                    {
                        nextNode->lock_index(j);
                        // 判断是否还有其它分支，以及PRowId
                        if (nextNode->Offset[j] != GlobalInvalidOffset || nextNode->PRowId[j] != InvalidPRowId)
                        {
                            isDelete = false;
                            nextNode->unlock_index(j);
                            break;
                        }
                        nextNode->unlock_index(j);
                    }
                }
                // 还需要判断当前分支是否没有子结点
                if (isDelete)
                {
                    // 没有子结点了，删除(回收)
                    if (nextNode->Offset[low2bits] == GlobalInvalidOffset)
                    {
                        // 回收到对应的映射文件
                        int lockIndex;
                        deleteNode(preNode->Offset[pre_low2bits], lockIndex);
                        preNode->Offset[pre_low2bits] = GlobalInvalidOffset;
                        haveFreeFileNum.insert(lockIndex);
                        head[lockIndex]->flag = OperationType::NONE;
                        headLocks[lockIndex].unlock();
                    }
                }
                nextNode->unlock_index(low2bits);
            }
            preNode->unlock_index(pre_low2bits);
            return pRowIdAndVersion;
        }
        else
        { // 没到所属结点
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                globalOffset = nextNode->Offset[low2bits];
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());

            // 错误情况，返回不存在
            if (globalOffset == GlobalInvalidOffset)
            {
                pRowIdAndVersion.isExistRoot = false;
                return pRowIdAndVersion;
            }

            preNode = nextNode;
            pre_low2bits = low2bits;
            nextNode = getNodeByOffset(globalOffset);
        }
        logicRowId >>= 2;
    }
}

/*
 * nowPRowId（当前在映射表的RowId）
 * if currentPhysicalRowId != nowPRowId 不处理                     返回 false
 * if currentPhysicalRowId == nowPRowId 更新为 oldPhysicalRowId    返回 true，返回锁，若被删除则返回父结点的
 *     if oldPhysicalRowId == logicRowId 删除
 *     else rollback 为 oldPhysicalRowId
 */
PRowIdAndVersion TrieTree::rollbackPhysicalRowId(NVMDB::RowId logicRowId, NVMDB::RowId currentPhysicalRowId, NVMDB::RowId oldPhysicalRowId)
{
    // 在遍历的过程中会对传入的 logicRowId 进行修改，因此需要保存原始的 logicRowId
    NVMDB::RowId previousLogicRowId = logicRowId;
    uint32_t extentId = logicRowId / tuplesPerExtent;
    // nextNode 为当前操作的结点, 获取 root 结点
    TrieNode *nextNode;
    uint64_t preOffset = 0;
    extentIdLocks[extentId]->lock();
    if (extentIndex->extentIds[extentId] == GlobalInvalidOffset)
    {
        // 第一次插入，分配一个 rootNode
        int lockIndex;
        uint64_t rootOffset = findFreeNode(0, lockIndex);
        TrieNode *newRoot = getNodeByOffset(rootOffset);
        initNewNode(newRoot);
        nextNode = newRoot;
        extentIndex->extentIds[extentId] = rootOffset;
        head[lockIndex]->flag = OperationType::NONE;
        headLocks[lockIndex].unlock();
    }
    else
    {
        // 找到对应的 root
        preOffset = extentIndex->extentIds[extentId];
        nextNode = getNodeByOffset(preOffset);
    }
    extentIdLocks[extentId]->unlock();
    // 用做删除
    TrieNode *preNode = nextNode;
    logicRowId %= tuplesPerExtent;
    uint32_t pre_low2bits = logicRowId & 0b11;
    // 依次检查，不存在则 insertNode
    PRowIdAndVersion pRowIdAndVersion{};
    for (size_t i = 0; i < digit; i++)
    {
        uint32_t low2bits = logicRowId & 0b11;
        // 找到logicRowId所属结点
        if (logicRowId >> 2 == 0)
        {
            // 锁住父结点
            preNode->lock_index(pre_low2bits);
            // 如果结点相等，那么肯定被锁住了，且不可能等于 InvalidOffset ，因此可以这样判断
            bool isEqual = (preNode->Offset[pre_low2bits] == nextNode->Offset[low2bits]);
            if (!isEqual)
            {
                nextNode->lock_index(low2bits);
            }
            // 获取旧值
            NVMDB::RowId nowPRowId = nextNode->PRowId[low2bits];
            if (nowPRowId != currentPhysicalRowId && nowPRowId != InvalidPRowId)
            {
                // 不需要更新
                if (!isEqual)
                {
                    nextNode->unlock_index(low2bits);
                }
                preNode->unlock_index(pre_low2bits);
                pRowIdAndVersion.isRollback = false;
                return pRowIdAndVersion;
            }
            else
            {
                bool isDelete = true;
                // 需要更新
                if (oldPhysicalRowId == previousLogicRowId && nowPRowId != InvalidPRowId)
                {
                    if (!isEqual)
                    {
                        // 删除结点
                        for (uint32_t j = 0; j < 4; j++)
                        {
                            // 当前分支已经被锁住了
                            if (j != low2bits)
                            {
                                nextNode->lock_index(j);
                                // 判断是否还有其它分支，以及PRowId
                                if (nextNode->Offset[j] != GlobalInvalidOffset || nextNode->PRowId[j] != InvalidPRowId)
                                {
                                    isDelete = false;
                                    nextNode->unlock_index(j);
                                    break;
                                }
                                nextNode->unlock_index(j);
                            }
                        }
                        // 还需要判断当前分支是否没有子结点
                        if (isDelete)
                        {
                            // 没有子结点了，删除(回收)
                            if (nextNode->Offset[low2bits] == GlobalInvalidOffset)
                            {
                                // 回收到对应的映射文件, nextNode 要被删除
                                int lockIndex;
                                deleteNode(preNode->Offset[pre_low2bits], lockIndex);
                                preNode->Offset[pre_low2bits] = GlobalInvalidOffset;
                                haveFreeFileNum.insert(lockIndex);
                                head[lockIndex]->flag = OperationType::NONE;
                                headLocks[lockIndex].unlock();
                            }
                        }
                        nextNode->PRowId[low2bits] = InvalidPRowId;
                    }
                    else
                    {
                        isDelete = false;
                        nextNode->PRowId[low2bits] = InvalidPRowId;
                    }
                }
                else
                {
                    if (currentPhysicalRowId != previousLogicRowId && nowPRowId == InvalidPRowId)
                    {
                        // 不需要更新
                        pRowIdAndVersion.isRollback = false;
                        if (!isEqual)
                        {
                            nextNode->unlock_index(low2bits);
                        }
                        preNode->unlock_index(pre_low2bits);
                        return pRowIdAndVersion;
                    }
                    else
                    {
                        // rollback
                        isDelete = false;
                        nextNode->PRowId[low2bits] = oldPhysicalRowId;
                    }
                }
                if (isDelete)
                { // 传父结点的锁
                    pRowIdAndVersion.version = preNode->locks[pre_low2bits].load();
                    pRowIdAndVersion.realVersion = &preNode->locks[pre_low2bits]; // 父结点外部解锁
                    if (!isEqual)
                    {
                        // nextNode->unlock_index(low2bits); // 子结点被删除了
                        nextNode->locks[low2bits] = ~nextNode->locks[low2bits];
                    }
                }
                else
                { // 结点没被删除，传子结点，并且父结点解锁
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                    if (!isEqual)
                    {
                        pRowIdAndVersion.realVersion = &nextNode->locks[low2bits]; // 子结点外部解锁
                        preNode->unlock_index(pre_low2bits);                       // 结点不相等，父结点必须解锁
                    }
                    else
                    {
                        pRowIdAndVersion.realVersion = &preNode->locks[pre_low2bits]; // 外部解锁
                    }
                }
                pRowIdAndVersion.isRollback = true;
                DCHECK(pRowIdAndVersion.version == pRowIdAndVersion.realVersion->load());
                return pRowIdAndVersion;
            }
        }
        else
        {
            // 还没到，判断是否存在子结点
            uint64_t globalOffset;
            do
            {
                // 确保当前无锁 乐观读
                do
                {
                    pRowIdAndVersion.version = nextNode->locks[low2bits].load();
                } while ((pRowIdAndVersion.version & 0b1) == 0b1);
                globalOffset = nextNode->Offset[low2bits];
                // 没有子结点，需要插新的 Node
                if (globalOffset == GlobalInvalidOffset)
                {
                    nextNode->lock_index(low2bits);
                    // 再次判断 offset 防止分配多余空间
                    globalOffset = nextNode->Offset[low2bits];
                    if (globalOffset == GlobalInvalidOffset)
                    {
                        // 最近的 freeNode 所在的偏移 globalOffset
                        int lockIndex;
                        globalOffset = findFreeNode(preOffset, lockIndex);
                        // global 转 local
                        TrieNode *newNode = getNodeByOffset(globalOffset);
                        initNewNode(newNode);
                        nextNode->Offset[low2bits] = globalOffset;
                        head[lockIndex]->flag = OperationType::NONE;
                        headLocks[lockIndex].unlock();
                    }
                    else
                    {
                        preOffset = globalOffset;
                    }
                    nextNode->unlock_index(low2bits);
                    break;
                }
                else
                {
                    preOffset = globalOffset;
                }
                std::this_thread::yield();
            } while (pRowIdAndVersion.version != nextNode->locks[low2bits].load());
            preNode = nextNode;
            pre_low2bits = low2bits;
            // global 转 local
            nextNode = getNodeByOffset(globalOffset);
        }
        logicRowId >>= 2;
    }
}

/*
 * 删除 Extent 流程：
 * 1、找到对应 ExtentId 的 root 结点;
 * 2、广度优先删除结点;
 * 返回类型：std::vector<std::pair<LogicRowId，PhysicalRowId>>;
 * true: 删除结点(不会读取数据),false: 保留结点(读取数据)
 */
std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> TrieTree::deleteExtent(uint32_t extentId, bool isDelete)
{
    // 找到对应的 root
    uint64_t rootOffset = 0;
    std::vector<std::pair<uint64_t, std::string>> offsets;          // 当前层级的
    std::vector<std::pair<uint64_t, std::string>> nextLevelOffsets; // 下一层的
    std::vector<std::pair<uint64_t, std::string>> allOffsets;       // 所有的
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> lAPRowIds;
    extentIdLocks[extentId]->lock();
    rootOffset = extentIndex->extentIds[extentId];
    if (rootOffset == GlobalInvalidOffset)
    {
        extentIdLocks[extentId]->unlock();
        return {};
    }
    offsets.emplace_back(rootOffset, "");
    allOffsets.emplace_back(rootOffset, "");
    do
    {
        nextLevelOffsets.clear();
        for (const auto &offset : offsets)
        {
            TrieNode *node = getNodeByOffset(offset.first);
            for (int i = 0; i < 4; i++)
            {
                std::string bits = getBitString(i) + offset.second;
                if (node->PRowId[i] != InvalidPRowId && (!isDelete))
                {
                    lAPRowIds.emplace_back(
                        extentId * tuplesPerExtent + static_cast<NVMDB::RowId>(std::stoul(bits, nullptr, 2)),
                        node->PRowId[i]);
                }
                if (node->Offset[i] != GlobalInvalidOffset)
                {
                    nextLevelOffsets.emplace_back(node->Offset[i], bits);
                    allOffsets.emplace_back(node->Offset[i], bits);
                }
            }
        }
        offsets.clear();
        offsets = nextLevelOffsets;
    } while (!nextLevelOffsets.empty());
    if (isDelete)
    {
        for (auto item : std::vector<std::pair<uint64_t, std::string>>(allOffsets.rbegin(), allOffsets.rend()))
        {
            int lockIndex;
            deleteNode(item.first, lockIndex);
            haveFreeFileNum.insert(lockIndex);
            head[lockIndex]->flag = OperationType::NONE;
            headLocks[lockIndex].unlock();
        }
        extentIndex->extentIds[extentId] = GlobalInvalidOffset;
    }
    extentIdLocks[extentId]->unlock();
    return lAPRowIds;
}

std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> TrieTree::traverseTrieTree()
{
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> lAPRowIds;
    for (int i = 0; i < m_extentNum; i++)
    {
        auto res = deleteExtent(i, false);
        if(res.empty()){
            continue;
        }
        for (auto &pair : res)
        {
            lAPRowIds.emplace_back(pair.first, pair.second);
        }
    }
    return lAPRowIds;
}

std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> TrieTree::traverseTrieTreeAll()
{
    std::vector<std::pair<NVMDB::RowId, NVMDB::RowId>> lAPRowIds;
    for (int i = 0; i < MaxExtentCountPerTable; i++)
    {
        auto res = deleteExtent(i, false);
        if(res.empty()){
            continue;
        }
        for (auto &pair : res)
        {
            lAPRowIds.emplace_back(pair.first, pair.second);
        }
    }
    return lAPRowIds;
}

/*
 * 恢复 NVM 空间：传入此表最多有多少个extent
 * 1、获取需要 Undo 的 index 以及 offset
 * 2、无锁遍历树：若遇到 version 为奇数，则恢复为偶数；查看 offset 是否在树中
 * 3、按照flag进行处理
 */
void TrieTree::UndoPmemSpace(int extents)
{
    std::set<uint32_t> existIndex;
    // 遍历映射表
    for (int i = 0; i < extents; i++)
    {
        // BFS
        uint64_t rootOffset = extentIndex->extentIds[i];
        if (rootOffset == GlobalInvalidOffset)
        {
            continue;
        }
        std::vector<uint64_t> offsets;
        std::vector<uint64_t> nextLevelOffsets;
        offsets.emplace_back(rootOffset);
        do
        {
            nextLevelOffsets.clear();
            for (const auto &offset : offsets)
            {
                if (existIndex.size() < offsetAndHeadIndex.size())
                {
                    auto it = offsetAndHeadIndex.find(offset);
                    if (it != offsetAndHeadIndex.end())
                    {
                        existIndex.emplace(it->second);
                    }
                }
                TrieNode *node = getNodeByOffset(offset);
                for (int i = 0; i < 4; i++)
                {
                    // 恢复锁
                    if (node->locks[i] % 2 != 0)
                    {
                        node->locks[i]++;
                    }
                    if (node->Offset[i] != GlobalInvalidOffset)
                    {
                        nextLevelOffsets.emplace_back(node->Offset[i]);
                    }
                }
            }
            offsets.clear();
            offsets = nextLevelOffsets;
        } while (!nextLevelOffsets.empty());
    }
    for (auto item : offsetAndHeadIndex)
    {
        auto it = existIndex.find(item.second);
        bool isExist = it == existIndex.end() ? false : true;
        switch (head[item.second]->flag)
        {
        case OperationType::INSERT_FROM_FREE:
            if (!isExist)
            {
                if (head[item.second]->arrayTail != head[item.second]->oldArrayTail)
                {
                    head[item.second]->arrayTail = head[item.second]->oldArrayTail;
                }
            }
            head[item.second]->flag = OperationType::NONE;
            break;
        case OperationType::INSERT_FROM_USED:
            if (!isExist)
            {
                if (item.first != head[item.second]->usedOffsetCount)
                {
                    head[item.second]->usedOffsetCount = item.first;
                }
            }
            head[item.second]->flag = OperationType::NONE;
            break;
        case OperationType::DELETE:
            if (isExist)
            {
                head[item.second]->arrayTail = head[item.second]->oldArrayTail;
            }
            head[item.second]->flag = OperationType::NONE;
            break;
        default:
            throw std::runtime_error("Unknow OperationType");
            break;
        }
    }
}
} // namespace NVMDB