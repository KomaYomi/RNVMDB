#include <iostream>
#include <vector>
#include <thread>
#include <cassert>
#include <algorithm>
#include <fstream>
#include "mapping_table/TrieTree.h"
#include "mapping_table/MappingTableManager.h"

using namespace NVMDB;

void insertXX(TrieTree *tree, int x[], int len) {
    for (int i = 0; i < len; i++) {
        tree->insertMap(x[i], x[i] + 40000, false);
    }
}

void insert(TrieTree *tree, uint32_t start, uint32_t end) {
    for (uint32_t i = start; i < end; i++) {
        tree->insertMap(i, i + 40000, false);
    }
}

void insertSame(TrieTree *tree, uint32_t start, uint32_t end) {
    for (uint32_t i = start; i < end; i++) {
        tree->insertMap(i, i, false);
    }
}

void deleteM(TrieTree *tree, std::vector<uint32_t> random_numbers) {
    for (uint32_t x: random_numbers) {
        tree->deleteMap(x);
    }
}

void search(TrieTree *tree, std::vector<uint32_t> random_numbers) {
    for (uint32_t x: random_numbers) {
        std::cout << "logicRowId = " << x << "；physicalRowId = " << tree->searchMap(x).PRowId << std::endl;
        assert(tree->searchMap(x).PRowId == (uint64_t) (x + 40000));
    }
}

void writeVectorToFile(const std::string &filename, const std::vector<uint32_t> &vec) {
    std::ofstream outFile(filename, std::ios::binary);
    if (!outFile) {
        std::cerr << "Error opening file for writing: " << filename << std::endl;
        return;
    }

    size_t size = vec.size();
    outFile.write(reinterpret_cast<const char *>(&size), sizeof(size));
    outFile.write(reinterpret_cast<const char *>(vec.data()), size * sizeof(uint32_t));

    outFile.close();
}

std::vector<uint32_t> readVectorFromFile(const std::string &filename) {
    std::ifstream inFile(filename, std::ios::binary);
    if (!inFile) {
        std::cerr << "Error opening file for reading: " << filename << std::endl;
        return {};
    }

    size_t size = 0;
    inFile.read(reinterpret_cast<char *>(&size), sizeof(size));

    std::vector<uint32_t> vec(size);
    inFile.read(reinterpret_cast<char *>(vec.data()), size * sizeof(uint32_t));

    inFile.close();
    return vec;
}

int main() {
    // 重启
//    uint32_t tableIds[2] = {123,456};
//    uint32_t tups[2] = {5000,5000};
//    MappingTableManager mappingTableManager(false, tableIds, tups,2);
    // 新建
//    MappingTableManager mappingTableManager(true);
//    mappingTableManager.addMappingTable(123, 5000);
//    mappingTableManager.addMappingTable(456, 5000);

    // ----------读写冲突----------
    /*std::thread *ts[4];
    for (int i = 0; i < 3; i++) {
        ts[i] = new std::thread(insert, mappingTableManager.mappingTables[123], i * 10000, i * 10000 + 10000);
    }
    ts[0]->join(); // 先插入前 10000 条数据
    std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = " << 9999 << "；physicalRowId = "
              << mappingTableManager.mappingTables[123]->searchMap(9999).PRowId
              << std::endl;
    assert(mappingTableManager.mappingTables[123]->searchMap(9999).PRowId == (uint64_t) (9999 + 40000));

    // 创建一个包含所有可能值的集合
    std::vector<int> all_numbers(10000 - 0 + 1);
    std::iota(all_numbers.begin(), all_numbers.end(), 0);

    // 随机打乱所有可能值
    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(all_numbers.begin(), all_numbers.end(), g);

    // 选择前5000个值读取
    std::vector<uint32_t> random_numbers(all_numbers.begin(), all_numbers.begin() + 5000);
    ts[3] = new std::thread(search, mappingTableManager.mappingTables[123], random_numbers);
    std::cout << "--------------------------------------------------" << std::endl;
    for (int i = 1; i < 4; i++) {
        ts[i]->join();
    }
    std::cout << "--------------------------------------------------" << std::endl;
    for (int i = 0; i < 30000; i++) {
        if(i < 100 || i > 29000){
            PRowIdAndVersion pRowIdAndVersion = mappingTableManager.mappingTables[123]->searchMap(i);
            std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = " << i << "；physicalRowId = " << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version <<std::endl;
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 40000));
        }else{
            PRowIdAndVersion pRowIdAndVersion = mappingTableManager.mappingTables[123]->searchMap(i);
            std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = " << i << "；physicalRowId = " << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version <<std::endl;
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 40000));
        }
    }*/

    // ----------写写冲突----------
    /*std::thread *ts[2];
    int a[8] = {0, 16, 256, 4096, 65536, 1048576, 16777216, 268435456};
    int b[8] = {4, 64, 1024, 16384, 262144, 4194304, 67108864, 1073741824};
    ts[0] = new std::thread(insertXX, mappingTableManager.mappingTables[123], a, 8);
    ts[1] = new std::thread(insertXX, mappingTableManager.mappingTables[123], b, 8);
//    int a[4] = {0, 16, 256, 4096};
//    int b[3] = {4, 64, 1024};
//    ts[0] = new std::thread(insertXX, mappingTableManager.mappingTables[123], a, 4);
//    ts[1] = new std::thread(insertXX, mappingTableManager.mappingTables[123], b, 3);
    for (int i = 0; i < 2; i++) {
        ts[i]->join();
    }
//    for (int i = 0; i < 4; i++) {
//        std::cout << "tree.getUsed()：" << mappingTableManager.mappingTables[123]->getUsed() << "---logicRowId = "
//                  << a[i] << "：physicalRowId = "
//                  << mappingTableManager.mappingTables[123]->searchMap(a[i]).PRowId << std::endl;
//        assert(mappingTableManager.mappingTables[123]->searchMap(a[i]).PRowId == (uint64_t) (a[i] + 40000));
//
//    }
//    for (int i = 0; i < 3; i++) {
//        std::cout << "tree.getUsed()：" << mappingTableManager.mappingTables[123]->getUsed() << "---logicRowId = "
//                  << b[i] << "：physicalRowId = "
//                  << mappingTableManager.mappingTables[123]->searchMap(b[i]).PRowId << std::endl;
//        assert(mappingTableManager.mappingTables[123]->searchMap(b[i]).PRowId == (uint64_t) (b[i] + 40000));
//    }
    for (int i = 0; i < 8; i++) {
        std::cout << "tree.getUsed()：" << mappingTableManager.mappingTables[123]->getUsed() << "---logicRowId = "
                  << a[i] << "：physicalRowId = "
                  << mappingTableManager.mappingTables[123]->searchMap(a[i]).PRowId << std::endl;
        std::cout << "tree.getUsed()：" << mappingTableManager.mappingTables[123]->getUsed() << "---logicRowId = "
                  << b[i] << "：physicalRowId = "
                  << mappingTableManager.mappingTables[123]->searchMap(b[i]).PRowId << std::endl;
        assert(mappingTableManager.mappingTables[123]->searchMap(a[i]).PRowId == (uint64_t) (a[i] + 40000));
        assert(mappingTableManager.mappingTables[123]->searchMap(b[i]).PRowId == (uint64_t) (b[i] + 40000));
    }*/

    // ----------插入和插入(L == P) 冲突----------
    /*std::thread *ts[4];
    ts[0] = new std::thread(insert, mappingTableManager.mappingTables[123], 0, 15000);
    ts[1] = new std::thread(insertSame, mappingTableManager.mappingTables[123], 9000, 13000);
    ts[2] = new std::thread(insert, mappingTableManager.mappingTables[123], 15000, 20000);
    ts[3] = new std::thread(insertSame, mappingTableManager.mappingTables[123], 16000, 17000);
    for (int i = 0; i < 4; i++) {
        ts[i]->join();
    }
    std::this_thread::sleep_for(std::chrono::seconds(10));
    std::cout << "tree.getFileCount()：" << mappingTableManager.mappingTables[123]->getFileCount() << std::endl;
    for (int i = 0; i < 20000; i++) {
        PRowIdAndVersion pRowIdAndVersion = mappingTableManager.mappingTables[123]->searchMap(i);
        if ((i >= 9000 && i < 13000) || (i >= 16000 && i < 17000)) {
            if (pRowIdAndVersion.PRowId != InvalidPRowId) {
                std::cout << "tree.getUsed()：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = "
                          << i << "；physicalRowId = " << pRowIdAndVersion.PRowId
                          << "；版本号为：" << pRowIdAndVersion.version << std::endl;
                assert(pRowIdAndVersion.PRowId == InvalidPRowId);
            }
        } else {
            assert(mappingTableManager.mappingTables[123]->searchMap(i).PRowId == (uint64_t) (i + 40000));
        }
    }*/

    // ---------- 扩展 ----------
    /*std::cout << "-------------------- 插入 --------------------" << std::endl;
    //  重启需要注释
    for (uint32_t i = 0; i < 8388604; i++) {
        mappingTableManager.insertItem(123, i, i + 1);
    }
    for (uint32_t i = 0; i < 8388604; i++) {
        mappingTableManager.insertItem(456, i, i + 1);
    }
    std::cout << "------------------------------------------" << std::endl;

    std::cout << "------------------表123------------------------" << std::endl;
    std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << std::endl;
    std::cout << "映射文件数：" << mappingTableManager.mappingTables[123]->getFileCount() << std::endl;
    for (uint32_t i = 0; i <= mappingTableManager.mappingTables[123]->getFileCount(); i++) {
        std::cout << "空闲Node数：" << mappingTableManager.mappingTables[123]->getHeadArrayTail(i) << std::endl;
    }
    for (uint32_t i = 0; i < 8388604; i++) {
        PRowIdAndVersion pRowIdAndVersion = mappingTableManager.searchItem(123, i);
        assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        if (pRowIdAndVersion.PRowId != (uint64_t) ((uint64_t) i + 1)) {
            std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = " << i
                      << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version << std::endl;
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        }
    }
    std::cout << "------------------------------------------" << std::endl;

    std::cout << "------------------表456------------------------" << std::endl;
    std::cout << "分配结点数：" << mappingTableManager.mappingTables[456]->getUsed() << std::endl;
    std::cout << "映射文件数：" << mappingTableManager.mappingTables[456]->getFileCount() << std::endl;
    for (uint32_t i = 0; i <= mappingTableManager.mappingTables[456]->getFileCount(); i++) {
        std::cout << "空闲Node数：" << mappingTableManager.mappingTables[456]->getHeadArrayTail(i) << std::endl;
    }
    for (uint32_t i = 0; i < 8388604; i++) {
        PRowIdAndVersion pRowIdAndVersion = mappingTableManager.searchItem(456, i);
        assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        if (pRowIdAndVersion.PRowId != (uint64_t) ((uint64_t) i + 1)) {
            std::cout << "分配结点数：" << mappingTableManager.mappingTables[456]->getUsed() << "；logicRowId = " << i
                      << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version << std::endl;
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        }
    }
    std::cout << "------------------------------------------" << std::endl;*/

    // ---------- 删除 Extent ----------
    /*std::cout << "-------------------- 插入 --------------------" << std::endl;
    //  重启需要注释
    for (uint32_t i = 0; i < 8388604; i++) {
        mappingTableManager.insertItem(123, i, i + 1);
    }
    std::cout << "------------------------------------------" << std::endl;
    std::cout << "------------------表123------------------------" << std::endl;
    std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << std::endl;
    std::cout << "映射文件数：" << mappingTableManager.mappingTables[123]->getFileCount() << std::endl;
    for (uint32_t i = 0; i <= mappingTableManager.mappingTables[123]->getFileCount(); i++) {
        std::cout << "空闲Node数：" << mappingTableManager.mappingTables[123]->getHeadArrayTail(i) << std::endl;
    }
    for (uint32_t i = 0; i < 8388604; i++) {
        PRowIdAndVersion pRowIdAndVersion = mappingTableManager.searchItem(123, i);
        assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        if (pRowIdAndVersion.PRowId != (uint64_t) ((uint64_t) i + 1)) {
            std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = " << i
                      << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version << std::endl;
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        }
    }
    std::cout << "------------------------------------------" << std::endl;
    std::cout << "-------------------- 删除 Extent --------------------" << std::endl;
    auto deleteE = mappingTableManager.deleteExtent(123, 2, false);
    for (auto item: deleteE) {
        assert(item.first + 1 == item.second);
    }
    std::cout << "------------------------------------------" << std::endl;

    std::cout << "-------------------- 检查是否删除 --------------------" << std::endl;
    std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << std::endl;
    std::cout << "映射文件数：" << mappingTableManager.mappingTables[123]->getFileCount() << std::endl;
    for (uint32_t i = 0; i <= mappingTableManager.mappingTables[123]->getFileCount(); i++) {
        std::cout << "空闲Node数：" << mappingTableManager.mappingTables[123]->getHeadArrayTail(i) << std::endl;
    }
    std::cout << "------------------------------------------" << std::endl;

    std::cout << "-------------------- 读取 Extent --------------------" << std::endl;
    for (uint32_t i = 0; i < 20000; i++) {
        PRowIdAndVersion pRowIdAndVersion = mappingTableManager.searchItem(123, i);
        if (pRowIdAndVersion.PRowId != (uint64_t) ((uint64_t) i + 1)) {
            std::cout << "分配结点数：" << mappingTableManager.mappingTables[123]->getUsed() << "；logicRowId = " << i
                      << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version << std::endl;
             assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        }
    }
    std::cout << "------------------------------------------" << std::endl;*/


    // -------------------- old test --------------------
    // ---------- delete 测试 ----------
    /*std::thread *ts[4];
    for (int i = 0; i < 3; i++) {
        ts[i] = new std::thread(insert, &tree, i * 10000, i * 10000 + 10000);
    }
    ts[0]->join(); // 先插入前 10000 条数据
    std::cout << "分配结点数：" << tree.getUsed() << "；logicRowId = " << 9999 << "；physicalRowId = "
              << tree.searchMap(9999).PRowId
              << std::endl;
    assert(tree.searchMap(9999).PRowId == (uint64_t) (9999 + 40000));

    // 创建一个包含所有可能值的集合
    std::vector<uint32_t> all_numbers(10001);
    std::iota(all_numbers.begin(), all_numbers.end(), 0);

    // 随机打乱所有可能值
    std::random_device rd;
    std::mt19937 g(rd());
    std::shuffle(all_numbers.begin(), all_numbers.end(), g);

    // 选择前5000个值
    std::vector<uint32_t> random_numbers(all_numbers.begin(), all_numbers.begin() + 6000);
    writeVectorToFile(filePath,random_numbers);
    ts[3] = new std::thread(deleteM, &tree, random_numbers);
    std::cout << "--------------------------------------------------" << std::endl;
    for (int i = 1; i < 4; i++) {
        ts[i]->join();
    }
    std::cout << "--------------------------------------------------" << std::endl;
    std::vector<uint32_t > random_numbers = readVectorFromFile(filePath);
    for (uint32_t i = 0; i < 30000; i++) {
        PRowIdAndVersion pRowIdAndVersion = tree.searchMap(i);
        auto it = std::find(random_numbers.begin(), random_numbers.end(), i);
        if (it != random_numbers.end()) {
            std::cout << "分配结点数：" << tree.getUsed() << "；logicRowId = " << i << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << std::endl;
            assert(tree.searchMap(i).PRowId == InvalidPRowId);
        } else {
            if (i < 100 || i > 29000) {
                std::cout << "分配结点数：" << tree.getUsed() << "；logicRowId = " << i << "；physicalRowId = "
                          << pRowIdAndVersion.PRowId
                          << std::endl;
            }
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 40000));
        }
    }*/

    // ----------扩展测试----------
    // 插入

    /*std::cout << "-------------------- 插入 --------------------" << std::endl;
    {
        Timer timer_insert("TrieTree插入时间测试");
        for (uint32_t i = 0; i < 4194302; i++) {
            tree.insertMap(i, i + 1);
        }
    }
    std::cout << "---------------------------------------------" << std::endl;
    // 读取
    std::cout << "-------------------- 读取 --------------------" << std::endl;
    std::cout << "分配结点数：" << tree.getUsed() << std::endl;
    std::cout << "映射文件数：" << tree.getFileCount() << std::endl;
    for (uint32_t i = 0; i <= tree.getFileCount(); i++) {
        std::cout << "空闲Node数：" << tree.getHeadArrayTail(i) << std::endl;
    }

    {
        Timer timer_search("TrieTree查找时间测试");
        for (uint32_t i = 0; i < 4194302; i++) {
            PRowIdAndVersion pRowIdAndVersion = tree.searchMap(i);
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
            if (pRowIdAndVersion.PRowId != (uint64_t) ((uint64_t) i + 1)) {
                std::cout << "分配结点数：" << tree.getUsed() << "；logicRowId = " << i << "；physicalRowId = "
                          << pRowIdAndVersion.PRowId
                          << "；版本号为：" << pRowIdAndVersion.version << std::endl;
                assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
            }
        }
    }
    std::cout << "-------------------- hashMap --------------------" << std::endl;
    PmemHashMap hashMap(HASHMAP_PATH, "hashMap", 1024 * 1024 * 1024);
//    PmemHashMap hashMap(HASHMAP_PATH, "hashMap", 512 * 1024 * 1024);
//    PmemHashMap hashMap(HASHMAP_PATH, "hashMap", 1024 * 1024 * 1024);
    {
        Timer timer_hashmap("hashMap插入时间测试");
        for (uint32_t i = 0; i < 4194302; i++) {
            hashMap.insert(i, i + 1);
        }
    }
    std::cout << "-------------------- 读取 --------------------" << std::endl;
    {
        PmemHashMap::physicalRowId_t pRowId;
        Timer timer_hashmap("hashMap读取时间测试");
        for (uint32_t i = 0; i < 4194302; i++) {
            hashMap.find(i, pRowId);
            assert(pRowId == (uint64_t) (i + 1));
        }
    }

    std::cout << "----------------------删除Extent2-----------------------" << std::endl;
    lap = tree.deleteExtent(2);
    std::sort(lap.begin(), lap.end());
    for (const auto &a: lap) {
        if ((a.first + 1) != a.second){
            std::cout << "logicRowId = " << a.first << "；physicalRowId = " << a.second << std::endl;
            assert((a.first + 1) == a.second);
        }
    }
    std::cout << "--------------------删除后读取-------------------------" << std::endl;
    std::cout << "分配结点数：" << tree.getUsed() << std::endl;
    std::cout << "映射文件数：" << tree.getFileCount() << std::endl;
    for (uint32_t i = 0; i <= tree.getFileCount(); i++) {
        std::cout << "空闲Node数：" << tree.getHeadArrayTail(i) << std::endl;
    }
    std::cout << "--------------------插入Extent2-------------------------" << std::endl;
    for (uint32_t i = 16000; i <= 23999; i++) {
        tree.insertMap(i, i + 1);
    }
    std::cout << "-------------------- 读取 --------------------" << std::endl;
    std::cout << "分配结点数：" << tree.getUsed() << std::endl;
    std::cout << "映射文件数：" << tree.getFileCount() << std::endl;
    for (uint32_t i = 0; i <= tree.getFileCount(); i++) {
        std::cout << "空闲Node数：" << tree.getHeadArrayTail(i) << std::endl;
    }
    for (uint32_t i = 0; i < 15 * 1024 * 1024; i++) {
        PRowIdAndVersion pRowIdAndVersion = tree.searchMap(i);
        if (pRowIdAndVersion.PRowId != (uint64_t) ((uint64_t) i + 1)) {
            std::cout << "分配结点数：" << tree.getUsed() << "；logicRowId = " << i << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version << std::endl;
            assert(pRowIdAndVersion.PRowId == (uint64_t) (i + 1));
        }
    }*/

    // 删除
    /*for (uint32_t i = 0; i < 15 * 1024 * 1024; i++) {
        tree.deleteMap(i);
    }
    std::cout << "----------------------------------------" << std::endl;
    std::cout << "分配结点数：" << tree.getUsed() << std::endl;
    std::cout << "映射文件数：" << tree.getFileCount() << std::endl;
    for (uint32_t i = 0; i <= tree.getFileCount(); i++) {
        std::cout << "空闲Node数：" << tree.getHeadArrayTail(i) << std::endl;
    }*/

    // ----------重新读取 Tree----------
    /*TrieTree reload_tree(MAP_PATH, 1000, false);

    for (int i = 0; i < 30000; i++) {
        if (i < 100 || i > 29000) {
            PRowIdAndVersion pRowIdAndVersion = reload_tree.searchMap(i);
            std::cout << "分配结点数：" << reload_tree.getUsed() << "；logicRowId = " << i << "；physicalRowId = "
                      << pRowIdAndVersion.PRowId
                      << "；版本号为：" << pRowIdAndVersion.version << std::endl;
        }
    }*/


    return 0;
}