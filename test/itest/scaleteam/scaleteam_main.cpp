#include "gtest/gtest.h"

// 默认不编译。仅当仅有本文件夹的 CmakeLists.txt 启用才会
int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}