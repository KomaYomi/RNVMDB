#include <gtest/gtest.h>
#include "nvm_cfg.h"

using namespace NVMDB;

TEST(CFG_TEST, BASIC_TEST)
{
    Cfg::CfgPath("test.json");
    EXPECT_EQ(Cfg::Instance().DirectoryPath(), "/mnt/pmem0/data;/mnt/pmem1/data;");
    EXPECT_EQ(Cfg::Instance().RdmaIp(), "255.255.255.255");
    EXPECT_EQ(Cfg::Instance().RdmaPort(), 5555);
    EXPECT_EQ(Cfg::Instance().MetaServer(), "127.0.0.1:8000");
}