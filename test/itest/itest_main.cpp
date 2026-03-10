#include <gtest/gtest.h>
#include <glog/logging.h>
#include "nvm_cfg.h"

class GlobalTest : public testing::Environment {
public:
    virtual void SetUp()
    {
        NVMDB::Cfg::CfgPath("test.json");
    }
    virtual void TearDown()
    {
        
    }
};

int main(int argc, char *argv[])
{
    google::InitGoogleLogging("nvmdb_itest");
    testing::InitGoogleTest(&argc, argv);
    testing::Environment *env = new GlobalTest();
    testing::AddGlobalTestEnvironment(env);
    return RUN_ALL_TESTS();
}
