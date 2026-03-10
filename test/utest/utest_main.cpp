#include <gtest/gtest.h>
#include <glog/logging.h>

int main(int argc, char *argv[])
{
    google::InitGoogleLogging("nvmdb_itest");
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}