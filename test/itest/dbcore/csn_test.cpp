#include <gtest/gtest.h>
#include <memory>
#include <pthread.h>
#include <thread>
#include "meta_client.h"
#include "meta_common.h"
#include "common/nvm_types.h"
#include "nvm_cfg.h"

class CsnITest : public ::testing::Test {
public:
    void SetUp() override
    {
        m_client1 = std::make_unique<MetaClient>(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp());
        m_client2 = std::make_unique<MetaClient>(NVMDB::Cfg::Instance().MetaServer(), NVMDB::Cfg::Instance().RdmaIp());
    }

    void TearDown() override
    {}

    std::unique_ptr<MetaClient> m_client1;
    std::unique_ptr<MetaClient> m_client2;
};

TEST_F(CsnITest, BasicTest)
{
    static constexpr meta::ErrNo Success{0};
    meta::CSN csn{0};
    meta::CSN tmpCsn{0};
    EXPECT_EQ(m_client1->GetGlobalCsn(0, csn), Success);
    tmpCsn = csn;
    EXPECT_EQ(m_client1->AdvanceGlobalCsn(0, csn), Success);
    EXPECT_EQ(tmpCsn, csn);
    EXPECT_EQ(m_client1->GetGlobalCsn(0, csn), Success);
    EXPECT_EQ(csn, tmpCsn + 1);
}

TEST_F(CsnITest, Concurrency)
{
    static constexpr meta::ErrNo Success{0};
    pthread_barrier_t barrier;
    constexpr size_t loopCount = 1000;
    constexpr size_t threadSize = 20;
    std::thread tid[threadSize];

    meta::CSN beforeCsn{0};
    EXPECT_EQ(m_client1->GetGlobalCsn(0, beforeCsn), Success);

    CHECK(pthread_barrier_init(&barrier, nullptr, threadSize) == 0);

    for (size_t i = 0; i < threadSize; i++) {
        tid[i] = std::thread([&barrier, this](){
            pthread_barrier_wait(&barrier);
            for (size_t loop = 0; loop < loopCount; loop++) {
                meta::CSN csn{0};
                MetaClient &metaClient = (loop % 2 == 0) ? (*m_client1) : (*m_client2);
                EXPECT_EQ(metaClient.AdvanceGlobalCsn(0, csn), Success);
            }
        });
    }

    for (size_t i = 0; i < threadSize; i++) {
        tid[i].join();
    }

    meta::CSN afterCsn{0};
    EXPECT_EQ(m_client2->GetGlobalCsn(0, afterCsn), Success);
    EXPECT_EQ(beforeCsn + loopCount * threadSize, afterCsn);

    CHECK(pthread_barrier_destroy(&barrier) == 0);
}

TEST_F(CsnITest, SetCsnStub)
{
    static constexpr meta::ErrNo Success{0};
    meta::CSN csn{0};
    EXPECT_EQ(m_client1->AdvanceGlobalCsn(0, csn), Success);
    EXPECT_EQ(m_client1->SetCsnStub(NVMDB::MIN_TX_CSN, NVMDB::MIN_TX_CSN), Success);
    EXPECT_EQ(m_client2->GetGlobalCsn(0, csn), Success);
    EXPECT_EQ(csn, NVMDB::MIN_TX_CSN);
}
