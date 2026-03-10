#pragma once

#include "common/nvm_types.h"
#include "glog/logging.h"
#include "nvm_errcode.h"
#include "nvm_utils.h"
#include "meta_client.h"
#include "nvm_cfg.h"
#include <atomic>

namespace NVMDB {

class CsnManager : public NonCopyable {
public:
    static CsnManager &Instance()
    {
        static CsnManager mgr;
        return mgr;
    }

    ErrCode AdvanceGlobalCSN(ServerID id, uint64_t &csn)
    {
        return NVM_ERRCODE(COMP_META, MOD_CSN, m_meta.AdvanceGlobalCsn(id, csn));
    }

    ErrCode GetGlobalCSN(ServerID id, uint64_t &csn) const
    {
        return NVM_ERRCODE(COMP_META, MOD_CSN, m_meta.GetGlobalCsn(id, csn));
    }

    ErrCode ReportLocalMinCsn(ServerID id, CSN localMinCsn) const
    {
        return NVM_ERRCODE(COMP_META, MOD_CSN, m_meta.ReportLocalMinCsn(id, localMinCsn));
    }

    uint64_t GetGlobalMinCSNCache() const
    {
        return m_globalMinCsnCache.load(std::memory_order_relaxed);
    }

    ErrCode TriggerGetGlobalMinCSNFromMeta(ServerID id)
    {
        CSN globalMinCsn;
        ErrCode ret(COMP_META, MOD_CSN, m_meta.GetGlobalMinCsn(id, globalMinCsn));
        if (ret) {
            //LOG(INFO) << "Get global min csn from meta: " << globalMinCsn;
            SetGlobalMinCSN(globalMinCsn);
        }
        return ret;
    }

private:
    void SetGlobalMinCSN(CSN minCsn)
    {
        DCHECK(minCsn >= m_globalMinCsnCache.load(std::memory_order_relaxed));
        m_globalMinCsnCache.store(minCsn, std::memory_order_relaxed);
    }

    CsnManager() : m_meta(Cfg::Instance().MetaServer(), Cfg::Instance().RdmaIp())
    {}
    std::atomic<uint64_t> m_globalMinCsnCache{NVMDB::MIN_TX_CSN};
    mutable MetaClient m_meta;
};

}  // namespace NVMDB