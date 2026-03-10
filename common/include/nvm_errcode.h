#ifndef NVMDB_ERRCODE_H
#define NVMDB_ERRCODE_H

#include <cstdint>

namespace NVMDB {

using ErrComponent = uint16_t;
using ErrModule = uint16_t;
using ErrNo = uint32_t;

static constexpr ErrNo ERRNO_SUCCESS = 0;

#define SUCCESS ErrCode{}

enum COMPONENT : ErrComponent { COMP_DBCORE = 0, COMP_DIST, COMP_META };

enum MODULE_DBCORE : ErrModule { MOD_UNDO = 0, MOD_HEAP };

enum MODULE_DIST : ErrModule { MOD_LOCK = 0, MOD_RDMA };

enum MODULE_META : ErrModule {
    MOD_CSN = 0,
};

class ErrCode {
public:
    ErrCode() : m_data(ERRNO_SUCCESS)
    {}

    explicit ErrCode(uint64_t err) : m_data(err)
    {}

    ErrCode(ErrComponent comp, ErrModule mod, ErrNo err) : m_component(comp), m_module(mod), m_errNo(err)
    {}

    ErrCode &Errno(ErrNo err)
    {
        m_errNo = err;
        return *this;
    }

    ErrNo Errno() const
    {
        return m_errNo;
    }

    ErrCode &ErrMod(ErrModule mod)
    {
        m_module = mod;
        return *this;
    }

    ErrModule ErrMod() const
    {
        return m_module;
    }

    ErrCode &ErrComp(ErrComponent comp)
    {
        m_component = comp;
        return *this;
    }

    ErrComponent ErrComp() const
    {
        return m_component;
    }

    operator uint64_t() const
    {
        return m_data;
    }

    operator bool() const
    {
        return m_errNo == ERRNO_SUCCESS;
    }

private:
    union {
        struct {
            uint64_t m_errNo : 32;
            uint64_t m_module : 16;
            uint64_t m_component : 16;
        };
        uint64_t m_data{0};
    };
};

#define NVM_ERRCODE(com, mod, err) ErrCode{}.ErrComp(com).ErrMod(mod).Errno(err)

}  // namespace NVMDB

#endif