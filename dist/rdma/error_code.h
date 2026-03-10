//
// Created by yyz on 24-10-15.
//

#ifndef RDMA_RAPID_CLUSTER_ERRORCODE_HPP
#define RDMA_RAPID_CLUSTER_ERRORCODE_HPP
#include <cstdint>
#include <iostream>
#include <stdexcept>

namespace NVMDB{
    // 枚举：组件（Component）
    enum class ComponentType : uint16_t {
        DistributedStore = 0x0002,  // 课题二
    };

    // 枚举：模块（Module）
    enum class ModuleType : uint16_t {
        Lock = 0x0001,       // Lock 模块
        RDMA = 0x0002,      // RDMA 模块
        MapTable = 0x0003, // 映射表
        evited = 0x0004, // 落盘
        index = 0x0004 // 索引
    };

    // 组件类
    class Component {
    public:
        Component(uint16_t id) : component_id_(id) {
            if (id > 0xFFFF) {
                throw std::invalid_argument("Component ID out of range.");
            }
        }

        uint16_t getComponentId() const {
            return component_id_;
        }

    private:
        uint16_t component_id_;
    };

    // 模块类
    class Module {
    public:
        Module(const Component& component, uint16_t module_id)
                : component_(component), module_id_(module_id) {
            if (module_id > 0xFFFF) {
                throw std::invalid_argument("Module ID out of range.");
            }
        }

        uint16_t getModuleId() const {
            return module_id_;
        }

        uint16_t getComponentId() const {
            return component_.getComponentId();
        }

    private:
        Component component_;  // 模块属于某个组件
        uint16_t module_id_;
    };

    // 错误码类
    class ErrorCode {
    public:
        // 构造函数，接受模块和错误码
        ErrorCode(const Module& module, uint32_t errcode)
                : module_(module), errcode_(errcode) {
            if (errcode > 0xFFFFFFFF) {
                throw std::invalid_argument("Errcode out of range.");
            }
            error_code_ = ((static_cast<uint64_t>(module_.getComponentId()) << 48) |
                        (static_cast<uint64_t>(module_.getModuleId()) << 32) |
                        (static_cast<uint64_t>(errcode_)));
        }

        // 获取完整的错误码
        uint64_t getErrorCode() const {
            return error_code_;
        }

        // 解析错误码
        void parse(uint16_t &component, uint16_t &module, uint32_t &errcode) const {
            component = (error_code_ >> 48) & 0xFFFF;  // 提取最高的16位
            module = (error_code_ >> 32) & 0xFFFF;     // 提取中间的16位
            errcode = error_code_ & 0xFFFFFFFF;        // 提取最低的32位
        }

    private:
        Module module_;  // 错误码关联的模块
        uint32_t errcode_;  // 具体错误码
        uint64_t error_code_;  // 完整的错误码
    };
}



#endif //RDMA_RAPID_CLUSTER_ERRORCODE_HPP
