#ifndef NVMDB_SCALE_MONITOR_H
#define NVMDB_SCALE_MONITOR_H
#include <functional>
#include "nvm_table.h"
namespace NVMDB {
class ScaleMonitor {
public:
    static ScaleMonitor &getInstance();
    void StartThread();
    void SetGetTables(std::function<NVMDB::Table **()> it)
    {
        getTables = it;
    }
    void tiktok(std::function<void(NVMDB::Table **, std::vector<std::string> other_ips, std::vector<std::string> all_change_ips, meta::ScaleNodeType type)> srcFunc,
                std::function<void(NVMDB::Table **, std::vector<std::string> other_ips, std::vector<std::string> all_change_ips, meta::ScaleNodeType type)> dstFunc,
                std::function<void(NVMDB::Table **)> prepareFunc,
                std::function<NVMDB::Table **()> getTables_);

private:
    ScaleMonitor();

    std::function<NVMDB::Table **()> getTables;
};
}  // namespace NVMDB
#endif  // NVMDB_SCALE_MONITOR_H