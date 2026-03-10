#ifndef NVMDB_DIRECTORY_H
#define NVMDB_DIRECTORY_H

#include <memory>
#include <vector>

namespace NVMDB {

class DirectoryConfig {
public:
    explicit DirectoryConfig(const std::string& dirPathsString, bool init=false);

    [[nodiscard]] const auto& getDirPaths() const { return m_dirPaths; }

    [[nodiscard]] auto size() const { return m_dirPaths.size(); }

    const std::string& getDirPathByIndex(size_t indexHint) {
        return m_dirPaths[indexHint % m_dirPaths.size()];
    }

private:
    std::vector<std::string> m_dirPaths;
};

extern std::shared_ptr<NVMDB::DirectoryConfig> g_dir_config;

}

#endif