#ifndef NVMDB_DBCORE_H
#define NVMDB_DBCORE_H

#include <string>
#include "common/rdma/common_pmem_map_file.h"
#include "common/rdma/common_hello.h"
#include "common/rdma/common_map_file_with_signature_check.h"
#include "common/rdma/common_conn.h"
#include "librpma.h"

namespace NVMDB {

/* 创建数据库初始环境 */
void InitDB(const std::string& dir);//默认是关的开关，用于在插入数据时是否要使用一致性哈希，如果关就跑原来的代码没改动，打开才是使用了接口AcquireNextExtent的代码

/* 数据库启动，进行必要的初始化。 */
void BootStrap(const std::string& dir);

/* 进程退出时调用，清理内存变量 */
void ExitDBProcess();

// void MakeMaster(RowId PRowID, NodeID Nodeid);

// void SendAndReceieve();

}  // namespace NVMDB

#endif
