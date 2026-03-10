cmake_minimum_required(VERSION 3.15)
project(NVMDB_TEST C CXX)

##增加一个宏-DGAUSSDB_CORE将nvmdb中使用gaussdb内核的部分代码隔离开，避免将其编译进入itest utest使得链接失败
##此处编译itest utest将其去除
remove_definitions(-DGAUSSDB_CORE)

file(GLOB_RECURSE nvm_cfg_sources "${NVMDB_HOME}/common/*.cpp")
file(GLOB_RECURSE nvm_dbcore_sources "${NVMDB_HOME}/dbcore/*.cpp")
file(GLOB_RECURSE nvm_dist_sources "${NVMDB_HOME}/dist/*.cpp")

set(NVMDB_TEST_INCLUDE_DIRS ${NVMDB_INCLUDE_DIRS} ${CMAKE_CURRENT_SOURCE_DIR}/include ${GTEST_INCLUDE_PATH})
set(NVMDB_TEST_LINK_LIBS ${CMAKE_DL_LIBS} -pthread stdc++fs securec aio tbb ndctl daxctl pmemobj pmem numa ibverbs rdmacm rpma protoc protobuf protobuf-lite gtest glog gflags brpc leveldb ssl crypto meta_common meta_client ${JEMALLOC_LIB_NAME} z)
set(NVMDB_TEST_HOME ${CMAKE_CURRENT_SOURCE_DIR})
set(NVMDB_TEST_LINK_DIRECTORIES ${TBB_LIB_PATH} ${PMDK_LIB_PATH} ${GLOG_LIB_PATH} ${GFLAG_LIB_PATH} ${PROTOBUF_LIB_PATH} ${RPMA_LIB_PATH} ${GTEST_LIB_PATH} ${SECURE_LIB_PATH} ${LEVELDB_LIB_PATH} ${BRPC_LIB_PATH} ${JEMALLOC_LIB_PATH} ${LIBOPENSSL_LIB_PATH} ${ZLIB_LIB_PATH})

add_subdirectory(utest)
add_subdirectory(itest)