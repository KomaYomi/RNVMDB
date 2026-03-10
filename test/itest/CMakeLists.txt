execute_process(COMMAND cp ${NVMDB_TEST_HOME}/cfg/test.json ${CMAKE_CURRENT_BINARY_DIR})
set(itest_main_sources "${CMAKE_CURRENT_SOURCE_DIR}/itest_main.cpp")
file(GLOB_RECURSE nvm_dbcore_itest_sources "${NVMDB_HOME}/test/itest/dbcore/*.cpp")
file(GLOB_RECURSE nvm_dbcore_itest_scaleteam_sources "${NVMDB_HOME}/test/itest/scaleteam/*_test.cpp")

set(NVMDB_ITEST_SRC_LIST ${itest_main_sources} ${nvm_dbcore_itest_sources}
    ${nvm_dbcore_itest_scaleteam_sources}
    ${nvm_dbcore_sources} ${nvm_dist_sources} ${nvm_cfg_sources})
set(NVMDB_ITEST_INCLUDE_DIRS ${NVMDB_TEST_INCLUDE_DIRS})

# 用于移除 NVMDB_ADAPTER，防止test测试时获取事务报错
set(NVMDB_DEF_OPTIONS_TMP ${NVMDB_DEF_OPTIONS})
string(REPLACE "-DNVMDB_ADAPTER" "" NVMDB_DEF_OPTIONS_TMP "${NVMDB_DEF_OPTIONS_TMP}")
add_bintarget(nvmdb_itest NVMDB_ITEST_SRC_LIST NVMDB_ITEST_INCLUDE_DIRS "${NVMDB_DEF_OPTIONS_TMP}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_BIN_LINK_OPTIONS}" "${NVMDB_TEST_LINK_LIBS}")
add_dependencies(nvmdb_itest meta_common meta_client)
target_link_directories(nvmdb_itest PRIVATE ${NVMDB_TEST_LINK_DIRECTORIES})