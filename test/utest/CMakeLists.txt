execute_process(COMMAND cp ${NVMDB_TEST_HOME}/cfg/test.json ${CMAKE_CURRENT_BINARY_DIR})
set(utest_main_sources "${CMAKE_CURRENT_SOURCE_DIR}/utest_main.cpp")
file(GLOB_RECURSE nvm_cfg_utest_sources "${NVMDB_HOME}/test/utest/cfg/*.cpp")
file(GLOB_RECURSE nvm_dbcore_utest_sources "${NVMDB_HOME}/test/utest/dbcore/*.cpp")
file(GLOB_RECURSE nvm_dist_utest_sources "${NVMDB_HOME}/test/utest/dist/*.cpp")
set(NVMDB_UTEST_SRC_LIST ${utest_main_sources} ${nvm_cfg_sources} ${nvm_cfg_utest_sources}
    ${nvm_dbcore_sources} ${nvm_dbcore_utest_sources} ${nvm_dist_sources} ${nvm_dist_utest_sources})
set(NVDMB_UTEST_INCLUDE_DIRS ${NVMDB_TEST_INCLUDE_DIRS})

add_bintarget(nvmdb_utest NVMDB_UTEST_SRC_LIST NVDMB_UTEST_INCLUDE_DIRS "${NVMDB_DEF_OPTIONS}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_BIN_LINK_OPTIONS}" "${NVMDB_TEST_LINK_LIBS}")
add_dependencies(nvmdb_utest meta_common meta_client)
target_link_directories(nvmdb_utest PRIVATE ${NVMDB_TEST_LINK_DIRECTORIES})
