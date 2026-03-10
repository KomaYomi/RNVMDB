file(GLOB_RECURSE itest_main_sources "${CMAKE_CURRENT_SOURCE_DIR}/*.cpp")
set(NVMDB_ITEST_SRC_LIST ${itest_main_sources}
    ${nvm_dbcore_sources} ${nvm_dist_sources} ${nvm_cfg_sources})
set(NVMDB_ITEST_INCLUDE_DIRS ${NVMDB_TEST_INCLUDE_DIRS})

add_bintarget(nvmdb_itest_scaleteam NVMDB_ITEST_SRC_LIST NVMDB_ITEST_INCLUDE_DIRS "${NVMDB_DEF_OPTIONS}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_BIN_LINK_OPTIONS}" "${NVMDB_TEST_LINK_LIBS}")
add_dependencies(nvmdb_itest_scaleteam meta_common meta_client gausskernel_storage_nvm_dist)
target_link_directories(nvmdb_itest_scaleteam PRIVATE ${NVMDB_TEST_LINK_DIRECTORIES})