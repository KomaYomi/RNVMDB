set(nvm_dist_HOME ${CMAKE_CURRENT_SOURCE_DIR})
file(GLOB_RECURSE nvm_dist_rdma_sources "${nvm_dist_HOME}/rdma/*.cpp")
file(GLOB_RECURSE nvm_dist_lock_sources "${nvm_dist_HOME}/lock/*.cpp")
file(GLOB_RECURSE nvm_dist_mapping_table_sources "${nvm_dist_HOME}/mapping_table/*.cpp")
file(GLOB_RECURSE nvm_dist_index_sources "${nvm_dist_HOME}/index/*.cpp")

file(GLOB_RECURSE nvm_dist_undo_sources "${nvm_dist_HOME}/undo/*.cpp")
file(GLOB_RECURSE nvm_dist_transaction_sources "${nvm_dist_HOME}/transaction/*.cpp")
file(GLOB_RECURSE nvm_dist_mapping_table_undo_sources "${nvm_dist_HOME}/mapping_table_undo/*.cpp")
file(GLOB_RECURSE nvm_dist_pindata_sources "${nvm_dist_HOME}/pindata/*.cpp")

set(nvm_dist_src_list ${nvm_dist_rdma_sources} ${nvm_dist_lock_sources} ${nvm_dist_mapping_table_sources} ${nvm_dist_index_sources} ${nvm_dist_undo_sources} ${nvm_dist_transaction_sources} ${nvm_dist_pindata_sources} ${nvm_dist_mapping_table_undo_sources})
set(nvm_dist_headers ${nvm_dist_HOME} ${NVMDB_INCLUDE_DIRS})

message(STATUS "LOG:NVMDB_LIB_LINK_OPTIONS = ${NVMDB_LIB_LINK_OPTIONS}")

add_static_objtarget(gausskernel_storage_nvm_dist nvm_dist_src_list nvm_dist_headers
		"${NVMDB_DEF_OPTIONS}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_LIB_LINK_OPTIONS}")
