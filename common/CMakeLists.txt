file(GLOB_RECURSE nvm_common_sources "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp")
set(nvm_common_src_list ${nvm_common_sources})
set(nvm_common_include_list ${NVMDB_INCLUDE_DIRS})

add_static_objtarget(gausskernel_storage_nvm_common nvm_common_src_list nvm_common_include_list
		"${NVMDB_DEF_OPTIONS}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_LIB_LINK_OPTIONS}")
