file(GLOB_RECURSE nvm_core_src_list "${CMAKE_CURRENT_SOURCE_DIR}/src/*.cpp")
set(nvm_dbcore_src_list ${nvm_core_src_list})
set(nvm_dbcore_include_list ${NVMDB_INCLUDE_DIRS})
set(nvm_dbcore_def_options ${NVMDB_DEF_OPTIONS} ${nvm_core_DEF_USE_CLWB})

add_static_objtarget(gausskernel_storage_nvm_core nvm_dbcore_src_list nvm_dbcore_include_list
        "${nvm_dbcore_def_options}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_LIB_LINK_OPTIONS}")
