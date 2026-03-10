file(GLOB_RECURSE nvm_adapter_sources "${CMAKE_CURRENT_SOURCE_DIR}/*.cpp")
set(nvm_adapter_src_list ${nvm_adapter_sources})
set(nvm_adapter_headers ${PROJECT_SRC_DIR}/include ${CMAKE_CURRENT_SOURCE_DIR} ${NVMDB_INCLUDE_DIRS})

add_static_objtarget(gausskernel_storage_nvm_fdw_adapter nvm_adapter_src_list nvm_adapter_headers
		"${NVMDB_DEF_OPTIONS}" "${NVMDB_COMPILE_OPTIONS}" "${NVMDB_LIB_LINK_OPTIONS}")

install(FILES ${CMAKE_CURRENT_SOURCE_DIR}/nvm_fdw.control
		DESTINATION share/postgresql/extension
)
install(FILES ${CMAKE_CURRENT_SOURCE_DIR}/nvm_fdw--1.0.sql
		DESTINATION share/postgresql/extension
)
