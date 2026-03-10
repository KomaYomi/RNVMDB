cmake_minimum_required(VERSION 3.19)

set(CMAKE_VERBOSE_MAKEFILE ON)
set(CMAKE_RULE_MESSAGES OFF)
set(CMAKE_SKIP_RPATH FALSE)

set(NVM_MACRO_OPTIONS -DNVMDB_ADAPTER)

add_definitions(-DGAUSSDB_CORE)

if ("$ENV{DEBUG_TYPE}" STREQUAL "debug" OR "$ENV{DEBUG_TYPE}" STREQUAL "memcheck")
    set(NVM_MACRO_OPTIONS ${NVM_MACRO_OPTIONS} -DDEBUG)
else()
    set(NVM_MACRO_OPTIONS ${NVM_MACRO_OPTIONS} -DNDEBUG)
endif()

execute_process(COMMAND cat /proc/cpuinfo COMMAND grep clwb OUTPUT_VARIABLE CLWB)
if(CLWB)
    message(STATUS "Use clwb")
    set(nvm_core_DEF_USE_CLWB)
else()
    message(STATUS "Use clflush instead of clwb")
    set(nvm_core_DEF_USE_CLWB -DNO_CLWB)
endif()

set(NVMDB_HOME ${CMAKE_CURRENT_SOURCE_DIR})

set(NVMDB_DEF_OPTIONS ${MACRO_OPTIONS} ${NVM_MACRO_OPTIONS})
set(NVMDB_COMPILE_OPTIONS ${OPTIMIZE_OPTIONS} ${OS_OPTIONS} ${PROTECT_OPTIONS} ${BIN_SECURE_OPTIONS} ${CHECK_OPTIONS})
set(NVMDB_BIN_LINK_OPTIONS ${BIN_LINK_OPTIONS})
set(NVMDB_LIB_LINK_OPTIONS ${LIB_LINK_OPTIONS})
set(NVMDB_INCLUDE_DIRS 
    ${NJSON_INCLUDE_PATH}
    ${TBB_INCLUDE_PATH}
    ${PMDK_INCLUDE_PATH}
    ${GLOG_INCLUDE_PATH}
    ${GFLAG_INCLUDE_PATH}
    ${PROTOBUF_INCLUDE_PATH}
    ${RPMA_INCLUDE_PATH}
    ${LEVELDB_INCLUDE_PATH}
    ${BRPC_INCLUDE_PATH}
    ${NVMDB_HOME}/common/include
    ${NVMDB_HOME}/dbcore/include
    ${NVMDB_HOME}/dist
    ${META_HOME}/meta_client/include
    ${META_HOME}/proto
    ${META_HOME}/interface)

add_subdirectory(fdw_adapter)

add_subdirectory(dbcore)

add_subdirectory(dist)

add_subdirectory(common)

add_subdirectory(test)