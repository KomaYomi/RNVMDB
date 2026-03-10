cmake_minimum_required(VERSION 3.14...3.22)

project(NVMDBTests LANGUAGES CXX)

#set(CMAKE_BUILD_TYPE Release)

set(CMAKE_CXX_FLAGS_DEBUG "-g -O0 -fprofile-arcs -ftest-coverage")
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG -ffast-math -march=native")
add_definitions(-D_GLIBCXX_USE_CXX11_ABI=0)

# ---- Options ----

#option(ENABLE_TEST_COVERAGE "Enable test coverage" OFF)

# ---- Add GreeterTests ----
include(FetchContent)
FetchContent_Declare(
        googletest
        DOWNLOAD_EXTRACT_TIMESTAMP FALSE
        # Specify the commit you depend on and update it regularly.
        URL https://github.com/google/googletest/archive/fa6de7f4382f5c8fb8b9e32eea28a2eb44966c32.zip
)
set(BUILD_GMOCK FALSE)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

# ---- Create binary ----
set(nvm_dist_HOME ${CMAKE_CURRENT_SOURCE_DIR}/../../dist)

file(GLOB_RECURSE nvm_dist_rdma_sources "${nvm_dist_HOME}/rdma/*.cpp")
file(GLOB_RECURSE nvm_dist_lock_sources "${nvm_dist_HOME}/lock/*.cpp")
file(GLOB_RECURSE nvm_dist_mapping_table_sources "${nvm_dist_HOME}/mapping_table/*.cpp")
# file(GLOB_RECURSE nvm_dist_index_sources "${nvm_dist_HOME}/index/*.cpp")
file(GLOB_RECURSE nvm_core_proto_src_list "${META_HOME}/proto/*.cc")
set(nvm_core_proto_inc_list ${META_HOME}/proto)

set(nvm_dist_headers ${nvm_dist_HOME})

set(nvm_dist_src_list ${nvm_dist_rdma_sources} ${nvm_dist_lock_sources} ${nvm_dist_mapping_table_sources} ${nvm_dist_index_sources})

# file(GLOB_RECURSE nvm_adapter_header "${CMAKE_CURRENT_SOURCE_DIR}/../../fdw_adapter/nvm_fdw.h")

file(GLOB_RECURSE sources CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/*.cpp")

add_executable(NVMDBTests ${headers} ${nvm_dist_headers} ${nvm_core_proto_inc_list} ${sources} ${nvm_core_src_list} ${nvm_dist_src_list} ${nvm_core_proto_src_list})
target_include_directories(NVMDBTests PUBLIC ${nvm_core_inc_list} ${PROJECT_INCLUDE_DIR})

# enable compiler warnings
#if(CMAKE_CXX_COMPILER_ID MATCHES "Clang" OR CMAKE_CXX_COMPILER_ID MATCHES "GNU")
#    target_compile_options(gausskernel_storage_nvm_core PUBLIC -Wall -Wpedantic -Wextra -Werror)
#elseif(MSVC)
#    target_compile_options(gausskernel_storage_nvm_core PUBLIC /W4 /WX)
#    target_compile_definitions(NVMDBTests PUBLIC DOCTEST_CONFIG_USE_STD_HEADERS)
#endif()

find_package(GTest)
enable_testing()
#include_directories(${GTEST_INCLUDE_DIRS})

gtest_discover_tests(NVMDBTests)

target_link_options(NVMDBTests PUBLIC -std=c++14)
target_link_directories(NVMDBTests PRIVATE
        ${CMAKE_BINARY_DIR}/lib
        ${SECUREDYNAMICLIB_HOME}
        ${TBB_LIB_PATH}
        ${PMDK_LIB_PATH}
        ${GLOG_LIB_PATH} ${GFLAG_LIB_PATH} ${PROTOBUF_LIB_PATH} ${RPMA_LIB_PATH} ${LEVELDB_LIB_PATH} ${BRPC_LIB_PATH})

# The -Wl,-R part tells the resulting binary to also look for the library in
# /usr/local/lib at runtime before trying to use the one in /usr/lib/.
target_link_libraries(NVMDBTests PRIVATE glog gflags gtest gtest_main
        ${CMAKE_DL_LIBS} pmemobj pmem numa ibverbs rdmacm rpma
        "-Wl,-R${SECUREDYNAMICLIB_HOME}" securec
        "-Wl,-R${TBB_LIB_PATH}" tbb aio
        stdc++fs ndctl daxctl pthread
        protobuf protobuf-lite
        absl_log_internal_message absl_log_internal_check_op absl_die_if_null absl_flags absl_log_initialize absl_statusor absl_leak_check absl_log_internal_conditions absl_log_internal_nullguard absl_examine_stack absl_log_internal_format absl_log_internal_proto absl_log_internal_log_sink_set absl_log_sink absl_log_entry absl_flags_internal absl_flags_marshalling absl_flags_reflection absl_flags_config absl_flags_program_name absl_flags_private_handle_accessor absl_flags_commandlineflag absl_flags_commandlineflag_internal absl_log_globals absl_log_internal_globals absl_hash absl_city absl_low_level_hash absl_raw_hash_set absl_hashtablez_sampler absl_status absl_cord absl_cordz_info absl_cord_internal absl_cordz_functions absl_exponential_biased absl_cordz_handle absl_synchronization absl_graphcycles_internal absl_time absl_civil_time absl_time_zone absl_crc_cord_state absl_crc32c absl_crc_internal absl_crc_cpu_detect absl_bad_optional_access absl_stacktrace absl_str_format_internal absl_strerror absl_symbolize absl_malloc_internal absl_debugging_internal absl_demangle_internal absl_bad_variant_access absl_strings absl_throw_delegate absl_int128 absl_strings_internal absl_base absl_raw_logging_internal absl_log_severity absl_spinlock_wait
        leveldb brpc
        )


# "-l:libtbb.so.12.11"
target_compile_options(NVMDBTests PRIVATE ${nvm_core_COMPILE_OPTIONS})

target_include_directories(
        NVMDBTests PUBLIC $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}>
        $<INSTALL_INTERFACE:include/${PROJECT_NAME}-${PROJECT_VERSION}>
)# ${META_DEP_INC}
# ---- code coverage ----

#if(ENABLE_TEST_COVERAGE)
#    target_compile_options(gausskernel_storage_nvm_core PUBLIC -O0 -g -fprofile-arcs -ftest-coverage)
#    target_link_options(gausskernel_storage_nvm_core PUBLIC -fprofile-arcs -ftest-coverage)
#endif()
