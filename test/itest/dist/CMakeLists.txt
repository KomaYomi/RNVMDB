cmake_minimum_required(VERSION 3.20)
set(CMAKE_CXX_STANDARD 14)
project(DistTest)

file(GLOB_RECURSE nvm_dist_test_rdma_sources "${nvm_dist_HOME}/rdma/*.cpp")
file(GLOB_RECURSE nvm_dist_test_lock_sources "${nvm_dist_HOME}/lock/*.cpp")
file(GLOB_RECURSE nvm_dist_test_mapping_table_sources "${nvm_dist_HOME}/mapping_table/*.cpp")

set(nvm_dist_test_src_list ${nvm_dist_test_rdma_sources} ${nvm_dist_test_lock_sources} ${nvm_dist_test_mapping_table_sources})

include_directories("${nvm_dist_HOME}")

link_directories(${PMDK_LIB_PATH})

add_library(distlib ${nvm_dist_test_src_list})

target_link_libraries(distlib -pthread ibverbs rdmacm ndctl daxctl pmemobj pmem)

add_executable(lock_test lock_test.cpp)

add_executable(test test.cpp)

add_executable(Read_Write_Test Read_Write_Test.cpp)

add_executable(RDMA_test RDMA_test.cpp)

add_executable(rdma_test2 rdma_test2.cpp)

add_executable(mapping_table_test mapping_table_test.cpp)

target_link_libraries(lock_test distlib)

target_link_libraries(rdma_test2 distlib)

target_link_libraries(Read_Write_Test distlib)

target_link_libraries(RDMA_test distlib)

target_link_libraries(mapping_table_test distlib)