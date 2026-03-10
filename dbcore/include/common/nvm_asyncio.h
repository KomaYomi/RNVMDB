//
// Created by yt on 7/30/24.
//
#ifndef NEXTGENDB_NVMDB_TEST_NVM_ASYNCIO_H
#define NEXTGENDB_NVMDB_TEST_NVM_ASYNCIO_H
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <iostream>
#include <thread>
#include <functional>
#include <cstring>
#include "libaio.h"
#include "mutex"
#include "fstream"

namespace NVMDB {
    // enum IO_OP { OP_READ = 0, OP_WRITE = 1 };

    // struct IORequest {
    //     IO_OP opcode; // 0: read, 1: write
    //     char* buffer;
    //     off_t offset;
    //     size_t length;
    //     uint32_t tableid;
    //     uint32_t extentid;
    //     std::function<void(int)> callback;
    // };

    // class AsyncIo {

    // public:

    //     AsyncIo(const std::string& file_path, int block_size);

    //     ~AsyncIo();

    //     void submit_request(IORequest* req);

    //     void start();

    //     void stop();



    // private:

    //     void io_worker_thread();

    //     int open_file();

    //     void close_file();

    //     void process_io_request(IORequest* req);

    //     int submit_io_request(IORequest* req);

    //     void complete_io_request(io_context_t ctx, io_event* events, int num_events);

    // private:

    //     int fd_ = -1;
    //     const std::string file_path_;
    //     const int block_size_;
    //     // 对应一个会话的上下文
    //     io_context_t io_ctx_ = 0;
    //     std::thread io_worker_;
    //     bool is_running_ = false;
    //     std::mutex io_mutex_; // 互斥锁，用于读写操作隔离

    // };

    // bool test_write( AsyncIo& disk, off_t offset, size_t length, char * data ,uint32_t tableid ,uint32_t extentid );

    // bool test_read( AsyncIo& disk, off_t offset, size_t length ,char * data,uint32_t tableid ,uint32_t extentid);

    bool writeFile(const std::string& filename , const char* buffer, size_t size, size_t offset);
    bool readFile(const std::string& filename,  char* buffer, size_t size, size_t offset);
    std::string getBasePath();
    std::string generateFilePath(uint32_t tableId);
}

#endif //NEXTGENDB_NVMDB_TEST_NVM_ASYNCIO_H
