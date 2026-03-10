
#include <thread>
#include "libaio.h"
#include "common/nvm_asyncio.h"
#include "common/nvm_lru.h"
#include "sstream"
const size_t BUFFER_SIZE = 2 * 1024 * 1024; // 2MB

namespace NVMDB {
//     AsyncIo:: AsyncIo(const std::string& file_path, int block_size)
//             : file_path_(file_path), block_size_(block_size) {
//         fd_ = open_file();

//         if (fd_ < 0) {
//             throw std::runtime_error("Failed to open file");
//         }
//         io_ctx_ = 0;
//         int rc = io_setup(1024, &io_ctx_);
//         if (rc < 0) {
//             close_file();
//             throw std::runtime_error("Failed to setup io context");
//         }
//         is_running_ = true;
//         io_worker_ = std::thread(std::bind(& AsyncIo::io_worker_thread, this));
//     }


//     AsyncIo::~ AsyncIo() {
//         stop();
//         close_file();
//         io_destroy(io_ctx_);
//     }

//     void  AsyncIo::submit_request(IORequest* req) {
//         std::lock_guard<std::mutex> lock(io_mutex_); // 加锁，确保操作的互斥性
//         submit_io_request(req);
//     }

//     void  AsyncIo::start() {
//         is_running_ = true;
//     }

//     void  AsyncIo::stop() {
//         if (is_running_) {
//             is_running_ = false;
//             if (io_ctx_) {
//                 io_destroy(io_ctx_);
//                 io_ctx_ = 0;
//             }
//             if (io_worker_.joinable()) {
//                 io_worker_.join();
//             }
//         }
//     }

//     void  AsyncIo::io_worker_thread() {
//         const int MAX_EVENTS = 1024;
//         struct io_event events[MAX_EVENTS];
//         while (is_running_) {
//             int num_events = io_getevents(io_ctx_, 1, MAX_EVENTS, events, NULL);
//             if (num_events < 0) {
//                 if (errno == EINTR) {
//                     // 调用被中断，可以重试
//                     continue;
//                 } else {
//                     // 其他错误，打印错误并退出循环
// //                std::cerr << "io_getevents failed with error: " << strerror(errno) << std::endl;
//                     break;
//                 }
//             }
//             if (num_events > 0) {
//                 complete_io_request(io_ctx_, events, num_events);
//             }
//             std::this_thread::sleep_for(std::chrono::milliseconds(10));
//         }
//     }

//     int  AsyncIo::open_file() {
//         int flags = O_RDWR | O_DIRECT | O_SYNC | O_CREAT;
//         int mode = S_IRUSR | S_IWUSR;
//         return open(file_path_.c_str(), flags, mode);
//     }

//     void  AsyncIo::close_file() {
//         if (fd_ >= 0) {
//             close(fd_);
//             fd_ = -1;
//         }
//     }

//     void  AsyncIo::process_io_request(IORequest* req) {
//         //    std::cout << "process op:" << req->opcode << std::endl;
//         if (req->callback) {
//             req->callback(0);
//         }
//     }

//     int  AsyncIo::submit_io_request(IORequest* req) {
//         struct iocb* cb = new iocb;

//         if (req->opcode == OP_WRITE) {
//             io_prep_pwrite(cb, fd_, req->buffer, req->length, req->offset);
//         } else {
//             io_prep_pread(cb, fd_, req->buffer, req->length, req->offset);
//         }

//         // 将当前的请求的指针绑定到callback上
//         cb->data = (void*)req;
//         int num_events = 1;
//         int rc = io_submit(io_ctx_, num_events, &cb);
//         if (rc != num_events) {
//             return -1;
//         }
//         return 0;
//     }

//     void  AsyncIo::complete_io_request(io_context_t ctx, io_event* events, int num_events) {
//         for (int i = 0; i < num_events; i++) {
//             struct iocb *io_cb = reinterpret_cast<struct iocb *>(events[i].obj);
//             IORequest *req = reinterpret_cast<IORequest *>(io_cb->data);
//             process_io_request(req);
//             delete io_cb;
//         }
//     }

//     bool test_read( AsyncIo& disk, off_t offset, size_t length ,char * data,uint32_t tableid ,uint32_t extentid) {

//         char* buffer = nullptr;
//         int reg= posix_memalign((void**)&buffer, 2 * 1024 * 1024, length);
//         if (reg < 0 || buffer == nullptr) {
//             std::cout << "malloc buffer error" << std::endl;
//             return 1;
//         }

//         IORequest* req = new IORequest;
//         req->opcode = OP_READ;
//         req->buffer = buffer;
//         req->offset = offset; // 设置正确的偏移量
//         req->length = length;
//         req->callback = [req ,data](int ret) {
//             if (ret == 0) {
//                 std::memcpy(data , req->buffer ,2 * 1024 * 1024);

//             } else {
//                 std::cout << "Read failed: " << ret << std::endl;
//                 return false;
//             }
//             free(req->buffer);
//             delete req;
//             return true;
//         };
//         disk.submit_request(req);
//     }



//     bool test_write( AsyncIo& disk, off_t offset, size_t length, char * data ,uint32_t tableid ,uint32_t extentid ) {

//         char* buffer = nullptr;
//         int ret = posix_memalign((void**)&buffer, 2 * 1024 * 1024, length);
//         if (ret < 0) {
//             return false;
//         }

//         std::memcpy(buffer, data, length);
//         IORequest* req = new IORequest();
//         req->opcode = OP_WRITE;
//         req->buffer = buffer;
//         req->offset = offset; // 设置偏移量
//         req->length = length;
//         req->callback = [req](int ret) {
//             if (ret == 0) {
//                 ////////////
//             } else {
//                 free(req->buffer);
//                 delete req;
//                 return false;
//             }
//             free(req->buffer);
//             delete req;
//             return  true;
//         };
//         disk.submit_request(req);
//     }

    bool writeFile(const std::string& filename, const char* buffer, size_t size, size_t offset) {
        std::fstream file;

        // 以读写模式打开文件，若文件不存在则创建
        file.open(filename, std::ios::in | std::ios::out | std::ios::binary);
        if (!file) {
            file.open(filename, std::ios::out | std::ios::binary);
            file.close();
            file.open(filename, std::ios::in | std::ios::out | std::ios::binary);
        }

        // 移动文件指针到指定偏移位置
        file.seekp(offset);
        if (file.fail()) {
            std::cerr << "Failed to seek to position: " << offset << std::endl;
            return false;
        }

        // 写入数据
        file.write(buffer, size);
        if (file.fail()) {
            std::cerr << "Failed to write data" << std::endl;
            return false;
        }
  
        file.close();
        return true;
    }

    bool readFile(const std::string& filename, char* buffer, size_t size, size_t offset) {
        std::fstream file;

        // 以读写模式打开文件
        file.open(filename, std::ios::in | std::ios::binary);
        if (!file) {
            std::cerr << "Failed to open file for reading" << std::endl;
            return false;
        }

        // 移动文件指针到指定偏移位置
        file.seekg(offset);
        if (file.fail()) {
            std::cerr << "Failed to seek to position: " << offset << std::endl;
            return false;
        }

        // 读取数据
        file.read(buffer, size);
        if (file.fail()) {
            std::cerr << "Failed to read data" << std::endl;
            return false;
        }

        file.close();
        return true;
    }

    std::string getBasePath() {
        const char* basePath = std::getenv("OPENGAUSS_DATA_PATH");
        if (basePath) {
            return std::string(basePath);
        } else {
            return "../opengauss_data"; // 默认路径
        }
    }

    // 生成文件路径的函数
    std::string generateFilePath(uint32_t tableId) {
        std::stringstream ss;
        ss << getBasePath() << "/t" << tableId;
        return ss.str();
    }

}