#pragma once

#include <cstdint>
//TODO 放入全局配置文件
#define MTU 6001
enum class MESSAGE_STATUS : uint8_t
{
    AVAILABLE = 0,
    ONFLIGHT = 1,
    REPLIED = 2,
    REJECTED =3,
};

enum class REPLIED_TYPE :uint8_t
{
    TIMEOUTS = 0,
    DISCONNECT = 1,
    ACCEPT = 2,
};

typedef struct
{
    union
    {
        uint8_t data[MTU];
    } payload;
    MESSAGE_STATUS status; // 0 - 可用； 1 - 等待远端处理； 2 - 远端处理完毕，但本地尚未响应
} RDMAMessage;