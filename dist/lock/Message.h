#pragma once

#include <cstdint>
#include "lock/common.h"
#include "rdma/connection_manager.h"
#include "common/pdl_art/string_key.h"
#include "common/pactree/pactree_snapshot.h"
#include "common/nvm_codec.h"
#include "common/pactree/pactree.h"

namespace Lock {
    template<typename T>
    class ThreadSafeQueue;

    // constexpr uint32_t MAX_NODES = 64;       // 最大节点数/已经有宏定义了在common.h内
    constexpr uint32_t MAX_LOCK_ITEMS = 100; // 单次响应最大锁项数

    //复用TRRM为拒绝放弃锁请求的消息类型，以confirmed标识
    enum class MESSAGE_TYPE : uint8_t {
        Empty = 0, //  初始化Message
        Finish = 1, // work 完成，需要断开连接
        // -----------------------------------------------------------------
        // possession requests
        TRX = 2, // Tuple Request X
        TRS = 3, // Tuple Request S
        // update request S-X
        // TUR = 4, // Tuple Update Request
        // remoteLoadX
        TRRX = 4,// remoteLoadX
        // -----------------------------------------------------------------
        // possesion request responses
        TRRC = 5, // Tuple Request Response Confirm
        TRRP = 6, // Tuple Request Response PRowid
        TRRM = 7, // Tuple Request Response Modify
        // -----------------------------------------------------------------
        // Invalid message
        TIR = 8, // Tuple Invalid message Request
        TIRA = 9, // Tuple  Invalid message Response Accept
        TIRR = 10, // Tuple  Invalid message Response Reject
        //------------------------------------------------------------------
        //放弃申请锁
        TGN = 11, // Tuple  Give up Notify
        // 告知Master放弃持有的CRX锁
        TIRX = 12, // Tuple Invalid X Request to Master
        //告知Home回滚Master
        TMR, // Tuple Master Rollback
        TMRR, // Tuple Master Rollback Response
        //告知自己的前置Master有多少请求要转发过去
        // TMCN, // Tuple Master Count Notify
        TRRF,
        //------------------------------------------------------------------
        TRU,  // Tuple Request UNDO 分布式锁通信接口
        TRRU, // Tuple Response to Request UNDO (Response of TRU) 
        TDR,      // Tuple Data Request，在持有锁的情况下请求数据
        TDRR,      // Tuple Data Request Response，在持有锁的情况下请求数据
        TDF,        // Tuple Data Flash RX锁刷回数据
        TDFR,       // Tuple Data Flash Response
        TLI = 45,  // Tuple Lock Info request
        TLIR = 46,  // Tuple Lock Info response
        CFR = 47,  // Common Finish Response
    };

    typedef struct {
        NVMDB::RowId PRowID, LRowID;
        NodeID nodeID;
        uint32_t tableID;
        NVMDB::RowId newRowID;
        void *incoming;
        int seq;
        int preRXSeq;
        uint64_t CSN;
    } Request;

    typedef struct {
        Request request;
        uint8_t data[900];
        uint64_t dataSize;
    } TRRequest;

    typedef struct {
        Request request;
        uint8_t data[900];
        uint64_t dataSize;
    } TDRequest;

    typedef struct {
        struct {
            uint8_t confirmed;
            NVMDB::RowId PhyRowID;
            // uint32_t modified_master;
            NodeID MasterNodeID;
        };
        uint8_t data[900];
        uint64_t dataSize;
        int seq;
        int preRXSeq;
    } Response;

    typedef struct {
        uint32_t tableID;
        NVMDB::RowId LRowID, PRowID;
        void *incoming;
    } InvalidRequest;

    typedef struct {
        uint32_t tableID;
        NVMDB::RowId LRowID, PRowID;
        NodeID nodeID;
        uint8_t confirmed;
    } InvalidResponse;

    // 锁表项信息结构
    typedef struct {
        NVMDB::RowId rowID;
        bool isX;
        uint16_t lockItems;
        NodeID masterNodeID;
    } LockItemInfo;

    typedef struct {
        uint32_t tableID;
        NodeID nodeID;
    } LockInfoRequest;

    typedef struct {
        uint32_t tableID;
        NodeID nodeID;
        uint32_t lockItemCount;
        LockItemInfo items[MAX_LOCK_ITEMS];  // 假设单次最多返回100个锁表项
    } LockInfoResponse;

    typedef struct Message {
        Message() {
            type = MESSAGE_TYPE::Empty;
        }

        MESSAGE_TYPE type;

        union {
            uint8_t data[950];
            Request TRS;
            Request TRX;
            TRRequest TRRX;
            Request TRU; // UNDO 分布式锁通信接口, 目前先沿用 Request
            Request TUR;
            Request TGN;
            Request TDR;
            TDRequest TDF; // 刷新数据
            Response TRRC;
            Response TRRP;
            Response TRRM;
            Response TRRF;
            Response TDRR;
            Response TDFR; // 刷回数据响应
            Response CFR;
            InvalidRequest TIR;
            InvalidResponse TIRA;
            InvalidResponse TIRR;
            struct {
                uint32_t tableID;
                NVMDB::RowId localPhyRowID;
                NVMDB::RowId rowID;
                NVMDB::RowId previousPhyRowID;
                int seq;
                int preRXSeq;
                void *incoming;
            }TMR;
            struct {
                int finalSeq;
                int preRXSeq;
            }TMRR;
            struct {
                NVMDB::RowId op;
                NVMDB::RowId PRowId;
                NVMDB::RowId RowID;
                uint32_t TableId;
            }TRRU;
            LockInfoRequest TLI;
            LockInfoResponse TLIR;
        } msg;
    } Message;
}