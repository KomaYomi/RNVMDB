#include "index/index_handler.h"
#include "nvm_cfg.h"
#include <cassert>
#include "lock/common.h"
#include "common/nvm_codec.h"
RDMAMessage handleIndexRequest(IndexMessage request)
{
    RDMAMessage response;
    IndexMessage resp;
    auto *pt = NVMDB::GetGlobalPACTree();
    // pt->registerThread();
    switch (request.type) {
        case INDEX_MESSAGE_TYPE::INSERT: {
            DLOG(INFO) << "The insert index request is coming";
            Key_t key;
            Val_t value;
            std::string keyStr(reinterpret_cast<const char *>(request.msg.IR.key), request.msg.IR.keyLen);
            value = request.msg.IR.value;
            // 插入操作
            key.setFromString(keyStr);
            pt->Insert(key, value);
            // CHECK(ret);
            resp.type = INDEX_MESSAGE_TYPE::INSERT_SUCCESS;
            resp.msg.IRS.flag = true;

            dist::CommonMessgae *com_msg = new dist::CommonMessgae();
            memcpy(&com_msg->data[0], &resp, sizeof(IndexMessage));
            com_msg->type = dist::MESSAGE_TYPE::INDEX;

            memcpy(&response.payload.data[0], com_msg, sizeof(dist::CommonMessgae));
            response.status = MESSAGE_STATUS::REPLIED;

            delete com_msg;
            DLOG(INFO) << "The insert index request has been processed";
            break;
        }
        case INDEX_MESSAGE_TYPE::SCAN: {
            DLOG(INFO) << "The scan index request is coming";
            Key_t minKey, maxKey;
            NVMDB::LookupSnapshot ss;
            std::string minKeyStr(reinterpret_cast<const char *>(request.msg.SR.startKey), request.msg.SR.statrKeyLen);
            minKey.setFromString(minKeyStr);
            std::string maxKeyStr(reinterpret_cast<const char *>(request.msg.SR.endKey), request.msg.SR.endKeyLen);
            maxKey.setFromString(maxKeyStr);
            memcpy(&ss, &request.msg.SR.ss, sizeof(NVMDB::LookupSnapshot));
            std::vector<std::pair<Key_t, Val_t>> m_result;
            int maxSize = request.msg.SR.maxSize;
            pt->scan(minKey, maxKey, request.msg.SR.maxSize, ss, request.msg.SR.reverse, m_result);
            if (m_result.size() > 1) {  // 因为最后一个结果通过 response 发
                NVMDB::RowId res[m_result.size() - 1];
                for (int i = 0; i < m_result.size() - 1; i++)  // 解析 RowId
                {
                    auto &key = m_result[i].first;
                    char *buf = key.getData();
                    buf += key.size() - 1 - sizeof(uint32_t);
                    DCHECK(*buf == NVMDB::CODE_TYPE::CODE_ROWID);
                    res[i] = (NVMDB::RowId)NVMDB::DecodeUint32(buf + 1);
                    resp.msg.SRS.tempResult[i] = (NVMDB::RowId)NVMDB::DecodeUint32(buf + 1);
                }
            //     auto work = g_connectionManager->getWorker(request.msg.SR.nodeId);
            //     try {
            //         DLOG(INFO) << "Scan Data 开始发送";
            //         work->postWriteForIndex(&res, (m_result.size() - 1) * sizeof(NVMDB::RowId), nullptr,
            //                                 request.msg.SR.resAddrKey, request.msg.SR.resAddr, true);
            //         work->pollCompletionForIndex(1);
            //         work->addSendQpRemainCapacity();
            //     } catch (const std::exception &e) {
            //         std::cerr << e.what() << '\n';
            //     }
            //     DLOG(INFO) << "Scan Data 发送成功";
            }
            resp.type = INDEX_MESSAGE_TYPE::SCAN_RES;
            resp.msg.SRS.size = m_result.size();
            resp.msg.SRS.flag = true;
            if (!m_result.empty()) {
                Key_t &end = m_result.back().first;
                memcpy(&resp.msg.SRS.thisEndKey[0], end.getData(), end.size());
                resp.msg.SRS.endKeyLen = end.size();
            }

            dist::CommonMessgae *com_msg = new dist::CommonMessgae();
            memcpy(&com_msg->data[0], &resp, sizeof(IndexMessage));
            com_msg->type = dist::MESSAGE_TYPE::INDEX;
            memcpy(&response.payload.data[0], com_msg, sizeof(dist::CommonMessgae));
            response.status = MESSAGE_STATUS::REPLIED;
            delete com_msg;
            DLOG(INFO) << "The scan index request has been processed";
            break;
        }
        case INDEX_MESSAGE_TYPE::GETTXSLOT: {
            // 调用本地的 getTransactionInfo 函数
            // 将结果写到 response 中
            break;
        }
        default:
            DLOG(INFO) << "unknown request type";
            break;
    }
    // pt->unregisterThread();
    return response;
}

bool handleIndexResponse(RDMAMessage *resp, char *tempResult, char *lastKey, int *size, size_t *lastKeyCharsLen)
{
    bool flag = false;
    if (resp->status == MESSAGE_STATUS::REPLIED) {
        IndexMessage response;
        dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(&resp->payload.data[0]);
        assert(com_msg->type == dist::MESSAGE_TYPE::INDEX);
        memcpy(&response, &com_msg->data[0], sizeof(IndexMessage));

        switch (response.type) {
            case INDEX_MESSAGE_TYPE::INSERT_SUCCESS:
                if (response.msg.IRS.flag) {
                    DLOG(INFO) << "索引插入成功";
                    flag = true;
                }
                break;
            case INDEX_MESSAGE_TYPE::SCAN_RES:
                if (response.msg.SRS.flag) {
                    DLOG(INFO) << "查询成功-" << "查询到的数据条数 = " << response.msg.SRS.size;
                    if (response.msg.SRS.size > 0) {
                        memcpy(lastKey, &response.msg.SRS.thisEndKey[0], response.msg.SRS.endKeyLen);
                        lastKey[response.msg.SRS.endKeyLen] = '\0';
                        *lastKeyCharsLen = response.msg.SRS.endKeyLen;
                        memcpy(tempResult, response.msg.SRS.tempResult, response.msg.SRS.size*sizeof(NVMDB::RowId));
                    }
                    *size = response.msg.SRS.size;
                    flag = true;
                }
                break;
            case INDEX_MESSAGE_TYPE::TXSLOT_RES:
                if (response.msg.TRS.flag) {
                    // 把事务的信息取到外部
                    // 外部定义 TransactionInfo txInfo{}; 传&txInfo
                    flag = true;
                }
                break;
            default:
                DLOG(INFO) << "unknown response type";
                break;
        }
    } else {
        DLOG(INFO) << "Type is not REPLIED ------";
        assert(resp->status == MESSAGE_STATUS::REPLIED);
    }
    resp->status = MESSAGE_STATUS::AVAILABLE;
    return flag;
}

bool remoteInsertIndex(const char *key, size_t keyLen, uint64_t value, uint32_t indexNodeId)
{
    // DEBUG_PRINT("远程插入key为%s,value为%llu的索引\n",key[0],value);
    RDMAMessage *message = new RDMAMessage();
    IndexMessage indexMsg;

    memcpy(&indexMsg.msg.IR.key[0], key, keyLen);
    indexMsg.msg.IR.keyLen = keyLen;
    indexMsg.msg.IR.value = value;
    indexMsg.msg.IR.nodeId = NVMDB::Cfg::Instance().NodeId();  // 需要修改，本机的 NodId
    indexMsg.type = INDEX_MESSAGE_TYPE::INSERT;

    dist::CommonMessgae *com_msg = new dist::CommonMessgae();
    memcpy(&com_msg->data[0], &indexMsg, sizeof(IndexMessage));
    com_msg->type = dist::MESSAGE_TYPE::INDEX;

    memcpy(&message->payload.data[0], com_msg, sizeof(dist::CommonMessgae));

    auto work = g_connectionManager->getWorker(indexNodeId);  // 需要修改，索引节点的 NodeId
    assert(work != nullptr);
    int mailBoxId = work->request(message);
    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    REPLIED_TYPE res = {};
    do {
        res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        if (res == REPLIED_TYPE::ACCEPT) {
            CHECK(resp);
            isSuccess = handleIndexResponse(resp);
            break;
        } else if (res == REPLIED_TYPE::DISCONNECT) {
            // 处理断开连接
            break;
        } else if (res == REPLIED_TYPE::TIMEOUTS) {
            // 处理超时
        } else {
            CHECK(false);
        }
    } while (res != REPLIED_TYPE::ACCEPT);

    delete com_msg;
    delete message;
    // if(isSuccess){
    //     DEBUG_PRINT("远程插入key为%s,value为%llu的索引成功\n",key[0],value);
    // }else
    //     DEBUG_PRINT("远程插入key为%s,value为%llu的索引失败\n",key[0],value);
    return isSuccess;
}

bool remoteScanIndex(const char *startKey, size_t startKeyLen, const char *endKey, size_t endKeyLen, int maxRange,
                     NVMDB::LookupSnapshot snapshot, bool reverse, std::vector<NVMDB::RowId> &result,
                     char *lastKeyChars, size_t *lastKeyCharsLen, uint32_t indexNodeId)
{
    // 清除上一次的数据
    result.clear();
    lastKeyChars[0] = '\0';
    *lastKeyCharsLen = 0;
    // 初始化消息
    RDMAMessage *message = new RDMAMessage();
    IndexMessage indexMsg = {};
    NVMDB::RowId tempResult[79];  // 最后一个由 response 传过来
    // ibv_mr *resMr = g_connectionManager->createMR(&tempResult[0], sizeof(NVMDB::RowId) * (maxRange - 1));
    //NVMDB::RowId *tempResult;
    memcpy(&indexMsg.msg.SR.startKey[0], startKey, startKeyLen);
    indexMsg.msg.SR.statrKeyLen = startKeyLen;
    memcpy(&indexMsg.msg.SR.endKey[0], endKey, endKeyLen);
    indexMsg.msg.SR.endKeyLen = endKeyLen;
    memcpy(&indexMsg.msg.SR.ss, &snapshot, sizeof(NVMDB::LookupSnapshot));
    indexMsg.msg.SR.maxSize = maxRange;
    indexMsg.msg.SR.reverse = reverse;
    // indexMsg.msg.SR.resAddr = (uintptr_t)&tempResult[0];
    // indexMsg.msg.SR.resAddrKey = resMr->rkey;
    indexMsg.msg.SR.nodeId = NVMDB::Cfg::Instance().NodeId();  // 需要修改，本机的 NodId
    indexMsg.type = INDEX_MESSAGE_TYPE::SCAN;

    dist::CommonMessgae *com_msg = new dist::CommonMessgae();
    memcpy(&com_msg->data[0], &indexMsg, sizeof(IndexMessage));
    com_msg->type = dist::MESSAGE_TYPE::INDEX;

    memcpy(&message->payload.data[0], com_msg, sizeof(dist::CommonMessgae));

    // 发送和处理请求
    auto work = g_connectionManager->getWorker(indexNodeId);  // 需要修改，索引节点的 NodeId
    assert(work != nullptr);
    int mailBoxId = work->request(message);
    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    // 实际返回的所有结果数量
    int resultSize = 0;
    bool needReSend =false;

    REPLIED_TYPE res = {};
    do {
        if(needReSend){
            mailBoxId = work->request(message);
            needReSend =false;
            // 可以对需要重新发送场景 以更长的超时时间 todo 增加重试次数 和与重试次数相关的waittime
            res = work->busyWaitingForReply(mailBoxId, &resp, 4000);
            DLOG(INFO) << "重新发送了请求到" << indexNodeId << "请求类型为扫描远端索引";
        }else{
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        }
        if (res == REPLIED_TYPE::ACCEPT) {
            CHECK(resp);
            isSuccess = handleIndexResponse(resp, (char *)tempResult, lastKeyChars, &resultSize, lastKeyCharsLen);
            break;
        } else if (res == REPLIED_TYPE::DISCONNECT) {
            // 处理断开连接
            //g_connectionManager->deleteMR(resMr);
            delete com_msg;
            delete message;
            return isSuccess;
        } else if (res == REPLIED_TYPE::TIMEOUTS) {
            // 处理超时
            do {
                work = g_connectionManager->getWorker(indexNodeId);
                for (int i = 0; i < 100; ++i) {
                    _mm_pause();
                }
            } while (work == NULL);
            assert(work != NULL);
            DLOG(INFO) << "超时，重新获取了向节点" << indexNodeId << "的worker";
            needReSend = true;
        } else {
            CHECK(false);
        }
    } while (res != REPLIED_TYPE::ACCEPT);

    assert(isSuccess);
    // 把数据写到 result 中
    for (int i = 0; i < resultSize - 1; i++) {
        result.emplace_back(tempResult[i]);
        DLOG(INFO) << "请求结点收到的 RowId-" << i << " = " << result[i];
    }
    // g_connectionManager->deleteMR(resMr);
    delete com_msg;
    delete message;
    return isSuccess;
}

uint32_t getIndexNode(Key_t key)
{
    uint32_t indexNodeId = 0;
    if (NVMDB::Cfg::Instance().isIndexScatter()) {  // 如果索引需要分散
        char *buf = key.getData();
        // 解析 IndexId
        uint32_t indexId = (uint32_t)NVMDB::DecodeUint32(buf);

        // 判断 IndexId == itemIndexId or config 如果是的话就直接返回所在节点
        if (NVMDB::Cfg::Instance().isSpecialIndexId(indexId)) {
            indexNodeId = NVMDB::Cfg::Instance().NodeId();
        } else {
            // 解析 w_id
            buf += sizeof(uint32_t);
            CHECK(*buf == NVMDB::CODE_INT32);
            buf++;
            int wId = (int)NVMDB::DecodeInt32(buf);

            // 判断wId在那个节点，然后return
            indexNodeId = NVMDB::Cfg::Instance().wIdWhichNode(wId);
        }
    } else {
        if (NVMDB::Cfg::Instance().HasIndex()) {
            indexNodeId = NVMDB::Cfg::Instance().NodeId();
        } else {
            indexNodeId = NVMDB::Cfg::Instance().IndexNode();
        }
    }
    return indexNodeId;
}