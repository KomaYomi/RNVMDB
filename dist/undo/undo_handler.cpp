#include "undo/undo_handler.h"
#include "undo/nvm_undo_segment.h"
#include <cassert>

namespace NVMDB {

RDMAMessage handleUndoRequest(UndoMessage *request)
{
    RDMAMessage response;
		dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(response.payload.data);
    UndoMessage *resp = reinterpret_cast<UndoMessage*>(com_msg->data);
		switch (request->type) {
				case UNDO_MESSAGE_TYPE::GET: {
            DLOG(INFO) << "The get undo record request is coming";
						UndoRecPtr undoRecPtr = request->msg.GR.undoRecPtr;
						int segId = (int)UndoRecPtrGetSegment(undoRecPtr);
						int nodeId = (int)UndoRecPtrGetNode(segId);
						UndoSegment *segment = GetUndoSegment(segId);
						segment->getUndoRecord(undoRecPtr, &resp->msg.GRS.undoRecord);
						resp->msg.GRS.flag = true;
            resp->type = UNDO_MESSAGE_TYPE::GET_RES;
            com_msg->type = dist::MESSAGE_TYPE::UNDO_VISIT;
            response.status = MESSAGE_STATUS::REPLIED;
            DLOG(INFO) << "The get undo record has been processed";
						break;
				}
				default: {
						DLOG(INFO) << "unknown request type";
            break;
				}
		}
    return response;
}

bool handleUndoResponse(RDMAMessage *resp, UndoRecord *undoRecordCache) {
    DLOG(INFO) << "\033[32m==>> handleUndoResponse\033[0m" << "\n";
    bool flag = false;
    if (resp->status == MESSAGE_STATUS::REPLIED) {
				dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(resp->payload.data);
        UndoMessage *response = reinterpret_cast<UndoMessage*>(com_msg->data);
        assert(com_msg->type == dist::MESSAGE_TYPE::UNDO_VISIT);

        switch (response->type) {
            case UNDO_MESSAGE_TYPE::GET_RES:
                if (response->msg.GRS.flag) {
                    DLOG(INFO) << "获取undo record成功";
                    memcpy(undoRecordCache, &response->msg.GRS.undoRecord, sizeof(response->msg.GRS.undoRecord) + response->msg.GRS.undoRecord.m_payload);
                    flag = true;
                }
                break;
            default:
                DLOG(INFO) << "unknown response type";
                break;
        }
    }
    resp->status = MESSAGE_STATUS::AVAILABLE;
    return flag;
}

void GetRemoteUndoRecord(UndoRecPtr undoRecPtr, UndoRecord* undoRecordCache, int nodeId) {
    DLOG(INFO) << "\033[32m==>> GetRemoteUndoRecord\033[0m" << "\n";
    // 初始化消息
    RDMAMessage message;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(message.payload.data);
    UndoMessage *undoMsg = reinterpret_cast<UndoMessage*>(com_msg->data);

    com_msg->type = dist::MESSAGE_TYPE::UNDO_VISIT;
    undoMsg->type = UNDO_MESSAGE_TYPE::GET;
    undoMsg->msg.GR.undoRecPtr = undoRecPtr;
    undoMsg->msg.GR.nodeId = nodeId;

    // 发送和处理请求
    auto work = g_connectionManager->getWorker(nodeId);  // 需要修改，索引节点的 NodeId
    assert(work != nullptr);
    int mailBoxId = work->request(&message);
    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    bool needReSend = false;

    REPLIED_TYPE res = {};
    do {
        if (needReSend) {
            mailBoxId = work->request(&message);
            needReSend = false;
            // 可以对需要重新发送场景以更长的超时时间 todo 增加重试次数 和与重试次数相关的waittime
            res = work->busyWaitingForReply(mailBoxId, &resp, 4000);
            DLOG(INFO) << "重新发送了请求到" << nodeId << "请求类型为获取远端撤销记录";
        } else {
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        }
        if (res == REPLIED_TYPE::ACCEPT) {
            CHECK(resp);
            isSuccess = handleUndoResponse(resp, undoRecordCache);
            break;
        } else if (res == REPLIED_TYPE::DISCONNECT) {
            // 处理断开连接
            DLOG(WARNING) << "与节点" << nodeId << "的连接已断开";
            return;
        } else if (res == REPLIED_TYPE::TIMEOUTS) {
            // 处理超时
            do {
                work = g_connectionManager->getWorker(nodeId);
                for (int i = 0; i < 100; ++i) {
                    _mm_pause();
                }
            } while (work == nullptr);
            assert(work != nullptr);
            DLOG(INFO) << "超时，重新获取了向节点" << nodeId << "的worker";
            needReSend = true;
        } else {
            CHECK(false);
        }
    } while (res != REPLIED_TYPE::ACCEPT);

    assert(isSuccess);
}

} // namespace NVMDB
