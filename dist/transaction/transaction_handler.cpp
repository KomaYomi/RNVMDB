#include "transaction/transaction_handler.h"
#include "undo/nvm_undo_segment.h"
#include <cassert>

namespace NVMDB {

RDMAMessage handleTransactionRequest(TxMessage *request)
{
    RDMAMessage response;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(response.payload.data);
    TxMessage *resp = reinterpret_cast<TxMessage*>(com_msg->data);
		switch (request->type) {
				case TRANSACTION_MESSAGE_TYPE::GET: {
            DLOG(INFO) << "The get tx info request is coming";
						TxSlotPtr txSlotPtr = request->msg.GR.txSlotPtr;
						int segId = (int)TxSlotPtrGetSegment(txSlotPtr); 
						// int nodeId = (int)TxSlotPtrGetNode(segId); //这里有错误
            int nodeId = (int)TxSlotPtrGetNode(txSlotPtr); //这里有错误
						UndoSegment *undo_segment = GetUndoSegment(segId);
						auto slotId = static_cast<uint32>(txSlotPtr & TSP_SLOT_ID_MASK);
						resp->msg.GRS.notRecycled = undo_segment->getTransactionInfo(slotId, &resp->msg.GRS.txInfo);
						resp->msg.GRS.flag = true;
            resp->type = TRANSACTION_MESSAGE_TYPE::GET_RES;
            com_msg->type = dist::MESSAGE_TYPE::TRANSACTION_VISIT;
            response.status = MESSAGE_STATUS::REPLIED;
            DLOG(INFO) << "The get tx info has been processed";
						break;
				}
				default: {
						DLOG(INFO) << "unknown request type";
            break;
				}
		}
    return response;
}

static void PrintTxMessage(RDMAMessage *resp) {
		static std::map<MESSAGE_STATUS, std::string> mp1 = {
				{MESSAGE_STATUS::REPLIED, "REPLIED"},
				{MESSAGE_STATUS::AVAILABLE, "AVAILABLE"},
				{MESSAGE_STATUS::ONFLIGHT, "ONFLIGHT"}
		};
		static std::map<dist::MESSAGE_TYPE, std::string> mp2 = {
				{dist::MESSAGE_TYPE::TRANSACTION_VISIT, "TRANSACTION_VISIT"},
				{dist::MESSAGE_TYPE::UNDO_VISIT, "UNDO_VISIT"},
				{dist::MESSAGE_TYPE::DIST_LOCK, "DIST_LOCK"},
				{dist::MESSAGE_TYPE::INDEX, "INDEX"}
		};
		static std::map<TRANSACTION_MESSAGE_TYPE, std::string> mp3 = {
				{TRANSACTION_MESSAGE_TYPE::GET_RES, "GET_RES"},
		};
		dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(resp->payload.data);
		TxMessage *response = reinterpret_cast<TxMessage*>(com_msg->data);
		DLOG(INFO) << "\033[32mTxMessage = {\n" <<
							   "\tresp->status: " << mp1.at(resp->status) << "\n" <<
							   "\tcom_msg->type: " << mp2.at(com_msg->type) << "\n" <<
								 "\tresponse.type: " << mp3.at(response->type) << "\n" <<
								 "\tresponse.msg.GRS.flag: " << response->msg.GRS.flag << "\n" <<
							   "}\033[0m" << "\n";
}

bool handleTransactionResponse(RDMAMessage *resp, TransactionInfo *txInfo, bool *notRecycled) {
    DLOG(INFO) << "\033[32m==>> handleTransactionResponse\033[0m" << "\n";
    PrintTxMessage(resp);
		bool flag = false;
    if (resp->status == MESSAGE_STATUS::REPLIED) {
        dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae *>(resp->payload.data);
				TxMessage *response = reinterpret_cast<TxMessage*>(com_msg->data);
        assert(com_msg->type == dist::MESSAGE_TYPE::TRANSACTION_VISIT);

        switch (response->type) {
            case TRANSACTION_MESSAGE_TYPE::GET_RES:
                if (response->msg.GRS.flag) {
                    DLOG(INFO) << "获取tx record成功";
                    memcpy(txInfo, &response->msg.GRS.txInfo, sizeof(response->msg.GRS.txInfo));
                    *notRecycled = response->msg.GRS.notRecycled;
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

bool GetRemoteTransactionInfo(TxSlotPtr txSlotPtr, TransactionInfo* txInfo, int nodeId) {
    DLOG(INFO) << "\033[32m==>> GetRemoteTransactionInfo\033[0m" << "\n";
		// 初始化消息
    RDMAMessage message;
		dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(message.payload.data);
    TxMessage *txMsg = reinterpret_cast<TxMessage*>(com_msg->data);

		com_msg->type = dist::MESSAGE_TYPE::TRANSACTION_VISIT;
		txMsg->type = TRANSACTION_MESSAGE_TYPE::GET;
		txMsg->msg.GR.txSlotPtr = txSlotPtr;
		txMsg->msg.GR.nodeId = nodeId;

    // 发送和处理请求
    auto work = g_connectionManager->getWorker(nodeId);  // 需要修改，索引节点的 NodeId
    assert(work != nullptr);
    int mailBoxId = work->request(&message);

    bool notRecycled;
    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    REPLIED_TYPE res = {};
    bool needReSend = false;
    do {
        if (needReSend) {
            mailBoxId = work->request(&message);
            needReSend = false;
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
            DLOG(INFO) << "重新发送了请求到" << nodeId << "请求类型为 GetRemoteTransactionInfo";
        } else {
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        }
        if (res == REPLIED_TYPE::TIMEOUTS) {
            // 处理超时
            //当前未处理超时 会永远进入此分支 并继续执行do while
            // 我先把此处逻辑改为 尝试重新获取一个worker 看看能否让下次request得到正确响应
            do {
                // 这里在对端机器重启时 应该有可能拿不到worker吧？后续和耀宗确认一下
                work = g_connectionManager->getWorker(nodeId);
                for (int i = 0; i < 100; ++i) {
                    _mm_pause();
                }
            } while (work == NULL);
            assert(work != NULL);
            DLOG(INFO) << "超时，重新获取了向节点" << nodeId << "的worker";
            needReSend = true;
        } else if (res == REPLIED_TYPE::DISCONNECT) {
            return isSuccess;
        }
    } while (res != REPLIED_TYPE::ACCEPT);
    isSuccess = handleTransactionResponse(resp, txInfo, &notRecycled);
    assert(isSuccess);
    return notRecycled;
}

} // namespace NVMDB
