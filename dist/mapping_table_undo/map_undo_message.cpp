#include "mapping_table_undo/map_undo_message.h"
#include "common/nvm_types.h"
#include "glog/logging.h"
#include "rdma/connection_manager.h"
#include <cassert>
#include "nvm_table.h"
#include "lock/Metas.h"

namespace NVMDB {
RDMAMessage handleMapUndoRequest(MapUndoMessage *request)
{
    RDMAMessage response;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(response.payload.data);
    MapUndoMessage *resp = reinterpret_cast<MapUndoMessage*>(com_msg->data);

    switch (request->type) {
        case MAP_UNDO_MESSAGE_TYPE::MAP_UNDO: {
            DLOG(INFO) << "Map undo request is coming";
            bool success = false;
            
            if (request->msg.req.op == 0) {
                PRowIdAndVersion rowIdAndVersion = 
                    g_mappingTableManager->deleteItem(request->msg.req.TableId, 
                                                    request->msg.req.RowID);
                success = true;
            } else if (request->msg.req.op == 1) {
                PRowIdAndVersion rowIdAndVersion =
                    g_mappingTableManager->modifyItem(request->msg.req.TableId, 
                                                    request->msg.req.RowID,
                                                    request->msg.req.PRowId, 
                                                    false);
                success = true;
            }else {
                DCHECK(false);
                LOG(INFO) << "current bad op is" << request->msg.req.op;
                LOG(ERROR) << "handleMapUndoRequest failed";
            }

            resp->type = MAP_UNDO_MESSAGE_TYPE::MAP_UNDO_RES;
            resp->msg.resp.success = success;
            com_msg->type = dist::MESSAGE_TYPE::MAP_UNDO;
            response.status = MESSAGE_STATUS::REPLIED;
            break;
        }
        default: {
            DLOG(INFO) << "unknown request type";
            break;
        }
    }
    return response;
}

bool handleMapUndoResponse(RDMAMessage *resp) {
    if (resp->status == MESSAGE_STATUS::REPLIED) {
        dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(resp->payload.data);
        MapUndoMessage *response = reinterpret_cast<MapUndoMessage*>(com_msg->data);
        assert(com_msg->type == dist::MESSAGE_TYPE::MAP_UNDO);
        assert(response->type == MAP_UNDO_MESSAGE_TYPE::MAP_UNDO_RES);
        return response->msg.resp.success;
    }
    return false;
}

bool UndoMapUpdateRemote(RowId op, RowId PRowId, RowId RowID, uint32_t TableId, int nodeId) {
    RDMAMessage message;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(message.payload.data);
    MapUndoMessage *mapMsg = reinterpret_cast<MapUndoMessage*>(com_msg->data);

    // 设置消息
    com_msg->type = dist::MESSAGE_TYPE::MAP_UNDO;
    mapMsg->type = MAP_UNDO_MESSAGE_TYPE::MAP_UNDO;
    mapMsg->msg.req.op = op;
    mapMsg->msg.req.PRowId = PRowId;
    mapMsg->msg.req.RowID = RowID;
    mapMsg->msg.req.TableId = TableId;

    if (op != 0 && op != 1) {
        LOG(INFO) << "current bad op is" << mapMsg->msg.req.op;
        LOG(ERROR) << "undoMapUpdateRemote failed";
    }

    // 发送请求
    auto work = g_connectionManager->getWorker(nodeId);
    assert(work != nullptr);
    int mailBoxId = work->request(&message);
    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    REPLIED_TYPE res = {};
    bool needReSend = false;
    do {
        if (needReSend) {
            mailBoxId = work->request(&message);
            needReSend = false;
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
            DLOG(INFO) << "重新发送了请求到" << nodeId << "请求类型为 UndoMapUpdateRemote";
        } else {
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        }
        if (res == REPLIED_TYPE::TIMEOUTS) {
            do {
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
    isSuccess = handleMapUndoResponse(resp);
    assert(isSuccess);

    //下面代码会导致死循环 暂时删除
    // REPLIED_TYPE res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
    // do {
    //     if(res == REPLIED_TYPE::ACCEPT)
    //     {
    //         success = handleMapUndoResponse(resp);
    //     }else if(res == REPLIED_TYPE::DISCONNECT){
    //         // 处理断开连接
    //     }else if(res == REPLIED_TYPE::TIMEOUTS){
    //         // 处理超时
    //         do {
    //             work = g_connectionManager->getWorker(nodeId);
    //             for (int i = 0; i < 100; ++i) {
    //                 _mm_pause();
    //             }
    //         } while (work == NULL);
    //         assert(work != NULL);
    //         DLOG(INFO) << "超时，重新获取了向节点" << nodeId << "的worker";
    //         mailBoxId = work->request(&message);
    //         resp = nullptr;
    //         res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
    //         continue;
    //     }else{
    //         // 不应该进入这里, 或许可以加上一个 assert
    //     }
    // } while(true);
    // resp->status = MESSAGE_STATUS::AVAILABLE;
    return isSuccess;
}

RDMAMessage handleTmpMapUndoRequest(MapUndoMessage *request)
{
    RDMAMessage response;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(response.payload.data);
    MapUndoMessage *resp = reinterpret_cast<MapUndoMessage*>(com_msg->data);

    switch (request->type) {
        case MAP_UNDO_MESSAGE_TYPE::TMP_MAP_UNDO: {
            DLOG(INFO) << "Tmp Map undo request is coming";
            bool success = true;
            
            // if (request->msg.req.op == MapOp::Insert) {
            //     PRowIdAndVersion rowIdAndVersion = 
            //         g_mappingTableManager->deleteItem(request->msg.req.TableId, 
            //                                         request->msg.req.RowID);
            //     success = true;
            // } else if (request->msg.req.op == MapOp::Update) {
            //     PRowIdAndVersion rowIdAndVersion =
            //         g_mappingTableManager->modifyItem(request->msg.req.TableId, 
            //                                         request->msg.req.RowID,
            //                                         request->msg.req.PRowId, 
            //                                         true);
            //     success = true;
            // }else {
            //     DCHECK(false);
            // }
            auto node = Lock::Node::getInstance();
            auto table = node->getTable(request->msg.req.TableId);
            table->registerTmpMasterMap(request->msg.req.RowID, request->msg.req.PRowId);
            LOG(INFO) << "register Tmp Master Map success, LROWID:=" << request->msg.req.RowID << " PROWID:=" << request->msg.req.PRowId;
      
            DCHECK(node->extentWhichNode(request->msg.req.TableId, table->whichExtent(request->msg.req.PRowId)) == node->getNodeID());
            resp->type = MAP_UNDO_MESSAGE_TYPE::TMP_MAP_UNDO_RES;
            resp->msg.resp.success = success;
            com_msg->type = dist::MESSAGE_TYPE::TMP_MAP_UNDO;
            response.status = MESSAGE_STATUS::REPLIED;
            break;
        }
        default: {
            DLOG(INFO) << "unknown request type";
            break;
        }
    }
    return response;
}

bool handleTmpMapUndoResponse(RDMAMessage *resp) {
    if (resp->status == MESSAGE_STATUS::REPLIED) {
        dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(resp->payload.data);
        MapUndoMessage *response = reinterpret_cast<MapUndoMessage*>(com_msg->data);
        assert(com_msg->type == dist::MESSAGE_TYPE::TMP_MAP_UNDO);
        assert(response->type == MAP_UNDO_MESSAGE_TYPE::TMP_MAP_UNDO_RES);
        return response->msg.resp.success;
    }
    return false;
}

bool UndoTmpMapUpdateRemote(RowId op, RowId PRowId, RowId RowID, uint32_t TableId, int nodeId) {
    RDMAMessage message;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(message.payload.data);
    MapUndoMessage *mapMsg = reinterpret_cast<MapUndoMessage*>(com_msg->data);

    // 设置消息
    com_msg->type = dist::MESSAGE_TYPE::TMP_MAP_UNDO;
    mapMsg->type = MAP_UNDO_MESSAGE_TYPE::TMP_MAP_UNDO;
    mapMsg->msg.req.op = op;
    mapMsg->msg.req.PRowId = PRowId;
    mapMsg->msg.req.RowID = RowID;
    mapMsg->msg.req.TableId = TableId;

    // 发送请求
    auto work = g_connectionManager->getWorker(nodeId);
    assert(work != nullptr);
    int mailBoxId = work->request(&message);

    //下面代码会导致死循环 暂时删除
    // RDMAMessage *resp = nullptr;
    // bool success = false;
    // REPLIED_TYPE res = work->busyWaitingForReply(mailBoxId, &resp, 3000);

    // do {
    //     if(res == REPLIED_TYPE::ACCEPT)
    //     {
    //         success = handleTmpMapUndoResponse(resp);
    //     }else if(res == REPLIED_TYPE::DISCONNECT){
    //         // 处理断开连接
    //     }else if(res == REPLIED_TYPE::TIMEOUTS){
    //         // 处理超时
    //         do {
    //             work = g_connectionManager->getWorker(nodeId);
    //             for (int i = 0; i < 100; ++i) {
    //                 _mm_pause();
    //             }
    //         } while (work == NULL);
    //         assert(work != NULL);
    //         DLOG(INFO) << "超时，重新获取了向节点" << nodeId << "的worker";
    //         mailBoxId = work->request(&message);
    //         resp = nullptr;
    //         res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
    //         continue;
    //     }else{
    //         // 不应该进入这里, 或许可以加上一个 assert
    //     }
    // } while(true);
    
    // resp->status = MESSAGE_STATUS::AVAILABLE;
    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    REPLIED_TYPE res = {};
    bool needReSend = false;
    do {
        if (needReSend) {
            mailBoxId = work->request(&message);
            needReSend = false;
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
            DLOG(INFO) << "重新发送了请求到" << nodeId << "请求类型为 UndoTmpMapUpdateRemote";
        } else {
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        }
        if (res == REPLIED_TYPE::TIMEOUTS) {
            do {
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
    isSuccess = handleTmpMapUndoResponse(resp);
    assert(isSuccess);
    return isSuccess;
}


RDMAMessage handleExtentItemRegisterRequest(MapUndoMessage *request)
{
    RDMAMessage response;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(response.payload.data);
    MapUndoMessage *resp = reinterpret_cast<MapUndoMessage*>(com_msg->data);

    switch (request->type) {
        case MAP_UNDO_MESSAGE_TYPE::EXTENT_ITEM: {
            DLOG(INFO) << "extent item request is coming";
            bool success = true;
            
            auto node = Lock::Node::getInstance();
            auto table = node->getTable(request->msg.req.TableId);
            auto entry = table->getNVMTable()->m_rowIdMap->GetEntry(request->msg.req.PRowId, true, request->msg.req.PRowId);
            DCHECK(entry != nullptr);
            Lock::LockRow* row = entry->lockRow;
            table->registierRowIDXToExtentItem(request->msg.req.PRowId, row);

            resp->type = MAP_UNDO_MESSAGE_TYPE::EXTENT_ITEM_RES;
            resp->msg.resp.success = success;
            com_msg->type = dist::MESSAGE_TYPE::EXTENT_ITEM;
            response.status = MESSAGE_STATUS::REPLIED;
            entry->TryLock();
            entry->decreaseReference();
            entry->Unlock();
            break;
        }
        default: {
            DLOG(INFO) << "unknown request type in handleExtentItemRegisterRequest";
            break;
        }
    }
    return response;
}

bool handleExtentItemResponse(RDMAMessage *resp) {
    if (resp->status == MESSAGE_STATUS::REPLIED) {
        dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(resp->payload.data);
        MapUndoMessage *response = reinterpret_cast<MapUndoMessage*>(com_msg->data);
        assert(com_msg->type == dist::MESSAGE_TYPE::EXTENT_ITEM);
        assert(response->type == MAP_UNDO_MESSAGE_TYPE::EXTENT_ITEM_RES);
        return response->msg.resp.success;
    }
    return false;
}

bool ExtentItemRegisterRemote(RowId PRowId, uint32_t TableId, int nodeId) {
    RDMAMessage message;
    dist::CommonMessgae *com_msg = reinterpret_cast<dist::CommonMessgae*>(message.payload.data);
    MapUndoMessage *mapMsg = reinterpret_cast<MapUndoMessage*>(com_msg->data);

    // 设置消息
    com_msg->type = dist::MESSAGE_TYPE::EXTENT_ITEM;
    mapMsg->type = MAP_UNDO_MESSAGE_TYPE::EXTENT_ITEM;
    mapMsg->msg.req.PRowId = PRowId;
    mapMsg->msg.req.TableId = TableId;

    // 发送请求
    auto work = g_connectionManager->getWorker(nodeId);
    assert(work != nullptr);
    int mailBoxId = work->request(&message);

    RDMAMessage *resp = nullptr;
    bool isSuccess = false;
    REPLIED_TYPE res = {};
    bool needReSend = false;
    do {
        if (needReSend) {
            mailBoxId = work->request(&message);
            needReSend = false;
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
            DLOG(INFO) << "重新发送了请求到" << nodeId << "请求类型为 UndoTmpMapUpdateRemote";
        } else {
            res = work->busyWaitingForReply(mailBoxId, &resp, 3000);
        }
        if (res == REPLIED_TYPE::TIMEOUTS) {
            do {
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
    isSuccess = handleExtentItemResponse(resp);
    assert(isSuccess);
    return isSuccess;
}


} // namespace NVMDB