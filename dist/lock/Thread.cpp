//
// Created by cosikng on 2024/7/23.
//
#include "Thread.h"

#include <cstdint>
#include <cstring>

#include "glog/logging.h"
#include "heap/nvm_map_undo.h"
#include "mapping_table/MappingTableManager.h"
#include "common.h"
#include "lock_Agent.h"
#include "Node.h"
#include "nvm_table.h"
//#include "entry_logger.hpp"

namespace Lock {
    thread_local std::shared_ptr<Flags> BaseThread::flags = std::make_shared<Flags>();

    ReceiveThread::ReceiveThread(Node *node) : BaseThread(node) {
    }

    void ReceiveThread::start() {
        // std::cout << "RecStart" << std::endl;
        work_thread = std::thread(&ReceiveThread::run, this);
    }
    
    void ReceiveThread::run() {
        // std::cout << "Rec" << std::endl;
        Message msg;
        while (true) {
            node->getQueue()->dequeue(msg);
            if (msg.type == MESSAGE_TYPE::Finish) {
                break;
            }
            std::thread(&ReceiveThread::handleMessage, this, msg).detach();
        }
    }

    // 代替原来的getOrInsert对某一锁行加锁，并处理各种放弃标志位
    int tryLockRow(LockRow *row, LightLock* lock){
        //确保调用时未获得表行的锁
        DCHECK(!lock->own_lock());
        while (true) {
            //返回-1代表请求者主动放弃了锁，-2代表我自己放弃了锁，需要告知请求者向新的Master请求
            if (BaseThread::flags->stopWaitForLock) {
                return -1;
            }
            if (BaseThread::flags->rejectAllRequests) {
                return -2;
            }
            //返回-3代表请求者的TGN请求应该被拒绝，因为本节点正在执行放弃锁的流程
            if (BaseThread::flags->rejectTGN) {
                BaseThread::flags->rejectTGN = false;
                return -3;
            }
            if(lock->try_lock()){
                if(row->valid) return 0;
                else{
                    row->valid = true;
                    return 1;
                }
            }
            else{
                std::this_thread::sleep_for(std::chrono::milliseconds(WAIT_TIME_MS));
            }
        }
    }

    Message ReceiveThread::handleMessage(const Message msg) {
        // std::cout << "Received message of type: " << static_cast<int>(msg.type) << std::endl;
        Message response;
        // 根据消息类型处理消息
        switch (msg.type) {
            case MESSAGE_TYPE::TRS: {
                // 先找到对应的表
                auto table = node->getTable(msg.msg.TRS.tableID);
                DLOG(INFO) << "节点" << node->getNodeID() << "收到了来自节点" << msg.msg.TRS.nodeID << "对" << msg.msg.TRS.LRowID << "的S请求" << std::endl;
                NVMDB::RowId rowID = msg.msg.TRS.PRowID != INVALID_ROWID ? msg.msg.TRS.PRowID : msg.msg.TRS.LRowID;
                NodeID nodeID = msg.msg.TRS.nodeID;
                uint64_t CSN = msg.msg.TRS.CSN;
                int seq;
                int preRXseq;
                NVMDB::RowId PRowID;
                NVMDB::RowId LRowID = msg.msg.TRS.LRowID;
                bool isMaster = msg.msg.TRS.seq != -1;
                if (msg.msg.TRS.seq == -1) {
                RETRY_GETSEQ_S:
                    NVMDB::PRowIdAndVersion result;
                    // TODO：扩缩容迁移会遇到映射表迁移，此时怎么处理？
                    PRowID = table->getMap()->nvm_findIDForS(rowID, result);
                    isMaster |= (PRowID == INVALID_ROWID);
                    isMaster |= (node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) == node->getNodeID());
                    // PRowID = node->getMap()->findIDForS(rowID, rowMapLock);
                    // DCHECK(node->getSeq(rowID,seq,std::move(rowMapLock)));
                    if (!table->optim_getSeq(rowID, seq, preRXseq, result)) goto RETRY_GETSEQ_S;
                } else
                    PRowID = msg.msg.TRS.PRowID;

                if (isMaster) {
                    // 本节点是Master

                    // PS:seq不为-1表示是向非Home发的，那么一定是Master（用ensure判断），而如果seq为-1则代表是向Home发的，此时PRowID也为-1代表没有迁移，Home即是Master

                    // 如果Home和Master是同一个节点，请求者在向Home请求时，消息中的seq会置为-1
                    // 如果消息中的seq是-1，那么本节点既是Home也是Master，用上面获取到的seq，
                    // 如果消息中seq不是-1，那代表这个值是从Home那儿拿来的，用这个值// 注册本线程的Flags
                    table->setFlags(ReqInfo(nodeID, LRowID), BaseThread::flags);
                    // 利用请求中附带的LRowID从RowIDMap中获取锁表项
                    auto entry = table->getNVMTable()->m_rowIdMap->GetEntry(msg.msg.TRS.LRowID, true, PRowID);
                    DCHECK(entry != nullptr);
                RESTART_S:
                    if (msg.msg.TRS.seq != -1) {
                        seq = msg.msg.TRS.seq;
                        preRXseq = msg.msg.TRX.preRXSeq;
                    }

                    BaseThread::flags->seq = seq;
                    BaseThread::flags->preRXSeq = preRXseq;

                    // 先加extent锁
                    bool isEvicted;
                    if (!table->tryExtentIDLockS(table->whichExtent(rowID), isEvicted)) {
                        // Extent上锁失败，遇到了迁移或落盘，需要等待Extent锁释放
                        if (isEvicted) {
                            //如果是因为落盘导致的加锁失败，可以在本节点重试
                            // node->delFlags(ReqInfo(nodeID, rowID));
                            std::this_thread::yield();
                            goto RESTART_S;
                        } else {
                            // 由于迁移导致的加锁失败，迁移后Master可能会变动，需要告知请求者
                            response.type = MESSAGE_TYPE::TRRF;
                            response.msg.TRRF.confirmed = 1;
                            // 这种情况对应未发生迁移（包含本地迁移），即LRowID==PRowID
                            // 向请求者告知序列号
                            response.msg.TRRF.seq = seq;
                            // 将请求打回，删掉对应的flags
                            table->delFlags(ReqInfo(nodeID, LRowID));
                            break;
                        }
                    }

                    // 确定本节点是Master后且拿到Extent锁后，注册到正在等待加锁的计数器中
                    table->setReqInfo(NodeStat::S_LOCK, PRowID, 0);

                    auto row = entry->lockRow;
                    auto agentRow = entry->lockRow->agentLockRow;
                    LightLock rowLock(row->mtx, false);
                    int ret = tryLockRow(row, &rowLock);
                    if (ret == -1) {
                        //（已解决？）这里没拿到锁表，也就没对序列号自增和通知下一请求，可能导致后面的X请求被卡住
                        //收到了放弃锁的申请
                        // 向请求者回复

                        //由于这里没拿到锁表，放弃后无法对序列号加一，所以暂时拒绝TGN
                        //由于这里已经设置了放弃标志位，需要改回去
                        table->finishGiveUp(rowID);
                        //这里是拒绝了放弃请求，处理线程结束，请求消失
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        //拒绝请求者的TGN
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.PhyRowID = rowID;
                        response.msg.TRRM.seq = seq;
                        response.msg.TRRM.preRXSeq = preRXseq;
                        response.msg.TRRM.confirmed = 0;
                        // 放掉Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        break;
                    }
                    if (ret == -2) {
                        // 本节点负责去请求X锁的线程放弃了申请锁并告知了本线程，本线程要告知请求者（后置节点）变更请求对象（Home）
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.confirmed = 1;
                        response.msg.TRRM.seq = BaseThread::flags->seq;
                        response.msg.TRRM.preRXSeq = BaseThread::flags->preRXSeq;
                        // 无论seq是否有效一律赋值，交给请求者去判断
                        response.msg.TRRM.PhyRowID = BaseThread::flags->previousPhyRowID;
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        // 放掉Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        break;
                    }
                    if (ret == -3) {
                        //拒绝请求者的TGN
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.confirmed = 0;
                        response.msg.TRRM.PhyRowID = rowID;
                        response.msg.TRRM.seq = seq;
                        response.msg.TRRM.preRXSeq = preRXseq;
                        //这里是拒绝了放弃请求，处理线程结束，请求消失
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        // 放掉Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        break;
                    }
                    // 等到自己的轮次
                    DCHECK(rowLock.own_lock());
                    // 这里只可能是本节点在持有X锁
                    // X放锁是本地行为，由主线程操作锁表
                    DLOG(INFO) << "等待本地X放锁\n";

                    auto start = std::chrono::steady_clock::now();
                    auto last_log_time = start;
                    int wait_count = 0;
                    // 前置的RX还未执行
                    // while(row->seq <= preRXseq){
                    //     rowLock.unlock();
                    //     for(int i=0;i<50;++i) _mm_pause();
                    //     rowLock.lock();
                    //     wait_count++;
                    //     if (wait_count % 100 == 0) {  // 每等待100次检查一次时间
                    //         auto now = std::chrono::steady_clock::now();
                    //         auto total_elapsed =
                    //             std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();
                    //         if (total_elapsed >= 300) {  // 如果等待时间超过1秒,等待其他请求到达
                    //             break;
                    //         }
                    //     }
                    // }
                    // while(row->seq <= preRXseq){ // preRXseq  = -1 本地最小都等于0
                    //     abort();
                    //     rowLock.unlock();
                    //     for(int i=0;i<50;++i) _mm_pause(); //2US*50 100US
                    //     rowLock.lock();
                    //     wait_count++;
                    //     if (wait_count % 100 == 0) {  // 每等待100次检查一次时间 100US*10 = 1MS
                    //         auto now = std::chrono::steady_clock::now();
                    //         auto total_elapsed =
                    //             std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();
                    //         if (total_elapsed >= 10) {  // 如果等待时间超过1秒,等待其他请求到达
                    //             break;
                    //         }
                    //     }
                    // }
                    // if (isMaster && seq < 0 && row->seq >= 0) {
                    //     // DLOG(INFO) << "handleMessage.TRS Set row->seq to -10000 when isMaster && seq <0 && row->seq>= 0";
                    //     // row->seq = -10000;
                    //     row->seq = seq;
                    //     DLOG(INFO) << "handleMessage.TRS Set row->seq to seq when isMaster && seq <0 && row->seq>= 0, seq =:" << seq;
                    // }
                    // S可以无序，每完成一个请求加1即可
                    ++row->seq;
                    // 有独占冲突，存在本地拥有/远端拥有RX（远端拥有即本地不拥有S）
                    if (checkConflictForS(row)) {
                        NVMDB::RowId logicalRowID = LRowID;
                        DCHECK(logicalRowID != INVALID_ROWID);
                        DCHECK(row->lockItems.count() == 1); // 只有一个节点拥有排他锁
                        for (int i = 0; i < MAX_NODES; ++i) {
                            if (row->lockItems.test(i)) {
                                // 自己可能持有RX锁，不经过远程通信
                                if(i == node->getNodeID()){
                                    // 本地处理RX/X
                                    if (!table->getAgent()->releaseExclusiveLock(row)) {
                                        //如果加锁失败，即请求者放弃了申请锁，返回对应消息
                                        // 向请求者回复
                                        response.type = MESSAGE_TYPE::TRRC;
                                        response.msg.TRRC.confirmed = 0;
                                        table->finishGiveUp(rowID);
                                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                                        table->delFlags(ReqInfo(nodeID, LRowID));
                                        // 请求者放弃了申请锁，放掉Extent锁
                                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                                        // 释放掉本地的占有
                                        entry->TryLock();
                                        entry->decreaseReference();
                                        entry->Unlock();
                                        break;
                                    }
                                }
                                else {
                                        // 封装成TIR消息告知持有节点释放掉锁（外部放锁）产生冲突了RX
                                        Message msg;
                                        msg.type = MESSAGE_TYPE::TIR; // 无效掉RX锁是否需要包含类型在其中
                                        msg.msg.TIR.LRowID = logicalRowID;   // 无效请求的发出者是master
                                        msg.msg.TIR.PRowID = PRowID ; // 实际的物理rowID
                                        msg.msg.TIR.tableID = table->getTableID(); // Master节点的TableID
                                        // msg.msg.TIR.state = Lock_State::Node_RX;
                                        DLOG(INFO) << "准备无效RX\n";
                                        // 申请S的节点不可能存在RX锁
                                        DCHECK(i != nodeID);
                                        MailToken token = node->sendMessage(i, msg);
                                        int waitTime = 0;
                                        while (!node->receieveMessage(token, WAIT_TIME_MS, &msg)) {
                                            waitTime += WAIT_TIME_MS;
                                            if (waitTime >= MAX_WAIT_TIME_MS) {
                                                // 超过了最大等待时间，告知放弃锁
                                                // 这个告知相当于“撤回”无效请求，但能否撤回成功要看对方的TIR处理过程
                                                msg.type = MESSAGE_TYPE::TGN;
                                                msg.msg.TGN.nodeID = -1;
                                                msg.msg.TGN.LRowID = logicalRowID;
                                                msg.msg.TGN.PRowID = PRowID;
                                                msg.msg.TGN.tableID = table->getTableID();

                                                // 此时锁表中的持有者应该都被发送了无效请求
                                                DCHECK(row->lockItems.count() == 0);
                                                node->sendMessage(i, msg);
                                            }
                                        }
                                        if (msg.type != MESSAGE_TYPE::TIRA) {
                                            // 对方拒绝释放锁，但这个拒绝是我自己要求的，可以看作是对我放弃告知的回复
                                            DCHECK(msg.type == MESSAGE_TYPE::TIRR);
                                            // 回复申请节点，申请失败
                                            response.type = MESSAGE_TYPE::TRRC;
                                            response.msg.TRRC.confirmed = 0;
                                            table->finishGiveUp(rowID);
                                            table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                                            table->delFlags(ReqInfo(nodeID, LRowID));
                                            // 请求者放弃了申请锁，放掉Extent锁
                                            table->releaseExtentIDLockS(table->whichExtent(rowID));
                                            entry->TryLock();
                                            entry->decreaseReference();
                                            entry->Unlock();
                                            break;
                                        }
                                        // 更改锁表中的状态 (既恢复之前的存在的) //远端, 作为Master需要处理本地的
                                        table->deleteRowIDXFromExtentItem(row->rowID);
                                        table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                                        row->isX = false;
                                    }
                                row->lockItems.reset(i);
                            }
                        }
                    }
                    
                   // 代表远端成功加上锁
                    row->lockItems.set(nodeID);

                    // 向请求者回复
                    response.type = MESSAGE_TYPE::TRRC;
                    response.msg.TRRC.confirmed = 1;
                    response.msg.TRRC.MasterNodeID = node->getNodeID();

                    char *buffer = reinterpret_cast<char*>(response.msg.TRRC.data);
                    uint64_t bufferSize = response.msg.TRRC.dataSize = table->getNVMTupleLen();
                    //uint64_t CSN = msg.msg.TRS.CSN;
                    // DCHECK(CSN > NVMDB::INVALID_CSN);
                    bool vilid = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getTupleByRowId(rowID, false, true, buffer, bufferSize, CSN);
                    if(!vilid){
                        // 申请失败找不到可用的数据，请回滚操作
                        response.msg.TRRC.confirmed = 0;
                        int ret = memset_s(buffer, bufferSize, 0, bufferSize);
                        DCHECK(ret == EOK);
                    }
                    // table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                    table->delFlags(ReqInfo(nodeID, LRowID));
                    table->releaseExtentIDLockS(table->whichExtent(rowID));
                    entry->TryLock();
                    entry->decreaseReference();
                    entry->Unlock();
                } else {
                    // 当前节点是Home且不是Master
                    //  向请求者回复
                    response.type = MESSAGE_TYPE::TRRP;
                    response.msg.TRRP.PhyRowID = PRowID;
                    response.msg.TRRP.seq = seq;
                    response.msg.TRRP.preRXSeq = preRXseq;
                    // LOG(INFO) << "Line " << __LINE__ << "TRS处理中，回复TRRP消息，PRowID" << PRowID << ", 消息内seq为: " << seq;
                    // responseQue->enqueue(response);
                }
                break;
            }
            case MESSAGE_TYPE::TRU: {
                /* (lyn) After receiving TRU, we need to add a new message type TRU here. 
                    1. Construct UNDO-record
                    2. Add UNDO-record and send a TRRU
                 */
                auto table = node->getTable(msg.msg.TRU.tableID);
                //DEBUG_PRINT("节点%d收到了来自节点%d对%d的UNDO请求\n", node->getNodeID(), msg.msg.TRU.nodeID, msg.msg.TRU.LRowID);

                NVMDB::RowId rowID = msg.msg.TRU.LRowID;
                NVMDB::RowId newRowID = msg.msg.TRU.newRowID;

                // if (msg.msg.TRU.seq == -1)
                // {
                    NVMDB::PRowIdAndVersion result;
                    // 这一段的最终目的就是把 UndoRecord 发回给 lock_Agent.cpp!
                    // 找到对应的表
                    // 1. 从未被修改的映射表中获取当前的状态 maptuple

                    //TODO 这里需要映射表提供功能：明确本次获取映射表改动是 Insert 还是 Update
                    //现在没有明确的OP 这里默认使用 InvalidMapOp 来初始化MapTuple 中的op字段 会导致后续rollback时无法处理
                    result = NVMDB::g_mappingTableManager->searchItem(msg.msg.TRU.tableID, rowID);
                    NVMDB::MapTuple undomap_state(result.PRowId, rowID, msg.msg.TRU.tableID);
                    if (result.PRowId == NVMDB::InvalidPRowId) {
                        undomap_state.op = 0;
                        //在没有查询到时映射表次条目为空，可以认为是Lrowid==Prowid
                        undomap_state.PRowId = rowID;
                    } else {
                        undomap_state.op = 1;
                    }

                    // 2. PrepareMapUpdate 并且修改映射表
                    // undorecord内不宜增加更多成员，会导致heap类型undorecord也占用空间，将其修改为放在请求端构造

                    //发送端显式转换（其实不转换int也是如此）
                    response.msg.TRRU.op =undomap_state.op;
                    response.msg.TRRU.PRowId = undomap_state.PRowId;
                    response.msg.TRRU.RowID = undomap_state.RowID;
                    response.msg.TRRU.TableId = undomap_state.tableid;
                    DLOG(INFO) << "\033[32m" << "Prepared TRRU Response" << "\033[0m" << " - "
                               << "\033[33m" << "Operation: " << static_cast<int>(response.msg.TRRU.op) << "\033[0m"
                               << "\033[34m" << ", PRowId: " << response.msg.TRRU.PRowId << "\033[0m"
                               << "\033[34m" << ", RowID: " << response.msg.TRRU.RowID << "\033[0m"
                               << "\033[33m" << ", TableId: " << response.msg.TRRU.TableId << "\033[0m";

                    // 3. 在完成之后， 构建返回信息 (里面应该需要有一个 UndoRecord, 需要让 struct 满足)
                    response.type = MESSAGE_TYPE::TRRU;
                    // response.msg.TRRU.undo_record = undo_record;
                // }
                break;
            }
            case MESSAGE_TYPE::TRX: {
                // 先找到对应的表
                auto table = node->getTable(msg.msg.TRX.tableID);
                DLOG(INFO) << "节点" << node->getNodeID() << "收到了来自节点" << msg.msg.TRX.nodeID << "对" << msg.msg.TRX.LRowID << "的X请求" << std::endl;
                std::shared_ptr<LockRow> row;
                NVMDB::RowId rowID = msg.msg.TRX.PRowID != INVALID_ROWID ? msg.msg.TRX.PRowID : msg.msg.TRX.LRowID; //Master处的物理RowID
                NodeID nodeID = msg.msg.TRX.nodeID;
                int seq;
                int preRXSeq;
                NVMDB::RowId PRowID;
                NVMDB::RowId LRowID = msg.msg.TRX.LRowID;
                NVMDB::RowId newRowID = msg.msg.TRX.newRowID;
                uint64_t CSN = msg.msg.TRX.CSN;
                bool isMaster = (msg.msg.TRX.seq != -1);
                if (msg.msg.TRX.seq == -1) //是Home
                {
                    //Master的PRowID
                    // PRowID = node->getMap()->findIDForX(msg.msg.TRX.newRowID, rowID, rowMapLock);
                    // DCHECK(node->getAndResetSeq(rowID, seq, std::move(rowMapLock)));
                    NVMDB::PRowIdAndVersion result;
                    PRowID = table->getMap()->nvm_findIDForX(msg.msg.TRX.newRowID, rowID, result);
                    isMaster |= (PRowID == INVALID_ROWID);
                    isMaster |= (node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) == node->getNodeID());
                    // DCHECK(table->optim_getAndResetSeq(rowID,seq,result));
                    auto ret = table->optim_getAndResetSeq(rowID, seq, preRXSeq, result);
                    DCHECK(ret);
                    DLOG(INFO) << "TRX消息中: seq: " << msg.msg.TRX.seq << " 本节点为home,optim_getAndResetSeq将seq重设为: " << seq;
                } else{
                    PRowID = msg.msg.TRX.PRowID;
                    DLOG(INFO) << "TRX消息中: seq: " << msg.msg.TRX.seq << "本节点不是home";
                }
                // 判断条件太宽泛了会其他异常错误导致卡死，获取到的应该是临时映射表中的值在（映射表有值代表迁出了，但是对于迁入节点咋没有临时映射表呢），应该更具PowID是否是来加强
                //if (msg.msg.TRX.seq != -1 || PRowID == INVALID_ROWID) {
                if (isMaster) {
                    // 本节点是Master
                    table->setFlags(ReqInfo(nodeID, LRowID), BaseThread::flags);
                RESTART_X:
                    if (msg.msg.TRX.seq != -1) {  // 本节点不是 home
                        seq = msg.msg.TRX.seq;
                        DLOG(INFO)<< " 本节点为master,将seq设置为TRX消息中seq" << seq;
                    }

                    BaseThread::flags->seq = seq;

                    // 先加Extent锁
                    bool isEvicted;
                    if (!table->tryExtentIDLockS(table->whichExtent(rowID), isEvicted)) {
                        // Extent上锁失败，遇到了迁移或落盘，需要等待Extent锁释放
                        if (isEvicted) {
                            //如果是因为落盘导致的加锁失败，可以在本节点重试
                            // node->delFlags(ReqInfo(nodeID, rowID));
                            std::this_thread::yield();
                            goto RESTART_X;
                        } else {
                            // 由于迁移导致的加锁失败，迁移后Master可能会变动，需要告知请求者
                            response.type = MESSAGE_TYPE::TRRF;
                            response.msg.TRRF.confirmed = 1;
                            // 向请求者告知序列号
                            response.msg.TRRF.seq = seq;
                            // 将请求打回，删掉对应的flags
                            table->delFlags(ReqInfo(nodeID, LRowID));
                            break;
                        }
                    }

                    // 确定本节点是Master后，注册到正在等待加锁的计数器中
                    table->setReqInfo(NodeStat::X_LOCK, rowID, seq);
                    DLOG(INFO) << " 本节点为master,setReqInfo将seq设置为" << seq;

                    // 利用请求中附带的LRowID从RowIDMap中获取锁表项
                    auto entry = table->getNVMTable()->m_rowIdMap->GetEntry(LRowID, true, PRowID);
                    // auto entry = table->getNVMTable()->m_rowIdMap->ReadEntry(msg.msg.TRS.LRowID, PRowID);
                    DCHECK(entry != nullptr);
                    auto row = entry->lockRow;
                    LightLock rowLock(row->mtx, false);
                    int ret = tryLockRow(row, &rowLock);
                    if (ret == -1) {
                        //（已解决）这里没拿到锁表，也就没对序列号自增和通知下一请求，可能导致后面的X请求被卡住...X请求也会吗？？--
                        //---------X请求的序列号可以被回收利用
                        //收到了放弃锁的申请
                        // 向请求者回复
                        response.type = MESSAGE_TYPE::TRRC;
                        response.msg.TRRC.confirmed = 0;

                        //向请求者发送他当前的序列号
                        response.msg.TRRC.seq = seq;
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的X" << std::endl;
                        table->finishGiveUp(rowID);
                        table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                        //放Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        DLOG(INFO) << "回复了TRRC消息，其中seq为" << seq; 
                        break;
                    }
                    if (ret == -2) {
                        //本节点负责去请求X锁的线程放弃了申请锁并告知了本线程，本线程要告知请求者（后置节点）变更请求对象（Home或Master）
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.seq = BaseThread::flags->seq;
                        response.msg.TRRM.confirmed = 1;

                        //无论seq是否有效一律赋值，交给请求者去判断
                        response.msg.TRRM.PhyRowID = BaseThread::flags->previousPhyRowID;
                        table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                        //放Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        DLOG(INFO) << "回复了TRRM消息，其中seq为" << response.msg.TRRM.seq;
                        break;
                    }
                    if (ret == -3) {
                        //拒绝请求者的TGN
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.confirmed = 0;
                        response.msg.TRRM.PhyRowID = rowID;
                        response.msg.TRRM.seq = seq;
                        //这里是拒绝了放弃请求，处理线程结束，请求消失
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                        // 放掉Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        DLOG(INFO) << "回复了TRRM消息，其中seq为" << response.msg.TRRM.seq;
                        break;
                    }

                    auto start = std::chrono::steady_clock::now();
                    auto last_log_time = start;
                    int wait_count = 0;
                    // bool timeout = false;
                    // 等到自己的轮次
                    // row->L_var.wait(*rowLock, [row, seq] { return row->seq == seq; });
                    while(row->seq != seq){
                        rowLock.unlock();
                        for(int i=0;i<50;++i) _mm_pause();
                        rowLock.lock();
                        wait_count++;
                        if (wait_count % 100 == 0) {  // 每等待10000次检查一次时间
                            auto now = std::chrono::steady_clock::now();
                            auto total_elapsed =
                                std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();
                            if (total_elapsed >= 10) {  // 如果等待时间超过1秒,等待其他请求到达
                                if(row->preRXseq == -2)
                                    break;
                            }
                        }
                    }

                    // while(row->seq != seq){
                    //     rowLock.unlock();
                    //     for(int i=0;i<10;++i) _mm_pause();
                    //     rowLock.lock();
                    //     break;
                    // }

                    // if (unlikely(isMaster && NVMDB::NodeStateManager::getInstance().getHasCrashed() && static_cast<int>(row->seq) < -10)) {
                    //     row->seq = seq;
                    //     DLOG(INFO) << "识别到本节点重启过，将锁表中seq置为" << static_cast<int>(seq);
                    // } else {
                    //     auto start = std::chrono::steady_clock::now();
                    //     auto last_log_time = start;
                    //     int wait_count = 0;
                    //     bool timeout = false;
                    //     while(row->seq != seq){
                    //         rowLock.unlock();
                    //         for(int i=0;i<10;++i) _mm_pause();
                    //         rowLock.lock();
                    //         break;
                            // wait_count++;

                            // if (wait_count % 100 == 0) {  // 每等待10000次检查一次时间
                            //     auto now = std::chrono::steady_clock::now();
                            //     auto elapsed_since_last_log =
                            //         std::chrono::duration_cast<std::chrono::seconds>(now - last_log_time).count();
                            //     if (elapsed_since_last_log >= 1) {  // 每经过1秒输出一次日志
                            //         auto total_elapsed =
                            //             std::chrono::duration_cast<std::chrono::seconds>(now - start).count();
                            //         DLOG(INFO) << "在TRX seq检查已经等待了 " << total_elapsed << " 秒" << "当前seq为" << static_cast<int>(row->seq) << "，请求的seq为" << seq;
                            //         last_log_time = now;
                            //     }
                            //     auto total_elapsed =
                            //         std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();
                            //     if (total_elapsed >= 100) {  // 如果等待时间超过1秒,等待其他请求到达
                            //         break;
                            //     }
                            // }
                            // }
                            // auto end = std::chrono::steady_clock::now();
                            // auto total_elapsed = std::chrono::duration_cast<std::chrono::seconds>(end - start).count();
                            // DLOG(INFO) << "seq匹配成功，成功跳出while循环，总共等待了 " << total_elapsed << " 秒"
                            //           << "当前seq为" << static_cast<int>(row->seq) << "，请求的seq为" << seq;
                            // }

                    // 加一个变量证明远端线程到了
                    
                    if (checkConflictForS(row)) {
                        // 能进到这里说明是有本地RX/X。

                        // 这种情况是目前有X锁，等待释放
                        NVMDB::RowId logicalRowID = msg.msg.TRS.LRowID;
                        DCHECK(logicalRowID != INVALID_ROWID);
                        Agent::agentLockRow=entry->lockRow->agentLockRow;
                        // 处理本地情况
                        if (!table->getAgent()->releaseExclusiveLock(row)) {
                            //处理过程中收到了放弃锁的通知
                            response.type = MESSAGE_TYPE::TRRC;
                            response.msg.TRRC.confirmed = 0;
                            //向请求者发送他当前的序列号
                            response.msg.TRRC.seq = seq;
                            table->finishGiveUp(rowID);
                            table->delFlags(ReqInfo(nodeID, LRowID));
                            table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                            // 放Extent锁
                            table->releaseExtentIDLockS(table->whichExtent(rowID));
                            DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的X" << std::endl;
                            break;
                        }
                        row->lockItems.reset(node->getNodeID()); // 本节点的重置
                    }

                    // 能进到这里说明没有X锁可能有其他节点的RX锁
                    // 如果有还未释放的S锁，依次向它们发起释放请求
                    Message msg;
                    msg.type = MESSAGE_TYPE::TIR;
                    msg.msg.TIR.LRowID = LRowID; //无效请求应该是master这里的PRowID
                    msg.msg.TIR.PRowID = PRowID == INVALID_ROWID ? LRowID : PRowID;
                    msg.msg.TIR.tableID = table->getTableID();

                    //记录一下已经发送了TIR请求的数量
                    int remainedSOwner = 0;
                    bool waitingForSOwner = true;
                    std::vector<MailToken> mailboxToken;
                    DLOG(INFO) << "准备无效所有S锁\n";
                    for (int i = 0; i < MAX_NODES; ++i) {
                        if (row->lockItems.test(i)) {
                            // 检查状态，对于已经发送解锁请求的不能重复发送
                            //如果是自己持有S锁，不经过远程通信
                            if (i == node->getNodeID()) {
                                //本地的S锁成功放掉
                                //Logger::instance().log("本地释放S锁 RowID:",LRowID," table:",table->getTableID(),"--handleMTRX--");
                                if (table->getAgent()->handleTIR(LRowID, PRowID)) {
                                    row->lockItems.reset(i);
                                    row->isX = false;
                                    //Logger::instance().log("本地释放S锁成功 RowID:",LRowID," table:",table->getTableID(),"--handleMTRX--");
                                    DLOG(INFO) << "本地的S锁已释放\n";
                                } else {
                                    // 本地S锁放锁失败，即等待期间收到了放弃申请X锁的通知，不再向后面的SOwner发起请求

                                    // 向已经发送了TIR请求的节点发送“撤回”消息TGN
                                    msg.type = MESSAGE_TYPE::TGN;
                                    msg.msg.TGN.nodeID = -1;
                                    msg.msg.TGN.LRowID = LRowID;
                                    msg.msg.TGN.PRowID = PRowID == INVALID_ROWID ? LRowID : PRowID;
                                    msg.msg.TGN.tableID = table->getTableID();
                                    for (int j = 0; j < MAX_NODES; ++j) {
                                        if(row->locksWaitForRelease.test(j))
                                            node->sendMessage(j, msg);
                                    }
                                    waitingForSOwner = false;
                                    break;
                                }
                            } else {
                                // 可能存在相同的节点
                                // DCHECK(i != nodeID);
                                if(i == nodeID){
                                    // 申请节点存在RX/S不处理，直接转换就行
                                    row->lockItems.reset(i);
                                    if(row->isX){ // 远端RX锁
                                        table->deleteRowIDXFromExtentItem(row->rowID);
                                        table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                                        row->isX = false;
                                    }
                                }else{
                                    MailToken token = node->sendMessage(i, msg);
                                    mailboxToken.emplace_back(token);
                                    // 更改锁表中的状态
                                    row->lockItems.reset(i);
                                    row->locksWaitForRelease.set(i);
                                    ++remainedSOwner;
                                }
                            }
                        }
                    }
                    // 所有请求解锁消息已发送，等待回复
                    DLOG(INFO) << "所有无效请求已发送，等待回复\n";
                    int waitTime = 0;
                    while (remainedSOwner > 0) {
                        auto token = mailboxToken.begin();
                        while (!node->receieveMessage(*token,WAIT_TIME_MS, &msg)) {
                            //waitingForSOwner为true表示还在等待所有SOwner的回复，为false表示我已决定放弃锁，
                            //不需要再等待所有人回复，也就不再需要计时，直接继续等待，和一直阻塞等待消息一样
                            if (!waitingForSOwner) continue;
                            //如果在等待期间收到了放弃申请X锁的通知，就不再等待了
                            if (BaseThread::flags->stopWaitForLock) {
                                //申请者放弃了申请锁，告知放弃无效请求
                                //这个告知相当于“撤回”无效请求，但能否撤回成功要看对方的TIR处理过程
                                msg.type = MESSAGE_TYPE::TGN;
                                msg.msg.TGN.nodeID = -1;
                                msg.msg.TGN.LRowID = LRowID;
                                msg.msg.TGN.PRowID = PRowID == INVALID_ROWID ? LRowID : PRowID;
                                msg.msg.TGN.tableID = table->getTableID();

                                // 此时锁表中的持有者应该都被发送了无效请求
                                DCHECK(row->lockItems.count() == 0);
                                for (int i = 0; i < MAX_NODES; ++i) {
                                    if(row->locksWaitForRelease.test(i))
                                    // node->getNodeQueue(it->nodeID)->enqueue(msg);
                                    node->sendMessage(i, msg);
                                }
                                waitingForSOwner = false;
                            }
                        }
                        if (msg.type == MESSAGE_TYPE::TIRA) {
                            // 节点确定了释放锁
                            row->locksWaitForRelease.reset(msg.msg.TIRA.nodeID);
                            if(row->isX){ // 远端RX锁
                                table->deleteRowIDXFromExtentItem(row->rowID);
                                table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                                row->isX = false;
                            }
                            --remainedSOwner;
                            mailboxToken.erase(token);
                        } else {
                            //对方拒绝释放锁，但这个拒绝是我自己要求的，可以看作是对我放弃告知的回复
                            DCHECK(msg.type == MESSAGE_TYPE::TIRR);
                            auto ret = row->locksWaitForRelease.test(msg.msg.TIRR.nodeID);
                            DCHECK(ret);
                            row->locksWaitForRelease.reset(msg.msg.TIRR.nodeID);
                            row->lockItems.set(msg.msg.TIRR.nodeID);
                            --remainedSOwner;
                            mailboxToken.erase(token);
                        }
                    }
                    if (checkConflictForX(row)) {
                        // 如果曾经有节点拒绝了释放锁(即申请者主动放弃了申请锁)
                        // 向请求者回复
                        response.type = MESSAGE_TYPE::TRRC;
                        response.msg.TRRC.confirmed = 0;

                        //向请求者发送他当前的序列号
                        response.msg.TRRC.seq = seq;
                        DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的X" << std::endl;
                        table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                        table->finishGiveUp(rowID);
                        table->delFlags(ReqInfo(nodeID, LRowID));
                    } else {
                        response.type = MESSAGE_TYPE::TRRC;
                        response.msg.TRRC.confirmed = 1;


                        char *buffer = reinterpret_cast<char*>(response.msg.TRRC.data);
                        uint64_t bufferSize = response.msg.TRRC.dataSize = table->getNVMTupleLen();
                        // DCHECK(CSN > NVMDB::INVALID_CSN);
                        bool valid = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getTupleByRowId(rowID, false, false, buffer, bufferSize, CSN);
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        if(!valid){
                            // 申请失败找不到可用的数据，请回滚操作
                            response.msg.TRRC.confirmed = 0;
                            int ret = memset_s(buffer, bufferSize, 0, bufferSize);
                            DCHECK(ret == EOK);
                            //向请求者发送他当前的序列号
                            response.msg.TRRC.seq = seq;
                            table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                            DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的X" << std::endl;
                        }else{
                                // responseQue->enqueue(response);
                                // table->deleteTmpPhy2LogicalRowID(rowID);
                                if(table->checkTmpMasterMap(LRowID) == -1){
                                    // 自己是该条数据的Home且没有迁移过
                                    // bool isHome = node->extentWhichNode(table->getTableID(), table->whichExtent(LRowID)) == node->getNodeID();
                                    // if(isHome && !NVMDB::NodeStateManager::getInstance().getHasCrashed()){
                                    //     table->registerTmpMasterMap(LRowID, newRowID);
                                    // }
                                    table->registerTmpMasterMap(LRowID, newRowID); // 
                                //     DCHECK(node->extentWhichNode(table->getTableID(), table->whichExtent(newRowID
                                //    )) == node->getNodeID());
                                    if(node->extentWhichNode(table->getTableID(), table->whichExtent(LRowID)) != node->getNodeID() && 
                                        node->extentWhichNode(table->getTableID(), table->whichExtent(newRowID)) != node->getNodeID()){
                                        DCHECK(false);
                                    }
                                }
                                else{
                                    if (node->extentWhichNode(table->getTableID(), table->whichExtent(LRowID)) == node->getNodeID()) {
                                        // 自己原本就是Home
                                        table->registerTmpMasterMap(LRowID, newRowID);
                                        
                                        if(node->extentWhichNode(table->getTableID(), table->whichExtent(LRowID)) != node->getNodeID() && 
                                            node->extentWhichNode(table->getTableID(), table->whichExtent(newRowID)) != node->getNodeID()){
                                            DCHECK(false);
                                        }
                                    } else {
                                        table->deleteTmpMasterMap(LRowID);
                                    }
                                }

                                // 这里数据迁移走，锁表失效将本地的entry中的数据初始化为空状态
                                entry->Init(nullptr);
                                auto agentLock = (LockInfo*)entry->lockRow->agentLockRow;
                                agentLock->data = nullptr;
                                agentLock->dataSize = 0;
                                //如果曾经收到过
                                // if(BaseThread::flags->stopWaitForLock) node->finishGiveUp(rowID);
                                // 删除RowID对应的ReqInfo数据项
                                // TODO：实际上这个数据结构在本节点申请到X锁后就没用了，放到这里删除是因为后面不会再有请求了，可以减少处理请求线程的处理逻辑
                                table->delReqInfo(rowID); // 现在直接删除有问题
                                //table->decreaseReqInfoCount(rowID, NodeStat::X_LOCK);
                                // table->getLockTable()->removeRow(rowID, std::move(rowLock));
                                row->valid = false;
                                row->lockItems.reset();
                                row->seq = 0;
                                // 将PhyRowID释放以供下次使用
                                table->freePhyRowID(rowID);
                                //作用域结束自动放锁
                            }
                    }
                    
                    // 无论有没有加上锁，都放掉Extent锁
                    table->releaseExtentIDLockS(table->whichExtent(rowID));
                    //entry->setFreeFlag(true);
                    entry->TryLock();
                    entry->decreaseReference();
                    entry->Unlock();
                } else {
                    // 当前节点是Home且不是Master
                    //  向请求者回复
                    response.type = MESSAGE_TYPE::TRRP;
                    response.msg.TRRP.PhyRowID = PRowID;
                    response.msg.TRRP.seq = seq;
                    // 补充临时映射表中作为Home非Master
                    // 补充NVM映射表项
                    // 迁出映射表
                    DCHECK(false);
                    table->registerTmpMasterMap(LRowID, newRowID);
                    DLOG(INFO) << "Line " << __LINE__ << "TRX处理中，回复TRRP消息，PRowID" << PRowID << ", 消息内seq为: " << seq;
                    // responseQue->enqueue(response);
                }
                break;
            }
            case MESSAGE_TYPE::TRRX:{
                // 先找到对应的表
                auto table = node->getTable(msg.msg.TRRX.request.tableID);
                DLOG(INFO) << "节点" << node->getNodeID() << "收到了来自节点" << msg.msg.TRRX.request.nodeID << "对" << msg.msg.TRRX.request.LRowID << "的RX请求" << std::endl;
                //记录一下请求时物理rowID
                NVMDB::RowId rowID = msg.msg.TRRX.request.PRowID != INVALID_ROWID ? msg.msg.TRRX.request.PRowID : msg.msg.TRRX.request.LRowID; 
                NodeID nodeID = msg.msg.TRRX.request.nodeID;
                int seq;
                int preRXseq;
                NVMDB::RowId PRowID;
                NVMDB::RowId LRowID = msg.msg.TRRX.request.LRowID;
                uint64_t CSN = msg.msg.TRRX.request.CSN;
                //NVMDB::RowId newRowID = msg.msg.TRRX.request.newRowID;
                bool isMaster = (msg.msg.TRRX.request.seq != -1);
                // home 处理
                if (msg.msg.TRRX.request.seq == -1) 
                {
                    NVMDB::PRowIdAndVersion result;
                    // 物理rowID从映射表中获取由于seq 为-1 这里是LrowID （不修改映射表）
                    PRowID = table->getMap()->nvm_findIDForS(rowID, result);
                    // 表示没有发生迁出所以即是home也是master
                    isMaster |= (PRowID == INVALID_ROWID);
                    isMaster |= (node->extentWhichNode(table->getTableID(), table->whichExtent(PRowID)) == node->getNodeID());
                    // 申请序号。LrowID 只加不重置 RX
                    auto ret = table->optim_getSeqAndUpdatePreRX(rowID, seq, preRXseq, result);
                    DCHECK(ret);
                    DLOG(INFO) << "TRRX.request消息中: seq: " << msg.msg.TRRX.request.seq << " 本节点为home,optim_getAndResetSeq将seq重设为: " << seq;
                } else{
                    // 已经获得了ProwID本节点为Master角色
                    PRowID = msg.msg.TRRX.request.PRowID;
                    seq = msg.msg.TRRX.request.seq;
                    DLOG(INFO) << "TRRX.request消息中: seq: " << msg.msg.TRRX.request.seq << "本节点不是home，而是Master";
                }
                // Master 处理
                if (isMaster) {
                    // 本节点是Master

                    // PS:seq不为-1表示是向非Home发的，那么一定是Master（用ensure判断），而如果seq为-1则代表是向Home发的，此时PRowID也为-1代表没有迁移，Home即是Master

                    // 如果Home和Master是同一个节点，请求者在向Home请求时，消息中的seq会置为-1
                    // 如果消息中的seq是-1，那么本节点既是Home也是Master，用上面获取到的seq，
                    // 如果消息中seq不是-1，那代表这个值是从Home那儿拿来的，用这个值
                    table->setFlags(ReqInfo(nodeID, LRowID), BaseThread::flags);
                RESTART_RX:

                    BaseThread::flags->seq = seq;
                    // 先加Extent锁
                    bool isEvicted;
                    if (!table->tryExtentIDLockS(table->whichExtent(rowID), isEvicted)) {
                        // Extent上锁失败，遇到了迁移或落盘，需要等待Extent锁释放
                        if (isEvicted) {
                            //如果是因为落盘导致的加锁失败，可以在本节点重试
                            std::this_thread::yield();
                            goto RESTART_RX;
                        } else {
                            // 由于迁移导致的加锁失败，迁移后Master可能会变动，需要告知请求者
                            response.type = MESSAGE_TYPE::TRRF;
                            response.msg.TRRF.confirmed = 1;
                            // 向请求者告知序列号
                            response.msg.TRRF.seq = seq;
                            // 将请求打回，删掉对应的flags
                            table->delFlags(ReqInfo(nodeID, LRowID));
                            break;
                        }
                    }

                    // 确定本节点是Master后，注册到正在等待加锁的计数器中
                    table->setReqInfo(NodeStat::S_LOCK, rowID, -1);
                    //DLOG(INFO) << " 本节点为master,setReqInfo将seq设置为" << seq;
                    // 获取到entry
                    auto entry = table->getNVMTable()->m_rowIdMap->GetEntry(msg.msg.TRRX.request.LRowID, true, PRowID);
                    DCHECK(entry != nullptr);
                    auto row = entry->lockRow;
                    LightLock rowLock(row->mtx, false);
                    int ret = tryLockRow(row, &rowLock);
                    if (ret == -1) {
                        //收到了放弃锁的申请
                        // 向请求者回复
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRC.confirmed = 0;
                        response.msg.TRRM.PhyRowID = rowID;
                        response.msg.TRRC.seq = seq;

                        table->delFlags(ReqInfo(nodeID, LRowID));
                        DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的RX" << std::endl;
                        table->finishGiveUp(rowID);
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        //放Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        break;
                    }
                    if (ret == -2) {
                        //本节点负责去请求X锁的线程放弃了申请锁并告知了本线程，本线程要告知请求者（后置节点）变更请求对象（Home或Master）
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.seq = BaseThread::flags->seq;
                        response.msg.TRRM.confirmed = 1;

                        //无论seq是否有效一律赋值，交给请求者去判断
                        response.msg.TRRM.PhyRowID = BaseThread::flags->previousPhyRowID;
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        //放Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        
                        DLOG(INFO) << "回复了TRRM消息，其中seq为" << response.msg.TRRM.seq;
                        break;
                    }
                    if (ret == -3) {
                        //拒绝请求者的TGN
                        response.type = MESSAGE_TYPE::TRRM;
                        response.msg.TRRM.confirmed = 0;
                        response.msg.TRRM.PhyRowID = rowID;
                        response.msg.TRRM.seq = seq;
                        //这里是拒绝了放弃请求，处理线程结束，请求消失
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        // 放掉Extent锁
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                        DLOG(INFO) << "回复了TRRM消息，其中seq为" << response.msg.TRRM.seq;
                        break;
                    }

                    // 有序排队保证前置的S执行完成，S即便回滚也将重试
                    auto start = std::chrono::steady_clock::now();
                    auto last_log_time = start;
                    int wait_count = 0;
                    while(row->seq != seq){
                        rowLock.unlock();
                        for(int i=0;i<50;++i) _mm_pause();
                        rowLock.lock();
                        wait_count++;
                        if (wait_count % 100 == 0) {  // 每等待10000次检查一次时间
                            auto now = std::chrono::steady_clock::now();
                            auto total_elapsed =
                                std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();
                            if (total_elapsed >= 10) {  // 如果等待时间超过1秒,等待其他请求到达
                                row->seq = seq;
                                break;
                            }
                        }
                    }
                    ++row->seq;
                    row->preRXseq = seq;

                    if (checkConflictForS(row)) {
                        // 能进到这里说明是Master持有X锁,或者RX/或者其他节点存在RX

                        // 等待释放
                        NVMDB::RowId logicalRowID = msg.msg.TRRX.request.LRowID;
                        DCHECK(logicalRowID != INVALID_ROWID);
                        //Agent::agentLockRow = (LockInfo*)entry->agentLockRow;
                        Agent::agentLockRow=entry->lockRow->agentLockRow;
                        // 等待Master节点本地线程使用完释放Node_RX
                        if (!table->getAgent()->releaseExclusiveLock(row)) {
                            //处理过程中收到了放弃锁的通知
                            // 交给请求者从新走home申请流程
                            response.type = MESSAGE_TYPE::TRRC;
                            response.msg.TRRC.confirmed = 0;
                            table->finishGiveUp(rowID);
                            table->delFlags(ReqInfo(nodeID, LRowID));
                            table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                            // 放Extent锁
                            table->releaseExtentIDLockS(table->whichExtent(rowID));
                            DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的RX" << std::endl;
                            break;
                        }
                        row->lockItems.reset(node->getNodeID()); // 本节点的重置
                    }

                    if(checkConflictForX(row)){
                        // 能进到这里说明有S锁/远端的RX
                        // 如果上面的if执行了，那这里不可能有S锁

                        // 如果有还未释放的S锁，依次向它们发起释放请求
                        Message msg;
                        msg.type = MESSAGE_TYPE::TIR;
                        msg.msg.TIR.LRowID = LRowID; //无效请求应该是master这里的PRowID
                        msg.msg.TIR.PRowID = PRowID == INVALID_ROWID ? LRowID : PRowID;
                        msg.msg.TIR.tableID = table->getTableID();

                        // 记录一下已经发送了TIR请求的数量
                        int remainedSOwner = 0;
                        bool waitingForSOwner = true;
                        std::vector<MailToken> mailboxToken;
                        DLOG(INFO) << "准备无效所有S锁\n";
                        for (int i = 0; i < MAX_NODES; ++i) {
                            if (row->lockItems.test(i)) {
                                //如果是自己持有S锁，不经过远程通信
                                if (i == node->getNodeID()) {
                                    //本地的S锁成功放掉
                                    //Logger::instance().log("本地释放S锁 RowID:",LRowID," table:",table->getTableID(),"--handleMTRRX--");
                                    if (table->getAgent()->handleTIR(LRowID, PRowID)) {
                                        row->lockItems.reset(i);
                                        row->isX = false;
                                        //Logger::instance().log("本地释放S锁成功 RowID:",LRowID," table:",table->getTableID(),"--handleMTRRX--");
                                        DLOG(INFO) << "本地的S锁已释放\n";
                                    } else {
                                        //本地S锁放锁失败，即等待期间收到了放弃申请X锁的通知，不再向后面的SOwner发起请求
                                        //向已经发送了TIR请求的节点发送“撤回”消息TGN
                                        msg.type = MESSAGE_TYPE::TGN;
                                        msg.msg.TGN.nodeID = -1;
                                        msg.msg.TGN.LRowID = LRowID;
                                        msg.msg.TGN.PRowID = PRowID == INVALID_ROWID ? LRowID : PRowID;
                                        msg.msg.TGN.tableID = table->getTableID();
                                        for (int j = 0; j < MAX_NODES; ++j) {
                                            if(row->locksWaitForRelease.test(j))
                                                node->sendMessage(j, msg);
                                        }
                                        waitingForSOwner = false;
                                        break;
                                    }
                                } else {
                                    // 可能存在相同的节点
                                    // DCHECK(i != nodeID);
                                    if(i == nodeID){
                                        // S不处理，直接转换就行
                                        row->lockItems.reset(i);
                                        DCHECK(!row->isX);
                                        // if(row->isX){ // 远端RX锁
                                        //     table->deleteRowIDXFromExtentItem(row->rowID);
                                        //     table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                                        //     row->isX = false;
                                        // }
                                    }else{
                                        MailToken token = node->sendMessage(i, msg);
                                        mailboxToken.emplace_back(token);
                                        // 更改锁表中的状态
                                        row->lockItems.reset(i);
                                        row->locksWaitForRelease.set(i);
                                        ++remainedSOwner;
                                    }
                                }
                            }
                        }
                        // 所有请求解锁消息已发送，等待回复
                        DLOG(INFO) << "所有无效请求已发送，等待回复\n";
                        int waitTime = 0;
                        while (remainedSOwner > 0) {
                            auto token = mailboxToken.begin();
                            while (!node->receieveMessage(*token,WAIT_TIME_MS, &msg)) {
                                //waitingForSOwner为true表示还在等待所有SOwner的回复，为false表示我已决定放弃锁，
                                //不需要再等待所有人回复，也就不再需要计时，直接继续等待，和一直阻塞等待消息一样
                                if (!waitingForSOwner) continue;
                                //如果在等待期间收到了放弃申请X锁的通知，就不再等待了
                                if (BaseThread::flags->stopWaitForLock) {
                                    //申请者放弃了申请锁，告知放弃无效请求
                                    //这个告知相当于“撤回”无效请求，但能否撤回成功要看对方的TIR处理过程
                                    msg.type = MESSAGE_TYPE::TGN;
                                    msg.msg.TGN.nodeID = -1;
                                    msg.msg.TGN.LRowID = LRowID;
                                    msg.msg.TGN.PRowID = PRowID == INVALID_ROWID ? LRowID : PRowID;
                                    msg.msg.TGN.tableID = table->getTableID();

                                    // 此时锁表中的持有者应该都被发送了无效请求
                                    DCHECK(row->lockItems.count() == 0);
                                    for (int i = 0; i < MAX_NODES; ++i) {
                                        if(row->locksWaitForRelease.test(i))
                                        node->sendMessage(i, msg);
                                    }
                                    waitingForSOwner = false;
                                }
                            }
                            if (msg.type == MESSAGE_TYPE::TIRA) {
                                // 节点确定了释放锁
                                row->locksWaitForRelease.reset(msg.msg.TIRA.nodeID);
                                --remainedSOwner;
                                if(row->isX){ // 远端RX锁
                                    table->deleteRowIDXFromExtentItem(row->rowID);
                                    table->releaseExtentIDLockS(table->whichExtent(row->rowID));
                                    row->isX = false;
                                }
                                mailboxToken.erase(token);
                            } else {
                                //对方拒绝释放锁，但这个拒绝是我自己要求的，可以看作是对我放弃告知的回复
                                DCHECK(msg.type == MESSAGE_TYPE::TIRR);
                                //将锁表改回去
                                auto ret = row->locksWaitForRelease.test(msg.msg.TIRR.nodeID);
                                DCHECK(ret);
                                row->locksWaitForRelease.reset(msg.msg.TIRR.nodeID);
                                row->lockItems.set(msg.msg.TIRR.nodeID);
                                --remainedSOwner;
                                mailboxToken.erase(token);
                            }
                        }
                    }
                    
                    if (checkConflictForX(row)) {
                        // 如果曾经有节点拒绝了释放锁(即申请者主动放弃了申请锁)
                        // 向请求者回复，从新做锁的申请交给事务回滚
                        response.type = MESSAGE_TYPE::TRRC;
                        response.msg.TRRC.confirmed = 0;
                        memset_s(response.msg.TRRC.data,table->getNVMTupleLen() , 0, table->getNVMTupleLen());
                        DLOG(INFO) << nodeID << "放弃了申请" << rowID << "的RX" << std::endl;
                        table->decreaseReqInfoCount(rowID, NodeStat::S_LOCK);
                        table->finishGiveUp(rowID);
                        table->delFlags(ReqInfo(nodeID, LRowID));
                        table->releaseExtentIDLockS(table->whichExtent(rowID));
                    } else {
                        // 所有S均已释放，可以授予RX锁
                        // 向请求者回复
                        DCHECK(row->valid == true);

                        // 修改锁表元数据 远端申请完成锁后并不保留锁
                        row->lockItems.set(nodeID);
                        row->rowID = rowID;
                        // 本地X锁也释放// 但又新的RX锁 (本届点作为Master，记录远端RX的锁消息)
                        table->registierRowIDXToExtentItem(row->rowID, row);
                        // 不再记录ES加锁时不释放
                        row->isX = true;
                        // 将数据刷回到本地NVM地址中
                        // char *data = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(rowID, true);
                        // int dataSize = msg.msg.TRRX.dataSize;
                        // DCHECK(dataSize == table->getNVMTupleLen());
                        // DCHECK(data);
                        // memcpy_s(data, table->getNVMTupleLen(), msg.msg.TRRX.data, dataSize);

                        // // 填充响应消息告知请求者完成
                        // response.type = MESSAGE_TYPE::TRRC;
                        // response.msg.TRRC.confirmed = 1;
                        // response.msg.TRRC.dataSize = table->getNVMTupleLen();
                        // memset_s(response.msg.TRRC.data, dataSize, 0, dataSize);

                        // 向请求者回复
                        response.type = MESSAGE_TYPE::TRRC;
                        response.msg.TRRC.confirmed = 1;
                        response.msg.TRRC.MasterNodeID = node->getNodeID();
                        // memcpy(response.msg.TRRC.data, row->data.get(), row->dataSize);
                        // response.msg.TRRC.dataSize = row->dataSize;
                        // char *data=table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(rowID, false);

                        // DCHECK(data);
                        //  这里逻辑修改了一下，读情况下data可能是空指针，如果是空指针就返回一块全置为0的内存地址表示这块区域没用过，这里应该可以优化
                        // if(data)
                        //     memcpy(response.msg.TRRC.data, data, table->getNVMTupleLen());
                        // else 
                        //     memset_s(response.msg.TRRC.data, table->getNVMTupleLen(), 0, table->getNVMTupleLen());

                        // memcpy(response.msg.TRRC.data, data, table->getNVMTupleLen());
                        // response.msg.TRRC.dataSize = table->getNVMTupleLen();
                        char *buffer = reinterpret_cast<char*>(response.msg.TRRC.data);
                        uint64_t bufferSize = response.msg.TRRC.dataSize = table->getNVMTupleLen();
                        // uint64_t CSN = msg.msg.TRS.CSN;
                        // DCHECK(CSN > NVMDB::INVALID_CSN);
                        bool vilid = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getTupleByRowId(rowID, false, false, buffer, bufferSize, CSN);
                        if(!vilid){
                            // 申请失败找不到可用的数据，请回滚操作
                            response.msg.TRRC.confirmed = 0;
                            int ret = memset_s(buffer, bufferSize, 0, bufferSize);
                            DCHECK(ret == EOK);
                        }
                        // 删除临时的Flags
                        table->delFlags(ReqInfo(nodeID, LRowID));
                    }
                    
                    // 加上RX锁后，无需释放因为远端还持有修改权
                    // table->releaseExtentIDLockS(table->whichExtent(rowID));
                    entry->TryLock();
                    entry->decreaseReference();
                    entry->Unlock();
                } else {
                    // 当前节点是Home且不是Master
                    //  向请求者回复
                    response.type = MESSAGE_TYPE::TRRP;
                    response.msg.TRRP.PhyRowID = PRowID;
                    response.msg.TRRP.seq = seq;
                    DLOG(INFO) << "Line " << __LINE__ << "TRRX.request处理中，回复TRRP消息，PRowID" << PRowID << ", 消息内seq为: " << seq;
                    // responseQue->enqueue(response);
                }
                break;
            }
            case MESSAGE_TYPE::TIR: {
                // 处理无效请求，作为Owner（S/RX）
                NVMDB::RowId rowID = msg.msg.TIR.LRowID;
                // 先找到对应的表
                auto table = node->getTable(msg.msg.TIR.tableID);
                DLOG(INFO) << "节点" << node->getNodeID() << "接收到对RowID " << rowID << " 的TIR请求" << std::endl;

                table->setFlags(ReqInfo(node->getNodeID(), rowID), BaseThread::flags);

                auto ret = table->checkTmpMasterMap(rowID);

                // 这里加上LowRow锁
                // auto entry = table->getNVMTable()->m_rowIdMap->GetEntry(msg.msg.TRS.LRowID, true);
                // DCHECK(entry != nullptr);
                // auto row = entry->lockRow;
                // LightLock rowLock(row->mtx, false);
                // int res = tryLockRow(row, &rowLock);
                // if (res < 0) {
                //     // TIR消息处理超时，Master告知无需释放
                //     response.type = MESSAGE_TYPE::TIRR;
                //     response.msg.TIRR.nodeID = node->getNodeID();
                //     response.msg.TIRR.confirmed = false;
                //     table->delFlags(ReqInfo(node->getNodeID(), rowID));
                //     DLOG(INFO) << "RowID " << rowID << "的无效请求失败" << std::endl;
                //     break;
                // }
                // 这里加锁成功
                
                // 直接传入LRowID
                //Logger::instance().log("本地释放S锁 RowID:",rowID," table:",table->getTableID(),"--handleMTTR--");
                if (table->getAgent()->handleTIR(rowID, ret)) {
                    //Logger::instance().log("本地释放S锁成功 RowID:",rowID," table:",table->getTableID(),"--handleMTTR--");
                    response.type = MESSAGE_TYPE::TIRA;
                    // response.msg.TIRA.rowID = rowID; 这个值实际上无用
                    response.msg.TIRA.nodeID = node->getNodeID();
                    response.msg.TIRA.confirmed = true;
                    table->delFlags(ReqInfo(node->getNodeID(), rowID));
                    DLOG(INFO) << "RowID " << rowID << "的无效请求成功" << std::endl;
                } else {
                    response.type = MESSAGE_TYPE::TIRR;
                    response.msg.TIRR.nodeID = node->getNodeID();
                    response.msg.TIRR.confirmed = false;
                    table->delFlags(ReqInfo(node->getNodeID(), rowID));
                    DLOG(INFO) << "RowID " << rowID << "的无效请求失败" << std::endl;
                }
                break;
            }
            case MESSAGE_TYPE::TGN: {
                //TODO:现在假定TGN到来的时候对应的请求一定已经开始处理了，即存在了对应的flags
                auto table = node->getTable(msg.msg.TGN.tableID);
                DLOG(INFO) << "节点" << node->getNodeID() << "接收到RowID " << msg.msg.TGN.LRowID << " 的TGN" << std::endl;
                NodeID nodeID = msg.msg.TGN.nodeID == -1 ? node->getNodeID() : msg.msg.TGN.nodeID;
                // 现在所有请求都是用LRowID注册flags
                auto flag = table->getFlags(ReqInfo(nodeID, msg.msg.TGN.LRowID));
                if (flag) {
                    if (msg.msg.TGN.nodeID == -1) {
                        //发过来的nodeID是-1代表这是对TIR请求的撤回，不存在本节点会放弃的情况，所以无需调用tryToGiveUp
                        flag->stopWaitForLock = true;
                    } else if (table->tryToGiveUp(msg.msg.TGN.PRowID)) {
                        DLOG(INFO) << "节点" << node->getNodeID() << "为节点" << nodeID << "对RowID" << msg.msg.TGN.LRowID << "的请求设置了TGN标志位" << std::endl;
                        flag->stopWaitForLock = true;
                    } else {
                        //进这里说明本节点正在放弃锁，拒绝掉后面节点的放弃请求
                        flag->rejectTGN = true;
                    }
                }
                //尝试增加一个通用完成响应 看是否对发送方确定完成状态有帮助
                response.msg.CFR.confirmed = 1;
                response.type = MESSAGE_TYPE::CFR;
                break;
            }
            case MESSAGE_TYPE::TMR: {
                auto table = node->getTable(msg.msg.TMR.tableID);
                // 更改映射表为前一节点，并发送消息
                // ThreadSafeQueue<Message> *responseQue = static_cast<ThreadSafeQueue<Message> *>(msg.msg.TMR.incoming);
                // std::unique_ptr<std::unique_lock<std::mutex> > lock;
                NVMDB::PRowIdAndVersion result;
                auto ret = table->getMap()->nvm_rollbackPhyRowID(msg.msg.TMR.rowID, msg.msg.TMR.localPhyRowID,
                                                                 msg.msg.TMR.previousPhyRowID,
                                                                 result);
                response.type = MESSAGE_TYPE::TMRR;
                int seq = msg.msg.TMR.seq;
                int preRXseq = msg.msg.TMR.preRXSeq;
                if (ret == 1) {
                    // node->getAndSetSeq(msg.msg.TMR.rowID, seq, std::move(lock));
                    // DCHECK(table->optim_getAndSetSeq(msg.msg.TMR.rowID, seq, result));
                    auto ret = table->optim_getAndSetSeq(msg.msg.TMR.rowID, seq, preRXseq, result);
                    DCHECK(ret);
                    response.msg.TMRR.finalSeq = seq - 1;
                } else {
                    response.msg.TMRR.finalSeq = -2;
                }
                break;
            }
            case MESSAGE_TYPE::TDR: {
                // TODO：应该确认请求者是否拥有锁，但是会和当前流程发生死锁
                auto rowID = msg.msg.TDR.PRowID; // 物理地址
                NVMDB::TableId tableID = msg.msg.TDR.tableID;
                auto nodeID = msg.msg.TDR.nodeID;
                auto table = node->getTable(tableID);

                // 向请求者回复
                response.type = MESSAGE_TYPE::TDRR;
                char *data = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(rowID, false);
                if (data)
                    memcpy(response.msg.TDRR.data, data, table->getNVMTupleLen());
                else
                    memset_s(response.msg.TDRR.data, table->getNVMTupleLen(), 0, table->getNVMTupleLen());
                break;
            }
            case MESSAGE_TYPE::TDF: {
                auto rowID = msg.msg.TDF.request.PRowID;
                NVMDB::TableId tableID = msg.msg.TDF.request.tableID;
                auto nodeID = msg.msg.TDF.request.nodeID;
                auto table = node->getTable(tableID);
                auto nvmaddr = table->getNVMTable()->m_rowIdMap->GetRowIdMgr()->getNVMTupleByRowId(rowID, false);
                if(nvmaddr){
                    // 全量更新 error
                    response.msg.TDFR.confirmed = memcpy_s(nvmaddr,table->getNVMTupleLen(), msg.msg.TDF.data, msg.msg.TDF.dataSize);
                }else{
                    response.msg.TDFR.confirmed = -1;
                }
                // 向请求者回复
                response.type = MESSAGE_TYPE::TDFR;
                break;
            }
            case MESSAGE_TYPE::TLI: {
                auto table = node->getTable(msg.msg.TLI.tableID);
                if (!table) {
                    response.type = MESSAGE_TYPE::TLIR;
                    response.msg.TLIR.tableID = msg.msg.TLI.tableID;
                    response.msg.TLIR.nodeID = node->getNodeID();
                    response.msg.TLIR.lockItemCount = 0;
                    break;
                }

                // 使用新的方法获取锁信息
                 auto lockInfo = table->getNVMTable()->m_rowIdMap->getSLockInfo();

                response.type = MESSAGE_TYPE::TLIR;
                response.msg.TLIR.tableID = msg.msg.TLI.tableID;
                response.msg.TLIR.nodeID = node->getNodeID();
                response.msg.TLIR.lockItemCount = 0;

                for (const auto &item : lockInfo) {
                    if (response.msg.TLIR.lockItemCount >= MAX_LOCK_ITEMS) {
                        DLOG(WARNING) << "节点" << node->getNodeID() << "的锁表信息响应达到最大数量限制("
                                      << MAX_LOCK_ITEMS << ")";
                        break;
                    }

                    if (!item.isX && item.masterNodeID == msg.msg.TLI.nodeID) {
                        auto &respItem = response.msg.TLIR.items[response.msg.TLIR.lockItemCount];
                        respItem.rowID = item.rowID;
                        respItem.isX = true;  // Master持有X锁
                        respItem.lockItems = 0 | (1 << node->getNodeID());
                        response.msg.TLIR.lockItemCount++;
                    }
                }

                DLOG(INFO) << "节点" << node->getNodeID() << "响应了来自节点" << msg.msg.TLI.nodeID
                           << "的锁表信息请求，共" << response.msg.TLIR.lockItemCount << "个锁项";
                break;
            }
            default:
                std::cout << "Unknown message type" << std::endl;
                break;
        }
        return response;
    }


    MainThread::MainThread(Node *n, std::vector<TaskUnit> &&_tasks, int _id) : BaseThread(n), tasks(_tasks), id(_id) {
    }

    void MainThread::start() {
        // std::cout << "MainStart\n";
        work_thread = std::thread(&MainThread::run, this);
    }

    void MainThread::run() {
        // std::cout << "main\n";
        auto table = node->getTable(0);
        std::stringstream ss;
        unsigned seed = std::chrono::system_clock::now().time_since_epoch().count() ^
                        static_cast<unsigned>(node->getNodeID());
        std::mt19937 gen(seed); // 以随机设备作为种子的随机数生成器
        std::uniform_int_distribution<> dis(0, MAX_DELAY_TIME_MS); // 均匀分布的整数
        std::uniform_real_distribution<double> distr(0.5, 1.5); // 定义分布范围
        int back_factor = 1; // 指数回避的系数
        std::vector<int> numbers(ROWS_PER_NODE / 2);
        std::iota(numbers.begin(), numbers.end(), 0); // 填充[min, max]区间内的整数
        if (tasks.empty()) {
            //任务队列为空，随机生成加解锁队列
            for (int i = 0; i < TASKS; ++i) {
                std::vector<int> result;
                //FIXME
                // std::sample(
                //     numbers.begin(), numbers.end(),
                //     std::back_inserter(result),
                //     ROWS_PER_TH,
                //     gen
                // );
                std::shuffle(result.begin(), result.end(), gen);
                for (int j = 0; j < ROWS_PER_TH; ++j) {
                    result[j] += j % NODES * ROWS_PER_NODE;
                }
                ss.str("");
                ss << "+++++++++++++++++++++线程" << id << "开始执行事务" << i;
                node->ThreadSafeLog(ss.str());
                int delay_ms = 0; //一旦发生回滚后等待的时间
            TRY_AGAIN:
                auto startTime = std::chrono::high_resolution_clock::now();
                for (auto j = 0; j != result.size(); ++j) {
                    //执行随机生成的任务序列
                    // std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                    if (j % 2 == 0) {
                        //偶数加X锁
                        ss.str("");
                        ss << "\t线程" << id << "请求了rowID为\t" << result[j] << "的X";
                        node->ThreadSafeLog(ss.str());
                        if (table->getAgent()->Lock(result[j], Node_X)) {
                            ss.str("");
                            ss << "\t线程" << id << "拿到了rowID为\t" << result[j] << "的X";
                            node->ThreadSafeLog(ss.str());
                        } else {
                            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::high_resolution_clock::now() - startTime);
                            // 发生死锁后的等待时间加入随机抖动
                            delay_ms = duration.count() * distr(gen);
                            back_factor *= 2;
                            ss.str("");
                            ss << "\t线程" << id << "放弃了rowID为\t" << result[j] << "的X";
                            node->ThreadSafeLog(ss.str());
                            --j;
                            ss.str("");
                            ss << "----------------线程" << id << "开始回滚事务" << i;
                            node->ThreadSafeLog(ss.str());
                            for (auto itt = j; itt >= 0; --itt) {
                                if (itt % 2 == 1) {
                                    table->getAgent()->unLock(result[itt], Node_S);
                                    ss.str("");
                                    ss << "\t线程" << id << "释放了rowID为\t" << result[itt] << "的S";
                                    node->ThreadSafeLog(ss.str());
                                } else {
                                    table->getAgent()->unLock(result[itt], Node_X);
                                    ss.str("");
                                    ss << "\t线程" << id << "释放了rowID为\t" << result[itt] << "的X";
                                    node->ThreadSafeLog(ss.str());
                                }
                            }
                            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                            goto TRY_AGAIN;
                        }
                    } else {
                        //奇数加S锁
                        ss.str("");
                        ss << "\t线程" << id << "请求了rowID为\t" << result[j] << "的S";
                        node->ThreadSafeLog(ss.str());
                        if (table->getAgent()->Lock(result[j], Node_S)) {
                            ss.str("");
                            ss << "\t线程" << id << "拿到了rowID为\t" << result[j] << "的S";
                            node->ThreadSafeLog(ss.str());
                        } else {
                            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::high_resolution_clock::now() - startTime);
                            delay_ms = duration.count() * distr(gen);
                            back_factor *= 2;
                            ss.str("");
                            ss << "\t线程" << id << "放弃了rowID为\t" << result[j] << "的S";
                            node->ThreadSafeLog(ss.str());
                            --j;
                            ss.str("");
                            ss << "----------------线程" << id << "开始回滚事务" << i;
                            node->ThreadSafeLog(ss.str());
                            for (auto itt = j; itt >= 0; --itt) {
                                if (itt % 2 == 1) {
                                    table->getAgent()->unLock(result[itt], Node_S);
                                    ss.str("");
                                    ss << "\t线程" << id << "释放了rowID为\t" << result[itt] << "的S";
                                    node->ThreadSafeLog(ss.str());
                                } else {
                                    table->getAgent()->unLock(result[itt], Node_X);
                                    ss.str("");
                                    ss << "\t线程" << id << "释放了rowID为\t" << result[itt] << "的X";
                                    node->ThreadSafeLog(ss.str());
                                }
                            }
                            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                            goto TRY_AGAIN;
                        }
                    }
                }


                //加锁全部完成，开始解锁流程
                for (int j = result.size() - 1; j >= 0; --j) {
                    // int delay_ms = dis(gen);
                    // std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
                    if (j % 2 == 0) {
                        table->getAgent()->unLock(result[j], Node_X);
                        ss.str("");
                        ss << "\t线程" << id << "释放了rowID为\t" << result[j] << "的X";
                        node->ThreadSafeLog(ss.str());
                    } else {
                        table->getAgent()->unLock(result[j], Node_S);
                        ss.str("");
                        ss << "\t线程" << id << "释放了rowID为\t" << result[j] << "的S";
                        node->ThreadSafeLog(ss.str());
                    }
                }
                ss.str("");
                ss << "================线程" << id << "完成了事务" << i;
                back_factor = 1;
                node->ThreadSafeLog(ss.str());
            }
            return;
        }
        for (auto it = tasks.begin(); it != tasks.end(); ++it) {
            std::this_thread::sleep_for(std::chrono::milliseconds(it->delay_ms));
            switch (it->task) {
                case TaskType::AC_S: {
                    ss.str("");
                    ss << "\t线程" << id << "请求了rowID为\t" << it->rowID << "的S";
                    node->ThreadSafeLog(ss.str());
                    ss.str("");
                    if (table->getAgent()->Lock(it->rowID, Node_S)) {
                        ss << "\t线程" << id << "拿到了rowID为\t" << it->rowID << "的S";
                        node->ThreadSafeLog(ss.str());
                    } else {
                        ss << "\t线程" << id << "放弃了rowID为\t" << it->rowID << "的S";
                        --it;
                        node->ThreadSafeLog(ss.str());
                        for (auto itt = it; itt >= tasks.begin(); --itt) {
                            if (itt->task == TaskType::AC_S) {
                                table->getAgent()->unLock(it->rowID, Node_S);
                                ss.str("");
                                ss << "\t线程" << id << "释放了rowID为\t" << it->rowID << "的S";
                                node->ThreadSafeLog(ss.str());
                            } else {
                                table->getAgent()->unLock(it->rowID, Node_X);
                                ss.str("");
                                ss << "\t线程" << id << "释放了rowID为\t" << it->rowID << "的X";
                                node->ThreadSafeLog(ss.str());
                            }
                        }
                        it = tasks.begin() - 1;
                    }
                    break;
                }
                case TaskType::AC_X: {
                    ss.str("");
                    ss << "\t线程" << id << "请求了rowID为\t" << it->rowID << "的X";
                    node->ThreadSafeLog(ss.str());
                    ss.str("");
                    if (table->getAgent()->Lock(it->rowID, Node_X)) {
                        ss << "\t线程" << id << "拿到了rowID为\t" << it->rowID << "的X";
                        node->ThreadSafeLog(ss.str());
                    } else {
                        ss << "\t线程" << id << "放弃了rowID为\t" << it->rowID << "的X";
                        --it;
                        node->ThreadSafeLog(ss.str());
                        for (auto itt = it; itt >= tasks.begin(); --itt) {
                            if (itt->task == TaskType::AC_S) {
                                table->getAgent()->unLock(it->rowID, Node_S);
                                ss.str("");
                                ss << "\t线程" << id << "释放了rowID为\t" << it->rowID << "的S";
                                node->ThreadSafeLog(ss.str());
                            } else {
                                table->getAgent()->unLock(it->rowID, Node_X);
                                ss.str("");
                                ss << "\t线程" << id << "释放了rowID为\t" << it->rowID << "的X";
                                node->ThreadSafeLog(ss.str());
                            }
                        }
                        it = tasks.begin() - 1;
                    }
                    break;
                }
                case TaskType::AC_U: {
                    /* code */
                    break;
                }
                case TaskType::RE_S: {
                    table->getAgent()->unLock(it->rowID, Node_S);
                    ss.str("");
                    ss << "\t线程" << id << "释放了rowID为\t" << it->rowID << "的S";
                    node->ThreadSafeLog(ss.str());
                    break;
                }
                case TaskType::RE_X: {
                    table->getAgent()->unLock(it->rowID, Node_X);
                    ss.str("");
                    ss << "\t线程" << id << "释放了rowID为\t" << it->rowID << "的X";
                    node->ThreadSafeLog(ss.str());
                    break;
                }
                case TaskType::HALT: {
                    /* code */
                    break;
                }
                default:
                    break;
            }
        }
    }


    EvictThread::EvictThread(Node *n, uint32_t _extentID, int _start_delay, int _last_time): BaseThread(n),
        extentID(_extentID), start_delay(_start_delay), last_time(_last_time) {
    }

    void EvictThread::start() {
        work_thread = std::thread(&EvictThread::run, this);
    }

    void EvictThread::run() {
        auto table = node->getTable(0);
        std::stringstream ss;
        std::this_thread::sleep_for(std::chrono::milliseconds(start_delay));
        ss.str("");
        ss << "\t落盘线程：" << "请求了extentID为\t" << extentID << "的X";
        node->ThreadSafeLog(ss.str());
        while (!table->tryEvictedExtentIDLockX(extentID)) {
            ss.str("");
            ss << "\t落盘线程：" << "extentID为\t" << extentID << "的X请求失败，即将重试";
            node->ThreadSafeLog(ss.str());
            std::this_thread::yield();
        }
        ss.str("");
        ss << "\t落盘线程：" << "拿到了extentID为\t" << extentID << "的X，正在执行落盘过程";
        node->ThreadSafeLog(ss.str());
        std::this_thread::sleep_for(std::chrono::milliseconds(last_time));
        table->releaseExtentIDLockX(extentID);
        ss.str("");
        ss << "\t落盘线程：" << "释放了extentID为\t" << extentID << "的X，落盘结束";
        node->ThreadSafeLog(ss.str());
    }

    ReadWriteThread::ReadWriteThread(Node *n, uint32_t _tableID, NVMDB::RowId _rowID, int _count, int _id): BaseThread(n),
        tableID(_tableID), rowID(_rowID), count(_count), id(_id) {
    }

    void ReadWriteThread::start() {
        work_thread = std::thread(&ReadWriteThread::run, this);
    }

    void ReadWriteThread::run() {
        uint8_t* data;
        uint64_t dataSize;
        auto table = node->getTable(tableID);
        for (int i = 0; i < count; ++i) {
            while (table->getAgent()->Lock(rowID, Node_X, data, dataSize) == false) {
                std::this_thread::yield();
            }
            std::stringstream ss;
            ss << "\t线程" + std::to_string(id) + "拿到了rowID为\t" + std::to_string(rowID) + "的X，读到值为" << std::to_string(
                data[0]);
            node->ThreadSafeLog(ss.str());
            data[0]++;
            ss.str("");
            ss << "\t线程" + std::to_string(id) + "将rowID为\t" + std::to_string(rowID) + "的数据修改值为" << std::to_string(
                data[0]);
            node->ThreadSafeLog(ss.str());
            table->getAgent()->unLock(rowID, Node_X);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    ReceiveThread *receiveThread;
}
