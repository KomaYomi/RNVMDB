#include "index/nvm_index_undo.h"

namespace NVMDB {
void UndoIndexInsert(const UndoRecord *undo) {
    uint64 csn = undo->m_segHead;
    csn = (csn << BIS_PER_U32) | undo->m_rowId;
    Key_t key;
    DCHECK(undo->m_payload == sizeof(Key_t));
    int ret = memcpy_s(&key, sizeof(key), undo->data, undo->m_payload);
    SecureRetCheck(ret);
    uint32_t indexNodeId = getIndexNode(key);
    if(indexNodeId == NVMDB::Cfg::Instance().NodeId()){
        auto pt = GetGlobalPACTree();
        pt->Insert(key, csn);
    }else{
        // 远程插入
        auto flag = remoteInsertIndex(key.getData(), key.size(), csn, indexNodeId);
        DCHECK(flag == true);
    }
}

void UndoIndexDelete(const UndoRecord *undo) {
    Key_t key;
    DCHECK(undo->m_payload == sizeof(Key_t));
    int ret = memcpy_s(&key, sizeof(key), undo->data, undo->m_payload);
    SecureRetCheck(ret);
    uint32_t indexNodeId = getIndexNode(key);
    if(indexNodeId == NVMDB::Cfg::Instance().NodeId()){
        auto pt = GetGlobalPACTree();
        pt->Insert(key, INVALID_CSN);
    }else{
        // 远程插入
        auto flag = remoteInsertIndex(key.getData(), key.size(), INVALID_CSN, indexNodeId);
        DCHECK(flag == true);
    }
}

}  // namespace NVMDB