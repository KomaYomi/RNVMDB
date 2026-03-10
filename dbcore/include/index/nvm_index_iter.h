#ifndef NVMDB_INDEX_ITER_H
#define NVMDB_INDEX_ITER_H

#include "common/pactree/pactree.h"
#include "common/nvm_codec.h"
#include "index/index_handler.h"

namespace NVMDB {

PACTree *GetGlobalPACTree();

class NVMIndexIter {
public:
    NVMIndexIter(Key_t &begin, Key_t &end, LookupSnapshot snapshot, int maxSize, bool reverse)
        : cursor(0), m_keyEnd(end), m_snapshot(snapshot), m_maxSize(maxSize), m_reverse(reverse) {
        if (maxSize == 0) {
            // no size limit, use m_defaultRange
            search(begin, end, m_defaultRange, snapshot, reverse);
            return;
        }
        search(begin, end, maxSize, snapshot, reverse);
    }

    void Next() {
        cursor++;
        if(isLocal){
            if (cursor < m_result.size()) {
                return;
            }
        }else{
            if(cursor < m_result_rowId.size() + 1){
                return;
            }
        }
        // 超过范围, 并且 exceed range limit, set invalid
        if (m_maxSize != 0) {
            m_valid = false;
            return;
        }
        Key_t new_kb = LastKey();
        new_kb.next();
        search(new_kb, m_keyEnd, m_defaultRange, m_snapshot, m_reverse);
        cursor = 0;
    }

    [[nodiscard]] bool Valid() const { return m_valid; }

    RowId Curr() {
        DCHECK(m_valid);
        if(isLocal){
            auto& key = m_result[cursor].first;
            char *buf = key.getData();
            buf += key.keyLength - 1 - sizeof(uint32);
            DCHECK(*buf == CODE_ROWID);
            return (RowId)DecodeUint32(buf + 1);
        }else{
            if(cursor < m_result_rowId.size()){
                return m_result_rowId[cursor];
            }else{
                char *buf = lastKey.getData();
                buf += lastKey.keyLength - 1 - sizeof(uint32);
                DCHECK(*buf == CODE_ROWID);
                return (RowId)DecodeUint32(buf + 1);
            }
        }
    }

    [[nodiscard]] Key_t &LastKey() { return isLocal ? m_result.back().first : lastKey; }

protected:
    void search(Key_t &kb, Key_t &ke, int max_range, LookupSnapshot snapshot, bool reverse) {
        uint32_t indexNodeId = getIndexNode(kb);
        isLocal = (indexNodeId == NVMDB::Cfg::Instance().NodeId());
        if(isLocal){
            auto* pt = GetGlobalPACTree();
            pt->scan(kb, ke, max_range, snapshot, reverse, m_result);
            m_valid = !m_result.empty();
        }else{
            remoteScanIndex(kb.getData(), kb.size(), ke.getData(), ke.size(),
                max_range, snapshot, reverse, m_result_rowId, lastKeyChars, &lastKeyCharsLen, indexNodeId);
            m_valid = lastKeyCharsLen > 0 ? true :false;
            if(m_valid){
                lastKey.set(lastKeyChars, lastKeyCharsLen);
                // char *buf = lastKey.getData();
                // buf += lastKey.keyLength - 1 - sizeof(uint32);
                // DCHECK(*buf == CODE_ROWID);
                // DLOG(INFO) << "请求结点收到的 RowId-" << m_result_rowId.size() + 1 << " = " << (RowId)DecodeUint32(buf + 1);
            }
        }
    }

private:
    std::vector<std::pair<Key_t, Val_t>> m_result;
    std::vector<RowId> m_result_rowId; // 远程查询得到的 RowId
    char lastKeyChars[64];
    size_t lastKeyCharsLen = 0;
    Key_t lastKey; // 查询到的最后一个 Key
    // 暂时的方法
    bool isLocal{true};
    // 搜索结果是否存在
    bool m_valid = false;

    int cursor;

    // maxSize = 0, means no limit
    int m_maxSize;

    bool m_reverse;

    Key_t m_keyEnd;

    LookupSnapshot m_snapshot;

    static constexpr auto m_defaultRange = 80;
};

}  // namespace NVMDB

#endif  // NVMDB_INDEX_ITER_H
