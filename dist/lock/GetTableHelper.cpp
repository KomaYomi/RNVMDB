// #include <utility>

// #include "table_space/nvm_table_space.h"
// #include "nvm_table.h"
// #include "utils/rel.h"
// // #undef ERROR
// // #undef LOG
// // #undef INFO
// // #undef WARNING
// // #undef FATAL
// // #undef PANIC

// extern NVMDB::TableSpace* g_heapSpace;

// namespace Lock {

// std::pair<NVMDB::Table*, uint32_t> MountTablePre(unsigned int tableID) {
//     // Rebuild the table desc.
//     uint32_t tableSegHead = g_heapSpace->SearchTable(tableID);
//     DCHECK(tableSegHead != 0);
//     struct RelationData* rel = RelationIdGetRelation(tableID);
//     NVMDB::TableDesc tableDesc;
//     for (int n = 0; n < rel->rd_att->natts; ++n) {
//         tableDesc.col_desc[n].m_colType = GetNVMType(rel->rd_att->attrs[n].atttypid);
//         tableDesc.col_desc[n].m_colOid = rel->rd_att->attrs[n].atttypid;
//         if (rel->rd_att->attrs[n].attlen == -1) {
//             if (tableDesc.col_desc[n].m_colOid == VARCHAROID || tableDesc.col_desc[n].m_colOid == BPCHAROID) {
//                 tableDesc.col_desc[n].m_colLen = rel->rd_att->attrs[n].atttypmod;
//             } else if (tableDesc.col_desc[n].m_colOid == NUMERICOID) {
//                 tableDesc.col_desc[n].m_colLen = DECIMAL_MAX_SIZE;
//             } else if (tableDesc.col_desc[n].m_colOid == TEXTOID) {
//                 tableDesc.col_desc[n].m_colLen = MAX_VARCHAR_LEN;
//             } else {
//                 CHECK(false);
//             }
//         } else {
//             tableDesc.col_desc[n].m_colLen = rel->rd_att->attrs[n].attlen;
//         }
//         tableDesc.col_desc[n].m_colOffset = tableDesc.row_len;
//         tableDesc.col_desc[n].m_isNotNull = rel->rd_att->attrs[n].attnotnull;
//         char *name = rel->rd_att->attrs[n].attname.data;
//         auto rc = memcpy_s(tableDesc.col_desc[n].m_colName, sizeof(name), name, sizeof(name));
//         SecureRetCheck(rc);
//         tableDesc.row_len += tableDesc.col_desc[n].m_colLen;
//     }
//     auto *table = new (std::nothrow) NVMDB::Table(tableID, tableDesc);
//     return std::make_pair<NVMDB::Table*, uint32_t>(table, tableSegHead);
// }

// }
