#ifndef NVMDB_TRANS_H
#define NVMDB_TRANS_H

#include "common/nvm_types.h"
#include "hash_client.h"
#include "table_space/nvm_table_space.h"
#include "heap/nvm_tuple.h"
#include "nvm_table.h"
#include "lock/interface.h"
#include <vector>
#include <map>
#include "common/thread_pool_light.h"

namespace NVMDB {

#define ENABLE_MULTI_LOCK
class TransHelper;
enum class TransItemType {
    InvalidType = 0,
    NVMExtent,
    MappingTable,
    TmpMasterMappingTable,
    FakeExtent,  // 避免搬迁时向新的extent塞数据
    HomeLock,
};

enum class TransType {
    InvalidType = 0,
    TransScaleOut,
    TransScaleDown,
};

class TransItem {
public:
    TransItem() : item_type(TransItemType::InvalidType), table_id(0), extent_id(0), rpma_data{0},crc(0)
    {}
    TransItem(TransItemType type, TableId tableID, uint32 extentID, common_data RpmaData)
    : item_type(type), table_id(tableID), extent_id(extentID), rpma_data(RpmaData)
    {
        crc = 0;
    }
    TransItem(TransItemType type, TableId tableID, uint32 extentID, common_data RpmaData,uint32 crc_value)
        : item_type(type), table_id(tableID), extent_id(extentID), rpma_data(RpmaData),crc(crc_value)
    {}

    ~TransItem()
    {
        destroy();
    }

    void setItemType(TransItemType type)
    {
        item_type = type;
    }

    void setTableId(TableId id)
    {
        table_id = id;
    }

    void setExtentId(uint32 id)
    {
        extent_id = id;
    }

    void setRpmaData(const common_data &data)
    {
        rpma_data = data;
    }

    TransItemType getItemType() const
    {
        return item_type;
    }

    TableId getTableId() const
    {
        return table_id;
    }

    uint32 getExtentId() const
    {
        return extent_id;
    }

    common_data &getRpmaData()
    {
        return rpma_data;
    }
    uint32 getCrc() const
    {
        return crc;
    }

private:
    void destroy()
    {
        return;
    }

private:
    TransItemType item_type = TransItemType::InvalidType;
    TableId table_id;
    uint32 extent_id;
    common_data rpma_data;
    uint32 crc;
};

// 用于执行具体的数据迁移动作
class Transporter {
public:
friend class TransHelper; 
    Transporter(TableSpace *tableSpace, Table **table, TransType type, struct rpma_peer *peer);

    ~Transporter();

    int PrepareTransData();

    int ReceiveTransData(struct rpma_conn *conn);

    int RegisterTransItems(struct rpma_conn_private_data &pdata, struct common_data &data);

    int ReceiveTransItems(struct rpma_conn *conn,int &extent_item_size);

    int DeleteTransData();

    int SrcRollBack();
    int DstRollBack();

    void setTableSpace(TableSpace *tableSpace)
    {
        m_tableSpace = tableSpace;
    }
    TableSpace *getTableSpace() const
    {
        return m_tableSpace;
    }

    void setOtherNodeIp(const std::string &nodeIp)
    {
        other_node_ip = nodeIp;
    }
    std::string getOtherNodeIp() const
    {
        return other_node_ip;
    }

    void setTables(Table **tables)
    {
        this->tables = tables;
    }
    Table **getTables() const
    {
        return tables;
    }

    void setTransItems(const std::vector<TransItem> &items)
    {
        trans_items = items;
    }
    std::vector<TransItem> getTransItems() const
    {
        return trans_items;
    }

    void setTransType(TransType type)
    {
        trans_type = type;
    }

    TransType getTransType() const
    {
        return trans_type;
    }

    struct rpma_peer *getRpmaPeer() const
    {
        return peer;
    }

    void setRpmaPeer(struct rpma_peer *rpma_peer)
    {
        peer = rpma_peer;
    }

    void setMapMgr(MappingTableManager *mapMgr)
    {
        map_mgr = mapMgr;
    }

    const MappingTableManager *getMapMgr()
    {
        return map_mgr;
    }

    void setChangeIps(const std::vector<std::string> ips)
    {
        all_change_ips = ips;
    }
    const std::vector<std::string> getChangeIps() const
    {
        return all_change_ips;
    }


protected:
private:
    TransType trans_type;                         // 传输类型
    TableSpace *m_tableSpace;                     // Table space, 保存真正的文件
    std::string other_node_ip;                    // 传输对方节点IP
    std::vector<std::string> all_change_ips;            // 记录所有变化节点 缩则为scale_down_src_ips，扩则为scale_out_dst_ips
    Table **tables;
    struct rpma_peer *peer;
    std::vector<TransItem>
        trans_items;  // 工作任务队列，发送方将所有迁移数据传输所需参数写入该vector；接收方根据该vector依次读入迁移数据
    struct rpma_mr_local *trans_items_mr = NULL;
    TransHelper *trans_helper;  // 保存传输所需MR等
    MappingTableManager *map_mgr;

private:
    void destroy();

    int PrepareDataForScale(Table *table);  // 迁出节点遍历table，将所有需要迁移的extent及附加数据加入任务队列

    // int ReceiveDataForScale(Table *table, struct rpma_conn *conn);
    int RegisterMappingItems();  // 将MappingVec加入trans_items
    

    int RegisterTmpMasterMapItems(); // 将TmpMasterMapVec加入trans_items

    int ReceiveMappingItems(TransItem &MappingItems, struct rpma_conn *conn);  // 接收MappingVec

    int ReceiveTmpMasterMappingItems(TransItem &eTmpMasterMappingItems, struct rpma_conn *conn); // 接收TmpMasterMapVec

    int InsertMappingItems();  // 迁入节点RPMA读完MappingVector后，遍历其中的MappingItem，将数据插入迁入节点的映射表中

    int DeleteMappingItems();  // 迁出节点调用TransHelper遍历MappingItem，在映射表中删除映射项

    int InsertTmpMasterMappingItems();

    int DeleteTmpMasterMappingItems();

    int PrepareOneExtentByExtentID(Table *table, uint32 ExtentID);  // 迁出节点根据ExtentID将一个extent放入任务队列

    int ReceiveOneExtent(TransItem &ExtentItem,
                         struct rpma_conn *conn);  // 迁入节点建立好和迁出节点的连接后，接收extent

    int PrepareMappingItemsByExtentID(Table *table,
                                      uint32 ExtentID);  // 迁出节点根据ExtentID将相关映射项存入vector<MappingItem>


    int PrepareTmpMasterMapItems(Table *table);  // 迁出节点将相关映射项存入vector<MappingItem>

    int PrepareLockItemsByExtentID(Table *table, uint32 ExtentID);

    int GetMrDescriptor(struct rpma_mr_local *mr, struct common_data *data);

    int GetWc(struct rpma_conn *conn);  // 每次RPMA_READ完需要执行

    int DeleteOneExtent(TransItem &ExtentItem);  // 迁出节点根据ExtentItem中tableID及extentID删除对应extent

    int UnlockExtent(TransItem &ExtentItem);
    
    int RollBackOneExtent(TransItem &ExtentItem);

    uint32 GetPageIdByExtentId(TableId tableID, uint32 ExtentID);

    uint32 GetSegmentIdByPageID(LogicFile *logicFile, uint32 globalPageId);

    bool TryLockTargetExtent(const std::vector<uint32> &target_extent_ids, Table *table,
                             const std::vector<uint32> &next_extent_ids);

    bool TryLockTargetExtentSingleThread(const std::vector<uint32> &target_extent_ids, Table *table,
                                         const std::vector<uint32> &next_extent_ids);
    void PrepareTransItemForRollBack(const std::vector<uint32> &target_extent_ids, Table *table,
                                     const std::vector<uint32> &next_extent_ids, const std::vector<bool> &in_target);
    void PrepareTransItemForRollBack(Table *table, const std::vector<uint32> &next_extent_ids);

    void DebugPrintTmpMasterMapItems(Table *table);

    
};

}  // namespace NVMDB

#endif  // NVMDB_Trans_H