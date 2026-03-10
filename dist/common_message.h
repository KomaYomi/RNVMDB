#pragma once
#include <cstdint>

namespace dist {
enum MESSAGE_TYPE : uint8_t { DIST_LOCK, INDEX, UNDO_VISIT, TRANSACTION_VISIT, MAP_UNDO, TMP_MAP_UNDO, EXTENT_ITEM };

struct CommonMessgae {
    MESSAGE_TYPE type;
    uint8_t data[6000];
};
}  // namespace dist