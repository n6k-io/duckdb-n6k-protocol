/*
 *  IXWebSocketMask.h
 *
 *  Local addition, not part of upstream IXWebSocket.
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace ix
{
    inline void applyMask(uint8_t* data, size_t size, const uint8_t key[4])
    {
        uint64_t wideKey;
        std::memcpy(&wideKey, key, 4);
        std::memcpy(reinterpret_cast<uint8_t*>(&wideKey) + 4, key, 4);

        size_t i = 0;
        for (; size - i >= sizeof(wideKey); i += sizeof(wideKey))
        {
            uint64_t word;
            std::memcpy(&word, data + i, sizeof(word));
            word ^= wideKey;
            std::memcpy(data + i, &word, sizeof(word));
        }
        for (; i != size; ++i)
        {
            data[i] ^= key[i & 0x3];
        }
    }
} // namespace ix
