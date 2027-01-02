#include "catch.hpp"
#include "ixwebsocket/IXWebSocketMask.h"

#include <cstddef>
#include <cstdint>
#include <vector>

TEST_CASE("websocket mask matches RFC 6455 at every length and alignment", "[n6k][ws_mask]") {
	const uint8_t key[4] = {0x37, 0xfa, 0x21, 0x3d};
	constexpr size_t GUARD = 8;

	for (size_t offset = 0; offset < 16; offset++) {
		for (size_t length = 0; length <= 130; length++) {
			std::vector<uint8_t> buffer(GUARD + offset + length + GUARD);
			for (size_t i = 0; i < buffer.size(); i++) {
				buffer[i] = static_cast<uint8_t>(i * 31 + 7);
			}
			const auto original = buffer;
			auto expected = buffer;
			for (size_t i = 0; i < length; i++) {
				expected[GUARD + offset + i] ^= key[i % 4];
			}

			INFO("offset " << offset << " length " << length);
			ix::applyMask(buffer.data() + GUARD + offset, length, key);
			REQUIRE(buffer == expected);
			ix::applyMask(buffer.data() + GUARD + offset, length, key);
			REQUIRE(buffer == original);
		}
	}
}
