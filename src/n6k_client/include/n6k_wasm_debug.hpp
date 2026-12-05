#pragma once

// Debug logging for n6k's own pthreads (the I/O thread). Writes straight to the calling thread's console,
// bypassing duckdb's logger and emscripten's stdio proxying, so it still prints while the engine is wedged.
// The switch is one int32 in the shared heap: the main glue mirrors N6K_DEBUG into it (n6k.debugWord).

#ifdef WASM_LOADABLE_EXTENSIONS

#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <emscripten/console.h>

namespace duckdb {
namespace n6k {

inline int32_t *DebugWordAddress() {
	alignas(4) static int32_t word = 0;
	return &word;
}

inline bool DebugEnabled() {
	return __atomic_load_n(DebugWordAddress(), __ATOMIC_RELAXED) != 0;
}

__attribute__((format(printf, 2, 3))) inline void DebugLog(const char *tag, const char *fmt, ...) {
	if (!DebugEnabled()) {
		return;
	}
	char msg[512];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(msg, sizeof(msg), fmt, ap);
	va_end(ap);
	char line[560];
	snprintf(line, sizeof(line), "[n6k:%s] %s", tag, msg);
	emscripten_console_log(line);
}

} // namespace n6k
} // namespace duckdb

#endif // WASM_LOADABLE_EXTENSIONS
