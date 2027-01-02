#include "n6k_server_extension.hpp"
#include "insert_scan.hpp"
#include "n6k_exception_types.hpp"
#include "n6k_serve_function.hpp"
#include "n6k_ws_log.hpp"
#include "serve_reactor.hpp"
#ifdef N6K_SERVER_WITH_WS
#include "n6k_serve_http_function.hpp"
#endif

#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

static void CheckStreamBuffer(ClientContext &, SetScope, Value &value) {
	if (value.IsNull() || value.GetValue<uint64_t>() == 0) {
		throw InvalidInputException("%s must be at least 1", n6k::STREAM_BUFFER_OPTION);
	}
}

void N6kServerLoadInternal(ExtensionLoader &loader) {
	RegisterN6kServeFunction(loader);
	RegisterN6kServeFdFunction(loader);
	RegisterN6kServePushInvalidateFunction(loader);
	RegisterN6kServeStatsFunction(loader);
#ifdef N6K_SERVER_WITH_WS
	RegisterN6kServeHttpFunction(loader);
	RegisterN6kServeWsFunction(loader);
#endif
	n6k::RegisterInsertScanFunction(loader);
	// The reactor maps its errors through this table (serve_reactor.cpp); registered here so a
	// server-only process can read it too.
	n6k::RegisterExceptionTypesFunction(loader);
	auto &db = loader.GetDatabaseInstance();
	n6k::RegisterWsLogType(db);
	DBConfig::GetConfig(db).AddExtensionOption(
	    n6k::STREAM_BUFFER_OPTION, "Bytes of one result the server sends ahead of what its client has read",
	    LogicalType::UBIGINT, Value::UBIGINT(idx_t(64) << 20), CheckStreamBuffer, SetScope::GLOBAL);
}

void N6kServerExtension::Load(ExtensionLoader &loader) {
	N6kServerLoadInternal(loader);
}

std::string N6kServerExtension::Name() {
	return "n6k_server";
}

std::string N6kServerExtension::Version() const {
#ifdef EXT_VERSION_N6K_SERVER
	return EXT_VERSION_N6K_SERVER;
#else
	return "";
#endif
}

} // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(n6k_server, loader) {
	duckdb::N6kServerLoadInternal(loader);
}
}
