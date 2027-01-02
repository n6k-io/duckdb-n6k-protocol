#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

struct ArrowArrayStream;

namespace duckdb {

class Logger;

namespace n6k {

struct WsTableRow {
	string schema;
	string name;
	vector<string> verbs;
	bool row_ids = true;
	vector<string> primary_keys;
	vector<string> not_null;
	std::vector<std::vector<std::string>> unique_keys;
	string comment;
	case_insensitive_map_t<string> column_comments;
};

struct WsSchemaRow {
	string name;
	vector<string> verbs;
	string comment;
};

struct WsTableFunctionParam {
	string name;
	string kind;
	//! Empty for an untyped macro parameter.
	string type;
	bool has_default = false;

	bool operator==(const WsTableFunctionParam &other) const {
		return name == other.name && kind == other.kind && type == other.type && has_default == other.has_default;
	}
};

struct WsTableFunctionOverload {
	vector<WsTableFunctionParam> params;
	vector<std::pair<string, string>> options;

	bool operator==(const WsTableFunctionOverload &other) const {
		return params == other.params && options == other.options;
	}
};

struct WsTableFunctionRow {
	string schema;
	string name;
	string type;
	string comment;
	bool has_comment = false;
	string description;
	vector<string> examples;
	vector<WsTableFunctionOverload> overloads;

	bool operator==(const WsTableFunctionRow &other) const {
		return schema == other.schema && name == other.name && type == other.type && comment == other.comment &&
		       has_comment == other.has_comment && description == other.description && examples == other.examples &&
		       overloads == other.overloads;
	}
	bool operator!=(const WsTableFunctionRow &other) const {
		return !(*this == other);
	}
};

struct WsTableList {
	vector<WsTableRow> tables;
	vector<WsSchemaRow> schemas;
	vector<WsTableFunctionRow> table_functions;
};

class RequestState;
class ConnectionHub;
class N6kLinkState;

// `hello`: negotiated once per socket (HELLO_ACK). `open`: negotiated for this catalog (OPEN_ACK).
struct NegotiatedCapabilities {
	std::vector<std::string> hello;
	std::vector<std::string> open;
};

} // namespace n6k

// Every call polls it during a reconnect it runs. Only the streaming calls (Query, RpcScalar, RpcTable) also poll
// it between waits; the others cannot be cancelled once the request is sent. Empty = never cancel. Must stay valid
// for as long as the stream it is passed with.
using StreamCancelCheck = std::function<bool()>;

class CatalogSession {
public:
	virtual ~CatalogSession() = default;

	virtual vector<string> ListSchemas() = 0;
	//! `table_functions` asks the server for them: only with CAP_RPC_SIGNATURES.
	virtual n6k::WsTableList ListTables(bool table_functions) = 0;
	virtual void FetchTableSchema(const string &schema, const string &table, ArrowArrayStream *out) = 0;
	virtual bool HasFunction(const string &name, const vector<string> &args) = 0;
	// Start any op with a pre-serialized JSON body and hand back the raw RequestState so a source can
	// drive it frame-by-frame (TryNext / SetOnFrame / Credit). The request is already in flight on
	// return.
	virtual std::shared_ptr<n6k::RequestState> StartOpRequest(uint8_t op, const string &body_json,
	                                                          const StreamCancelCheck &should_cancel) = 0;
	// Asked per attached catalog, because one duckdb instance can hold several n6k servers of
	// different vintages, and because the aggregate-pushdown rule must decide while planning -- a
	// run-time NotSupported comes too late to fall back.
	virtual n6k::NegotiatedCapabilities GetCapabilities() = 0;
	// A capability name is defined at exactly one level, so either list answers it.
	bool HasCapability(const string &name) {
		auto caps = GetCapabilities();
		for (auto *level : {&caps.hello, &caps.open}) {
			if (std::find(level->begin(), level->end(), name) != level->end()) {
				return true;
			}
		}
		return false;
	}
	// One far transaction, already opening on the server on return. `txn` is LINK_OPEN's. `should_abort` guards a
	// reconnect.
	virtual std::shared_ptr<n6k::N6kLinkState> OpenLink(DatabaseInstance &db, idx_t streams, const string &txn,
	                                                    idx_t undecoded_limit,
	                                                    const StreamCancelCheck &should_abort) = 0;
	virtual void CloseLink(n6k::N6kLinkState &link) = 0;
	virtual int64_t Exec(const string &sql, const StreamCancelCheck &should_cancel) = 0;
	virtual void Query(const string &sql, ArrowArrayStream *out, StreamCancelCheck should_cancel) = 0;
	//! `schema` and `named_json` need CAP_RPC_SIGNATURES.
	virtual void RpcScalar(const string &function, const string &schema, const string &args_json,
	                       const string &named_json, ArrowArrayStream *out, StreamCancelCheck should_cancel) = 0;
	virtual void RpcTable(const string &function, const string &args_json, const uint8_t *data, size_t len,
	                      ArrowArrayStream *out, StreamCancelCheck should_cancel) = 0;
	// An op answered by a bare RESP_END {ok}.
	virtual void RunOp(uint8_t op, const string &body_json, const StreamCancelCheck &should_cancel) = 0;

	// Handler for server-initiated PUSH frames (opcode, JSON body).
	using PushHandler = std::function<void(uint8_t op, const std::string &body)>;
	virtual void SetPushHandler(PushHandler handler) = 0;

	// Non-blocking. The next request reopens a session marked down.
	virtual void MarkDisconnectedIfConnectionReplaced() = 0;

	// Idempotently close this session and drop its connection lease. Dropping the last shared_ptr instead leaves
	// the session open: see WsClient::OpenChannelAndHandshake.
	virtual void Detach() = 0;

	// The server's name for this catalog: what OPEN sent.
	virtual const string &ServerCatalog() const = 0;
	// Equal for every session riding one connection.
	virtual const void *SocketGroup() const = 0;

	// Rides `hub`, dialing it if it is down. catalog_name = ATTACH alias; server_catalog defaults to it.
	// `on_detach` runs once, after the session closes.
	static std::shared_ptr<CatalogSession> CreateOnConnection(const std::shared_ptr<n6k::ConnectionHub> &hub,
	                                                          std::function<void()> on_detach,
	                                                          const string &catalog_name, const string &server_catalog,
	                                                          const StreamCancelCheck &should_abort,
	                                                          shared_ptr<Logger> logger = nullptr);
};

} // namespace duckdb
