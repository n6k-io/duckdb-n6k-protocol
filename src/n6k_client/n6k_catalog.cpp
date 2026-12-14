#include "n6k_body_builders.hpp"
#include "n6k_catalog.hpp"
#include "n6k_protocol_generated.hpp"
#include "n6k_schema_entry.hpp"
#include "n6k_source.hpp"
#include "ws_json.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"

#ifdef WASM_LOADABLE_EXTENSIONS
#include "n6k_str_utils.hpp"
#include "n6k_wasm_main_thread.hpp"
#endif

namespace duckdb {

N6kCatalog::N6kCatalog(AttachedDatabase &db, string base_url_p, std::shared_ptr<CatalogSession> session_p)
    : Catalog(db), base_url(std::move(base_url_p)), session(std::move(session_p)),
      attach(db, make_uniq<N6kSource>(db.GetDatabase(), session, db.GetName().GetIdentifierName())) {
	session->SetPushHandler([this](uint8_t op, const std::string &body) {
		if (op == n6k::OP_CATALOG_INVALIDATED) {
			HandlePushInvalidate(body);
		}
	});
}

N6kCatalog::~N6kCatalog() {
	session->SetPushHandler(nullptr);
	session->Detach();
}

N6kSource &N6kCatalog::Source() {
	return static_cast<N6kSource &>(attach.Source());
}

void N6kCatalog::OnDetach(ClientContext &context) {
	attach.Detach(context);
}

void N6kCatalog::HandlePushInvalidate(const std::string &body) {
	n6k::JsonDoc doc(body.data(), body.size());
	if (!doc.Parsed()) {
		return;
	}
	// Names a catalog the server ATTACHed, not this one.
	if (!n6k::JsonGetStr(doc.Root(), "catalog").empty()) {
		return;
	}
	auto schema_names = n6k::JsonGetStrArray(doc.Root(), "schemas");
	if (schema_names.empty()) {
		return;
	}
	InvalidateSchemas(schema_names);
#ifndef WASM_LOADABLE_EXTENSIONS
	ForwardToServedSockets(schema_names);
#endif
#ifdef WASM_LOADABLE_EXTENSIONS
	// After the refresh, so whatever the host refetches on this notice sees it.
	string joined;
	for (auto &name : schema_names) {
		joined += (joined.empty() ? "" : ",") + name;
	}
	n6k::RunScriptOnMainAsync("n6k.invalidated('" + n6k::EscapeSingleQuotedJsLiteral(GetName().GetIdentifierName()) +
	                          "', '" + n6k::EscapeSingleQuotedJsLiteral(joined) + "')");
#endif
}

#ifndef WASM_LOADABLE_EXTENSIONS
void N6kCatalog::ForwardToServedSockets(const std::vector<std::string> &schema_names) {
	static constexpr const char *PUSH_FN = "n6k_serve_push_attached_invalidate";
	auto &database = GetDatabase();
	Connection con(database);
	auto &context = *con.context;
	// Looked up in the system catalog only: a missing-function error would search every attached catalog, this one
	// included, and this runs on the thread that answers it.
	bool loaded = false;
	context.RunFunctionInTransaction([&]() {
		loaded = Catalog::GetSystemCatalog(context).GetEntry(context, CatalogType::TABLE_FUNCTION_ENTRY,
		                                                     Identifier(DEFAULT_SCHEMA), Identifier(PUSH_FN),
		                                                     OnEntryNotFound::RETURN_NULL) != nullptr;
	});
	if (!loaded) {
		return;
	}
	auto sql = StringUtil::Format("CALL system.main.%s(%s", PUSH_FN, SQLString(GetName().GetIdentifierName()));
	for (auto &name : schema_names) {
		sql += StringUtil::Format(", %s", SQLString(name));
	}
	sql += ")";
	auto result = con.Query(sql);
	if (result->HasError()) {
		DUCKDB_LOG_WARNING(database, "n6k: forwarding an invalidation of %s failed: %s", GetName().GetIdentifierName(),
		                   result->GetError());
	}
}
#endif

void N6kCatalog::InvalidateSchemas(const std::vector<std::string> &schema_names) {
	Source().ForgetServerFunctions();
	Source().ForgetListing();
	for (auto &name : schema_names) {
		attach.Refresh(name);
	}
}

void N6kCatalog::Initialize(bool load_builtin) {
}

string N6kCatalog::GetCatalogType() {
	return "n6k";
}

N6kSchemaEntry &N6kCatalog::GetOrCreateSchema(CatalogTransaction transaction, const string &schema_name) {
	lock_guard<mutex> lock(schemas_lock);
	auto it = schemas.find(schema_name);
	if (it != schemas.end()) {
		return *it->second;
	}

	CreateSchemaInfo info;
	info.SetQualifiedName(QualifiedName(GetName(), Identifier(schema_name), Identifier()));
	auto schema_entry = make_uniq<N6kSchemaEntry>(*this, info, session);
	auto &result = *schema_entry;
	schemas[schema_name] = std::move(schema_entry);
	return result;
}

void N6kCatalog::LoadSchemasOnce() {
	lock_guard<mutex> load_lock(schemas_load_lock);
	if (schemas_loaded_) {
		return;
	}
	auto schema_names = attach.Schemas();
	auto transaction = CatalogTransaction::GetSystemTransaction(GetAttached().GetDatabase());
	for (auto &name : schema_names) {
		GetOrCreateSchema(transaction, name);
	}
	GetOrCreateSchema(transaction, DEFAULT_SCHEMA);
	schemas_loaded_ = true;
}

optional_ptr<CatalogEntry> N6kCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	const string catalog_name = GetName().GetIdentifierName();
	if (!transaction.HasContext()) {
		throw BinderException("n6k[%s]: CREATE SCHEMA needs a client context", catalog_name);
	}
	auto &context = transaction.GetContext();
	if (info.IsNested()) {
		throw BinderException("n6k[%s]: nested schemas are not supported", catalog_name);
	}
	string on_conflict;
	switch (info.on_conflict) {
	case OnCreateConflict::ERROR_ON_CONFLICT:
		on_conflict = "error";
		break;
	case OnCreateConflict::IGNORE_ON_CONFLICT:
		on_conflict = "ignore";
		break;
	default:
		throw BinderException("n6k[%s]: CREATE OR REPLACE SCHEMA is not supported", catalog_name);
	}
	if (!context.transaction.IsAutoCommit()) {
		throw BinderException("n6k[%s]: CREATE SCHEMA is not supported in a transaction", catalog_name);
	}
	if (!session->HasCapability(n6k::CAP_SCHEMA_DDL)) {
		throw BinderException("n6k[%s]: the server does not support CREATE SCHEMA", catalog_name);
	}
	const string schema_name = info.SchemaName().GetIdentifierName();
	session->RunOp(n6k::OP_CREATE_SCHEMA, n6k_body::CreateSchema(schema_name, on_conflict),
	               [&context]() { return context.IsInterrupted(); });
	attach.Refresh();
	Source().ForgetListing();
	return &GetOrCreateSchema(transaction, schema_name);
}

optional_ptr<SchemaCatalogEntry> N6kCatalog::LookupSchema(CatalogTransaction transaction,
                                                          const EntryLookupInfo &schema_lookup,
                                                          OnEntryNotFound if_not_found) {
	auto &schema_name = schema_lookup.GetEntryName();
	if (!StringUtil::CIEquals(schema_name, DEFAULT_SCHEMA)) {
		LoadSchemasOnce();
	}
	lock_guard<mutex> lock(schemas_lock);
	auto it = schemas.find(schema_name);
	if (it == schemas.end()) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException("Schema '%s' not found", schema_name);
	}
	return it->second.get();
}

void N6kCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	LoadSchemasOnce();
	lock_guard<mutex> lock(schemas_lock);
	for (auto &kv : schemas) {
		callback(*kv.second);
	}
}

void N6kCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	throw BinderException("Dropping schemas in n6k attached databases is not supported");
}

PhysicalOperator &N6kCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                LogicalCreateTable &op, PhysicalOperator &plan) {
	return Attach().PlanCreateTableAs(context, planner, op, plan);
}

PhysicalOperator &N6kCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                         optional_ptr<PhysicalOperator> plan) {
	throw InternalException("n6k: an insert into '%s' bypassed crossing", op.table.name);
}

PhysicalOperator &N6kCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                         PhysicalOperator &plan) {
	throw InternalException("n6k: a delete from '%s' bypassed crossing", op.table.name);
}

PhysicalOperator &N6kCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                         PhysicalOperator &plan) {
	throw InternalException("n6k: an update of '%s' bypassed crossing", op.table.name);
}

DatabaseSize N6kCatalog::GetDatabaseSize(ClientContext &context) {
	DatabaseSize size;
	return size;
}

bool N6kCatalog::InMemory() {
	return false;
}

string N6kCatalog::GetDBPath() {
	return base_url;
}

} // namespace duckdb
