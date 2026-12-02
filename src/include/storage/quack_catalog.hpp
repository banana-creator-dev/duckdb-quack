//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/quack_catalog.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/catalog/catalog.hpp"
#include "storage/quack_schema.hpp"
#include "quack_uri.hpp"

#include <condition_variable>

namespace duckdb {

class QuackCatalog;
class QuackClient;
class QuackClientConnection;
class QuackTransaction;
class QuackConnectionRegistry;

class QuackCatalog : public Catalog {
public:
	explicit QuackCatalog(AttachedDatabase &db_p, const QuackUri &server_uri_p, ClientContext &context,
	                      const string &token, string client_id, idx_t heartbeat_timeout_seconds);
	~QuackCatalog() override;

public:
	string GetCatalogType() override {
		return "quack";
	}
	bool SupportsNestedSchemas() const override {
		return true;
	}
	static QuackCatalog &GetQuackCatalog(ClientContext &context, Value &catalog_name);
	static bool IsQuackScan(const string &name);
	bool SupportsPushdown(const TableRef &ref) override;
	void Initialize(bool load_builtin) override;

	optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) override;

	void ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) override;

	optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo &schema_lookup,
	                                              OnEntryNotFound if_not_found) override;

	PhysicalOperator &PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner, LogicalCreateTable &op,
	                                    PhysicalOperator &plan) override;
	PhysicalOperator &PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
	                             optional_ptr<PhysicalOperator> plan) override;
	PhysicalOperator &PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
	                             PhysicalOperator &plan) override;
	PhysicalOperator &PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
	                             PhysicalOperator &plan) override;

	unique_ptr<LogicalOperator> BindCreateIndex(Binder &binder, CreateStatement &stmt, TableCatalogEntry &table,
	                                            unique_ptr<LogicalOperator> plan) override;

	DatabaseSize GetDatabaseSize(ClientContext &context) override;
	bool InMemory() override;
	string GetDBPath() override;

	bool Supports(RemoteCapability capability) const override {
		switch (capability) {
		case RemoteCapability::IS_REMOTE:
		case RemoteCapability::EXECUTE_QUERY_NODE:
		case RemoteCapability::EXECUTE_STATEMENT:
		case RemoteCapability::CONNECT:
			return true;
		default:
			return false;
		}
	}
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<QueryNode> node) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, unique_ptr<SQLStatement> statement) override;
	unique_ptr<TableRef> RemoteExecute(ClientContext &context, const string &sql) override;
	string GetConnectDisplay() override {
		return GetDBPath();
	}

	unique_ptr<ColumnDataCollection> ExecuteCommandInternal(ClientContext &context, const string &query);
	const QuackUri &GetServerUri();
	//! The id of the server connection "context" talks over
	string GetConnectionId(ClientContext &context);

	//! The server connection of "context". Each client context gets its own: the server runs one statement per
	//! connection, so contexts sharing one would cancel each other's queries
	shared_ptr<QuackClientConnection> GetClientConnection(ClientContext &context);

	void Refresh(ClientContext &context);
	//! The remote catalog changed outside any transaction of ours (or we cannot tell): reload for everyone
	void Invalidate();
	//! The remote catalog changed inside this context's transaction: only that transaction reloads now
	void Invalidate(ClientContext &context);
	//! This context's server session may have changed its temp catalog
	void ForgetTemp(ClientContext &context);
	void InvalidateIfChangedSince(idx_t version);
	idx_t InvalidatedVersion();
	//! A name the cached catalog lacks may have been created on the server after it was loaded: reload the
	//! catalog, at most once per transaction. Returns whether it did, so the lookup can be tried again
	bool ReloadOnMiss(ClientContext &context);
	//! Whether "schema_path" is a lone name of an attached database: the binder's probe before it reads the
	//! name as a database, not a schema created on the server since the catalog was loaded
	static bool NamesDatabase(ClientContext &context, const vector<Identifier> &schema_path);
	//! Whether the system catalog holds a schema at "schema_path" (pg_catalog, information_schema): the binder
	//! looks for it in the default catalog first, and that miss is no schema made on the server
	static bool SystemHoldsSchema(ClientContext &context, const vector<Identifier> &schema_path);
	//! Whether the system catalog holds a table or view named "name" where an unqualified name falls back to
	//! (pg_attribute, duckdb_settings...): the miss in the default catalog that comes first is no new table
	static bool SystemHoldsTable(ClientContext &context, const string &name);
	//! Whether a replacement scan takes the unqualified "name" (a dataframe or relation of the Python client, a
	//! file path): the binder looks for it as a table of the default schema first, and that miss is no new table
	static bool ReplacementHoldsTable(ClientContext &context, const string &name);
	//! Give "entry" the oid an entry of its kind, schema path and name got before, or remember its own. A reload
	//! builds every entry again, and DuckDB hands each new one a fresh oid: a client that read an oid in one
	//! statement (SQLAlchemy's reflection, pg_attribute.attrelid) would not find it in the next
	void KeepOid(CatalogEntry &entry);
	//! The schema at "schema_path" (a leading "temp" for the server's temp catalog), or nullptr
	optional_ptr<SchemaCatalogEntry> FindSchema(ClientContext &context, const vector<Identifier> &schema_path);

private:
	void DropSchema(ClientContext &context, DropInfo &info) override;

	//! Build the "quack_query_by_name" table function call that runs "sql" on the server. Statements pushed
	//! down by the RemotePushdownOptimizer change the remote catalog, so they ask for a catalog refresh
	unique_ptr<TableRef> CreateRemoteQueryRef(const string &sql, bool refresh_catalog, bool use_transaction = true);

	QuackLoadCatalogData LoadCatalog(ClientContext &context);
	QuackSchemaSet &GetSchemas(ClientContext &context);
	QuackSchemaSet &GetTempSchemas(ClientContext &context);
	shared_ptr<QuackSchemaSet> AcquireSnapshot(ClientContext &context, QuackTransaction &transaction);
	bool ServesOwnConnection(ClientContext &context);

private:
	QuackUri server_uri;
	string token;
	string client_id;
	idx_t heartbeat_timeout_seconds;
	//! The connection opened by ATTACH
	shared_ptr<QuackClientConnection> client_connection;
	shared_ptr<QuackConnectionRegistry> connections;
	mutex snapshot_lock;
	std::condition_variable snapshot_loaded;
	shared_ptr<QuackSchemaSet> snapshot;
	idx_t invalidated_version = 0;
	idx_t loaded_version = 0;
	optional_ptr<ClientContext> loading_context;
	mutex oid_lock;
	//! The oid each entry was first given, by its kind, schema path and name (see KeepOid)
	unordered_map<string, idx_t> kept_oids;
};

} // namespace duckdb
