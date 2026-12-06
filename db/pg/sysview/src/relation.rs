//! Static definitions of every virtual system relation.
//!
//! Each [`RelationSpec`] owns its PostgreSQL 19 OID, schema, relation kind,
//! column list and synthesis source. The table is a compile-time slice, so
//! resolving a name costs a short linear scan and allocates nothing.

use anydb_base::{SchemaId, SqlType};

/// Builtin catalog schema.
pub const PG_CATALOG: &str = "pg_catalog";
/// SQL standard information schema.
pub const INFORMATION_SCHEMA: &str = "information_schema";

/// Relation kind shown in ``pg_class.relkind``.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelKind {
  /// Ordinary table.
  Table,
  /// View.
  View,
}

impl RelKind {
  /// `pg_class.relkind` character.
  pub const fn as_char(self) -> char {
    match self {
      Self::Table => 'r',
      Self::View => 'v',
    }
  }
}

/// Dictionary-backed relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictKind {
  /// `pg_type`.
  Type,
  /// `pg_operator`.
  Operator,
  /// `pg_proc`.
  Proc,
  /// `pg_am`.
  Am,
  /// `pg_cast`.
  Cast,
  /// `pg_language`.
  Language,
  /// `pg_collation`.
  Collation,
  /// `pg_tablespace`.
  TableSpace,
  /// `pg_aggregate`.
  Aggregate,
  /// `pg_opclass`.
  Opclass,
  /// `pg_opfamily`.
  Opfamily,
  /// `pg_amop`.
  Amop,
  /// `pg_amproc`.
  Amproc,
}

/// Catalog-backed relation synthesized from `SYS_META_*`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
  /// `pg_class`.
  Class,
  /// `pg_attribute`.
  Attribute,
  /// `pg_namespace`.
  Namespace,
  /// `pg_index`.
  Index,
  /// `pg_indexes`.
  IndexView,
  /// `pg_statistic_ext`.
  StatisticExt,
  /// `pg_constraint`.
  Constraint,
  /// `pg_attrdef`.
  AttrDef,
  /// `pg_database`.
  Database,
  /// `pg_roles`.
  Role,
  /// `pg_authid`.
  AuthId,
  /// `pg_auth_members`.
  AuthMember,
  /// `pg_inherits`.
  Inherits,
  /// `pg_partitioned_table`.
  PartitionedTable,
  /// `pg_publication`.
  Publication,
  /// `pg_publication_tables`.
  PublicationTable,
  /// `pg_publication_rel`.
  PublicationRel,
  /// `pg_publication_namespace`.
  PublicationNamespace,
  /// `pg_subscription`.
  Subscription,
  /// `pg_subscription_rel`.
  SubscriptionRel,
  /// `pg_replication_slots`.
  ReplicationSlot,
  /// `pg_sequence`.
  Sequence,
  /// `pg_sequences`.
  SequenceView,
  /// `pg_views`.
  View,
  /// `pg_matviews`.
  MatView,
  /// `pg_tables`.
  TableView,
  /// `pg_trigger`.
  Trigger,
  /// `pg_policy`.
  Policy,
  /// `pg_policies`.
  PolicyView,
  /// `pg_rewrite`.
  Rewrite,
  /// `pg_settings`.
  SettingView,
  /// `pg_description`.
  Description,
  /// `pg_shdescription`.
  ShDescription,
  /// `pg_depend`.
  Depend,
  /// `pg_shdepend`.
  ShDepend,
  /// `pg_enum`.
  Enum,
  /// `pg_range`.
  Range,
  /// `pg_conversion`.
  Conversion,
  /// `pg_event_trigger`.
  EventTrigger,
  /// `pg_default_acl`.
  DefaultAcl,
  /// `pg_seclabel`.
  SecLabel,
  /// `pg_seclabels`.
  SecLabelView,
  /// `pg_shseclabel`.
  ShSecLabel,
  /// `pg_db_role_setting`.
  DbRoleSetting,
  /// `pg_extension`.
  Extension,
  /// `pg_available_extensions`.
  AvailableExtensionView,
  /// `pg_stats`.
  StatView,
  /// `pg_locks`.
  LockView,
  /// `pg_prepared_xacts`.
  PreparedXactView,
  /// `pg_foreign_data_wrapper`.
  ForeignDataWrapper,
  /// `pg_foreign_server`.
  ForeignServer,
  /// `pg_foreign_table`.
  ForeignTable,
  /// `pg_user_mapping`.
  UserMapping,
  /// `pg_ts_config`.
  TsConfig,
  /// `pg_ts_dict`.
  TsDict,
  /// `pg_ts_parser`.
  TsParser,
  /// `pg_ts_template`.
  TsTemplate,
  /// `pg_stat_activity`.
  Activity,
  /// `pg_stat_gssapi`.
  StatGssapi,
  /// `pg_stat_database`.
  StatDatabase,
  /// `pg_stat_all_tables`.
  StatAllTable,
  /// `pg_stat_user_tables`.
  StatUserTable,
  /// `pg_statio_all_tables`.
  StatioAllTable,
  /// `pg_stat_all_indexes`.
  StatAllIndex,
  /// `pg_statio_all_indexes`.
  StatioAllIndex,
  /// `pg_statio_all_sequences`.
  StatioAllSequence,
  /// `pg_stat_replication`.
  StatReplication,
  /// `pg_stat_subscription`.
  StatSubscription,
  /// `pg_stat_subscription_stats`.
  StatSubscriptionStats,
  /// `pg_stat_ssl`.
  StatSsl,
}

/// `information_schema` relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InfoKind {
  /// `tables`.
  Table,
  /// `columns`.
  Column,
  /// `views`.
  View,
  /// `schemata`.
  Schema,
  /// `table_constraints`.
  TableConstraint,
  /// `key_column_usage`.
  KeyColumnUsage,
  /// `referential_constraints`.
  ReferentialConstraint,
  /// `check_constraints`.
  CheckConstraint,
  /// `routines`.
  Routine,
  /// `parameters`.
  Parameter,
  /// `triggers`.
  Trigger,
  /// `sequences`.
  Sequence,
  /// `role_table_grants`.
  RoleTableGrant,
}

/// Billing / metering view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BillingKind {
  /// `pg_stat_tenant_usage` (9001).
  TenantUsage,
  /// `pg_stat_database_usage` (9002).
  DatabaseUsage,
  /// `pg_billing_usage_hourly` (9003).
  UsageHourly,
  /// `pg_billing_usage_daily` (9004).
  UsageDaily,
  /// `pg_billing_current` (9005).
  Current,
}

/// Where the scanner gets rows from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelSource {
  /// Compile-time dictionary.
  Dictionary(DictKind),
  /// Live catalog metadata.
  Catalog(CatalogKind),
  /// SQL standard information views.
  Information(InfoKind),
  /// Metering counters.
  Billing(BillingKind),
}

/// One column of a virtual relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnSpec {
  /// Column name.
  pub name: &'static str,
  /// Declared SQL type.
  pub sql_type: SqlType,
  /// Whether the column rejects `NULL`.
  pub not_null: bool,
}

/// One virtual relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationSpec {
  /// PostgreSQL OID.
  pub oid: u32,
  /// Owning schema.
  pub schema: &'static str,
  /// Relation name.
  pub name: &'static str,
  /// Relation kind.
  pub kind: RelKind,
  /// Columns in wire order.
  pub col_li: &'static [ColumnSpec],
  /// Row synthesis source.
  pub source: RelSource,
}

impl RelationSpec {
  /// Index of a column by name.
  pub fn column_index(&self, name: &str) -> Option<usize> {
    self.col_li.iter().position(|col| col.name == name)
  }

  /// Declared column by name.
  pub fn column(&self, name: &str) -> Option<&'static ColumnSpec> {
    self.col_li.iter().find(|col| col.name == name)
  }
}

macro_rules! c {
  ($name:literal, $ty:ident) => {
    ColumnSpec {
      name: $name,
      sql_type: SqlType::$ty,
      not_null: true,
    }
  };
  ($name:literal, $ty:ident, null) => {
    ColumnSpec {
      name: $name,
      sql_type: SqlType::$ty,
      not_null: false,
    }
  };
}

macro_rules! rel {
  ($oid:literal, $schema:ident, $name:literal, $kind:ident, $source:expr, [$($col:expr),* $(,)?]) => {
    RelationSpec {
      oid: $oid,
      schema: $schema,
      name: $name,
      kind: RelKind::$kind,
      col_li: &[$($col),*],
      source: $source,
    }
  };
}

/// Every virtual relation exposed to clients.
pub static RELATION_LI: &[RelationSpec] = &[
  rel!(
    1259,
    PG_CATALOG,
    "pg_class",
    Table,
    RelSource::Catalog(CatalogKind::Class),
    [
      c!("oid", Oid),
      c!("relname", Name),
      c!("relnamespace", Oid),
      c!("reltype", Oid),
      c!("reloftype", Oid),
      c!("relowner", Oid),
      c!("relam", Oid),
      c!("relfilenode", Oid),
      c!("reltablespace", Oid),
      c!("relpages", Int4),
      c!("reltuples", Float4),
      c!("relallvisible", Int4),
      c!("relallfrozen", Int4),
      c!("reltoastrelid", Oid),
      c!("relhasindex", Bool),
      c!("relisshared", Bool),
      c!("relpersistence", Char),
      c!("relkind", Char),
      c!("relnatts", Int2),
      c!("relchecks", Int2),
      c!("relhasrules", Bool),
      c!("relhastriggers", Bool),
      c!("relhassubclass", Bool),
      c!("relrowsecurity", Bool),
      c!("relforcerowsecurity", Bool),
      c!("relispopulated", Bool),
      c!("relreplident", Char),
      c!("relispartition", Bool),
      c!("relrewrite", Oid),
      c!("relfrozenxid", Xid),
      c!("relminmxid", Xid),
      c!("relacl", Text, null),
      c!("reloptions", Text, null),
      c!("relpartbound", PgNodeTree, null),
      c!("tableoid", Oid),
      c!("xmin", Xid),
    ]
  ),
  rel!(
    1249,
    PG_CATALOG,
    "pg_attribute",
    Table,
    RelSource::Catalog(CatalogKind::Attribute),
    [
      c!("attrelid", Oid),
      c!("attname", Name),
      c!("atttypid", Oid),
      c!("attstattarget", Int4),
      c!("attlen", Int2),
      c!("attnum", Int2),
      c!("attndims", Int4),
      c!("attcacheoff", Int4),
      c!("atttypmod", Int4),
      c!("attbyval", Bool),
      c!("attalign", Char),
      c!("attstorage", Char),
      c!("attcompression", Char),
      c!("attnotnull", Bool),
      c!("atthasdef", Bool),
      c!("atthasmissing", Bool),
      c!("attidentity", Char),
      c!("attgenerated", Char),
      c!("attisdropped", Bool),
      c!("attislocal", Bool),
      c!("attinhcount", Int4),
      c!("attcollation", Oid),
      c!("attacl", Text, null),
      c!("attoptions", Text, null),
      c!("attfdwoptions", Text, null),
      c!("attmissingval", Text, null),
      c!("tableoid", Oid),
      c!("xmin", Xid),
    ]
  ),
  rel!(
    2615,
    PG_CATALOG,
    "pg_namespace",
    Table,
    RelSource::Catalog(CatalogKind::Namespace),
    [
      c!("oid", Oid),
      c!("nspname", Name),
      c!("nspowner", Oid),
      c!("nspacl", Text, null),
    ]
  ),
  rel!(
    2610,
    PG_CATALOG,
    "pg_index",
    Table,
    RelSource::Catalog(CatalogKind::Index),
    [
      c!("indexrelid", Oid),
      c!("indrelid", Oid),
      c!("indnatts", Int2),
      c!("indnkeyatts", Int2),
      c!("indisunique", Bool),
      c!("indnullsnotdistinct", Bool),
      c!("indisprimary", Bool),
      c!("indisexclusion", Bool),
      c!("indimmediate", Bool),
      c!("indisclustered", Bool),
      c!("indisvalid", Bool),
      c!("indcheckxmin", Bool),
      c!("indisready", Bool),
      c!("indislive", Bool),
      c!("indisreplident", Bool),
      c!("indkey", Int2Vector),
      c!("indcollation", OidVector),
      c!("indclass", OidVector),
      c!("indoption", Int2Vector),
      c!("indexprs", PgNodeTree, null),
      c!("indpred", PgNodeTree, null),
    ]
  ),
  rel!(
    9229,
    PG_CATALOG,
    "pg_indexes",
    View,
    RelSource::Catalog(CatalogKind::IndexView),
    [
      c!("schemaname", Name),
      c!("tablename", Name),
      c!("indexname", Name),
      c!("tablespace", Name, null),
      c!("indexdef", Text),
    ]
  ),
  rel!(
    9230,
    PG_CATALOG,
    "pg_statistic_ext",
    Table,
    RelSource::Catalog(CatalogKind::StatisticExt),
    [
      c!("oid", Oid),
      c!("stxrelid", Oid),
      c!("stxname", Name),
      c!("stxnamespace", Oid),
      c!("stxowner", Oid),
      c!("stxstattarget", Int4),
      c!("stxkeys", Int2Vector),
      c!("stxkind", Text),
    ]
  ),
  rel!(
    2606,
    PG_CATALOG,
    "pg_constraint",
    Table,
    RelSource::Catalog(CatalogKind::Constraint),
    [
      c!("oid", Oid),
      c!("conname", Name),
      c!("connamespace", Oid),
      c!("contype", Char),
      c!("condeferrable", Bool),
      c!("condeferred", Bool),
      c!("convalidated", Bool),
      c!("conrelid", Oid),
      c!("contypid", Oid),
      c!("conindid", Oid),
      c!("conparentid", Oid),
      c!("confrelid", Oid),
      c!("confupdtype", Char),
      c!("confdeltype", Char),
      c!("confmatchtype", Char),
      c!("conislocal", Bool),
      c!("coninhcount", Int4),
      c!("connoinherit", Bool),
      c!("conkey", Int2Vector),
      c!("confkey", Int2Vector),
      c!("conpfeqop", OidVector),
      c!("conppeqop", OidVector),
      c!("conffeqop", OidVector),
      c!("confdelsetcols", Int2Vector),
      c!("conexclop", OidVector),
      c!("conbin", PgNodeTree, null),
      c!("conenforced", Bool),
      c!("conperiod", Bool),
      c!("tableoid", Oid),
      c!("xmin", Xid),
    ]
  ),
  rel!(
    2604,
    PG_CATALOG,
    "pg_attrdef",
    Table,
    RelSource::Catalog(CatalogKind::AttrDef),
    [
      c!("oid", Oid),
      c!("adrelid", Oid),
      c!("adnum", Int2),
      c!("adbin", PgNodeTree),
    ]
  ),
  rel!(
    1262,
    PG_CATALOG,
    "pg_database",
    Table,
    RelSource::Catalog(CatalogKind::Database),
    [
      c!("oid", Oid),
      c!("datname", Name),
      c!("datdba", Oid),
      c!("encoding", Int4),
      c!("datlocprovider", Char),
      c!("datistemplate", Bool),
      c!("datallowconn", Bool),
      c!("dathasloginevt", Bool),
      c!("datconnlimit", Int4),
      c!("datfrozenxid", Xid),
      c!("datminmxid", Xid),
      c!("dattablespace", Oid),
      c!("datcollate", Text),
      c!("datctype", Text),
      c!("datlocale", Text),
      c!("daticurules", Text, null),
      c!("datcollversion", Text, null),
      c!("datacl", Text, null),
    ]
  ),
  rel!(
    9020,
    PG_CATALOG,
    "pg_roles",
    View,
    RelSource::Catalog(CatalogKind::Role),
    [
      c!("oid", Oid),
      c!("rolname", Name),
      c!("rolsuper", Bool),
      c!("rolinherit", Bool),
      c!("rolcreaterole", Bool),
      c!("rolcreatedb", Bool),
      c!("rolcanlogin", Bool),
      c!("rolreplication", Bool),
      c!("rolconnlimit", Int4),
      c!("rolpassword", Text, null),
      c!("rolvaliduntil", TimestampTz, null),
      c!("rolbypassrls", Bool),
      c!("rolconfig", Text, null),
    ]
  ),
  rel!(
    9021,
    PG_CATALOG,
    "pg_user",
    View,
    RelSource::Catalog(CatalogKind::Role),
    [
      c!("usename", Name),
      c!("usesysid", Oid),
      c!("usecreatedb", Bool),
      c!("usesuper", Bool),
      c!("userepl", Bool),
      c!("usebypassrls", Bool),
      c!("passwd", Text, null),
      c!("valuntil", TimestampTz, null),
      c!("useconfig", Text, null),
    ]
  ),
  rel!(
    1260,
    PG_CATALOG,
    "pg_authid",
    Table,
    RelSource::Catalog(CatalogKind::AuthId),
    [
      c!("oid", Oid),
      c!("rolname", Name),
      c!("rolsuper", Bool),
      c!("rolinherit", Bool),
      c!("rolcreaterole", Bool),
      c!("rolcreatedb", Bool),
      c!("rolcanlogin", Bool),
      c!("rolreplication", Bool),
      c!("rolbypassrls", Bool),
      c!("rolconnlimit", Int4),
      c!("rolpassword", Text, null),
      c!("rolvaliduntil", TimestampTz, null),
    ]
  ),
  rel!(
    1261,
    PG_CATALOG,
    "pg_auth_members",
    Table,
    RelSource::Catalog(CatalogKind::AuthMember),
    [
      c!("oid", Oid),
      c!("roleid", Oid),
      c!("member", Oid),
      c!("grantor", Oid),
      c!("admin_option", Bool),
      c!("inherit_option", Bool),
      c!("set_option", Bool),
    ]
  ),
  rel!(
    2611,
    PG_CATALOG,
    "pg_inherits",
    Table,
    RelSource::Catalog(CatalogKind::Inherits),
    [
      c!("inhrelid", Oid),
      c!("inhparent", Oid),
      c!("inhseqno", Int4),
      c!("inhdetachpending", Bool),
    ]
  ),
  rel!(
    3350,
    PG_CATALOG,
    "pg_partitioned_table",
    Table,
    RelSource::Catalog(CatalogKind::PartitionedTable),
    [
      c!("partrelid", Oid),
      c!("partstrat", Char),
      c!("partnatts", Int2),
      c!("partdefid", Oid),
      c!("partattrs", Int2Vector),
      c!("partclass", OidVector),
      c!("partcollation", OidVector),
      c!("partexprs", PgNodeTree, null),
    ]
  ),
  rel!(
    6104,
    PG_CATALOG,
    "pg_publication",
    Table,
    RelSource::Catalog(CatalogKind::Publication),
    [
      c!("oid", Oid),
      c!("pubname", Name),
      c!("pubowner", Oid),
      c!("puballtables", Bool),
      c!("pubinsert", Bool),
      c!("pubupdate", Bool),
      c!("pubdelete", Bool),
      c!("pubtruncate", Bool),
      c!("pubviaroot", Bool),
      c!("pubgencols", Char),
    ]
  ),
  rel!(
    6114,
    PG_CATALOG,
    "pg_publication_tables",
    View,
    RelSource::Catalog(CatalogKind::PublicationTable),
    [
      c!("pubname", Name),
      c!("schemaname", Name),
      c!("tablename", Name),
      c!("attnames", Text, null),
      c!("rowfilter", Text, null),
      c!("pubgencols", Char),
    ]
  ),
  rel!(
    6106,
    PG_CATALOG,
    "pg_publication_rel",
    Table,
    RelSource::Catalog(CatalogKind::PublicationRel),
    [
      c!("oid", Oid),
      c!("prpubid", Oid),
      c!("prrelid", Oid),
      c!("prqual", PgNodeTree, null),
      c!("prattrs", Int2Vector),
    ]
  ),
  rel!(
    6237,
    PG_CATALOG,
    "pg_publication_namespace",
    Table,
    RelSource::Catalog(CatalogKind::PublicationNamespace),
    [c!("oid", Oid), c!("pnpubid", Oid), c!("pnnspid", Oid),]
  ),
  rel!(
    6100,
    PG_CATALOG,
    "pg_subscription",
    Table,
    RelSource::Catalog(CatalogKind::Subscription),
    [
      c!("oid", Oid),
      c!("subdbid", Oid),
      c!("subskiplsn", PgLsn),
      c!("subname", Name),
      c!("subowner", Oid),
      c!("subenabled", Bool),
      c!("subbinary", Bool),
      c!("substream", Char),
      c!("subtwophasestate", Char),
      c!("subdisableonerr", Bool),
      c!("subpasswordrequired", Bool),
      c!("subrunasowner", Bool),
      c!("subfailover", Bool),
      c!("subconninfo", Text),
      c!("subslotname", Name, null),
      c!("subsynccommit", Text),
      c!("subpublications", Text),
      c!("suborigin", Text),
    ]
  ),
  rel!(
    6102,
    PG_CATALOG,
    "pg_subscription_rel",
    Table,
    RelSource::Catalog(CatalogKind::SubscriptionRel),
    [
      c!("srsubid", Oid),
      c!("srrelid", Oid),
      c!("srsubstate", Char),
      c!("srsublsn", PgLsn, null),
    ]
  ),
  rel!(
    6003,
    PG_CATALOG,
    "pg_replication_slots",
    View,
    RelSource::Catalog(CatalogKind::ReplicationSlot),
    [
      c!("slot_name", Name),
      c!("plugin", Name, null),
      c!("slot_type", Text),
      c!("datoid", Oid),
      c!("database", Name, null),
      c!("temporary", Bool),
      c!("active", Bool),
      c!("active_pid", Int4, null),
      c!("xmin", Xid, null),
      c!("catalog_xmin", Xid, null),
      c!("restart_lsn", PgLsn, null),
      c!("confirmed_flush_lsn", PgLsn, null),
      c!("wal_status", Text, null),
      c!("safe_wal_size", Int8, null),
      c!("two_phase", Bool),
      c!("two_phase_at", PgLsn, null),
      c!("inactive_since", TimestampTz, null),
      c!("conflicting", Bool),
      c!("invalidation_reason", Text, null),
      c!("failover", Bool),
      c!("synced", Bool),
      c!("slotsync_skip_reason", Text, null),
    ]
  ),
  rel!(
    2224,
    PG_CATALOG,
    "pg_sequence",
    Table,
    RelSource::Catalog(CatalogKind::Sequence),
    [
      c!("seqrelid", Oid),
      c!("seqtypid", Oid),
      c!("seqstart", Int8),
      c!("seqincrement", Int8),
      c!("seqmax", Int8),
      c!("seqmin", Int8),
      c!("seqcache", Int8),
      c!("seqcycle", Bool),
    ]
  ),
  rel!(
    9221,
    PG_CATALOG,
    "pg_sequences",
    View,
    RelSource::Catalog(CatalogKind::SequenceView),
    [
      c!("schemaname", Name),
      c!("sequencename", Name),
      c!("sequenceowner", Name),
      c!("data_type", Regtype),
      c!("start_value", Int8),
      c!("min_value", Int8),
      c!("max_value", Int8),
      c!("increment_by", Int8),
      c!("cycle", Bool),
      c!("cache_size", Int8),
      c!("last_value", Int8, null),
    ]
  ),
  rel!(
    9227,
    PG_CATALOG,
    "pg_views",
    View,
    RelSource::Catalog(CatalogKind::View),
    [
      c!("schemaname", Name),
      c!("viewname", Name),
      c!("viewowner", Name),
      c!("definition", Text),
    ]
  ),
  rel!(
    9228,
    PG_CATALOG,
    "pg_matviews",
    View,
    RelSource::Catalog(CatalogKind::MatView),
    [
      c!("schemaname", Name),
      c!("matviewname", Name),
      c!("matviewowner", Name),
      c!("tablespace", Name, null),
      c!("hasindexes", Bool),
      c!("ispopulated", Bool),
      c!("definition", Text),
    ]
  ),
  rel!(
    9226,
    PG_CATALOG,
    "pg_tables",
    View,
    RelSource::Catalog(CatalogKind::TableView),
    [
      c!("schemaname", Name),
      c!("tablename", Name),
      c!("tableowner", Name),
      c!("tablespace", Name, null),
      c!("hasindexes", Bool),
      c!("hasrules", Bool),
      c!("hastriggers", Bool),
      c!("rowsecurity", Bool),
    ]
  ),
  rel!(
    3394,
    PG_CATALOG,
    "pg_trigger",
    Table,
    RelSource::Catalog(CatalogKind::Trigger),
    [
      c!("oid", Oid),
      c!("tgrelid", Oid),
      c!("tgparentid", Oid),
      c!("tgname", Name),
      c!("tgfoid", Oid),
      c!("tgtype", Int2),
      c!("tgenabled", Char),
      c!("tgisinternal", Bool),
      c!("tgconstrrelid", Oid),
      c!("tgconstrindid", Oid),
      c!("tgconstraint", Oid),
      c!("tgdeferrable", Bool),
      c!("tginitdeferred", Bool),
      c!("tgnargs", Int2),
      c!("tgattr", Int2Vector),
      c!("tgargs", Bytea),
      c!("tgqual", PgNodeTree, null),
      c!("tgoldtable", Name, null),
      c!("tgnewtable", Name, null),
    ]
  ),
  rel!(
    3256,
    PG_CATALOG,
    "pg_policy",
    Table,
    RelSource::Catalog(CatalogKind::Policy),
    [
      c!("oid", Oid),
      c!("polname", Name),
      c!("polrelid", Oid),
      c!("polcmd", Char),
      c!("polpermissive", Bool),
      c!("polroles", OidVector),
      c!("polqual", PgNodeTree, null),
      c!("polwithcheck", PgNodeTree, null),
    ]
  ),
  rel!(
    9222,
    PG_CATALOG,
    "pg_policies",
    View,
    RelSource::Catalog(CatalogKind::PolicyView),
    [
      c!("schemaname", Name),
      c!("tablename", Name),
      c!("policyname", Name),
      c!("permissive", Text),
      c!("roles", Text),
      c!("cmd", Text),
      c!("qual", Text, null),
      c!("with_check", Text, null),
    ]
  ),
  rel!(
    2618,
    PG_CATALOG,
    "pg_rewrite",
    Table,
    RelSource::Catalog(CatalogKind::Rewrite),
    [
      c!("oid", Oid),
      c!("rulename", Name),
      c!("ev_class", Oid),
      c!("ev_type", Char),
      c!("ev_enabled", Char),
      c!("is_instead", Bool),
      c!("ev_qual", PgNodeTree, null),
      c!("ev_action", PgNodeTree, null),
    ]
  ),
  rel!(
    3403,
    PG_CATALOG,
    "pg_settings",
    View,
    RelSource::Catalog(CatalogKind::SettingView),
    [
      c!("name", Text),
      c!("setting", Text),
      c!("unit", Text, null),
      c!("category", Text),
      c!("short_desc", Text),
      c!("extra_desc", Text, null),
      c!("context", Text),
      c!("vartype", Text),
      c!("source", Text),
      c!("min_val", Text, null),
      c!("max_val", Text, null),
      c!("enumvals", Text, null),
      c!("boot_val", Text),
      c!("reset_val", Text),
      c!("sourcefile", Text, null),
      c!("sourceline", Int4, null),
      c!("pending_restart", Bool),
    ]
  ),
  rel!(
    2609,
    PG_CATALOG,
    "pg_description",
    Table,
    RelSource::Catalog(CatalogKind::Description),
    [
      c!("objoid", Oid),
      c!("classoid", Oid),
      c!("objsubid", Int4),
      c!("description", Text),
    ]
  ),
  rel!(
    2396,
    PG_CATALOG,
    "pg_shdescription",
    Table,
    RelSource::Catalog(CatalogKind::ShDescription),
    [
      c!("objoid", Oid),
      c!("classoid", Oid),
      c!("description", Text),
    ]
  ),
  rel!(
    2608,
    PG_CATALOG,
    "pg_depend",
    Table,
    RelSource::Catalog(CatalogKind::Depend),
    [
      c!("classid", Oid),
      c!("objid", Oid),
      c!("objsubid", Int4),
      c!("refclassid", Oid),
      c!("refobjid", Oid),
      c!("refobjsubid", Int4),
      c!("deptype", Char),
    ]
  ),
  rel!(
    1214,
    PG_CATALOG,
    "pg_shdepend",
    Table,
    RelSource::Catalog(CatalogKind::ShDepend),
    [
      c!("dbid", Oid),
      c!("classid", Oid),
      c!("objid", Oid),
      c!("objsubid", Int4),
      c!("refclassid", Oid),
      c!("refobjid", Oid),
      c!("deptype", Char),
    ]
  ),
  rel!(
    3500,
    PG_CATALOG,
    "pg_enum",
    Table,
    RelSource::Catalog(CatalogKind::Enum),
    [
      c!("oid", Oid),
      c!("enumtypid", Oid),
      c!("enumsortorder", Float4),
      c!("enumlabel", Name),
    ]
  ),
  rel!(
    3541,
    PG_CATALOG,
    "pg_range",
    Table,
    RelSource::Catalog(CatalogKind::Range),
    [
      c!("rngtypid", Oid),
      c!("rngsubtype", Oid),
      c!("rngmultitypid", Oid),
      c!("rngcollation", Oid),
      c!("rngsubopc", Oid),
      c!("rngcanonical", Regproc),
      c!("rngsubdiff", Regproc),
    ]
  ),
  rel!(
    2607,
    PG_CATALOG,
    "pg_conversion",
    Table,
    RelSource::Catalog(CatalogKind::Conversion),
    [
      c!("oid", Oid),
      c!("conname", Name),
      c!("connamespace", Oid),
      c!("conowner", Oid),
      c!("conforencoding", Int4),
      c!("contoencoding", Int4),
      c!("conproc", Regproc),
      c!("condefault", Bool),
    ]
  ),
  rel!(
    3466,
    PG_CATALOG,
    "pg_event_trigger",
    Table,
    RelSource::Catalog(CatalogKind::EventTrigger),
    [
      c!("oid", Oid),
      c!("evtname", Name),
      c!("evtevent", Name),
      c!("evtowner", Oid),
      c!("evtfoid", Oid),
      c!("evtenabled", Char),
      c!("evttags", Text, null),
    ]
  ),
  rel!(
    826,
    PG_CATALOG,
    "pg_default_acl",
    Table,
    RelSource::Catalog(CatalogKind::DefaultAcl),
    [
      c!("oid", Oid),
      c!("defaclrole", Oid),
      c!("defaclnamespace", Oid),
      c!("defaclobjtype", Char),
      c!("defaclacl", Text),
    ]
  ),
  rel!(
    3596,
    PG_CATALOG,
    "pg_seclabel",
    Table,
    RelSource::Catalog(CatalogKind::SecLabel),
    [
      c!("objoid", Oid),
      c!("classoid", Oid),
      c!("objsubid", Int4),
      c!("provider", Text),
      c!("label", Text),
    ]
  ),
  rel!(
    9223,
    PG_CATALOG,
    "pg_seclabels",
    View,
    RelSource::Catalog(CatalogKind::SecLabelView),
    [
      c!("objoid", Oid),
      c!("classoid", Oid),
      c!("objsubid", Int4),
      c!("objtype", Text),
      c!("objnamespace", Oid),
      c!("objname", Text),
      c!("provider", Text),
      c!("label", Text),
    ]
  ),
  rel!(
    3592,
    PG_CATALOG,
    "pg_shseclabel",
    Table,
    RelSource::Catalog(CatalogKind::ShSecLabel),
    [
      c!("objoid", Oid),
      c!("classoid", Oid),
      c!("provider", Text),
      c!("label", Text),
    ]
  ),
  rel!(
    2964,
    PG_CATALOG,
    "pg_db_role_setting",
    Table,
    RelSource::Catalog(CatalogKind::DbRoleSetting),
    [
      c!("setdatabase", Oid),
      c!("setrole", Oid),
      c!("setconfig", Text, null),
    ]
  ),
  rel!(
    3079,
    PG_CATALOG,
    "pg_extension",
    Table,
    RelSource::Catalog(CatalogKind::Extension),
    [
      c!("oid", Oid),
      c!("extname", Name),
      c!("extowner", Oid),
      c!("extnamespace", Oid),
      c!("extrelocatable", Bool),
      c!("extversion", Text),
      c!("extconfig", Text, null),
      c!("extcondition", Text, null),
    ]
  ),
  rel!(
    9224,
    PG_CATALOG,
    "pg_available_extensions",
    View,
    RelSource::Catalog(CatalogKind::AvailableExtensionView),
    [
      c!("name", Name),
      c!("default_version", Text, null),
      c!("installed_version", Text, null),
      c!("comment", Text, null),
    ]
  ),
  rel!(
    9225,
    PG_CATALOG,
    "pg_stats",
    View,
    RelSource::Catalog(CatalogKind::StatView),
    [
      c!("schemaname", Name),
      c!("tablename", Name),
      c!("attname", Name),
      c!("inherited", Bool),
      c!("null_frac", Float4),
      c!("avg_width", Int4),
      c!("n_distinct", Float4),
      c!("most_common_vals", Text, null),
      c!("most_common_freqs", Text, null),
      c!("histogram_bounds", Text, null),
      c!("correlation", Float4),
      c!("most_common_elems", Text, null),
      c!("most_common_elem_freqs", Text, null),
      c!("elem_count_histogram", Text, null),
    ]
  ),
  rel!(
    1200,
    PG_CATALOG,
    "pg_locks",
    View,
    RelSource::Catalog(CatalogKind::LockView),
    [
      c!("locktype", Text),
      c!("database", Oid, null),
      c!("relation", Oid, null),
      c!("page", Int4, null),
      c!("tuple", Int2, null),
      c!("virtualxid", Text, null),
      c!("transactionid", Xid, null),
      c!("classid", Oid, null),
      c!("objid", Oid, null),
      c!("objsubid", Int2, null),
      c!("virtualtransaction", Text),
      c!("pid", Int4, null),
      c!("mode", Text),
      c!("granted", Bool),
      c!("fastpath", Bool),
      c!("waitstart", TimestampTz, null),
    ]
  ),
  rel!(
    1179,
    PG_CATALOG,
    "pg_prepared_xacts",
    View,
    RelSource::Catalog(CatalogKind::PreparedXactView),
    [
      c!("transaction", Xid),
      c!("gid", Text),
      c!("prepared", TimestampTz),
      c!("owner", Name),
      c!("database", Name),
    ]
  ),
  rel!(
    2328,
    PG_CATALOG,
    "pg_foreign_data_wrapper",
    Table,
    RelSource::Catalog(CatalogKind::ForeignDataWrapper),
    [
      c!("oid", Oid),
      c!("fdwname", Name),
      c!("fdwowner", Oid),
      c!("fdwhandler", Oid),
      c!("fdwvalidator", Oid),
      c!("fdwacl", Text, null),
      c!("fdwoptions", Text, null),
    ]
  ),
  rel!(
    1417,
    PG_CATALOG,
    "pg_foreign_server",
    Table,
    RelSource::Catalog(CatalogKind::ForeignServer),
    [
      c!("oid", Oid),
      c!("srvname", Name),
      c!("srvowner", Oid),
      c!("srvfdw", Oid),
      c!("srvtype", Text, null),
      c!("srvversion", Text, null),
      c!("srvacl", Text, null),
      c!("srvoptions", Text, null),
    ]
  ),
  rel!(
    3119,
    PG_CATALOG,
    "pg_foreign_table",
    Table,
    RelSource::Catalog(CatalogKind::ForeignTable),
    [
      c!("ftrelid", Oid),
      c!("ftserver", Oid),
      c!("ftoptions", Text, null),
    ]
  ),
  rel!(
    1418,
    PG_CATALOG,
    "pg_user_mapping",
    Table,
    RelSource::Catalog(CatalogKind::UserMapping),
    [
      c!("oid", Oid),
      c!("umuser", Oid),
      c!("umserver", Oid),
      c!("umoptions", Text, null),
    ]
  ),
  rel!(
    3602,
    PG_CATALOG,
    "pg_ts_config",
    Table,
    RelSource::Catalog(CatalogKind::TsConfig),
    [
      c!("oid", Oid),
      c!("cfgname", Name),
      c!("cfgnamespace", Oid),
      c!("cfgowner", Oid),
      c!("cfgparser", Oid),
    ]
  ),
  rel!(
    3600,
    PG_CATALOG,
    "pg_ts_dict",
    Table,
    RelSource::Catalog(CatalogKind::TsDict),
    [
      c!("oid", Oid),
      c!("dictname", Name),
      c!("dictnamespace", Oid),
      c!("dictowner", Oid),
      c!("dicttemplate", Oid),
      c!("dictinitoption", Text, null),
    ]
  ),
  rel!(
    3601,
    PG_CATALOG,
    "pg_ts_parser",
    Table,
    RelSource::Catalog(CatalogKind::TsParser),
    [
      c!("oid", Oid),
      c!("prsname", Name),
      c!("prsnamespace", Oid),
      c!("prsstart", Regproc),
      c!("prstoken", Regproc),
      c!("prsend", Regproc),
      c!("prsheadline", Regproc),
      c!("prslextype", Regproc),
    ]
  ),
  rel!(
    3603,
    PG_CATALOG,
    "pg_ts_template",
    Table,
    RelSource::Catalog(CatalogKind::TsTemplate),
    [
      c!("oid", Oid),
      c!("tmplname", Name),
      c!("tmplnamespace", Oid),
      c!("tmplinit", Regproc),
      c!("tmpllexize", Regproc),
    ]
  ),
  rel!(
    9200,
    PG_CATALOG,
    "pg_stat_activity",
    View,
    RelSource::Catalog(CatalogKind::Activity),
    [
      c!("datid", Oid, null),
      c!("datname", Name, null),
      c!("pid", Int4),
      c!("leader_pid", Int4, null),
      c!("usesysid", Oid, null),
      c!("usename", Name, null),
      c!("application_name", Text),
      c!("client_addr", Inet, null),
      c!("client_hostname", Text, null),
      c!("client_port", Int4, null),
      c!("backend_start", TimestampTz, null),
      c!("xact_start", TimestampTz, null),
      c!("query_start", TimestampTz, null),
      c!("state_change", TimestampTz, null),
      c!("wait_event_type", Text, null),
      c!("wait_event", Text, null),
      c!("state", Text, null),
      c!("backend_xid", Xid, null),
      c!("backend_xmin", Xid, null),
      c!("query_id", Int8, null),
      c!("query", Text),
      c!("backend_type", Text),
    ]
  ),
  rel!(
    1130,
    PG_CATALOG,
    "pg_stat_gssapi",
    View,
    RelSource::Catalog(CatalogKind::StatGssapi),
    [
      c!("pid", Int4),
      c!("gss_authenticated", Bool),
      c!("principal", Text, null),
      c!("encrypted", Bool),
      c!("credentials_delegated", Bool),
    ]
  ),
  rel!(
    1131,
    PG_CATALOG,
    "pg_stat_ssl",
    View,
    RelSource::Catalog(CatalogKind::StatSsl),
    [
      c!("pid", Int4),
      c!("ssl", Bool),
      c!("version", Text, null),
      c!("cipher", Text, null),
      c!("bits", Int4, null),
      c!("client_dn", Text, null),
      c!("client_serial", Numeric, null),
      c!("issuer_dn", Text, null),
    ]
  ),
  rel!(
    9201,
    PG_CATALOG,
    "pg_stat_database",
    View,
    RelSource::Catalog(CatalogKind::StatDatabase),
    [
      c!("datid", Oid, null),
      c!("datname", Name, null),
      c!("numbackends", Int4),
      c!("xact_commit", Int8),
      c!("xact_rollback", Int8),
      c!("blks_read", Int8),
      c!("blks_hit", Int8),
      c!("tup_returned", Int8),
      c!("tup_fetched", Int8),
      c!("tup_inserted", Int8),
      c!("tup_updated", Int8),
      c!("tup_deleted", Int8),
      c!("conflicts", Int8),
      c!("temp_files", Int8),
      c!("temp_bytes", Int8),
      c!("deadlocks", Int8),
      c!("checksum_failures", Int8, null),
      c!("checksum_last_failure", TimestampTz, null),
      c!("blk_read_time", Float8),
      c!("blk_write_time", Float8),
      c!("session_time", Float8),
      c!("active_time", Float8),
      c!("idle_in_transaction_time", Float8),
      c!("sessions", Int8),
      c!("sessions_abandoned", Int8),
      c!("sessions_fatal", Int8),
      c!("sessions_killed", Int8),
      c!("stats_reset", TimestampTz, null),
    ]
  ),
  rel!(
    9202,
    PG_CATALOG,
    "pg_stat_all_tables",
    View,
    RelSource::Catalog(CatalogKind::StatAllTable),
    [
      c!("relid", Oid),
      c!("schemaname", Name),
      c!("relname", Name),
      c!("seq_scan", Int8),
      c!("last_seq_scan", TimestampTz, null),
      c!("seq_tup_read", Int8),
      c!("idx_scan", Int8),
      c!("last_idx_scan", TimestampTz, null),
      c!("idx_tup_fetch", Int8),
      c!("n_tup_ins", Int8),
      c!("n_tup_upd", Int8),
      c!("n_tup_del", Int8),
      c!("n_tup_hot_upd", Int8),
      c!("n_tup_newpage_upd", Int8),
      c!("n_live_tup", Int8),
      c!("n_dead_tup", Int8),
      c!("n_mod_since_analyze", Int8),
      c!("n_ins_since_vacuum", Int8),
      c!("last_vacuum", TimestampTz, null),
      c!("last_autovacuum", TimestampTz, null),
      c!("last_analyze", TimestampTz, null),
      c!("last_autoanalyze", TimestampTz, null),
      c!("vacuum_count", Int8),
      c!("autovacuum_count", Int8),
      c!("analyze_count", Int8),
      c!("autoanalyze_count", Int8),
    ]
  ),
  rel!(
    9203,
    PG_CATALOG,
    "pg_stat_user_tables",
    View,
    RelSource::Catalog(CatalogKind::StatUserTable),
    [
      c!("relid", Oid),
      c!("schemaname", Name),
      c!("relname", Name),
      c!("seq_scan", Int8),
      c!("last_seq_scan", TimestampTz, null),
      c!("seq_tup_read", Int8),
      c!("idx_scan", Int8),
      c!("last_idx_scan", TimestampTz, null),
      c!("idx_tup_fetch", Int8),
      c!("n_tup_ins", Int8),
      c!("n_tup_upd", Int8),
      c!("n_tup_del", Int8),
      c!("n_tup_hot_upd", Int8),
      c!("n_tup_newpage_upd", Int8),
      c!("n_live_tup", Int8),
      c!("n_dead_tup", Int8),
      c!("n_mod_since_analyze", Int8),
      c!("n_ins_since_vacuum", Int8),
      c!("last_vacuum", TimestampTz, null),
      c!("last_autovacuum", TimestampTz, null),
      c!("last_analyze", TimestampTz, null),
      c!("last_autoanalyze", TimestampTz, null),
      c!("vacuum_count", Int8),
      c!("autovacuum_count", Int8),
      c!("analyze_count", Int8),
      c!("autoanalyze_count", Int8),
    ]
  ),
  rel!(
    9204,
    PG_CATALOG,
    "pg_statio_all_tables",
    View,
    RelSource::Catalog(CatalogKind::StatioAllTable),
    [
      c!("relid", Oid),
      c!("schemaname", Name),
      c!("relname", Name),
      c!("heap_blks_read", Int8),
      c!("heap_blks_hit", Int8),
      c!("idx_blks_read", Int8),
      c!("idx_blks_hit", Int8),
      c!("toast_blks_read", Int8),
      c!("toast_blks_hit", Int8),
      c!("tidx_blks_read", Int8),
      c!("tidx_blks_hit", Int8),
    ]
  ),
  rel!(
    9205,
    PG_CATALOG,
    "pg_stat_all_indexes",
    View,
    RelSource::Catalog(CatalogKind::StatAllIndex),
    [
      c!("relid", Oid),
      c!("indexrelid", Oid),
      c!("schemaname", Name),
      c!("relname", Name),
      c!("indexrelname", Name),
      c!("idx_scan", Int8),
      c!("last_idx_scan", TimestampTz, null),
      c!("idx_tup_read", Int8),
      c!("idx_tup_fetch", Int8),
    ]
  ),
  rel!(
    9206,
    PG_CATALOG,
    "pg_statio_all_indexes",
    View,
    RelSource::Catalog(CatalogKind::StatioAllIndex),
    [
      c!("relid", Oid),
      c!("indexrelid", Oid),
      c!("schemaname", Name),
      c!("relname", Name),
      c!("indexrelname", Name),
      c!("idx_blks_read", Int8),
      c!("idx_blks_hit", Int8),
    ]
  ),
  rel!(
    9207,
    PG_CATALOG,
    "pg_statio_all_sequences",
    View,
    RelSource::Catalog(CatalogKind::StatioAllSequence),
    [
      c!("relid", Oid),
      c!("schemaname", Name),
      c!("relname", Name),
      c!("blks_read", Int8),
      c!("blks_hit", Int8),
    ]
  ),
  rel!(
    9208,
    PG_CATALOG,
    "pg_stat_replication",
    View,
    RelSource::Catalog(CatalogKind::StatReplication),
    [
      c!("pid", Int4),
      c!("usesysid", Oid),
      c!("usename", Name),
      c!("application_name", Text),
      c!("client_addr", Inet, null),
      c!("client_hostname", Text, null),
      c!("client_port", Int4, null),
      c!("backend_start", TimestampTz),
      c!("backend_xmin", Xid, null),
      c!("state", Text),
      c!("sent_lsn", PgLsn, null),
      c!("write_lsn", PgLsn, null),
      c!("flush_lsn", PgLsn, null),
      c!("replay_lsn", PgLsn, null),
      c!("write_lag", Interval, null),
      c!("flush_lag", Interval, null),
      c!("replay_lag", Interval, null),
      c!("sync_priority", Int4),
      c!("sync_state", Text),
      c!("reply_time", TimestampTz, null),
    ]
  ),
  rel!(
    9209,
    PG_CATALOG,
    "pg_stat_subscription",
    View,
    RelSource::Catalog(CatalogKind::StatSubscription),
    [
      c!("subid", Oid),
      c!("subname", Name),
      c!("worker_type", Text),
      c!("pid", Int4),
      c!("leader_pid", Int4, null),
      c!("relid", Oid, null),
      c!("received_lsn", PgLsn, null),
      c!("last_msg_send_time", TimestampTz, null),
      c!("last_msg_receipt_time", TimestampTz, null),
      c!("latest_end_lsn", PgLsn, null),
      c!("latest_end_time", TimestampTz, null),
    ]
  ),
  rel!(
    6238,
    PG_CATALOG,
    "pg_stat_subscription_stats",
    View,
    RelSource::Catalog(CatalogKind::StatSubscriptionStats),
    [
      c!("subid", Oid),
      c!("subname", Name),
      c!("apply_error_count", Int8),
      c!("sync_error_count", Int8),
      c!("confl_insert_exists", Int8),
      c!("confl_update_origin_differs", Int8),
      c!("confl_update_exists", Int8),
      c!("confl_update_deleted", Int8),
      c!("confl_delete_origin_differs", Int8),
      c!("confl_delete_exists", Int8),
      c!("confl_multiple_unique_conflicts", Int8),
      c!("stats_reset", TimestampTz, null),
    ]
  ),
  rel!(
    1247,
    PG_CATALOG,
    "pg_type",
    Table,
    RelSource::Dictionary(DictKind::Type),
    [
      c!("oid", Oid),
      c!("typname", Name),
      c!("typnamespace", Oid),
      c!("typowner", Oid),
      c!("typlen", Int2),
      c!("typbyval", Bool),
      c!("typtype", Char),
      c!("typcategory", Char),
      c!("typispreferred", Bool),
      c!("typisdefined", Bool),
      c!("typdelim", Char),
      c!("typrelid", Oid),
      c!("typelem", Oid),
      c!("typarray", Oid),
      c!("typinput", Regproc),
      c!("typoutput", Regproc),
      c!("typreceive", Regproc),
      c!("typsend", Regproc),
      c!("typmodin", Regproc),
      c!("typmodout", Regproc),
      c!("typanalyze", Regproc),
      c!("typalign", Char),
      c!("typstorage", Char),
      c!("typnotnull", Bool),
      c!("typbasetype", Oid),
      c!("typtypmod", Int4),
      c!("typndims", Int4),
      c!("typcollation", Oid),
      c!("typdefaultbin", PgNodeTree, null),
      c!("typdefault", Text, null),
      c!("typacl", Text, null),
    ]
  ),
  rel!(
    2617,
    PG_CATALOG,
    "pg_operator",
    Table,
    RelSource::Dictionary(DictKind::Operator),
    [
      c!("oid", Oid),
      c!("oprname", Name),
      c!("oprnamespace", Oid),
      c!("oprowner", Oid),
      c!("oprkind", Char),
      c!("oprcanmerge", Bool),
      c!("oprcanhash", Bool),
      c!("oprleft", Oid),
      c!("oprright", Oid),
      c!("oprresult", Oid),
      c!("oprcom", Oid),
      c!("oprnegate", Oid),
      c!("oprcode", Regproc),
      c!("oprrest", Regproc),
      c!("oprjoin", Regproc),
    ]
  ),
  rel!(
    1255,
    PG_CATALOG,
    "pg_proc",
    Table,
    RelSource::Dictionary(DictKind::Proc),
    [
      c!("oid", Oid),
      c!("proname", Name),
      c!("pronamespace", Oid),
      c!("proowner", Oid),
      c!("prolang", Oid),
      c!("procost", Float4),
      c!("prorows", Float4),
      c!("provariadic", Oid),
      c!("prosupport", Regproc),
      c!("prokind", Char),
      c!("prosecdef", Bool),
      c!("proleakproof", Bool),
      c!("proisstrict", Bool),
      c!("proretset", Bool),
      c!("provolatile", Char),
      c!("proparallel", Char),
      c!("pronargs", Int2),
      c!("pronargdefaults", Int2),
      c!("prorettype", Oid),
      c!("proargtypes", OidVector),
      c!("proallargtypes", Text, null),
      c!("proargmodes", Text, null),
      c!("proargnames", Text, null),
      c!("proargdefaults", PgNodeTree, null),
      c!("protrftypes", Text, null),
      c!("prosrc", Text),
      c!("probin", Text, null),
      c!("prosqlbody", PgNodeTree, null),
      c!("proconfig", Text, null),
      c!("proacl", Text, null),
    ]
  ),
  rel!(
    2601,
    PG_CATALOG,
    "pg_am",
    Table,
    RelSource::Dictionary(DictKind::Am),
    [
      c!("oid", Oid),
      c!("amname", Name),
      c!("amhandler", Regproc),
      c!("amtype", Char),
    ]
  ),
  rel!(
    2605,
    PG_CATALOG,
    "pg_cast",
    Table,
    RelSource::Dictionary(DictKind::Cast),
    [
      c!("oid", Oid),
      c!("castsource", Oid),
      c!("casttarget", Oid),
      c!("castfunc", Oid),
      c!("castcontext", Char),
      c!("castmethod", Char),
    ]
  ),
  rel!(
    2612,
    PG_CATALOG,
    "pg_language",
    Table,
    RelSource::Dictionary(DictKind::Language),
    [
      c!("oid", Oid),
      c!("lanname", Name),
      c!("lanowner", Oid),
      c!("lanispl", Bool),
      c!("lanpltrusted", Bool),
      c!("lanplcallfoid", Oid),
      c!("laninline", Oid),
      c!("lanvalidator", Oid),
      c!("lanacl", Text, null),
    ]
  ),
  rel!(
    3456,
    PG_CATALOG,
    "pg_collation",
    Table,
    RelSource::Dictionary(DictKind::Collation),
    [
      c!("oid", Oid),
      c!("collname", Name),
      c!("collnamespace", Oid),
      c!("collowner", Oid),
      c!("collprovider", Char),
      c!("collisdeterministic", Bool),
      c!("collencoding", Int4),
      c!("collcollate", Text, null),
      c!("collctype", Text, null),
      c!("colllocale", Text, null),
      c!("collicurules", Text, null),
      c!("collversion", Text, null),
    ]
  ),
  rel!(
    1213,
    PG_CATALOG,
    "pg_tablespace",
    Table,
    RelSource::Dictionary(DictKind::TableSpace),
    [
      c!("oid", Oid),
      c!("spcname", Name),
      c!("spcowner", Oid),
      c!("spcacl", Text, null),
      c!("spcoptions", Text, null),
    ]
  ),
  rel!(
    2600,
    PG_CATALOG,
    "pg_aggregate",
    Table,
    RelSource::Dictionary(DictKind::Aggregate),
    [
      c!("aggfnoid", Regproc),
      c!("aggkind", Char),
      c!("aggnumdirectargs", Int2),
      c!("aggtransfn", Regproc),
      c!("aggfinalfn", Regproc),
      c!("aggcombinefn", Regproc),
      c!("aggserialfn", Regproc),
      c!("aggdeserialfn", Regproc),
      c!("aggmtransfn", Regproc),
      c!("aggminvtransfn", Regproc),
      c!("aggmfinalfn", Regproc),
      c!("aggfinalextra", Bool),
      c!("aggmfinalextra", Bool),
      c!("aggfinalmodify", Char),
      c!("aggmfinalmodify", Char),
      c!("aggsortop", Oid),
      c!("aggtranstype", Oid),
      c!("aggtransspace", Int4),
      c!("aggmtranstype", Oid),
      c!("aggmtransspace", Int4),
      c!("agginitval", Text, null),
      c!("aggminitval", Text, null),
    ]
  ),
  rel!(
    2616,
    PG_CATALOG,
    "pg_opclass",
    Table,
    RelSource::Dictionary(DictKind::Opclass),
    [
      c!("oid", Oid),
      c!("opcmethod", Oid),
      c!("opcname", Name),
      c!("opcnamespace", Oid),
      c!("opcowner", Oid),
      c!("opcfamily", Oid),
      c!("opcintype", Oid),
      c!("opcdefault", Bool),
      c!("opckeytype", Oid),
    ]
  ),
  rel!(
    2753,
    PG_CATALOG,
    "pg_opfamily",
    Table,
    RelSource::Dictionary(DictKind::Opfamily),
    [
      c!("oid", Oid),
      c!("opfmethod", Oid),
      c!("opfname", Name),
      c!("opfnamespace", Oid),
      c!("opfowner", Oid),
    ]
  ),
  rel!(
    2602,
    PG_CATALOG,
    "pg_amop",
    Table,
    RelSource::Dictionary(DictKind::Amop),
    [
      c!("oid", Oid),
      c!("amopfamily", Oid),
      c!("amoplefttype", Oid),
      c!("amoprighttype", Oid),
      c!("amopstrategy", Int2),
      c!("amoppurpose", Char),
      c!("amopopr", Oid),
      c!("amopmethod", Oid),
      c!("amopsortfamily", Oid),
    ]
  ),
  rel!(
    2603,
    PG_CATALOG,
    "pg_amproc",
    Table,
    RelSource::Dictionary(DictKind::Amproc),
    [
      c!("oid", Oid),
      c!("amprocfamily", Oid),
      c!("amproclefttype", Oid),
      c!("amprocrighttype", Oid),
      c!("amprocnum", Int2),
      c!("amproc", Regproc),
    ]
  ),
  // information_schema
  rel!(
    9101,
    INFORMATION_SCHEMA,
    "tables",
    View,
    RelSource::Information(InfoKind::Table),
    [
      c!("table_catalog", Name),
      c!("table_schema", Name),
      c!("table_name", Name),
      c!("table_type", Text),
      c!("self_referencing_column_name", Name, null),
      c!("reference_generation", Text, null),
      c!("user_defined_type_catalog", Name, null),
      c!("user_defined_type_schema", Name, null),
      c!("user_defined_type_name", Name, null),
      c!("is_insertable_into", Text),
      c!("is_typed", Text),
      c!("commit_action", Text, null),
    ]
  ),
  rel!(
    9102,
    INFORMATION_SCHEMA,
    "columns",
    View,
    RelSource::Information(InfoKind::Column),
    [
      c!("table_catalog", Name),
      c!("table_schema", Name),
      c!("table_name", Name),
      c!("column_name", Name),
      c!("ordinal_position", Int4),
      c!("column_default", Text, null),
      c!("is_nullable", Text),
      c!("data_type", Text),
      c!("character_maximum_length", Int4, null),
      c!("character_octet_length", Int4, null),
      c!("numeric_precision", Int4, null),
      c!("numeric_precision_radix", Int4, null),
      c!("numeric_scale", Int4, null),
      c!("datetime_precision", Int4, null),
      c!("interval_type", Text, null),
      c!("interval_precision", Int4, null),
      c!("character_set_catalog", Name, null),
      c!("character_set_schema", Name, null),
      c!("character_set_name", Name, null),
      c!("collation_catalog", Name, null),
      c!("collation_schema", Name, null),
      c!("collation_name", Name, null),
      c!("domain_catalog", Name, null),
      c!("domain_schema", Name, null),
      c!("domain_name", Name, null),
      c!("udt_catalog", Name),
      c!("udt_schema", Name),
      c!("udt_name", Name),
      c!("scope_catalog", Name, null),
      c!("scope_schema", Name, null),
      c!("scope_name", Name, null),
      c!("maximum_cardinality", Int4, null),
      c!("dtd_identifier", Text),
      c!("is_self_referencing", Text),
      c!("is_identity", Text),
      c!("identity_generation", Text, null),
      c!("identity_start", Text, null),
      c!("identity_increment", Text, null),
      c!("identity_maximum", Text, null),
      c!("identity_minimum", Text, null),
      c!("identity_cycle", Text, null),
      c!("is_generated", Text),
      c!("generation_expression", Text, null),
      c!("is_updatable", Text),
    ]
  ),
  rel!(
    9104,
    INFORMATION_SCHEMA,
    "views",
    View,
    RelSource::Information(InfoKind::View),
    [
      c!("table_catalog", Name),
      c!("table_schema", Name),
      c!("table_name", Name),
      c!("view_definition", Text),
      c!("check_option", Text),
      c!("is_updatable", Text),
      c!("is_insertable_into", Text),
      c!("is_trigger_updatable", Text),
      c!("is_trigger_deletable", Text),
      c!("is_trigger_insertable_into", Text),
    ]
  ),
  rel!(
    9103,
    INFORMATION_SCHEMA,
    "schemata",
    View,
    RelSource::Information(InfoKind::Schema),
    [
      c!("catalog_name", Name),
      c!("schema_name", Name),
      c!("schema_owner", Name),
      c!("default_character_set_catalog", Name, null),
      c!("default_character_set_schema", Name, null),
      c!("default_character_set_name", Name, null),
      c!("sql_path", Text, null),
    ]
  ),
  rel!(
    9105,
    INFORMATION_SCHEMA,
    "table_constraints",
    View,
    RelSource::Information(InfoKind::TableConstraint),
    [
      c!("constraint_catalog", Name),
      c!("constraint_schema", Name),
      c!("constraint_name", Name),
      c!("table_catalog", Name),
      c!("table_schema", Name),
      c!("table_name", Name),
      c!("constraint_type", Text),
      c!("is_deferrable", Text),
      c!("initially_deferred", Text),
      c!("enforced", Text),
    ]
  ),
  rel!(
    9106,
    INFORMATION_SCHEMA,
    "key_column_usage",
    View,
    RelSource::Information(InfoKind::KeyColumnUsage),
    [
      c!("constraint_catalog", Name),
      c!("constraint_schema", Name),
      c!("constraint_name", Name),
      c!("table_catalog", Name),
      c!("table_schema", Name),
      c!("table_name", Name),
      c!("column_name", Name),
      c!("ordinal_position", Int4),
      c!("position_in_unique_constraint", Int4, null),
    ]
  ),
  rel!(
    9107,
    INFORMATION_SCHEMA,
    "referential_constraints",
    View,
    RelSource::Information(InfoKind::ReferentialConstraint),
    [
      c!("constraint_catalog", Name),
      c!("constraint_schema", Name),
      c!("constraint_name", Name),
      c!("unique_constraint_catalog", Name),
      c!("unique_constraint_schema", Name),
      c!("unique_constraint_name", Name),
      c!("match_option", Text),
      c!("update_rule", Text),
      c!("delete_rule", Text),
    ]
  ),
  rel!(
    9108,
    INFORMATION_SCHEMA,
    "check_constraints",
    View,
    RelSource::Information(InfoKind::CheckConstraint),
    [
      c!("constraint_catalog", Name),
      c!("constraint_schema", Name),
      c!("constraint_name", Name),
      c!("check_clause", Text),
    ]
  ),
  rel!(
    9109,
    INFORMATION_SCHEMA,
    "routines",
    View,
    RelSource::Information(InfoKind::Routine),
    [
      c!("specific_catalog", Name),
      c!("specific_schema", Name),
      c!("specific_name", Name),
      c!("routine_catalog", Name),
      c!("routine_schema", Name),
      c!("routine_name", Name),
      c!("routine_type", Text),
      c!("data_type", Text),
      c!("character_maximum_length", Int4, null),
      c!("character_octet_length", Int4, null),
      c!("numeric_precision", Int4, null),
      c!("numeric_precision_radix", Int4, null),
      c!("numeric_scale", Int4, null),
      c!("datetime_precision", Int4, null),
      c!("interval_type", Text, null),
      c!("interval_precision", Int4, null),
      c!("type_udt_catalog", Name, null),
      c!("type_udt_schema", Name, null),
      c!("type_udt_name", Name, null),
      c!("scope_catalog", Name, null),
      c!("scope_schema", Name, null),
      c!("scope_name", Name, null),
      c!("maximum_cardinality", Int4, null),
      c!("dtd_identifier", Text, null),
      c!("routine_body", Text),
      c!("routine_definition", Text, null),
      c!("external_name", Text, null),
      c!("external_language", Text),
      c!("parameter_style", Text),
      c!("is_deterministic", Text),
      c!("sql_data_access", Text),
      c!("is_null_call", Text),
      c!("sql_path", Text, null),
      c!("schema_level_routine", Text),
      c!("max_dynamic_result_sets", Int4, null),
      c!("is_user_defined_cast", Text, null),
      c!("is_implicitly_invocable", Text, null),
      c!("security_type", Text),
      c!("is_result", Text, null),
    ]
  ),
  rel!(
    9110,
    INFORMATION_SCHEMA,
    "parameters",
    View,
    RelSource::Information(InfoKind::Parameter),
    [
      c!("specific_catalog", Name),
      c!("specific_schema", Name),
      c!("specific_name", Name),
      c!("ordinal_position", Int4),
      c!("parameter_mode", Text, null),
      c!("is_result", Text, null),
      c!("as_locator", Text, null),
      c!("parameter_name", Name, null),
      c!("data_type", Text, null),
      c!("character_maximum_length", Int4, null),
      c!("character_octet_length", Int4, null),
      c!("numeric_precision", Int4, null),
      c!("numeric_precision_radix", Int4, null),
      c!("numeric_scale", Int4, null),
      c!("datetime_precision", Int4, null),
      c!("interval_type", Text, null),
      c!("interval_precision", Int4, null),
      c!("udt_catalog", Name, null),
      c!("udt_schema", Name, null),
      c!("udt_name", Name, null),
      c!("scope_catalog", Name, null),
      c!("scope_schema", Name, null),
      c!("scope_name", Name, null),
      c!("maximum_cardinality", Int4, null),
      c!("dtd_identifier", Text, null),
      c!("parameter_default", Text, null),
    ]
  ),
  rel!(
    9111,
    INFORMATION_SCHEMA,
    "triggers",
    View,
    RelSource::Information(InfoKind::Trigger),
    [
      c!("trigger_catalog", Name),
      c!("trigger_schema", Name),
      c!("trigger_name", Name),
      c!("event_manipulation", Text),
      c!("event_object_catalog", Name),
      c!("event_object_schema", Name),
      c!("event_object_table", Name),
      c!("action_order", Int4, null),
      c!("action_condition", Text, null),
      c!("action_statement", Text),
      c!("action_orientation", Text),
      c!("action_timing", Text),
      c!("action_reference_old_table", Name, null),
      c!("action_reference_new_table", Name, null),
      c!("action_reference_old_row", Name, null),
      c!("action_reference_new_row", Name, null),
      c!("created", TimestampTz, null),
    ]
  ),
  rel!(
    9112,
    INFORMATION_SCHEMA,
    "sequences",
    View,
    RelSource::Information(InfoKind::Sequence),
    [
      c!("sequence_catalog", Name),
      c!("sequence_schema", Name),
      c!("sequence_name", Name),
      c!("data_type", Text),
      c!("numeric_precision", Int4),
      c!("numeric_precision_radix", Int4),
      c!("numeric_scale", Int4),
      c!("start_value", Text),
      c!("minimum_value", Text),
      c!("maximum_value", Text),
      c!("increment", Text),
      c!("cycle_option", Text),
    ]
  ),
  rel!(
    9113,
    INFORMATION_SCHEMA,
    "role_table_grants",
    View,
    RelSource::Information(InfoKind::RoleTableGrant),
    [
      c!("grantor", Name),
      c!("grantee", Name),
      c!("table_catalog", Name),
      c!("table_schema", Name),
      c!("table_name", Name),
      c!("privilege_type", Text),
      c!("is_grantable", Text),
      c!("with_hierarchy", Text),
    ]
  ),
  // Billing views
  rel!(
    9001,
    PG_CATALOG,
    "pg_stat_tenant_usage",
    View,
    RelSource::Billing(BillingKind::TenantUsage),
    [
      c!("tenant_id", Int8),
      c!("tenant_name", Name),
      c!("db_cnt", Int8),
      c!("table_cnt", Int8),
      c!("row_cnt", Int8),
      c!("storage_bytes", Int8),
      c!("index_bytes", Int8),
      c!("storage_byte_sec", Numeric),
      c!("cpu_ms", Float8),
      c!("cpu_hours", Float8),
      c!("active_ms", Int8),
      c!("query_cnt", Int8),
      c!("txn_commit_cnt", Int8),
      c!("txn_rollback_cnt", Int8),
      c!("row_read_cnt", Int8),
      c!("row_write_cnt", Int8),
      c!("kv_read_bytes", Int8),
      c!("kv_write_bytes", Int8),
      c!("period_start", TimestampTz),
      c!("period_end", TimestampTz),
    ]
  ),
  rel!(
    9002,
    PG_CATALOG,
    "pg_stat_database_usage",
    View,
    RelSource::Billing(BillingKind::DatabaseUsage),
    [
      c!("tenant_id", Int8),
      c!("db_id", Int8),
      c!("db_name", Name),
      c!("table_cnt", Int8),
      c!("row_cnt", Int8),
      c!("storage_bytes", Int8),
      c!("index_bytes", Int8),
      c!("storage_byte_sec", Numeric),
      c!("cpu_ms", Float8),
      c!("cpu_hours", Float8),
      c!("active_ms", Int8),
      c!("query_cnt", Int8),
      c!("txn_commit_cnt", Int8),
      c!("txn_rollback_cnt", Int8),
      c!("kv_read_bytes", Int8),
      c!("kv_write_bytes", Int8),
      c!("period_start", TimestampTz),
      c!("period_end", TimestampTz),
    ]
  ),
  rel!(
    9003,
    PG_CATALOG,
    "pg_billing_usage_hourly",
    View,
    RelSource::Billing(BillingKind::UsageHourly),
    [
      c!("tenant_id", Int8),
      c!("db_id", Int8),
      c!("bucket_start", TimestampTz),
      c!("storage_byte_sec", Numeric),
      c!("cpu_ms", Float8),
      c!("cpu_hours", Float8),
      c!("row_read_cnt", Int8),
      c!("row_write_cnt", Int8),
      c!("kv_read_bytes", Int8),
      c!("kv_write_bytes", Int8),
      c!("query_cnt", Int8),
      c!("txn_commit_cnt", Int8),
      c!("txn_rollback_cnt", Int8),
    ]
  ),
  rel!(
    9004,
    PG_CATALOG,
    "pg_billing_usage_daily",
    View,
    RelSource::Billing(BillingKind::UsageDaily),
    [
      c!("tenant_id", Int8),
      c!("db_id", Int8),
      c!("bucket_date", Date),
      c!("storage_byte_sec", Numeric),
      c!("cpu_ms", Float8),
      c!("cpu_hours", Float8),
      c!("row_read_cnt", Int8),
      c!("row_write_cnt", Int8),
      c!("kv_read_bytes", Int8),
      c!("kv_write_bytes", Int8),
      c!("query_cnt", Int8),
      c!("txn_commit_cnt", Int8),
      c!("txn_rollback_cnt", Int8),
    ]
  ),
  rel!(
    9005,
    PG_CATALOG,
    "pg_billing_current",
    View,
    RelSource::Billing(BillingKind::Current),
    [
      c!("tenant_id", Int8),
      c!("db_id", Int8),
      c!("period_start", Date),
      c!("storage_bytes", Int8),
      c!("index_bytes", Int8),
      c!("storage_gb_month", Float8),
      c!("storage_gib_month", Float8),
      c!("cpu_ms", Float8),
      c!("cpu_hours", Float8),
      c!("row_write_cnt", Int8),
      c!("query_cnt", Int8),
    ]
  ),
];

/// Looks up a relation by unqualified name, preferring `pg_catalog`.
pub fn relation(name: &str) -> Option<&'static RelationSpec> {
  RELATION_LI
    .iter()
    .find(|rel| rel.name.eq_ignore_ascii_case(name))
}

/// Looks up a relation inside one virtual schema.
pub fn relation_in(schema: &str, name: &str) -> Option<&'static RelationSpec> {
  RELATION_LI
    .iter()
    .find(|rel| rel.schema.eq_ignore_ascii_case(schema) && rel.name.eq_ignore_ascii_case(name))
}

/// Synthetic schema id of `pg_catalog`.
pub const PG_CATALOG_SCHEMA_ID: SchemaId = SchemaId::new(0);
/// Synthetic schema id of `information_schema`.
pub const INFORMATION_SCHEMA_ID: SchemaId = SchemaId::new(u64::MAX);
/// First OID PostgreSQL reserves for user objects.
pub const FIRST_NORMAL_OBJECT_ID: u32 = 16_384;

/// Whether `schema` is a synthesized system schema.
pub fn is_system_schema(schema: &str) -> bool {
  schema.eq_ignore_ascii_case(PG_CATALOG) || schema.eq_ignore_ascii_case(INFORMATION_SCHEMA)
}

/// Synthetic identifier of `schema` when it is a system schema.
pub const fn system_schema_of(schema: &str) -> Option<SchemaId> {
  if eq_ignore_ascii_case_const(schema, PG_CATALOG) {
    Some(PG_CATALOG_SCHEMA_ID)
  } else if eq_ignore_ascii_case_const(schema, INFORMATION_SCHEMA) {
    Some(INFORMATION_SCHEMA_ID)
  } else {
    None
  }
}

/// Whether `id` names a read-only system object.
pub const fn is_readonly_system_id(id: u32) -> bool {
  id < FIRST_NORMAL_OBJECT_ID
}

const fn eq_ignore_ascii_case_const(left: &str, right: &str) -> bool {
  let left = left.as_bytes();
  let right = right.as_bytes();
  if left.len() != right.len() {
    return false;
  }
  let mut index = 0;
  while index < left.len() {
    let a = left[index];
    let b = right[index];
    let a = if a.is_ascii_uppercase() { a + 32 } else { a };
    let b = if b.is_ascii_uppercase() { b + 32 } else { b };
    if a != b {
      return false;
    }
    index += 1;
  }
  true
}

/// Looks up a relation by OID.
pub fn relation_by_oid(oid: u32) -> Option<&'static RelationSpec> {
  RELATION_LI.iter().find(|rel| rel.oid == oid)
}

/// Fixed OID of `pg_stat_tenant_usage`.
pub const BILLING_TENANT_USAGE_OID: u32 = 9001;
/// Fixed OID of `pg_stat_database_usage`.
pub const BILLING_DATABASE_USAGE_OID: u32 = 9002;
/// Fixed OID of `pg_billing_usage_hourly`.
pub const BILLING_USAGE_HOURLY_OID: u32 = 9003;
/// Fixed OID of `pg_billing_usage_daily`.
pub const BILLING_USAGE_DAILY_OID: u32 = 9004;
/// Fixed OID of `pg_billing_current`.
pub const BILLING_CURRENT_OID: u32 = 9005;

/// Whether `oid` names a read-only billing view.
pub fn is_billing_view(oid: u32) -> bool {
  matches!(oid, BILLING_TENANT_USAGE_OID..=BILLING_CURRENT_OID)
}

/// Whether `oid` names a tenant-wide metering view.
pub fn is_tenant_scope_view(oid: u32) -> bool {
  oid == BILLING_TENANT_USAGE_OID
}

/// All relations visible in one virtual schema.
pub fn relation_li_in(schema: &str) -> impl Iterator<Item = &'static RelationSpec> {
  RELATION_LI
    .iter()
    .filter(move |rel| rel.schema.eq_ignore_ascii_case(schema))
}
