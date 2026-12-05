//! Virtual catalog scans: exact PG 19 columns, point lookup and tenant clamp.

use core::cell::Cell;

use anydb_base::{
  ColId, DatabaseId, OwnedDatum, RoleId, RoleScope, SchemaId, SqlType, TableId, TenantId,
  TierPolicy,
};
use anydb_catalog::{ColumnMeta, ConstraintMeta, ReplicaIdentity, TableMeta};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::{SchemaSnapshot, TableSnapshot};
use anydb_sysview::{
  Lookup, MetaSource, OID_START, PublicationMeta, PublicationTableMeta, ReplicationSlotMeta,
  SessionAuth, SnapshotSource, SubscriptionMeta, SysContext, SysPredicate, TriggerMeta,
  UsageCounter, UsageSnapshot, VirtualSysTableScan, relation, relation_in, snapshot_oid_map,
};
use hipstr::LocalHipStr;

trait DatumExt {
  fn as_text(&self) -> Option<&str>;
  fn as_i64(&self) -> Option<i64>;
}

impl DatumExt for OwnedDatum {
  fn as_text(&self) -> Option<&str> {
    match self {
      OwnedDatum::Text(value) => Some(value.as_str()),
      _ => None,
    }
  }

  fn as_i64(&self) -> Option<i64> {
    match self {
      OwnedDatum::Int2(value) => Some(i64::from(*value)),
      OwnedDatum::Int4(value) => Some(i64::from(*value)),
      OwnedDatum::Int8(value) => Some(*value),
      OwnedDatum::Oid(value) => Some(i64::from(*value)),
      _ => None,
    }
  }
}

fn __numeric(value: &str) -> OwnedDatum {
  use anydb_base::SqlDecimal;
  OwnedDatum::Numeric(SqlDecimal::finite(value.parse().expect("numeric")))
}

const DDL: &str = "
  CREATE TABLE public.orders (id bigint NOT NULL, name text, amount numeric(10,2));
  CREATE INDEX orders_name_idx ON public.orders (name);
  CREATE TABLE public.customers (id bigint, email text);
";

fn session() -> SessionAuth {
  SessionAuth::database_scoped(
    TenantId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "tenant_a",
    "alice",
  )
}

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  (source, ctx)
}

fn row_li_for(
  schema: &str,
  name: &str,
  source: &SnapshotSource,
  ctx: &SysContext,
  lookup: Lookup,
) -> Vec<Vec<OwnedDatum>> {
  let spec = relation_in(schema, name).expect("relation");
  VirtualSysTableScan::new(spec, source, ctx, lookup).collect()
}

/// `pg_class` rows for user relations, excluding the virtual system catalogs.
fn user_class_row_li(source: &SnapshotSource, ctx: &SysContext) -> Vec<Vec<OwnedDatum>> {
  let name_col = relation("pg_class")
    .and_then(|spec| spec.column_index("relname"))
    .expect("relname");
  row_li_for("pg_catalog", "pg_class", source, ctx, Lookup::none())
    .into_iter()
    .filter(|row| {
      row[name_col]
        .as_text()
        .is_none_or(|name| relation(name).is_none())
    })
    .collect()
}

fn column_name_li(schema: &str, name: &str) -> Vec<&'static str> {
  relation_in(schema, name)
    .expect("relation")
    .col_li
    .iter()
    .map(|col| col.name)
    .collect()
}

fn column_type(schema: &str, name: &str, column: &str) -> SqlType {
  relation_in(schema, name)
    .expect("relation")
    .column(column)
    .expect("column")
    .sql_type
}

#[test]
fn pg_class_exposes_pg19_column_li() {
  let col_li = column_name_li("pg_catalog", "pg_class");
  assert!(col_li.contains(&"relallfrozen"));
  assert!(col_li.contains(&"tableoid"));
  assert!(col_li.contains(&"xmin"));
  assert_eq!(col_li[12], "relallfrozen");
  assert_eq!(col_li[34], "tableoid");
}

#[test]
fn pg_attribute_exposes_attgenerated() {
  let col_li = column_name_li("pg_catalog", "pg_attribute");
  assert_eq!(col_li[17], "attgenerated");
  assert_eq!(col_li[0], "attrelid");
}

#[test]
fn pg_stat_gssapi_matches_pg19() {
  assert_eq!(
    column_name_li("pg_catalog", "pg_stat_gssapi"),
    [
      "pid",
      "gss_authenticated",
      "principal",
      "encrypted",
      "credentials_delegated"
    ]
  );
}

#[test]
fn subscription_relations_match_pg19() {
  assert_eq!(
    column_name_li("pg_catalog", "pg_subscription_rel"),
    ["srsubid", "srrelid", "srsubstate", "srsublsn"]
  );
  let slot_li = column_name_li("pg_catalog", "pg_replication_slots");
  assert!(slot_li.contains(&"inactive_since"));
  assert!(slot_li.contains(&"slotsync_skip_reason"));
  let sub_li = column_name_li("pg_catalog", "pg_stat_subscription");
  assert_eq!(sub_li[2], "worker_type");
  assert!(sub_li.contains(&"leader_pid"));
  // PostgreSQL types both discriminator columns as `text`, not `char`.
  assert_eq!(
    column_type("pg_catalog", "pg_replication_slots", "slot_type"),
    SqlType::Text
  );
  assert_eq!(
    column_type("pg_catalog", "pg_stat_subscription", "worker_type"),
    SqlType::Text
  );
}

#[test]
fn pg_user_pg_sequence_and_pg_database_column() {
  let user = column_name_li("pg_catalog", "pg_user");
  assert_eq!(user[0], "usename");
  assert!(user.contains(&"usesysid"));
  let sequence = column_name_li("pg_catalog", "pg_sequence");
  assert_eq!(sequence[0], "seqrelid");
  assert!(sequence.contains(&"seqincrement"));
  let database = column_name_li("pg_catalog", "pg_database");
  assert!(database.contains(&"datlocale"));
  assert!(database.contains(&"datlocprovider"));
}

#[test]
fn pg_constraint_supports_pg17_not_null_row() {
  let mut id = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  id.not_null = true;
  let meta = TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("orders"),
    pg_oid: 16_400,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    column_li: vec![id],
    constraint_li: vec![ConstraintMeta::not_null(
      "orders_id_not_null",
      vec![ColId::new(1)],
    )],
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  let source = SnapshotSource::new(
    TenantId::new(1),
    Vec::new(),
    Vec::new(),
    vec![TableSnapshot::from_meta(meta)],
    Vec::new(),
    Vec::new(),
  );
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);
  let constraint_oid = snapshot_oid_map(&source, &ctx)
    .constraint(TenantId::new(1), DatabaseId::new(1), 16_400, 0)
    .expect("constraint oid");
  let row_li = row_li_for(
    "pg_catalog",
    "pg_constraint",
    &source,
    &ctx,
    Lookup::by_oid(constraint_oid),
  );
  let contype = relation_in("pg_catalog", "pg_constraint")
    .and_then(|spec| spec.column_index("contype"))
    .expect("contype index");
  assert_eq!(row_li[0][contype], OwnedDatum::Text("n".into()));
  let enforced = relation_in("pg_catalog", "pg_constraint")
    .and_then(|spec| spec.column_index("conenforced"))
    .expect("conenforced index");
  assert_eq!(row_li[0][enforced], OwnedDatum::Bool(true));
}

#[test]
fn oid_point_lookup_reads_one_object_and_never_enumerates() {
  let (source, ctx) = setup();
  let table = source
    .table_at(TenantId::new(1), DatabaseId::new(1), 0)
    .expect("first table");
  let counting = CountingSource::new(source);
  let spec = relation("pg_class").expect("pg_class");
  let mut scan = VirtualSysTableScan::new(spec, &counting, &ctx, Lookup::by_oid(table.meta.pg_oid));
  assert!(scan.is_point_lookup());
  let row_li = scan.collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(counting.oid_read.get(), 1);
  assert_eq!(counting.enum_read.get(), 0);
}

#[test]
fn name_lookup_resolves_one_table_without_enumeration() {
  let (source, ctx) = setup();
  let counting = CountingSource::new(source);
  let spec = relation("pg_class").expect("pg_class");
  let lookup = Lookup::by_name("orders", 2_200);
  let row_li = VirtualSysTableScan::new(spec, &counting, &ctx, lookup).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(counting.name_read.get(), 1);
  assert_eq!(counting.enum_read.get(), 0);
  let relname = relation("pg_class")
    .and_then(|spec| spec.column_index("relname"))
    .expect("relname");
  assert_eq!(row_li[0][relname].as_text(), Some("orders"));
}

#[test]
fn attrelid_point_lookup_streams_only_that_table_column() {
  let (source, ctx) = setup();
  let table = source
    .table_at(TenantId::new(1), DatabaseId::new(1), 0)
    .expect("table");
  let counting = CountingSource::new(source);
  let spec = relation("pg_attribute").expect("pg_attribute");
  let mut scan = VirtualSysTableScan::new(
    spec,
    &counting,
    &ctx,
    Lookup::by_attrelid(table.meta.pg_oid),
  );
  let row_li = scan.collect();
  assert_eq!(row_li.len(), 3);
  assert_eq!(counting.oid_read.get(), 1);
  assert_eq!(counting.enum_read.get(), 0);
  let generated = relation("pg_attribute")
    .and_then(|spec| spec.column_index("attgenerated"))
    .expect("attgenerated");
  assert_eq!(row_li[0][generated], OwnedDatum::Text("".into()));
}

#[test]
fn predicate_extraction_keeps_only_conjunct() {
  let predicate = SysPredicate::And(vec![
    SysPredicate::True,
    SysPredicate::OidEq(16_400),
    SysPredicate::RelnameEq(String::from("orders")),
  ]);
  let lookup = predicate.lookup();
  assert_eq!(lookup.oid, Some(16_400));
  assert_eq!(lookup.relname.as_deref(), Some("orders"));
  assert!(lookup.is_point());
  let key = lookup
    .sys_meta_oid_key(TenantId::new(1), DatabaseId::new(1))
    .expect("oid key");
  assert_eq!(key, anydb_catalog::oid_key(1, 1, 16_400));
}

#[test]
fn catalog_enumerates_table_and_column() {
  let (source, ctx) = setup();
  let class_row_li = user_class_row_li(&source, &ctx);
  assert_eq!(class_row_li.len(), 3);
  let attr_row_li = row_li_for("pg_catalog", "pg_attribute", &source, &ctx, Lookup::none());
  assert_eq!(attr_row_li.len(), 5);
  let tables = row_li_for(
    "information_schema",
    "tables",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(tables.len(), 2);
  let columns = row_li_for(
    "information_schema",
    "columns",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(columns.len(), 5);
  let schemata = row_li_for(
    "information_schema",
    "schemata",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert!(
    schemata
      .iter()
      .any(|row| row[1] == OwnedDatum::Text("public".into()))
  );
}

#[test]
fn chunks_are_bounded_while_streaming() {
  let (source, ctx) = setup();
  let spec = relation("pg_attribute").expect("pg_attribute");
  let mut scan = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none());
  let first = scan.next_chunk(2).expect("first chunk");
  assert_eq!(first.len(), 2);
  let second = scan.next_chunk(2).expect("second chunk");
  assert_eq!(second.len(), 2);
}

#[test]
fn billing_view_applies_lazy_carry_forward() {
  let (source, mut ctx) = setup();
  let now = 1_700_000_000;
  ctx.now_ts = now;
  ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(1),
      node_id: 1,
      storage_byte: 1_000_000,
      index_byte: 2_000,
      storage_byte_sec: 0,
      cpu_ms: 3_600_000.0,
      last_rollup_ts: now - 100,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let row_li = row_li_for(
    "pg_catalog",
    "pg_billing_usage_hourly",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(row_li.len(), 1);
  let byte_sec = relation("pg_billing_usage_hourly")
    .and_then(|spec| spec.column_index("storage_byte_sec"))
    .expect("storage_byte_sec");
  assert_eq!(row_li[0][byte_sec], __numeric("100000000"));

  let current = row_li_for(
    "pg_catalog",
    "pg_billing_current",
    &source,
    &ctx,
    Lookup::none(),
  );
  let cpu_hour = relation("pg_billing_current")
    .and_then(|spec| spec.column_index("cpu_hours"))
    .expect("cpu_hours");
  assert_eq!(current[0][cpu_hour], OwnedDatum::Float8(1.0));
}

#[test]
fn session_clamp_is_unbypassable() {
  let scoped = session();
  assert!(!scoped.admits(TenantId::new(2), DatabaseId::new(1)));
  assert!(scoped.admits(TenantId::new(1), DatabaseId::new(1)));
  let admin = scoped.clone().with_scope(RoleScope::TenantAdmin);
  assert!(admin.admits(TenantId::new(1), DatabaseId::new(2)));
  assert!(!admin.admits(TenantId::new(2), DatabaseId::new(2)));
  let superuser = admin.clone().with_scope(RoleScope::ClusterSuperuser);
  assert!(superuser.admits(TenantId::new(9), DatabaseId::new(9)));
  assert!(scoped.reject_write("pg_class").is_err());
}

#[test]
fn schema_oid_is_pg19_compatible() {
  assert_eq!(anydb_sysview::schema_pg_oid(SchemaId::new(0)), 11);
  assert_eq!(anydb_sysview::schema_pg_oid(SchemaId::new(1)), 2_200);
  assert_eq!(
    anydb_sysview::schema_pg_oid(SchemaId::new(u64::MAX)),
    13_207
  );
}

struct CountingSource {
  inner: SnapshotSource,
  oid_read: Cell<usize>,
  enum_read: Cell<usize>,
  name_read: Cell<usize>,
}

impl CountingSource {
  fn new(inner: SnapshotSource) -> Self {
    Self {
      inner,
      oid_read: Cell::new(0),
      enum_read: Cell::new(0),
      name_read: Cell::new(0),
    }
  }
}

impl MetaSource for CountingSource {
  fn tenant_at(&self, index: usize) -> Option<TenantId> {
    self.inner.tenant_at(index)
  }

  fn database_at(&self, tenant: TenantId, index: usize) -> Option<anydb_catalog::DatabaseMeta> {
    self.inner.database_at(tenant, index)
  }

  fn schema_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::SchemaMeta> {
    self.inner.schema_at(tenant, db, index)
  }

  fn schema_by_id(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
  ) -> Option<anydb_plan::SchemaMeta> {
    self.inner.schema_by_id(tenant, db, schema_id)
  }

  fn table_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.enum_read.set(self.enum_read.get() + 1);
    self.inner.table_at(tenant, db, index)
  }

  fn table_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.oid_read.set(self.oid_read.get() + 1);
    self.inner.table_by_oid(tenant, db, oid)
  }

  fn table_by_name(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<anydb_plan::TableSnapshot> {
    self.name_read.set(self.name_read.get() + 1);
    self.inner.table_by_name(tenant, db, schema_id, name)
  }

  fn view_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::ViewMeta> {
    self.inner.view_at(tenant, db, index)
  }

  fn view_by_oid(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    oid: u32,
  ) -> Option<anydb_plan::ViewMeta> {
    self.inner.view_by_oid(tenant, db, oid)
  }

  fn sequence_at(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    index: usize,
  ) -> Option<anydb_plan::SequenceMeta> {
    self.inner.sequence_at(tenant, db, index)
  }
}

fn snapshot_source_with(ddl: &str) -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(ddl).expect("snapshot");
  (
    SnapshotSource::from_snapshot(&snapshot),
    SysContext::new(session(), 1_700_000_000, 4242),
  )
}

#[test]
fn pg_class_reports_row_level_security() {
  let (source, ctx) = snapshot_source_with(
    "CREATE TABLE public.secured (id int8);\
     CREATE POLICY secured_read ON public.secured USING (id > 0);\
     ALTER TABLE public.secured ENABLE ROW LEVEL SECURITY;",
  );
  let row_li = row_li_for(
    "pg_catalog",
    "pg_class",
    &source,
    &ctx,
    Lookup::by_name("secured", 2_200),
  );
  let index = relation("pg_class")
    .and_then(|spec| spec.column_index("relrowsecurity"))
    .expect("relrowsecurity");
  assert_eq!(row_li[0][index], OwnedDatum::Bool(true));
}

#[test]
fn pg_policies_resolves_the_real_schema_name() {
  let (source, ctx) = snapshot_source_with(
    "CREATE SCHEMA private;\
     CREATE TABLE private.secured (id int8);\
     CREATE POLICY secured_read ON private.secured USING (id > 0);\
     ALTER TABLE private.secured ENABLE ROW LEVEL SECURITY;",
  );
  let row_li = row_li_for("pg_catalog", "pg_policies", &source, &ctx, Lookup::none());
  assert_eq!(row_li.len(), 1);
  let index = relation("pg_policies")
    .and_then(|spec| spec.column_index("schemaname"))
    .expect("schemaname");
  assert_eq!(row_li[0][index].as_text(), Some("private"));
}

#[test]
fn derived_oids_never_collide_across_catalogs() {
  let (source, ctx) = snapshot_source_with(
    "CREATE SCHEMA s1;\
     CREATE TABLE s1.b (id int8 PRIMARY KEY, q text DEFAULT 'y');\
     CREATE TABLE s1.a (id int8 PRIMARY KEY, v text DEFAULT 'x',\
       r int8 REFERENCES s1.b(id), w int8 NOT NULL);\
     CREATE SEQUENCE s1.seq_a;\
     CREATE SEQUENCE s1.seq_b;\
     CREATE POLICY p1 ON s1.a USING (id > 0);\
     CREATE POLICY p2 ON s1.a USING (id > 1);\
     ALTER TABLE s1.a ENABLE ROW LEVEL SECURITY;",
  );
  let mut seen: Vec<i64> = Vec::new();
  for name in ["pg_constraint", "pg_trigger", "pg_policy", "pg_sequence"] {
    let row_li = row_li_for("pg_catalog", name, &source, &ctx, Lookup::none());
    assert!(!row_li.is_empty(), "{name} produced no rows");
    for row in row_li {
      let oid = row[0].as_i64().expect("oid");
      assert!(oid >= i64::from(OID_START));
      assert!(
        !seen.contains(&oid),
        "duplicate derived OID {oid} in {name}"
      );
      seen.push(oid);
    }
  }
}

#[test]
fn force_rls_and_sequence_oid_stay_distinct() {
  let (source, ctx) = snapshot_source_with(
    "CREATE TABLE sec (id int8);\
     ALTER TABLE sec ENABLE ROW LEVEL SECURITY;\
     ALTER TABLE sec FORCE ROW LEVEL SECURITY;\
     CREATE SEQUENCE seq_one;",
  );
  let row_li = user_class_row_li(&source, &ctx);
  assert_eq!(row_li.len(), 2);
  let rls_col = relation("pg_class")
    .and_then(|spec| spec.column_index("relrowsecurity"))
    .expect("relrowsecurity");
  let force_col = relation("pg_class")
    .and_then(|spec| spec.column_index("relforcerowsecurity"))
    .expect("relforcerowsecurity");
  assert_eq!(row_li[0][rls_col], OwnedDatum::Bool(true));
  assert_eq!(row_li[0][force_col], OwnedDatum::Bool(true));

  let seq_row_li = row_li_for("pg_catalog", "pg_sequence", &source, &ctx, Lookup::none());
  assert_eq!(seq_row_li.len(), 1);
  let seq_oid = seq_row_li[0][0].as_i64().expect("seq oid");
  assert!(seq_oid >= i64::from(OID_START));
  assert_eq!(row_li[1][0].as_i64(), Some(seq_oid));
}

#[test]
fn pg_class_and_constraint_expose_views_indexes_sequences_and_fk_links() {
  let (source, ctx) = snapshot_source_with(
    "CREATE TABLE parent (id bigint PRIMARY KEY);\
     CREATE TABLE child (id bigint, email text, CONSTRAINT child_email_idx UNIQUE (email), pid bigint REFERENCES parent (id), CONSTRAINT fk_p FOREIGN KEY (pid) REFERENCES parent (id));\
     CREATE UNIQUE INDEX child_email_idx ON child (email);\
     CREATE INDEX child_pid_idx ON child (pid);\
     CREATE VIEW v_parent AS SELECT id FROM parent;\
     CREATE SEQUENCE child_seq;",
  );
  let class_row_li = row_li_for("pg_catalog", "pg_class", &source, &ctx, Lookup::none());
  let relkind = relation("pg_class")
    .and_then(|spec| spec.column_index("relkind"))
    .expect("relkind");
  let kind_li: Vec<&str> = class_row_li
    .iter()
    .filter_map(|row| row[relkind].as_text())
    .collect();
  assert!(kind_li.contains(&"r"));
  assert!(kind_li.contains(&"i"));
  assert!(kind_li.contains(&"v"));
  assert!(kind_li.contains(&"S"));

  let con_li = row_li_for("pg_catalog", "pg_constraint", &source, &ctx, Lookup::none());
  let contype = relation("pg_constraint")
    .and_then(|spec| spec.column_index("contype"))
    .expect("contype");
  let conindid = relation("pg_constraint")
    .and_then(|spec| spec.column_index("conindid"))
    .expect("conindid");
  let confrelid = relation("pg_constraint")
    .and_then(|spec| spec.column_index("confrelid"))
    .expect("confrelid");
  let confkey = relation("pg_constraint")
    .and_then(|spec| spec.column_index("confkey"))
    .expect("confkey");
  let uk = con_li
    .iter()
    .find(|row| row[contype].as_text() == Some("u"))
    .expect("unique constraint");
  assert!(uk[conindid].as_i64().unwrap_or(0) > 0);
  let fk = con_li
    .iter()
    .find(|row| row[contype].as_text() == Some("f"))
    .expect("fk constraint");
  let parent = source
    .table_by_name(
      TenantId::new(1),
      DatabaseId::new(1),
      SchemaId::new(1),
      "parent",
    )
    .expect("parent");
  assert_eq!(fk[confrelid].as_i64(), Some(i64::from(parent.meta.pg_oid)));
  assert_eq!(fk[confkey].as_text(), Some("1"));
}

#[test]
fn pg_constraint_exposes_tableoid_and_xmin() {
  let col_li = column_name_li("pg_catalog", "pg_constraint");
  assert_eq!(col_li[col_li.len() - 2], "tableoid");
  assert_eq!(col_li[col_li.len() - 1], "xmin");
}

#[test]
fn replication_catalog_surfaces_user_trigger_and_slot_rows() {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let table = snapshot
    .table_li()
    .iter()
    .find(|table| table.meta.name.as_str() == "orders")
    .expect("orders")
    .clone();
  let table_oid = table.meta.pg_oid;
  let source = SnapshotSource::from_snapshot(&snapshot)
    .with_trigger_li(vec![TriggerMeta {
      oid: 9001,
      table_oid,
      function_oid: 9002,
      name: String::from("orders_audit"),
      schema: String::from("public"),
      table: String::from("orders"),
      timing: 'B',
      for_each_row: true,
      event_li: vec!['I', 'U'],
      when_expr: None,
      function: String::from("public.audit()"),
      arg_li: Vec::new(),
      enabled: 'O',
    }])
    .with_publication_li(vec![PublicationMeta {
      oid: 9100,
      name: String::from("orders_pub"),
      owner_oid: 10,
      all_tables: false,
      table_li: vec![PublicationTableMeta {
        schema: String::from("public"),
        name: String::from("orders"),
        attnames: None,
        rowfilter: None,
      }],
    }])
    .with_subscription_li(vec![SubscriptionMeta {
      oid: 9200,
      name: String::from("orders_sub"),
      owner_oid: 10,
      enabled: true,
      slot_name: Some(String::from("orders_slot")),
      conninfo: String::from("host=127.0.0.1 dbname=publisher"),
      pub_li: vec![String::from("orders_pub")],
      binary: false,
      active: true,
      worker_pid: 4321,
      received_lsn: 0x10_0000_0020,
      latest_end_lsn: 0x10_0000_0040,
    }])
    .with_replication_slot_li(vec![ReplicationSlotMeta {
      name: String::from("orders_slot"),
      plugin: String::from("pgoutput"),
      slot_type: String::from("logical"),
      datoid: 1,
      database: Some(String::from("anydb")),
      temporary: false,
      active: true,
      active_pid: Some(4321),
      restart_lsn: 0x10_0000_0010,
      confirmed_flush_lsn: 0x10_0000_0020,
      two_phase: false,
      failover: false,
      inactive_since: None,
    }]);
  let ctx = SysContext::new(session(), 1_700_000_000, 4242);

  let trigger_li = row_li_for("pg_catalog", "pg_trigger", &source, &ctx, Lookup::none());
  assert_eq!(trigger_li.len(), 1);
  let tgname = relation("pg_trigger")
    .and_then(|spec| spec.column_index("tgname"))
    .expect("tgname");
  let tgtype = relation("pg_trigger")
    .and_then(|spec| spec.column_index("tgtype"))
    .expect("tgtype");
  assert_eq!(trigger_li[0][tgname].as_text(), Some("orders_audit"));
  assert_eq!(trigger_li[0][tgtype].as_i64(), Some(23));
  let deparse = source
    .trigger_by_oid(TenantId::new(1), DatabaseId::new(1), 9001)
    .expect("deparse trigger");
  assert_eq!(deparse.function, "public.audit()");

  let publication_li = row_li_for(
    "pg_catalog",
    "pg_publication",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(publication_li.len(), 1);
  let pubname = relation("pg_publication")
    .and_then(|spec| spec.column_index("pubname"))
    .expect("pubname");
  assert_eq!(publication_li[0][pubname].as_text(), Some("orders_pub"));
  let pub_table_li = row_li_for(
    "pg_catalog",
    "pg_publication_tables",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(pub_table_li.len(), 1);
  let tablename = relation("pg_publication_tables")
    .and_then(|spec| spec.column_index("tablename"))
    .expect("tablename");
  assert_eq!(pub_table_li[0][tablename].as_text(), Some("orders"));

  let sub_li = row_li_for(
    "pg_catalog",
    "pg_subscription",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(sub_li.len(), 1);
  let subname = relation("pg_subscription")
    .and_then(|spec| spec.column_index("subname"))
    .expect("subname");
  let subpublications = relation("pg_subscription")
    .and_then(|spec| spec.column_index("subpublications"))
    .expect("subpublications");
  assert_eq!(sub_li[0][subname].as_text(), Some("orders_sub"));
  assert_eq!(
    sub_li[0][subpublications].as_text(),
    Some("{\"orders_pub\"}")
  );
  let stat_li = row_li_for(
    "pg_catalog",
    "pg_stat_subscription",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(stat_li.len(), 1);
  let stat_subname = relation("pg_stat_subscription")
    .and_then(|spec| spec.column_index("subname"))
    .expect("stat subname");
  assert_eq!(stat_li[0][stat_subname].as_text(), Some("orders_sub"));

  let slot_li = row_li_for(
    "pg_catalog",
    "pg_replication_slots",
    &source,
    &ctx,
    Lookup::none(),
  );
  assert_eq!(slot_li.len(), 1);
  let slot_name = relation("pg_replication_slots")
    .and_then(|spec| spec.column_index("slot_name"))
    .expect("slot_name");
  let confirmed = relation("pg_replication_slots")
    .and_then(|spec| spec.column_index("confirmed_flush_lsn"))
    .expect("confirmed_flush_lsn");
  assert_eq!(slot_li[0][slot_name].as_text(), Some("orders_slot"));
  assert_eq!(slot_li[0][confirmed].as_text(), Some("10/20"));
}

#[test]
fn timestamp_date_bytea_and_oid_columns_are_schema_typed() {
  let (source, ctx) = setup();

  let activity = row_li_for(
    "pg_catalog",
    "pg_stat_activity",
    &source,
    &ctx,
    Lookup::none(),
  );
  let backend_start = relation("pg_stat_activity")
    .and_then(|spec| spec.column_index("backend_start"))
    .expect("backend_start");
  assert!(
    matches!(activity[0][backend_start], OwnedDatum::Timestamp(_)),
    "timestamptz column must not stay an integer"
  );

  let mut billing_ctx = ctx.clone();
  billing_ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 10,
      last_rollup_ts: billing_ctx.now_ts - 5,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let current = row_li_for(
    "pg_catalog",
    "pg_billing_current",
    &source,
    &billing_ctx,
    Lookup::none(),
  );
  let period_start = relation("pg_billing_current")
    .and_then(|spec| spec.column_index("period_start"))
    .expect("period_start");
  assert!(
    matches!(current[0][period_start], OwnedDatum::Date(_)),
    "date column must stay a calendar day"
  );

  let trigger_source = source.clone().with_trigger_li(vec![TriggerMeta {
    oid: 9001,
    table_oid: source
      .table_at(TenantId::new(1), DatabaseId::new(1), 0)
      .expect("table")
      .meta
      .pg_oid,
    function_oid: 9002,
    name: String::from("orders_audit"),
    schema: String::from("public"),
    table: String::from("orders"),
    timing: 'B',
    for_each_row: true,
    event_li: vec!['I'],
    when_expr: None,
    function: String::from("public.audit()"),
    arg_li: vec![String::from("one"), String::from("two")],
    enabled: 'O',
  }]);
  let trigger_li = row_li_for(
    "pg_catalog",
    "pg_trigger",
    &trigger_source,
    &ctx,
    Lookup::none(),
  );
  let tgargs = relation("pg_trigger")
    .and_then(|spec| spec.column_index("tgargs"))
    .expect("tgargs");
  assert!(matches!(trigger_li[0][tgargs], OwnedDatum::Bytea(_)));

  let con = row_li_for("pg_catalog", "pg_constraint", &source, &ctx, Lookup::none());
  let conkey = relation("pg_constraint")
    .and_then(|spec| spec.column_index("conkey"))
    .expect("conkey");
  assert!(matches!(con[0][conkey], OwnedDatum::Text(_)));
}
