//! Cluster catalog scan tests: triggers, replication and typed columns.

use anydb_base::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::SchemaSnapshot;
use anydb_sysview::{
  Lookup, MetaSource, PublicationMeta, PublicationTableMeta, ReplicationSlotMeta, SnapshotSource,
  SubscriptionMeta, SysContext, TriggerMeta, UsageCounter, UsageSnapshot, relation,
};

mod common;

use common::*;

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
  let OwnedDatum::Array(array) = &con[0][conkey] else {
    panic!("conkey must be a real int2[] datum");
  };
  let view = array.as_ref();
  assert_eq!(view.elem_type(), SqlType::Int2);
  assert_eq!(view.lbound(0), Some(1));
  assert!(matches!(view.get_datum(0), Some(Datum::Int2(1))));
}
