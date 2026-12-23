//! Integration tests for `rel_derive` and `anydb_rel_sys` R03 static tables.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::borrow::Cow;

use anydb_mock_rel::MemRelEngine;
use anydb_spi_rel::{
  CdcMode, ColumnMeta, IndexMeta, KeyBuilder, RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder,
  ShardKey, StaticHandleLayout, StaticTable, TableKind, TableMeta, TableSchema, WritePolicy,
};
use anydb_spi_type::{
  DatabaseId, OrgId, RowCodec, RowRef, RowScratch, SchemaId, SchemaVer, SqlType, TableId, TenantId,
};
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, CREDENTIAL_COL_VERIFIER, CREDENTIAL_SCHEMA, CRON_JOB_SCHEMA,
  CredentialRow, CronJobRow, GlobalNameRow, OutboxEntry, OutboxEnvelope, PrincipalPgRow,
  PrincipalRow, TENANT_SCHEMA, TenantRow, TriggerRuleRecord, control_plane_schema,
};
use anydb_spi_rel::SpiRowCodec;

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("unexpected Pending"),
  }
}

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

#[test]
fn all_21_r03_schemas_are_valid_and_unique() {
  assert_eq!(CONTROL_PLANE_SCHEMA_LI.len(), 21);
  for schema in CONTROL_PLANE_SCHEMA_LI {
    assert!(schema.table_id.get() >= 1 && schema.table_id.is_static());
    assert_eq!(schema.kind, TableKind::Static);
    assert_eq!(control_plane_schema(schema.table_id), Some(schema));
  }
  assert_eq!(TENANT_SCHEMA.cdc_mode, CdcMode::Gate);
  assert_eq!(TENANT_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
  assert!(CREDENTIAL_SCHEMA.is_hidden(CREDENTIAL_COL_VERIFIER));
  assert_eq!(CRON_JOB_SCHEMA.index_li.len(), 2);
  assert_eq!(
    PrincipalPgRow::SCHEMA
      .col_li
      .iter()
      .find(|c| c.name == "pg_oid")
      .map(|c| c.ty),
    Some(SqlType::Oid)
  );
  assert!(matches!(
    OutboxEntry::SCHEMA.handle,
    StaticHandleLayout::CommonPk(_)
  ));
  assert_eq!(OutboxEntry::SCHEMA.cdc_mode, CdcMode::None);
}

#[test]
fn derived_rel_key_and_rel_row_roundtrips() {
  let tenant = TenantRow {
    tenant_id: 42,
    parent_id: 1,
    depth: 1,
    ancestor_path: vec![1, 42],
    name: "acme".into(),
    route_slug: Some("acme-slug".into()),
    suspended: false,
    require_tls: true,
    quota_exceeded: false,
    engine_mask: 0x3f,
    timeout_ceiling: 30_000,
    child_limit: 100,
    resource_limit: 500,
    epoch: 7,
    has_local_rule_mask: 1,
    has_subtree_sys_rule: false,
    created_ms: 1000,
    updated_ms: 2000,
  };
  let tkey = tenant.key();
  assert_eq!(tkey.shard_key(), ShardKey::from_u64(42));
  let mut kbuf = anydb_spi_type::KeyBuf::new();
  tkey.encode(&mut KeyBuilder::new(&mut kbuf));
  assert_eq!(
    <TenantRow as RelRow>::Key::decode(kbuf.as_slice()).unwrap(),
    tkey
  );

  let mut rbuf = Vec::new();
  tenant.encode(&mut RowBuilder::new(&mut rbuf));
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], &rbuf, &[], &mut scratch)
    .unwrap();
  let cols: Vec<_> = decoded.iter().map(|(c, _)| c).collect();
  let vals: Vec<_> = decoded.iter().map(|(_, d)| d).collect();
  let row_ref = RowRef::new(&cols, &vals);
  let rt_tenant = TenantRow::decode(&row_ref).unwrap();
  assert_eq!(rt_tenant, tenant);

  let gname = GlobalNameRow {
    kind: 2,
    engine_id: 4,
    name: "bucket\0test".into(),
    tenant_id: 42,
    subject_id: 99,
  };
  let gkey = gname.key();
  assert_eq!(gkey.shard_key(), ShardKey::empty());
  let mut gkbuf = anydb_spi_type::KeyBuf::new();
  gkey.encode(&mut KeyBuilder::new(&mut gkbuf));
  assert_eq!(
    <GlobalNameRow as RelRow>::Key::decode(gkbuf.as_slice()).unwrap(),
    gkey
  );
}

#[test]
fn derived_rel_static_table_crud_over_mem_rel_engine() {
  let engine = MemRelEngine::new();
  for schema in CONTROL_PLANE_SCHEMA_LI {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }

  block_on(async {
    let mut txn = engine
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        PrincipalRow::TABLE,
      )
      .await
      .unwrap();

    let p = PrincipalRow {
      principal_id: 1001,
      tenant_id: 10,
      name: "admin".into(),
      kind: 1,
      disabled: false,
      frozen: false,
      created_ms: 100,
      updated_ms: 100,
    };
    PrincipalRow::put(&mut txn, &p).await.unwrap();

    let mut p_upd = p.clone();
    p_upd.frozen = true;
    p_upd.updated_ms = 200;
    PrincipalRow::put(&mut txn, &p_upd).await.unwrap();

    let got = PrincipalRow::get(&txn, &p.key()).await.unwrap();
    assert_eq!(got, Some(p_upd));

    let cred = CredentialRow {
      credential_id: 500,
      tenant_id: 10,
      principal_id: 1001,
      engine_id: 4,
      kind: 1,
      cred_key: "AKIA123".into(),
      verifier: b"secret-hash".to_vec(),
      created_ms: 100,
      expires_ms: None,
      last_used_ms: Some(150),
      disabled: false,
    };
    CredentialRow::put(&mut txn, &cred).await.unwrap();
    assert_eq!(
      CredentialRow::get(&txn, &cred.key()).await.unwrap(),
      Some(cred.clone())
    );

    let rule = TriggerRuleRecord {
      rule_id: 77,
      tenant_id: 10,
      scope: 0,
      engine_mask: 1 << 4,
      source_prefix: "bucket/".into(),
      event_mask: 1,
      target_path: "/fn/thumb".into(),
      max_depth: 4,
      timeout_ms: 5000,
      enabled: true,
      created_ms: 100,
    };
    TriggerRuleRecord::put(&mut txn, &rule).await.unwrap();

    let outbox = OutboxEntry {
      next_attempt_ms: 1_700_000_000,
      event_id: 9001,
      tenant_id: 10,
      rule_id: 77,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: 1_699_999_000,
      claim_owner: 2,
      claim_gen: 1,
    }
    .with_envelope(&OutboxEnvelope {
      origin_tenant_id: 10,
      runner_tenant_id: 10,
      engine_id: 4,
      source_path: "bucket/a.png".into(),
      event_kind: "Put".into(),
      commit_ts: 1_699_999_000,
      trace_id: 888,
      inline_payload: b"hello".to_vec(),
      locator: Vec::new(),
      target_module: "thumb".into(),
      target_sub_path: "/".into(),
      target_version: None,
      max_depth: 4,
      max_retry: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    OutboxEntry::put(&mut txn, &outbox).await.unwrap();
    let got_ob = OutboxEntry::get(&txn, &outbox.key()).await.unwrap().unwrap();
    assert_eq!(got_ob.decode_envelope().unwrap().trace_id, 888);

    let cron = CronJobRow {
      job_id: 300,
      tenant_id: 10,
      name: "nightly".into(),
      expr: "0 0 * * *".into(),
      tz_offset_sec: 0,
      action: vec![1, 2, 3],
      enabled: true,
      next_fire_sec: 1_700_086_400,
      owner_epoch: 1,
      lease_until_ms: 0,
      created_ms: 100,
      updated_ms: 100,
    };
    CronJobRow::put(&mut txn, &cron).await.unwrap();

    PrincipalRow::remove(&mut txn, &p.key()).await.unwrap();
    assert_eq!(PrincipalRow::get(&txn, &p.key()).await.unwrap(), None);

    txn.commit().await.unwrap();
  });
}

#[test]
fn table_id_range_check_helper() {
  assert!(TableId::new(1).is_static());
  assert!(TableId::new(4095).is_static());
  assert!(!TableId::new(4096).is_static());
}
