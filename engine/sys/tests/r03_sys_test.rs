//! Integration tests for `rel_derive` and `anydb_rel_sys` R03 static tables.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::MemRelEngine;
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, CREDENTIAL_COL_VERIFIER, CREDENTIAL_SCHEMA, CRON_JOB_SCHEMA,
  CRON_RUN_ORPHANED, CRON_RUN_SCHEMA, CredentialRow, CronDbCmdPayload, CronJobRow, CronWireAction,
  CronWorkerFnPayload, GlobalNameRow, OutboxEntry, OutboxEnvelope, PrincipalPgRow, PrincipalRow,
  TENANT_SCHEMA, TenantRow, TriggerRuleRecord, control_plane_schema, schema_to_table_meta,
};
use anydb_spi_rel::{
  CdcMode, KeyBuilder, RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, ShardKey, SpiRowCodec,
  StaticHandleLayout, StaticTable, TableKind, WritePolicy,
};
use anydb_spi_type::{DatabaseId, RowCodec, RowScratch, SchemaId, SqlType, TableId, TenantId};

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("unexpected Pending"),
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
  tenant.encode(&mut RowBuilder::new(&mut rbuf)).unwrap();
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row(&[], &rbuf, &[], &mut scratch)
    .unwrap();
  let rt_tenant = TenantRow::decode(&decoded).unwrap();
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
      max_attempts: 3,
      base_backoff_ms: 100,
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
      runner_tenant_id: 10,
      engine_id: 4,
      source_path: "bucket/a.png".into(),
      event_kind: "Put".into(),
      trace_id: 888,
      inline_payload: b"hello".to_vec(),
      locator: Vec::new(),
      target_module: "thumb".into(),
      target_sub_path: "/".into(),
      target_version: None,
      max_depth: 4,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    OutboxEntry::put(&mut txn, &outbox).await.unwrap();
    let got_ob = OutboxEntry::get(&txn, &outbox.key())
      .await
      .unwrap()
      .unwrap();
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

#[test]
fn df1_55_cron_run_schema_and_versioned_envelope_action_headers() {
  // CronRunRow dropped redundant `ok` boolean column and added CRON_RUN_ORPHANED = 3.
  assert_eq!(CRON_RUN_ORPHANED, 3);
  assert!(CRON_RUN_SCHEMA.col_li.iter().all(|col| col.name != "ok"));

  // OutboxEnvelope validates `OBX\x01` header and rejects tampered magic, version, or raw body.
  let env = OutboxEnvelope {
    runner_tenant_id: 20,
    engine_id: 4,
    source_path: "bucket/k".into(),
    event_kind: "Put".into(),
    trace_id: 42,
    inline_payload: b"ok".to_vec(),
    locator: Vec::new(),
    target_module: "ops/thumb".into(),
    target_sub_path: "/".into(),
    target_version: None,
    max_depth: 2,
    max_attempts: 3,
    base_backoff_ms: 50,
    is_alert_rule: false,
  };
  let entry = OutboxEntry {
    tenant_id: 10,
    enqueued_ms: 1_700_000_000,
    ..OutboxEntry::default()
  }
  .with_envelope(&env);
  assert_eq!(entry.decode_envelope().unwrap(), env);

  let mut bad_magic = entry.clone();
  bad_magic.payload[0] ^= 0xff;
  assert!(bad_magic.decode_envelope().is_err());

  let mut bad_ver = entry.clone();
  bad_ver.payload[3] = 0x02;
  assert!(bad_ver.decode_envelope().is_err());

  let unheadered = OutboxEntry {
    payload: icode::encode(&env),
    ..entry
  };
  assert!(unheadered.decode_envelope().is_err());

  // CronWireAction validates `CRA\x01` header and rejects tampered magic, version, or raw body.
  let db_action = CronWireAction::DbCmd(CronDbCmdPayload {
    db_name: "app".into(),
    cmd: "SELECT 1".into(),
  });
  let worker_action = CronWireAction::WorkerFn(CronWorkerFnPayload {
    target: "ops/scan".into(),
    payload: vec![7, 8, 9],
  });
  for action in [db_action, worker_action] {
    let encoded = action.encode();
    assert_eq!(CronWireAction::decode(&encoded).unwrap(), action);

    let mut bad_magic = encoded.clone();
    bad_magic[0] ^= 0xff;
    assert!(CronWireAction::decode(&bad_magic).is_err());

    let mut bad_ver = encoded.clone();
    bad_ver[3] = 0x02;
    assert!(CronWireAction::decode(&bad_ver).is_err());

    let raw_unheadered = icode::encode(&action);
    assert!(CronWireAction::decode(&raw_unheadered).is_err());
  }
}
