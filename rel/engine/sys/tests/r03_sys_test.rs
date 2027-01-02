//! Integration tests for `rel_derive` and `anydb_rel_sys` R03 static tables.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::MemRelEngine;
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, CRON_RUN_FAILED, CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA,
  CRON_RUN_SUCCEEDED, CredentialRow, CronEngineCmdPayload, CronJobRow, CronRunRow, CronRunRowKey,
  CronTriggerEventPayload, CronWireAction, CronWorkerFnPayload, GlobalNameRow, GrantRow,
  OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, PrincipalMemberRow, PrincipalRow,
  RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, TRIGGER_HARD_MAX_DEPTH, TenantRow, TriggerRuleRecord,
  action_from_wire, decode_job_row, decode_run_row, encode_job_row, encode_outbox_row_with,
  encode_run_row, insert_grant, job_to_row, row_to_job, row_to_run, validate_grant_row,
  validate_principal_member_row, validate_principal_row, validate_resource_row,
  validate_trigger_rule_row, wire_from_action,
};
use anydb_spi_cron::{CronAction, CronEngineKind, CronJobMeta, CronRunStatus};
use anydb_spi_kv::KeyRange;
use anydb_spi_rel::{
  Handle, KeyBuilder, RelErr, RelKey, RelResult, RelRow, RelStaticTable, RelTable, RelTxn,
  RowBuilder, RowKeyAad, ShardKey, SpiRowCodec, TableMeta,
};
use anydb_spi_type::{
  DatabaseId, Datum, IndexId, JobId, KeyBuf, KeyspaceId, NodeId, RowScratch, SchemaId, TenantId,
};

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
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
  };
  let tkey = tenant.key();
  assert_eq!(tkey.shard_key(), ShardKey::from_u64(42));
  let mut kbuf = KeyBuf::new();
  tkey.encode(&mut KeyBuilder::new(&mut kbuf));
  assert_eq!(
    <TenantRow as RelRow>::Key::decode(kbuf.as_slice()).unwrap(),
    tkey
  );
  let tenant_kv_key = anydb_spi_rel::static_row_aad_key(
    TenantRow::TABLE,
    tkey.shard_key().as_slice(),
    tkey.to_handle().as_slice(),
  )
  .unwrap();
  let tenant_aad = RowKeyAad::new(KeyspaceId::default(), &tenant_kv_key);
  let mut rbuf = Vec::new();
  tenant
    .encode(&mut RowBuilder::new_with_aad(&mut rbuf, tenant_aad))
    .unwrap();
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], &rbuf, &[], &mut scratch, tenant_aad)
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
  let mut gkbuf = KeyBuf::new();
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
    engine.register_table(schema.to_table_meta());
  }

  block_on(Box::pin(async {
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
      is_alert_rule: false,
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
      engine_kind: 1,
      username: "postgres".into(),
      db_name: "app".into(),
      command: "SELECT 1".into(),
    };
    CronJobRow::put(&mut txn, &cron).await.unwrap();

    PrincipalRow::remove(&mut txn, &p.key()).await.unwrap();
    assert_eq!(PrincipalRow::get(&txn, &p.key()).await.unwrap(), None);
    txn.commit().await.unwrap();
  }));
}

#[test]
fn df1_55_cron_run_schema_and_versioned_envelope_action_headers() {
  // CronRunRow dropped redundant `ok` boolean column and retains `state`.
  assert!(CRON_RUN_SCHEMA.col_li.iter().all(|col| col.name != "ok"));
  assert!(CRON_RUN_SCHEMA.col_li.iter().any(|col| col.name == "state"));
  // All four cron run states must stay distinct and round-trip through key/row codecs.
  let state_li = [
    (CRON_RUN_RUNNING, 0_i64, None),
    (CRON_RUN_SUCCEEDED, 1_700_000_010_i64, None),
    (CRON_RUN_FAILED, 1_700_000_020_i64, Some("worker timed out")),
    (CRON_RUN_ORPHANED, 1_700_000_030_i64, None),
  ];
  for (idx, (lhs, ..)) in state_li.iter().enumerate() {
    for (rhs, ..) in &state_li[idx + 1..] {
      assert_ne!(lhs, rhs);
    }
  }
  let mut scratch = RowScratch::new();
  for (offset, (state, finished_sec, err_msg)) in state_li.into_iter().enumerate() {
    let run = CronRunRow {
      job_id: 700 + offset as u64,
      fire_sec: 1_700_000_000 + offset as i64,
      tenant_id: 10,
      node_id: 2,
      state,
      claim_gen: 1 + offset as u64,
      lease_until_ms: if state == CRON_RUN_RUNNING {
        1_700_005_000
      } else {
        0
      },
      attempt: 1,
      finished_sec,
      err_msg: err_msg.map(str::to_owned),
      engine_kind: 1,
      username: "postgres".into(),
      db_name: "app".into(),
      command: "SELECT 1".into(),
      job_pid: 42,
      return_message: "ok".into(),
    };
    let rkey = run.key();
    assert_eq!(rkey.shard_key(), ShardKey::from_u64(10));
    let mut kbuf = KeyBuf::new();
    rkey.encode(&mut KeyBuilder::new(&mut kbuf));
    // `RelKey::encode` only serializes pk columns, so decode leaves the shard
    // column at its default while shard_key keeps tenant_id separately.
    let mut decoded_key = CronRunRowKey::decode(kbuf.as_slice()).unwrap();
    assert_eq!(decoded_key.tenant_id, 0);
    assert_eq!(decoded_key.job_id, run.job_id);
    assert_eq!(decoded_key.fire_sec, run.fire_sec);
    decoded_key.tenant_id = run.tenant_id;
    assert_eq!(decoded_key, rkey);
    let run_kv_key = anydb_spi_rel::static_row_aad_key(
      CronRunRow::TABLE,
      rkey.shard_key().as_slice(),
      rkey.to_handle().as_slice(),
    )
    .unwrap();
    let run_aad = RowKeyAad::new(KeyspaceId::default(), &run_kv_key);
    let mut rbuf = Vec::new();
    run
      .encode(&mut RowBuilder::new_with_aad(&mut rbuf, run_aad))
      .unwrap();
    let decoded = SpiRowCodec
      .decode_row_with_aad(&[], &rbuf, &[], &mut scratch, run_aad)
      .unwrap();
    let rt_run = CronRunRow::decode(&decoded).unwrap();
    assert_eq!(rt_run, run);
    assert_eq!(rt_run.state, state);
  }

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
    ..entry.clone()
  };
  assert!(unheadered.decode_envelope().is_err());
  let truncated_zero_fields = OutboxEntry {
    payload: b"OBX\x01\x00\x00".to_vec(),
    ..entry.clone()
  };
  assert!(truncated_zero_fields.decode_envelope().is_err());
  let mut trailing_bytes = entry;
  trailing_bytes.payload.push(0xAA);
  assert!(trailing_bytes.decode_envelope().is_err());

  // CronWireAction validates `CRA\x01` header and rejects tampered magic, version, or raw body.
  let db_action = CronWireAction::EngineCmd(CronEngineCmdPayload {
    engine_kind: 1,
    db_name: "app".into(),
    username: "postgres".into(),
    cmd: "SELECT 1".into(),
  });
  let worker_action = CronWireAction::WorkerFn(CronWorkerFnPayload {
    target: "ops/scan".into(),
    payload: vec![7, 8, 9],
  });
  let trigger_action = CronWireAction::TriggerEvent(CronTriggerEventPayload {
    topic: "orders.created".into(),
    payload: vec![1, 2, 3],
  });
  for action in [db_action, worker_action, trigger_action] {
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

struct DummyOutboxTable(TableMeta);

impl RelTable for DummyOutboxTable {
  fn meta(&self) -> &TableMeta {
    &self.0
  }

  fn row_key(&self, shard: &ShardKey, handle: &Handle) -> RelResult<KeyBuf> {
    let mut key = Vec::with_capacity(shard.len() + handle.len() + 1);
    key.extend_from_slice(shard.as_slice());
    key.push(b':');
    key.extend_from_slice(handle.as_slice());
    Ok(KeyBuf::from(key))
  }
  fn index_key(
    &self,
    _shard: &ShardKey,
    _index: IndexId,
    _col_li: &[Datum<'_>],
  ) -> RelResult<KeyBuf> {
    Ok(KeyBuf::new())
  }
  fn row_range(&self, _shard: &ShardKey) -> RelResult<KeyRange> {
    Ok(KeyRange::forward(Vec::new(), Vec::new(), usize::MAX))
  }
}

#[test]
fn s13_r03_validators_outbox_alloc_and_insert_grant() {
  let valid_p = PrincipalRow {
    principal_id: 10,
    tenant_id: 7,
    name: "alice".into(),
    kind: 1,
    disabled: false,
    frozen: false,
    created_ms: 100,
    updated_ms: 100,
  };
  assert!(validate_principal_row(&valid_p, false).is_ok());
  assert!(
    validate_principal_row(
      &PrincipalRow {
        name: "   ".into(),
        ..valid_p.clone()
      },
      false
    )
    .is_err()
  );
  assert!(validate_principal_row(&PrincipalRow { kind: 4, ..valid_p }, false).is_err());
  let valid_pm = PrincipalMemberRow {
    tenant_id: 7,
    role_id: 10,
    member_id: 11,
    grantor_id: 1,
    created_ms: 100,
    inherit_option: true,
    set_option: true,
  };
  assert!(validate_principal_member_row(&valid_pm).is_ok());
  assert!(matches!(
    validate_principal_member_row(&PrincipalMemberRow {
      member_id: 10,
      ..valid_pm
    }),
    Err(RelErr::AlreadyExists(_))
  ));

  let valid_grant = GrantRow {
    grant_id: 1,
    tenant_id: 7,
    resource_id: Some(20),
    principal_id: 10,
    cap_mask: 3,
    grantor_id: None,
    created_ms: 100,
    expires_ms: None,
  };
  assert!(validate_grant_row(&valid_grant, false).is_ok());
  assert!(
    validate_grant_row(
      &GrantRow {
        resource_id: Some(0),
        ..valid_grant.clone()
      },
      false
    )
    .is_err()
  );
  let valid_res = ResourceRow {
    resource_id: 20,
    tenant_id: 7,
    namespace: "s3".into(),
    engine_id: 4,
    name: "bucket-a".into(),
    incarnation: 1,
    state: 0,
    tier: 0,
    config: Vec::new(),
    created_ms: 100,
    retired_ms: None,
    home_region: 0,
    jurisdiction_tag: 0,
    jurisdiction_custom: 0,
    default_kek_id: 0,
  };
  assert!(validate_resource_row(&valid_res).is_ok());
  for state in [
    RESOURCE_STATE_ACTIVE,
    RESOURCE_STATE_RETIRING,
    RESOURCE_STATE_RETIRED,
    RESOURCE_STATE_PROVISIONING,
  ] {
    assert!(
      validate_resource_row(&ResourceRow {
        state,
        ..valid_res.clone()
      })
      .is_ok(),
      "valid resource state {state} must pass"
    );
  }
  assert!(
    validate_resource_row(&ResourceRow {
      state: RESOURCE_STATE_PROVISIONING + 1,
      ..valid_res
    })
    .is_err()
  );
  let valid_rule = TriggerRuleRecord {
    rule_id: 5,
    tenant_id: 7,
    scope: 0,
    engine_mask: 1,
    source_prefix: "s3/".into(),
    event_mask: 1,
    target_path: "ops/handler".into(),
    max_depth: TRIGGER_HARD_MAX_DEPTH,
    timeout_ms: 1000,
    max_attempts: 3,
    base_backoff_ms: 50,
    enabled: true,
    created_ms: 100,
    is_alert_rule: false,
  };
  assert!(validate_trigger_rule_row(&valid_rule).is_ok());
  assert!(
    validate_trigger_rule_row(&TriggerRuleRecord {
      max_depth: TRIGGER_HARD_MAX_DEPTH + 1,
      ..valid_rule.clone()
    })
    .is_err()
  );
  assert!(
    validate_trigger_rule_row(&TriggerRuleRecord {
      target_path: "invalid path with space".into(),
      ..valid_rule
    })
    .is_err()
  );
  let table = DummyOutboxTable(OUTBOX_SCHEMA.to_table_meta());
  let entry = OutboxEntry {
    next_attempt_ms: 500,
    event_id: 42,
    tenant_id: 1,
    ..OutboxEntry::default()
  };
  let origin = TenantId::new(9).expect("non-zero tenant");
  let (kv_key, kv_val) = encode_outbox_row_with(&table, origin, &entry).unwrap();
  assert!(kv_key.starts_with(ShardKey::from_u64(9).as_slice()));
  assert!(!kv_val.is_empty());

  let engine = MemRelEngine::new();
  for schema in CONTROL_PLANE_SCHEMA_LI {
    engine.register_static_table(schema);
    engine.register_table(schema.to_table_meta());
  }
  block_on(Box::pin(async {
    let mut txn = engine
      .begin(
        TenantId::ROOT,
        DatabaseId::new(0),
        SchemaId::new(0),
        GrantRow::TABLE,
      )
      .await
      .unwrap();
    let grant = GrantRow {
      grant_id: 1,
      ..valid_grant.clone()
    };
    insert_grant(&mut txn, &grant).await.unwrap();
    assert!(matches!(
      insert_grant(&mut txn, &grant).await,
      Err(RelErr::AlreadyExists(_))
    ));
    txn.commit().await.unwrap();
  }));
}

#[test]
fn gv1_01_cron_wire_action_evolution_roundtrip() {
  #[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
  #[icode(default)]
  struct CronEngineCmdPayloadV2 {
    engine_kind: u8,
    db_name: String,
    username: String,
    cmd: String,
    timeout_ms: u32,
  }

  #[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
  #[icode(default)]
  struct CronWorkerFnPayloadV2 {
    target: String,
    payload: Vec<u8>,
    priority: u8,
  }

  #[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
  #[icode(extensible)]
  enum CronWireActionV2 {
    EngineCmd(CronEngineCmdPayloadV2),
    WorkerFn(CronWorkerFnPayloadV2),
    Ping(u64),
  }
  let db_v1 = CronWireAction::EngineCmd(CronEngineCmdPayload {
    engine_kind: 1,
    db_name: "app".into(),
    username: "postgres".into(),
    cmd: "SELECT 1".into(),
  });
  let db_raw = db_v1.encode();
  let decoded_db_v2: CronWireActionV2 = icode::decode(&db_raw[4..]).unwrap();
  assert_eq!(
    decoded_db_v2,
    CronWireActionV2::EngineCmd(CronEngineCmdPayloadV2 {
      engine_kind: 1,
      db_name: "app".into(),
      username: "postgres".into(),
      cmd: "SELECT 1".into(),
      timeout_ms: 0,
    })
  );
  let worker_v1 = CronWireAction::WorkerFn(CronWorkerFnPayload {
    target: "ops/scan".into(),
    payload: vec![7, 8, 9],
  });
  let worker_raw = worker_v1.encode();
  let decoded_worker_v2: CronWireActionV2 = icode::decode(&worker_raw[4..]).unwrap();
  assert_eq!(
    decoded_worker_v2,
    CronWireActionV2::WorkerFn(CronWorkerFnPayloadV2 {
      target: "ops/scan".into(),
      payload: vec![7, 8, 9],
      priority: 0,
    })
  );
  let mut db_v2_wire = Vec::from(&db_raw[..4]);
  db_v2_wire.extend_from_slice(&icode::encode(&CronWireActionV2::EngineCmd(
    CronEngineCmdPayloadV2 {
      engine_kind: 1,
      db_name: "app".into(),
      username: "postgres".into(),
      cmd: "SELECT 1".into(),
      timeout_ms: 500,
    },
  )));
  assert_eq!(CronWireAction::decode(&db_v2_wire).unwrap(), db_v1);

  let mut worker_v2_wire = Vec::from(&db_raw[..4]);
  worker_v2_wire.extend_from_slice(&icode::encode(&CronWireActionV2::WorkerFn(
    CronWorkerFnPayloadV2 {
      target: "ops/scan".into(),
      payload: vec![7, 8, 9],
      priority: 5,
    },
  )));
  assert_eq!(CronWireAction::decode(&worker_v2_wire).unwrap(), worker_v1);
  let mut unknown_v2_wire = Vec::from(&db_raw[..4]);
  unknown_v2_wire.extend_from_slice(&icode::encode(&CronWireActionV2::Ping(99)));
  assert!(CronWireAction::decode(&unknown_v2_wire).is_err());
}

#[test]
fn cron_codec_round_trips_shared_rows_and_actions() {
  let job_id = JobId::new(7).unwrap();
  let tenant_id = TenantId::new(3).unwrap();
  let action = CronAction::EngineCmd {
    engine: CronEngineKind::Pg,
    db_name: "app".into(),
    cmd: "SELECT 1".into(),
  };
  let meta = CronJobMeta {
    job_id,
    tenant_id,
    username: "postgres".into(),
    name: "nightly".into(),
    expr: "0 0 * * *".into(),
    tz_offset_sec: 60,
    action: action.clone(),
    enabled: true,
    next_fire_sec: 1_700_086_400,
  };
  assert_eq!(
    action_from_wire(wire_from_action(&action, "postgres")).unwrap(),
    action
  );
  let row = job_to_row(&meta, None, 9);
  assert_eq!(row.username, "postgres");
  assert_eq!(row.action, wire_from_action(&action, "postgres").encode());
  let encoded = encode_job_row(&row).unwrap();
  let job_key = row.key();
  let decoded = decode_job_row(
    job_key.shard_key().as_slice(),
    job_key.to_handle().as_slice(),
    &encoded,
  )
  .unwrap();
  assert_eq!(decoded, row);
  assert_eq!(row_to_job(&decoded).unwrap(), meta);
  let run = CronRunRow {
    job_id: job_id.get(),
    fire_sec: 100,
    tenant_id: tenant_id.get(),
    node_id: 2,
    state: CRON_RUN_RUNNING,
    claim_gen: 4,
    lease_until_ms: 500,
    attempt: 2,
    finished_sec: 0,
    err_msg: None,
    engine_kind: 1,
    username: "postgres".into(),
    db_name: "app".into(),
    command: "SELECT 1".into(),
    job_pid: 0,
    return_message: String::new(),
  };
  let run_encoded = encode_run_row(&run).unwrap();
  let run_key = run.key();
  let run_decoded = decode_run_row(
    run_key.shard_key().as_slice(),
    run_key.to_handle().as_slice(),
    &run_encoded,
  )
  .unwrap();
  assert_eq!(run_decoded, run);
  let record = row_to_run(&run_decoded).unwrap();
  assert_eq!(record.job_id, job_id);
  assert_eq!(record.node_id, NodeId::new(2));
  assert_eq!(record.status, CronRunStatus::Running);
}
