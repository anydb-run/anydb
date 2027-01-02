use std::error::Error;

use anydb_spi_cron::{
  CronAction, CronEngineKind, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
};
use anydb_spi_rel::{
  CRON_JOB_IDX_DUE, CRON_JOB_IDX_NAME, CRON_JOB_SCHEMA, CRON_RUN_FAILED, CRON_RUN_IDX_STATE_LEASE,
  CRON_RUN_ORPHANED, CRON_RUN_RUNNING, CRON_RUN_SCHEMA, CRON_RUN_SUCCEEDED, CdcMode, CronJobRow,
  CronJobRowKey, CronRunRow, CronRunRowKey, KeyBuilder, RelKey, RelResult, RelRow, RowBuilder,
  RowKeyAad, ShardKey, StaticHandleLayout, StaticTable, TableKind, WritePolicy,
  decode_static_row_with_aad, job_to_row_at, ordkey, row_to_job, row_to_run, static_row_aad_key,
};
use anydb_spi_type::{
  ColId, IndexId, JobId, KeyBuf, KeyspaceId, NodeId, RowScratch, SqlType, TableId, TenantId,
};

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn job_id(raw: u64) -> JobId {
  JobId::new(raw).expect("non-zero job id")
}

fn job_meta() -> CronJobMeta {
  CronJobMeta {
    job_id: job_id(7),
    tenant_id: tenant(3),
    username: Box::from("alice"),
    name: Box::from("nightly"),
    expr: Box::from("0 0 * * *"),
    tz_offset_sec: 3600,
    action: CronAction::EngineCmd {
      engine: CronEngineKind::Pg,
      db_name: Box::from("app_db"),
      cmd: Box::from("SELECT 1"),
    },
    enabled: true,
    next_fire_sec: 1_767_225_900,
  }
}

#[test]
fn cron_row_schemas_keep_r03_ids_and_index_layout() {
  assert_eq!(CRON_JOB_SCHEMA, CronJobRow::SCHEMA);
  assert_eq!(CRON_JOB_SCHEMA.table_id, TableId::new(20));
  assert_eq!(CRON_JOB_SCHEMA.name, "cron_job");
  assert_eq!(CRON_JOB_SCHEMA.kind, TableKind::Static);
  assert_eq!(CRON_JOB_SCHEMA.shard_by, &[ColId::new(2)]);
  assert_eq!(
    CRON_JOB_SCHEMA.handle,
    StaticHandleLayout::IntPk(ColId::new(1))
  );
  assert_eq!(CRON_JOB_SCHEMA.cdc_mode, CdcMode::Row);
  assert_eq!(CRON_JOB_SCHEMA.write_policy, WritePolicy::ControlPlaneOnly);
  assert_eq!(CRON_JOB_SCHEMA.col_li.len(), 16);
  assert_eq!(CRON_JOB_IDX_NAME, IndexId::new(1));
  assert_eq!(CRON_JOB_IDX_DUE, IndexId::new(2));
  let name_idx = &CRON_JOB_SCHEMA.index_li[0];
  assert_eq!(name_idx.index_id, CRON_JOB_IDX_NAME);
  assert_eq!(
    name_idx.key_col_li,
    &[ColId::new(2), ColId::new(14), ColId::new(3)]
  );
  assert!(name_idx.unique);
  let due_idx = &CRON_JOB_SCHEMA.index_li[1];
  assert_eq!(due_idx.index_id, CRON_JOB_IDX_DUE);
  assert_eq!(
    due_idx.key_col_li,
    &[ColId::new(2), ColId::new(7), ColId::new(8)]
  );
  assert!(!due_idx.unique);

  assert_eq!(CRON_RUN_SCHEMA, CronRunRow::SCHEMA);
  assert_eq!(CRON_RUN_SCHEMA.table_id, TableId::new(21));
  assert_eq!(CRON_RUN_SCHEMA.name, "cron_run");
  assert_eq!(CRON_RUN_SCHEMA.shard_by, &[ColId::new(3)]);
  const RUN_PK: &[ColId] = &[ColId::new(1), ColId::new(2)];
  assert_eq!(CRON_RUN_SCHEMA.handle, StaticHandleLayout::CommonPk(RUN_PK));
  assert_eq!(CRON_RUN_SCHEMA.write_policy, WritePolicy::ReadOnly);
  assert_eq!(CRON_RUN_SCHEMA.col_li.len(), 16);
  assert!(
    !CRON_RUN_SCHEMA.col_li[9].not_null,
    "err_msg stays nullable"
  );
  assert_eq!(CRON_RUN_SCHEMA.col_li[9].ty, SqlType::Text);
  assert_eq!(CRON_RUN_IDX_STATE_LEASE, IndexId::new(1));
  let lease_idx = &CRON_RUN_SCHEMA.index_li[0];
  assert_eq!(
    lease_idx.key_col_li,
    &[ColId::new(3), ColId::new(5), ColId::new(7)]
  );
  assert!(!lease_idx.unique);
}

#[test]
fn cron_row_keys_keep_signed_int_and_composite_handles() -> RelResult<()> {
  let job_key = CronJobRowKey {
    tenant_id: 3,
    job_id: 7,
  };
  assert_eq!(job_key.shard_key(), ShardKey::from_u64(3));
  let mut job_buf = KeyBuf::new();
  job_key.encode(&mut KeyBuilder::new(&mut job_buf));
  assert_eq!(job_buf.as_slice(), ordkey::encode_i64_arr(7).as_slice());
  assert_eq!(
    CronJobRowKey::decode(job_buf.as_slice())?,
    CronJobRowKey {
      tenant_id: 0,
      job_id: 7,
    }
  );
  assert!(CronJobRowKey::decode(&job_buf.as_slice()[..4]).is_err());

  let run_key = CronRunRowKey {
    tenant_id: 3,
    job_id: 7,
    fire_sec: -5,
  };
  let mut expected = Vec::new();
  expected.extend_from_slice(&ordkey::encode_u64_arr(7));
  expected.extend_from_slice(&ordkey::encode_i64_arr(-5));
  assert_eq!(run_key.to_handle().as_slice(), expected.as_slice());
  assert_eq!(
    CronRunRowKey::decode(expected.as_slice())?,
    CronRunRowKey {
      tenant_id: 0,
      job_id: 7,
      fire_sec: -5,
    }
  );
  let mut trailing = expected.clone();
  trailing.push(0);
  assert!(CronRunRowKey::decode(&trailing).is_err());
  assert!(CronRunRowKey::decode(&expected[..12]).is_err());
  Ok(())
}

fn roundtrip_job(row: &CronJobRow) -> RelResult<CronJobRow> {
  let key = row.key();
  let kv_key = static_row_aad_key(
    CronJobRow::TABLE,
    key.shard_key().as_slice(),
    key.to_handle().as_slice(),
  )?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut buf = Vec::new();
  row.encode(&mut RowBuilder::new_with_aad(&mut buf, aad))?;
  let mut scratch = RowScratch::new();
  decode_static_row_with_aad::<CronJobRow>(&buf, &mut scratch, aad)
}

fn roundtrip_run(row: &CronRunRow) -> RelResult<CronRunRow> {
  let key = row.key();
  let kv_key = static_row_aad_key(
    CronRunRow::TABLE,
    key.shard_key().as_slice(),
    key.to_handle().as_slice(),
  )?;
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  let mut buf = Vec::new();
  row.encode(&mut RowBuilder::new_with_aad(&mut buf, aad))?;
  let mut scratch = RowScratch::new();
  decode_static_row_with_aad::<CronRunRow>(&buf, &mut scratch, aad)
}

#[test]
fn cron_job_row_contract_roundtrip_keeps_owner_epoch_and_timestamps() -> Result<(), Box<dyn Error>>
{
  let meta = job_meta();
  let created = job_to_row_at(&meta, None, 9, 1_000);
  assert_eq!(created.owner_epoch, 9);
  assert_eq!(created.created_ms, 1_000);
  assert_eq!(created.updated_ms, 1_000);
  assert_eq!(created.lease_until_ms, 0);
  assert_eq!(created.engine_kind, CronEngineKind::Pg.as_u8());
  assert_eq!(created.username, "alice");
  assert_eq!(created.db_name, "app_db");
  assert_eq!(created.command, "SELECT 1");
  assert_eq!(roundtrip_job(&created)?, created);
  assert_eq!(row_to_job(&created)?, meta);

  // Re-persisting the same job keeps ownership timestamps and the lease deadline.
  let mut leased = created.clone();
  leased.lease_until_ms = 2_500;
  let updated = job_to_row_at(&meta, Some(&leased), 10, 2_000);
  assert_eq!(updated.owner_epoch, 10);
  assert_eq!(updated.created_ms, 1_000);
  assert_eq!(updated.updated_ms, 2_000);
  assert_eq!(updated.lease_until_ms, 2_500);
  assert_eq!(row_to_job(&roundtrip_job(&updated)?)?, meta);
  Ok(())
}

#[test]
fn cron_run_row_roundtrip_maps_states_and_results() -> Result<(), Box<dyn Error>> {
  let running = CronRunRow {
    job_id: 7,
    fire_sec: 1_767_225_900,
    tenant_id: 3,
    node_id: 11,
    state: CRON_RUN_RUNNING,
    claim_gen: 2,
    lease_until_ms: 2_500,
    attempt: 2,
    finished_sec: 0,
    err_msg: None,
    engine_kind: CronEngineKind::Pg.as_u8(),
    username: String::from("alice"),
    db_name: String::from("app_db"),
    command: String::from("SELECT 1"),
    job_pid: 0,
    return_message: String::new(),
  };
  assert_eq!(roundtrip_run(&running)?, running);
  let record = row_to_run(&running)?;
  assert_eq!(record.status, CronRunStatus::Running);
  assert_eq!(record.claim_gen, 2);
  assert_eq!(record.attempt, 2);
  assert_eq!(record.node_id, NodeId::new(11));

  // Orphaned rows always map to Failed regardless of lease_until_ms.
  let mut orphaned_live = running.clone();
  orphaned_live.state = CRON_RUN_ORPHANED;
  assert_eq!(row_to_run(&orphaned_live)?.status, CronRunStatus::Failed);
  orphaned_live.lease_until_ms = 0;
  assert_eq!(row_to_run(&orphaned_live)?.status, CronRunStatus::Failed);

  // Zero attempt must be rejected rather than silently rewritten to 1.
  let mut zero_attempt = running.clone();
  zero_attempt.attempt = 0;
  assert!(row_to_run(&zero_attempt).is_err());

  let finished = CronRunRow {
    state: CRON_RUN_SUCCEEDED,
    finished_sec: 1_767_225_960,
    lease_until_ms: 0,
    job_pid: 4242,
    return_message: String::from("1 row"),
    ..running.clone()
  };
  assert_eq!(roundtrip_run(&finished)?, finished);
  let record = row_to_run(&finished)?;
  assert_eq!(record.status, CronRunStatus::Succeeded);
  assert_eq!(record.finished_sec, 1_767_225_960);
  assert_eq!(record.job_pid, 4242);
  assert_eq!(&*record.return_message, "1 row");

  let failed = CronRunRow {
    state: CRON_RUN_FAILED,
    finished_sec: 1_767_225_990,
    err_msg: Some(String::from("timeout")),
    ..running
  };
  assert_eq!(roundtrip_run(&failed)?, failed);
  let record = row_to_run(&failed)?;
  assert_eq!(record.status, CronRunStatus::Failed);
  assert_eq!(record.err_msg.as_deref(), Some("timeout"));

  let mut unknown = failed;
  unknown.state = 99;
  assert!(row_to_run(&unknown).is_err());
  Ok(())
}

#[test]
fn corrupt_cron_action_header_and_cross_column_drift_are_rejected() {
  use anydb_spi_rel::CronWireAction;

  let row = job_to_row_at(&job_meta(), None, 1, 10);
  assert!(row.action.len() > anydb_spi_type::ANYFRAME_V1_HDR_LEN);

  // Magic bit flip, truncated frame, trailing byte, and payload flip must all fail.
  let mut bad_magic = row.clone();
  bad_magic.action[3] ^= 0xff;
  assert!(row_to_job(&bad_magic).is_err());

  let mut truncated = row.clone();
  truncated.action.pop();
  assert!(row_to_job(&truncated).is_err());

  let mut trailing = row.clone();
  trailing.action.push(0);
  assert!(row_to_job(&trailing).is_err());

  let mut bad_body = row.clone();
  let last = bad_body.action.len() - 1;
  bad_body.action[last] ^= 0xff;
  assert!(CronWireAction::decode(&bad_body.action).is_err());

  // Cross-column drift between CronJobRow and CronWireAction must be rejected.
  let mut bad_cmd = row.clone();
  bad_cmd.command = String::from("SELECT 2");
  assert!(row_to_job(&bad_cmd).is_err());

  let mut bad_db = row.clone();
  bad_db.db_name = String::from("other_db");
  assert!(row_to_job(&bad_db).is_err());

  let mut bad_user = row;
  bad_user.username = String::from("bob");
  assert!(row_to_job(&bad_user).is_err());

  // Zero identifiers cannot map back to a valid task or run contract.
  let record: CronResult<CronRunRecord> = row_to_run(&CronRunRow::default());
  assert!(record.is_err());
}

#[test]
fn resource_and_tenant_reject_missing_or_null_not_null_cols() -> RelResult<()> {
  use anydb_spi_rel::{RelErr, ResourceRow, SpiRowCodec, TenantRow, encode_spi_row};
  use anydb_spi_type::{ColId, OwnedDatum, RowCodec};

  let res_base = [
    (ColId::new(1), OwnedDatum::Uint8(1)),
    (ColId::new(2), OwnedDatum::Uint8(1)),
    (ColId::new(3), OwnedDatum::Text(Box::from("pg"))),
    (ColId::new(4), OwnedDatum::Uint2(1)),
    (ColId::new(5), OwnedDatum::Text(Box::from("db1"))),
    (ColId::new(6), OwnedDatum::Uint8(1)),
    (ColId::new(7), OwnedDatum::Uint1(0)),
    (ColId::new(8), OwnedDatum::Uint1(0)),
    (ColId::new(9), OwnedDatum::Bytea(Box::from(&[][..]))),
    (ColId::new(10), OwnedDatum::Uint8(100)),
    (ColId::new(11), OwnedDatum::Null),
  ];
  let codec = SpiRowCodec;
  let res_missing = encode_spi_row(&res_base)?;
  let mut scratch = RowScratch::new();
  let decoded_missing = codec
    .decode_row(&[], &res_missing, &[], &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into()))?;
  assert!(ResourceRow::decode(&decoded_missing).is_err());

  let mut res_null_cols = res_base.to_vec();
  for id in 12..=15 {
    res_null_cols.push((ColId::new(id), OwnedDatum::Null));
  }
  let res_null = encode_spi_row(&res_null_cols)?;
  let decoded_null = codec
    .decode_row(&[], &res_null, &[], &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into()))?;
  assert!(ResourceRow::decode(&decoded_null).is_err());

  let tenant_arr = anydb_spi_rel::encode_u64_array(&[1]);
  let ten_base = [
    (ColId::new(1), OwnedDatum::Uint8(1)),
    (ColId::new(2), OwnedDatum::Uint8(0)),
    (ColId::new(3), OwnedDatum::Uint1(0)),
    (
      ColId::new(4),
      OwnedDatum::Array(anydb_spi_rel::array_ref_from_bytes(&tenant_arr).to_owned_buf()),
    ),
    (ColId::new(5), OwnedDatum::Text(Box::from("root"))),
    (ColId::new(6), OwnedDatum::Null),
    (ColId::new(7), OwnedDatum::Bool(false)),
    (ColId::new(8), OwnedDatum::Bool(false)),
    (ColId::new(9), OwnedDatum::Bool(false)),
    (ColId::new(10), OwnedDatum::Uint8(1)),
    (ColId::new(11), OwnedDatum::Uint8(1000)),
    (ColId::new(12), OwnedDatum::Uint4(10)),
    (ColId::new(13), OwnedDatum::Uint4(10)),
    (ColId::new(14), OwnedDatum::Uint8(1)),
    (ColId::new(15), OwnedDatum::Uint8(0)),
    (ColId::new(16), OwnedDatum::Bool(false)),
    (ColId::new(17), OwnedDatum::Uint8(100)),
    (ColId::new(18), OwnedDatum::Uint8(100)),
  ];
  let ten_missing = encode_spi_row(&ten_base)?;
  let decoded_ten_missing = codec
    .decode_row(&[], &ten_missing, &[], &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into()))?;
  assert!(TenantRow::decode(&decoded_ten_missing).is_err());

  let mut ten_null_cols = ten_base.to_vec();
  for id in 19..=22 {
    ten_null_cols.push((ColId::new(id), OwnedDatum::Null));
  }
  let ten_null = encode_spi_row(&ten_null_cols)?;
  let decoded_ten_null = codec
    .decode_row(&[], &ten_null, &[], &mut scratch)
    .map_err(|err| RelErr::TypeMismatch(err.to_string().into()))?;
  assert!(TenantRow::decode(&decoded_ten_null).is_err());
  Ok(())
}

#[test]
fn signed_int_pk_sys_rows_reject_high_bit_ids_and_try_start_builds_empty_row() -> RelResult<()> {
  use anydb_spi_rel::{
    ResourceRow, ResourceRowKey, TenantRow, TenantRowKey, TriggerRuleRecord, TriggerRuleRecordKey,
  };

  let over = (i64::MAX as u64) + 1;
  let over_handle = (over ^ (1_u64 << 63)).to_be_bytes();
  assert!(TenantRowKey::decode(&over_handle).is_err());
  assert!(ResourceRowKey::decode(&over_handle).is_err());
  assert!(TriggerRuleRecordKey::decode(&over_handle).is_err());

  let mut buf = Vec::new();
  let bad_tenant = TenantRow {
    tenant_id: over,
    ..TenantRow::default()
  };
  assert!(bad_tenant.encode(&mut RowBuilder::new(&mut buf)).is_err());
  let bad_res = ResourceRow {
    resource_id: over,
    ..ResourceRow::default()
  };
  assert!(bad_res.encode(&mut RowBuilder::new(&mut buf)).is_err());
  let bad_rule = TriggerRuleRecord {
    rule_id: over,
    ..TriggerRuleRecord::default()
  };
  assert!(bad_rule.encode(&mut RowBuilder::new(&mut buf)).is_err());

  buf.clear();
  let mut builder = RowBuilder::new(&mut buf);
  builder.try_start_row(0)?;
  builder.finish()?;
  assert_eq!(anydb_spi_rel::decode_spi_row(&buf)?, Vec::new());

  buf.clear();
  let mut schema_builder = RowBuilder::new(&mut buf);
  schema_builder.try_start_schema(&[])?;
  schema_builder.finish()?;
  assert_eq!(anydb_spi_rel::decode_spi_row(&buf)?, Vec::new());
  Ok(())
}
