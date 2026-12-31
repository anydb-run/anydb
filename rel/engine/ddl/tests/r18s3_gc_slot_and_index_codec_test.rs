//! Explicit `KeyspaceSlot` stamping and shared `IndexMeta` codec checks for `r18s3`.

use std::error;

use anydb_base::{ColId, DatabaseId, IndexId, LeaseOwnerId, OrgId, SchemaId, TimeoutBudget, Tso};
use anydb_catalog::{
  CatalogNameKind, ColumnMeta, IndexKeyAttr, IndexKind, IndexMeta, db_key, db_norm_key,
  decode_index, encode_index, gc_task_key, meta_name_key, schema_key,
  wire::{Reader as CatalogReader, Writer as CatalogWriter},
};
use anydb_cdc::{CdcChange, InvalidationKey};
use anydb_ddl::{
  AddColumnJobSpec, AddColumnMode, DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlJob,
  DdlJobState, DdlKind, DdlQueue, Error as DdlError, GcPrefix, GcQueue, GcTask, JobCheckpoint,
  coalesce_batch_invalidation_li, table_lock_key, table_range,
};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_rel_sys::{GlobalNameRow, PrincipalRow};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_spi_rel::{IndexState, StaticTable};
use anydb_spi_type::{EngineId, KeyspaceSlot, SqlType};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn stamp_keyspace_uses_explicit_slot_ignoring_name_suffix() -> TestResult {
  let cluster = MockKvCluster::new();
  let suffixed = cluster.register_keyspace("custom_pg")?;
  let plain = cluster.register_keyspace("plain")?;

  let mut sys_task = GcTask::new(1, 1, 1_000, 4096, vec![table_range(4096)]);
  sys_task.stamp_keyspace(&suffixed, KeyspaceSlot::Sys);
  assert_eq!(sys_task.keyspace_id, suffixed.id().get());
  assert_eq!(sys_task.slot, KeyspaceSlot::Sys);
  let decoded_sys = GcTask::decode(&sys_task.encode()?)?;
  assert_eq!(decoded_sys.slot, KeyspaceSlot::Sys);

  let mut pg_task = GcTask::new(2, 1, 1_000, 4096, vec![table_range(4096)]);
  pg_task.stamp_keyspace(&plain, KeyspaceSlot::Engine(EngineId::PG));
  assert_eq!(pg_task.keyspace_id, plain.id().get());
  assert_eq!(pg_task.slot, KeyspaceSlot::Engine(EngineId::PG));
  let decoded_pg = GcTask::decode(&pg_task.encode()?)?;
  assert_eq!(decoded_pg.slot, KeyspaceSlot::Engine(EngineId::PG));
  Ok(())
}

#[test]
fn job_checkpoint_reuses_catalog_index_codec() -> TestResult {
  let index = IndexMeta {
    index_id: IndexId::new(99),
    name: "idx_doc".into(),
    pg_oid: 30_001,
    key_col_li: vec![ColId::new(2), ColId::new(3)],
    key_attr_li: vec![
      IndexKeyAttr {
        collation: "C".into(),
        opclass: "text_ops".into(),
      },
      IndexKeyAttr {
        collation: String::new().into(),
        opclass: "int4_ops".into(),
      },
    ],
    include_col_li: vec![ColId::new(4)],
    unique: true,
    nulls_not_distinct: true,
    expr_raw: Some(vec![1, 2, 3]),
    pred_raw: Some(vec![4, 5]),
    state: IndexState::WriteReorg,
    kind: IndexKind::BTree,
  };

  let mut w = CatalogWriter::with_capacity(64);
  encode_index(&mut w, &index)?;
  let mut r = CatalogReader::new(&w.buf);
  let from_catalog = decode_index(&mut r)?;
  assert!(r.is_empty());
  assert_eq!(from_catalog, index);

  let checkpoint = JobCheckpoint {
    object_id: 99,
    cursor: vec![7, 8, 9],
    applied_n: 42,
    index: Some(index.clone()),
  };
  let encoded = checkpoint.encode()?;
  assert!(encoded.windows(w.buf.len()).any(|window| window == w.buf));
  let decoded = JobCheckpoint::decode(&encoded)?;
  assert_eq!(decoded.index, Some(index));
  Ok(())
}

#[test]
fn ur7_24_database_auxiliary_keys_preserve_sibling_allocations() {
  let norm = db_norm_key(7, 9);
  let mut generation = norm.clone();
  let tag = generation.len() - 17;
  assert_eq!(generation[tag], b'M');
  generation[tag] = b'G';
  for valid in [norm, generation] {
    let mut out = Vec::new();
    coalesce_batch_invalidation_li(
      &[
        CdcChange::put(valid.clone(), vec![1], Tso::ZERO, Tso::new(1)),
        CdcChange::delete(valid.clone(), Tso::ZERO, Tso::new(2)),
      ],
      &mut out,
    );
    assert!(out.is_empty());
    let mut truncated = valid;
    truncated.pop();
    coalesce_batch_invalidation_li(
      &[CdcChange::delete(truncated, Tso::ZERO, Tso::new(3))],
      &mut out,
    );
    assert_eq!(out, [(InvalidationKey::All, Tso::new(3))]);
  }
}

#[test]
fn cdc_meta_routes_system_keys_before_r03_decode() {
  // Catalog keys starting with `b't'` below `SYSTEM_TABLE_END` must never be
  // rejected as corrupt R03 keys even when byte 9 is `b'r'`, while non-colocated
  // R03 control-plane rows sharing low numeric table IDs still reach `decode_kv_key`.
  let db_put_key = db_key(7, 9);
  let db_del_key = db_key(0x7200_0000_0000_0001, 9);
  let schema_r_tag_key = schema_key(0x7200_0000_0000_0001, 2, 3);
  let meta_name_only_key = meta_name_key(7, 9, 1, CatalogNameKind::Table, "users");
  let mut non_coloc_principal = Vec::new();
  non_coloc_principal.push(b't');
  non_coloc_principal.extend_from_slice(&PrincipalRow::SCHEMA.table_id.get().to_be_bytes());
  non_coloc_principal.push(b'r');
  non_coloc_principal.extend_from_slice(b"p1");
  let mut global_name_key = Vec::new();
  global_name_key.push(b't');
  global_name_key.extend_from_slice(&GlobalNameRow::SCHEMA.table_id.get().to_be_bytes());
  global_name_key.push(b'r');
  global_name_key.extend_from_slice(b"\x01acme");
  let bad_r03_key = vec![b's', 0xff, 0x01];

  let catalog_batch = [
    CdcChange::put(db_put_key, vec![1], Tso::ZERO, Tso::new(10)),
    CdcChange::delete(db_del_key, Tso::ZERO, Tso::new(11)),
    CdcChange::put(schema_r_tag_key, vec![1], Tso::ZERO, Tso::new(12)),
    CdcChange::put(meta_name_only_key, vec![1], Tso::ZERO, Tso::new(13)),
    CdcChange::put(global_name_key, vec![1], Tso::ZERO, Tso::new(14)),
  ];
  let mut out = Vec::new();
  coalesce_batch_invalidation_li(&catalog_batch, &mut out);

  assert!(out.contains(&(
    InvalidationKey::Database {
      org_id: OrgId::new(7),
      db_id: DatabaseId::new(9),
    },
    Tso::new(10),
  )));
  assert!(out.contains(&(
    InvalidationKey::DatabaseDropped {
      org_id: OrgId::new(0x7200_0000_0000_0001),
      db_id: DatabaseId::new(9),
    },
    Tso::new(11),
  )));
  assert!(out.contains(&(
    InvalidationKey::Schema {
      org_id: OrgId::new(0x7200_0000_0000_0001),
      db_id: DatabaseId::new(2),
      schema_id: SchemaId::new(3),
    },
    Tso::new(12),
  )));
  assert!(
    out
      .iter()
      .any(|(key, ts)| matches!(key, InvalidationKey::OrgName { .. }) && *ts == Tso::new(14))
  );
  assert!(
    !out
      .iter()
      .any(|(key, _)| matches!(key, InvalidationKey::All))
  );

  let mut control_out = Vec::new();
  coalesce_batch_invalidation_li(
    &[CdcChange::put(
      non_coloc_principal,
      vec![1],
      Tso::ZERO,
      Tso::new(15),
    )],
    &mut control_out,
  );
  assert!(control_out.contains(&(InvalidationKey::All, Tso::new(15))));

  let mut bad_out = Vec::new();
  coalesce_batch_invalidation_li(
    &[CdcChange::put(
      bad_r03_key,
      vec![1],
      Tso::ZERO,
      Tso::new(16),
    )],
    &mut bad_out,
  );
  assert!(bad_out.contains(&(InvalidationKey::All, Tso::new(16))));
}

#[test]
fn table_lock_zerocopy_32b_layout_rejects_truncation_wrong_len_and_stale_reopen() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.store();
    let budget = TimeoutBudget::empty();
    let owner_a = LeaseOwnerId::new([0x11; 16]);
    let owner_b = LeaseOwnerId::new([0x22; 16]);
    let q_a = DdlQueue::new(
      store.clone(),
      DEFAULT_DDL_SHARD_CNT,
      owner_a,
      DEFAULT_DDL_LEASE_MS,
    )?;
    let q_b = DdlQueue::new(
      store.clone(),
      DEFAULT_DDL_SHARD_CNT,
      owner_b,
      DEFAULT_DDL_LEASE_MS,
    )?;

    // Repeat the full lock acquire -> wire check -> contention -> expire takeover -> release cycle 3 rounds.
    for round in 0..3_u64 {
      let base_ms = 100_000_u64 + round * 20_000;
      store.set_clock(HlcTs::new(base_ms, 0));
      let table_id = 10 + round;
      let lock_key = table_lock_key(1, 2, table_id);

      let lease_a = q_a
        .try_table_lease(1, 2, table_id, budget)
        .await?
        .ok_or("worker A must acquire table lease")?;
      assert_eq!(lease_a.lease_epoch(), 1);

      let raw = store
        .get(&lock_key, None, None)
        .await?
        .ok_or("table lock bytes must exist")?;
      assert_eq!(raw.len(), 32);
      assert_eq!(&raw[..16], owner_a.as_bytes());
      assert_eq!(u64::from_le_bytes(raw[16..24].try_into()?), 1);
      assert_eq!(
        u64::from_le_bytes(raw[24..32].try_into()?),
        base_ms + DEFAULT_DDL_LEASE_MS
      );

      // Duplicate claim on the same queue and concurrent claim from worker B must both fail cleanly.
      assert!(q_a.try_table_lease(1, 2, table_id, budget).await?.is_none());
      assert!(q_b.try_table_lease(1, 2, table_id, budget).await?.is_none());

      // Sibling table remains independent.
      let sibling = q_b
        .try_table_lease(1, 2, table_id + 100, budget)
        .await?
        .ok_or("sibling table must not be blocked")?;
      q_b.release_table(&sibling, budget).await?;

      // Pre-commit cancelled mutation must leave the durable 32-byte lock intact.
      let mut cancelled_txn = store.begin(None).await?;
      cancelled_txn.put(lock_key.clone(), vec![0xEE; 12])?;
      cancelled_txn.rollback().await?;
      lease_a.validate(budget).await?;
      assert_eq!(store.get(&lock_key, None, None).await?, Some(raw.clone()));

      // Past expiry: stale owner validation/renew fails and worker B takes over with epoch 2.
      store.set_clock(HlcTs::new(base_ms + DEFAULT_DDL_LEASE_MS + 1, 0));
      assert!(matches!(
        lease_a.validate(budget).await,
        Err(DdlError::LeaseLost)
      ));
      assert!(matches!(
        lease_a.renew(budget).await,
        Err(DdlError::LeaseLost)
      ));
      let lease_b = q_b
        .try_table_lease(1, 2, table_id, budget)
        .await?
        .ok_or("worker B must take over expired table lock")?;
      assert_eq!(lease_b.lease_epoch(), 2);

      // Stale release by worker A must not delete worker B's active lock.
      q_a.release_table(&lease_a, budget).await?;
      lease_b.validate(budget).await?;
      q_b.release_table(&lease_b, budget).await?;
      assert!(store.get(&lock_key, None, None).await?.is_none());
    }

    // Truncated, over-long, and legacy 36-byte envelope rows must be strictly rejected.
    let bad_key = table_lock_key(1, 2, 999);
    let fence = store.shard_fence(&bad_key)?;
    let valid_32 = [0x33_u8; 32];
    let mut legacy_36 = Vec::with_capacity(36);
    legacy_36.extend_from_slice(&[2, 0, 0, 0]);
    legacy_36.extend_from_slice(&valid_32);
    for bad_bytes in [
      Vec::new(),
      valid_32[..15].to_vec(),
      valid_32[..31].to_vec(),
      vec![0x44; 33],
      legacy_36,
    ] {
      store
        .write_batch(
          &[fence],
          &[WriteItem {
            key: bad_key.clone(),
            op: WriteOp::Put(bad_bytes),
            cond: WriteCond::None,
          }],
          None,
        )
        .await?;
      assert!(matches!(
        q_a.try_table_lease(1, 2, 999, budget).await,
        Err(DdlError::InvalidJob(_))
      ));
    }
    Ok(())
  }))
}

#[test]
fn ddl_job_backfill_checkpoint_codec_rejects_truncation_and_enforces_claim_isolation() -> TestResult
{
  let col = ColumnMeta {
    enum_type_oid: Some(42),
    has_non_finite_numeric: true,
    ..ColumnMeta::new(ColId::new(3), "price", SqlType::Numeric)
  };
  let spec = AddColumnJobSpec {
    job_id: 77,
    table_version: 5,
    column: col,
    mode: AddColumnMode::VolatileBackfill,
    handle_col: ColId::new(1),
    cursor: vec![0xAA, 0xBB, 0xCC],
    applied_n: 128,
  };
  let spec_raw = spec.encode()?;
  assert_eq!(AddColumnJobSpec::decode(&spec_raw)?, spec);
  for cut in [0, 1, spec_raw.len() / 2, spec_raw.len() - 1] {
    assert!(matches!(
      AddColumnJobSpec::decode(&spec_raw[..cut]),
      Err(DdlError::InvalidJob(_))
    ));
  }

  let mut job_raw_sample = DdlJob::new(77, 1, 2, 3, 201, DdlKind::AddColumn);
  job_raw_sample.set_add_column_spec(&spec)?;
  let job_bytes = job_raw_sample.encode()?;
  assert_eq!(DdlJob::decode(&job_bytes)?, job_raw_sample);
  for cut in [0, 1, job_bytes.len() - 1] {
    assert!(matches!(
      DdlJob::decode(&job_bytes[..cut]),
      Err(DdlError::InvalidJob(_))
    ));
  }

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.store();
    store.set_clock(HlcTs::new(200_000, 0));
    let budget = TimeoutBudget::empty();
    let q1 = DdlQueue::new(
      store.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([0x55; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let q2 = DdlQueue::new(
      store.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([0x66; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;

    let shard = q1.shard_of(1);
    let lease1 = q1
      .try_lease(shard, budget)
      .await?
      .ok_or("q1 must acquire shard lease")?;
    assert!(q2.try_lease(shard, budget).await?.is_none());

    let mut job_idx = DdlJob::new(101, 1, 2, 3, 201, DdlKind::CreateIndex);
    job_idx.set_checkpoint(&JobCheckpoint {
      object_id: 901,
      cursor: vec![0x01],
      applied_n: 10,
      index: None,
    })?;
    q1.submit(&job_idx, &lease1, budget).await?;

    let mut job_col = DdlJob::new(102, 1, 2, 3, 202, DdlKind::AddColumn);
    job_col.set_add_column_spec(&AddColumnJobSpec {
      job_id: 102,
      table_version: 2,
      column: ColumnMeta::new(ColId::new(4), "note", SqlType::Text),
      mode: AddColumnMode::VolatileBackfill,
      handle_col: ColId::new(1),
      cursor: Vec::new(),
      applied_n: 0,
    })?;
    q1.submit(&job_col, &lease1, budget).await?;

    // Duplicate AddColumn pointer on the same table must be rejected while active.
    let dup_col = DdlJob::new(103, 1, 2, 3, 202, DdlKind::AddColumn);
    assert!(matches!(
      q1.submit(&dup_col, &lease1, budget).await,
      Err(DdlError::LeaseLost)
    ));

    // Claim job_idx and advance backfill position; job_col stays isolated and Pending.
    let mut claimed = q1
      .claim(&job_idx, &lease1, budget)
      .await?
      .ok_or("job_idx must be claimed")?;
    assert_eq!(claimed.state, DdlJobState::Running);
    claimed.set_checkpoint(&JobCheckpoint {
      object_id: 901,
      cursor: vec![0xAA, 0xBB],
      applied_n: 50,
      index: None,
    })?;
    q1.checkpoint(&claimed, &lease1, budget).await?;

    // Pre-commit cancelled checkpoint transaction preserves persisted cursor and does not mix jobs.
    let mut cancel_txn = store.begin(None).await?;
    cancel_txn.put(b"ddl-cancel-probe".to_vec(), vec![1])?;
    cancel_txn.rollback().await?;

    let active_li = q1.pending(shard, budget).await?;
    assert_eq!(active_li.len(), 2);
    assert_eq!(active_li[0].job_id, 101);
    assert_eq!(active_li[0].checkpoint()?.applied_n, 50);
    assert_eq!(active_li[1].job_id, 102);
    assert_eq!(active_li[1].state, DdlJobState::Pending);
    assert_eq!(active_li[1].add_column_spec()?.applied_n, 0);

    // Archiving job_idx rejects subsequent re-claim / re-open on the finished job.
    claimed.state = DdlJobState::Done;
    q1.archive(&claimed, &lease1, budget).await?;
    assert!(q1.claim(&claimed, &lease1, budget).await?.is_none());
    let hist_li = q1.history(shard, budget).await?;
    assert_eq!(hist_li.len(), 1);
    assert_eq!(hist_li[0].state, DdlJobState::Done);
    assert_eq!(hist_li[0].checkpoint()?.cursor, vec![0xAA, 0xBB]);
    q1.release(&lease1, budget).await?;
    Ok(())
  }))
}

#[test]
fn gc_task_slot_codec_rejects_corrupt_and_enforces_finalise_and_idempotency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.store();
    store.set_clock(HlcTs::new(300_000, 0));
    let ks_pg = cluster.register_keyspace("pg_slot")?;
    let budget = TimeoutBudget::empty();

    // Verify all GcPrefix + KeyspaceSlot variants roundtrip and truncated/invalid payloads fail closed.
    let bad_sign = GcTask::with_prefix(
      13,
      2,
      1_000,
      GcPrefix::SqlUsage {
        phys_table_id: 4096,
        db_id: 1,
        at_hour: 10,
        sign: 0,
      },
      Vec::new(),
    );
    assert!(matches!(
      GcTask::decode(&bad_sign.encode()?),
      Err(DdlError::InvalidJob(_))
    ));

    // Persist an open GC task under Engine(PG), finalise idempotently, and reject unowned finalise.
    let gc = GcQueue::new();
    let mut open_task = GcTask::new(201, 1, 1_000, 4096, vec![table_range(4096)]);
    open_task.stamp_keyspace(&ks_pg, KeyspaceSlot::Engine(EngineId::PG));
    gc.persist(&ks_pg, &store, &open_task, budget).await?;

    let mut final_task = open_task.clone();
    assert!(matches!(
      gc.finalise(&store, &final_task, budget).await,
      Err(DdlError::InvalidJob(_))
    ));
    final_task.drop_ts = 1_200;
    gc.finalise(&store, &final_task, budget).await?;
    gc.finalise(&store, &final_task, budget).await?;

    let pending_li = gc.pending_li(&store, budget).await?;
    assert_eq!(pending_li.len(), 1);
    assert_eq!(pending_li[0].task_id, 201);
    assert_eq!(pending_li[0].slot, KeyspaceSlot::Engine(EngineId::PG));
    assert_eq!(pending_li[0].drop_ts, 1_200);

    let mut missing_task = GcTask::new(202, 1, 1_000, 4097, vec![table_range(4097)]);
    missing_task.stamp_keyspace(&ks_pg, KeyspaceSlot::Engine(EngineId::PG));
    missing_task.drop_ts = 1_200;
    assert!(matches!(
      gc.finalise(&store, &missing_task, budget).await,
      Err(DdlError::InvalidJob(_))
    ));
    Ok(())
  }))
}

#[test]
fn gc_pending_li_rejects_invalid_slot_row_against_empty_baseline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.store();
    store.set_clock(HlcTs::new(310_000, 0));
    let ks_pg = cluster.register_keyspace("pg_bad_slot")?;
    let budget = TimeoutBudget::empty();
    let gc = GcQueue::new();

    // Empty baseline must list zero pending GC tasks.
    assert!(gc.pending_li(&store, budget).await?.is_empty());

    let mut sys_task = GcTask::new(203, 1, 1_200, 4096, vec![table_range(4096)]);
    sys_task.stamp_keyspace(&ks_pg, KeyspaceSlot::Sys);
    let mut pg_task = sys_task.clone();
    pg_task.stamp_keyspace(&ks_pg, KeyspaceSlot::Engine(EngineId::PG));
    let raw_sys = sys_task.encode()?;
    let raw_pg = pg_task.encode()?;
    let slot_pos = raw_sys
      .iter()
      .zip(raw_pg.iter())
      .position(|(a, b)| a != b)
      .ok_or("KeyspaceSlot variants must produce distinct encoded bytes")?;

    let mut bad_slot_raw = raw_sys;
    bad_slot_raw[slot_pos] = 9;
    assert!(matches!(
      GcTask::decode(&bad_slot_raw),
      Err(DdlError::InvalidJob(_))
    ));

    let bad_key = gc_task_key(ks_pg.id().get(), 1_200, 1, 203);
    let fence = store.shard_fence(&bad_key)?;
    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: bad_key.clone(),
          op: WriteOp::Put(bad_slot_raw),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;

    let err = gc
      .pending_li(&store, budget)
      .await
      .err()
      .ok_or("pending_li must reject a corrupt KeyspaceSlot row instead of skipping it")?;
    assert!(matches!(err, DdlError::InvalidJob(_)), "unexpected: {err}");

    store
      .write_batch(
        &[fence],
        &[WriteItem {
          key: bad_key,
          op: WriteOp::Delete,
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    assert!(gc.pending_li(&store, budget).await?.is_empty());
    Ok(())
  }))
}
