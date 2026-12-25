use std::rc::Rc;

use anydb_base::{
  ColId, DatabaseId, IndexId, LeaseOwnerId, NodeId, OrgId, SchemaId, TableId, TimeoutBudget,
  tso_physical_ms,
};
use anydb_catalog::{
  FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, IndexState, NodeLease, SchemaFence, SchemaValidator,
};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, TxnIndexReq, load_table};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_store::{
  Error as StoreError, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag, row_prefix,
  ssi_table_range,
};
use hio::{Either, MockRuntime, select};
use hio_sync::AbortSource;

use super::{
  DB_ID, ORG_ID, SCHEMA_ID, TestResult, insert_row,
  probe_wrap::{ProbeCtrl, ProbeWrapStore, wait_flag},
  seed_parent, table_meta,
};

fn make_live_validator(
  node_raw: u64,
  table_id: u64,
  table_version: u64,
  now_ms: u64,
  cluster: &MockKvCluster,
) -> TestResult<Rc<SchemaValidator>> {
  let node_id = NodeId::new(node_raw).ok_or("invalid node_id")?;
  let owner_id = LeaseOwnerId::new([node_raw as u8; 16]);
  let validator = Rc::new(SchemaValidator::new(node_id, owner_id));
  let expire_ts_ms = now_ms.saturating_add(60_000);
  let lease = NodeLease {
    node_id,
    owner_id,
    expire_ts_ms,
    applied_control_ts: 1,
    oldest_active_start_ts: 1,
  };
  assert!(validator.observe_lease(&lease, now_ms));
  let fence = SchemaFence {
    org_id: OrgId::new(ORG_ID),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: TableId::new(table_id),
    version: table_version,
  };
  assert!(validator.record_table_verified(owner_id, &fence, now_ms, expire_ts_ms));
  let _ = cluster;
  Ok(validator)
}

async fn run_commit_race(
  isolation: IsolationLevel,
  with_validator: bool,
  pause_on_batch_get: bool,
) -> TestResult {
  let cluster = MockKvCluster::new();
  let kv = cluster.scoped_by_name("anydb")?;
  seed_parent(&kv).await?;
  let table_id = 120;
  let phys_id = 120_000;
  let meta = table_meta(table_id, phys_id);
  let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
  executor.create_table(&meta, TimeoutBudget::empty()).await?;
  let store = TableStore::new(meta.clone(), ColId::new(1))?;

  let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  seed.set_write_xid(FIRST_NORMAL_TXID)?;
  insert_row(&store, &mut seed, 1, "one@example.com")?;
  let seed_out = seed.commit().await?;

  let (ssi_pref, _) = ssi_table_range(phys_id).to_kv_bounds();
  let ctrl = ProbeCtrl::new(row_prefix(phys_id), ssi_pref);
  let wrapped_b = ProbeWrapStore {
    inner: kv.clone(),
    ctrl: Rc::clone(&ctrl),
  };

  let mut txn_a = SqlTxn::begin(
    kv.clone(),
    SqlTxnCfg::new().with_isolation(IsolationLevel::RepeatableRead),
  )
  .await?;
  let mut txn_b = SqlTxn::begin(wrapped_b, SqlTxnCfg::new().with_isolation(isolation)).await?;
  if with_validator {
    let now_ms = tso_physical_ms(seed_out.commit_ts).max(1_000);
    let validator = make_live_validator(1, table_id, meta.table_version, now_ms, &cluster)?;
    txn_b.attach_schema_validator(validator);
    txn_b.set_schema_fence(SchemaFence::from_meta(&meta));
  }
  txn_b.set_write_xid(FIRST_NORMAL_TXID + 1)?;
  insert_row(&store, &mut txn_b, 2, "two@example.com")?;

  if pause_on_batch_get {
    ctrl.pause_on_batch_get.set(true);
  } else {
    ctrl.pause_on_commit.set(true);
  }

  let abort = AbortSource::new().token();
  let index_id = IndexId::new(260);
  let a_fut = async {
    if pause_on_batch_get {
      wait_flag(&ctrl.entered_batch_get).await;
    } else {
      wait_flag(&ctrl.entered_commit).await;
    }
    let build_res = executor
      .create_index_in_txn(
        &mut txn_a,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            index_id,
            "idx_rv56_race",
            FIRST_USER_OID + 260,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await;
    let res = match build_res {
      Ok(_) => txn_a.commit().await.map_err(anydb_ddl::Error::from),
      Err(err) => {
        let _ = txn_a.rollback().await;
        Err(err)
      }
    };
    ctrl.pause_on_batch_get.set(false);
    ctrl.pause_on_commit.set(false);
    res
  };
  let (b_res, a_commit) = hio::join(txn_b.commit(), a_fut).await;
  assert!(
    b_res.is_err() || a_commit.is_err(),
    "paused commit_staged DML and concurrent create_index_in_txn must never both commit (iso={isolation:?}, validator={with_validator}, pause_batch_get={pause_on_batch_get})"
  );
  if let Err(err) = &b_res {
    assert_eq!(err.sqlstate(), "40001");
  }
  if let Err(err) = &a_commit {
    assert_eq!(err.sqlstate(), "40001");
  }

  let committed = load_table(
    &kv,
    ORG_ID,
    DB_ID,
    SCHEMA_ID,
    table_id,
    TimeoutBudget::empty(),
  )
  .await?
  .ok_or("table missing")?;
  let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  let read_store = TableStore::new(committed.clone(), ColId::new(1))?;
  let row_cnt = read_store
    .scan_raw_dir(&mut reader, (None, None), 100, false)
    .await?
    .len();
  if let Some(pub_idx) = committed.index(index_id) {
    assert_eq!(pub_idx.state, IndexState::Public);
    let idx_cnt = read_store
      .scan_index(&mut reader, pub_idx, (None, None), 100, false)
      .await?
      .len();
    assert_eq!(
      idx_cnt, row_cnt,
      "Public index missed committed rows (iso={isolation:?}, validator={with_validator})"
    );
  }
  reader.rollback().await?;
  Ok(())
}

#[test]
fn rv56_01_paused_dml_commit_staged_cannot_double_commit_with_in_txn_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for (isolation, with_validator, pause_on_batch_get) in [
      (IsolationLevel::ReadCommitted, false, false),
      (IsolationLevel::ReadCommitted, false, true),
      (IsolationLevel::RepeatableRead, false, false),
      (IsolationLevel::RepeatableRead, false, true),
      (IsolationLevel::RepeatableRead, true, false),
      (IsolationLevel::Serializable, false, false),
    ] {
      run_commit_race(isolation, with_validator, pause_on_batch_get).await?;
    }
    Ok(())
  })
}

#[test]
fn rv56_01_staged_serializable_resume_after_in_txn_index_commit_conflicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let table_id = 121;
    let phys_id = 121_000;
    let meta = table_meta(table_id, phys_id);
    let executor = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    insert_row(&store, &mut seed, 1, "one@example.com")?;
    seed.commit().await?;

    let ctrl = ProbeCtrl::new(row_prefix(phys_id), Vec::new());
    let wrapped_b = ProbeWrapStore {
      inner: kv.clone(),
      ctrl: Rc::clone(&ctrl),
    };
    let mut txn_b = SqlTxn::begin(
      wrapped_b,
      SqlTxnCfg::new().with_isolation(IsolationLevel::Serializable),
    )
    .await?;
    txn_b.set_write_xid(FIRST_NORMAL_TXID + 1)?;
    // Perform a point read so Serializable `finish_ssi_staging` enters `lock_keys`
    // *after* `stage_overlay()` has moved `txn_b` into `TxnLifecycle::Staged`.
    let _ = txn_b.get(b"point-read-guard").await?;
    insert_row(&store, &mut txn_b, 2, "two@example.com")?;

    ctrl.pause_on_lock.set(true);
    let paused = select(txn_b.commit(), wait_flag(&ctrl.entered_lock)).await;
    assert!(matches!(paused, Either::Right(())));
    assert_eq!(txn_b.state_tag(), TxnStateTag::Active);
    let late_res = txn_b.put(b"late", b"x");
    assert!(
      matches!(late_res, Err(StoreError::Unsupported(_))),
      "txn_b must be in Staged state forbidding late writes, got {late_res:?}"
    );
    ctrl.pause_on_lock.set(false);

    // Transaction A creates and commits a Public index while B sits in `TxnLifecycle::Staged`.
    let mut txn_a = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let abort = AbortSource::new().token();
    let index_id = IndexId::new(261);
    executor
      .create_index_in_txn(
        &mut txn_a,
        TxnIndexReq {
          meta: &meta,
          index: IndexMeta::new(
            index_id,
            "idx_rv56_staged",
            FIRST_USER_OID + 261,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    txn_a.commit().await?;

    // Resuming `txn_b` from `Staged` into `commit_staged()` must fail with 40001.
    let b_err = txn_b
      .commit()
      .await
      .err()
      .ok_or("resumed Staged Serializable DML must abort after in-txn index publish")?;
    assert_eq!(b_err.sqlstate(), "40001");

    let committed = load_table(
      &kv,
      ORG_ID,
      DB_ID,
      SCHEMA_ID,
      table_id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("table missing")?;
    let pub_idx = committed
      .index(index_id)
      .ok_or("expected committed Public index")?;
    assert_eq!(pub_idx.state, IndexState::Public);
    let mut reader = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let read_store = TableStore::new(committed.clone(), ColId::new(1))?;
    let row_cnt = read_store
      .scan_raw_dir(&mut reader, (None, None), 100, false)
      .await?
      .len();
    let idx_cnt = read_store
      .scan_index(&mut reader, pub_idx, (None, None), 100, false)
      .await?
      .len();
    assert_eq!(idx_cnt, row_cnt);
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn rv56_02_three_page_create_index_avoids_redundant_row_and_epoch_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    seed_parent(&kv).await?;
    let table_id = 122;
    let phys_id = 122_000;
    let meta = table_meta(table_id, phys_id);
    let setup_exec = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    setup_exec
      .create_table(&meta, TimeoutBudget::empty())
      .await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;

    // Seed 40 rows (3 pages with batch = 16: 16 + 16 + 8).
    let mut seed = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    seed.set_write_xid(FIRST_NORMAL_TXID)?;
    for id in 1_i64..=40 {
      insert_row(&store, &mut seed, id, &format!("user_{id}@example.com"))?;
    }
    seed.commit().await?;

    let (ssi_pref, _) = ssi_table_range(phys_id).to_kv_bounds();
    let ctrl = ProbeCtrl::new(row_prefix(phys_id), ssi_pref);
    let wrapped = ProbeWrapStore {
      inner: kv.clone(),
      ctrl: Rc::clone(&ctrl),
    };
    let wrapped_exec = DdlExecutor::new(wrapped.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    let abort = AbortSource::new().token();

    for (iso_idx, isolation) in [
      IsolationLevel::RepeatableRead,
      IsolationLevel::ReadCommitted,
    ]
    .into_iter()
    .enumerate()
    {
      let latest = load_table(
        &kv,
        ORG_ID,
        DB_ID,
        SCHEMA_ID,
        table_id,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("table missing")?;
      let mut txn =
        SqlTxn::begin(wrapped.clone(), SqlTxnCfg::new().with_isolation(isolation)).await?;
      ctrl.row_scan_cnt.set(0);
      ctrl.row_sweep_cnt.set(0);
      ctrl.ssi_scan_cnt.set(0);

      let index_id = IndexId::new(270 + iso_idx as u64);
      let idx_name = format!("idx_rv56_scan_{iso_idx}");
      let report = wrapped_exec
        .create_index_in_txn(
          &mut txn,
          TxnIndexReq {
            meta: &latest,
            index: IndexMeta::new(
              index_id,
              idx_name.as_str(),
              FIRST_USER_OID + 270 + iso_idx as u32,
              vec![ColId::new(2)],
            ),
            handle_col: ColId::new(1),
            batch: 16,
          },
          DdlCall {
            budget: TimeoutBudget::empty(),
            abort: &abort,
          },
        )
        .await?;
      assert_eq!(report.backfilled_n, 40);
      txn.commit().await?;

      assert!(
        ctrl.row_sweep_cnt.get() <= 3,
        "full-range row sweeps must be <= 3 (got {}) for {isolation:?}",
        ctrl.row_sweep_cnt.get()
      );
      assert_eq!(
        ctrl.ssi_scan_cnt.get(),
        0,
        "non-Serializable create_index_in_txn must perform 0 _s epoch scans"
      );
      assert!(
        ctrl.row_scan_cnt.get() <= 5,
        "3-page table row scan RPCs must stay <= 5 (got {})",
        ctrl.row_scan_cnt.get()
      );
    }

    // Steady-state OLTP DML with a live SchemaValidator skips the `obj_key` catalog
    // check and bounds its distributed DDL fence guard to 1 shared lock + 1 batch_get.
    let latest = load_table(
      &kv,
      ORG_ID,
      DB_ID,
      SCHEMA_ID,
      table_id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("table missing")?;
    let dml_store = TableStore::new(latest.clone(), ColId::new(1))?;
    let validator = make_live_validator(1, table_id, latest.table_version, 10_000, &cluster)?;
    let mut steady_txn = SqlTxn::begin(wrapped, SqlTxnCfg::new()).await?;
    steady_txn.attach_schema_validator(validator);
    steady_txn.set_schema_fence(SchemaFence::from_meta(&latest));
    steady_txn.set_write_xid(FIRST_NORMAL_TXID + 10)?;
    ctrl.lock_req_cnt.set(0);
    ctrl.batch_get_cnt.set(0);
    insert_row(&dml_store, &mut steady_txn, 99, "steady@example.com")?;
    steady_txn.commit().await?;
    assert_eq!(ctrl.lock_req_cnt.get(), 1);
    assert_eq!(ctrl.batch_get_cnt.get(), 1);

    // Even if another node holds an independent live `SchemaValidator` (not attached
    // to `txn_a2`), `create_index_in_txn` committing first must fence `stale_b`.
    let mut stale_b = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let indep_validator = make_live_validator(2, table_id, latest.table_version, 10_000, &cluster)?;
    stale_b.attach_schema_validator(indep_validator);
    stale_b.set_schema_fence(SchemaFence::from_meta(&latest));
    stale_b.set_write_xid(FIRST_NORMAL_TXID + 11)?;
    insert_row(&dml_store, &mut stale_b, 100, "hot_stale@example.com")?;

    let latest_for_a = load_table(
      &kv,
      ORG_ID,
      DB_ID,
      SCHEMA_ID,
      table_id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("table missing")?;
    let mut txn_a2 = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let idx_hot_id = IndexId::new(280);
    let exec_plain = DdlExecutor::new(kv.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    exec_plain
      .create_index_in_txn(
        &mut txn_a2,
        TxnIndexReq {
          meta: &latest_for_a,
          index: IndexMeta::new(
            idx_hot_id,
            "idx_rv56_hot_validator",
            FIRST_USER_OID + 280,
            vec![ColId::new(2)],
          ),
          handle_col: ColId::new(1),
          batch: 16,
        },
        DdlCall {
          budget: TimeoutBudget::empty(),
          abort: &abort,
        },
      )
      .await?;
    txn_a2.commit().await?;

    let stale_err = stale_b
      .commit()
      .await
      .err()
      .ok_or("hot SchemaValidator writer must abort after concurrent in-txn index commit")?;
    assert_eq!(stale_err.sqlstate(), "40001");
    Ok(())
  })
}

#[test]
fn r2l8_01_dual_node_independent_validators_never_miss_public_index_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for pause_on_batch_get in [false, true] {
      let cluster = MockKvCluster::new();
      let kv_node0 = cluster.scoped_by_name("anydb")?;
      let kv_node1 = cluster.scoped_by_name("anydb")?;
      seed_parent(&kv_node0).await?;
      let table_id = if pause_on_batch_get { 123 } else { 124 };
      let phys_id = if pause_on_batch_get { 123_000 } else { 124_000 };
      let meta = table_meta(table_id, phys_id);
      let exec_node1 = DdlExecutor::new(kv_node1.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
      exec_node1
        .create_table(&meta, TimeoutBudget::empty())
        .await?;
      let store = TableStore::new(meta.clone(), ColId::new(1))?;

      let mut seed = SqlTxn::begin(kv_node0.clone(), SqlTxnCfg::new()).await?;
      seed.set_write_xid(FIRST_NORMAL_TXID)?;
      insert_row(&store, &mut seed, 1, "seed@example.com")?;
      let seed_out = seed.commit().await?;
      let now_ms = tso_physical_ms(seed_out.commit_ts).max(1_000);

      let (ssi_pref, _) = ssi_table_range(phys_id).to_kv_bounds();
      let ctrl = ProbeCtrl::new(row_prefix(phys_id), ssi_pref);
      let wrapped_node0 = ProbeWrapStore {
        inner: kv_node0.clone(),
        ctrl: Rc::clone(&ctrl),
      };

      let validator_node0 = make_live_validator(1, table_id, meta.table_version, now_ms, &cluster)?;
      let validator_node1 = make_live_validator(2, table_id, meta.table_version, now_ms, &cluster)?;

      let mut txn_b = SqlTxn::begin(
        wrapped_node0,
        SqlTxnCfg::new().with_isolation(IsolationLevel::RepeatableRead),
      )
      .await?;
      txn_b.attach_schema_validator(validator_node0);
      txn_b.set_schema_fence(SchemaFence::from_meta(&meta));
      txn_b.set_write_xid(FIRST_NORMAL_TXID + 1)?;
      insert_row(&store, &mut txn_b, 2, "node0@example.com")?;

      let mut txn_a = SqlTxn::begin(
        kv_node1.clone(),
        SqlTxnCfg::new().with_isolation(IsolationLevel::RepeatableRead),
      )
      .await?;
      txn_a.attach_schema_validator(validator_node1);
      txn_a.set_schema_fence(SchemaFence::from_meta(&meta));

      if pause_on_batch_get {
        ctrl.pause_on_batch_get.set(true);
      } else {
        ctrl.pause_on_commit.set(true);
      }

      let abort = AbortSource::new().token();
      let index_id = IndexId::new(281);
      let a_fut = async {
        if pause_on_batch_get {
          wait_flag(&ctrl.entered_batch_get).await;
        } else {
          wait_flag(&ctrl.entered_commit).await;
        }
        let build_res = exec_node1
          .create_index_in_txn(
            &mut txn_a,
            TxnIndexReq {
              meta: &meta,
              index: IndexMeta::new(
                index_id,
                "idx_r2l8_dual_node",
                FIRST_USER_OID + 281,
                vec![ColId::new(2)],
              ),
              handle_col: ColId::new(1),
              batch: 16,
            },
            DdlCall {
              budget: TimeoutBudget::empty(),
              abort: &abort,
            },
          )
          .await;
        let res = match build_res {
          Ok(_) => txn_a.commit().await.map_err(anydb_ddl::Error::from),
          Err(err) => {
            let _ = txn_a.rollback().await;
            Err(err)
          }
        };
        ctrl.pause_on_batch_get.set(false);
        ctrl.pause_on_commit.set(false);
        res
      };

      let (b_res, a_res) = hio::join(txn_b.commit(), a_fut).await;
      assert!(
        b_res.is_err() || a_res.is_err(),
        "dual-node independent SchemaValidators must not both commit (pause_batch_get={pause_on_batch_get})"
      );
      if let Err(err) = &b_res {
        assert_eq!(err.sqlstate(), "40001");
      }
      if let Err(err) = &a_res {
        assert_eq!(err.sqlstate(), "40001");
      }

      let committed = load_table(
        &kv_node0,
        ORG_ID,
        DB_ID,
        SCHEMA_ID,
        table_id,
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("table missing")?;
      let mut reader = SqlTxn::begin(kv_node0.clone(), SqlTxnCfg::new()).await?;
      let read_store = TableStore::new(committed.clone(), ColId::new(1))?;
      let row_cnt = read_store
        .scan_raw_dir(&mut reader, (None, None), 100, false)
        .await?
        .len();
      if let Some(pub_idx) = committed.index(index_id) {
        assert_eq!(pub_idx.state, IndexState::Public);
        let idx_cnt = read_store
          .scan_index(&mut reader, pub_idx, (None, None), 100, false)
          .await?
          .len();
        assert_eq!(idx_cnt, row_cnt);
      }
      reader.rollback().await?;
    }
    Ok(())
  })
}
