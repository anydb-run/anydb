use core::{
  pin::pin,
  task::{Context, Waker},
};

use anydb_base::{LockStrength, LockWait, Tso};
use anydb_pg_engine::cdc_feed::BackgroundCdcFeed;
use anydb_pg_repl::{ReplBackend, SnapshotRecord, snapshot_key};
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  PutMode, RelKey, RelRow, RelStaticTable, RelTxn, RowBuilder, RowBytes, RowKeyAad,
  static_row_aad_key,
};
use anydb_spi_type::{DatabaseId, KeyspaceId, SchemaId, TenantId};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TxnDdlPolicy, TxnStateTag};
use hio_sync::Notify;
use support::TestPlane;

use super::{probe_store::ProbeStore, *};

#[test]
fn r14_static_dml_rejected_and_data_transactions_remain_atomic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (tenant, db, root) = engine
      .seed("txn_org", "txn_db", "txn_root", TimeoutCeiling::default())
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant.clone(), db, root).expect("auth lookup requires non-zero tenant and role ids").identity,
    );
    let tid = tenant.tenant_id;
    let insert = format!(
      "INSERT INTO anydb.db_user (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
       VALUES (7001, {tid}, 'rolled_back_user', 0, false, false, 1, 1)"
    );
    let query = "SELECT db_user_id FROM anydb.db_user WHERE db_user_id = 7001";

    // 1. Direct static-table DML is rejected inside explicit transactions.
    exec_ok(&mut sess, "BEGIN").await?;
    let (state, msg) = run_sql(&mut sess, &insert)
      .await
      .expect_err("direct static INSERT must fail in a transaction");
    assert_eq!(state, "42501", "unexpected error: {msg}");
    exec_ok(&mut sess, "ROLLBACK").await?;
    assert!(exec_ok(&mut sess, query).await?.is_empty());

    // 2. Commit also cannot persist a rejected static-table write.
    exec_ok(&mut sess, "BEGIN").await?;
    let (state, msg) = run_sql(&mut sess, &insert)
      .await
      .expect_err("direct static INSERT must fail before commit");
    assert_eq!(state, "42501", "unexpected error: {msg}");
    exec_ok(&mut sess, "COMMIT").await?;
    assert!(exec_ok(&mut sess, query).await?.is_empty());

    // 3. The read-only guard still preempts autocommit static writes (`25006`).
    exec_ok(&mut sess, "SET default_transaction_read_only = on").await?;
    let (state, msg) = run_sql(&mut sess, &insert)
      .await
      .expect_err("read-only autocommit INSERT must fail");
    assert_eq!(state, "25006", "unexpected error: {msg}");
    exec_ok(&mut sess, "SET default_transaction_read_only = off").await?;

    // 4. Extended protocol Parse/Bind/Execute keeps working for data tables.
    exec_ok(
      &mut sess,
      "CREATE TABLE user_data (id int4 PRIMARY KEY, name text)",
    )
    .await?;
    let (rows, tag) = exec_extended_ok(
      &mut sess,
      "INSERT INTO user_data (id, name) VALUES ($1, $2) RETURNING id, name",
      &["7004", "ext_user"],
    )
    .await?;
    assert_eq!(tag, "INSERT 0 1");
    assert_eq!(rows[0][0].as_deref(), Some("7004"));
    assert_eq!(rows[0][1].as_deref(), Some("ext_user"));

    let (rows, tag) = exec_extended_ok(
      &mut sess,
      "UPDATE user_data SET name = $1 WHERE id = $2 RETURNING name",
      &["ext_user_v2", "7004"],
    )
    .await?;
    assert_eq!(tag, "UPDATE 1");
    assert_eq!(rows[0][0].as_deref(), Some("ext_user_v2"));

    let (rows, tag) = exec_extended_ok(
      &mut sess,
      "DELETE FROM user_data WHERE id = $1 RETURNING id",
      &["7004"],
    )
    .await?;
    assert_eq!(tag, "DELETE 1");
    assert_eq!(rows[0][0].as_deref(), Some("7004"));

    // 5. Zero-match data UPDATE/DELETE report 0 affected rows.
    let (rows, tag) = exec_with_tag(
      &mut sess,
      "UPDATE user_data SET name = 'none' WHERE id = 999999 RETURNING id",
    )
    .await?;
    assert_eq!(tag, "UPDATE 0");
    assert!(rows.is_empty());
    let (rows, tag) = exec_with_tag(
      &mut sess,
      "DELETE FROM user_data WHERE id = 999999 RETURNING id",
    )
    .await?;
    assert_eq!(tag, "DELETE 0");
    assert!(rows.is_empty());

    // 6. Zero-match static UPDATE/DELETE are still rejected by the write policy.
    for sql in [
      "UPDATE anydb.db_user SET frozen = true WHERE db_user_id = 999999 RETURNING db_user_id",
      "DELETE FROM anydb.db_user WHERE db_user_id = 999999 RETURNING db_user_id",
    ] {
      let (state, msg) = run_sql(&mut sess, sql)
        .await
        .expect_err("direct static mutation must be rejected");
      assert_eq!(state, "42501", "unexpected error: {msg}");
    }
    Ok(())
  }))
}

#[test]
fn r14_rust_and_sql_share_principal_rows_but_isolate_open_snapshots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _) = admin_provision_engine(&cluster)?;
    let (tenant, db, root) = engine
      .seed("dual_org", "dual_db", "dual_root", TimeoutCeiling::default())
      .await?;
    let tid = TenantId::new(tenant.tenant_id).ok_or("zero tenant")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(tenant, db, root)?.identity,
    );
    let key = PrincipalRowKey {
      tenant_id: tid.get(),
      principal_id: 7101,
    };
    let catalog = engine.rel_catalog();
    let begin = || catalog.begin(tid, DatabaseId::new(0), SchemaId::new(0), PrincipalRow::TABLE);
    let query = "SELECT name FROM anydb.db_user WHERE db_user_id = 7101";

    // A SQL reader opened before a Rust commit stays on its original snapshot.
    let mut writer = begin().await?;
    let row = PrincipalRow {
      tenant_id: tid.get(),
      principal_id: 7101,
      name: String::from("rust_user"),
      ..PrincipalRow::default()
    };
    PrincipalRow::put(&mut writer, &row).await?;
    exec_ok(&mut sess, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    assert!(exec_ok(&mut sess, query).await?.is_empty());
    writer.commit().await?;
    assert!(exec_ok(&mut sess, query).await?.is_empty());
    exec_ok(&mut sess, "COMMIT").await?;
    assert_eq!(
      exec_ok(&mut sess, query).await?,
      vec![vec![Some(String::from("rust_user"))]]
    );

    // In reverse, repeatable read keeps the SQL reader on the committed version.
    let mut writer = begin().await?;
    let mut row = PrincipalRow::get(&writer, &key)
      .await?
      .ok_or("missing Rust principal")?;
    assert_eq!(row.name, "rust_user");
    row.name = String::from("rust_user_v2");
    PrincipalRow::put(&mut writer, &row).await?;
    exec_ok(&mut sess, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let original = vec![vec![Some(String::from("rust_user"))]];
    assert_eq!(exec_ok(&mut sess, query).await?, original);
    writer.commit().await?;
    assert_eq!(exec_ok(&mut sess, query).await?, original);
    exec_ok(&mut sess, "COMMIT").await?;
    assert_eq!(exec_ok(&mut sess, query).await?, vec![vec![Some(row.name)]]);

    // Direct SQL writes remain rejected after internal catalog mutations.
    let (state, msg) = run_sql(
      &mut sess,
      &format!(
        "INSERT INTO anydb.db_user (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (7102, {}, 'sql_user', 0, false, false, 1, 1)",
        tid.get()
      ),
    )
    .await
    .expect_err("direct static INSERT must be rejected");
    assert_eq!(state, "42501", "unexpected error: {msg}");
    Ok(())
  }))
}

#[test]
fn static_dml_respects_savepoint_on_shared_backend() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(static_savepoint(false)))
}

#[test]
fn static_dml_respects_savepoint_on_split_backend() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(static_savepoint(true)))
}

async fn static_savepoint(split: bool) -> TestResult {
  let cluster = MockKvCluster::new();
  let engine = if split {
    admin_provision_engine(&cluster)?.0
  } else {
    let cfg = AnyDbConfig::default();
    let ks = support::resolve_keyspace(&cluster, &cfg)?;
    let store = cluster.scoped(ks.clone());
    let plane = TestPlane::new(store.clone())?;
    Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      store,
      ks,
      Rc::new(plane),
      &cfg,
    )?)
  };
  let (tenant, db, root) = engine
    .seed("txn_org", "txn_db", "txn_root", TimeoutCeiling::default())
    .await?;
  let tid = tenant.tenant_id;
  let ts = engine.probe().tso.tso().await?;
  let dbid = db.db_id.get();
  let snap = SnapshotRecord::new("save_test", ts, 1, Tso::new(ts).physical_ms() + 60000, dbid);
  engine
    .repl_backend_with::<BackgroundCdcFeed>(tid, dbid)
    .put(&snapshot_key(tid, dbid, "save_test"), &snap.encode()?)
    .await?;
  let auth = try_auth_lookup(tenant, db, root)?.identity;
  let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  let insert = format!(
    "INSERT INTO anydb.db_user (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
     VALUES (7001, {tid}, 'rolled_back_user', 0, false, false, 1, 1)"
  );
  let static_query = "SELECT db_user_id FROM anydb.db_user WHERE db_user_id = 7001";
  exec_ok(
    &mut sess,
    "CREATE TABLE user_data (id int4 PRIMARY KEY, name text)",
  )
  .await?;
  let mut reader = EmbedSqlSession::new(engine, auth);

  // 1. A rejected static write inside a savepoint leaves no residue and does
  // not prevent rolling back to the savepoint.
  exec_ok(&mut sess, "BEGIN").await?;
  exec_ok(&mut sess, "SAVEPOINT s").await?;
  let (state, msg) = run_sql(&mut sess, &insert)
    .await
    .expect_err("direct static INSERT must be rejected");
  assert_eq!(state, "42501", "unexpected error: {msg}");
  exec_ok(&mut sess, "ROLLBACK TO s").await?;
  exec_ok(&mut sess, "COMMIT").await?;
  assert!(exec_ok(&mut reader, static_query).await?.is_empty());

  // 2. Replacing transaction modes still rejects pending data-plane writes.
  for previous in [
    "INSERT INTO user_data (id, name) VALUES (8, 'pending')",
    "CREATE FUNCTION public.pending_def() RETURNS int4 LANGUAGE plpgsql AS $$ BEGIN RETURN 1; END; $$",
  ] {
    for command in [
      "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
      "SET TRANSACTION SNAPSHOT 'save_test'",
    ] {
      exec_ok(&mut sess, "BEGIN").await?;
      exec_ok(&mut sess, previous).await?;
      let (state, msg) = run_sql(&mut sess, command)
        .await
        .expect_err("replacement would discard writes");
      assert_eq!(state, "25001", "{command}: {msg}");
      exec_ok(&mut sess, "ROLLBACK").await?;
    }
  }
  assert!(
    exec_ok(&mut reader, "SELECT id FROM user_data")
      .await?
      .is_empty()
  );

  // 3. Nested savepoint release and rollback preserve data-table row images.
  exec_ok(&mut sess, "BEGIN").await?;
  exec_ok(
    &mut sess,
    "INSERT INTO user_data (id, name) VALUES (1, 'a')",
  )
  .await?;
  exec_ok(&mut sess, "SAVEPOINT s").await?;
  exec_ok(&mut sess, "UPDATE user_data SET name = 'b' WHERE id = 1").await?;
  exec_ok(&mut sess, "SAVEPOINT nested").await?;
  exec_ok(&mut sess, "DELETE FROM user_data WHERE id = 1").await?;
  exec_ok(&mut sess, "RELEASE nested").await?;
  assert!(
    exec_ok(&mut sess, "SELECT id FROM user_data")
      .await?
      .is_empty()
  );
  exec_ok(&mut sess, "ROLLBACK TO s").await?;
  assert_eq!(
    exec_ok(&mut sess, "SELECT name FROM user_data WHERE id = 1").await?,
    vec![vec![Some(String::from("a"))]]
  );
  exec_ok(&mut sess, "DELETE FROM user_data WHERE id = 1").await?;
  exec_ok(&mut sess, "ROLLBACK TO s").await?;
  assert_eq!(
    exec_ok(&mut sess, "SELECT name FROM user_data WHERE id = 1").await?,
    vec![vec![Some(String::from("a"))]]
  );
  exec_ok(&mut sess, "COMMIT").await?;
  assert_eq!(
    exec_ok(&mut reader, "SELECT name FROM user_data WHERE id = 1").await?,
    vec![vec![Some(String::from("a"))]]
  );

  // 4. A fully undone static-write rejection does not bind a write domain.
  exec_ok(&mut sess, "BEGIN").await?;
  exec_ok(&mut sess, "SAVEPOINT s").await?;
  let (state, msg) = run_sql(&mut sess, &insert)
    .await
    .expect_err("direct static INSERT must be rejected");
  assert_eq!(state, "42501", "unexpected error: {msg}");
  exec_ok(&mut sess, "ROLLBACK TO s").await?;
  exec_ok(
    &mut sess,
    "INSERT INTO user_data (id, name) VALUES (7, 'data')",
  )
  .await?;
  exec_ok(&mut sess, "COMMIT").await?;
  assert_eq!(
    exec_ok(&mut reader, "SELECT id FROM user_data ORDER BY id").await?,
    vec![vec![Some(String::from("1"))], vec![Some(String::from("7"))]]
  );
  assert!(exec_ok(&mut reader, static_query).await?.is_empty());
  Ok(())
}

#[test]
fn split_writer_releases_reader_before_commit_and_preserves_data_backend() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, pg) = admin_provision_engine(&cluster)?;
    let (data, data_metric) = ProbeStore::new(pg);
    let (system, system_metric) = ProbeStore::new(engine.sys_kv_backend());
    let mut table = engine.rel_catalog().table_handle(PrincipalRow::TABLE)?;
    let principal = PrincipalRow {
      tenant_id: 1,
      principal_id: 7011,
      name: String::from("split_writer"),
      ..PrincipalRow::default()
    };
    let key = principal.key();
    let handle = key.to_handle();
    let shard = key.shard_key();
    let kv_key = static_row_aad_key(PrincipalRow::TABLE, shard.as_slice(), handle.as_slice())?;
    let mut bytes = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    principal.encode(&mut RowBuilder::new_with_aad(&mut bytes, aad))?;
    let mut stale = SqlTxn::begin(
      data.clone(),
      SqlTxnCfg::new().with_isolation(IsolationLevel::Serializable),
    )
    .await?;
    stale.open_system_snapshot(&system).await?;
    assert!(stale.get(b"observed").await?.is_none());
    table
      .put_sql(
        &mut stale,
        &shard,
        RowBytes::new(handle.as_slice(), &bytes),
        PutMode::Insert,
      )
      .await?;
    let mut peer = SqlTxn::begin(data.clone(), SqlTxnCfg::new()).await?;
    peer.put(b"observed", b"changed")?;
    peer.commit().await?;
    data_metric.write_commit_cnt.set(0);
    assert_eq!(
      stale.commit().await.expect_err("read conflict").sqlstate(),
      "40001"
    );
    assert_eq!(stale.state_tag(), TxnStateTag::Failed);
    stale.rollback().await?;

    let mut locked = SqlTxn::begin(data.clone(), SqlTxnCfg::new()).await?;
    locked.open_system_snapshot(&system).await?;
    table
      .put_sql(
        &mut locked,
        &shard,
        RowBytes::new(handle.as_slice(), &bytes),
        PutMode::Insert,
      )
      .await?;
    locked
      .get_for_update(b"observed", LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(
      locked
        .commit()
        .await
        .expect_err("locked split reader")
        .sqlstate(),
      "0A000"
    );
    assert_eq!(locked.state_tag(), TxnStateTag::Failed);
    assert_eq!(system_metric.write_commit_cnt.get(), 0);
    locked.rollback().await?;
    for fail in [true, false] {
      let mut txn = SqlTxn::begin(data.clone(), SqlTxnCfg::new()).await?;
      txn.savepoint("s")?;
      txn.open_system_snapshot(&system).await?;
      table
        .put_sql(
          &mut txn,
          &shard,
          RowBytes::new(handle.as_slice(), &bytes),
          PutMode::Insert,
        )
        .await?;
      data_metric.fail_rollback.set(fail);
      let outcome = txn
        .ddl_pre_commit(TxnDdlPolicy::ImplicitCommitBeforeAfter)
        .await;
      if fail {
        assert!(outcome.is_err());
        assert!(txn.rollback_to_savepoint("s").await.is_err());
        assert!(txn.put(b"after_abort", b"unexpected").is_err());
        assert_eq!(system_metric.write_commit_cnt.get(), 0);
        txn.rollback().await?;
      } else {
        outcome?;
        assert_eq!(system_metric.write_commit_cnt.get(), 1);
        assert_eq!(data_metric.write_commit_cnt.get(), 0);
        txn.put(b"after_ddl", b"data")?;
        txn.commit().await?;
        assert_eq!(
          data.get(b"after_ddl", None, None).await?,
          Some(b"data".to_vec())
        );
        assert!(system.get(b"after_ddl", None, None).await?.is_none());
      }
    }
    // Dropping the only writer while it awaits its commit reply leaves an
    // unknown outcome. Neither another COMMIT nor ROLLBACK may replay it.
    let mut txn = SqlTxn::begin(data, SqlTxnCfg::new()).await?;
    txn.open_system_snapshot(&system).await?;
    table
      .delete_sql(&mut txn, &shard, handle.as_slice())
      .await?;
    *system_metric.pause_gate.borrow_mut() = Some(Rc::new(Notify::new()));
    {
      let mut commit = pin!(txn.commit());
      assert!(
        commit
          .as_mut()
          .poll(&mut Context::from_waker(Waker::noop()))
          .is_pending()
      );
    }
    system_metric.pause_gate.borrow_mut().take();
    assert_eq!(
      txn.commit().await.expect_err("cancelled commit").sqlstate(),
      "08007"
    );
    assert_eq!(
      txn
        .rollback()
        .await
        .expect_err("uncertain rollback")
        .sqlstate(),
      "08007"
    );
    assert_eq!(system_metric.write_commit_cnt.get(), 1);
    Ok(())
  }))
}
