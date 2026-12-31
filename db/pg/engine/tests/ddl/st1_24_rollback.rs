//! ALTER TYPE must not expose a descriptor for rows that rolled back.

use std::{error, rc::Rc, task::Poll};

use anydb_base::OrgId;
use anydb_catalog::obj_key;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_store::{index_range, row_range};
use hio::MockRuntime;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_query::{cell, run},
  dir_meta,
  poll::poll_once,
  probe_store::ProbeStore,
  support::{SimEngine, resolve_keyspace},
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct RollbackOutcome {
  row_cnt: usize,
  index_cnt: usize,
  reopened_a: String,
  reopened_b: String,
}

#[test]
fn st1_24_rollback_widening_preserves_physical_layout() -> TestResult {
  let out = verify_rollback(false)?;
  assert_eq!((out.row_cnt, out.index_cnt), (1, 1));
  assert_eq!(
    (out.reopened_a.as_str(), out.reopened_b.as_str()),
    ("3", "5")
  );
  Ok(())
}

#[test]
fn st1_24_rollback_delete_and_change_encoding_preserves_physical_layout() -> TestResult {
  let out = verify_rollback(true)?;
  assert_eq!((out.row_cnt, out.index_cnt), (1, 1));
  assert_eq!(
    (out.reopened_a.as_str(), out.reopened_b.as_str()),
    ("3", "5")
  );
  Ok(())
}

fn verify_rollback(delete: bool) -> TestResult<RollbackOutcome> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)",
      "CREATE INDEX w_b ON w(b)",
      "INSERT INTO w VALUES (1,3,5)",
    ] {
      run(&mut session, sql).await?;
    }
    let meta = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let idx = meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "w_b")
      .ok_or("missing w_b")?;
    let (start, end) = row_range(meta.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(start, end, 2);
    let (start, end) =
      index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let keys = KeyRange::forward(start, end, 2);
    let kv = engine.kv_backend();
    let before = kv.scan(&rows, None, None).await?;
    let index = kv.scan(&keys, None, None).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(index.len(), 1);
    run(&mut session, "BEGIN").await?;
    if delete {
      run(&mut session, "DELETE FROM w").await?;
      run(&mut session, "ALTER TABLE w ALTER COLUMN a TYPE text").await?;
    } else {
      run(&mut session, "ALTER TABLE w ALTER COLUMN a TYPE bigint").await?;
    }
    run(&mut session, "ROLLBACK").await?;
    let after_rows = kv.scan(&rows, None, None).await?;
    let after_keys = kv.scan(&keys, None, None).await?;
    assert_eq!(after_rows, before);
    assert_eq!(after_keys, index);
    let query = "SELECT a,b FROM w WHERE b=5";
    let out = run(&mut session, query).await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1)),
      ("3".into(), "5".into())
    );
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&meta));
    let fresh = Rc::new(engine.clone_node(&AnyDbConfig::default())?);
    drop(session);
    drop(engine);
    let auth = PgOrgAuth::new(Rc::clone(&fresh), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reopened = EmbedSqlSession::new(Rc::clone(&fresh), identity);
    let out = run(&mut reopened, query).await?;
    assert_eq!(out.row_li.len(), 1);
    let reopened_a = cell(&out, 0, 0);
    let reopened_b = cell(&out, 0, 1);
    assert_eq!((reopened_a.as_str(), reopened_b.as_str()), ("3", "5"));
    assert_eq!(dir_meta(&fresh, org, db, "w").as_ref(), Some(&meta));
    Ok(RollbackOutcome {
      row_cnt: after_rows.len(),
      index_cnt: after_keys.len(),
      reopened_a,
      reopened_b,
    })
  }))
}

#[test]
fn st1_24_autocommit_never_publishes_a_partial_layout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = resolve_keyspace(&cluster, &cfg)?;
    let kv = cluster.scoped(codec.clone());
    let (probe, metrics) = ProbeStore::new(kv.clone());
    let plane = Rc::new(MockTenantPlane::new());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      probe, codec, plane, &cfg,
    )?);
    let (org, db, role) = engine
      .seed("acme", "db", "alice", Default::default())
      .await?;
    let org_id = OrgId::new(org.tenant_id);
    let db_id = db.db_id;
    let identity = try_auth_lookup(org, db, role)
      .map_err(|err| format!("{err:?}"))?
      .identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), identity);
    for sql in [
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)",
      "INSERT INTO w VALUES (1,3,5)",
    ] {
      run(&mut session, sql).await?;
    }
    let meta = dir_meta(&engine, org_id, db_id, "w").ok_or("missing w")?;
    let catalog = obj_key(
      org_id.get(),
      db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let (start, end) = row_range(meta.phys_table_id).to_kv_bounds();
    let range = KeyRange::forward(start, end, 2);
    let old = kv.begin(None).await?;
    let descriptor = old.get(&catalog, None).await?.ok_or("missing catalog")?;
    let rows = old.scan(&range, None).await?;
    assert_eq!(rows.len(), 1);
    metrics.yield_each_call.set(true);
    let mut ddl = Box::pin(run(
      &mut session,
      "ALTER TABLE w ALTER COLUMN a TYPE bigint",
    ));
    let mut completed = false;
    let mut observed_old = false;
    // Pause at every storage boundary. A fresh snapshot must see one whole
    // layout even when the session does not reach its next poll.
    for step in 0..1024 {
      let result = poll_once(ddl.as_mut()).await;
      let snapshot = kv.begin(None).await?;
      let current = snapshot.get(&catalog, None).await?.ok_or("lost catalog")?;
      let data = snapshot.scan(&range, None).await?;
      snapshot.rollback().await?;
      assert_eq!(data.len(), 1);
      assert_eq!(
        current == descriptor,
        data == rows,
        "partial ALTER at step {step}"
      );
      if let Poll::Ready(outcome) = result {
        outcome?;
        assert_ne!(descriptor, current);
        completed = true;
        break;
      }
      observed_old |= current == descriptor;
    }
    assert!(observed_old && completed);
    drop(ddl);
    metrics.yield_each_call.set(false);
    assert_eq!(old.get(&catalog, None).await?, Some(descriptor));
    assert_eq!(old.scan(&range, None).await?, rows);
    old.rollback().await?;
    let out = run(&mut session, "SELECT a,b FROM w").await?;
    assert_eq!(out.row_li.len(), 1);
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1)),
      ("3".into(), "5".into())
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn st1_24_abort_and_rollback_discards_staged_type_change_overlay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer, b integer)",
      "CREATE INDEX w_b ON w(b)",
      "INSERT INTO w VALUES (1,3,5)",
    ] {
      run(&mut session, sql).await?;
    }
    let meta = dir_meta(&engine, org, db, "w").ok_or("missing w")?;
    let catalog = obj_key(
      org.get(),
      db.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let idx = meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "w_b")
      .ok_or("missing w_b")?;
    let (start, end) = row_range(meta.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(start, end, 4);
    let (start, end) =
      index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let keys = KeyRange::forward(start, end, 4);
    let kv = engine.kv_backend();
    let before_catalog = kv
      .get(&catalog, None, None)
      .await?
      .ok_or("missing catalog")?;
    let before_rows = kv.scan(&rows, None, None).await?;
    let before_index = kv.scan(&keys, None, None).await?;
    assert_eq!(before_rows.len(), 1);
    assert_eq!(before_index.len(), 1);

    // Stage an uncommitted column type change inside an explicit transaction
    // and then abort via `abort_and_rollback` while keeping the session alive.
    run(&mut session, "BEGIN").await?;
    run(&mut session, "ALTER TABLE w ALTER COLUMN a TYPE bigint").await?;
    assert!(!session.can_dehydrate());
    session
      .abort_and_rollback()
      .await
      .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
    assert!(session.can_dehydrate());
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&meta));
    assert_eq!(
      kv.get(&catalog, None, None).await?,
      Some(before_catalog.clone())
    );
    assert_eq!(kv.scan(&rows, None, None).await?, before_rows);
    assert_eq!(kv.scan(&keys, None, None).await?, before_index);

    // A subsequent write transaction committed on the same session must not
    // publish the discarded type-change overlay to the shared or durable catalog.
    run(&mut session, "BEGIN").await?;
    run(&mut session, "INSERT INTO w VALUES (2,7,9)").await?;
    run(&mut session, "COMMIT").await?;
    assert!(session.can_dehydrate());
    assert_eq!(dir_meta(&engine, org, db, "w").as_ref(), Some(&meta));
    assert_eq!(kv.get(&catalog, None, None).await?, Some(before_catalog));
    let out = run(&mut session, "SELECT id,a,b FROM w ORDER BY id").await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1), cell(&out, 0, 2)),
      ("1".into(), "3".into(), "5".into())
    );
    assert_eq!(
      (cell(&out, 1, 0), cell(&out, 1, 1), cell(&out, 1, 2)),
      ("2".into(), "7".into(), "9".into())
    );
    let out_idx = run(&mut session, "SELECT a,b FROM w WHERE b=9").await?;
    assert_eq!(out_idx.row_li.len(), 1);
    assert_eq!(
      (cell(&out_idx, 0, 0), cell(&out_idx, 0, 1)),
      ("7".into(), "9".into())
    );

    let fresh = Rc::new(engine.clone_node(&AnyDbConfig::default())?);
    drop(session);
    drop(engine);
    let auth = PgOrgAuth::new(Rc::clone(&fresh), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reopened = EmbedSqlSession::new(Rc::clone(&fresh), identity);
    let out = run(&mut reopened, "SELECT id,a,b FROM w ORDER BY id").await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(
      (cell(&out, 0, 0), cell(&out, 0, 1), cell(&out, 0, 2)),
      ("1".into(), "3".into(), "5".into())
    );
    assert_eq!(
      (cell(&out, 1, 0), cell(&out, 1, 1), cell(&out, 1, 2)),
      ("2".into(), "7".into(), "9".into())
    );
    let out_idx = run(&mut reopened, "SELECT a,b FROM w WHERE b=9").await?;
    assert_eq!(out_idx.row_li.len(), 1);
    assert_eq!(
      (cell(&out_idx, 0, 0), cell(&out_idx, 0, 1)),
      ("7".into(), "9".into())
    );
    assert_eq!(dir_meta(&fresh, org, db, "w").as_ref(), Some(&meta));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
