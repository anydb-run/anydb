//! A NULL fixed-width column still shifts the fields that follow it.

use std::{error, pin::pin, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget};
use anydb_catalog::{HandleLayout, obj_key};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgOrgAuth, auth::try_auth_lookup};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_type::SqlType;
use anydb_store::{index_range, row_range};
use anydb_tuple::RowV2;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::{
  auth::login,
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  dir_meta,
  poll::poll_once,
  probe_store::ProbeStore,
  support::{SimEngine, resolve_keyspace},
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn st1_07_null_slots_reject_layout_changes_before_publication() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    // Exercise both offset widths, plus rows from before and after ADD COLUMN.
    let long = "z".repeat(usize::from(u16::MAX) + 1);
    for sql in [
      "CREATE TABLE slot_probe (id bigint PRIMARY KEY, gap bigint, adjacent integer, note text)",
      "CREATE INDEX slot_adjacent ON slot_probe (adjacent)",
      "INSERT INTO slot_probe VALUES (1, NULL, 5, 's')",
      "ALTER TABLE slot_probe ADD COLUMN extra text",
      &format!("INSERT INTO slot_probe VALUES (2, NULL, -7, '{long}', 'tail')"),
    ] {
      run(&mut session, sql).await?;
    }
    let table = || dir_meta(&engine, org, db, "slot_probe").ok_or("slot_probe missing");
    let meta = table()?;
    let idx = meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "slot_adjacent")
      .ok_or("slot_adjacent missing")?;
    let (begin, end) = row_range(meta.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(begin, end, 3);
    let (begin, end) =
      index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let index = KeyRange::forward(begin, end, 3);
    let kv = engine.kv_backend();
    let snapshot = kv.begin(None).await?;
    let before = snapshot.scan(&rows, None).await?;
    let keys = snapshot.scan(&index, None).await?;
    assert_eq!(before.len(), 2);
    assert!(before.iter().all(|row| RowV2::is_dense_frame(&row.val)));
    assert_eq!(keys.len(), 2);

    let narrow = "ALTER TABLE slot_probe ALTER COLUMN gap TYPE integer";
    let abort = AbortSource::new();
    abort.abort();
    let diag = session
      .execute_simple(narrow, TimeoutBudget::empty(), &abort.token())
      .await
      .err()
      .ok_or("cancelled DDL succeeded")?;
    assert_eq!(diag.sqlstate, "57014");
    assert_eq!(table()?, meta);
    for sql in [
      narrow,
      "ALTER TABLE slot_probe ALTER COLUMN gap SET DATA TYPE text",
      "ALTER TABLE slot_probe ALTER COLUMN gap TYPE float8",
      "ALTER TABLE slot_probe ALTER COLUMN note TYPE varchar(65536), ALTER COLUMN gap TYPE integer",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
      assert_eq!(table()?, meta, "{sql}");
      assert_eq!(kv.scan(&rows, None, None).await?, before, "{sql}");
      assert_eq!(kv.scan(&index, None, None).await?, keys, "{sql}");
    }
    run(&mut session, "BEGIN").await?;
    assert_eq!(run_err(&mut session, narrow).await?.sqlstate, "0A000");
    assert_eq!(run_err(&mut session, "SELECT 1").await?.sqlstate, "25P02");
    run(&mut session, "ROLLBACK").await?;
    assert_eq!(table()?, meta);
    assert_eq!(kv.scan(&rows, None, None).await?, before);
    assert_eq!(kv.scan(&index, None, None).await?, keys);
    assert_eq!(snapshot.scan(&rows, None).await?, before);
    assert_eq!(snapshot.scan(&index, None).await?, keys);
    snapshot.rollback().await?;

    // Discard all resident descriptors and reload from the same durable KV state.
    let fresh = Rc::new(engine.clone_node(&AnyDbConfig::default())?);
    drop(session);
    drop(engine);
    let auth = PgOrgAuth::new(Rc::clone(&fresh), Some("acme"));
    let identity = login(&auth, "acme", "alice", "acme_db").await?;
    let mut reopened = EmbedSqlSession::new(Rc::clone(&fresh), identity);
    let out = run(
      &mut reopened,
      "SELECT gap, adjacent, note, extra FROM slot_probe ORDER BY id",
    )
    .await?;
    assert_eq!(out.row_li.len(), 2);
    assert_eq!(cell(&out, 0, 0), "NULL");
    assert_eq!(cell(&out, 0, 1), "5");
    assert_eq!(cell(&out, 0, 2), "s");
    assert_eq!(cell(&out, 0, 3), "NULL");
    assert_eq!(cell(&out, 1, 0), "NULL");
    assert_eq!(cell(&out, 1, 1), "-7");
    assert_eq!(cell(&out, 1, 2), long);
    assert_eq!(cell(&out, 1, 3), "tail");
    let hit = run(
      &mut reopened,
      "SELECT id FROM slot_probe WHERE adjacent = 5",
    )
    .await?;
    assert_eq!(cell(&hit, 0, 0), "1");
    let reopened_meta = || dir_meta(&fresh, org, db, "slot_probe").ok_or("slot_probe missing");
    assert_eq!(reopened_meta()?.column_li, meta.column_li);
    run(
      &mut reopened,
      "ALTER TABLE slot_probe ALTER COLUMN note TYPE varchar(65536)",
    )
    .await?;
    assert!(
      reopened_meta()?
        .column_li
        .iter()
        .any(|col| col.name.as_str() == "note" && col.pg_type == SqlType::Varchar)
    );
    assert_eq!(kv.scan(&rows, None, None).await?, before);
    assert_eq!(kv.scan(&index, None, None).await?, keys);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn st1_07_empty_table_can_change_physical_layout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE TABLE empty_probe (id bigint PRIMARY KEY, gap bigint, adjacent integer)",
      "ALTER TABLE empty_probe ALTER COLUMN gap TYPE integer",
      "INSERT INTO empty_probe VALUES (1, 12, 5)",
    ] {
      run(&mut session, sql).await?;
    }
    let meta = dir_meta(&engine, org, db, "empty_probe").ok_or("empty_probe missing")?;
    assert!(
      meta
        .column_li
        .iter()
        .any(|col| col.name.as_str() == "gap" && col.pg_type == SqlType::Int4)
    );
    let out = run(&mut session, "SELECT gap, adjacent FROM empty_probe").await?;
    assert_eq!(cell(&out, 0, 0), "12");
    assert_eq!(cell(&out, 0, 1), "5");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn st1_07_interrupt_after_first_row_keeps_descriptor_and_binary_tail() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let codec = resolve_keyspace(&cluster, &cfg)?;
    let kv = cluster.scoped(codec.clone());
    let (probe, metrics) = ProbeStore::new(kv.clone());
    let plane = Rc::new(MockTenantPlane::new());
    let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      probe,
      codec.clone(),
      plane,
      &cfg,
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
      "CREATE TABLE t(id bigint PRIMARY KEY, v bigint, w int, b bytea)",
      r"INSERT INTO t VALUES(1,NULL,5,'\x41')",
      "CREATE INDEX t_w ON t(w)",
    ] {
      run(&mut session, sql).await?;
    }
    let out = run(&mut session, "SELECT w, encode(b,'hex') FROM t WHERE id=1").await?;
    assert_eq!(cell(&out, 0, 0), "5");
    assert_eq!(cell(&out, 0, 1), "41");
    let meta = dir_meta(&engine, org_id, db_id, "t").ok_or("table missing")?;
    let catalog = obj_key(
      org_id.get(),
      db_id.get(),
      meta.schema_id.get(),
      meta.table_id.get(),
    );
    let descriptor = kv
      .get(&catalog, None, None)
      .await?
      .ok_or("descriptor missing")?;
    let idx = meta
      .index_li
      .iter()
      .find(|i| i.name.as_str() == "t_w")
      .ok_or("index missing")?;
    let (begin, end) =
      index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let index = KeyRange::forward(begin, end, 2);
    let (begin, end) = row_range(meta.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(begin, end, 2);
    let before = kv.scan(&rows, None, None).await?;
    let keys = kv.scan(&index, None, None).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(keys.len(), 1);

    // Stop the statement at its first KV suspension following the layout probe.
    metrics.reset();
    metrics.scan_prefix_filter.replace(Some(rows.start.clone()));
    metrics.yield_each_call.set(true);
    {
      let mut ddl = pin!(run(
        &mut session,
        "ALTER TABLE t ALTER COLUMN v TYPE integer",
      ));
      for _ in 0..1024 {
        assert!(
          poll_once(ddl.as_mut()).await.is_pending(),
          "no interruption point"
        );
        if !metrics.filtered_scan_limit_li.borrow().is_empty() {
          break;
        }
      }
      assert_eq!(&*metrics.filtered_scan_limit_li.borrow(), &[1]);
    }
    metrics.yield_each_call.set(false);
    drop(session);
    drop(engine);
    drop(kv);
    let reopened = cluster.scoped(codec);
    assert_eq!(reopened.get(&catalog, None, None).await?, Some(descriptor));
    assert_eq!(reopened.scan(&rows, None, None).await?, before);
    assert_eq!(reopened.scan(&index, None, None).await?, keys);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn st1_07_bool_pk_handle_layout_requires_empty_table() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE TABLE bool_pk_probe (pk boolean PRIMARY KEY, v integer)",
      "CREATE INDEX bool_pk_v ON bool_pk_probe (v)",
      "INSERT INTO bool_pk_probe VALUES (true, 10)",
    ] {
      run(&mut session, sql).await?;
    }
    let table = || dir_meta(&engine, org, db, "bool_pk_probe").ok_or("bool_pk_probe missing");
    let meta = table()?;
    assert!(matches!(meta.handle_layout()?, HandleLayout::CommonPk(_)));
    let idx = meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "bool_pk_v")
      .ok_or("bool_pk_v missing")?;
    let (begin, end) = row_range(meta.phys_table_id).to_kv_bounds();
    let rows = KeyRange::forward(begin, end, 4);
    let (begin, end) =
      index_range(meta.phys_table_id, i64::try_from(idx.index_id.get())?).to_kv_bounds();
    let index = KeyRange::forward(begin, end, 4);
    let kv = engine.kv_backend();
    let before = kv.scan(&rows, None, None).await?;
    let keys = kv.scan(&index, None, None).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(keys.len(), 1);

    for sql in [
      "ALTER TABLE bool_pk_probe ALTER COLUMN pk TYPE bigint",
      "ALTER TABLE bool_pk_probe ALTER COLUMN pk TYPE int4",
      "ALTER TABLE bool_pk_probe ALTER COLUMN pk TYPE int1",
    ] {
      assert_eq!(run_err(&mut session, sql).await?.sqlstate, "0A000", "{sql}");
      assert_eq!(table()?, meta, "{sql}");
      assert_eq!(kv.scan(&rows, None, None).await?, before, "{sql}");
      assert_eq!(kv.scan(&index, None, None).await?, keys, "{sql}");
    }

    // Reverse narrowing (`int -> bool`) on a populated single-column PK rejects,
    // while widening one component of a composite PK remains allowed.
    for sql in [
      "CREATE TABLE int_pk_probe (pk integer PRIMARY KEY, v integer)",
      "INSERT INTO int_pk_probe VALUES (1, 2)",
      "CREATE TABLE comp_pk_probe (a boolean, b integer, PRIMARY KEY (a, b))",
      "INSERT INTO comp_pk_probe VALUES (true, 7)",
    ] {
      run(&mut session, sql).await?;
    }
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE int_pk_probe ALTER COLUMN pk TYPE boolean",
      )
      .await?
      .sqlstate,
      "0A000"
    );
    run(
      &mut session,
      "ALTER TABLE comp_pk_probe ALTER COLUMN a TYPE integer",
    )
    .await?;
    let comp_out = run(
      &mut session,
      "SELECT a, b FROM comp_pk_probe WHERE a = 1 AND b = 7",
    )
    .await?;
    assert_eq!(cell(&comp_out, 0, 0), "1");
    assert_eq!(cell(&comp_out, 0, 1), "7");

    // Once emptied, the single-column PK may switch from CommonPk to IntPk.
    run(&mut session, "DELETE FROM bool_pk_probe").await?;
    run(
      &mut session,
      "ALTER TABLE bool_pk_probe ALTER COLUMN pk TYPE bigint",
    )
    .await?;
    let widened_meta = table()?;
    assert!(matches!(
      widened_meta.handle_layout()?,
      HandleLayout::IntPk(_)
    ));
    assert!(
      widened_meta
        .column_li
        .iter()
        .any(|col| col.name.as_str() == "pk" && col.pg_type == SqlType::Int8)
    );
    for sql in [
      "INSERT INTO bool_pk_probe VALUES (42, 10)",
      "INSERT INTO bool_pk_probe VALUES (-7, 20)",
    ] {
      run(&mut session, sql).await?;
    }
    let by_idx = run(&mut session, "SELECT pk FROM bool_pk_probe WHERE v = 10").await?;
    assert_eq!(cell(&by_idx, 0, 0), "42");
    let by_pk = run(&mut session, "SELECT v FROM bool_pk_probe WHERE pk = -7").await?;
    assert_eq!(cell(&by_pk, 0, 0), "20");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[cfg(feature = "pgvector")]
#[test]
fn st1_07_vector_typmod_narrowing_checks_existing_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE EXTENSION IF NOT EXISTS vector",
      "CREATE TABLE vec_probe (id bigint PRIMARY KEY, emb vector(4))",
      "INSERT INTO vec_probe VALUES (1, '[1, 2, 3, 4]')",
    ] {
      run(&mut session, sql).await?;
    }
    let table = || dir_meta(&engine, org, db, "vec_probe").ok_or("vec_probe missing");
    let meta = table()?;
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE vec_probe ALTER COLUMN emb TYPE vector(2)",
      )
      .await?
      .sqlstate,
      "22000"
    );
    assert_eq!(table()?, meta);

    // Same dimension and unconstrained `vector` remain valid with existing rows.
    for sql in [
      "ALTER TABLE vec_probe ALTER COLUMN emb TYPE vector(4)",
      "ALTER TABLE vec_probe ALTER COLUMN emb TYPE vector",
    ] {
      run(&mut session, sql).await?;
    }
    assert_eq!(
      run_err(
        &mut session,
        "ALTER TABLE vec_probe ALTER COLUMN emb TYPE vector(2)",
      )
      .await?
      .sqlstate,
      "22000"
    );
    run(
      &mut session,
      "ALTER TABLE vec_probe ALTER COLUMN emb TYPE vector(4)",
    )
    .await?;
    let before_del = run(
      &mut session,
      "SELECT vector_dims(emb) FROM vec_probe WHERE id = 1",
    )
    .await?;
    assert_eq!(cell(&before_del, 0, 0), "4");

    // Once emptied, narrowing to `vector(2)` succeeds and enforces `dim = 2`.
    run(&mut session, "DELETE FROM vec_probe").await?;
    run(
      &mut session,
      "ALTER TABLE vec_probe ALTER COLUMN emb TYPE vector(2)",
    )
    .await?;
    let narrowed = table()?;
    let emb = narrowed
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "emb")
      .ok_or("emb missing")?;
    assert_eq!(emb.pg_type, SqlType::Vector);
    assert_eq!(emb.typmod, 2);
    run(&mut session, "INSERT INTO vec_probe VALUES (2, '[1, 2]')").await?;
    assert_eq!(
      run_err(
        &mut session,
        "INSERT INTO vec_probe VALUES (3, '[1, 2, 3, 4]')",
      )
      .await?
      .sqlstate,
      "22000"
    );
    let after = run(
      &mut session,
      "SELECT vector_dims(emb) FROM vec_probe WHERE id = 2",
    )
    .await?;
    assert_eq!(cell(&after, 0, 0), "2");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
