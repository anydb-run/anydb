//! Stage 5 SQL compute seal: splitter pushdown, DAG statistics, composite
//! primary keys and trigger/savepoint cooperation through the executor bridge.

use std::{
  cell::RefCell,
  env, error, fs, process,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::auth_lookup, tier2::HioSpill};
use anydb_base::{DatabaseId, OwnedDatum, RoleScope, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{DatabaseMeta, TableMeta, TenantMeta};
use anydb_exec::{TABLE_STAT_COL, decode_analyze_resp, stats_key};
use anydb_kv::{CoprClient, CoprRow, CoprValue, KvBackend, MockTiKvClient};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_sql_dialect::PgDialect;
use anydb_sql_vm::{RoutineOutput, RoutineVm};
use anydb_trigger::{
  Event, EventSet, Level, ReplRole, RowImage, StackGuard, Timing, TransitionCapture, TriggerMeta,
  TriggerRunner, TriggerSet,
};
use hio::{MockRuntime, Runtime, fs as hio_fs};
use hio_sync::AbortSource;

mod stage5_seal_support;

use stage5_seal_support::{SessionRoutineHost, SpillTriggerHost, routine_block};

type TestResult = Result<(), Box<dyn error::Error>>;
/// One decoded result row: one optional encoded cell per column.
type EncodedRow = Vec<Option<Vec<u8>>>;

fn diag(error: Box<anydb_pg_err::PgDiag>) -> Box<dyn error::Error> {
  format!("{} ({})", error.message, error.sqlstate).into()
}

async fn new_session() -> Result<EmbedSqlSession, Box<dyn error::Error>> {
  let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
  let (tenant, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let lookup = auth_lookup(tenant, database, role);
  Ok(EmbedSqlSession::new(engine, lookup.identity))
}

/// One mock engine plus the session and identity that own it.
struct TestEngine {
  engine: Rc<EngineCtx>,
  session: EmbedSqlSession,
  tenant: TenantMeta,
  database: DatabaseMeta,
  tenant_id: TenantId,
  db_id: DatabaseId,
}

impl TestEngine {
  async fn new(copr: bool) -> Result<Self, Box<dyn error::Error>> {
    Self::new_cfg(copr, AnyDbConfig::default().work_mem).await
  }

  async fn new_cfg(copr: bool, work_mem: usize) -> Result<Self, Box<dyn error::Error>> {
    let cfg = AnyDbConfig {
      work_mem,
      ..AnyDbConfig::default()
    };
    let mut engine = EngineCtx::new_mock(&cfg)?;
    if copr {
      let client = MockTiKvClient::new(engine.cluster.clone(), engine.keyspace.clone());
      engine.copr_client = Some(Rc::new(CoprClient::new(KvBackend::Mock(client))));
    }
    let engine = Rc::new(engine);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let tenant_id = tenant.tenant_id;
    let db_id = database.db_id;
    let lookup = auth_lookup(tenant.clone(), database.clone(), role);
    let session = EmbedSqlSession::new(Rc::clone(&engine), lookup.identity);
    Ok(Self {
      engine,
      session,
      tenant,
      database,
      tenant_id,
      db_id,
    })
  }

  async fn new_plain() -> Result<Self, Box<dyn error::Error>> {
    Self::new(false).await
  }

  async fn new_copr() -> Result<Self, Box<dyn error::Error>> {
    Self::new(true).await
  }

  /// Opens a session for a fresh non-owner role so row security applies.
  async fn role_session(&self, name: &str) -> Result<EmbedSqlSession, Box<dyn error::Error>> {
    let role = self
      .engine
      .create_role(
        self.tenant_id,
        self.db_id,
        name,
        RoleScope::DatabaseScoped,
        None,
      )
      .await?;
    let lookup = auth_lookup(self.tenant.clone(), self.database.clone(), role);
    Ok(EmbedSqlSession::new(
      Rc::clone(&self.engine),
      lookup.identity,
    ))
  }

  fn table_meta(&self, name: &str) -> Result<TableMeta, Box<dyn error::Error>> {
    self
      .engine
      .dir
      .borrow()
      .table(self.tenant_id, self.db_id, name)
      .map(|entry| entry.meta.clone())
      .ok_or_else(|| format!("table {name} is missing").into())
  }
}

/// Seeds the mock coprocessor with the rows the table already holds.
fn seed_metrics(engine: &TestEngine, meta: &TableMeta) -> Result<(), Box<dyn error::Error>> {
  let prefix = anydb_store::row_prefix(meta.phys_table_id, meta.scope_id);
  let mut row_li = Vec::with_capacity(3);
  for (id, name, score) in [(1_i64, "a", 10_i64), (2, "b", 20), (3, "c", 30)] {
    let mut handle = prefix.clone();
    handle.extend_from_slice(&anydb_tuple::encode_i64(id));
    row_li.push(CoprRow::new(
      handle,
      vec![
        CoprValue::Int(id),
        CoprValue::Text(name.into()),
        CoprValue::Int(score),
      ],
    ));
  }
  engine.engine.cluster.seed_table(meta.phys_table_id, row_li);
  Ok(())
}

async fn run_row_li(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<EncodedRow>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  let Some(last) = out.into_iter().last() else {
    return Ok(Vec::new());
  };
  match last {
    ExecOutput::RowSet(batch) => Ok(
      batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
        .collect(),
    ),
    ExecOutput::Command { .. } | ExecOutput::CopyIn { .. } | ExecOutput::CopyOut { .. } => {
      Ok(Vec::new())
    }
  }
}

async fn exec_ok(session: &mut EmbedSqlSession, sql: &str) -> Result<(), Box<dyn error::Error>> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(diag)?;
  Ok(())
}

fn text_li(row_li: &[EncodedRow]) -> Vec<String> {
  row_li
    .iter()
    .filter_map(|row| row.first().and_then(|cell| cell.as_deref()))
    .map(|raw| String::from_utf8_lossy(raw).into_owned())
    .collect()
}

#[test]
fn explain_tikv_renders_splitter_pushdown_and_analyze_stat() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_copr().await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE metrics (id int8 PRIMARY KEY, name text, score int4)",
    )
    .await?;
    exec_ok(
      &mut te.session,
      "INSERT INTO metrics VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
    )
    .await?;
    let meta = te.table_meta("metrics")?;
    seed_metrics(&te, &meta)?;

    let tikv_li = text_li(
      &run_row_li(
        &mut te.session,
        "EXPLAIN (TIKV) SELECT id, name, score FROM metrics WHERE score >= 20",
      )
      .await?,
    );
    assert!(
      tikv_li.iter().any(|line| line.contains("TableScan")),
      "planned DAG must expose its scan: {tikv_li:?}"
    );
    assert!(
      tikv_li.iter().any(|line| line.contains("Selection")),
      "planned DAG must expose the pushed predicate: {tikv_li:?}"
    );

    let analyze_li = text_li(
      &run_row_li(
        &mut te.session,
        "EXPLAIN (ANALYZE, TIKV) SELECT id, name, score FROM metrics \
         WHERE score >= 20 ORDER BY id",
      )
      .await?,
    );
    assert!(
      analyze_li.iter().any(|line| line.contains("TableScan")),
      "analyzed DAG must keep the coprocessor plan: {analyze_li:?}"
    );
    assert!(
      analyze_li
        .iter()
        .any(|line| line.contains("ExecDetailsV2 request_cnt=") && !line.contains("request_cnt=0")),
      "executed DAG must publish real runtime counters: {analyze_li:?}"
    );

    // The same pushed DAG must return the seeded rows.
    assert_eq!(
      run_row_li(
        &mut te.session,
        "SELECT id, name, score FROM metrics WHERE score >= 20 ORDER BY id",
      )
      .await?,
      vec![
        vec![
          Some(b"2".to_vec()),
          Some(b"b".to_vec()),
          Some(b"20".to_vec())
        ],
        vec![
          Some(b"3".to_vec()),
          Some(b"c".to_vec()),
          Some(b"30".to_vec())
        ],
      ]
    );
    // A primary-key range consumes the splitter's pruned range bounds.
    assert_eq!(
      run_row_li(
        &mut te.session,
        "SELECT id FROM metrics WHERE id <= 2 ORDER BY id",
      )
      .await?,
      vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
    );

    exec_ok(&mut te.session, "ANALYZE metrics(score)").await?;
    exec_ok(&mut te.session, "ANALYZE metrics").await?;
    exec_ok(&mut te.session, "ANALYZE public.metrics").await?;
    exec_ok(
      &mut te.session,
      "ANALYZE \"public\".\"metrics\" (\"score\")",
    )
    .await?;
    exec_ok(&mut te.session, "ANALYZE").await?;
    assert!(
      run_row_li(&mut te.session, "ANALYZE \"public\".\"missing_table\"")
        .await
        .is_err(),
      "a quoted missing relation must still be rejected"
    );
    let mut txn = te.engine.begin_aux_txn(TimeoutBudget::empty()).await?;
    let key = stats_key(te.tenant_id, te.db_id, meta.phys_table_id, TABLE_STAT_COL);
    let Some(raw) = txn.get(&key).await? else {
      return Err("ANALYZE did not publish table statistics".into());
    };
    let stat = decode_analyze_resp(&raw).map_err(|err| err.to_string())?;
    assert_eq!(stat.row_cnt, 3);
    let _ = txn.rollback().await;
    assert!(
      run_row_li(&mut te.session, "ANALYZE metrics(missing_col)")
        .await
        .is_err(),
      "ANALYZE must reject an unknown column"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn composite_primary_key_crud_and_upsert() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE comp (a int4, b int4, v text, PRIMARY KEY (a, b))",
    )
    .await?;
    exec_ok(
      &mut session,
      "INSERT INTO comp VALUES (1, 1, 'x'), (1, 2, 'y'), (2, 1, 'z')",
    )
    .await?;
    exec_ok(
      &mut session,
      "UPDATE comp SET v = 'u' WHERE a = 1 AND b = 2",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT v FROM comp WHERE a = 1 AND b = 2").await?,
      vec![vec![Some(b"u".to_vec())]]
    );
    exec_ok(
      &mut session,
      "INSERT INTO comp VALUES (1, 2, 'w') ON CONFLICT (a, b) DO UPDATE SET v = EXCLUDED.v",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT a, b, v FROM comp ORDER BY a, b").await?,
      vec![
        vec![
          Some(b"1".to_vec()),
          Some(b"1".to_vec()),
          Some(b"x".to_vec())
        ],
        vec![
          Some(b"1".to_vec()),
          Some(b"2".to_vec()),
          Some(b"w".to_vec())
        ],
        vec![
          Some(b"2".to_vec()),
          Some(b"1".to_vec()),
          Some(b"z".to_vec())
        ],
      ]
    );
    exec_ok(&mut session, "DELETE FROM comp WHERE a = 1 AND b = 1").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT count(*) FROM comp").await?,
      vec![vec![Some(b"2".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn row_trigger_and_routine_savepoint_share_one_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut session = new_session().await?;
    exec_ok(
      &mut session,
      "CREATE TABLE items (id int8 PRIMARY KEY, tag text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TABLE item_audit (id int8, tag text)",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION item_row_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN NEW.tag = 'tagged'; RETURN NEW; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION item_stmt_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO item_audit SELECT id, tag FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER item_before BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION item_row_trg()",
    )
    .await?;
    exec_ok(
      &mut session,
      "CREATE TRIGGER item_after AFTER INSERT ON items REFERENCING NEW TABLE AS new_rows \
       FOR EACH STATEMENT EXECUTE FUNCTION item_stmt_trg()",
    )
    .await?;
    exec_ok(&mut session, "INSERT INTO items VALUES (1, 'raw')").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT id, tag FROM items ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"tagged".to_vec())]]
    );
    assert_eq!(
      run_row_li(&mut session, "SELECT id, tag FROM item_audit ORDER BY id").await?,
      vec![vec![Some(b"1".to_vec()), Some(b"tagged".to_vec())]]
    );

    // A routine savepoint rolls its inner block back without touching the
    // outer statement, and the same session keeps firing row triggers.
    exec_ok(&mut session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut session,
      "CREATE FUNCTION savepoint_demo() RETURNS int LANGUAGE plpgsql AS $$ \
       BEGIN \
         INSERT INTO pl_log VALUES (10); \
         BEGIN \
           INSERT INTO pl_log VALUES (20); \
           RAISE EXCEPTION 'rollback inner'; \
         EXCEPTION WHEN OTHERS THEN \
           INSERT INTO pl_log VALUES (30); \
         END; \
         RETURN 1; \
       END $$",
    )
    .await?;
    let _ = run_row_li(&mut session, "SELECT savepoint_demo()").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT v FROM pl_log ORDER BY v").await?,
      vec![
        vec![Some(b"10".to_vec())],
        vec![Some(b"30".to_vec())],
      ]
    );
    exec_ok(&mut session, "INSERT INTO items VALUES (2, 'plain')").await?;
    assert_eq!(
      run_row_li(&mut session, "SELECT tag FROM items WHERE id = 2").await?,
      vec![vec![Some(b"tagged".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn routine_vm_and_trigger_transition_spill_share_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_plain().await?;
    exec_ok(&mut te.session, "CREATE TABLE pl_log (v int8)").await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE metrics (id int8 PRIMARY KEY, name text, score int4)",
    )
    .await?;
    let table = te.table_meta("metrics")?;
    exec_ok(&mut te.session, "BEGIN").await?;
    let session = Rc::new(RefCell::new(Some(te.session)));
    let abort = AbortSource::new();
    let mut vm = RoutineVm::new(SessionRoutineHost {
      session: Rc::clone(&session),
      savepoint_li: Vec::new(),
      abort: abort.token(),
      budget: TimeoutBudget::empty(),
      notice_li: Vec::new(),
      plan_li: Vec::new(),
    });
    match vm.run(&routine_block()).await? {
      RoutineOutput::Scalar(OwnedDatum::Int8(value)) => assert_eq!(value, 42),
      other => return Err(format!("unexpected routine output: {other:?}").into()),
    }
    drop(vm);
    {
      let mut owned = session
        .borrow_mut()
        .take()
        .ok_or("embedded session is unavailable")?;
      exec_ok(&mut owned, "COMMIT").await?;
      let row_li = run_row_li(&mut owned, "SELECT v FROM pl_log ORDER BY v").await?;
      *session.borrow_mut() = Some(owned);
      assert_eq!(
        row_li,
        vec![vec![Some(b"10".to_vec())], vec![Some(b"30".to_vec())],]
      );
    }

    // Statement transition rows spill to disk and replay through a second
    // spill instance, proving the handle paths are shared.
    let spill_root = env::temp_dir().join(format!("anydb-stage5-spill-{}", process::id()));
    let mut writer = HioSpill::new(Some(spill_root.clone()));
    let mut capture = TransitionCapture::new(false, true, 1);
    for idx in 0..5_i64 {
      capture
        .push_new(&mut writer, RowImage::new(vec![OwnedDatum::Int8(idx)]))
        .await
        .map_err(|err| err.to_string())?;
    }
    assert!(
      capture
        .new
        .as_ref()
        .is_some_and(|buffer| buffer.segment_cnt() > 0),
      "small work_mem must seal transition segments"
    );
    let mut trigger_meta = TriggerMeta::new(
      "trg_new",
      Timing::After,
      Level::Statement,
      EventSet::INSERT,
      "trg_fn",
    );
    trigger_meta.transition.new = Some("new_rows".into());
    let set = TriggerSet::new(vec![trigger_meta.clone()])?;
    let stack = StackGuard::new(8);
    {
      let live = AbortSource::new();
      let mut host = SpillTriggerHost {
        counted: 0,
        session: Some(Rc::clone(&session)),
        vm_out: None,
        abort: live.token(),
        budget: TimeoutBudget::empty(),
      };
      let mut runner = TriggerRunner::<_, _, PgDialect>::new(
        &table,
        &set,
        &mut host,
        &mut writer,
        &stack,
        ReplRole::Origin,
      );
      runner
        .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
        .await
        .map_err(|err| err.to_string())?;
      drop(runner);
      assert_eq!(host.counted, 5);
      assert!(
        matches!(host.vm_out, Some(OwnedDatum::Int8(42))),
        "statement trigger must run the routine and its host expression"
      );
    }
    {
      let stopped = AbortSource::new();
      stopped.abort();
      let mut spill = HioSpill::new(Some(spill_root.clone()));
      let mut host = SpillTriggerHost {
        counted: 0,
        session: None,
        vm_out: None,
        abort: stopped.token(),
        budget: TimeoutBudget::empty(),
      };
      let mut runner = TriggerRunner::<_, _, PgDialect>::new(
        &table,
        &set,
        &mut host,
        &mut spill,
        &stack,
        ReplRole::Origin,
      )
      .with_abort(stopped.token());
      assert!(
        runner
          .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
          .await
          .is_err(),
        "an aborted token must stop trigger dispatch"
      );
    }
    {
      let live = AbortSource::new();
      let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
      let mut spill = HioSpill::new(Some(spill_root.clone()));
      let mut host = SpillTriggerHost {
        counted: 0,
        session: None,
        vm_out: None,
        abort: live.token(),
        budget: expired,
      };
      let mut runner = TriggerRunner::<_, _, PgDialect>::new(
        &table,
        &set,
        &mut host,
        &mut spill,
        &stack,
        ReplRole::Origin,
      );
      assert!(
        runner
          .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
          .await
          .is_err(),
        "an expired budget must stop trigger dispatch"
      );
    }
    capture
      .clear(&mut writer)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(writer.segment_cnt(), 0);
    let _ = fs::remove_dir_all(&spill_root); // Mock spills stay in RAM.
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn transition_spill_writes_disk_segment() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_plain().await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE spill_target (id int8 PRIMARY KEY)",
    )
    .await?;
    let table = te.table_meta("spill_target")?;
    let root = env::temp_dir().join(format!("anydb-stage5-disk-spill-{}", process::id()));
    let mut writer = HioSpill::new(Some(root.clone()));
    let mut capture = TransitionCapture::new(false, true, 1);
    for idx in 0..4_i64 {
      capture
        .push_new(&mut writer, RowImage::new(vec![OwnedDatum::Int8(idx)]))
        .await
        .map_err(|err| err.to_string())?;
    }
    assert!(
      capture
        .new
        .as_ref()
        .is_some_and(|buffer| buffer.segment_cnt() > 0),
      "a one-byte work_mem must seal every transition row"
    );
    let file_li = hio_fs::list_file_li(&root)
      .await
      .map_err(|err| err.to_string())?;
    assert!(
      !file_li.is_empty(),
      "sealed transition segments must reach the spill root"
    );

    let mut trigger_meta = TriggerMeta::new(
      "trg_disk",
      Timing::After,
      Level::Statement,
      EventSet::INSERT,
      "trg_disk_fn",
    );
    trigger_meta.transition.new = Some("new_rows".into());
    let set = TriggerSet::new(vec![trigger_meta])?;
    let stack = StackGuard::new(8);
    let live = AbortSource::new();
    let mut host = SpillTriggerHost {
      counted: 0,
      session: None,
      vm_out: None,
      abort: live.token(),
      budget: TimeoutBudget::empty(),
    };
    // A second instance reads the writer's segments through their shared
    // process-unique handle paths.
    let mut reader = HioSpill::new(Some(root.clone()));
    let mut runner = TriggerRunner::<_, _, PgDialect>::new(
      &table,
      &set,
      &mut host,
      &mut reader,
      &stack,
      ReplRole::Origin,
    );
    runner
      .fire_statement(Timing::After, Event::Insert, &[], Some(&capture))
      .await
      .map_err(|err| err.to_string())?;
    drop(runner);
    assert_eq!(host.counted, 4);
    capture
      .clear(&mut writer)
      .await
      .map_err(|err| err.to_string())?;
    assert_eq!(writer.segment_cnt(), 0);
    let _ = hio_fs::remove_dir(&root).await;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dml_transition_spill_replays_in_statement_trigger() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_cfg(false, 1).await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE spill_src (id int8 PRIMARY KEY)",
    )
    .await?;
    exec_ok(&mut te.session, "CREATE TABLE spill_dst (id int8)").await?;
    exec_ok(
      &mut te.session,
      "CREATE FUNCTION spill_copy() RETURNS trigger LANGUAGE plpgsql AS $$ \
       BEGIN INSERT INTO spill_dst SELECT id FROM new_rows; RETURN NULL; END $$",
    )
    .await?;
    exec_ok(
      &mut te.session,
      "CREATE TRIGGER spill_trg AFTER INSERT ON spill_src \
       REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION spill_copy()",
    )
    .await?;
    exec_ok(
      &mut te.session,
      "INSERT INTO spill_src VALUES (1), (2), (3), (4), (5)",
    )
    .await?;
    assert_eq!(
      run_row_li(&mut te.session, "SELECT id FROM spill_dst ORDER BY id").await?,
      (1..=5_i64)
        .map(|id| vec![Some(id.to_string().into_bytes())])
        .collect::<Vec<_>>()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn secondary_index_ignores_primary_key_pushdown_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_plain().await?;
    exec_ok(
      &mut te.session,
      "CREATE TABLE sec_pk (id int8 PRIMARY KEY, sec int4, tag text)",
    )
    .await?;
    exec_ok(&mut te.session, "CREATE INDEX sec_pk_sec ON sec_pk (sec)").await?;
    exec_ok(
      &mut te.session,
      "INSERT INTO sec_pk VALUES \
       (99, 5, 'x'), (100, 5, 'a'), (101, 5, 'b'), (102, 5, 'c'), (103, 6, 'd')",
    )
    .await?;
    assert_eq!(
      text_li(
        &run_row_li(
          &mut te.session,
          "SELECT id FROM sec_pk WHERE id >= 100 AND sec = 5 ORDER BY id",
        )
        .await?
      ),
      vec!["100", "101", "102"]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn dag_scan_reapplies_row_security_predicate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut te = TestEngine::new_copr().await?;
    for sql in [
      "CREATE TABLE rls_gate (id int8 PRIMARY KEY, owner text)",
      "INSERT INTO rls_gate VALUES (1, 'alice'), (2, 'bob'), (3, 'bob')",
      "ALTER TABLE rls_gate ENABLE ROW LEVEL SECURITY",
      "CREATE POLICY p_sel ON rls_gate FOR SELECT USING (owner = 'bob')",
    ] {
      exec_ok(&mut te.session, sql).await?;
    }
    let meta = te.table_meta("rls_gate")?;
    let prefix = anydb_store::row_prefix(meta.phys_table_id, meta.scope_id);
    let mut row_li = Vec::new();
    for (id, owner) in [(1_i64, "alice"), (2, "bob"), (3, "bob")] {
      let mut handle = prefix.clone();
      handle.extend_from_slice(&anydb_tuple::encode_i64(id));
      row_li.push(CoprRow::new(
        handle,
        vec![CoprValue::Int(id), CoprValue::Text(owner.into())],
      ));
    }
    te.engine.cluster.seed_table(meta.phys_table_id, row_li);
    let mut bob = te.role_session("bob").await?;
    assert_eq!(
      run_row_li(&mut bob, "SELECT id FROM rls_gate ORDER BY id").await?,
      vec![vec![Some(b"2".to_vec())], vec![Some(b"3".to_vec())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
