//! Replication backend storage contract over the mock catalog.

use core::time::Duration;
use std::{error, rc::Rc, time::Instant};

use anydb::{
  AnyDbConfig, EmbedInboundSink, EmbedReplBackend, EmbedSqlSession, EngineCtx, InboundSinkStorage,
  auth::auth_lookup, parse_conninfo,
};
use anydb_base::{ColId, SqlType, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_fts::TiKvGinStore;
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_pg_proto::{
  COLUMN_FLAG_PART_OF_KEY, ExecOutput, OldTuple, PgOutputColumn, PgOutputMsg, PgOutputVersion,
  ReplFrame, ReplMsg, ReplStreamSpi, SqlSessionSpi, TupleData, TupleValue,
};
use anydb_pg_repl::{
  InboundColumn, InboundRelation, InboundRow, InboundSink, InboundState, Origin, PgReplStream,
  ReplBackend, ReplConfig, SlotState, SnapshotRecord, SslMode, StreamSetup, StreamingMode,
  slot_key, snapshot_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Searches one committed GIN index through an independent snapshot.
async fn gin_hit_li(
  engine: &EngineCtx,
  parent_id: u64,
  col_id: ColId,
  query: &TsQuery,
) -> Result<Vec<Handle>, Box<dyn error::Error>> {
  let mut txn = engine.begin_aux_txn(TimeoutBudget::empty()).await?;
  let budget = txn.budget();
  let mut store = TiKvGinStore::new(&mut txn);
  engine
    .tier2
    .gin_search(&mut store, parent_id, col_id, query, budget)
    .await
    .ok_or("missing gin")?
    .map_err(Into::into)
}

#[test]
fn catalog_rows_support_lease_style_compare_and_put() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    let (tenant, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let mut backend = EmbedReplBackend::new(
      engine.cluster.clone(),
      engine.keyspace.clone(),
      engine.catalog.clone(),
      tenant.tenant_id.get(),
      database.db_id.get(),
    );
    assert_eq!(backend.keyspace_id(), engine.keyspace.id().get());
    assert_eq!(backend.cluster_id(), 7);
    let key = b"repl/slot/s1";
    assert!(backend.get(key).await?.is_none());
    backend.put(key, b"epoch-1").await?;
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-1".as_slice())
    );
    assert!(
      !backend
        .compare_and_put(key, Some(b"stale"), b"epoch-2")
        .await?
    );
    assert!(
      backend
        .compare_and_put(key, Some(b"epoch-1"), b"epoch-2")
        .await?
    );
    assert_eq!(
      backend.get(key).await?.as_deref(),
      Some(b"epoch-2".as_slice())
    );
    backend.delete(key).await?;
    assert!(backend.get(key).await?.is_none());
    // The same writes are visible through the CDC feed.
    let batch = backend
      .poll(0)
      .await?
      .ok_or("the committed writes must reach the CDC feed")?;
    assert!(!batch.event_li.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn cell_txt(row: &[Option<Vec<u8>>], idx: usize) -> String {
  row[idx]
    .as_deref()
    .map(|b| String::from_utf8_lossy(b).into_owned())
    .unwrap_or_default()
}

async fn run_sql(
  session: &mut EmbedSqlSession,
  sql: &str,
) -> Result<Vec<Vec<Option<Vec<u8>>>>, Box<dyn error::Error>> {
  let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let abort = AbortSource::new().token();
  let out_li = session
    .execute_simple(sql, budget, &abort)
    .await
    .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?;
  let mut row_li = Vec::new();
  for out in out_li {
    if let ExecOutput::RowSet(batch) = out {
      for row in batch.row_li {
        row_li.push(row.iter().map(|c| c.map(|b| b.to_vec())).collect());
      }
    }
  }
  Ok(row_li)
}

#[test]
fn parse_conninfo_supports_kv_quoted_and_uri() -> TestResult {
  let kv = parse_conninfo(
    "host=10.0.0.5 port=15439 user=repl password='p@ss\\' word''1' dbname=app sslmode=require application_name=sub1",
  )?;
  assert_eq!(kv.host, "10.0.0.5");
  assert_eq!(kv.port, 15439);
  assert_eq!(kv.user, "repl");
  assert_eq!(kv.password, "p@ss' word'1");
  assert_eq!(kv.database, "app");
  assert_eq!(kv.ssl_mode, SslMode::Require);
  assert_eq!(kv.application_name.as_deref(), Some("sub1"));

  let uri = parse_conninfo("postgresql://alice:s%20ecret@db.local:6432/prod?sslmode=disable")?;
  assert_eq!(uri.host, "db.local");
  assert_eq!(uri.port, 6432);
  assert_eq!(uri.user, "alice");
  assert_eq!(uri.password, "s ecret");
  assert_eq!(uri.database, "prod");
  assert_eq!(uri.ssl_mode, SslMode::Disable);
  Ok(())
}

#[test]
fn subscription_ddl_parses_options_and_cleans_up() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_opts CONNECTION 'host=127.0.0.1 port=59999 dbname=postgres' PUBLICATION pub_a WITH (enabled = false, binary = true, copy_data = false, create_slot = false, slot_name = 'custom_slot')",
    )
    .await?;

    {
      let dir = engine.dir.borrow();
      let entry = dir
        .subscription_li(tenant.tenant_id, database.db_id)
        .find(|s| s.name == "sub_opts")
        .ok_or("missing subscription entry")?;
      assert!(!entry.enabled);
      assert!(entry.binary);
      assert!(!entry.copy_data);
      assert!(!entry.create_slot);
      assert_eq!(entry.slot_name, "custom_slot");
    }

    run_sql(&mut session, "DROP SUBSCRIPTION sub_opts").await?;
    assert!(
      engine
        .dir
        .borrow()
        .subscription_li(tenant.tenant_id, database.db_id)
        .next()
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn push_pgoutput_frame(msg: &PgOutputMsg<'_>) -> Vec<u8> {
  let mut out = Vec::new();
  msg.encode(PgOutputVersion::V4, &mut out).expect("encode");
  out
}

#[test]
fn inbound_sink_applies_extension_scalars_and_arrays_text_and_binary_with_zero_echo() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE ext_sync (
         id int8 PRIMARY KEY,
         c_i8 i8,
         c_u8 u8,
         c_u16 u16,
         c_u32 u32,
         c_u64 u64,
         c_i128 i128,
         c_u128 u128,
         c_vec vector,
         a_i8 i8[],
         a_u64 u64[],
         a_i128 i128[],
         a_u128 u128[],
         a_vec vector[]
       )",
    )
    .await?;

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        cluster: engine.cluster.clone(),
        real_client: None,
        keyspace: engine.keyspace.clone(),
      },
      Rc::clone(&engine.dir),
      tenant.tenant_id,
      database.db_id,
      Rc::clone(&engine.auto_id),
    );
    let mut state = InboundState::new(PgOutputVersion::V4);

    // 1) Learn remote extension scalar + array OIDs via Type ('Y') messages.
    let type_li = [
      (40001_u32, "i8"),
      (40002, "u8"),
      (40003, "u16"),
      (40004, "u32"),
      (40005, "u64"),
      (40006, "i128"),
      (40007, "u128"),
      (40008, "vector"),
      (41001, "_i8"),
      (41005, "_u64"),
      (41006, "_i128"),
      (41007, "_u128"),
      (41008, "_vector"),
    ];
    for (oid, name) in type_li {
      state
        .apply(
          &push_pgoutput_frame(&PgOutputMsg::Type {
            stream_xid: None,
            remote_oid: oid,
            nspname: "public",
            typname: name,
          }),
          &mut sink,
        )
        .await?;
    }
    sink.set_oid_map(state.oid_map().clone());

    let rel_msg = PgOutputMsg::Relation {
      stream_xid: None,
      rel_id: 9999,
      nspname: "public",
      relname: "ext_sync",
      replica_identity: b'd',
      col_li: vec![
        PgOutputColumn { flag: COLUMN_FLAG_PART_OF_KEY, name: "id", data_type: 20, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_i8", data_type: 40001, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u8", data_type: 40002, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u16", data_type: 40003, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u32", data_type: 40004, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u64", data_type: 40005, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_i128", data_type: 40006, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_u128", data_type: 40007, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "c_vec", data_type: 40008, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_i8", data_type: 41001, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_u64", data_type: 41005, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_i128", data_type: 41006, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_u128", data_type: 41007, type_modifier: -1 },
        PgOutputColumn { flag: 0, name: "a_vec", data_type: 41008, type_modifier: -1 },
      ],
    };

    // 2) Transaction 1: text-mode insert.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 1,
          xid: 10,
        }),
        &mut sink,
      )
      .await?;
    state.apply(&push_pgoutput_frame(&rel_msg), &mut sink).await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 9999,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Text(b"-128"),
              TupleValue::Text(b"255"),
              TupleValue::Text(b"65535"),
              TupleValue::Text(b"4294967295"),
              TupleValue::Text(b"18446744073709551615"),
              TupleValue::Text(b"-170141183460469231731687303715884105728"),
              TupleValue::Text(b"340282366920938463463374607431768211455"),
              TupleValue::Text(b"[1.5,-2.25,0]"),
              TupleValue::Text(b"{-1,0,127}"),
              TupleValue::Text(b"{1,18446744073709551615}"),
              TupleValue::Text(b"{-170141183460469231731687303715884105728,42}"),
              TupleValue::Text(b"{0,340282366920938463463374607431768211455}"),
              TupleValue::Text(b"{\"[1,2]\",\"[3.5,-4]\"}"),
            ],
          },
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 110,
          end_lsn: 120,
          commit_time: 2,
        }),
        &mut sink,
      )
      .await?;

    // 3) Transaction 2: binary scalars + text ext-arrays + update with TOAST 'u' + delete.
    let bin_id = 2_i64.to_be_bytes();
    let bin_u8 = [200_u8];
    let bin_u16 = 50000_u16.to_be_bytes();
    let bin_u32 = 3000000000_u32.to_be_bytes();
    let bin_u64 = 12345678901234567890_u64.to_be_bytes();
    let bin_i128 = (-98765432109876543210987654321_i128).to_be_bytes();
    let bin_u128 = 298765432109876543210987654321_u128.to_be_bytes();
    let mut bin_vec = Vec::new();
    bin_vec.extend_from_slice(&2_u16.to_be_bytes());
    bin_vec.extend_from_slice(&0_u16.to_be_bytes());
    bin_vec.extend_from_slice(&4.0_f32.to_be_bytes());
    bin_vec.extend_from_slice(&(-5.5_f32).to_be_bytes());

    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 200,
          commit_time: 3,
          xid: 11,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 9999,
          tuple: TupleData {
            col_li: vec![
              TupleValue::Binary(&bin_id),
              TupleValue::Binary(&[(-7_i8) as u8]),
              TupleValue::Binary(&bin_u8),
              TupleValue::Binary(&bin_u16),
              TupleValue::Binary(&bin_u32),
              TupleValue::Binary(&bin_u64),
              TupleValue::Binary(&bin_i128),
              TupleValue::Binary(&bin_u128),
              TupleValue::Binary(&bin_vec),
              TupleValue::Text(b"{10,-20}"),
              TupleValue::Text(b"{99}"),
              TupleValue::Text(b"{-99}"),
              TupleValue::Text(b"{777}"),
              TupleValue::Text(b"{\"[9,8]\"}"),
            ],
          },
        }),
        &mut sink,
      )
      .await?;
    // Update row 1 keeping c_vec and a_vec as Unchanged ('u')!
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id: 9999,
          old: Some(OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          })),
          tuple: TupleData {
            col_li: vec![
              TupleValue::Text(b"1"),
              TupleValue::Text(b"-1"),
              TupleValue::Text(b"2"),
              TupleValue::Text(b"3"),
              TupleValue::Text(b"4"),
              TupleValue::Text(b"5"),
              TupleValue::Text(b"6"),
              TupleValue::Text(b"7"),
              TupleValue::Toast,
              TupleValue::Text(b"{1,2}"),
              TupleValue::Text(b"{3,4}"),
              TupleValue::Text(b"{5}"),
              TupleValue::Text(b"{6}"),
              TupleValue::Toast,
            ],
          },
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 210,
          end_lsn: 220,
          commit_time: 4,
        }),
        &mut sink,
      )
      .await?;

    let rows = run_sql(
      &mut session,
      "SELECT id, c_i8::text, c_u8::text, c_u16::text, c_u32::text, c_u64::text, c_i128::text, c_u128::text, c_vec::text, a_u64::text, a_vec::text FROM ext_sync ORDER BY id",
    )
    .await?;
    assert_eq!(rows.len(), 2);
    // Row 1 updated values + preserved TOAST vector and vector[].
    assert_eq!(cell_txt(&rows[0], 0), "1");
    assert_eq!(cell_txt(&rows[0], 1), "-1");
    assert_eq!(cell_txt(&rows[0], 7), "7");
    assert_eq!(cell_txt(&rows[0], 8), "[1.5,-2.25,0.0]");
    assert_eq!(cell_txt(&rows[0], 9), "{3,4}");
    assert_eq!(cell_txt(&rows[0], 10), "{\"[1,2]\",\"[3.5,-4]\"}");
    // Row 2 binary scalar + ext array insert.
    assert_eq!(cell_txt(&rows[1], 0), "2");
    assert_eq!(cell_txt(&rows[1], 1), "-7");
    assert_eq!(cell_txt(&rows[1], 2), "200");
    assert_eq!(cell_txt(&rows[1], 3), "50000");
    assert_eq!(cell_txt(&rows[1], 4), "3000000000");
    assert_eq!(cell_txt(&rows[1], 5), "12345678901234567890");
    assert_eq!(cell_txt(&rows[1], 6), "-98765432109876543210987654321");
    assert_eq!(cell_txt(&rows[1], 7), "298765432109876543210987654321");
    assert_eq!(cell_txt(&rows[1], 8), "[4.0,-5.5]");
    assert_eq!(cell_txt(&rows[1], 10), "{\"[9,8]\"}");

    // 4) Delete row 1 with key-only tuple.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 300,
          commit_time: 5,
          xid: 12,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 9999,
          old: OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          }),
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Commit {
          flag: 0,
          commit_lsn: 310,
          end_lsn: 320,
          commit_time: 6,
        }),
        &mut sink,
      )
      .await?;

    let left = run_sql(&mut session, "SELECT count(*) FROM ext_sync").await?;
    assert_eq!(cell_txt(&left[0], 0), "1");

    // 5) Outbound CDC stream with Origin::None must emit ZERO data frames for REPL_INBOUND_SOURCE writes!
    let repl_backend = engine.repl_backend(tenant.tenant_id.get(), database.db_id.get());
    let slot = SlotState::new("slot_loop_check", "pgoutput", 0);
    repl_backend
      .put(
        &slot_key(tenant.tenant_id.get(), database.db_id.get(), "slot_loop_check"),
        &slot.encode(),
      )
      .await?;
    let setup = StreamSetup {
      version: PgOutputVersion::V4,
      origin: Origin::None,
      publication_oid_li: None,
      binary: false,
      streaming: StreamingMode::Off,
      two_phase: false,
      logical_message: false,
      start_lsn: 0,
    };
    let mut stream = PgReplStream::new(
      repl_backend,
      ReplConfig::new(tenant.tenant_id, database.db_id, "acme_db"),
      slot,
      setup,
    );
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    while let Some(frame) = stream
      .next_frame(&abort)
      .await
      .map_err(|d| format!("{} ({})", d.message, d.sqlstate))?
    {
      if let ReplFrame::CopyData(raw) = frame
        && let ReplMsg::XLogData { data, .. } = ReplMsg::parse(raw)?
      {
        let parsed = PgOutputMsg::parse(PgOutputVersion::V4, data)?;
        assert!(
          !matches!(
            parsed,
            PgOutputMsg::Insert { .. } | PgOutputMsg::Update { .. } | PgOutputMsg::Delete { .. }
          ),
          "unexpected echo of REPL_INBOUND_SOURCE write: {parsed:?}"
        );
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn publisher_discovery_snapshot_pin_merge_and_sub_ddl_regressions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE t_pub (id int8 PRIMARY KEY, v_i8 i8, vals _u32, extra u128)",
    )
    .await?;
    run_sql(&mut session, "CREATE PUBLICATION pub_a FOR TABLE t_pub").await?;
    // `ALTER TABLE ADD COLUMN` where column name contains `u8` must still resolve explicit type `i8`.
    run_sql(&mut session, "ALTER TABLE t_pub ADD COLUMN u8_named i8").await?;
    let col_ty_row = run_sql(
      &mut session,
      "SELECT data_type FROM information_schema.columns WHERE table_name = 't_pub' AND column_name = 'u8_named'",
    )
    .await?;
    assert_eq!(cell_txt(&col_ty_row[0], 0), "i8");

    // 1) Publisher `pg_publication_tables` discovery without alias `t`.
    let pub_row_li = run_sql(
      &mut session,
      "SELECT DISTINCT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname IN ('pub_a') ORDER BY schemaname, tablename",
    )
    .await?;
    assert_eq!(pub_row_li.len(), 1);
    assert_eq!(cell_txt(&pub_row_li[0], 0), "public");
    assert_eq!(cell_txt(&pub_row_li[0], 1), "t_pub");

    // PG 19's sequence discovery query must be answered without entering the
    // SQL engine; anydb publications carry no replicated sequences.
    let seq_row_li = run_sql(
      &mut session,
      "SELECT DISTINCT P.pubname AS pubname FROM pg_publication P, \
       LATERAL pg_get_publication_sequences(P.pubname) GPS \
       JOIN pg_subscription_rel PS ON (GPS.relid = PS.srrelid), \
       pg_class C JOIN pg_namespace N ON (N.oid = C.relnamespace) \
       WHERE C.oid = GPS.relid AND P.pubname IN ('pub_a')",
    )
    .await?;
    assert!(seq_row_li.is_empty());

    // 2) Publisher `copy_initial_table` attribute metadata query.
    let meta_row_li = run_sql(
      &mut session,
      "SELECT c.oid, c.relreplident, a.attname, a.atttypid, COALESCE(a.attnum = ANY(i.indkey), false) \
       FROM pg_catalog.pg_class c \
       JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
       JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
       LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = pg_get_replica_identity_index(c.oid) \
       WHERE n.nspname = 'public' AND c.relname = 't_pub' AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum",
    )
    .await?;
    assert_eq!(meta_row_li.len(), 5);
    assert_eq!(cell_txt(&meta_row_li[0], 2), "id");
    assert_eq!(cell_txt(&meta_row_li[0], 4), "t");

    // 3) `MERGE ... WHEN NOT MATCHED THEN INSERT` with array text literal `'{1,2}'`.
    run_sql(&mut session, "INSERT INTO t_pub (id, v_i8, vals, extra) VALUES (1, 5, '{1,2}', 10)").await?;
    run_sql(
      &mut session,
      "MERGE INTO t_pub AS tgt USING (SELECT 2 AS id) AS src ON tgt.id = src.id \
       WHEN NOT MATCHED THEN INSERT (id, v_i8, vals, extra) VALUES (2, 7, '{10,20}', 99)",
    )
    .await?;
    let merged = run_sql(&mut session, "SELECT vals FROM t_pub WHERE id = 2").await?;
    assert_eq!(cell_txt(&merged[0], 0), "{10,20}");

    // 4) `SET TRANSACTION SNAPSHOT` pins read timestamp to exported snapshot_ts.
    let snap_ts = engine.cluster.tso_one();
    let backend = engine.repl_backend(tenant.tenant_id.get(), database.db_id.get());
    let snap_now_ms = Tso::new(snap_ts).physical_ms();
    let snap_rec = SnapshotRecord::new(
      "slot_snap",
      snap_ts,
      1,
      snap_now_ms.saturating_add(60_000),
      database.db_id.get(),
    );
    backend
      .put(
        &snapshot_key(tenant.tenant_id.get(), database.db_id.get(), "slot_snap"),
        &snap_rec.encode(),
      )
      .await?;
    // Expiry is measured in PD TSO physical milliseconds: a record whose TTL
    // equals the current physical time is already dead.
    let expired_rec = SnapshotRecord::new(
      "slot_expired",
      snap_ts,
      1,
      snap_now_ms,
      database.db_id.get(),
    );
    backend
      .put(
        &snapshot_key(
          tenant.tenant_id.get(),
          database.db_id.get(),
          "slot_expired",
        ),
        &expired_rec.encode(),
      )
      .await?;
    // Commit another row strictly AFTER `snap_ts`.
    run_sql(&mut session, "INSERT INTO t_pub (id, v_i8, vals, extra) VALUES (3, 9, '{30}', 100)").await?;
    run_sql(&mut session, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await?;
    run_sql(&mut session, "SET TRANSACTION SNAPSHOT 'slot_snap'").await?;
    let snap_cnt = run_sql(&mut session, "SELECT count(*) FROM t_pub").await?;
    assert_eq!(cell_txt(&snap_cnt[0], 0), "2");
    run_sql(&mut session, "COMMIT").await?;
    let live_cnt = run_sql(&mut session, "SELECT count(*) FROM t_pub").await?;
    assert_eq!(cell_txt(&live_cnt[0], 0), "3");

    // Unknown or expired snapshot rejects with `22023`.
    run_sql(&mut session, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await?;
    let err = run_sql(&mut session, "SET TRANSACTION SNAPSHOT 'no_such_snap'")
      .await
      .expect_err("unknown snapshot must fail")
      .to_string();
    assert!(err.contains("22023"), "{err}");
    run_sql(&mut session, "ROLLBACK").await?;
    run_sql(&mut session, "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ").await?;
    let err = run_sql(&mut session, "SET TRANSACTION SNAPSHOT 'slot_expired'")
      .await
      .expect_err("expired snapshot must fail")
      .to_string();
    assert!(err.contains("22023"), "{err}");
    run_sql(&mut session, "ROLLBACK").await?;

    // 5) Duplicate `CREATE SUBSCRIPTION` / `RENAME TO` rejected with `42710`.
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_dup1 CONNECTION 'host=127.0.0.1 port=1' PUBLICATION pub_a WITH (enabled = false)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_dup2 CONNECTION 'host=127.0.0.1 port=1' PUBLICATION pub_a WITH (enabled = false)",
    )
    .await?;
    let dup_create = run_sql(
      &mut session,
      "CREATE SUBSCRIPTION sub_dup1 CONNECTION 'host=127.0.0.1 port=1' PUBLICATION pub_a WITH (enabled = false)",
    )
    .await
    .expect_err("duplicate subscription must fail")
    .to_string();
    assert!(dup_create.contains("42710"), "{dup_create}");
    let dup_rename = run_sql(&mut session, "ALTER SUBSCRIPTION sub_dup2 RENAME TO sub_dup1")
      .await
      .expect_err("duplicate subscription rename must fail")
      .to_string();
    assert!(dup_rename.contains("42710"), "{dup_rename}");
    run_sql(&mut session, "DROP SUBSCRIPTION sub_dup1").await?;
    run_sql(&mut session, "DROP SUBSCRIPTION sub_dup2").await?;

    // 6) Array column enforces element parsing/coercion and rejects incompatible datums via SQL DML.
    let mismatch = run_sql(&mut session, "INSERT INTO t_pub (id, vals) VALUES (99, 42)")
      .await
      .expect_err("non-array datum must fail for _u32 array column")
      .to_string();
    assert!(
      mismatch.contains("cannot cast") || mismatch.contains("42804"),
      "{mismatch}"
    );
    let bad_elem = run_sql(&mut session, "INSERT INTO t_pub (id, vals) VALUES (99, '{-1}')")
      .await
      .expect_err("negative element must fail for _u32 array column")
      .to_string();
    assert!(bad_elem.contains("22023") || bad_elem.contains("invalid"), "{bad_elem}");
    run_sql(
      &mut session,
      "INSERT INTO t_pub (id, vals) VALUES (98, '{7,8}')",
    )
    .await?;
    let arr_row_li = run_sql(&mut session, "SELECT vals FROM t_pub WHERE id = 98").await?;
    assert_eq!(cell_txt(&arr_row_li[0], 0), "{7,8}");

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn inbound_sink_routes_partitions_maintains_gin_and_applies_copy_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role)
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    run_sql(
      &mut session,
      "CREATE TABLE p_docs (id int8 PRIMARY KEY, body text) PARTITION BY RANGE (id)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE p_docs_lo PARTITION OF p_docs FOR VALUES FROM (1) TO (100)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE TABLE p_docs_hi PARTITION OF p_docs FOR VALUES FROM (100) TO (200)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE INDEX p_docs_gin ON p_docs USING gin (body)",
    )
    .await?;

    let (parent_id, body_col_id) = {
      let dir = engine.dir.borrow();
      let embed = dir
        .table(tenant.tenant_id, database.db_id, "p_docs")
        .ok_or("missing parent table")?;
      let body_id = embed
        .meta
        .column_li
        .iter()
        .find(|c| c.name.as_str() == "body")
        .map(|c| c.col_id)
        .unwrap_or(ColId::new(2));
      (embed.meta.table_id.get(), body_id)
    };

    let rel = InboundRelation {
      rel_id: 99,
      nspname: String::from("public"),
      relname: String::from("p_docs"),
      replica_identity: b'd',
      col_li: vec![
        InboundColumn {
          name: String::from("id"),
          flag: COLUMN_FLAG_PART_OF_KEY,
          remote_oid: 20,
          type_modifier: -1,
          sql_type: Some(SqlType::Int8),
          elem_type: None,
        },
        InboundColumn {
          name: String::from("body"),
          flag: 0,
          remote_oid: 25,
          type_modifier: -1,
          sql_type: Some(SqlType::Text),
          elem_type: None,
        },
      ],
    };

    let mut sink = EmbedInboundSink::new(
      InboundSinkStorage {
        cluster: engine.cluster.clone(),
        real_client: None,
        keyspace: engine.keyspace.clone(),
      },
      Rc::clone(&engine.dir),
      tenant.tenant_id,
      database.db_id,
      Rc::clone(&engine.auto_id),
    )
    .with_tier2(engine.tier2.clone_repl_handle());

    sink.relation(&rel).await?;
    sink.begin(42).await?;
    sink
      .copy_row(b"5\thello\\tworld\\npart1\n150\t\\N\n")
      .await?;
    sink.commit().await?;

    let lo_row_li = run_sql(&mut session, "SELECT id, body FROM p_docs_lo ORDER BY id").await?;
    assert_eq!(
      lo_row_li,
      vec![vec![
        Some(b"5".to_vec()),
        Some(b"hello\tworld\npart1".to_vec())
      ]]
    );
    let hi_row_li = run_sql(&mut session, "SELECT id, body FROM p_docs_hi ORDER BY id").await?;
    assert_eq!(hi_row_li, vec![vec![Some(b"150".to_vec()), None]]);

    let q_hello = TsQuery::parse("hello")?;
    let hit_before_li = gin_hit_li(&engine, parent_id, body_col_id, &q_hello).await?;
    assert_eq!(hit_before_li.len(), 1);

    // Update row 5 -> 155 across partitions and refresh GIN tokens.
    let old_5 = InboundRow {
      value_li: vec![Some(b"5".to_vec())],
      binary_li: vec![false],
    };
    let new_155 = InboundRow {
      value_li: vec![Some(b"155".to_vec()), Some(b"moved_token".to_vec())],
      binary_li: vec![false, false],
    };
    sink.begin(42).await?;
    sink.update(&rel, Some(&old_5), &new_155).await?;
    sink.commit().await?;

    let lo_after = run_sql(&mut session, "SELECT count(*) FROM p_docs_lo").await?;
    assert_eq!(cell_txt(&lo_after[0], 0), "0");
    let hi_after = run_sql(&mut session, "SELECT id, body FROM p_docs_hi ORDER BY id").await?;
    assert_eq!(
      hi_after,
      vec![
        vec![Some(b"150".to_vec()), None],
        vec![Some(b"155".to_vec()), Some(b"moved_token".to_vec())],
      ]
    );
    assert!(
      gin_hit_li(&engine, parent_id, body_col_id, &q_hello)
        .await?
        .is_empty()
    );
    let q_moved = TsQuery::parse("moved_token")?;
    let hit_moved_li = gin_hit_li(&engine, parent_id, body_col_id, &q_moved).await?;
    assert_eq!(hit_moved_li.len(), 1);
    assert_ne!(hit_moved_li, hit_before_li);

    // Delete 150 and truncate parent clearing remaining leaf rows & GIN.
    let key_150 = InboundRow {
      value_li: vec![Some(b"150".to_vec())],
      binary_li: vec![false],
    };
    sink.begin(42).await?;
    sink.delete(&rel, &key_150).await?;
    sink.truncate(&[99], 0).await?;
    sink.commit().await?;

    let hi_final = run_sql(&mut session, "SELECT count(*) FROM p_docs_hi").await?;
    assert_eq!(cell_txt(&hi_final[0], 0), "0");
    assert!(
      gin_hit_li(&engine, parent_id, body_col_id, &q_moved)
        .await?
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pgadmin_catalog_surfaces_publication_subscription_and_trigger() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = Rc::new(EngineCtx::new_mock(&AnyDbConfig::default())?);
    let (tenant, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(tenant.clone(), database.clone(), role).identity.clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);

    for sql in [
      "CREATE TYPE public.mood AS ENUM ('low', 'high')",
      "CREATE TABLE public.trg_t (id int8 PRIMARY KEY, label text)",
      "CREATE FUNCTION public.trg_f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
      "CREATE TRIGGER trg_one BEFORE INSERT ON public.trg_t FOR EACH ROW EXECUTE FUNCTION public.trg_f()",
      "CREATE PUBLICATION pub_a FOR TABLE public.trg_t",
      "CREATE SUBSCRIPTION sub_a CONNECTION 'host=127.0.0.1 port=1 dbname=x' PUBLICATION pub_a WITH (connect = false, create_slot = false, enabled = false)",
    ] {
      run_sql(&mut session, sql).await?;
    }

    let pub_row_li = run_sql(
      &mut session,
      "SELECT pubname FROM pg_catalog.pg_publication WHERE pubname = 'pub_a'",
    )
    .await?;
    assert_eq!(pub_row_li.len(), 1);
    assert_eq!(cell_txt(&pub_row_li[0], 0), "pub_a");

    let pub_table_li = run_sql(
      &mut session,
      "SELECT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname = 'pub_a'",
    )
    .await?;
    assert_eq!(pub_table_li.len(), 1);
    assert_eq!(cell_txt(&pub_table_li[0], 1), "trg_t");

    let sub_row_li = run_sql(
      &mut session,
      "SELECT subname, subenabled::text, subpublications FROM pg_catalog.pg_subscription",
    )
    .await?;
    assert_eq!(sub_row_li.len(), 1);
    assert_eq!(cell_txt(&sub_row_li[0], 0), "sub_a");
    assert_eq!(cell_txt(&sub_row_li[0], 1), "false");
    assert!(cell_txt(&sub_row_li[0], 2).contains("pub_a"));

    let trigger_li = run_sql(
      &mut session,
      "SELECT tgname, pg_catalog.pg_get_triggerdef(oid) FROM pg_catalog.pg_trigger WHERE NOT tgisinternal",
    )
    .await?;
    assert_eq!(trigger_li.len(), 1);
    assert_eq!(cell_txt(&trigger_li[0], 0), "trg_one");
    assert!(cell_txt(&trigger_li[0], 1).contains("CREATE TRIGGER trg_one"));

    let tableoid_li = run_sql(
      &mut session,
      "SELECT con.tableoid FROM pg_catalog.pg_constraint con WHERE con.conrelid = 'public.trg_t'::regclass AND con.contype = 'p'",
    )
    .await?;
    assert_eq!(tableoid_li.len(), 1);
    assert_eq!(cell_txt(&tableoid_li[0], 0), "2606");

    let enum_li = run_sql(
      &mut session,
      "SELECT e.enumlabel FROM pg_catalog.pg_enum e JOIN pg_catalog.pg_type t ON t.oid = e.enumtypid WHERE t.typname = 'mood' ORDER BY e.enumsortorder",
    )
    .await?;
    assert_eq!(enum_li.len(), 2);
    assert_eq!(cell_txt(&enum_li[0], 0), "low");
    assert_eq!(cell_txt(&enum_li[1], 0), "high");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn replication_slot_listing_reads_persisted_slots() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let engine = EngineCtx::new_mock(&AnyDbConfig::default())?;
    let (tenant, database, _role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let backend = engine.repl_backend(tenant.tenant_id.get(), database.db_id.get());
    let slot = SlotState::new("slot_a", "pgoutput", 0x10_0000_0010);
    backend
      .put(
        &slot_key(tenant.tenant_id.get(), database.db_id.get(), "slot_a"),
        &slot.encode(),
      )
      .await?;
    let slot_li = backend.list_repl_slot_li().await?;
    assert_eq!(slot_li.len(), 1);
    assert_eq!(slot_li[0].name, "slot_a");
    assert_eq!(slot_li[0].plugin, "pgoutput");
    assert_eq!(slot_li[0].restart_lsn, 0x10_0000_0010);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
