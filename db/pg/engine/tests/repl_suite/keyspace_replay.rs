use anydb_base::OrgId;
use anydb_pg_engine::SharedEngineCfg;
use anydb_spi_type::KeyspaceId;

use super::*;
use crate::support;

#[test]
fn inbound_sink_replays_dml_under_non_default_keyspace() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        keyspace: String::from("ks_nd"),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let engine = Rc::new(support::mock_engine(&cfg)?);
    let keyspace_id = engine.probe().keyspace.id();
    assert_ne!(
      keyspace_id,
      KeyspaceId::DEFAULT,
      "fixture must run outside the default keyspace"
    );
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)?.identity;
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE repl_ks_nd (id int8 PRIMARY KEY, v int8)",
    )
    .await?;

    let mut sink: MockSink = EmbedInboundSink::new(
      InboundSinkStorage {
        backend: engine.backend.clone(),
        keyspace_id,
      },
      Rc::clone(engine.probe().dir),
      OrgId::new(org.tenant_id),
      database.db_id,
      Rc::clone(engine.probe().auto_id),
    );
    let mut state = InboundState::new(PgOutputVersion::V4);
    let relation = PgOutputMsg::Relation {
      stream_xid: None,
      rel_id: 77,
      nspname: "public",
      relname: "repl_ks_nd",
      replica_identity: b'd',
      col_li: vec![
        PgOutputColumn {
          flag: COLUMN_FLAG_PART_OF_KEY,
          name: "id",
          data_type: 20,
          type_modifier: -1,
        },
        PgOutputColumn {
          flag: 0,
          name: "v",
          data_type: 20,
          type_modifier: -1,
        },
      ],
    };

    // Insert one row through the inbound transaction of the non-default keyspace.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 100,
          commit_time: 1,
          xid: 1,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(&push_pgoutput_frame(&relation), &mut sink)
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Insert {
          stream_xid: None,
          rel_id: 77,
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"1"), TupleValue::Text(b"10")],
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
    let rows = run_sql(&mut session, "SELECT v FROM repl_ks_nd WHERE id = 1").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "10");

    // Update the row, reading and rewriting it under the same keyspace AAD.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 200,
          commit_time: 3,
          xid: 2,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Update {
          stream_xid: None,
          rel_id: 77,
          old: Some(OldTuple::Key(TupleData {
            col_li: vec![TupleValue::Text(b"1")],
          })),
          tuple: TupleData {
            col_li: vec![TupleValue::Text(b"1"), TupleValue::Text(b"20")],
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
    let rows = run_sql(&mut session, "SELECT v FROM repl_ks_nd WHERE id = 1").await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_txt(&rows[0], 0), "20");

    // Delete the row with a key-only tuple.
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Begin {
          final_lsn: 300,
          commit_time: 5,
          xid: 3,
        }),
        &mut sink,
      )
      .await?;
    state
      .apply(
        &push_pgoutput_frame(&PgOutputMsg::Delete {
          stream_xid: None,
          rel_id: 77,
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
    let left = run_sql(&mut session, "SELECT count(*) FROM repl_ks_nd").await?;
    assert_eq!(cell_txt(&left[0], 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
