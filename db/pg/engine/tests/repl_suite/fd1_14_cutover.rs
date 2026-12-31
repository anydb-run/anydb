//! FD1_14: a prebuilt slot's initial copy and incremental stream share one cutover.

use core::time::Duration;
use std::{
  cell::{Cell, RefCell},
  io,
  net::Ipv4Addr,
};

use anydb_base::OrgId;
use anydb_pg_engine::engine::{SubTablePhase, SubscriptionSyncState, subscription_state_key};
use anydb_pg_repl::lsn_text;
use anydb_pg_server::{Incoming, Listener};
use hio_exec::sleep;

use super::*;
use crate::support;

/// Subscription holding the prebuilt slot.
const SUB: &str = "fd1_14_sub";
/// Publication subscribed by the worker.
const PUB: &str = "fd1_14_pub";
/// Local and published table name.
const TABLE: &str = "fd1_14_t";
/// Remote relation OID advertised in the stream.
const REL_ID: u32 = 41_000;
/// Cutover point of the slot's first exported snapshot.
const START_LSN: u64 = 100;
/// Cutover point after an independent consumer advanced the slot.
const ADVANCED_LSN: u64 = 200;
/// End LSN of the streamed transaction committed after the final cutover.
const STREAM_END_LSN: u64 = 401;

type FrameMsg = (u8, Vec<u8>);

/// Scripted publisher standing in for an AnyDB walsender with a prebuilt slot.
struct Script {
  /// Ordered `READ_REPLICATION_SLOT` answers; the last answer repeats.
  read_li: Vec<(u64, Option<String>)>,
  /// Index of the next answer.
  stage: usize,
  /// Optional test gate holding the final answer back.
  gate: Option<Rc<Cell<bool>>>,
  /// Snapshot names accepted by `SET TRANSACTION SNAPSHOT`.
  snapshot_li: Vec<String>,
  /// Text body served by the single initial `COPY`.
  copy_body: &'static str,
  /// Row inserted by the incremental stream after the cutover.
  stream_row: (i64, i64),
  /// Every query received by the publisher, in order.
  log_li: Vec<String>,
}

/// Per-connection transaction state of the scripted publisher.
struct ConnState {
  in_txn: bool,
}

fn data_row(field_li: &[Option<&[u8]>]) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(&(field_li.len() as i16).to_be_bytes());
  for field in field_li {
    match field {
      Some(bytes) => {
        out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
        out.extend_from_slice(bytes);
      }
      None => out.extend_from_slice(&(-1_i32).to_be_bytes()),
    }
  }
  out
}

fn error_reply(code: &str, message: &str) -> Vec<FrameMsg> {
  let mut body = Vec::new();
  for (tag, value) in [
    (b'S', "ERROR"),
    (b'V', "ERROR"),
    (b'C', code),
    (b'M', message),
  ] {
    body.push(tag);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
  }
  body.push(0);
  vec![(b'E', body), (b'Z', b"I".to_vec())]
}

fn ready_reply(status: u8) -> Vec<FrameMsg> {
  vec![(b'Z', vec![status])]
}

fn encode_output(msg: &PgOutputMsg<'_>) -> io::Result<Vec<u8>> {
  let mut out = Vec::new();
  msg
    .encode(PgOutputVersion::V4, &mut out)
    .map_err(|err| io::Error::other(err.to_string()))?;
  Ok(out)
}

fn xlog_frame(payload: &[u8], wal_start: u64, wal_end: u64) -> io::Result<FrameMsg> {
  let msg = ReplMsg::XLogData {
    wal_start,
    wal_end,
    send_time: 1,
    data: payload,
  };
  let mut body = Vec::new();
  msg
    .encode(&mut body)
    .map_err(|err| io::Error::other(err.to_string()))?;
  Ok((b'd', body))
}

/// Next `READ_REPLICATION_SLOT` answer, honoring the optional test gate.
fn read_answer(script: &mut Script) -> (u64, Option<String>) {
  let last = script.read_li.len().saturating_sub(1);
  if let Some(gate) = &script.gate
    && script.stage >= last
    && !gate.get()
  {
    return script.read_li[last.saturating_sub(1)].clone();
  }
  let idx = script.stage.min(last);
  script.stage = script.stage.saturating_add(1);
  script.read_li[idx].clone()
}

/// Wire frames of the incremental transaction committed after the cutover.
fn stream_frames(script: &Script) -> io::Result<Vec<FrameMsg>> {
  let (id, v) = script.stream_row;
  let id_text = id.to_string();
  let v_text = v.to_string();
  let relation = encode_output(&PgOutputMsg::Relation {
    stream_xid: None,
    rel_id: REL_ID,
    nspname: "public",
    relname: TABLE,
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
  })?;
  let commit_lsn = STREAM_END_LSN - 1;
  let begin = encode_output(&PgOutputMsg::Begin {
    final_lsn: commit_lsn,
    commit_time: 1,
    xid: 9,
  })?;
  let insert = encode_output(&PgOutputMsg::Insert {
    stream_xid: None,
    rel_id: REL_ID,
    tuple: TupleData {
      col_li: vec![
        TupleValue::Text(id_text.as_bytes()),
        TupleValue::Text(v_text.as_bytes()),
      ],
    },
  })?;
  let commit = encode_output(&PgOutputMsg::Commit {
    flag: 0,
    commit_lsn,
    end_lsn: STREAM_END_LSN,
    commit_time: 2,
  })?;
  let mut frames = vec![(b'W', vec![0, 0, 0])];
  for (idx, payload) in [&relation, &begin, &insert, &commit]
    .into_iter()
    .enumerate()
  {
    frames.push(xlog_frame(payload, idx as u64, idx as u64 + 1)?);
  }
  Ok(frames)
}

fn build_reply(
  script: &mut Script,
  conn: &mut ConnState,
  query: &str,
) -> io::Result<Vec<FrameMsg>> {
  let trimmed = query.trim_start();
  if trimmed.starts_with("IDENTIFY_SYSTEM") {
    let xlogpos = lsn_text(START_LSN);
    return Ok(vec![
      (
        b'D',
        data_row(&[
          Some(b"42"),
          Some(b"1"),
          Some(xlogpos.as_bytes()),
          Some(b"app"),
        ]),
      ),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("SELECT t.oid, t.typname") {
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("SELECT DISTINCT schemaname, tablename") {
    return Ok(vec![
      (
        b'D',
        data_row(&[Some(b"public"), Some(TABLE.as_bytes()), None]),
      ),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("BEGIN") {
    conn.in_txn = true;
    return Ok(ready_reply(b'T'));
  }
  if trimmed.starts_with("ROLLBACK") {
    conn.in_txn = false;
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("COMMIT") {
    conn.in_txn = false;
    return Ok(ready_reply(b'I'));
  }
  if trimmed.starts_with("CREATE_REPLICATION_SLOT") {
    return Ok(error_reply("0A000", "prebuilt slot must not be created"));
  }
  if trimmed.starts_with("DROP_REPLICATION_SLOT") {
    return Ok(error_reply("0A000", "prebuilt slot must not be dropped"));
  }
  if trimmed.starts_with("READ_REPLICATION_SLOT") {
    let (point, snapshot) = read_answer(script);
    let point_text = lsn_text(point);
    let snapshot_field = snapshot.as_deref().map(str::as_bytes);
    return Ok(vec![
      (
        b'D',
        data_row(&[
          Some(b"logical"),
          Some(point_text.as_bytes()),
          Some(b"1"),
          snapshot_field,
        ]),
      ),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("SET TRANSACTION SNAPSHOT") {
    let accepted = conn.in_txn
      && script
        .snapshot_li
        .iter()
        .any(|name| trimmed.contains(&format!("'{name}'")));
    if accepted {
      return Ok(ready_reply(b'I'));
    }
    return Ok(error_reply("22023", "invalid snapshot identifier"));
  }
  if trimmed.contains("gpt.attrs") {
    return Ok(vec![(b'D', data_row(&[None])), (b'Z', b"I".to_vec())]);
  }
  if trimmed.starts_with("SELECT c.oid, c.relreplident,") && trimmed.contains("a.attname") {
    let rel_oid = REL_ID.to_string();
    return Ok(vec![
      (
        b'D',
        data_row(&[
          Some(rel_oid.as_bytes()),
          Some(b"d"),
          Some(b"1"),
          Some(b"id"),
          Some(b"20"),
          Some(b"-1"),
          Some(b"t"),
        ]),
      ),
      (
        b'D',
        data_row(&[
          Some(rel_oid.as_bytes()),
          Some(b"d"),
          Some(b"2"),
          Some(b"v"),
          Some(b"20"),
          Some(b"-1"),
          Some(b"f"),
        ]),
      ),
      (b'Z', b"I".to_vec()),
    ]);
  }
  if trimmed.starts_with("COPY ") {
    let row_cnt = script.copy_body.lines().count();
    let status = if conn.in_txn { b'T' } else { b'I' };
    return Ok(vec![
      (b'H', vec![0, 0, 0]),
      (b'd', script.copy_body.as_bytes().to_vec()),
      (b'c', Vec::new()),
      (b'C', format!("COPY {row_cnt}\0").into_bytes()),
      (b'Z', vec![status]),
    ]);
  }
  if trimmed.starts_with("START_REPLICATION") {
    return stream_frames(script);
  }
  Ok(error_reply(
    "0A000",
    &format!("unexpected query: {trimmed}"),
  ))
}

/// Serves the scripted publisher on `listener` for every worker reconnection.
async fn serve(listener: Listener, script: Rc<RefCell<Script>>) -> io::Result<()> {
  loop {
    let mut conn = match listener
      .accept()
      .await
      .map_err(|err| io::Error::other(err.to_string()))?
    {
      Incoming::Conn(conn) => conn,
      _ => return Err(io::Error::other("expected a replication session")),
    };
    conn.read_startup().await?;
    conn.write_frame(b'R', &[0, 0, 0, 0]).await?;
    conn.write_frame(b'Z', b"I").await?;
    conn.flush().await?;
    let mut conn_state = ConnState { in_txn: false };
    loop {
      let Some(frame) = conn.read_frame().await? else {
        break;
      };
      if frame.tag != b'Q' {
        continue;
      }
      let query = String::from_utf8_lossy(frame.body)
        .trim_end_matches('\0')
        .to_owned();
      let frames = {
        let mut script = script.borrow_mut();
        script.log_li.push(query.clone());
        build_reply(&mut script, &mut conn_state, &query)?
      };
      for (tag, body) in &frames {
        conn.write_frame(*tag, body).await?;
      }
      conn.flush().await?;
    }
  }
}

/// Sorted primary keys currently stored in the local target table.
async fn table_id_li(session: &mut MockSession) -> Result<Vec<i64>, Box<dyn error::Error>> {
  let row_li = run_sql(session, "SELECT id FROM fd1_14_t ORDER BY id").await?;
  let mut out = Vec::with_capacity(row_li.len());
  for row in &row_li {
    out.push(cell_txt(row, 0).parse::<i64>().expect("int8 primary key"));
  }
  Ok(out)
}

/// Loads the durable sync row stored under `sync_key`.
async fn load_sync_state(
  engine: &MockEngine,
  sync_key: &[u8],
) -> Result<Option<SubscriptionSyncState>, Box<dyn error::Error>> {
  let Some(raw) = engine
    .probe()
    .kv
    .get_raw(sync_key, TimeoutBudget::empty())
    .await?
  else {
    return Ok(None);
  };
  Ok(Some(
    SubscriptionSyncState::decode(&raw).expect("decode subscription sync row"),
  ))
}

/// Resolves the allocated OID of one subscription row.
fn subscription_oid(
  engine: &MockEngine,
  org_id: u64,
  database: &anydb_base::DatabaseId,
  name: &str,
) -> Result<u32, Box<dyn error::Error>> {
  let dir = engine.probe().dir.borrow();
  dir
    .subscription_li(OrgId::new(org_id), *database)
    .find(|entry| entry.name == name)
    .map(|entry| entry.pg_oid)
    .ok_or_else(|| format!("missing subscription {name}").into())
}

#[hio::test]
async fn fd1_14_prebuilt_slot_copy_and_stream_use_the_same_cutover() -> io::Result<()> {
  let body: TestResult = async {
    let listener = Listener::bind_tcp(
      hio::current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      Default::default(),
    )
    .map_err(|err| io::Error::other(err.to_string()))?;
    let port = listener
      .tcp_addr()
      .map_err(|err| io::Error::other(err.to_string()))?
      .port();
    let snapshot_name = String::from("fd1_14_gen_a");
    let script = Rc::new(RefCell::new(Script {
      read_li: vec![
        (START_LSN, Some(snapshot_name.clone())),
        (START_LSN, Some(snapshot_name.clone())),
      ],
      stage: 0,
      gate: None,
      snapshot_li: vec![snapshot_name.clone()],
      copy_body: "1\t10\n2\t20\n",
      stream_row: (3, 30),
      log_li: Vec::new(),
    }));
    let server_script = Rc::clone(&script);
    hio::spawn_local(async move {
      let _ = serve(listener, server_script).await;
    });

    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE fd1_14_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION fd1_14_pub FOR TABLE fd1_14_t",
    )
    .await?;
    let conninfo = format!(
      "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
    );
    run_sql(
      &mut session,
      &format!(
        "CREATE SUBSCRIPTION {SUB} CONNECTION '{conninfo}' PUBLICATION {PUB} \
         WITH (enabled = true, create_slot = false, copy_data = true)"
      ),
    )
    .await?;

    let mut ready = false;
    for _ in 0..1_500 {
      if table_id_li(&mut session).await? == vec![1, 2, 3] {
        ready = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      ready,
      "copied and streamed rows must converge: {:?}",
      script.borrow().log_li
    );

    let log = script.borrow().log_li.clone();
    assert!(
      !log
        .iter()
        .any(|query| query.starts_with("CREATE_REPLICATION_SLOT")),
      "a prebuilt slot must never be created by the subscriber"
    );
    assert!(
      !log
        .iter()
        .any(|query| query.starts_with("DROP_REPLICATION_SLOT")),
      "a prebuilt slot must never be dropped by the subscriber"
    );
    assert!(
      log
        .iter()
        .any(|query| query.contains(&format!("SET TRANSACTION SNAPSHOT '{snapshot_name}'"))),
      "the slot snapshot must be imported before any COPY"
    );
    let start_li: Vec<&String> = log
      .iter()
      .filter(|query| query.starts_with("START_REPLICATION"))
      .collect();
    assert_eq!(start_li.len(), 1, "exactly one stream must start");
    assert!(
      start_li[0].contains(&format!("LOGICAL {}", lsn_text(START_LSN))),
      "the stream must resume at the slot cutover: {}",
      start_li[0]
    );

    let pg_oid = subscription_oid(&engine, org.tenant_id, &database.db_id, SUB)?;
    let sync_key = subscription_state_key(OrgId::new(org.tenant_id), database.db_id, pg_oid);
    let state = load_sync_state(&engine, &sync_key)
      .await?
      .ok_or("subscription sync row missing")?;
    assert_eq!(
      state.table_phase("public", TABLE),
      Some(SubTablePhase::Ready)
    );
    assert!(
      state.applied_lsn >= STREAM_END_LSN,
      "the incremental commit must advance the durable cursor"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn fd1_14_partial_copy_rejects_advanced_cutover_and_recovers() -> io::Result<()> {
  let body: TestResult = async {
    let listener = Listener::bind_tcp(
      hio::current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      Default::default(),
    )
    .map_err(|err| io::Error::other(err.to_string()))?;
    let port = listener
      .tcp_addr()
      .map_err(|err| io::Error::other(err.to_string()))?
      .port();
    let snap_a = String::from("fd1_14_gen_a");
    let snap_b = String::from("fd1_14_gen_b");
    let gate = Rc::new(Cell::new(false));
    let script = Rc::new(RefCell::new(Script {
      read_li: vec![
        (START_LSN, Some(snap_a.clone())),
        (ADVANCED_LSN, None),
        (ADVANCED_LSN, Some(snap_b.clone())),
      ],
      stage: 0,
      gate: Some(Rc::clone(&gate)),
      snapshot_li: vec![snap_a.clone(), snap_b.clone()],
      copy_body: "5\t50\n6\t60\n",
      stream_row: (7, 70),
      log_li: Vec::new(),
    }));
    let server_script = Rc::clone(&script);
    hio::spawn_local(async move {
      let _ = serve(listener, server_script).await;
    });

    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth);
    run_sql(
      &mut session,
      "CREATE TABLE fd1_14_t (id int8 PRIMARY KEY, v int8)",
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE PUBLICATION fd1_14_pub FOR TABLE fd1_14_t",
    )
    .await?;
    let conninfo = format!(
      "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
    );
    run_sql(
      &mut session,
      &format!(
        "CREATE SUBSCRIPTION {SUB} CONNECTION '{conninfo}' PUBLICATION {PUB} \
         WITH (enabled = false, create_slot = false, copy_data = true)"
      ),
    )
    .await?;
    let pg_oid = subscription_oid(&engine, org.tenant_id, &database.db_id, SUB)?;
    let sync_key = subscription_state_key(OrgId::new(org.tenant_id), database.db_id, pg_oid);
    // Durable state of an interrupted copy: the table is still in DATA_COPY and
    // one already-copied row is staged locally.
    let mut partial = SubscriptionSyncState {
      applied_lsn: START_LSN,
      table_li: Vec::new(),
    };
    partial.set_table_phase("public", TABLE, SubTablePhase::DataCopy);
    engine
      .probe()
      .kv
      .put_raw(&sync_key, &partial.encode(), TimeoutBudget::empty())
      .await?;
    run_sql(
      &mut session,
      "INSERT INTO fd1_14_t (id, v) VALUES (99, 990)",
    )
    .await?;
    run_sql(&mut session, "ALTER SUBSCRIPTION fd1_14_sub ENABLE").await?;

    // Round one imports the old snapshot, sees the advanced cutover on the
    // confirmation read and rolls the snapshot transaction back.
    let mut rolled_back = false;
    for _ in 0..1_500 {
      if script
        .borrow()
        .log_li
        .iter()
        .any(|query| query.starts_with("ROLLBACK"))
      {
        rolled_back = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      rolled_back,
      "a cutover that advanced after the import must abort the snapshot transaction: {:?}",
      script.borrow().log_li
    );
    // The gate keeps later rounds on the mismatched cutover while the test
    // inspects the durable progress of the aborted round.
    sleep(Duration::from_millis(250)).await;
    let paused_li: Vec<String> = script.borrow().log_li.clone();
    assert!(
      !paused_li.iter().any(|query| query.starts_with("COPY ")),
      "no COPY may run against a mismatched cutover"
    );
    assert!(
      !paused_li
        .iter()
        .any(|query| query.starts_with("START_REPLICATION")),
      "no stream may start against a mismatched cutover"
    );
    assert!(
      !paused_li
        .iter()
        .any(|query| query.starts_with("DROP_REPLICATION_SLOT")),
      "a mismatched cutover must never drop the prebuilt slot"
    );
    assert!(
      !paused_li
        .iter()
        .any(|query| query.starts_with("CREATE_REPLICATION_SLOT")),
      "a mismatched cutover must never recreate the prebuilt slot"
    );
    let paused = load_sync_state(&engine, &sync_key)
      .await?
      .ok_or("subscription sync row missing")?;
    assert_eq!(
      paused.applied_lsn, START_LSN,
      "an aborted cutover must not move the durable cursor"
    );
    assert_eq!(
      paused.table_phase("public", TABLE),
      Some(SubTablePhase::DataCopy),
      "an aborted cutover must keep the partial table phase"
    );
    assert_eq!(
      table_id_li(&mut session).await?,
      vec![99],
      "durable rows of an aborted round stay until a verified reset"
    );

    // Letting the next round adopt the advanced cutover resets the partial copy
    // and copies plus streams from that single new point.
    gate.set(true);
    let mut ready = false;
    for _ in 0..2_000 {
      if table_id_li(&mut session).await? == vec![5, 6, 7] {
        ready = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      ready,
      "the reset copy and stream must converge on the new cutover: {:?}",
      script.borrow().log_li
    );
    let log = script.borrow().log_li.clone();
    assert_eq!(
      log
        .iter()
        .filter(|query| query.starts_with("COPY "))
        .count(),
      1,
      "exactly one copy runs after the verified reset"
    );
    let start_li: Vec<&String> = log
      .iter()
      .filter(|query| query.starts_with("START_REPLICATION"))
      .collect();
    assert_eq!(start_li.len(), 1, "exactly one stream must start");
    assert!(
      start_li[0].contains(&format!("LOGICAL {}", lsn_text(ADVANCED_LSN))),
      "the stream must resume at the advanced cutover: {}",
      start_li[0]
    );
    assert!(
      log
        .iter()
        .any(|query| query.contains(&format!("SET TRANSACTION SNAPSHOT '{snap_b}'"))),
      "the new generation snapshot must be imported"
    );
    assert!(
      !log
        .iter()
        .any(|query| query.starts_with("DROP_REPLICATION_SLOT")),
      "recovery must never drop the prebuilt slot"
    );
    assert!(
      !log
        .iter()
        .any(|query| query.starts_with("CREATE_REPLICATION_SLOT")),
      "recovery must never recreate the prebuilt slot"
    );
    let done = load_sync_state(&engine, &sync_key)
      .await?
      .ok_or("subscription sync row missing")?;
    assert_eq!(
      done.table_phase("public", TABLE),
      Some(SubTablePhase::Ready)
    );
    assert!(
      done.applied_lsn >= STREAM_END_LSN,
      "the incremental commit must advance the durable cursor"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
