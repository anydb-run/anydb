//! In-process publisher bridge used by the FD1_14 real-publisher tests.

use std::{
  cell::{Cell, RefCell},
  io,
  net::Ipv4Addr,
};

use anydb_base::{DatabaseId, OrgId};
use anydb_pg_engine::engine::{SubscriptionSyncState, subscription_state_key};
use anydb_pg_proto::ReplHandlerSpi;
use anydb_pg_repl::PgReplService;
use anydb_pg_server::Listener;
use anydb_spi_tenant::SessionIdentity;
use hio_chan::oneshot::OneshotRx;

use super::super::*;
use crate::support;

#[path = "fd1_14_bridge/server.rs"]
mod server;
#[path = "fd1_14_bridge/wire.rs"]
mod wire;

type StreamStart = (usize, String, Option<(u64, u64, u64)>);

/// Shared state observed by the in-process publisher bridge.
pub(super) struct BridgeShared {
  pub(super) engine: Rc<MockEngine>,
  pub(super) auth: SessionIdentity,
  pub(super) org_id: u64,
  pub(super) db_id: DatabaseId,
  pub(super) log_li: RefCell<Vec<String>>,
  pub(super) copy_text_li: RefCell<Vec<String>>,
  pub(super) insert_field_li: RefCell<Vec<Vec<String>>>,
  pub(super) stream_gate: RefCell<Option<OneshotRx<()>>>,
  pub(super) advance_slot: RefCell<Option<String>>,
  pub(super) advanced_lsn: RefCell<Option<u64>>,
  pub(super) error_sqlstate_li: RefCell<Vec<String>>,
  /// First failure recorded per publisher connection, keyed by connection id.
  pub(super) conn_err_li: RefCell<Vec<(usize, String)>>,
  /// End reason of every stream phase: `publisher_end_of_stream`, the injected
  /// `transport_disconnect`, `stream_error: ..`, a subscriber close, or `abort`.
  pub(super) stream_end_li: RefCell<Vec<(usize, String)>>,
  /// Every `START_REPLICATION` with its connection id, full command and the
  /// slot state (`restart_lsn`, `confirmed_flush_lsn`, `snapshot_ts`) read
  /// before the stream acquired the slot.
  pub(super) start_record_li: RefCell<Vec<StreamStart>>,
  pub(super) drop_stream_after_xlog_cnt: Cell<Option<usize>>,
  /// Whether the last observed pgoutput message opened an in-stream segment.
  pub(super) in_stream_segment: Cell<bool>,
}

impl BridgeShared {
  fn new(engine: Rc<MockEngine>, auth: SessionIdentity, org_id: u64, db_id: DatabaseId) -> Self {
    Self {
      engine,
      auth,
      org_id,
      db_id,
      log_li: RefCell::new(Vec::new()),
      copy_text_li: RefCell::new(Vec::new()),
      insert_field_li: RefCell::new(Vec::new()),
      stream_gate: RefCell::new(None),
      advance_slot: RefCell::new(None),
      advanced_lsn: RefCell::new(None),
      error_sqlstate_li: RefCell::new(Vec::new()),
      conn_err_li: RefCell::new(Vec::new()),
      stream_end_li: RefCell::new(Vec::new()),
      start_record_li: RefCell::new(Vec::new()),
      drop_stream_after_xlog_cnt: Cell::new(None),
      in_stream_segment: Cell::new(false),
    }
  }
}

/// Seeded engine plus its authenticated SQL session.
pub(super) struct Seeded {
  pub(super) engine: Rc<MockEngine>,
  pub(super) org_id: u64,
  pub(super) db_id: DatabaseId,
  pub(super) auth: SessionIdentity,
  pub(super) session: MockSession,
}

pub(super) fn bind_listener() -> io::Result<(Listener, u16)> {
  let listener = Listener::bind_tcp(
    hio::current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    Default::default(),
  )
  .map_err(wire::io_other)?;
  let port = listener.tcp_addr().map_err(wire::io_other)?.port();
  Ok((listener, port))
}

async fn seed_engine() -> Result<Seeded, Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let (org, database, role) = engine
    .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org.clone(), database.clone(), role)
    .expect("auth lookup requires non-zero tenant and role ids")
    .identity
    .clone();
  let session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
  Ok(Seeded {
    engine,
    org_id: org.tenant_id,
    db_id: database.db_id,
    auth,
    session,
  })
}

async fn create_slot(
  engine: &Rc<MockEngine>,
  auth: &SessionIdentity,
  org_id: u64,
  db_id: DatabaseId,
  sql: &str,
) -> TestResult {
  let cfg = ReplConfig::try_new(OrgId::new(org_id), db_id, "acme_db")
    .expect("ReplConfig::try_new must succeed");
  let backend = engine.repl_backend_with::<BackgroundCdcFeed>(org_id, db_id.get());
  let mut service = PgReplService::new(backend, cfg);
  let abort = AbortSource::new().token();
  let outcome = service
    .handle_command(auth, sql, TimeoutBudget::empty(), &abort)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))?;
  drop(outcome);
  Ok(())
}

pub(super) async fn slot_state(
  engine: &Rc<MockEngine>,
  org_id: u64,
  db_id: DatabaseId,
  name: &str,
) -> Result<SlotState, Box<dyn error::Error>> {
  let key = slot_key(org_id, db_id.get(), name);
  let Some(raw) = engine
    .probe()
    .kv
    .get_raw(&key, TimeoutBudget::empty())
    .await?
  else {
    return Err(format!("missing slot {name}").into());
  };
  Ok(SlotState::decode(&raw)?)
}

pub(super) async fn subscription_state(
  engine: &Rc<MockEngine>,
  org_id: u64,
  db_id: DatabaseId,
  name: &str,
) -> Result<SubscriptionSyncState, Box<dyn error::Error>> {
  let pg_oid = {
    let dir = engine.probe().dir.borrow();
    dir
      .subscription_li(OrgId::new(org_id), db_id)
      .find(|entry| entry.name == name)
      .map(|entry| entry.pg_oid)
      .ok_or_else(|| Box::<dyn error::Error>::from(format!("missing subscription {name}")))?
  };
  let key = subscription_state_key(OrgId::new(org_id), db_id, pg_oid);
  let Some(raw) = engine
    .probe()
    .kv
    .get_raw(&key, TimeoutBudget::empty())
    .await?
  else {
    return Err(format!("missing subscription sync row {name}").into());
  };
  Ok(SubscriptionSyncState::decode(&raw).expect("decode subscription sync row"))
}

pub(super) async fn table_pair_li(
  session: &mut MockSession,
) -> Result<Vec<(i64, i64)>, Box<dyn error::Error>> {
  let row_li = run_sql(session, "SELECT id, v FROM fd1_14_t ORDER BY id").await?;
  let mut out = Vec::with_capacity(row_li.len());
  for row in &row_li {
    out.push((
      cell_txt(row, 0).parse::<i64>().expect("int8 primary key"),
      cell_txt(row, 1).parse::<i64>().expect("int8 value"),
    ));
  }
  Ok(out)
}

pub(super) fn has_query(log: &[String], needle: &str) -> bool {
  log.iter().any(|query| query.contains(needle))
}

pub(super) fn assert_no_query(log: &[String], prefix: &str) {
  assert!(
    !log
      .iter()
      .any(|query| query.trim_start().starts_with(prefix)),
    "unexpected `{prefix}` query: {log:?}"
  );
}

pub(super) async fn setup_publisher(
  slot_sql: &str,
) -> Result<(Seeded, u64), Box<dyn error::Error>> {
  let mut side = seed_engine().await?;
  run_sql(
    &mut side.session,
    "CREATE TABLE fd1_14_t (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  run_sql(
    &mut side.session,
    "INSERT INTO fd1_14_t (id, v) VALUES (1, 10)",
  )
  .await?;
  run_sql(
    &mut side.session,
    "CREATE PUBLICATION fd1_14_pub FOR TABLE fd1_14_t",
  )
  .await?;
  create_slot(&side.engine, &side.auth, side.org_id, side.db_id, slot_sql).await?;
  let slot_lsn = slot_state(&side.engine, side.org_id, side.db_id, "s")
    .await?
    .restart_lsn;
  Ok((side, slot_lsn))
}

pub(super) async fn setup_subscriber(port: u16) -> Result<Seeded, Box<dyn error::Error>> {
  let mut side = seed_engine().await?;
  run_sql(
    &mut side.session,
    "CREATE TABLE fd1_14_t (id int8 PRIMARY KEY, v int8)",
  )
  .await?;
  run_sql(
    &mut side.session,
    "CREATE PUBLICATION fd1_14_pub FOR TABLE fd1_14_t",
  )
  .await?;
  let conninfo = format!(
    "host=127.0.0.1 port={port} user=replicator dbname=app password=s3cret sslmode=disable"
  );
  run_sql(
    &mut side.session,
    &format!(
      "CREATE SUBSCRIPTION fd1_14_sub CONNECTION '{conninfo}' PUBLICATION fd1_14_pub \
       WITH (enabled = true, create_slot = false, copy_data = true, slot_name = 's')"
    ),
  )
  .await?;
  Ok(side)
}

pub(super) fn spawn_bridge(
  listener: Listener,
  side: &Seeded,
  advance_slot: Option<&str>,
) -> Rc<BridgeShared> {
  let shared = Rc::new(BridgeShared::new(
    Rc::clone(&side.engine),
    side.auth.clone(),
    side.org_id,
    side.db_id,
  ));
  *shared.advance_slot.borrow_mut() = advance_slot.map(String::from);
  let server_shared = Rc::clone(&shared);
  hio::spawn_local(async move {
    if let Err(err) = server::serve(listener, Rc::clone(&server_shared)).await {
      server_shared
        .conn_err_li
        .borrow_mut()
        .push((0, format!("accept: {err}")));
    }
  });
  shared
}
