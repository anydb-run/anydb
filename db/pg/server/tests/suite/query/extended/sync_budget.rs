//! Regression checks for implicit extended-pipeline `Sync` parameter and deadline scoping.

use std::{borrow::Cow, cell::RefCell, rc::Rc};

use anydb_base::{Oid, TimeoutBudget, TimeoutCfg, Tso};
use anydb_net::Shutdown;
use anydb_pg_proto::{
  BeMessage, BindReq, CopyOutStep, ExecOutput, FeMessage, FieldDescription, FormatCode, GucDelta,
  NotificationItem, PgResult, RowBatch, SqlSessionSpi, StmtDescription, TransactionStatus,
  pg_error,
};
use anydb_pg_server::{Server, SessionOpenSpi};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::SqlType;
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::support::{
  PASSWORD, USER,
  auth::MockAuth,
  client::{Client, Frame},
  harness::{bind, cfg},
  hook::NoHook,
  repl::MockRepl,
  session::MockSession,
  wire::{
    bind_frame, execute_frame, expect_command, expect_ready, expect_tag, fe, parse_frame,
    row_value, sync_frame, tx_status,
  },
};

#[derive(Default)]
struct SyncBudgetProbe {
  parse_deadlines: Vec<(String, bool)>,
  exec_deadlines: Vec<(String, bool)>,
}

struct SyncProbeSession {
  inner: MockSession,
  probe: Rc<RefCell<SyncBudgetProbe>>,
  explicit: bool,
  local_stmt_ms: Option<u64>,
  local_app: Option<String>,
  stmt_sql: HashMap<String, String>,
  portal_stmt: HashMap<String, String>,
  show_buf: String,
}

impl SyncProbeSession {
  fn clear_local(&mut self) {
    self.local_stmt_ms = None;
    self.local_app = None;
    self.explicit = false;
    self.inner.txn = TransactionStatus::Idle;
  }

  fn show_row(&mut self, col: &'static str, val: String) -> ExecOutput<'_> {
    self.show_buf = val;
    ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new(col, SqlType::Text, FormatCode::Text)],
      row_li: vec![Cow::Owned(vec![Some(self.show_buf.as_bytes())])],
      cmd_tag: "SHOW".into(),
      suspended: false,
    })
  }
}

macro_rules! fwd_probe {
  (sync $(fn $n:ident(&self) -> $r:ty;)*) => {
    $(fn $n(&self) -> $r { self.inner.$n() })*
  };
  (mut $(fn $n:ident(&mut self $(, $a:ident: $t:ty)*) -> $r:ty;)*) => {
    $(fn $n(&mut self $(, $a: $t)*) -> $r { self.inner.$n($($a),*) })*
  };
  (async $(fn $n:ident(&mut self $(, $a:ident: $t:ty)*) -> $r:ty;)*) => {
    $(async fn $n(&mut self $(, $a: $t)*) -> $r { self.inner.$n($($a),*).await })*
  };
}

impl SqlSessionSpi for SyncProbeSession {
  fwd_probe! {
    sync
    fn can_dehydrate(&self) -> bool;
    fn is_terminated(&self) -> bool;
    fn admitted_at(&self) -> Tso;
    fn has_listen(&self) -> bool;
    fn guc_delta(&self) -> GucDelta;
  }
  fwd_probe! {
    mut
    fn restore_admission(&mut self, admitted: Tso) -> ();
    fn take_notification_li(&mut self) -> Vec<NotificationItem>;
    fn set_backend_pid(&mut self, pid: u32) -> ();
    fn set_foreign_key_checks(&mut self, enabled: bool) -> ();
  }
  fwd_probe! {
    async
    fn next_copy_out(&mut self, timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<CopyOutStep>;
    fn copy_in_data(&mut self, data: &[u8], timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<()>;
    fn copy_in_finish(&mut self, timeout: TimeoutBudget, abort: &AbortToken) -> PgResult<u64>;
    fn wait_notification(&mut self, abort: &AbortToken) -> ();
    fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()>;
    fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()>;
  }
  fn txn_status(&self) -> TransactionStatus {
    self.inner.txn
  }
  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    if key.eq_ignore_ascii_case("application_name")
      && let Some(v) = &self.local_app
    {
      return Some(Cow::Borrowed(v.as_str()));
    }
    self.inner.get_guc(key)
  }
  fn timeout_cfg(&self) -> TimeoutCfg {
    TimeoutCfg {
      statement_ms: self.local_stmt_ms.unwrap_or(self.inner.statement_ms),
      ..self.inner.timeout_cfg()
    }
  }
  async fn describe_stmt<'s>(&'s self, s: &str) -> PgResult<StmtDescription<'s>> {
    self.inner.describe_stmt(s).await
  }
  async fn describe_portal<'s>(&'s self, p: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    self.inner.describe_portal(p).await
  }
  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    let t = sql.trim();
    if t.eq_ignore_ascii_case("BEGIN") {
      self.explicit = true;
    } else if t.eq_ignore_ascii_case("ROLLBACK") {
      self.clear_local();
    }
    self.inner.execute_simple(sql, timeout, abort).await
  }
  async fn begin_simple_batch(
    &mut self,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    self.explicit = false;
    self.inner.txn = TransactionStatus::InTransaction;
    self.inner.begin_simple_batch(timeout, abort).await
  }
  async fn end_simple_batch(&mut self, commit: bool) -> PgResult<()> {
    self.clear_local();
    self.inner.end_simple_batch(commit).await
  }
  async fn sync(&mut self, commit: bool) -> PgResult<()> {
    if self.explicit {
      Ok(())
    } else {
      self.end_simple_batch(commit).await
    }
  }
  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    oids: &[Oid],
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    self
      .probe
      .borrow_mut()
      .parse_deadlines
      .push((sql.to_owned(), timeout.stmt_deadline.is_some()));
    self.stmt_sql.insert(name.to_owned(), sql.to_owned());
    self.inner.parse(name, sql, oids, timeout, abort).await
  }
  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    self
      .portal_stmt
      .insert(req.portal.to_owned(), req.stmt.to_owned());
    self.inner.bind(req).await
  }
  async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    let sql = self
      .portal_stmt
      .get(portal)
      .and_then(|s| self.stmt_sql.get(s))
      .cloned()
      .unwrap_or_default();
    self
      .probe
      .borrow_mut()
      .exec_deadlines
      .push((sql.clone(), timeout.stmt_deadline.is_some()));
    match sql.trim().to_ascii_uppercase().as_str() {
      "SELECT SET_CONFIG('STATEMENT_TIMEOUT', '60000', TRUE)" => {
        self.local_stmt_ms = Some(60_000);
        Ok(self.show_row("set_config", String::from("60000")))
      }
      u if u.starts_with("SELECT SET_CONFIG('APPLICATION_NAME', '") && u.ends_with("', TRUE)") => {
        let v = sql.split('\'').nth(3).unwrap_or("").to_owned();
        self.local_app = Some(v.clone());
        Ok(self.show_row("set_config", v))
      }
      "SELECT FAIL" => {
        self.inner.txn = TransactionStatus::FailedTransaction;
        Err(pg_error("42P01", "simulated failure"))
      }
      "SHOW STATEMENT_TIMEOUT" => Ok(
        self.show_row(
          "statement_timeout",
          self
            .local_stmt_ms
            .unwrap_or(self.inner.statement_ms)
            .to_string(),
        ),
      ),
      "SHOW APPLICATION_NAME" => {
        let v = self.local_app.clone().unwrap_or_else(|| {
          self
            .inner
            .guc
            .get("application_name")
            .cloned()
            .unwrap_or_default()
        });
        Ok(self.show_row("application_name", v))
      }
      _ => {
        self
          .inner
          .execute_portal(portal, max_row, timeout, abort)
          .await
      }
    }
  }
  async fn copy_in_abort(&mut self) -> PgResult<()> {
    self.mark_failed().await
  }
  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    self.stmt_sql.remove(stmt);
    self.inner.close_stmt(stmt).await
  }
  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    self.portal_stmt.remove(portal);
    self.inner.close_portal(portal).await
  }
  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    self.clear_local();
    self.inner.abort_and_rollback().await
  }
  async fn mark_failed(&mut self) -> PgResult<()> {
    if self.inner.txn == TransactionStatus::InTransaction {
      self.inner.txn = TransactionStatus::FailedTransaction;
    } else {
      self.clear_local();
    }
    Ok(())
  }
}

struct SyncProbeOpen(Rc<RefCell<SyncBudgetProbe>>);

impl SessionOpenSpi for SyncProbeOpen {
  type Session = SyncProbeSession;
  type Repl = MockRepl;
  async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
    Ok(SyncProbeSession {
      inner: MockSession::new(),
      probe: Rc::clone(&self.0),
      explicit: false,
      local_stmt_ms: None,
      local_app: None,
      stmt_sql: HashMap::default(),
      portal_stmt: HashMap::default(),
      show_buf: String::new(),
    })
  }
  async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

fn pipe_exec(stmt: &str, portal: &str, sql: &str) -> Vec<u8> {
  [
    parse_frame(stmt, sql, &[]),
    bind_frame(portal, stmt),
    execute_frame(portal, 0),
  ]
  .concat()
}

fn param_li(frames: &[Frame]) -> Vec<(String, String)> {
  frames
    .iter()
    .filter_map(|f| match f.be() {
      BeMessage::ParameterStatus { name, value } => Some((name.to_string(), value.to_string())),
      _ => None,
    })
    .collect()
}

async fn check_post_sync(
  client: &mut Client,
  tag: &str,
  expected_ms: &str,
  expected_app: &str,
  ready: u8,
) {
  let mut sel = pipe_exec(tag, tag, "SELECT 1");
  sel.extend_from_slice(&sync_frame());
  client.write(&sel).await.expect("select");
  assert_eq!(
    tx_status(
      client
        .until_ready()
        .await
        .expect("select frames")
        .last()
        .expect("ready")
    ),
    ready
  );
  for (k, exp) in [
    ("statement_timeout", expected_ms),
    ("application_name", expected_app),
  ] {
    let mut sh = pipe_exec(
      &format!("{tag}_{k}"),
      &format!("{tag}_{k}"),
      &format!("SHOW {k}"),
    );
    sh.extend_from_slice(&sync_frame());
    client.write(&sh).await.expect("show");
    let frames = client.until_ready().await.expect("show frames");
    let val = frames
      .iter()
      .find(|f| f.tag() == b'D')
      .map(|f| row_value(f).to_owned())
      .expect("show row");
    assert_eq!(
      (val.as_str(), tx_status(frames.last().expect("ready"))),
      (exp, ready)
    );
  }
}

#[hio::test]
async fn extended_sync_restores_local_timeout_and_params_across_pipelines() {
  let config = cfg(false);
  let listener = bind(&config, None).expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let probe = Rc::new(RefCell::new(SyncBudgetProbe::default()));
  let server = Server::new(config, MockAuth::new(), None, NoHook).expect("server");
  let srv_stop = stop.clone();
  let srv_probe = Rc::clone(&probe);
  let srv = async move {
    server
      .run(listener, srv_stop, SyncProbeOpen(srv_probe))
      .await
      .expect("serve");
  };
  let cli_stop = stop.clone();
  let cli = async move {
    let mut client = Client::dial(addr).await.expect("dial");
    client
      .login(USER, PASSWORD, 0x0003_0000)
      .await
      .expect("login");

    // 1) Implicit pipeline success: local timeout applies in-pipeline, then clears at Sync.
    let mut b1 = pipe_exec(
      "s1",
      "p1",
      "SELECT set_config('statement_timeout', '60000', true)",
    );
    b1.extend_from_slice(&pipe_exec(
      "s2",
      "p2",
      "SELECT set_config('application_name', 'pipe', true)",
    ));
    b1.extend_from_slice(&pipe_exec("s3", "p3", "SELECT 1"));
    b1.extend_from_slice(&sync_frame());
    client.write(&b1).await.expect("b1");
    let f1 = client.until_ready().await.expect("f1");
    assert_eq!(tx_status(f1.last().expect("ready")), b'I');
    let p1 = param_li(&f1);
    assert!(p1.is_empty(), "transient local param leaked: {p1:?}");
    check_post_sync(&mut client, "a1", "0", "", b'I').await;

    // 2) Implicit pipeline error after Execute: Sync restores timeout and GUC mirror.
    let mut b2 = pipe_exec(
      "e1",
      "ep1",
      "SELECT set_config('statement_timeout', '60000', true)",
    );
    b2.extend_from_slice(&pipe_exec(
      "e2",
      "ep2",
      "SELECT set_config('application_name', 'pipe', true)",
    ));
    b2.extend_from_slice(&pipe_exec("e3", "ep3", "SELECT FAIL"));
    b2.extend_from_slice(&sync_frame());
    client.write(&b2).await.expect("b2");
    let f2 = client.until_ready().await.expect("f2");
    assert!(f2.iter().any(|f| f.tag() == b'E') && tx_status(f2.last().expect("ready")) == b'I');
    let p2 = param_li(&f2);
    assert!(p2.is_empty(), "failed pipeline leaked param: {p2:?}");
    check_post_sync(&mut client, "a2", "0", "", b'I').await;

    // 3) Extended COPY FROM STDIN abort inside implicit pipeline: Sync clears local timeout and GUC.
    let mut b3 = pipe_exec(
      "c1",
      "cp1",
      "SELECT set_config('statement_timeout', '60000', true)",
    );
    b3.extend_from_slice(&pipe_exec(
      "c2",
      "cp2",
      "SELECT set_config('application_name', 'pipe', true)",
    ));
    b3.extend_from_slice(&pipe_exec("c3", "cp3", "COPY t FROM STDIN"));
    client.write(&b3).await.expect("b3");
    for tag in *b"12DC12DC12G" {
      assert_eq!(expect_tag(&mut client, tag).await.tag(), tag);
    }
    let mut abort_copy = fe(&FeMessage::CopyFail { message: "abort" });
    abort_copy.extend_from_slice(&sync_frame());
    client.write(&abort_copy).await.expect("copy fail");
    let f3 = client.until_ready().await.expect("f3");
    assert!(f3.iter().any(|f| f.tag() == b'E') && tx_status(f3.last().expect("ready")) == b'I');
    let p3 = param_li(&f3);
    assert!(p3.is_empty(), "copy-abort leaked param: {p3:?}");
    check_post_sync(&mut client, "a3", "0", "", b'I').await;

    // 4) Explicit BEGIN preserves local timeout and ParameterStatus across Sync until ROLLBACK.
    client.query("BEGIN").await.expect("begin");
    assert_eq!(
      (
        expect_command(&mut client).await.as_str(),
        expect_ready(&mut client).await
      ),
      ("BEGIN", b'T')
    );
    let mut b4 = pipe_exec(
      "t1",
      "tp1",
      "SELECT set_config('statement_timeout', '60000', true)",
    );
    b4.extend_from_slice(&pipe_exec(
      "t2",
      "tp2",
      "SELECT set_config('application_name', 'tx', true)",
    ));
    b4.extend_from_slice(&sync_frame());
    client.write(&b4).await.expect("b4");
    let f4 = client.until_ready().await.expect("f4");
    assert_eq!(tx_status(f4.last().expect("ready")), b'T');
    assert_eq!(
      param_li(&f4),
      [(String::from("application_name"), String::from("tx"))]
    );
    check_post_sync(&mut client, "t3", "60000", "tx", b'T').await;

    client.query("ROLLBACK").await.expect("rollback");
    let frb = client.until_ready().await.expect("frb");
    assert_eq!(tx_status(frb.last().expect("ready")), b'I');
    assert_eq!(
      param_li(&frb),
      [(String::from("application_name"), String::new())]
    );
    check_post_sync(&mut client, "a4", "0", "", b'I').await;

    client.send(&FeMessage::Terminate).await.expect("terminate");
    cli_stop.trigger();
  };
  hio::join(srv, cli).await;

  let p = probe.borrow();
  let exec_s1: Vec<bool> = p
    .exec_deadlines
    .iter()
    .filter(|(s, _)| s == "SELECT 1")
    .map(|(_, h)| *h)
    .collect();
  let parse_s1: Vec<bool> = p
    .parse_deadlines
    .iter()
    .filter(|(s, _)| s == "SELECT 1")
    .map(|(_, h)| *h)
    .collect();
  // Sequence: in-pipeline1(true), after1(false), after2(false), after3(false), in-BEGIN(true), after4(false).
  assert_eq!(exec_s1, [true, false, false, false, true, false]);
  assert_eq!(parse_s1, [true, false, false, false, true, false]);
}
