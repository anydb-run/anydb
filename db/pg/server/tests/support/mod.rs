//! Shared mocks and loopback client used by the integration tests.
#![expect(dead_code, reason = "shared test harness")]

use core::{
  cell::{Cell, RefCell},
  future::pending,
  str::from_utf8,
  time::Duration,
};
use std::{
  borrow::Cow,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, Oid, RoleId, RoleScope, SqlType,
  TenantId, TimeoutBudget, TimeoutCeiling, TimeoutCfg,
};
use anydb_catalog::{DatabaseMeta, RoleMeta, TenantMeta};
use anydb_engine_spi::{ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_net::TlsMode;
use anydb_pg_err::PgDiag;
use anydb_pg_net::{Incoming, Listener, NetCfg};
use anydb_pg_proto::{
  AuthLookup, BeMessage, BindMessage, BindReq, ClientExchange, CloseMessage, DescribeMessage,
  ErrorResponse, ExecOutput, ExecuteMessage, FeMessage, FieldDescription, FormatCode, GucDelta,
  GucSetting, ParseMessage, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi,
  RowBatch, SaslInitialResponse, SaslResponse, ServerSecret, SqlSessionSpi, StatementOrPortal,
  StmtDescription, TransactionStatus, pg_error,
};
use anydb_pg_server::{CancelCfg, Server, ServerCfg, SessionOpenSpi};
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, ReadRentExt, WriteRentExt},
  net::{Shutdown as IoShutdown, current_net_core},
  select,
  sync::{AbortSource, AbortToken},
  tcp::TcpStream,
  time::{sleep, timeout},
};
use ihash::HashMap;

/// Login role of the mock tenant.
pub const USER: &str = "alice";
/// Tenant of the mock catalog.
pub const TENANT: &str = "acme";
/// Database of the mock catalog.
pub const DATABASE: &str = "appdb";
/// Password of the mock role.
pub const PASSWORD: &str = "secret";
/// Salt used by the deterministic mock verifier.
const SALT: &[u8] = b"0123456789abcdef";
/// Row values returned by the suspended-portal statement.
const MANY_ROW_LI: [&str; 3] = ["0", "1", "2"];

/// Observations recorded by the authentication mock.
#[derive(Debug, Default)]
pub struct AuthProbe {
  /// Number of catalog lookups.
  pub lookup_cnt: usize,
  /// Number of admission slots acquired.
  pub acquire_cnt: usize,
  /// Number of admission slots released.
  pub release_cnt: usize,
}

/// Deterministic authentication and connection admission.
pub struct MockAuth {
  /// Tenant row.
  pub tenant: TenantMeta,
  /// Database row.
  pub database: DatabaseMeta,
  /// Role row.
  pub role: RoleMeta,
  /// Live connection count.
  pub live: Cell<u32>,
  /// Rejection threshold; zero means unlimited.
  pub max_live: u32,
  /// Optional observation sink shared with the test.
  pub probe: Option<Rc<RefCell<AuthProbe>>>,
}

impl MockAuth {
  /// Builds a catalog with one role, database and tenant.
  pub fn new() -> Self {
    let secret =
      ServerSecret::from_password(PASSWORD.as_bytes(), SALT, 4_096).expect("mock SCRAM secret");
    let tenant = TenantMeta {
      tenant_id: TenantId::new(7),
      name: TENANT.into(),
      catalog_epoch: 1,
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
    };
    let database = DatabaseMeta {
      pg_oid: 16_384,
      db_id: DatabaseId::new(9),
      owner_role_id: RoleId::new(3),
      name: DATABASE.into(),
      datlocale: "C".into(),
      datlocprovider: 'c',
      encoding: 6,
      collate: "C".into(),
      ctype: "C".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
    };
    let role = RoleMeta {
      role_id: RoleId::new(3),
      tenant_id: TenantId::new(7),
      pg_oid: 16_385,
      name: USER.into(),
      scope: RoleScope::DatabaseScoped,
      allowed_db_id: Some(DatabaseId::new(9)),
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: true,
      conn_limit: -1,
      valid_until_us: None,
      scram_verifier: Some(secret.encode().into_bytes()),
      timeout_ceiling: TimeoutCeiling::default(),
    };
    Self {
      tenant,
      database,
      role,
      live: Cell::new(0),
      max_live: 0,
      probe: None,
    }
  }

  /// Shares an observation sink with the test.
  pub fn with_probe(mut self, probe: Rc<RefCell<AuthProbe>>) -> Self {
    self.probe = Some(probe);
    self
  }

  /// Sets the tenant statement ceiling.
  pub fn with_statement_ceiling(mut self, ms: u64) -> Self {
    self.tenant.timeout_ceiling.statement_ms = ms;
    self
  }

  /// Sets the tenant TLS requirement.
  pub fn with_require_tls(mut self, require: bool) -> Self {
    self.tenant.require_tls = require;
    self
  }

  /// Sets the admission threshold.
  pub fn with_max_live(mut self, max: u32) -> Self {
    self.max_live = max;
    self
  }
}

impl Default for MockAuth {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl EngineAuthSpi for MockAuth {
  type Lookup = AuthLookup;

  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Self::Lookup, BaseError> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().lookup_cnt += 1;
    }
    let resolved = req.resolve();
    let Some(tenant) = resolved.tenant_name else {
      return Err(BaseError::Auth);
    };
    if tenant != TENANT || resolved.role_name != USER {
      return Err(BaseError::Auth);
    }
    Ok(mock_lookup(&self.tenant, &self.database, &self.role))
  }

  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<ConnLease, BaseError> {
    if let Some(probe) = &self.probe {
      probe.borrow_mut().acquire_cnt += 1;
    }
    let live = self.live.get();
    if self.max_live != 0 && live >= self.max_live {
      return Err(BaseError::LimitExceeded("connection"));
    }
    self.live.set(live.saturating_add(1));
    let identity = &lookup.identity;
    Ok(ConnLease::new(
      EngineKind::Pg,
      identity.tenant_id,
      identity.db_id,
      identity.role_id,
    ))
  }

  async fn release_conn_lease(&self, _lease: ConnLease) -> Result<(), BaseError> {
    self.live.set(self.live.get().saturating_sub(1));
    if let Some(probe) = &self.probe {
      probe.borrow_mut().release_cnt += 1;
    }
    Ok(())
  }
}

/// Builds the shared identity of one mock catalog row.
pub fn mock_identity(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &RoleMeta,
) -> SessionIdentity {
  SessionIdentity {
    engine: EngineKind::Pg,
    tenant_id: tenant.tenant_id,
    tenant_name: tenant.name.clone(),
    db_id: database.db_id,
    db_name: database.name.clone(),
    role_id: role.role_id,
    role_name: role.name.clone(),
    scope: role.scope,
    is_superuser: role.scope == RoleScope::ClusterSuperuser,
    can_replicate: role.can_replicate,
    require_tls: tenant.require_tls,
    tenant_ceiling: tenant.timeout_ceiling,
    db_ceiling: database.timeout_ceiling,
    role_ceiling: role.timeout_ceiling,
  }
}

/// Builds one resolved login from mock catalog rows.
pub fn mock_lookup(tenant: &TenantMeta, database: &DatabaseMeta, role: &RoleMeta) -> AuthLookup {
  let credential = role
    .scram_verifier
    .as_ref()
    .map_or(AuthCredential::None, |raw| {
      AuthCredential::ScramSha256(raw.clone())
    });
  AuthLookup {
    identity: mock_identity(tenant, database, role),
    valid_until_us: role
      .valid_until_us
      .and_then(|value| u64::try_from(value).ok()),
    credential,
    bypass_rls: role.bypass_rls,
    tenant_cap: tenant.max_conn,
    engine_cap: 0,
    db_cap: database.max_conn,
    role_cap: match role.conn_limit {
      0 => Some(0),
      limit if limit > 0 => Some(u32::try_from(limit).unwrap_or(u32::MAX)),
      _ => None,
    },
  }
}

/// Observations recorded by the executor mock.
#[derive(Debug, Default)]
pub struct Probe {
  /// Whether the cancellation token was aborted before `abort_and_rollback`.
  pub abort_before_rollback: bool,
  /// Number of rollbacks observed.
  pub rollback_cnt: usize,
}

/// Executor mock covering the statements the tests drive.
pub struct MockSession {
  /// Current transaction state.
  pub txn: TransactionStatus,
  /// Session GUC values.
  pub guc: ihash::HashMap<String, String>,
  /// Number of rollbacks performed.
  pub rollback_cnt: usize,
  /// Requested statement timeout.
  pub statement_ms: u64,
  /// Requested lock timeout.
  pub lock_ms: u64,
  /// Requested transaction timeout.
  pub transaction_ms: u64,
  /// Requested idle-in-transaction timeout.
  pub idle_in_txn_ms: u64,
  /// Requested idle-session timeout.
  pub idle_session_ms: u64,
  /// Prepared statements.
  parse_li: ihash::HashMap<String, (String, Vec<Oid>)>,
  /// Portal to statement mapping.
  bind_li: ihash::HashMap<String, String>,
  /// Rows already returned by each suspended portal.
  portal_pos: ihash::HashMap<String, usize>,
  /// Immutable epoch.
  epoch: u64,
  /// Cancellation token of the last statement.
  last_abort: Option<AbortToken>,
  /// Optional observation sink shared with the test.
  probe: Option<Rc<RefCell<Probe>>>,
}

impl MockSession {
  /// Creates an idle session.
  pub fn new() -> Self {
    Self {
      txn: TransactionStatus::Idle,
      guc: HashMap::default(),
      rollback_cnt: 0,
      statement_ms: 0,
      lock_ms: 0,
      transaction_ms: 0,
      idle_in_txn_ms: 0,
      idle_session_ms: 0,
      parse_li: HashMap::default(),
      bind_li: HashMap::default(),
      portal_pos: HashMap::default(),
      epoch: fastrand::u64(..),
      last_abort: None,
      probe: None,
    }
  }

  /// Creates an idle session that records observations into `probe`.
  pub fn with_probe(probe: Rc<RefCell<Probe>>) -> Self {
    let mut session = Self::new();
    session.probe = Some(probe);
    session
  }

  /// Applies one `SET name = value` to the mock session.
  fn apply_set(&mut self, sql: &str) {
    let rest = sql[3..].trim();
    let Some((key, value)) = rest.split_once('=') else {
      return;
    };
    let key = key.trim().to_ascii_lowercase();
    let value = value.trim().trim_matches('\'').to_owned();
    self.guc.insert(key.clone(), value.clone());
    let Ok(parsed) = value.parse::<u64>() else {
      return;
    };
    match key.as_str() {
      "statement_timeout" => self.statement_ms = parsed,
      "lock_timeout" => self.lock_ms = parsed,
      "transaction_timeout" => self.transaction_ms = parsed,
      "idle_in_transaction_session_timeout" => self.idle_in_txn_ms = parsed,
      "idle_session_timeout" => self.idle_session_ms = parsed,
      _ => {}
    }
  }

  /// Builds the one-column row set used by `SELECT 1`.
  fn select_one<'a>() -> ExecOutput<'a> {
    ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new(
        "?column?",
        SqlType::Text,
        FormatCode::Text,
      )],
      row_li: vec![Cow::Owned(vec![Some(b"1".as_slice())])],
      cmd_tag: "SELECT 1".into(),
      suspended: false,
    })
  }
}

impl SqlSessionSpi for MockSession {
  fn txn_status(&self) -> TransactionStatus {
    self.txn
  }

  async fn execute_simple<'s>(
    &'s mut self,
    sql: &str,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    self.last_abort = Some(abort.clone());
    let head = sql.trim();
    let upper = head.to_ascii_uppercase();
    // PostgreSQL rejects every command but the transaction terminator once the
    // block is in the failed state.
    if self.txn == TransactionStatus::FailedTransaction
      && !matches!(upper.as_str(), "ROLLBACK" | "ABORT" | "COMMIT" | "END")
    {
      return Err(pg_error(
        "25P02",
        "current transaction is aborted, commands ignored until end of transaction block",
      ));
    }
    if upper.starts_with("SLEEP ") || upper.starts_with("SELECT PG_SLEEP") {
      let ms = head
        .split_whitespace()
        .last()
        .and_then(|value| value.trim_end_matches(')').parse::<u64>().ok())
        .unwrap_or(0);
      sleep(Duration::from_millis(ms)).await;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "SELECT".into(),
      }]);
    }
    if upper.starts_with("SLEEPABORT ") {
      let ms = head
        .split_whitespace()
        .last()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
      return match select(sleep(Duration::from_millis(ms)), abort.aborted()).await {
        Either::Left(()) => Ok(vec![ExecOutput::Command {
          cmd_tag: "SELECT".into(),
        }]),
        Either::Right(()) => Err(pg_error("57014", "canceling statement")),
      };
    }
    if upper.starts_with("SET TRANSACTION SNAPSHOT") {
      if self.txn == TransactionStatus::Idle {
        return Err(pg_error(
          "25001",
          "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
        ));
      }
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "SET".into(),
      }]);
    }
    if upper.starts_with("SET ") {
      self.apply_set(head);
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "SET".into(),
      }]);
    }
    if upper == "BEGIN" || upper == "START TRANSACTION" {
      self.txn = TransactionStatus::InTransaction;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "BEGIN".into(),
      }]);
    }
    if upper == "COMMIT" || upper == "END" {
      self.txn = TransactionStatus::Idle;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "COMMIT".into(),
      }]);
    }
    if upper == "ROLLBACK" || upper == "ABORT" {
      self.txn = TransactionStatus::Idle;
      return Ok(vec![ExecOutput::Command {
        cmd_tag: "ROLLBACK".into(),
      }]);
    }
    if upper == "SELECT FAIL" {
      self.txn = TransactionStatus::FailedTransaction;
      return Err(pg_error("42P01", "simulated failure"));
    }
    if upper == "SHOW SESSION_REPLICATION_ROLE" {
      let value = self
        .guc
        .get("session_replication_role")
        .map_or("origin", String::as_str);
      return Ok(vec![ExecOutput::RowSet(RowBatch {
        col_li: vec![FieldDescription::new(
          "session_replication_role",
          SqlType::Text,
          FormatCode::Text,
        )],
        row_li: vec![Cow::Owned(vec![Some(value.as_bytes())])],
        cmd_tag: "SHOW".into(),
        suspended: false,
      })]);
    }
    if upper == "SELECT ERROR_FIELDS" {
      return Err(Box::new(
        PgDiag::new("42P01", "relation \"missing\" does not exist")
          .with_detail("the table was dropped")
          .with_hint("create the table first")
          .with_position(8)
          .with_schema("public")
          .with_table("missing")
          .with_column("id")
          .with_datatype("int4")
          .with_constraint("missing_pkey"),
      ));
    }
    if upper.starts_with("SELECT") {
      return Ok(vec![Self::select_one()]);
    }
    Ok(vec![ExecOutput::Command {
      cmd_tag: "OK".into(),
    }])
  }

  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    if sql.contains("bad") {
      return Err(pg_error("42601", "syntax error at or near \"bad\""));
    }
    self
      .parse_li
      .insert(name.to_owned(), (sql.to_owned(), param_oid_li.to_vec()));
    Ok(())
  }

  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let BindReq { portal, stmt, .. } = req;
    if !self.parse_li.contains_key(stmt) {
      return Err(pg_error("26000", "prepared statement does not exist"));
    }
    self.bind_li.insert(portal.to_owned(), stmt.to_owned());
    self.portal_pos.insert(portal.to_owned(), 0);
    Ok(())
  }

  async fn describe_stmt<'s>(&'s self, stmt: &str) -> PgResult<StmtDescription<'s>> {
    let Some((_, oid_li)) = self.parse_li.get(stmt) else {
      return Err(pg_error("26000", "prepared statement does not exist"));
    };
    Ok(StmtDescription {
      param_oid_li: oid_li.clone(),
      field_li: vec![FieldDescription::new(
        "?column?",
        SqlType::Text,
        FormatCode::Text,
      )],
    })
  }

  async fn describe_portal<'s>(&'s self, portal: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    if !self.bind_li.contains_key(portal) {
      return Err(pg_error("34000", "portal does not exist"));
    }
    Ok(vec![FieldDescription::new(
      "?column?",
      SqlType::Text,
      FormatCode::Text,
    )])
  }

  async fn execute_portal<'s>(
    &'s mut self,
    portal: &str,
    max_row: u32,
    _timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    self.last_abort = Some(abort.clone());
    let Some(stmt) = self.bind_li.get(portal).cloned() else {
      return Err(pg_error("34000", "portal does not exist"));
    };
    let Some((sql, _)) = self.parse_li.get(&stmt).cloned() else {
      return Err(pg_error("26000", "prepared statement does not exist"));
    };
    if sql.trim().to_ascii_uppercase().starts_with("SET ") {
      self.apply_set(sql.trim());
    }
    let many = sql.contains("many");
    let pos = *self.portal_pos.get(portal).unwrap_or(&0);
    let total: usize = if many { 3 } else { 1 };
    let remain = total.saturating_sub(pos);
    let take = if max_row == 0 {
      remain
    } else {
      remain.min(max_row as usize)
    };
    let mut row_li = Vec::with_capacity(take);
    for idx in pos..pos + take {
      let text: &'static [u8] = if many {
        MANY_ROW_LI[idx.min(MANY_ROW_LI.len() - 1)].as_bytes()
      } else {
        b"1"
      };
      row_li.push(Cow::Owned(vec![Some(text)]));
    }
    let next = pos + take;
    self.portal_pos.insert(portal.to_owned(), next);
    let suspended = next < total;
    Ok(ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new(
        "?column?",
        SqlType::Text,
        FormatCode::Text,
      )],
      row_li,
      cmd_tag: if suspended {
        String::new().into()
      } else {
        format!("SELECT {total}").into()
      },
      suspended,
    }))
  }

  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    self.parse_li.remove(stmt);
    Ok(())
  }

  async fn close_portal(&mut self, portal: &str) -> PgResult<()> {
    self.bind_li.remove(portal);
    Ok(())
  }

  async fn set_guc(&mut self, key: &str, val: &str) -> PgResult<()> {
    self.guc.insert(key.to_owned(), val.to_owned());
    Ok(())
  }

  fn get_guc(&self, key: &str) -> Option<Cow<'_, str>> {
    self.guc.get(key).map(|val| Cow::Borrowed(val.as_str()))
  }

  fn timeout_cfg(&self) -> TimeoutCfg {
    TimeoutCfg {
      statement_ms: self.statement_ms,
      transaction_ms: self.transaction_ms,
      idle_in_txn_ms: self.idle_in_txn_ms,
      lock_ms: self.lock_ms,
      idle_session_ms: self.idle_session_ms,
    }
  }

  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    self.rollback_cnt += 1;
    if let Some(probe) = &self.probe {
      let aborted = self
        .last_abort
        .as_ref()
        .is_some_and(|token| token.is_aborted());
      let mut probe = probe.borrow_mut();
      probe.rollback_cnt += 1;
      probe.abort_before_rollback = aborted;
    }
    self.txn = TransactionStatus::Idle;
    Ok(())
  }

  fn guc_delta(&self) -> GucDelta {
    GucDelta {
      setting_li: self
        .guc
        .iter()
        .map(|(key, val)| GucSetting {
          key: key.clone().into(),
          val: val.clone().into(),
        })
        .collect(),
    }
  }

  async fn restore_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
    for setting in &delta.setting_li {
      self.guc.insert(
        setting.key.as_str().to_owned(),
        setting.val.as_str().to_owned(),
      );
      if let Ok(value) = setting.val.as_str().parse::<u64>() {
        match setting.key.as_str() {
          "statement_timeout" => self.statement_ms = value,
          "lock_timeout" => self.lock_ms = value,
          "transaction_timeout" => self.transaction_ms = value,
          "idle_in_transaction_session_timeout" => self.idle_in_txn_ms = value,
          "idle_session_timeout" => self.idle_session_ms = value,
          _ => {}
        }
      }
    }
    Ok(())
  }

  fn can_dehydrate(&self) -> bool {
    self.txn == TransactionStatus::Idle
  }

  async fn next_copy_out(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<Option<Vec<u8>>> {
    Ok(None)
  }

  async fn copy_in_data(
    &mut self,
    _data: &[u8],
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<()> {
    Ok(())
  }

  async fn copy_in_finish(
    &mut self,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<u64> {
    Ok(0)
  }

  async fn copy_in_abort(&mut self) -> PgResult<()> {
    Ok(())
  }

  async fn wait_notification(&mut self, abort: &AbortToken) {
    abort.aborted().await;
  }

  async fn mark_failed(&mut self) -> PgResult<()> {
    // An implicit statement transaction rolls back to idle; only an explicit
    // block keeps its savepoints and becomes failed.
    if self.txn == TransactionStatus::InTransaction {
      self.txn = TransactionStatus::FailedTransaction;
      Ok(())
    } else {
      self.abort_and_rollback().await
    }
  }
}

/// Replication handler mock.
pub struct MockRepl;

/// One outbound mock replication stream.
pub struct MockStream {
  /// Next frame index.
  step: usize,
  /// Payload echoed as one `CopyData`.
  data: Vec<u8>,
}

impl ReplStreamSpi for MockStream {
  async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
    let frame = match self.step {
      0 => ReplFrame::CopyBothStart,
      1 => ReplFrame::CopyData(&self.data),
      _ => return Ok(None),
    };
    self.step += 1;
    Ok(Some(frame))
  }

  async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }

  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }
}

impl ReplHandlerSpi for MockRepl {
  type Stream = MockStream;

  async fn handle_command<'s>(
    &'s mut self,
    _session: &SessionIdentity,
    cmd: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    let upper = cmd.trim().to_ascii_uppercase();
    if upper.starts_with("IDENTIFY_SYSTEM") {
      return Ok(ReplOutcome::RowSet {
        col_li: vec![FieldDescription::new(
          "systemid",
          SqlType::Text,
          FormatCode::Text,
        )],
        row_li: vec![Cow::Owned(vec![Some(b"anydb".as_slice())])],
        tag: "IDENTIFY_SYSTEM",
      });
    }
    if upper.starts_with("START_REPLICATION") {
      return Ok(ReplOutcome::Stream(MockStream {
        step: 0,
        data: b"wal".to_vec(),
      }));
    }
    Ok(ReplOutcome::Done { tag: "OK" })
  }
}

/// Opens the mock executor and replication handler.
pub struct MockOpen;

impl SessionOpenSpi for MockOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &mut self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::new())
  }

  async fn open_repl(&mut self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

/// Opens the mock executor and a replication handler gated by a shared flag.
///
/// The gate lets a test prove that `CopyBothResponse` was flushed before the
/// server waits for the next outbound frame: the stream cannot advance until
/// the client has observed the response and set the gate.
pub struct GatedOpen {
  /// Set by the client once it observed `CopyBothResponse`.
  pub gate: Rc<Cell<bool>>,
}

impl SessionOpenSpi for GatedOpen {
  type Session = MockSession;
  type Repl = GatedRepl;

  async fn open_session(
    &mut self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::new())
  }

  async fn open_repl(&mut self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(GatedRepl {
      gate: Rc::clone(&self.gate),
    })
  }
}

/// Replication handler whose stream waits on the shared gate after start.
pub struct GatedRepl {
  /// Gate set by the client.
  gate: Rc<Cell<bool>>,
}

impl ReplHandlerSpi for GatedRepl {
  type Stream = GatedStream;

  async fn handle_command<'s>(
    &'s mut self,
    _session: &SessionIdentity,
    cmd: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    if cmd
      .trim()
      .to_ascii_uppercase()
      .starts_with("START_REPLICATION")
    {
      return Ok(ReplOutcome::Stream(GatedStream {
        step: 0,
        gate: Rc::clone(&self.gate),
      }));
    }
    Ok(ReplOutcome::Done { tag: "OK" })
  }
}

/// Outbound stream that pauses after `CopyBothStart`.
pub struct GatedStream {
  /// Next frame index.
  step: usize,
  /// Gate set by the client.
  gate: Rc<Cell<bool>>,
}

impl ReplStreamSpi for GatedStream {
  async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
    let frame = match self.step {
      0 => ReplFrame::CopyBothStart,
      1 => {
        // Wait for the subscriber status before producing the next frame, so
        // an outbound frame can never overtake an unread inbound frame.
        while !self.gate.get() {
          pending::<()>().await;
        }
        ReplFrame::CopyData(b"wal")
      }
      _ => return Ok(None),
    };
    self.step += 1;
    Ok(Some(frame))
  }

  async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    // The client's status is what unlocks the next outbound frame.
    self.gate.set(true);
    Ok(())
  }

  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }
}

/// Opens the mock executor with an observation sink.
pub struct ProbeOpen {
  /// Sink shared with the test.
  pub probe: Rc<RefCell<Probe>>,
}

impl SessionOpenSpi for ProbeOpen {
  type Session = MockSession;
  type Repl = MockRepl;

  async fn open_session(
    &mut self,
    _auth: &SessionIdentity,
    _bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(MockSession::with_probe(Rc::clone(&self.probe)))
  }

  async fn open_repl(&mut self, _auth: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(MockRepl)
  }
}

/// One frame read by the test client.
pub struct Frame {
  /// Complete frame including tag and length.
  raw: Vec<u8>,
}

impl Frame {
  /// Message tag.
  #[inline]
  pub fn tag(&self) -> u8 {
    self.raw[0]
  }

  /// Payload after the length field.
  #[inline]
  pub fn body(&self) -> &[u8] {
    &self.raw[5..]
  }

  /// Decodes the frame as a backend message.
  pub fn be(&self) -> BeMessage<'_> {
    BeMessage::parse_frame(&self.raw).expect("valid backend frame")
  }

  /// Decodes the SQLSTATE of an `ErrorResponse`.
  pub fn sqlstate(&self) -> Option<String> {
    match self.be() {
      BeMessage::ErrorResponse(response) => Some(response.sqlstate.as_str().to_owned()),
      _ => None,
    }
  }
}

/// Blocking-free loopback client over the real `pg/net` transport.
pub struct Client<S = TcpStream> {
  /// Connected stream.
  io: S,
}

impl<S: AsyncReadRent + AsyncWriteRent> Client<S> {
  /// Wraps an already connected transport, for a TLS client.
  pub fn new(io: S) -> Self {
    Self { io }
  }

  /// Borrows the underlying transport.
  pub fn io_mut(&mut self) -> &mut S {
    &mut self.io
  }

  /// Consumes the client and returns the transport.
  pub fn into_inner(self) -> S {
    self.io
  }

  /// Sends raw bytes.
  pub async fn write(&mut self, raw: &[u8]) -> io::Result<()> {
    self.io.write_all(raw.to_vec()).await.0?;
    Ok(())
  }

  /// Sends one frontend message.
  pub async fn send(&mut self, message: &FeMessage<'_>) -> io::Result<()> {
    let mut raw = Vec::new();
    message.encode(&mut raw).expect("encode frontend message");
    self.write(&raw).await
  }

  /// Sends a raw startup packet.
  pub async fn startup(&mut self, param_li: &[(&str, &str)], proto: u32) -> io::Result<()> {
    let mut body = Vec::with_capacity(64);
    body.extend_from_slice(&proto.to_be_bytes());
    for (name, value) in param_li {
      body.extend_from_slice(name.as_bytes());
      body.push(0);
      body.extend_from_slice(value.as_bytes());
      body.push(0);
    }
    body.push(0);
    let len = u32::try_from(body.len() + 4).expect("startup length");
    let mut raw = Vec::with_capacity(body.len() + 4);
    raw.extend_from_slice(&len.to_be_bytes());
    raw.extend_from_slice(&body);
    self.write(&raw).await
  }

  /// Reads one frame.
  pub async fn frame(&mut self) -> io::Result<Frame> {
    let (res, head) = self.io.read_exact(vec![0u8; 5]).await;
    res?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let (res, body) = self.io.read_exact(vec![0u8; len - 4]).await;
    res?;
    let mut raw = head;
    raw.extend_from_slice(&body);
    Ok(Frame { raw })
  }

  /// Sends `Query`.
  pub async fn query(&mut self, sql: &str) -> io::Result<()> {
    self.send(&FeMessage::Query { query: sql }).await
  }

  /// Reads frames until `ReadyForQuery` and returns them, including the ready.
  pub async fn until_ready(&mut self) -> io::Result<Vec<Frame>> {
    let mut out = Vec::new();
    loop {
      let frame = self.frame().await?;
      let ready = frame.tag() == b'Z';
      out.push(frame);
      if ready {
        return Ok(out);
      }
    }
  }

  /// Reads one `ReadyForQuery` status byte.
  pub async fn ready_status(&mut self) -> io::Result<u8> {
    let frame = self.frame().await?;
    assert_eq!(frame.tag(), b'Z');
    Ok(frame.body()[0])
  }

  /// Performs SCRAM login and returns the backend key and parameters.
  pub async fn login(&mut self, user: &str, password: &str, proto: u32) -> io::Result<LoginInfo> {
    self
      .login_with(&[("user", user), ("database", DATABASE)], password, proto)
      .await
  }

  /// Performs SCRAM login with an explicit startup parameter list.
  pub async fn login_with(
    &mut self,
    param_li: &[(&str, &str)],
    password: &str,
    proto: u32,
  ) -> io::Result<LoginInfo> {
    let user = param_li
      .iter()
      .find_map(|(name, value)| (*name == "user").then_some(*value))
      .unwrap_or("");
    self.startup(param_li, proto).await?;
    let mut exchange: Option<ClientExchange> = None;
    let mut info = LoginInfo::default();
    loop {
      let frame = self.frame().await?;
      match frame.tag() {
        b'R' => {
          let code = i32::from_be_bytes([
            frame.body()[0],
            frame.body()[1],
            frame.body()[2],
            frame.body()[3],
          ]);
          match code {
            10 => {
              let client = ClientExchange::new(user, password).expect("SCRAM client");
              let first = client.first();
              self
                .send(&FeMessage::SaslInitialResponse(SaslInitialResponse {
                  mechanism: "SCRAM-SHA-256",
                  data: Some(first.as_bytes()),
                }))
                .await?;
              exchange = Some(client);
            }
            11 => {
              let text = from_utf8(&frame.body()[4..]).expect("server-first UTF-8");
              let client = exchange.as_mut().expect("SASL initial");
              let final_msg = client.final_message(text).expect("client final");
              self
                .send(&FeMessage::SaslResponse(SaslResponse {
                  data: final_msg.as_bytes(),
                }))
                .await?;
            }
            12 => {
              let text = from_utf8(&frame.body()[4..]).expect("server-final UTF-8");
              exchange
                .as_mut()
                .expect("SASL exchange")
                .verify_server_final(text)
                .expect("server signature");
            }
            0 => {}
            other => panic!("unexpected authentication code {other}"),
          }
        }
        b'S' => {
          let body = frame.body();
          let (name, rest) = split_cstr(body);
          let (value, _) = split_cstr(rest);
          info.param_li.push((name.to_owned(), value.to_owned()));
        }
        b'K' => {
          info.pid = i32::from_be_bytes([
            frame.body()[0],
            frame.body()[1],
            frame.body()[2],
            frame.body()[3],
          ]);
          info.secret = frame.body()[4..].to_vec();
        }
        b'v' => {
          let body = frame.body();
          let version = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
          let count = i32::from_be_bytes([body[4], body[5], body[6], body[7]]);
          let count = usize::try_from(count).expect("option count");
          let mut rest = &body[8..];
          let mut option_li = Vec::with_capacity(count);
          for _ in 0..count {
            let (name, tail) = split_cstr(rest);
            option_li.push(name.to_owned());
            rest = tail;
          }
          info.negotiated = Some((version, option_li));
        }
        b'Z' => return Ok(info),
        b'E' => {
          let response = error_response(&frame);
          return Err(io::Error::other(format!(
            "login rejected: {} {}",
            response.sqlstate.as_str(),
            response.message
          )));
        }
        other => panic!("unexpected login tag {other:#04x}"),
      }
    }
  }
}

impl Client<TcpStream> {
  /// Dials the loopback listener.
  pub async fn dial(addr: SocketAddr) -> io::Result<Self> {
    Ok(Self::new(
      TcpStream::connect(current_net_core(), addr).await?,
    ))
  }

  /// Sends a PostgreSQL `SSLRequest` and reports whether TLS was accepted.
  pub async fn request_ssl(&mut self) -> io::Result<bool> {
    let mut req = Vec::with_capacity(8);
    req.extend_from_slice(&8u32.to_be_bytes());
    req.extend_from_slice(&0x04D2_162Fu32.to_be_bytes());
    self.write(&req).await?;
    let (res, reply) = self.io.read_exact(vec![0u8; 1]).await;
    res?;
    Ok(reply[0] == b'S')
  }

  /// Sends one `CancelRequest` from a fresh connection.
  pub async fn cancel(addr: SocketAddr, pid: i32, secret: &[u8]) -> io::Result<()> {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    let mut raw = Vec::with_capacity(16 + secret.len());
    let len = u32::try_from(12 + secret.len()).expect("cancel length");
    raw.extend_from_slice(&len.to_be_bytes());
    raw.extend_from_slice(&0x04D2_162Eu32.to_be_bytes());
    raw.extend_from_slice(&pid.to_be_bytes());
    raw.extend_from_slice(secret);
    io.write_all(raw).await.0?;
    io.shutdown(IoShutdown::Both).await?;
    Ok(())
  }
}

/// Backend key and reported parameters of a successful login.
#[derive(Debug, Default)]
pub struct LoginInfo {
  /// Backend process id.
  pub pid: i32,
  /// Cancel secret bytes.
  pub secret: Vec<u8>,
  /// Reported `ParameterStatus` pairs.
  pub param_li: Vec<(String, String)>,
  /// `NegotiateProtocolVersion` payload: the version and unknown options.
  pub negotiated: Option<(u32, Vec<String>)>,
}

impl LoginInfo {
  /// Value of one reported parameter.
  pub fn param(&self, name: &str) -> Option<&str> {
    self
      .param_li
      .iter()
      .find_map(|(key, value)| (key == name).then_some(value.as_str()))
  }
}

/// Splits one NUL-terminated string.
fn split_cstr(raw: &[u8]) -> (&str, &[u8]) {
  let end = raw.iter().position(|byte| *byte == 0).expect("NUL");
  (from_utf8(&raw[..end]).expect("UTF-8"), &raw[end + 1..])
}

/// Builds the default unauthenticated-free server configuration.
pub fn cfg(idle_park: bool) -> ServerCfg {
  ServerCfg {
    tls_mode: TlsMode::Allow,
    default_tenant: Some(TENANT.into()),
    idle_park,
    ..ServerCfg::default()
  }
}

/// Binds one loopback listener with the prepared server configuration.
pub fn bind(cfg: &ServerCfg, cancel: Option<CancelCfg>) -> io::Result<Listener> {
  let net = NetCfg {
    cancel: cancel.as_ref().map(|cfg| cfg.hub.clone()),
    ..NetCfg::default()
  };
  Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    cfg.listener_cfg(net),
  )
  .map_err(|err| io::Error::other(err.to_string()))
}

/// Accepts one connection and serves it on the current core.
///
/// # Panics
///
/// Panics when the listener or session fails; tests use it where a failure is
/// already the assertion.
pub async fn serve_one(
  listener: &Listener,
  mut server: Server<MockSession, MockRepl, MockAuth>,
  sni: Option<&str>,
) {
  let Incoming::Conn(conn) = listener.accept().await.expect("accept") else {
    panic!("expected a startup connection");
  };
  let mut open = MockOpen;
  let abort = AbortSource::new();
  server
    .serve_conn(*conn, sni, &abort.token(), &mut open)
    .await
    .expect("serve connection");
}

/// Waits for the event loop to poll spawned tasks.
pub async fn pump() {
  for _ in 0..8 {
    hio::yield_now().await;
  }
}

/// Returns the transaction status byte of a `ReadyForQuery` body.
pub fn tx_status(frame: &Frame) -> u8 {
  assert_eq!(frame.tag(), b'Z');
  frame.body()[0]
}

/// Returns the command tag of a `CommandComplete` body.
pub fn command_tag(frame: &Frame) -> &str {
  assert_eq!(frame.tag(), b'C');
  from_utf8(&frame.body()[..frame.body().len() - 1]).expect("tag UTF-8")
}

/// Asserts one row value of a `DataRow`.
pub fn row_value(frame: &Frame) -> &str {
  assert_eq!(frame.tag(), b'D');
  let body = frame.body();
  let len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]);
  from_utf8(&body[6..6 + len as usize]).expect("value UTF-8")
}

/// Builds one extended-protocol message.
pub fn fe(message: &FeMessage<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  message.encode(&mut raw).expect("encode");
  raw
}

/// Builds a prepared-statement `Parse` frame.
pub fn parse_frame(name: &str, sql: &str, oid_li: &[Oid]) -> Vec<u8> {
  fe(&FeMessage::Parse(ParseMessage {
    statement: name,
    query: sql,
    param_oid_li: oid_li.to_vec().into(),
  }))
}

/// Builds a `Bind` frame.
pub fn bind_frame(portal: &str, stmt: &str) -> Vec<u8> {
  fe(&FeMessage::Bind(BindMessage {
    portal,
    statement: stmt,
    param_format_li: Vec::new().into(),
    param_li: Vec::new().into(),
    result_format_li: Vec::new().into(),
  }))
}

/// Builds a `Describe` frame.
pub fn describe_frame(target: StatementOrPortal, name: &str) -> Vec<u8> {
  fe(&FeMessage::Describe(DescribeMessage { target, name }))
}

/// Builds an `Execute` frame.
pub fn execute_frame(portal: &str, max_row: u32) -> Vec<u8> {
  fe(&FeMessage::Execute(ExecuteMessage { portal, max_row }))
}

/// Builds a `Sync` frame.
pub fn sync_frame() -> Vec<u8> {
  fe(&FeMessage::Sync)
}

/// Builds a `Close` frame.
pub fn close_frame(target: StatementOrPortal, name: &str) -> Vec<u8> {
  fe(&FeMessage::Close(CloseMessage { target, name }))
}

/// Builds a `Flush` frame.
pub fn flush_frame() -> Vec<u8> {
  fe(&FeMessage::Flush)
}

/// Builds a `Terminate` frame.
pub fn terminate_frame() -> Vec<u8> {
  fe(&FeMessage::Terminate)
}

/// Reads one frame and asserts its tag.
pub async fn expect_tag(client: &mut Client, tag: u8) -> Frame {
  let frame = client.frame().await.expect("frame");
  assert_eq!(frame.tag(), tag, "unexpected frame tag");
  frame
}

/// Reads one `ReadyForQuery` and returns its transaction status.
pub async fn expect_ready(client: &mut Client) -> u8 {
  let frame = expect_tag(client, b'Z').await;
  frame.body()[0]
}

/// Reads a `RowDescription` and returns its column count.
pub async fn expect_row_description(client: &mut Client) -> usize {
  let frame = expect_tag(client, b'T').await;
  let body = frame.body();
  i16::from_be_bytes([body[0], body[1]]) as usize
}

/// Reads a `CommandComplete` and returns its tag.
pub async fn expect_command(client: &mut Client) -> String {
  let frame = expect_tag(client, b'C').await;
  command_tag(&frame).to_owned()
}

/// Reads a `DataRow` and returns its first value.
pub async fn expect_value(client: &mut Client) -> String {
  let frame = expect_tag(client, b'D').await;
  row_value(&frame).to_owned()
}

/// Waits for one frame with a deadline.
pub async fn frame_timeout(client: &mut Client, dur: Duration) -> io::Result<Frame> {
  match timeout(dur, client.frame()).await {
    Ok(frame) => frame,
    Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "frame timeout")),
  }
}

/// Asserts that `frame` is an `ErrorResponse` with `sqlstate`.
pub fn assert_sqlstate(frame: &Frame, sqlstate: &str) {
  let BeMessage::ErrorResponse(response) = frame.be() else {
    panic!("expected an ErrorResponse, got tag {:#04x}", frame.tag());
  };
  assert_eq!(response.sqlstate.as_str(), sqlstate);
}

/// Extracts an `ErrorResponse` or panics.
pub fn error_response(frame: &Frame) -> ErrorResponse<'_> {
  match frame.be() {
    BeMessage::ErrorResponse(response) => *response,
    other => panic!("expected an ErrorResponse, got {other:?}"),
  }
}

/// Returns the severity text of an error frame.
pub fn error_severity(frame: &Frame) -> &'static str {
  error_response(frame).severity.as_str()
}

/// Returns the transaction status expected by the mock.
pub fn proto_status(state: TransactionStatus) -> TransactionStatus {
  state
}
