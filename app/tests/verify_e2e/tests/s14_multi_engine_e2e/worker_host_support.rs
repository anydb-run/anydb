//! Shared real-engine fixtures for the `S14` control-plane tests.
//!
//! In-process worker host object bindings require the `worker_workerd` feature
//! which `verify_e2e` does not enable; real `ServerWorkerHost` coverage lives in
//! `app/srv/tests/worker_runtime_test/loop_and_host.rs`.

use core::str::from_utf8;
use std::{rc::Rc, thread};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MemKvStore;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, SessionHandle, auth::try_auth_lookup};
use anydb_spi_tenant::{AuthSession, CapMask, SessionIdentity, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, PrincipalId, TenantId};
use anydb_srv::service::{OutboxEntry, OutboxEnvelope};
use anydb_tenant::TenantPlane;
use anydb_verify_e2e::{TestResult, VerifyError, message};

const TEST_STACK_BYTE: usize = 16 * 1024 * 1024;

pub(super) fn run_with_stack<F>(name: &str, f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  thread::Builder::new()
    .name(String::from(name))
    .stack_size(TEST_STACK_BYTE)
    .spawn(f)
    .map_err(|err| message(format!("spawn test thread {name}: {err}")))?
    .join()
    .map_err(|_| message(format!("test thread {name} panicked")))?
    .map_err(message)
}

pub(super) type WorkerSession = SessionHandle<MemKvStore, TenantPlane<MemKvStore>>;

pub(super) struct WorkerEnv {
  pub store: MemKvStore,
  pub plane: Rc<TenantPlane<MemKvStore>>,
  pub engine: Rc<EngineCtx<MemKvStore, TenantPlane<MemKvStore>>>,
  pub identity: SessionIdentity,
}

impl WorkerEnv {
  pub(super) fn session(&self, identity: &SessionIdentity) -> WorkerSession {
    SessionHandle::new(Rc::clone(&self.engine), identity.clone(), true)
  }

  pub(super) async fn add_tenant(
    &self,
    org: &str,
    db: &str,
    adm: &str,
  ) -> Result<(TenantId, SessionIdentity), VerifyError> {
    let (org_rec, db_rec, role_rec) = self
      .engine
      .seed(org, db, adm, TimeoutCeiling::default())
      .await
      .map_err(|err| message(format!("seed tenant {org}: {err}")))?;
    let tid = TenantId::new(org_rec.tenant_id).ok_or_else(|| message("zero tenant id"))?;
    let identity = try_auth_lookup(org_rec, db_rec, role_rec)
      .map_err(|err| message(format!("auth lookup {org}: {err}")))?
      .identity;
    self
      .plane
      .prepare_tenant(tid)
      .await
      .map_err(|err| message(format!("prepare tenant {org}: {err}")))?;
    Ok((tid, identity))
  }
}

pub(super) async fn setup_worker_env() -> Result<WorkerEnv, VerifyError> {
  let store = MemKvStore::new();
  let plane = Rc::new(TenantPlane::new(store.clone()).map_err(|err| message(err.to_string()))?);
  plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .map_err(|err| message(format!("bootstrap root: {err}")))?;
  let engine = Rc::new(
    EngineCtx::from_backend_with_plane(store.clone(), Rc::clone(&plane), &AnyDbConfig::default())
      .map_err(|err| message(format!("build engine: {err}")))?,
  );
  let placeholder = SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::ROOT,
    tenant_name: String::from("root").into_boxed_str(),
    db_id: DatabaseId::new(1),
    db_name: String::from("postgres").into_boxed_str(),
    principal_id: PrincipalId::new(1).ok_or_else(|| message("root principal id"))?,
    principal_name: String::from("root").into_boxed_str(),
    is_superuser: true,
    is_system: true,
    can_replicate: true,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  };
  let env = WorkerEnv {
    store,
    plane,
    engine,
    identity: placeholder,
  };
  let (_tid, identity) = env
    .add_tenant("s14_worker_org", "worker_db", "worker_adm")
    .await?;
  Ok(WorkerEnv { identity, ..env })
}

pub(super) async fn exec_sql(
  session: &mut WorkerSession,
  sql: &str,
) -> Result<Vec<Vec<Option<String>>>, VerifyError> {
  let out = session.execute(sql).await.map_err(|diag| {
    message(format!(
      "sql `{sql}` failed: {}: {}",
      diag.sqlstate, diag.message
    ))
  })?;
  Ok(
    out
      .row_li
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| cell.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
          .collect()
      })
      .collect(),
  )
}

pub(super) async fn sql_ok(session: &mut WorkerSession, sql: &str) -> Result<(), VerifyError> {
  exec_sql(session, sql).await.map(|_| ())
}

pub(super) struct OutboxRow {
  pub rule_id: u64,
  pub hop_depth: u8,
  pub truncated: bool,
  pub payload_byte: usize,
  pub envelope: OutboxEnvelope,
}

fn hex_nibble(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

pub(super) fn decode_payload_cell(raw: &[u8]) -> Result<Vec<u8>, VerifyError> {
  let Some(hex) = raw.strip_prefix(b"\\x") else {
    return Ok(raw.to_vec());
  };
  if hex.len() % 2 != 0 {
    return Err(message("outbox payload hex has odd length"));
  }
  let mut out = Vec::with_capacity(hex.len() / 2);
  let mut idx = 0_usize;
  while idx < hex.len() {
    let hi = hex_nibble(hex[idx]).ok_or_else(|| message("outbox payload hex nibble"))?;
    let lo = hex_nibble(hex[idx + 1]).ok_or_else(|| message("outbox payload hex nibble"))?;
    out.push((hi << 4) | lo);
    idx += 2;
  }
  Ok(out)
}

fn cell_bytes<'a>(
  row: &'a [Option<Vec<u8>>],
  idx: usize,
  what: &str,
) -> Result<&'a [u8], VerifyError> {
  row
    .get(idx)
    .and_then(|cell| cell.as_deref())
    .ok_or_else(|| message(format!("missing outbox column {what}")))
}

fn parse_u64_cell(raw: &[u8], what: &str) -> Result<u64, VerifyError> {
  let text = from_utf8(raw).map_err(|err| message(format!("{what}: {err}")))?;
  text
    .parse()
    .map_err(|err| message(format!("parse {what} `{text}`: {err}")))
}

fn parse_bool_cell(raw: &[u8], what: &str) -> Result<bool, VerifyError> {
  match raw.first().copied() {
    Some(b'f') | Some(b'F') | Some(b'0') => Ok(false),
    Some(b't') | Some(b'T') | Some(b'1') => Ok(true),
    _ => Err(message(format!("invalid boolean for {what}"))),
  }
}

pub(super) async fn outbox_rows(
  session: &mut WorkerSession,
) -> Result<Vec<OutboxRow>, VerifyError> {
  let out = session
    .execute("SELECT rule_id, hop_depth, truncated, payload FROM anydb.outbox ORDER BY event_id")
    .await
    .map_err(|diag| message(format!("query outbox: {}: {}", diag.sqlstate, diag.message)))?;
  let mut rows = Vec::with_capacity(out.row_li.len());
  for row in out.row_li {
    let rule_id = parse_u64_cell(cell_bytes(&row, 0, "rule_id")?, "rule_id")?;
    let hop_depth = u8::try_from(parse_u64_cell(
      cell_bytes(&row, 1, "hop_depth")?,
      "hop_depth",
    )?)
    .map_err(|err| message(format!("hop_depth overflow: {err}")))?;
    let truncated = parse_bool_cell(cell_bytes(&row, 2, "truncated")?, "truncated")?;
    let payload = decode_payload_cell(cell_bytes(&row, 3, "payload")?)?;
    let payload_byte = payload.len();
    let entry = OutboxEntry {
      payload,
      ..OutboxEntry::default()
    };
    let envelope = entry
      .decode_envelope()
      .map_err(|err| message(format!("decode outbox envelope: {err}")))?;
    rows.push(OutboxRow {
      rule_id,
      hop_depth,
      truncated,
      payload_byte,
      envelope,
    });
  }
  Ok(rows)
}

pub(super) fn auth_session(tenant: TenantId, identity: &SessionIdentity) -> AuthSession {
  AuthSession {
    tenant_id: tenant,
    principal_id: identity.principal_id,
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}
