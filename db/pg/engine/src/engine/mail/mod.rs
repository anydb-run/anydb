//! Synchronous `mail.*` control-plane plugin backend cooperatively driven on `SqlTxn`.

mod auth;
mod dkim;
mod domain_ops;
mod forward_dest;
mod forward_verify;
mod json;
mod plugin;
mod quota_account;
mod route;
mod service;

use core::{
  cell::{Cell, RefCell},
  future::Future,
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::SessionIdentity;
use anydb_store::{KvRelEngine, SqlTxnHandle};
pub(crate) use auth::{mail_admin_privileged, require_mail_tenant_admin};
pub use dkim::MailDkimEnsureBridge;
use hio_exec::{ScopedKeyFuture, scoped_key_future};
pub(crate) use plugin::{MailControlPlugin, mail_func_arg_names};
pub use service::map_rel;
use service::{AccountUpsert, MailAllocCache, QuotaGroupUpsert, SetRouteInput, SqlTxnMailService};

use super::session_replay::{PendingTxn, SessionTxnReplayMap, TxnGuard};
use crate::{Error, Result};

/// Structured diagnostic error returned by cooperative `mail.*` operations.
#[derive(Debug, Clone)]
pub struct MailSqlErr {
  /// PostgreSQL SQLSTATE reported to the caller.
  pub sqlstate: &'static str,
  /// Secret-free diagnostic message.
  pub message: Box<str>,
}

impl MailSqlErr {
  /// Builds one structured mail diagnostic.
  pub fn new(sqlstate: &'static str, message: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
    }
  }

  pub(crate) fn async_pending() -> Self {
    Self {
      sqlstate: "XXS01",
      message: Box::from("mail async operation staged for refill"),
    }
  }
}

/// Result of one cooperative `mail.*` operation.
pub type MailResult<T> = CoreResult<T, MailSqlErr>;
type MailTxnEntry<B> = (SqlTxnHandle<B>, SessionIdentity);

/// Cooperative evaluation hooks bridging [`SequenceEvalGuard`] and `EngineMail`.
pub(crate) trait MailEvalHooks {
  /// Starts one nested retryable evaluation frame for `key`.
  fn begin_eval(&self, key: u64);
  /// Pops the active evaluation frame and drops buffered replies when exiting the outer frame.
  fn finish_eval(&self, key: u64);
}

#[derive(Debug, Clone)]
pub(crate) enum QuotaGroupArg {
  None,
  ByName(String),
  ById(u64),
}

#[derive(Debug, Clone)]
pub(crate) enum BindModeArg {
  Code(u8),
  Text(String),
}

#[derive(Debug, Clone)]
pub(crate) enum MatchKindArg {
  Code(u8),
  Text(String),
}

#[derive(Debug, Clone)]
pub(crate) enum RouteActionArg {
  Code(u8),
  Text(String),
}

#[derive(Debug, Clone)]
pub(crate) enum MailOp {
  EnableService {
    target_tenant_id: Option<u64>,
    default_quota_group: Option<String>,
  },
  BindDomain {
    domain: String,
    mode: BindModeArg,
    quota_group: QuotaGroupArg,
  },
  VerifyDomain {
    domain: String,
  },
  SetDomainMode {
    domain: String,
    mode: BindModeArg,
  },
  AddForwardDest {
    email: String,
    pre_verified: bool,
  },
  VerifyForwardDest {
    email: String,
    token: String,
  },
  ResendForwardVerify {
    email: String,
  },
  RemoveForwardDest {
    email: String,
    cascade: bool,
  },
  SetRoute {
    domain: String,
    priority: i32,
    match_kind: MatchKindArg,
    pattern: String,
    action: RouteActionArg,
    target: String,
  },
  UpsertQuotaGroup {
    group_name: String,
    daily_send_limit: i32,
    daily_send_byte_limit: Option<i64>,
    daily_forward_limit: i32,
    burst_per_min: i32,
    reset_tz_offset_min: i32,
  },
  AssignQuotaGroup {
    member_kind: Option<i32>,
    member_id: Option<i64>,
    domain_or_target: Option<String>,
    quota_group: QuotaGroupArg,
  },
  UpsertAccount {
    domain: String,
    local_part: String,
    password: String,
    send_enabled: bool,
    recv_enabled: bool,
    enabled: bool,
  },
  EnsureDkim {
    domain: String,
    include_warmup: bool,
  },
}

/// RAII guard binding one `(SqlTxnHandle, SessionIdentity)` onto a session's mail stack.
pub(crate) type MailTxnGuard<B> = TxnGuard<MailOp, MailResult<String>, MailTxnEntry<B>>;

/// Per-core slot holding the optional DKIM ensure bridge.
pub(crate) type MailDkimBridgeSlot = Rc<RefCell<Option<Rc<dyn MailDkimEnsureBridge>>>>;

/// Synchronous `mail.*` control-plane backend backed by cooperative executor refill inside `SqlTxn`.
pub(crate) struct EngineMail<B: KvStore> {
  sys_backend: B,
  rel_catalog: KvRelEngine<B>,
  split_system: bool,
  states: SessionTxnReplayMap<MailOp, MailResult<String>, MailTxnEntry<B>>,
  alloc_cache: MailAllocCache,
  dkim_bridge: MailDkimBridgeSlot,
}

impl<B: KvStore + Clone + 'static> Clone for EngineMail<B> {
  fn clone(&self) -> Self {
    Self {
      sys_backend: self.sys_backend.clone(),
      rel_catalog: self.rel_catalog.clone(),
      split_system: self.split_system,
      states: self.states.clone(),
      alloc_cache: Rc::clone(&self.alloc_cache),
      dkim_bridge: Rc::clone(&self.dkim_bridge),
    }
  }
}

thread_local! {
  /// Session eval key active for the future currently being polled on this core.
  static ACTIVE_MAIL_KEY: Cell<u64> = const { Cell::new(0) };
}

/// Wraps `future` so every poll sees `key` as the active session mail scope.
pub(crate) fn keyed_mail_future<F: Future>(key: u64, future: F) -> ScopedKeyFuture<F> {
  scoped_key_future(&ACTIVE_MAIL_KEY, key, future)
}

/// Returns the session evaluation key active while the current future polls.
pub(crate) fn active_eval_key() -> u64 {
  ACTIVE_MAIL_KEY.with(Cell::get)
}

impl<B: KvStore + Clone + 'static> EngineMail<B> {
  /// Builds a per-core mail control backend backed by `sys_backend` and `rel_catalog`.
  pub(crate) fn new(sys_backend: B, rel_catalog: KvRelEngine<B>, split_system: bool) -> Self {
    Self {
      sys_backend,
      rel_catalog,
      split_system,
      states: SessionTxnReplayMap::new(),
      alloc_cache: Rc::new(RefCell::new([None; 256])),
      dkim_bridge: Rc::new(RefCell::new(None)),
    }
  }

  /// Mounts or clears the bridge used by `anydb.mail_dkim_ensure`.
  pub(crate) fn set_dkim_bridge(&self, bridge: Option<Rc<dyn MailDkimEnsureBridge>>) {
    *self.dkim_bridge.borrow_mut() = bridge;
  }

  /// Pushes `(txn, auth)` as the active session scope for `key` until the guard drops.
  pub(crate) fn bind_txn(
    &self,
    key: u64,
    txn: SqlTxnHandle<B>,
    auth: SessionIdentity,
  ) -> MailTxnGuard<B> {
    self.states.bind_txn(key, (txn, auth))
  }

  /// Starts a retryable evaluation frame for `key`.
  pub(crate) fn begin_eval(&self, key: u64) {
    self.states.begin_eval(key);
  }

  /// Rewinds the replay cursor for `key` to the start of the active evaluation frame.
  pub(crate) fn reset_eval_cursor(&self, key: u64) {
    self.states.reset_eval_cursor(key);
  }

  /// Current replay cursor for `key`, or `0` when no session entry exists.
  pub(crate) fn cursor(&self, key: u64) -> usize {
    self.states.cursor(key)
  }

  /// Advances the replay cursor for `key` by `delta` slots.
  pub(crate) fn advance_cursor(&self, key: u64, delta: usize) {
    self.states.advance_cursor(key, delta);
  }

  /// Drops uncommitted mutation replies from the active evaluation frame and rewinds cursor.
  pub(crate) fn rollback_eval_cursor(&self, key: u64) {
    self.states.rollback_eval_cursor(key);
  }

  /// Records a named savepoint watermark at the start of a session savepoint.
  pub(crate) fn push_savepoint(&self, key: u64, name: &str) {
    self.states.push_savepoint(key, name);
  }

  /// Releases `name` and every savepoint nested inside it while keeping replies.
  pub(crate) fn release_savepoint(&self, key: u64, name: &str) {
    self.states.release_savepoint(key, name);
  }

  /// Discards `name`, nested savepoints and replies recorded after `name`.
  pub(crate) fn rollback_savepoint(&self, key: u64, name: &str) {
    self.states.rollback_savepoint(key, name);
  }

  /// Discards replies recorded after `name` while keeping `name` open.
  pub(crate) fn rollback_savepoint_to(&self, key: u64, name: &str) {
    self.states.rollback_savepoint_to(key, name);
  }

  /// Resets every replay savepoint watermark and residual staged reply for `key`.
  pub(crate) fn clear_savepoints(&self, key: u64) {
    self.states.clear_savepoints(key);
  }

  /// Ends the current evaluation frame for `key` and clears state when exiting the outer frame.
  pub(crate) fn finish_eval(&self, key: u64) {
    self.states.finish_eval(key);
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.clear_session(key);
  }

  /// Executes all staged mail operations for `key` against the bound `(SqlTxn, SessionIdentity)`.
  pub(crate) async fn refill_pending(&self, key: u64) -> Result<()> {
    let (pending, (txn, auth)) = match self.states.take_pending_with_txn(key) {
      PendingTxn::Empty => return Ok(()),
      PendingTxn::MissingTxn => {
        return Err(Error::Session(Box::new(String::from(
          "mail operation requires an active SQL transaction",
        ))));
      }
      PendingTxn::Ready(pending, entry) => (pending, entry),
    };
    let svc = SqlTxnMailService::new(
      txn,
      auth,
      self.rel_catalog.clone(),
      self.sys_backend.clone(),
      self.split_system,
      Rc::clone(&self.alloc_cache),
    );
    let mut results = Vec::with_capacity(pending.len());
    let dkim_bridge = self.dkim_bridge.borrow().clone();
    for op in pending {
      let res = match op {
        MailOp::EnableService {
          target_tenant_id,
          default_quota_group,
        } => {
          svc
            .enable_service(target_tenant_id, default_quota_group.as_deref())
            .await
        }
        MailOp::BindDomain {
          domain,
          mode,
          quota_group,
        } => svc.bind_domain(&domain, mode, quota_group).await,
        MailOp::VerifyDomain { domain } => svc.verify_domain(&domain).await,
        MailOp::SetDomainMode { domain, mode } => svc.set_domain_mode(&domain, mode).await,
        MailOp::AddForwardDest {
          email,
          pre_verified,
        } => svc.add_forward_dest(&email, pre_verified).await,
        MailOp::VerifyForwardDest { email, token } => svc.verify_forward_dest(&email, &token).await,
        MailOp::ResendForwardVerify { email } => svc.resend_forward_verify(&email).await,
        MailOp::RemoveForwardDest { email, cascade } => {
          svc.remove_forward_dest(&email, cascade).await
        }
        MailOp::SetRoute {
          domain,
          priority,
          match_kind,
          pattern,
          action,
          target,
        } => {
          svc
            .set_route(&SetRouteInput {
              domain: &domain,
              priority,
              match_kind,
              pattern: &pattern,
              action,
              target: &target,
            })
            .await
        }
        MailOp::UpsertQuotaGroup {
          group_name,
          daily_send_limit,
          daily_send_byte_limit,
          daily_forward_limit,
          burst_per_min,
          reset_tz_offset_min,
        } => {
          svc
            .upsert_quota_group(&QuotaGroupUpsert {
              group_name: &group_name,
              daily_send_limit,
              daily_send_byte_limit,
              daily_forward_limit,
              burst_per_min,
              reset_tz_offset_min,
            })
            .await
        }
        MailOp::AssignQuotaGroup {
          member_kind,
          member_id,
          domain_or_target,
          quota_group,
        } => {
          svc
            .assign_quota_group(
              member_kind,
              member_id,
              domain_or_target.as_deref(),
              quota_group,
            )
            .await
        }
        MailOp::UpsertAccount {
          domain,
          local_part,
          password,
          send_enabled,
          recv_enabled,
          enabled,
        } => {
          svc
            .upsert_account(&AccountUpsert {
              domain: &domain,
              local_part: &local_part,
              password: &password,
              send_enabled,
              recv_enabled,
              enabled,
            })
            .await
        }
        MailOp::EnsureDkim {
          domain,
          include_warmup,
        } => {
          svc
            .ensure_dkim(&domain, include_warmup, dkim_bridge.clone())
            .await
        }
      };
      results.push(res);
    }
    self.states.push_replies(key, results);
    Ok(())
  }

  pub(crate) fn stage_or_replay(&self, op: MailOp) -> MailResult<String> {
    let key = ACTIVE_MAIL_KEY.with(Cell::get);
    if key == 0 {
      return Err(MailSqlErr::new(
        "XX000",
        "mail operation invoked outside an active session scope",
      ));
    }
    self
      .states
      .replay_or_stage(key, |reply| Some(reply.clone()), || op)
      .unwrap_or_else(|| Err(MailSqlErr::async_pending()))
  }
}

impl<B: KvStore + Clone + 'static> MailEvalHooks for EngineMail<B> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

/// Registers and preinstalls the built-in `anydb_mail` control-plane extension in `reg`.
pub(crate) fn register_plugin<B: KvStore + Clone + 'static>(
  reg: &mut PluginRegistry,
  mail: &EngineMail<B>,
) -> Result<()> {
  reg.register_builtin(MailControlPlugin::from_backend(mail.clone()));
  reg
    .install_preinstalled("anydb_mail")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}
