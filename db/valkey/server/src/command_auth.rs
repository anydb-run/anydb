//! `HELLO`, `AUTH` and the login resolution path.
//!
//! Login negotiates the RESP dialect, installs a client name and authenticates
//! an inline or standalone credential. It is split from the command dispatcher
//! so the dispatch module stays focused on routing and ACL enforcement.

use core::str::from_utf8;
use std::time::{Duration, Instant};

use anydb_base::{EngineKind, Error as BaseError, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  AuthArg, HelloArg, put_array_len, put_err_msg, put_integer, put_map_len, put_ok,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  acl::AclPolicy,
  command::{SERVER_VERSION, SessionControl},
  command_acl::valid_login_text,
  command_admin::client_name_text,
  error::{Error, Result},
  login_reply::{clamp_i64, put_str, put_wrongpass},
  meta_store::AuthRefreshCtx,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Bound on one `AUTH` lookup.
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);

/// One login attempt parsed from `AUTH` or `HELLO`.
struct LoginSpec<'a> {
  /// ACL user name, possibly carrying `<user>@<tenant>`.
  user: &'a str,
  /// Explicit tenant from `AUTH <tenant>:<password>`.
  tenant_hint: Option<&'a str>,
  /// Plain password credential.
  password: &'a [u8],
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves `HELLO [2|3] [AUTH user pass] [SETNAME name]`.
  pub(crate) async fn cmd_hello(
    &self,
    session: &mut ValkeySession,
    arg: HelloArg<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    // Validate the handshake options before any of them takes effect, so a
    // rejected `AUTH` leaves the dialect and the client name untouched.
    let pending_name = match arg.setname {
      Some(raw) => match client_name_text(raw) {
        Some(name) => Some(name),
        None => {
          put_err_msg(out, b"invalid client name")?;
          return Ok(SessionControl::Continue);
        }
      },
      None => None,
    };
    if let Some(auth) = arg.auth {
      let spec = LoginSpec {
        user: from_utf8(auth.user).unwrap_or(""),
        tenant_hint: None,
        password: auth.pass,
      };
      if !Box::pin(self.do_auth(session, spec, out, abort)).await? {
        return Ok(SessionControl::Continue);
      }
    }
    // Commit the dialect and the name only after every option succeeded.
    if let Some(version) = arg.version {
      session.set_version(version);
    }
    if let Some(name) = pending_name {
      session.client_name = Some(name);
    }
    let version = session.version;
    put_map_len(out, version, Some(7))?;
    put_str(out, "server")?;
    put_str(out, "valkey")?;
    put_str(out, "version")?;
    put_str(out, SERVER_VERSION)?;
    put_str(out, "proto")?;
    put_integer(out, i64::from(version.hello_ver()))?;
    put_str(out, "id")?;
    put_integer(out, clamp_i64(session.client_id))?;
    put_str(out, "mode")?;
    put_str(out, "standalone")?;
    put_str(out, "role")?;
    let role = if self.repl.borrow().is_replica(session.tenant_id()) {
      "slave"
    } else {
      "master"
    };
    put_str(out, role)?;
    put_str(out, "modules")?;
    put_array_len(out, Some(0))?;
    Ok(SessionControl::Continue)
  }

  /// Serves `AUTH [user] password` and `AUTH <tenant>:<password>`.
  pub(crate) async fn cmd_auth(
    &self,
    session: &mut ValkeySession,
    arg: AuthArg<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let spec = match arg.user {
      Some(user) => LoginSpec {
        user: from_utf8(user).unwrap_or(""),
        tenant_hint: None,
        password: arg.pass,
      },
      None => match arg.pass.iter().position(|byte| *byte == b':') {
        Some(idx) => LoginSpec {
          user: "default",
          tenant_hint: Some(from_utf8(&arg.pass[..idx]).unwrap_or("")),
          password: &arg.pass[idx + 1..],
        },
        None => LoginSpec {
          user: "default",
          tenant_hint: None,
          password: arg.pass,
        },
      },
    };
    if Box::pin(self.do_auth(session, spec, out, abort)).await? {
      put_ok(out)?;
    }
    Ok(SessionControl::Continue)
  }

  /// Resolves, verifies and installs one login.
  async fn do_auth(
    &self,
    session: &mut ValkeySession,
    spec: LoginSpec<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<bool> {
    if !valid_login_text(spec.user.as_bytes())
      || spec
        .tenant_hint
        .is_some_and(|tenant| !valid_login_text(tenant.as_bytes()))
    {
      self.acl_log_auth_failure(session.tenant_id(), spec.user, session.client_id);
      put_wrongpass(out)?;
      return Ok(false);
    }
    let peer_host = session
      .peer
      .map(|addr| addr.ip().to_canonical().to_string());
    let req = EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name: spec.user,
      database_name: session.db_name.as_str(),
      tenant_hint: spec.tenant_hint,
      sni_host: session.sni.as_ref().map(LocalHipStr::as_str),
      is_tls: session.is_tls,
      default_tenant: self.default_tenant(),
    };
    let now = Instant::now();
    let mut budget = session.statement_budget(now);
    if budget.stmt_deadline.is_none() {
      budget = TimeoutBudget::new(Some(now + AUTH_TIMEOUT), None, None);
    }
    let mut lookup = match Box::pin(self.resolve_login_synced(
      &req,
      peer_host.as_deref(),
      budget,
      abort,
      &mut session.acl_sync,
    ))
    .await
    {
      Ok(lookup) => lookup,
      Err(Error::Auth) | Err(Error::Base(BaseError::Auth)) => {
        self.acl_log_auth_failure(session.tenant_id(), spec.user, session.client_id);
        put_wrongpass(out)?;
        return Ok(false);
      }
      Err(err) => return Err(err),
    };
    if !lookup.verify_password(spec.password) {
      let tenant_id = lookup.tenant_id();
      let tenant_name = lookup.auth.identity.tenant_name.clone();
      if let Some(refreshed) = Box::pin(self.refresh_acl_after_auth_miss(
        AuthRefreshCtx {
          req: &req,
          peer_host: peer_host.as_deref(),
          budget,
          abort,
          tenant_id,
          tenant_name: tenant_name.as_str(),
        },
        &mut session.acl_sync,
      ))
      .await?
      {
        lookup = refreshed;
      }
      if !lookup.verify_password(spec.password) {
        self.acl_log_auth_failure(tenant_id, spec.user, session.client_id);
        put_wrongpass(out)?;
        return Ok(false);
      }
    }
    if let Some(old) = session.lease.take() {
      let _ = Box::pin(self.auth().release_conn_lease(old)).await;
    }
    if session.driver_id != 0 {
      Box::pin(self.release_guard(session.driver_id)).await;
    }
    let lease = match Box::pin(self.auth().acquire_conn_lease(
      &lookup,
      TimeoutBudget::empty(),
      abort,
    ))
    .await
    {
      Ok(lease) => lease,
      Err(_) => {
        // The previous slot is already gone, so fail closed instead of
        // leaving an authenticated session without a connection lease.
        session.identity = None;
        session.policy = AclPolicy::default();
        session.lease = None;
        session.auth_required = true;
        put_err_msg(out, b"max number of clients reached")?;
        return Ok(false);
      }
    };
    let old_tenant = session.tenant_id();
    let new_tenant = lookup.auth.identity.tenant_id;
    session.authenticate(lookup);
    if let Some(monitor) = session.monitor.as_mut() {
      monitor.set_tenant(new_tenant);
    }
    if old_tenant != new_tenant {
      // A subscription belongs to the identity that created it, so a login that
      // lands in another tenant starts with an empty pub/sub state.
      session.pubsub.detach_all();
      session.subscribed = false;
    }
    session.lease = Some(lease);
    Ok(true)
  }
}
