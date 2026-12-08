//! Login negotiation and idle-connection rehydration.

use super::*;
use crate::guc;

impl<S, R, A, H> Server<S, R, A, H>
where
  S: SqlSessionSpi + 'static,
  R: ReplHandlerSpi + 'static,
  A: EngineAuthSpi<Lookup = AuthLookup> + 'static,
  H: ClusterHookSpi + 'static,
{
  /// Authenticates one negotiated connection and builds its active session.
  pub(super) async fn login_session<O>(
    &self,
    mut conn: Conn,
    sni_host: Option<&str>,
    abort: &AbortToken,
    open: &Mutex<O>,
  ) -> Result<Option<SessionSeed<S, R>>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let deadline = Instant::now() + self.cfg.startup_timeout;
    let is_tls = conn.stream.io().is_tls();
    let (code, body) = {
      let rem = deadline.saturating_duration_since(Instant::now());
      let packet = match timeout(rem, race_cancel(abort, conn.read_startup())).await {
        Ok(Startup::Done(res)) => res?,
        Ok(Startup::Cancelled) => return Ok(None),
        Err(_) => {
          reject(&mut conn, &startup_timeout_diag()).await?;
          return Ok(None);
        }
      };
      (packet.code, packet.body.to_vec())
    };
    let req = match StartupReq::parse(code, &body, is_tls, sni_host) {
      Ok(req) => req,
      Err(err) => {
        let diag = err.diag();
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
    };
    if let Some(version) = req.negotiate_version() {
      encode::send_be(
        &mut conn,
        &BeMessage::NegotiateProtocolVersion {
          version,
          unrecognized_option_li: Cow::Borrowed(req.unrecognized_option_li.as_slice()),
        },
      )?;
      conn.flush().await?;
    }

    if self.cfg.requires_tls() && !is_tls {
      let diag = PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "TLS connection required",
      );
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }

    let user = match req.user() {
      Ok(user) => user,
      Err(err) => {
        reject(&mut conn, &err.diag()).await?;
        return Ok(None);
      }
    };

    let default_tenant = self.cfg.default_tenant.as_deref();
    let login_req = req.login_req(default_tenant);
    let rem = deadline.saturating_duration_since(Instant::now());
    let startup_budget = TimeoutBudget::new(Some(deadline), None, None);
    let lookup = match timeout(
      rem,
      race_cancel(
        abort,
        self.auth.resolve_auth(&login_req, startup_budget, abort),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(lookup))) => lookup,
      Ok(Startup::Done(Err(err))) => {
        reject(&mut conn, &auth_error_diag(err)).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => return Ok(None),
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };
    if lookup.identity.require_tls && !is_tls {
      let diag = PgDiag::new(
        SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
        "tenant requires TLS",
      );
      reject(&mut conn, &diag).await?;
      return Ok(None);
    }
    // An expired `VALID UNTIL` or a missing verifier is reported exactly like
    // a wrong password, so a client cannot enumerate roles.
    let expired = lookup
      .valid_until_us
      .is_some_and(|valid_until| valid_until <= u64::try_from(now_us()).unwrap_or(0));
    let Some(verifier) = lookup.scram_verifier().filter(|_| !expired) else {
      reject(&mut conn, &auth::auth_failure(user)).await?;
      return Ok(None);
    };
    // Authentication finishes before the admission slot is taken, so an
    // unauthenticated peer can never exhaust the tenant connection quota.
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      race_cancel(abort, auth::scram_handshake(&mut conn, verifier)),
    )
    .await
    {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(_))) => {
        reject(&mut conn, &auth::auth_failure(user)).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => return Ok(None),
      Err(_) => {
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    // The lease acquisition owns its own deadline and cancellation protocol:
    // wrapping it in an outer `timeout` would drop an in-flight acquisition
    // after it already reserved a slot, leaking one quota per cancelled login.
    let guard = match self
      .auth
      .acquire_conn_lease(&lookup, startup_budget, abort)
      .await
    {
      Ok(guard) => guard,
      Err(err) => {
        if abort.is_aborted() {
          return Ok(None);
        }
        reject(&mut conn, &lease_error_diag(err)).await?;
        return Ok(None);
      }
    };
    if abort.is_aborted() {
      self.release_guard(guard).await;
      return Ok(None);
    }

    let session_auth = lookup.identity.clone();
    let session_bypass_rls = lookup.bypass_rls;
    let guard_map = Rc::clone(&self.guard_map);
    let idle_cancel = Rc::clone(&self.idle_cancel);
    let registry = self.registry.clone();
    let pid = self.pid.borrow_mut().next(
      self.cancel.as_ref().map(|cancel| &cancel.hub),
      |candidate| {
        registry.contains(candidate)
          || guard_map.borrow().contains_key(&candidate)
          || idle_cancel.borrow().contains_key(&candidate)
      },
    );
    let conn_epoch = cancel::random_u64();
    let (secret, token) = register_active(&self.registry, pid, conn_epoch, req.proto_ver);

    let rem = deadline.saturating_duration_since(Instant::now());
    let mut session = match timeout(
      rem,
      race_cancel(abort, async {
        let mut open = open.lock().await;
        open.open_session(&session_auth, session_bypass_rls).await
      }),
    )
    .await
    {
      Ok(Startup::Done(Ok(session))) => session,
      Ok(Startup::Done(Err(diag))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    };

    // Forward every startup GUC the executor understands before the first
    // statement runs, including `options -c` assignments.
    let rem = deadline.saturating_duration_since(Instant::now());
    let forwarded = timeout(
      rem,
      race_cancel(abort, async {
        for (name, value) in req.param.iter() {
          // PostgreSQL accepts a built-in GUC or a dotted custom GUC directly
          // in the startup packet; everything else is ignored.
          if STARTUP_GUC_LI
            .iter()
            .any(|known| known.eq_ignore_ascii_case(name))
            || name.contains('.')
          {
            session.set_guc(name, value).await?;
          }
        }
        if let Some(role) = req.opt.session_replication_role {
          session.set_guc("session_replication_role", role).await?;
        }
        for (name, value) in &req.opt.guc_li {
          session.set_guc(name, value).await?;
        }
        Ok::<(), Box<PgDiag>>(())
      }),
    )
    .await;
    match forwarded {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(diag))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &diag).await?;
        return Ok(None);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        reject(&mut conn, &startup_timeout_diag()).await?;
        return Ok(None);
      }
    }

    // A replication connection is a privileged login, not just a GUC.
    if req.replication() && !session_auth.can_replicate && !session_auth.is_superuser {
      self.registry.remove(pid);
      self.release_guard(guard).await;
      reject(
        &mut conn,
        &PgDiag::new("42501", "permission denied for replication connection"),
      )
      .await?;
      return Ok(None);
    }
    let repl = if req.replication() {
      let rem = deadline.saturating_duration_since(Instant::now());
      match timeout(
        rem,
        race_cancel(abort, async {
          let mut open = open.lock().await;
          open.open_repl(&session_auth).await
        }),
      )
      .await
      {
        Ok(Startup::Done(Ok(repl))) => Some(repl),
        Ok(Startup::Done(Err(diag))) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &diag).await?;
          return Ok(None);
        }
        Ok(Startup::Cancelled) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          return Ok(None);
        }
        Err(_) => {
          self.registry.remove(pid);
          self.release_guard(guard).await;
          reject(&mut conn, &startup_timeout_diag()).await?;
          return Ok(None);
        }
      }
    } else {
      None
    };

    // The client is only told the login succeeded after the session, its GUCs
    // and the replication handler are all live.
    let rem = deadline.saturating_duration_since(Instant::now());
    match timeout(
      rem,
      race_cancel(
        abort,
        write_startup_done(
          &mut conn,
          &session_auth,
          &session,
          req.param.get("application_name"),
          pid,
          secret.as_bytes(),
        ),
      ),
    )
    .await
    {
      Ok(Startup::Done(Ok(()))) => {}
      Ok(Startup::Done(Err(err))) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(err);
      }
      Ok(Startup::Cancelled) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Ok(None);
      }
      Err(_) => {
        self.registry.remove(pid);
        self.release_guard(guard).await;
        return Err(Error::State("startup write timed out"));
      }
    }

    self.guard_map.borrow_mut().insert(pid, guard);
    session.set_backend_pid(pid);
    let can_park = self.cfg.idle_park && !matches!(conn.stream.io(), IoStream::Uds(_));
    Ok(Some(SessionSeed {
      conn,
      auth: session_auth,
      bypass_rls: session_bypass_rls,
      session,
      repl,
      pid,
      conn_epoch,
      proto_ver: req.proto_ver,
      cancel: ActiveCancel { secret, token },
      registry: self.registry.clone(),
      replication: req.replication(),
      deep_idle: self.cfg.deep_idle,
      idle_park: can_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: false,
      guc: GucState::new(),
      prep: PrepTable::default(),
      managed_read: !can_park,
      idle_cancel: Rc::clone(&self.idle_cancel),
      driver_abort: AbortSource::new().token(),
    }))
  }

  /// Reopens the executor of one rehydrated idle connection.
  ///
  /// Every reopen step races the driver `abort` and the token carried by the
  /// parked session, so a shutdown that lands mid-resume releases the backend
  /// pid lease instead of leaving a quota slot behind.
  pub(super) async fn resume_session<O>(
    &self,
    resumed: NetResumedConn<PgIdleSession>,
    abort: AbortToken,
    open: &Mutex<O>,
  ) -> Result<SessionSeed<S, R>>
  where
    O: SessionOpenSpi<Session = S, Repl = R>,
  {
    let NetResumedConn {
      io,
      tls,
      abort: idle_abort,
      rx_prefix,
      session,
      ..
    } = resumed;
    let PgIdleSession {
      pid,
      conn_epoch,
      proto_ver,
      replication,
      secret,
      auth: session_auth,
      bypass_rls,
      guc,
      prep,
      peer,
      cfg,
      pool,
      idle_timeout_ms: _,
    } = session;
    self.idle_cancel.borrow_mut().remove(&pid);
    // The parked transport keeps its exact TLS identity: a kTLS socket stays
    // kTLS, and a userspace-TLS connection keeps its handshake state, so no
    // ciphertext ever reaches the plaintext frame buffer.
    let mut conn = Conn::from_idle_prefixed(peer, IdleState { io, tls, cfg, pool }, &rx_prefix);
    if abort.is_aborted() || idle_abort.is_aborted() {
      return Err(self.cancel_resume(pid, &mut conn).await);
    }
    let opened = race_cancel_pair(&abort, &idle_abort, async {
      let mut open = open.lock().await;
      open.open_session(&session_auth, bypass_rls).await
    })
    .await;
    let mut exec = match opened {
      Startup::Done(Ok(exec)) => exec,
      Startup::Done(Err(diag)) => {
        self.release_pid(pid).await;
        reject(&mut conn, &diag).await?;
        return Err(Error::Login("idle session could not reopen"));
      }
      Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
    };
    if let Some(delta) = guc.as_deref() {
      match race_cancel_pair(&abort, &idle_abort, exec.restore_guc_delta(delta)).await {
        Startup::Done(Ok(())) => {}
        Startup::Done(Err(diag)) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("idle session could not restore GUCs"));
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    }
    exec.set_backend_pid(pid);
    let mut prep = prep.map(|table| *table).unwrap_or_default();
    let mut failed_li = Vec::new();
    for (name, entry) in &prep {
      let parsed = race_cancel_pair(
        &abort,
        &idle_abort,
        exec.parse(
          name.as_str(),
          &entry.sql,
          &entry.param_oid_li,
          TimeoutBudget::empty(),
          &abort,
        ),
      )
      .await;
      match parsed {
        Startup::Done(Ok(())) => {}
        Startup::Done(Err(diag)) => {
          log::debug!("anydb_pg_server: could not reparse {name}: {diag:?}");
          failed_li.push(name.clone());
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    }
    for name in failed_li {
      prep.remove(&name);
    }
    let repl = if replication {
      let opened = race_cancel_pair(&abort, &idle_abort, async {
        let mut open = open.lock().await;
        open.open_repl(&session_auth).await
      })
      .await;
      match opened {
        Startup::Done(Ok(repl)) => Some(repl),
        Startup::Done(Err(diag)) => {
          self.release_pid(pid).await;
          reject(&mut conn, &diag).await?;
          return Err(Error::Login("replication handler could not reopen"));
        }
        Startup::Cancelled => return Err(self.cancel_resume(pid, &mut conn).await),
      }
    } else {
      None
    };
    let mut server_guc = GucState::new();
    if exec.get_guc(ON_CONFLICT_DEFER_AUTOID).as_deref() == Some(GUC_OFF) {
      server_guc.on_conflict_defer_autoid = false;
    }
    let token = cancel::reregister(&self.registry, pid, conn_epoch, proto_ver, secret);
    Ok(SessionSeed {
      conn,
      auth: (*session_auth).clone(),
      bypass_rls,
      session: exec,
      repl,
      pid,
      conn_epoch,
      proto_ver,
      cancel: ActiveCancel { secret, token },
      registry: self.registry.clone(),
      replication,
      deep_idle: self.cfg.deep_idle,
      idle_park: self.cfg.idle_park,
      idle_park_delay: self.cfg.idle_park_delay,
      shutting_down: Rc::clone(&self.shutting_down),
      resumed: true,
      guc: server_guc,
      prep,
      managed_read: !self.cfg.idle_park,
      idle_cancel: Rc::clone(&self.idle_cancel),
      driver_abort: AbortSource::new().token(),
    })
  }

  /// Releases one resume cancelled before it produced a runnable session.
  ///
  /// The backend pid lease is returned before the transport reports the
  /// cancellation, so a shutdown storm of resumed connections cannot exhaust
  /// the tenant quota.
  async fn cancel_resume(&self, pid: u32, conn: &mut Conn) -> Error {
    self.release_pid(pid).await;
    let _ = encode::send_error(conn, &cancel_diag());
    let _ = conn.flush().await;
    let _ = conn.shutdown().await;
    Error::State("idle connection cancelled")
  }
}

/// Outcome of racing one startup step against shutdown cancellation.
enum Startup<T> {
  /// The step completed with its own result.
  Done(T),
  /// The driver shutdown token fired before the step completed.
  Cancelled,
}

/// Races one startup step against the driver shutdown token.
async fn race_cancel<T, F>(abort: &AbortToken, fut: F) -> Startup<T>
where
  F: Future<Output = T>,
{
  match select(abort.aborted(), fut).await {
    Either::Left(()) => Startup::Cancelled,
    Either::Right(out) => Startup::Done(out),
  }
}

/// Races one resume step against both the driver and the parked session tokens.
async fn race_cancel_pair<T, F>(driver: &AbortToken, parked: &AbortToken, fut: F) -> Startup<T>
where
  F: Future<Output = T>,
{
  match select(driver.aborted(), select(parked.aborted(), fut)).await {
    Either::Left(()) | Either::Right(Either::Left(())) => Startup::Cancelled,
    Either::Right(Either::Right(out)) => Startup::Done(out),
  }
}

/// Maps a login resolution failure to its PostgreSQL wire diagnostic.
fn auth_error_diag(err: BaseError) -> PgDiag {
  match err {
    BaseError::Catalog(_) => PgDiag::new(SQLSTATE_INVALID_CATALOG_NAME, "database does not exist"),
    other => other.to_diag(),
  }
}

/// Maps an admission failure to its PostgreSQL wire diagnostic.
fn lease_error_diag(err: BaseError) -> PgDiag {
  match err {
    BaseError::LimitExceeded(_) => {
      PgDiag::new(SQLSTATE_TOO_MANY_CONNECTIONS, "too many connections")
    }
    other => other.to_diag(),
  }
}

/// Sends the parameter burst, cancel key and first `ReadyForQuery`.
async fn write_startup_done<S: SqlSessionSpi>(
  conn: &mut Conn,
  auth: &SessionIdentity,
  session: &S,
  application_name: Option<&str>,
  pid: u32,
  secret: &[u8],
) -> Result<()> {
  // Report the live values installed by the startup packet and `options -c`,
  // not the compiled-in defaults.
  for (name, fallback) in PARAM_BURST {
    let value = guc::live_parameter(session, name).unwrap_or_else(|| fallback.to_owned());
    encode::send_parameter(conn, name, &value)?;
  }
  let app_name = guc::live_parameter(session, "application_name")
    .unwrap_or_else(|| application_name.unwrap_or("").to_owned());
  encode::send_parameter(conn, "application_name", &app_name)?;
  let superuser = guc::live_parameter(session, "is_superuser")
    .unwrap_or_else(|| if auth.is_superuser { "on" } else { "off" }.to_owned());
  encode::send_parameter(conn, "is_superuser", &superuser)?;
  encode::send_parameter(conn, "scram_iterations", SCRAM_ITERATION_CNT)?;
  let session_auth = guc::live_parameter(session, "session_authorization")
    .unwrap_or_else(|| auth.role_name.to_string());
  encode::send_parameter(conn, "session_authorization", &session_auth)?;
  encode::send_be(
    conn,
    &BeMessage::BackendKeyData {
      process_id: pid as i32,
      secret: secret.to_vec().into(),
    },
  )?;
  encode::send_ready(conn, TransactionStatus::Idle)?;
  conn.flush().await?;
  Ok(())
}

fn startup_timeout_diag() -> PgDiag {
  PgDiag::new(
    SQLSTATE_INVALID_AUTHORIZATION_SPECIFICATION,
    "authentication timed out",
  )
}

/// Sends one diagnostic and closes the connection, bounded by a write timeout.
async fn reject(conn: &mut Conn, diag: &PgDiag) -> Result<()> {
  let write = async {
    encode::send_error(conn, diag)?;
    conn.flush().await?;
    Ok::<(), Error>(())
  };
  match timeout(REJECT_TIMEOUT, write).await {
    Ok(res) => res,
    Err(_) => Err(Error::State("rejection write timed out")),
  }
}
