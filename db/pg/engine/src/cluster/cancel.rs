use std::mem::take;

use anydb_pg_server::cluster::WireCancel;

use super::*;

/// Node prefix owner of one listener, derived from the wire node pid.
fn local_node_id<B: KvClient>(engine: &EngineCtx<B>) -> u64 {
  node_id_of_pid(u32::try_from(engine.node_pid()).unwrap_or(0))
}

/// Builds the cancel-signal subscription of one compute node.
///
/// The feed is narrowed to the local node's prefix, so a core never wakes for
/// a signal addressed to a peer. `SYS_CANCEL_SIGNAL` keys carry the target node
/// first, which makes the prefix bound exact.
fn cancel_cfg(start: Tso, local_node: u64) -> CdcResult<PipelineCfg> {
  let begin = cancel_signal_prefix(local_node);
  let end = strinc(&begin).ok_or(AnydbCdcError::Aborted)?;
  let mut cfg = PipelineCfg::new(EngineKind::Pg, start);
  cfg.old_value = false;
  cfg.filter_loop = false;
  Ok(cfg.with_key_range(begin, end))
}

/// One cross-node cancel-signal listener fed by `SYS_CANCEL_SIGNAL`.
pub struct EmbedCancelListener<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed> {
  engine: Rc<EngineCtx<B>>,
  /// Local backend pids aborted by the latest poll.
  pid_li: Vec<u32>,
  /// Wire requests whose secret is owned by the protocol server.
  wire_li: Vec<WireCancel>,
  /// Cancel-hub core of the server that owns this listener.
  ///
  /// When set, a row is claimed only when its wire pid routes to this core, so
  /// sibling listener cores never race over each other's cancel signals.
  core_id: Option<usize>,
  /// Ordered change stream of the local node prefix once built.
  cdc: Option<RuntimeCdcFeed<S>>,
  /// Ordered CDC source shared with the other listeners of the engine.
  cdc_factory: Option<CdcFactory<B, S>>,
  /// Whether the startup catch-up scan already ran.
  started: bool,
}

impl<B: KvClient> EmbedCancelListener<B, GrpcFeed> {
  /// Builds one listener over a core engine and its installed CDC factory.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>) -> Self {
    let cdc_factory = engine.cdc_factory();
    Self::with_cdc_factory(engine, cdc_factory)
  }
}

impl<B: KvClient, S: CdcFeedSpi> EmbedCancelListener<B, S> {
  /// Builds one listener with an injected ordered CDC factory.
  #[must_use]
  pub fn with_cdc_factory(engine: Rc<EngineCtx<B>>, cdc_factory: Option<CdcFactory<B, S>>) -> Self {
    Self {
      engine,
      pid_li: Vec::new(),
      wire_li: Vec::new(),
      core_id: None,
      cdc: None,
      cdc_factory,
      started: false,
    }
  }

  /// Restricts this listener to the rows owned by one cancel-hub core.
  #[must_use]
  pub fn with_core(mut self, core_id: usize) -> Self {
    self.core_id = Some(core_id);
    self
  }

  /// Opens the ordered CDC pipeline on first poll.
  async fn ensure_cdc(&mut self) -> ServerResult<()> {
    if self.cdc.is_some() {
      return Ok(());
    }
    let Some(factory) = self.cdc_factory else {
      return Ok(());
    };
    let ts = self
      .engine
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let cfg = cancel_cfg(Tso::new(ts), local_node_id(&self.engine))
      .map_err(|_| AnydbPgServerError::State("cancel signal range failed"))?;
    self.cdc = Some(
      factory(&self.engine.backend, &self.engine.keyspace, cfg)
        .map_err(|_| AnydbPgServerError::State("cancel signal pipeline failed"))?,
    );
    Ok(())
  }

  /// Executes one full prefix scan, used as the startup catch-up and by the
  /// listeners built without a CDC factory in unit tests.
  async fn scan_once(&mut self) -> ServerResult<bool> {
    let ts = self
      .engine
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let now_ms = tso_physical_ms(ts);
    let node_pid = u32::try_from(self.engine.node_pid()).unwrap_or(0);
    let begin = cancel_signal_prefix(node_id_of_pid(node_pid));
    let end = strinc(&begin).ok_or(AnydbPgServerError::State(
      "cancel signal prefix is not incrementable",
    ))?;
    let pair_li = self
      .engine
      .catalog
      .backend()
      .scan(ScanReq {
        begin,
        end,
        limit: u32::MAX,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_catalog".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal scan failed"))?;
    let mut delete_li = Vec::new();
    for (key, raw) in pair_li {
      self.apply_signal(key, &raw, now_ms, &mut delete_li);
    }
    let deleted = !delete_li.is_empty();
    if deleted {
      let _ = self
        .engine
        .catalog
        .delete_raw_li(&delete_li, TimeoutBudget::empty())
        .await;
    }
    Ok(deleted)
  }

  /// Applies one decoded or corrupt signal row, recording the rows to reclaim.
  fn apply_signal(&mut self, key: Vec<u8>, raw: &[u8], now_ms: u64, delete_li: &mut Vec<Vec<u8>>) {
    let Ok(signal) = CancelSignal::decode(raw) else {
      // A corrupt row can never become actionable, so it is reclaimed too.
      delete_li.push(key);
      return;
    };
    if !signal.is_live(now_ms) {
      delete_li.push(key);
      return;
    }
    let node_pid = u32::try_from(self.engine.node_pid()).unwrap_or(0);
    // A node-wide broadcast belongs to every listener; a session signal is
    // claimed only by the listener core that allocated its wire pid.
    if signal.pid != node_pid
      && let Some(core) = self.core_id
      && !self.engine.owns_wire_pid(core, signal.pid)
    {
      return;
    }
    let pid = i32::try_from(signal.pid).unwrap_or(0);
    if signal.pid == node_pid {
      // A broadcast has no session secret, so only a trusted in-process signal
      // may abort every backend; an unauthenticated wire broadcast is
      // malicious and reclaimed.
      if !signal.admits(signal.pid, None) {
        delete_li.push(key);
        return;
      }
      let affected_li: Vec<u32> = self.engine.cancel_map.borrow().keys().copied().collect();
      if self.engine.cancel_backend_with(pid, signal.reason) {
        self.pid_li.extend(affected_li);
        delete_li.push(key);
      }
      return;
    }
    match signal.auth {
      CancelAuth::Trusted => {
        if self.engine.cancel_backend_with(pid, signal.reason) {
          self.pid_li.push(signal.pid);
        }
        // A trusted signal is spent once it is owned, even when the backend
        // already exited, so a stale row never wakes a later listener.
        delete_li.push(key);
      }
      CancelAuth::WireSecret(wire) => {
        // A direct embedded session registers its own secret; a wire session
        // leaves it to the protocol server, which owns the active registry and
        // the idle cancel table. Either way the row is consumed exactly once,
        // and a forged wire secret never aborts a real session.
        let secret = self
          .engine
          .cancel_map
          .borrow()
          .get(&signal.pid)
          .and_then(|reg| reg.wire_secret.clone());
        match secret {
          Some(secret) => {
            if signal.auth.verify(&secret) && self.engine.cancel_backend_with(pid, signal.reason) {
              self.pid_li.push(signal.pid);
            }
            delete_li.push(key);
          }
          None => {
            self.wire_li.push(WireCancel {
              pid: signal.pid,
              secret: wire,
            });
            delete_li.push(key);
          }
        }
      }
    }
  }

  /// Blocks on the next ordered change batch of the local node prefix.
  async fn wait_batch(&mut self) -> ServerResult<()> {
    let Some(cdc) = self.cdc.as_mut() else {
      return Ok(());
    };
    let Some(batch) = cdc.next().await? else {
      return Ok(());
    };
    let ts = self
      .engine
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let now_ms = tso_physical_ms(ts);
    let prefix = cancel_signal_prefix(local_node_id(&self.engine));
    let mut delete_li = Vec::new();
    for change in &batch.change_li {
      if change.op != ChangeOp::Put {
        continue;
      }
      let Some(value) = change.value.as_deref() else {
        continue;
      };
      if !change.key.starts_with(&prefix) {
        continue;
      }
      self.apply_signal(change.key.clone(), value, now_ms, &mut delete_li);
    }
    if !delete_li.is_empty() {
      let _ = self
        .engine
        .catalog
        .delete_raw_li(&delete_li, TimeoutBudget::empty())
        .await;
    }
    Ok(())
  }
}

impl<B: KvClient, S: CdcFeedSpi> CancelListenerSpi for EmbedCancelListener<B, S> {
  async fn poll(&mut self) -> ServerResult<()> {
    if self.cdc_factory.is_none() {
      // Unit listeners built without a CDC source degrade to one bounded scan
      // per poll; production listeners always carry the shared factory.
      self.scan_once().await?;
      return Ok(());
    }
    if !self.started {
      // Build the stream before the catch-up scan: a signal committed in this
      // window is either seen by the scan or replayed by the stream.
      self.ensure_cdc().await?;
      let deleted = self.scan_once().await?;
      self.started = true;
      if deleted || !self.pid_li.is_empty() || !self.wire_li.is_empty() {
        return Ok(());
      }
    }
    self.wait_batch().await
  }

  fn take_pid_li(&mut self) -> Vec<u32> {
    take(&mut self.pid_li)
  }

  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    take(&mut self.wire_li)
  }
}

impl<B: KvClient, S: CdcFeedSpi> EmbedClusterHook<B, S> {
  /// Persists one wire `CancelRequest` for the target compute node.
  ///
  /// The request is authenticated by the session secret the client received in
  /// `BackendKeyData`; the target node verifies it against its own registry.
  /// The row expires with the shared TTL, so a target that is gone never keeps
  /// a stale signal alive.
  pub async fn forward_cancel(
    &self,
    target_node_id: u32,
    pid: u32,
    secret: &[u8],
  ) -> ServerResult<()> {
    let ts = self
      .engine
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let auth =
      CancelAuth::wire_secret(secret).ok_or(AnydbPgServerError::State("invalid cancel secret"))?;
    let signal = CancelSignal {
      origin_id: LeaseOwnerId::new(self.engine.node_owner_raw()),
      expire_ts_ms: tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS),
      pid,
      reason: CancelReason::Cancel,
      auth,
    };
    self
      .engine
      .catalog
      .put_cancel_signal(
        u64::from(target_node_id),
        pid,
        &signal,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal write failed"))
  }
}

/// Keeps one session's cancel source alive while the backend is registered.
pub(crate) struct SessionCancel {
  source: Rc<AbortSource>,
}

impl SessionCancel {
  /// Builds and registers one cancel source.
  pub(crate) fn register<B: KvClient>(
    engine: &EngineCtx<B>,
    pid: u32,
    activity: SessionActivity,
  ) -> Self {
    let source = Rc::new(AbortSource::new());
    engine.register_session(pid, activity, Rc::clone(&source));
    Self { source }
  }

  /// Consumes one cancel signal and installs a fresh source for later requests.
  pub(crate) fn take_cancelled<B: KvClient>(&mut self, engine: &EngineCtx<B>, pid: u32) -> bool {
    if !self.source.is_aborted() {
      return false;
    }
    let activity = engine.activity_map.borrow().get(&pid).cloned();
    if let Some(activity) = activity {
      *self = Self::register(engine, pid, activity);
    }
    true
  }

  /// Moves the registration from `old_pid` to `new_pid`.
  pub(crate) fn rebind<B: KvClient>(
    &mut self,
    engine: &EngineCtx<B>,
    old_pid: u32,
    new_pid: u32,
    activity: SessionActivity,
  ) {
    if old_pid == new_pid {
      return;
    }
    engine.unregister_session(old_pid);
    *self = Self::register(engine, new_pid, activity);
  }
}
