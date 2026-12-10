use super::*;

/// One cross-node cancel-signal listener fed by `SYS_CANCEL_SIGNAL`.
pub struct EmbedCancelListener<B: KvClient = TiKvClient> {
  engine: Rc<EngineCtx<B>>,
  /// Local backend pids aborted by the latest poll.
  pid_li: Vec<u32>,
  /// Cancel-hub core of the server that owns this listener.
  ///
  /// When set, a row is claimed only when its wire pid routes to this core, so
  /// sibling listener cores never race over each other's cancel signals.
  core_id: Option<usize>,
}

impl<B: KvClient> EmbedCancelListener<B> {
  /// Builds one listener over a core engine.
  pub fn new(engine: Rc<EngineCtx<B>>) -> Self {
    Self {
      engine,
      pid_li: Vec::new(),
      core_id: None,
    }
  }

  /// Restricts this listener to the rows owned by one cancel-hub core.
  #[must_use]
  pub fn with_core(mut self, core_id: usize) -> Self {
    self.core_id = Some(core_id);
    self
  }
}

impl<B: KvClient> CancelListenerSpi for EmbedCancelListener<B> {
  async fn poll(&mut self) -> ServerResult<()> {
    let ts = self
      .engine
      .tso
      .tso()
      .await
      .map_err(|_| AnydbPgServerError::State("cancel signal timestamp failed"))?;
    let now_ms = tso_physical_ms(ts);
    // Only this node's prefix can address one of its local backends; a global
    // `SYS_CANCEL_SIGNAL` scan would let every core pay for every node's rows.
    // Signals are addressed by the node id embedded in the wire pid, which is
    // the same 15-bit routing id `node_pid_of` encodes.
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
      let Ok(signal) = CancelSignal::decode(&raw) else {
        // A corrupt row can never become actionable, so it is reclaimed too.
        delete_li.push(key);
        continue;
      };
      if !signal.is_live(now_ms) {
        delete_li.push(key);
        continue;
      }
      // A node-wide broadcast belongs to every listener; a session signal is
      // claimed only by the listener core that allocated its wire pid.
      if signal.pid != node_pid
        && let Some(core) = self.core_id
        && !self.engine.owns_wire_pid(core, signal.pid)
      {
        continue;
      }
      // A wire signal must prove knowledge of the target session's cancel
      // secret. A broadcast has no session secret, so only a trusted in-process
      // signal may abort every backend; an unauthenticated wire broadcast is
      // treated as malicious and reclaimed.
      if signal.pid == node_pid {
        if !signal.admits(signal.pid, None) {
          delete_li.push(key);
          continue;
        }
      } else {
        let secret = self
          .engine
          .cancel_map
          .borrow()
          .get(&signal.pid)
          .map(|reg| reg.wire_secret.clone());
        let Some(secret) = secret else {
          // Not a backend of this core; another listener may own the pid.
          continue;
        };
        if !signal.admits(signal.pid, secret.as_deref()) {
          if signal.auth.is_wire() {
            delete_li.push(key);
          }
          continue;
        }
      }
      let affected_li: Vec<u32> = if signal.pid == node_pid {
        self.engine.cancel_map.borrow().keys().copied().collect()
      } else {
        vec![signal.pid]
      };
      let handled = self
        .engine
        .cancel_backend_with(i32::try_from(signal.pid).unwrap_or(0), signal.reason);
      if handled {
        self.pid_li.extend(affected_li);
        delete_li.push(key);
      }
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

  fn take_pid_li(&mut self) -> Vec<u32> {
    take(&mut self.pid_li)
  }
}
