//! Node-wide cross-core notification fan-out.

use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId, Tso};
use anydb_cdc::{CdcChangeBatch, CdcPipeline};
use anydb_engine_spi::ChangeOp;
use anydb_kv::CdcSource;
use hio::RemoteWake;
use hio_mesh::WakeMatrix;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{
  Error, Notification, NotificationFrame, ReadyTag, Result, SessionNotifyQueue,
  decode_notification, parse_notify_log_key,
};

/// Dense identifier of one worker session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionId(pub u64);

/// One `(tenant, database, channel)` subscription key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct NotifyKey {
  tenant: TenantId,
  db: DatabaseId,
  channel: LocalHipStr<'static>,
}

/// State owned by one subscribed session.
#[derive(Debug, Default)]
struct SessionEntry {
  /// Worker core owning the session.
  core: usize,
  /// Frames waiting for the idle boundary.
  queue: SessionNotifyQueue,
  /// Channels this session listens on.
  sub_li: HashSet<NotifyKey>,
}

/// Fan-out statistics of one poll.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollReport {
  /// Durable rows examined.
  pub scanned: usize,
  /// Frames enqueued across every subscribed session.
  pub delivered: usize,
  /// Worker cores woken after their queues were filled.
  pub woken_core_li: Vec<usize>,
  /// CDC watermark through which every committed transaction was delivered.
  pub resolved_ts: Tso,
}

/// Node-wide cross-core notification fan-out hub.
///
/// One hub serves every tenant and database of a node; the wake matrix is
/// shared through `Rc` instead of being owned per subscription.
pub struct NotifyHub<W: RemoteWake> {
  /// Worker wake matrix.
  wake: Rc<WakeMatrix<W>>,
  /// Channel subscribers.
  sub_li: HashMap<NotifyKey, HashSet<SessionId>>,
  /// Per-session state.
  session_li: HashMap<SessionId, SessionEntry>,
  /// Sessions that received a frame per core, for an O(dirty) drain.
  core_dirty: HashMap<usize, HashSet<SessionId>>,
}

impl<W: RemoteWake> NotifyHub<W> {
  /// Builds an empty node-wide hub over one shared wake matrix.
  pub fn new(wake: Rc<WakeMatrix<W>>) -> Self {
    Self {
      wake,
      sub_li: HashMap::new(),
      session_li: HashMap::new(),
      core_dirty: HashMap::new(),
    }
  }

  /// Number of live sessions.
  #[inline]
  pub fn session_cnt(&self) -> usize {
    self.session_li.len()
  }

  /// Subscribes one session to `channel` on `core`.
  ///
  /// # Errors
  ///
  /// Rejects an invalid channel name or a core the wake matrix cannot address.
  pub fn subscribe(
    &mut self,
    session: SessionId,
    core: usize,
    tenant: TenantId,
    db: DatabaseId,
    channel: &str,
  ) -> Result<()> {
    Notification::validate_channel(channel)?;
    // Reject a core the matrix cannot address before recording the session.
    self.wake.gate(core)?;
    let key = NotifyKey {
      tenant,
      db,
      channel: LocalHipStr::from(channel),
    };
    self.sub_li.entry(key.clone()).or_default().insert(session);
    let entry = self.session_li.entry(session).or_default();
    if entry.core != core {
      if let Some(session_li) = self.core_dirty.get_mut(&entry.core) {
        session_li.remove(&session);
        if session_li.is_empty() {
          self.core_dirty.remove(&entry.core);
        }
      }
      entry.core = core;
    }
    entry.sub_li.insert(key);
    Ok(())
  }

  /// Removes one channel subscription in O(1).
  pub fn unsubscribe(
    &mut self,
    session: SessionId,
    tenant: TenantId,
    db: DatabaseId,
    channel: &str,
  ) {
    let key = NotifyKey {
      tenant,
      db,
      channel: LocalHipStr::from(channel),
    };
    if let Some(entry) = self.session_li.get_mut(&session) {
      entry.sub_li.remove(&key);
    }
    if let Some(subscriber_li) = self.sub_li.get_mut(&key) {
      subscriber_li.remove(&session);
      if subscriber_li.is_empty() {
        self.sub_li.remove(&key);
      }
    }
  }

  /// Drops every subscription and buffered frame of one session.
  ///
  /// The cost is proportional to the session's own channel count, never to
  /// the number of sessions or channels on the node.
  pub fn disconnect(&mut self, session: SessionId) {
    let Some(entry) = self.session_li.remove(&session) else {
      return;
    };
    for key in &entry.sub_li {
      if let Some(subscriber_li) = self.sub_li.get_mut(key) {
        subscriber_li.remove(&session);
        if subscriber_li.is_empty() {
          self.sub_li.remove(key);
        }
      }
    }
    for session_li in self.core_dirty.values_mut() {
      session_li.remove(&session);
    }
    self
      .core_dirty
      .retain(|_, session_li| !session_li.is_empty());
  }

  /// Number of sessions subscribed to `(tenant, db, channel)`.
  pub fn subscriber_cnt(&self, tenant: TenantId, db: DatabaseId, channel: &str) -> usize {
    let key = NotifyKey {
      tenant,
      db,
      channel: LocalHipStr::from(channel),
    };
    self.sub_li.get(&key).map_or(0, HashSet::len)
  }

  /// Polls one `engine/cdc` pipeline and fans new events out.
  ///
  /// # Errors
  ///
  /// Forwards the CDC subscription failure or a worker wake failure.
  pub async fn poll<S: CdcSource>(&mut self, pipeline: &mut CdcPipeline<S>) -> Result<PollReport> {
    let batch = pipeline.poll().await?;
    self.poll_batch(&batch)
  }

  /// Fans one ordered CDC batch out to its subscribed sessions.
  ///
  /// Rows are keyed by `(tenant, database, channel)` and carry the sender's
  /// backend PID. A corrupt row is logged and skipped without aborting the
  /// batch, so frames queued earlier in the same batch still wake their cores.
  pub fn poll_batch(&mut self, batch: &CdcChangeBatch) -> Result<PollReport> {
    let mut report = PollReport {
      resolved_ts: batch.resolved_ts,
      ..PollReport::default()
    };
    let mut dirty_li: Vec<(usize, SessionId)> = Vec::new();
    let mut woken: HashSet<usize> = HashSet::new();
    for change in &batch.change_li {
      report.scanned += 1;
      if change.op != ChangeOp::Put {
        continue;
      }
      let Some(value) = change.value.as_deref() else {
        continue;
      };
      let Some(parsed) = parse_notify_log_key(&change.key) else {
        log::warn!(
          key_len = change.key.len();
          "notify CDC row is not a SYS_NOTIFY_LOG key"
        );
        continue;
      };
      let (sender_pid, notification) = match decode_notification(value) {
        Ok(decoded) => decoded,
        Err(err) => {
          log::warn!("notify CDC row is corrupt: {err}");
          continue;
        }
      };
      let key = NotifyKey {
        tenant: parsed.tenant,
        db: parsed.db,
        channel: notification.channel.clone(),
      };
      let Some(subscriber_li) = self.sub_li.get(&key) else {
        continue;
      };
      for session in subscriber_li {
        let Some(entry) = self.session_li.get_mut(session) else {
          continue;
        };
        entry
          .queue
          .push(NotificationFrame::new(sender_pid, notification.clone()));
        report.delivered += 1;
        dirty_li.push((entry.core, *session));
      }
    }
    for (core, session) in dirty_li {
      self.core_dirty.entry(core).or_default().insert(session);
      woken.insert(core);
    }
    report.woken_core_li.extend(woken.iter().copied());
    report.woken_core_li.sort_unstable();
    for core in &report.woken_core_li {
      self.wake.gate(*core)?.notify().map_err(|_| Error::Wake)?;
    }
    log::debug!(
      scanned = report.scanned,
      delivered = report.delivered;
      "notify poll finished"
    );
    Ok(report)
  }

  /// Arms one worker core for sleep and rechecks its queues.
  ///
  /// # Errors
  ///
  /// Forwards the mesh failure of the sleep preparation.
  pub fn prepare_sleep(&self, core: usize, has_pending: impl FnOnce() -> bool) -> Result<bool> {
    Ok(self.wake.prepare_sleep(core, has_pending)?)
  }

  /// Restores one worker core to running after its park returns.
  ///
  /// # Errors
  ///
  /// Forwards the mesh failure of the wake restore.
  pub fn finish_sleep(&self, core: usize) -> Result<()> {
    self.wake.finish_sleep(core)?;
    Ok(())
  }

  /// Drains the frames of one session at a `ReadyForQuery` boundary.
  pub fn ready_for_query(&mut self, session: SessionId, tag: ReadyTag) -> Vec<NotificationFrame> {
    self
      .session_li
      .get_mut(&session)
      .map_or_else(Vec::new, |entry| entry.queue.ready_for_query(tag))
  }

  /// Buffers one frame for an already subscribed session.
  pub fn push_frame(&mut self, session: SessionId, frame: NotificationFrame) {
    let Some(core) = self.session_li.get(&session).map(|entry| entry.core) else {
      return;
    };
    if let Some(entry) = self.session_li.get_mut(&session) {
      entry.queue.push(frame);
    }
    self.core_dirty.entry(core).or_default().insert(session);
  }

  /// Number of buffered frames of one session.
  pub fn pending_cnt(&self, session: SessionId) -> usize {
    self
      .session_li
      .get(&session)
      .map_or(0, |entry| entry.queue.pending_cnt())
  }

  /// Drains every frame buffered for sessions owned by `core`.
  ///
  /// Only sessions that received a frame since the previous drain are visited,
  /// so an idle core costs one hash lookup instead of an O(sessions) walk.
  pub fn drain_core_frame_li(&mut self, core: usize) -> Vec<(SessionId, NotificationFrame)> {
    let Some(session_li) = self.core_dirty.remove(&core) else {
      return Vec::new();
    };
    let mut session_li: Vec<SessionId> = session_li.into_iter().collect();
    session_li.sort_unstable();
    let mut out = Vec::new();
    for session in session_li {
      let Some(entry) = self.session_li.get_mut(&session) else {
        continue;
      };
      out.extend(
        entry
          .queue
          .drain_pending()
          .into_iter()
          .map(|frame| (session, frame)),
      );
    }
    out
  }

  /// Mutable session queue, for protocol-boundary tests.
  pub fn session_queue_mut(&mut self, session: SessionId) -> Option<&mut SessionNotifyQueue> {
    self
      .session_li
      .get_mut(&session)
      .map(|entry| &mut entry.queue)
  }
}
