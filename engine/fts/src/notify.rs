//! Transactional `NOTIFY`, the durable `SYS_NOTIFY_LOG` and cluster fan-out.
//!
//! A notification waits in [`NotifyBuffer`] until `COMMIT`; savepoints retag
//! or discard entries with the same depth rules the row store uses, and a
//! repeated `(channel, payload)` pair inside one transaction is deduplicated.
//! The commit writer appends every surviving notification to
//! `t{10}_r{tenant || db || bucket || start_ts || seq}` inside the caller's
//! transaction, so a rollback leaves no row behind.
//!
//! [`NotifyHub`] subscribes from the `now_tso` passed at construction and never
//! replays older history. It fans committed events out through
//! `hio_mesh::WakeMatrix`/`CoreWakeGate`, and each session buffers the
//! `NotificationResponse ('A')` frame until the next `ReadyForQuery('I')`
//! boundary, so a frame never splits a `DataRow` stream.

use core::{mem::take, ops::Bound, str::from_utf8};
use std::collections::BTreeMap;

use anydb_base::{DatabaseId, KeyBound, KeyRange, TSO_LOGICAL_BITS, TenantId, strinc};
use anydb_catalog::SYS_NOTIFY_LOG;
use anydb_store::SqlTxn;
use anydb_tuple::{PREFIX_LEN, TABLE_PREFIX, encode_i64};
use hio::RemoteWake;
use hio_mesh::WakeMatrix;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  KvPair,
  error::{Error, Result},
};

/// Maximum accepted `NOTIFY` payload length.
pub const NOTIFY_PAYLOAD_MAX: usize = 8_000;
/// Maximum accepted channel-name length (`NAMEDATALEN`).
pub const NOTIFY_CHANNEL_MAX: usize = 63;
/// Physical-millisecond span of one durable notification time bucket.
pub const NOTIFY_BUCKET_MS: u64 = 60_000;
/// Wire tag of a `NotificationResponse` message.
pub const NOTIFICATION_RESPONSE_TAG: u8 = b'A';

/// One channel and payload pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Notification {
  /// Channel name.
  channel: Box<str>,
  /// Payload text.
  payload: Box<str>,
}

impl Notification {
  /// Validates and builds one notification.
  ///
  /// # Errors
  ///
  /// Rejects an empty or overlong channel, an overlong payload and embedded
  /// NUL bytes, matching the PostgreSQL wire contract.
  pub fn new(channel: &str, payload: &str) -> Result<Self> {
    Self::validate_channel(channel)?;
    if payload.len() > NOTIFY_PAYLOAD_MAX {
      return Err(Error::PayloadTooLong {
        len: payload.len(),
        max: NOTIFY_PAYLOAD_MAX,
      });
    }
    if payload.contains('\0') {
      return Err(Error::EmbeddedNul { field: "payload" });
    }
    Ok(Self {
      channel: channel.into(),
      payload: payload.into(),
    })
  }

  /// Channel name.
  #[inline]
  pub fn channel(&self) -> &str {
    &self.channel
  }

  /// Payload text.
  #[inline]
  pub fn payload(&self) -> &str {
    &self.payload
  }

  /// Validates one channel name.
  pub fn validate_channel(channel: &str) -> Result<()> {
    if channel.is_empty() || channel.len() > NOTIFY_CHANNEL_MAX {
      return Err(Error::InvalidChannel {
        name: channel.into(),
      });
    }
    if channel.contains('\0') {
      return Err(Error::EmbeddedNul { field: "channel" });
    }
    Ok(())
  }
}

/// One staged notification tagged with its savepoint depth.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NotifyEntry {
  /// Savepoint depth that produced the notification.
  depth: u16,
  /// Staged notification.
  notification: Notification,
}

/// One named notification savepoint.
#[derive(Debug, Clone, PartialEq, Eq)]
struct NotifySavepoint {
  /// Savepoint name, shadowing older names of the same value.
  name: Box<str>,
  /// Depth opened by the savepoint.
  depth: u16,
}

/// Transaction-local notification overlay.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NotifyBuffer {
  /// Current savepoint depth.
  depth: u16,
  /// Open savepoints.
  savepoint_li: Vec<NotifySavepoint>,
  /// Staged notifications in issue order.
  entry_li: Vec<NotifyEntry>,
  /// Deduplication set mirroring `entry_li`.
  seen: HashSet<Notification>,
}

impl NotifyBuffer {
  /// Creates an empty buffer at depth zero.
  #[inline]
  pub fn new() -> Self {
    Self {
      depth: 0,
      savepoint_li: Vec::new(),
      entry_li: Vec::new(),
      seen: HashSet::new(),
    }
  }

  /// Current savepoint depth.
  #[inline]
  pub const fn depth(&self) -> u16 {
    self.depth
  }

  /// Number of staged notifications.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether no notification is staged.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }

  /// Stages `NOTIFY channel, payload`.
  ///
  /// Returns `false` when the same `(channel, payload)` pair is already staged
  /// anywhere in the transaction.
  pub fn notify(&mut self, channel: &str, payload: &str) -> Result<bool> {
    self.notify_one(Notification::new(channel, payload)?)
  }

  /// Stages an already validated notification, deduplicating per transaction.
  pub fn notify_one(&mut self, notification: Notification) -> Result<bool> {
    if !self.seen.insert(notification.clone()) {
      return Ok(false);
    }
    self.entry_li.push(NotifyEntry {
      depth: self.depth,
      notification,
    });
    Ok(true)
  }

  /// Opens one savepoint.
  pub fn savepoint(&mut self, name: &str) -> Result<u16> {
    if self.depth == u16::MAX {
      return Err(Error::SavepointDepth);
    }
    self.depth += 1;
    self.savepoint_li.push(NotifySavepoint {
      name: name.into(),
      depth: self.depth,
    });
    Ok(self.depth)
  }

  /// Releases a savepoint, merging its notifications into the parent depth.
  pub fn release_savepoint(&mut self, name: &str) -> Result<u16> {
    let depth = self.find_savepoint(name)?;
    let parent = depth.saturating_sub(1);
    for entry in &mut self.entry_li {
      if entry.depth >= depth {
        entry.depth = parent;
      }
    }
    self.savepoint_li.retain(|item| item.depth < depth);
    self.depth = parent;
    Ok(parent)
  }

  /// Rolls back to a savepoint, discarding notifications staged inside it.
  ///
  /// Returns the number of discarded notifications. The named savepoint stays
  /// open, so a second `ROLLBACK TO` remains valid.
  pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<usize> {
    let depth = self.find_savepoint(name)?;
    let before = self.entry_li.len();
    self.entry_li.retain(|entry| entry.depth < depth);
    self.savepoint_li.retain(|item| item.depth <= depth);
    self.seen = self
      .entry_li
      .iter()
      .map(|entry| entry.notification.clone())
      .collect();
    self.depth = depth;
    Ok(before - self.entry_li.len())
  }

  /// Discards every staged notification.
  pub fn rollback(&mut self) {
    self.entry_li.clear();
    self.seen.clear();
    self.savepoint_li.clear();
    self.depth = 0;
  }

  /// Drains the committed notification list in issue order.
  pub fn commit(&mut self) -> Vec<Notification> {
    let mut out = Vec::with_capacity(self.entry_li.len());
    out.extend(self.entry_li.drain(..).map(|entry| entry.notification));
    self.seen.clear();
    self.savepoint_li.clear();
    self.depth = 0;
    out
  }

  /// Finds the most recent savepoint of `name`.
  fn find_savepoint(&self, name: &str) -> Result<u16> {
    self
      .savepoint_li
      .iter()
      .rev()
      .find(|item| item.name.as_ref() == name)
      .map(|item| item.depth)
      .ok_or(Error::MissingSavepoint)
  }
}

/// Physical-millisecond part of a TSO.
#[inline]
pub const fn tso_physical_ms(tso: u64) -> u64 {
  tso >> TSO_LOGICAL_BITS
}

/// Time bucket owning `tso`.
#[inline]
pub const fn notify_bucket(tso: u64) -> u64 {
  tso_physical_ms(tso) / NOTIFY_BUCKET_MS
}

/// Shared `t{10}_r` prefix of the notification log.
fn notify_code_prefix() -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(SYS_NOTIFY_LOG));
  out.extend_from_slice(b"_r");
  out
}

/// Prefix covering one `(tenant, database)` notification log.
pub fn notify_db_prefix(tenant: TenantId, db: DatabaseId) -> Vec<u8> {
  let mut out = notify_code_prefix();
  out.extend_from_slice(&tenant.get().to_be_bytes());
  out.extend_from_slice(&db.get().to_be_bytes());
  out
}

/// Prefix covering one time bucket of one `(tenant, database)` log.
pub fn notify_bucket_prefix(tenant: TenantId, db: DatabaseId, bucket: u64) -> Vec<u8> {
  let mut out = notify_db_prefix(tenant, db);
  out.extend_from_slice(&bucket.to_be_bytes());
  out
}

/// Key of one durable notification.
pub fn notify_log_key(tenant: TenantId, db: DatabaseId, start_ts: u64, seq: u64) -> Vec<u8> {
  let mut out = notify_bucket_prefix(tenant, db, notify_bucket(start_ts));
  out.extend_from_slice(&start_ts.to_be_bytes());
  out.extend_from_slice(&seq.to_be_bytes());
  out
}

/// Half-open range covering every time bucket below `bucket`.
pub fn notify_gc_range(tenant: TenantId, db: DatabaseId, bucket: u64) -> KeyRange {
  let begin = notify_db_prefix(tenant, db);
  let end = notify_bucket_prefix(tenant, db, bucket);
  KeyRange::with_bound(KeyBound::Included(begin), KeyBound::Excluded(end))
}

/// Scan bounds for events committed at or after `since_ts`.
pub fn notify_scan_bounds(tenant: TenantId, db: DatabaseId, since_ts: u64) -> (Vec<u8>, Vec<u8>) {
  let mut begin = notify_bucket_prefix(tenant, db, notify_bucket(since_ts));
  begin.extend_from_slice(&since_ts.to_be_bytes());
  let db_prefix = notify_db_prefix(tenant, db);
  let end = strinc(&db_prefix).unwrap_or_default();
  (begin, end)
}

/// Parsed fields of one durable notification key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NotifyLogKey {
  /// Tenant owning the row.
  pub tenant: TenantId,
  /// Database owning the row.
  pub db: DatabaseId,
  /// Time bucket of the row.
  pub bucket: u64,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Per-transaction sequence number.
  pub seq: u64,
}

/// Parses one durable notification key.
pub fn parse_notify_log_key(key: &[u8]) -> Option<NotifyLogKey> {
  let raw = key.strip_prefix(notify_code_prefix().as_slice())?;
  if raw.len() != 5 * 8 {
    return None;
  }
  Some(NotifyLogKey {
    tenant: TenantId::new(read_u64(raw.get(..8)?)?),
    db: DatabaseId::new(read_u64(raw.get(8..16)?)?),
    bucket: read_u64(raw.get(16..24)?)?,
    start_ts: read_u64(raw.get(24..32)?)?,
    seq: read_u64(raw.get(32..40)?)?,
  })
}

/// Encodes one notification value.
pub fn encode_notification(notification: &Notification) -> Vec<u8> {
  let channel_len = u32::try_from(notification.channel().len()).unwrap_or(u32::MAX);
  let mut out = Vec::with_capacity(4 + notification.channel().len() + notification.payload().len());
  out.extend_from_slice(&channel_len.to_be_bytes());
  out.extend_from_slice(notification.channel().as_bytes());
  out.extend_from_slice(notification.payload().as_bytes());
  out
}

/// Decodes one notification value.
pub fn decode_notification(raw: &[u8]) -> Result<Notification> {
  let (len_raw, tail) = raw
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification value header"))?;
  let channel_len = u32::from_be_bytes(
    len_raw
      .try_into()
      .map_err(|_| Error::CorruptRow("notification channel length"))?,
  ) as usize;
  let (channel, payload) = tail
    .split_at_checked(channel_len)
    .ok_or(Error::CorruptRow("notification channel body"))?;
  let channel = from_utf8(channel).map_err(|_| Error::CorruptRow("channel text"))?;
  let payload = from_utf8(payload).map_err(|_| Error::CorruptRow("payload text"))?;
  Notification::new(channel, payload)
}

/// Reads one big-endian `u64`.
#[inline]
fn read_u64(raw: &[u8]) -> Option<u64> {
  raw.get(..8)?.try_into().ok().map(u64::from_be_bytes)
}

/// Buffered notification writer.
pub trait NotifyLogWrite {
  /// Appends one notification row.
  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
}

impl NotifyLogWrite for SqlTxn {
  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    SqlTxn::put(self, key, value).map_err(Error::from)
  }
}

/// Scannable durable notification log.
pub trait NotifyLogStore: NotifyLogWrite {
  /// Scans the half-open range `[begin, end)`.
  fn scan(&mut self, begin: &[u8], end: &[u8]) -> Result<Vec<KvPair>>;

  /// Removes one row.
  fn delete(&mut self, key: &[u8]) -> Result<()>;
}

/// Rows appended by one transaction commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommittedNotify {
  /// Written keys, in issue order.
  pub key_li: Vec<Vec<u8>>,
  /// Number of written notifications.
  pub cnt: usize,
}

/// Appends every notification to the caller's transaction.
///
/// The writes share the business mutation overlay of `txn`, so the caller's
/// `COMMIT` makes them durable atomically and its `ROLLBACK` discards them.
pub fn stage_commit<W: NotifyLogWrite>(
  txn: &mut W,
  tenant: TenantId,
  db: DatabaseId,
  start_ts: u64,
  notification_li: &[Notification],
) -> Result<CommittedNotify> {
  let mut out = CommittedNotify {
    key_li: Vec::with_capacity(notification_li.len()),
    cnt: notification_li.len(),
  };
  for (seq, notification) in notification_li.iter().enumerate() {
    let seq = u64::try_from(seq).unwrap_or(u64::MAX);
    let key = notify_log_key(tenant, db, start_ts, seq);
    let value = encode_notification(notification);
    txn.put(&key, &value)?;
    out.key_li.push(key);
  }
  Ok(out)
}

/// Commits the buffer into a transaction and clears it.
pub fn commit_buffer<W: NotifyLogWrite>(
  buffer: &mut NotifyBuffer,
  txn: &mut W,
  tenant: TenantId,
  db: DatabaseId,
  start_ts: u64,
) -> Result<CommittedNotify> {
  let notification_li = buffer.commit();
  stage_commit(txn, tenant, db, start_ts, &notification_li)
}

/// Ordered in-memory durable notification log.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MemNotifyLog {
  /// Keyed rows.
  map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemNotifyLog {
  /// Creates an empty log.
  #[inline]
  pub fn new() -> Self {
    Self {
      map: BTreeMap::new(),
    }
  }

  /// Number of stored rows.
  #[inline]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether the log is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Clears every row.
  #[inline]
  pub fn clear(&mut self) {
    self.map.clear();
  }
}

impl NotifyLogWrite for MemNotifyLog {
  fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }
}

impl NotifyLogStore for MemNotifyLog {
  fn scan(&mut self, begin: &[u8], end: &[u8]) -> Result<Vec<KvPair>> {
    let range = if end.is_empty() {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
    } else {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
    };
    Ok(range)
  }

  fn delete(&mut self, key: &[u8]) -> Result<()> {
    self.map.remove(key);
    Ok(())
  }
}

/// Garbage-collects whole time buckets strictly below `cutoff_bucket`.
///
/// The range begins at the `(tenant, database)` prefix, so the pass can never
/// delete another database's notifications.
pub fn gc_before_bucket(
  store: &mut impl NotifyLogStore,
  tenant: TenantId,
  db: DatabaseId,
  cutoff_bucket: u64,
) -> Result<usize> {
  let range = notify_gc_range(tenant, db, cutoff_bucket);
  let begin = range.begin.as_key().unwrap_or(&[]).to_vec();
  let end = range.end.as_key().unwrap_or(&[]).to_vec();
  let pair_li = store.scan(&begin, &end)?;
  let cnt = pair_li.len();
  for (key, _) in pair_li {
    store.delete(&key)?;
  }
  Ok(cnt)
}

/// Garbage-collects notifications whose transaction started before `cutoff_ts`.
pub fn gc_before_ts(
  store: &mut impl NotifyLogStore,
  tenant: TenantId,
  db: DatabaseId,
  cutoff_ts: u64,
) -> Result<usize> {
  gc_before_bucket(store, tenant, db, notify_bucket(cutoff_ts))
}

/// One `NotificationResponse ('A')` wire frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationFrame {
  /// Backend process id that raised the notification.
  pub pid: u32,
  /// Channel and payload.
  notification: Notification,
}

impl NotificationFrame {
  /// Builds one frame.
  #[inline]
  pub fn new(pid: u32, notification: Notification) -> Self {
    Self { pid, notification }
  }

  /// Channel and payload of the frame.
  #[inline]
  pub fn notification(&self) -> &Notification {
    &self.notification
  }

  /// Encodes the frame in frontend/backend protocol v3 form.
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(
      12 + self.notification.channel().len() + self.notification.payload().len(),
    );
    self.encode_into(&mut out);
    out
  }

  /// Appends the encoded frame to `out`.
  pub fn encode_into(&self, out: &mut Vec<u8>) {
    let body_len =
      4 + self.notification.channel().len() + 1 + self.notification.payload().len() + 1;
    let total_len = 4 + body_len;
    out.push(NOTIFICATION_RESPONSE_TAG);
    out.extend_from_slice(&(total_len as i32).to_be_bytes());
    out.extend_from_slice(&(self.pid as i32).to_be_bytes());
    out.extend_from_slice(self.notification.channel().as_bytes());
    out.push(0);
    out.extend_from_slice(self.notification.payload().as_bytes());
    out.push(0);
  }
}

/// `ReadyForQuery` transaction status byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadyTag {
  /// Idle: no transaction running.
  Idle,
  /// Inside a transaction block.
  InTransaction,
  /// Inside a failed transaction block.
  FailedTransaction,
}

impl ReadyTag {
  /// Protocol status byte.
  #[inline]
  pub const fn as_byte(self) -> u8 {
    match self {
      Self::Idle => b'I',
      Self::InTransaction => b'T',
      Self::FailedTransaction => b'E',
    }
  }
}

/// Per-session queue of `'A'` frames waiting for the idle boundary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SessionNotifyQueue {
  /// Buffered frames.
  pending: Vec<NotificationFrame>,
  /// Whether a result set is currently streaming rows.
  in_result_set: bool,
  /// Number of `ReadyForQuery` boundaries observed.
  ready_cnt: u64,
}

impl SessionNotifyQueue {
  /// Creates an empty queue.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Buffers one frame; frames never travel mid-result-set.
  #[inline]
  pub fn push(&mut self, frame: NotificationFrame) {
    self.pending.push(frame);
  }

  /// Marks the beginning of a result set.
  #[inline]
  pub fn begin_result_set(&mut self) {
    self.in_result_set = true;
  }

  /// Marks the end of the data stream before `ReadyForQuery`.
  #[inline]
  pub fn end_result_set(&mut self) {
    self.in_result_set = false;
  }

  /// Whether a result set is streaming.
  #[inline]
  pub const fn in_result_set(&self) -> bool {
    self.in_result_set
  }

  /// Number of buffered frames.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.pending.len()
  }

  /// Buffered frames, for inspection.
  #[inline]
  pub fn pending_frame_li(&self) -> &[NotificationFrame] {
    &self.pending
  }

  /// Drains buffered frames without waiting for a protocol boundary.
  ///
  /// The infra core uses this to hand frames to the worker that owns the
  /// session; only that worker calls [`Self::ready_for_query`] on its queue.
  #[inline]
  pub fn drain_pending(&mut self) -> Vec<NotificationFrame> {
    take(&mut self.pending)
  }

  /// Emits buffered frames strictly at `ReadyForQuery('I')`.
  ///
  /// A `T` or `E` boundary keeps the frames queued, so the client always sees
  /// them between complete commands.
  pub fn ready_for_query(&mut self, tag: ReadyTag) -> Vec<NotificationFrame> {
    self.in_result_set = false;
    self.ready_cnt = self.ready_cnt.saturating_add(1);
    if tag == ReadyTag::Idle {
      take(&mut self.pending)
    } else {
      Vec::new()
    }
  }
}

/// Dense identifier of one worker session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SessionId(pub u64);

/// Fan-out statistics of one poll.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PollReport {
  /// Durable rows examined.
  pub scanned: usize,
  /// Frames enqueued across every subscribed session.
  pub delivered: usize,
  /// Worker cores woken after their queues were filled.
  pub woken_core_li: Vec<usize>,
}

/// Cross-core notification fan-out hub.
pub struct NotifyHub<W: RemoteWake> {
  /// Tenant of the subscribed database.
  tenant: TenantId,
  /// Database of the subscribed log.
  db: DatabaseId,
  /// Startup watermark; older history is never replayed.
  since_ts: u64,
  /// Durable keys already delivered by [`Self::poll`].
  ///
  /// A key-order watermark is unsafe: a transaction that starts earlier can
  /// commit later, so its key sorts before one already consumed. The hub
  /// therefore rescans from [`Self::since_ts`] and deduplicates by key.
  /// [`Self::advance_since_ts`] prunes entries behind a safe commit horizon,
  /// so the set stays bounded under a long-running subscription.
  delivered_key: HashSet<Vec<u8>>,
  /// Worker wake matrix.
  wake: WakeMatrix<W>,
  /// Channel subscribers.
  sub_li: HashMap<Box<str>, Vec<SessionId>>,
  /// Per-session frame queues.
  session_li: HashMap<SessionId, SessionNotifyQueue>,
  /// Worker core owning each session.
  core_of: HashMap<SessionId, usize>,
  /// Backend process id reported in each frame.
  pid_of: HashMap<SessionId, u32>,
}

impl<W: RemoteWake> NotifyHub<W> {
  /// Builds a hub that subscribes strictly from `now_tso`.
  ///
  /// Pass the PD `now_tso()` captured at startup: [`Self::poll`] begins at
  /// that timestamp, so pre-startup history is never replayed to a client.
  pub fn new(tenant: TenantId, db: DatabaseId, now_tso: u64, wake: WakeMatrix<W>) -> Self {
    Self {
      tenant,
      db,
      since_ts: now_tso,
      delivered_key: HashSet::new(),
      wake,
      sub_li: HashMap::new(),
      session_li: HashMap::new(),
      core_of: HashMap::new(),
      pid_of: HashMap::new(),
    }
  }

  /// Startup subscription timestamp.
  #[inline]
  pub const fn since_ts(&self) -> u64 {
    self.since_ts
  }

  /// Number of durable keys remembered for deduplication.
  #[inline]
  pub fn delivered_cnt(&self) -> usize {
    self.delivered_key.len()
  }

  /// Advances the replay watermark to `safe_ts` and prunes unreachable keys.
  ///
  /// The caller asserts that every notification below `safe_ts` was already
  /// consumed by [`Self::poll`] or removed by GC. A garbage-collection safe
  /// commit horizon then guarantees that no transaction starting below
  /// `safe_ts` can become visible. Such keys sort before the new
  /// [`Self::since_ts`] scan bound, so [`Self::poll`] can never see them again
  /// and the delivered-key set drops them. Keys without a decodable `start_ts`
  /// never deliver a frame and are dropped as well.
  ///
  /// Returns the number of pruned keys. The watermark never moves backwards.
  pub fn advance_since_ts(&mut self, safe_ts: u64) -> usize {
    self.since_ts = self.since_ts.max(safe_ts);
    let since_ts = self.since_ts;
    let before = self.delivered_key.len();
    self
      .delivered_key
      .retain(|key| parse_notify_log_key(key).is_some_and(|parsed| parsed.start_ts >= since_ts));
    before - self.delivered_key.len()
  }

  /// Subscribes one session to `channel` on `core`.
  pub fn subscribe(
    &mut self,
    session: SessionId,
    core: usize,
    pid: u32,
    channel: &str,
  ) -> Result<()> {
    Notification::validate_channel(channel)?;
    // Reject a core the matrix cannot address before recording the session.
    self.wake.gate(core)?;
    let subscriber_li = self.sub_li.entry(channel.into()).or_default();
    if !subscriber_li.contains(&session) {
      subscriber_li.push(session);
    }
    self.session_li.entry(session).or_default();
    self.core_of.insert(session, core);
    self.pid_of.insert(session, pid);
    Ok(())
  }

  /// Removes one channel subscription.
  pub fn unsubscribe(&mut self, session: SessionId, channel: &str) {
    if let Some(subscriber_li) = self.sub_li.get_mut(channel) {
      subscriber_li.retain(|item| *item != session);
      if subscriber_li.is_empty() {
        self.sub_li.remove(channel);
      }
    }
  }

  /// Drops every subscription and buffered frame of one session.
  pub fn disconnect(&mut self, session: SessionId) {
    for subscriber_li in self.sub_li.values_mut() {
      subscriber_li.retain(|item| *item != session);
    }
    self
      .sub_li
      .retain(|_, subscriber_li| !subscriber_li.is_empty());
    self.session_li.remove(&session);
    self.core_of.remove(&session);
    self.pid_of.remove(&session);
  }

  /// Number of sessions subscribed to `channel`.
  pub fn subscriber_cnt(&self, channel: &str) -> usize {
    self.sub_li.get(channel).map_or(0, |items| items.len())
  }

  /// Polls the durable log and fans new events out to their sessions.
  ///
  /// Only rows at or after [`Self::since_ts`] are considered. After queuing
  /// frames, every worker core that received one is woken through its
  /// `CoreWakeGate`; an idle reactor then re-enters its loop and drains the
  /// session queue at the next protocol boundary.
  pub fn poll(&mut self, store: &mut impl NotifyLogStore) -> Result<PollReport> {
    let (begin, end) = notify_scan_bounds(self.tenant, self.db, self.since_ts);
    let pair_li = store.scan(&begin, &end)?;
    let mut report = PollReport {
      scanned: pair_li.len(),
      ..PollReport::default()
    };
    let mut woken: HashSet<usize> = HashSet::new();
    for (key, value) in pair_li {
      if self.delivered_key.contains(&key) {
        continue;
      }
      let Some(parsed) = parse_notify_log_key(&key) else {
        self.delivered_key.insert(key);
        continue;
      };
      if parsed.start_ts < self.since_ts {
        self.delivered_key.insert(key);
        continue;
      }
      let notification = decode_notification(&value)?;
      self.delivered_key.insert(key);
      let Some(subscriber_li) = self.sub_li.get(notification.channel()) else {
        continue;
      };
      let pid_li: Vec<(SessionId, u32)> = subscriber_li
        .iter()
        .filter_map(|session| self.pid_of.get(session).map(|pid| (*session, *pid)))
        .collect();
      for (session, pid) in pid_li {
        let Some(queue) = self.session_li.get_mut(&session) else {
          continue;
        };
        queue.push(NotificationFrame::new(pid, notification.clone()));
        report.delivered += 1;
        if let Some(core) = self.core_of.get(&session) {
          woken.insert(*core);
        }
      }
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
  /// A worker reactor calls this immediately before parking; [`Self::poll`]
  /// then reaches its `RemoteWake` only on the real sleep edge. Tests use it to
  /// observe that edge deterministically.
  pub fn prepare_sleep(&self, core: usize, has_pending: impl FnOnce() -> bool) -> Result<bool> {
    Ok(self.wake.prepare_sleep(core, has_pending)?)
  }

  /// Restores one worker core to running after its park returns.
  pub fn finish_sleep(&self, core: usize) -> Result<()> {
    self.wake.finish_sleep(core)?;
    Ok(())
  }

  /// Drains the frames of one session at a `ReadyForQuery` boundary.
  pub fn ready_for_query(&mut self, session: SessionId, tag: ReadyTag) -> Vec<NotificationFrame> {
    self
      .session_li
      .get_mut(&session)
      .map_or_else(Vec::new, |queue| queue.ready_for_query(tag))
  }

  /// Buffers one frame for a session, used when a test or adapter emits a
  /// notification directly.
  pub fn push_frame(&mut self, session: SessionId, frame: NotificationFrame) {
    self.session_li.entry(session).or_default().push(frame);
  }

  /// Number of buffered frames of one session.
  pub fn pending_cnt(&self, session: SessionId) -> usize {
    self
      .session_li
      .get(&session)
      .map_or(0, SessionNotifyQueue::pending_cnt)
  }

  /// Drains every frame buffered for sessions owned by `core`.
  ///
  /// The infra core ships this batch over the mesh to that worker, which then
  /// owns the final [`SessionNotifyQueue`] and releases frames at the idle
  /// boundary. The hub never needs to share its map with another core.
  pub fn drain_core_frame_li(&mut self, core: usize) -> Vec<(SessionId, NotificationFrame)> {
    let mut out = Vec::new();
    for (session, queue) in &mut self.session_li {
      if self.core_of.get(session) != Some(&core) {
        continue;
      }
      out.extend(
        queue
          .drain_pending()
          .into_iter()
          .map(|frame| (*session, frame)),
      );
    }
    out.sort_by_key(|(session, _)| *session);
    out
  }

  /// Mutable session queue, for protocol-boundary tests.
  pub fn session_queue_mut(&mut self, session: SessionId) -> Option<&mut SessionNotifyQueue> {
    self.session_li.get_mut(&session)
  }
}
