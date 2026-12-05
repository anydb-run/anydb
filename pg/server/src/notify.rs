//! Transactional `NOTIFY`, the durable `SYS_NOTIFY_LOG` and cluster fan-out.
//!
//! A notification waits in [`NotifyBuffer`] until `COMMIT`; savepoints retag
//! or discard entries with the same depth rules the row store uses, and a
//! repeated `(channel, payload)` pair inside one transaction is deduplicated.
//! The commit writer appends every surviving notification to
//! `t{10}_r{tenant || db || bucket || start_ts || seq}` inside the caller's
//! transaction, so a rollback leaves no row behind.
//!
//! [`NotifyHub`] does not poll the log by `start_ts`. It consumes the ordered
//! `engine/cdc` change stream, which releases committed rows in `commit_ts`
//! order with a resolved watermark. A transaction that starts early but
//! commits late is therefore delivered exactly once, and no node rescans the
//! log. The hub is node-wide and keyed by `(tenant, database, channel)`; each
//! session buffers its `NotificationResponse ('A')` frame until the next
//! `ReadyForQuery('I')` boundary, so a frame never splits a `DataRow` stream.

use core::{future::Future, mem::take, str::from_utf8};
use std::rc::Rc;

use anydb_base::{DatabaseId, KeyBound, KeyRange, TSO_LOGICAL_BITS, TenantId, Tso, strinc};
use anydb_catalog::SYS_NOTIFY_LOG;
use anydb_cdc::{CdcChangeBatch, CdcPipeline};
use anydb_engine_spi::ChangeOp;
use anydb_kv::CdcSource;
use anydb_store::SqlTxn;
use anydb_tuple::{PREFIX_LEN, SIGN_MARK, TABLE_PREFIX};
use hio::RemoteWake;
use hio_mesh::WakeMatrix;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{Error, Result};

/// One owned key/value pair of a notification-log scan.
pub type KvPair = (Vec<u8>, Vec<u8>);

/// Maximum accepted `NOTIFY` payload length.
pub const NOTIFY_PAYLOAD_MAX: usize = 8_000;
/// Maximum accepted channel-name length (`NAMEDATALEN`).
pub const NOTIFY_CHANNEL_MAX: usize = 63;
/// Physical-millisecond span of one durable notification time bucket.
pub const NOTIFY_BUCKET_MS: u64 = 60_000;
/// Wire tag of a `NotificationResponse` message.
pub const NOTIFICATION_RESPONSE_TAG: u8 = b'A';
/// Maximum rows fetched by one notification-log scan page.
pub const NOTIFY_SCAN_PAGE: u32 = 512;

/// One channel and payload pair.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Notification {
  /// Channel name.
  channel: LocalHipStr<'static>,
  /// Payload text.
  payload: LocalHipStr<'static>,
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
      channel: LocalHipStr::from(channel),
      payload: LocalHipStr::from(payload),
    })
  }

  /// Channel name.
  #[inline]
  pub fn channel(&self) -> &str {
    self.channel.as_str()
  }

  /// Payload text.
  #[inline]
  pub fn payload(&self) -> &str {
    self.payload.as_str()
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
    if self.seen.contains(&notification) {
      return Ok(false);
    }
    self.seen.insert(notification.clone());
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
  /// open. Only the discarded entries leave the deduplication set, so the cost
  /// is proportional to the rolled-back work.
  pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<usize> {
    let depth = self.find_savepoint(name)?;
    let discarded_from = self
      .entry_li
      .iter()
      .position(|entry| entry.depth >= depth)
      .unwrap_or(self.entry_li.len());
    let discarded_li = self.entry_li.split_off(discarded_from);
    for entry in &discarded_li {
      self.seen.remove(&entry.notification);
    }
    self.savepoint_li.retain(|item| item.depth <= depth);
    self.depth = depth;
    Ok(discarded_li.len())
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

/// Compile-time `t{10}_r` prefix of the notification log.
const fn notify_code_prefix() -> [u8; PREFIX_LEN] {
  let raw = ((SYS_NOTIFY_LOG as u64) ^ SIGN_MARK).to_be_bytes();
  let mut out = [0_u8; PREFIX_LEN];
  out[0] = TABLE_PREFIX;
  let mut idx = 0;
  while idx < raw.len() {
    out[1 + idx] = raw[idx];
    idx += 1;
  }
  out[1 + raw.len()] = b'_';
  out[2 + raw.len()] = b'r';
  out
}

/// Shared `t{10}_r` prefix of the notification log.
const NOTIFY_CODE_PREFIX: [u8; PREFIX_LEN] = notify_code_prefix();

/// Prefix covering one `(tenant, database)` notification log.
pub fn notify_db_prefix(tenant: TenantId, db: DatabaseId) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + 16);
  out.extend_from_slice(&NOTIFY_CODE_PREFIX);
  out.extend_from_slice(&tenant.get().to_be_bytes());
  out.extend_from_slice(&db.get().to_be_bytes());
  out
}

/// Prefix covering one time bucket of one `(tenant, database)` log.
pub fn notify_bucket_prefix(tenant: TenantId, db: DatabaseId, bucket: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + 24);
  out.extend_from_slice(&NOTIFY_CODE_PREFIX);
  out.extend_from_slice(&tenant.get().to_be_bytes());
  out.extend_from_slice(&db.get().to_be_bytes());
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
pub fn notify_scan_bound(tenant: TenantId, db: DatabaseId, since_ts: u64) -> (Vec<u8>, Vec<u8>) {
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
  let raw = key.strip_prefix(NOTIFY_CODE_PREFIX.as_slice())?;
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

/// Encodes one notification value with the notifying backend PID.
pub fn encode_notification(sender_pid: u32, notification: &Notification) -> Vec<u8> {
  let channel_len = u32::try_from(notification.channel().len()).unwrap_or(u32::MAX);
  let mut out = Vec::with_capacity(8 + notification.channel().len() + notification.payload().len());
  out.extend_from_slice(&sender_pid.to_be_bytes());
  out.extend_from_slice(&channel_len.to_be_bytes());
  out.extend_from_slice(notification.channel().as_bytes());
  out.extend_from_slice(notification.payload().as_bytes());
  out
}

/// Decodes one notification value and its notifying backend PID.
pub fn decode_notification(raw: &[u8]) -> Result<(u32, Notification)> {
  let (pid_raw, tail) = raw
    .split_at_checked(4)
    .ok_or(Error::CorruptRow("notification value header"))?;
  let sender_pid = u32::from_be_bytes(
    pid_raw
      .try_into()
      .map_err(|_| Error::CorruptRow("notification sender pid"))?,
  );
  let (len_raw, tail) = tail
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
  Ok((sender_pid, Notification::new(channel, payload)?))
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

/// Asynchronous scannable durable notification log.
pub trait NotifyLogStore {
  /// Scans at most `limit` rows of the half-open range `[begin, end)`.
  fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> impl Future<Output = Result<Vec<KvPair>>>;

  /// Removes one row.
  fn delete(&mut self, key: &[u8]) -> impl Future<Output = Result<()>>;
}

impl NotifyLogStore for SqlTxn {
  async fn scan(&mut self, begin: &[u8], end: &[u8], limit: u32) -> Result<Vec<KvPair>> {
    SqlTxn::scan(self, begin, end, limit)
      .await
      .map_err(Error::from)
  }

  async fn delete(&mut self, key: &[u8]) -> Result<()> {
    SqlTxn::delete(self, key).map_err(Error::from)
  }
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
/// The notifying backend PID is persisted so every receiving node reports the
/// sender, not the listener itself.
pub fn stage_commit<W: NotifyLogWrite>(
  txn: &mut W,
  tenant: TenantId,
  db: DatabaseId,
  start_ts: u64,
  sender_pid: u32,
  notification_li: &[&Notification],
) -> Result<CommittedNotify> {
  let mut out = CommittedNotify {
    key_li: Vec::with_capacity(notification_li.len()),
    cnt: notification_li.len(),
  };
  for (seq, notification) in notification_li.iter().enumerate() {
    let seq = u64::try_from(seq).unwrap_or(u64::MAX);
    let key = notify_log_key(tenant, db, start_ts, seq);
    let value = encode_notification(sender_pid, notification);
    txn.put(&key, &value)?;
    out.key_li.push(key);
  }
  Ok(out)
}

/// Commits the buffer into a transaction and clears it only after success.
pub fn commit_buffer<W: NotifyLogWrite>(
  buffer: &mut NotifyBuffer,
  txn: &mut W,
  tenant: TenantId,
  db: DatabaseId,
  start_ts: u64,
  sender_pid: u32,
) -> Result<CommittedNotify> {
  let notification_li: Vec<&Notification> = buffer
    .entry_li
    .iter()
    .map(|entry| &entry.notification)
    .collect();
  let out = stage_commit(txn, tenant, db, start_ts, sender_pid, &notification_li)?;
  buffer.commit();
  Ok(out)
}

/// Garbage-collects whole time buckets strictly below `cutoff_bucket`.
///
/// The caller derives `cutoff_bucket` from PD `SafePointV2` or the minimum
/// active `start_ts`, so a bucket is deleted only after every transaction that
/// could still commit into it became visible. The range begins at the
/// `(tenant, database)` prefix, so the pass can never delete another database's
/// notifications.
pub async fn gc_before_bucket(
  store: &mut impl NotifyLogStore,
  tenant: TenantId,
  db: DatabaseId,
  cutoff_bucket: u64,
) -> Result<usize> {
  let range = notify_gc_range(tenant, db, cutoff_bucket);
  let begin = range.begin.as_key().unwrap_or(&[]).to_vec();
  let end = range.end.as_key().unwrap_or(&[]).to_vec();
  let mut cnt = 0;
  let mut cursor = begin;
  loop {
    if !end.is_empty() && cursor >= end {
      break;
    }
    let page = store.scan(&cursor, &end, NOTIFY_SCAN_PAGE).await?;
    let Some((last_key, _)) = page.last() else {
      break;
    };
    let mut next = last_key.clone();
    next.push(0);
    cursor = next;
    cnt += page.len();
    for (key, _) in page {
      store.delete(&key).await?;
    }
  }
  Ok(cnt)
}

/// Garbage-collects notifications whose transaction started before `cutoff_ts`.
pub async fn gc_before_ts(
  store: &mut impl NotifyLogStore,
  tenant: TenantId,
  db: DatabaseId,
  cutoff_ts: u64,
) -> Result<usize> {
  gc_before_bucket(store, tenant, db, notify_bucket(cutoff_ts)).await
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
  /// Builds one frame from the notifying sender's backend PID.
  #[inline]
  pub fn new(sender_pid: u32, notification: Notification) -> Self {
    Self {
      pid: sender_pid,
      notification,
    }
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
  #[inline]
  pub fn drain_pending(&mut self) -> Vec<NotificationFrame> {
    take(&mut self.pending)
  }

  /// Emits buffered frames strictly at `ReadyForQuery('I')`.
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
