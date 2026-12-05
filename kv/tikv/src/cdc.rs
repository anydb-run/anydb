//! TiCDC `EventFeedV2` subscription over one API v2 keyspace.
//!
//! Every row is validated against the keyspace prefix before it is emitted, so
//! another tenant can never leak into this instance. Committed transactions
//! are released in strict `(commit_ts, start_ts)` order once the region
//! resolved watermark passes them.

use std::{
  cell::{Cell, RefCell},
  cmp::Reverse,
  collections::{BTreeMap, BinaryHeap},
  mem::take,
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcReceiver, GrpcSender, H2Cfg};
use anydb_kv_proto::{
  cdcpb::{self, EventRow, OpType},
  kvrpcpb, path,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  backend::{GetReq, KvClient, KvIdentity},
  error::{KvError, KvResult},
  keyspace::KeyspaceCodec,
  real::TiKvClient,
  txn::ReadMode,
};

/// Version advertised to TiKV so it selects the multiplexed feed format.
pub const TICDC_VERSION: &str = "9.0.0";

/// Mutation kind projected by the subscriber.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcOp {
  /// The row did not exist before.
  Insert,
  /// The row existed and was replaced.
  Update,
  /// The row was removed.
  Delete,
}

/// One committed change with the keyspace prefix already stripped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcEvent {
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Commit timestamp.
  pub commit_ts: u64,
  /// Mutation kind.
  pub op: CdcOp,
  /// Logical key.
  pub key: Vec<u8>,
  /// New value, empty for a delete.
  pub value: Vec<u8>,
  /// Previous value when `OldValue` was requested.
  pub old_value: Option<Vec<u8>>,
  /// Transaction source marker.
  pub txn_source: u64,
}

/// One ordered batch of committed changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CdcBatch {
  /// Events ordered by `(commit_ts, start_ts)`.
  pub event_li: Vec<CdcEvent>,
  /// Resolved timestamp reached by this batch.
  pub resolved_ts: u64,
}

/// Request of one feed poll.
#[derive(Debug, Clone)]
pub struct CdcPollReq {
  /// Inclusive MemComparable observed start.
  pub observed_start: Vec<u8>,
  /// Exclusive MemComparable observed end.
  pub observed_end: Vec<u8>,
  /// Last commit timestamp already delivered.
  pub checkpoint_ts: u64,
  /// Whether events written by replication itself are filtered out.
  pub filter_loop: bool,
  /// Whether previous values are requested.
  pub extra_op_old_value: bool,
}

/// Raw response of one feed poll.
#[derive(Debug, Clone, Default)]
pub struct CdcPollResp {
  /// Committed rows in commit order.
  pub row_li: Vec<EventRow>,
  /// Store resolved timestamp.
  pub resolved_ts: u64,
  /// Per-region resolved timestamps.
  pub region_resolved_li: Vec<(u64, u64)>,
}

/// Minimal source of a change feed.
pub trait CdcSource {
  /// Polls committed rows after the checkpoint.
  fn poll_commit(&self, req: CdcPollReq) -> impl Future<Output = KvResult<CdcPollResp>>;

  /// Reads the value of `key` at `ts`, used to recover a missing old value.
  fn read_at(&self, key: Vec<u8>, ts: u64) -> impl Future<Output = Option<Vec<u8>>>;
}

/// Default number of recovered old values kept resident.
pub const OLD_VALUE_CACHE_CAP: usize = 256;

/// One cached old value and its recency tick.
#[derive(Debug, Clone)]
struct OldValueEntry {
  value: Option<Vec<u8>>,
  tick: u64,
}

/// Bounded LRU cache of old values recovered through a snapshot read.
///
/// `OldValue` events normally carry the previous value on the wire, so this
/// cache only serves cold misses where the subscriber asked for `OldValue` but
/// the region payload omitted it. An unbounded cache would grow with every
/// updated key of a long-running subscription.
#[derive(Debug)]
pub struct OldValueCache {
  entry_map: HashMap<(Vec<u8>, u64), OldValueEntry>,
  tick_map: BTreeMap<u64, (Vec<u8>, u64)>,
  clock: u64,
  capacity: usize,
}

impl OldValueCache {
  /// Creates a cache with the default capacity.
  pub fn new() -> Self {
    Self::with_capacity(OLD_VALUE_CACHE_CAP)
  }

  /// Creates a cache holding at most `capacity` values.
  pub fn with_capacity(capacity: usize) -> Self {
    Self {
      entry_map: HashMap::new(),
      tick_map: BTreeMap::new(),
      clock: 0,
      capacity: capacity.max(1),
    }
  }

  /// Looks up one `(key, ts)` pair and marks it as most recently used.
  pub fn get(&mut self, key: &[u8], ts: u64) -> Option<Option<Vec<u8>>> {
    let lookup = (key.to_vec(), ts);
    let (value, tick) = {
      let entry = self.entry_map.get(&lookup)?;
      (entry.value.clone(), entry.tick)
    };
    self.tick_map.remove(&tick);
    self.clock = self.clock.saturating_add(1);
    self.tick_map.insert(self.clock, lookup.clone());
    if let Some(entry) = self.entry_map.get_mut(&lookup) {
      entry.tick = self.clock;
    }
    Some(value)
  }

  /// Stores one value, evicting the least recently used entry when full.
  pub fn insert(&mut self, key: &[u8], ts: u64, value: Option<Vec<u8>>) {
    let lookup = (key.to_vec(), ts);
    if let Some(entry) = self.entry_map.get_mut(&lookup) {
      self.tick_map.remove(&entry.tick);
      self.clock = self.clock.saturating_add(1);
      self.tick_map.insert(self.clock, lookup);
      entry.value = value;
      entry.tick = self.clock;
      return;
    }
    while self.entry_map.len() >= self.capacity {
      let Some((&tick, evicted)) = self.tick_map.iter().next() else {
        break;
      };
      let evicted = evicted.clone();
      self.tick_map.remove(&tick);
      self.entry_map.remove(&evicted);
    }
    self.clock = self.clock.saturating_add(1);
    self.tick_map.insert(self.clock, lookup.clone());
    self.entry_map.insert(
      lookup,
      OldValueEntry {
        value,
        tick: self.clock,
      },
    );
  }

  /// Number of cached values.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry_map.len()
  }

  /// Whether the cache is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_map.is_empty()
  }
}

impl Default for OldValueCache {
  fn default() -> Self {
    Self::new()
  }
}

/// Per-region resolved timestamp watermark.
#[derive(Debug, Default)]
pub struct ResolvedWatermark {
  heap: BinaryHeap<Reverse<(u64, u64)>>,
  latest: HashMap<u64, u64>,
}

impl ResolvedWatermark {
  /// Creates an empty watermark.
  pub fn new() -> Self {
    Self {
      heap: BinaryHeap::new(),
      latest: HashMap::new(),
    }
  }

  /// Records the resolved timestamp of one region.
  pub fn observe(&mut self, region_id: u64, ts: u64) {
    let current = self.latest.get(&region_id).copied().unwrap_or(0);
    if ts <= current {
      return;
    }
    self.latest.insert(region_id, ts);
    self.heap.push(Reverse((ts, region_id)));
  }

  /// Earliest resolved timestamp across every observed region.
  ///
  /// Stale heap entries left behind by a newer observation of the same region
  /// are popped lazily, so the heap cannot stay pinned to an initial value.
  pub fn min_resolved(&mut self) -> Option<u64> {
    while let Some(Reverse((ts, region_id))) = self.heap.peek().copied() {
      if self.latest.get(&region_id).copied() == Some(ts) {
        return Some(ts);
      }
      self.heap.pop();
    }
    None
  }

  /// Number of tracked regions.
  pub fn len(&self) -> usize {
    self.latest.len()
  }

  /// Whether no region was observed.
  pub fn is_empty(&self) -> bool {
    self.latest.is_empty()
  }
}

/// Deduplication key for pending CDC events: `(start_ts, commit_ts, encoded_key)`.
type PendingEventKey = (u64, u64, Vec<u8>);

/// Subscriber for one keyspace.
pub struct CdcClient<S> {
  source: S,
  keyspace: KeyspaceCodec,
  checkpoint_ts: u64,
  filter_loop: bool,
  extra_op_old_value: bool,
  observed_start: Vec<u8>,
  observed_end: Vec<u8>,
  watermark: ResolvedWatermark,
  old_value_cache: OldValueCache,
  pending_li: Vec<CdcEvent>,
  pending_key_set: HashSet<PendingEventKey>,
}

impl<S: CdcSource> CdcClient<S> {
  /// Subscribes to the whole keyspace from `start_ts`.
  pub fn subscribe(
    source: S,
    keyspace: KeyspaceCodec,
    start_ts: u64,
    filter_loop: bool,
    extra_op_old_value: bool,
  ) -> Self {
    let (observed_start, observed_end) = keyspace.mce_bound();
    Self {
      source,
      keyspace,
      checkpoint_ts: start_ts,
      filter_loop,
      extra_op_old_value,
      observed_start,
      observed_end,
      watermark: ResolvedWatermark::new(),
      old_value_cache: OldValueCache::new(),
      pending_li: Vec::new(),
      pending_key_set: HashSet::new(),
    }
  }

  /// Last commit timestamp delivered.
  #[inline]
  pub const fn checkpoint_ts(&self) -> u64 {
    self.checkpoint_ts
  }

  /// Bounded cache serving cold `OldValue` misses.
  #[inline]
  pub const fn old_value_cache(&self) -> &OldValueCache {
    &self.old_value_cache
  }

  /// Rows buffered above the resolved watermark.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.pending_li.len()
  }

  /// Polls one ordered batch of committed events.
  pub async fn poll(&mut self) -> KvResult<CdcBatch> {
    let req = CdcPollReq {
      observed_start: self.observed_start.clone(),
      observed_end: self.observed_end.clone(),
      checkpoint_ts: self.checkpoint_ts,
      filter_loop: self.filter_loop,
      extra_op_old_value: self.extra_op_old_value,
    };
    let resp = self.source.poll_commit(req).await?;
    for (region_id, ts) in resp.region_resolved_li {
      self.watermark.observe(region_id, ts);
    }
    let resolved_ts = match self.watermark.min_resolved() {
      // A source that only reports the per-region watermark leaves the
      // store-level field at zero; zero means unknown, not "release nothing".
      Some(region_ts) if resp.resolved_ts == 0 => region_ts,
      Some(region_ts) => region_ts.min(resp.resolved_ts),
      None => resp.resolved_ts,
    };
    for row in resp.row_li {
      if !row.key.starts_with(self.keyspace.prefix().as_slice()) {
        return Err(KvError::Cdc("event key escaped the configured keyspace"));
      }
      // Only a durable commit carries a value visible to subscribers. A
      // `Prewrite`/`Rollback` row is noise from the region log and must not
      // move the checkpoint, or the later commit record would be skipped.
      let event_type = cdcpb::EventType::try_from(row.r#type).unwrap_or(cdcpb::EventType::Unknown);
      if !matches!(
        event_type,
        cdcpb::EventType::Commit | cdcpb::EventType::Committed
      ) {
        continue;
      }
      if self.filter_loop && row.txn_source & 0xFF != 0 {
        continue;
      }
      // A source only emits rows above `checkpoint_ts`, so keep the watermark
      // bounded by `resolved_ts`; avoid duplicating undelivered rows still
      // sitting in `pending_li` if a poll resumes from `resolved_ts`.
      let key = self.keyspace.strip_key(&row.key)?.to_vec();
      if !self
        .pending_key_set
        .insert((row.start_ts, row.commit_ts, key.clone()))
      {
        continue;
      }
      let (op, old_value) = if row.op_type == OpType::Delete as i32 {
        let old_value = if row.old_value.is_empty() {
          self.old_value_of(&row, true).await
        } else {
          Some(row.old_value.clone())
        };
        (CdcOp::Delete, old_value)
      } else if !row.old_value.is_empty() {
        (CdcOp::Update, Some(row.old_value.clone()))
      } else if self.extra_op_old_value {
        match self.old_value_of(&row, true).await {
          Some(old) => (CdcOp::Update, Some(old)),
          None => (CdcOp::Insert, None),
        }
      } else {
        (CdcOp::Insert, None)
      };
      self.pending_li.push(CdcEvent {
        start_ts: row.start_ts,
        commit_ts: row.commit_ts,
        op,
        key,
        value: row.value,
        old_value,
        txn_source: row.txn_source,
      });
    }
    let mut event_li = Vec::new();
    let mut rest_li = Vec::new();
    for event in take(&mut self.pending_li) {
      if event.commit_ts <= resolved_ts {
        self
          .pending_key_set
          .remove(&(event.start_ts, event.commit_ts, event.key.clone()));
        event_li.push(event);
      } else {
        rest_li.push(event);
      }
    }
    event_li.sort_by_key(|event| (event.commit_ts, event.start_ts));
    self.pending_li = rest_li;
    // Advance only to the store/region resolved watermark so uncommitted or
    // above-watermark events across other regions are never skipped on resume.
    self.checkpoint_ts = self.checkpoint_ts.max(resolved_ts);
    Ok(CdcBatch {
      event_li,
      resolved_ts,
    })
  }

  /// Reads the previous value of one row at `commit_ts - 1`.
  ///
  /// Recovered values are kept in a bounded LRU because a delete-heavy stream
  /// would otherwise re-read the same keys from the snapshot on every poll.
  async fn old_value_of(&mut self, row: &EventRow, missing: bool) -> Option<Vec<u8>> {
    if !missing || !self.extra_op_old_value {
      return None;
    }
    let ts = row.commit_ts.saturating_sub(1);
    if let Some(value) = self.old_value_cache.get(&row.key, ts) {
      return value;
    }
    let value = self.source.read_at(row.key.clone(), ts).await;
    self.old_value_cache.insert(&row.key, ts, value.clone());
    value
  }
}

/// One live `EventFeedV2` stream.
struct CdcStream {
  _sender: GrpcSender,
  receiver: GrpcReceiver,
}

/// Real multiplexed `EventFeedV2` source over one h2c channel.
///
/// The stream is opened once and reused for every poll. A reset connection is
/// re-established from the caller's `checkpoint_ts`, so a subscriber never
/// re-registers, reads one frame and tears the stream down per call.
pub struct GrpcCdcSource {
  channel: Rc<GrpcChannel>,
  cluster_id: u64,
  kv: Option<TiKvClient>,
  stream: RefCell<Option<CdcStream>>,
  request_id: Cell<u64>,
}

impl GrpcCdcSource {
  /// Wraps one TiKV channel.
  pub fn new(channel: Rc<GrpcChannel>, cluster_id: u64) -> Self {
    Self {
      channel,
      cluster_id,
      kv: None,
      stream: RefCell::new(None),
      request_id: Cell::new(1),
    }
  }

  /// HTTP/2 configuration inherited from the wrapped channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.channel.cfg()
  }

  /// Installs the read client used to recover a cold-miss old value.
  pub fn with_kv(mut self, kv: TiKvClient) -> Self {
    self.kv = Some(kv);
    self
  }

  /// Whether a live stream is currently cached.
  #[inline]
  pub fn is_connected(&self) -> bool {
    self.stream.borrow().is_some()
  }

  /// Opens the stream and sends the initial registration.
  async fn connect(&self, req: &CdcPollReq) -> KvResult<CdcStream> {
    let (sender, receiver) = self.channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let request_id = self.request_id.get();
    self.request_id.set(request_id.saturating_add(1));
    let register = cdcpb::ChangeDataRequest {
      header: Some(cdcpb::Header {
        cluster_id: self.cluster_id,
        ticdc_version: TICDC_VERSION.to_owned(),
      }),
      region_id: 0,
      region_epoch: None,
      checkpoint_ts: req.checkpoint_ts,
      start_key: req.observed_start.clone(),
      end_key: req.observed_end.clone(),
      request_id,
      extra_op: if req.extra_op_old_value {
        kvrpcpb::ExtraOp::ReadOldValue as i32
      } else {
        kvrpcpb::ExtraOp::Noop as i32
      },
      kv_api: cdcpb::KvApi::TiDb as i32,
      filter_loop: req.filter_loop,
      request: Some(cdcpb::change_data_request::Request::Register(
        cdcpb::Register {},
      )),
    };
    sender.send_msg(&register).await?;
    Ok(CdcStream {
      _sender: sender,
      receiver,
    })
  }
}

impl CdcSource for GrpcCdcSource {
  async fn poll_commit(&self, req: CdcPollReq) -> KvResult<CdcPollResp> {
    let cached = self.stream.borrow_mut().take();
    let mut stream = match cached {
      Some(stream) => stream,
      None => self.connect(&req).await?,
    };
    let event = match stream.receiver.recv_msg::<cdcpb::ChangeDataEvent>().await {
      Ok(event) => {
        // Cache the still-healthy stream; only the reconnect arm may replace
        // it with a newer one.
        *self.stream.borrow_mut() = Some(stream);
        event
      }
      Err(_) => {
        // The peer closed or reset the stream. Reconnect once from the
        // caller's checkpoint so no committed row is skipped.
        let mut retry = self.connect(&req).await?;
        // Only cache the replacement stream once it actually delivered a
        // frame; a failed reconnect must not be reused.
        let event = retry.receiver.recv_msg::<cdcpb::ChangeDataEvent>().await?;
        *self.stream.borrow_mut() = Some(retry);
        event
      }
    };
    let mut row_li = Vec::new();
    let mut body_resolved_ts = 0_u64;
    let mut region_resolved_li: Vec<(u64, u64)> = event
      .resolved_ts
      .as_ref()
      .map(|resolved| {
        resolved
          .region_li
          .iter()
          .copied()
          .map(|region_id| (region_id, resolved.ts))
          .collect()
      })
      .unwrap_or_default();
    for region_event in event.event_li {
      // The deprecated per-region `ResolvedTs` body carries one region's
      // watermark; feed each observation directly into the per-region heap so
      // two regions take their minimum rather than maximum.
      match region_event.body {
        Some(cdcpb::event::Body::Entries(entry_payload)) => {
          row_li.extend(entry_payload.entry_li);
        }
        Some(cdcpb::event::Body::ResolvedTs(ts)) => {
          body_resolved_ts = if body_resolved_ts == 0 {
            ts
          } else {
            body_resolved_ts.min(ts)
          };
          region_resolved_li.push((region_event.region_id, ts));
        }
        Some(cdcpb::event::Body::LongTxn(_)) | Some(cdcpb::event::Body::Error(_)) | None => {}
      }
    }
    let store_ts = event.resolved_ts.as_ref().map_or(0, |resolved| resolved.ts);
    let resolved_ts = match (store_ts, body_resolved_ts) {
      (0, body) => body,
      (store, 0) => store,
      (store, body) => store.min(body),
    };
    Ok(CdcPollResp {
      row_li,
      resolved_ts,
      region_resolved_li,
    })
  }

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> Option<Vec<u8>> {
    let kv = self.kv.as_ref()?;
    // Event keys carry the keyspace prefix; the read path only sees logical
    // keys, so strip it before issuing the TiKV snapshot read.
    let logical = kv.keyspace().strip_key(&key).ok()?.to_vec();
    let mut value_li = kv
      .get(GetReq {
        key_li: vec![logical],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: Some("internal_cdc".into()),
      })
      .await
      .ok()?;
    value_li.pop().flatten()
  }
}

/// Builds the registration request of a multiplexed feed.
pub fn change_data_request(
  keyspace: &KeyspaceCodec,
  region_id: u64,
  checkpoint_ts: u64,
  filter_loop: bool,
  extra_op_old_value: bool,
  request_id: u64,
) -> cdcpb::ChangeDataRequest {
  let (start_key, end_key) = keyspace.mce_bound();
  cdcpb::ChangeDataRequest {
    header: Some(cdcpb::Header {
      cluster_id: 0,
      ticdc_version: TICDC_VERSION.to_owned(),
    }),
    region_id,
    region_epoch: None,
    checkpoint_ts,
    start_key,
    end_key,
    request_id,
    extra_op: if extra_op_old_value {
      kvrpcpb::ExtraOp::ReadOldValue as i32
    } else {
      kvrpcpb::ExtraOp::Noop as i32
    },
    kv_api: cdcpb::KvApi::TiDb as i32,
    filter_loop,
    request: Some(cdcpb::change_data_request::Request::Register(
      cdcpb::Register {},
    )),
  }
}
