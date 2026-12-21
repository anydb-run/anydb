//! Real multiplexed `EventFeedV2` source over the shared TiKV transport.
//!
//! Every store hosting a keyspace region gets one multiplexed stream. Each
//! stream is drained by its own read pump, so an idle store never blocks a
//! store with pending events and cancelling a poll cannot drop a stream.

mod ingest;
mod pump;

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcReceiver, GrpcSender, H2Cfg, sched::BACKGROUND_GROUP};
use anydb_kv_proto::{cdcpb, kvrpcpb, metapb, path};
use hio::{
  JoinHandle,
  sync::mpsc::{self, Receiver, Sender},
  try_join, try_spawn_local_in,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use self::pump::{PendingFrame, RxGuard, StoreMsg, StoreStream, pump_store};
use super::{CdcPollReq, CdcPollResp, CdcSource};
use crate::{
  backend::{GetReq, KvClient, KvIdentity},
  error::{KvError, KvResult},
  real::TiKvClient,
  txn::ReadMode,
};

/// Version advertised to TiKV so it selects the multiplexed feed format.
pub(crate) const TICDC_VERSION: &str = "9.0.0";

/// Frames a store read pump may buffer before backpressure pauses the stream.
const EVENT_QUEUE_CAP: usize = 1024;

/// Rows returned by one poll before the frame is retained for the next call.
const EVENT_ROW_BATCH_MAX: usize = 1024;

/// Frames drained from the event channel by one poll.
const EVENT_FRAME_DRAIN_MAX: usize = 64;

/// Region events processed from one store frame before the rest is retained.
const EVENT_REGION_MAX: usize = 4096;

/// Wall-clock bound of one old-value recovery read.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Number of regions requested per PD range scan.
const REGION_SCAN_LIMIT: i32 = 128;

/// Marks the region registry incomplete when a rewrite is cancelled.
///
/// `recover_region` and `reconnect_store` remove or replace registry entries
/// before their awaits; a cancelled rewrite must force a full re-discovery
/// instead of leaving `registry_ready` set over a partial map.
struct RegistryGuard<'a> {
  ready: &'a Cell<bool>,
  armed: bool,
}

impl<'a> RegistryGuard<'a> {
  #[inline]
  fn new(ready: &'a Cell<bool>) -> Self {
    Self { ready, armed: true }
  }

  #[inline]
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl Drop for RegistryGuard<'_> {
  fn drop(&mut self) {
    if self.armed {
      self.ready.set(false);
    }
  }
}

/// One region registered on a store stream.
#[derive(Debug, Clone)]
struct RegionFeed {
  region_id: u64,
  start_key: Vec<u8>,
  end_key: Vec<u8>,
  epoch: metapb::RegionEpoch,
  store_id: u64,
  request_id: u64,
}

/// Real multiplexed `EventFeedV2` source over the shared TiKV transport.
///
/// Every store hosting a keyspace region gets one multiplexed stream, and every
/// `(region_id, region_epoch)` pair is registered on its leader store. A region
/// error re scans the whole retired range so a split registers every child
/// region, and an obsolete region is pruned from the resolved watermark so a
/// merged or split region can never pin it.
pub struct GrpcCdcSource {
  channel: Rc<GrpcChannel>,
  cluster_id: u64,
  kv: Option<TiKvClient>,
  store_stream: RefCell<HashMap<u64, StoreStream>>,
  region_map: RefCell<HashMap<u64, RegionFeed>>,
  /// Whether every discovered region was registered at least once.
  registry_ready: Cell<bool>,
  /// Whether the region topology changed since the last poll.
  ///
  /// Only a changed topology needs the full active list; repeating it on every
  /// poll would make the client rebuild its watermark for the whole cluster.
  topology_dirty: Cell<bool>,
  request_id: Cell<u64>,
  /// Frames decoded by the store read pumps.
  ///
  /// The bounded channel applies backpressure to a pump whose store outruns
  /// the poller and wakes the poller in the same operation, so the pump never
  /// needs its own wake-up pair.
  event_tx: Sender<StoreMsg>,
  /// Consumer side of `event_tx`.
  ///
  /// The receiver is taken out while a poll waits, so no `RefCell` borrow is
  /// held across an await and cancellation returns it through the guard's
  /// destructor.
  event_rx: RefCell<Option<Receiver<StoreMsg>>>,
  /// Frames received but not yet projected.
  pending_li: RefCell<VecDeque<StoreMsg>>,
  /// Decoded rows retained until a poll returns them to the caller.
  event_row_buf_li: RefCell<Vec<cdcpb::EventRow>>,
  /// Per-region resolved watermarks retained with `event_row_buf_li`.
  region_resolved_buf_li: RefCell<Vec<(u64, u64)>>,
  /// Lowest store watermark retained with `event_row_buf_li`.
  resolved_buf_ts: Cell<u64>,
  /// Monotonic generation of the cached store streams.
  stream_gen: Cell<u64>,
}

impl GrpcCdcSource {
  /// Wraps one TiKV channel.
  pub fn new(channel: Rc<GrpcChannel>, cluster_id: u64) -> Self {
    let (event_tx, event_rx) = mpsc::channel(EVENT_QUEUE_CAP);
    Self {
      channel,
      cluster_id,
      kv: None,
      store_stream: RefCell::new(HashMap::new()),
      region_map: RefCell::new(HashMap::new()),
      registry_ready: Cell::new(false),
      topology_dirty: Cell::new(true),
      request_id: Cell::new(1),
      event_tx,
      event_rx: RefCell::new(Some(event_rx)),
      pending_li: RefCell::new(VecDeque::with_capacity(EVENT_FRAME_DRAIN_MAX)),
      event_row_buf_li: RefCell::new(Vec::with_capacity(EVENT_ROW_BATCH_MAX)),
      region_resolved_buf_li: RefCell::new(Vec::with_capacity(EVENT_REGION_MAX)),
      resolved_buf_ts: Cell::new(0),
      stream_gen: Cell::new(0),
    }
  }

  /// HTTP/2 configuration inherited from the wrapped channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.channel.cfg()
  }

  /// Installs the read client used to discover regions and recover old values.
  pub fn with_kv(mut self, kv: TiKvClient) -> Self {
    self.kv = Some(kv);
    self
  }

  /// Whether at least one live stream is currently cached.
  #[inline]
  pub fn is_connected(&self) -> bool {
    !self.store_stream.borrow().is_empty()
  }

  /// Discovers every region overlapped by `[start_key, end_key)`.
  ///
  /// PD caps one response at [`REGION_SCAN_LIMIT`], so the scan advances its
  /// cursor until the whole range is covered. Discovery and split recovery
  /// share this loop so a large keyspace is never truncated to one page. A
  /// region without a leader leaves a hole in the key space that the next page
  /// can never rescan, so it surfaces as a retryable region error until the
  /// election completes.
  async fn scan_region_li(
    &self,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
  ) -> KvResult<Vec<RegionFeed>> {
    let Some(kv) = self.kv.as_ref() else {
      return Ok(Vec::new());
    };
    let pd = kv.transport().pd();
    let mut feed_li = Vec::new();
    let mut cursor = start_key.clone();
    while cursor < end_key {
      let region_li = pd.scan_region(&cursor, &end_key, REGION_SCAN_LIMIT).await?;
      if region_li.is_empty() {
        break;
      }
      let mut last_end = None;
      for entry in region_li {
        let Some(region) = entry.region else {
          return Err(KvError::RegionError(
            "cdc region scan returned an empty entry",
          ));
        };
        // The cursor must advance even for an unusable region, but the range is
        // reported as a hole so the caller retries after the election instead
        // of skipping it forever.
        last_end = Some(region.end_key.clone());
        let Some(leader) = region_leader(entry.leader, &region) else {
          return Err(KvError::RegionError("cdc region has no leader"));
        };
        let feed_start = lower_bound(&region.start_key, &start_key);
        let feed_end = upper_bound(&region.end_key, &end_key);
        if feed_start >= feed_end {
          continue;
        }
        feed_li.push(RegionFeed {
          region_id: region.id,
          start_key: feed_start,
          end_key: feed_end,
          epoch: epoch_of(&region),
          store_id: leader.store_id,
          request_id: 0,
        });
      }
      match last_end {
        Some(next) if next.as_slice() > cursor.as_slice() => cursor = next,
        _ => break,
      }
    }
    Ok(feed_li)
  }

  /// Allocates the generation of one new store stream.
  #[inline]
  fn next_stream_gen(&self) -> u64 {
    let gen_id = self.stream_gen.get().saturating_add(1);
    self.stream_gen.set(gen_id);
    gen_id
  }

  /// Returns the sender of `store_id`, opening one stream and read pump on demand.
  async fn store_sender(&self, store_id: u64) -> KvResult<Rc<GrpcSender>> {
    if let Some(stream) = self.store_stream.borrow().get(&store_id) {
      return Ok(Rc::clone(&stream.sender));
    }
    if store_id == 0 {
      return Err(KvError::Cdc("cdc store id is zero"));
    }
    let kv = self
      .kv
      .as_ref()
      .ok_or(KvError::Cdc("cdc store stream requires a kv client"))?;
    let conn = kv.transport().store_conn(store_id).await?;
    let channel = Rc::clone(&conn.channel);
    let (sender, receiver) = channel.bidi_stream(
      path::cdc::EVENT_FEED_V2,
      &[("features", "stream-multiplexing")],
    )?;
    let gen_id = self.next_stream_gen();
    let pump = self.spawn_pump(store_id, gen_id, receiver)?;
    self.store_stream.borrow_mut().insert(
      store_id,
      StoreStream {
        sender: Rc::new(sender),
        region_id_set: HashSet::new(),
        gen_id,
        pump,
      },
    );
    let sender = self
      .store_stream
      .borrow()
      .get(&store_id)
      .map(|stream| Rc::clone(&stream.sender))
      .ok_or(KvError::Cdc("cdc store stream disappeared"))?;
    Ok(sender)
  }

  /// Starts the read pump that decodes one store stream into the event queue.
  ///
  /// The pump owns the receiver, so a cancelled poll never tears the stream
  /// down and events already decoded stay queued for the next poll.
  fn spawn_pump(
    &self,
    store_id: u64,
    gen_id: u64,
    receiver: GrpcReceiver,
  ) -> KvResult<JoinHandle<()>> {
    let tx = self.event_tx.clone();
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      pump_store(store_id, gen_id, receiver, tx).await;
    })
    .map_err(|_| KvError::Cdc("cdc read pump scheduler is unavailable"))
  }

  /// Drops one cached store stream so the next registration reopens it.
  fn evict_store_stream(&self, store_id: u64) {
    self.store_stream.borrow_mut().remove(&store_id);
  }

  /// Builds the register request of one feed.
  fn register_request(&self, feed: &RegionFeed, req: &CdcPollReq) -> cdcpb::ChangeDataRequest {
    cdcpb::ChangeDataRequest {
      header: Some(cdcpb::Header {
        cluster_id: self.cluster_id,
        ticdc_version: TICDC_VERSION.to_owned(),
      }),
      region_id: feed.region_id,
      region_epoch: Some(feed.epoch),
      checkpoint_ts: req.checkpoint_ts,
      start_key: feed.start_key.clone(),
      end_key: feed.end_key.clone(),
      request_id: feed.request_id,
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
    }
  }

  /// Registers one feed on an already opened store stream.
  async fn register_feed(
    &self,
    sender: &GrpcSender,
    feed: &mut RegionFeed,
    req: &CdcPollReq,
  ) -> KvResult<()> {
    let request_id = self.request_id.get();
    self.request_id.set(request_id.saturating_add(1));
    feed.request_id = request_id;
    let register = self.register_request(feed, req);
    sender.send_msg(&register).await?;
    Ok(())
  }

  /// Opens the store stream, if needed, and registers `feed` on it.
  async fn register_region(&self, feed: &mut RegionFeed, req: &CdcPollReq) -> KvResult<()> {
    let sender = self.store_sender(feed.store_id).await?;
    if let Err(error) = self.register_feed(&sender, feed, req).await {
      // A stream that cannot register is dead: keeping it cached would make
      // every later poll fail the same way, so reopen it on the next poll.
      self.evict_store_stream(feed.store_id);
      return Err(error);
    }
    if let Some(stream) = self.store_stream.borrow_mut().get_mut(&feed.store_id) {
      stream.region_id_set.insert(feed.region_id);
    }
    Ok(())
  }

  /// Registers one store scope of feeds on its single multiplexed stream.
  async fn register_group(&self, feed_li: Vec<RegionFeed>, req: &CdcPollReq) -> KvResult<()> {
    let Some(first) = feed_li.first() else {
      return Ok(());
    };
    let sender = self.store_sender(first.store_id).await?;
    for mut feed in feed_li {
      if let Err(error) = self.register_feed(&sender, &mut feed, req).await {
        self.evict_store_stream(feed.store_id);
        return Err(error);
      }
      if let Some(stream) = self.store_stream.borrow_mut().get_mut(&feed.store_id) {
        stream.region_id_set.insert(feed.region_id);
      }
      self.region_map.borrow_mut().insert(feed.region_id, feed);
    }
    Ok(())
  }

  /// Registers feeds grouped by store, opening two store scopes at a time.
  ///
  /// A million-region keyspace must not dial or register one store after
  /// another, so independent scopes are polled concurrently while one scope
  /// still shares a single stream.
  async fn register_feed_li(&self, feed_li: Vec<RegionFeed>, req: &CdcPollReq) -> KvResult<()> {
    let mut group_li: Vec<Vec<RegionFeed>> = Vec::new();
    let mut pos_map: HashMap<u64, usize> = HashMap::new();
    for feed in feed_li {
      match pos_map.get(&feed.store_id).copied() {
        Some(pos) => {
          if let Some(group) = group_li.get_mut(pos) {
            group.push(feed);
          }
        }
        None => {
          pos_map.insert(feed.store_id, group_li.len());
          group_li.push(vec![feed]);
        }
      }
    }
    while group_li.len() >= 2 {
      let Some(right) = group_li.pop() else {
        break;
      };
      let Some(left) = group_li.pop() else {
        break;
      };
      try_join(
        self.register_group(left, req),
        self.register_group(right, req),
      )
      .await?;
    }
    if let Some(last) = group_li.pop() {
      self.register_group(last, req).await?;
    }
    Ok(())
  }

  /// Registers every discovered region, keeping unchanged registrations.
  ///
  /// A repeated discovery after a partial failure only re-registers regions
  /// whose epoch, bounds or store changed and whose stream lost the
  /// registration, so a large keyspace is never rewritten from scratch.
  async fn register_all(&self, req: &CdcPollReq) -> KvResult<()> {
    let feed_li = self
      .scan_region_li(req.observed_start.clone(), req.observed_end.clone())
      .await?;
    if feed_li.is_empty() {
      // No region covers the observed range: an empty cluster or a range
      // outside the keyspace cannot be streamed by a fabricated single feed.
      return Err(KvError::Cdc(
        "cdc found no region for the observed keyspace range",
      ));
    }
    let old_map: HashMap<u64, RegionFeed> = self.region_map.borrow_mut().drain().collect();
    let mut kept_map: HashMap<u64, RegionFeed> = HashMap::new();
    let mut register_li = Vec::new();
    for feed in feed_li {
      let keep = old_map
        .get(&feed.region_id)
        .is_some_and(|old| same_feed(old, &feed) && self.registration_alive(old));
      if keep {
        if let Some(old) = old_map.get(&feed.region_id) {
          kept_map.insert(feed.region_id, old.clone());
        }
      } else {
        register_li.push(feed);
      }
    }
    let mut changed = !register_li.is_empty();
    for old in old_map.values() {
      if kept_map.contains_key(&old.region_id) {
        continue;
      }
      // A retired or changed registration must leave its stream before the
      // replacement is registered under the same region id.
      changed = true;
      self.deregister(old).await;
    }
    self.region_map.borrow_mut().extend(kept_map);
    if !register_li.is_empty() {
      self.register_feed_li(register_li, req).await?;
    }
    if changed {
      self.topology_dirty.set(true);
    }
    Ok(())
  }

  /// Whether a kept feed is still registered on its live stream.
  fn registration_alive(&self, feed: &RegionFeed) -> bool {
    self
      .store_stream
      .borrow()
      .get(&feed.store_id)
      .is_some_and(|stream| stream.region_id_set.contains(&feed.region_id))
  }

  /// Best-effort deregistration of one region from its store stream.
  async fn deregister(&self, feed: &RegionFeed) {
    let sender = {
      let mut map = self.store_stream.borrow_mut();
      let Some(stream) = map.get_mut(&feed.store_id) else {
        return;
      };
      if !stream.region_id_set.remove(&feed.region_id) {
        return;
      }
      Rc::clone(&stream.sender)
    };
    let request = cdcpb::ChangeDataRequest {
      header: Some(cdcpb::Header {
        cluster_id: self.cluster_id,
        ticdc_version: TICDC_VERSION.to_owned(),
      }),
      region_id: feed.region_id,
      region_epoch: Some(feed.epoch),
      checkpoint_ts: 0,
      start_key: Vec::new(),
      end_key: Vec::new(),
      request_id: feed.request_id,
      extra_op: kvrpcpb::ExtraOp::Noop as i32,
      kv_api: cdcpb::KvApi::TiDb as i32,
      filter_loop: false,
      request: Some(cdcpb::change_data_request::Request::Deregister(
        cdcpb::Deregister {},
      )),
    };
    let _ = sender.send_msg(&request).await;
  }

  /// Re-registers every child region covering the retired range.
  ///
  /// A split or epoch bump replaces one region with several children; looking
  /// up only the old start key would silently drop the right half of the
  /// change stream.
  async fn recover_region(
    &self,
    region_id: u64,
    error: &cdcpb::Error,
    req: &CdcPollReq,
  ) -> KvResult<()> {
    let feed = self.region_map.borrow_mut().remove(&region_id);
    let Some(mut feed) = feed else {
      return Ok(());
    };
    self.topology_dirty.set(true);
    // The feed is gone from the map until its children are registered, so a
    // cancelled rewrite must invalidate the whole registry.
    let mut guard = RegistryGuard::new(&self.registry_ready);
    self.deregister(&feed).await;
    if error.region_not_found.is_some() {
      // The region was merged or migrated: rescan its retired range so the
      // merged successor replaces it instead of leaving the range unobserved.
      let replacement_li = self
        .scan_region_li(feed.start_key.clone(), feed.end_key.clone())
        .await?;
      if replacement_li.is_empty() {
        self.registry_ready.set(false);
        guard.disarm();
        return Err(KvError::Cdc(
          "cdc region vanished and no replacement covers its range",
        ));
      }
      for mut child in replacement_li {
        self.register_region(&mut child, req).await?;
        self.region_map.borrow_mut().insert(child.region_id, child);
      }
      guard.disarm();
      return Ok(());
    }
    let child_li = match self
      .scan_region_li(feed.start_key.clone(), feed.end_key.clone())
      .await
    {
      Ok(child_li) => child_li,
      Err(error) => {
        // Keep serving the old feed so a transient PD failure does not drop the
        // region: the next poll retries the recovery. A failed re-registration
        // invalidates the whole registry instead of publishing a feed whose
        // stream no longer holds it.
        if let Err(register_error) = self.register_region(&mut feed, req).await {
          self.registry_ready.set(false);
          return Err(register_error);
        }
        self.region_map.borrow_mut().insert(feed.region_id, feed);
        return Err(error);
      }
    };
    for mut child in child_li {
      self.register_region(&mut child, req).await?;
      self.region_map.borrow_mut().insert(child.region_id, child);
    }
    guard.disarm();
    Ok(())
  }

  /// Reconnects one store stream and re-registers every region it hosted.
  async fn reconnect_store(&self, store_id: u64, gen_id: u64, req: &CdcPollReq) -> KvResult<()> {
    // A closed frame from a stream that was already replaced must not evict
    // its successor and replay every registration on yet another stream.
    match self
      .store_stream
      .borrow()
      .get(&store_id)
      .map(|stream| stream.gen_id)
    {
      Some(current) if current == gen_id => {}
      _ => return Ok(()),
    }
    let mut guard = RegistryGuard::new(&self.registry_ready);
    self.store_stream.borrow_mut().remove(&store_id);
    self.topology_dirty.set(true);
    let feed_li: Vec<RegionFeed> = self
      .region_map
      .borrow()
      .values()
      .filter(|feed| feed.store_id == store_id)
      .cloned()
      .collect();
    for mut feed in feed_li {
      self.register_region(&mut feed, req).await?;
      self.region_map.borrow_mut().insert(feed.region_id, feed);
    }
    guard.disarm();
    Ok(())
  }
}

impl CdcSource for GrpcCdcSource {
  async fn poll_commit(&self, req: CdcPollReq) -> KvResult<CdcPollResp> {
    // A cancelled registration leaves a partial map behind, so redo the whole
    // discovery until one pass completed instead of trusting a non-empty map.
    if !self.registry_ready.get() || self.region_map.borrow().is_empty() {
      self.register_all(&req).await?;
      self.registry_ready.set(true);
    }
    // Drain every frame the pumps already decoded, waiting for one when the
    // buffer is empty. Frames move straight into the struct-owned queue, so
    // cancelling this await can neither drop a stream nor a received frame.
    if self.pending_li.borrow().is_empty() {
      let mut rx = RxGuard::take(&self.event_rx);
      if let Some(msg) = rx.recv().await {
        self.pending_li.borrow_mut().push_back(msg);
      }
      // Drain a bounded burst without suspending again. A full receiver must
      // not be emptied into an unbounded queue that later overflows the
      // downstream spill buffer.
      let mut drained = 1;
      while drained < EVENT_FRAME_DRAIN_MAX {
        let Some(msg) = rx.try_recv() else {
          break;
        };
        self.pending_li.borrow_mut().push_back(msg);
        drained += 1;
      }
    }
    // Frames stay in `pending_li` until they are projected, and every decoded
    // row or watermark lives on `self`, so a cancelled recovery keeps both.
    while self.event_row_buf_li.borrow().len() < EVENT_ROW_BATCH_MAX {
      let msg = self.pending_li.borrow_mut().pop_front();
      let Some(msg) = msg else {
        break;
      };
      let result = match msg {
        StoreMsg::Event(frame) => self.ingest_event(frame, &req).await,
        StoreMsg::Closed { store_id, gen_id } => self.reconnect_store(store_id, gen_id, &req).await,
      };
      if let Err(error) = result {
        // A half-registered recovery must not survive: force a full
        // re-discovery on the next poll so no range stays unsubscribed.
        self.registry_ready.set(false);
        return Err(error);
      }
    }
    // Only a topology change needs the full active list. An unchanged poll
    // leaves it empty, so the client skips an `O(R log R)` watermark rebuild.
    let active_region_li = if self.topology_dirty.replace(false) {
      self.region_map.borrow().keys().copied().collect()
    } else {
      Vec::new()
    };
    Ok(CdcPollResp {
      row_li: mem::take(&mut *self.event_row_buf_li.borrow_mut()),
      resolved_ts: self.resolved_buf_ts.take(),
      region_resolved_li: mem::take(&mut *self.region_resolved_buf_li.borrow_mut()),
      active_region_li,
    })
  }

  fn supports_server_old_value(&self) -> bool {
    true
  }

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> KvResult<Option<Vec<u8>>> {
    let Some(kv) = self.kv.as_ref() else {
      return Ok(None);
    };
    // Event keys carry the keyspace prefix; the read path only sees logical
    // keys, so strip it before issuing the TiKV snapshot read.
    let logical = kv.keyspace().strip_key(&key)?.to_vec();
    let now = Instant::now();
    let mut value_li = kv
      .get(GetReq {
        key_li: vec![logical],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::new(Some(now + READ_TIMEOUT), None, None),
        now,
        request_source: Some("internal_cdc".into()),
      })
      .await?;
    Ok(value_li.pop().flatten())
  }
}

/// Whether two discoveries describe the same feed.
fn same_feed(left: &RegionFeed, right: &RegionFeed) -> bool {
  left.epoch == right.epoch
    && left.store_id == right.store_id
    && left.start_key == right.start_key
    && left.end_key == right.end_key
}

/// Picks the leader peer, or the first non-witness peer as a fallback.
fn region_leader(leader: Option<metapb::Peer>, region: &metapb::Region) -> Option<metapb::Peer> {
  leader
    .or_else(|| region.peer_li.iter().find(|peer| !peer.is_witness).copied())
    .filter(|peer| peer.store_id != 0)
}

/// Epoch carried by one region, or the initial epoch when PD omitted it.
fn epoch_of(region: &metapb::Region) -> metapb::RegionEpoch {
  region.region_epoch.unwrap_or(metapb::RegionEpoch {
    conf_ver: 0,
    version: 0,
  })
}

/// Clips one MemComparable region bound to the observed lower keyspace bound.
///
/// PD returns MemComparable encoded bounds, and `EventFeedV2` expects the same
/// encoding, so the bytes are compared and forwarded without decoding.
fn lower_bound(raw: &[u8], floor: &[u8]) -> Vec<u8> {
  if raw.is_empty() || raw < floor {
    floor.to_vec()
  } else {
    raw.to_vec()
  }
}

/// Clips one MemComparable region bound to the observed upper keyspace bound.
fn upper_bound(raw: &[u8], ceil: &[u8]) -> Vec<u8> {
  if raw.is_empty() || raw > ceil {
    ceil.to_vec()
  } else {
    raw.to_vec()
  }
}
