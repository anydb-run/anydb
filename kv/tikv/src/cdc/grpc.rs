//! Real multiplexed `EventFeedV2` source over the shared TiKV transport.
//!
//! Every store hosting a keyspace region gets one multiplexed stream. Each
//! stream is drained by its own read pump, so an idle store never blocks a
//! store with pending events and cancelling a poll cannot drop a stream.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem,
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcReceiver, GrpcSender, H2Cfg, sched::BACKGROUND_GROUP};
use anydb_kv_proto::{cdcpb, kvrpcpb, metapb, path};
use hio::{
  JoinHandle,
  sync::mpsc::{self, Receiver, Sender},
  try_spawn_local_in,
};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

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

/// Number of regions requested per PD range scan.
const REGION_SCAN_LIMIT: i32 = 128;

/// Owns the event receiver while a poll waits and returns it on drop.
///
/// Taking the receiver out of its cell keeps `poll_commit` free of a `RefCell`
/// borrow across an await, and the destructor restores it even when the poll
/// future is cancelled, so a cancelled poll never closes the event channel.
struct RxGuard<'a> {
  slot: &'a RefCell<Option<Receiver<StoreMsg>>>,
  rx: Option<Receiver<StoreMsg>>,
}

impl<'a> RxGuard<'a> {
  fn take(slot: &'a RefCell<Option<Receiver<StoreMsg>>>) -> Self {
    Self {
      slot,
      rx: slot.borrow_mut().take(),
    }
  }

  async fn recv(&mut self) -> Option<StoreMsg> {
    self.rx.as_mut()?.recv().await
  }

  fn try_recv(&mut self) -> Option<StoreMsg> {
    self.rx.as_mut()?.try_recv().ok()
  }
}

impl Drop for RxGuard<'_> {
  fn drop(&mut self) {
    if let Some(rx) = self.rx.take() {
      *self.slot.borrow_mut() = Some(rx);
    }
  }
}

/// One frame handed from a store read pump to the next poll.
enum StoreMsg {
  /// One decoded region event.
  Event(cdcpb::ChangeDataEvent),
  /// The stream `gen_id` of `store_id` ended or failed and must be reopened.
  Closed { store_id: u64, gen_id: u64 },
}

/// One live `EventFeedV2` stream and the regions registered on it.
struct StoreStream {
  sender: Rc<GrpcSender>,
  region_id_set: HashSet<u64>,
  /// Generation that distinguishes this stream from a later replacement.
  gen_id: u64,
  pump: JoinHandle<()>,
}

impl Drop for StoreStream {
  fn drop(&mut self) {
    // A replaced or deregistered store must not leave its reader running on a
    // stream nobody reads anymore.
    self.pump.cancel();
  }
}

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
      request_id: Cell::new(1),
      event_tx,
      event_rx: RefCell::new(Some(event_rx)),
      pending_li: RefCell::new(VecDeque::new()),
      event_row_buf_li: RefCell::new(Vec::new()),
      region_resolved_buf_li: RefCell::new(Vec::new()),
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
  /// share this loop so a large keyspace is never truncated to one page.
  async fn scan_region_li(
    &self,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
  ) -> KvResult<Vec<RegionFeed>> {
    let Some(kv) = self.kv.as_ref() else {
      return Ok(Vec::new());
    };
    let Some(pd) = kv.transport().pd() else {
      return Ok(Vec::new());
    };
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
          continue;
        };
        let Some(leader) = region_leader(entry.leader, &region) else {
          continue;
        };
        let feed_start = lower_bound(&region.start_key, &start_key);
        let feed_end = upper_bound(&region.end_key, &end_key);
        last_end = Some(region.end_key.clone());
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
    let channel = match (store_id, self.kv.as_ref()) {
      (0, _) => Rc::clone(&self.channel),
      (store_id, Some(kv)) => {
        let conn = kv.transport().store_conn(store_id).await?;
        Rc::clone(&conn.channel)
      }
      (_, None) => Rc::clone(&self.channel),
    };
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

  /// Opens the store stream, if needed, and registers `feed` on it.
  async fn register_region(&self, feed: &mut RegionFeed, req: &CdcPollReq) -> KvResult<()> {
    let sender = self.store_sender(feed.store_id).await?;
    let request_id = self.request_id.get();
    self.request_id.set(request_id.saturating_add(1));
    feed.request_id = request_id;
    let register = cdcpb::ChangeDataRequest {
      header: Some(cdcpb::Header {
        cluster_id: self.cluster_id,
        ticdc_version: TICDC_VERSION.to_owned(),
      }),
      region_id: feed.region_id,
      region_epoch: Some(feed.epoch),
      checkpoint_ts: req.checkpoint_ts,
      start_key: feed.start_key.clone(),
      end_key: feed.end_key.clone(),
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
    if let Err(error) = sender.send_msg(&register).await {
      // A stream that cannot register is dead: keeping it cached would make
      // every later poll fail the same way, so reopen it on the next poll.
      self.evict_store_stream(feed.store_id);
      return Err(error.into());
    }
    if let Some(stream) = self.store_stream.borrow_mut().get_mut(&feed.store_id) {
      stream.region_id_set.insert(feed.region_id);
    }
    Ok(())
  }

  /// Registers every discovered region and replaces the previous mapping.
  async fn register_all(&self, req: &CdcPollReq) -> KvResult<()> {
    let feed_li = self
      .scan_region_li(req.observed_start.clone(), req.observed_end.clone())
      .await?;
    if feed_li.is_empty() {
      // Without PD (or with an empty cluster) fall back to one legacy stream
      // registered on the bootstrap channel, which keeps single-endpoint
      // deployments and mocks working.
      let mut feed = RegionFeed {
        region_id: 0,
        start_key: req.observed_start.clone(),
        end_key: req.observed_end.clone(),
        epoch: metapb::RegionEpoch {
          conf_ver: 0,
          version: 0,
        },
        store_id: 0,
        request_id: 0,
      };
      if self.region_map.borrow().is_empty() && self.store_stream.borrow().is_empty() {
        self.register_region(&mut feed, req).await?;
        self.region_map.borrow_mut().insert(0, feed);
      }
      return Ok(());
    }
    let old_li: Vec<RegionFeed> = self
      .region_map
      .borrow_mut()
      .drain()
      .map(|(_, feed)| feed)
      .collect();
    for feed in old_li {
      self.deregister(&feed).await;
    }
    for mut feed in feed_li {
      self.register_region(&mut feed, req).await?;
      self.region_map.borrow_mut().insert(feed.region_id, feed);
    }
    Ok(())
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
    // The feed is gone from the map until its children are registered, so a
    // cancelled rewrite must invalidate the whole registry.
    let mut guard = RegistryGuard::new(&self.registry_ready);
    self.deregister(&feed).await;
    if error.region_not_found.is_some() {
      // The region was merged away; its resolved watermark must not pin GC.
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
        // region: the next poll retries the recovery.
        let _ = self.register_region(&mut feed, req).await;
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

impl GrpcCdcSource {
  /// Decodes one buffered frame into the retained output buffers.
  ///
  /// Every row and watermark is stored on `self` before the first recovery
  /// await, so a cancelled or failed poll can never lose data decoded from a
  /// healthy region.
  async fn ingest_event(
    &self,
    event: cdcpb::ChangeDataEvent,
    active_set: &HashSet<u64>,
    req: &CdcPollReq,
  ) -> KvResult<()> {
    let mut error_li = Vec::new();
    for region_event in event.event_li {
      let region_active = active_set.contains(&region_event.region_id);
      match region_event.body {
        Some(cdcpb::event::Body::Entries(entry_payload)) => {
          if region_active {
            self
              .event_row_buf_li
              .borrow_mut()
              .extend(entry_payload.entry_li);
          }
        }
        Some(cdcpb::event::Body::ResolvedTs(ts)) => {
          if region_active {
            self
              .region_resolved_buf_li
              .borrow_mut()
              .push((region_event.region_id, ts));
          }
        }
        Some(cdcpb::event::Body::Error(error)) => {
          error_li.push((region_event.region_id, error));
        }
        Some(cdcpb::event::Body::LongTxn(_)) | None => {}
      }
    }
    if let Some(resolved) = event.resolved_ts.as_ref() {
      self.note_resolved(resolved.ts);
      let mut region_resolved_li = self.region_resolved_buf_li.borrow_mut();
      for region_id in &resolved.region_li {
        if active_set.contains(region_id) {
          region_resolved_li.push((*region_id, resolved.ts));
        }
      }
    }
    for (region_id, error) in error_li {
      self.recover_region(region_id, &error, req).await?;
    }
    Ok(())
  }

  /// Folds one store watermark into the retained minimum.
  fn note_resolved(&self, ts: u64) {
    let current = self.resolved_buf_ts.get();
    self
      .resolved_buf_ts
      .set(if current == 0 { ts } else { current.min(ts) });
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
      // Drain every frame that arrived while the poller was busy without
      // suspending again, so one poll projects a whole burst.
      while let Some(msg) = rx.try_recv() {
        self.pending_li.borrow_mut().push_back(msg);
      }
    }
    // Frames stay in `pending_li` until they are projected, and every decoded
    // row or watermark lives on `self`, so a cancelled recovery keeps both.
    let active_set: HashSet<u64> = self.region_map.borrow().keys().copied().collect();
    loop {
      let msg = self.pending_li.borrow_mut().pop_front();
      let Some(msg) = msg else {
        break;
      };
      let result = match msg {
        StoreMsg::Event(event) => self.ingest_event(event, &active_set, &req).await,
        StoreMsg::Closed { store_id, gen_id } => self.reconnect_store(store_id, gen_id, &req).await,
      };
      if let Err(error) = result {
        // A half-registered recovery must not survive: force a full
        // re-discovery on the next poll so no range stays unsubscribed.
        self.registry_ready.set(false);
        return Err(error);
      }
    }
    Ok(CdcPollResp {
      row_li: mem::take(&mut *self.event_row_buf_li.borrow_mut()),
      resolved_ts: self.resolved_buf_ts.take(),
      region_resolved_li: mem::take(&mut *self.region_resolved_buf_li.borrow_mut()),
      active_region_li: self.region_map.borrow().keys().copied().collect(),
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

/// Decodes one store stream until it ends, then reports the closed store.
async fn pump_store(store_id: u64, gen_id: u64, mut receiver: GrpcReceiver, tx: Sender<StoreMsg>) {
  loop {
    let msg = match receiver.recv_msg::<cdcpb::ChangeDataEvent>().await {
      Ok(event) => StoreMsg::Event(event),
      Err(_) => StoreMsg::Closed { store_id, gen_id },
    };
    let closed = matches!(msg, StoreMsg::Closed { .. });
    // A full queue parks the pump in FIFO order; the receiver closed when the
    // source is gone, which ends the pump instead of leaving it blocked.
    if tx.send(msg).await.is_err() {
      return;
    }
    if closed {
      return;
    }
  }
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
