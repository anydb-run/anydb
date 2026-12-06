//! Real multiplexed `EventFeedV2` source over the shared TiKV transport.
//!
//! Every store hosting a keyspace region gets one multiplexed stream. Each
//! stream is drained by its own read pump, so an idle store never blocks a
//! store with pending events and cancelling a poll cannot drop a stream.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, GrpcReceiver, GrpcSender, H2Cfg};
use anydb_kv_proto::{cdcpb, kvrpcpb, metapb, path};
use hio::{JoinHandle, sync::Notify, try_spawn_local};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{CdcPollReq, CdcPollResp, CdcSource};
use crate::{
  backend::{GetReq, KvClient, KvIdentity},
  error::{KvError, KvResult},
  real::TiKvClient,
  txn::ReadMode,
};

/// Version advertised to TiKV so it selects the multiplexed feed format.
pub const TICDC_VERSION: &str = "9.0.0";

/// Frames a store read pump may buffer before backpressure pauses the stream.
const EVENT_QUEUE_CAP: usize = 1024;

/// Number of regions requested per PD range scan.
const REGION_SCAN_LIMIT: i32 = 128;

/// One frame handed from a store read pump to the next poll.
enum StoreMsg {
  /// One decoded region event.
  Event(cdcpb::ChangeDataEvent),
  /// The stream of `store_id` ended or failed and must be reopened.
  Closed { store_id: u64 },
}

/// One live `EventFeedV2` stream and the regions registered on it.
struct StoreStream {
  sender: Rc<GrpcSender>,
  region_id_set: HashSet<u64>,
  pump: JoinHandle<()>,
}

impl Drop for StoreStream {
  fn drop(&mut self) {
    // A replaced or deregistered store must not leave its reader running on a
    // stream nobody reads anymore.
    self.pump.cancel();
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
  /// Frames decoded by the store read pumps, shared with every pump.
  event_queue: Rc<RefCell<VecDeque<StoreMsg>>>,
  /// Wakes the poller when a pump pushes a new frame.
  event_notify: Rc<Notify>,
  /// Wakes a pump once the poller made room in `event_queue`.
  event_space: Rc<Notify>,
  /// Frames moved out of `event_queue` but not yet projected.
  pending_li: RefCell<VecDeque<StoreMsg>>,
}

impl GrpcCdcSource {
  /// Wraps one TiKV channel.
  pub fn new(channel: Rc<GrpcChannel>, cluster_id: u64) -> Self {
    Self {
      channel,
      cluster_id,
      kv: None,
      store_stream: RefCell::new(HashMap::new()),
      region_map: RefCell::new(HashMap::new()),
      registry_ready: Cell::new(false),
      request_id: Cell::new(1),
      event_queue: Rc::new(RefCell::new(VecDeque::new())),
      event_notify: Rc::new(Notify::new()),
      event_space: Rc::new(Notify::new()),
      pending_li: RefCell::new(VecDeque::new()),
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

  /// Discovers every keyspace region covered by the observed bounds.
  async fn discover_region_li(&self, req: &CdcPollReq) -> KvResult<Vec<RegionFeed>> {
    let Some(kv) = self.kv.as_ref() else {
      return Ok(Vec::new());
    };
    let Some(pd) = kv.transport().pd() else {
      return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut cursor = req.observed_start.clone();
    while cursor < req.observed_end {
      let region_li = pd
        .scan_region(&cursor, &req.observed_end, REGION_SCAN_LIMIT)
        .await?;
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
        let start_key = lower_bound(&region.start_key, &req.observed_start);
        let end_key = upper_bound(&region.end_key, &req.observed_end);
        last_end = Some(region.end_key.clone());
        if start_key >= end_key {
          continue;
        }
        out.push(RegionFeed {
          region_id: region.id,
          start_key,
          end_key,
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
    Ok(out)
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
    let pump = self.spawn_pump(store_id, receiver)?;
    self.store_stream.borrow_mut().insert(
      store_id,
      StoreStream {
        sender: Rc::new(sender),
        region_id_set: HashSet::new(),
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
  fn spawn_pump(&self, store_id: u64, receiver: GrpcReceiver) -> KvResult<JoinHandle<()>> {
    let queue = Rc::clone(&self.event_queue);
    let notify = Rc::clone(&self.event_notify);
    let space = Rc::clone(&self.event_space);
    try_spawn_local(async move {
      pump_store(store_id, receiver, queue, notify, space).await;
    })
    .map_err(|_| KvError::Cdc("cdc read pump scheduler is unavailable"))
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
    sender.send_msg(&register).await?;
    if let Some(stream) = self.store_stream.borrow_mut().get_mut(&feed.store_id) {
      stream.region_id_set.insert(feed.region_id);
    }
    Ok(())
  }

  /// Registers every discovered region and replaces the previous mapping.
  async fn register_all(&self, req: &CdcPollReq) -> KvResult<()> {
    let feed_li = self.discover_region_li(req).await?;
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
    self.deregister(&feed).await;
    if error.region_not_found.is_some() {
      // The region was merged away; its resolved watermark must not pin GC.
      return Ok(());
    }
    let Some(kv) = self.kv.as_ref() else {
      return Ok(());
    };
    let Some(pd) = kv.transport().pd() else {
      return Ok(());
    };
    let child_li = match pd
      .scan_region(&feed.start_key, &feed.end_key, REGION_SCAN_LIMIT)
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
    for entry in child_li {
      let Some(region) = entry.region else {
        continue;
      };
      let Some(leader) = region_leader(entry.leader, &region) else {
        continue;
      };
      let mut child = RegionFeed {
        region_id: region.id,
        start_key: lower_bound(&region.start_key, &feed.start_key),
        end_key: upper_bound(&region.end_key, &feed.end_key),
        epoch: epoch_of(&region),
        store_id: leader.store_id,
        request_id: 0,
      };
      if child.start_key >= child.end_key {
        continue;
      }
      self.register_region(&mut child, req).await?;
      self.region_map.borrow_mut().insert(child.region_id, child);
    }
    Ok(())
  }

  /// Reconnects one store stream and re-registers every region it hosted.
  async fn reconnect_store(&self, store_id: u64, req: &CdcPollReq) -> KvResult<()> {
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
    // Move every buffered frame into the struct-owned queue, then wait for the
    // first wake-up. The queue never lives behind the receiver, so cancelling
    // this await can neither drop a stream nor a frame already decoded.
    loop {
      {
        let mut queue = self.event_queue.borrow_mut();
        let mut pending = self.pending_li.borrow_mut();
        while let Some(msg) = queue.pop_front() {
          pending.push_back(msg);
        }
      }
      // A paused pump may resume now that its frames moved into the poller.
      self.event_space.notify_waiter_li();
      if !self.pending_li.borrow().is_empty() {
        break;
      }
      self.event_notify.notified().await;
    }
    let mut msg_li = Vec::new();
    {
      let mut pending = self.pending_li.borrow_mut();
      while let Some(msg) = pending.pop_front() {
        msg_li.push(msg);
      }
    }
    let mut row_li = Vec::new();
    let mut resolved_ts = 0_u64;
    let mut region_resolved_li: Vec<(u64, u64)> = Vec::new();
    let mut error_li = Vec::new();
    let mut closed_li = Vec::new();
    let active_set: HashSet<u64> = self.region_map.borrow().keys().copied().collect();
    for msg in msg_li {
      let event = match msg {
        StoreMsg::Closed { store_id } => {
          closed_li.push(store_id);
          continue;
        }
        StoreMsg::Event(event) => event,
      };
      // Region topology is owned by `region_map`; the store id is only needed
      // to reconnect a stream and is already tracked by its pump.
      for region_event in event.event_li {
        let region_active = active_set.contains(&region_event.region_id);
        match region_event.body {
          Some(cdcpb::event::Body::Entries(entry_payload)) => {
            if region_active {
              row_li.extend(entry_payload.entry_li);
            }
          }
          Some(cdcpb::event::Body::ResolvedTs(ts)) => {
            if region_active {
              region_resolved_li.push((region_event.region_id, ts));
            }
          }
          Some(cdcpb::event::Body::Error(error)) => {
            error_li.push((region_event.region_id, error));
          }
          Some(cdcpb::event::Body::LongTxn(_)) | None => {}
        }
      }
      if let Some(resolved) = event.resolved_ts.as_ref() {
        resolved_ts = if resolved_ts == 0 {
          resolved.ts
        } else {
          resolved_ts.min(resolved.ts)
        };
        for region_id in &resolved.region_li {
          if active_set.contains(region_id) {
            region_resolved_li.push((*region_id, resolved.ts));
          }
        }
      }
    }
    for (region_id, error) in error_li {
      if let Err(error) = self.recover_region(region_id, &error, &req).await {
        // A half-registered split must not survive: force a full re-discovery
        // on the next poll so no child range stays unsubscribed.
        self.registry_ready.set(false);
        return Err(error);
      }
    }
    for store_id in closed_li {
      if let Err(error) = self.reconnect_store(store_id, &req).await {
        self.registry_ready.set(false);
        return Err(error);
      }
    }
    let active_region_li: Vec<u64> = self.region_map.borrow().keys().copied().collect();
    Ok(CdcPollResp {
      row_li,
      resolved_ts,
      region_resolved_li,
      active_region_li,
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
async fn pump_store(
  store_id: u64,
  mut receiver: GrpcReceiver,
  queue: Rc<RefCell<VecDeque<StoreMsg>>>,
  notify: Rc<Notify>,
  space: Rc<Notify>,
) {
  loop {
    let msg = match receiver.recv_msg::<cdcpb::ChangeDataEvent>().await {
      Ok(event) => StoreMsg::Event(event),
      Err(_) => StoreMsg::Closed { store_id },
    };
    // The capacity check and the registration below run in one poll, so the
    // poller cannot free a slot unnoticed between them.
    while queue.borrow().len() >= EVENT_QUEUE_CAP {
      space.notified().await;
    }
    let closed = matches!(msg, StoreMsg::Closed { .. });
    queue.borrow_mut().push_back(msg);
    notify.notify_one();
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
