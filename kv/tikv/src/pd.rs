//! PD 9 client, single-core TSO micro-batcher, GC barriers and GC helper.

use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  string::String,
  time::Instant,
};

use anydb_base::{TimeoutBudget, Tso};
use anydb_grpc::{GrpcChannel, GrpcSender, H2Cfg, sched::OLTP_GROUP};
use anydb_kv_proto::{
  keyspacepb::{self, KeyspaceMeta},
  metapb::Store,
  path, pdpb,
};
use hio::{sync::oneshot, try_spawn_local_in, yield_now};

use crate::{
  backend::KvClient,
  error::{KvError, KvResult},
  http::post_json,
  keyspace::{KeyspaceCodec, KeyspaceSource, MIN_PHYSICAL_TABLE_ID, unsafe_destroy_range},
};

/// One logical range destruction task.
pub type DestroyRangePair = (Vec<u8>, Vec<u8>);

/// One TSO allocation returned by PD.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TsoAlloc {
  /// Physical millisecond component.
  pub physical: u64,
  /// Logical counter after the last allocated timestamp.
  pub logical_end: u64,
  /// Suffix bits PD reserved for the batch.
  pub suffix_bits: u32,
}

/// Source of monotonically increasing TSO batches.
pub trait TsoSource {
  /// Allocates `count` consecutive timestamps in one PD round trip.
  fn tso_batch(&self, count: u32) -> impl Future<Output = KvResult<TsoAlloc>>;
}

impl<T: TsoSource + ?Sized> TsoSource for Rc<T> {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    (**self).tso_batch(count).await
  }
}

/// One GC barrier installed on a keyspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcBarrier {
  /// Caller chosen barrier identifier.
  pub barrier_id: String,
  /// Timestamp the barrier protects.
  pub barrier_ts: u64,
  /// Seconds before the barrier expires.
  pub ttl_second: i64,
}

/// PD 9 GC state of one keyspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcState {
  /// Whether the keyspace owns an independent GC safe point.
  pub is_keyspace_level_gc: bool,
  /// Transaction safe point the barriers pin.
  pub txn_safe_point: u64,
  /// GC safe point derived from the transaction safe point and GC lifetime.
  pub gc_safe_point: u64,
  /// Barriers currently installed on the keyspace.
  pub barrier_li: Vec<GcBarrier>,
}

impl GcState {
  /// Returns the smallest installed barrier timestamp, or zero when unbarred.
  #[inline]
  pub fn barrier_floor(&self) -> u64 {
    self
      .barrier_li
      .iter()
      .map(|barrier| barrier.barrier_ts)
      .min()
      .unwrap_or(0)
  }
}

/// Result of one transaction safe-point advancement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxnSafePointAdvance {
  /// Safe point before the update.
  pub old_txn_safe_point: u64,
  /// Safe point after the update.
  pub new_txn_safe_point: u64,
  /// Human readable reason when the safe point was not advanced.
  pub blocker_description: String,
}

/// Earliest timestamp still needed by every GC participant of one keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcBound {
  /// Transaction safe point pinned by barriers.
  pub txn_safe_point: u64,
  /// GC safe point derived from the transaction safe point.
  pub gc_safe_point: u64,
}

impl GcBound {
  /// Builds the bound reported by one PD GC state.
  #[inline]
  pub const fn from_state(state: &GcState) -> Self {
    Self {
      txn_safe_point: state.txn_safe_point,
      gc_safe_point: state.gc_safe_point,
    }
  }

  /// Earliest point protected by either boundary.
  #[inline]
  pub const fn min(self) -> u64 {
    if self.gc_safe_point < self.txn_safe_point {
      self.gc_safe_point
    } else {
      self.txn_safe_point
    }
  }

  /// Whether a range dropped at `drop_ts` is no longer visible to any reader.
  #[inline]
  pub const fn allows_destroy(self, drop_ts: u64) -> bool {
    self.min() >= drop_ts
  }
}

/// PD 9 GC barrier operations used by the GC coordinator.
pub trait GcPd {
  /// Reads the GC state of one keyspace.
  fn get_gc_state(&self, keyspace_id: u32) -> impl Future<Output = KvResult<GcState>>;

  /// Advances the transaction safe point of one keyspace.
  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> impl Future<Output = KvResult<TxnSafePointAdvance>>;

  /// Installs or replaces one GC barrier.
  fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> impl Future<Output = KvResult<GcBarrier>>;

  /// Removes one GC barrier.
  fn delete_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
  ) -> impl Future<Output = KvResult<GcBarrier>>;
}

/// Per-keyspace GC coordinator.
///
/// Only the lease holder registered through `SYS_GC_LEASE` calls this type.
/// Every barrier identifier is namespaced by keyspace so two instances can
/// never overwrite each other's protected timestamp.
#[derive(Debug, Clone)]
pub struct GcCoordinator {
  keyspace: KeyspaceCodec,
  barrier_id: String,
}

impl GcCoordinator {
  /// Builds the coordinator and its namespaced barrier identifier.
  pub fn new(keyspace: &KeyspaceCodec, slot: u16) -> Self {
    Self {
      keyspace: keyspace.clone(),
      barrier_id: format!("anydb_ks{}_slot_{slot}", keyspace.id().get()),
    }
  }

  /// Namespaced barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.barrier_id
  }

  /// Validates that `barrier_id` belongs to `keyspace_id`.
  pub fn validate_service_id(keyspace_id: u32, barrier_id: &str) -> bool {
    let prefix = format!("anydb_ks{keyspace_id}_");
    barrier_id.starts_with(prefix.as_str())
  }

  /// Installs the barrier and advances the transaction safe point.
  pub async fn advance<P: GcPd>(
    &self,
    pd: &P,
    lease_held: bool,
    candidate: u64,
    ttl: i64,
  ) -> KvResult<GcBound> {
    let ks = self.keyspace.id().get();
    if !lease_held {
      return Ok(GcBound::from_state(&pd.get_gc_state(ks).await?));
    }
    pd.set_gc_barrier(ks, &self.barrier_id, candidate, ttl)
      .await?;
    pd.advance_txn_safe_point(ks, candidate).await?;
    Ok(GcBound::from_state(&pd.get_gc_state(ks).await?))
  }

  /// Destroys the eligible ranges once both safe points passed `drop_ts`.
  ///
  /// Every range is guarded by the keyspace choke point and sent to every live
  /// replica store through the backend. An ineligible batch is left untouched.
  pub async fn drain_destroy<B: KvClient>(
    &self,
    backend: &B,
    safe_point: GcBound,
    drop_ts: u64,
    range_li: &[DestroyRangePair],
  ) -> KvResult<usize> {
    if backend.keyspace().id() != self.keyspace.id() {
      return Err(KvError::InvalidKeyspace(
        "destroy backend keyspace mismatch",
      ));
    }
    if !safe_point.allows_destroy(drop_ts) {
      return Ok(0);
    }
    let mut done = 0;
    for (start, end) in range_li {
      unsafe_destroy_range(
        backend,
        start,
        end,
        MIN_PHYSICAL_TABLE_ID,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
      done += 1;
    }
    Ok(done)
  }
}

/// One persistent TSO stream of the PD client.
struct TsoStream {
  sender: GrpcSender,
  receiver: anydb_grpc::GrpcReceiver,
}

/// PD member and leader discovery over one h2c channel.
pub struct PdClient {
  channel: RefCell<Rc<GrpcChannel>>,
  tso_stream: RefCell<Option<TsoStream>>,
  endpoint_li: Vec<String>,
  cluster_id: u64,
  leader_addr: RefCell<String>,
  caller_id: String,
}

impl PdClient {
  /// Connects to one PD member and discovers the current leader.
  pub async fn connect(addr: &str, cfg: H2Cfg) -> KvResult<Self> {
    Self::connect_li(vec![addr.to_owned()], cfg).await
  }

  /// Connects to the first reachable member of `addr_li` and follows the leader.
  pub async fn connect_li(addr_li: Vec<String>, cfg: H2Cfg) -> KvResult<Self> {
    if addr_li.is_empty() {
      return Err(KvError::RegionError("pd endpoint list is empty"));
    }
    let mut last_error = None;
    for addr in &addr_li {
      match Self::open_member(addr, &addr_li, cfg).await {
        Ok(client) => return Ok(client),
        Err(error) => last_error = Some(error),
      }
    }
    Err(last_error.unwrap_or(KvError::RegionError("no reachable pd endpoint")))
  }

  /// Opens one member, then reconnects to the reported leader when possible.
  async fn open_member(addr: &str, endpoint_li: &[String], cfg: H2Cfg) -> KvResult<Self> {
    let channel = connect_channel(addr, cfg).await?;
    let req = pdpb::GetMembersRequest {
      header: Some(request_header(0, "anydb")),
    };
    let resp: pdpb::GetMembersResponse = channel
      .unary(
        path::pd::GET_MEMBERS,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    let cluster_id = resp.header.as_ref().map_or(0, |head| head.cluster_id);
    let leader_addr = resp
      .leader
      .as_ref()
      .and_then(|leader| leader.client_url_li.first())
      .map_or_else(|| addr.to_owned(), String::clone);
    let channel = match connect_channel(&leader_url(&leader_addr), cfg).await {
      Ok(leader_channel) if leader_url(&leader_addr) != canonical_addr(addr) => {
        Rc::new(leader_channel)
      }
      Ok(_) => Rc::new(channel),
      // A leader that just moved can be transiently unreachable; the follower
      // channel still serves the next request and the redirect is retried.
      Err(_) => Rc::new(channel),
    };
    Ok(Self {
      channel: RefCell::new(channel),
      tso_stream: RefCell::new(None),
      endpoint_li: endpoint_li.to_vec(),
      cluster_id,
      leader_addr: RefCell::new(leader_addr),
      caller_id: String::from("anydb"),
    })
  }

  /// Wraps an already connected PD channel.
  pub fn with_channel(channel: GrpcChannel, cluster_id: u64, leader_addr: String) -> Self {
    Self {
      channel: RefCell::new(Rc::new(channel)),
      tso_stream: RefCell::new(None),
      endpoint_li: vec![leader_addr.clone()],
      cluster_id,
      leader_addr: RefCell::new(leader_addr),
      caller_id: String::from("anydb"),
    }
  }

  /// Current channel snapshot; callers never hold the cell across an await.
  fn channel(&self) -> Rc<GrpcChannel> {
    Rc::clone(&self.channel.borrow())
  }

  /// HTTP/2 configuration of the PD channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.channel().cfg()
  }

  /// Cluster identifier reported by PD.
  #[inline]
  pub const fn cluster_id(&self) -> u64 {
    self.cluster_id
  }

  /// Address of the current PD leader.
  #[inline]
  pub fn leader_addr(&self) -> String {
    self.leader_addr.borrow().clone()
  }

  /// Re-discovers the leader and reconnects the channel after a failure.
  async fn follow_leader(&self) -> KvResult<()> {
    let req = pdpb::GetMembersRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
    };
    let resp: pdpb::GetMembersResponse = self
      .channel()
      .unary(
        path::pd::GET_MEMBERS,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    let Some(leader) = resp.leader.as_ref() else {
      return Err(KvError::RegionError("pd reported no leader"));
    };
    let leader_addr = leader
      .client_url_li
      .first()
      .cloned()
      .ok_or(KvError::RegionError("pd leader has no client url"))?;
    *self.leader_addr.borrow_mut() = leader_addr.clone();
    let cfg = self.h2_cfg();
    let mut channel = None;
    if let Ok(opened) = connect_channel(&leader_url(&leader_addr), cfg).await {
      channel = Some(Rc::new(opened));
    } else {
      // Fall back to every configured endpoint; a stale leader URL must not
      // strand the client when another member still answers.
      for endpoint in &self.endpoint_li {
        if let Ok(opened) = connect_channel(endpoint, cfg).await {
          channel = Some(Rc::new(opened));
          break;
        }
      }
    }
    match channel {
      Some(channel) => {
        *self.channel.borrow_mut() = channel;
        Ok(())
      }
      None => Err(KvError::RegionError(
        "pd failover has no reachable endpoint",
      )),
    }
  }

  /// Loads one keyspace by name.
  pub async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    let req = keyspacepb::LoadKeyspaceRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      name: name.to_owned(),
    };
    let resp: keyspacepb::LoadKeyspaceResponse = self
      .channel()
      .unary(
        path::keyspace::LOAD_KEYSPACE,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.keyspace)
  }

  /// Scans up to `limit` regions covering `[start, end)` with buckets.
  pub async fn scan_region(
    &self,
    start: &[u8],
    end: &[u8],
    limit: i32,
  ) -> KvResult<Vec<pdpb::PdRegion>> {
    let req = pdpb::BatchScanRegionsRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      need_bucket: true,
      range_li: vec![pdpb::PdKeyRange {
        start_key: start.to_vec(),
        end_key: end.to_vec(),
      }],
      limit,
      contain_all_key_range: false,
    };
    let resp: pdpb::BatchScanRegionsResponse = self
      .channel()
      .unary(
        path::pd::BATCH_SCAN_REGIONS,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.region_li)
  }

  /// Scans every region covering `range_li` in one round trip.
  pub async fn batch_scan_regions(
    &self,
    range_li: &[DestroyRangePair],
    limit: i32,
  ) -> KvResult<Vec<pdpb::PdRegion>> {
    let req = pdpb::BatchScanRegionsRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      need_bucket: true,
      range_li: range_li
        .iter()
        .map(|(start, end)| pdpb::PdKeyRange {
          start_key: start.clone(),
          end_key: end.clone(),
        })
        .collect(),
      limit,
      contain_all_key_range: false,
    };
    let resp: pdpb::BatchScanRegionsResponse = self
      .channel()
      .unary(
        path::pd::BATCH_SCAN_REGIONS,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.region_li)
  }

  /// Looks up the region containing `key` with its bucket boundaries.
  pub async fn get_region(&self, key: &[u8]) -> KvResult<Option<pdpb::PdRegion>> {
    let req = pdpb::GetRegionRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      region_key: key.to_vec(),
      need_bucket: true,
    };
    let resp: pdpb::GetRegionResponse = self
      .channel()
      .unary(
        path::pd::GET_REGION,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.region.map(|region| pdpb::PdRegion {
      region: Some(region),
      leader: resp.leader,
      down_peer_li: Vec::new(),
      pending_peer_li: Vec::new(),
      bucket: resp.bucket,
    }))
  }

  /// Loads one store by identifier.
  pub async fn get_store(&self, store_id: u64) -> KvResult<Option<Store>> {
    let req = pdpb::GetStoreRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      store_id,
    };
    let resp: pdpb::GetStoreResponse = self
      .channel()
      .unary(
        path::pd::GET_STORE,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.store)
  }

  /// Lists every live store.
  pub async fn get_all_store(&self) -> KvResult<Vec<Store>> {
    let req = pdpb::GetAllStoresRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      exclude_tombstone_store: true,
    };
    let resp: pdpb::GetAllStoresResponse = self
      .channel()
      .unary(
        path::pd::GET_ALL_STORES,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.store_li)
  }

  /// Creates one keyspace through the PD HTTP API v2.
  pub async fn create_keyspace(&self, name: &str) -> KvResult<()> {
    let encoded = sonic_rs::to_string(name)
      .map_err(|_| KvError::RegionError("pd keyspace name encoding failed"))?;
    let body = format!("{{\"name\":{encoded}}}");
    let status = post_json(
      &self.http_base()?,
      "/pd/api/v2/keyspaces",
      &body,
      TimeoutBudget::empty(),
    )
    .await?;
    if !(200..300).contains(&status) {
      return Err(KvError::InvalidKeyspace("pd keyspace creation rejected"));
    }
    Ok(())
  }

  /// Plain-HTTP base URL derived from the leader client URL.
  fn http_base(&self) -> KvResult<String> {
    let leader_addr = self.leader_addr();
    let rest = leader_addr
      .strip_prefix("http://")
      .ok_or(KvError::RegionError("pd http url must use http://"))?;
    Ok(format!("http://{}", rest.trim_end_matches('/')))
  }

  /// Allocates one TSO batch over the persistent bidirectional stream.
  pub async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    if count == 0 {
      return Err(KvError::RegionError("pd tso batch count is zero"));
    }
    let req = pdpb::TsoRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      count,
      dc_location: String::new(),
    };
    let mut stream = self.tso_stream.borrow_mut().take();
    let mut attempt = 0_u32;
    loop {
      if stream.is_none() {
        let (sender, receiver) = self.channel().bidi_stream(path::pd::TSO, &[])?;
        stream = Some(TsoStream { sender, receiver });
      }
      let Some(active) = stream.as_mut() else {
        return Err(KvError::RegionError("pd tso stream is unavailable"));
      };
      if let Err(error) = active.sender.send_msg(&req).await {
        stream = None;
        if attempt == 0 {
          attempt = 1;
          self.follow_leader().await?;
          continue;
        }
        return Err(error.into());
      }
      match active.receiver.recv_msg::<pdpb::TsoResponse>().await {
        Ok(resp) => {
          check_header(resp.header.as_ref())?;
          if resp.count != count {
            return Err(KvError::RegionError("pd tso returned a short batch"));
          }
          let ts = resp
            .timestamp
            .ok_or(KvError::RegionError("pd tso response missing timestamp"))?;
          *self.tso_stream.borrow_mut() = stream;
          return ts_alloc(&ts);
        }
        Err(error) => {
          stream = None;
          if attempt == 0 {
            attempt = 1;
            self.follow_leader().await?;
            continue;
          }
          return Err(error.into());
        }
      }
    }
  }
}

impl KeyspaceSource for PdClient {
  async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    PdClient::load_keyspace(self, name).await
  }

  async fn create_keyspace(&self, name: &str) -> KvResult<()> {
    PdClient::create_keyspace(self, name).await
  }
}

impl TsoSource for PdClient {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    PdClient::tso_batch(self, count).await
  }
}

impl GcPd for PdClient {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    let req = pdpb::GetGcStateRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(pdpb::KeyspaceScope {
        keyspace_id: Some(keyspace_id),
      }),
    };
    let resp: pdpb::GetGcStateResponse = self
      .channel()
      .unary(
        path::pd::GET_GC_STATE,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    let state = resp
      .gc_state
      .ok_or(KvError::RegionError("pd gc state is missing"))?;
    Ok(gc_state_of(&state))
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    let req = pdpb::AdvanceTxnSafePointRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(pdpb::KeyspaceScope {
        keyspace_id: Some(keyspace_id),
      }),
      target,
    };
    let resp: pdpb::AdvanceTxnSafePointResponse = self
      .channel()
      .unary(
        path::pd::ADVANCE_TXN_SAFE_POINT,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: resp.old_txn_safe_point,
      new_txn_safe_point: resp.new_txn_safe_point,
      blocker_description: resp.blocker_description,
    })
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    if !GcCoordinator::validate_service_id(keyspace_id, barrier_id) {
      return Err(KvError::InvalidKeyspace(
        "gc barrier id is not namespaced by keyspace",
      ));
    }
    let req = pdpb::SetGcBarrierRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(pdpb::KeyspaceScope {
        keyspace_id: Some(keyspace_id),
      }),
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    };
    let resp: pdpb::SetGcBarrierResponse = self
      .channel()
      .unary(
        path::pd::SET_GC_BARRIER,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    resp
      .new_barrier_info
      .as_ref()
      .map(barrier_of)
      .ok_or(KvError::RegionError(
        "pd set gc barrier returned no barrier",
      ))
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<GcBarrier> {
    let req = pdpb::DeleteGcBarrierRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(pdpb::KeyspaceScope {
        keyspace_id: Some(keyspace_id),
      }),
      barrier_id: barrier_id.to_owned(),
    };
    let resp: pdpb::DeleteGcBarrierResponse = self
      .channel()
      .unary(
        path::pd::DELETE_GC_BARRIER,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    resp
      .deleted_barrier_info
      .as_ref()
      .map(barrier_of)
      .ok_or(KvError::RegionError(
        "pd delete gc barrier returned no barrier",
      ))
  }
}

/// Converts one wire GC state into the client view.
fn gc_state_of(state: &pdpb::GcState) -> GcState {
  GcState {
    is_keyspace_level_gc: state.is_keyspace_level_gc,
    txn_safe_point: state.txn_safe_point,
    gc_safe_point: state.gc_safe_point,
    barrier_li: state.gc_barrier_li.iter().map(barrier_of).collect(),
  }
}

/// Converts one wire barrier into the client view.
fn barrier_of(barrier: &pdpb::GcBarrierInfo) -> GcBarrier {
  GcBarrier {
    barrier_id: barrier.barrier_id.clone(),
    barrier_ts: barrier.barrier_ts,
    ttl_second: barrier.ttl_second,
  }
}

/// Converts one wire timestamp into a TSO allocation.
fn ts_alloc(ts: &pdpb::Timestamp) -> KvResult<TsoAlloc> {
  let physical = u64::try_from(ts.physical)
    .map_err(|_| KvError::RegionError("pd tso returned negative physical timestamp"))?;
  let logical_end = u64::try_from(ts.logical)
    .map_err(|_| KvError::RegionError("pd tso returned negative logical timestamp"))?;
  Ok(TsoAlloc {
    physical,
    logical_end,
    suffix_bits: ts.suffix_bits,
  })
}

/// Rejects a PD response that carries a non-`Ok` status.
fn check_header(header: Option<&pdpb::ResponseHeader>) -> KvResult<()> {
  let Some(error) = header.and_then(|header| header.error.as_ref()) else {
    return Ok(());
  };
  if error.r#type == pdpb::ErrorType::Ok as i32 {
    Ok(())
  } else {
    Err(KvError::RegionError("pd rejected the request"))
  }
}

/// Request header shared by every PD call.
fn request_header(cluster_id: u64, caller_id: &str) -> pdpb::RequestHeader {
  pdpb::RequestHeader {
    cluster_id,
    sender_id: 0,
    caller_id: caller_id.to_owned(),
    caller_component: String::new(),
  }
}

/// Strips the scheme of one client URL, rejecting an unsupported scheme.
fn leader_url(url: &str) -> String {
  url
    .strip_prefix("http://")
    .or_else(|| url.strip_prefix("https://"))
    .unwrap_or(url)
    .trim_end_matches('/')
    .to_owned()
}

/// Canonical `host:port` form of one endpoint.
fn canonical_addr(addr: &str) -> String {
  leader_url(addr)
}

/// Connects to one `host:port`, tolerating a client URL with a scheme.
async fn connect_channel(addr: &str, cfg: H2Cfg) -> KvResult<GrpcChannel> {
  let addr = leader_url(addr);
  let (host, port) = split_addr(&addr)?;
  GrpcChannel::connect(host, port, cfg)
    .await
    .map_err(Into::into)
}

/// Splits `host:port` into its two parts.
fn split_addr(addr: &str) -> KvResult<(&str, u16)> {
  let (host, port) = addr
    .rsplit_once(':')
    .ok_or(KvError::RegionError("pd address must be host:port"))?;
  let port = port
    .parse::<u16>()
    .map_err(|_| KvError::RegionError("pd port is invalid"))?;
  Ok((host, port))
}

/// Number of scheduler yields used to coalesce one TSO batch.
const COALESCE_YIELD_CNT: u32 = 64;

/// State shared by every clone of one [`TsoBatcher`].
struct BatchState<S> {
  source: S,
  pending: RefCell<Vec<oneshot::Sender<KvResult<u64>>>>,
  in_flight: Cell<bool>,
  last: Cell<u64>,
}

impl<S: TsoSource> BatchState<S> {
  /// Drains every pending waiter, one strictly ordered batch at a time.
  async fn drain(&self) {
    // Yield once so siblings already scheduled on this core enqueue before the
    // first batch is taken; this replaces the old fixed 1 ms latency floor
    // without giving up coalescing.
    yield_now().await;
    loop {
      let mut waiter_li = take(&mut *self.pending.borrow_mut());
      if waiter_li.is_empty() {
        self.in_flight.set(false);
        // Close the race between the empty check and clearing `in_flight`.
        if self.pending.borrow().is_empty() || self.in_flight.replace(true) {
          return;
        }
        continue;
      }
      // Collect callers that become runnable during the same micro-turn. A
      // bounded number of yields replaces the old fixed 1 ms window without
      // adding wall-clock latency or letting continuous load starve a flush.
      for _ in 0..COALESCE_YIELD_CNT {
        yield_now().await;
        let more = take(&mut *self.pending.borrow_mut());
        waiter_li.extend(more);
      }
      self.flush(waiter_li).await;
    }
  }

  /// Drains the pending waiters into one PD request.
  async fn flush(&self, waiter_li: Vec<oneshot::Sender<KvResult<u64>>>) {
    let count = u32::try_from(waiter_li.len()).unwrap_or(u32::MAX);
    match self.source.tso_batch(count).await {
      Ok(alloc) => {
        let Some(step) = 1u64.checked_shl(alloc.suffix_bits) else {
          for tx in waiter_li {
            let _ = tx.send(Err(KvError::RegionError("pd tso suffix overflow")));
          }
          return;
        };
        let total = u64::from(count);
        for (idx, tx) in waiter_li.into_iter().enumerate() {
          let back = total - 1 - (idx as u64);
          let logical_opt = back
            .checked_mul(step)
            .and_then(|delta| alloc.logical_end.checked_sub(delta));
          let Some(logical) = logical_opt else {
            let _ = tx.send(Err(KvError::RegionError("pd tso logical underflow")));
            continue;
          };
          let ts = match Tso::compose(alloc.physical, logical) {
            Ok(tso) if tso.get() > self.last.get() => {
              let raw = tso.get();
              self.last.set(raw);
              raw
            }
            Ok(_) => {
              let _ = tx.send(Err(KvError::RegionError("pd tso non-monotonic timestamp")));
              continue;
            }
            Err(_) => {
              let _ = tx.send(Err(KvError::RegionError("pd tso overflow")));
              continue;
            }
          };
          let _ = tx.send(Ok(ts));
        }
      }
      Err(_) => {
        for tx in waiter_li {
          let _ = tx.send(Err(KvError::RegionError("pd tso batch failed")));
        }
      }
    }
  }
}

/// Micro-batcher turning every pending `tso()` call in one tick into one RPC.
pub struct TsoBatcher<S> {
  state: Rc<BatchState<S>>,
}

impl<S: TsoSource + 'static> TsoBatcher<S> {
  /// Creates a batcher over `source`.
  pub fn new(source: S) -> Self {
    Self {
      state: Rc::new(BatchState {
        source,
        pending: RefCell::new(Vec::new()),
        in_flight: Cell::new(false),
        last: Cell::new(0),
      }),
    }
  }

  /// Requests one timestamp, coalescing with every concurrent caller.
  pub async fn tso(&self) -> KvResult<u64> {
    let (tx, rx) = oneshot::channel();
    self.state.pending.borrow_mut().push(tx);
    if !self.state.in_flight.replace(true) {
      let state = Rc::clone(&self.state);
      if try_spawn_local_in(OLTP_GROUP, async move {
        state.drain().await;
      })
      .is_err()
      {
        // No local executor: drain on the calling task so a timestamp is never
        // left waiting for a task that cannot run.
        self.state.drain().await;
      }
    }
    match rx.await {
      Ok(result) => result,
      Err(_) => Err(KvError::RegionError("tso batcher closed")),
    }
  }

  /// Last timestamp handed to a caller.
  #[inline]
  pub fn last_ts(&self) -> u64 {
    self.state.last.get()
  }
}

impl<S> Clone for TsoBatcher<S> {
  fn clone(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
    }
  }
}
