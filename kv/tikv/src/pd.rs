//! PD client, single-core TSO micro-batcher, API v2 safe points and GC helper.

use std::{
  cell::{Cell, RefCell},
  mem::take,
  rc::Rc,
  string::String,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, Tso};
use anydb_grpc::{GrpcChannel, H2Cfg, sched::OLTP_GROUP};
use anydb_kv_proto::{
  keyspacepb::{self, KeyspaceMeta},
  metapb::Store,
  path, pdpb,
};
use hio::{spawn_local_in, sync::oneshot, time::sleep};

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

/// PD API v2 safe points of one keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SafePointV2 {
  /// Keyspace GC safe point.
  pub gc_safe_point: u64,
  /// Minimum registered service safe point.
  pub service_safe_point: u64,
}

impl SafePointV2 {
  /// Earliest point protected by either boundary.
  #[inline]
  pub const fn min(self) -> u64 {
    if self.gc_safe_point < self.service_safe_point {
      self.gc_safe_point
    } else {
      self.service_safe_point
    }
  }

  /// Whether a range dropped at `drop_ts` is no longer visible to any reader.
  #[inline]
  pub const fn allows_destroy(self, drop_ts: u64) -> bool {
    self.min() >= drop_ts
  }
}

/// PD API v2 safe point operations used by the GC coordinator.
pub trait GcPd {
  /// Reads the keyspace GC safe point.
  fn get_gc_safe_point_v2(&self, keyspace_id: u32) -> impl Future<Output = KvResult<u64>>;

  /// Advances the keyspace GC safe point.
  fn update_gc_safe_point_v2(
    &self,
    keyspace_id: u32,
    safe_point: u64,
  ) -> impl Future<Output = KvResult<u64>>;

  /// Registers or removes one service safe point.
  fn update_service_safe_point_v2(
    &self,
    keyspace_id: u32,
    service_id: &[u8],
    safe_point: u64,
    ttl: i64,
  ) -> impl Future<Output = KvResult<u64>>;
}

/// Per-keyspace GC coordinator.
///
/// Only the lease holder registered through `SYS_GC_LEASE` calls this type.
/// Every service identifier is namespaced by keyspace so two instances can
/// never overwrite each other's safe point.
#[derive(Debug, Clone)]
pub struct GcCoordinator {
  keyspace: KeyspaceCodec,
  service_id: Vec<u8>,
}

impl GcCoordinator {
  /// Builds the coordinator and its namespaced service identifier.
  pub fn new(keyspace: &KeyspaceCodec, slot: u16) -> Self {
    Self {
      keyspace: keyspace.clone(),
      service_id: format!("anydb_ks{}_slot_{slot}", keyspace.id().get()).into_bytes(),
    }
  }

  /// Namespaced service identifier.
  #[inline]
  pub fn service_id(&self) -> &[u8] {
    &self.service_id
  }

  /// Validates that `service_id` belongs to `keyspace_id`.
  pub fn validate_service_id(keyspace_id: u32, service_id: &[u8]) -> bool {
    let prefix = format!("anydb_ks{keyspace_id}_");
    service_id.starts_with(prefix.as_bytes())
  }

  /// Advances the service and GC safe points, then reports the effective floor.
  pub async fn advance<P: GcPd>(
    &self,
    pd: &P,
    lease_held: bool,
    candidate: u64,
    ttl: i64,
  ) -> KvResult<SafePointV2> {
    let ks = self.keyspace.id().get();
    if !lease_held {
      return Ok(SafePointV2 {
        gc_safe_point: pd.get_gc_safe_point_v2(ks).await?,
        service_safe_point: 0,
      });
    }
    let service_safe_point = pd
      .update_service_safe_point_v2(ks, &self.service_id, candidate, ttl)
      .await?;
    let gc_safe_point = pd
      .update_gc_safe_point_v2(ks, candidate.min(service_safe_point))
      .await?;
    Ok(SafePointV2 {
      gc_safe_point,
      service_safe_point,
    })
  }

  /// Destroys the eligible ranges once both safe points passed `drop_ts`.
  ///
  /// Every range is guarded by the keyspace choke point and sent to every live
  /// replica store through the backend. An ineligible batch is left untouched.
  pub async fn drain_destroy<B: KvClient>(
    &self,
    backend: &B,
    safe_point: SafePointV2,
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

/// PD member and leader discovery over one h2c channel.
pub struct PdClient {
  channel: GrpcChannel,
  cluster_id: u64,
  leader_addr: String,
  caller_id: String,
}

impl PdClient {
  /// Connects to one PD member and discovers the current leader.
  pub async fn connect(addr: &str, cfg: H2Cfg) -> KvResult<Self> {
    let (host, port) = split_addr(addr)?;
    let channel = GrpcChannel::connect(host, port, cfg).await?;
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
    Ok(Self {
      channel,
      cluster_id,
      leader_addr,
      caller_id: String::from("anydb"),
    })
  }

  /// Wraps an already connected PD channel.
  pub fn with_channel(channel: GrpcChannel, cluster_id: u64, leader_addr: String) -> Self {
    Self {
      channel,
      cluster_id,
      leader_addr,
      caller_id: String::from("anydb"),
    }
  }

  /// HTTP/2 configuration of the PD channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.channel.cfg()
  }

  /// Cluster identifier reported by PD.
  #[inline]
  pub const fn cluster_id(&self) -> u64 {
    self.cluster_id
  }

  /// Address of the current PD leader.
  #[inline]
  pub fn leader_addr(&self) -> &str {
    &self.leader_addr
  }

  /// Loads one keyspace by name.
  pub async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    let req = keyspacepb::LoadKeyspaceRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      name: name.to_owned(),
    };
    let resp: keyspacepb::LoadKeyspaceResponse = self
      .channel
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
      need_buckets: true,
      range_li: vec![pdpb::PdKeyRange {
        start_key: start.to_vec(),
        end_key: end.to_vec(),
      }],
      limit,
      contain_all_key_range: false,
    };
    let resp: pdpb::BatchScanRegionsResponse = self
      .channel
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
      need_buckets: true,
    };
    let resp: pdpb::GetRegionResponse = self
      .channel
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
      buckets: resp.buckets,
    }))
  }

  /// Loads one store by identifier.
  pub async fn get_store(&self, store_id: u64) -> KvResult<Option<Store>> {
    let req = pdpb::GetStoreRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      store_id,
    };
    let resp: pdpb::GetStoreResponse = self
      .channel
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
      exclude_tombstone_stores: true,
    };
    let resp: pdpb::GetAllStoresResponse = self
      .channel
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
      &self.http_base(),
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
  fn http_base(&self) -> String {
    let host = self
      .leader_addr
      .strip_prefix("http://")
      .unwrap_or(&self.leader_addr);
    format!("http://{}", host.trim_end_matches('/'))
  }

  /// Allocates one TSO batch over the bidirectional stream.
  pub async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let (sender, mut receiver) = self.channel.bidi_stream(path::pd::TSO, &[])?;
    let req = pdpb::TsoRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      count,
      dc_location: String::new(),
    };
    sender.send_msg(&req).await?;
    sender.close_send().await?;
    let resp: pdpb::TsoResponse = receiver.recv_msg().await?;
    check_header(resp.header.as_ref())?;
    let ts = resp
      .timestamp
      .ok_or(KvError::RegionError("pd tso response missing timestamp"))?;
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
  async fn get_gc_safe_point_v2(&self, keyspace_id: u32) -> KvResult<u64> {
    let req = pdpb::GetGcSafePointV2Request {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_id,
    };
    let resp: pdpb::GetGcSafePointV2Response = self
      .channel
      .unary(
        path::pd::GET_GC_SAFE_POINT_V2,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.safe_point)
  }

  async fn update_gc_safe_point_v2(&self, keyspace_id: u32, safe_point: u64) -> KvResult<u64> {
    let req = pdpb::UpdateGcSafePointV2Request {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_id,
      safe_point,
    };
    let resp: pdpb::UpdateGcSafePointV2Response = self
      .channel
      .unary(
        path::pd::UPDATE_GC_SAFE_POINT_V2,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.new_safe_point)
  }

  async fn update_service_safe_point_v2(
    &self,
    keyspace_id: u32,
    service_id: &[u8],
    safe_point: u64,
    ttl: i64,
  ) -> KvResult<u64> {
    if !GcCoordinator::validate_service_id(keyspace_id, service_id) {
      return Err(KvError::InvalidKeyspace(
        "service safe point id is not namespaced by keyspace",
      ));
    }
    let req = pdpb::UpdateServiceSafePointV2Request {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_id,
      service_id: service_id.to_vec(),
      safe_point,
      ttl,
    };
    let resp: pdpb::UpdateServiceSafePointV2Response = self
      .channel
      .unary(
        path::pd::UPDATE_SERVICE_SAFE_POINT_V2,
        &req,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    check_header(resp.header.as_ref())?;
    Ok(resp.min_safe_point)
  }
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

/// State shared by every clone of one [`TsoBatcher`].
struct BatchState<S> {
  source: S,
  pending: RefCell<Vec<oneshot::Sender<KvResult<u64>>>>,
  scheduled: Cell<bool>,
  last: Cell<u64>,
}

impl<S: TsoSource> BatchState<S> {
  /// Drains the pending waiters into one PD request.
  async fn flush(&self) {
    let waiter_li = take(&mut *self.pending.borrow_mut());
    self.scheduled.set(false);
    let count = u32::try_from(waiter_li.len()).unwrap_or(u32::MAX);
    if count == 0 {
      return;
    }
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
        scheduled: Cell::new(false),
        last: Cell::new(0),
      }),
    }
  }

  /// Requests one timestamp, coalescing with every concurrent caller.
  pub async fn tso(&self) -> KvResult<u64> {
    let (tx, rx) = oneshot::channel();
    self.state.pending.borrow_mut().push(tx);
    if !self.state.scheduled.replace(true) {
      let state = Rc::clone(&self.state);
      let _task = spawn_local_in(OLTP_GROUP, async move {
        sleep(Duration::from_millis(1)).await;
        state.flush().await;
      });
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
