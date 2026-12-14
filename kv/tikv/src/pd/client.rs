//! PD 9 member discovery, keyspace/store/region RPCs and GC barrier calls.

use core::fmt::Write as _;
use std::{
  cell::RefCell,
  rc::Rc,
  string::String,
  time::{Duration, Instant},
};

use anydb_base::{KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, GrpcReceiver, GrpcSender, H2Cfg};
use anydb_kv_proto::{
  keyspacepb::{self, KeyspaceMeta},
  metapb::Store,
  path, pdpb,
};
use hio::time::timeout_at;
use prost::Message;

use super::{
  gc::{GcBarrier, GcCoordinator, GcPd, GcState, TxnSafePointAdvance},
  tso::{TsoAlloc, TsoSource},
};
use crate::{
  error::{
    KEYSPACE_ALREADY_EXISTS_CODE, KEYSPACE_BODY_TOO_LARGE_CODE, KEYSPACE_BODY_TRUNCATED_CODE,
    KEYSPACE_GC_MISMATCH_CODE, KEYSPACE_REJECTED_CODE, KvError, KvResult,
  },
  http::{BodyState, HttpResponse, post_json},
  keyspace::KeyspaceSource,
  transport::parse_addr,
};

/// Deadline applied to one PD RPC or member connection attempt.
const PD_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Number of attempts of one PD RPC before its error is returned.
const PD_RPC_ATTEMPT_CNT: u32 = 2;

/// gRPC error text PD returns when a keyspace does not exist.
const TXT_KEYSPACE_MISSING: &str = "ErrKeyspaceNotFound";
/// REST error text PD returns when a keyspace does not exist.
const TXT_KEYSPACE_MISSING_HTTP: &str = "keyspace does not exist";

/// One persistent TSO stream of the PD client.
struct TsoStream {
  sender: GrpcSender,
  receiver: GrpcReceiver,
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
      .unary(path::pd::GET_MEMBERS, &req, rpc_budget(), Instant::now())
      .await?;
    check_header(resp.header.as_ref())?;
    let cluster_id = resp.header.as_ref().map_or(0, |head| head.cluster_id);
    let leader_addr = leader_address(&resp).unwrap_or_else(|| addr.to_owned());
    let leader_target = leader_url(&leader_addr)?;
    let configured = canonical_addr(addr)?;
    let channel = match connect_channel(&leader_target, cfg).await {
      Ok(leader_channel) if leader_target != configured => Rc::new(leader_channel),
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
    Self::with_shared_channel(Rc::new(channel), cluster_id, leader_addr)
  }

  /// Wraps a channel shared with another single-core client.
  pub fn with_shared_channel(
    channel: Rc<GrpcChannel>,
    cluster_id: u64,
    leader_addr: String,
  ) -> Self {
    Self {
      channel: RefCell::new(channel),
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
  ///
  /// The current channel is tried first. When it can no longer answer
  /// `GET_MEMBERS` (a stale follower or a dead member), every configured
  /// endpoint is probed instead of failing straight away, so a leader move
  /// does not need a client restart.
  async fn follow_leader(&self) -> KvResult<()> {
    // The TSO stream is bound to the old member; a stream opened against a
    // stale follower answers out of order or never answers at all. Drop it so
    // the next `tso_batch` opens a fresh stream on the new leader.
    let _ = self.tso_stream.borrow_mut().take();
    let cfg = self.h2_cfg();
    if let Some((addr, channel)) = self.probe_leader(&self.channel(), cfg).await {
      *self.leader_addr.borrow_mut() = addr;
      *self.channel.borrow_mut() = channel;
      return Ok(());
    }
    for endpoint in &self.endpoint_li {
      let Ok(opened) = connect_channel(endpoint, cfg).await else {
        continue;
      };
      if let Some((addr, channel)) = self.probe_leader(&Rc::new(opened), cfg).await {
        *self.leader_addr.borrow_mut() = addr;
        *self.channel.borrow_mut() = channel;
        return Ok(());
      }
    }
    Err(KvError::RegionError(
      "pd failover has no reachable endpoint",
    ))
  }

  /// Asks one open member for the leader and connects to the reported address.
  async fn probe_leader(
    &self,
    channel: &Rc<GrpcChannel>,
    cfg: H2Cfg,
  ) -> Option<(String, Rc<GrpcChannel>)> {
    let req = pdpb::GetMembersRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
    };
    let resp: pdpb::GetMembersResponse = channel
      .unary(path::pd::GET_MEMBERS, &req, rpc_budget(), Instant::now())
      .await
      .ok()?;
    check_header(resp.header.as_ref()).ok()?;
    let addr = leader_address(&resp)?;
    let target = leader_url(&addr).ok()?;
    let opened = connect_channel(&target, cfg).await.ok()?;
    Some((addr, Rc::new(opened)))
  }

  /// Sends one unary PD request, re-following the leader and retrying once.
  async fn call<Req, Resp>(&self, path: &'static str, req: &Req) -> KvResult<Resp>
  where
    Req: Message,
    Resp: Message + Default + PdResp,
  {
    self
      .call_opt(path, req, false)
      .await?
      .ok_or(KvError::RegionError("pd response missing"))
  }

  /// Sends one unary PD request, optionally mapping a missing entry to `None`.
  ///
  /// A missing keyspace is a normal `LoadKeyspace` outcome in PD 9, so the
  /// caller can create it. Every other rejection still becomes an error.
  async fn call_opt<Req, Resp>(
    &self,
    path: &'static str,
    req: &Req,
    allow_missing: bool,
  ) -> KvResult<Option<Resp>>
  where
    Req: Message,
    Resp: Message + Default + PdResp,
  {
    let mut attempt = 0_u32;
    loop {
      attempt += 1;
      let result = self
        .channel()
        .unary::<Req, Resp>(path, req, rpc_budget(), Instant::now())
        .await;
      let error = match result {
        Ok(resp) => {
          if allow_missing && is_missing_keyspace(resp.header()) {
            return Ok(None);
          }
          match check_header(resp.header()) {
            Ok(()) => return Ok(Some(resp)),
            Err(error) => error,
          }
        }
        Err(error) => KvError::from(error),
      };
      // A deadline is authoritative: another attempt would outlive the budget.
      if attempt >= PD_RPC_ATTEMPT_CNT || error.timeout_kind().is_some() || !is_leader_error(&error)
      {
        return Err(error);
      }
      if self.follow_leader().await.is_err() {
        return Err(error);
      }
    }
  }

  /// Loads one keyspace by name.
  ///
  /// A keyspace that does not exist yet returns `Ok(None)` instead of an error,
  /// so `resolve_keyspace` can honour `auto_create_keyspace`.
  pub async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    let req = keyspacepb::LoadKeyspaceRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      name: name.to_owned(),
    };
    let resp: Option<keyspacepb::LoadKeyspaceResponse> = self
      .call_opt(path::keyspace::LOAD_KEYSPACE, &req, true)
      .await?;
    Ok(resp.and_then(|resp| resp.keyspace))
  }

  /// Scans up to `limit` regions covering `[start, end)` with buckets.
  pub async fn scan_region(
    &self,
    start: &[u8],
    end: &[u8],
    limit: i32,
  ) -> KvResult<Vec<pdpb::PdRegion>> {
    let range = pdpb::PdKeyRange {
      start_key: start.to_vec(),
      end_key: end.to_vec(),
    };
    self.scan_region_li(vec![range], limit, false).await
  }

  /// Scans ordered, disjoint PD ranges in one request.
  pub(crate) async fn scan_region_li(
    &self,
    range_li: Vec<pdpb::PdKeyRange>,
    limit: i32,
    contain_all_key_range: bool,
  ) -> KvResult<Vec<pdpb::PdRegion>> {
    let req = pdpb::BatchScanRegionsRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      need_bucket: true,
      range_li,
      limit,
      contain_all_key_range,
    };
    let resp: pdpb::BatchScanRegionsResponse =
      self.call(path::pd::BATCH_SCAN_REGIONS, &req).await?;
    Ok(resp.region_li)
  }

  /// Looks up the region containing `key` with its bucket boundaries.
  pub async fn get_region(&self, key: &[u8]) -> KvResult<Option<pdpb::PdRegion>> {
    let req = pdpb::GetRegionRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      region_key: key.to_vec(),
      need_bucket: true,
    };
    let resp: pdpb::GetRegionResponse = self.call(path::pd::GET_REGION, &req).await?;
    Ok(resp.region.map(|region| pdpb::PdRegion {
      region: Some(region),
      leader: resp.leader,
      down_peer_li: Vec::new(),
      pending_peer_li: Vec::new(),
      bucket: resp.bucket,
    }))
  }

  /// Looks up the region immediately before `key` with its bucket boundaries.
  ///
  /// A descending scan starting at an exclusive upper bound needs the region
  /// below that boundary. PD resolves it in one RPC, so the lookup costs
  /// O(log regions) on the PD side instead of a bounded client-side walk.
  pub async fn get_prev_region(&self, key: &[u8]) -> KvResult<Option<pdpb::PdRegion>> {
    let req = pdpb::GetRegionRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      region_key: key.to_vec(),
      need_bucket: true,
    };
    let resp: pdpb::GetRegionResponse = self.call(path::pd::GET_PREV_REGION, &req).await?;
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
    let resp: pdpb::GetStoreResponse = self.call(path::pd::GET_STORE, &req).await?;
    Ok(resp.store)
  }

  /// Lists every live store.
  pub async fn get_all_store(&self) -> KvResult<Vec<Store>> {
    let req = pdpb::GetAllStoresRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      exclude_tombstone_store: true,
    };
    let resp: pdpb::GetAllStoresResponse = self.call(path::pd::GET_ALL_STORES, &req).await?;
    Ok(resp.store_li)
  }

  /// Creates one keyspace through the PD HTTP API v2.
  ///
  /// The create call is bounded by the caller's budget instead of running
  /// unbounded, and an already expired budget fails before any socket opens.
  pub async fn create_keyspace(&self, name: &str, budget: TimeoutBudget) -> KvResult<()> {
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(KvError::Timeout(kind));
    }
    let body = format!(
      r#"{{"name":{},"config":{{"gc_management_type":"keyspace_level"}}}}"#,
      escape_json_str(name)
    );
    let response = post_json(&self.http_base()?, "/pd/api/v2/keyspaces", &body, budget).await?;
    if !(200..300).contains(&response.status) {
      return Err(keyspace_create_error(response));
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
    let mut retried = false;
    loop {
      if stream.is_none() {
        let (sender, receiver) = self.channel().bidi_stream(path::pd::TSO, &[])?;
        stream = Some(TsoStream { sender, receiver });
      }
      // A stalled leader must not pin the caller beyond the PD RPC deadline.
      // A timed-out send may have written a partial frame, so the stream is
      // discarded instead of being reused.
      let sent = {
        let Some(active) = stream.as_mut() else {
          return Err(KvError::RegionError("pd tso stream is unavailable"));
        };
        timeout_at(
          Instant::now() + PD_RPC_TIMEOUT,
          active.sender.send_msg(&req),
        )
        .await
      };
      match sent {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
          stream = None;
          if !retried {
            retried = true;
            self.follow_leader().await?;
            continue;
          }
          return Err(error.into());
        }
        Err(_) => {
          return Err(KvError::Timeout(TimeoutKind::Statement));
        }
      }
      let received = {
        let Some(active) = stream.as_mut() else {
          return Err(KvError::RegionError("pd tso stream is unavailable"));
        };
        timeout_at(
          Instant::now() + PD_RPC_TIMEOUT,
          active.receiver.recv_msg::<pdpb::TsoResponse>(),
        )
        .await
      };
      match received {
        Ok(Ok(resp)) => {
          // A follower header error means the stream is bound to the wrong
          // member; re-follow the leader and retry the request once.
          if let Err(error) = check_header(resp.header.as_ref()) {
            stream = None;
            if !retried && is_leader_error(&error) {
              retried = true;
              self.follow_leader().await?;
              continue;
            }
            return Err(error);
          }
          if resp.count != count {
            return Err(KvError::RegionError("pd tso returned a short batch"));
          }
          let ts = resp
            .timestamp
            .ok_or(KvError::RegionError("pd tso response missing timestamp"))?;
          *self.tso_stream.borrow_mut() = stream;
          return ts_alloc(&ts);
        }
        Ok(Err(error)) => {
          stream = None;
          if !retried {
            retried = true;
            self.follow_leader().await?;
            continue;
          }
          return Err(error.into());
        }
        Err(_) => {
          return Err(KvError::Timeout(TimeoutKind::Statement));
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
    let now = Instant::now();
    let budget = TimeoutBudget::new(Some(now + PD_RPC_TIMEOUT), None, None);
    PdClient::create_keyspace(self, name, budget).await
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
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
    };
    let resp: pdpb::GetGcStateResponse = self.call(path::pd::GET_GC_STATE, &req).await?;
    let state = resp
      .gc_state
      .ok_or(KvError::RegionError("pd gc state is missing"))?;
    GcState::from_pd(keyspace_id, state)
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    let req = pdpb::AdvanceTxnSafePointRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      target,
    };
    let resp: pdpb::AdvanceTxnSafePointResponse =
      self.call(path::pd::ADVANCE_TXN_SAFE_POINT, &req).await?;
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
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let req = pdpb::SetGcBarrierRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    };
    let resp: pdpb::SetGcBarrierResponse = self.call(path::pd::SET_GC_BARRIER, &req).await?;
    resp
      .new_barrier_info
      .map(GcBarrier::from)
      .ok_or(KvError::RegionError(
        "pd set gc barrier returned no barrier",
      ))
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let req = pdpb::DeleteGcBarrierRequest {
      header: Some(request_header(self.cluster_id, &self.caller_id)),
      keyspace_scope: Some(keyspace_scope(keyspace_id)?),
      barrier_id: barrier_id.to_owned(),
    };
    let resp: pdpb::DeleteGcBarrierResponse = self.call(path::pd::DELETE_GC_BARRIER, &req).await?;
    // PD omits deleted_barrier_info when a lease expired or a retry won the race.
    if resp.header.is_none() {
      return Err(KvError::RegionError("pd delete gc barrier missing header"));
    }
    Ok(())
  }
}

/// Response type carrying a PD response header.
trait PdResp {
  /// Header of the response, when the message carries one.
  fn header(&self) -> Option<&pdpb::ResponseHeader>;
}

macro_rules! impl_pd_resp {
  ($($ty:ty),* $(,)?) => {
    $(
      impl PdResp for $ty {
        fn header(&self) -> Option<&pdpb::ResponseHeader> {
          self.header.as_ref()
        }
      }
    )*
  };
}

impl_pd_resp!(
  pdpb::GetMembersResponse,
  keyspacepb::LoadKeyspaceResponse,
  pdpb::BatchScanRegionsResponse,
  pdpb::GetRegionResponse,
  pdpb::GetStoreResponse,
  pdpb::GetAllStoresResponse,
  pdpb::GetGcStateResponse,
  pdpb::AdvanceTxnSafePointResponse,
  pdpb::SetGcBarrierResponse,
  pdpb::DeleteGcBarrierResponse,
);

/// Reject out-of-range IDs before PD redirects them to the global GC state.
fn keyspace_scope(keyspace_id: u32) -> KvResult<pdpb::KeyspaceScope> {
  let id = KeyspaceId::new(keyspace_id)
    .map_err(|_| KvError::InvalidKeyspace("gc keyspace id exceeds 24 bits"))?;
  Ok(pdpb::KeyspaceScope {
    keyspace_id: Some(id.get()),
  })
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
    suffix_bit: ts.suffix_bit,
  })
}

/// Classifies one non-2xx keyspace creation response. Only a stable PD code is
/// retained, and a cut or oversized body is distinguished from a rejection.
fn keyspace_create_error(response: HttpResponse) -> KvError {
  let code = match response.body_state {
    BodyState::TooLarge => KEYSPACE_BODY_TOO_LARGE_CODE,
    BodyState::Truncated => KEYSPACE_BODY_TRUNCATED_CODE,
    BodyState::Complete => keyspace_create_code(&response.body),
  };
  KvError::KeyspaceCreateRejected {
    status: response.status,
    code: code.into(),
  }
}

/// Returns the stable code of one complete keyspace creation error body.
fn keyspace_create_code(body: &str) -> &'static str {
  if body.contains(KEYSPACE_GC_MISMATCH_CODE) {
    return KEYSPACE_GC_MISMATCH_CODE;
  }
  if body.contains(KEYSPACE_ALREADY_EXISTS_CODE) || body.contains("already exists") {
    return KEYSPACE_ALREADY_EXISTS_CODE;
  }
  KEYSPACE_REJECTED_CODE
}

/// Whether one PD response reports a keyspace that does not exist.
///
/// PD 9 answers a missing keyspace either with `EntryNotFound` or with a typed
/// error whose text names the gRPC/REST missing-keyspace condition. Only those
/// exact shapes map to `None`; every other rejection stays an error.
fn is_missing_keyspace(header: Option<&pdpb::ResponseHeader>) -> bool {
  let Some(error) = header.and_then(|header| header.error.as_ref()) else {
    return false;
  };
  error.r#type == pdpb::ErrorType::EntryNotFound as i32
    || error.message.contains(TXT_KEYSPACE_MISSING)
    || error.message.contains(TXT_KEYSPACE_MISSING_HTTP)
}

/// Rejects a PD response that carries a non-`Ok` status.
///
/// PD returns business rejections in the response header, including plain
/// `Unknown` ones. A follower redirect is a gRPC status instead, so a header
/// error must keep its original type and message and must never trigger leader
/// rediscovery.
fn check_header(header: Option<&pdpb::ResponseHeader>) -> KvResult<()> {
  let Some(error) = header.and_then(|header| header.error.as_ref()) else {
    return Ok(());
  };
  if error.r#type == pdpb::ErrorType::Ok as i32 {
    return Ok(());
  }
  Err(KvError::PdError {
    error_type: error.r#type,
    message: error.message.clone().into_boxed_str(),
  })
}

/// Whether a failure means the current channel is no longer the PD leader.
fn is_leader_error(error: &KvError) -> bool {
  match error {
    // Connection loss, `UNAVAILABLE` and a closed stream all mean the member
    // this channel talks to can no longer serve the request.
    KvError::Grpc(inner) => inner.is_retryable(),
    _ => false,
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

/// Deadline of one PD RPC issued without a caller budget.
fn rpc_budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + PD_RPC_TIMEOUT), None, None)
}

/// Client URL of the leader carried by one `GET_MEMBERS` response.
fn leader_address(resp: &pdpb::GetMembersResponse) -> Option<String> {
  resp
    .leader
    .as_ref()
    .and_then(|leader| leader.client_url_li.first())
    .cloned()
}

/// Strips the scheme of one plain HTTP client URL.
///
/// PD reports client URLs with a scheme. TLS is not supported by this client,
/// so an `https://` or any other explicit scheme is rejected instead of being
/// silently downgraded to a plaintext TCP connection. A configured bare
/// `host:port` stays valid because it names no scheme at all.
fn leader_url(url: &str) -> KvResult<String> {
  // A configured endpoint may be a bare `host:port`, but an explicit scheme
  // other than plain `http` (notably `https`) must be rejected instead of
  // being downgraded to an unencrypted TCP connection.
  let rest = match url.split_once("://") {
    Some(("http", rest)) => rest,
    Some((..)) => {
      return Err(KvError::RegionError(
        "pd endpoint scheme must be plain http",
      ));
    }
    None => url,
  };
  Ok(rest.trim_end_matches('/').to_owned())
}

/// Canonical `host:port` form of one endpoint.
fn canonical_addr(addr: &str) -> KvResult<String> {
  leader_url(addr)
}

/// Connects to one `host:port`, tolerating a client URL with a scheme.
///
/// Only plain HTTP is accepted: an `https://` or any other explicit scheme is
/// rejected instead of being silently downgraded to unencrypted TCP.
async fn connect_channel(addr: &str, cfg: H2Cfg) -> KvResult<GrpcChannel> {
  if addr
    .split_once("://")
    .is_some_and(|(scheme, _)| scheme != "http")
  {
    return Err(KvError::RegionError(
      "pd endpoint scheme must be plain http",
    ));
  }
  let auth = parse_addr(addr)?;
  let fut = GrpcChannel::connect(auth.host(), auth.port(), cfg);
  match timeout_at(Instant::now() + PD_RPC_TIMEOUT, fut).await {
    Ok(result) => result.map_err(Into::into),
    Err(_) => Err(KvError::Timeout(TimeoutKind::Statement)),
  }
}

/// Escapes one UTF-8 string as a JSON string literal.
///
/// PD API v2 only needs the name field of the keyspace creation request, so a
/// local escaper removes the last dependency on a JSON serializer.
fn escape_json_str(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len() + 2);
  out.push('"');
  for chr in raw.chars() {
    match chr {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      chr if chr < ' ' => {
        let _ = write!(out, "\\u{:04x}", u32::from(chr));
      }
      chr => out.push(chr),
    }
  }
  out.push('"');
  out
}
