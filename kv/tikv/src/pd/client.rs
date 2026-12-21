//! PD 9 member discovery, keyspace/store/region RPCs and GC barrier calls.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  string::String,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv_proto::{
  keyspacepb::{self, KeyspaceMeta},
  metapb::Store,
  path, pdpb, resource_managerpb, tsopb,
};
use hio::{JoinHandle, sync::mpsc, time::try_now_ns, try_spawn_local};
use prost::Message;

use super::{
  client_util::{
    canonical_addr, check_header, connect_channel, escape_json_str, is_leader_error,
    is_missing_keyspace, keyspace_create_error, keyspace_scope, leader_address, leader_url,
    request_header, rpc_budget,
  },
  discovery::{
    get_text, normalize_service_addr, parse_json_string_li, parse_member_addr_li,
    parse_primary_addr,
  },
  gc::{GcBarrier, GcCoordinator, GcPd, GcSafePointAdvance, GcState, TxnSafePointAdvance},
  query_stream::{QueryCandidate, QueryHost, QueryPipe, drive as drive_query},
  resource_group::{is_missing_group_error, is_missing_group_message},
  tso::{TsoAlloc, TsoCfg, TsoGuard, TsoSource},
  tso_stream::{TsoHost, TsoPipe, drive as drive_tso},
};
use crate::{
  error::{KvError, KvResult},
  http::post_json,
  keyspace::{KEYSPACE_CREATE_TIMEOUT, KeyspaceSource},
};

mod gc;
mod inner;

use inner::{ensure_query_driver, http_base_of, member_client_addr_li};

/// Number of attempts of one PD RPC before its error is returned.
const PD_RPC_ATTEMPT_CNT: u32 = 2;

/// Default deadline of one queued QueryRegion call.
pub(super) const QUERY_RPC_TIMEOUT: Duration = Duration::from_secs(5);

/// Cooldown window of one failed router endpoint.
const QUERY_ROUTER_COOLDOWN_NS: u64 = 5_000_000_000;

/// Resident driver handle of the QueryRegion pipeline.
struct QueryGuard {
  task: RefCell<Option<JoinHandle<()>>>,
}

impl QueryGuard {
  fn new() -> Self {
    Self {
      task: RefCell::new(None),
    }
  }

  fn started(&self) -> bool {
    self.task.borrow().is_some()
  }

  fn install(&self, handle: JoinHandle<()>) {
    *self.task.borrow_mut() = Some(handle);
  }
}

impl Drop for QueryGuard {
  fn drop(&mut self) {
    if let Some(task) = self.task.get_mut().take() {
      task.cancel();
    }
  }
}

/// Shared state of one PD client.
struct PdInner {
  channel: RefCell<Rc<GrpcChannel>>,
  endpoint_li: Vec<String>,
  cluster_id: u64,
  leader_addr: RefCell<String>,
  caller_id: String,
  service_mode: Cell<i32>,
  keyspace_id: Cell<Option<u32>>,
  keyspace_group_id: Cell<u32>,
  router_ep: RefCell<Vec<QueryCandidate>>,
  router_fail_until_li: RefCell<Vec<(String, u64)>>,
  router_cursor: Cell<usize>,
  pd_ep: RefCell<Vec<QueryCandidate>>,
  tso_channel: RefCell<Rc<GrpcChannel>>,
  tso_addr_li: RefCell<Vec<String>>,
  tso_cursor: Cell<usize>,
  tso_pipe: Rc<TsoPipe>,
  tso_guard: TsoGuard,
  query_pipe: Rc<QueryPipe>,
  query_guard: QueryGuard,
}

impl TsoHost for PdInner {
  fn tso_channel(&self) -> Rc<GrpcChannel> {
    if self.service_mode.get() == pdpb::ServiceMode::ApiSvcMode as i32 {
      Rc::clone(&self.tso_channel.borrow())
    } else {
      self.channel()
    }
  }

  async fn tso_follow_leader(&self) -> KvResult<()> {
    if self.service_mode.get() == pdpb::ServiceMode::ApiSvcMode as i32 {
      self.refresh_tso_primary().await
    } else {
      self.follow_leader().await
    }
  }
}

impl QueryHost for PdInner {
  fn query_candidate_li(&self) -> Vec<QueryCandidate> {
    if self.service_mode.get() == pdpb::ServiceMode::ApiSvcMode as i32 {
      let now = try_now_ns().unwrap_or(0);
      let mut fail_li = self.router_fail_until_li.borrow_mut();
      fail_li.retain(|(_, until)| *until > now);
      let router_ep = self.router_ep.borrow();
      let healthy_li: Vec<QueryCandidate> = router_ep
        .iter()
        .filter(|candidate| !fail_li.iter().any(|(addr, _)| addr == &candidate.addr))
        .cloned()
        .collect();
      if healthy_li.is_empty() { router_ep.clone() } else { healthy_li }
    } else {
      // Single-node PD mode must only query the elected leader; followers do
      // not run RegionSyncer and would answer RegionNotFound forever.
      self.pd_ep.borrow().iter().take(1).cloned().collect()
    }
  }

  fn query_mark_failure(&self, candidate: &QueryCandidate) {
    if self.service_mode.get() != pdpb::ServiceMode::ApiSvcMode as i32 {
      return;
    }
    let until = try_now_ns().unwrap_or(0).saturating_add(QUERY_ROUTER_COOLDOWN_NS);
    let mut fail_li = self.router_fail_until_li.borrow_mut();
    fail_li.retain(|(addr, _)| addr != &candidate.addr);
    fail_li.push((candidate.addr.clone(), until));
  }

  async fn query_refresh(&self) -> KvResult<()> {
    self.refresh_query_candidates().await
  }
}
/// PD member and leader discovery over one h2c channel.
pub struct PdClient {
  inner: Rc<PdInner>,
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
    let info_req = pdpb::GetClusterInfoRequest {
      header: Some(pdpb::ResponseHeader {
        cluster_id: 0,
        error: None,
      }),
    };
    let info: pdpb::GetClusterInfoResponse = channel
      .unary(
        path::pd::GET_CLUSTER_INFO,
        &info_req,
        rpc_budget(),
        Instant::now(),
      )
      .await?;
    check_header(info.header.as_ref())?;
    let info_cluster_id = info.header.as_ref().map_or(0, |head| head.cluster_id);
    let service_mode = info
      .service_mode_li
      .first()
      .copied()
      .unwrap_or(pdpb::ServiceMode::PdSvcMode as i32);
    let req = pdpb::GetMembersRequest {
      header: Some(request_header(info_cluster_id, "anydb")),
    };
    let resp: pdpb::GetMembersResponse = channel
      .unary(path::pd::GET_MEMBERS, &req, rpc_budget(), Instant::now())
      .await?;
    check_header(resp.header.as_ref())?;
    let cluster_id = resp
      .header
      .as_ref()
      .map_or(info_cluster_id, |head| head.cluster_id);
    let member_addr_li = member_client_addr_li(&resp);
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
    let client = Self::from_parts(
      channel,
      endpoint_li.to_vec(),
      cluster_id,
      leader_addr,
      TsoCfg::default(),
    );
    client.inner.service_mode.set(service_mode);
    if service_mode == pdpb::ServiceMode::ApiSvcMode as i32 {
      client.inner.keyspace_id.set(Some(0));
      let tso_addr_li = info
        .tso_url_li
        .iter()
        .filter_map(|raw| normalize_service_addr(raw))
        .collect();
      *client.inner.tso_addr_li.borrow_mut() = tso_addr_li;
      client.inner.refresh_router_candidates().await?;
      client.inner.refresh_tso_primary().await?;
    } else {
      let leader_channel = client.channel();
      client
        .inner
        .set_pd_candidates(&client.leader_addr(), &leader_channel, member_addr_li, cfg)
        .await;
    }
    Ok(client)
  }

  /// Assembles one client from its shared state.
  fn from_parts(
    channel: Rc<GrpcChannel>,
    endpoint_li: Vec<String>,
    cluster_id: u64,
    leader_addr: String,
    tso_cfg: TsoCfg,
  ) -> Self {
    let leader_norm = leader_url(&leader_addr).unwrap_or_else(|_| leader_addr.clone());
    Self {
      inner: Rc::new(PdInner {
        channel: RefCell::new(Rc::clone(&channel)),
        endpoint_li,
        cluster_id,
        leader_addr: RefCell::new(leader_addr),
        caller_id: String::from("anydb"),
        service_mode: Cell::new(pdpb::ServiceMode::PdSvcMode as i32),
        keyspace_id: Cell::new(None),
        keyspace_group_id: Cell::new(0),
        router_ep: RefCell::new(Vec::new()),
        router_fail_until_li: RefCell::new(Vec::new()),
        router_cursor: Cell::new(0),
        pd_ep: RefCell::new(vec![QueryCandidate {
          addr: leader_norm,
          channel: Rc::clone(&channel),
          path: path::pd::QUERY_REGION,
        }]),
        tso_channel: RefCell::new(channel),
        tso_addr_li: RefCell::new(Vec::new()),
        tso_cursor: Cell::new(0),
        tso_pipe: TsoPipe::new(tso_cfg),
        tso_guard: TsoGuard::new(),
        query_pipe: QueryPipe::new(),
        query_guard: QueryGuard::new(),
      }),
    }
  }

  /// Wraps an already connected PD channel.
  pub fn with_channel(channel: GrpcChannel, cluster_id: u64, leader_addr: String) -> Self {
    Self::with_shared_channel(Rc::new(channel), cluster_id, leader_addr)
  }

  /// Builds one API-service client with an explicit router candidate pool.
  #[doc(hidden)]
  pub async fn with_router_pool_for_test(
    channel: GrpcChannel, cluster_id: u64, leader_addr: String, router_addr_li: Vec<String>,
  ) -> KvResult<Self> {
    let client = Self::with_channel(channel, cluster_id, leader_addr);
    client.inner.service_mode.set(pdpb::ServiceMode::ApiSvcMode as i32);
    let cfg = client.h2_cfg();
    let mut candidate_li = Vec::with_capacity(router_addr_li.len());
    for addr in router_addr_li {
      let router_channel = connect_channel(&addr, cfg).await?;
      candidate_li.push(QueryCandidate { addr, channel: Rc::new(router_channel), path: path::router::QUERY_REGION });
    }
    *client.inner.router_ep.borrow_mut() = candidate_li;
    Ok(client)
  }

  /// Wraps a channel shared with another single-core client.
  pub fn with_shared_channel(
    channel: Rc<GrpcChannel>,
    cluster_id: u64,
    leader_addr: String,
  ) -> Self {
    let endpoint_li = vec![leader_addr.clone()];
    Self::from_parts(
      channel,
      endpoint_li,
      cluster_id,
      leader_addr,
      TsoCfg::default(),
    )
  }

  /// Current channel snapshot; callers never hold the cell across an await.
  fn channel(&self) -> Rc<GrpcChannel> {
    self.inner.channel()
  }

  /// HTTP/2 configuration of the PD channel.
  #[inline]
  pub fn h2_cfg(&self) -> H2Cfg {
    self.channel().cfg()
  }

  /// Cluster identifier reported by PD.
  #[inline]
  pub fn cluster_id(&self) -> u64 {
    self.inner.cluster_id
  }

  /// Service mode reported by the PD cluster.
  #[inline]
  pub fn service_mode(&self) -> pdpb::ServiceMode {
    match self.inner.service_mode.get() {
      value if value == pdpb::ServiceMode::ApiSvcMode as i32 => pdpb::ServiceMode::ApiSvcMode,
      value if value == pdpb::ServiceMode::PdSvcMode as i32 => pdpb::ServiceMode::PdSvcMode,
      _ => pdpb::ServiceMode::UnknownSvcMode,
    }
  }

  /// Binds the keyspace used by microservice discovery and TSO group lookup.
  pub fn set_keyspace_id(&self, keyspace_id: u32) {
    self.inner.keyspace_id.set(Some(keyspace_id));
    let group_id = self.inner.keyspace_group_id.get();
    self.inner.tso_pipe.set_api_mode(
      self.service_mode() == pdpb::ServiceMode::ApiSvcMode,
      Some(keyspace_id),
      group_id,
    );
  }

  /// Refreshes the keyspace group TSO primary for microservice mode.
  pub async fn refresh_tso_primary(&self) -> KvResult<()> {
    self.inner.refresh_tso_primary().await
  }

  /// Address of the current PD leader.
  #[inline]
  pub fn leader_addr(&self) -> String {
    self.inner.leader_addr.borrow().clone()
  }

  /// Current TSO pipeline configuration.
  #[inline]
  pub fn tso_cfg(&self) -> TsoCfg {
    self.inner.tso_pipe.cfg()
  }

  /// Replaces the TSO pipeline configuration used by subsequent calls.
  #[inline]
  pub fn set_tso_cfg(&self, cfg: TsoCfg) {
    self.inner.tso_pipe.set_cfg(cfg);
  }

  /// Consuming builder variant of [`Self::set_tso_cfg`].
  #[inline]
  pub fn with_tso_cfg(self, cfg: TsoCfg) -> Self {
    self.set_tso_cfg(cfg);
    self
  }

  /// Request header shared by every PD call.
  #[inline]
  fn header(&self) -> pdpb::RequestHeader {
    self.inner.header()
  }

  /// Re-discovers the leader and reconnects the channel after a failure.
  ///
  /// The current channel is tried first. When it can no longer answer
  /// `GET_MEMBERS` (a stale follower or a dead member), every configured
  /// endpoint is probed instead of failing straight away, so a leader move
  /// does not need a client restart.
  async fn follow_leader(&self) -> KvResult<()> {
    self.inner.follow_leader().await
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

  /// Sends one unary request to the router microservice pool, refreshing once.
  async fn call_router<Req, Resp>(&self, path: &'static str, req: &Req) -> KvResult<Resp>
  where
    Req: Message,
    Resp: Message + Default + PdResp,
  {
    let mut attempt = 0_u32;
    loop {
      attempt += 1;
      let candidate_li = self.inner.router_ep.borrow().clone();
      let result = if let Some(candidate) =
        candidate_li.get(self.inner.router_cursor.get() % candidate_li.len().max(1))
      {
        self
          .inner
          .router_cursor
          .set(self.inner.router_cursor.get().wrapping_add(1));
        candidate
          .channel
          .unary::<Req, Resp>(path, req, rpc_budget(), Instant::now())
          .await
          .map_err(KvError::from)
      } else {
        Err(KvError::RegionError("no router microservice endpoint"))
      };
      let error = match result {
        Ok(resp) => match check_header(resp.header()) {
          Ok(()) => return Ok(resp),
          Err(error) => error,
        },
        Err(error) => error,
      };
      if attempt >= PD_RPC_ATTEMPT_CNT || error.timeout_kind().is_some() {
        return Err(error);
      }
      self.inner.refresh_router_candidates().await?;
    }
  }

  /// Loads one keyspace by name.
  ///
  /// A keyspace that does not exist yet returns `Ok(None)` instead of an error,
  /// so `resolve_keyspace` can honour `auto_create_keyspace`.
  pub async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    let req = keyspacepb::LoadKeyspaceRequest {
      header: Some(self.header()),
      name: name.to_owned(),
    };
    let resp: Option<keyspacepb::LoadKeyspaceResponse> = self
      .call_opt(path::keyspace::LOAD_KEYSPACE, &req, true)
      .await?;
    Ok(resp.and_then(|resp| resp.keyspace))
  }

  /// Reports whether PD has a resource group called `name`.
  ///
  /// A missing group is a normal configuration outcome and returns `Ok(false)`,
  /// while an unreachable PD or any other rejection stays an error. Callers
  /// must treat `false` as a startup configuration failure instead of falling
  /// back to the shared `default` group.
  pub async fn resource_group_exists(&self, name: &str) -> KvResult<bool> {
    let name = name.trim();
    if name.is_empty() {
      return Err(KvError::RegionError("pd resource group name is empty"));
    }
    let req = resource_managerpb::GetResourceGroupRequest {
      resource_group_name: name.to_owned(),
      with_ru_stats: false,
      keyspace_id: None,
    };
    let resp: resource_managerpb::GetResourceGroupResponse = match self
      .call(path::resource_manager::GET_RESOURCE_GROUP, &req)
      .await
    {
      Ok(resp) => resp,
      Err(error) if is_missing_group_error(&error) => return Ok(false),
      Err(error) => return Err(error),
    };
    if let Some(error) = resp.error.as_ref() {
      if is_missing_group_message(&error.message) {
        return Ok(false);
      }
      return Err(KvError::PdError {
        error_type: pdpb::ErrorType::Unknown as i32,
        message: error.message.clone().into_boxed_str(),
      });
    }
    Ok(resp.group.is_some())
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
      header: Some(self.header()),
      need_bucket: true,
      range_li,
      limit,
      contain_all_key_range,
    };
    let resp: pdpb::BatchScanRegionsResponse =
      if self.service_mode() == pdpb::ServiceMode::ApiSvcMode {
        self
          .call_router(path::router::BATCH_SCAN_REGIONS, &req)
          .await?
      } else {
        self.call(path::pd::BATCH_SCAN_REGIONS, &req).await?
      };
    Ok(resp.region_li)
  }

  /// Sends one `QueryRegion` lookup over the shared bidirectional stream.
  pub async fn query_region(
    &self,
    req: pdpb::QueryRegionRequest,
  ) -> KvResult<pdpb::QueryRegionResponse> {
    self.query_region_with(req, rpc_budget()).await
  }

  /// Sends one `QueryRegion` lookup bounded by `budget`.
  pub async fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    budget: TimeoutBudget,
  ) -> KvResult<pdpb::QueryRegionResponse> {
    if let Some(kind) = budget.expired_kind(Instant::now()) { return Err(KvError::Timeout(kind)); }
    let inner = &self.inner;
    ensure_query_driver(inner)?;
    let req = pdpb::QueryRegionRequest {
      header: Some(self.header()),
      ..req
    };
    let now_ns = try_now_ns().unwrap_or(0);
    let deadline_ns = match budget.remaining_dur(Instant::now()) {
      Some(remain) => now_ns.saturating_add(u64::try_from(remain.as_nanos()).unwrap_or(u64::MAX)),
      None => {
        now_ns.saturating_add(u64::try_from(QUERY_RPC_TIMEOUT.as_nanos()).unwrap_or(u64::MAX))
      }
    };
    let mut rx = inner.query_pipe.enqueue(req, deadline_ns);
    match rx.recv().await {
      Some(result) => result,
      None => Err(KvError::RegionError("pd query region stream closed")),
    }
  }

  /// Asks PD for its service mode and advertised microservice endpoints.
  pub async fn get_cluster_info(&self) -> KvResult<pdpb::GetClusterInfoResponse> {
    let req = pdpb::GetClusterInfoRequest {
      header: Some(pdpb::ResponseHeader {
        cluster_id: self.cluster_id(),
        error: None,
      }),
    };
    self.call(path::pd::GET_CLUSTER_INFO, &req).await
  }

  /// Loads one store by identifier.
  pub async fn get_store(&self, store_id: u64) -> KvResult<Option<Store>> {
    let req = pdpb::GetStoreRequest {
      header: Some(self.header()),
      store_id,
    };
    let resp: pdpb::GetStoreResponse = if self.service_mode() == pdpb::ServiceMode::ApiSvcMode {
      self.call_router(path::router::GET_STORE, &req).await?
    } else {
      self.call(path::pd::GET_STORE, &req).await?
    };
    Ok(resp.store)
  }

  /// Lists every live store.
  pub async fn get_all_store(&self) -> KvResult<Vec<Store>> {
    let req = pdpb::GetAllStoresRequest {
      header: Some(self.header()),
      exclude_tombstone_store: true,
    };
    let resp: pdpb::GetAllStoresResponse = if self.service_mode() == pdpb::ServiceMode::ApiSvcMode {
      self.call_router(path::router::GET_ALL_STORES, &req).await?
    } else {
      self.call(path::pd::GET_ALL_STORES, &req).await?
    };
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
    http_base_of(&self.leader_addr())
  }

  /// Allocates one TSO batch over the persistent bidirectional stream.
  ///
  /// Concurrent callers share one ordered stream: the resident driver sends up
  /// to `inflight_depth` batches before awaiting their responses and matches
  /// every response to its request in FIFO order.
  pub fn enqueue_tso_batch(&self, count: u32) -> KvResult<mpsc::Receiver<KvResult<TsoAlloc>>> {
    if count == 0 {
      return Err(KvError::RegionError("pd tso batch count is zero"));
    }
    let inner = &self.inner;
    if !inner.tso_guard.started() {
      let pipe = Rc::clone(&inner.tso_pipe);
      let weak = Rc::downgrade(inner);
      let handle = try_spawn_local(async move {
        drive_tso::<PdInner>(weak, pipe).await;
      })
      .map_err(|_| KvError::RegionError("pd tso driver unavailable"))?;
      inner.tso_guard.install(handle);
    }
    Ok(inner.tso_pipe.enqueue(count, self.header()))
  }

  pub async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let mut rx = self.enqueue_tso_batch(count)?;
    match rx.recv().await {
      Some(result) => result,
      None => Err(KvError::RegionError("pd tso stream closed")),
    }
  }
}

impl KeyspaceSource for PdClient {
  async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    PdClient::load_keyspace(self, name).await
  }

  async fn create_keyspace(&self, name: &str) -> KvResult<()> {
    let now = Instant::now();
    let budget = TimeoutBudget::new(Some(now + KEYSPACE_CREATE_TIMEOUT), None, None);
    PdClient::create_keyspace(self, name, budget).await
  }
}

impl TsoSource for PdClient {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    PdClient::tso_batch(self, count).await
  }

  fn try_enqueue_tso_batch(
    &self,
    count: u32,
  ) -> Option<KvResult<mpsc::Receiver<KvResult<TsoAlloc>>>> {
    Some(self.enqueue_tso_batch(count))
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

impl PdResp for resource_managerpb::GetResourceGroupResponse {
  fn header(&self) -> Option<&pdpb::ResponseHeader> {
    // The resource manager service carries its error inside the response body.
    None
  }
}

impl_pd_resp!(
  pdpb::GetMembersResponse,
  pdpb::GetClusterInfoResponse,
  keyspacepb::LoadKeyspaceResponse,
  pdpb::BatchScanRegionsResponse,
  pdpb::GetRegionResponse,
  pdpb::GetStoreResponse,
  pdpb::GetAllStoresResponse,
  pdpb::GetGcStateResponse,
  pdpb::AdvanceTxnSafePointResponse,
  pdpb::AdvanceGcSafePointResponse,
  pdpb::SetGcBarrierResponse,
  pdpb::DeleteGcBarrierResponse,
);

include!("affinity.rs");
