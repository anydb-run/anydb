//! PD client inner discovery and leader-follow helpers.

use super::*;

impl PdInner {
  /// Current channel snapshot; callers never hold the cell across an await.
  pub(super) fn channel(&self) -> Rc<GrpcChannel> {
    Rc::clone(&self.channel.borrow())
  }

  /// Request header shared by every PD call.
  pub(super) fn header(&self) -> pdpb::RequestHeader {
    request_header(self.cluster_id, &self.caller_id)
  }

  /// Rebuilds the PD QueryRegion candidate pool from the leader and members.
  pub(super) async fn set_pd_candidates(
    &self,
    leader_addr: &str,
    leader_channel: &Rc<GrpcChannel>,
    member_addr_li: Vec<String>,
    cfg: H2Cfg,
  ) {
    let leader_norm = leader_url(leader_addr)
      .ok()
      .unwrap_or_else(|| leader_addr.to_owned());
    let mut candidate_li = vec![QueryCandidate {
      addr: leader_norm.clone(),
      channel: Rc::clone(leader_channel),
      path: path::pd::QUERY_REGION,
    }];
    for addr in member_addr_li {
      if addr == leader_norm || candidate_li.iter().any(|entry| entry.addr == addr) {
        continue;
      }
      if let Ok(opened) = connect_channel(&addr, cfg).await {
        candidate_li.push(QueryCandidate {
          addr,
          channel: Rc::new(opened),
          path: path::pd::QUERY_REGION,
        });
      }
    }
    *self.pd_ep.borrow_mut() = candidate_li;
  }

  /// Discovers the independent router microservice members over PD HTTP v2.
  pub(super) async fn refresh_router_candidates(&self) -> KvResult<()> {
    let base = http_base_of(&self.leader_addr.borrow())?;
    let mut raw_li = match get_text(&base, "/pd/api/v2/ms/members/router", rpc_budget()).await {
      Ok(body) => {
        let addr_li = parse_member_addr_li(&body);
        if addr_li.is_empty() {
          parse_json_string_li(&body)
        } else {
          addr_li
        }
      }
      Err(_) => Vec::new(),
    };
    if raw_li.is_empty() {
      let body = get_text(&base, "/pd/api/v2/ms/primary/router", rpc_budget()).await?;
      if let Some(addr) = parse_primary_addr(&body) {
        raw_li.push(addr);
      }
    }
    let cfg = self.channel().cfg();
    let mut candidate_li = Vec::new();
    for raw in raw_li {
      let Some(addr) = normalize_service_addr(&raw) else {
        continue;
      };
      if candidate_li
        .iter()
        .any(|entry: &QueryCandidate| entry.addr == addr)
      {
        continue;
      }
      if let Ok(channel) = connect_channel(&addr, cfg).await {
        candidate_li.push(QueryCandidate {
          addr,
          channel: Rc::new(channel),
          path: path::router::QUERY_REGION,
        });
      }
    }
    if candidate_li.is_empty() {
      return Err(KvError::RegionError(
        "no reachable router microservice endpoint",
      ));
    }
    *self.router_ep.borrow_mut() = candidate_li;
    Ok(())
  }

  /// Refreshes the TSO microservice endpoints from HTTP discovery.
  async fn refresh_tso_addr_li(&self) -> KvResult<Vec<String>> {
    let base = http_base_of(&self.leader_addr.borrow())?;
    let mut raw_li = match get_text(&base, "/pd/api/v2/ms/members/tso", rpc_budget()).await {
      Ok(body) => {
        let addr_li = parse_member_addr_li(&body);
        if addr_li.is_empty() {
          parse_json_string_li(&body)
        } else {
          addr_li
        }
      }
      Err(_) => Vec::new(),
    };
    if raw_li.is_empty() {
      let body = get_text(&base, "/pd/api/v2/ms/primary/tso", rpc_budget()).await?;
      if let Some(addr) = parse_primary_addr(&body) {
        raw_li.push(addr);
      }
    }
    let mut addr_li = Vec::new();
    for raw in raw_li {
      if let Some(addr) = normalize_service_addr(&raw)
        && !addr_li.contains(&addr)
      {
        addr_li.push(addr);
      }
    }
    *self.tso_addr_li.borrow_mut() = addr_li.clone();
    Ok(addr_li)
  }

  /// Resolves the keyspace group primary through `FindGroupByKeyspaceID`.
  pub(super) async fn refresh_tso_primary(&self) -> KvResult<()> {
    let cached_li = self.tso_addr_li.borrow().clone();
    let mut addr_li = if cached_li.is_empty() {
      self.refresh_tso_addr_li().await?
    } else {
      cached_li.clone()
    };
    if addr_li.is_empty() {
      return Err(KvError::RegionError("no tso microservice endpoint"));
    }
    let keyspace_id = self.keyspace_id.get().unwrap_or(0);
    let cfg = self.channel().cfg();
    if let Some((channel, group_id)) =
      self.resolve_tso_primary_from(&addr_li, keyspace_id, cfg).await
    {
      self.install_tso_primary(channel, group_id, keyspace_id);
      return Ok(());
    }
    // Cached TSO pod addresses can go stale after a pod reschedule. Rediscover
    // the member list once and retry before reporting the primary failure.
    if !cached_li.is_empty() {
      addr_li = self.refresh_tso_addr_li().await?;
      if addr_li.is_empty() {
        return Err(KvError::RegionError("no tso microservice endpoint"));
      }
      if let Some((channel, group_id)) =
        self.resolve_tso_primary_from(&addr_li, keyspace_id, cfg).await
      {
        self.install_tso_primary(channel, group_id, keyspace_id);
        return Ok(());
      }
    }
    Err(KvError::RegionError("tso primary discovery failed"))
  }

  /// Tries every cached TSO endpoint until one resolves the keyspace group.
  async fn resolve_tso_primary_from(
    &self,
    addr_li: &[String],
    keyspace_id: u32,
    cfg: H2Cfg,
  ) -> Option<(Rc<GrpcChannel>, u32)> {
    let start = self.tso_cursor.get() % addr_li.len();
    for offset in 0..addr_li.len() {
      let idx = (start + offset) % addr_li.len();
      if let Ok((_, channel, group_id)) =
        resolve_tso_primary(&addr_li[idx], cfg, self.cluster_id, keyspace_id).await
      {
        self.tso_cursor.set(idx.wrapping_add(1));
        return Some((channel, group_id));
      }
    }
    None
  }

  /// Publishes a new TSO primary channel and invalidates the old stream.
  fn install_tso_primary(&self, channel: Rc<GrpcChannel>, group_id: u32, keyspace_id: u32) {
    self.keyspace_group_id.set(group_id);
    self
      .tso_pipe
      .set_api_mode(true, Some(keyspace_id), group_id);
    *self.tso_channel.borrow_mut() = channel;
    let _refresh = self.tso_pipe.begin_refresh();
  }

  /// Rediscovers QueryRegion serving endpoints for the current service mode.
  pub(super) async fn refresh_query_candidates(&self) -> KvResult<()> {
    if self.service_mode.get() == pdpb::ServiceMode::ApiSvcMode as i32 {
      if self.refresh_router_candidates().await.is_ok() {
        return Ok(());
      }
      PdInner::follow_leader_inner(self).await?;
      return self.refresh_router_candidates().await;
    }
    self.follow_leader_inner().await
  }

  /// Re-discovers the leader and reconnects the channel after a failure.
  pub(super) async fn follow_leader(&self) -> KvResult<()> {
    let _refresh = self.tso_pipe.begin_refresh();
    self.follow_leader_inner().await
  }

  /// Probes members and switches channel without touching the TSO pipeline.
  async fn follow_leader_inner(&self) -> KvResult<()> {
    let cfg = self.channel().cfg();
    if let Some((addr, channel, member_addr_li)) = self.probe_leader(&self.channel(), cfg).await {
      self
        .set_pd_candidates(&addr, &channel, member_addr_li, cfg)
        .await;
      *self.leader_addr.borrow_mut() = addr;
      *self.channel.borrow_mut() = channel;
      return Ok(());
    }
    for endpoint in &self.endpoint_li {
      let Ok(opened) = connect_channel(endpoint, cfg).await else {
        continue;
      };
      let opened = Rc::new(opened);
      if let Some((addr, channel, member_addr_li)) = self.probe_leader(&opened, cfg).await {
        self
          .set_pd_candidates(&addr, &channel, member_addr_li, cfg)
          .await;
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
  ) -> Option<(String, Rc<GrpcChannel>, Vec<String>)> {
    let req = pdpb::GetMembersRequest {
      header: Some(self.header()),
    };
    let resp: pdpb::GetMembersResponse = channel
      .unary(path::pd::GET_MEMBERS, &req, rpc_budget(), Instant::now())
      .await
      .ok()?;
    check_header(resp.header.as_ref()).ok()?;
    let addr = leader_address(&resp)?;
    let target = leader_url(&addr).ok()?;
    let opened = connect_channel(&target, cfg).await.ok()?;
    let member_addr_li = member_client_addr_li(&resp);
    Some((addr, Rc::new(opened), member_addr_li))
  }
}

/// Builds a plain HTTP base URL from one configured or discovered PD address.
pub(super) fn http_base_of(addr: &str) -> KvResult<String> {
  let trimmed = addr.trim_end_matches('/');
  let rest = match trimmed.split_once("://") {
    Some(("http", rest)) => rest,
    Some((..)) => {
      return Err(KvError::RegionError("pd http url must use http://"));
    }
    None => trimmed,
  };
  if rest.is_empty() {
    return Err(KvError::RegionError("pd http url is empty"));
  }
  Ok(format!("http://{rest}"))
}

/// Extracts normalized client addresses of every PD member in a response.
pub(super) fn member_client_addr_li(resp: &pdpb::GetMembersResponse) -> Vec<String> {
  let mut out = Vec::new();
  for member in &resp.member_li {
    let Some(url) = member.client_url_li.first() else {
      continue;
    };
    let Ok(addr) = leader_url(url) else {
      continue;
    };
    if !out.contains(&addr) {
      out.push(addr);
    }
  }
  out
}

/// Rejects a `tsopb.TSO` response carrying a non-Ok status.
fn check_tsopb_header(header: Option<&tsopb::ResponseHeader>) -> KvResult<()> {
  let Some(error) = header.and_then(|header| header.error.as_ref()) else {
    return Ok(());
  };
  if error.r#type == tsopb::ErrorType::Ok as i32 {
    return Ok(());
  }
  Err(KvError::PdError {
    error_type: error.r#type,
    message: error.message.clone().into_boxed_str(),
  })
}

/// Calls `FindGroupByKeyspaceID` and connects to the reported primary member.
async fn resolve_tso_primary(
  addr: &str,
  cfg: H2Cfg,
  cluster_id: u64,
  keyspace_id: u32,
) -> KvResult<(String, Rc<GrpcChannel>, u32)> {
  let channel = Rc::new(connect_channel(addr, cfg).await?);
  let req = tsopb::FindGroupByKeyspaceIDRequest {
    header: Some(tsopb::RequestHeader {
      cluster_id,
      sender_id: 0,
      keyspace_id: Some(keyspace_id),
      keyspace_group_id: 0,
      callee_id: String::new(),
    }),
    keyspace_id: Some(keyspace_id),
    mod_revision: 0,
  };
  let resp: tsopb::FindGroupByKeyspaceIDResponse = channel
    .unary(
      path::tso::FIND_GROUP_BY_KEYSPACE_ID,
      &req,
      rpc_budget(),
      Instant::now(),
    )
    .await?;
  check_tsopb_header(resp.header.as_ref())?;
  let group = resp
    .keyspace_group
    .ok_or(KvError::RegionError("tso keyspace group is missing"))?;
  let group_id = group.id;
  let primary_raw = group
    .member_li
    .iter()
    .find(|member| member.is_primary)
    .or_else(|| group.member_li.first())
    .map(|member| member.address.clone());
  let primary_addr = match primary_raw {
    Some(raw) => {
      normalize_service_addr(&raw).ok_or(KvError::RegionError("tso primary address is invalid"))?
    }
    None => addr.to_owned(),
  };
  let channel = if primary_addr == addr {
    channel
  } else {
    Rc::new(connect_channel(&primary_addr, cfg).await?)
  };
  Ok((primary_addr, channel, group_id))
}

/// Starts the resident QueryRegion driver once for this PD client.
pub(super) fn ensure_query_driver(inner: &Rc<PdInner>) -> KvResult<()> {
  if inner.query_guard.started() {
    return Ok(());
  }
  let pipe = Rc::clone(&inner.query_pipe);
  let weak = Rc::downgrade(inner);
  let handle = try_spawn_local(async move {
    drive_query::<PdInner>(weak, pipe).await;
  })
  .map_err(|_| KvError::RegionError("pd query region driver unavailable"))?;
  inner.query_guard.install(handle);
  Ok(())
}
