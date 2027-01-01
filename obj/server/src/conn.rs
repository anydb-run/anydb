//! Single-flight reconnectable multi-path RPC connection wrapper for [`crate::PeerObjClient`].

mod bulk;

use core::{cmp::Reverse, future::Future, pin::Pin};
use std::{
  cell::RefCell,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_spi_obj::{ObjErr, ObjResult};
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, PlaneMask as SpiPlaneMask};
pub use bulk::BulkClient;
use bulk::{ReconcileBulk, assemble_bulk, bulk_meta, reconcile_bulk};
use hio_ctrl::ExpBackoff;
use hio_exec::try_now_ns;
use hio_quic_plain::{PlainConn, PlainEndpoint};
use hio_rpc::{MAX_PATHS, NetClass, PathMeta, PathSlotView, PlaneMask, RpcClient, RpcConn, RpcErr};
use hio_sync::Notify;
use hio_trait::UdpDriver;

use crate::{
  client_stream::map_err,
  proto::{DescribeDrivesResp, M_DESCRIBE_DRIVES, POOL_DRIVE_ID, SVC_OBJ, validate_wire_version},
};

struct DriveTable {
  desc: DescribeDrivesResp,
  slots: Vec<u16>,
}

impl DriveTable {
  fn new(desc: DescribeDrivesResp) -> ObjResult<Self> {
    validate_wire_version(desc.wire_ver)?;
    let mut slots = Vec::with_capacity(desc.drive_li.len());
    for (idx, drive) in desc.drive_li.iter().enumerate() {
      if drive.drive_id == POOL_DRIVE_ID
        || usize::from(drive.drive_id) != idx
        || drive.vol_uuid == [0; 16]
      {
        return Err(ObjErr::Protocol(
          "invalid physical drive identity or slot".into(),
        ));
      }
      slots.push(drive.drive_id);
    }
    let identity = |id: &u16| desc.drive_li[usize::from(*id)].vol_uuid;
    slots.sort_unstable_by_key(identity);
    if slots
      .windows(2)
      .any(|pair| identity(&pair[0]) == identity(&pair[1]))
    {
      return Err(ObjErr::Protocol("duplicate physical volume".into()));
    }
    Ok(Self { desc, slots })
  }

  fn lookup(&self, uuid: &[u8; 16]) -> Option<u16> {
    let idx = self
      .slots
      .binary_search_by_key(uuid, |id| self.desc.drive_li[usize::from(*id)].vol_uuid)
      .ok()?;
    Some(self.slots[idx])
  }
}

const RECONNECT_BACKOFF_BASE_US: u64 = 150_000;
const RECONNECT_BACKOFF_MAX_US: u64 = 2_000_000;
const RECONNECT_BACKOFF_MAX_SHIFT: u32 = 5;
const STREAM_LIMIT_EVICT_STREAK: u8 = 2;
const STREAM_LIMIT_EVICT_COOLDOWN_NS: u64 = 1_000_000_000;

fn reconnect_backoff_delay(fail_streak: u8) -> Duration {
  let attempt = u32::from(fail_streak.saturating_sub(1));
  ExpBackoff::new(
    RECONNECT_BACKOFF_BASE_US,
    RECONNECT_BACKOFF_MAX_US,
    RECONNECT_BACKOFF_MAX_SHIFT,
  )
  .equal_jitter_delay(attempt)
}

struct EstablishErr {
  err: ObjErr,
  handshake_failed: bool,
}

impl From<ObjErr> for EstablishErr {
  fn from(err: ObjErr) -> Self {
    Self {
      err,
      handshake_failed: false,
    }
  }
}

type BulkEstablished<C> = (BulkClient<C>, Option<DriveTable>, bool);

/// Per-path connection dialer used by [`ObjPeerConn`] during initial connect and reconnect.
pub trait PeerDialer<C: RpcConn> {
  /// Dials a peer connection to `addr` honoring `net_class`.
  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = ObjResult<C>> + '_>>;
}

fn ephemeral_bind_for(addr: SocketAddr) -> SocketAddr {
  match addr {
    SocketAddr::V4(_) => SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0),
    SocketAddr::V6(_) => SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
  }
}

fn build_bulk_conns<C: RpcConn + 'static>(
  conns: Vec<(PathMeta, C)>,
) -> ObjResult<(Vec<PathMeta>, BulkClient<C>)> {
  if conns.is_empty() {
    return Err(ObjErr::InvalidArg("bulk path list cannot be empty".into()));
  }
  let path_metas: Vec<PathMeta> = conns
    .iter()
    .take(MAX_PATHS)
    .map(|(meta, _)| meta.with_planes(PlaneMask::BULK))
    .collect();
  Ok((path_metas, assemble_bulk(conns)?))
}

fn normalize_bulk_metas(path_metas: Vec<PathMeta>) -> ObjResult<Vec<PathMeta>> {
  if path_metas.is_empty() {
    return Err(ObjErr::InvalidArg("bulk path list cannot be empty".into()));
  }
  Ok(
    path_metas
      .into_iter()
      .take(MAX_PATHS)
      .map(|m| m.with_planes(PlaneMask::BULK))
      .collect(),
  )
}

/// Shared optional alternate IP-family plaintext endpoint slot.
pub type PlainAltEndpoint<D> = Rc<RefCell<Option<Rc<PlainEndpoint<D>>>>>;

/// Plaintext dual-stack dialer selecting between primary and alternate [`PlainEndpoint`]s.
pub struct PlainDualDialer<D: UdpDriver> {
  endpoint: Rc<PlainEndpoint<D>>,
  alt_endpoint: PlainAltEndpoint<D>,
}

impl<D: UdpDriver + 'static> PlainDualDialer<D> {
  /// Wraps a primary endpoint and optional shared alternate IP-family endpoint slot.
  #[must_use]
  pub fn new(endpoint: Rc<PlainEndpoint<D>>, alt_endpoint: PlainAltEndpoint<D>) -> Self {
    Self {
      endpoint,
      alt_endpoint,
    }
  }

  /// Returns the endpoint matching `addr`'s IP family, lazily binding an alternate client
  /// endpoint when initialized single-family.
  pub fn endpoint_for(&self, addr: SocketAddr) -> ObjResult<Rc<PlainEndpoint<D>>> {
    let primary_is_v6 = self
      .endpoint
      .local_addr()
      .map_err(|e| ObjErr::Backend(format!("obj peer {addr} local_addr failed: {e}").into()))?
      .is_ipv6();
    if primary_is_v6 == addr.is_ipv6() {
      return Ok(Rc::clone(&self.endpoint));
    }
    {
      let cached = self.alt_endpoint.borrow();
      if let Some(alt) = cached.as_ref()
        && alt
          .local_addr()
          .is_ok_and(|l| l.is_ipv6() == addr.is_ipv6())
      {
        return Ok(Rc::clone(alt));
      }
    }
    let bind_addr = ephemeral_bind_for(addr);
    let cfg = self.endpoint.cfg().with_accept_enabled(false);
    let ep =
      PlainEndpoint::bind(self.endpoint.net_core().clone(), bind_addr, cfg).map_err(|e| {
        ObjErr::Backend(format!("obj peer {addr} alt bind {bind_addr} failed: {e}").into())
      })?;
    let bound = Rc::new(ep);
    *self.alt_endpoint.borrow_mut() = Some(Rc::clone(&bound));
    Ok(bound)
  }
}

impl<D: UdpDriver + 'static> PeerDialer<PlainConn<D>> for PlainDualDialer<D> {
  fn dial(
    &self,
    addr: SocketAddr,
    _net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = ObjResult<PlainConn<D>>> + '_>> {
    Box::pin(async move {
      let ep = self.endpoint_for(addr)?;
      ep.connect(addr)
        .await
        .map_err(|err| ObjErr::Backend(format!("obj peer {addr} reconnect failed: {err}").into()))
    })
  }
}

struct PeerConnState<C: RpcConn> {
  gen_id: u64,
  connect_seq: u64,
  endpoint_gen: u64,
  client: Option<BulkClient<C>>,
  drives: Option<DriveTable>,
  path_metas: Vec<PathMeta>,
  paths_dirty: bool,
  connecting: bool,
  fail_streak: u8,
  retry_after_ns: Option<u64>,
  last_err: Option<Box<str>>,
  stream_limit_gen: u64,
  stream_limit_streak: u8,
  stream_limit_evict_ns: Option<u64>,
}

impl<C: RpcConn> PeerConnState<C> {
  fn clear_retry(&mut self) {
    self.fail_streak = 0;
    self.retry_after_ns = None;
    self.last_err = None;
  }

  fn finish_establish(
    &mut self,
    res: Result<Option<BulkEstablished<C>>, EstablishErr>,
    start_ep_gen: u64,
  ) -> Option<ObjResult<(u64, BulkClient<C>)>> {
    self.connecting = false;
    if self.endpoint_gen != start_ep_gen {
      self.clear_retry();
      return None;
    }
    match res {
      Ok(None) => {
        self.clear_retry();
        None
      }
      Ok(Some((client, drives, reused))) => {
        if !reused {
          self.drives = drives;
          self.gen_id = self.gen_id.wrapping_add(1).max(1);
        }
        self.client = Some(client.clone());
        self.paths_dirty = false;
        self.clear_retry();
        Some(Ok((self.gen_id, client)))
      }
      Err(establish_err) => {
        let err = establish_err.err;
        self.paths_dirty &= self.client.is_some();
        if establish_err.handshake_failed {
          self.fail_streak = self.fail_streak.saturating_add(1);
          if let Ok(now_ns) = try_now_ns() {
            let delay_ns = u64::try_from(reconnect_backoff_delay(self.fail_streak).as_nanos())
              .unwrap_or(u64::MAX);
            self.retry_after_ns = Some(now_ns.saturating_add(delay_ns));
          }
        }
        self.last_err = Some(err.to_string().into());
        Some(Err(err))
      }
    }
  }
}

/// Shared single-flight reconnectable multi-path RPC connection to one remote object peer.
pub struct ObjPeerConn<D: UdpDriver, C: RpcConn = PlainConn<D>> {
  dialer: Rc<dyn PeerDialer<C>>,
  plain_alt: Option<PlainAltEndpoint<D>>,
  inner: RefCell<PeerConnState<C>>,
  connect_notify: Notify,
}

struct ConnectFlightGuard<'a, D: UdpDriver, C: RpcConn>(&'a ObjPeerConn<D, C>, bool);

impl<D: UdpDriver, C: RpcConn> Drop for ConnectFlightGuard<'_, D, C> {
  fn drop(&mut self) {
    if self.1 {
      let mut st = self.0.inner.borrow_mut();
      st.connecting = false;
      st.clear_retry();
      drop(st);
      self.0.connect_notify.notify_waiter_li();
    }
  }
}

impl<D: UdpDriver + 'static> ObjPeerConn<D, PlainConn<D>> {
  fn from_plain(
    endpoint: Rc<PlainEndpoint<D>>,
    alt_endpoint: Option<Rc<PlainEndpoint<D>>>,
    path_metas: Vec<PathMeta>,
    client: Option<BulkClient<PlainConn<D>>>,
    gen_id: u64,
  ) -> Self {
    let plain_alt = Rc::new(RefCell::new(alt_endpoint));
    let dialer: Rc<dyn PeerDialer<PlainConn<D>>> =
      Rc::new(PlainDualDialer::new(endpoint, Rc::clone(&plain_alt)));
    Self::from_parts(dialer, Some(plain_alt), path_metas, client, gen_id)
  }

  /// Attaches an opposite-IP-family client endpoint for dual-stack IPv4/IPv6 dialing.
  #[must_use]
  pub fn with_alt_endpoint(self, alt: Rc<PlainEndpoint<D>>) -> Self {
    self.set_alt_endpoint(Some(alt));
    self
  }

  /// Replaces or clears the opposite-IP-family client endpoint used during reconnects.
  pub fn set_alt_endpoint(&self, alt: Option<Rc<PlainEndpoint<D>>>) {
    if let Some(slot) = &self.plain_alt {
      *slot.borrow_mut() = alt;
    }
  }

  /// Wraps an active `RpcClient` together with its owning `PlainEndpoint` and target `SocketAddr`.
  #[must_use]
  pub fn new(endpoint: Rc<PlainEndpoint<D>>, addr: SocketAddr, client: RpcClient<D>) -> Self {
    let conn = client.as_conn_client().conn().clone();
    let bulk = BulkClient::from_single(addr, conn);
    Self::from_plain(endpoint, None, vec![bulk_meta(addr)], Some(bulk), 1)
  }

  /// Creates an initially disconnected handle that connects lazily on first use.
  #[must_use]
  pub fn disconnected(endpoint: Rc<PlainEndpoint<D>>, addr: SocketAddr) -> Self {
    Self::from_plain(endpoint, None, vec![bulk_meta(addr)], None, 0)
  }

  /// Maps validated cluster endpoints to `BULK` path metadata, capping at [`MAX_PATHS`].
  pub fn path_metas_from_endpoint_set(endpoints: &NodeEndpointSet) -> ObjResult<Vec<PathMeta>> {
    let mut metas = Vec::new();
    for ep in endpoints.for_plane(SpiPlaneMask::BULK) {
      let net_class = match ep.net_class {
        SpiNetClass::Private => NetClass::Private,
        SpiNetClass::Public => NetClass::Public,
      };
      metas.push(
        PathMeta::new(ep.addr)
          .with_net_class(net_class)
          .with_planes(PlaneMask::BULK)
          .with_nic_group(ep.nic_group)
          .with_weight(ep.weight),
      );
    }
    if metas.is_empty() {
      return Err(ObjErr::InvalidArg(
        "endpoint set exposes no BULK plane paths".into(),
      ));
    }
    metas.sort_unstable_by_key(|m| (m.net_class == NetClass::Public, Reverse(m.weight), m.addr));
    metas.truncate(MAX_PATHS);
    Ok(metas)
  }

  /// Creates a disconnected handle that dials every `BULK` endpoint of `endpoints` on first use.
  pub fn with_endpoints(
    endpoint: Rc<PlainEndpoint<D>>,
    endpoints: &NodeEndpointSet,
  ) -> ObjResult<Self> {
    Self::with_endpoints_dual(endpoint, None, endpoints)
  }

  /// Creates a disconnected dual-stack handle dialing `BULK` endpoints over `endpoint` and `alt_endpoint`.
  pub fn with_endpoints_dual(
    endpoint: Rc<PlainEndpoint<D>>,
    alt_endpoint: Option<Rc<PlainEndpoint<D>>>,
    endpoints: &NodeEndpointSet,
  ) -> ObjResult<Self> {
    let path_metas = Self::path_metas_from_endpoint_set(endpoints)?;
    Ok(Self::from_plain(
      endpoint,
      alt_endpoint,
      path_metas,
      None,
      0,
    ))
  }

  /// Creates a connected handle from pre-established `BULK` path connections.
  pub fn with_bulk_conns(
    endpoint: Rc<PlainEndpoint<D>>,
    conns: Vec<(PathMeta, PlainConn<D>)>,
  ) -> ObjResult<Self> {
    let (path_metas, bulk) = build_bulk_conns(conns)?;
    Ok(Self::from_plain(endpoint, None, path_metas, Some(bulk), 1))
  }
}

impl<D: UdpDriver + 'static, C: RpcConn + 'static> ObjPeerConn<D, C> {
  fn from_parts(
    dialer: Rc<dyn PeerDialer<C>>,
    plain_alt: Option<PlainAltEndpoint<D>>,
    path_metas: Vec<PathMeta>,
    client: Option<BulkClient<C>>,
    gen_id: u64,
  ) -> Self {
    Self {
      dialer,
      plain_alt,
      inner: RefCell::new(PeerConnState {
        gen_id,
        connect_seq: 0,
        endpoint_gen: 0,
        client,
        drives: None,
        path_metas,
        paths_dirty: false,
        connecting: false,
        fail_streak: 0,
        retry_after_ns: None,
        last_err: None,
        stream_limit_gen: 0,
        stream_limit_streak: 0,
        stream_limit_evict_ns: None,
      }),
      connect_notify: Notify::new(),
    }
  }

  /// Creates a disconnected multi-path handle dialing `path_metas` through `dialer`.
  pub fn with_dialer_paths(
    dialer: Rc<dyn PeerDialer<C>>,
    path_metas: Vec<PathMeta>,
  ) -> ObjResult<Self> {
    let metas = normalize_bulk_metas(path_metas)?;
    Ok(Self::from_parts(dialer, None, metas, None, 0))
  }

  /// Creates a connected handle from pre-established `BULK` path connections and `dialer`.
  pub fn with_dialer_bulk_conns(
    dialer: Rc<dyn PeerDialer<C>>,
    conns: Vec<(PathMeta, C)>,
  ) -> ObjResult<Self> {
    let (path_metas, bulk) = build_bulk_conns(conns)?;
    Ok(Self::from_parts(dialer, None, path_metas, Some(bulk), 1))
  }

  /// Replaces the desired `BULK` path set, hot-updating healthy overlapping slots in place.
  pub fn set_endpoints(&self, endpoints: &NodeEndpointSet) -> ObjResult<()> {
    let path_metas = ObjPeerConn::<D, PlainConn<D>>::path_metas_from_endpoint_set(endpoints)?;
    self.set_path_metas(path_metas)
  }

  /// Replaces the desired `BULK` path metadata, keeping healthy overlapping connections in place.
  pub fn set_path_metas(&self, path_metas: Vec<PathMeta>) -> ObjResult<()> {
    let path_metas = normalize_bulk_metas(path_metas)?;
    let mut st = self.inner.borrow_mut();
    if st.path_metas == path_metas {
      return Ok(());
    }
    st.endpoint_gen = st.endpoint_gen.wrapping_add(1);
    st.clear_retry();
    match st.client.as_ref().and_then(|c| c.sync_paths(&path_metas)) {
      Some((client, has_missing)) => {
        st.client = Some(client);
        st.paths_dirty = has_missing;
      }
      None => {
        st.client = None;
        st.drives = None;
        st.paths_dirty = false;
      }
    }
    st.path_metas = path_metas;
    Ok(())
  }

  /// Returns the primary peer socket address of the configured `BULK` path set.
  #[must_use]
  pub fn addr(&self) -> SocketAddr {
    self.inner.borrow().path_metas[0].addr
  }

  /// Number of registered `BULK` path slots in the active multi-path client (`0` if disconnected).
  #[must_use]
  pub fn bulk_path_count(&self) -> usize {
    let st = self.inner.borrow();
    st.client.as_ref().map_or(0, BulkClient::path_count)
  }

  /// Live views of the active `BULK` path slots (`empty` if disconnected).
  #[must_use]
  pub fn bulk_slot_views(&self) -> Vec<PathSlotView> {
    let st = self.inner.borrow();
    st.client
      .as_ref()
      .map_or_else(Vec::new, BulkClient::slot_views)
  }

  /// Returns `true` if no healthy open connection is currently cached.
  #[must_use]
  pub fn needs_reconnect(&self) -> bool {
    let st = self.inner.borrow();
    st.client.as_ref().is_none_or(|c| !c.is_any_healthy())
  }

  pub(crate) fn invalidate_if_gen(&self, gen_id: u64) {
    let mut st = self.inner.borrow_mut();
    if st.gen_id == gen_id {
      st.client = None;
      st.drives = None;
    }
  }

  pub(crate) fn note_call_success(&self, gen_id: u64) {
    let mut st = self.inner.borrow_mut();
    if st.gen_id != gen_id {
      return;
    }
    st.stream_limit_gen = gen_id;
    st.stream_limit_streak = 0;
  }

  pub(crate) fn should_evict_stream_limit(&self, gen_id: u64) -> bool {
    let mut st = self.inner.borrow_mut();
    if st.gen_id != gen_id {
      return false;
    }
    if st.stream_limit_gen != gen_id {
      st.stream_limit_gen = gen_id;
      st.stream_limit_streak = 0;
    }
    st.stream_limit_streak = st.stream_limit_streak.saturating_add(1);
    if st.stream_limit_streak < STREAM_LIMIT_EVICT_STREAK {
      return false;
    }
    let Ok(now_ns) = try_now_ns() else {
      st.stream_limit_streak = 0;
      return true;
    };
    if st
      .stream_limit_evict_ns
      .is_some_and(|last| now_ns.saturating_sub(last) < STREAM_LIMIT_EVICT_COOLDOWN_NS)
    {
      return false;
    }
    st.stream_limit_evict_ns = Some(now_ns);
    st.stream_limit_streak = 0;
    true
  }

  fn try_cached(&self, physical: bool) -> Option<(u64, BulkClient<C>)> {
    let st = self.inner.borrow();
    if st.paths_dirty || (physical && st.drives.is_none()) {
      return None;
    }
    st.client
      .as_ref()
      .filter(|c| c.is_any_healthy())
      .map(|c| (st.gen_id, c.clone()))
  }

  /// Returns the physical mount table for this connection, shared by all volumes.
  /// Pool readiness is a snapshot. Query the logical client for live readiness.
  pub async fn mounted_drives(&self, timeout: Duration) -> ObjResult<DescribeDrivesResp> {
    self.connect_or_wait(Some(timeout)).await?;
    self
      .inner
      .borrow()
      .drives
      .as_ref()
      .map(|d| d.desc.clone())
      .ok_or_else(|| ObjErr::Backend("object drive table unavailable".into()))
  }

  async fn establish(
    &self,
    current: Option<BulkClient<C>>,
    physical: Option<Duration>,
    start_ep_gen: u64,
  ) -> Result<Option<BulkEstablished<C>>, EstablishErr> {
    let path_metas = self.inner.borrow().path_metas.clone();
    let mut paths = Vec::with_capacity(path_metas.len().min(MAX_PATHS));
    let mut fresh_addrs = Vec::new();
    let mut last_err = None;
    for meta in path_metas.into_iter().take(MAX_PATHS) {
      if paths
        .iter()
        .any(|(s, _): &(PathMeta, C)| s.addr == meta.addr)
      {
        continue;
      }
      let conn = match current.as_ref().and_then(|c| c.conn_for_healthy(&meta)) {
        Some(conn) => conn,
        None => match self.dialer.dial(meta.addr, meta.net_class).await {
          Ok(conn) => {
            fresh_addrs.push(meta.addr);
            conn
          }
          Err(err) => {
            last_err = Some(err);
            continue;
          }
        },
      };
      paths.push((meta, conn));
    }
    paths.retain(|(_, conn)| !conn.is_closed() && !conn.is_peer_draining());
    if paths.is_empty() {
      let err = last_err.unwrap_or_else(|| {
        ObjErr::Backend(format!("obj peer {} has no reachable bulk path", self.addr()).into())
      });
      return Err(EstablishErr {
        err,
        handshake_failed: true,
      });
    }
    if self.inner.borrow().endpoint_gen != start_ep_gen {
      return Ok(None);
    }
    if let Some(timeout) = physical {
      let client = assemble_bulk(paths)?;
      let desc = client
        .unary(SVC_OBJ, M_DESCRIBE_DRIVES, &(), Some(timeout))
        .await
        .map_err(map_err)?;
      Ok(Some((client, Some(DriveTable::new(desc)?), false)))
    } else {
      match reconcile_bulk(current, paths, &fresh_addrs)? {
        ReconcileBulk::Reused(client) => Ok(Some((client, None, true))),
        ReconcileBulk::Fresh(client) => Ok(Some((client, None, false))),
      }
    }
  }

  async fn connect_or_wait(&self, physical: Option<Duration>) -> ObjResult<(u64, BulkClient<C>)> {
    loop {
      if let Some(hit) = self.try_cached(physical.is_some()) {
        return Ok(hit);
      }
      let mut current = None;
      let mut need_describe = physical;
      let mut start_ep_gen = 0_u64;
      let wait_seq = {
        let mut st = self.inner.borrow_mut();
        if !st.connecting {
          if let Some(until_ns) = st.retry_after_ns
            && let Ok(now_ns) = try_now_ns()
            && now_ns < until_ns
          {
            let msg = st.last_err.clone().unwrap_or_else(|| {
              format!("obj peer {} reconnect in cooldown", st.path_metas[0].addr).into()
            });
            return Err(ObjErr::Backend(msg));
          }
          // Preserve a live overlapping client during `paths_dirty` scale-out so
          // concurrent inspection and cancelled dials never tear down healthy paths.
          let keep_live =
            st.paths_dirty && st.client.as_ref().is_some_and(BulkClient::is_any_healthy);
          if keep_live {
            current = st.client.clone();
            need_describe = physical.filter(|_| st.drives.is_none());
          } else {
            // The client and mount table are published together. Cancelling this
            // flight drops both, so a late response cannot update a new generation.
            current = st.client.take().filter(|c| c.is_any_healthy());
            st.drives = None;
          }
          start_ep_gen = st.endpoint_gen;
          st.connecting = true;
          st.last_err = None;
          st.connect_seq = st.connect_seq.wrapping_add(1).max(1);
          None
        } else {
          Some(st.connect_seq)
        }
      };

      let Some(observed_seq) = wait_seq else {
        let mut guard = ConnectFlightGuard(self, true);
        let res = self.establish(current, need_describe, start_ep_gen).await;
        let out = self.inner.borrow_mut().finish_establish(res, start_ep_gen);
        guard.1 = false;
        self.connect_notify.notify_waiter_li();
        if let Some(res) = out {
          return res;
        }
        continue;
      };

      while {
        let st = self.inner.borrow();
        st.connecting && st.connect_seq == observed_seq
      } {
        self.connect_notify.notified().await;
      }

      let st = self.inner.borrow();
      if st.connect_seq == observed_seq
        && let Some(err) = &st.last_err
      {
        return Err(ObjErr::Backend(err.clone()));
      }
    }
  }
}

pub(crate) type ReconnectFut<'a, C> =
  Pin<Box<dyn Future<Output = ObjResult<(u64, BulkClient<C>)>> + 'a>>;

pub(crate) enum RemoteEndpoint<D: UdpDriver, C: RpcConn = PlainConn<D>> {
  Static(BulkClient<C>, u16),
  Pool(Rc<ObjPeerConn<D, C>>),
  Volume(Rc<ObjPeerConn<D, C>>, [u8; 16], Duration),
}

impl<D: UdpDriver + 'static, C: RpcConn + 'static> RemoteEndpoint<D, C> {
  pub(crate) const fn can_reconnect(&self) -> bool {
    !matches!(self, Self::Static(..))
  }

  pub(crate) fn slot(&self, generation: u64) -> ObjResult<u16> {
    match self {
      Self::Static(_, id) => Ok(*id),
      Self::Pool(_) => Ok(POOL_DRIVE_ID),
      Self::Volume(conn, uuid, _) => {
        let state = conn.inner.borrow();
        if state.gen_id != generation {
          return Err(ObjErr::Backend("stale object connection".into()));
        }
        state
          .drives
          .as_ref()
          .and_then(|d| d.lookup(uuid))
          .ok_or_else(|| ObjErr::Backend("expected physical volume is not mounted".into()))
      }
    }
  }

  pub(crate) fn try_cached(&self) -> Option<(u64, BulkClient<C>)> {
    match self {
      Self::Static(client, _) => Some((0, client.clone())),
      Self::Pool(conn) => conn.try_cached(false),
      Self::Volume(conn, ..) => conn.try_cached(true),
    }
  }

  pub(crate) fn reconnect(&self) -> ReconnectFut<'_, C> {
    match self {
      Self::Static(client, _) => Box::pin(async move { Ok((0, client.clone())) }),
      Self::Pool(conn) => Box::pin(conn.connect_or_wait(None)),
      Self::Volume(conn, _, timeout) => Box::pin(conn.connect_or_wait(Some(*timeout))),
    }
  }

  pub(crate) fn invalidate(&self, gen_id: u64) {
    if let Self::Pool(conn) | Self::Volume(conn, ..) = self {
      conn.invalidate_if_gen(gen_id);
    }
  }

  pub(crate) fn note_call_success(&self, gen_id: u64) {
    if let Self::Pool(conn) | Self::Volume(conn, ..) = self {
      conn.note_call_success(gen_id);
    }
  }

  pub(crate) fn should_evict_stream_limit(&self, gen_id: u64) -> bool {
    match self {
      Self::Pool(conn) | Self::Volume(conn, ..) => conn.should_evict_stream_limit(gen_id),
      Self::Static(..) => false,
    }
  }
}

/// Returns `true` when `err` indicates the underlying transport or peer generation is dead.
pub(crate) const fn is_conn_dead_err(err: &RpcErr) -> bool {
  matches!(
    err,
    RpcErr::Closed | RpcErr::Draining | RpcErr::Transport(_)
  )
}

pub(crate) const fn is_reconnectable_err(err: &RpcErr) -> bool {
  is_conn_dead_err(err) || matches!(err, RpcErr::Timeout)
}
