//! Regression tests verifying conservative `DEFAULT_MAX_UDP`, `PlainCfg` /
//! `PlainEndpoint` payload bounds, and peer `max_udp_payload_size` negotiation.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use hio_exec::{Executor, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_core::{
  dcid::DCID_LEN,
  packet::{self, PacketKind, decode_pn},
  transport::TransportParam,
};
use hio_quic_plain::{
  DEFAULT_MAX_UDP, DcidRoute, Error, MAX_UDP, MIN_MAX_UDP, PlainCfg, PlainEndpoint, PlainMode,
  PlainProtect,
};
use hio_trait::{
  BufResult, Cap, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult,
  NetDriver, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

const IPV4_UDP_HDR_LEN: usize = 20 + 8;
const IPV6_UDP_HDR_LEN: usize = 40 + 8;
const IPV6_MIN_MTU: usize = 1280;
const OVERLAY_ET0_MTU: usize = 1352;
const OVERLAY_ET0_UDP_CAP: usize = OVERLAY_ET0_MTU - IPV4_UDP_HDR_LEN;

struct MtuEnforcingDriver {
  inner: Rc<PlatDriver>,
  wire_payload_cap: Cell<usize>,
  max_seg_seen: Cell<usize>,
  oversized_drops: Cell<u64>,
  hello_max_udp: RefCell<Vec<u64>>,
}

impl MtuEnforcingDriver {
  fn new(inner: Rc<PlatDriver>, wire_payload_cap: usize) -> Self {
    Self {
      inner,
      wire_payload_cap: Cell::new(wire_payload_cap),
      max_seg_seen: Cell::new(0),
      oversized_drops: Cell::new(0),
      hello_max_udp: RefCell::new(Vec::new()),
    }
  }

  fn inspect_pkt(&self, pkt: &[u8]) -> IoResult<()> {
    let len = pkt.len();
    if len > self.max_seg_seen.get() {
      self.max_seg_seen.set(len);
    }
    if len > self.wire_payload_cap.get() {
      self
        .oversized_drops
        .set(self.oversized_drops.get().saturating_add(1));
      return Err(IoError::new(ErrorKind::MessageTooLong));
    }
    self.maybe_record_hello(pkt);
    Ok(())
  }

  fn maybe_record_hello(&self, pkt: &[u8]) {
    let mut copy = pkt.to_vec();
    let Ok(meta) = packet::parse(&copy, 0, DCID_LEN) else {
      return;
    };
    if meta.kind != PacketKind::Initial {
      return;
    }
    let pn_len = usize::from(copy[0] & 0x3) + 1;
    let Some(pn_bytes) = copy.get(meta.pn_off..meta.pn_off + pn_len) else {
      return;
    };
    let mut truncated = 0_u64;
    for b in pn_bytes {
      truncated = (truncated << 8) | u64::from(*b);
    }
    let pn = decode_pn(None, truncated, pn_len);
    let hlen = meta.pn_off + pn_len;
    let protect = PlainProtect::new(PlainMode::Crc32c);
    let Ok(plain) = packet::decrypt(&protect, &mut copy[..meta.end], hlen, pn) else {
      return;
    };
    if plain.len() < 4 || plain[0] != 0x50 || !(1..=3).contains(&plain[1]) {
      return;
    }
    let body_len = u16::from_le_bytes([plain[2], plain[3]]) as usize;
    let Some(body) = plain.get(4..4 + body_len) else {
      return;
    };
    if let Ok(params) = TransportParam::decode(body) {
      self
        .hello_max_udp
        .borrow_mut()
        .push(params.max_udp_payload_size);
    }
  }
}

impl IoDriver for MtuEnforcingDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;
  const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    self.inner.raw_poll_handle()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl NetDriver for MtuEnforcingDriver {
  type UnboundSock = <PlatDriver as NetDriver>::UnboundSock;
  type Sock = <PlatDriver as NetDriver>::Sock;
  type BufPool = <PlatDriver as NetDriver>::BufPool;
  type ManagedBuf = <PlatDriver as NetDriver>::ManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    self.inner.sock_open(domain, ty, cfg)
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    self.inner.sock_adopt(unbound)
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    self.inner.buf_pool_new(buf_cap, buf_len)
  }

  fn buf_acquire(&self, pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    self.inner.buf_acquire(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.sock_close(sock)
  }

  fn sock_drop(&self, sock: Self::Sock) {
    self.inner.sock_drop(sock);
  }
}

impl UdpDriver for MtuEnforcingDriver {
  fn udp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.udp_bind(sock, addr)
  }

  fn udp_connect(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.udp_connect(sock, addr)
  }

  fn udp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.udp_local_addr(sock)
  }

  fn set_gro(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    self.inner.set_gro(sock, enabled)
  }

  fn gso_max_seg(&self, sock: &Self::Sock) -> u16 {
    self.inner.gso_max_seg(sock)
  }

  fn set_tos_ecn(&self, sock: &Self::Sock, tos: u8) -> IoResult<()> {
    self.inner.set_tos_ecn(sock, tos)
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    self.inner.udp_recv_from(sock, buf)
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_recv_connected(sock, buf)
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let check = self.inspect_pkt(buf.as_init());
    async move {
      if let Err(err) = check {
        return (Err(err), buf);
      }
      self.inner.udp_send_to(sock, buf, addr).await
    }
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_recv_batch(sock, batch)
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_batch(sock, batch)
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let seg = usize::from(seg_size).max(1);
    let mut check = Ok(());
    for chunk in buf.as_init().chunks(seg) {
      if let Err(err) = self.inspect_pkt(chunk) {
        check = Err(err);
        break;
      }
    }
    async move {
      if let Err(err) = check {
        return (Err(err), buf);
      }
      self.inner.udp_send_gso(sock, buf, addr, seg_size).await
    }
  }

  fn try_recv_from(
    &self,
    sock: &Self::Sock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    self.inner.try_recv_from(sock, buf)
  }

  fn try_recv_connected(&self, sock: &Self::Sock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    self.inner.try_recv_connected(sock, buf)
  }

  fn try_send_to(
    &self,
    sock: &Self::Sock,
    buf: &[u8],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    if let Err(err) = self.inspect_pkt(buf) {
      return Some(Err(err));
    }
    self.inner.try_send_to(sock, buf, addr)
  }

  fn try_recv_batch(
    &self,
    sock: &Self::Sock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    self.inner.try_recv_batch(sock, buf_li, meta_li)
  }

  fn try_send_batch(
    &self,
    sock: &Self::Sock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    for pkt in pkt_li {
      if let Err(err) = self.inspect_pkt(pkt) {
        return Some(Err(err));
      }
    }
    self.inner.try_send_batch(sock, pkt_li, addr_li)
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    let seg_cap = usize::from(seg_size).max(1);
    if seg_cap > self.max_seg_seen.get() {
      self.max_seg_seen.set(seg_cap);
    }
    for pkt in seg_li {
      if let Err(err) = self.inspect_pkt(pkt) {
        return Some(Err(err));
      }
    }
    self.inner.try_send_gso(sock, seg_li, addr, seg_size)
  }
}

fn run_with_drv<F, Fut>(wire_cap: usize, f: F) -> Fut::Output
where
  F: FnOnce(Rc<MtuEnforcingDriver>, NetCore<MtuEnforcingDriver>) -> Fut,
  Fut: Future,
{
  let (raw, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let drv = Rc::new(MtuEnforcingDriver::new(raw, wire_cap));
  let core = NetCore::new(Rc::clone(&drv));
  Executor::new(Rc::clone(&drv)).block_on(f(drv, core))
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[test]
fn default_plain_cfg_and_wire_datagrams_fit_overlay_mtu() {
  let default_cfg = PlainCfg::new(DcidRoute::new(0, 0));
  assert_eq!(default_cfg.max_udp, DEFAULT_MAX_UDP);
  assert!(default_cfg.max_udp <= 1200);
  assert!(default_cfg.max_udp + IPV4_UDP_HDR_LEN <= OVERLAY_ET0_MTU);
  assert!(default_cfg.max_udp + IPV6_UDP_HDR_LEN <= IPV6_MIN_MTU);

  run_with_drv(OVERLAY_ET0_UDP_CAP, |drv, core| {
    Box::pin(async move {
      let srv_cfg = PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_max_data(4 * 1024 * 1024)
        .with_stream_window(2 * 1024 * 1024);
      let cli_cfg = PlainCfg::new(DcidRoute::new(0, 2))
        .with_mode(PlainMode::Crc32c)
        .with_max_data(4 * 1024 * 1024)
        .with_stream_window(2 * 1024 * 1024);
      let srv = PlainEndpoint::bind(core.clone(), loopback(), srv_cfg).expect("bind srv");
      let cli = PlainEndpoint::bind(core, loopback(), cli_cfg).expect("bind cli");
      assert_eq!(srv.max_udp(), DEFAULT_MAX_UDP);
      assert_eq!(cli.max_udp(), DEFAULT_MAX_UDP);
      let srv_addr = srv.local_addr().expect("srv addr");

      let payload: Vec<u8> = (0..512 * 1024).map(|i| (i % 251) as u8).collect();
      let expected = payload.clone();
      let srv_task = spawn_local(async move {
        let conn = srv.accept().await.expect("accept");
        let mut st = conn.accept_bidi().await.expect("accept bidi");
        let data = st.read_to_end().await.expect("srv read");
        assert_eq!(data, expected);
        st.send_and_finish(b"ok").await.expect("srv reply");
      });

      let conn = cli.connect(srv_addr).await.expect("connect");
      let mut st = conn.open_bidi().expect("open bidi");
      st.send_and_finish(&payload).await.expect("cli send 512k");
      let reply = timeout(Duration::from_secs(5), st.read_to_end())
        .await
        .expect("reply timeout")
        .expect("reply read");
      assert_eq!(reply, b"ok");
      timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("srv timeout")
        .expect("srv join");

      let hello_li = drv.hello_max_udp.borrow();
      assert!(
        !hello_li.is_empty(),
        "expected Initial hello transport parameters on wire"
      );
      for &advertised in hello_li.iter() {
        assert_eq!(advertised, DEFAULT_MAX_UDP as u64);
      }
      assert_eq!(drv.oversized_drops.get(), 0);
      assert!(
        drv.max_seg_seen.get() <= DEFAULT_MAX_UDP,
        "observed wire segment {} exceeds DEFAULT_MAX_UDP {}",
        drv.max_seg_seen.get(),
        DEFAULT_MAX_UDP
      );
    })
  });
}

#[test]
fn explicit_max_udp_bounds_and_peer_negotiation() {
  let route = DcidRoute::new(0, 0);
  assert_eq!(PlainCfg::new(route).with_max_udp(0).max_udp, MIN_MAX_UDP);
  assert_eq!(PlainCfg::new(route).with_max_udp(512).max_udp, MIN_MAX_UDP);
  assert_eq!(
    PlainCfg::new(route).with_max_udp(MIN_MAX_UDP - 1).max_udp,
    MIN_MAX_UDP
  );
  assert_eq!(PlainCfg::new(route).with_max_udp(1300).max_udp, 1300);
  assert_eq!(PlainCfg::new(route).with_max_udp(MAX_UDP).max_udp, MAX_UDP);
  assert_eq!(
    PlainCfg::new(route).with_max_udp(MAX_UDP + 1).max_udp,
    MAX_UDP
  );
  assert_eq!(
    PlainCfg::new(route).with_max_udp(usize::MAX).max_udp,
    MAX_UDP
  );

  run_with_drv(1400, |drv, core| {
    Box::pin(async move {
      for bad in [0, 1, MIN_MAX_UDP - 1, MAX_UDP + 1] {
        let mut bad_cfg = PlainCfg::new(DcidRoute::new(0, 0));
        bad_cfg.max_udp = bad;
        let err = PlainEndpoint::bind(core.clone(), loopback(), bad_cfg).err();
        assert!(
          matches!(err, Some(Error::Config(_))),
          "out-of-range max_udp={bad} must fail with Error::Config, got {err:?}"
        );
      }

      let valid_1300 = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 0)).with_max_udp(1300),
      )
      .expect("bind 1300");
      assert_eq!(valid_1300.max_udp(), 1300);
      drop(valid_1300);

      let valid_max = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 0)).with_max_udp(MAX_UDP),
      )
      .expect("bind MAX_UDP");
      assert_eq!(valid_max.max_udp(), MAX_UDP);
      drop(valid_max);

      // Server allows 1400 B while client restricts peer to 1200 B; server
      // transmissions must negotiate down to min(1400, 1200) = 1200 B.
      drv.wire_payload_cap.set(1200);
      let srv = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 1))
          .with_mode(PlainMode::Crc32c)
          .with_max_udp(1400)
          .with_max_data(1024 * 1024)
          .with_stream_window(512 * 1024),
      )
      .expect("bind srv 1400");
      assert_eq!(srv.max_udp(), 1400);
      let srv_addr = srv.local_addr().expect("srv addr");

      let cli = PlainEndpoint::bind(
        core,
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 2))
          .with_mode(PlainMode::Crc32c)
          .with_max_udp(1200)
          .with_max_data(1024 * 1024)
          .with_stream_window(512 * 1024),
      )
      .expect("bind cli 1200");
      assert_eq!(cli.max_udp(), 1200);

      let payload = vec![0x5a_u8; 64 * 1024];
      let srv_payload = payload.clone();
      let srv_task = spawn_local(async move {
        let conn = srv.accept().await.expect("accept");
        let mut st = conn.accept_bidi().await.expect("accept bidi");
        let req = st.read_to_end().await.expect("read req");
        assert_eq!(req, b"send");
        st.send_and_finish(&srv_payload).await.expect("send 64k");
      });

      let conn = cli.connect(srv_addr).await.expect("connect");
      let mut st = conn.open_bidi().expect("open bidi");
      st.send_and_finish(b"send").await.expect("send req");
      let got = timeout(Duration::from_secs(5), st.read_to_end())
        .await
        .expect("read timeout")
        .expect("read 64k");
      assert_eq!(got, payload);
      timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("srv timeout")
        .expect("srv join");

      assert_eq!(drv.oversized_drops.get(), 0);
      assert!(
        drv.max_seg_seen.get() <= 1200,
        "negotiated wire segment {} exceeded client 1200 B cap",
        drv.max_seg_seen.get()
      );
    })
  });
}
