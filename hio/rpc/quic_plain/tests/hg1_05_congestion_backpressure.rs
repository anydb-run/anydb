//! Regression tests for HG1_05: outbound queue cap, congestion backoff,
//! packet-number stability under sustained `WouldBlock`, and timeout pool recycling.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{Future, pending},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use hio_exec::{Executor, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_core::packet::{self, PacketKind};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_trait::{
  BufResult, Cap, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult,
  NetDriver, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

struct CongestionTxDriver {
  inner: Rc<PlatDriver>,
  client_addr: RefCell<Option<SocketAddr>>,
  block_all: Cell<bool>,
  force_fallback: Cell<bool>,
  hang_fallback: Cell<bool>,
  blocked_attempts: Cell<u64>,
  captured_short_pns: RefCell<Vec<u64>>,
}

impl CongestionTxDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      client_addr: RefCell::new(None),
      block_all: Cell::new(false),
      force_fallback: Cell::new(false),
      hang_fallback: Cell::new(false),
      blocked_attempts: Cell::new(0),
      captured_short_pns: RefCell::new(Vec::new()),
    }
  }

  fn set_client(&self, addr: SocketAddr) {
    *self.client_addr.borrow_mut() = Some(addr);
  }

  fn is_client_sock(&self, sock: &<PlatDriver as NetDriver>::Sock) -> bool {
    let Some(target) = *self.client_addr.borrow() else {
      return false;
    };
    self.inner.udp_local_addr(sock).ok() == Some(target)
  }

  fn record_short_pns(&self, pkt_li: &[&[u8]]) {
    let mut pns = self.captured_short_pns.borrow_mut();
    for pkt in pkt_li {
      if let Ok(meta) = packet::parse(pkt, 0, 8)
        && meta.kind == PacketKind::Short
      {
        let pn_len = usize::from(pkt[0] & 0x3) + 1;
        if let Some(bytes) = pkt.get(meta.pn_off..meta.pn_off + pn_len) {
          let mut val = 0_u64;
          for b in bytes {
            val = (val << 8) | u64::from(*b);
          }
          pns.push(val);
        }
      }
    }
  }
}

impl IoDriver for CongestionTxDriver {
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

impl NetDriver for CongestionTxDriver {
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

impl UdpDriver for CongestionTxDriver {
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
    self.inner.udp_send_to(sock, buf, addr)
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
    let client = self.is_client_sock(sock);
    let block = client && self.block_all.get();
    let hang = client && self.hang_fallback.get();
    async move {
      if hang {
        let _keep = batch;
        pending::<()>().await;
        unreachable!();
      }
      if block {
        self
          .blocked_attempts
          .set(self.blocked_attempts.get().saturating_add(1));
        return (Err(IoError::new(ErrorKind::WouldBlock)), batch);
      }
      self.inner.udp_send_batch(sock, batch).await
    }
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_gso(sock, buf, addr, seg_size)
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
    if self.is_client_sock(sock) {
      if self.force_fallback.get() {
        return None;
      }
      if self.block_all.get() {
        self
          .blocked_attempts
          .set(self.blocked_attempts.get().saturating_add(1));
        return Some(Err(IoError::new(ErrorKind::WouldBlock)));
      }
      self.record_short_pns(pkt_li);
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
    if self.is_client_sock(sock) {
      if self.force_fallback.get() {
        return None;
      }
      if self.block_all.get() {
        self
          .blocked_attempts
          .set(self.blocked_attempts.get().saturating_add(1));
        return Some(Err(IoError::new(ErrorKind::WouldBlock)));
      }
      self.record_short_pns(seg_li);
    }
    self.inner.try_send_gso(sock, seg_li, addr, seg_size)
  }
}

fn run_with_drv<F, Fut>(f: F) -> Fut::Output
where
  F: FnOnce(Rc<CongestionTxDriver>, NetCore<CongestionTxDriver>) -> Fut,
  Fut: Future,
{
  let (raw, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let drv = Rc::new(CongestionTxDriver::new(raw));
  let core = NetCore::new(Rc::clone(&drv));
  Executor::new(Rc::clone(&drv)).block_on(f(drv, core))
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[test]
fn sustained_would_block_backs_off_bounds_out_and_preserves_pn() {
  run_with_drv(|drv, core| {
    Box::pin(async move {
      let srv_cfg = PlainCfg::new(DcidRoute::new(0, 1))
        .with_max_data(4 * 1024 * 1024)
        .with_stream_window(2 * 1024 * 1024);
      let cli_cfg = PlainCfg::new(DcidRoute::new(0, 2))
        .with_max_data(4 * 1024 * 1024)
        .with_stream_window(2 * 1024 * 1024);
      let srv = PlainEndpoint::bind(core.clone(), loopback(), srv_cfg).expect("bind srv");
      let srv_addr = srv.local_addr().expect("srv addr");

      let srv_task = spawn_local(async move {
        let conn = srv.accept().await.expect("accept");
        let mut st = conn.accept_bidi().await.expect("accept bidi");
        let data = st.read_to_end().await.expect("read");
        st.send_and_finish(&data).await.expect("echo");
      });

      let cli = PlainEndpoint::bind(core, loopback(), cli_cfg).expect("bind cli");
      drv.set_client(cli.local_addr().expect("cli addr"));
      let conn = cli.connect(srv_addr).await.expect("connect");

      let mut st = conn.open_bidi().expect("open bidi");
      drv.block_all.set(true);
      drv.blocked_attempts.set(0);
      drv.captured_short_pns.borrow_mut().clear();

      // Queue large stream traffic while UDP sends continuously hit WouldBlock.
      let payload = vec![0xab_u8; 192 * 1024];
      for chunk in payload.chunks(4096) {
        st.send(chunk).await.expect("send chunk");
      }
      st.finish().await.expect("finish");

      sleep(Duration::from_millis(20)).await;
      let stats_mid = cli.stats();
      let attempts_mid = drv.blocked_attempts.get();
      let started = Instant::now();
      while started.elapsed() < Duration::from_millis(250) {
        // Repeatedly poke tx_dirty via new stream opens to ensure tx_dirty cannot
        // defeat congestion backoff.
        let _ = conn.open_bidi();
        sleep(Duration::from_millis(25)).await;
      }
      let stats_end = cli.stats();
      let attempts_delta = drv.blocked_attempts.get() - attempts_mid;
      let polls_delta = stats_end.tx_conn_polls - stats_mid.tx_conn_polls;

      assert!(
        polls_delta <= 8,
        "tx_task must not spin-poll connections while congested: polls_delta={polls_delta}"
      );
      assert!(
        attempts_delta <= 20,
        "tx_task must back off exponentially on WouldBlock: attempts_delta={attempts_delta}"
      );
      assert!(
        stats_end.pool_misses <= 128,
        "out queue buffers must stay bounded by OUT_QUEUE_CAP: misses={}",
        stats_end.pool_misses
      );

      drv.block_all.set(false);
      let echoed = timeout(Duration::from_secs(5), st.read_to_end())
        .await
        .expect("echo timeout")
        .expect("read echoed");
      assert_eq!(echoed, payload);

      let max_pn = drv
        .captured_short_pns
        .borrow()
        .iter()
        .copied()
        .max()
        .unwrap_or(0);
      assert!(
        max_pn < 512,
        "packet numbers must not advance spuriously during WouldBlock: max_pn={max_pn}"
      );

      timeout(Duration::from_secs(3), srv_task)
        .await
        .expect("srv timeout")
        .expect("srv task");
    })
  });
}

#[test]
fn multi_conn_would_block_enforces_hard_out_queue_cap() {
  run_with_drv(|drv, core| {
    Box::pin(async move {
      let srv = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 1)),
      )
      .expect("bind srv");
      let srv_addr = srv.local_addr().expect("srv addr");

      let srv_task = spawn_local(async move {
        let mut tasks = Vec::new();
        for _ in 0..16 {
          let conn = srv.accept().await.expect("accept");
          tasks.push(spawn_local(async move {
            let mut st = conn.accept_bidi().await.expect("accept bidi");
            let data = st.read_to_end().await.expect("read");
            st.send_and_finish(&data).await.expect("echo");
          }));
        }
        for t in tasks {
          t.await.expect("echo join");
        }
      });

      let cli = PlainEndpoint::bind(core, loopback(), PlainCfg::new(DcidRoute::new(0, 2)))
        .expect("bind cli");
      drv.set_client(cli.local_addr().expect("cli addr"));

      let mut conns = Vec::with_capacity(16);
      for _ in 0..16 {
        conns.push(cli.connect(srv_addr).await.expect("connect"));
      }

      drv.block_all.set(true);
      let mut streams = Vec::with_capacity(16);
      for (idx, conn) in conns.iter().enumerate() {
        let mut st = conn.open_bidi().expect("open bidi");
        let data = vec![idx as u8 + 1; 20 * 1024];
        st.send_and_finish(&data).await.expect("send");
        streams.push((st, data));
      }

      sleep(Duration::from_millis(120)).await;
      let stats_blocked = cli.stats();
      // Initial handshake already allocated a few buffers; total misses while
      // 16 connections queue >256 packets must remain bounded by OUT_QUEUE_CAP (128).
      assert!(
        stats_blocked.pool_misses <= 144,
        "multi-conn out queue must stay capped: pool_misses={}",
        stats_blocked.pool_misses
      );

      drv.block_all.set(false);
      for (mut st, expected) in streams {
        let got = timeout(Duration::from_secs(5), st.read_to_end())
          .await
          .expect("echo timeout")
          .expect("read");
        assert_eq!(got, expected);
      }

      timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("srv timeout")
        .expect("srv task");
    })
  });
}

#[test]
fn send_timeout_recycles_all_borrowed_buffers_back_to_pool() {
  run_with_drv(|drv, core| {
    Box::pin(async move {
      let srv = PlainEndpoint::bind(
        core.clone(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 1)),
      )
      .expect("bind srv");
      let srv_addr = srv.local_addr().expect("srv addr");
      let srv_task = spawn_local(async move {
        let _conn = srv.accept().await;
        pending::<()>().await;
      });

      let cli = PlainEndpoint::bind(
        core,
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 2)).with_idle_timeout(Duration::from_secs(30)),
      )
      .expect("bind cli");
      drv.set_client(cli.local_addr().expect("cli addr"));
      let conn = cli.connect(srv_addr).await.expect("connect");

      drv.force_fallback.set(true);
      drv.hang_fallback.set(true);

      // Round 1: fill a fallback batch and let SEND_TIMEOUT (200ms) drop it.
      let mut st1 = conn.open_bidi().expect("open bidi 1");
      st1
        .send_and_finish(&vec![0x11_u8; 8 * 1024])
        .await
        .expect("send 1");
      sleep(Duration::from_millis(280)).await;
      let after_r1 = cli.stats();
      assert!(
        after_r1.send_timeouts >= 1,
        "expected first SEND_TIMEOUT, got {after_r1:?}"
      );
      assert!(
        after_r1.tx_dropped_pkts >= 1,
        "expected dropped packets recorded on timeout, got {after_r1:?}"
      );

      // Round 2 & 3: send smaller single-packet bursts; every borrowed Vec from
      // round 1's timed-out batch must have returned to PacketPool, so
      // pool_misses must not grow while pool_hits increases.
      let misses_before_r2 = after_r1.pool_misses;
      let hits_before_r2 = after_r1.pool_hits;
      let mut pending_streams = VecDeque::new();
      for round in 0..3_u8 {
        let mut st = conn.open_bidi().expect("open bidi");
        st.send_and_finish(&[round + 2; 512]).await.expect("send");
        pending_streams.push_back(st);
        sleep(Duration::from_millis(260)).await;
      }
      let after_r3 = cli.stats();
      assert!(
        after_r3.send_timeouts >= after_r1.send_timeouts + 2,
        "expected additional SEND_TIMEOUTs: before={after_r1:?}, after={after_r3:?}"
      );
      assert_eq!(
        after_r3.pool_misses, misses_before_r2,
        "timed-out batch buffers must recycle into PacketPool without fresh misses"
      );
      assert!(
        after_r3.pool_hits > hits_before_r2,
        "expected recycled buffers to serve subsequent rounds via pool_hits"
      );

      drop(pending_streams);
      srv_task.abort();
    })
  });
}
