//! Bulk pipe and connection-churn scenes.

use super::*;

/// Bulk one-way stream through one drained connection.
///
/// Both endpoints share the case runtime, matching the async peers of this
/// scene: a bulk transfer wakes the peer once per socket-buffer refill, so a
/// dedicated server thread would time the cross-core handoff. The two
/// connections persist across batches; the listener only covers the first
/// accept.
pub(super) struct Pipe64k {
  /// Runtime owning the client and the server task.
  rt: HioRt,
  /// Client connection reused across batches.
  sock: Option<TcpStream<PlatDriver>>,
  /// Server connection reused across batches.
  srv_sock: Option<TcpStream<PlatDriver>>,
}

impl Pipe64k {
  /// Builds the case without binding a listener or opening sockets.
  pub(super) fn new() -> Self {
    Self {
      rt: HioRt::new(),
      sock: None,
      srv_sock: None,
    }
  }
}

impl Drop for Pipe64k {
  fn drop(&mut self) {
    let sock = self.sock.take();
    let srv_sock = self.srv_sock.take();
    if sock.is_none() && srv_sock.is_none() {
      return;
    }
    // The harness owns the case outside `run`, so this never re-enters a runtime
    // that is already driving.
    self.rt.drive(async move {
      if let Some(sock) = srv_sock {
        let _ = sock.close().await;
      }
      if let Some(sock) = sock {
        let _ = sock.close().await;
      }
    });
  }
}

impl SyncCase for Pipe64k {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn prep(&mut self) {
    if self.sock.is_some() {
      return;
    }
    let driver = Rc::clone(self.rt.driver());
    let (sock, srv_sock) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let listener = TcpListener::bind(core.clone(), LOOPBACK).expect("bind pipe server");
      let addr = listener.local_addr().expect("pipe server addr");
      let sock = TcpStream::connect(core, addr).await.expect("connect pipe");
      sock.set_nodelay(true).expect("pipe client nodelay");
      let (srv_sock, _) = listener.accept().await.expect("accept pipe");
      srv_sock.set_nodelay(true).expect("pipe nodelay");
      let _ = listener.close().await;
      (sock, srv_sock)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
  }
  fn run(&mut self, _iter: u64) -> u64 {
    let mut sock = self.sock.take().expect("pipe client built by prep");
    let mut srv_sock = self.srv_sock.take().expect("pipe server built by prep");
    let (sock, srv_sock, moved) = self.rt.drive(async move {
      let server = hio::spawn_local(async move {
        let mut buf = vec![0_u8; CHUNK];
        let mut left = TOTAL;
        while left > 0 {
          let (res, back) = AsyncReadRent::read(&mut srv_sock, buf).await;
          let got = res.expect("pipe server read");
          assert!(got > 0, "unexpected EOF in pipe");
          buf = back;
          black_box(&buf[..got]);
          left -= got as u64;
        }
        srv_sock
      });
      let mut buf = vec![0x22_u8; CHUNK];
      let mut moved = 0_u64;
      for _ in 0..TOTAL / CHUNK as u64 {
        let (res, back) = sock.write_all(buf).await;
        res.expect("pipe client write_all");
        buf = back;
        moved += CHUNK as u64;
      }
      let srv_sock = server.await.expect("pipe server task");
      (sock, srv_sock, moved)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
    moved
  }
}

/// Connect, one exchange and close, the churn scene.
///
/// Both ends share the case runtime. Every iteration pairs one `connect` with
/// one `accept`, so the two futures wake each other; on separate threads each
/// pair would pay two cross-core handoffs, which is most of the gap this scene
/// used to show against the single-runtime peers (issue 203). The listener is
/// kept across batches and only dropped with the case.
pub(super) struct ConnRate {
  /// Listener the batches accept on.
  listener: Option<TcpListener<PlatDriver>>,
  /// Address the client connects to.
  addr: Option<SocketAddr>,
  /// Runtime that drives both ends.
  rt: HioRt,
}

impl ConnRate {
  /// Builds the case without binding a listener.
  pub(super) fn new() -> Self {
    Self {
      listener: None,
      addr: None,
      rt: HioRt::new(),
    }
  }
}

impl SyncCase for ConnRate {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn prep(&mut self) {
    if self.listener.is_some() {
      return;
    }
    let (listener, addr) = bind_tcp(&self.rt, "bind conn server");
    self.listener = Some(listener);
    self.addr = Some(addr);
  }
  fn run(&mut self, iter: u64) -> u64 {
    let listener = self.listener.take().expect("conn listener built by prep");
    let addr = self.addr.expect("conn addr built by prep");
    let driver = Rc::clone(self.rt.driver());
    let listener = self.rt.drive(async move {
      let core = NetCore::new(driver);
      // The accept and the connect of one iteration are the two halves of the
      // same handshake, so both loops run from one join and never leave this
      // core. Dropping a stream closes its descriptor on the spot, which keeps
      // the close in the timed path exactly like the peers.
      let srv = async {
        let mut buf = vec![0_u8; 1];
        for _ in 0..iter {
          let (mut sock, _) = listener.accept().await.expect("accept conn");
          sock.set_nodelay(true).expect("conn nodelay");
          let (res, back) = sock.read_exact(buf).await;
          res.expect("server conn read");
          let (res, back) = sock.write_all(back).await;
          res.expect("server conn write");
          buf = back;
          drop(sock);
        }
        listener
      };
      let cli = async {
        let mut buf = vec![7_u8; 1];
        for _ in 0..iter {
          let mut sock = TcpStream::connect(core.clone(), addr)
            .await
            .expect("connect conn");
          sock.set_nodelay(true).expect("conn client nodelay");
          let (res, back) = sock.write_all(buf).await;
          res.expect("client conn write");
          let (res, back) = sock.read_exact(back).await;
          res.expect("client conn read");
          buf = back;
          drop(sock);
        }
      };
      hio::join(srv, cli).await.0
    });
    self.listener = Some(listener);
    iter
  }
}
