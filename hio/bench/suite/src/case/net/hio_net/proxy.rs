//! L4 stream proxy scene.

use super::*;

/// L4 stream proxy moving 4 KiB frames between client and backend.
pub(super) struct TcpProxy4k {
  /// Client connection reused across batches.
  sock: Option<TcpStream<PlatDriver>>,
  /// Proxy side of the client connection.
  proxy_sock: Option<TcpStream<PlatDriver>>,
  /// Proxy side of the upstream connection.
  proxy_up: Option<TcpStream<PlatDriver>>,
  /// Backend side of the upstream connection.
  backend_sock: Option<TcpStream<PlatDriver>>,
  /// Runtime that drives all three ends.
  rt: HioRt,
}

impl TcpProxy4k {
  /// Builds the case without binding listeners or opening sockets.
  pub(super) fn new() -> Self {
    Self {
      sock: None,
      proxy_sock: None,
      proxy_up: None,
      backend_sock: None,
      rt: HioRt::new(),
    }
  }
}

impl SyncCase for TcpProxy4k {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn prep(&mut self) {
    if self.sock.is_some() {
      return;
    }
    let driver = Rc::clone(self.rt.driver());
    let (sock, proxy_sock, proxy_up, backend_sock) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let backend_listener = TcpListener::bind(core.clone(), LOOPBACK).expect("bind backend");
      let backend_addr = backend_listener.local_addr().expect("backend addr");
      let proxy_listener = TcpListener::bind(core.clone(), LOOPBACK).expect("bind proxy");
      let addr = proxy_listener.local_addr().expect("proxy addr");
      let sock = TcpStream::connect(core.clone(), addr)
        .await
        .expect("connect proxy");
      sock.set_nodelay(true).expect("proxy client nodelay");
      let (proxy_sock, _) = proxy_listener.accept().await.expect("accept proxy client");
      proxy_sock.set_nodelay(true).expect("proxy client nodelay");
      let _ = proxy_listener.close().await;
      let proxy_up = TcpStream::connect(core, backend_addr)
        .await
        .expect("proxy backend connect");
      proxy_up.set_nodelay(true).expect("proxy backend nodelay");
      let (backend_sock, _) = backend_listener.accept().await.expect("accept backend");
      backend_sock.set_nodelay(true).expect("backend nodelay");
      let _ = backend_listener.close().await;
      (sock, proxy_sock, proxy_up, backend_sock)
    });
    self.sock = Some(sock);
    self.proxy_sock = Some(proxy_sock);
    self.proxy_up = Some(proxy_up);
    self.backend_sock = Some(backend_sock);
  }
  fn run(&mut self, iter: u64) -> u64 {
    let mut sock = self.sock.take().expect("proxy client built by prep");
    let mut proxy_sock = self
      .proxy_sock
      .take()
      .expect("proxy client end built by prep");
    let mut proxy_up = self.proxy_up.take().expect("proxy upstream built by prep");
    let mut backend_sock = self
      .backend_sock
      .take()
      .expect("proxy backend end built by prep");
    let (sock, proxy_sock, proxy_up, backend_sock) = self.rt.drive(async move {
      let backend = hio::spawn_local(async move {
        let mut buf = vec![0_u8; PROXY_CHUNK];
        for _ in 0..iter {
          let (res, back) = backend_sock.read_exact(buf).await;
          res.expect("backend read");
          let (res, back) = backend_sock.write_all(back).await;
          res.expect("backend write");
          buf = back;
        }
        backend_sock
      });
      let proxy = hio::spawn_local(async move {
        let mut up = vec![0_u8; PROXY_CHUNK];
        let mut down = vec![0_u8; PROXY_CHUNK];
        for _ in 0..iter {
          let (res, back) = proxy_sock.read_exact(up).await;
          res.expect("proxy client read");
          up = back;
          let (res, back) = proxy_up.write_all(up).await;
          res.expect("proxy backend write");
          up = back;
          let (res, back) = proxy_up.read_exact(down).await;
          res.expect("proxy backend read");
          down = back;
          let (res, back) = proxy_sock.write_all(down).await;
          res.expect("proxy client write");
          down = back;
        }
        (proxy_sock, proxy_up)
      });
      let mut buf = vec![0x41_u8; PROXY_CHUNK];
      for _ in 0..iter {
        let (res, back) = sock.write_all(buf).await;
        res.expect("proxy client write");
        let (res, back) = sock.read_exact(back).await;
        res.expect("proxy client read");
        buf = back;
        assert_eq!(buf[0], 0x41, "proxy payload");
      }
      let (proxy_sock, proxy_up) = proxy.await.expect("proxy task");
      let backend_sock = backend.await.expect("backend task");
      (sock, proxy_sock, proxy_up, backend_sock)
    });
    self.sock = Some(sock);
    self.proxy_sock = Some(proxy_sock);
    self.proxy_up = Some(proxy_up);
    self.backend_sock = Some(backend_sock);
    iter
  }
}
