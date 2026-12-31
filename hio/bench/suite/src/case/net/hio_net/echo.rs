//! Echo scene with its tuning presets and NAPI row.

use super::*;

/// Sequential request round trip over one echo connection.
pub(super) struct Echo64 {
  /// Client connection reused across batches.
  sock: Option<TcpStream<PlatDriver>>,
  /// Server connection reused across batches.
  srv_sock: Option<TcpStream<PlatDriver>>,
  /// Runtime that drives both ends.
  rt: HioRt,
}

impl Echo64 {
  /// Builds the case without opening any socket.
  pub(super) fn new() -> Self {
    Self::with_rt(HioRt::new())
  }

  /// Builds the case around an explicit client runtime without opening any socket.
  pub(super) fn with_rt(rt: HioRt) -> Self {
    Self {
      sock: None,
      srv_sock: None,
      rt,
    }
  }
}

impl SyncCase for Echo64 {
  const NAME: &'static str = "hio";

  fn prep(&mut self) {
    if self.sock.is_some() {
      return;
    }
    let driver = Rc::clone(self.rt.driver());
    let (sock, srv_sock) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let listener = TcpListener::bind(core.clone(), LOOPBACK).expect("bind echo server");
      let addr = listener.local_addr().expect("echo server addr");
      let sock = TcpStream::connect(core, addr).await.expect("connect");
      sock.set_nodelay(true).expect("client nodelay");
      let (srv_sock, _) = listener.accept().await.expect("accept echo");
      srv_sock.set_nodelay(true).expect("echo nodelay");
      let _ = listener.close().await;
      (sock, srv_sock)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let mut sock = self.sock.take().expect("echo client built by prep");
    let mut srv_sock = self.srv_sock.take().expect("echo server built by prep");
    let (sock, srv_sock, cbuf, sbuf) = self.rt.drive(async move {
      let mut cbuf = vec![0x11_u8; MSG];
      let mut sbuf = vec![0_u8; MSG];
      // Both ends are polled from one join, so a round trip never leaves this
      // core and the row measures the transport instead of a cross-core wake.
      let srv = async move {
        for _ in 0..iter {
          let (res, back) = srv_sock.read_exact(sbuf).await;
          res.expect("server read_exact");
          let (res, back) = srv_sock.write_all(back).await;
          res.expect("server write_all");
          sbuf = back;
        }
        (srv_sock, sbuf)
      };
      let cli = async move {
        for _ in 0..iter {
          let (res, back) = sock.write_all(cbuf).await;
          res.expect("client write_all");
          let (res, back) = sock.read_exact(back).await;
          res.expect("client read_exact");
          cbuf = back;
        }
        (sock, cbuf)
      };
      let ((srv_sock, sbuf), (sock, cbuf)) = hio::join(srv, cli).await;
      (sock, srv_sock, cbuf, sbuf)
    });
    black_box(cbuf.as_init());
    black_box(sbuf.as_init());
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
    iter
  }
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
}

macro_rules! echo_case {
  ($ty:ident, $name:literal, $preset:expr) => {
    /// Echo scene measured with one explicit tuning preset.
    pub(super) struct $ty(Echo64);

    impl $ty {
      /// Builds the preset row.
      pub(super) fn new() -> Self {
        Self(Echo64::with_rt(HioRt::with_preset($preset)))
      }
    }

    impl SyncCase for $ty {
      const NAME: &'static str = $name;
      fn prep(&mut self) {
        self.0.prep();
      }
      fn run(&mut self, iter: u64) -> u64 {
        self.0.run(iter)
      }
      fn profile_meta(&self) -> Option<ProfileMeta> {
        self.0.profile_meta()
      }
    }
  };
}

echo_case!(Echo64Latency, "hio-latency", ProfilePreset::Latency);
echo_case!(
  Echo64Throughput,
  "hio-throughput",
  ProfilePreset::Throughput
);
echo_case!(Echo64LowMemory, "hio-lowmem", ProfilePreset::LowMemory);

/// Echo scene measured with NAPI busy polling explicitly enabled.
pub(super) struct Echo64Napi(Echo64);

impl Echo64Napi {
  /// Builds a case whose client runtime has NAPI enabled.
  pub(super) fn new(rt: HioRt) -> Self {
    Self(Echo64::with_rt(rt))
  }
}

impl SyncCase for Echo64Napi {
  const NAME: &'static str = "hio-napi";
  fn prep(&mut self) {
    self.0.prep();
  }
  fn run(&mut self, iter: u64) -> u64 {
    self.0.run(iter)
  }
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.0.rt.profile_meta())
  }
}
