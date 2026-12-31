//! Unix-domain bulk scene.

use super::*;

/// Unix domain bulk stream through one drained connection.
///
/// Both endpoints share the case runtime. A bulk transfer wakes the peer once
/// per socket-buffer refill, so a dedicated server thread would time the
/// cross-core handoff instead of the transport; the async peer harnesses that
/// report this scene drive both ends on one thread as well. The two connections
/// persist across batches; the listener only covers the first accept.
#[cfg(unix)]
pub(super) struct Uds64k {
  /// Runtime owning the client and the server task.
  rt: HioRt,
  /// Client connection reused across batches.
  sock: Option<UnixStream<PlatDriver>>,
  /// Server connection reused across batches.
  srv_sock: Option<UnixStream<PlatDriver>>,
  /// Socket path bound on `prep` and removed when the case drops.
  path: Option<PathBuf>,
}

#[cfg(unix)]
impl Uds64k {
  /// Builds the case without binding a listener or creating a socket file.
  pub(super) fn new() -> Self {
    Self {
      rt: HioRt::new(),
      sock: None,
      srv_sock: None,
      path: None,
    }
  }
}

#[cfg(unix)]
impl Drop for Uds64k {
  fn drop(&mut self) {
    let sock = self.sock.take();
    let srv_sock = self.srv_sock.take();
    if sock.is_some() || srv_sock.is_some() {
      // The harness owns the case outside `run`, so this never re-enters a
      // runtime that is already driving.
      self.rt.drive(async move {
        if let Some(sock) = srv_sock {
          let _ = sock.close().await;
        }
        if let Some(sock) = sock {
          let _ = sock.close().await;
        }
      });
    }
    if let Some(path) = self.path.take() {
      let _ = remove_file(path);
    }
  }
}

#[cfg(unix)]
impl SyncCase for Uds64k {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn prep(&mut self) {
    if self.sock.is_some() {
      return;
    }
    let path = uds_path("hio");
    let _ = remove_file(&path);
    self.path = Some(path.clone());
    let driver = Rc::clone(self.rt.driver());
    let (sock, srv_sock) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let listener = UnixListener::bind(core.clone(), &path).expect("bind uds server");
      let sock = UnixStream::connect(core, &path).await.expect("uds connect");
      let srv_sock = listener.accept().await.expect("uds accept");
      let _ = listener.close().await;
      (sock, srv_sock)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
  }
  fn run(&mut self, _iter: u64) -> u64 {
    let mut sock = self.sock.take().expect("uds client built by prep");
    let mut srv_sock = self.srv_sock.take().expect("uds server built by prep");
    let (sock, srv_sock, moved) = self.rt.drive(async move {
      let server = hio::spawn_local(async move {
        let mut buf = vec![0_u8; CHUNK];
        let mut left = TOTAL;
        while left > 0 {
          let (res, back) = AsyncReadRent::read(&mut srv_sock, buf).await;
          let got = res.expect("uds server read");
          assert!(got > 0, "unexpected EOF in uds pipe");
          buf = back;
          black_box(&buf[..got]);
          left -= got as u64;
        }
        srv_sock
      });
      let mut buf = vec![0x44_u8; CHUNK];
      let mut moved = 0_u64;
      for _ in 0..TOTAL / CHUNK as u64 {
        let (res, back) = sock.write_all(buf).await;
        res.expect("uds write_all");
        buf = back;
        moved += CHUNK as u64;
      }
      let srv_sock = server.await.expect("uds server task");
      (sock, srv_sock, moved)
    });
    self.sock = Some(sock);
    self.srv_sock = Some(srv_sock);
    moved
  }
}
