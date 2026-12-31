//! Multi-core echo mesh scene.

use super::*;

/// Upper bound of the mesh worker pairs.
pub(super) const MESH_CORE_MAX: usize = 4;
/// Scene of the multi-core echo mesh.
pub(super) const SCENE_MESH: &str = "net/tcp_echo_mesh";

/// One runtime thread per side of every mesh pair.
pub(super) struct EchoMesh {
  /// Number of client/server pairs.
  core_cnt: usize,
}

impl EchoMesh {
  /// Builds the scene over the detected core count.
  pub(super) fn new() -> Self {
    Self {
      core_cnt: Self::pair_cnt(),
    }
  }

  /// Client/server pairs this host runs, capped by [`MESH_CORE_MAX`].
  pub(super) fn pair_cnt() -> usize {
    available_parallelism()
      .map_or(1, usize::from)
      .min(MESH_CORE_MAX)
  }
}

impl SyncCase for EchoMesh {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    None
  }
  fn run(&mut self, iter: u64) -> u64 {
    let mut rx_li = Vec::with_capacity(self.core_cnt);
    let mut srv_li = Vec::with_capacity(self.core_cnt);
    for _ in 0..self.core_cnt {
      let (addr_tx, addr_rx) = sync_channel::<SocketAddr>(1);
      rx_li.push(addr_rx);
      srv_li.push(thread::spawn(move || {
        let rt = Runtime::new().expect("mesh server runtime");
        let driver = Rc::clone(rt.driver());
        rt.block_on(async move {
          let listener =
            TcpListener::bind(NetCore::new(driver), LOOPBACK).expect("bind mesh server");
          let _ = addr_tx.send(listener.local_addr().expect("mesh server addr"));
          let (mut sock, _) = listener.accept().await.expect("mesh accept");
          sock.set_nodelay(true).expect("mesh server nodelay");
          let mut buf = vec![0_u8; MSG];
          for _ in 0..iter {
            let (res, back) = sock.read_exact(buf).await;
            res.expect("mesh server read");
            let (res, back) = sock.write_all(back).await;
            res.expect("mesh server write");
            buf = back;
          }
          let _ = sock.close().await;
          let _ = listener.close().await;
        });
      }));
    }
    let mut cli_li = Vec::with_capacity(self.core_cnt);
    for addr_rx in rx_li {
      let addr = addr_rx.recv().expect("mesh server port");
      cli_li.push(thread::spawn(move || {
        let rt = Runtime::new().expect("mesh client runtime");
        let driver = Rc::clone(rt.driver());
        rt.block_on(async move {
          let core = NetCore::new(driver);
          let mut sock = TcpStream::connect(core, addr).await.expect("mesh connect");
          sock.set_nodelay(true).expect("mesh client nodelay");
          let mut buf = vec![0x61_u8; MSG];
          for _ in 0..iter {
            let (res, back) = sock.write_all(buf).await;
            res.expect("mesh client write");
            let (res, back) = sock.read_exact(back).await;
            res.expect("mesh client read");
            buf = back;
          }
          black_box(buf.as_init());
          let _ = sock.close().await;
        });
      }));
    }
    for handle in cli_li {
      handle.join().expect("mesh client thread");
    }
    for handle in srv_li {
      handle.join().expect("mesh server thread");
    }
    iter * self.core_cnt as u64
  }
}
