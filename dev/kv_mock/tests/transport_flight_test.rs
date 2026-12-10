//! Store connection single-flight cancellation: a cancelled leader must wake
//! its followers instead of leaving them pending forever.

use std::{
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvClient, KvError, PdClient, RegionMeta, TiKvClient, TiKvTransport};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::metapb;
use hio::{
  IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  sync::oneshot,
  tcp::{TcpListener, listen},
  time::{sleep, timeout_at},
};
use hio_trait::ErrorKind;

type TestResult<T = ()> = Result<T, KvError>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_ACK: u8 = 0x1;
const HEAD_LEN: usize = 9;

/// Minimal HTTP/2 peer that accepts one handshake and then holds the call open.
struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
    Self { rx, tx }
  }

  async fn read_exact(&mut self, n: usize) -> IoResult<Vec<u8>> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
      let mut buf = LocalBufMut::with_shared_cap(n - out.len());
      let (res, view) = self.rx.read(buf.slice_mut(0..n - out.len())).await;
      let cnt = res?;
      if cnt == 0 {
        return Err(IoError::new(ErrorKind::UnexpectedEof));
      }
      buf = view.into_inner();
      out.extend_from_slice(buf.as_slice());
    }
    Ok(out)
  }

  async fn read_frame(&mut self) -> IoResult<(u8, u8, Vec<u8>)> {
    let head = self.read_exact(HEAD_LEN).await?;
    let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
    let payload = self.read_exact(len).await?;
    Ok((head[3], head[4], payload))
  }

  async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
    let mut pos = 0;
    while pos < raw.len() {
      let buf = LocalBuf::copy_from_slice(&raw[pos..]);
      let total = buf.len();
      let (res, _) = self.tx.write(buf).await;
      let written = res?;
      pos += written;
      if written >= total {
        break;
      }
    }
    Ok(())
  }

  fn frame(kind: u8, flag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEAD_LEN + payload.len());
    let len = payload.len();
    out.push((len >> 16) as u8);
    out.push((len >> 8) as u8);
    out.push(len as u8);
    out.push(kind);
    out.push(flag);
    out.extend_from_slice(&[0, 0, 0, 0]);
    out.extend_from_slice(payload);
    out
  }

  async fn handshake(&mut self) -> IoResult<()> {
    let preface = self.read_exact(PREFACE.len()).await?;
    if preface != PREFACE {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    loop {
      let (kind, flag, _) = self.read_frame().await?;
      if kind == FRAME_SETTINGS && flag & FLAG_ACK == 0 {
        self
          .write_raw(&Self::frame(FRAME_SETTINGS, FLAG_ACK, &[]))
          .await?;
        self.write_raw(&Self::frame(FRAME_SETTINGS, 0, &[])).await?;
        return Ok(());
      }
    }
  }

  /// Waits until the peer sends a DATA frame, ignoring pings and settings.
  async fn wait_data(&mut self) -> IoResult<()> {
    loop {
      let (kind, flag, payload) = self.read_frame().await?;
      match kind {
        FRAME_DATA => return Ok(()),
        FRAME_PING if flag & FLAG_ACK == 0 => {
          self
            .write_raw(&Self::frame(FRAME_PING, FLAG_ACK, &payload))
            .await?;
        }
        _ => {}
      }
    }
  }
}

/// Region covering the `x` keyspace prefix used by the mock codec.
fn region_covering_region() -> RegionMeta {
  let peer = metapb::Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  };
  RegionMeta {
    id: 101,
    start_key: b"x".to_vec(),
    end_key: b"y".to_vec(),
    epoch: metapb::RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(peer),
    peer_li: vec![peer],
    term: 1,
    store_id: 1,
    bucket: None,
  }
}

/// Spawns a listener that accepts one connection and completes its handshake.
async fn accept_handshake(
  listener: &TcpListener,
) -> IoResult<H2Server<impl AsyncReadRent, impl AsyncWriteRent>> {
  let (stream, _peer) = listener.accept().await?;
  let (rx, tx) = stream.into_split();
  let mut srv = H2Server::new(rx, tx);
  srv.handshake().await?;
  Ok(srv)
}

#[test]
fn store_flight_releases_follower_when_the_leader_is_cancelled() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let pd_listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
    let pd_addr = pd_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("pd address unavailable"))?;
    let (blocked_tx, blocked_rx) = oneshot::channel::<()>();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    // The PD answers `GetStoreRequest` only after the leader was cancelled, so
    // the single-flight leader stays blocked for the whole exchange.
    let pd_srv = hio::try_spawn_local(async move {
      let mut srv = accept_handshake(&pd_listener).await?;
      srv.wait_data().await?;
      let _ = blocked_tx.send(());
      let _ = release_rx.await;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("pd server spawn failed"))?;

    let boot_listener = listen((Ipv4Addr::LOCALHOST, 0))
      .map_err(|_| KvError::RegionError("bootstrap listener failed"))?;
    let boot_addr = boot_listener
      .local_addr()
      .map_err(|_| KvError::RegionError("bootstrap address unavailable"))?;
    let boot = hio::try_spawn_local(async move {
      let _srv = accept_handshake(&boot_listener).await?;
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("bootstrap server spawn failed"))?;

    let cfg = H2Cfg::default();
    let boot_channel = GrpcChannel::connect("127.0.0.1", boot_addr.port(), cfg)
      .await
      .map_err(|_| KvError::RegionError("bootstrap connect failed"))?;
    let pd_channel = GrpcChannel::connect("127.0.0.1", pd_addr.port(), cfg)
      .await
      .map_err(|_| KvError::RegionError("pd connect failed"))?;
    let pd = Rc::new(PdClient::with_channel(pd_channel, 9, pd_addr.to_string()));
    let transport = TiKvTransport::from_pd(
      pd,
      Rc::new(boot_channel),
      Vec::new(),
      Some(boot_addr.to_string()),
    );
    transport
      .cache()
      .borrow_mut()
      .insert(region_covering_region());
    let codec = MockCluster::new().codec("anydb")?;
    let client = TiKvClient::from_transport(transport, codec);

    let leader_client = client.clone();
    let leader = hio::spawn_local(async move {
      leader_client
        .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
        .await
    });
    let _ = blocked_rx.await;

    let follower_client = client.clone();
    let follower = hio::spawn_local(async move {
      follower_client
        .get_store_safe_ts(1, b"a", b"b", TimeoutBudget::empty(), Instant::now())
        .await
    });
    // Let the follower join the pending single flight before cancelling.
    sleep(Duration::from_millis(20)).await;
    leader.cancel();
    let _ = leader.await;

    let follower_out = timeout_at(Instant::now() + Duration::from_secs(2), follower).await;
    assert!(
      matches!(follower_out, Ok(Ok(Err(_)))),
      "a cancelled leader must release every follower with an error"
    );

    let _ = release_tx.send(());
    pd_srv
      .await
      .map_err(|_| KvError::RegionError("pd server join failed"))?
      .map_err(|_| KvError::RegionError("pd server io failed"))?;
    let _ = boot.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
