//! Compatibility tests verifying `TiKvTransport` disables `Op::SharedLock`
//! when any live store reports a version predating TiKV 9 shared-lock support.

use std::net::Ipv4Addr;

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvError, TiKvTransport};
use anydb_kv_proto::metapb::{Store, StoreState};
use hio::{
  IoError, IoResult, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  tcp::{TcpListener, listen},
};
use hio_trait::ErrorKind;

type TestResult<T = ()> = Result<T, KvError>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_SETTINGS: u8 = 0x4;
const FLAG_ACK: u8 = 0x1;
const HEAD_LEN: usize = 9;

async fn read_exact<Rx: AsyncReadRent>(rx: &mut Rx, n: usize) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(n);
  while out.len() < n {
    let mut buf = LocalBufMut::with_shared_cap(n - out.len());
    let (res, view) = rx.read(buf.slice_mut(0..n - out.len())).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(IoError::new(ErrorKind::UnexpectedEof));
    }
    buf = view.into_inner();
    out.extend_from_slice(buf.as_slice());
  }
  Ok(out)
}

async fn accept_h2(listener: &TcpListener, cnt: usize) -> IoResult<()> {
  for _ in 0..cnt {
    let (stream, _) = listener.accept().await?;
    let (mut rx, mut tx) = stream.into_split();
    let preface = read_exact(&mut rx, PREFACE.len()).await?;
    if preface != PREFACE {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    loop {
      let head = read_exact(&mut rx, HEAD_LEN).await?;
      let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
      let _payload = read_exact(&mut rx, len).await?;
      if head[3] == FRAME_SETTINGS && head[4] & FLAG_ACK == 0 {
        let mut out = Vec::with_capacity(HEAD_LEN * 2);
        out.extend_from_slice(&[0, 0, 0, FRAME_SETTINGS, FLAG_ACK, 0, 0, 0, 0]);
        out.extend_from_slice(&[0, 0, 0, FRAME_SETTINGS, 0, 0, 0, 0, 0]);
        let (res, _) = tx.write(LocalBuf::copy_from_slice(&out)).await;
        let _ = res?;
        break;
      }
    }
  }
  Ok(())
}

fn store_with_version(id: u64, version: &str, state: StoreState) -> Store {
  Store {
    id,
    address: format!("127.0.0.1:2016{id}"),
    state: state as i32,
    version: version.to_owned(),
    ..Store::default()
  }
}

#[test]
fn store_list_controls_shared_lock_capability() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let enabled_li = [
      "",
      "9.0.0-beta.2",
      "9.0.0-rc.1",
      "v9.0.0",
      "9.0.1",
      "9.1.0",
      "10.0.0",
    ];
    let disabled_li = [
      "8.5.0",
      "9.0.0-alpha",
      "9.0.0-alpha.1",
      "9.0.0-beta",
      "9.0.0-beta.0",
      "9.0.0-beta.1",
      "v9.0.0-beta.1",
    ];
    let total = 1 + enabled_li.len() + disabled_li.len();
    let listener =
      listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("listener init failed"))?;
    let addr = listener
      .local_addr()
      .map_err(|_| KvError::RegionError("listener addr failed"))?;
    let srv = hio::try_spawn_local(async move { accept_h2(&listener, total).await })
      .map_err(|_| KvError::RegionError("server spawn failed"))?;

    let ch = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
    let enabled = TiKvTransport::new(ch, 1);
    assert!(enabled.supports_shared_lock());

    for ver in enabled_li {
      let ch = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
      let tx = TiKvTransport::new(ch, 1).with_store_li(vec![
        store_with_version(1, ver, StoreState::Up),
        store_with_version(2, "8.5.0", StoreState::Tombstone),
      ]);
      assert!(
        tx.supports_shared_lock(),
        "expected shared lock enabled for {ver:?}"
      );
    }

    for ver in disabled_li {
      let ch = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
      let tx = TiKvTransport::new(ch, 1).with_store_li(vec![
        store_with_version(1, "9.0.0", StoreState::Up),
        store_with_version(2, ver, StoreState::Offline),
      ]);
      assert!(
        !tx.supports_shared_lock(),
        "expected shared lock disabled for {ver:?}"
      );
    }

    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
