//! Regression tests for `HG1_21` (`TlsSource::Der` redacted `Debug` + zeroize)
//! and `HG1_22` (`TlsAcceptorSlot` `SlotSource::Single` explicit kTLS opt-in and
//! synchronous `reload`/`install` convergence).

use core::cell::Cell;
use std::{
  env, fs, process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use hio_buf::{BufPool, WriteRentExt};
use hio_cert::client::{ClientVerifyMode, tls_connector};
use hio_conn::{TlsAcceptorSlot, TlsSource};
use hio_exec::{Executor, join};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_tcp::TcpStream;
use hio_tls::TlsConnector;
use hio_trait::{
  AsKtlsFd, AsyncReadRent, AsyncReadRentVec, AsyncReadable, AsyncWriteRent, AsyncWriteRentVec,
  BufResult, DriverCfg, IoBuf, IoBufMut, IoResult, IoVecBuf, IoVecBufMut, KtlsKey, TcpDriver,
};

const CERT_DER: &[u8] = include_bytes!("../../../core/test/fixture/certs/localhost.der");
const ALT_CERT_DER: &[u8] =
  include_bytes!("../../../core/test/fixture/certs/expires_2050_01_01.der");
const KEY_DER: &[u8] = include_bytes!("../../../core/test/fixture/certs/key.der");
const CERT_PEM: &str = include_str!("../../../core/test/fixture/certs/localhost.pem");
const KEY_PEM: &str = include_str!("../../../core/test/fixture/certs/key.pem");

struct CountingTcp<D: TcpDriver> {
  inner: TcpStream<D>,
  tx_bytes: Rc<Cell<usize>>,
}

impl<D: TcpDriver> AsyncReadRent for CountingTcp<D> {
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.inner.read(buf).await
  }
}

impl<D: TcpDriver> AsyncReadRentVec for CountingTcp<D> {
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    self.inner.read_vec(buf).await
  }
}

impl<D: TcpDriver> AsyncWriteRent for CountingTcp<D> {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    let (res, buf) = self.inner.write(buf).await;
    if let Ok(n) = res {
      self.tx_bytes.set(self.tx_bytes.get().saturating_add(n));
    }
    (res, buf)
  }

  async fn flush(&mut self) -> IoResult<()> {
    self.inner.flush().await
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    AsyncWriteRent::shutdown(&mut self.inner).await
  }
}

impl<D: TcpDriver> AsyncWriteRentVec for CountingTcp<D> {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    let (res, buf) = self.inner.write_vec(buf).await;
    if let Ok(n) = res {
      self.tx_bytes.set(self.tx_bytes.get().saturating_add(n));
    }
    (res, buf)
  }
}

impl<D: TcpDriver> AsyncReadable for CountingTcp<D> {
  fn has_buffered_read(&self) -> bool {
    self.inner.has_buffered_read()
  }

  async fn readable(&self) -> IoResult<()> {
    self.inner.readable().await
  }
}

impl<D: TcpDriver> AsKtlsFd for CountingTcp<D>
where
  D::Sock: AsKtlsFd,
{
  fn ktls_supported(&self) -> bool {
    self.inner.ktls_supported()
  }

  fn ktls_raw_fd(&self) -> Option<i32> {
    self.inner.ktls_raw_fd()
  }

  fn install_ktls(&self, tx: &KtlsKey, rx: &KtlsKey) -> IoResult<()> {
    self.inner.install_ktls(tx, rx)
  }

  fn ktls_consume_close_notify(&self) -> bool {
    self.inner.ktls_consume_close_notify()
  }
}

async fn exchange_once(
  driver: &Rc<MockDriver>,
  core: &NetCore<MockDriver>,
  connector: &TlsConnector,
  slot: &TlsAcceptorSlot,
  host: &str,
) -> Result<usize, String> {
  let (c, s) = driver
    .tcp_pair()
    .map_err(|err| format!("tcp_pair: {err}"))?;
  let c_tcp = TcpStream::from_raw_sock(core.clone(), c);
  let tx_bytes = Rc::new(Cell::new(0_usize));
  let s_tcp = CountingTcp {
    inner: TcpStream::from_raw_sock(core.clone(), s),
    tx_bytes: Rc::clone(&tx_bytes),
  };
  let acceptor = slot.get();
  let cli_fut = async {
    let mut tls = connector
      .connect(host, c_tcp)
      .await
      .map_err(|err| format!("client connect: {err}"))?;
    let (res, buf) = tls.read(vec![0_u8; 2]).await;
    let n = res.map_err(|err| format!("client read: {err}"))?;
    if &buf[..n] != b"ok" {
      return Err(format!("unexpected payload: {:?}", &buf[..n]));
    }
    Ok::<(), String>(())
  };
  let srv_fut = async {
    let (mut tls, _) = acceptor
      .accept_with_sni(s_tcp)
      .await
      .map_err(|err| format!("server accept: {err}"))?;
    let (res, _) = tls.write_all(b"ok".to_vec()).await;
    res.map_err(|err| format!("server write: {err}"))?;
    tls
      .flush()
      .await
      .map_err(|err| format!("server flush: {err}"))?;
    Ok::<(), String>(())
  };
  let (c_res, s_res) = join(cli_fut, srv_fut).await;
  c_res?;
  s_res?;
  Ok(tx_bytes.get())
}

#[test]
fn tls_source_der_redacts_debug_and_zeroizes_key() {
  let mut src = TlsSource::der(vec![0x12, 0x34], vec![0xDE, 0xAD, 0xBE, 0xEF, 0x42]);
  let dbg = format!("{src:?}");
  assert!(!dbg.contains("222"));
  assert!(!dbg.contains("173"));
  assert!(dbg.contains("TlsSource::Der"));
  assert!(dbg.contains("cert_len: 2"));
  assert!(dbg.contains("<redacted 5 bytes>"));

  src.zeroize();
  assert!(matches!(
    &src,
    TlsSource::Der { key, .. } if key.iter().all(|&byte| byte == 0)
  ));
  drop(src);
}

#[test]
fn single_cert_slot_respects_ktls_opt_in_and_converges_async_reload() -> Result<(), String> {
  let (driver, _wake) =
    MockDriver::new(&DriverCfg::new()).map_err(|err| format!("mock driver: {err}"))?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let pool = Rc::new(BufPool::new());
    let src = TlsSource::der(CERT_DER.to_vec(), KEY_DER.to_vec());

    // 1. Default single-cert constructors keep kTLS disabled and preserve TLS 1.3 tickets.
    let default_slot = TlsAcceptorSlot::with_pool(src.clone(), Rc::clone(&pool))
      .map_err(|err| format!("with_pool: {err}"))?;
    assert!(!default_slot.is_ktls_enabled());
    let conn_default = tls_connector(ClientVerifyMode::NoVerify, Rc::clone(&pool))
      .map_err(|err| format!("connector default: {err}"))?;
    let first = exchange_once(&driver, &core, &conn_default, &default_slot, "localhost").await?;
    let second = exchange_once(&driver, &core, &conn_default, &default_slot, "localhost").await?;
    assert!(
      second + 200 < first,
      "default SlotSource::Single must emit TLS 1.3 tickets ({second} vs {first})"
    );

    // 2. Explicit kTLS opt-in suppresses TLS 1.3 tickets on the single-cert path.
    let ktls_slot =
      TlsAcceptorSlot::with_pool_alpn_ktls(src, Rc::clone(&pool), vec![b"h2".to_vec()], true)
        .map_err(|err| format!("with_pool_alpn_ktls: {err}"))?;
    assert!(ktls_slot.is_ktls_enabled());
    let conn_ktls = tls_connector(ClientVerifyMode::NoVerify, Rc::clone(&pool))
      .map_err(|err| format!("connector ktls: {err}"))?;
    let ktls_first = exchange_once(&driver, &core, &conn_ktls, &ktls_slot, "localhost").await?;
    let ktls_second = exchange_once(&driver, &core, &conn_ktls, &ktls_slot, "localhost").await?;
    assert!(
      ktls_second >= 1500 && ktls_second.abs_diff(ktls_first) <= 16,
      "opt-in ktls=true SlotSource::Single must suppress TLS 1.3 tickets ({ktls_second} vs {ktls_first})"
    );

    // 3. Async DER reload/install preserves the explicit kTLS flag.
    ktls_slot
      .reload_async()
      .await
      .map_err(|err| format!("der reload_async: {err}"))?;
    ktls_slot
      .install_async(TlsSource::der(ALT_CERT_DER.to_vec(), KEY_DER.to_vec()))
      .await
      .map_err(|err| format!("der install_async: {err}"))?;
    assert!(ktls_slot.is_ktls_enabled());

    // 4. Async PEM reload/install works off the event loop and preserves the kTLS flag.
    let unique = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_nanos();
    let dir = env::temp_dir();
    let cert_path = dir.join(format!("hg1_22_cert_{}_{unique}.pem", process::id()));
    let key_path = dir.join(format!("hg1_22_key_{}_{unique}.pem", process::id()));
    fs::write(&cert_path, CERT_PEM).map_err(|err| format!("write cert pem: {err}"))?;
    fs::write(&key_path, KEY_PEM).map_err(|err| format!("write key pem: {err}"))?;
    let pem_src = TlsSource::pem(
      cert_path.to_string_lossy().into_owned(),
      key_path.to_string_lossy().into_owned(),
    );

    let pem_slot = TlsAcceptorSlot::with_pool(pem_src.clone(), Rc::clone(&pool))
      .map_err(|err| format!("pem slot: {err}"))?;
    let res = async {
      pem_slot
        .reload_async()
        .await
        .map_err(|err| format!("pem reload_async: {err}"))?;
      assert!(!pem_slot.is_ktls_enabled());
      default_slot
        .install_async(pem_src.clone())
        .await
        .map_err(|err| format!("pem install_async: {err}"))?;
      assert!(!default_slot.is_ktls_enabled());
      ktls_slot
        .install_async(pem_src)
        .await
        .map_err(|err| format!("ktls pem install_async: {err}"))?;
      assert!(ktls_slot.is_ktls_enabled());
      ktls_slot
        .reload_async()
        .await
        .map_err(|err| format!("ktls pem reload_async: {err}"))
    }
    .await;
    let _ = fs::remove_file(&cert_path);
    let _ = fs::remove_file(&key_path);
    res
  })
}
