//! Regression tests for HG1_38 wildcard cache-key encoding and shared SNI keys.

#[path = "../src/tls/wild_key.rs"]
mod wild_key;

use core::result::Result as CoreResult;
use std::rc::Rc;

use hio_buf::BufPool;
use hio_cert::{
  CertStoreCfg,
  client::{ClientVerifyMode, tls_connector},
};
use hio_conn::{TlsAcceptorSlot, TlsSource, TlsSourceTable};
use hio_exec::{Executor, join};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_tcp::TcpStream;
use hio_trait::DriverCfg;
use wild_key::{parse_wild_id, wild_cache_key};

const CERT_DER: &[u8] = include_bytes!("../../../core/test/fixture/certs/localhost.der");
const KEY_DER: &[u8] = include_bytes!("../../../core/test/fixture/certs/key.der");

#[test]
fn wild_cache_key_round_trips_every_identifier_length() {
  for id in [0_u64, 1, 9, 10, 42, 999, 65_535, u64::MAX] {
    let key = wild_cache_key(id);
    assert_eq!(parse_wild_id(key.as_ref()), Some(id), "key {key}");
  }
}

#[test]
fn wild_cache_key_rejects_foreign_keys() {
  for key in [
    "d.hio.invalid",
    "w.wild.hio.invalid",
    "w12.example",
    "w12.wild.hio.invalid.x",
  ] {
    assert_eq!(parse_wild_id(key), None, "key {key}");
  }
}

#[test]
fn wild_entry_keeps_its_precomputed_key() -> CoreResult<(), String> {
  let (driver, _wake) =
    MockDriver::new(&DriverCfg::new()).map_err(|err| format!("mock driver: {err}"))?;
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let core = NetCore::new(Rc::clone(&driver));
    let pool = Rc::new(BufPool::new());
    let table = TlsSourceTable::new();
    table.insert(
      "*.example.com",
      TlsSource::der(CERT_DER.to_vec(), KEY_DER.to_vec()),
    );
    let slot =
      TlsAcceptorSlot::with_pool_table(table, Rc::clone(&pool), Vec::new(), CertStoreCfg::new())
        .map_err(|err| format!("with_pool_table: {err}"))?;

    assert!(
      handshake(&driver, &core, &slot, &pool, "a.example.com").await?,
      "first wildcard child must handshake"
    );
    assert_eq!(slot.load_cnt(), Some(1));
    assert!(
      handshake(&driver, &core, &slot, &pool, "b.example.com").await?,
      "second wildcard child must share the precomputed key"
    );
    assert_eq!(
      slot.load_cnt(),
      Some(1),
      "a shared wildcard key reuses the cached configuration"
    );
    Ok(())
  })
}

async fn handshake(
  driver: &Rc<MockDriver>,
  core: &NetCore<MockDriver>,
  slot: &TlsAcceptorSlot,
  pool: &Rc<BufPool>,
  host: &str,
) -> CoreResult<bool, String> {
  let connector = tls_connector(ClientVerifyMode::NoVerify, Rc::clone(pool))
    .map_err(|err| format!("connector: {err}"))?;
  let (c, s) = driver
    .tcp_pair()
    .map_err(|err| format!("tcp_pair: {err}"))?;
  let c_tcp = TcpStream::from_raw_sock(core.clone(), c);
  let s_tcp = TcpStream::from_raw_sock(core.clone(), s);
  let acceptor = slot.get();
  let (cli_res, srv_res) = join(
    connector.connect(host, c_tcp),
    acceptor.accept_with_sni(s_tcp),
  )
  .await;
  Ok(cli_res.is_ok() && srv_res.is_ok())
}
