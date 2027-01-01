//! Shared gateway bootstrap and S3 error assertion helpers for policy/CORS integration tests.

#[path = "gw_base.rs"]
mod gw_base;

use core::net::SocketAddr;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
pub use gw_base::*;

pub async fn start_gateway<K: KvStore + CdcSource + Clone + 'static>(
  kv: K,
  base_domain: Option<&str>,
) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>) {
  start_gateway_with_obj(kv, MemObjStore::new(), base_domain).await
}
