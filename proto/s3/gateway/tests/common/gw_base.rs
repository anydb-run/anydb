//! Core gateway test assertions, tenant plane bootstrap, and generic object-store server startup.

#[path = "gw_err.rs"]
mod gw_err;
#[path = "gw_plane.rs"]
mod gw_plane;

use core::net::SocketAddr;

use anydb_net::Shutdown;
use anydb_s3_gateway::{DirectFileBody, DirectFileDuplicate, S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
pub use gw_err::*;
pub use gw_plane::*;
use hio::spawn_local;

pub async fn start_gateway_with_obj<
  K: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
>(
  kv: K,
  obj: O,
  base_domain: Option<&str>,
) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>)
where
  DirectFileDuplicate<O>: DirectFileBody,
{
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    base_domain: base_domain.map(str::to_owned),
    max_skew_secs: None,
    ..S3GatewayCfg::default()
  };
  let addr: SocketAddr = ok_or_fail("127.0.0.1:0".parse(), "bind addr");
  let bound = ok_or_fail(
    bind_s3_gateway(addr, kv, obj, cfg, stop.clone()),
    "bind s3 gateway",
  );
  let local = ok_or_fail(bound.local_addr(), "local addr");
  let host = local.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  (local, host, stop, srv)
}
