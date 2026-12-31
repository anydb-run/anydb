use core::time::Duration;
use std::rc::Rc;

use anydb_obj_server::PeerObjClient;
use hio::PlatDriver;
use hio_quic_plain::PlainConn;
use hio_rpc::{MultiPathRpcClient, PathMeta, PlaneMask, RpcClient};

/// Builds a single-path `BULK` remote client targeting `drive_id` over `rpc`.
pub(super) fn bulk_peer<S>(
  rpc: RpcClient<PlatDriver>,
  drive_id: u16,
  timeout: Duration,
) -> PeerObjClient<PlatDriver, S> {
  let conn = rpc.as_conn_client().conn().clone();
  let addr = conn.peer_addr();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta = PathMeta::new(addr).with_planes(PlaneMask::BULK);
  mp.add_path(meta, conn.clone())
    .expect("single bulk path fits");
  PeerObjClient::remote_conn_drive_multipath(mp, vec![(addr, conn)], drive_id, timeout)
    .expect("bulk client exposes one path")
}
