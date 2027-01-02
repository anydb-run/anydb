use core::{any::Any, time::Duration};
use std::{
  io::{Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpStream},
  os::unix::net::UnixStream as StdUnixStream,
  path::Path,
  rc::Rc,
  thread::{JoinHandle, sleep as std_sleep},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_obj_server::PeerObjClient;
use anydb_srv::{
  error::{Error as SrvError, Result as SrvResult},
  server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
};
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

pub(super) fn send_uds_init(sock: &Path, handles: &[&JoinHandle<SrvResult<()>>]) -> SrvResult<()> {
  let srv = |msg: String| SrvError::Server(msg);
  macro_rules! step {
    ($e:expr, $what:literal) => {
      $e.map_err(|err| srv(format!("{}: {err}", $what)))?
    };
  }
  let mut stream = None;
  for _ in 0..400 {
    if handles.iter().any(|h| h.is_finished()) {
      return Err(srv(format!("node exited before UDS {}", sock.display())));
    }
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    std_sleep(Duration::from_millis(25));
  }
  let mut conn = stream.ok_or_else(|| srv(format!("connect UDS {}", sock.display())))?;
  step!(
    conn.set_read_timeout(Some(Duration::from_secs(3))),
    "set timeout"
  );
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  step!(conn.read_exact(&mut hdr), "read challenge header");
  let ch_len = step!(decode_uds_frame_len(hdr), "decode challenge len");
  let mut ch_buf = vec![0_u8; ch_len];
  step!(conn.read_exact(&mut ch_buf), "read challenge body");
  let _challenge: AdminUdsChallenge = step!(decode_uds_payload(&ch_buf), "decode challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = step!(encode_uds_frame(&req), "encode init req");
  step!(conn.write_all(&frame), "write init req");
  step!(conn.flush(), "flush init req");
  step!(conn.read_exact(&mut hdr), "read response header");
  let resp_len = step!(decode_uds_frame_len(hdr), "decode response len");
  let mut resp_buf = vec![0_u8; resp_len];
  step!(conn.read_exact(&mut resp_buf), "read response body");
  let resp: AdminUdsResponse = step!(decode_uds_payload(&resp_buf), "decode response");
  if !resp.ok {
    return Err(srv(format!("UDS Init failed: {resp:?}")));
  }
  Ok(())
}

pub(super) fn describe_join(res: Result<SrvResult<()>, Box<dyn Any + Send>>) -> String {
  match res {
    Ok(Ok(())) => String::from("clean exit"),
    Ok(Err(err)) => format!("node error: {err}"),
    Err(_) => String::from("thread panicked"),
  }
}

fn is_healthz_ready(addr: SocketAddr) -> bool {
  let Ok(mut stream) = TcpStream::connect(addr) else {
    return false;
  };
  let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  if stream.write_all(req.as_bytes()).is_err() {
    return false;
  }
  let _ = stream.shutdown(StdShutdown::Write);
  let mut resp = String::new();
  stream.read_to_string(&mut resp).is_ok() && resp.starts_with("HTTP/1.1 200")
}

pub(super) fn wait_healthz_ready(admin_li: &[SocketAddr], handles: &[&JoinHandle<SrvResult<()>>]) {
  for _ in 0..400 {
    if let Some(done) = handles.iter().find(|h| h.is_finished()) {
      panic!("node thread finished before /healthz became ready: {done:?}");
    }
    if admin_li.iter().all(|&a| is_healthz_ready(a)) {
      return;
    }
    std_sleep(Duration::from_millis(25));
  }
  panic!("nodes did not become ready on /healthz: {admin_li:?}");
}
