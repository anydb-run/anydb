#[cfg(feature = "role-obj")]
use core::time::Duration;
use std::{
  env, fs,
  net::{SocketAddr, TcpListener},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};
#[cfg(feature = "role-obj")]
use std::{
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  thread::sleep,
};
#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use std::{os::unix::net::UnixStream as StdUnixStream, path::Path};

#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use anydb_base::admin_uds::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_srv::config::{self, DaemonCfg, FileCfg};
#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use anydb_srv::server::admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse};
use clap_args::clap::Command;

pub(super) fn base_cfg() -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg")
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb_srv_role_{tag}_{}_{}", process::id(), nanos));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

pub(super) fn free_addr() -> SocketAddr {
  let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
  listener.local_addr().expect("local addr")
}

#[cfg(feature = "role-obj")]
pub(super) fn http_roundtrip(addr: SocketAddr, raw_req: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect(addr)?;
  stream.set_read_timeout(Some(Duration::from_secs(3)))?;
  stream.write_all(raw_req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

#[cfg(all(feature = "role-obj", feature = "role-kv"))]
pub(super) fn send_uds_init(sock: &Path) {
  let mut stream = None;
  for _ in 0..80 {
    if let Ok(conn) = StdUnixStream::connect(sock) {
      stream = Some(conn);
      break;
    }
    sleep(Duration::from_millis(25));
  }
  let mut conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .expect("set uds timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  conn.read_exact(&mut hdr).expect("read uds challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode uds challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  conn.read_exact(&mut ch_buf).expect("read uds challenge");
  let _challenge: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode uds challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let frame = encode_uds_frame(&req).expect("encode init req");
  conn.write_all(&frame).expect("write init req");
  conn.flush().expect("flush init req");
  conn.read_exact(&mut hdr).expect("read init resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode init resp len");
  let mut resp_buf = vec![0u8; resp_len];
  conn.read_exact(&mut resp_buf).expect("read init resp");
  let resp: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode uds response");
  assert!(resp.ok, "admin uds init failed: {:?}", resp.message);
}
