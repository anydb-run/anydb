#[cfg(feature = "role-obj")]
use core::time::Duration;
use std::{
  env, fs,
  net::{SocketAddr, TcpListener},
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};
#[cfg(all(feature = "role-obj", feature = "role-kv"))]
use std::{
  io::{BufRead, BufReader},
  os::unix::net::UnixStream as StdUnixStream,
  path::Path,
};
#[cfg(feature = "role-obj")]
use std::{
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, TcpStream},
  thread::sleep,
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
  let conn = stream.unwrap_or_else(|| panic!("failed to connect admin UDS {}", sock.display()));
  conn
    .set_read_timeout(Some(Duration::from_secs(3)))
    .expect("set uds timeout");
  let mut writer = conn.try_clone().expect("clone uds stream");
  let mut reader = BufReader::new(conn);
  let mut challenge_line = String::new();
  reader
    .read_line(&mut challenge_line)
    .expect("read uds challenge");
  let _challenge: AdminUdsChallenge =
    sonic_rs::from_str(challenge_line.trim()).expect("decode uds challenge");
  let req = AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  };
  let mut payload = sonic_rs::to_string(&req).expect("encode init req");
  payload.push('\n');
  writer
    .write_all(payload.as_bytes())
    .expect("write init req");
  writer.flush().expect("flush init req");
  let mut resp_line = String::new();
  reader.read_line(&mut resp_line).expect("read init resp");
  let resp: AdminUdsResponse = sonic_rs::from_str(resp_line.trim()).expect("decode uds response");
  assert!(resp.ok, "admin uds init failed: {:?}", resp.message);
}
