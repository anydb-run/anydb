//! `hio` (`hio_tcp` / `hio_udp` / `hio_uds`) implementation of the network scenes.
//!
//! Every scene whose ends wake each other per message drives both of them on the
//! case runtime, matching the async peers it is compared with: the
//! single-connection echo, the L4 proxy, the two bulk pipes, the UDP ping-pong,
//! the 64-datagram UDP batch and the connection churn each pair a send with the
//! wake of the peer, so a second thread would time the cross-core handoff
//! instead of the transport. Two scenes keep a server thread: the 64-connection
//! echo, whose client has dozens of operations in flight per wake so one wake
//! serves a whole round, and the managed/classic UDP pair, which shares one echo
//! server. `EchoMulti64` is therefore two threads against the 64 threads of
//! the `std` row; it measures the single-core async model, not an equal-resource
//! comparison, which is why this file and the bench README state the counts
//! beside the scene.
//! Accepted connections stay alive across timed batches, which is what turns the
//! numbers into steady-state transport costs instead of per-batch setup costs; a
//! server that accepts only once may drop its listener after the first batch.

#[cfg(unix)]
use std::{fs::remove_file, path::PathBuf};
use std::{
  hint::black_box,
  mem::take,
  net::SocketAddr,
  ptr::copy_nonoverlapping,
  rc::Rc,
  slice::from_raw_parts,
  sync::mpsc::{Receiver, Sender, channel, sync_channel},
  thread::{self, JoinHandle, available_parallelism},
};

use hio::{PlatDriver, ProfilePreset, Runtime};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_net::NetCore;
use hio_tcp::{TcpListener, TcpStream};
use hio_trait::{AsyncReadRent, IoBuf};
use hio_udp::{BATCH_CAP, UdpRecvBatch, UdpSendBatch, UdpSock};
#[cfg(unix)]
use hio_uds::{UnixListener, UnixStream};

#[cfg(unix)]
use super::uds_path;
use super::{BATCH_PKT, CHUNK, LOOPBACK, MSG, MULTI_CONN, PROXY_CHUNK, TOTAL};
use crate::{
  ProfileMeta, Registry,
  base::{SyncCase, Work},
  case::server::join_timeout,
  lib_meta::hio_net_meta as hio_meta,
  rt::hio_rt::HioRt,
};

mod echo;
mod idle;
mod mesh;
mod multi;
mod pipe;
mod proxy;
mod udp;
#[cfg(unix)]
mod uds;

use echo::*;
use idle::*;
use mesh::*;
use multi::*;
use pipe::*;
use proxy::*;
use udp::*;
#[cfg(unix)]
use uds::*;

/// Scene shared by the default, preset and NAPI echo rows.
const SCENE_ECHO: &str = "net/tcp_echo_64b";
/// Scene of the 64-connection echo.
const SCENE_MULTI: &str = "net/tcp_echo_multi_64";
/// Scene of the 64-connection idle batch wake.
const SCENE_IDLE_WAKE: &str = "net/idle_wake";
/// Scene of the 4 KiB L4 proxy.
const SCENE_PROXY: &str = "net/tcp_proxy_4k";
/// Scene of the 64-datagram UDP batch.
const SCENE_UDP_BATCH: &str = "net/udp_batch_64";

/// One server thread and the channels that drive its batches.
struct Srv {
  /// Address clients connect to.
  addr: SocketAddr,
  /// Sends the iteration count of the next batch; `None` stops the thread.
  req: Sender<Option<u64>>,
  /// Receives one notification per finished batch.
  done: Receiver<()>,
  /// Server thread, stopped and joined when the case drops.
  join: Option<JoinHandle<()>>,
}

impl Srv {
  /// Drives one batch on the server thread.
  fn dispatch(&self, iter: u64) {
    self.req.send(Some(iter)).expect("net server alive");
  }

  /// Waits for the batch the server just served.
  fn wait(&self) {
    self.done.recv().expect("net server batch");
  }
}

impl Drop for Srv {
  fn drop(&mut self) {
    let _ = self.req.send(None);
    if let Some(join) = self.join.take() {
      // The stop request ends an idle server, so the bounded join lets it close
      // its listener before the next row starts timing. A panicking client
      // leaves the server parked inside the current batch (a read, a receive or
      // an accept); the timeout then detaches it instead of deadlocking the
      // harness.
      join_timeout(join);
    }
  }
}

/// Binds a loopback listener on `rt` and reports its address.
///
/// `tag` names the scene in the panic messages, so a bind failure points at the
/// row that broke instead of a generic network seat.
fn bind_tcp(rt: &HioRt, tag: &'static str) -> (TcpListener<PlatDriver>, SocketAddr) {
  let driver = Rc::clone(rt.driver());
  rt.drive(async move {
    let listener = TcpListener::bind(NetCore::new(driver), LOOPBACK).expect(tag);
    let addr = listener.local_addr().expect(tag);
    (listener, addr)
  })
}

/// Spawns the server thread shared by every server-backed scene.
///
/// `setup` runs once on the runtime thread and reports the bound address plus
/// the state each batch mutates; `batch` serves one dispatched batch and
/// `close` releases the state when the stop request arrives.
fn start_srv<St, Setup, Batch, Close>(
  tag: &'static str,
  setup: Setup,
  batch: Batch,
  close: Close,
) -> Srv
where
  Setup: FnOnce(&Runtime) -> (SocketAddr, St) + Send + 'static,
  Batch: Fn(&Runtime, &mut St, u64) + Send + 'static,
  Close: FnOnce(&Runtime, St) + Send + 'static,
{
  let (req_tx, req_rx) = channel::<Option<u64>>();
  let (done_tx, done_rx) = channel::<()>();
  let (addr_tx, addr_rx) = sync_channel::<SocketAddr>(1);
  let join = thread::spawn(move || {
    let rt = Runtime::new().expect(tag);
    let (addr, mut state) = setup(&rt);
    let _ = addr_tx.send(addr);
    while let Ok(Some(iter)) = req_rx.recv() {
      batch(&rt, &mut state, iter);
      let _ = done_tx.send(());
    }
    close(&rt, state);
  });
  Srv {
    addr: addr_rx.recv().expect(tag),
    req: req_tx,
    done: done_rx,
    join: Some(join),
  }
}

/// Registers the `hio` network scenes.
pub fn reg(reg: &mut Registry) {
  // Both ends of every single-runtime scene share one thread.
  reg.set_meta(hio_meta(1));
  let msg_unit = || vec![("msg_b", MSG as u64)];
  reg.sync(SCENE_ECHO, Work::Op, msg_unit(), Echo64::new);
  // Explicit presets and NAPI are comparison rows of the same scene. Their
  // implementation tags keep them out of the default average, while the row
  // meta records the effective profile the preset settled on.
  reg.sync(SCENE_ECHO, Work::Op, msg_unit(), Echo64Latency::new);
  reg.sync(SCENE_ECHO, Work::Op, msg_unit(), Echo64Throughput::new);
  reg.sync(SCENE_ECHO, Work::Op, msg_unit(), Echo64LowMemory::new);
  // The NAPI probe builds a runtime, so only run it when the registry is
  // measuring this host; otherwise record the row with the stamped reason.
  if reg.is_available() {
    match HioRt::with_napi() {
      Ok(rt) => {
        reg.sync(SCENE_ECHO, Work::Op, msg_unit(), move || {
          Echo64Napi::new(rt)
        });
      }
      Err(reason) => {
        reg.skip(SCENE_ECHO, Echo64Napi::NAME, Work::Op, msg_unit(), reason);
      }
    }
  } else {
    let reason = reg.skip_reason();
    reg.skip(SCENE_ECHO, Echo64Napi::NAME, Work::Op, msg_unit(), reason);
  }
  reg.sync_once(
    "net/tcp_pipe_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Pipe64k::new,
  );
  reg.sync("net/tcp_conn_rate", Work::Op, Vec::new(), ConnRate::new);
  reg.sync("net/udp_pingpong", Work::Op, msg_unit(), UdpPing::new);
  // Managed pooled receive against the classic caller-buffer receive on one
  // echo server: the pair isolates the receive-path cost, and on `io_uring`
  // the managed form is the activated multishot entry. Both clients run on the
  // case thread while the shared echo server owns a second thread.
  reg.set_meta(hio_meta(2));
  let managed_unit = || vec![("msg_b", MSG as u64), ("batch", MANAGED_BATCH as u64)];
  reg.sync(
    SCENE_UDP_MANAGED,
    Work::Msg,
    managed_unit(),
    UdpManaged::new,
  );
  reg.sync(
    SCENE_UDP_MANAGED,
    Work::Msg,
    managed_unit(),
    UdpClassic::new,
  );
  // The 64-connection echo keeps its client on the case thread and its server
  // on one dedicated runtime thread.
  reg.set_meta(hio_meta(2));
  reg.sync(
    SCENE_MULTI,
    Work::Op,
    vec![("msg_b", MSG as u64), ("conn", MULTI_CONN as u64)],
    EchoMulti64::new,
  );
  // The 64-connection idle wake drives both ends on the single case thread.
  reg.set_meta(hio_meta(1));
  reg.sync(
    SCENE_IDLE_WAKE,
    Work::Op,
    vec![("msg_b", MSG as u64), ("conn", MULTI_CONN as u64)],
    IdleWake64::new,
  );
  // The proxy drives all three ends on the case runtime.
  reg.set_meta(hio_meta(1));
  reg.sync(
    SCENE_PROXY,
    Work::Op,
    vec![("msg_b", PROXY_CHUNK as u64)],
    TcpProxy4k::new,
  );
  // Every mesh pair starts one client thread and one server thread.
  reg.set_meta(hio_meta(2 * EchoMesh::pair_cnt() as u64));
  reg.sync(
    SCENE_MESH,
    Work::Op,
    vec![("msg_b", MSG as u64), ("pair", MESH_CORE_MAX as u64)],
    EchoMesh::new,
  );
  reg.set_meta(hio_meta(1));
  reg.sync(
    SCENE_UDP_BATCH,
    Work::Msg,
    vec![("msg_b", MSG as u64), ("batch", BATCH_PKT as u64)],
    UdpBatch64::new,
  );
  #[cfg(unix)]
  reg.sync_once(
    "net/uds_echo_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Uds64k::new,
  );
}
