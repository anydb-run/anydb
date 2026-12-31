//! `monoio` adapter of the runtime-neutral network scenes.
//!
//! monoio hands buffers to the ring, so every operation receives its buffer
//! back beside the completion. The scene bodies already recycle the returned
//! `Vec`, which is why the adapter is only a thin mapping onto the ring's
//! `(result, buffer)` pairs.

#[cfg(unix)]
use std::{fs::remove_file, path::Path};
use std::{future::Future, net::SocketAddr};

#[cfg(unix)]
use monoio::net::{ListenerOpts, UnixListener, UnixStream};
use monoio::{
  io::{AsyncReadRent, AsyncReadRentExt, AsyncWriteRentExt},
  net::{TcpListener, TcpStream, udp::UdpSocket},
  task::JoinHandle,
};

#[cfg(unix)]
use super::scene::NetUds;
use super::{
  BATCH_PKT, CHUNK, LOOPBACK, MSG, MULTI_CONN, PROXY_CHUNK, TOTAL,
  scene::{self, NetRt, net_case, net_scene},
};
use crate::{
  Registry,
  base::{Drive, SyncCase, Work},
  lib_meta::META_MONOIO,
  rt::linux_rt::MonoioRt,
};

/// monoio runtime on the io_uring driver.
struct MonoioNet;

impl NetRt for MonoioNet {
  const NAME: &'static str = "monoio";
  type Rt = MonoioRt;
  type TcpListener = TcpListener;
  type TcpStream = TcpStream;
  type Udp = UdpSocket;
  type Join = JoinHandle<()>;
  type JoinOut<T: 'static> = JoinHandle<T>;

  fn rt() -> MonoioRt {
    MonoioRt::new()
  }

  fn drive<F: Future<Output = u64> + 'static>(rt: &mut MonoioRt, fut: F) -> u64 {
    Drive::drive(rt, fut)
  }

  fn block<T: 'static, F: Future<Output = T> + 'static>(rt: &mut MonoioRt, fut: F) -> T {
    Drive::drive(rt, fut)
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> Self::Join {
    monoio::spawn(fut)
  }

  fn spawn_out<T: 'static, F: Future<Output = T> + 'static>(fut: F) -> Self::JoinOut<T> {
    monoio::spawn(fut)
  }

  async fn bind_tcp() -> TcpListener {
    TcpListener::bind(LOOPBACK).unwrap()
  }

  fn tcp_addr(listener: &TcpListener) -> SocketAddr {
    listener.local_addr().unwrap()
  }

  async fn accept_tcp(listener: &TcpListener) -> TcpStream {
    listener.accept().await.unwrap().0
  }

  async fn connect_tcp(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.unwrap()
  }

  fn nodelay(stream: &TcpStream, on: bool) {
    stream.set_nodelay(on).unwrap();
  }

  async fn read(stream: &mut TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    let (res, back) = stream.read(buf).await;
    (res.unwrap(), back)
  }

  async fn read_exact(stream: &mut TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    let (res, back) = stream.read_exact(buf).await;
    res.unwrap();
    (back.len(), back)
  }

  async fn write_all(stream: &mut TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    let (res, back) = stream.write_all(buf).await;
    res.unwrap();
    (back.len(), back)
  }

  async fn bind_udp() -> UdpSocket {
    UdpSocket::bind(LOOPBACK).unwrap()
  }

  fn udp_addr(sock: &UdpSocket) -> SocketAddr {
    sock.local_addr().unwrap()
  }

  async fn udp_send(
    sock: &UdpSocket,
    buf: Vec<u8>,
    len: usize,
    to: SocketAddr,
  ) -> (usize, Vec<u8>) {
    // The received buffer carries its own length, so the whole `Vec` is the
    // datagram and no borrowed slice (which monoio's `IoBuf` does not accept
    // outside `'static`) is needed.
    debug_assert_eq!(len, buf.len(), "completion adapter sends the whole buffer");
    let (res, back) = sock.send_to(buf, to).await;
    res.unwrap();
    (back.len(), back)
  }

  async fn udp_recv(sock: &UdpSocket, buf: Vec<u8>) -> (usize, SocketAddr, Vec<u8>) {
    let (res, back) = sock.recv_from(buf).await;
    let (got, from) = res.unwrap();
    (got, from, back)
  }
}

#[cfg(unix)]
impl NetUds for MonoioNet {
  type UnixListener = UnixListener;
  type UnixStream = UnixStream;

  async fn bind_uds(path: &Path) -> UnixListener {
    UnixListener::bind_with_config(
      path,
      &ListenerOpts::new().reuse_port(false).reuse_addr(false),
    )
    .unwrap()
  }

  async fn accept_uds(listener: &UnixListener) -> UnixStream {
    listener.accept().await.unwrap().0
  }

  async fn connect_uds(path: &Path) -> UnixStream {
    UnixStream::connect(path).await.unwrap()
  }

  async fn uds_read(stream: &mut UnixStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    let (res, back) = stream.read(buf).await;
    (res.unwrap(), back)
  }

  async fn uds_write_all(stream: &mut UnixStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    let (res, back) = stream.write_all(buf).await;
    res.unwrap();
    (back.len(), back)
  }

  fn unlink_uds(path: &Path) {
    let _ = remove_file(path);
  }
}

net_scene!(
  MonoioNet,
  Echo64 => Echo64,
  UdpPing => UdpPing,
  EchoMulti64 => EchoMulti64,
  TcpProxy4k => TcpProxy4k,
  UdpBatch64 => UdpBatch64,
);

net_case!(
  MonoioNet,
  pipe64k => Pipe64k,
  conn_rate => ConnRate,
  #[cfg(unix)]
  uds64k => Uds64k,
);

/// Registers the `monoio` network scenes.
pub fn reg(reg: &mut Registry) {
  reg.sync(
    "net/tcp_echo_64b",
    Work::Op,
    vec![("msg_b", MSG as u64)],
    Echo64::new,
  );
  reg.sync_once(
    "net/tcp_pipe_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Pipe64k::new,
  );
  reg.sync("net/tcp_conn_rate", Work::Op, Vec::new(), ConnRate::new);
  reg.sync(
    "net/udp_pingpong",
    Work::Op,
    vec![("msg_b", MSG as u64)],
    UdpPing::new,
  );
  #[cfg(unix)]
  reg.sync_once(
    "net/uds_echo_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Uds64k::new,
  );
  reg.set_meta(META_MONOIO);
  reg.sync(
    "net/tcp_echo_multi_64",
    Work::Op,
    vec![("msg_b", MSG as u64), ("conn", MULTI_CONN as u64)],
    EchoMulti64::new,
  );
  reg.sync(
    "net/tcp_proxy_4k",
    Work::Op,
    vec![("msg_b", PROXY_CHUNK as u64)],
    TcpProxy4k::new,
  );
  reg.sync(
    "net/udp_batch_64",
    Work::Msg,
    vec![("msg_b", MSG as u64), ("batch", BATCH_PKT as u64)],
    UdpBatch64::new,
  );
  reg.skip(
    "net/tcp_echo_mesh",
    "monoio",
    Work::Op,
    Vec::new(),
    "multi-core mesh row is implemented for hio only",
  );
}
