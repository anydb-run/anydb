//! Blocking `std::net` adapter of the runtime-neutral network scenes.
//!
//! The scenes are written as async bodies so they are shared with the async
//! adapters. Here every awaited operation runs its blocking syscall inline and
//! is ready on the first poll, the server role runs on a persistent pool of
//! worker threads, and a minimal thread-parking executor drives the root body.

use std::{
  cell::RefCell,
  future::Future,
  io::{Read, Write},
  net::{SocketAddr, TcpListener, TcpStream, UdpSocket},
  pin::{Pin, pin},
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, Sender},
  },
  task::{Context, Poll, Wake, Waker},
  thread::{self, JoinHandle, Thread},
};
#[cfg(unix)]
use std::{
  fs::remove_file,
  os::unix::net::{UnixListener, UnixStream},
  path::Path,
};

#[cfg(unix)]
use super::scene::NetUds;
use super::{
  BATCH_PKT, CHUNK, LOOPBACK, MSG, MULTI_CONN, PROXY_CHUNK, TOTAL,
  scene::{self, NetRt, net_case, net_scene},
};
use crate::{
  Registry,
  base::{SyncCase, Work},
};

/// Blocking `std::net` baseline.
struct StdNet;

impl NetRt for StdNet {
  const NAME: &'static str = "std";
  type Rt = StdRt;
  type TcpListener = TcpListener;
  type TcpStream = TcpStream;
  type Udp = UdpSocket;
  type Join = ThreadJoin<()>;
  type JoinOut<T: 'static> = ThreadJoin<T>;

  fn rt() -> StdRt {
    StdRt(Rc::new(Pool::new()))
  }

  fn drive<F: Future<Output = u64> + 'static>(rt: &mut StdRt, fut: F) -> u64 {
    Self::block(rt, fut)
  }

  fn block<T: 'static, F: Future<Output = T> + 'static>(rt: &mut StdRt, fut: F) -> T {
    let _guard = PoolGuard::enter(&rt.0);
    block_on(fut)
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> Self::Join {
    Self::spawn_out(fut)
  }

  fn spawn_out<T: 'static, F: Future<Output = T> + 'static>(fut: F) -> Self::JoinOut<T> {
    let (tx, rx) = mpsc::sync_channel(1);
    let fut = SendFut(fut);
    submit(Box::new(move |done, idx| {
      let out = block_on(fut.into_inner());
      let _ = done.send(idx);
      let _ = tx.send(SendOut(out));
    }));
    ThreadJoin(rx)
  }

  async fn bind_tcp() -> TcpListener {
    TcpListener::bind(LOOPBACK).unwrap()
  }

  fn tcp_addr(listener: &TcpListener) -> SocketAddr {
    listener.local_addr().unwrap()
  }

  async fn accept_tcp(listener: &TcpListener) -> TcpStream {
    listener.accept().unwrap().0
  }

  async fn connect_tcp(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).unwrap()
  }

  fn nodelay(stream: &TcpStream, on: bool) {
    stream.set_nodelay(on).unwrap();
  }

  async fn read(stream: &mut TcpStream, mut buf: Vec<u8>) -> (usize, Vec<u8>) {
    let got = stream.read(&mut buf).unwrap();
    (got, buf)
  }

  async fn read_exact(stream: &mut TcpStream, mut buf: Vec<u8>) -> (usize, Vec<u8>) {
    stream.read_exact(&mut buf).unwrap();
    (buf.len(), buf)
  }

  async fn write_all(stream: &mut TcpStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    stream.write_all(&buf).unwrap();
    (buf.len(), buf)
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
    sock.send_to(&buf[..len], to).unwrap();
    (len, buf)
  }

  async fn udp_recv(sock: &UdpSocket, mut buf: Vec<u8>) -> (usize, SocketAddr, Vec<u8>) {
    let (got, from) = sock.recv_from(&mut buf).unwrap();
    (got, from, buf)
  }
}

#[cfg(unix)]
impl NetUds for StdNet {
  type UnixListener = UnixListener;
  type UnixStream = UnixStream;

  async fn bind_uds(path: &Path) -> UnixListener {
    UnixListener::bind(path).unwrap()
  }

  async fn accept_uds(listener: &UnixListener) -> UnixStream {
    listener.accept().unwrap().0
  }

  async fn connect_uds(path: &Path) -> UnixStream {
    UnixStream::connect(path).unwrap()
  }

  async fn uds_read(stream: &mut UnixStream, mut buf: Vec<u8>) -> (usize, Vec<u8>) {
    let got = stream.read(&mut buf).unwrap();
    (got, buf)
  }

  async fn uds_write_all(stream: &mut UnixStream, buf: Vec<u8>) -> (usize, Vec<u8>) {
    stream.write_all(&buf).unwrap();
    (buf.len(), buf)
  }

  fn unlink_uds(path: &Path) {
    let _ = remove_file(path);
  }
}

/// Scene future that may cross to a scene thread.
///
/// `NetRt::spawn` cannot demand `Send`, because the completion-based adapters
/// spawn `!Send` futures on their local runtimes. This adapter is only
/// instantiated for [`StdNet`], and every `spawn` call comes from the scene
/// bodies, whose futures capture only [`StdNet`]'s `std::net` and
/// `std::os::unix::net` sockets plus owned buffers, so the moved future is
/// `Send` even though the trait signature cannot say so.
struct SendFut<F>(F);

impl<F> SendFut<F> {
  /// Returns the wrapped future, so the scene thread receives the wrapper
  /// rather than a field projection of it.
  fn into_inner(self) -> F {
    self.0
  }
}

// SAFETY: `NetRt::spawn` is called only by the scene bodies in `scene.rs`, and
// this adapter is only instantiated as `StdNet`. Every future reaching here
// therefore captures `std::net`/`std::os::unix::net` sockets and owned buffers,
// all `Send`. No other future may be routed through `StdNet::spawn`.
unsafe impl<F> Send for SendFut<F> {}

/// Value a scene thread reports back to its joiner.
///
/// The thread only returns sockets and buffers built from `Send` parts, so the
/// wrapper carries the same argument as [`SendFut`].
struct SendOut<T>(T);

// SAFETY: every value returned through `NetRt::spawn_out` for `StdNet` is an
// owned socket or buffer moved out of the scene body, so it is `Send`.
unsafe impl<T> Send for SendOut<T> {}

/// One unit of work handed to a pool worker.
///
/// The job receives its worker's completion channel and index so it can report
/// the worker idle before it publishes its value. A joiner that already
/// received the value then also observes the report when it queues the next
/// batch, which keeps the pool from growing on every batch.
type Job = Box<dyn FnOnce(&Sender<usize>, usize) + Send>;

/// Runtime handle of the blocking adapter.
///
/// It owns the worker pool of one scene, so the pool shuts down when the scene
/// is dropped. Building the handle starts no thread: workers are created on
/// the first batch that needs them.
struct StdRt(Rc<Pool>);

thread_local! {
  /// Pool of the scene body currently driven on this thread.
  ///
  /// `NetRt::spawn_out` is an associated function, so it reaches the pool of
  /// the running scene through this slot instead of a `self`.
  static POOL: RefCell<Option<Rc<Pool>>> = const { RefCell::new(None) };
}

/// Restores the previous thread-local pool when one driven body returns.
struct PoolGuard(Option<Rc<Pool>>);

impl PoolGuard {
  /// Binds `pool` for the duration of one driven body.
  fn enter(pool: &Rc<Pool>) -> Self {
    Self(POOL.with(|slot| slot.replace(Some(Rc::clone(pool)))))
  }
}

impl Drop for PoolGuard {
  fn drop(&mut self) {
    let prev = self.0.take();
    POOL.with(|slot| *slot.borrow_mut() = prev);
  }
}

/// Persistent workers that run the spawned scene tasks of one adapter.
///
/// A worker parks on its own job channel between batches, so only the first
/// batch that reaches a new concurrency level pays a `thread::spawn`; every
/// later batch reuses the parked threads. Each worker reports its index back
/// when it finishes, which is what makes the index available for the next job
/// without a lock: the driving thread is the only thread that queues work.
struct Pool {
  /// Idle worker indexes, filled as the workers report completion.
  idle_li: RefCell<Vec<usize>>,
  /// Job channel of every worker, indexed like `handle_li`.
  tx_li: RefCell<Vec<Sender<Job>>>,
  /// Completion reports of the workers.
  done_rx: Receiver<usize>,
  /// Cloned into every worker.
  done_tx: Sender<usize>,
  /// Join handles of the worker threads.
  handle_li: RefCell<Vec<JoinHandle<()>>>,
}

impl Pool {
  /// Builds an empty pool without spawning any thread.
  fn new() -> Self {
    let (done_tx, done_rx) = mpsc::channel();
    Self {
      idle_li: RefCell::new(Vec::new()),
      tx_li: RefCell::new(Vec::new()),
      done_rx,
      done_tx,
      handle_li: RefCell::new(Vec::new()),
    }
  }

  /// Queues `job` on an idle worker, growing the pool when all are busy.
  fn submit(&self, job: Job) {
    while let Ok(idx) = self.done_rx.try_recv() {
      self.idle_li.borrow_mut().push(idx);
    }
    let idx = self
      .idle_li
      .borrow_mut()
      .pop()
      .unwrap_or_else(|| self.grow());
    self.tx_li.borrow()[idx]
      .send(job)
      .expect("scene worker channel closed");
  }

  /// Starts one more parked worker and returns its index.
  fn grow(&self) -> usize {
    let (tx, rx) = mpsc::channel();
    let done = self.done_tx.clone();
    let idx = self.tx_li.borrow().len();
    let handle = thread::spawn(move || worker(idx, &rx, &done));
    self.tx_li.borrow_mut().push(tx);
    self.handle_li.borrow_mut().push(handle);
    idx
  }
}

impl Drop for Pool {
  fn drop(&mut self) {
    // Dropping every job sender disconnects the workers, so each parked one
    // wakes from `recv` with `Err` and returns from its loop.
    self.tx_li.borrow_mut().clear();
    for handle in self.handle_li.borrow_mut().drain(..) {
      let _ = handle.join();
    }
  }
}

/// Runs jobs of one pool worker until the pool drops its sender.
fn worker(idx: usize, rx: &Receiver<Job>, done: &Sender<usize>) {
  while let Ok(job) = rx.recv() {
    job(done, idx);
  }
}

/// Queues one job on the pool of the scene body being driven on this thread.
fn submit(job: Job) {
  POOL.with(|slot| {
    slot
      .borrow()
      .as_ref()
      .expect("scene task spawned outside its driven body")
      .submit(job);
  });
}

/// Completion handle of one scene job.
///
/// The blocking adapter drives a single root body, so awaiting a job is exactly
/// waiting for its worker: the poll receives the value directly instead of
/// registering a waker and returning `Pending`.
struct ThreadJoin<T>(Receiver<SendOut<T>>);

impl<T> Future for ThreadJoin<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
    Poll::Ready(self.0.recv().expect("scene worker panicked").0)
  }
}

/// Wakes the thread parked in [`block_on`].
struct Unpark {
  /// Thread to unpark.
  thread: Thread,
  /// Set by a wake that races the park call.
  woken: AtomicBool,
}

impl Wake for Unpark {
  fn wake(self: Arc<Self>) {
    self.woken.store(true, Ordering::Release);
    self.thread.unpark();
  }
}

/// Drives one blocking scene body to completion on the calling thread.
fn block_on<F: Future>(fut: F) -> F::Output {
  let state = Arc::new(Unpark {
    thread: thread::current(),
    woken: AtomicBool::new(false),
  });
  let waker = Waker::from(Arc::clone(&state));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  loop {
    state.woken.store(false, Ordering::Release);
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    if !state.woken.swap(false, Ordering::AcqRel) {
      thread::park();
    }
  }
}

net_scene!(
  StdNet,
  Echo64 => Echo64,
  UdpPing => UdpPing,
  EchoMulti64 => EchoMulti64,
  TcpProxy4k => TcpProxy4k,
  UdpBatch64 => UdpBatch64,
);

net_case!(
  StdNet,
  pipe64k => Pipe64k,
  conn_rate => ConnRate,
  #[cfg(unix)]
  uds64k => Uds64k,
);

/// Registers the `std::net` scenes.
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
  #[cfg(unix)]
  reg.sync_once(
    "net/uds_echo_64k",
    Work::Byte,
    vec![("chunk_b", CHUNK as u64), ("total_b", TOTAL)],
    Uds64k::new,
  );
  reg.skip(
    "net/tcp_echo_mesh",
    "std",
    Work::Op,
    Vec::new(),
    "multi-core mesh row is implemented for hio only",
  );
}

#[cfg(all(test, unix))]
#[path = "../../../tests/unit/std_net.rs"]
mod test;
