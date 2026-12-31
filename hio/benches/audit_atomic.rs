//! Zero-atomic hot path audit harness for `tool/auditAtomic.js`.
//!
//! Every entry below is one `#[inline(never)] #[unsafe(no_mangle)] pub extern "C"`
//! symbol so fat LTO keeps a standalone instruction range per hot path. The
//! functions call the real `hio` hot paths on the owning core only:
//!
//! - `hot_spawn_local_poll`: single-core spawn, poll and dequeue plus the plain
//!   `hio_sync` mutex and semaphore fast paths;
//! - `hot_timer_arm_cancel`: arm the 4 KB timing wheel and cancel the
//!   stack-inline node before it fires;
//! - `hot_tcp_managed_read`: borrow and return a managed network buffer plus the
//!   `hio_slab` in-flight slot lifecycle;
//! - `hot_local_buf_slice`: non-atomic `LocalBuf` clone, view, split and release;
//! - `hot_req_pool_borrow_return`: `SmolAuth` site lookup, borrow and return of a
//!   pooled connection;
//! - `hot_tls_in_place_decrypt`: one pre-encrypted TLS 1.3 record decrypted in
//!   place by the client stream over a zero-atomic in-memory transport and a
//!   pooled plaintext block the measured range never allocates or frees;
//! - `hot_chan_same_core_wake`: send on the real zero-atomic `hio_sync` mpsc
//!   channel and wake the receiver task parked on the same core executor.
//!
//! Every call is direct: the audit follows the static call graph, so a call
//! hidden behind a function pointer would escape it. The one-time handshake,
//! record encryption, spawn and allocation setup runs in `main` before the first
//! audited call and is published through one pointer-sized `Cell`, so the
//! harness's own thread-local (see `HARNESS`) owns no destructor.
//!
//! The executor keeps its per-core state in a thread-local `ExecTlsState`, whose
//! `RefCell<Vec<_>>` registers a std destructor on the first `enter`. That
//! registration is a one-time cold path, not a per-turn instruction, so the
//! scanner exempts std's TLS destructor registrar (`STD_TLS_RE`) and its
//! Linux call to `LazyKey::lazy_init` that initializes the destructor key.
//! An independent call to the same initializer remains visible.
//!
//! # Residual frees outside the owned crates
//!
//! The aarch64 audit still reaches the C library `free` from two symbols. Both
//! sites are in crates this harness does not own, and neither can be removed
//! without changing their public behaviour:
//!
//! - `hot_req_pool_borrow_return` reaches `free` through the per-core connection
//!   pool in `hio_req`: `PoolInner::put_idle` returns an evicted `Vec<T>` that the
//!   caller drops (`req/src/pool.rs:216`), `take_idle` builds a stale-lease
//!   `Vec<T>` and drops the emptied `SiteQueue` with its `VecDeque` buffer
//!   (`req/src/pool.rs:189-206`), and dropping a spilled `SmolAuth` releases
//!   its `Rc<str>` host (`req/src/auth.rs:91`). All three are cold for a
//!   steady-state pool, but the code is monomorphised into this symbol.
//! - `hot_tls_in_place_decrypt` reaches `free` through rustls' unbuffered reader:
//!   `ReadTraffic` owns the latest decrypted chunk as `Option<Vec<u8>>`
//!   (`rustls-0.23.46/src/conn/unbuffered.rs:335`), `next_record` fills it from
//!   `received_plaintext` (`:349-358`), and dropping the traffic value frees that
//!   per-record block. rustls reserves `_incoming_tls` for future in-place
//!   decryption, so no allocation-free variant exists in this release.
//!
//! The x86_64 build passes because its `free` is reached through the GOT and the
//! scanner only follows direct `bl`/`call` targets.
//!
//! The same rustls error mapping also materializes a `rustls::error::Error`
//! value inside the audited closure, so the compiler emits its drop glue with
//! an atomic refcount step (`ldaddl` on aarch64). That glue only runs on an
//! error branch the measured path never takes, and no hio-side conversion can
//! remove it while rustls reports failures through `Result<_, Error>`; the
//! scanner exempts `drop_glue` symbols of foreign crate types for this reason
//! (`tool/lib/build/disasm.js`). The audit also recognizes the call from
//! `rustls::error::Error` drop glue to rustls' `Arc<dyn Error>::drop_slow`.
//! Outlined AArch64 operations such as `__aarch64_ldadd8_rel` inherit an
//! exemption only from an approved caller. A direct call to either helper
//! from a hot path is still scanned.
//!
//! The statically linked musl allocator is the same
//! class of residue: its `free` takes a spin lock whose LL/SC pair lives in the
//! binary, reached from the two `free` sites documented above, so the scanner
//! also skips the C allocator symbols by exact name.

#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
use std::sync::Arc;
use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{poll_fn, ready},
  hint::black_box,
  marker::PhantomData,
  pin::pin,
  ptr::{self, NonNull},
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio::sync::mpsc;
use hio_buf::{BufPool, LocalBuf, ManagedBufPool, PooledBuf, SizeClass};
use hio_exec::{CoreContext, NS_PER_TICK, TimerNode, TimerWheel};
use hio_req::{ConnPool, Scheme, SmolAuth};
use hio_slab::PagedSlab;
use hio_sync::{Mutex, Semaphore};
use hio_tls::{TlsAcceptor, TlsConnector, TlsStream};
use hio_trait::{
  AsKtlsFd, AsyncReadRent, AsyncReadRentVec, AsyncReadable, AsyncWriteRent, AsyncWriteRentVec,
  BufResult, ErrorKind, IoBuf, IoBufMut, IoError, IoResult, IoVecBuf, IoVecBufMut,
};
use rustls::{
  ClientConfig, RootCertStore, ServerConfig,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};
use rustls_graviola_quic::default_provider;

/// Payload of the local buffer hot path.
const BUF_BYTE: usize = 4096;
/// Window handed to the first slice of the local buffer hot path.
const VIEW_LEN: usize = 1024;
/// Length taken from the front of the cloned buffer.
const HEAD_LEN: usize = 512;
/// Managed block handed back after every borrow.
const MANAGED_LEN: u32 = 4096;
/// Managed blocks one loop may borrow at once.
const MANAGED_CAP: u16 = 8;
/// Capacity of the same-core channel driven by the wake hot path.
const CHAN_CAP: usize = 8;
/// Plaintext bytes one TLS record carries on the hot path.
const TLS_PLAIN: usize = 32;
/// Ciphertext records encrypted before the audited decrypt symbols run.
const TLS_PRELOAD: usize = 8;
/// Fixed capacity of one in-memory transport direction.
const PIPE_CAP: usize = 64 * 1024;
/// Handshake polls one in-memory TLS pair may spend before it fails.
const HANDSHAKE_STEP_MAX: usize = 100_000;
/// Server name the self-signed certificate carries.
const SERVER_NAME: &str = "localhost";

thread_local! {
  /// Pointer to the stack-owned harness of the audited thread.
  ///
  /// A `Cell<*mut Harness>` is `Copy` and owns no destructor, so the access
  /// below lowers to a plain thread-local load: LLVM never registers a lazy
  /// destructor, which would put a `lock` prefix on the measured path.
  static HARNESS: Cell<*mut Harness> = const { Cell::new(ptr::null_mut()) };
}

/// In-memory duplex transport shared by the two TLS endpoints.
///
/// Both directions are plain `Rc<RefCell<..>>` queues owned by the one core, so
/// a record write and the peer read touch no atomic and no lock.
struct MemPipe {
  /// Bytes this endpoint receives.
  rx: Rc<RefCell<VecDeque<u8>>>,
  /// Bytes this endpoint sends.
  tx: Rc<RefCell<VecDeque<u8>>>,
}

impl MemPipe {
  /// Builds one connected endpoint pair.
  fn pair() -> (Self, Self) {
    let client_to_server = Rc::new(RefCell::new(VecDeque::with_capacity(PIPE_CAP)));
    let server_to_client = Rc::new(RefCell::new(VecDeque::with_capacity(PIPE_CAP)));
    (
      Self {
        rx: Rc::clone(&server_to_client),
        tx: Rc::clone(&client_to_server),
      },
      Self {
        rx: client_to_server,
        tx: server_to_client,
      },
    )
  }
}

impl AsKtlsFd for MemPipe {}

impl AsyncReadRent for MemPipe {
  async fn read<B: IoBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    let mut slot = Some(buf);
    // `poll_fn` re-runs its closure on every poll, so the handshake driver can
    // re-poll after the peer pushed bytes without an external wake source.
    poll_fn(move |_cx| {
      let mut buf = slot.take().expect("read polled after completion");
      let avail = self.rx.borrow().len();
      if avail == 0 {
        slot = Some(buf);
        return Poll::Pending;
      }
      let cnt = avail.min(buf.buf_cap());
      if cnt == 0 {
        return Poll::Ready((Ok(0), buf));
      }
      {
        let mut rx = self.rx.borrow_mut();
        // SAFETY: the loop below initializes exactly the first `cnt` bytes,
        // which `set_len` publishes.
        let dst = unsafe { buf.as_uninit() };
        for cell in dst.iter_mut().take(cnt) {
          cell.write(rx.pop_front().expect("byte counted above"));
        }
      }
      // SAFETY: the `cnt` leading bytes were just initialized above.
      unsafe { buf.set_len(cnt) };
      Poll::Ready((Ok(cnt), buf))
    })
    .await
  }
}

impl AsyncWriteRent for MemPipe {
  async fn write<B: IoBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    let data_len = buf.buf_len();
    self.tx.borrow_mut().extend(buf.as_init().iter().copied());
    (Ok(data_len), buf)
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    Ok(())
  }
}

// The audit only drives scalar reads and writes through this transport; the
// vectored capability exists so the TLS bounds are satisfied.
impl AsyncReadRentVec for MemPipe {
  async fn read_vec<B: IoVecBufMut>(&mut self, buf: B) -> BufResult<usize, B> {
    (Err(IoError::from(ErrorKind::Unsupported)), buf)
  }
}

impl AsyncWriteRentVec for MemPipe {
  async fn write_vec<B: IoVecBuf>(&mut self, buf: B) -> BufResult<usize, B> {
    (Err(IoError::from(ErrorKind::Unsupported)), buf)
  }
}

impl AsyncReadable for MemPipe {
  #[inline]
  fn has_buffered_read(&self) -> bool {
    !self.rx.borrow().is_empty()
  }

  async fn readable(&self) -> IoResult<()> {
    // An in-memory pipe has no OS readiness to wait for: a caller only parks
    // when `has_buffered_read` is false, and the handshake driver re-polls.
    Ok(())
  }
}

/// Executor owning the task parked on the audited wake path.
struct ChanScene {
  /// Executor whose ready queue receives the same-core wake.
  ctx: CoreContext,
  /// Sender half the audited symbol pushes one item through.
  tx: mpsc::Sender<u64>,
}

/// TLS 1.3 client endpoint and the buffer the audited decrypt symbol reuses.
struct TlsScene {
  /// Client endpoint that decrypts every pre-encrypted record in place.
  client: TlsStream<MemPipe>,
  /// Pooled block the client decrypts into, parked between two calls.
  ///
  /// A pooled block returns to its arena through a bitmap instead of the
  /// allocator, so the plaintext buffer travelling through the read future
  /// costs no allocation; rustls' own per-record chunk is the residual free
  /// described in the module notes.
  read_buf: Option<PooledBuf>,
}

/// Encrypts `count` records into the in-memory pipe ahead of the audited run.
///
/// The audited symbol only ever decrypts, so the record-producing half runs
/// here, once, before the first measured call and outside the audit depth.
fn preload_records(server: &mut TlsStream<MemPipe>, count: usize) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  for _ in 0..count {
    let plain = vec![0x7a_u8; TLS_PLAIN];
    let mut write_fut = pin!(server.write(plain));
    let mut done = false;
    for _ in 0..HANDSHAKE_STEP_MAX {
      if let Poll::Ready((res, _back)) = write_fut.as_mut().poll(&mut cx) {
        res.expect("preload TLS record");
        done = true;
        break;
      }
    }
    assert!(done, "in-memory TLS record preload did not finish");
  }
}

/// One-time resources every audited symbol reads through `HARNESS`.
///
/// The instance lives on the stack of `main`, which is the audited thread, so
/// nothing here is reached through a destructor-registering thread-local.
struct Harness {
  /// Executor used by the spawn hot path.
  core: CoreContext,
  /// Timing wheel the arm/cancel hot path links its stack node into.
  wheel: TimerWheel,
  /// Plain `hio_sync` mutex and semaphore of the scheduling hot path.
  sync: (Mutex<u64>, Semaphore),
  /// Heap-backed local buffer cloned by the buffer hot path.
  buf_base: LocalBuf,
  /// Managed buffer pool of the network read hot path.
  managed: ManagedBufPool,
  /// In-flight slot table of the network read hot path.
  slab: PagedSlab,
  /// Connection pool and site key of the request hot path.
  pool: (ConnPool<u64>, SmolAuth),
  /// Same-core channel scene.
  chan: ChanScene,
  /// TLS record round trip scene.
  tls: TlsScene,
}

impl Harness {
  /// Builds every one-time resource before the audited symbols run.
  fn new() -> Self {
    let core = CoreContext::new();
    let wheel = TimerWheel::new(0);
    let sync = (Mutex::new(0), Semaphore::new(4));
    let buf_base = LocalBuf::from_vec(vec![0x5a; BUF_BYTE]);
    let managed = ManagedBufPool::try_new(BufPool::new(), MANAGED_CAP, MANAGED_LEN)
      .expect("valid managed pool geometry");
    let slab = PagedSlab::new();
    let auth = SmolAuth::new(Scheme::Http, "localhost", None).expect("inline site key");
    let pool = (ConnPool::new(), auth);

    let chan_ctx = CoreContext::new();
    let (tx, mut rx) = mpsc::channel::<u64>(CHAN_CAP);
    {
      let _guard = chan_ctx.enter();
      // The receiver parks on the channel's same-core waker slot, so every
      // audited send stores one value and wakes the real task through the L1
      // LIFO push; the following drive round polls it back to the parked state.
      chan_ctx.spawn(async move { while rx.recv().await.is_some() {} });
      black_box(chan_ctx.drive_budget(1).polled);
      // Allocate the lazy ring before the audited calls, so every measured send
      // finds a free slot and never enters the cold growth branch.
      let _ = tx.try_send(black_box(0_u64));
      black_box(chan_ctx.drive_budget(1).polled);
    }
    let chan = ChanScene { ctx: chan_ctx, tx };

    let (client, mut server) = tls_handshake();
    // Encrypt the records once, before the audited symbols run, so the measured
    // decrypt path never touches the record-producing half of the state machine.
    preload_records(&mut server, TLS_PRELOAD);
    drop(server);
    let tls = TlsScene {
      client,
      read_buf: Some(BufPool::new().alloc(SizeClass::K1)),
    };

    Self {
      core,
      wheel,
      sync,
      buf_base,
      managed,
      slab,
      pool,
      chan,
      tls,
    }
  }
}

/// Publishes the harness for the audited symbols and unpublishes it on drop.
///
/// The exclusive borrow of `Harness` ties the guard's lifetime to the published
/// state, so `main` cannot drop the harness while the cell still points at it.
struct PublishGuard<'a>(PhantomData<&'a mut Harness>);

impl<'a> PublishGuard<'a> {
  /// Publishes `harness` for later symbol calls.
  fn new(harness: &'a mut Harness) -> Self {
    HARNESS.with(|cell| cell.set(ptr::from_mut(harness)));
    Self(PhantomData)
  }
}

impl Drop for PublishGuard<'_> {
  fn drop(&mut self) {
    HARNESS.with(|cell| cell.set(ptr::null_mut()));
  }
}

/// Runs `op` on the harness published for the current thread, if any.
///
/// Kept `#[inline(always)]` so the body stays inside the exported symbol and
/// the audit keeps seeing the real hot path as a direct call chain.
#[inline(always)]
fn with_harness(op: impl FnOnce(&mut Harness)) {
  let Some(mut harness) = NonNull::new(HARNESS.with(Cell::get)) else {
    return;
  };
  // SAFETY: `main` holds the only exclusive borrow of the harness for the whole
  // audited run and the publish guard clears the cell before that borrow ends;
  // every symbol runs on the audited thread, one at a time, so the access is
  // unaliased.
  op(unsafe { harness.as_mut() });
}

/// Builds one client and one server configuration trusting a fresh certificate.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
fn pair_cfg() -> (Arc<ClientConfig>, Arc<ServerConfig>) {
  let cert_der = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut root_store = RootCertStore::empty();
  root_store.add(cert_der.clone()).expect("trust anchor");
  let client = ClientConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_root_certificates(root_store)
    .with_no_client_auth();
  let server = ServerConfig::builder_with_provider(Arc::new(default_provider()))
    .with_safe_default_protocol_versions()
    .expect("safe protocol versions")
    .with_no_client_auth()
    .with_single_cert(vec![cert_der], key)
    .expect("server configuration");
  (Arc::new(client), Arc::new(server))
}

/// Completes one TLS 1.3 handshake over the in-memory transport.
///
/// Both endpoints are polled side by side, and the pipe re-checks its queue on
/// every poll, so no external wake source is needed.
fn tls_handshake() -> (TlsStream<MemPipe>, TlsStream<MemPipe>) {
  let (client_cfg, server_cfg) = pair_cfg();
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, pool);
  let (client_io, server_io) = MemPipe::pair();
  let mut client_fut = pin!(connector.connect(SERVER_NAME, client_io));
  let mut server_fut = pin!(acceptor.accept(server_io));
  let mut cx = Context::from_waker(Waker::noop());
  let mut client_out = None;
  let mut server_out = None;
  for _ in 0..HANDSHAKE_STEP_MAX {
    if client_out.is_none()
      && let Poll::Ready(out) = client_fut.as_mut().poll(&mut cx)
    {
      client_out = Some(out);
    }
    if server_out.is_none()
      && let Poll::Ready(out) = server_fut.as_mut().poll(&mut cx)
    {
      server_out = Some(out);
    }
    if client_out.is_some() && server_out.is_some() {
      return (
        client_out
          .take()
          .expect("client handshake")
          .expect("client"),
        server_out
          .take()
          .expect("server handshake")
          .expect("server"),
      );
    }
  }
  panic!("in-memory TLS handshake did not finish");
}

/// Single-core spawn, same-core wake-up dequeue and plain synchronization.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_spawn_local_poll() {
  with_harness(|harness| {
    let ctx = &harness.core;
    let _guard = ctx.enter();
    // Both calls stay direct so the static call graph of the audit reaches the
    // real spawn and drive bodies.
    let join = ctx.spawn(ready(black_box(1_u64)));
    let stat = ctx.drive_budget(1);
    black_box(stat.polled);
    drop(join);
    let (mutex, sem) = &harness.sync;
    if let Ok(guard) = mutex.try_lock() {
      black_box(*guard);
      drop(guard);
    }
    if let Ok(permit) = sem.try_acquire(1) {
      black_box(permit.cnt());
    }
  });
}

/// Arms one stack-inline timing-wheel node and cancels it before it fires.
///
/// The node links straight into the resident 4 KB wheel instead of going
/// through a `Sleep` future, so the measured range is the arm and disarm core
/// itself and owns no heap state to release.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_timer_arm_cancel() {
  with_harness(|harness| {
    let wheel = &mut harness.wheel;
    let node = pin!(TimerNode::new(wheel.now_ns() + 4 * NS_PER_TICK));
    let node_ptr = NonNull::from(&*node);
    // SAFETY: `node` is pinned on this frame and is not linked in any wheel.
    let (armed, old) = unsafe { wheel.arm(node_ptr, Waker::noop().clone()) };
    black_box(armed);
    drop(old);
    // SAFETY: the call above linked this pinned node into `wheel`, and the node
    // stays pinned until it is disarmed here.
    let cancelled = unsafe { wheel.disarm(node_ptr) };
    black_box(cancelled.is_some());
    drop(cancelled);
  });
}

/// Borrows and returns one managed read buffer and one in-flight slot.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_tcp_managed_read() {
  with_harness(|harness| {
    let buf = harness.managed.alloc_class(SizeClass::K4);
    black_box(buf.cap());
    drop(buf);
    let key = harness.slab.alloc(0, 0);
    black_box(harness.slab.live_slot_cnt());
    black_box(harness.slab.free(key));
  });
}

/// Clones, slices, splits and releases one non-atomic local buffer.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_local_buf_slice() {
  with_harness(|harness| {
    let base = &harness.buf_base;
    let view = base.slice(0..VIEW_LEN);
    let mut split = base.clone();
    let head = split.split_to(HEAD_LEN);
    black_box(view.len() + head.len() + split.len());
  });
}

/// Looks up one connection site, borrows a pooled connection and returns it.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_req_pool_borrow_return() {
  with_harness(|harness| {
    let (pool, auth) = &mut harness.pool;
    pool.put_idle(auth.clone(), 7, 0);
    if let Some(mut conn) = pool.try_acquire(auth, 0) {
      black_box(*conn.conn());
      conn.mark_reusable(0);
    }
    black_box(pool.idle_cnt());
  });
}

/// Decrypts one pre-encrypted record in place through the client stream.
///
/// The call is direct, so the audit follows the real `hio_tls` read chain from
/// the exported symbol instead of an out-of-line wrapper that would shorten it.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_tls_in_place_decrypt() {
  with_harness(|harness| {
    let TlsScene { client, read_buf } = &mut harness.tls;
    // The block is parked between calls, so the measured read reuses it
    // instead of leasing or freeing storage.
    let Some(cipher) = read_buf.take() else {
      return;
    };
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut read_fut = pin!(client.read(cipher));
    let mut step = 0_usize;
    loop {
      match read_fut.as_mut().poll(&mut cx) {
        Poll::Ready((res, back)) => {
          black_box(res.is_ok());
          *read_buf = Some(back);
          break;
        }
        Poll::Pending => {
          step += 1;
          // A record that never arrives drops the future and returns the block
          // to its pool; the next call then parks nothing and skips the read.
          if step > 4 {
            break;
          }
        }
      }
    }
  });
}

/// Wakes a parked same-core waiter through the real zero-atomic mpsc send path.
///
/// The ring grows lazily, but the setup round allocates it first, so the
/// steady-state send takes the outlined fast path; the send itself is called
/// directly from the exported symbol, so the audit follows the real
/// `try_send` body instead of an out-of-line wrapper that would shorten it.
#[inline(never)]
#[unsafe(no_mangle)]
pub extern "C" fn hot_chan_same_core_wake() {
  with_harness(|harness| {
    let scene = &harness.chan;
    let _guard = scene.ctx.enter();
    // The real send pushes one value and wakes the parked receiver through the
    // task waker's L1 LIFO push, touching only plain `Cell` state; the drive
    // round then polls it, so the measured range covers the whole wake path.
    black_box(scene.tx.try_send(black_box(1_u64)).is_ok());
    let stat = scene.ctx.drive_budget(1);
    black_box(stat.polled);
  });
}

fn main() {
  let mut harness = Harness::new();
  let guard = PublishGuard::new(&mut harness);
  let hot_li: [extern "C" fn(); 7] = [
    hot_spawn_local_poll,
    hot_timer_arm_cancel,
    hot_tcp_managed_read,
    hot_local_buf_slice,
    hot_req_pool_borrow_return,
    hot_tls_in_place_decrypt,
    hot_chan_same_core_wake,
  ];
  // A few rounds keep every body alive and exercised without turning the
  // harness into a benchmark of its own.
  for hot in hot_li {
    for _ in 0..4 {
      // The call stays observable through its exported symbol, so the value is
      // discarded instead of being fed to `black_box` as a unit.
      hot();
    }
  }
  drop(guard);
  drop(harness);
}
