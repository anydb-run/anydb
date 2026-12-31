//! Zero-lock accept-side dispatch of linear unbound sockets across mesh cores.
//!
//! An acceptor on one core hands every unbound socket to a target worker core
//! through the mesh's directed SPSC matrix. A cache-padded atomic load table
//! tracks outstanding connections per core, so the default power-of-two-choices
//! policy needs only two relaxed reads and keeps accepted connection counts
//! balanced without a global lock. Each dispatched socket carries an RAII load
//! guard: the target's count stays incremented for as long as the worker owns
//! the socket, and every failure path — a full ring, a cancelled dispatch or a
//! mesh shutdown — automatically rolls the count back.
//!
//! [`SockDispatcher::split`] consumes the dispatcher and yields exactly one [`SockCorePort`]
//! per core. A port writes only its own matrix row and reads only its own matrix
//! column, which preserves the one-producer/one-consumer invariants of every
//! directed slot. Ports are `Send` but deliberately `!Sync`, so a port must stay
//! owned by one core at a time.

use core::{
  cell::Cell,
  marker::PhantomData,
  sync::atomic::{AtomicU32, Ordering},
};
use std::{net::SocketAddr, sync::Arc};

use fastrand::Rng;
use hio_queue::CachePad;
use hio_trait::{CoreId, RemoteWake};

use crate::{
  CORE_GRID_MAX,
  error::{MeshError, Result},
  spsc::MeshSpscMatrix,
  wake::{CoreWakeGate, WakeMatrix},
};

/// Default non-zero seed for the power-of-two-choices generator.
const DEFAULT_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// Per-core active-connection counters, one padded cache line per core.
///
/// Reads are hints for placement, not synchronization points: every counter is
/// independent, so a placement decision never needs a global snapshot.
#[derive(Debug)]
pub struct CoreLoadTable {
  load_li: Box<[CachePad<AtomicU32>]>,
}

impl CoreLoadTable {
  /// Builds a zeroed table with exactly `core_cnt` cache-padded counters.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::ZeroCore`] when `core_cnt` is zero, and
  /// [`MeshError::CoreLimit`] when `core_cnt` exceeds [`CORE_GRID_MAX`].
  pub fn new(core_cnt: usize) -> Result<Self> {
    if core_cnt == 0 {
      return Err(MeshError::ZeroCore);
    }
    if core_cnt > CORE_GRID_MAX {
      return Err(MeshError::CoreLimit { core_cnt });
    }
    let mut load_li = Vec::with_capacity(core_cnt);
    load_li.resize_with(core_cnt, || CachePad::new(AtomicU32::new(0)));
    Ok(Self {
      load_li: load_li.into_boxed_slice(),
    })
  }

  /// Number of cores covered by the table.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.load_li.len()
  }

  /// Reads one core's active-connection count with relaxed ordering.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `core` is outside the table.
  #[inline]
  pub fn load(&self, core: usize) -> Result<u32> {
    Ok(self.cell(core)?.load(Ordering::Relaxed))
  }

  /// Increments one core's count and returns the value after the increment.
  ///
  /// [`OwnedConnGuard::acquire`] validates the core first, so every increment
  /// has exactly one matching decrement. Placement reads are relaxed, so a
  /// concurrent observer may see the new value with a short delay.
  #[inline]
  pub(crate) fn inc(&self, core: usize) -> u32 {
    self.load_li[core]
      .0
      .fetch_add(1, Ordering::Relaxed)
      .wrapping_add(1)
  }

  /// Decrements one core's count and returns the value after the decrement.
  ///
  /// Only [`OwnedConnGuard::drop`] calls this, so the core came from a guard
  /// that already validated it. The count never falls below zero and only wraps
  /// at [`u32::MAX`], which is unreachable for a real connection count.
  #[inline]
  pub(crate) fn dec(&self, core: usize) -> u32 {
    self.load_li[core]
      .0
      .fetch_sub(1, Ordering::Relaxed)
      .wrapping_sub(1)
  }

  /// Sums every core's count into a wide integer.
  ///
  /// The counters are read independently, so the result is a hint rather than an
  /// atomic snapshot of the whole mesh.
  #[inline]
  pub fn total(&self) -> u64 {
    self
      .load_li
      .iter()
      .map(|cell| u64::from(cell.0.load(Ordering::Relaxed)))
      .sum()
  }

  /// Scans every core and returns the one with the lowest active count.
  ///
  /// Ties resolve to the lowest core index, which makes the result stable for a
  /// given table state.
  pub fn least_loaded(&self) -> usize {
    self
      .load_li
      .iter()
      .enumerate()
      .fold(
        (0usize, u32::MAX),
        |(best_core, best_load), (core, cell)| {
          let load = cell.0.load(Ordering::Relaxed);
          if load < best_load {
            (core, load)
          } else {
            (best_core, best_load)
          }
        },
      )
      .0
  }

  /// Resolves one counter to its atomic cell.
  #[inline]
  fn cell(&self, core: usize) -> Result<&AtomicU32> {
    self
      .load_li
      .get(core)
      .map(|cell| &cell.0)
      .ok_or(MeshError::InvalidCore {
        core,
        core_cnt: self.load_li.len(),
      })
  }

  /// Reads one counter without a bounds error, used only with validated indices.
  #[inline]
  fn load_relaxed(&self, core: usize) -> u32 {
    // SAFETY: every caller passes an index already bounded by `core_cnt`.
    unsafe { self.load_li.get_unchecked(core).0.load(Ordering::Relaxed) }
  }
}

/// RAII ownership of one active-connection slot in a [`CoreLoadTable`].
///
/// The guard is created before an envelope is queued. Dropping the envelope on a
/// full ring, on cancellation or during mesh shutdown therefore decrements the
/// target count exactly once, even when no worker ever adopts the socket.
#[derive(Debug)]
pub struct OwnedConnGuard {
  table: Arc<CoreLoadTable>,
  core: usize,
}

impl OwnedConnGuard {
  /// Registers one active connection on `core` and increments its counter.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `core` is outside the table.
  pub fn acquire(table: &Arc<CoreLoadTable>, core: usize) -> Result<Self> {
    if core >= table.core_cnt() {
      return Err(MeshError::InvalidCore {
        core,
        core_cnt: table.core_cnt(),
      });
    }
    table.inc(core);
    Ok(Self {
      table: Arc::clone(table),
      core,
    })
  }

  /// Core whose load slot this guard owns.
  #[inline]
  pub const fn core(&self) -> usize {
    self.core
  }
}

impl Drop for OwnedConnGuard {
  fn drop(&mut self) {
    // `acquire` validated the core, and only this guard's own increment is
    // ever decremented, so the count cannot go negative.
    self.table.dec(self.core);
  }
}

/// Strategy used to choose the target core for a new connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SelectPolicy {
  /// Sample two distinct cores and pick the lighter one in O(1).
  #[default]
  PowerOfTwo,
  /// Advance a per-selector cursor across cores in order.
  RoundRobin,
  /// Scan every core and pick the lowest active count.
  LeastLoaded,
}

/// Stateful per-core selection helper configured by a [`SelectPolicy`].
///
/// Each split [`SockCorePort`] owns one selector, so an acceptor core can keep
/// its random state and round-robin cursor on its own cache line without sharing
/// mutable state with another core.
#[derive(Debug, Clone)]
pub struct CoreSelector {
  policy: SelectPolicy,
  rng: fastrand::Rng,
  rr_cursor: usize,
}

impl CoreSelector {
  /// Creates a selector with a fixed non-zero generator seed.
  #[inline]
  pub fn new(policy: SelectPolicy) -> Self {
    Self::new_seeded(policy, DEFAULT_SEED)
  }

  /// Creates a selector whose generator uses `seed` verbatim.
  ///
  /// Zero is a valid seed, so it is honoured like any other value.
  #[inline]
  pub fn new_seeded(policy: SelectPolicy, seed: u64) -> Self {
    Self {
      policy,
      rng: Rng::with_seed(seed),
      rr_cursor: 0,
    }
  }

  /// Picks a target core for one new connection.
  ///
  /// [`SelectPolicy::PowerOfTwo`] performs two relaxed counter reads and is O(1);
  /// [`SelectPolicy::LeastLoaded`] scans the table in O(core_cnt); and
  /// [`SelectPolicy::RoundRobin`] is O(1).
  #[inline]
  pub fn select(&mut self, load: &CoreLoadTable) -> usize {
    // `CoreLoadTable::new` rejects a zero core count, so this is never zero.
    let core_cnt = load.core_cnt();
    match self.policy {
      SelectPolicy::PowerOfTwo => {
        if core_cnt == 1 {
          return 0;
        }
        let first = (self.next_u64() % core_cnt as u64) as usize;
        // `step` ranges over `0..core_cnt - 1`, so `second` is distinct from
        // `first` without a retry loop.
        let step = (self.next_u64() % (core_cnt as u64 - 1)) as usize;
        let second = (first + 1 + step) % core_cnt;
        if load.load_relaxed(first) <= load.load_relaxed(second) {
          first
        } else {
          second
        }
      }
      SelectPolicy::RoundRobin => {
        let core = self.rr_cursor % core_cnt;
        self.rr_cursor = self.rr_cursor.wrapping_add(1);
        core
      }
      SelectPolicy::LeastLoaded => load.least_loaded(),
    }
  }

  /// Advances the generator and returns its next value.
  #[inline]
  fn next_u64(&mut self) -> u64 {
    self.rng.u64(..)
  }
}

/// Directed SPSC matrix shared by every split port.
///
/// The matrix is private to this module, and only [`SockCorePort`] may touch it.
/// That confinement is what makes the manual `Sync` implementation sound: a port
/// owns one matrix row and one matrix column, so every directed slot keeps exactly
/// one producer thread and one consumer thread.
struct SharedMatrix<T> {
  matrix: MeshSpscMatrix<T>,
}

impl<T> SharedMatrix<T> {
  /// Wraps one matrix as split-port shared state.
  #[inline]
  fn new(matrix: MeshSpscMatrix<T>) -> Self {
    Self { matrix }
  }

  /// Borrows the underlying matrix for a row/column operation.
  #[inline]
  fn get(&self) -> &MeshSpscMatrix<T> {
    &self.matrix
  }
}

// SAFETY: `split` yields exactly one `SockCorePort` per core, a port is `!Sync`
// and never cloned, and every port method writes only its own row and reads only
// its own column. Each directed slot therefore has one producer and one consumer,
// which is the invariant `MeshSpscMatrix` needs to be shared across threads. The
// wrapper is module-private, so no caller can bypass the port API, and the matrix
// is dropped only after the last port's `Arc` clone is gone.
unsafe impl<T: Send> Sync for SharedMatrix<T> {}

/// One dispatched connection moving through the mesh with its load guard.
#[derive(Debug)]
pub struct SockEnvelope<S> {
  /// Linear unbound socket handed to the target core.
  pub sock: S,
  /// Peer address observed by the acceptor.
  pub peer_addr: SocketAddr,
  guard: OwnedConnGuard,
}

impl<S> SockEnvelope<S> {
  /// Wraps a socket that has already acquired its target load slot.
  #[inline]
  fn new(sock: S, peer_addr: SocketAddr, guard: OwnedConnGuard) -> Self {
    Self {
      sock,
      peer_addr,
      guard,
    }
  }

  /// Target core whose load slot the envelope's guard owns.
  #[inline]
  pub fn core(&self) -> usize {
    self.guard.core()
  }

  /// Splits the envelope into its socket, peer address and load guard.
  ///
  /// Dropping the returned guard releases the connection slot; keeping it alive
  /// keeps the slot counted while the socket is still in flight.
  #[inline]
  pub fn into_inner_with_guard(self) -> (S, SocketAddr, OwnedConnGuard) {
    (self.sock, self.peer_addr, self.guard)
  }

  /// Converts the envelope into a target-side adopted socket.
  #[inline]
  pub fn into_adopted(self) -> AdoptedSock<S> {
    AdoptedSock {
      sock: self.sock,
      peer_addr: self.peer_addr,
      guard: self.guard,
    }
  }
}

/// Ownership of a connection adopted by its target core.
///
/// While this value lives, the target core's load slot stays incremented. When it
/// is dropped — after the connection closes, or because the worker shuts down —
/// the slot is released automatically.
#[derive(Debug)]
pub struct AdoptedSock<S> {
  /// Linear unbound socket now owned by the target core.
  pub sock: S,
  /// Peer address observed by the acceptor.
  pub peer_addr: SocketAddr,
  guard: OwnedConnGuard,
}

impl<S> AdoptedSock<S> {
  /// Core whose load slot this socket occupies.
  #[inline]
  pub fn core(&self) -> usize {
    self.guard.core()
  }

  /// Splits the adopted socket into its socket, peer address and load guard.
  ///
  /// Dropping the returned guard releases the connection slot; keeping it alive
  /// keeps the slot counted, which is what a driver needs when it registers the
  /// socket in a private fixed-file slot.
  #[inline]
  pub fn into_inner_with_guard(self) -> (S, SocketAddr, OwnedConnGuard) {
    (self.sock, self.peer_addr, self.guard)
  }
}

/// Result of splitting a [`SockDispatcher`] into one owned port per core.
///
/// The tuple also returns the shared load table and wake matrix so the owner can
/// inspect placement counters or observe sleep gates without borrowing a port.
pub type SockDispatchSplit<S, R> = (
  Vec<SockCorePort<S, R>>,
  Arc<CoreLoadTable>,
  Arc<WakeMatrix<R>>,
);

/// Accept-side dispatcher that hands linear unbound sockets to per-core ports.
///
/// Construction fixes the core count, the logical capacity of every directed
/// ring, the wake matrix and the selection policy. [`Self::split`] then hands out
/// one [`SockCorePort`] per core together with the shared load table and wake
/// matrix, and the dispatcher itself is consumed so the matrix cannot be split
/// twice.
pub struct SockDispatcher<S: Send, R: RemoteWake> {
  matrix: MeshSpscMatrix<SockEnvelope<S>>,
  load_table: Arc<CoreLoadTable>,
  wake: Arc<WakeMatrix<R>>,
  policy: SelectPolicy,
}

impl<S: Send, R: RemoteWake> SockDispatcher<S, R> {
  /// Builds a dispatcher with `core_cnt` cores and logical ring capacity `ring_cap`.
  ///
  /// The wake matrix must cover every core; extra gates past `core_cnt` are
  /// ignored.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::ZeroCore`] when `core_cnt` is zero,
  /// [`MeshError::ZeroRingCap`] when `ring_cap` is zero,
  /// [`MeshError::CoreLimit`] when `core_cnt` exceeds the 65536-slot grid a
  /// [`hio_trait::CoreId`] addresses, and [`MeshError::InvalidCore`] when the
  /// wake matrix has fewer gates than `core_cnt`.
  pub fn new(
    core_cnt: usize,
    ring_cap: usize,
    wake: WakeMatrix<R>,
    policy: SelectPolicy,
  ) -> Result<Self> {
    // Validated before any allocation, so a rejected build pays neither the
    // `core_cnt²` ring headers nor the load table. Every `CoreId` cast below
    // relies on this bound.
    if core_cnt > CORE_GRID_MAX {
      return Err(MeshError::CoreLimit { core_cnt });
    }
    // The subtraction cannot underflow: this arm requires
    // `core_cnt > wake.core_cnt() >= 0`, and `core_cnt == 0` falls through to
    // `MeshSpscMatrix::new`'s `ZeroCore`.
    if wake.core_cnt() < core_cnt {
      return Err(MeshError::InvalidCore {
        core: core_cnt - 1,
        core_cnt: wake.core_cnt(),
      });
    }
    let matrix = MeshSpscMatrix::new(core_cnt, ring_cap)?;
    let load_table = Arc::new(CoreLoadTable::new(core_cnt)?);
    Ok(Self {
      matrix,
      load_table,
      wake: Arc::new(wake),
      policy,
    })
  }

  /// Builds a dispatcher from one remote wake handle per core.
  ///
  /// # Errors
  ///
  /// Returns the same errors as [`Self::new`], plus [`MeshError::ZeroCore`] when
  /// `remote_li` is empty.
  pub fn new_from_remote_li(
    core_cnt: usize,
    ring_cap: usize,
    remote_li: Vec<R>,
    policy: SelectPolicy,
  ) -> Result<Self> {
    Self::new(core_cnt, ring_cap, WakeMatrix::new(remote_li)?, policy)
  }

  /// Number of cores in the dispatcher.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.load_table.core_cnt()
  }

  /// Consumes the dispatcher and yields one owned port per core.
  ///
  /// The ports, the load table and the wake matrix share the same underlying
  /// allocations through `Arc`. The matrix is dropped after the last port is
  /// gone, which also drops any socket still queued and releases its load guard.
  pub fn split(self) -> SockDispatchSplit<S, R> {
    let Self {
      matrix,
      load_table,
      wake,
      policy,
    } = self;
    let matrix = Arc::new(SharedMatrix::new(matrix));
    let core_cnt = load_table.core_cnt();
    let port_li = (0..core_cnt)
      .map(|core| SockCorePort {
        core,
        matrix: Arc::clone(&matrix),
        load_table: Arc::clone(&load_table),
        wake: Arc::clone(&wake),
        selector: CoreSelector::new_seeded(policy, DEFAULT_SEED ^ core as u64),
        single_thread: PhantomData,
      })
      .collect();
    (port_li, load_table, wake)
  }
}

/// One core's owned endpoint into the socket dispatcher.
///
/// A port writes its own row and reads its own column. It is `Send` so it can move
/// to its worker core, and `!Sync` so that row never gains a second producer.
pub struct SockCorePort<S: Send, R: RemoteWake> {
  core: usize,
  matrix: Arc<SharedMatrix<SockEnvelope<S>>>,
  load_table: Arc<CoreLoadTable>,
  wake: Arc<WakeMatrix<R>>,
  selector: CoreSelector,
  single_thread: PhantomData<Cell<()>>,
}

impl<S: Send, R: RemoteWake> SockCorePort<S, R> {
  /// Dense core slot owning this port.
  #[inline]
  pub fn core_id(&self) -> usize {
    self.core
  }

  /// Shared active-connection table of the mesh.
  #[inline]
  pub fn load_table(&self) -> &Arc<CoreLoadTable> {
    &self.load_table
  }

  /// Borrows this core's sleep-edge gate.
  ///
  /// The gate stays cache-padded inside [`WakeMatrix`]; this accessor exposes the
  /// gate itself so a worker can call `prepare_sleep`, `finish_sleep` or
  /// `notify_from` directly.
  #[inline]
  pub fn wake_gate(&self) -> &CoreWakeGate<R> {
    // SAFETY: `split` numbers every port in `0..core_cnt`, and `SockDispatcher::new`
    // rejected a wake matrix narrower than `core_cnt`.
    unsafe { self.wake.gate_at(self.core) }
  }

  /// Selects a target core and dispatches one socket to it.
  ///
  /// Returns the selected target index. The target's load slot is incremented
  /// before the envelope enters the ring and stays incremented until the adopted
  /// socket is dropped.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::QueueFull`] when the target ring cannot accept the
  /// envelope; the tentative load increment is rolled back before returning.
  pub fn dispatch(&mut self, sock: S, peer_addr: SocketAddr) -> Result<usize> {
    let target = self.selector.select(&self.load_table);
    self.dispatch_to(target, sock, peer_addr)?;
    Ok(target)
  }

  /// Dispatches one socket to an explicit target core.
  ///
  /// This is the sticky-routing and directed-testing entry point. The socket is
  /// consumed even when the dispatch fails: a full ring drops the envelope and
  /// rolls the load increment back.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `target` is outside the mesh, or
  /// [`MeshError::QueueFull`] when the target ring is full.
  pub fn dispatch_to(&self, target: usize, sock: S, peer_addr: SocketAddr) -> Result<()> {
    // This RMW incref/decref pair on the shared load row is the most expensive
    // atomic a connection pays, but it is correctness-critical: the refcount
    // owns the load slot the envelope guard releases, so no cheaper relaxed
    // scheme can replace it.
    let guard = OwnedConnGuard::acquire(&self.load_table, target)?;
    let envelope = SockEnvelope::new(sock, peer_addr, guard);
    // SAFETY: this port owns the producer row of `self.core`.
    if let Err((rejected, err)) = unsafe { self.matrix.get().try_push(self.core, target, envelope) }
    {
      // Dropping the rejected envelope releases the tentative load increment.
      drop(rejected);
      return Err(err);
    }
    // The element is already published. A backend wake failure is propagated
    // instead of swallowed: the target keeps the envelope queued, but nothing
    // else would retry its wake when no later message follows. The gate undoes a
    // failed claim, so a caller may retry the notification; it must retry only
    // the wake and never dispatch the socket a second time.
    // SAFETY: `OwnedConnGuard::acquire` rejected a target outside
    // `load_table.core_cnt()`, and `SockDispatcher::new` built that table at
    // `core_cnt <= wake.core_cnt()`.
    let gate = unsafe { self.wake.gate_at(target) };
    // The constructor invariant `core_cnt <= u16::MAX` keeps every core slot a
    // valid `CoreId`; the assert only pins that bound, so the `as u16` below
    // never truncates in release.
    debug_assert!(self.core <= u16::MAX as usize);
    gate.notify_from(CoreId(self.core as u16))?;
    Ok(())
  }

  /// Receives one raw envelope sent to this core by `from`.
  ///
  /// The guard inside the envelope keeps the sender's load slot alive, so a
  /// driver that only inspects or forwards the socket can return it to the ring
  /// without releasing the connection count.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `from` is outside the mesh.
  pub fn try_recv_envelope_from(&mut self, from: usize) -> Result<Option<SockEnvelope<S>>> {
    // SAFETY: this port owns the consumer column of `self.core`.
    unsafe { self.matrix.get().try_pop(from, self.core) }
  }

  /// Receives one socket sent to this core by `from`.
  ///
  /// # Errors
  ///
  /// Returns [`MeshError::InvalidCore`] when `from` is outside the mesh.
  pub fn try_recv_from(&mut self, from: usize) -> Result<Option<AdoptedSock<S>>> {
    Ok(
      self
        .try_recv_envelope_from(from)?
        .map(SockEnvelope::into_adopted),
    )
  }

  /// Drains up to `max_cnt` incoming sockets into `out_li` as adopted sockets.
  ///
  /// Senders are visited in fair round-robin order via the underlying matrix's
  /// per-receiver cursor, and the cursor advances past the last sender that
  /// delivered so a low-numbered flooder cannot starve higher-numbered cores.
  /// The returned count is the number appended to `out_li`; it is zero when no
  /// sender has a queued socket.
  pub fn drain_inbox(&mut self, out_li: &mut Vec<AdoptedSock<S>>, max_cnt: usize) -> usize {
    if max_cnt == 0 {
      return 0;
    }
    let core = self.core;
    // SAFETY: `core` is this port's own validated slot, so the drain cannot
    // report `InvalidCore`.
    unsafe {
      self
        .matrix
        .get()
        .drain_to_mapped(core, out_li, max_cnt, SockEnvelope::into_adopted)
        .unwrap_unchecked()
    }
  }

  /// Reports whether any sender has a queued socket for this core.
  #[inline]
  pub fn has_pending(&self) -> bool {
    // SAFETY: `self.core` is this port's own validated slot, so the probe
    // cannot report `InvalidCore`.
    unsafe { self.matrix.get().has_pending(self.core).unwrap_unchecked() }
  }
}
