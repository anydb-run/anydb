//! Portable process signal kinds, compact signal bit sets and the streaming
//! signal watch contract.
//!
//! The module stays free of platform gates and external dependencies so every
//! backend maps its native signal numbers onto the same fixed vocabulary and
//! reuses one bitmap representation.

use core::{
  future::Future,
  iter::FusedIterator,
  ops::{BitAndAssign, BitOr, BitOrAssign},
};

use crate::{IoDriver, IoResult};

/// Process signal class tracked by [`SignalDriver`].
///
/// Variant values double as bit positions in [`SignalSet`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SignalKind {
  /// Interactive interrupt (`SIGINT` / Ctrl+C).
  Interrupt = 0,
  /// Polite termination request (`SIGTERM`).
  Terminate = 1,
  /// Unix-only hang-up (`SIGHUP`), conventionally used to trigger a reload.
  Hangup = 2,
  /// Core-dumping quit request (`SIGQUIT`).
  Quit = 3,
  /// Windows console close (`CTRL_CLOSE_EVENT`); unsupported on Unix.
  Close = 4,
  /// Session end (`SIGLOGOUT` on BSD-derived systems).
  Logoff = 5,
  /// Terminal window size change (`SIGWINCH`).
  WindowResize = 6,
  /// Application-defined signal one (`SIGUSR1`).
  User1 = 7,
  /// Application-defined signal two (`SIGUSR2`).
  User2 = 8,
  /// Child process state change (`SIGCHLD`).
  Child = 9,
  /// Broken pipe (`SIGPIPE`).
  Pipe = 10,
  /// Alarm timer expiry (`SIGALRM`).
  Alarm = 11,
  /// Resume after stop (`SIGCONT`).
  Continue = 12,
}

impl SignalKind {
  /// Number of defined signal kinds, equal to the low bits used by [`SignalSet`].
  pub const COUNT: usize = 13;

  /// Bit position of this kind inside a [`SignalSet`].
  #[inline]
  pub const fn index(self) -> usize {
    self as usize
  }

  /// Recovers a kind from its bit position, rejecting out-of-range indexes.
  #[inline]
  pub const fn from_index(index: usize) -> Option<Self> {
    Some(match index {
      0 => Self::Interrupt,
      1 => Self::Terminate,
      2 => Self::Hangup,
      3 => Self::Quit,
      4 => Self::Close,
      5 => Self::Logoff,
      6 => Self::WindowResize,
      7 => Self::User1,
      8 => Self::User2,
      9 => Self::Child,
      10 => Self::Pipe,
      11 => Self::Alarm,
      12 => Self::Continue,
      _ => return None,
    })
  }

  /// Single-bit word selecting this kind.
  #[inline]
  pub const fn bit(self) -> u16 {
    1u16 << self.index()
  }

  /// Singleton set containing only this kind.
  #[inline]
  pub const fn as_set(self) -> SignalSet {
    SignalSet::from_kind(self)
  }
}

// Keeps `COUNT` in lockstep with the last variant so a new kind cannot be
// silently cut off by the `ALL` mask.
const _: () = assert!(SignalKind::Continue.index() + 1 == SignalKind::COUNT);

/// Compact bitmap of [`SignalKind`] values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignalSet(u16);

crate::assert_size!(SignalSet, 2);

impl SignalSet {
  /// No signal selected.
  pub const EMPTY: Self = Self(0);
  /// Interactive interrupt only.
  pub const INTERRUPT: Self = Self(SignalKind::Interrupt.bit());
  /// Interrupt and termination, the default graceful-stop pair.
  pub const TERM: Self = Self(SignalKind::Interrupt.bit() | SignalKind::Terminate.bit());
  /// Signals that ask a process to shut down; disjoint from [`Self::RELOAD`].
  pub const SHUTDOWN: Self = Self(
    SignalKind::Interrupt.bit()
      | SignalKind::Terminate.bit()
      | SignalKind::Quit.bit()
      | SignalKind::Close.bit()
      | SignalKind::Logoff.bit(),
  );
  /// Hang-up only, conventionally used to trigger a reload.
  pub const RELOAD: Self = Self(SignalKind::Hangup.bit());
  /// Every defined signal kind.
  pub const ALL: Self = Self((1u16 << SignalKind::COUNT) - 1);

  /// Set containing only `kind`.
  #[inline]
  pub const fn from_kind(kind: SignalKind) -> Self {
    Self(kind.bit())
  }

  /// Builds a set from a raw bit word, dropping undefined bits.
  #[inline]
  pub const fn from_raw(raw: u16) -> Self {
    Self(raw & Self::ALL.0)
  }

  /// Raw bit representation.
  #[inline]
  pub const fn raw(self) -> u16 {
    self.0
  }

  /// Whether no signal is selected.
  #[inline]
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Number of selected signals.
  #[inline]
  pub const fn len(self) -> usize {
    self.0.count_ones() as usize
  }

  /// Whether `kind` is selected.
  #[inline]
  pub const fn contains(self, kind: SignalKind) -> bool {
    (self.0 & kind.bit()) != 0
  }

  /// Adds `kind` to the selection.
  #[inline]
  pub const fn with(self, kind: SignalKind) -> Self {
    Self(self.0 | kind.bit())
  }

  /// Removes `kind` from the selection.
  #[inline]
  pub const fn without(self, kind: SignalKind) -> Self {
    Self(self.0 & !kind.bit())
  }

  /// Union of two sets.
  #[inline]
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Intersection of two sets.
  #[inline]
  pub const fn intersect(self, other: Self) -> Self {
    Self(self.0 & other.0)
  }

  /// Signals in `self` that are absent from `other`.
  #[inline]
  pub const fn difference(self, other: Self) -> Self {
    Self(self.0 & !other.0)
  }

  /// Lowest-indexed selected signal.
  #[inline]
  pub const fn first(self) -> Option<SignalKind> {
    if self.0 == 0 {
      return None;
    }
    SignalKind::from_index(self.0.trailing_zeros() as usize)
  }

  /// Removes and returns the lowest-indexed selected signal.
  #[inline]
  pub fn pop_first(&mut self) -> Option<SignalKind> {
    let kind = self.first()?;
    self.0 &= !kind.bit();
    Some(kind)
  }

  /// Iterates selected signals in ascending index order.
  #[inline]
  pub fn iter(self) -> SignalSetIter {
    SignalSetIter { mask: self.0 }
  }
}

impl BitOr for SignalSet {
  type Output = Self;

  #[inline]
  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

impl BitOrAssign for SignalSet {
  #[inline]
  fn bitor_assign(&mut self, rhs: Self) {
    *self = self.union(rhs);
  }
}

impl BitAndAssign for SignalSet {
  #[inline]
  fn bitand_assign(&mut self, rhs: Self) {
    *self = self.intersect(rhs);
  }
}

impl From<SignalKind> for SignalSet {
  #[inline]
  fn from(kind: SignalKind) -> Self {
    Self::from_kind(kind)
  }
}

impl IntoIterator for SignalSet {
  type Item = SignalKind;
  type IntoIter = SignalSetIter;

  #[inline]
  fn into_iter(self) -> Self::IntoIter {
    self.iter()
  }
}

/// Ascending iterator over the signals selected in a [`SignalSet`].
///
/// Each step clears the lowest set bit, so a full pass costs O(popcount)
/// instead of scanning all [`SignalKind::COUNT`] positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignalSetIter {
  /// Remaining signal bits not yet yielded.
  mask: u16,
}

impl Iterator for SignalSetIter {
  type Item = SignalKind;

  #[inline]
  fn next(&mut self) -> Option<SignalKind> {
    if self.mask == 0 {
      return None;
    }
    let index = self.mask.trailing_zeros() as usize;
    self.mask &= self.mask - 1;
    // Every constructor masks undefined bits, so `index` is always in range.
    SignalKind::from_index(index)
  }

  #[inline]
  fn size_hint(&self) -> (usize, Option<usize>) {
    let len = self.mask.count_ones() as usize;
    (len, Some(len))
  }
}

impl ExactSizeIterator for SignalSetIter {
  #[inline]
  fn len(&self) -> usize {
    self.mask.count_ones() as usize
  }
}

impl FusedIterator for SignalSetIter {}

/// Streaming process signal watch contract.
///
/// One opened [`Self::Signal`] handle keeps receiving deliveries for every
/// kind requested in its [`SignalSet`], so consecutive awaits cannot lose a
/// transient signal between them.
pub trait SignalDriver: IoDriver + Sized {
  /// Persistent watch handle receiving every signal enabled at open time.
  type Signal: 'static;

  /// Opens a watch that queues every signal in `set` until it is awaited.
  ///
  /// `set` is expected to be a subset of [`crate::Cap::signal`].
  fn signal_open(&self, set: SignalSet) -> IoResult<Self::Signal>;

  /// Awaits the next queued delivery on `sig`.
  ///
  /// The order between kinds queued at the same time is backend-defined.
  fn signal_next<'a>(
    &'a self,
    sig: &'a Self::Signal,
  ) -> impl Future<Output = IoResult<SignalKind>> + use<'a, Self>;

  /// Releases a watch handle; the default implementation just drops it.
  fn signal_close(&self, sig: Self::Signal) -> IoResult<()> {
    drop(sig);
    Ok(())
  }
}
