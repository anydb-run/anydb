#![cfg(all(target_os = "macos", feature = "net"))]

//! macOS socket handles on top of the shared readiness engine.
//!
//! Darwin's `kqueue` reports readiness on an edge, so adoption stages one
//! `EVFILT_READ` for the whole life of the socket, and the write filter is
//! armed lazily on the first blocked write. Readiness therefore arrives only
//! when the kernel state changes, and a read wait never issues a change call.
//! The shared engine owns the cached readiness, the slot
//! table and every stream, datagram and Unix-domain operation; this module
//! supplies the `kevent64` staging calls and the public handle types.

use std::{
  cell::RefCell,
  mem::size_of,
  os::fd::{OwnedFd, RawFd},
  rc::{Rc, Weak},
};

use hio_buf::{ManagedBuf, ManagedBufPool};
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_reactor::READ_SPEC;
use hio_reactor::{
  RD_ERR, READ_KERNEL_MASK, READ_MASK, ReactorHost, ReadyEvent, Sock as ReactorSock, SockReady,
  UnboundSock as ReactorUnbound, WR_READY,
};
use hio_slab::ReadyKey;
use hio_trait::{ErrorKind, IoError, IoResult, ReclaimHook, TXT_FOREIGN_SOCK};
use libc::{EV_ADD, EV_CLEAR, EVFILT_READ, EVFILT_WRITE, c_int, kevent64_s};

use crate::kqueue::{DriverInner, MacDriver, PendingReg, defer_release, defer_write_interest};

/// Largest size a socket handle may occupy, asserted to stay at or under
/// 24 bytes so a stream keeps its slab footprint small.
const SOCK_BYTE_MAX: usize = 24;

/// Configured socket that no loop owns yet.
///
/// The handle carries linear ownership and is `Send`, so it moves by value to
/// the core that adopts it. Dropping it only closes the descriptor.
pub struct UnboundSock(pub(crate) ReactorUnbound);

/// Socket handle adopted by one loop.
///
/// The value is `!Send` because it holds the single-core readiness state of its
/// socket and a weak reference to the loop that owns its slot; it lives and
/// dies on that loop's thread. The descriptor and every registered filter share
/// one [`ReadyKey`], so the kernel event of either filter resolves to the same
/// [`SockReady`].
pub struct MacSock(pub(crate) ReactorSock<MacDriver>);

const _: () = assert!(size_of::<MacSock>() <= SOCK_BYTE_MAX);

/// Handle to one managed buffer pool owned by a loop.
pub type MacBufPool = ManagedBufPool;

/// Buffer borrowed from a [`MacBufPool`] and returned on drop.
pub type MacManagedBuf = ManagedBuf;

hio_reactor::net_driver_impl!(MacDriver, MacSock, UnboundSock, MacBufPool, MacManagedBuf);

/// `kqueue` has no kernel TLS record layer, so the handle answers the default
/// unsupported view without naming a platform crate.
#[cfg(feature = "tcp")]
impl hio_trait::AsKtlsFd for MacSock {}

/// Builds the readiness report of one `kevent64` event.
pub(crate) fn ready_event(filter: i16, eof: bool, err: bool, hint: Option<u32>) -> ReadyEvent {
  ReadyEvent {
    readable: filter == EVFILT_READ,
    writable: filter == EVFILT_WRITE,
    eof,
    err,
    hint,
  }
}

impl MacDriver {
  /// Removes `sock` from this loop's kernel poller while keeping its handle and
  /// readiness slot alive.
  ///
  /// The idle batch watch parks connections outside the main loop. Keeping the
  /// handle alive lets [`Self::resume_sock`] re-arm the very same slot, so a
  /// park/unpark cycle neither rebuilds the readiness state nor allocates.
  ///
  /// # Errors
  ///
  /// Returns the untouched handle when it belongs to another loop, is already
  /// closed, or the loop state is borrowed right now.
  pub fn suspend_sock(&self, sock: MacSock) -> Result<MacSock, (MacSock, IoError)> {
    if !sock.0.belongs_to(self.inner()) {
      return Err((sock, IoError::invalid_input(TXT_FOREIGN_SOCK)));
    }
    let fd = sock.raw_fd();
    if fd < 0 {
      return Err((sock, IoError::closed()));
    }
    let Ok(mut inner) = self.inner().try_borrow_mut() else {
      return Err((sock, IoError::new(ErrorKind::WouldBlock)));
    };
    let ready = sock.0.ready();
    let key = ready.key();
    // Drop every staged change still addressed to this slot before the
    // committed filters leave the kernel, so a queued `EV_ADD` cannot re-arm a
    // descriptor that is parked in the batch watch.
    inner.drop_staged(key);
    if inner.sock_key_by_fd.get(&fd) == Some(&key) {
      inner.sock_key_by_fd.remove(&fd);
    }
    inner.delete_fd_filters(fd);
    drop(inner);
    ready.set_registered(false);
    ready.mark_write_disarmed();
    Ok(sock)
  }

  /// Restores the kernel readiness of a handle parked by [`Self::suspend_sock`].
  ///
  /// The readiness slot survived the park, so the same key is armed again and
  /// no readiness state is rebuilt.
  ///
  /// # Errors
  ///
  /// Reports a handle owned by another loop, or one whose descriptor was
  /// already taken by a close.
  pub fn resume_sock(&self, sock: MacSock) -> IoResult<MacSock> {
    if !sock.0.belongs_to(self.inner()) {
      return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
    }
    let fd = sock.raw_fd();
    if fd < 0 {
      return Err(IoError::closed());
    }
    let ready = sock.0.ready();
    let key = ready.key();
    let mut inner = self.inner().borrow_mut();
    // A handle that is still registered, or one whose registration is already
    // staged, keeps the change it owns: staging a second `EV_ADD` would only
    // duplicate the entry.
    if ready.registered() || inner.sock_key_by_fd.contains_key(&fd) {
      return Ok(sock);
    }
    // The live readiness slot is the only owner of the key, so a resume after a
    // concurrent close fails instead of arming a stale key.
    let Some(ready_rc) = inner.reactor.ready.lookup(key) else {
      return Err(IoError::closed());
    };
    inner.sock_key_by_fd.insert(fd, key);
    // The registration is marked through `PendingReg` once the turn submits the
    // change, exactly like `register_sock`.
    let end_idx = inner.staged_len() + 1;
    inner.pending_reg_li.push(PendingReg {
      key,
      ready: ready_rc,
      end_idx,
    });
    // `EV_CLEAR` keeps the restored filter edge-triggered exactly like the
    // adoption that first armed it; `EV_ADD` reports data already queued while
    // the descriptor was parked.
    inner.stage_change(kevent64_s {
      ident: fd as u64,
      filter: EVFILT_READ,
      flags: EV_ADD | EV_CLEAR,
      fflags: 0,
      data: 0,
      udata: key.encode(),
      ext: [0, 0],
    });
    inner.note_staged(key);
    Ok(sock)
  }
}

impl ReactorHost for MacDriver {
  type Inner = DriverInner;

  fn inner_rc(&self) -> &Rc<RefCell<DriverInner>> {
    self.inner()
  }

  fn register_sock(
    inner: &mut DriverInner,
    fd: RawFd,
    ready: &Rc<SockReady>,
  ) -> IoResult<ReadyKey> {
    // Adoption stages the read filter for the whole life of the handle:
    // `EV_CLEAR` turns it edge triggered, so steady-state traffic needs no
    // further change call. The change rides the next wait instead of a
    // dedicated `kevent64` call, which folds a fresh connection into the turn
    // that already has to wait. `EV_RECEIPT` is omitted on purpose: a receipt
    // would force that turn to flush the list separately. The write filter is
    // armed lazily on the first blocked write, so a write-light socket avoids
    // an extra filter setup.
    let key = inner.reactor.ready.register(Rc::downgrade(ready));
    // Recorded so the watch layer can reject a raw-descriptor knote that would
    // silently replace the staged socket filter below.
    inner.sock_key_by_fd.insert(fd, key);
    let udata = key.encode();
    // The registration is recorded beside the change, so the turn that submits
    // it marks the socket through the pointer it already holds instead of
    // decoding the change and looking its slot up again. The index is relative
    // to the staged front, which the consumed prefix of an earlier submission
    // leaves untouched.
    let end_idx = inner.staged_len() + 1;
    inner.pending_reg_li.push(PendingReg {
      key,
      ready: Rc::clone(ready),
      end_idx,
    });
    inner.stage_change(kevent64_s {
      ident: fd as u64,
      filter: EVFILT_READ,
      flags: EV_ADD | EV_CLEAR,
      fflags: 0,
      data: 0,
      udata,
      ext: [0, 0],
    });
    inner.note_staged(key);
    Ok(key)
  }

  fn unregister_sock(inner: &mut DriverInner, key: ReadyKey, fd: Option<RawFd>, _registered: bool) {
    // A registered socket whose staged changes already reached the kernel owns
    // nothing in the tail, so the close stays O(1) instead of scanning it.
    inner.note_release(key);
    // Only a key match drops the entry: the descriptor number may already
    // belong to a later adoption.
    if let Some(fd) = fd
      && inner
        .sock_key_by_fd
        .get(&fd)
        .is_some_and(|&held| held == key)
    {
      inner.sock_key_by_fd.remove(&fd);
    }
    inner.reactor.ready.unregister(key);
  }

  fn detach_sock(inner: &mut DriverInner, key: ReadyKey, fd: RawFd, registered: bool) {
    Self::unregister_sock(inner, key, Some(fd), registered);
    inner.delete_fd_filters(fd);
  }

  fn defer_unregister(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey, fd: OwnedFd) {
    defer_release(owner, key, fd);
  }

  fn set_write_interest(inner: &mut DriverInner, key: ReadyKey, fd: RawFd) -> IoResult<()> {
    {
      // The socket is resolved before anything is staged: a rejected key must
      // leave no change behind that compaction could never recognize.
      let pos = inner.pending_reg_li.iter().position(|reg| reg.key == key);
      let ready = if pos.is_some() {
        None
      } else {
        let Some(ready) = inner.reactor.ready.lookup(key) else {
          return Err(IoError::closed());
        };
        Some(ready)
      };
      // A write interest may join a registration that is still staged or one
      // the kernel already accepted. Either way the entry records one past its
      // last staged change and keeps the entries ordered by that index.
      let end_idx = inner.staged_len() + 1;
      inner.stage_change(kevent64_s {
        ident: fd as u64,
        filter: EVFILT_WRITE,
        flags: EV_ADD | EV_CLEAR,
        fflags: 0,
        data: 0,
        udata: key.encode(),
        ext: [0, 0],
      });
      if let Some(pos) = pos {
        let mut reg = inner.pending_reg_li.remove(pos);
        reg.end_idx = end_idx;
        inner.pending_reg_li.push(reg);
      } else if let Some(ready) = ready {
        inner.pending_reg_li.push(PendingReg {
          key,
          ready,
          end_idx,
        });
      }
      inner.note_staged(key);
    }
    Ok(())
  }

  fn defer_write_interest(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey) {
    defer_write_interest(owner, key);
  }

  fn add_reclaim(inner: &mut DriverInner, hook: Weak<dyn ReclaimHook>) {
    inner.reactor.add_reclaim(hook);
  }

  // A peer read half-close (`RD_EOF`) says nothing about the local write side,
  // so it must neither wake a parked writer nor be cleared by its `EAGAIN`: the
  // edge-triggered `EV_EOF` is delivered once and the read side owns that bit.
  // `EVFILT_WRITE` reports its own end of stream as `writable` plus `RD_ERR`.
  const WRITE_MASK: u8 = WR_READY | RD_ERR;
  const CLEAR_READ: u8 = READ_MASK;
  const CLEAR_READ_KERNEL: u8 = READ_KERNEL_MASK;
  const CLEAR_WRITE: u8 = WR_READY | RD_ERR;
  const SEND_FLAG: c_int = 0;
  const RECV_FLAG: c_int = 0;

  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  fn note_stream_read(ready: &SockReady, read: usize, cap: usize) {
    if read == 0 {
      return;
    }
    let hint = ready.take_rd_hint() as usize;
    if read < cap {
      ready.clear(READ_SPEC);
      return;
    }
    // `EVFILT_READ` carries the kernel's buffered byte count in `ev.data`.
    // When a full-buffer read consumes all announced bytes, clearing `READ_SPEC`
    // avoids a doomed follow-up `recv() -> EAGAIN` round trip; if bytes remain,
    // carry the residual estimate forward.
    if hint > read {
      ready.set_rd_hint((hint - read).min(u32::MAX as usize) as u32);
    } else if hint != 0 {
      ready.clear(READ_SPEC);
    }
  }
}
