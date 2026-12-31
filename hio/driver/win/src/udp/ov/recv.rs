//! Overlapped datagram receives and their pooled kernel state.

use std::{
  cell::RefCell,
  future::Future,
  mem::size_of,
  net::SocketAddr,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll},
};

use hio_trait::{IoResult, UdpPktMeta};
use windows_sys::Win32::{
  Foundation::HANDLE,
  Networking::WinSock::{SOCKADDR_STORAGE, SOCKET, WSABUF, WSAMSG, WSARecv, WSARecvFrom},
};

use super::{
  super::cmsg::{CTRL_BYTE_CNT, CTRL_WORD_CNT, decode_ctrl},
  wsamsg,
};
use crate::{
  iocp::{CancelTarget, OvState, WinDriver, submit_ov_state},
  net::{
    SockAddrBuf, WinSock, WsaRecvMsgFn, normalize_sock_err, recv_outcome, sock_outcome, trunc_err,
    trunc_len,
  },
  op_pool::{OpCell, OpPool},
};

thread_local! {
  /// Reusable cells for a pending datagram receive.
  ///
  /// `WSARecvMsg` keeps writing the source address and the ancillary buffer
  /// until the completion arrives, so the state must sit at one address from
  /// submission to completion; a pooled cell provides it without a per-datagram
  /// allocation.
  static RECV_POOL: Rc<RefCell<OpPool<RecvState>>> = Rc::new(RefCell::new(OpPool::new()));
  /// Reusable cells for a pending address-only datagram receive.
  static RECV_FROM_POOL: Rc<RefCell<OpPool<RecvFromState>>> =
    Rc::new(RefCell::new(OpPool::new()));
}

/// Message state the kernel fills for one received datagram.
///
/// The value is moved into a pooled cell before any pointer is written into it,
/// so every address the kernel keeps points into one cell that never moves.
struct RecvState {
  /// Source address the kernel fills.
  name: SockAddrBuf,
  /// Single writable entry the header points at.
  iov: WSABUF,
  /// Ancillary data the kernel fills.
  ctrl: [u64; CTRL_WORD_CNT],
  /// Header `WSARecvMsg` reads and updates.
  msg: WSAMSG,
  /// Flags `WSARecvFrom` reads and updates.
  flag: u32,
  /// Byte count `WSARecvMsg` reports.
  got: u32,
  /// Whether [`RecvState::msg`] carries the ancillary buffer.
  with_ctrl: bool,
}

impl RecvState {
  /// Builds the state of one receive that offers `cap` writable bytes at `ptr`.
  fn new(ptr: *mut u8, cap: usize) -> Self {
    Self {
      name: SockAddrBuf::empty(),
      iov: WSABUF {
        len: cap.min(u32::MAX as usize) as u32,
        buf: ptr,
      },
      ctrl: [0; CTRL_WORD_CNT],
      msg: WSAMSG::default(),
      flag: 0,
      got: 0,
      with_ctrl: false,
    }
  }

  /// Points the message header at the buffers of this state.
  ///
  /// The state already lives in its pooled cell when this runs, so the
  /// addresses stored here stay valid until the completion.
  fn bind_msg(&mut self) {
    self.with_ctrl = true;
    self.msg = wsamsg(
      &raw mut self.iov,
      1,
      self.name.as_mut_ptr(),
      size_of::<SOCKADDR_STORAGE>() as i32,
      self.ctrl.as_mut_ptr().cast(),
      CTRL_BYTE_CNT as u32,
    );
  }

  /// Merges the flags of an inline completion into the completion flags.
  ///
  /// A message receive writes its flags into the header on an inline
  /// completion, while the overlapped result carries them otherwise.
  #[inline]
  fn recv_flags(&self, flags: u32) -> u32 {
    if self.with_ctrl {
      flags | self.msg.dwFlags
    } else {
      flags
    }
  }

  /// Decodes the source address and metadata the kernel reported.
  fn take_meta(&self, len: usize, truncated: bool) -> IoResult<(usize, UdpPktMeta)> {
    let name_len = if self.with_ctrl {
      self.msg.namelen
    } else {
      self.name.len()
    };
    let addr = SockAddrBuf::decode_raw(self.name.as_ptr(), name_len)?;
    let (gso_seg, ecn) = if self.with_ctrl {
      decode_ctrl(&self.msg)
    } else {
      (0, 0)
    };
    Ok((
      len,
      UdpPktMeta {
        addr,
        len,
        gso_seg,
        ecn,
        truncated,
      },
    ))
  }
}

/// Address-only state of one pending datagram receive.
///
/// The plain `WSARecvFrom` form of a caller that only needs the payload and
/// source address does not carry the ancillary buffer or the message header of
/// [`RecvState`].
struct RecvFromState {
  /// Source address the kernel fills.
  name: SockAddrBuf,
  /// Single writable entry the call reads.
  iov: WSABUF,
  /// Flags the call writes on an inline completion.
  flag: u32,
  /// Byte count the call reports.
  got: u32,
}

impl RecvFromState {
  /// Builds the state of one receive that offers `cap` writable bytes at `ptr`.
  fn new(ptr: *mut u8, cap: usize) -> Self {
    Self {
      name: SockAddrBuf::empty(),
      iov: WSABUF {
        len: cap.min(u32::MAX as usize) as u32,
        buf: ptr,
      },
      flag: 0,
      got: 0,
    }
  }
}

/// Future of a submitted datagram receive that reports the completion flags.
///
/// The flags of an asynchronously completed `WSARecvFrom` are read through
/// `WSAGetOverlappedResult` before the slot is released, because the kernel does
/// not write them back to the caller's `lpFlags` word on that path.
struct RecvFlagsFuture<'a, P: 'static> {
  /// Loop that owns the slot and the port.
  driver: &'a WinDriver,
  /// Socket the cancellation names.
  raw: SOCKET,
  /// Submission state and payload, or `None` once the outcome was handed back.
  inner: Option<(OvState, P)>,
}

impl<'a, P: 'static> RecvFlagsFuture<'a, P> {
  /// Wraps one submitted receive.
  #[inline]
  fn new(driver: &'a WinDriver, raw: SOCKET, state: OvState, payload: P) -> Self {
    Self {
      driver,
      raw,
      inner: Some((state, payload)),
    }
  }
}

// The future never pins its payload, so the whole value may move.
impl<P: 'static> Unpin for RecvFlagsFuture<'_, P> {}

impl<P: 'static> Future for RecvFlagsFuture<'_, P> {
  type Output = (IoResult<(usize, u32)>, P);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let Some((state, payload)) = this.inner.take() else {
      // The payload was already returned on completion; stay safely pending on re-poll.
      return Poll::Pending;
    };
    match state {
      OvState::Pending(key) => match this.driver.poll_slot_flags(key, cx, this.raw) {
        Poll::Ready(res) => Poll::Ready((res, payload)),
        Poll::Pending => {
          this.inner = Some((OvState::Pending(key), payload));
          Poll::Pending
        }
      },
      // An inline completion of a skip-completion socket carries its flags in
      // the pooled state, which the caller reads beside the payload.
      OvState::Ready(res) => Poll::Ready((res.map(|len| (len, 0)), payload)),
    }
  }
}

impl<P: 'static> Drop for RecvFlagsFuture<'_, P> {
  fn drop(&mut self) {
    let Some((OvState::Pending(key), payload)) = self.inner.take() else {
      return;
    };
    // The kernel may still reference the inline overlay and the payload, so
    // both travel to the completion that releases them.
    self
      .driver
      .abandon_slot(key, CancelTarget::Overlapped(self.raw as HANDLE), payload);
  }
}

/// Submits one overlapped receive and awaits its completion.
///
/// `fun` selects the message form: `Some` uses the provider's `WSARecvMsg` so
/// the ancillary data arrives with the datagram, while `None` uses the plain
/// `WSARecvFrom` and reads the completion flags without the ancillary buffer.
pub(in crate::udp) async fn recv_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  dst: (*mut u8, usize),
  fun: Option<WsaRecvMsgFn>,
  owner: P,
) -> (IoResult<(usize, UdpPktMeta)>, P) {
  let (ptr, cap) = dst;
  // The kernel keeps writing the source address and the ancillary buffer until
  // the completion, so the state lives in a pooled cell whose address never
  // moves. The cell travels with the payload and returns once the kernel is
  // done, which also covers a cancelled receive.
  let cell = OpPool::lend(&RECV_POOL, RecvState::new(ptr, cap));
  let base = cell.ptr();
  let plain = fun.is_none();
  if !plain {
    // SAFETY: `base` addresses the pooled state, whose cell never moves while
    // the operation owns it.
    unsafe { (*base).bind_msg() };
  }
  let (key, ov) = driver.alloc_slot();
  // SAFETY: every pointer the call reads belongs to the pooled state or to the
  // storage its owner keeps alive, and `ov` is the inline overlay of the slot
  // just allocated. The cell travels with the payload, so a cancellation never
  // releases those pointers before the kernel is done.
  let res = unsafe {
    match fun {
      Some(fun) => fun(raw, &raw mut (*base).msg, &raw mut (*base).got, ov, None),
      None => WSARecvFrom(
        raw,
        &raw const (*base).iov,
        1,
        &raw mut (*base).got,
        &raw mut (*base).flag,
        (*base).name.as_mut_ptr(),
        (*base).name.len_mut(),
        ov,
        None,
      ),
    }
  };
  // SAFETY: `base` still addresses the live pooled state the call just filled.
  let outcome = sock_outcome(res, unsafe { (*base).got });
  // The completion flags of an asynchronous receive live only in the
  // overlapped result, so the flags-aware future reads them before the slot is
  // released.
  let skip = sock.skip_iocp_on_success();
  let state = submit_ov_state(driver, key, outcome.map_err(normalize_sock_err), skip);
  // Only an inline completion leaves its flags in the pooled state; a delayed
  // completion reports them through `WSAGetOverlappedResult`.
  let inline = matches!(state, OvState::Ready(_));
  let (res, (cell, owner)) = RecvFlagsFuture::new(driver, raw, state, (cell, owner)).await;
  // The completion already arrived, so the source address and the ancillary
  // bytes are settled and the cell can be read back before it returns.
  let out = match res {
    Ok((len, flags)) => {
      // An inline completion already wrote its flags into the pooled state.
      let flags = if inline { cell.get().flag } else { flags };
      let flags = cell.get().recv_flags(flags);
      recv_outcome(0, len as u32, cap, flags)
        .and_then(|(len, truncated)| cell.get().take_meta(len, truncated))
    }
    Err(err) if trunc_err(&err) => cell.get().take_meta(trunc_len(cell.get().got, cap), true),
    Err(err) => Err(normalize_sock_err(err)),
  };
  (out, owner)
}

/// Datagram receive form of a connected or address-carrying socket.
#[derive(Clone, Copy)]
enum RecvForm {
  /// `WSARecvFrom`, which also fills the source address.
  From,
  /// `WSARecv`, which omits the source address of a connected peer.
  Connected,
}

/// Submits one overlapped datagram receive and awaits its completion.
///
/// Both forms share the pooled state, the slot submission and the flags
/// collection; only the system call differs. The flags of an inline completion
/// are read from the pooled state and a delayed completion uses the overlapped
/// result, so neither form loses `MSG_TRUNC`.
async fn recv_form_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  dst: (*mut u8, usize),
  owner: P,
  form: RecvForm,
) -> (IoResult<(usize, u32)>, OpCell<RecvFromState>, P) {
  let (ptr, cap) = dst;
  let cell = OpPool::lend(&RECV_FROM_POOL, RecvFromState::new(ptr, cap));
  let base = cell.ptr();
  let (key, ov) = driver.alloc_slot();
  // SAFETY: every pointer the call reads belongs to the pooled state or to the
  // storage its owner keeps alive, and `ov` is the inline overlay of the slot
  // just allocated. The cell travels with the payload, so a cancellation never
  // releases those pointers before the kernel is done.
  let res = unsafe {
    match form {
      RecvForm::From => WSARecvFrom(
        raw,
        &raw const (*base).iov,
        1,
        &raw mut (*base).got,
        &raw mut (*base).flag,
        (*base).name.as_mut_ptr(),
        (*base).name.len_mut(),
        ov,
        None,
      ),
      RecvForm::Connected => WSARecv(
        raw,
        &raw const (*base).iov,
        1,
        &raw mut (*base).got,
        &raw mut (*base).flag,
        ov,
        None,
      ),
    }
  };
  // SAFETY: `base` still addresses the live pooled state the call just filled.
  let outcome = sock_outcome(res, unsafe { (*base).got });
  let skip = sock.skip_iocp_on_success();
  let state = submit_ov_state(driver, key, outcome.map_err(normalize_sock_err), skip);
  // Only an inline completion leaves its flags in the pooled state.
  let inline = matches!(state, OvState::Ready(_));
  let (res, (cell, owner)) = RecvFlagsFuture::new(driver, raw, state, (cell, owner)).await;
  let res = res.map(|(len, flags)| (len, if inline { cell.get().flag } else { flags }));
  (res, cell, owner)
}

/// Submits one address-carrying overlapped receive.
///
/// A caller that discards the metadata of `udp_recv_from` only needs the source
/// address, so it never pays for the ancillary buffer or the message header.
pub(in crate::udp) async fn recv_from_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  dst: (*mut u8, usize),
  owner: P,
) -> (IoResult<(usize, SocketAddr)>, P) {
  let (_ptr, cap) = dst;
  let (res, cell, owner) =
    recv_form_overlapped(driver, sock, raw, dst, owner, RecvForm::From).await;
  let out = match res {
    Ok((len, flags)) => recv_outcome(0, len as u32, cap, flags)
      .and_then(|(len, _)| cell.get().name.to_addr().map(|addr| (len, addr))),
    Err(err) if trunc_err(&err) => cell
      .get()
      .name
      .to_addr()
      .map(|addr| (trunc_len(cell.get().got, cap), addr)),
    Err(err) => Err(normalize_sock_err(err)),
  };
  (out, owner)
}

/// Submits one connected overlapped receive.
///
/// A connected socket has already filtered every sender that is not the peer,
/// so the completion omits both the source address and the message header and
/// reports only the payload length.
pub(in crate::udp) async fn recv_connected_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  dst: (*mut u8, usize),
  owner: P,
) -> (IoResult<usize>, P) {
  let (_ptr, cap) = dst;
  let (res, cell, owner) =
    recv_form_overlapped(driver, sock, raw, dst, owner, RecvForm::Connected).await;
  let out = match res {
    Ok((len, flags)) => recv_outcome(0, len as u32, cap, flags).map(|(len, _)| len),
    Err(err) if trunc_err(&err) => Ok(trunc_len(cell.get().got, cap)),
    Err(err) => Err(normalize_sock_err(err)),
  };
  (out, owner)
}
