//! Overlapped datagram operations and their pooled kernel state.

use std::{cell::RefCell, net::SocketAddr, ptr, rc::Rc};

use hio_trait::{BufResult, IoBuf, IoResult};
use windows_sys::Win32::Networking::WinSock::{
  IPPROTO_UDP, SOCKADDR, SOCKET, UDP_SEND_MSG_SIZE, WSABUF, WSAMSG, WSASend, WSASendTo, send,
};

use super::{
  batch::try_call,
  cmsg::{CTRL_WORD_CNT, put_u32_cmsg},
};
use crate::{
  iocp::WinDriver,
  net::{SockAddrBuf, WinSock, WsaSendMsgFn, await_sock_call, sock_outcome, wsa_last_error},
  op_pool::OpPool,
  raw_guard::{IoBufOwner, guard_new, guard_restore},
};

/// Builds one `WSAMSG` header over a live entry table, destination and control
/// buffer.
///
/// The header stores only addresses, so every buffer it names must outlive the
/// call that reads it.
#[inline]
pub(super) fn wsamsg(
  buf: *mut WSABUF,
  buf_cnt: u32,
  name: *mut SOCKADDR,
  namelen: i32,
  ctrl: *mut u8,
  ctrl_len: u32,
) -> WSAMSG {
  WSAMSG {
    name,
    namelen,
    lpBuffers: buf,
    dwBufferCount: buf_cnt,
    Control: WSABUF {
      len: ctrl_len,
      buf: ctrl,
    },
    dwFlags: 0,
  }
}

thread_local! {
  /// Reusable cells for a pending datagram send.
  static SEND_POOL: Rc<RefCell<OpPool<SendState>>> = Rc::new(RefCell::new(OpPool::new()));
  /// Reusable cells for a pending coalesced datagram send.
  static SEND_MSG_POOL: Rc<RefCell<OpPool<SendMsgState>>> =
    Rc::new(RefCell::new(OpPool::new()));
}

mod recv;
pub(super) use recv::{recv_connected_overlapped, recv_from_overlapped, recv_overlapped};

/// Message state the kernel reads for one sent datagram.
struct SendState {
  /// Destination address the call reads.
  addr: SockAddrBuf,
  /// Single readable entry the call reads.
  iov: WSABUF,
  /// Byte count the call reports.
  got: u32,
}

/// One datagram window the kernel sends.
pub(super) struct SendWindow {
  /// Destination address.
  pub(super) addr: SocketAddr,
  /// Readable data.
  pub(super) ptr: *const u8,
  /// Readable length.
  pub(super) len: u32,
  /// Segment size, when the window travels coalesced.
  pub(super) seg: Option<u16>,
}

/// One window of an owned send buffer, before its base address is known.
pub(super) struct WindowRange {
  /// Destination address.
  pub(super) addr: SocketAddr,
  /// Offset of the window inside the buffer.
  pub(super) off: usize,
  /// Length of the window.
  pub(super) len: usize,
  /// Segment size, when the window travels coalesced.
  pub(super) seg: Option<u16>,
}

/// Submits one overlapped `WSASendTo` and awaits its completion.
pub(super) async fn send_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  win: SendWindow,
  owner: P,
) -> (IoResult<usize>, P) {
  // The kernel reads the destination and the entry table until the completion,
  // so the state lives in a pooled cell instead of a per-datagram box.
  let cell = OpPool::lend(
    &SEND_POOL,
    SendState {
      addr: SockAddrBuf::from_addr(win.addr),
      iov: WSABUF {
        len: win.len,
        buf: win.ptr.cast_mut(),
      },
      got: 0,
    },
  );
  let base = cell.ptr();
  let (key, ov) = driver.alloc_slot();
  // SAFETY: `iov` names `len` readable bytes kept alive by the owner, `addr`
  // holds the destination with its exact length, and `ov` is the inline overlay
  // of the slot just allocated. The byte count lives in the pooled cell, so a
  // cancelled call never writes into its frame.
  let res = unsafe {
    WSASendTo(
      raw,
      &raw const (*base).iov,
      1,
      &raw mut (*base).got,
      0,
      (*base).addr.as_ptr(),
      (*base).addr.len(),
      ov,
      None,
    )
  };
  // SAFETY: `base` still addresses the live pooled state the call filled.
  let sent = unsafe { (*base).got };
  let (res, (cell, owner)) =
    await_sock_call(driver, sock, key, sock_outcome(res, sent), (cell, owner)).await;
  drop(cell);
  (res, owner)
}

/// Submits one overlapped `WSASend` on a socket already fixed to its peer.
///
/// The destination of [`send_overlapped`] is omitted: a connected datagram
/// socket rejects an explicit address with `WSAEISCONN` on some providers, and
/// the plain send is the cheaper form anyway.
pub(super) async fn send_connected_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  ptr: *const u8,
  len: u32,
  owner: P,
) -> (IoResult<usize>, P) {
  // The kernel reads the entry until the completion, so the state lives in a
  // pooled cell; its address buffer stays empty because no destination is sent.
  let cell = OpPool::lend(
    &SEND_POOL,
    SendState {
      addr: SockAddrBuf::empty(),
      iov: WSABUF {
        len,
        buf: ptr.cast_mut(),
      },
      got: 0,
    },
  );
  let base = cell.ptr();
  let (key, ov) = driver.alloc_slot();
  // SAFETY: `iov` names `len` readable bytes kept alive by the owner, and `ov`
  // is the inline overlay of the slot just allocated. The byte count lives in
  // the pooled cell, so a cancelled call never writes into its frame.
  let res = unsafe {
    WSASend(
      raw,
      &raw const (*base).iov,
      1,
      &raw mut (*base).got,
      0,
      ov,
      None,
    )
  };
  // SAFETY: `base` still addresses the live pooled state the call filled.
  let sent = unsafe { (*base).got };
  let (res, (cell, owner)) =
    await_sock_call(driver, sock, key, sock_outcome(res, sent), (cell, owner)).await;
  drop(cell);
  (res, owner)
}

/// Sends one datagram without a destination on a connected socket.
pub(super) fn send_connected_raw(
  raw: SOCKET,
  ptr: *const u8,
  len: usize,
) -> Option<IoResult<usize>> {
  let len = len.min(i32::MAX as usize) as i32;
  try_call(|| {
    // SAFETY: `ptr` names `len` readable bytes owned by the caller and `raw` is
    // a live connected datagram socket this loop owns.
    let res = unsafe { send(raw, ptr, len, 0) };
    if res < 0 {
      Err(wsa_last_error())
    } else {
      Ok(res as usize)
    }
  })
}

/// Message state the kernel reads for one coalesced datagram.
struct SendMsgState {
  /// Destination address the header reads.
  addr: SockAddrBuf,
  /// Single readable entry the header reads.
  iov: WSABUF,
  /// Ancillary data carrying the segment size, when the send coalesces.
  ctrl: [u64; CTRL_WORD_CNT],
  /// Header `WSASendMsg` reads.
  msg: WSAMSG,
  /// Byte count the call reports.
  got: u32,
}

/// Submits one overlapped `WSASendMsg` and awaits its completion.
async fn send_msg_overlapped<P: 'static>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  fun: WsaSendMsgFn,
  win: SendWindow,
  owner: P,
) -> (IoResult<usize>, P) {
  // The header keeps naming the destination, entry and ancillary buffers until
  // the completion, so the state lives in a pooled cell.
  let cell = OpPool::lend(
    &SEND_MSG_POOL,
    SendMsgState {
      addr: SockAddrBuf::from_addr(win.addr),
      iov: WSABUF {
        len: win.len,
        buf: win.ptr.cast_mut(),
      },
      ctrl: [0; CTRL_WORD_CNT],
      msg: WSAMSG::default(),
      got: 0,
    },
  );
  let base = cell.ptr();
  let ctrl_len = match win.seg {
    Some(seg_size) => {
      // SAFETY: `base` addresses the pooled state, whose cell never moves, so
      // the control buffer it names stays writable until the completion.
      unsafe {
        put_u32_cmsg(
          &mut (*base).ctrl,
          IPPROTO_UDP,
          UDP_SEND_MSG_SIZE,
          u32::from(seg_size),
        )
      }
    }
    None => 0,
  };
  // SAFETY: `base` still addresses the live pooled state, so every pointer the
  // header stores stays valid until the completion.
  unsafe {
    (*base).msg = wsamsg(
      &raw mut (*base).iov,
      1,
      (*base).addr.as_ptr().cast_mut(),
      (*base).addr.len(),
      if ctrl_len == 0 {
        ptr::null_mut()
      } else {
        (*base).ctrl.as_mut_ptr().cast()
      },
      ctrl_len as u32,
    );
  }
  let (key, ov) = driver.alloc_slot();
  // SAFETY: the header names one readable window kept alive by the owner and
  // one control buffer of the pooled state, and `ov` is the inline overlay of
  // the slot just allocated. The byte count lives in the pooled cell, so a
  // cancelled call never writes into its frame.
  let res = unsafe {
    fun(
      raw,
      &raw const (*base).msg,
      0,
      &raw mut (*base).got,
      ov,
      None,
    )
  };
  // SAFETY: `base` still addresses the live pooled state the call filled.
  let sent = unsafe { (*base).got };
  let (res, (cell, owner)) =
    await_sock_call(driver, sock, key, sock_outcome(res, sent), (cell, owner)).await;
  drop(cell);
  (res, owner)
}

/// Sends one window of `buf` as a plain datagram.
pub(super) async fn send_window<B: IoBuf>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  buf: B,
  range: WindowRange,
) -> BufResult<usize, B> {
  let (raw_buf, ptr, _total) = buf.into_raw();
  let guard = guard_new::<IoBufOwner<B>>(raw_buf);
  // SAFETY: `off + len` never exceeds the initialized prefix, which every
  // caller guarantees through the window geometry.
  let data = unsafe { ptr.add(range.off) };
  let win = SendWindow {
    addr: range.addr,
    ptr: data,
    len: range.len.min(u32::MAX as usize) as u32,
    seg: None,
  };
  let (res, owner) = send_overlapped(driver, sock, raw, win, guard).await;
  (res, guard_restore::<IoBufOwner<B>>(owner))
}

/// Sends one window of `buf` through `WSASendMsg`, optionally coalesced.
pub(super) async fn send_msg_window<B: IoBuf>(
  driver: &WinDriver,
  sock: &WinSock,
  raw: SOCKET,
  fun: WsaSendMsgFn,
  buf: B,
  range: WindowRange,
) -> BufResult<usize, B> {
  let (raw_buf, ptr, _total) = buf.into_raw();
  let guard = guard_new::<IoBufOwner<B>>(raw_buf);
  // SAFETY: `off + len` never exceeds the initialized prefix, which every
  // caller guarantees through the window geometry.
  let data = unsafe { ptr.add(range.off) };
  let win = SendWindow {
    addr: range.addr,
    ptr: data,
    len: range.len.min(u32::MAX as usize) as u32,
    seg: range.seg,
  };
  let (res, owner) = send_msg_overlapped(driver, sock, raw, fun, win, guard).await;
  (res, guard_restore::<IoBufOwner<B>>(owner))
}
