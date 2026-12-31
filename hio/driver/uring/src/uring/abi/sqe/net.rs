//! Socket and splice submission-entry constructors.

#[cfg(any(
  feature = "net",
  feature = "fs",
  feature = "tcp",
  feature = "udp",
  feature = "uds"
))]
use std::os::fd::RawFd;

#[cfg(feature = "tcp")]
use libc::iovec;

use crate::uring::abi::*;

impl Sqe {
  /// Prepares a multishot accept that reports one connection per completion.
  ///
  /// No address buffer is supplied: one buffer cannot hold the peer address of
  /// every connection the entry accepts, so the caller resolves the peer from
  /// the accepted descriptor instead.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn prep_accept_multi(fd: RawFd, flag: i32, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_ACCEPT,
      ioprio: IORING_ACCEPT_MULTISHOT,
      fd,
      op_flag: flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares an accept that stores the peer address in `addr`.
  ///
  /// The kernel writes the peer address and its length through the two
  /// pointers, so both must stay valid until the request completes.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn prep_accept(
    fd: RawFd,
    addr: *mut sockaddr,
    addr_len: *mut socklen_t,
    flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_ACCEPT,
      fd,
      addr: addr.addr() as u64,
      // A second address argument: the kernel reads and updates the length.
      off: addr_len.addr() as u64,
      op_flag: flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a connect to the address held in `addr`.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) fn prep_connect(
    fd: RawFd,
    addr: *const sockaddr,
    addr_len: socklen_t,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_CONNECT,
      fd,
      addr: addr.addr() as u64,
      off: u64::from(addr_len),
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a receive into `buf` with message flags `msg_flag`.
  #[cfg(any(feature = "tcp", feature = "uds", feature = "net"))]
  #[inline]
  pub(crate) fn prep_recv(
    fd: RawFd,
    buf: *mut u8,
    len: u32,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_RECV,
      fd,
      addr: buf.addr() as u64,
      len,
      op_flag: msg_flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a send of `len` bytes from `buf` with message flags `msg_flag`.
  #[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
  #[inline]
  pub(crate) fn prep_send(
    fd: RawFd,
    buf: *const u8,
    len: u32,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_SEND,
      fd,
      addr: buf.addr() as u64,
      len,
      op_flag: msg_flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a receive of up to `len` bytes that takes its buffer from buffer
  /// group `bgid`.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) const fn prep_recv_select(
    fd: RawFd,
    bgid: u16,
    len: u32,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_RECV,
      flag: IOSQE_BUFFER_SELECT,
      fd,
      len,
      op_flag: msg_flag as u32,
      user_data,
      buf_index: bgid,
      ..Self::zeroed()
    }
  }

  /// Prepares a multishot receive that keeps selecting blocks from `bgid`.
  ///
  /// The multishot bit travels in the priority word, exactly like liburing's
  /// `io_uring_prep_recv_multishot`, while `IOSQE_BUFFER_SELECT` stays in the
  /// per-entry flags.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) const fn prep_recv_select_multi(
    fd: RawFd,
    bgid: u16,
    len: u32,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    let mut sqe = Self::prep_recv_select(fd, bgid, len, msg_flag, user_data);
    sqe.ioprio |= IORING_RECV_MULTISHOT;
    sqe
  }

  /// Prepares a zero-copy send of `len` bytes from `buf`.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn prep_send_zc(
    fd: RawFd,
    buf: *const u8,
    len: u32,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_SEND_ZC,
      fd,
      addr: buf.addr() as u64,
      len,
      op_flag: msg_flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a zero-copy send whose payload lies in registered slot `buf_index`.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn prep_send_zc_fixed(
    fd: RawFd,
    buf: *const u8,
    len: u32,
    msg_flag: i32,
    buf_index: u16,
    user_data: u64,
  ) -> Self {
    let mut sqe = Self::prep_send_zc(fd, buf, len, msg_flag, user_data);
    sqe.ioprio |= IORING_RECVSEND_FIXED_BUF;
    sqe.buf_index = buf_index;
    sqe
  }

  /// Prepares a vectored read from the `iov_cnt` entries at `iov`.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn prep_readv(fd: RawFd, iov: *const iovec, iov_cnt: u32, user_data: u64) -> Self {
    Self::prep_readv_at(fd, iov, iov_cnt, 0, user_data)
  }

  /// Prepares a vectored write from the `iov_cnt` entries at `iov`.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn prep_writev(fd: RawFd, iov: *const iovec, iov_cnt: u32, user_data: u64) -> Self {
    Self::prep_writev_at(fd, iov, iov_cnt, 0, user_data)
  }

  /// Prepares a shutdown of the `how` half of a socket.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub(crate) const fn prep_shutdown(fd: RawFd, how: i32, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_SHUTDOWN,
      fd,
      len: how as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a receive of one `msghdr` from `fd`.
  ///
  /// The kernel reads and writes the message header, which must stay valid
  /// until the request completes.
  #[cfg(any(feature = "udp", feature = "net"))]
  #[inline]
  pub(crate) fn prep_recvmsg(
    fd: RawFd,
    msg: *mut libc::msghdr,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_RECVMSG,
      fd,
      addr: msg.addr() as u64,
      // One message header.
      len: 1,
      off: 0,
      op_flag: msg_flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a send of one `msghdr` on `fd`.
  ///
  /// The kernel reads the message header and every buffer it names until the
  /// request completes.
  #[cfg(any(feature = "udp", feature = "net"))]
  #[inline]
  pub(crate) fn prep_sendmsg(
    fd: RawFd,
    msg: *const libc::msghdr,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    Self {
      opcode: op_code::OP_SENDMSG,
      fd,
      addr: msg.addr() as u64,
      // One message header.
      len: 1,
      off: 0,
      op_flag: msg_flag as u32,
      user_data,
      ..Self::zeroed()
    }
  }

  /// Prepares a multishot `recvmsg` that keeps selecting blocks from buffer
  /// group `bgid`.
  ///
  /// The multishot bit travels in the priority word and
  /// [`IOSQE_BUFFER_SELECT`] stays in the per-entry flags, exactly like
  /// liburing's `io_uring_prep_recvmsg_multishot`. The header still names the
  /// user `msghdr`, whose `msg_namelen` and `msg_controllen` reserve space at
  /// the head of every selected block; the kernel then writes one
  /// [`IoUringRecvmsgOut`], the peer address, the ancillary data and the
  /// payload into the block and reports the total through the completion, so
  /// one entry serves a whole datagram burst without a fresh submission per
  /// datagram.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  #[inline]
  pub(crate) fn prep_recvmsg_multishot(
    fd: RawFd,
    msg: *mut libc::msghdr,
    bgid: u16,
    msg_flag: i32,
    user_data: u64,
  ) -> Self {
    let mut sqe = Self::prep_recvmsg(fd, msg, msg_flag, user_data);
    sqe.ioprio |= IORING_RECV_MULTISHOT;
    sqe.flag |= IOSQE_BUFFER_SELECT;
    // The buffer group rides the registered-buffer-index word, exactly like
    // `prep_recv_select` names it.
    sqe.buf_index = bgid;
    sqe
  }

  /// Parameters of one kernel `splice` request.
  #[cfg(all(feature = "fs", feature = "tcp"))]
  pub(crate) fn prep_splice(spec: SpliceSpec, user_data: u64) -> Self {
    Self {
      opcode: op_code::OP_SPLICE,
      fd: spec.fd_out,
      addr: spec.off_in as u64,
      len: spec.len,
      off: spec.off_out as u64,
      op_flag: spec.splice_flag,
      splice_fd_in: spec.fd_in as u32,
      user_data,
      ..Self::zeroed()
    }
  }
}

/// Descriptors, offsets, byte count and flags for [`Sqe::prep_splice`].
#[cfg(all(feature = "fs", feature = "tcp"))]
#[derive(Clone, Copy)]
pub(crate) struct SpliceSpec {
  /// Source descriptor.
  pub(crate) fd_in: RawFd,
  /// Source offset, or negative to advance the file position.
  pub(crate) off_in: i64,
  /// Destination descriptor.
  pub(crate) fd_out: RawFd,
  /// Destination offset, or negative to advance the file position.
  pub(crate) off_out: i64,
  /// Byte count requested.
  pub(crate) len: u32,
  /// Kernel `SPLICE_F_*` flags.
  pub(crate) splice_flag: u32,
}
