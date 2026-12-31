//! Message headers, batch header preparation and per-message fallback loops.

use std::{
  mem::size_of,
  os::fd::RawFd,
  ptr::{from_mut, null_mut},
};

pub use hio_posix::net_ext::{MsghdrX, empty_msg};
use hio_posix::{
  err::{retry_eintr_size, would_block},
  net_ext::{CTRL_BYTE_CNT, hdr, hdr_mut, hdr_ptr, set_datalen},
};
use hio_trait::IoResult;
use libc::{EISCONN, MSG_DONTWAIT, recvmsg, sendmsg, sockaddr_storage};

use crate::host::ReactorHost;

/// Receives one datagram per prepared header with plain `recvmsg` calls.
///
/// This is the fallback of a batched loop when the batched symbol is absent or
/// rejected. The accepted prefix is reported even when the last call would
/// block or fail, because those datagrams were already delivered.
pub fn recv_msg_loop(fd: RawFd, hdr_li: &mut [MsghdrX]) -> Option<IoResult<usize>> {
  let mut got = 0;
  for msg in hdr_li {
    let n = match retry_eintr_size(|| {
      // The kernel writes the address, control and flag fields back through the
      // header, so a retry has to restore every value it was offered.
      let h = hdr_mut(msg);
      h.msg_namelen = size_of::<sockaddr_storage>() as _;
      h.msg_controllen = CTRL_BYTE_CNT as _;
      h.msg_flags = 0;
      // SAFETY: the header names one live vector entry, one live address buffer and
      // one live control buffer in the caller's frame, and `fd` is a live socket.
      unsafe { recvmsg(fd, from_mut(h), MSG_DONTWAIT) }
    }) {
      Ok(n) => n,
      Err(err) if would_block(&err) => {
        return if got == 0 { None } else { Some(Ok(got)) };
      }
      Err(err) => {
        return if got == 0 {
          Some(Err(err))
        } else {
          Some(Ok(got))
        };
      }
    };
    // A read-shut socket reports end of stream as a zero-byte message that
    // carries no source address, while a real zero-byte datagram always names
    // its sender. The prefix already received stays valid in the first case.
    if n == 0 && hdr(msg).msg_namelen == 0 {
      return Some(Ok(got));
    }
    // `recvmsg` does not maintain the trailing length, so the count it
    // returned is stored there to let one decoder serve both paths.
    set_datalen(msg, n);
    got += 1;
  }
  Some(Ok(got))
}

/// Sends one datagram per prepared header with plain `sendmsg` calls.
///
/// This is the fallback of a batched loop. The accepted prefix is reported even
/// when the last call would block, because those datagrams already left.
pub fn send_msg_loop<H: ReactorHost>(fd: RawFd, hdr_li: &[MsghdrX]) -> Option<IoResult<usize>> {
  for (sent, src) in hdr_li.iter().enumerate() {
    let mut msg = *src;
    loop {
      // SAFETY: the header names one live vector entry and one live destination
      // address in the caller's frame, and `fd` is a live socket.
      match retry_eintr_size(|| unsafe { sendmsg(fd, hdr_ptr(&msg), MSG_DONTWAIT | H::SEND_FLAG) })
      {
        Ok(_) => break,
        // A connected socket rejects an explicit destination, so the retry drops
        // it and reaches the peer the socket is already fixed to.
        Err(err) if err.raw_os_error() == Some(EISCONN) && !hdr(&msg).msg_name.is_null() => {
          let h = hdr_mut(&mut msg);
          h.msg_name = null_mut();
          h.msg_namelen = 0;
        }
        Err(err) if would_block(&err) => {
          return if sent == 0 { None } else { Some(Ok(sent)) };
        }
        Err(err) => {
          return if sent == 0 {
            Some(Err(err))
          } else {
            Some(Ok(sent))
          };
        }
      }
    }
  }
  Some(Ok(hdr_li.len()))
}
