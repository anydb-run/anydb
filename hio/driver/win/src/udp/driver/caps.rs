//! Socket capability probes and the per-socket datagram options.

use std::net::SocketAddr;

use hio_trait::{Domain, IoError, IoResult, TXT_OPT_RANGE, max_gso_payload_for_domain};
use windows_sys::Win32::Networking::WinSock::{
  IP_DONTFRAGMENT, IP_TOS, IP_TTL, IPPROTO_IP, IPPROTO_IPV6, IPPROTO_UDP, IPV6_DONTFRAG,
  IPV6_TCLASS, IPV6_UNICAST_HOPS, IPV6_V6ONLY, SOCKET, UDP_RECV_MAX_COALESCED_SIZE, getsockname,
};

use super::super::offload::{get_sock_opt_u32, ignore_opt_unsupported, uso_supported};
use crate::{
  iocp::WinDriver,
  net::{
    SockAddrBuf, WinSock, WsaRecvMsgFn, WsaSendMsgFn, bind_addr, connect_addr, ext_unsupported_err,
    set_sock_opt_int, sock_name, sock_target,
  },
};

/// Whether `sock` accepts a send-side segment size, probing once per socket.
fn uso_ok(sock: &WinSock, raw: SOCKET) -> bool {
  match sock.cached_uso() {
    Some(ok) => ok,
    None => {
      let ok = uso_supported(raw);
      sock.set_cached_uso(ok);
      ok
    }
  }
}

impl WinDriver {
  /// Message form of the receive path, when the provider implements it.
  ///
  /// Every receive keeps the message form: `configure_dgram_sock` asks the
  /// kernel for the type-of-service byte, which is the only way the ECN bits
  /// and the coalescing segment size reach the caller. A provider without the
  /// extension falls back to the plain form, which reports neither.
  pub(super) fn recv_msg_fn(&self, sock: &WinSock, raw: SOCKET) -> IoResult<Option<WsaRecvMsgFn>> {
    match self
      .inner()
      .borrow_mut()
      .wsa_ext
      .wsa_recv_msg(raw, sock.domain())
    {
      Ok(fun) => Ok(Some(fun)),
      Err(err) if ext_unsupported_err(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Send-side segmentation-offload entry point, when the socket has one.
  pub(super) fn send_msg_fn(&self, sock: &WinSock, raw: SOCKET) -> IoResult<Option<WsaSendMsgFn>> {
    if !uso_ok(sock, raw) {
      return Ok(None);
    }
    match self
      .inner()
      .borrow_mut()
      .wsa_ext
      .wsa_send_msg(raw, sock.domain())
    {
      Ok(fun) => Ok(Some(fun)),
      Err(err) if ext_unsupported_err(&err) => Ok(None),
      Err(err) => Err(err),
    }
  }

  pub(super) fn bind_dgram(&self, sock: &WinSock, addr: SocketAddr) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let sa = SockAddrBuf::from_addr(addr);
    bind_addr(raw, sa.as_ptr(), sa.len())?;
    sock.mark_bound();
    Ok(())
  }

  pub(super) fn connect_dgram(&self, sock: &WinSock, addr: SocketAddr) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let sa = SockAddrBuf::from_addr(addr);
    connect_addr(raw, sa.as_ptr(), sa.len())?;
    sock.mark_bound();
    Ok(())
  }

  pub(super) fn dgram_local_addr(&self, sock: &WinSock) -> IoResult<SocketAddr> {
    let raw = sock_target(self, sock)?;
    sock_name(raw, getsockname)
  }

  pub(super) fn set_gro_opt(&self, sock: &WinSock, enabled: bool) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    let val = if enabled { i32::from(u16::MAX) } else { 0 };
    ignore_opt_unsupported(set_sock_opt_int(
      raw,
      IPPROTO_UDP,
      UDP_RECV_MAX_COALESCED_SIZE,
      val,
    ))
  }

  pub(super) fn seg_payload_max(&self, sock: &WinSock) -> u16 {
    let Ok(raw) = sock_target(self, sock) else {
      return 1;
    };
    // Reading the option back succeeds exactly when the provider implements
    // send-side segmentation offload.
    if !uso_ok(sock, raw) {
      return 1;
    }
    // The contract reports the payload bytes of one segment, not a segment
    // count, so a socket advertises its whole per-packet payload budget.
    max_gso_payload_for_domain(sock.domain()) as u16
  }

  pub(super) fn set_tos_ecn_opt(&self, sock: &WinSock, tos: u8) -> IoResult<()> {
    let raw = sock_target(self, sock)?;
    match sock.domain() {
      Domain::V4 => {
        ignore_opt_unsupported(set_sock_opt_int(raw, IPPROTO_IP, IP_TOS, i32::from(tos)))
      }
      Domain::V6 => {
        ignore_opt_unsupported(set_sock_opt_int(
          raw,
          IPPROTO_IPV6,
          IPV6_TCLASS,
          i32::from(tos),
        ))?;
        // A dual-stack socket routes v4-mapped peers through the IPv4 option
        // too; a v6-only socket rejects it, which is why this is best effort.
        let _ = ignore_opt_unsupported(set_sock_opt_int(raw, IPPROTO_IP, IP_TOS, i32::from(tos)));
        Ok(())
      }
    }
  }

  pub(super) fn set_ttl_opt(&self, sock: &WinSock, ttl: u32) -> IoResult<()> {
    if !(1..=255).contains(&ttl) {
      return Err(IoError::invalid_input(TXT_OPT_RANGE));
    }
    let raw = sock_target(self, sock)?;
    let val = ttl as i32;
    match sock.domain() {
      Domain::V4 => set_sock_opt_int(raw, IPPROTO_IP, IP_TTL, val),
      Domain::V6 => set_sock_opt_int(raw, IPPROTO_IPV6, IPV6_UNICAST_HOPS, val),
    }
  }

  pub(super) fn dont_frag(&self, sock: &WinSock) -> bool {
    let Ok(raw) = sock_target(self, sock) else {
      return false;
    };
    let v4_ok = || get_sock_opt_u32(raw, IPPROTO_IP, IP_DONTFRAGMENT).is_ok_and(|val| val != 0);
    match sock.domain() {
      Domain::V4 => v4_ok(),
      Domain::V6 => {
        let dual_stack = get_sock_opt_u32(raw, IPPROTO_IPV6, IPV6_V6ONLY).is_ok_and(|val| val == 0);
        let v6_ok = get_sock_opt_u32(raw, IPPROTO_IPV6, IPV6_DONTFRAG).is_ok_and(|val| val != 0);
        v6_ok && (!dual_stack || v4_ok())
      }
    }
  }
}
