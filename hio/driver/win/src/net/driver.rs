//! `NetDriver` and `NetStdDriver` implementations on the completion port.

use std::{
  cell::Cell,
  marker::PhantomData,
  net::{TcpListener as StdTcpListener, TcpStream, UdpSocket},
  os::windows::io::{AsRawSocket, FromRawSocket, OwnedSocket, RawSocket},
  ptr,
  rc::Rc,
};

use hio_buf::BufPool;
use hio_trait::{
  Domain, IoError, IoResult, NetDriver, NetStdDriver, SockCfg, SockType, TXT_FOREIGN_SOCK,
  TXT_POOL_CFG,
};
use windows_sys::Win32::{
  Foundation::HANDLE,
  Networking::WinSock::{INVALID_SOCKET, SOCK_DGRAM, SOCK_STREAM, SOCKET},
  Storage::FileSystem::SetFileCompletionNotificationModes,
  System::{
    IO::CancelIoEx,
    WindowsProgramming::{FILE_SKIP_COMPLETION_PORT_ON_SUCCESS, FILE_SKIP_SET_EVENT_ON_HANDLE},
  },
};

use super::{
  buf::{WinBufPool, WinManagedBuf},
  err::{sock_domain, wsa_last_error},
  opt::{apply_sock_cfg, configure_dgram_sock, opt_int, set_nonblocking},
  sock::{SockFamily, UnboundSock, WinSock, ifs_supported},
  wsa::{ensure_wsa_init, family_of, open_raw_socket},
};
use crate::{iocp::WinDriver, key::SLOT_COMPLETION_KEY};

/// Kernel value of one transport kind.
fn kind_of(ty: SockType) -> i32 {
  match ty {
    SockType::Stream => SOCK_STREAM,
    SockType::Dgram => SOCK_DGRAM,
  }
}

impl WinDriver {
  /// Adopts a socket taken from a standard library value into this driver.
  fn adopt_std(&self, sock: OwnedSocket, sock_type: SockType) -> IoResult<WinSock> {
    let domain = sock_domain(sock.as_raw_socket() as SOCKET)?;
    let adopted = self.sock_adopt(UnboundSock {
      sock,
      family: SockFamily::Inet(domain),
      sock_type,
    })?;
    // A standard socket that reached this point was already bound or
    // connected, so the connect path must not bind a wildcard address again.
    adopted.mark_bound();
    Ok(adopted)
  }

  /// Adopts a local stream socket that is already bound or connected.
  #[cfg(feature = "uds")]
  pub(crate) fn adopt_unix_sock(&self, sock: OwnedSocket) -> IoResult<WinSock> {
    self.sock_adopt(UnboundSock::unbound_unix(sock))
  }
}

impl NetDriver for WinDriver {
  type UnboundSock = UnboundSock;
  type Sock = WinSock;
  type BufPool = WinBufPool;
  type ManagedBuf = WinManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<UnboundSock> {
    ensure_wsa_init()?;
    // Reject an out-of-range buffer option before the kernel allocates a
    // descriptor, so the failure costs nothing to undo.
    let _ = opt_int(cfg.snd_buf)?;
    let _ = opt_int(cfg.rcv_buf)?;
    let raw = open_raw_socket(family_of(domain), kind_of(ty), 0);
    if raw == INVALID_SOCKET {
      return Err(wsa_last_error());
    }
    // SAFETY: `raw` is fresh and this value is its only owner; a rejected
    // option or a failed mode switch closes it through `sock` on return.
    let sock = unsafe { OwnedSocket::from_raw_socket(raw as RawSocket) };
    set_nonblocking(raw)?;
    apply_sock_cfg(raw, domain, ty, cfg, false)?;
    Ok(UnboundSock {
      sock,
      family: SockFamily::Inet(domain),
      sock_type: ty,
    })
  }

  fn sock_adopt(&self, unbound: UnboundSock) -> IoResult<WinSock> {
    ensure_wsa_init()?;
    let UnboundSock {
      sock,
      family,
      sock_type,
    } = unbound;
    let raw = sock.as_raw_socket() as SOCKET;
    let handle = raw as HANDLE;
    set_nonblocking(raw)?;
    self.associate_handle(handle, SLOT_COMPLETION_KEY)?;
    // A datagram socket obeys the Windows reset and type-of-service rules before
    // its first receive, whether it was opened here or taken from a standard
    // library value.
    if sock_type == SockType::Dgram
      && let SockFamily::Inet(domain) = family
    {
      configure_dgram_sock(raw, domain);
    }
    // Only an IFS handle honours the skip flags; a provider without them keeps
    // posting a completion even for an inline success, which the driver then
    // harvests through its slot as usual.
    let skip_iocp = ifs_supported(family) && {
      let flag = (FILE_SKIP_COMPLETION_PORT_ON_SUCCESS | FILE_SKIP_SET_EVENT_ON_HANDLE) as u8;
      // SAFETY: `handle` is a live socket handle now bound to this loop, and the
      // call only updates the completion notification mode of that handle.
      unsafe { SetFileCompletionNotificationModes(handle, flag) != 0 }
    };
    Ok(WinSock {
      sock: Some(sock),
      family,
      sock_type,
      skip_iocp,
      bound: Cell::new(false),
      #[cfg(feature = "udp")]
      uso_ok: Cell::new(None),
      owner: Rc::downgrade(self.inner()),
      _not_send: PhantomData,
    })
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<WinBufPool> {
    let pool = BufPool::new();
    // The hook points at the pool's shared state, which the managed pool keeps
    // alive, so the driver needs no second `Rc<BufPool>` handle for the `Weak`.
    let hook = pool.reclaim_weak();
    let managed = WinBufPool::try_new(pool, buf_cap, buf_len)
      .map_err(|_| IoError::invalid_input(TXT_POOL_CFG))?;
    self.register_reclaim(hook);
    Ok(managed)
  }

  #[inline]
  fn buf_acquire(&self, pool: &WinBufPool) -> IoResult<WinManagedBuf> {
    pool.acquire()
  }

  fn sock_close<'a>(&'a self, mut sock: WinSock) -> impl Future<Output = IoResult<()>> + use<'a> {
    let result = if sock.belongs_to(self.inner()) {
      match sock.sock.take() {
        Some(owned) => {
          let handle = owned.as_raw_socket() as HANDLE;
          // Every pending operation of this handle is cancelled before the
          // descriptor closes, so no completion can reach a reused socket
          // value; the cancelled slots drain through the orphan table.
          // SAFETY: `handle` is live until `owned` drops below, and a null
          // overlapped pointer cancels every operation of the handle.
          unsafe { CancelIoEx(handle, ptr::null()) };
          drop(owned);
          Ok(())
        }
        // A second close after the descriptor was taken is a no-op.
        None => Ok(()),
      }
    } else {
      Err(IoError::invalid_input(TXT_FOREIGN_SOCK))
    };
    async move { result }
  }
}

impl NetStdDriver for WinDriver {
  fn sock_from_std_tcp(&self, sock: TcpStream) -> IoResult<WinSock> {
    ensure_wsa_init()?;
    self.adopt_std(sock.into(), SockType::Stream)
  }

  fn sock_from_std_tcp_listener(&self, sock: StdTcpListener) -> IoResult<WinSock> {
    ensure_wsa_init()?;
    self.adopt_std(sock.into(), SockType::Stream)
  }

  fn sock_from_std_udp(&self, sock: UdpSocket) -> IoResult<WinSock> {
    ensure_wsa_init()?;
    self.adopt_std(sock.into(), SockType::Dgram)
  }

  fn sock_from_std_udp_with_cfg(&self, sock: UdpSocket, cfg: &SockCfg) -> IoResult<WinSock> {
    ensure_wsa_init()?;
    let raw = sock.as_raw_socket() as SOCKET;
    let domain = sock_domain(raw)?;
    // The socket is already bound, so tuning is best effort: a provider that
    // rejects a hint must not cost the caller the remaining options or the
    // otherwise usable socket.
    apply_sock_cfg(raw, domain, SockType::Dgram, cfg, true)?;
    self.adopt_std(sock.into(), SockType::Dgram)
  }
}
