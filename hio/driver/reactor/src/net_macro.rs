//! Declarative `NetDriver` and `NetStdDriver` implementation macro for readiness backends.

/// Implements the public handle methods and the socket hand-off contracts for
/// one readiness-backend driver.
///
/// Both readiness backends wrap the shared handle in the same public shape and
/// forward the same adoption calls, so one declarative expansion declares the
/// wrapper accessors and the [`hio_trait::NetDriver`] and
/// [`hio_trait::NetStdDriver`] contracts. Descriptor tuning stays a backend
/// choice through [`ReactorHost::tune_adopted`](crate::ReactorHost::tune_adopted),
/// which runs before every handle is adopted and defaults to a no-op.
///
/// `$sock` and `$unbound` must be tuple newtypes carrying one shared reactor
/// handle in field `0`, and `$unbound` is also used as its constructor. The pool
/// and buffer types are passed explicitly so the expansion names the backend's
/// own aliases instead of reaching into this crate's dependencies.
#[macro_export]
macro_rules! net_driver_impl {
  ($driver:ty, $sock:path, $unbound:path, $buf_pool:path, $managed_buf:path) => {
    impl $unbound {
      /// Wraps a raw descriptor before any loop adopts it.
      #[inline]
      pub fn from_raw(
        fd: ::std::os::fd::OwnedFd,
        domain: ::hio_trait::Domain,
        ty: ::hio_trait::SockType,
      ) -> Self {
        Self($crate::UnboundSock::from_raw(fd, domain, ty))
      }

      /// Address family of this socket.
      #[inline]
      pub fn domain(&self) -> ::hio_trait::Domain {
        self.0.domain()
      }

      /// Transport kind of this socket.
      #[inline]
      pub fn sock_type(&self) -> ::hio_trait::SockType {
        self.0.sock_type()
      }
    }

    impl ::std::os::fd::AsRawFd for $unbound {
      #[inline]
      fn as_raw_fd(&self) -> ::std::os::fd::RawFd {
        self.0.as_raw_fd()
      }
    }

    impl ::std::os::fd::AsFd for $unbound {
      #[inline]
      fn as_fd(&self) -> ::std::os::fd::BorrowedFd<'_> {
        self.0.as_fd()
      }
    }

    impl $sock {
      /// Raw descriptor, or `-1` once a close took ownership.
      #[inline]
      pub fn raw_fd(&self) -> ::std::os::fd::RawFd {
        self.0.raw_fd()
      }

      /// Address family of this socket.
      #[inline]
      pub fn domain(&self) -> ::hio_trait::Domain {
        self.0.domain()
      }

      /// Transport kind of this socket.
      #[inline]
      pub fn sock_type(&self) -> ::hio_trait::SockType {
        self.0.sock_type()
      }

      /// Clears cached read readiness and reports whether any read bit was set.
      #[inline]
      pub fn clear_read_ready(&self) -> bool {
        self.0.clear_read_ready()
      }
    }

    impl $driver {
      /// Releases `sock`'s loop registration and yields its descriptor and
      /// address family without closing it.
      #[inline]
      pub fn try_detach_sock(&self, sock: $sock) -> $crate::DetachResult<$sock> {
        $crate::net::try_detach_sock(self, sock.0).map_err(|(sock, err)| ($sock(sock), err))
      }
    }

    impl ::std::os::fd::AsRawFd for $sock {
      #[inline]
      fn as_raw_fd(&self) -> ::std::os::fd::RawFd {
        self.0.as_raw_fd()
      }
    }

    impl ::hio_trait::NetDriver for $driver {
      type UnboundSock = $unbound;
      type Sock = $sock;
      type BufPool = $buf_pool;
      type ManagedBuf = $managed_buf;

      fn sock_open(
        &self,
        domain: ::hio_trait::Domain,
        ty: ::hio_trait::SockType,
        cfg: &::hio_trait::SockCfg,
      ) -> ::hio_trait::IoResult<Self::UnboundSock> {
        $crate::net::sock_open(domain, ty, cfg).map($unbound)
      }

      fn sock_adopt(&self, unbound: Self::UnboundSock) -> ::hio_trait::IoResult<Self::Sock> {
        <$driver as $crate::ReactorHost>::tune_adopted(
          self,
          ::std::os::fd::AsRawFd::as_raw_fd(&unbound.0),
        );
        $crate::net::sock_adopt(self, unbound.0).map($sock)
      }

      fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> ::hio_trait::IoResult<Self::BufPool> {
        $crate::net::buf_pool_new(self, buf_cap, buf_len)
      }

      #[inline]
      fn buf_acquire(&self, pool: &Self::BufPool) -> ::hio_trait::IoResult<Self::ManagedBuf> {
        pool.acquire()
      }

      fn sock_close<'a>(
        &'a self,
        sock: Self::Sock,
      ) -> impl ::core::future::Future<Output = ::hio_trait::IoResult<()>> + use<'a> {
        let result = $crate::net::sock_close(self, sock.0);
        async move { result }
      }
    }

    impl ::hio_trait::NetStdDriver for $driver {
      fn sock_from_std_tcp(
        &self,
        sock: ::std::net::TcpStream,
      ) -> ::hio_trait::IoResult<Self::Sock> {
        <$driver as $crate::ReactorHost>::tune_adopted(
          self,
          ::std::os::fd::AsRawFd::as_raw_fd(&sock),
        );
        $crate::net::sock_from_std_tcp(self, sock).map($sock)
      }

      fn sock_from_std_tcp_listener(
        &self,
        sock: ::std::net::TcpListener,
      ) -> ::hio_trait::IoResult<Self::Sock> {
        <$driver as $crate::ReactorHost>::tune_adopted(
          self,
          ::std::os::fd::AsRawFd::as_raw_fd(&sock),
        );
        $crate::net::sock_from_std_tcp_listener(self, sock).map($sock)
      }

      fn sock_from_std_udp(
        &self,
        sock: ::std::net::UdpSocket,
      ) -> ::hio_trait::IoResult<Self::Sock> {
        <$driver as $crate::ReactorHost>::tune_adopted(
          self,
          ::std::os::fd::AsRawFd::as_raw_fd(&sock),
        );
        $crate::net::sock_from_std_udp(self, sock).map($sock)
      }

      fn sock_from_std_udp_with_cfg(
        &self,
        sock: ::std::net::UdpSocket,
        cfg: &::hio_trait::SockCfg,
      ) -> ::hio_trait::IoResult<Self::Sock> {
        <$driver as $crate::ReactorHost>::tune_adopted(
          self,
          ::std::os::fd::AsRawFd::as_raw_fd(&sock),
        );
        $crate::net::sock_from_std_udp_with_cfg(self, sock, cfg).map($sock)
      }
    }
  };
}
