//! Declarative `UdpDriver` implementation macro for readiness backends.

/// Implements [`hio_trait::UdpDriver`] for one readiness-backend driver.
///
/// The datagram contract is identical on both readiness backends: every call
/// forwards to the shared engine, and only the loop's batched system calls
/// differ, which [`UdpBatchHost`](crate::udp::UdpBatchHost) already isolates.
/// One declarative expansion therefore keeps the forwarded calls from drifting
/// between the backends.
///
/// `$sock` must be a tuple newtype carrying one shared reactor handle in
/// field `0`.
#[macro_export]
macro_rules! udp_driver_impl {
  ($driver:ty, $sock:path) => {
    impl ::hio_trait::UdpDriver for $driver {
      fn udp_bind(&self, sock: &$sock, addr: ::std::net::SocketAddr) -> ::hio_trait::IoResult<()> {
        $crate::udp::udp_bind(self, &sock.0, addr)
      }

      fn udp_connect(
        &self,
        sock: &$sock,
        addr: ::std::net::SocketAddr,
      ) -> ::hio_trait::IoResult<()> {
        $crate::udp::udp_connect(self, &sock.0, addr)
      }

      fn udp_local_addr(&self, sock: &$sock) -> ::hio_trait::IoResult<::std::net::SocketAddr> {
        $crate::udp::udp_local_addr(self, &sock.0)
      }

      fn set_gro(&self, sock: &$sock, enabled: bool) -> ::hio_trait::IoResult<()> {
        $crate::udp::set_gro(self, &sock.0, enabled)
      }

      fn gso_max_seg(&self, sock: &$sock) -> u16 {
        $crate::udp::gso_max_seg(self, &sock.0)
      }

      fn set_tos_ecn(&self, sock: &$sock, tos: u8) -> ::hio_trait::IoResult<()> {
        $crate::udp::set_tos_ecn(self, &sock.0, tos)
      }

      fn set_ttl(&self, sock: &$sock, ttl: u32) -> ::hio_trait::IoResult<()> {
        $crate::udp::set_ttl(self, &sock.0, ttl)
      }

      fn dont_frag_ok(&self, sock: &$sock) -> bool {
        $crate::udp::dont_frag_ok(self, &sock.0)
      }

      fn udp_recv_from<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<
        Output = ::hio_trait::BufResult<(usize, ::std::net::SocketAddr), B>,
      > + use<'a, B> {
        $crate::udp::udp_recv_from(self, &sock.0, buf)
      }

      fn udp_recv_connected<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        // The kernel has already filtered every datagram that does not come
        // from the peer, so the address is not requested.
        $crate::udp::udp_recv_connected(self, &sock.0, buf)
      }

      fn udp_recv_meta_from<'a, B: ::hio_trait::IoBufMut>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<::hio_trait::UdpPktMeta, B>>
      + use<'a, B> {
        $crate::udp::udp_recv_meta_from(self, &sock.0, buf)
      }

      fn udp_send_to<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
        addr: ::std::net::SocketAddr,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::udp::udp_send_to(self, &sock.0, buf, addr)
      }

      fn udp_send_connected<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        // The shared call omits the destination, which is the only form a
        // connected socket accepts on every platform.
        $crate::udp::udp_send_connected(self, &sock.0, buf)
      }

      fn try_send_connected(
        &self,
        sock: &$sock,
        buf: &[u8],
      ) -> Option<::hio_trait::IoResult<usize>> {
        $crate::udp::try_send_connected(self, &sock.0, buf)
      }

      fn udp_recv_batch<'a, B: ::hio_trait::UdpBatchMut>(
        &'a self,
        sock: &'a $sock,
        batch: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::udp::udp_recv_batch(self, &sock.0, batch)
      }

      fn udp_send_batch<'a, B: ::hio_trait::UdpBatch>(
        &'a self,
        sock: &'a $sock,
        batch: B,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::udp::udp_send_batch(self, &sock.0, batch)
      }

      fn udp_send_gso<'a, B: ::hio_trait::IoBuf>(
        &'a self,
        sock: &'a $sock,
        buf: B,
        addr: ::std::net::SocketAddr,
        seg_size: u16,
      ) -> impl ::core::future::Future<Output = ::hio_trait::BufResult<usize, B>> + use<'a, B> {
        $crate::udp::udp_send_gso(self, &sock.0, buf, addr, seg_size)
      }

      fn try_recv_from(
        &self,
        sock: &$sock,
        buf: &mut [u8],
      ) -> Option<::hio_trait::IoResult<(usize, ::std::net::SocketAddr)>> {
        $crate::udp::try_recv_from(self, &sock.0, buf)
      }

      fn try_recv_connected(
        &self,
        sock: &$sock,
        buf: &mut [u8],
      ) -> Option<::hio_trait::IoResult<usize>> {
        $crate::udp::try_recv_connected(self, &sock.0, buf)
      }

      fn try_send_to(
        &self,
        sock: &$sock,
        buf: &[u8],
        addr: ::std::net::SocketAddr,
      ) -> Option<::hio_trait::IoResult<usize>> {
        $crate::udp::try_send_to(self, &sock.0, buf, addr)
      }

      fn try_recv_batch(
        &self,
        sock: &$sock,
        buf_li: &mut [&mut [u8]],
        meta_li: &mut [::hio_trait::UdpPktMeta],
      ) -> Option<::hio_trait::IoResult<usize>> {
        $crate::udp::try_recv_batch(self, &sock.0, buf_li, meta_li)
      }

      fn try_send_batch(
        &self,
        sock: &$sock,
        pkt_li: &[&[u8]],
        addr_li: &[::std::net::SocketAddr],
      ) -> Option<::hio_trait::IoResult<usize>> {
        $crate::udp::try_send_batch(self, &sock.0, pkt_li, addr_li)
      }

      fn try_send_gso(
        &self,
        sock: &$sock,
        seg_li: &[&[u8]],
        addr: ::std::net::SocketAddr,
        seg_size: u16,
      ) -> Option<::hio_trait::IoResult<usize>> {
        $crate::udp::try_send_gso(self, &sock.0, seg_li, addr, seg_size)
      }
    }
  };
}
