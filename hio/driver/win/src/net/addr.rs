//! Windows socket-address storage and encoding.

use std::{
  io,
  mem::{align_of, size_of, zeroed},
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV6},
};

#[cfg(feature = "tcp")]
use hio_trait::Domain;
use hio_trait::{IoError, IoResult, TXT_ADDR_LEN, TXT_FAMILY};
use windows_sys::Win32::Networking::WinSock::{
  ADDRESS_FAMILY, AF_INET, AF_INET6, IN_ADDR, IN_ADDR_0, IN6_ADDR, IN6_ADDR_0, SOCKADDR,
  SOCKADDR_IN, SOCKADDR_IN6, SOCKADDR_IN6_0, SOCKADDR_STORAGE, SOCKADDR_UN,
};

const _: () = assert!(size_of::<SOCKADDR_STORAGE>() >= size_of::<SOCKADDR_IN>());
const _: () = assert!(size_of::<SOCKADDR_STORAGE>() >= size_of::<SOCKADDR_IN6>());
const _: () = assert!(size_of::<SOCKADDR_STORAGE>() >= size_of::<SOCKADDR_UN>());
const _: () = assert!(align_of::<SOCKADDR_STORAGE>() >= align_of::<SOCKADDR_IN>());
const _: () = assert!(align_of::<SOCKADDR_STORAGE>() >= align_of::<SOCKADDR_IN6>());
const _: () = assert!(align_of::<SOCKADDR_STORAGE>() >= align_of::<SOCKADDR_UN>());

/// Socket address storage shared by bind, connect and the name lookups.
///
/// Windows keeps the encoded length beside the storage instead of inside it, so
/// the same buffer serves a four-byte and a sixteen-byte address without a
/// length prefix.
pub(crate) struct SockAddrBuf {
  /// Bytes the kernel reads or fills.
  storage: SOCKADDR_STORAGE,
  /// Length of the address inside [`SockAddrBuf::storage`].
  len: i32,
}

impl SockAddrBuf {
  /// Empty buffer sized for the kernel to fill one address.
  #[inline]
  pub(crate) fn empty() -> Self {
    Self {
      // SAFETY: `SOCKADDR_STORAGE` is a plain C byte buffer that is valid when
      // zeroed, and the kernel overwrites it before it is read back.
      storage: unsafe { zeroed() },
      len: size_of::<SOCKADDR_STORAGE>() as i32,
    }
  }

  /// Writable view of the address for the kernel.
  #[inline]
  pub(crate) fn as_mut_ptr(&mut self) -> *mut SOCKADDR {
    (&raw mut self.storage).cast::<SOCKADDR>()
  }

  /// Writable view of the address length for the kernel.
  #[inline]
  pub(crate) fn len_mut(&mut self) -> *mut i32 {
    &raw mut self.len
  }

  /// Buffer holding the Windows encoding of `addr`.
  pub(crate) fn from_addr(addr: SocketAddr) -> Self {
    // SAFETY: `SOCKADDR_STORAGE` is a plain C byte buffer that is valid when
    // zeroed; the variant below writes the whole address on top of it.
    let mut storage: SOCKADDR_STORAGE = unsafe { zeroed() };
    let len = match addr {
      SocketAddr::V4(v4) => {
        // SAFETY: an all-zero `SOCKADDR_IN` is a valid value, and every field
        // the kernel reads is assigned below.
        let mut sin: SOCKADDR_IN = unsafe { zeroed() };
        sin.sin_family = AF_INET;
        sin.sin_port = v4.port().to_be();
        sin.sin_addr = IN_ADDR {
          S_un: IN_ADDR_0 {
            S_addr: u32::from(*v4.ip()).to_be(),
          },
        };
        // SAFETY: the size and alignment bounds asserted above make `storage` a
        // valid destination for one `SOCKADDR_IN`.
        unsafe { (&raw mut storage).cast::<SOCKADDR_IN>().write(sin) };
        size_of::<SOCKADDR_IN>()
      }
      SocketAddr::V6(v6) => {
        // SAFETY: an all-zero `SOCKADDR_IN6` is a valid value, and every field
        // the kernel reads is assigned below.
        let mut sin6: SOCKADDR_IN6 = unsafe { zeroed() };
        sin6.sin6_family = AF_INET6;
        sin6.sin6_port = v6.port().to_be();
        sin6.sin6_flowinfo = v6.flowinfo();
        sin6.sin6_addr = IN6_ADDR {
          u: IN6_ADDR_0 {
            Byte: v6.ip().octets(),
          },
        };
        sin6.Anonymous = SOCKADDR_IN6_0 {
          sin6_scope_id: v6.scope_id(),
        };
        // SAFETY: the size and alignment bounds asserted above make `storage` a
        // valid destination for one `SOCKADDR_IN6`.
        unsafe { (&raw mut storage).cast::<SOCKADDR_IN6>().write(sin6) };
        size_of::<SOCKADDR_IN6>()
      }
    };
    Self {
      storage,
      len: len as i32,
    }
  }

  /// Buffer holding one encoded local address.
  ///
  /// The Unix-socket encoder has already produced the exact kernel structure,
  /// so only the family word and path bytes are copied into the shared storage.
  #[cfg(feature = "uds")]
  pub(crate) fn from_unix(addr: SOCKADDR_UN, len: i32) -> Self {
    // SAFETY: `SOCKADDR_STORAGE` is a plain C byte buffer that is valid when
    // zeroed, and the size and alignment bounds asserted above make it a valid
    // destination for one `SOCKADDR_UN`.
    let mut storage: SOCKADDR_STORAGE = unsafe { zeroed() };
    // SAFETY: the bounds above hold, so writing the whole structure into the
    // zeroed storage stays inside it.
    unsafe { (&raw mut storage).cast::<SOCKADDR_UN>().write(addr) };
    Self { storage, len }
  }

  /// Read-only view of the address for the kernel or for a decode.
  #[inline]
  pub(crate) fn as_ptr(&self) -> *const SOCKADDR {
    (&raw const self.storage).cast::<SOCKADDR>()
  }

  /// Length the kernel must read for a bind or a connect.
  #[inline]
  pub(crate) fn len(&self) -> i32 {
    self.len
  }

  /// Decodes the address the kernel wrote into [`Self::storage`].
  ///
  /// The buffer is already aligned and at least `len` bytes long, so decoding
  /// delegates to [`Self::decode_raw`] without an intermediate copy.
  #[inline]
  pub(crate) fn to_addr(&self) -> IoResult<SocketAddr> {
    Self::decode_raw(self.as_ptr(), self.len())
  }

  /// Decodes one address a kernel function wrote into an output buffer.
  ///
  /// `AcceptEx` reports addresses as pointers into the buffer the caller handed
  /// it, aligned only to the buffer's own start, so the copy must be unaligned.
  pub(crate) fn decode_raw(ptr: *const SOCKADDR, len: i32) -> IoResult<SocketAddr> {
    if ptr.is_null() || len < size_of::<ADDRESS_FAMILY>() as i32 {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::InvalidData,
        TXT_ADDR_LEN,
      )));
    }
    let base = ptr.cast::<u8>();
    // SAFETY: `len` proves at least one family word is readable, and
    // `read_unaligned` accepts the byte alignment the buffer happened to have.
    let family = unsafe { base.cast::<ADDRESS_FAMILY>().read_unaligned() };
    match family {
      AF_INET => {
        if len < size_of::<SOCKADDR_IN>() as i32 {
          return Err(IoError::from(io::Error::new(
            io::ErrorKind::InvalidData,
            TXT_ADDR_LEN,
          )));
        }
        // SAFETY: the length covers a whole `SOCKADDR_IN`, which
        // `read_unaligned` copies out of an arbitrarily aligned buffer.
        let sin = unsafe { base.cast::<SOCKADDR_IN>().read_unaligned() };
        // SAFETY: the family word selects the `S_addr` member of the union.
        let raw = unsafe { sin.sin_addr.S_un.S_addr };
        let ip = Ipv4Addr::from(u32::from_be(raw));
        Ok(SocketAddr::new(ip.into(), u16::from_be(sin.sin_port)))
      }
      AF_INET6 => {
        if len < size_of::<SOCKADDR_IN6>() as i32 {
          return Err(IoError::from(io::Error::new(
            io::ErrorKind::InvalidData,
            TXT_ADDR_LEN,
          )));
        }
        // SAFETY: the length covers a whole `SOCKADDR_IN6`, which
        // `read_unaligned` copies out of an arbitrarily aligned buffer.
        let sin6 = unsafe { base.cast::<SOCKADDR_IN6>().read_unaligned() };
        // SAFETY: the family word selects the byte view of the address union.
        let octet = unsafe { sin6.sin6_addr.u.Byte };
        // SAFETY: the family word selects the scope-id member of the union.
        let scope_id = unsafe { sin6.Anonymous.sin6_scope_id };
        Ok(SocketAddr::V6(SocketAddrV6::new(
          Ipv6Addr::from(octet),
          u16::from_be(sin6.sin6_port),
          sin6.sin6_flowinfo,
          scope_id,
        )))
      }
      _ => Err(IoError::from(io::Error::new(
        io::ErrorKind::Unsupported,
        TXT_FAMILY,
      ))),
    }
  }

  /// Wildcard address of `domain` with port zero.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn unspecified(domain: Domain) -> SocketAddr {
    match domain {
      Domain::V4 => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
      Domain::V6 => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    }
  }
}
