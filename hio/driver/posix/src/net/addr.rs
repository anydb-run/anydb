//! Socket address storage shared by the POSIX binding and name lookups.
//!
//! Linux writes the family word and takes the length from the caller, while
//! Darwin prefixes every address with its own length; [`SockAddrBuf`] hides
//! that difference behind one encoder and keeps the untouched tail uninitialized.

use std::{
  io::{Error, ErrorKind},
  mem::{MaybeUninit, offset_of, size_of, zeroed},
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6},
  ptr::write_bytes,
};

use hio_trait::{IoError, IoResult, TXT_ADDR_LEN, TXT_FAMILY};
use libc::{
  AF_INET, AF_INET6, in_addr, in6_addr, sa_family_t, sockaddr, sockaddr_in, sockaddr_in6,
  sockaddr_storage, socklen_t,
};

/// Socket address storage shared by bind, connect and the name lookups.
pub struct SockAddrBuf {
  /// Bytes the kernel reads or fills.
  ///
  /// Decoding reads only the variant up to [`SockAddrBuf::len`], so a buffer
  /// built by [`SockAddrBuf::from_addr`] leaves its tail uninitialized instead
  /// of clearing it on every send.
  storage: MaybeUninit<sockaddr_storage>,
  /// Length of the address inside [`SockAddrBuf::storage`].
  len: socklen_t,
}

impl SockAddrBuf {
  /// Uninitialized buffer sized for the kernel to fill one address.
  ///
  /// Every caller of this constructor hands the buffer to a kernel fill and
  /// decodes only the variant the completion reports, so the untouched tail
  /// never needs a defined value.
  #[inline]
  pub fn uninit() -> Self {
    let mut storage = MaybeUninit::<sockaddr_storage>::uninit();
    // SAFETY: the family field lies inside `sockaddr_storage`; only those bytes
    // are written, the rest stays uninitialized for the kernel to fill.
    unsafe {
      write_bytes(
        storage
          .as_mut_ptr()
          .cast::<u8>()
          .add(offset_of!(sockaddr_storage, ss_family)),
        0,
        size_of::<sa_family_t>(),
      );
    }
    Self {
      storage,
      len: size_of::<sockaddr_storage>() as socklen_t,
    }
  }

  /// Overwrites the active variant bytes of this buffer for `addr` without
  /// zeroing the unused trailing bytes of [`sockaddr_storage`].
  #[inline]
  pub fn write_addr(&mut self, addr: SocketAddr) {
    let len = match addr {
      SocketAddr::V4(v4) => {
        // SAFETY: an all-zero `sockaddr_in` is a valid value, and every field
        // the kernel reads is assigned below.
        let mut sin: sockaddr_in = unsafe { zeroed() };
        #[cfg(target_os = "macos")]
        {
          sin.sin_len = size_of::<sockaddr_in>() as u8;
        }
        sin.sin_family = AF_INET as sa_family_t;
        sin.sin_port = v4.port().to_be();
        sin.sin_addr = in_addr {
          s_addr: u32::from(*v4.ip()).to_be(),
        };
        // SAFETY: the size and alignment bounds asserted above make `storage` a
        // valid destination for one `sockaddr_in`.
        unsafe { self.storage.as_mut_ptr().cast::<sockaddr_in>().write(sin) };
        size_of::<sockaddr_in>()
      }
      SocketAddr::V6(v6) => {
        // SAFETY: an all-zero `sockaddr_in6` is a valid value, and every field
        // the kernel reads is assigned below.
        let mut sin6: sockaddr_in6 = unsafe { zeroed() };
        #[cfg(target_os = "macos")]
        {
          sin6.sin6_len = size_of::<sockaddr_in6>() as u8;
        }
        sin6.sin6_family = AF_INET6 as sa_family_t;
        sin6.sin6_port = v6.port().to_be();
        sin6.sin6_flowinfo = v6.flowinfo();
        sin6.sin6_addr = in6_addr {
          s6_addr: v6.ip().octets(),
        };
        sin6.sin6_scope_id = v6.scope_id();
        // SAFETY: the size and alignment bounds asserted above make `storage` a
        // valid destination for one `sockaddr_in6`.
        unsafe { self.storage.as_mut_ptr().cast::<sockaddr_in6>().write(sin6) };
        size_of::<sockaddr_in6>()
      }
    };
    self.len = len as socklen_t;
  }

  /// Maps an IPv4 address to its IPv4-mapped IPv6 form when `dual_stack_v6` is true.
  #[inline]
  pub fn map_addr_for(addr: SocketAddr, dual_stack_v6: bool) -> SocketAddr {
    match addr {
      SocketAddr::V4(v4) if dual_stack_v6 => {
        SocketAddr::V6(SocketAddrV6::new(v4.ip().to_ipv6_mapped(), v4.port(), 0, 0))
      }
      other => other,
    }
  }

  /// Buffer holding the platform encoding of `addr`.
  pub fn from_addr(addr: SocketAddr) -> Self {
    let mut out = Self {
      storage: MaybeUninit::uninit(),
      len: 0,
    };
    out.write_addr(addr);
    out
  }

  /// Buffer holding the platform encoding of `addr`, mapping IPv4 destinations
  /// to `::ffff:a.b.c.d` when `dual_stack_v6` is enabled.
  #[inline]
  pub fn from_addr_for(addr: SocketAddr, dual_stack_v6: bool) -> Self {
    Self::from_addr(Self::map_addr_for(addr, dual_stack_v6))
  }

  /// Read-only view of the address for the kernel.
  #[inline]
  pub fn as_ptr(&self) -> *const sockaddr {
    self.storage.as_ptr().cast::<sockaddr>()
  }

  /// Writable view of the address for the kernel.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut sockaddr {
    self.storage.as_mut_ptr().cast::<sockaddr>()
  }

  /// Length the kernel must read for a send or must bound for a receive.
  #[inline]
  pub fn addr_len(&self) -> socklen_t {
    self.len
  }

  /// Writable view of the address length for the kernel.
  #[inline]
  pub fn len_mut(&mut self) -> *mut socklen_t {
    &raw mut self.len
  }

  /// Overwrites the address length after the kernel filled the buffer.
  #[inline]
  pub fn set_len(&mut self, len: socklen_t) {
    self.len = len;
  }

  /// Decodes the address the kernel wrote into this buffer.
  #[inline]
  pub fn to_addr(&self) -> IoResult<SocketAddr> {
    // SAFETY: `from_addr` wrote the whole variant it names, `uninit` wrote the
    // family word, and a kernel-filled buffer wrote the variant it reports.
    unsafe { Self::decode_storage(&self.storage, self.len) }
  }

  /// Decodes one address from `storage` that `len` claims was filled.
  ///
  /// The length check proves the variant the family word names was written in
  /// full, so only the initialized prefix is read and the untouched tail of
  /// `storage` never has to be cleared first.
  ///
  /// # Safety
  ///
  /// The family word must be initialized, and when it names `AF_INET` or
  /// `AF_INET6` the whole corresponding variant must be initialized, either by
  /// [`Self::write_addr`] or by the kernel that filled it.
  unsafe fn decode_storage(
    storage: &MaybeUninit<sockaddr_storage>,
    len: socklen_t,
  ) -> IoResult<SocketAddr> {
    let got = len as usize;
    let base = storage.as_ptr();
    // A length that does not even cover the family word is corrupt data rather
    // than an unsupported family.
    if got < offset_of!(sockaddr_storage, ss_family) + size_of::<sa_family_t>() {
      return Err(IoError::from(Error::new(
        ErrorKind::InvalidData,
        TXT_ADDR_LEN,
      )));
    }
    // SAFETY: `got` proves the kernel wrote the family word.
    match i32::from(unsafe { (*base).ss_family }) {
      AF_INET => {
        if got < size_of::<sockaddr_in>() {
          return Err(IoError::from(Error::new(
            ErrorKind::InvalidData,
            TXT_ADDR_LEN,
          )));
        }
        // SAFETY: the family word names the variant, `len` proves a whole
        // `sockaddr_in` was written, and `storage` is aligned and large enough
        // for one.
        let sin = unsafe { &*base.cast::<sockaddr_in>() };
        let ip = Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr));
        Ok(SocketAddr::new(ip.into(), u16::from_be(sin.sin_port)))
      }
      AF_INET6 => {
        if got < size_of::<sockaddr_in6>() {
          return Err(IoError::from(Error::new(
            ErrorKind::InvalidData,
            TXT_ADDR_LEN,
          )));
        }
        // SAFETY: the family word names the variant, `len` proves a whole
        // `sockaddr_in6` was written, and `storage` is aligned and large enough
        // for one.
        let sin6 = unsafe { &*base.cast::<sockaddr_in6>() };
        let ip = Ipv6Addr::from(sin6.sin6_addr.s6_addr);
        let port = u16::from_be(sin6.sin6_port);
        match ip.to_canonical() {
          IpAddr::V4(v4) => Ok(SocketAddr::V4(SocketAddrV4::new(v4, port))),
          IpAddr::V6(v6) => Ok(SocketAddr::V6(SocketAddrV6::new(
            v6,
            port,
            sin6.sin6_flowinfo,
            sin6.sin6_scope_id,
          ))),
        }
      }
      _ => Err(IoError::from(Error::new(
        ErrorKind::Unsupported,
        TXT_FAMILY,
      ))),
    }
  }
}
