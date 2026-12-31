//! `IoBuf` and `IoBufMut` forwarding for [`LinuxManagedBuf`].

use std::{mem::MaybeUninit, ops::Deref};

#[cfg(feature = "poll")]
use hio_epoll::EpollManagedBuf;
use hio_trait::{IoBuf, IoBufMut, SetLen};
#[cfg(feature = "uring")]
use hio_uring::UringManagedBuf;

use super::{LinuxManagedBuf, LinuxManagedBufRaw};

impl Deref for LinuxManagedBuf {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &[u8] {
    self.as_ref()
  }
}

impl AsRef<[u8]> for LinuxManagedBuf {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(buf) => buf.as_ref(),
      #[cfg(feature = "poll")]
      Self::Poll(buf) => buf.as_ref(),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }
}

// SAFETY: every variant delegates to a buffer whose token owns exactly the
// allocation the kernel was offered, so the wrapper never changes the contract.
unsafe impl IoBuf for LinuxManagedBuf {
  type Raw = LinuxManagedBufRaw;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.as_ref()
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(buf) => {
        let (raw, ptr, len) = IoBuf::into_raw(buf);
        (LinuxManagedBufRaw::Uring(raw), ptr, len)
      }
      #[cfg(feature = "poll")]
      Self::Poll(buf) => {
        let (raw, ptr, len) = IoBuf::into_raw(buf);
        (LinuxManagedBufRaw::Poll(raw), ptr, len)
      }
    }
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    match raw {
      #[cfg(feature = "uring")]
      LinuxManagedBufRaw::Uring(raw) => {
        // SAFETY: the token came from one decomposition of this same variant.
        Self::Uring(unsafe { <UringManagedBuf as IoBuf>::from_raw(raw) })
      }
      #[cfg(feature = "poll")]
      LinuxManagedBufRaw::Poll(raw) => {
        // SAFETY: the token came from one decomposition of this same variant.
        Self::Poll(unsafe { <EpollManagedBuf as IoBuf>::from_raw(raw) })
      }
    }
  }
}

// SAFETY: any prefix up to the backing block capacity is representable, and the
// caller guarantees that every byte below the new length is initialized.
unsafe impl SetLen for LinuxManagedBuf {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  unsafe fn set_len(&mut self, len: usize) {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(buf) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { SetLen::set_len(buf, len) };
      }
      #[cfg(feature = "poll")]
      Self::Poll(buf) => {
        // SAFETY: forwarded from this method's contract.
        unsafe { SetLen::set_len(buf, len) };
      }
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = len;
        match *self {}
      }
    }
  }
}

// SAFETY: `as_uninit` exposes the backing block from the owner's own base
// address, and every decomposition hands the owner's token to the kernel.
unsafe impl IoBufMut for LinuxManagedBuf {
  /// # Safety
  /// The visible prefix must stay initialized until the next `set_len` or
  /// `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    match self {
      #[cfg(feature = "uring")]
      // SAFETY: forwarded from this method's contract to the backing block.
      Self::Uring(buf) => unsafe { IoBufMut::as_uninit(buf) },
      #[cfg(feature = "poll")]
      // SAFETY: forwarded from this method's contract to the backing block.
      Self::Poll(buf) => unsafe { IoBufMut::as_uninit(buf) },
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(buf) => IoBufMut::buf_cap(buf),
      #[cfg(feature = "poll")]
      Self::Poll(buf) => IoBufMut::buf_cap(buf),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(buf) => {
        let (raw, ptr, cap) = IoBufMut::into_raw_mut(buf);
        (LinuxManagedBufRaw::Uring(raw), ptr, cap)
      }
      #[cfg(feature = "poll")]
      Self::Poll(buf) => {
        let (raw, ptr, cap) = IoBufMut::into_raw_mut(buf);
        (LinuxManagedBufRaw::Poll(raw), ptr, cap)
      }
    }
  }
}
