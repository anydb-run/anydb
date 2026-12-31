//! Allocation-free path views and owned byte paths.
//!
//! A `no_std` backend has no `Path` and no `OsStr`, but a file or
//! local-socket path is still an opaque byte string on every system that has
//! one. [`PathView`] borrows those bytes and [`PathOwned`] owns them, so a
//! contract can name a path without losing a single non-UTF-8 byte. Under the
//! `std` feature the standard types convert in both directions, with the Unix
//! representation moving as a borrow instead of a copy.

use alloc::vec::Vec;
#[cfg(all(feature = "std", unix))]
use core::ops::Deref;
use core::str;
#[cfg(all(feature = "std", not(unix)))]
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};
#[cfg(feature = "std")]
use std::{
  ffi::{OsStr, OsString},
  path::{Path, PathBuf},
};

/// Decodes one WTF-8 code point into its UTF-16 unit pair.
///
/// `i` points at the lead byte and is advanced past the sequence that was
/// consumed. A malformed or overlong sequence becomes U+FFFD and consumes one
/// byte, so a caller resynchronizes on the next byte. An interior NUL is
/// returned as the zero unit; accepting or rejecting it is the caller's
/// decision because a byte path on Unix may legally contain one.
///
/// Windows stores an `OsStr` as WTF-8, so a path that came from a standard
/// path decodes without loss.
///
/// # Panics
///
/// Panics when `*i >= src.len()`.
#[cfg(all(feature = "std", windows))]
pub fn wtf8_decode_at(src: &[u8], i: &mut usize) -> (u16, Option<u16>) {
  // Six payload bits of one continuation byte; a byte without the `0b10xxxxxx`
  // prefix is not one, so the caller falls into the U+FFFD branch instead of
  // misdecoding stray ASCII.
  let continuation = |i: usize| {
    src
      .get(i)
      .filter(|&&b| b & 0xC0 == 0x80)
      .map(|b| u32::from(b & 0x3F))
  };
  let b0 = src[*i];
  let (code, step) = if b0 < 0x80 {
    (u32::from(b0), 1)
  } else if b0 & 0xE0 == 0xC0 {
    match continuation(*i + 1) {
      // A code below U+0080 is the overlong `0xC0`/`0xC1` form.
      Some(b1) if b0 & 0x1E != 0 => ((u32::from(b0 & 0x1F) << 6) | b1, 2),
      _ => (0xFFFD, 1),
    }
  } else if b0 & 0xF0 == 0xE0 {
    match (continuation(*i + 1), continuation(*i + 2)) {
      (Some(b1), Some(b2)) => {
        let code = (u32::from(b0 & 0x0F) << 12) | (b1 << 6) | b2;
        // A code below U+0800 is the overlong `0xE0` form.
        if code >= 0x800 {
          (code, 3)
        } else {
          (0xFFFD, 1)
        }
      }
      _ => (0xFFFD, 1),
    }
  } else if b0 & 0xF8 == 0xF0 {
    match (
      continuation(*i + 1),
      continuation(*i + 2),
      continuation(*i + 3),
    ) {
      (Some(b1), Some(b2), Some(b3)) => {
        let code = (u32::from(b0 & 0x07) << 18) | (b1 << 12) | (b2 << 6) | b3;
        // Rejects overlong `0xF0 0x80 ..` below U+10000 and every value past
        // U+10FFFF, including the `0xF5..0xF7` prefixes.
        if (0x1_0000..=0x10_FFFF).contains(&code) {
          (code, 4)
        } else {
          (0xFFFD, 1)
        }
      }
      _ => (0xFFFD, 1),
    }
  } else {
    (0xFFFD, 1)
  };
  *i += step;
  if code <= 0xFFFF {
    (code as u16, None)
  } else {
    let v = code - 0x1_0000;
    (0xD800 | (v >> 10) as u16, Some(0xDC00 | (v & 0x3FF) as u16))
  }
}

/// Decodes WTF-8 bytes into UTF-16 code units, keeping lone surrogates.
#[cfg(all(feature = "std", windows))]
fn wtf8_to_wide(byte_li: &[u8], out: &mut Vec<u16>) {
  let mut i = 0;
  while i < byte_li.len() {
    let (head, tail) = wtf8_decode_at(byte_li, &mut i);
    out.push(head);
    if let Some(unit) = tail {
      out.push(unit);
    }
  }
}

/// Borrowed byte path.
///
/// The bytes are the exact representation the operating system expects; they
/// are never validated or normalized, so a non-UTF-8 name survives a round trip.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PathView<'a>(&'a [u8]);

impl<'a> PathView<'a> {
  /// Wraps raw path bytes.
  #[inline]
  pub const fn new(byte_li: &'a [u8]) -> Self {
    Self(byte_li)
  }

  /// Raw path bytes.
  #[inline]
  pub const fn as_bytes(&self) -> &'a [u8] {
    self.0
  }

  /// Length in bytes.
  #[inline]
  pub const fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the path is empty.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Path as text when every byte is valid UTF-8.
  #[inline]
  pub fn to_str(&self) -> Option<&'a str> {
    str::from_utf8(self.0).ok()
  }

  /// Borrows the path as a standard path on Unix without copying.
  #[cfg(all(feature = "std", unix))]
  #[inline]
  pub fn as_path(&self) -> &'a Path {
    use std::os::unix::ffi::OsStrExt;
    Path::new(OsStr::from_bytes(self.0))
  }

  /// Copies the path bytes into an owned path.
  #[inline]
  pub fn to_owned_path(&self) -> PathOwned {
    PathOwned(self.0.to_vec())
  }

  /// Copies the path into a standard path.
  ///
  /// One allocation on every platform: the bytes move straight into the
  /// standard representation instead of round-tripping through [`PathOwned`].
  #[cfg(feature = "std")]
  #[inline]
  pub fn to_path_buf(&self) -> PathBuf {
    bytes_to_path_buf(self.0)
  }
}

impl AsRef<[u8]> for PathView<'_> {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.0
  }
}

/// Borrows the owned path as a standard path without copying on Unix.
#[cfg(all(feature = "std", unix))]
impl Deref for PathOwned {
  type Target = Path;

  #[inline]
  fn deref(&self) -> &Path {
    use std::os::unix::ffi::OsStrExt;
    Path::new(OsStr::from_bytes(&self.0))
  }
}

/// Owned byte path, stored in one allocation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct PathOwned(Vec<u8>);

impl PathOwned {
  /// Wraps an owned byte vector.
  #[inline]
  pub const fn new(byte_li: Vec<u8>) -> Self {
    Self(byte_li)
  }

  /// Raw path bytes.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }

  /// Borrowed view of the path.
  #[inline]
  pub fn as_view(&self) -> PathView<'_> {
    PathView(&self.0)
  }

  /// Length in bytes.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the path is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Path as text when every byte is valid UTF-8.
  #[inline]
  pub fn to_str(&self) -> Option<&str> {
    str::from_utf8(&self.0).ok()
  }

  /// Consumes the path and returns its bytes.
  #[inline]
  pub fn into_vec(self) -> Vec<u8> {
    self.0
  }

  /// Copies the path into a standard path.
  #[cfg(feature = "std")]
  #[inline]
  pub fn to_path_buf(&self) -> PathBuf {
    bytes_to_path_buf(&self.0)
  }

  /// Consumes the path into a standard path.
  ///
  /// On Unix the byte vector becomes the `OsString` buffer in place, so this
  /// moves ownership without reallocating.
  #[cfg(feature = "std")]
  #[inline]
  pub fn into_path_buf(self) -> PathBuf {
    #[cfg(unix)]
    {
      use std::os::unix::ffi::OsStringExt;
      PathBuf::from(OsString::from_vec(self.0))
    }
    #[cfg(not(unix))]
    {
      bytes_to_path_buf(&self.0)
    }
  }
}

impl From<Vec<u8>> for PathOwned {
  #[inline]
  fn from(byte_li: Vec<u8>) -> Self {
    Self(byte_li)
  }
}

impl From<&[u8]> for PathOwned {
  #[inline]
  fn from(byte_li: &[u8]) -> Self {
    Self(byte_li.to_vec())
  }
}

impl From<&str> for PathOwned {
  #[inline]
  fn from(path: &str) -> Self {
    Self(path.as_bytes().to_vec())
  }
}

impl From<&PathView<'_>> for PathOwned {
  #[inline]
  fn from(path: &PathView<'_>) -> Self {
    path.to_owned_path()
  }
}

impl From<PathOwned> for Vec<u8> {
  #[inline]
  fn from(path: PathOwned) -> Self {
    path.0
  }
}

#[cfg(feature = "std")]
impl From<PathOwned> for PathBuf {
  #[inline]
  fn from(path: PathOwned) -> Self {
    path.into_path_buf()
  }
}

/// Converts raw path bytes into a standard path with a single allocation.
///
/// Unix copies the bytes once into an `OsString`; Windows decodes WTF-8
/// straight into UTF-16, skipping the intermediate byte vector a round trip
/// through [`PathOwned`] would allocate.
#[cfg(feature = "std")]
#[inline]
fn bytes_to_path_buf(byte_li: &[u8]) -> PathBuf {
  #[cfg(unix)]
  {
    use std::os::unix::ffi::OsStringExt;
    PathBuf::from(OsString::from_vec(byte_li.to_vec()))
  }
  #[cfg(windows)]
  {
    let mut wide = Vec::with_capacity(byte_li.len());
    wtf8_to_wide(byte_li, &mut wide);
    use std::os::windows::ffi::OsStringExt;
    PathBuf::from(OsString::from_wide(&wide))
  }
  #[cfg(not(any(unix, windows)))]
  {
    PathBuf::from(String::from_utf8_lossy(byte_li).into_owned())
  }
}

impl AsRef<[u8]> for PathOwned {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

/// Conversion into a borrowed [`PathView`].
///
/// A caller passes any accepted representation to a contract method that takes
/// `impl IntoPathView<'a>`; the Unix standard types convert without copying.
pub trait IntoPathView<'a> {
  /// Borrows the value as a byte path.
  fn into_path_view(self) -> PathView<'a>;
}

impl<'a> IntoPathView<'a> for PathView<'a> {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    self
  }
}

impl<'a> IntoPathView<'a> for &'a PathOwned {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    self.as_view()
  }
}

impl<'a> IntoPathView<'a> for &'a [u8] {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    PathView(self)
  }
}

impl<'a> IntoPathView<'a> for &'a str {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    PathView(self.as_bytes())
  }
}

#[cfg(all(feature = "std", unix))]
impl<'a> IntoPathView<'a> for &'a Path {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    use std::os::unix::ffi::OsStrExt;
    PathView(self.as_os_str().as_bytes())
  }
}

#[cfg(all(feature = "std", not(unix)))]
impl<'a> IntoPathView<'a> for &'a Path {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    PathView(self.as_os_str().as_encoded_bytes())
  }
}

#[cfg(feature = "std")]
impl<'a> IntoPathView<'a> for &'a PathBuf {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    self.as_path().into_path_view()
  }
}

#[cfg(all(feature = "std", unix))]
impl<'a> IntoPathView<'a> for &'a OsStr {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    use std::os::unix::ffi::OsStrExt;
    PathView(self.as_bytes())
  }
}

#[cfg(all(feature = "std", not(unix)))]
impl<'a> IntoPathView<'a> for &'a OsStr {
  #[inline]
  fn into_path_view(self) -> PathView<'a> {
    PathView(self.as_encoded_bytes())
  }
}

#[cfg(feature = "std")]
impl From<&Path> for PathOwned {
  #[inline]
  fn from(path: &Path) -> Self {
    path.into_path_view().to_owned_path()
  }
}

#[cfg(feature = "std")]
impl From<&OsStr> for PathOwned {
  #[inline]
  fn from(name: &OsStr) -> Self {
    name.into_path_view().to_owned_path()
  }
}

/// A path cannot be represented without loss in the requested form.
#[cfg(all(feature = "std", not(unix)))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PathConvError;

#[cfg(all(feature = "std", not(unix)))]
impl Display for PathConvError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("path is not valid UTF-8")
  }
}

#[cfg(all(feature = "std", not(unix)))]
impl Error for PathConvError {}

/// Compares a standard path with a byte path by representation in both
/// directions.
#[cfg(feature = "std")]
macro_rules! impl_path_eq {
  ($std:ty, $byte:ty) => {
    impl PartialEq<$byte> for $std {
      #[inline]
      fn eq(&self, other: &$byte) -> bool {
        self.as_os_str().as_encoded_bytes() == other.as_bytes()
      }
    }

    impl PartialEq<$std> for $byte {
      #[inline]
      fn eq(&self, other: &$std) -> bool {
        self.as_bytes() == other.as_os_str().as_encoded_bytes()
      }
    }
  };
}

#[cfg(feature = "std")]
impl_path_eq!(Path, PathView<'_>);
#[cfg(feature = "std")]
impl_path_eq!(Path, PathOwned);
#[cfg(feature = "std")]
impl_path_eq!(PathBuf, PathView<'_>);
#[cfg(feature = "std")]
impl_path_eq!(PathBuf, PathOwned);

/// Every Unix path is a valid byte string, so the conversion cannot fail and
/// the blanket `TryFrom` built on `From` reports `Infallible`.
#[cfg(all(feature = "std", unix))]
impl<'a> From<&'a Path> for PathView<'a> {
  #[inline]
  fn from(path: &'a Path) -> Self {
    path.into_path_view()
  }
}

/// Fallible conversion that rejects a path a Unicode string cannot hold.
///
/// On Windows the path is accepted only when it is valid UTF-8; a lone
/// surrogate yields [`PathConvError`] instead of being silently replaced.
#[cfg(all(feature = "std", not(unix)))]
impl<'a> TryFrom<&'a Path> for PathView<'a> {
  type Error = PathConvError;

  #[inline]
  fn try_from(path: &'a Path) -> Result<Self, Self::Error> {
    let view = path.into_path_view();
    match view.to_str() {
      Some(_) => Ok(view),
      None => Err(PathConvError),
    }
  }
}
