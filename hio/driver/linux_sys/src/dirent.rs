#![cfg(all(target_os = "linux", any(feature = "fs", feature = "proc")))]

//! `linux_dirent64` record decoding shared by the bulk scanner and the
//! `close_range` fallback walk.
//!
//! Both readers consume the same kernel layout: a fixed header of `d_ino`,
//! `d_off`, `d_reclen` and `d_type` followed by a NUL-terminated `d_name`
//! padded to the record length. Decoding it once keeps the bounds checks and
//! the native-endian reads in a single place.

#[cfg(feature = "fs")]
use core::ffi::CStr;
use core::mem::size_of;

/// Bytes of the leading `d_ino` field.
const INO_BYTE: usize = size_of::<u64>();
/// Offset of the `d_reclen` field.
const RECLEN_OFF: usize = INO_BYTE + size_of::<i64>();
/// Bytes of the `d_reclen` field.
const RECLEN_BYTE: usize = size_of::<u16>();
/// Offset of the `d_type` field.
const D_TYPE_OFF: usize = RECLEN_OFF + RECLEN_BYTE;
/// Fixed part of one `linux_dirent64` record up to the first `d_name` byte.
pub(crate) const DIRENT_MIN: usize = D_TYPE_OFF + 1;

/// One decoded directory record borrowed from a `getdents64` batch.
pub(crate) struct DirEnt<'a> {
  /// Inode number carried by the record.
  #[cfg(feature = "fs")]
  pub ino: u64,
  /// Raw `d_type` byte.
  #[cfg(feature = "fs")]
  pub d_type: u8,
  /// Name bytes up to the terminating NUL.
  pub name: &'a [u8],
  /// The same name as a NUL-terminated C string.
  #[cfg(feature = "fs")]
  pub cname: &'a CStr,
}

/// Decodes the record starting at `off`, returning it with the next offset.
///
/// A record shorter than the fixed header, reaching past the batch, or missing
/// the `d_name` NUL is rejected as a corrupted batch.
pub(crate) fn decode(buf: &[u8], off: usize) -> Option<(DirEnt<'_>, usize)> {
  let rec = buf.get(off..)?;
  #[cfg(feature = "fs")]
  let ino = u64::from_ne_bytes(rec.get(..INO_BYTE)?.try_into().ok()?);
  let reclen = usize::from(u16::from_ne_bytes(
    rec.get(RECLEN_OFF..D_TYPE_OFF)?.try_into().ok()?,
  ));
  #[cfg(feature = "fs")]
  let d_type = *rec.get(D_TYPE_OFF)?;
  if reclen < DIRENT_MIN || off + reclen > buf.len() {
    return None;
  }
  let field = &buf[off + DIRENT_MIN..off + reclen];
  let nul = field.iter().position(|&byte| byte == 0)?;
  #[cfg(feature = "fs")]
  let cname = CStr::from_bytes_with_nul(&field[..=nul]).ok()?;
  Some((
    DirEnt {
      #[cfg(feature = "fs")]
      ino,
      #[cfg(feature = "fs")]
      d_type,
      name: &field[..nul],
      #[cfg(feature = "fs")]
      cname,
    },
    off + reclen,
  ))
}
