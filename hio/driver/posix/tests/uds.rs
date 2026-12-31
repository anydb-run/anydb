#![cfg(all(unix, feature = "uds"))]
#![cfg(not(miri))]

//! Encoding tests of the shared Unix-domain address.

use std::{
  ffi::OsStr,
  mem::{offset_of, size_of},
  os::unix::ffi::OsStrExt,
  path::Path,
};

use hio_posix::uds::SockAddrUn;
use hio_trait::IoResult;
use libc::sockaddr_un;

/// Byte offset of `sun_path` inside `sockaddr_un`.
const SUN_PATH_OFF: usize = offset_of!(sockaddr_un, sun_path);
/// Bytes the kernel accepts for one encoded path.
const SUN_PATH_LEN: usize = size_of::<sockaddr_un>() - SUN_PATH_OFF;

/// Encodes one path from raw bytes.
fn encode(raw: &[u8]) -> IoResult<SockAddrUn> {
  SockAddrUn::from_path(Path::new(OsStr::from_bytes(raw)))
}

#[test]
fn filesystem_path_needs_a_terminator() {
  let sa = encode(b"/tmp/hio.sock").expect("encode a filesystem path");
  assert!(!sa.is_abstract());
  assert_eq!(sa.addr_len() as usize, SUN_PATH_OFF + 13 + 1);
  assert!(encode(b"/tmp/a\0b").is_err(), "interior NUL accepted");
  assert!(encode(&[b'a'; SUN_PATH_LEN]).is_err(), "long path accepted");
}

#[test]
fn abstract_name_keeps_every_byte() {
  #[cfg(target_os = "linux")]
  {
    let sa = encode(b"\0a\0b").expect("encode an abstract name");
    assert!(sa.is_abstract());
    assert_eq!(sa.addr_len() as usize, SUN_PATH_OFF + 4);
    assert!(encode(b"\0").is_err(), "empty abstract name accepted");
  }
  #[cfg(target_os = "macos")]
  assert!(
    encode(b"\0a\0b").is_err(),
    "macOS has no abstract namespace"
  );
}
