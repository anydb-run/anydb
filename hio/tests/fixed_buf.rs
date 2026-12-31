//! Fixed-buffer acceleration of ordinary file reads over the Linux backend.
//!
//! The test registers one aligned arena, then issues a normal `read_at` into a
//! buffer inside that registration. It checks the bytes against the source file,
//! so the fixed path and the fallback path both have to agree. The readiness
//! backend reports the capability as absent and skips.

#![cfg(all(target_os = "linux", feature = "fs"))]

use std::{
  fs as std_fs,
  io::{self, Write},
};

use hio::{
  Runtime,
  buf::AlignedBuf,
  fs::{self, IoSliceRaw},
};
use hio_test_support::tmp_path;

/// Bytes read by the fixed transfer.
const LEN: usize = 8192;

#[test]
fn ordinary_read_uses_registered_buffer() {
  let rt = match Runtime::new() {
    Ok(rt) => rt,
    Err(err) => {
      let _ = writeln!(io::stderr(), "skip fixed buffer test: {err}");
      return;
    }
  };
  if !rt.block_on(async { fs::fixed_buf() }) {
    let _ = writeln!(
      io::stderr(),
      "skip fixed buffer test: backend does not pin buffers"
    );
    return;
  }
  let path = tmp_path("read");
  let src: Vec<u8> = (0..LEN).map(|i| (i % 251) as u8).collect();
  std_fs::write(&path, &src).expect("seed file");
  let mut buf = AlignedBuf::with_cap(LEN);
  let raw = IoSliceRaw {
    ptr: buf.as_mut_ptr().cast_const(),
    len: LEN,
  };

  let out = rt.block_on(async {
    let file = fs::open_opt()
      .read(true)
      .open(&path)
      .await
      .expect("open source");
    // SAFETY: `buf` stays allocated and untouched until the registration is
    // removed below.
    unsafe { fs::register_buf_li(&[raw]) }.expect("register arena");
    let (res, buf) = file.read_at(buf, 0).await;
    res.expect("fixed read");
    // SAFETY: no transfer is in flight after `read_at` resolved.
    unsafe { fs::unregister_buf_li() }.expect("unregister arena");
    file.close().await.expect("close source");
    buf
  });

  assert_eq!(out.as_slice(), &src);
  let _ = std_fs::remove_file(&path);
}

#[test]
fn ordinary_write_uses_registered_buffer() {
  let rt = match Runtime::new() {
    Ok(rt) => rt,
    Err(err) => {
      let _ = writeln!(io::stderr(), "skip fixed buffer test: {err}");
      return;
    }
  };
  if !rt.block_on(async { fs::fixed_buf() }) {
    let _ = writeln!(
      io::stderr(),
      "skip fixed buffer test: backend does not pin buffers"
    );
    return;
  }
  let path = tmp_path("write");
  let src: Vec<u8> = (0..LEN).map(|i| (i % 241) as u8).collect();
  let mut buf = AlignedBuf::from_slice(&src);
  let raw = IoSliceRaw {
    ptr: buf.as_mut_ptr().cast_const(),
    len: LEN,
  };

  rt.block_on(async {
    let file = fs::open_opt()
      .write(true)
      .create(true)
      .truncate(true)
      .open(&path)
      .await
      .expect("create target");
    // SAFETY: `buf` stays allocated and untouched until the registration is
    // removed below.
    unsafe { fs::register_buf_li(&[raw]) }.expect("register arena");
    let (res, _buf) = file.write_at(buf, 0).await;
    res.expect("fixed write");
    // SAFETY: no transfer is in flight after `write_at` resolved.
    unsafe { fs::unregister_buf_li() }.expect("unregister arena");
    file.close().await.expect("close target");
  });

  assert_eq!(std_fs::read(&path).expect("read back"), src);
  let _ = std_fs::remove_file(&path);
}
