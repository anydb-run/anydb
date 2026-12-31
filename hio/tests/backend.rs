//! Portable backend selection through the `hio` facade builder and query.
//!
//! The operating-system loops cannot run under Miri; `runtime.rs` covers the
//! rest of [`hio::RuntimeBuilder`] against the host's default loop.

#![cfg(not(miri))]

use std::io::ErrorKind;

use hio::{Backend, RuntimeBuilder};

/// Asserts a request for `backend` is rejected as unsupported on this host.
fn assert_unsupported(backend: Backend) {
  match RuntimeBuilder::new().backend(backend).build() {
    Ok(rt) => panic!("{backend:?} built as {:?}", rt.backend()),
    Err(err) => assert_eq!(err.kind(), ErrorKind::Unsupported, "{backend:?}"),
  }
}

#[test]
fn auto_builds_a_native_backend() {
  let rt = RuntimeBuilder::new()
    .backend(Backend::Auto)
    .build()
    .expect("auto runtime");
  let backend = rt.backend();
  #[cfg(target_os = "linux")]
  assert!(
    matches!(backend, Backend::IoUring | Backend::Epoll),
    "{backend:?}"
  );
  #[cfg(target_os = "macos")]
  assert_eq!(backend, Backend::Kqueue);
  #[cfg(target_os = "windows")]
  assert_eq!(backend, Backend::Iocp);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_reports_epoll_and_rejects_foreign_backend() {
  let rt = RuntimeBuilder::new()
    .backend(Backend::Epoll)
    .build()
    .expect("epoll runtime");
  assert_eq!(rt.backend(), Backend::Epoll);
  assert_unsupported(Backend::Kqueue);
  assert_unsupported(Backend::Iocp);
}

#[cfg(target_os = "linux")]
#[test]
fn linux_forced_uring_either_drives_uring_or_surfaces_kernel_error() {
  // A kernel without `io_uring` reports its own error instead of building, so
  // only the round trip of a successful build is asserted.
  if let Ok(rt) = RuntimeBuilder::new().backend(Backend::IoUring).build() {
    assert_eq!(rt.backend(), Backend::IoUring);
  }
}

#[cfg(target_os = "macos")]
#[test]
fn macos_reports_kqueue_and_rejects_foreign_backend() {
  let rt = RuntimeBuilder::new()
    .backend(Backend::Kqueue)
    .build()
    .expect("kqueue runtime");
  assert_eq!(rt.backend(), Backend::Kqueue);
  assert_unsupported(Backend::IoUring);
  assert_unsupported(Backend::Epoll);
  assert_unsupported(Backend::Iocp);
}

#[cfg(target_os = "windows")]
#[test]
fn windows_reports_iocp_and_rejects_foreign_backend() {
  let rt = RuntimeBuilder::new()
    .backend(Backend::Iocp)
    .build()
    .expect("iocp runtime");
  assert_eq!(rt.backend(), Backend::Iocp);
  assert_unsupported(Backend::IoUring);
  assert_unsupported(Backend::Epoll);
  assert_unsupported(Backend::Kqueue);
}
