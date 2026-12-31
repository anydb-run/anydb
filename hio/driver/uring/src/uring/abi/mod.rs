#![cfg(target_os = "linux")]

//! Raw Linux `io_uring` ABI: kernel structures, constants and syscall wrappers.
//!
//! Every structure mirrors the kernel UAPI byte for byte and is pinned with a
//! compile-time size, alignment and offset check. The wrappers go straight to
//! `libc::syscall`, so no user-space ring library sits between this backend and
//! the kernel.

#[cfg(any(feature = "tcp", feature = "uds"))]
use libc::{sockaddr, socklen_t};

/// Opcodes and probe values this backend and its integration tests refer to.
///
/// The module is re-exported at the crate root, so a test or a higher layer can
/// name an operation instead of a bare kernel number.
pub mod op_code;

mod const_def;
mod msg;
mod ring;
mod sqe;
#[cfg(feature = "fs")]
mod statx;
mod sys;

pub(crate) use const_def::*;
pub(crate) use msg::*;
pub(crate) use ring::*;
#[cfg(all(feature = "fs", feature = "tcp"))]
pub(crate) use sqe::SpliceSpec;
#[cfg(feature = "fs")]
pub(crate) use statx::*;
pub(crate) use sys::*;
