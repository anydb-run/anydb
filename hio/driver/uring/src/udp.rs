#![cfg(all(target_os = "linux", feature = "udp"))]

//! Linux `io_uring` UDP primitives.
//!
//! Two paths serve the same socket handles. The asynchronous path submits one
//! `IORING_OP_RECVMSG` or `IORING_OP_SENDMSG` entry and parks the task until the
//! kernel finishes, which keeps every buffer alive through its owner token. The
//! non-blocking path issues one `recvfrom`, `sendto`, `recvmmsg`, `sendmmsg` or
//! `sendmsg` call and returns at once, so a reactor can drain a burst without
//! paying a wake-up per datagram.
//!
//! Both paths share the ancillary decoding: receive-side coalescing reports the
//! segment size through `SOL_UDP`/`UDP_GRO`, and the traffic-class byte arrives
//! through `IP_TOS` or `IPV6_TCLASS`. Sends coalesce through
//! `SOL_UDP`/`UDP_SEGMENT`, and a socket whose kernel rejects that offload latches
//! it off for good so later sends fall back to one datagram per segment.
//!
//! A managed receive adds a third shape on top of the asynchronous one: the
//! socket keeps one multishot `recvmsg` entry armed, the kernel selects blocks from
//! the managed pool's provided buffer ring, and every completion is parsed
//! into a pooled payload with its source address and ancillary metadata. A
//! kernel that rejects the form retires it for the whole loop, and every managed
//! receive then runs the single-shot `recvmsg` entry instead. That managed
//! shape lives in a focused submodule beside this file.

#[cfg(all(feature = "udp", feature = "tcp"))]
use std::{
  cell::RefCell,
  collections::VecDeque,
  io,
  mem::{size_of, take, zeroed},
  ptr::null_mut,
  rc::Rc,
  task::Waker,
};
use std::{
  mem::{MaybeUninit, align_of},
  net::{Ipv4Addr, SocketAddr, SocketAddrV4},
  slice::from_raw_parts_mut,
};

use hio_posix::net_ext::CTRL_WORD_CNT;
#[cfg(all(feature = "udp", feature = "tcp"))]
use hio_slab::ReadyKey;
use hio_trait::UdpPktMeta;

#[cfg(all(feature = "udp", feature = "tcp"))]
use crate::{
  bufring::PbufRing,
  uring::{DriverInner, MULTI_READY_MAX, abi::IoUringRecvmsgOut},
  waiter::release_parked,
  wake::UDATA_RECVMSG_BASE,
};
#[cfg(feature = "tcp")]
use crate::{
  net::{SharedFd, UringBufPool, UringManagedBuf, UringSock},
  uring::{UringDriver, abi::Sqe},
};

#[cfg(feature = "tcp")]
pub(crate) mod recvmsg;
#[cfg(feature = "tcp")]
use self::recvmsg::udp_recvmsg_managed;

/// Largest number of segments one coalesced send may carry.
///
/// Linux caps one `sendmsg` at `UDP_MAX_SEGMENTS` (64) segments, so this bounds
/// a send window rather than the payload size of one segment.
const GSO_MAX_SEG_CNT: usize = 64;

const _: () = assert!(align_of::<[u64; CTRL_WORD_CNT]>() >= align_of::<libc::cmsghdr>());

/// Borrows the initialized prefix of an uninitialized stack buffer.
///
/// # Safety
///
/// The first `len` slots of `buf` must have been written.
unsafe fn init_prefix<T>(buf: &mut [MaybeUninit<T>], len: usize) -> &mut [T] {
  // SAFETY: forwarded from this function's contract; only initialized slots are
  // exposed through the returned slice.
  unsafe { from_raw_parts_mut(buf.as_mut_ptr().cast::<T>(), len) }
}

/// Metadata of a batch slot the kernel did not fill.
const META_ZERO: UdpPktMeta = UdpPktMeta {
  addr: SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
  len: 0,
  gso_seg: 0,
  ecn: 0,
  truncated: false,
};

mod batch;
mod driver;
mod guard;
mod op;
