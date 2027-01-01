#![cfg(all(target_os = "windows", feature = "net"))]

//! Windows socket handles, Winsock extension cache and managed buffers.
//!
//! Winsock is process wide, so initialization happens once behind a
//! [`OnceLock`]: `WSAStartup` runs on the first socket and the probe for
//! `XP1_IFS_HANDLES` records which address families accept a kernel handle that
//! can join a completion port. An IFS handle is what makes
//! `FILE_SKIP_COMPLETION_PORT_ON_SUCCESS` meaningful: an operation that
//! finishes inline then never enqueues a completion, and the driver can reap it
//! right away.
//!
//! The extension entry points (`AcceptEx`, `GetAcceptExSockaddrs`, `ConnectEx`,
//! `TransmitFile`, `WSARecvMsg` and `WSASendMsg`) are not linkable symbols: every
//! one of them is looked up through `WSAIoctl` on a live socket. [`WsaExtCache`]
//! performs each lookup at most once per `(family, extension)` pair and
//! remembers a failed lookup, so a steady-state connection costs no ioctl at
//! all.
//!
//! Every socket is opened overlapped and non-blocking. A handle is adopted by
//! one loop through `CreateIoCompletionPort`, and a close cancels its pending
//! operations before the descriptor is released, so a completion that is still
//! in flight can never reach a freed handle.
//!
//! The protocol slices share one set of stream primitives here: the listen,
//! shutdown, receive, send and context-update steps are identical for a remote
//! stream and a local one, so they live beside the handle instead of being
//! copied into each protocol module. A datagram handle additionally receives the
//! Windows-only reset and type-of-service configuration here, so every socket the
//! driver adopts obeys the same rules whoever opened it.

mod accept;
mod addr;
mod buf;
mod driver;
mod err;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
mod ext;
mod opt;
mod ov;
#[cfg(any(feature = "tcp", feature = "uds"))]
mod probe;
mod sock;
mod wsa;

#[cfg(any(feature = "tcp", feature = "uds"))]
#[cfg(feature = "tcp")]
pub(crate) use accept::ADDR_PER_SIDE;
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use accept::accept_overlapped;
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use accept::{ConnectParam, connect_overlapped_addr};
pub(crate) use addr::SockAddrBuf;
pub use buf::{WinBufPool, WinManagedBuf};
#[cfg(feature = "udp")]
pub(crate) use err::dgram_truncated;
#[cfg(feature = "udp")]
pub(crate) use err::recv_outcome;
#[cfg(any(feature = "tcp", feature = "udp"))]
pub(crate) use err::sock_name;
pub(crate) use err::{normalize_sock_err, sock_target, trunc_err, trunc_len, wsa_last_error};
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
pub(crate) use ext::WsaExtCache;
#[cfg(feature = "udp")]
pub(crate) use ext::{WsaRecvMsgFn, WsaSendMsgFn, ext_unsupported_err};
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use opt::set_nonblocking;
pub(crate) use opt::set_sock_opt_int;
#[cfg(all(feature = "fs", feature = "tcp"))]
pub(crate) use ov::await_sock_ov;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
pub(crate) use ov::bind_addr;
#[cfg(any(feature = "udp", feature = "uds"))]
pub(crate) use ov::connect_addr;
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use ov::submit_zero_recv;
pub(crate) use ov::{await_sock_call, recv_flag_ptr, sock_outcome};
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use ov::{
  sock_outcome_bool, stream_listen, stream_recv, stream_send, stream_shutdown,
  update_accept_context, update_connect_context,
};
#[cfg(any(feature = "tcp", feature = "uds"))]
pub use probe::ZeroRecvProbe;
pub use sock::{UnboundSock, WinSock};
#[cfg(feature = "tcp")]
pub(crate) use wsa::family_of;
#[cfg(feature = "uds")]
pub(crate) use wsa::is_ifs_unix;
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use wsa::open_raw_socket;
