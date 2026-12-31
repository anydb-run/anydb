#![cfg(all(target_os = "windows", feature = "udp"))]

//! Windows UDP primitives on top of overlapped Winsock.
//!
//! Two paths serve the same datagram handles. The asynchronous path submits one
//! `WSARecvFrom` / `WSASendTo` (or `WSARecvMsg` / `WSASendMsg` when ancillary
//! data is needed) that overlays the loop's slot table and parks the task until
//! the completion port reports it. The non-blocking path issues one `recvfrom`,
//! `sendto` or `WSARecvMsg` call and returns at once, so a reactor can drain a
//! burst without paying a wake-up per datagram.
//!
//! Windows 10 and 11 carry the two offloads of the portable contract under the
//! `IPPROTO_UDP` socket options: `UDP_SEND_MSG_SIZE` (USO, the send-side segment
//! size) and `UDP_RECV_MAX_COALESCED_SIZE` (URO, receive-side coalescing). The
//! kernel reports a coalesced segment size through `UDP_COALESCED_INFO` and the
//! traffic-class byte through `IP_TOS` or `IPV6_TCLASS`, both inside the
//! `WSAMSG` control buffer. A socket whose provider rejects an offload quietly
//! keeps working, because every such send falls back to one datagram per
//! segment through the plain `WSASendTo` path.
//!
//! Ancillary data is decoded by a bounds-checked walk instead of the C macros:
//! a short or corrupt control buffer ends the walk without ever reading outside
//! the bytes the kernel filled.

mod batch;
mod cmsg;
mod driver;
mod offload;
mod ov;
