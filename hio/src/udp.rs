//! UDP socket and batch datagram layer bound to the active platform driver.

pub use hio_trait::{IoSliceMutRaw, UdpBatchMut, UdpPktMeta};
pub use hio_udp::{BATCH_CAP, Result, SegSize, UdpError, UdpRecvBatch, UdpSendBatch};

use crate::rt::PlatDriver;

/// Platform-specialized UDP socket.
pub type UdpSock = hio_udp::UdpSock<PlatDriver>;

/// Platform-specialized connected UDP socket.
pub type ConnectedUdp = hio_udp::ConnectedUdp<PlatDriver>;
