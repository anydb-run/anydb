//! PostgreSQL v3 startup packet constants shared by the transport layers.

use crate::cfg::{LEN_FIELD_LEN, STARTUP_HEAD_LEN};

/// PostgreSQL `SSLRequest` code.
pub(crate) const SSL_REQUEST_CODE: u32 = 0x04D2_162F;
/// PostgreSQL `GSSENCRequest` code.
pub(crate) const GSSENC_REQUEST_CODE: u32 = 0x04D2_1630;
/// PostgreSQL `CancelRequest` code.
pub(crate) const CANCEL_REQUEST_CODE: u32 = 0x04D2_162E;
/// Major version and base code of a `StartupMessage`.
pub(crate) const STARTUP_CODE: u32 = 0x0003_0000;
/// Length of a negotiation request, which carries no payload.
pub(crate) const NEGOTIATION_LEN: u32 = (LEN_FIELD_LEN * 2) as u32;
/// Bytes of the pid field in a `CancelRequest` body.
pub(crate) const CANCEL_PID_LEN: usize = 4;
/// Smallest `CancelRequest` length field: header, pid and a four-byte secret.
pub(crate) const MIN_CANCEL_LEN: u32 = 16;
/// Largest `CancelRequest` length field: header, pid and a 256-byte secret.
pub(crate) const MAX_CANCEL_LEN: u32 = 268;
/// First byte of a TLS ClientHello record, used by direct TLS negotiation.
pub(crate) const TLS_HANDSHAKE_BYTE: u8 = 0x16;
/// Accepted negotiation hand-offs before the peer is rejected.
pub(crate) const MAX_NEGOTIATION_STEP: usize = 4;
/// Single-byte reply that accepts the TLS upgrade.
pub(crate) const TLS_ACCEPT: u8 = b'S';
/// Single-byte reply that declines the TLS upgrade.
pub(crate) const TLS_REJECT: u8 = b'N';

/// Splits the length and code of a startup prefix.
#[inline]
pub(crate) fn split_head(head: [u8; STARTUP_HEAD_LEN]) -> (u32, u32) {
  let [l0, l1, l2, l3, c0, c1, c2, c3] = head;
  (
    u32::from_be_bytes([l0, l1, l2, l3]),
    u32::from_be_bytes([c0, c1, c2, c3]),
  )
}
