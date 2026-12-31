//! Initial hello encoding/decoding and connection ID generation.

use hio_quic_core::{
  dcid::{DCID_LEN, DCID_TAG, Dcid, DcidRoute, SUFFIX_LEN},
  transport::TransportParam,
};

use super::PlainCfg;

/// Minimal 1-byte marker sent in an Initial handshake packet.
pub(crate) const HELLO_MAGIC: u8 = 0x50;
/// Legacy role-unspecified hello format version carrying transport parameters.
pub(crate) const HELLO_VER_PARAMS: u8 = 1;
/// Hello format version carrying client-originated transport parameters.
pub(crate) const HELLO_VER_CLIENT: u8 = 2;
/// Hello format version carrying server-originated transport parameters.
pub(crate) const HELLO_VER_SERVER: u8 = 3;

/// Encodes an Initial hello payload carrying local transport parameters and sender role.
pub(crate) fn encode_hello(cfg: &PlainCfg, is_server: bool) -> Vec<u8> {
  let params = cfg.transport_params().encode();
  let mut out = Vec::with_capacity(4 + params.len());
  out.push(HELLO_MAGIC);
  out.push(if is_server {
    HELLO_VER_SERVER
  } else {
    HELLO_VER_CLIENT
  });
  out.extend_from_slice(&(params.len() as u16).to_le_bytes());
  out.extend_from_slice(&params);
  out
}

/// Decodes peer transport parameters and optional sender role (`Some(is_server)`)
/// from an Initial hello payload.
pub(crate) fn decode_hello(plain: &[u8]) -> Option<(TransportParam, Option<bool>)> {
  if plain.first().copied() != Some(HELLO_MAGIC) || plain.len() < 4 {
    return None;
  }
  let sender_is_server = match plain[1] {
    HELLO_VER_PARAMS => None,
    HELLO_VER_CLIENT => Some(false),
    HELLO_VER_SERVER => Some(true),
    _ => return None,
  };
  let len = u16::from_le_bytes([plain[2], plain[3]]) as usize;
  let body = plain.get(4..4 + len)?;
  let params = TransportParam::decode(body).ok()?;
  Some((params, sender_is_server))
}

/// Generates a fresh server DCID embedding `route`.
pub(crate) fn fresh_routed_dcid(route: DcidRoute) -> [u8; DCID_LEN] {
  let mut suffix = [0_u8; SUFFIX_LEN];
  fastrand::fill(&mut suffix);
  Dcid::from_suffix(route, suffix).encode()
}

/// Generates a fresh client DCID guaranteed not to collide with routed DCID tag.
pub(crate) fn fresh_client_dcid() -> [u8; DCID_LEN] {
  let mut out = [0_u8; DCID_LEN];
  fastrand::fill(&mut out);
  if out[0] == DCID_TAG {
    out[0] ^= 0x80;
  }
  out
}
