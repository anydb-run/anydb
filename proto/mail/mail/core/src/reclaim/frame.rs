//! `AnyFrame v1` and strict `icode::decode_exact` codecs for persisted mail recovery and event payloads.

use anyframe::{
  ChecksumAlg, CompAlg, EncAlg, FrameSpec, INCOMPAT_CANONICAL_STRICT, decode_frame, encode_frame,
};

use super::{MAIL_EVENT_PAYLOAD_MAGIC, MAIL_EVENT_PAYLOAD_VERSION, MailEventPayload};
use crate::{
  error::{Error, Result},
  model::ObjBlobRef,
};

pub(crate) const MAIL_RECLAIM_ENTRY_MAGIC: [u8; 4] = *b"MLRC";
const MAIL_RECLAIM_ENTRY_VERSION: u16 = 1;
const MAX_MAIL_RECLAIM_ENTRY_BYTES: usize = 4 * 1024 * 1024;
const MAX_MAIL_EVENT_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct MailObjReclaimEntry {
  pub(crate) kind: u8,
  pub(crate) body_kind: u8,
  pub(crate) tenant_id: u64,
  pub(crate) account_id: u64,
  pub(crate) message_id: u64,
  pub(crate) attachment_cnt: u16,
  pub(crate) part_idx_li: Vec<u16>,
  pub(crate) raw_pending: bool,
  pub(crate) created_ms: u64,
  pub(crate) publish_token: u64,
  pub(crate) lease_until_ms: u64,
}

impl MailObjReclaimEntry {
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    let body = icode::encode(self);
    let spec = FrameSpec {
      magic: MAIL_RECLAIM_ENTRY_MAGIC,
      format_ver: MAIL_RECLAIM_ENTRY_VERSION,
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg: CompAlg::Raw,
      enc_alg: EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: 0,
      incompat_flags: INCOMPAT_CANONICAL_STRICT,
    };
    encode_frame(spec, &body).map_err(|_| Error::InvalidRow("mail reclaim entry encode"))
  }

  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let frame = decode_frame(
      raw,
      Some(MAIL_RECLAIM_ENTRY_MAGIC),
      INCOMPAT_CANONICAL_STRICT,
      MAX_MAIL_RECLAIM_ENTRY_BYTES,
    )
    .map_err(|_| Error::InvalidRow("mail reclaim entry frame decode"))?;
    if frame.hdr.format_ver != MAIL_RECLAIM_ENTRY_VERSION {
      return Err(Error::InvalidRow("unsupported mail reclaim entry version"));
    }
    icode::decode_exact(frame.payload).map_err(|_| Error::InvalidRow("mail reclaim entry decode"))
  }
}

impl MailEventPayload {
  /// Encodes this event payload inside a 24-byte `AnyFrame v1` envelope (`MLEP`, v1).
  pub fn encode(&self) -> Result<Vec<u8>> {
    let body = icode::encode(self);
    let spec = FrameSpec {
      magic: MAIL_EVENT_PAYLOAD_MAGIC,
      format_ver: u16::from(MAIL_EVENT_PAYLOAD_VERSION),
      checksum_alg: ChecksumAlg::Crc32c,
      comp_alg: CompAlg::Raw,
      enc_alg: EncAlg::None,
      ext_hdr_words: 0,
      compat_flags: 0,
      incompat_flags: INCOMPAT_CANONICAL_STRICT,
    };
    encode_frame(spec, &body).map_err(|_| Error::InvalidRow("mail event payload encode"))
  }

  /// Decodes one `AnyFrame v1`-wrapped [`MailEventPayload`], rejecting corrupt headers,
  /// unknown incompatible bits, version mismatches, or truncated/trailing `icode` bytes.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let frame = decode_frame(
      raw,
      Some(MAIL_EVENT_PAYLOAD_MAGIC),
      INCOMPAT_CANONICAL_STRICT,
      MAX_MAIL_EVENT_PAYLOAD_BYTES,
    )
    .map_err(|_| Error::InvalidRow("invalid mail event payload frame"))?;
    if frame.hdr.format_ver != u16::from(MAIL_EVENT_PAYLOAD_VERSION) {
      return Err(Error::InvalidRow("unsupported mail event payload version"));
    }
    let payload: Self = icode::decode_exact(frame.payload)
      .map_err(|_| Error::InvalidRow("corrupt mail event payload"))?;
    let _: &ObjBlobRef = &payload.raw_blob_ref;
    Ok(payload)
  }
}
