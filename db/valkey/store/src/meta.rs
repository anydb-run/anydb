//! Versioned container metadata carried in one framed value.
//!
//! The fixed header stays compact so an inline container costs a single `Get`.
//! A larger container points at its external rows through `ext_header`, which
//! keeps future encoding extensions out of the hot fields.

use anydb_fory::{Frame, FrameBody};

use crate::{
  Error, Result,
  bitmap::BITMAP_ENC_EXTERNAL,
  hash::HASH_ENC_EXTERNAL,
  hll::HLL_ENC_DENSE,
  json::JSON_ENC_CHUNKED,
  key::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, ValkeyType},
  set::SET_ENC_EXTERNAL,
  zset::ZSET_ENC_EXTERNAL,
};

/// Bit marking an adaptive BCT materialized on this container.
pub const BCT_ENABLED_FLAG: u8 = 0x80;
/// Mask selecting the container-specific encoding tag.
pub const ENCODING_MASK: u8 = 0x7F;
/// Encoding tag of an inline string.
pub(crate) const STRING_ENC_INLINE: u8 = 0;
/// Encoding tag of a chunked string.
pub(crate) const STRING_ENC_CHUNKED: u8 = 1;

const TYPE_OFF: usize = 0;
const VERSION_OFF: usize = 1;
const EXPIRE_OFF: usize = 9;
const ENCODING_OFF: usize = 17;
const LEN_MODE_OFF: usize = 18;
const EXACT_LEN_OFF: usize = 19;
const HEADER_LEN: usize = 27;

/// Metadata row of one Valkey container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyMeta {
  /// Container kind.
  pub kind: ValkeyType,
  /// Monotonic container version assigned on creation or promotion.
  pub version: u64,
  /// Expiry deadline in Unix milliseconds; zero means persistent.
  pub expire_at_ms: u64,
  /// Container-specific encoding tag; bit 7 is the BCT-enabled flag.
  pub encoding: u8,
  /// Length representation tag for very large containers.
  pub len_mode: u8,
  /// Exact element count, or `-1` when the length is sharded.
  pub exact_len: i64,
  /// Encoding extension bytes.
  pub ext_header: Vec<u8>,
}

impl ValkeyMeta {
  /// Builds an empty persistent metadata row.
  #[inline]
  #[must_use]
  pub const fn new(kind: ValkeyType, version: u64) -> Self {
    Self {
      kind,
      version,
      expire_at_ms: 0,
      encoding: 0,
      len_mode: 0,
      exact_len: 0,
      ext_header: Vec::new(),
    }
  }

  /// Attaches encoding extension bytes.
  #[inline]
  #[must_use]
  pub fn with_ext_header(mut self, ext_header: Vec<u8>) -> Self {
    self.ext_header = ext_header;
    self
  }

  /// Container-specific encoding tag without the BCT flag.
  #[inline]
  #[must_use]
  pub const fn encoding_tag(&self) -> u8 {
    self.encoding & ENCODING_MASK
  }

  /// Whether an adaptive bucket count tree is materialized.
  #[inline]
  #[must_use]
  pub const fn bct_enabled(&self) -> bool {
    self.encoding & BCT_ENABLED_FLAG != 0
  }

  /// Enables or disables the adaptive bucket count tree.
  #[inline]
  pub fn set_bct_enabled(&mut self, enabled: bool) {
    if enabled {
      self.encoding |= BCT_ENABLED_FLAG;
    } else {
      self.encoding &= !BCT_ENABLED_FLAG;
    }
  }

  /// Returns this metadata with the BCT flag set or cleared.
  #[inline]
  #[must_use]
  pub fn with_bct_enabled(mut self, enabled: bool) -> Self {
    self.set_bct_enabled(enabled);
    self
  }

  /// Whether this container version owns rows outside its metadata row.
  ///
  /// This is the single source of truth shared by the store and queue planes:
  /// dropping a container enqueues GC exactly when its external interval is
  /// non-empty, so no encoding (including list, stream and their inline forms)
  /// can leak rows because one plane forgot another plane's layout.
  #[inline]
  #[must_use]
  pub fn owns_external_rows(&self) -> bool {
    match self.kind {
      ValkeyType::String => self.encoding_tag() == STRING_ENC_CHUNKED,
      ValkeyType::Hash => self.encoding_tag() == HASH_ENC_EXTERNAL,
      ValkeyType::Set => self.encoding_tag() == SET_ENC_EXTERNAL,
      ValkeyType::ZSet => self.encoding_tag() == ZSET_ENC_EXTERNAL,
      ValkeyType::List => {
        matches!(self.encoding_tag(), LIST_ENC_CHUNKED | LIST_ENC_AUTOID)
      }
      // A stream always keeps its state in `G`/`I` rows once it owns a group,
      // pending entry or entry row, so its whole interval is reclaimed.
      ValkeyType::Stream => true,
      ValkeyType::Bitmap => self.encoding_tag() == BITMAP_ENC_EXTERNAL,
      ValkeyType::Hll => self.encoding_tag() == HLL_ENC_DENSE,
      ValkeyType::Json => self.encoding_tag() == JSON_ENC_CHUNKED,
      ValkeyType::PubSub => false,
    }
  }
}

/// Encodes metadata into an adaptive Fory frame.
pub fn encode_meta(meta: &ValkeyMeta) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(HEADER_LEN + meta.ext_header.len());
  body.push(meta.kind.tag());
  body.extend_from_slice(&meta.version.to_be_bytes());
  body.extend_from_slice(&meta.expire_at_ms.to_be_bytes());
  body.push(meta.encoding);
  body.push(meta.len_mode);
  body.extend_from_slice(&meta.exact_len.to_be_bytes());
  body.extend_from_slice(&meta.ext_header);
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a metadata frame produced by [`encode_meta`].
pub fn decode_meta(raw: &[u8]) -> Result<ValkeyMeta> {
  let body = Frame::unpack(raw)?;
  let raw = FrameBody::as_ref(&body);
  if raw.len() < HEADER_LEN {
    return Err(Error::CorruptMeta);
  }
  let kind_tag = *raw.get(TYPE_OFF).ok_or(Error::CorruptMeta)?;
  let kind = ValkeyType::from_tag(kind_tag).ok_or(Error::TypeTag(kind_tag))?;
  Ok(ValkeyMeta {
    kind,
    version: read_u64(raw, VERSION_OFF)?,
    expire_at_ms: read_u64(raw, EXPIRE_OFF)?,
    encoding: *raw.get(ENCODING_OFF).ok_or(Error::CorruptMeta)?,
    len_mode: *raw.get(LEN_MODE_OFF).ok_or(Error::CorruptMeta)?,
    exact_len: read_i64(raw, EXACT_LEN_OFF)?,
    ext_header: raw.get(HEADER_LEN..).ok_or(Error::CorruptMeta)?.to_vec(),
  })
}

fn read_u64(raw: &[u8], off: usize) -> Result<u64> {
  let end = off.checked_add(8).ok_or(Error::CorruptMeta)?;
  let bytes = raw.get(off..end).ok_or(Error::CorruptMeta)?;
  let arr: [u8; 8] = bytes.try_into().map_err(|_| Error::CorruptMeta)?;
  Ok(u64::from_be_bytes(arr))
}

fn read_i64(raw: &[u8], off: usize) -> Result<i64> {
  let end = off.checked_add(8).ok_or(Error::CorruptMeta)?;
  let bytes = raw.get(off..end).ok_or(Error::CorruptMeta)?;
  let arr: [u8; 8] = bytes.try_into().map_err(|_| Error::CorruptMeta)?;
  Ok(i64::from_be_bytes(arr))
}
