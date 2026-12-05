//! Record splitting compatible with the KV single-value size limit.
//! limit.
//!
//! A record at `key` is stored at `key + tuple_int(0)` when it fits in
//! [`SPLIT_RECORD_SIZE`]. Longer records are cut into consecutive chunks at
//! `key + tuple_int(1)`, `key + tuple_int(2)`, and so on. An optional version
//! lives at `key + tuple_int(-1)`.

use std::collections::BTreeMap;

use crate::error::{Error, Result};

/// Records larger than this many bytes are split.
pub const SPLIT_RECORD_SIZE: usize = 80 * 1024;
/// KV single-value hard limit for one split unit.
pub const SPLIT_VALUE_MAX: usize = 100_000;
/// Suffix of an unsplit record.
pub const UNSPLIT_SUFFIX: i64 = 0;
/// First suffix of a split record.
pub const START_SPLIT_SUFFIX: i64 = 1;
/// Suffix carrying the record version.
pub const VERSION_SUFFIX: i64 = -1;
/// Tuple-encoded integer zero marker byte.
const CODE_INT_ZERO: u8 = 0x14;

/// Split behavior for one save.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SplitConfig {
  /// Whether oversized values may occupy several keys.
  pub split_long: bool,
  /// Whether an unsplit record omits the zero suffix for legacy layouts.
  pub omit_unsplit_suffix: bool,
  /// Chunk size in bytes.
  pub chunk_size: usize,
}

impl Default for SplitConfig {
  fn default() -> Self {
    Self {
      split_long: true,
      omit_unsplit_suffix: false,
      chunk_size: SPLIT_RECORD_SIZE,
    }
  }
}

impl SplitConfig {
  /// Rejects a chunk size outside `(0, SPLIT_VALUE_MAX]`.
  pub fn check(&self) -> Result<()> {
    if self.chunk_size == 0 || self.chunk_size > SPLIT_VALUE_MAX {
      Err(Error::Split("chunk size is outside the safe range"))
    } else {
      Ok(())
    }
  }
}

/// One key/value pair produced by a split.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitPart {
  /// Physical key including the packed suffix.
  pub key: Vec<u8>,
  /// Chunk bytes.
  pub value: Vec<u8>,
  /// Suffix distinguishing this part.
  pub suffix: i64,
}

/// Reassembled record and its optional inline version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitRecord {
  /// Restored record bytes.
  pub value: Vec<u8>,
  /// Version bytes stored under [`VERSION_SUFFIX`].
  pub version: Option<Vec<u8>>,
}

/// Stateless split and key helpers.
pub struct SplitHelper;

impl SplitHelper {
  /// Appends the packed suffix to a record key.
  pub fn suffix_key(key: &[u8], suffix: i64) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + 9);
    out.extend_from_slice(key);
    pack_int(suffix, &mut out);
    out
  }

  /// Key of an unsplit record.
  pub fn unsplit_key(key: &[u8]) -> Vec<u8> {
    Self::suffix_key(key, UNSPLIT_SUFFIX)
  }

  /// Key of chunk `index`, which starts at one.
  pub fn split_key(key: &[u8], index: i64) -> Vec<u8> {
    Self::suffix_key(key, index)
  }

  /// Key of the inline version record.
  pub fn version_key(key: &[u8]) -> Vec<u8> {
    Self::suffix_key(key, VERSION_SUFFIX)
  }

  /// Splits a value with the default configuration.
  pub fn split(key: &[u8], value: &[u8]) -> Result<Vec<SplitPart>> {
    Self::split_with(key, value, &SplitConfig::default())
  }

  /// Splits a value, or returns one unsplit part.
  pub fn split_with(key: &[u8], value: &[u8], config: &SplitConfig) -> Result<Vec<SplitPart>> {
    config.check()?;
    if value.len() <= config.chunk_size {
      let part_key = if config.omit_unsplit_suffix {
        key.to_vec()
      } else {
        Self::unsplit_key(key)
      };
      return Ok(vec![SplitPart {
        key: part_key,
        value: value.to_vec(),
        suffix: UNSPLIT_SUFFIX,
      }]);
    }
    if !config.split_long {
      return Err(Error::Split("record exceeds the split size limit"));
    }
    let count = value.len().div_ceil(config.chunk_size);
    let mut part_li = Vec::with_capacity(count);
    for (offset, chunk) in value.chunks(config.chunk_size).enumerate() {
      let suffix = START_SPLIT_SUFFIX
        .checked_add(offset as i64)
        .ok_or(Error::Split("split index overflows"))?;
      part_li.push(SplitPart {
        key: Self::split_key(key, suffix),
        value: chunk.to_vec(),
        suffix,
      });
    }
    Ok(part_li)
  }

  /// Builds the version part stored next to a record.
  pub fn version_part(key: &[u8], version: &[u8]) -> SplitPart {
    SplitPart {
      key: Self::version_key(key),
      value: version.to_vec(),
      suffix: VERSION_SUFFIX,
    }
  }

  /// Reassembles parts that arrive in any order.
  pub fn join(part_li: impl IntoIterator<Item = SplitPart>) -> Result<SplitRecord> {
    let mut joiner = SplitJoiner::new();
    for part in part_li {
      joiner.push_owned(part.suffix, part.value)?;
    }
    joiner.finish()
  }

  /// Decodes the tuple-encoded suffix from a physical key.
  pub fn decode_suffix(prefix: &[u8], physical_key: &[u8]) -> Result<i64> {
    let rest = physical_key.strip_prefix(prefix).ok_or(Error::Split(
      "physical key does not start with the record prefix",
    ))?;
    unpack_int(rest)
  }
}

/// Incremental reassembler fed by one ordered range scan.
#[derive(Debug, Clone)]
pub struct SplitJoiner {
  unsplit: Option<Vec<u8>>,
  chunk_map: BTreeMap<i64, Vec<u8>>,
  version: Option<Vec<u8>>,
  stream: Vec<u8>,
  next: i64,
  split_seen: bool,
  unsplit_seen: bool,
}

impl Default for SplitJoiner {
  fn default() -> Self {
    Self {
      unsplit: None,
      chunk_map: BTreeMap::new(),
      version: None,
      stream: Vec::new(),
      next: START_SPLIT_SUFFIX,
      split_seen: false,
      unsplit_seen: false,
    }
  }
}

impl SplitJoiner {
  /// Empty reassembler.
  pub fn new() -> Self {
    Self::default()
  }

  /// Adds one part identified by its suffix.
  pub fn push(&mut self, suffix: i64, value: &[u8]) -> Result<()> {
    self.push_owned(suffix, value.to_vec())
  }

  /// Adds one owned part, moving the chunk bytes without copying them.
  pub fn push_owned(&mut self, suffix: i64, value: Vec<u8>) -> Result<()> {
    match suffix {
      VERSION_SUFFIX => {
        if self.version.is_some() {
          return Err(Error::Split("version part is duplicated"));
        }
        self.version = Some(value);
      }
      UNSPLIT_SUFFIX => {
        if self.unsplit_seen || self.split_seen {
          return Err(Error::Split(
            "unsplit record is duplicated or mixed with chunks",
          ));
        }
        self.unsplit_seen = true;
        self.unsplit = Some(value);
      }
      index if index >= START_SPLIT_SUFFIX => {
        if self.unsplit_seen {
          return Err(Error::Split("split chunk follows an unsplit record"));
        }
        if index < self.next {
          return Err(Error::Split("split chunk is duplicated or out of order"));
        }
        if index == self.next {
          self.stream.extend_from_slice(&value);
          self.next = self
            .next
            .checked_add(1)
            .ok_or(Error::Split("split index overflows"))?;
          while let Some(chunk) = self.chunk_map.remove(&self.next) {
            self.stream.extend_from_slice(&chunk);
            self.next = self
              .next
              .checked_add(1)
              .ok_or(Error::Split("split index overflows"))?;
          }
        } else if self.chunk_map.insert(index, value).is_some() {
          return Err(Error::Split("split chunk is duplicated"));
        }
        self.split_seen = true;
      }
      _ => return Err(Error::Split("split suffix is invalid")),
    }
    Ok(())
  }

  /// Whether at least one chunk has been seen.
  pub fn is_split(&self) -> bool {
    self.split_seen
  }

  /// Finishes reassembly, validating that chunks are contiguous from one.
  pub fn finish(self) -> Result<SplitRecord> {
    if let Some(value) = self.unsplit {
      return Ok(SplitRecord {
        value,
        version: self.version,
      });
    }
    if !self.split_seen {
      if self.version.is_some() {
        return Err(Error::Split("version exists without a record"));
      }
      return Err(Error::Split("record has no value"));
    }
    let mut stream = self.stream;
    let mut next = self.next;
    let tail_len: usize = self.chunk_map.values().map(Vec::len).sum();
    stream.reserve(tail_len);
    for (index, chunk) in self.chunk_map {
      if index != next {
        return Err(Error::Split("split chunks are not contiguous"));
      }
      stream.extend_from_slice(&chunk);
      next = next
        .checked_add(1)
        .ok_or(Error::Split("split index overflows"))?;
    }
    Ok(SplitRecord {
      value: stream,
      version: self.version,
    })
  }
}

/// Decodes a tuple-encoded integer from the end of a physical key.
fn unpack_int(raw: &[u8]) -> Result<i64> {
  let (&marker, payload) = raw
    .split_first()
    .ok_or(Error::Split("physical key has no packed suffix"))?;
  if marker == CODE_INT_ZERO {
    return if payload.is_empty() {
      Ok(0)
    } else {
      Err(Error::Split("packed suffix has trailing bytes"))
    };
  }
  let (width, negative) = if marker > CODE_INT_ZERO {
    (usize::from(marker - CODE_INT_ZERO), false)
  } else {
    (usize::from(CODE_INT_ZERO - marker), true)
  };
  if width == 0 || width > 8 || payload.len() != width {
    return Err(Error::Split("packed suffix width is invalid"));
  }
  let mut magnitude = 0u64;
  for &byte in payload {
    let digit = if negative { !byte } else { byte };
    magnitude = (magnitude << 8) | u64::from(digit);
  }
  if negative {
    const I64_MIN_MAGNITUDE: u64 = 1u64 << 63;
    if magnitude > I64_MIN_MAGNITUDE {
      return Err(Error::Split("packed suffix overflows i64"));
    }
    if magnitude == I64_MIN_MAGNITUDE {
      Ok(i64::MIN)
    } else {
      Ok(-(magnitude as i64))
    }
  } else {
    i64::try_from(magnitude).map_err(|_| Error::Split("packed suffix overflows i64"))
  }
}

/// Appends a tuple-encoded integer marker and value.
fn pack_int(value: i64, out: &mut Vec<u8>) {
  if value == 0 {
    out.push(CODE_INT_ZERO);
    return;
  }
  if value > 0 {
    let raw = value.to_be_bytes();
    let skip = raw.iter().take_while(|&&byte| byte == 0).count();
    let width = 8usize.saturating_sub(skip);
    out.push(CODE_INT_ZERO + width as u8);
    out.extend_from_slice(&raw[skip..]);
  } else {
    let magnitude = (value as i128).unsigned_abs() as u64;
    let raw = magnitude.to_be_bytes();
    let skip = raw.iter().take_while(|&&byte| byte == 0).count();
    let width = 8usize.saturating_sub(skip);
    out.push(CODE_INT_ZERO - width as u8);
    out.extend(raw[skip..].iter().map(|byte| !byte));
  }
}
