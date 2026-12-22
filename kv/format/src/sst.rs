//! SST builder, `icode`-encoded index block, and fixed 48-byte footer.

use core::{cmp::Ordering, mem};

use crc32fast::hash as crc32;
use xor_filter::DEFAULT_BITS_PER_KEY;

use crate::{
  block::{BlockBuilder, DEFAULT_BLOCK_SIZE, EntryKind, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE},
  error::{FormatErr, FormatResult},
  filter::SstFilter,
};

/// Explicit SST file magic bytes (`ASST`).
pub const SST_MAGIC: [u8; 4] = *b"ASST";
/// Current SST, WAL, and Manifest format version.
pub const FORMAT_VER: u16 = 1;
/// Exact fixed byte length of [`SstFooter`].
pub const FOOTER_LEN: usize = 48;

/// Byte range pointer to one block inside an immutable SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct BlockHandle {
  /// Starting byte offset in the SST object.
  pub off: u64,
  /// Encoded byte length of the block.
  pub len: u32,
}

/// Error text for any SST section whose byte length does not fit the stored `u32`.
const EXCEEDS_U32: &str = "section exceeds u32 length";

fn checked_u32(len: usize) -> FormatResult<u32> {
  u32::try_from(len).map_err(|_| FormatErr::InvalidBlock(EXCEEDS_U32.into()))
}

impl BlockHandle {
  /// Builds a handle from byte positions, rejecting a section longer than `u32::MAX`.
  pub fn new(off: usize, len: usize) -> FormatResult<Self> {
    Ok(Self {
      off: off as u64,
      len: checked_u32(len)?,
    })
  }
}

/// Index entry bounding one fine-grained data block.
#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub struct IndexEntry {
  /// Smallest key stored in the block.
  pub first_key: Vec<u8>,
  /// Largest key stored in the block.
  pub last_key: Vec<u8>,
  /// Exact byte range for `ObjStore::range_read`.
  pub handle: BlockHandle,
}

/// Sorted list of [`IndexEntry`] descriptors encoded with `icode`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct SstIndex {
  /// Data block descriptors sorted by key range.
  pub entry_li: Vec<IndexEntry>,
}

impl SstIndex {
  /// Encodes the index with a trailing CRC32 checksum.
  pub fn encode_checked(&self) -> Vec<u8> {
    let mut raw = icode::encode(self);
    let sum = crc32(&raw);
    raw.extend_from_slice(&sum.to_le_bytes());
    raw
  }

  /// Verifies CRC32 and decodes an [`SstIndex`] via `icode`.
  pub fn decode_checked(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() < 4 {
      return Err(FormatErr::Truncated);
    }
    let crc_off = raw.len() - 4;
    let expected = u32::from_le_bytes([
      raw[crc_off],
      raw[crc_off + 1],
      raw[crc_off + 2],
      raw[crc_off + 3],
    ]);
    let actual = crc32(&raw[..crc_off]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    icode::decode(&raw[..crc_off]).map_err(|e| FormatErr::Codec(format!("{e:?}").into()))
  }

  /// Binary-searches for the unique block whose `[first_key, last_key]` covers `target`.
  pub fn find_block(&self, target: &[u8]) -> Option<&IndexEntry> {
    let idx = self
      .entry_li
      .binary_search_by(|entry| {
        if target < entry.first_key.as_slice() {
          Ordering::Greater
        } else if target > entry.last_key.as_slice() {
          Ordering::Less
        } else {
          Ordering::Equal
        }
      })
      .ok()?;
    self.entry_li.get(idx)
  }
}

/// Fixed 48-byte SST trailer enabling single-range-read discovery of filter and index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SstFooter {
  /// Format version tag.
  pub ver: u16,
  /// Reserved feature bit flags.
  pub flags: u16,
  /// Byte offset of the Bloom filter block.
  pub filter_off: u64,
  /// Byte length of the Bloom filter block.
  pub filter_len: u32,
  /// Byte offset of the `icode` index block.
  pub index_off: u64,
  /// Byte length of the `icode` index block.
  pub index_len: u32,
  /// Total entries across all data blocks.
  pub entry_cnt: u64,
}

impl SstFooter {
  /// Serializes into an exact 48-byte array protected by CRC32.
  pub fn encode(&self) -> [u8; FOOTER_LEN] {
    let mut out = [0_u8; FOOTER_LEN];
    out[0..4].copy_from_slice(&SST_MAGIC);
    out[4..6].copy_from_slice(&self.ver.to_le_bytes());
    out[6..8].copy_from_slice(&self.flags.to_le_bytes());
    out[8..16].copy_from_slice(&self.filter_off.to_le_bytes());
    out[16..20].copy_from_slice(&self.filter_len.to_le_bytes());
    out[20..28].copy_from_slice(&self.index_off.to_le_bytes());
    out[28..32].copy_from_slice(&self.index_len.to_le_bytes());
    out[32..40].copy_from_slice(&self.entry_cnt.to_le_bytes());
    // bytes 40..44 reserved (zero).
    let sum = crc32(&out[..44]);
    out[44..48].copy_from_slice(&sum.to_le_bytes());
    out
  }

  /// Validates length, magic, version, and CRC32 and decodes the footer.
  pub fn decode(raw: &[u8]) -> FormatResult<Self> {
    if raw.len() != FOOTER_LEN {
      return Err(FormatErr::Truncated);
    }
    if raw[0..4] != SST_MAGIC {
      return Err(FormatErr::BadMagic);
    }
    let ver = u16::from_le_bytes([raw[4], raw[5]]);
    if ver != FORMAT_VER {
      return Err(FormatErr::UnsupportedVer(ver));
    }
    let expected = u32::from_le_bytes([raw[44], raw[45], raw[46], raw[47]]);
    let actual = crc32(&raw[..44]);
    if expected != actual {
      return Err(FormatErr::CorruptCrc { expected, actual });
    }
    Ok(Self {
      ver,
      flags: u16::from_le_bytes([raw[6], raw[7]]),
      filter_off: u64::from_le_bytes([
        raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
      ]),
      filter_len: u32::from_le_bytes([raw[16], raw[17], raw[18], raw[19]]),
      index_off: u64::from_le_bytes([
        raw[20], raw[21], raw[22], raw[23], raw[24], raw[25], raw[26], raw[27],
      ]),
      index_len: u32::from_le_bytes([raw[28], raw[29], raw[30], raw[31]]),
      entry_cnt: u64::from_le_bytes([
        raw[32], raw[33], raw[34], raw[35], raw[36], raw[37], raw[38], raw[39],
      ]),
    })
  }
}

/// Completed SST payload paired with summary metadata for the manifest.
#[derive(Debug, Clone)]
pub struct BuiltSst {
  /// Full encoded SST object bytes.
  pub bytes: Vec<u8>,
  /// Smallest key contained in this SST.
  pub min_key: Vec<u8>,
  /// Largest key contained in this SST.
  pub max_key: Vec<u8>,
  /// Total entries written.
  pub entry_cnt: u64,
  /// Total data blocks emitted.
  pub block_cnt: usize,
  /// Encoded footer descriptor.
  pub footer: SstFooter,
}

/// Builds immutable SST objects composed of 4 KiB - 64 KiB data blocks.
#[derive(Debug)]
pub struct SstBuilder {
  target_block_byte: usize,
  bits_per_key: usize,
  buf: Vec<u8>,
  cur_block: BlockBuilder,
  cur_first: Vec<u8>,
  cur_last: Vec<u8>,
  index: SstIndex,
  all_key_li: Vec<Vec<u8>>,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
}

impl Default for SstBuilder {
  fn default() -> Self {
    Self::new(DEFAULT_BLOCK_SIZE)
  }
}

impl SstBuilder {
  /// Creates an SST builder clamping `block_size_byte` into `[4 KiB, 64 KiB]`.
  pub fn new(block_size_byte: usize) -> Self {
    Self {
      target_block_byte: block_size_byte.clamp(MIN_BLOCK_SIZE, MAX_BLOCK_SIZE),
      bits_per_key: DEFAULT_BITS_PER_KEY as usize,
      buf: Vec::new(),
      cur_block: BlockBuilder::new(),
      cur_first: Vec::new(),
      cur_last: Vec::new(),
      index: SstIndex::default(),
      all_key_li: Vec::new(),
      min_key: Vec::new(),
      max_key: Vec::new(),
      entry_cnt: 0,
    }
  }

  /// Appends one strictly sorted `(key, kind, val)` entry.
  pub fn push(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> FormatResult<()> {
    if self.entry_cnt == 0 {
      self.min_key = key.to_vec();
    }
    self.max_key.clear();
    self.max_key.extend_from_slice(key);
    self.all_key_li.push(key.to_vec());

    if self.cur_block.is_empty() {
      self.cur_first.clear();
      self.cur_first.extend_from_slice(key);
    }
    self.cur_last.clear();
    self.cur_last.extend_from_slice(key);
    self.cur_block.push(key, kind, val)?;
    self.entry_cnt += 1;

    if self.cur_block.estimated_size() >= self.target_block_byte {
      self.flush_block()?;
    }
    Ok(())
  }

  fn flush_block(&mut self) -> FormatResult<()> {
    if self.cur_block.is_empty() {
      return Ok(());
    }
    let finished = mem::take(&mut self.cur_block).finish();
    let handle = BlockHandle::new(self.buf.len(), finished.len())?;
    self.buf.extend_from_slice(&finished);
    self.index.entry_li.push(IndexEntry {
      first_key: mem::take(&mut self.cur_first),
      last_key: mem::take(&mut self.cur_last),
      handle,
    });
    Ok(())
  }

  /// Finalizes data blocks, Bloom filter, `icode` index, and 48-byte footer.
  pub fn finish(mut self) -> FormatResult<BuiltSst> {
    if self.entry_cnt == 0 {
      return Err(FormatErr::InvalidBlock(Box::from("cannot build empty SST")));
    }
    self.flush_block()?;

    let key_ref_li: Vec<&[u8]> = self.all_key_li.iter().map(Vec::as_slice).collect();
    let filter_raw = SstFilter::build(&key_ref_li, self.bits_per_key)?.encode();
    let filter_off = self.buf.len() as u64;
    let filter_len = checked_u32(filter_raw.len())?;
    self.buf.extend_from_slice(&filter_raw);

    let index_raw = self.index.encode_checked();
    let index_off = self.buf.len() as u64;
    let index_len = checked_u32(index_raw.len())?;
    self.buf.extend_from_slice(&index_raw);

    let footer = SstFooter {
      ver: FORMAT_VER,
      flags: 0,
      filter_off,
      filter_len,
      index_off,
      index_len,
      entry_cnt: self.entry_cnt,
    };
    let footer_raw = footer.encode();
    self.buf.extend_from_slice(&footer_raw);

    Ok(BuiltSst {
      bytes: self.buf,
      min_key: self.min_key,
      max_key: self.max_key,
      entry_cnt: self.entry_cnt,
      block_cnt: self.index.entry_li.len(),
      footer,
    })
  }
}
