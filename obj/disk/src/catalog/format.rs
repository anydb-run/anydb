//! Zero-copy binary layouts (`IdxFooterWire`, `LeafRow`) for immutable catalog LSM segments.

use core::mem::size_of;
use std::{
  io::{Error as StdIoError, ErrorKind},
  mem::take,
};

use anydb_spi_obj::{Checksum, ObjErr, ObjResult};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32, U64},
};

use crate::{
  HioFile as File,
  catalog::CatalogEntry,
  format::{pack_meta_flags, unpack_meta_flags},
};

const WRITE_BUF_CAP: usize = 1024 * 1024;

pub(crate) fn map_cat_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

pub(crate) struct AsyncSeqWriter {
  file: File,
  buf: Vec<u8>,
  file_off: u64,
}

impl AsyncSeqWriter {
  pub(crate) fn new(file: File) -> Self {
    Self {
      file,
      buf: Vec::with_capacity(WRITE_BUF_CAP),
      file_off: 0,
    }
  }

  pub(crate) async fn write_all(&mut self, mut src: &[u8]) -> ObjResult<()> {
    while !src.is_empty() {
      let avail = WRITE_BUF_CAP.saturating_sub(self.buf.len());
      if avail == 0 {
        self.flush_buf().await?;
        continue;
      }
      let take_len = src.len().min(avail);
      self.buf.extend_from_slice(&src[..take_len]);
      src = &src[take_len..];
      if self.buf.len() >= WRITE_BUF_CAP {
        self.flush_buf().await?;
      }
    }
    Ok(())
  }

  pub(crate) async fn write_zeros(&mut self, mut len: usize) -> ObjResult<()> {
    const ZERO_CHUNK: [u8; 4096] = [0_u8; 4096];
    while len > 0 {
      let n = len.min(ZERO_CHUNK.len());
      self.write_all(&ZERO_CHUNK[..n]).await?;
      len -= n;
    }
    Ok(())
  }

  async fn flush_buf(&mut self) -> ObjResult<()> {
    if self.buf.is_empty() {
      return Ok(());
    }
    let chunk = take(&mut self.buf);
    let len = chunk.len() as u64;
    let off = self.file_off;
    let (res, _) = self.file.write_all_at(chunk, off).await;
    res.map_err(map_cat_io)?;
    self.file_off = off.saturating_add(len);
    Ok(())
  }

  /// Flushes the internal write buffer and hands the open file to its atomic
  /// commit handle without syncing or closing it yet.
  pub(crate) async fn flush_into_file(mut self) -> ObjResult<File> {
    self.flush_buf().await?;
    Ok(self.file)
  }
}

pub(crate) const FRAME_HEAD_LEN: usize = size_of::<FrameHead>();
pub(crate) const FRAME_CRC_LEN: usize = size_of::<U32>();
pub(crate) const IDX_MAGIC: [u8; 4] = *b"CATX";
pub(crate) const IDX_VERSION: u16 = 6;
pub(crate) const IDX_FOOTER_LEN: usize = 68;
const MAX_U48: u64 = (1_u64 << 48) - 1;

const FLAG_TOMBSTONE: u8 = 1 << 7;

const _: [(); 1] = [(); (size_of::<FrameHead>() == 10) as usize];
const _: [(); 1] = [(); (size_of::<IdxFooterWire>() == IDX_FOOTER_LEN) as usize];
const _: [(); 1] = [(); (size_of::<LeafRow>() == 59) as usize];

/// Fixed 10-byte zero-copy header shared by small framed metadata blobs (`catalog.man`, `vol_bind.bin`).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub(crate) struct FrameHead {
  pub(crate) magic: [u8; 4],
  pub(crate) version: U16,
  pub(crate) payload_len: U32,
}

/// Appends `payload` and a 4-byte CRC32C trailer over `payload` after `head_bytes`.
pub(crate) fn encode_header_crc_frame(head_bytes: &[u8], payload: &[u8]) -> Vec<u8> {
  let crc = U32::new(crc32c(payload));
  let mut out = Vec::with_capacity(head_bytes.len() + payload.len() + FRAME_CRC_LEN);
  out.extend_from_slice(head_bytes);
  out.extend_from_slice(payload);
  out.extend_from_slice(crc.as_bytes());
  out
}

/// Verifies a trailing 4-byte CRC32C over `covered`.
pub(crate) fn verify_crc32c_tail(covered: &[u8], tail_crc_bytes: &[u8]) -> ObjResult<()> {
  let want_crc = U32::ref_from_bytes(tail_crc_bytes)
    .map_err(|_| ObjErr::Corrupt {
      expected: FRAME_CRC_LEN as u32,
      actual: tail_crc_bytes.len() as u32,
    })?
    .get();
  let got_crc = crc32c(covered);
  if got_crc != want_crc {
    return Err(ObjErr::Corrupt {
      expected: want_crc,
      actual: got_crc,
    });
  }
  Ok(())
}

/// Encodes `payload` into `[FrameHead | payload | crc32c(head || payload)]`.
pub(crate) fn encode_frame(magic: [u8; 4], version: u16, payload: &[u8]) -> ObjResult<Vec<u8>> {
  let payload_len = u32::try_from(payload.len())
    .map_err(|_| ObjErr::Backend("framed metadata payload exceeds u32".into()))?;
  let head = FrameHead {
    magic,
    version: U16::new(version),
    payload_len: U32::new(payload_len),
  };
  let mut out = Vec::with_capacity(FRAME_HEAD_LEN + payload.len() + FRAME_CRC_LEN);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(payload);
  let crc = U32::new(crc32c(&out));
  out.extend_from_slice(crc.as_bytes());
  Ok(out)
}

/// Decodes and validates `[FrameHead | payload | crc32c(head || payload)]`, returning `payload`.
pub(crate) fn decode_frame(raw: &[u8], magic: [u8; 4], version: u16) -> ObjResult<&[u8]> {
  let min_len = FRAME_HEAD_LEN + FRAME_CRC_LEN;
  if raw.len() < min_len {
    return Err(ObjErr::Corrupt {
      expected: min_len as u32,
      actual: raw.len() as u32,
    });
  }
  let head = FrameHead::ref_from_bytes(&raw[..FRAME_HEAD_LEN]).map_err(|_| ObjErr::Corrupt {
    expected: FRAME_HEAD_LEN as u32,
    actual: raw.len() as u32,
  })?;
  if head.magic != magic {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(magic),
      actual: u32::from_le_bytes(head.magic),
    });
  }
  let got_ver = head.version.get();
  if got_ver != version {
    return Err(ObjErr::Corrupt {
      expected: u32::from(version),
      actual: u32::from(got_ver),
    });
  }
  let payload_len = head.payload_len.get() as usize;
  let expected_len = FRAME_HEAD_LEN
    .checked_add(payload_len)
    .and_then(|v| v.checked_add(FRAME_CRC_LEN))
    .ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: raw.len().min(u32::MAX as usize) as u32,
    })?;
  if raw.len() != expected_len {
    return Err(ObjErr::Corrupt {
      expected: expected_len.min(u32::MAX as usize) as u32,
      actual: raw.len().min(u32::MAX as usize) as u32,
    });
  }
  let crc_off = FRAME_HEAD_LEN + payload_len;
  verify_crc32c_tail(&raw[..crc_off], &raw[crc_off..])?;
  Ok(&raw[FRAME_HEAD_LEN..crc_off])
}

/// Fixed 68-byte zero-copy footer anchored at the end of every catalog LSM segment.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub(crate) struct IdxFooterWire {
  pub(crate) magic: [u8; 4],
  pub(crate) version: U16,
  pub(crate) tree_height: U16,
  pub(crate) root_block_id: U32,
  pub(crate) leaf_cnt: U32,
  pub(crate) total_entries: U64,
  pub(crate) checkpoint_lsn: U64,
  pub(crate) max_version: U64,
  pub(crate) idx_gen: U64,
  pub(crate) ef_len: U32,
  pub(crate) fence_len: U32,
  pub(crate) filter_len: U32,
  pub(crate) tail_crc32c: U32,
  pub(crate) footer_crc32c: U32,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct IdxFooter {
  pub(crate) tree_height: u16,
  pub(crate) root_block_id: u32,
  pub(crate) leaf_cnt: u32,
  pub(crate) total_entries: u64,
  pub(crate) checkpoint_lsn: u64,
  pub(crate) max_version: u64,
  pub(crate) idx_gen: u64,
  pub(crate) ef_len: u32,
  pub(crate) fence_off: u64,
  pub(crate) fence_len: u32,
  pub(crate) filter_len: u32,
  pub(crate) tail_crc32c: u32,
}

/// Decoded catalog slot stored in a leaf block (live entry or LSM tombstone).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CatalogSlot {
  Put(CatalogEntry),
  Tombstone { lsn: u64, epoch: Epoch },
}

/// Fixed 59-byte zero-copy unaligned row stored in each catalog leaf block.
///
/// `key_len` is omitted because the paired `prefix_block` already provides exact key bytes.
/// `checksum_alg`, `codec`, `stream_class`, `high_entropy_hint`, and `is_tombstone` are packed
/// into a single `packed_flags` byte.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub(crate) struct LeafRow {
  pub(crate) vol_lo: U32,
  pub(crate) off_lo: U32,
  pub(crate) size_lo: U32,
  pub(crate) stored_len: U32,
  pub(crate) checksum_val: U32,
  pub(crate) vol_hi: U16,
  pub(crate) off_hi: U16,
  pub(crate) size_hi: U16,
  pub(crate) packed_flags: u8,
  pub(crate) obj_gen: U64,
  pub(crate) etag: U64,
  pub(crate) epoch: U64,
  pub(crate) lsn: U64,
}

#[inline]
fn split_u48(val: u64, label: &str) -> ObjResult<(U32, U16)> {
  if val > MAX_U48 {
    return Err(ObjErr::InvalidArg(
      format!("{label} {val} exceeds 48-bit catalog limit").into(),
    ));
  }
  Ok((U32::new(val as u32), U16::new((val >> 32) as u16)))
}

#[inline]
const fn join_u48(lo: U32, hi: U16) -> u64 {
  (lo.get() as u64) | ((hi.get() as u64) << 32)
}

impl LeafRow {
  pub(crate) fn from_slot(slot: &CatalogSlot) -> ObjResult<Self> {
    match *slot {
      CatalogSlot::Put(entry) => {
        let (vol_lo, vol_hi) = split_u48(entry.vol_id, "vol_id")?;
        let (off_lo, off_hi) = split_u48(entry.offset, "offset")?;
        let (size_lo, size_hi) = split_u48(entry.size_byte, "size_byte")?;
        let packed_flags = pack_meta_flags(
          entry.checksum.alg,
          entry.codec,
          entry.stream_class,
          entry.high_entropy_hint,
        );
        Ok(Self {
          vol_lo,
          off_lo,
          size_lo,
          stored_len: U32::new(entry.stored_len),
          checksum_val: U32::new(entry.checksum.value),
          vol_hi,
          off_hi,
          size_hi,
          packed_flags,
          obj_gen: U64::new(entry.obj_gen),
          etag: U64::new(entry.etag),
          epoch: U64::new(entry.epoch.0),
          lsn: U64::new(entry.lsn),
        })
      }
      CatalogSlot::Tombstone { lsn, epoch } => Ok(Self {
        vol_lo: U32::new(0),
        off_lo: U32::new(0),
        size_lo: U32::new(0),
        stored_len: U32::new(0),
        checksum_val: U32::new(0),
        vol_hi: U16::new(0),
        off_hi: U16::new(0),
        size_hi: U16::new(0),
        packed_flags: FLAG_TOMBSTONE,
        obj_gen: U64::new(0),
        etag: U64::new(0),
        epoch: U64::new(epoch.0),
        lsn: U64::new(lsn),
      }),
    }
  }

  pub(crate) fn to_slot(self, key_len: usize) -> ObjResult<CatalogSlot> {
    if (self.packed_flags & FLAG_TOMBSTONE) != 0 {
      return Ok(CatalogSlot::Tombstone {
        lsn: self.lsn.get(),
        epoch: Epoch(self.epoch.get()),
      });
    }
    let (alg, codec, stream_class, high_entropy_hint) = unpack_meta_flags(self.packed_flags)?;
    let key_len_u16 = u16::try_from(key_len).map_err(|_| ObjErr::Corrupt {
      expected: u32::from(u16::MAX),
      actual: key_len.min(u32::MAX as usize) as u32,
    })?;
    Ok(CatalogSlot::Put(CatalogEntry {
      vol_id: join_u48(self.vol_lo, self.vol_hi),
      offset: join_u48(self.off_lo, self.off_hi),
      size_byte: join_u48(self.size_lo, self.size_hi),
      stored_len: self.stored_len.get(),
      key_len: key_len_u16,
      obj_gen: self.obj_gen.get(),
      etag: self.etag.get(),
      checksum: Checksum::new(alg, self.checksum_val.get()),
      epoch: Epoch(self.epoch.get()),
      lsn: self.lsn.get(),
      codec,
      high_entropy_hint,
      stream_class,
    }))
  }
}

pub(crate) fn encode_footer(f: &IdxFooter) -> [u8; IDX_FOOTER_LEN] {
  let mut wire = IdxFooterWire {
    magic: IDX_MAGIC,
    version: U16::new(IDX_VERSION),
    tree_height: U16::new(f.tree_height),
    root_block_id: U32::new(f.root_block_id),
    leaf_cnt: U32::new(f.leaf_cnt),
    total_entries: U64::new(f.total_entries),
    checkpoint_lsn: U64::new(f.checkpoint_lsn),
    max_version: U64::new(f.max_version),
    idx_gen: U64::new(f.idx_gen),
    ef_len: U32::new(f.ef_len),
    fence_len: U32::new(f.fence_len),
    filter_len: U32::new(f.filter_len),
    tail_crc32c: U32::new(f.tail_crc32c),
    footer_crc32c: U32::new(0),
  };
  let crc = Checksum::crc32c(&wire.as_bytes()[..IDX_FOOTER_LEN - 4]).value;
  wire.footer_crc32c = U32::new(crc);
  let mut out = [0_u8; IDX_FOOTER_LEN];
  out.copy_from_slice(wire.as_bytes());
  out
}

pub(crate) fn decode_footer(raw: &[u8], file_len: u64) -> ObjResult<IdxFooter> {
  if raw.len() != IDX_FOOTER_LEN {
    return Err(ObjErr::Corrupt {
      expected: IDX_FOOTER_LEN as u32,
      actual: raw.len() as u32,
    });
  }
  let wire = IdxFooterWire::ref_from_bytes(raw).map_err(|_| ObjErr::Corrupt {
    expected: IDX_FOOTER_LEN as u32,
    actual: raw.len() as u32,
  })?;
  if wire.magic != IDX_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(IDX_MAGIC),
      actual: u32::from_le_bytes(wire.magic),
    });
  }
  let version = wire.version.get();
  if version != IDX_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(IDX_VERSION),
      actual: u32::from(version),
    });
  }
  let want_crc = wire.footer_crc32c.get();
  let got_crc = Checksum::crc32c(&raw[..IDX_FOOTER_LEN - 4]).value;
  if got_crc != want_crc {
    return Err(ObjErr::Corrupt {
      expected: want_crc,
      actual: got_crc,
    });
  }
  let ef_len = wire.ef_len.get();
  let fence_len = wire.fence_len.get();
  let filter_len = wire.filter_len.get();
  let tail_bytes = u64::from(ef_len)
    .checked_add(u64::from(fence_len))
    .and_then(|v| v.checked_add(u64::from(filter_len)))
    .and_then(|v| v.checked_add(IDX_FOOTER_LEN as u64))
    .ok_or(ObjErr::Corrupt {
      expected: u32::MAX,
      actual: 0,
    })?;
  let fence_off = file_len.checked_sub(tail_bytes).ok_or(ObjErr::Corrupt {
    expected: tail_bytes.min(u32::MAX as u64) as u32,
    actual: file_len.min(u32::MAX as u64) as u32,
  })?;
  Ok(IdxFooter {
    tree_height: wire.tree_height.get(),
    root_block_id: wire.root_block_id.get(),
    leaf_cnt: wire.leaf_cnt.get(),
    total_entries: wire.total_entries.get(),
    checkpoint_lsn: wire.checkpoint_lsn.get(),
    max_version: wire.max_version.get(),
    idx_gen: wire.idx_gen.get(),
    ef_len,
    fence_off,
    fence_len,
    filter_len,
    tail_crc32c: wire.tail_crc32c.get(),
  })
}
