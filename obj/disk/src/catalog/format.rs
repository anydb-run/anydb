//! Zero-copy binary layouts (`IdxFooterWire`, `LeafRow`) for immutable catalog LSM segments.

use core::mem::size_of;
use std::{
  io::{Error as StdIoError, ErrorKind},
  mem::take,
};

use anydb_spi_obj::{Checksum, ObjErr, ObjResult};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use ihash::hash128;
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

pub(crate) const IDX_MAGIC: [u8; 4] = *b"CATX";
pub(crate) const IDX_VERSION: u16 = 7;
pub(crate) const IDX_FOOTER_LEN: usize = 80;
const LEAF_ROW_LEN: usize = 96;
const DIGEST_ALG_NONE: u8 = 0;
const DIGEST_ALG_IHASH128: u8 = 1;

const FLAG_TOMBSTONE: u8 = 1 << 7;

const _: [(); 1] = [(); (size_of::<IdxFooterWire>() == IDX_FOOTER_LEN) as usize];
const _: [(); 1] = [(); (size_of::<LeafRow>() == LEAF_ROW_LEN) as usize];

/// Fixed 80-byte (`5 * 16B`) aligned footer anchored at the end of every catalog LSM segment.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub(crate) struct IdxFooterWire {
  pub(crate) magic: [u8; 4],
  pub(crate) version: U16,
  pub(crate) tree_height: U16,
  pub(crate) compat_flags: U16,
  pub(crate) incompat_flags: U16,
  pub(crate) root_block_id: U32,
  pub(crate) leaf_cnt: U32,
  pub(crate) ef_len: U32,
  pub(crate) total_entries: U64,
  pub(crate) checkpoint_lsn: U64,
  pub(crate) max_version: U64,
  pub(crate) idx_gen: U64,
  pub(crate) fence_len: U32,
  pub(crate) filter_len: U32,
  pub(crate) tail_crc32c: U32,
  pub(crate) reserved: [u8; 8],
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

/// Fixed 96-byte (`6 * 16B`) self-verifying row stored in each catalog leaf block (`CATX` v7).
///
/// `key_len` is omitted because the paired `prefix_block` already provides exact key bytes.
/// Carries full 64-bit `vol_id`/`offset`/`size_byte`, 128-bit `content_digest`, and per-row CRC32C.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
pub(crate) struct LeafRow {
  pub(crate) vol_id: U64,
  pub(crate) offset: U64,
  pub(crate) size_byte: U64,
  pub(crate) obj_gen: U64,
  pub(crate) etag: U64,
  pub(crate) epoch: U64,
  pub(crate) lsn: U64,
  pub(crate) content_digest: [u8; 16],
  pub(crate) stored_len: U32,
  pub(crate) checksum_val: U32,
  pub(crate) packed_flags: u8,
  pub(crate) digest_alg: u8,
  pub(crate) reserved: [u8; 10],
  pub(crate) row_crc32c: U32,
}

impl LeafRow {
  pub(crate) fn from_slot(slot: &CatalogSlot) -> ObjResult<Self> {
    let mut row = match *slot {
      CatalogSlot::Put(entry) => {
        let packed_flags = pack_meta_flags(
          entry.checksum.alg,
          entry.codec,
          entry.stream_class,
          entry.high_entropy_hint,
        );
        let mut seed = [0_u8; 20];
        seed[0..8].copy_from_slice(&entry.etag.to_le_bytes());
        seed[8..16].copy_from_slice(&entry.size_byte.to_le_bytes());
        seed[16..20].copy_from_slice(&entry.checksum.value.to_le_bytes());
        Self {
          vol_id: U64::new(entry.vol_id),
          offset: U64::new(entry.offset),
          size_byte: U64::new(entry.size_byte),
          obj_gen: U64::new(entry.obj_gen),
          etag: U64::new(entry.etag),
          epoch: U64::new(entry.epoch.0),
          lsn: U64::new(entry.lsn),
          content_digest: hash128(&seed).to_le_bytes(),
          stored_len: U32::new(entry.stored_len),
          checksum_val: U32::new(entry.checksum.value),
          packed_flags,
          digest_alg: DIGEST_ALG_IHASH128,
          reserved: [0_u8; 10],
          row_crc32c: U32::new(0),
        }
      }
      CatalogSlot::Tombstone { lsn, epoch } => Self {
        vol_id: U64::new(0),
        offset: U64::new(0),
        size_byte: U64::new(0),
        obj_gen: U64::new(0),
        etag: U64::new(0),
        epoch: U64::new(epoch.0),
        lsn: U64::new(lsn),
        content_digest: [0_u8; 16],
        stored_len: U32::new(0),
        checksum_val: U32::new(0),
        packed_flags: FLAG_TOMBSTONE,
        digest_alg: DIGEST_ALG_NONE,
        reserved: [0_u8; 10],
        row_crc32c: U32::new(0),
      },
    };
    let crc = crc32c(&row.as_bytes()[..LEAF_ROW_LEN - 4]);
    row.row_crc32c = U32::new(crc);
    Ok(row)
  }

  pub(crate) fn to_slot(self, key_len: usize) -> ObjResult<CatalogSlot> {
    let want_crc = self.row_crc32c.get();
    let got_crc = crc32c(&self.as_bytes()[..LEAF_ROW_LEN - 4]);
    if got_crc != want_crc {
      return Err(ObjErr::Corrupt {
        expected: want_crc,
        actual: got_crc,
      });
    }
    if self.reserved != [0_u8; 10]
      || (self.digest_alg != DIGEST_ALG_NONE && self.digest_alg != DIGEST_ALG_IHASH128)
    {
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(self.digest_alg),
      });
    }
    if (self.packed_flags & FLAG_TOMBSTONE) != 0 {
      if self.packed_flags != FLAG_TOMBSTONE {
        return Err(ObjErr::Corrupt {
          expected: u32::from(FLAG_TOMBSTONE),
          actual: u32::from(self.packed_flags),
        });
      }
      if self.digest_alg != DIGEST_ALG_NONE
        || self.vol_id.get() != 0
        || self.offset.get() != 0
        || self.size_byte.get() != 0
        || self.obj_gen.get() != 0
        || self.etag.get() != 0
        || self.content_digest != [0_u8; 16]
        || self.stored_len.get() != 0
        || self.checksum_val.get() != 0
      {
        return Err(ObjErr::Corrupt {
          expected: u32::from(DIGEST_ALG_NONE),
          actual: u32::from(self.digest_alg),
        });
      }
      return Ok(CatalogSlot::Tombstone {
        lsn: self.lsn.get(),
        epoch: Epoch(self.epoch.get()),
      });
    }
    if self.digest_alg != DIGEST_ALG_IHASH128 {
      return Err(ObjErr::Corrupt {
        expected: u32::from(DIGEST_ALG_IHASH128),
        actual: u32::from(self.digest_alg),
      });
    }
    let (alg, codec, stream_class, high_entropy_hint) = unpack_meta_flags(self.packed_flags)?;
    let key_len_u16 = u16::try_from(key_len).map_err(|_| ObjErr::Corrupt {
      expected: u32::from(u16::MAX),
      actual: key_len.min(u32::MAX as usize) as u32,
    })?;
    Ok(CatalogSlot::Put(CatalogEntry {
      vol_id: self.vol_id.get(),
      offset: self.offset.get(),
      size_byte: self.size_byte.get(),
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
    compat_flags: U16::new(0),
    incompat_flags: U16::new(0),
    root_block_id: U32::new(f.root_block_id),
    leaf_cnt: U32::new(f.leaf_cnt),
    ef_len: U32::new(f.ef_len),
    total_entries: U64::new(f.total_entries),
    checkpoint_lsn: U64::new(f.checkpoint_lsn),
    max_version: U64::new(f.max_version),
    idx_gen: U64::new(f.idx_gen),
    fence_len: U32::new(f.fence_len),
    filter_len: U32::new(f.filter_len),
    tail_crc32c: U32::new(f.tail_crc32c),
    reserved: [0_u8; 8],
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
  let incompat = wire.incompat_flags.get();
  if incompat != 0 {
    return Err(ObjErr::Protocol(
      format!("unsupported CATX incompat_flags={incompat:#x}").into(),
    ));
  }
  if wire.reserved != [0_u8; 8] {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: 1,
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
