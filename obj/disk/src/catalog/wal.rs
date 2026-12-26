//! Resident-handle CRC32C-framed commit WAL (`catalog.wal`) with streaming aligned recovery.

use core::mem::{size_of, take};
use std::{
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ObjErr, ObjResult};
use crc32c_simd::crc32c;
use hio::fs::{File, open_opt};
use hio_buf::Slice;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U16, U32},
};

use crate::{
  catalog::{
    CommitOp, CommitRecord,
    format::{encode_header_crc_frame, verify_crc32c_tail},
  },
  cfg::SyncPolicy,
  format::{SECTOR_ALIGN, unpack_meta_flags},
};

/// Magic prefix identifying a unified catalog WAL frame.
const WAL_MAGIC: [u8; 4] = *b"CWAL";
/// WAL frame format version byte (v4 uses a 16-byte header with independent header CRC32C).
const WAL_VERSION: u8 = 4;
/// Reserved flags byte.
const WAL_FLAGS: u8 = 0;
/// Byte span at the start of [`WalFrameHeader`] covered by `hdr_crc32c`.
const WAL_HDR_CRC_COVER: usize = 12;
/// Fixed header byte length (`16` bytes).
const WAL_HEAD_LEN: usize = size_of::<WalFrameHeader>();
/// Trailing payload CRC32C byte length (`4` bytes).
const WAL_TAIL_CRC_LEN: usize = size_of::<U32>();
/// Upper bound rejecting corrupt oversized frame lengths before allocation.
const MAX_WAL_FRAME: usize = 16 * 1024 * 1024;
/// Aligned streaming recovery window size (64 KiB).
const WAL_STREAM_WINDOW: usize = 64 * 1024;

/// Fixed 16-byte zero-copy header prefixing every `catalog.wal` frame.
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct WalFrameHeader {
  magic: [u8; 4],
  version: u8,
  flags: u8,
  reserved: U16,
  len: U32,
  hdr_crc32c: U32,
}

const _: [(); 1] = [(); (size_of::<WalFrameHeader>() == 16) as usize];

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

#[inline]
fn header_checksum(hdr: &WalFrameHeader) -> u32 {
  crc32c(&hdr.as_bytes()[..WAL_HDR_CRC_COVER])
}

/// Encodes one [`CommitRecord`] into a 16-byte header-protected WAL frame.
pub(crate) fn encode_wal_frame(rec: &CommitRecord) -> ObjResult<Vec<u8>> {
  let payload = icode::encode(rec);
  if payload.len() > MAX_WAL_FRAME {
    return Err(ObjErr::PayloadTooLarge {
      limit: MAX_WAL_FRAME,
      actual: payload.len(),
    });
  }
  let mut hdr = WalFrameHeader {
    magic: WAL_MAGIC,
    version: WAL_VERSION,
    flags: WAL_FLAGS,
    reserved: U16::new(0),
    len: U32::new(payload.len() as u32),
    hdr_crc32c: U32::new(0),
  };
  hdr.hdr_crc32c = U32::new(header_checksum(&hdr));
  Ok(encode_header_crc_frame(hdr.as_bytes(), &payload))
}

/// Resident async write handle for `catalog.wal` eliminating per-write `open`/`close` churn.
pub(crate) struct WalWriter {
  path: PathBuf,
  file: Option<File>,
}

impl WalWriter {
  pub(crate) fn new(path: PathBuf) -> Self {
    Self { path, file: None }
  }

  pub(crate) fn reset(&mut self) {
    self.file = None;
  }

  async fn ensure_file(&mut self) -> ObjResult<&File> {
    if self.file.is_none() {
      let f = open_opt()
        .create(true)
        .write(true)
        .open(&self.path)
        .await
        .map_err(map_io)?;
      self.file = Some(f);
    }
    self
      .file
      .as_ref()
      .ok_or_else(|| ObjErr::Backend("wal writer handle missing".into()))
  }

  pub(crate) async fn append_record(
    &mut self,
    cur_len: u64,
    rec: &CommitRecord,
    sync_policy: SyncPolicy,
  ) -> ObjResult<u64> {
    let frame = encode_wal_frame(rec)?;
    let add_len = frame.len() as u64;
    let file = self.ensure_file().await?;
    let (res, _) = file.write_all_at(frame, cur_len).await;
    if let Err(err) = res {
      self.file = None;
      return Err(map_io(err));
    }
    let sync_res = match sync_policy {
      SyncPolicy::Buffered => Ok(()),
      SyncPolicy::SyncData => file.sync_data().await,
      SyncPolicy::SyncAll => file.sync_all().await,
    };
    if let Err(err) = sync_res {
      self.file = None;
      return Err(map_io(err));
    }
    Ok(cur_len.saturating_add(add_len))
  }

  pub(crate) async fn truncate(&mut self, new_len: u64, sync_policy: SyncPolicy) -> ObjResult<()> {
    let file = self.ensure_file().await?;
    if let Err(err) = file.set_len(new_len).await {
      self.file = None;
      return Err(map_io(err));
    }
    let sync_res = match sync_policy {
      SyncPolicy::Buffered => Ok(()),
      SyncPolicy::SyncData => file.sync_data().await,
      SyncPolicy::SyncAll => file.sync_all().await,
    };
    if let Err(err) = sync_res {
      self.file = None;
      return Err(map_io(err));
    }
    Ok(())
  }
}

/// Truncates `path` to `new_len` bytes asynchronously, syncing according to `sync_policy`.
pub(crate) async fn truncate_wal(
  path: &Path,
  new_len: u64,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  let mut writer = WalWriter::new(path.to_path_buf());
  writer.truncate(new_len, sync_policy).await
}

fn validate_torn_header_prefix(prefix: &[u8]) -> ObjResult<()> {
  let magic_len = prefix.len().min(WAL_MAGIC.len());
  if prefix[..magic_len] != WAL_MAGIC[..magic_len] {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(WAL_MAGIC),
      actual: u32::from(prefix[0]),
    });
  }
  if let Some(&ver) = prefix.get(4)
    && ver != WAL_VERSION
  {
    return Err(ObjErr::Corrupt {
      expected: u32::from(WAL_VERSION),
      actual: u32::from(ver),
    });
  }
  if let Some(&flags) = prefix.get(5)
    && flags != WAL_FLAGS
  {
    return Err(ObjErr::Corrupt {
      expected: u32::from(WAL_FLAGS),
      actual: u32::from(flags),
    });
  }
  if prefix.get(6).is_some_and(|&b| b != 0) || prefix.get(7).is_some_and(|&b| b != 0) {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: 1,
    });
  }
  if prefix.len() >= 12
    && let Ok(len_val) = U32::ref_from_bytes(&prefix[8..12])
  {
    let len = len_val.get() as usize;
    if len == 0 || len > MAX_WAL_FRAME {
      return Err(ObjErr::Corrupt {
        expected: MAX_WAL_FRAME as u32,
        actual: len_val.get(),
      });
    }
  }
  Ok(())
}

fn is_eof_header_sector_tear(abs_frame_off: u64, remaining: &[u8], is_at_eof: bool) -> bool {
  if !is_at_eof {
    return false;
  }
  let align = SECTOR_ALIGN as u64;
  let start_sec = abs_frame_off / align;
  let next_sec_abs = (start_sec + 1) * align;
  let split = (next_sec_abs - abs_frame_off) as usize;
  split < WAL_HEAD_LEN
    && remaining.len() > split
    && validate_torn_header_prefix(&remaining[..split]).is_ok()
    && remaining[split..].iter().all(|&b| b == 0)
}

fn is_eof_sector_tear(
  abs_frame_off: u64,
  frame_bytes: &[u8],
  tail_after_frame: &[u8],
  is_at_eof: bool,
) -> bool {
  if !is_at_eof || !tail_after_frame.iter().all(|&b| b == 0) {
    return false;
  }
  let align = SECTOR_ALIGN as u64;
  let end_off = abs_frame_off.saturating_add(frame_bytes.len() as u64);
  let min_tear_off = abs_frame_off.saturating_add(WAL_HEAD_LEN as u64);
  let mut sec_off = ((abs_frame_off / align) + 1).saturating_mul(align);
  while sec_off < end_off {
    if sec_off >= min_tear_off {
      let split = (sec_off - abs_frame_off) as usize;
      if frame_bytes[split..].iter().all(|&b| b == 0) {
        return true;
      }
    }
    sec_off = sec_off.saturating_add(align);
  }
  false
}

async fn read_append_in_place(
  file: &File,
  win: &mut Vec<u8>,
  read_off: u64,
  take_len: usize,
) -> ObjResult<()> {
  if take_len == 0 {
    return Ok(());
  }
  let existing = win.len();
  let mut buf = take(win);
  buf.resize(existing + take_len, 0);
  let view = match Slice::new_mut_keep(buf, existing, existing + take_len) {
    Ok(v) => v,
    Err((err, back)) => {
      *win = back;
      win.truncate(existing);
      return Err(ObjErr::Backend(Box::from(err.to_string())));
    }
  };
  let (res, ret) = file.read_exact_at(view, read_off).await;
  *win = ret.into_inner();
  if let Err(err) = res {
    win.truncate(existing);
    return Err(map_io(err));
  }
  Ok(())
}

/// Streams WAL frames at or after `from_off` using a bounded 64 KiB aligned window.
///
/// Cleanly distinguishes torn EOF writes (partial frames, zero-filled unwritten sectors, or
/// sector-straddling EOF tears) from historical committed corruption (`Err(ObjErr::Corrupt)`).
pub(crate) async fn read_wal_tail_streaming<F>(
  path: &Path,
  from_off: u64,
  repair_torn_tail: bool,
  mut on_record: F,
) -> ObjResult<u64>
where
  F: FnMut(CommitRecord) -> ObjResult<()>,
{
  let file = match open_opt().read(true).open(path).await {
    Ok(f) => f,
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == ErrorKind::NotFound {
        return Ok(0);
      }
      return Err(ObjErr::Io(Box::new(io)));
    }
  };
  let stat = file.stat().await.map_err(map_io)?;
  if stat.size <= from_off {
    file.close().await.map_err(map_io)?;
    return Ok(stat.size);
  }

  let mut read_off = from_off;
  let mut valid_len = from_off;
  let mut win: Vec<u8> = Vec::new();
  let mut pos = 0_usize;

  loop {
    // Fill window when remaining buffered bytes cannot satisfy the next frame or header.
    let unread = stat.size.saturating_sub(read_off);
    if unread > 0 && win.len().saturating_sub(pos) < WAL_STREAM_WINDOW {
      if pos > 0 {
        win.copy_within(pos.., 0);
        win.truncate(win.len() - pos);
        pos = 0;
      }
      let existing = win.len();
      let want = (WAL_STREAM_WINDOW - existing).min(unread as usize);
      if want > 0 {
        if let Err(err) = read_append_in_place(&file, &mut win, read_off, want).await {
          let _ = file.close().await;
          return Err(err);
        }
        read_off = read_off.saturating_add(want as u64);
      }
    }

    if pos >= win.len() {
      break;
    }
    let mut is_at_eof = read_off >= stat.size;
    let avail = win.len() - pos;
    if avail < WAL_HEAD_LEN {
      if !is_at_eof {
        continue;
      }
      let tail = &win[pos..];
      if !tail.iter().all(|&b| b == 0)
        && let Err(err) = validate_torn_header_prefix(tail)
      {
        let _ = file.close().await;
        return Err(err);
      }
      break;
    }

    let hdr_bytes = &win[pos..pos + WAL_HEAD_LEN];
    let hdr = match WalFrameHeader::ref_from_bytes(hdr_bytes) {
      Ok(parsed) => parsed,
      Err(_) => {
        let _ = file.close().await;
        return Err(ObjErr::Corrupt {
          expected: WAL_HEAD_LEN as u32,
          actual: hdr_bytes.len() as u32,
        });
      }
    };
    if hdr.magic != WAL_MAGIC {
      if (is_at_eof && win[pos..].iter().all(|&b| b == 0))
        || is_eof_header_sector_tear(valid_len, &win[pos..], is_at_eof)
      {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: u32::from_le_bytes(WAL_MAGIC),
        actual: u32::from_le_bytes(hdr.magic),
      });
    }
    if hdr.version != WAL_VERSION {
      if is_eof_header_sector_tear(valid_len, &win[pos..], is_at_eof) {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: u32::from(WAL_VERSION),
        actual: u32::from(hdr.version),
      });
    }
    if hdr.flags != WAL_FLAGS {
      if is_eof_header_sector_tear(valid_len, &win[pos..], is_at_eof) {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: u32::from(WAL_FLAGS),
        actual: u32::from(hdr.flags),
      });
    }
    if hdr.reserved.get() != 0 {
      if is_eof_header_sector_tear(valid_len, &win[pos..], is_at_eof) {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: 0,
        actual: u32::from(hdr.reserved.get()),
      });
    }

    // Validate the independent header checksum before trusting `len` so a bit-flipped
    // mid-stream length can never masquerade as a torn EOF tail.
    let want_hdr_crc = hdr.hdr_crc32c.get();
    let got_hdr_crc = header_checksum(hdr);
    if got_hdr_crc != want_hdr_crc {
      if is_eof_header_sector_tear(valid_len, &win[pos..], is_at_eof) {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: want_hdr_crc,
        actual: got_hdr_crc,
      });
    }

    let len = hdr.len.get() as usize;
    if len > MAX_WAL_FRAME {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: MAX_WAL_FRAME as u32,
        actual: len as u32,
      });
    }
    let frame_len = match WAL_HEAD_LEN
      .checked_add(len)
      .and_then(|v| v.checked_add(WAL_TAIL_CRC_LEN))
    {
      Some(total) => total,
      None => {
        let _ = file.close().await;
        return Err(ObjErr::Corrupt {
          expected: MAX_WAL_FRAME as u32,
          actual: u32::MAX,
        });
      }
    };

    if avail < frame_len {
      if !is_at_eof {
        // Grow buffer to pull the remainder of this validated oversized frame.
        if pos > 0 {
          win.copy_within(pos.., 0);
          win.truncate(win.len() - pos);
          pos = 0;
        }
        let need = frame_len - win.len();
        let unread_now = stat.size.saturating_sub(read_off) as usize;
        let take_len = need.min(unread_now);
        if take_len > 0 {
          if let Err(err) = read_append_in_place(&file, &mut win, read_off, take_len).await {
            let _ = file.close().await;
            return Err(err);
          }
          read_off = read_off.saturating_add(take_len as u64);
          is_at_eof = read_off >= stat.size;
        }
      }
      if win.len() - pos < frame_len {
        if is_at_eof {
          break;
        }
        let _ = file.close().await;
        return Err(ObjErr::Corrupt {
          expected: frame_len as u32,
          actual: (win.len() - pos) as u32,
        });
      }
    }

    let payload_start = pos + WAL_HEAD_LEN;
    let payload_end = payload_start + len;
    let payload = &win[payload_start..payload_end];
    let tail_crc_bytes = &win[payload_end..pos + frame_len];
    if let Err(err) = verify_crc32c_tail(payload, tail_crc_bytes) {
      if is_eof_sector_tear(
        valid_len,
        &win[pos..pos + frame_len],
        &win[pos + frame_len..],
        is_at_eof,
      ) {
        break;
      }
      let _ = file.close().await;
      return Err(err);
    }

    let record: CommitRecord = match icode::decode(payload) {
      Ok(r) => r,
      Err(_) => {
        let _ = file.close().await;
        return Err(ObjErr::Corrupt {
          expected: u32::from(WAL_VERSION),
          actual: 0,
        });
      }
    };
    if let CommitOp::Publish {
      key, meta_flags, ..
    } = &record.op
    {
      if key.len() > usize::from(u16::MAX) {
        let _ = file.close().await;
        return Err(ObjErr::Corrupt {
          expected: u32::from(u16::MAX),
          actual: key.len().min(u32::MAX as usize) as u32,
        });
      }
      if let Err(err) = unpack_meta_flags(*meta_flags) {
        let _ = file.close().await;
        return Err(err);
      }
    }
    if let Err(err) = on_record(record) {
      let _ = file.close().await;
      return Err(err);
    }
    pos += frame_len;
    valid_len = valid_len.saturating_add(frame_len as u64);
  }

  file.close().await.map_err(map_io)?;
  if repair_torn_tail && valid_len < stat.size {
    truncate_wal(path, valid_len, SyncPolicy::SyncAll).await?;
  }
  Ok(valid_len)
}
