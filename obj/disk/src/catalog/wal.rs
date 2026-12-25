//! Resident-handle CRC32C-framed commit WAL (`catalog.wal`) with streaming aligned recovery.

use std::{
  io::{Error as StdIoError, ErrorKind},
  path::{Path, PathBuf},
};

use anydb_spi_obj::{ChecksumAlg, ChecksumHasher, ObjErr, ObjResult};
use hio::fs::{File, open_opt};

use crate::{
  catalog::{CommitOp, CommitRecord},
  cfg::SyncPolicy,
  format::{SECTOR_ALIGN, unpack_meta_flags},
};

/// Magic prefix identifying a unified catalog WAL frame.
const WAL_MAGIC: [u8; 4] = *b"CWAL";
/// WAL frame format version byte (v3 stores `stored_len` + `key_len` in publish records).
const WAL_VERSION: u8 = 3;
/// Reserved flags byte.
const WAL_FLAGS: u8 = 0;
/// Fixed header byte length (`magic + ver + flags + len + crc32`).
const WAL_HEAD_LEN: usize = 4 + 1 + 1 + 4 + 4;
/// Upper bound rejecting corrupt oversized frame lengths before allocation.
const MAX_WAL_FRAME: usize = 16 * 1024 * 1024;
/// Aligned streaming recovery window size (64 KiB).
const WAL_STREAM_WINDOW: usize = 64 * 1024;

fn map_io(err: impl Into<StdIoError>) -> ObjErr {
  let io = err.into();
  if io.kind() == ErrorKind::NotFound {
    ObjErr::NotFound
  } else {
    ObjErr::Io(Box::new(io))
  }
}

fn frame_checksum(len: u32, payload: &[u8]) -> u32 {
  let mut h = ChecksumHasher::new(ChecksumAlg::Crc32c);
  h.update(&[WAL_VERSION, WAL_FLAGS]);
  h.update(&len.to_le_bytes());
  h.update(payload);
  h.finalize().value
}

/// Encodes one [`CommitRecord`] into a CRC32C-protected WAL frame.
pub(crate) fn encode_wal_frame(rec: &CommitRecord) -> ObjResult<Vec<u8>> {
  let payload = icode::encode(rec);
  if payload.len() > MAX_WAL_FRAME {
    return Err(ObjErr::PayloadTooLarge {
      limit: MAX_WAL_FRAME,
      actual: payload.len(),
    });
  }
  let len = payload.len() as u32;
  let csum = frame_checksum(len, &payload);
  let mut out = Vec::with_capacity(WAL_HEAD_LEN + payload.len());
  out.extend_from_slice(&WAL_MAGIC);
  out.push(WAL_VERSION);
  out.push(WAL_FLAGS);
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(&csum.to_le_bytes());
  out.extend_from_slice(&payload);
  Ok(out)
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
  let start_sec = abs_frame_off / align;
  let end_sec = end_off.saturating_sub(1) / align;
  if end_sec <= start_sec {
    return false;
  }
  let next_sec_abs = (start_sec + 1) * align;
  let split = (next_sec_abs - abs_frame_off) as usize;
  split < frame_bytes.len() && frame_bytes[split..].iter().all(|&b| b == 0)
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
        let mut chunk = vec![0_u8; want];
        let (res, filled) = file.read_exact_at(chunk, read_off).await;
        if let Err(err) = res {
          let _ = file.close().await;
          return Err(map_io(err));
        }
        chunk = filled;
        win.extend_from_slice(&chunk);
        read_off = read_off.saturating_add(want as u64);
      }
    }

    if pos >= win.len() {
      break;
    }
    let is_at_eof = read_off >= stat.size;
    let avail = win.len() - pos;
    if avail < WAL_HEAD_LEN {
      if !is_at_eof {
        continue;
      }
      break;
    }

    let hdr = &win[pos..pos + WAL_HEAD_LEN];
    if hdr[0..4] != WAL_MAGIC {
      if is_at_eof && win[pos..].iter().all(|&b| b == 0) {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: u32::from_le_bytes(WAL_MAGIC),
        actual: u32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]),
      });
    }
    if hdr[4] != WAL_VERSION {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: u32::from(WAL_VERSION),
        actual: u32::from(hdr[4]),
      });
    }
    if hdr[5] != WAL_FLAGS {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: u32::from(WAL_FLAGS),
        actual: u32::from(hdr[5]),
      });
    }
    let len = u32::from_le_bytes([hdr[6], hdr[7], hdr[8], hdr[9]]) as usize;
    if len > MAX_WAL_FRAME {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: MAX_WAL_FRAME as u32,
        actual: len as u32,
      });
    }
    let want_crc = u32::from_le_bytes([hdr[10], hdr[11], hdr[12], hdr[13]]);
    let frame_len = WAL_HEAD_LEN.checked_add(len).ok_or(ObjErr::Corrupt {
      expected: MAX_WAL_FRAME as u32,
      actual: u32::MAX,
    })?;

    if avail < frame_len {
      if is_at_eof {
        break;
      }
      // Grow buffer to pull the remainder of this oversized frame.
      if pos > 0 {
        win.copy_within(pos.., 0);
        win.truncate(win.len() - pos);
        pos = 0;
      }
      let need = frame_len - win.len();
      let unread_now = stat.size.saturating_sub(read_off) as usize;
      let take = need.min(unread_now);
      if take == 0 {
        break;
      }
      let (res, filled) = file.read_exact_at(vec![0_u8; take], read_off).await;
      if let Err(err) = res {
        let _ = file.close().await;
        return Err(map_io(err));
      }
      win.extend_from_slice(&filled);
      read_off = read_off.saturating_add(take as u64);
      if win.len() < frame_len {
        break;
      }
    }

    let payload = &win[pos + WAL_HEAD_LEN..pos + frame_len];
    let got_crc = frame_checksum(len as u32, payload);
    if got_crc != want_crc {
      if is_eof_sector_tear(
        valid_len,
        &win[pos..pos + frame_len],
        &win[pos + frame_len..],
        is_at_eof,
      ) {
        break;
      }
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: want_crc,
        actual: got_crc,
      });
    }

    let record: CommitRecord = match icode::decode(payload) {
      Ok(r) => r,
      Err(_) => {
        let _ = file.close().await;
        return Err(ObjErr::Corrupt {
          expected: want_crc,
          actual: 0,
        });
      }
    };
    if let CommitOp::Publish {
      checksum_alg,
      meta_flags,
      ..
    } = &record.op
    {
      if let Err(err) = ChecksumAlg::from_tag(*checksum_alg) {
        let _ = file.close().await;
        return Err(err);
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
