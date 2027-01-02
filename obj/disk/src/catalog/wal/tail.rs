//! Bounded streaming WAL tail reader with torn-EOF classification and aligned recovery.

use core::mem::take;
use std::path::{Path, PathBuf};

use anydb_spi_obj::{ObjErr, ObjResult};
use hio_buf::Slice;
use hio_fs::{OpenOpt, is_eof_header_sector_tear, is_eof_sector_tear};
use zerocopy::{FromBytes, little_endian::U32};

use super::{
  MAX_WAL_FRAME, WAL_FLAGS, WAL_HEAD_LEN, WAL_MAGIC, WAL_STREAM_WINDOW, WAL_TAIL_CRC_LEN,
  WAL_VERSION, WalFrameHeader, WalWriter, corrupt, header_checksum, map_io,
};
use crate::{
  HioFile as File,
  catalog::{CommitOp, CommitRecord, format::verify_crc32c_tail},
  cfg::SyncPolicy,
  current_driver_obj,
  format::unpack_meta_flags,
};

async fn close_err(file: File, err: ObjErr) -> ObjErr {
  // reason: preserve original failure after best-effort close
  let _ = file.close().await;
  err
}

fn validate_torn_header_prefix(prefix: &[u8]) -> ObjResult<()> {
  let magic_len = prefix.len().min(WAL_MAGIC.len());
  if prefix[..magic_len] != WAL_MAGIC[..magic_len] {
    return Err(corrupt(u32::from_le_bytes(WAL_MAGIC), u32::from(prefix[0])));
  }
  if let Some(&ver) = prefix.get(4)
    && ver != WAL_VERSION
  {
    return Err(corrupt(u32::from(WAL_VERSION), u32::from(ver)));
  }
  if let Some(&flags) = prefix.get(5)
    && flags != WAL_FLAGS
  {
    return Err(corrupt(u32::from(WAL_FLAGS), u32::from(flags)));
  }
  if prefix.get(6).is_some_and(|&b| b != 0) || prefix.get(7).is_some_and(|&b| b != 0) {
    return Err(corrupt(0, 1));
  }
  if prefix.len() >= 12
    && let Ok(len_val) = U32::ref_from_bytes(&prefix[8..12])
  {
    let len = len_val.get() as usize;
    if len == 0 || len > MAX_WAL_FRAME {
      return Err(corrupt(MAX_WAL_FRAME as u32, len_val.get()));
    }
  }
  Ok(())
}

async fn read_append_in_place(
  file: &File,
  win: &mut Vec<u8>,
  read_off: u64,
  win_len: usize,
  take_len: usize,
) -> ObjResult<()> {
  if take_len == 0 {
    return Ok(());
  }
  let buf = take(win);
  let view = match Slice::new_mut_keep(buf, win_len, win_len + take_len) {
    Ok(v) => v,
    Err((err, back)) => {
      *win = back;
      return Err(ObjErr::Backend(Box::from(err.to_string())));
    }
  };
  let (res, ret) = file.read_exact_at(view, read_off).await;
  *win = ret.into_inner();
  if let Err(err) = res {
    return Err(map_io(err));
  }
  Ok(())
}

/// Bounded 64 KiB sliding-window streaming reader yielding validated WAL frames one at a time.
pub(crate) struct WalTailReader {
  path: PathBuf,
  repair_torn_tail: bool,
  file: Option<File>,
  stat_size: u64,
  read_off: u64,
  valid_len: u64,
  win: Vec<u8>,
  win_len: usize,
  pos: usize,
  eof_done: bool,
}

impl WalTailReader {
  pub(crate) async fn open(path: &Path, from_off: u64, repair_torn_tail: bool) -> ObjResult<Self> {
    let file = OpenOpt::new(current_driver_obj()?)
      .read(true)
      .open(path)
      .await
      .map_err(map_io)?;
    let stat = match file.stat().await {
      Ok(s) => s,
      Err(err) => return Err(close_err(file, map_io(err)).await),
    };
    if stat.size <= from_off {
      file.close().await.map_err(map_io)?;
      return Ok(Self {
        path: path.to_path_buf(),
        repair_torn_tail,
        file: None,
        stat_size: stat.size,
        read_off: stat.size,
        valid_len: stat.size,
        win: Vec::new(),
        win_len: 0,
        pos: 0,
        eof_done: true,
      });
    }
    Ok(Self {
      path: path.to_path_buf(),
      repair_torn_tail,
      file: Some(file),
      stat_size: stat.size,
      read_off: from_off,
      valid_len: from_off,
      win: vec![0_u8; WAL_STREAM_WINDOW],
      win_len: 0,
      pos: 0,
      eof_done: false,
    })
  }

  async fn fail(&mut self, err: ObjErr) -> ObjErr {
    self.eof_done = true;
    if let Some(file) = self.file.take() {
      return close_err(file, err).await;
    }
    err
  }

  pub(crate) async fn close_quiet(&mut self) {
    self.eof_done = true;
    if let Some(file) = self.file.take() {
      let _ = file.close().await;
    }
  }

  pub(crate) async fn next_record(&mut self) -> ObjResult<Option<CommitRecord>> {
    loop {
      if self.eof_done {
        return Ok(None);
      }
      let Some(file) = self.file.as_ref() else {
        self.eof_done = true;
        return Ok(None);
      };
      let unread = self.stat_size.saturating_sub(self.read_off);
      if unread > 0 && self.win_len.saturating_sub(self.pos) < WAL_STREAM_WINDOW {
        if self.pos > 0 {
          self.win.copy_within(self.pos..self.win_len, 0);
          self.win_len -= self.pos;
          self.pos = 0;
        }
        let existing = self.win_len;
        let want = (WAL_STREAM_WINDOW - existing).min(unread as usize);
        if want > 0 {
          let read_res =
            read_append_in_place(file, &mut self.win, self.read_off, existing, want).await;
          if let Err(err) = read_res {
            return Err(self.fail(err).await);
          }
          self.win_len = existing + want;
          self.read_off = self.read_off.saturating_add(want as u64);
        }
      }

      if self.pos >= self.win_len {
        self.eof_done = true;
        return Ok(None);
      }
      let mut is_at_eof = self.read_off >= self.stat_size;
      let avail = self.win_len - self.pos;
      if avail < WAL_HEAD_LEN {
        if !is_at_eof {
          continue;
        }
        let tail = &self.win[self.pos..self.win_len];
        if !tail.iter().all(|&b| b == 0)
          && let Err(err) = validate_torn_header_prefix(tail)
        {
          return Err(self.fail(err).await);
        }
        self.eof_done = true;
        return Ok(None);
      }

      let hdr_bytes = &self.win[self.pos..self.pos + WAL_HEAD_LEN];
      let hdr = match WalFrameHeader::ref_from_bytes(hdr_bytes) {
        Ok(parsed) => parsed,
        Err(_) => {
          return Err(
            self
              .fail(corrupt(WAL_HEAD_LEN as u32, hdr_bytes.len() as u32))
              .await,
          );
        }
      };
      if hdr.magic != WAL_MAGIC {
        if (is_at_eof && self.win[self.pos..self.win_len].iter().all(|&b| b == 0))
          || is_eof_header_sector_tear(
            self.valid_len,
            &self.win[self.pos..self.win_len],
            is_at_eof,
            WAL_HEAD_LEN,
            |prefix| validate_torn_header_prefix(prefix).is_ok(),
          )
        {
          self.eof_done = true;
          return Ok(None);
        }
        let err = corrupt(u32::from_le_bytes(WAL_MAGIC), u32::from_le_bytes(hdr.magic));
        return Err(self.fail(err).await);
      }
      let hdr_err = if hdr.version != WAL_VERSION {
        Some(corrupt(u32::from(WAL_VERSION), u32::from(hdr.version)))
      } else if hdr.flags != WAL_FLAGS {
        Some(corrupt(u32::from(WAL_FLAGS), u32::from(hdr.flags)))
      } else if hdr.reserved.get() != 0 {
        Some(corrupt(0, u32::from(hdr.reserved.get())))
      } else {
        let want = hdr.hdr_crc32c.get();
        let got = header_checksum(hdr);
        (got != want).then(|| corrupt(want, got))
      };
      if let Some(err) = hdr_err {
        if is_eof_header_sector_tear(
          self.valid_len,
          &self.win[self.pos..self.win_len],
          is_at_eof,
          WAL_HEAD_LEN,
          |prefix| validate_torn_header_prefix(prefix).is_ok(),
        ) {
          self.eof_done = true;
          return Ok(None);
        }
        return Err(self.fail(err).await);
      }

      let len = hdr.len.get() as usize;
      if len > MAX_WAL_FRAME {
        return Err(self.fail(corrupt(MAX_WAL_FRAME as u32, len as u32)).await);
      }
      let frame_len = match WAL_HEAD_LEN
        .checked_add(len)
        .and_then(|v| v.checked_add(WAL_TAIL_CRC_LEN))
      {
        Some(total) => total,
        None => return Err(self.fail(corrupt(MAX_WAL_FRAME as u32, u32::MAX)).await),
      };

      if avail < frame_len {
        if !is_at_eof {
          if self.pos > 0 {
            self.win.copy_within(self.pos..self.win_len, 0);
            self.win_len -= self.pos;
            self.pos = 0;
          }
          if frame_len > self.win.len() {
            self.win.resize(frame_len, 0);
          }
          let need = frame_len - self.win_len;
          let unread_now = self.stat_size.saturating_sub(self.read_off) as usize;
          let take_len = need.min(unread_now);
          if take_len > 0 {
            let Some(file) = self.file.as_ref() else {
              return Err(self.fail(corrupt(frame_len as u32, 0)).await);
            };
            let read_res =
              read_append_in_place(file, &mut self.win, self.read_off, self.win_len, take_len)
                .await;
            if let Err(err) = read_res {
              return Err(self.fail(err).await);
            }
            self.win_len += take_len;
            self.read_off = self.read_off.saturating_add(take_len as u64);
            is_at_eof = self.read_off >= self.stat_size;
          }
        }
        if self.win_len - self.pos < frame_len {
          if is_at_eof {
            self.eof_done = true;
            return Ok(None);
          }
          let rem = (self.win_len - self.pos) as u32;
          return Err(self.fail(corrupt(frame_len as u32, rem)).await);
        }
      }

      let payload_start = self.pos + WAL_HEAD_LEN;
      let payload_end = payload_start + len;
      let payload = &self.win[payload_start..payload_end];
      let tail_crc_bytes = &self.win[payload_end..self.pos + frame_len];
      if let Err(err) = verify_crc32c_tail(payload, tail_crc_bytes) {
        if is_eof_sector_tear(
          self.valid_len,
          &self.win[self.pos..self.pos + frame_len],
          &self.win[self.pos + frame_len..self.win_len],
          is_at_eof,
          WAL_HEAD_LEN,
        ) {
          self.eof_done = true;
          return Ok(None);
        }
        return Err(self.fail(err).await);
      }

      let record: CommitRecord = match icode::decode(payload) {
        Ok(r) => r,
        Err(_) => return Err(self.fail(corrupt(u32::from(WAL_VERSION), 0)).await),
      };
      if let CommitOp::Publish {
        key, meta_flags, ..
      }
      | CommitOp::SegRelocated {
        key, meta_flags, ..
      } = &record.op
      {
        if key.len() > usize::from(u16::MAX) {
          let err = corrupt(u32::from(u16::MAX), key.len().min(u32::MAX as usize) as u32);
          return Err(self.fail(err).await);
        }
        if let Err(err) = unpack_meta_flags(*meta_flags) {
          return Err(self.fail(err).await);
        }
      }
      self.pos += frame_len;
      self.valid_len = self.valid_len.saturating_add(frame_len as u64);
      return Ok(Some(record));
    }
  }

  pub(crate) async fn finish(mut self) -> ObjResult<u64> {
    if let Some(file) = self.file.take() {
      file.close().await.map_err(map_io)?;
    }
    if self.repair_torn_tail && self.valid_len < self.stat_size {
      // Initialization-only truncation: runs before any runtime witness publication.
      WalWriter::new(self.path)
        .truncate_init_only(self.valid_len, SyncPolicy::SyncAll)
        .await?;
    }
    Ok(self.valid_len)
  }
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
  let mut reader = WalTailReader::open(path, from_off, repair_torn_tail).await?;
  while let Some(record) = reader.next_record().await? {
    if let Err(err) = on_record(record) {
      reader.close_quiet().await;
      return Err(err);
    }
  }
  reader.finish().await
}
