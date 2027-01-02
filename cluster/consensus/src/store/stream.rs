//! Aligned streaming WAL/checkpoint reader, tail scanner, and positional writer.

use hio_buf::AlignedBuf;
use hio_trait::FsDriver;
use ihash::HashMap;
use quepaxa_io::{PersistRecord, ValueKey};

use super::{STREAM_READ_WINDOW_BYTE, map_io};
use crate::{
  codec::{
    DataDigest, FRAME_MAGIC, FrameExpect, FrameStep, WAL_FRAME_HEADER_LEN, WalHeaderInfo,
    WalIdentity, WalReadDedup, is_same_wal_later_frame, is_torn_frame_tail, probe_frame_header,
    try_decode_wal_frame,
  },
  error::{DriverErr, DriverResult},
};

pub(super) struct StreamLoadOut {
  pub(super) last_epoch: u64,
  pub(super) records: Vec<PersistRecord>,
  pub(super) valid_len: u64,
  pub(super) next_seq: u64,
  pub(super) tail_crc: u32,
  pub(super) all_obsolete: bool,
  pub(super) dedup_digests: HashMap<ValueKey, DataDigest>,
}

fn scan_window(
  window: &mut Vec<u8>,
  chunk: &[u8],
  predicate: &mut impl FnMut(&WalHeaderInfo) -> bool,
) -> bool {
  window.extend_from_slice(chunk);
  let mut i = 0_usize;
  while i + WAL_FRAME_HEADER_LEN <= window.len() {
    if window[i..i + FRAME_MAGIC.len()] == FRAME_MAGIC
      && let Some(info) = probe_frame_header(&window[i..])
      && predicate(&info)
    {
      return true;
    }
    i += 1;
  }
  let keep = WAL_FRAME_HEADER_LEN - 1;
  if window.len() > keep {
    let drop_len = window.len() - keep;
    window.drain(..drop_len);
  }
  false
}

struct WalTailScan {
  has_later: bool,
  disk_tail_all_zero: bool,
}

/// Streams from `initial` and any remaining on-disk bytes through true EOF (`n == 0`)
/// using a fixed 64 KiB aligned window, without growing the caller's decode buffer.
async fn scan_wal_tail<D: FsDriver, P>(
  driver: &D,
  file: &D::File,
  initial: &[u8],
  mut file_off: u64,
  eof: bool,
  mut predicate: P,
) -> DriverResult<WalTailScan>
where
  P: FnMut(&WalHeaderInfo) -> bool,
{
  let mut window = Vec::with_capacity(WAL_FRAME_HEADER_LEN + STREAM_READ_WINDOW_BYTE);
  for chunk in initial.chunks(STREAM_READ_WINDOW_BYTE) {
    if scan_window(&mut window, chunk, &mut predicate) {
      return Ok(WalTailScan {
        has_later: true,
        disk_tail_all_zero: false,
      });
    }
  }
  let mut disk_tail_all_zero = true;
  if !eof {
    let mut abuf = AlignedBuf::try_with_cap(STREAM_READ_WINDOW_BYTE)
      .map_err(|_| DriverErr::Io("failed to allocate aligned tail scan window".into()))?;
    loop {
      abuf.clear();
      let (res, returned) = driver.file_read_at(file, abuf, file_off).await;
      abuf = returned;
      let n = res.map_err(map_io)?;
      if n == 0 {
        break;
      }
      file_off = file_off.saturating_add(n as u64);
      let chunk = &abuf[..n];
      if disk_tail_all_zero && chunk.iter().any(|&b| b != 0) {
        disk_tail_all_zero = false;
      }
      if scan_window(&mut window, chunk, &mut predicate) {
        return Ok(WalTailScan {
          has_later: true,
          disk_tail_all_zero: false,
        });
      }
    }
  }
  Ok(WalTailScan {
    has_later: false,
    disk_tail_all_zero,
  })
}

pub(super) async fn read_stream_aligned<D: FsDriver>(
  driver: &D,
  file: &D::File,
  min_epoch: u64,
  identity: WalIdentity,
  is_checkpoint: bool,
) -> DriverResult<StreamLoadOut> {
  let mut abuf = AlignedBuf::try_with_cap(STREAM_READ_WINDOW_BYTE)
    .map_err(|_| DriverErr::Io("failed to allocate aligned stream read window".into()))?;
  let mut buf = Vec::new();
  let mut pos = 0_usize;
  let mut file_off = 0_u64;
  let mut valid_len = 0_u64;
  let mut next_seq = 0_u64;
  let mut tail_crc = 0_u32;
  let mut last_epoch = 0_u64;
  let mut frame_cnt = 0_u64;
  let mut saw_kept_frame = false;
  let mut out = Vec::new();
  let mut eof = false;
  let mut dedup = WalReadDedup::default();

  'outer: loop {
    if !eof {
      abuf.clear();
      let (res, returned) = driver.file_read_at(file, abuf, file_off).await;
      abuf = returned;
      let n = res.map_err(map_io)?;
      if n == 0 {
        eof = true;
      } else {
        file_off = file_off.saturating_add(n as u64);
        buf.extend_from_slice(&abuf[..n]);
      }
    }
    let mut stopped = false;
    while pos < buf.len() {
      let expect = FrameExpect {
        identity,
        frame_seq: next_seq,
        parent_crc: tail_crc,
        is_checkpoint,
      };
      let step = match try_decode_wal_frame(&buf[pos..], expect, &mut dedup) {
        Ok(step) => step,
        Err(err) => {
          if is_checkpoint {
            return Err(err);
          }
          // Skip byte 0 of `&buf[pos..]` so a sector-torn final frame's own intact header
          // does not mask itself as a later valid frame; scan every later byte through EOF.
          let tail = scan_wal_tail(driver, file, &buf[pos + 1..], file_off, eof, |info| {
            is_same_wal_later_frame(identity, next_seq, info)
          })
          .await?;
          if tail.has_later || !tail.disk_tail_all_zero {
            return Err(err);
          }
          if is_torn_frame_tail(valid_len, &buf[pos..], true, expect) {
            stopped = true;
            break;
          }
          return Err(err);
        }
      };
      match step {
        FrameStep::NeedMore => {
          if !eof {
            break;
          }
          if is_checkpoint {
            stopped = true;
            break;
          }
          let rem = &buf[pos..];
          if rem.iter().all(|&b| b == 0) {
            stopped = true;
            break;
          }
          let tail = scan_wal_tail(driver, file, &rem[1..], file_off, eof, |info| {
            is_same_wal_later_frame(identity, next_seq, info)
          })
          .await?;
          if tail.has_later {
            return Err(DriverErr::CorruptRecord(
              "wal frame after truncated tail".into(),
            ));
          }
          if tail.disk_tail_all_zero && is_torn_frame_tail(valid_len, rem, eof, expect) {
            stopped = true;
            break;
          }
          return Err(DriverErr::CorruptRecord("truncated frame header".into()));
        }
        FrameStep::ZeroTail => {
          if is_checkpoint {
            return Err(DriverErr::CorruptRecord(
              "truncated checkpoint frame".into(),
            ));
          }
          let rem = &buf[pos..];
          let tail = scan_wal_tail(
            driver,
            file,
            &rem[WAL_FRAME_HEADER_LEN..],
            file_off,
            eof,
            |info| is_same_wal_later_frame(identity, next_seq, info),
          )
          .await?;
          if tail.has_later {
            return Err(DriverErr::CorruptRecord("wal frame after zero tail".into()));
          }
          if rem[WAL_FRAME_HEADER_LEN..].iter().any(|&b| b != 0) || !tail.disk_tail_all_zero {
            return Err(DriverErr::CorruptRecord(
              "non-zero bytes after zero tail".into(),
            ));
          }
          stopped = true;
          break;
        }
        FrameStep::Ok {
          epoch,
          frame_seq,
          hdr_crc,
          records,
          consumed,
        } => {
          frame_cnt = frame_cnt.saturating_add(1);
          last_epoch = epoch;
          if is_checkpoint || epoch >= min_epoch {
            saw_kept_frame = true;
            out.extend(records);
          }
          pos = pos.saturating_add(consumed);
          valid_len = valid_len.saturating_add(consumed as u64);
          next_seq = frame_seq.saturating_add(1);
          tail_crc = hdr_crc;
        }
      }
    }
    if stopped || eof {
      break 'outer;
    }
    if pos > 0 {
      let rem = buf.len() - pos;
      if rem > 0 {
        buf.copy_within(pos.., 0);
      }
      buf.truncate(rem);
      pos = 0;
    }
  }

  if is_checkpoint {
    let rem = &buf[pos..];
    if frame_cnt != 1 || !rem.is_empty() {
      return Err(DriverErr::CorruptRecord(
        if frame_cnt == 0 {
          "truncated checkpoint frame"
        } else {
          "unexpected trailing bytes in checkpoint"
        }
        .into(),
      ));
    }
  }

  Ok(StreamLoadOut {
    last_epoch,
    records: out,
    valid_len,
    next_seq,
    tail_crc,
    all_obsolete: !is_checkpoint && frame_cnt > 0 && !saw_kept_frame,
    dedup_digests: dedup.into_digests(),
  })
}

pub(crate) async fn write_all_at<D: FsDriver>(
  driver: &D,
  file: &D::File,
  mut buf: Vec<u8>,
  mut off: u64,
) -> DriverResult<()> {
  while !buf.is_empty() {
    let (res, returned) = driver.file_write_at(file, buf, off).await;
    let n = res.map_err(map_io)?;
    if n == 0 {
      return Err(DriverErr::Io("short write of zero bytes".into()));
    }
    off = off.saturating_add(n as u64);
    if n >= returned.len() {
      break;
    }
    buf = returned;
    buf.drain(..n);
  }
  Ok(())
}
