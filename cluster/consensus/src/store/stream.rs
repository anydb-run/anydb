//! Aligned streaming WAL/checkpoint reader, tail scanner, and positional writer.

use hio_buf::AlignedBuf;
use hio_trait::FsDriver;
use quepaxa_io::PersistRecord;

use super::{STREAM_READ_WINDOW_BYTE, map_io};
use crate::{
  codec::{
    FRAME_MAGIC, FrameExpect, FrameStep, WAL_FRAME_HEADER_LEN, WalHeaderInfo, WalIdentity,
    is_torn_frame_tail, probe_frame_header, try_decode_wal_frame,
  },
  error::{DriverErr, DriverResult},
};

pub(super) struct StreamLoadOut {
  pub(super) last_epoch: u64,
  pub(super) records: Vec<PersistRecord>,
  pub(super) valid_len: u64,
  pub(super) next_seq: u64,
  pub(super) tail_crc: u32,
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

async fn scan_wal_headers<D: FsDriver, P>(
  driver: &D,
  file: &D::File,
  initial: Vec<u8>,
  mut file_off: u64,
  eof: bool,
  mut predicate: P,
) -> DriverResult<bool>
where
  P: FnMut(&WalHeaderInfo) -> bool,
{
  let mut window = Vec::new();
  if !initial.is_empty() && scan_window(&mut window, &initial, &mut predicate) {
    return Ok(true);
  }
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
      if scan_window(&mut window, &abuf[..n], &mut predicate) {
        return Ok(true);
      }
    }
  }
  Ok(false)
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
  let mut out = Vec::new();
  let mut eof = false;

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
      let step = match try_decode_wal_frame(&buf[pos..], expect) {
        Ok(step) => step,
        Err(err) => {
          if is_checkpoint {
            return Err(err);
          }
          // Confirm whether the file actually ends here before classifying an EOF tear;
          // a single read that did not yet observe `n == 0` still leaves `eof == false`.
          let at_eof = if eof {
            true
          } else {
            abuf.clear();
            let (res, returned) = driver.file_read_at(file, abuf, file_off).await;
            abuf = returned;
            let n = res.map_err(map_io)?;
            if n == 0 {
              eof = true;
              true
            } else {
              file_off = file_off.saturating_add(n as u64);
              buf.extend_from_slice(&abuf[..n]);
              false
            }
          };
          // Do not filter by a corrupted frame's own stored hdr_crc; a flipped hdr_crc
          // would hide valid subsequent frames and cause premature tail truncation.
          let has_later = scan_wal_headers(
            driver,
            file,
            buf[pos..].to_vec(),
            file_off,
            at_eof,
            |info| {
              info.cluster_id == identity.cluster_id
                && info.replica_id == identity.replica_id
                && !info.is_checkpoint
                && info.frame_seq == next_seq.saturating_add(1)
            },
          )
          .await?;
          if has_later {
            return Err(err);
          }
          if is_torn_frame_tail(valid_len, &buf[pos..], at_eof, expect) {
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
          let has_later = scan_wal_headers(driver, file, rem.to_vec(), file_off, eof, |info| {
            info.cluster_id == identity.cluster_id
              && info.replica_id == identity.replica_id
              && !info.is_checkpoint
              && info.frame_seq == next_seq.saturating_add(1)
          })
          .await?;
          if has_later {
            return Err(DriverErr::CorruptRecord(
              "wal frame after truncated tail".into(),
            ));
          }
          if is_torn_frame_tail(valid_len, rem, eof, expect) {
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
          let has_cont =
            scan_wal_headers(driver, file, buf[pos..].to_vec(), file_off, eof, |info| {
              info.cluster_id == identity.cluster_id
                && info.replica_id == identity.replica_id
                && !info.is_checkpoint
                && info.frame_seq == next_seq
                && info.parent_crc == tail_crc
            })
            .await?;
          if has_cont {
            return Err(DriverErr::CorruptRecord("wal frame after zero tail".into()));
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
