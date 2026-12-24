//! CRC32C-framed unified commit WAL (`catalog.wal`) for object publishes, tombstones, and fences.

use std::{
  io::{Error as StdIoError, ErrorKind},
  path::Path,
};

use anydb_spi_obj::{ChecksumAlg, ChecksumHasher, ObjErr, ObjResult};
use hio::fs::open_opt;

use crate::{
  catalog::{CommitOp, CommitRecord},
  cfg::SyncPolicy,
  format::unpack_meta_flags,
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

enum FrameDecodeOut {
  Ok {
    record: CommitRecord,
    consumed: usize,
  },
  Truncated,
}

fn decode_one_frame(bytes: &[u8]) -> ObjResult<FrameDecodeOut> {
  if bytes.len() < WAL_HEAD_LEN {
    return Ok(FrameDecodeOut::Truncated);
  }
  if bytes[0..4] != WAL_MAGIC {
    return Err(ObjErr::Corrupt {
      expected: u32::from_le_bytes(WAL_MAGIC),
      actual: u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
    });
  }
  if bytes[4] != WAL_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(WAL_VERSION),
      actual: u32::from(bytes[4]),
    });
  }
  if bytes[5] != WAL_FLAGS {
    return Err(ObjErr::Corrupt {
      expected: u32::from(WAL_FLAGS),
      actual: u32::from(bytes[5]),
    });
  }
  let len = u32::from_le_bytes([bytes[6], bytes[7], bytes[8], bytes[9]]) as usize;
  if len > MAX_WAL_FRAME {
    return Err(ObjErr::Corrupt {
      expected: MAX_WAL_FRAME as u32,
      actual: len as u32,
    });
  }
  let want_crc = u32::from_le_bytes([bytes[10], bytes[11], bytes[12], bytes[13]]);
  let end = WAL_HEAD_LEN.checked_add(len).ok_or(ObjErr::Corrupt {
    expected: MAX_WAL_FRAME as u32,
    actual: u32::MAX,
  })?;
  if bytes.len() < end {
    return Ok(FrameDecodeOut::Truncated);
  }
  let payload = &bytes[WAL_HEAD_LEN..end];
  let got_crc = frame_checksum(len as u32, payload);
  if got_crc != want_crc {
    return Err(ObjErr::Corrupt {
      expected: want_crc,
      actual: got_crc,
    });
  }
  let record: CommitRecord = icode::decode(payload).map_err(|_| ObjErr::Corrupt {
    expected: want_crc,
    actual: 0,
  })?;
  if let CommitOp::Publish {
    checksum_alg,
    meta_flags,
    ..
  } = &record.op
  {
    let _ = ChecksumAlg::from_tag(*checksum_alg)?;
    let _ = unpack_meta_flags(*meta_flags)?;
  }
  Ok(FrameDecodeOut::Ok {
    record,
    consumed: end,
  })
}

/// Decodes all valid WAL frames from `bytes`, returning `(records, valid_byte_len)`.
///
/// An incomplete frame at EOF is reported as crash truncation (`valid_byte_len < bytes.len()`).
/// Any bad magic, version, flags, oversized length, or CRC32 mismatch fails explicitly.
pub(crate) fn decode_wal_stream(bytes: &[u8]) -> ObjResult<(Vec<CommitRecord>, usize)> {
  let mut off = 0_usize;
  let mut records = Vec::new();
  while off < bytes.len() {
    match decode_one_frame(&bytes[off..])? {
      FrameDecodeOut::Truncated => break,
      FrameDecodeOut::Ok { record, consumed } => {
        records.push(record);
        off += consumed;
      }
    }
  }
  Ok((records, off))
}

/// Appends one framed commit record to `path` at `cur_len`, returning the new file length.
pub(crate) async fn append_wal_record(
  path: &Path,
  cur_len: u64,
  rec: &CommitRecord,
  sync_policy: SyncPolicy,
) -> ObjResult<u64> {
  let frame = encode_wal_frame(rec)?;
  let add_len = frame.len() as u64;
  let file = open_opt()
    .create(true)
    .write(true)
    .open(path)
    .await
    .map_err(map_io)?;
  let (res, _) = file.write_all_at(frame, cur_len).await;
  res.map_err(map_io)?;
  match sync_policy {
    SyncPolicy::Buffered => {}
    SyncPolicy::SyncData => file.sync_data().await.map_err(map_io)?,
    SyncPolicy::SyncAll => file.sync_all().await.map_err(map_io)?,
  }
  file.close().await.map_err(map_io)?;
  Ok(cur_len.saturating_add(add_len))
}

/// Reads WAL frames appended at or after `from_off`, optionally truncating a torn EOF tail.
pub(crate) async fn read_wal_tail(
  path: &Path,
  from_off: u64,
  repair_torn_tail: bool,
) -> ObjResult<(Vec<CommitRecord>, u64)> {
  let file = match open_opt().read(true).open(path).await {
    Ok(f) => f,
    Err(err) => {
      let io: StdIoError = err.into();
      if io.kind() == ErrorKind::NotFound {
        return Ok((Vec::new(), 0));
      }
      return Err(ObjErr::Io(Box::new(io)));
    }
  };
  let stat = file.stat().await.map_err(map_io)?;
  if stat.size <= from_off {
    file.close().await.map_err(map_io)?;
    return Ok((Vec::new(), stat.size));
  }
  let read_len = (stat.size - from_off) as usize;
  let (res, buf) = file.read_exact_at(vec![0_u8; read_len], from_off).await;
  res.map_err(map_io)?;
  file.close().await.map_err(map_io)?;

  let (records, valid_rel) = decode_wal_stream(&buf)?;
  let valid_len = from_off.saturating_add(valid_rel as u64);
  if repair_torn_tail && valid_len < stat.size {
    truncate_wal(path, valid_len, SyncPolicy::SyncAll).await?;
  }
  Ok((records, valid_len))
}

/// Truncates `path` to `new_len` bytes asynchronously, syncing according to `sync_policy`.
pub(crate) async fn truncate_wal(
  path: &Path,
  new_len: u64,
  sync_policy: SyncPolicy,
) -> ObjResult<()> {
  let file = open_opt()
    .create(true)
    .write(true)
    .open(path)
    .await
    .map_err(map_io)?;
  file.set_len(new_len).await.map_err(map_io)?;
  match sync_policy {
    SyncPolicy::Buffered => {}
    SyncPolicy::SyncData => file.sync_data().await.map_err(map_io)?,
    SyncPolicy::SyncAll => file.sync_all().await.map_err(map_io)?,
  }
  file.close().await.map_err(map_io)?;
  Ok(())
}
