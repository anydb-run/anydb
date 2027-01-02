//! Independent segment-table snapshot (`seg_table.snap.<gen>`) and incremental append log (`seg_table.log.<gen>`).

use core::mem::size_of;
use std::{
  io::{Error as StdIoError, ErrorKind},
  path::Path,
};

use anydb_spi_obj::{ObjErr, ObjResult};
use crc32c_simd::{crc32c, crc32c_append};
use hio_fs::{OpenOpt, remove_file, sync_dir, write_atomic_with};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  little_endian::{U32, U64},
};

use crate::{
  HioFile as File,
  catalog::{SegLifecycleState, SegMetaEntry, format::map_cat_io},
  cfg::SyncPolicy,
};

const SEG_SNAP_PREFIX: &str = "seg_table.snap.";
const SEG_LOG_PREFIX: &str = "seg_table.log.";

const SEG_SNAP_MAGIC: [u8; 4] = *b"SEGS";
const SEG_SNAP_VERSION: u16 = 2;
const SEG_SNAP_MAX_BYTES: usize = 64 * 1024 * 1024;

const SEG_SNAP_REC_LEN: usize = size_of::<SegSnapRecWire>();
const SEG_LOG_REC_LEN: usize = size_of::<SegLogRecWire>();

/// Roll a fresh full snapshot once incremental log entries exceed this count.
const SEG_LOG_MAX_RECORDS: u64 = 4096;
/// Roll a fresh full snapshot once incremental log bytes exceed this cap.
const SEG_LOG_MAX_BYTES: u64 = 256 * 1024;

const _: [(); 1] = [(); (SEG_SNAP_REC_LEN == 29) as usize];
const _: [(); 1] = [(); (SEG_LOG_REC_LEN == 33) as usize];

/// Manifest pointer to the committed segment-table snapshot and incremental log prefix.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SegTableRef {
  pub(crate) snap_gen: u64,
  pub(crate) log_len: u64,
  pub(crate) log_crc: u32,
}

#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct SegSnapRecWire {
  seg_id: U32,
  state: u8,
  seg_gen: U64,
  live_bytes: U64,
  live_count: U64,
}

#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct SegLogRecWire {
  rec: SegSnapRecWire,
  crc32c: U32,
}

#[inline]
fn seg_snap_name(snap_gen: u64) -> String {
  format!("{SEG_SNAP_PREFIX}{snap_gen:06}")
}

#[inline]
fn seg_snap_tmp_name(snap_gen: u64) -> String {
  format!("{SEG_SNAP_PREFIX}{snap_gen:06}.tmp")
}

#[inline]
fn seg_log_name(snap_gen: u64) -> String {
  format!("{SEG_LOG_PREFIX}{snap_gen:06}")
}

/// Parses generation `<gen>` from `seg_table.snap.<gen>` or `seg_table.log.<gen>`.
///
/// Deliberately excludes `.tmp` names and `lsm_*.idx` segment names.
#[inline]
pub(crate) fn parse_seg_table_gen(name: &str) -> Option<u64> {
  if let Some(rest) = name.strip_prefix(SEG_SNAP_PREFIX) {
    return rest.parse::<u64>().ok();
  }
  if let Some(rest) = name.strip_prefix(SEG_LOG_PREFIX) {
    return rest.parse::<u64>().ok();
  }
  None
}

#[inline]
fn encode_rec(entry: &SegMetaEntry) -> SegSnapRecWire {
  SegSnapRecWire {
    seg_id: U32::new(entry.seg_id),
    state: entry.state as u8,
    seg_gen: U64::new(entry.seg_gen),
    live_bytes: U64::new(entry.live_bytes),
    live_count: U64::new(entry.live_count),
  }
}

#[inline]
fn decode_state(tag: u8) -> ObjResult<SegLifecycleState> {
  match tag {
    0 => Ok(SegLifecycleState::Free),
    1 => Ok(SegLifecycleState::Active),
    2 => Ok(SegLifecycleState::Sealed),
    3 => Ok(SegLifecycleState::Evacuating),
    4 => Ok(SegLifecycleState::Draining),
    other => Err(ObjErr::Corrupt {
      expected: 4,
      actual: u32::from(other),
    }),
  }
}

#[inline]
fn decode_rec(wire: &SegSnapRecWire) -> ObjResult<SegMetaEntry> {
  Ok(SegMetaEntry {
    seg_id: wire.seg_id.get(),
    seg_gen: wire.seg_gen.get(),
    state: decode_state(wire.state)?,
    live_bytes: wire.live_bytes.get(),
    live_count: wire.live_count.get(),
  })
}

#[inline]
fn clamp_u32_u64(v: u64) -> u32 {
  let mut out = u32::MAX;
  if let Ok(n) = u32::try_from(v) {
    out = n;
  }
  out
}

pub(crate) fn validate_ref(seg_ref: SegTableRef) -> ObjResult<()> {
  if seg_ref.snap_gen == 0 && (seg_ref.log_len != 0 || seg_ref.log_crc != 0) {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: clamp_u32_u64(seg_ref.log_len),
    });
  }
  if seg_ref.log_len == 0 && seg_ref.log_crc != 0 {
    return Err(ObjErr::Corrupt {
      expected: 0,
      actual: seg_ref.log_crc,
    });
  }
  if seg_ref.log_len > SEG_LOG_MAX_BYTES {
    return Err(ObjErr::Corrupt {
      expected: clamp_u32_u64(SEG_LOG_MAX_BYTES),
      actual: clamp_u32_u64(seg_ref.log_len),
    });
  }
  let rec_bytes = SEG_LOG_REC_LEN as u64;
  if !seg_ref.log_len.is_multiple_of(rec_bytes) {
    return Err(ObjErr::Corrupt {
      expected: SEG_LOG_REC_LEN as u32,
      actual: clamp_u32_u64(seg_ref.log_len % rec_bytes),
    });
  }
  let log_cnt = seg_ref.log_len / rec_bytes;
  if log_cnt > SEG_LOG_MAX_RECORDS {
    return Err(ObjErr::Corrupt {
      expected: clamp_u32_u64(SEG_LOG_MAX_RECORDS),
      actual: clamp_u32_u64(log_cnt),
    });
  }
  Ok(())
}

async fn sync_seg_file(file: &File, sync_policy: SyncPolicy) -> ObjResult<()> {
  match sync_policy {
    SyncPolicy::Buffered => Ok(()),
    SyncPolicy::SyncData => file.sync_data().await.map_err(map_cat_io),
    SyncPolicy::SyncAll => file.sync_all().await.map_err(map_cat_io),
  }
}

/// Returns `true` when persisting `dirty_len` entries should roll a new snapshot generation.
#[inline]
pub(crate) fn should_roll_seg_log(cur: SegTableRef, dirty_len: usize) -> bool {
  if dirty_len == 0 {
    return false;
  }
  if cur.snap_gen == 0 {
    return true;
  }
  let cur_records = cur.log_len / SEG_LOG_REC_LEN as u64;
  let add_records = dirty_len as u64;
  let add_bytes = add_records.saturating_mul(SEG_LOG_REC_LEN as u64);
  cur_records.saturating_add(add_records) > SEG_LOG_MAX_RECORDS
    || cur.log_len.saturating_add(add_bytes) > SEG_LOG_MAX_BYTES
}

/// Loads all segment metadata entries from `(seg_snap_gen, seg_log_len, seg_log_crc)`.
///
/// Any uncommitted bytes beyond `seg_ref.log_len` are ignored for torn-write recovery.
pub(crate) async fn load_seg_table(
  catalog_dir: &Path,
  seg_ref: SegTableRef,
) -> ObjResult<Vec<SegMetaEntry>> {
  validate_ref(seg_ref)?;
  if seg_ref.snap_gen == 0 {
    return Ok(Vec::new());
  }

  let snap_path = catalog_dir.join(seg_snap_name(seg_ref.snap_gen));
  let snap_raw = hio_fs::read(&crate::current_driver_obj()?, &snap_path)
    .await
    .map_err(|err| {
      let io: StdIoError = err.into();
      if io.kind() == ErrorKind::NotFound {
        ObjErr::Backend("segment table snapshot missing for manifest".into())
      } else {
        ObjErr::Io(Box::new(io))
      }
    })?;
  let frame = anyframe::decode_frame(&snap_raw, Some(SEG_SNAP_MAGIC), 0, SEG_SNAP_MAX_BYTES)
    .map_err(|err| match err {
      anyframe::Error::UnknownIncompatFlags(flags) => {
        ObjErr::Protocol(format!("unsupported SEGS incompat_flags={flags:#x}").into())
      }
      _ => ObjErr::Corrupt {
        expected: u32::from(SEG_SNAP_VERSION),
        actual: 0,
      },
    })?;
  if frame.hdr.format_ver != SEG_SNAP_VERSION {
    return Err(ObjErr::Corrupt {
      expected: u32::from(SEG_SNAP_VERSION),
      actual: u32::from(frame.hdr.format_ver),
    });
  }
  let payload = frame.payload;
  if !payload.len().is_multiple_of(SEG_SNAP_REC_LEN) {
    return Err(ObjErr::Corrupt {
      expected: SEG_SNAP_REC_LEN as u32,
      actual: (payload.len() % SEG_SNAP_REC_LEN) as u32,
    });
  }
  let snap_cnt = payload.len() / SEG_SNAP_REC_LEN;
  let mut out = Vec::with_capacity(snap_cnt);
  for chunk in payload.as_chunks::<SEG_SNAP_REC_LEN>().0 {
    let wire = SegSnapRecWire::ref_from_bytes(chunk).map_err(|_| ObjErr::Corrupt {
      expected: SEG_SNAP_REC_LEN as u32,
      actual: chunk.len() as u32,
    })?;
    out.push(decode_rec(wire)?);
  }

  if seg_ref.log_len == 0 {
    return Ok(out);
  }

  let log_path = catalog_dir.join(seg_log_name(seg_ref.snap_gen));
  let file = OpenOpt::new(crate::current_driver_obj()?)
    .read(true)
    .open(&log_path)
    .await
    .map_err(|err| {
      if err.kind() == ErrorKind::NotFound {
        ObjErr::Backend("segment table delta log missing for manifest".into())
      } else {
        map_cat_io(err)
      }
    })?;
  let stat = match file.stat().await {
    Ok(st) => st,
    Err(err) => {
      let _ = file.close().await;
      return Err(map_cat_io(err));
    }
  };
  if stat.size < seg_ref.log_len {
    let _ = file.close().await;
    return Err(ObjErr::Corrupt {
      expected: seg_ref.log_len.min(u64::from(u32::MAX)) as u32,
      actual: stat.size.min(u64::from(u32::MAX)) as u32,
    });
  }
  let read_len = usize::try_from(seg_ref.log_len).map_err(|_| ObjErr::Corrupt {
    expected: clamp_u32_u64(SEG_LOG_MAX_BYTES),
    actual: u32::MAX,
  })?;
  let log_cnt =
    usize::try_from(seg_ref.log_len / SEG_LOG_REC_LEN as u64).map_err(|_| ObjErr::Corrupt {
      expected: clamp_u32_u64(SEG_LOG_MAX_RECORDS),
      actual: u32::MAX,
    })?;
  let (res, log_bytes) = file.read_exact_at(vec![0_u8; read_len], 0).await;
  let _ = file.close().await;
  res.map_err(map_cat_io)?;

  let got_crc = crc32c(&log_bytes);
  if got_crc != seg_ref.log_crc {
    return Err(ObjErr::Corrupt {
      expected: seg_ref.log_crc,
      actual: got_crc,
    });
  }

  out.reserve(log_cnt);

  for chunk in log_bytes.as_chunks::<SEG_LOG_REC_LEN>().0 {
    let wire = SegLogRecWire::ref_from_bytes(chunk).map_err(|_| ObjErr::Corrupt {
      expected: SEG_LOG_REC_LEN as u32,
      actual: chunk.len() as u32,
    })?;
    let rec_crc = crc32c(wire.rec.as_bytes());
    let want_crc = wire.crc32c.get();
    if rec_crc != want_crc {
      return Err(ObjErr::Corrupt {
        expected: want_crc,
        actual: rec_crc,
      });
    }
    out.push(decode_rec(&wire.rec)?);
  }
  Ok(out)
}

/// Atomically writes a new full segment-table snapshot `seg_table.snap.<prev_snap_gen + 1>`.
pub(crate) async fn write_seg_snapshot(
  catalog_dir: &Path,
  prev_snap_gen: u64,
  entries: &[SegMetaEntry],
  sync_policy: SyncPolicy,
) -> ObjResult<SegTableRef> {
  let new_gen = prev_snap_gen
    .checked_add(1)
    .ok_or_else(|| ObjErr::Backend("segment table snapshot generation overflow".into()))?;
  let payload_len = entries
    .len()
    .checked_mul(SEG_SNAP_REC_LEN)
    .ok_or_else(|| ObjErr::Backend("segment table snapshot payload overflow".into()))?;
  let mut payload = Vec::with_capacity(payload_len);
  for entry in entries {
    payload.extend_from_slice(encode_rec(entry).as_bytes());
  }
  let encoded = anyframe::encode_frame(
    anyframe::FrameSpec::raw(SEG_SNAP_MAGIC, SEG_SNAP_VERSION),
    &payload,
  )
  .map_err(|err| ObjErr::Backend(format!("encode SEGS failed: {err}").into()))?;
  let dst_path = catalog_dir.join(seg_snap_name(new_gen));
  let tmp_name = seg_snap_tmp_name(new_gen);
  let driver = crate::current_driver_obj()?;
  write_atomic_with(
    &driver,
    &dst_path,
    Some(&tmp_name),
    sync_policy.atomic_sync_mode(),
    encoded,
  )
  .await
  .map_err(map_cat_io)?;
  Ok(SegTableRef {
    snap_gen: new_gen,
    log_len: 0,
    log_crc: 0,
  })
}

/// Appends CRC32C-framed incremental segment entries at `cur.log_len` and returns the new ref.
///
/// Any uncommitted tail left beyond `cur.log_len` by an earlier crash is overwritten and trimmed.
pub(crate) async fn append_seg_log(
  catalog_dir: &Path,
  cur: SegTableRef,
  dirty: &[SegMetaEntry],
  sync_policy: SyncPolicy,
) -> ObjResult<SegTableRef> {
  validate_ref(cur)?;
  if dirty.is_empty() {
    return Ok(cur);
  }
  if cur.snap_gen == 0 {
    return Err(ObjErr::Backend(
      "cannot append segment delta log without active snapshot".into(),
    ));
  }

  let byte_len = dirty
    .len()
    .checked_mul(SEG_LOG_REC_LEN)
    .ok_or_else(|| ObjErr::Backend("segment table delta batch overflow".into()))?;
  let mut buf = Vec::with_capacity(byte_len);
  for entry in dirty {
    let rec = encode_rec(entry);
    let crc = crc32c(rec.as_bytes());
    let wire = SegLogRecWire {
      rec,
      crc32c: U32::new(crc),
    };
    buf.extend_from_slice(wire.as_bytes());
  }
  let add_len = u64::try_from(buf.len())
    .map_err(|_| ObjErr::Backend("segment table delta log size overflow".into()))?;
  let new_len = cur
    .log_len
    .checked_add(add_len)
    .ok_or_else(|| ObjErr::Backend("segment table delta log size overflow".into()))?;
  let new_crc = crc32c_append(cur.log_crc, &buf);
  validate_ref(SegTableRef {
    snap_gen: cur.snap_gen,
    log_len: new_len,
    log_crc: new_crc,
  })?;

  let log_path = catalog_dir.join(seg_log_name(cur.snap_gen));
  let file = OpenOpt::new(crate::current_driver_obj()?)
    .create(true)
    .write(true)
    .open(&log_path)
    .await
    .map_err(map_cat_io)?;
  if cur.log_len > 0 {
    let stat = match file.stat().await {
      Ok(st) => st,
      Err(err) => {
        let _ = file.close().await;
        return Err(map_cat_io(err));
      }
    };
    if stat.size < cur.log_len {
      let _ = file.close().await;
      return Err(ObjErr::Corrupt {
        expected: cur.log_len.min(u64::from(u32::MAX)) as u32,
        actual: stat.size.min(u64::from(u32::MAX)) as u32,
      });
    }
  }
  let (write_res, _) = file.write_all_at(buf, cur.log_len).await;
  if let Err(err) = write_res {
    let _ = file.close().await;
    return Err(map_cat_io(err));
  }
  if let Err(err) = file.set_len(new_len).await {
    let _ = file.close().await;
    return Err(map_cat_io(err));
  }
  if let Err(err) = sync_seg_file(&file, sync_policy).await {
    let _ = file.close().await;
    return Err(err);
  }
  file.close().await.map_err(map_cat_io)?;
  if cur.log_len == 0 && sync_policy != SyncPolicy::Buffered {
    sync_dir(&*crate::current_driver_obj()?, catalog_dir)
      .await
      .map_err(map_cat_io)?;
  }
  Ok(SegTableRef {
    snap_gen: cur.snap_gen,
    log_len: new_len,
    log_crc: new_crc,
  })
}

/// Removes superseded `seg_table.snap.<old_snap_gen>` and `seg_table.log.<old_snap_gen>`.
///
/// Returns `true` if at least one file was unlinked so the caller can `sync_dir` once.
pub(crate) async fn remove_obsolete_seg_files(
  catalog_dir: &Path,
  old_snap_gen: u64,
  new_snap_gen: u64,
) -> ObjResult<bool> {
  if old_snap_gen == 0 || old_snap_gen == new_snap_gen {
    return Ok(false);
  }
  let mut unlinked = false;
  for name in [seg_snap_name(old_snap_gen), seg_log_name(old_snap_gen)] {
    match remove_file(&*crate::current_driver_obj()?, &catalog_dir.join(name)).await {
      Ok(()) => unlinked = true,
      Err(err) if StdIoError::from(err).kind() == ErrorKind::NotFound => {}
      Err(err) => return Err(map_cat_io(err)),
    }
  }
  Ok(unlinked)
}

/// Best-effort cleanup of an uncommitted segment snapshot generation after checkpoint failure.
pub(crate) async fn remove_seg_gen_files(catalog_dir: &Path, snap_gen: u64) {
  if snap_gen == 0 {
    return;
  }
  let Some(driver) = crate::try_current_driver() else {
    return;
  };
  for name in [seg_snap_name(snap_gen), seg_log_name(snap_gen)] {
    // reason: best-effort cleanup of uncommitted segment snapshot
    let _ = remove_file(&*driver, &catalog_dir.join(name)).await;
  }
}
