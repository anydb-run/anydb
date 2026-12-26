//! Regression tests for DF1_18: 16B zero-copy WAL header CRC32C and strict torn-tail checks.

use core::error::Error;
use std::{
  env::temp_dir,
  fs::{self, OpenOptions},
  io::Write,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{CATALOG_DIR, CATALOG_WAL_FILE, DiskCfg, DiskObjStore, SyncPolicy};
use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjKey, ObjStore, PutCond};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

const WAL_HEAD_LEN: usize = 16;
const WAL_TAIL_CRC_LEN: usize = 4;
const WAL_MAX_FRAME: usize = 16 * 1024 * 1024;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-df1-18-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn wal_frame_offsets(wal: &[u8]) -> Result<Vec<usize>, Box<dyn Error>> {
  let mut offs = Vec::new();
  let mut pos = 0_usize;
  while pos < wal.len() {
    if pos + WAL_HEAD_LEN > wal.len() {
      return Err("unexpected truncated frame header while indexing test WAL".into());
    }
    if &wal[pos..pos + 4] != b"CWAL" {
      return Err("unexpected WAL frame magic while indexing test WAL".into());
    }
    let len_bytes: [u8; 4] = wal[pos + 8..pos + 12].try_into()?;
    let payload_len = u32::from_le_bytes(len_bytes) as usize;
    let total = WAL_HEAD_LEN + payload_len + WAL_TAIL_CRC_LEN;
    if pos + total > wal.len() {
      return Err("unexpected truncated frame body while indexing test WAL".into());
    }
    offs.push(pos);
    pos += total;
  }
  Ok(offs)
}

#[test]
fn df1_18_mid_stream_len_bitflip_rejects_corrupt_without_truncating_tail() -> TestResult {
  let dir = CleanDir(temp_root("mid-len-flip"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    for i in 0..100_u32 {
      let key = ObjKey::parse(&format!("df1_18/k/{i:03}"))?;
      let val = format!("payload-record-{i:03}").into_bytes();
      store.put(&key, &val, PutCond::if_absent()).await?;
    }
    drop(store);

    let orig_wal = fs::read(&wal_path)?;
    let frame_offs = wal_frame_offsets(&orig_wal)?;
    assert_eq!(
      frame_offs.len(),
      101,
      "expected 1 initial SuperblockSync frame + 100 committed Publish WAL frames"
    );

    // Flip a single bit in the 10th Publish frame's `len` field so `len` exceeds `orig_wal.len()`
    // while staying below `MAX_WAL_FRAME` (16 MiB), leaving `hdr_crc32c` stale.
    let f10_off = frame_offs[10];
    let orig_len_bytes: [u8; 4] = orig_wal[f10_off + 8..f10_off + 12].try_into()?;
    let mutated_len = u32::from_le_bytes(orig_len_bytes) ^ (1_u32 << 20);
    assert!(
      (mutated_len as usize) > orig_wal.len() && (mutated_len as usize) <= WAL_MAX_FRAME,
      "mutated frame length must exceed file size and remain <= MAX_WAL_FRAME"
    );

    let mut bad_wal = orig_wal;
    bad_wal[f10_off + 8..f10_off + 12].copy_from_slice(&mutated_len.to_le_bytes());
    fs::write(&wal_path, &bad_wal)?;

    // Reopen invokes `read_wal_tail_streaming(..., repair_torn_tail = true)`.
    // It must fail with `ObjErr::Corrupt` and preserve the file verbatim.
    let err = DiskObjStore::open(cfg).await.err();
    assert!(
      matches!(err, Some(ObjErr::Corrupt { .. })),
      "mid-stream len bitflip must fail with ObjErr::Corrupt, got {err:?}"
    );
    let after_wal = fs::read(&wal_path)?;
    assert_eq!(
      after_wal.len(),
      bad_wal.len(),
      "corrupt mid-stream WAL frame must never trigger silent truncation"
    );
    assert_eq!(after_wal, bad_wal);
    Ok(())
  })
}

#[test]
fn df1_18_eof_torn_last_frame_still_recovers_and_truncates_only_tail() -> TestResult {
  let dir = CleanDir(temp_root("eof-tear"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    for i in 0..100_u32 {
      let key = ObjKey::parse(&format!("df1_18/eof/{i:03}"))?;
      let val = format!("eof-record-{i:03}").into_bytes();
      store.put(&key, &val, PutCond::if_absent()).await?;
    }
    drop(store);

    let orig_wal = fs::read(&wal_path)?;
    let frame_offs = wal_frame_offsets(&orig_wal)?;
    assert_eq!(frame_offs.len(), 101);
    let last_off = frame_offs[100];
    let valid_prefix_len = last_off;

    // Tear the final frame after its validated 16B header + 8 payload bytes.
    let torn_len = last_off + WAL_HEAD_LEN + 8;
    assert!(torn_len < orig_wal.len());
    fs::write(&wal_path, &orig_wal[..torn_len])?;

    let reopened = DiskObjStore::open(cfg).await?;
    assert_eq!(fs::read(&wal_path)?, orig_wal[..valid_prefix_len]);
    for i in 0..99_u32 {
      let key = ObjKey::parse(&format!("df1_18/eof/{i:03}"))?;
      assert_eq!(
        reopened.get(&key).await?.data,
        format!("eof-record-{i:03}").into_bytes()
      );
    }
    let last_key = ObjKey::parse("df1_18/eof/099")?;
    assert!(matches!(
      reopened.head(&last_key).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  })
}

#[test]
fn df1_18_eof_corrupt_header_prefix_never_truncates() -> TestResult {
  let dir = CleanDir(temp_root("eof-bad-hdr"));
  let cfg = DiskCfg {
    root: dir.0.clone(),
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  };
  let wal_path = dir.0.join(CATALOG_DIR).join(CATALOG_WAL_FILE);

  let rt = Runtime::new()?;
  rt.block_on(async {
    let store = DiskObjStore::open(cfg.clone()).await?;
    for i in 0..5_u32 {
      let key = ObjKey::parse(&format!("df1_18/hdr/{i:03}"))?;
      store.put(&key, b"stable-val", PutCond::if_absent()).await?;
    }
    drop(store);

    let orig_wal = fs::read(&wal_path)?;
    // Append a 12-byte partial header with corrupt flags (`0x7f`); must not be treated as EOF tear.
    {
      let mut f = OpenOptions::new().append(true).open(&wal_path)?;
      f.write_all(b"CWAL\x04\x7f\x00\x00\x08\x00\x00\x00")?;
      f.sync_all()?;
    }
    let expected_bad = fs::read(&wal_path)?;

    let err = DiskObjStore::open(cfg.clone()).await.err();
    assert!(
      matches!(err, Some(ObjErr::Corrupt { .. })),
      "corrupt partial header at EOF must fail with ObjErr::Corrupt, got {err:?}"
    );
    assert_eq!(fs::read(&wal_path)?, expected_bad);

    // Restore clean WAL and test corrupt trailing magic at EOF (< 16 bytes).
    fs::write(&wal_path, &orig_wal)?;
    {
      let mut f = OpenOptions::new().append(true).open(&wal_path)?;
      f.write_all(b"BAD!\x04\x00\x00\x00")?;
      f.sync_all()?;
    }
    let expected_bad_magic = fs::read(&wal_path)?;

    let err2 = DiskObjStore::open(cfg).await.err();
    assert!(
      matches!(err2, Some(ObjErr::Corrupt { .. })),
      "corrupt trailing magic at EOF must fail with ObjErr::Corrupt, got {err2:?}"
    );
    assert_eq!(fs::read(&wal_path)?, expected_bad_magic);
    Ok(())
  })
}
