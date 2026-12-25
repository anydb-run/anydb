//! Shared process harness and real `anydb_kv_format` v3 SST test fixtures for `anydb_compact`.

use core::cell::Cell;
use std::{
  env, fs,
  net::{SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  CompactStreamCfg, SpaceEntryKind, SpaceKey, SpaceKeyClassifier, TierCompactCfg, sst_obj_key,
  stream_compact_with_tier_and_usage,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  current_driver,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
};
use hio_trait::PathView;

const SST_MAGIC: [u8; 4] = *b"ASST";
const AIDX_MAGIC: [u8; 4] = *b"AIDX";
const PBLK_MAGIC: [u8; 4] = *b"PBLK";
const FORMAT_VER: u16 = 3;
const PBLK_VER: u16 = 1;
const FOOTER_LEN: usize = 64;
const FLAG_U16_RESTARTS: u32 = 1 << 1;

thread_local! {
  static TEST_SEQ: Cell<u64> = const { Cell::new(1) };
}

pub fn temp_dir(tag: &str) -> PathBuf {
  let n = TEST_SEQ.with(|c| {
    let v = c.get();
    c.set(v + 1);
    v
  });
  let dir = env::temp_dir().join(format!("anydb-compact-svc-{tag}-{}-{n}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).unwrap();
  dir
}

pub fn free_udp_addr() -> SocketAddr {
  let sock = UdpSocket::bind("127.0.0.1:0").unwrap();
  sock.local_addr().unwrap()
}

pub struct TestConf<'a> {
  pub dir: &'a Path,
  pub node_id: &'a str,
  pub peer_listen: SocketAddr,
  pub seed: SocketAddr,
  pub work: &'a Path,
  pub shutdown_grace_ms: u64,
  pub max_job_cnt: usize,
}

pub fn write_conf(spec: &TestConf<'_>) {
  let node_nt = format!(
    "\
node_id: {}
peer_listen: {}
shutdown_grace_ms: {}
consensus:
  seed_li:
    - {}
",
    spec.node_id, spec.peer_listen, spec.shutdown_grace_ms, spec.seed
  );
  let compact_nt = format!(
    "\
enabled: true
work_dir: {}
poll_ms: 15
heartbeat_ms: 100
lease_timeout_ms: 2000
gc_grace_ms: 30000
max_job_cnt: {}
bottommost_level: 6
",
    spec.work.display(),
    spec.max_job_cnt
  );
  fs::write(spec.dir.join("node.nt"), node_nt).unwrap();
  fs::write(spec.dir.join("compact.nt"), compact_nt).unwrap();
}

pub fn ready_cnt(path: &Path) -> usize {
  fs::read_to_string(path)
    .map(|s| s.lines().filter(|l| l.starts_with("ready ")).count())
    .unwrap_or(0)
}

pub struct ChildGuard(pub Option<u32>);

impl Drop for ChildGuard {
  fn drop(&mut self) {
    if let Some(pid) = self.0.take() {
      let _ = current_driver().proc_kill(pid, ProcSignal::Kill);
    }
  }
}

pub fn spawn_compactd(conf_dir: &Path, ready_file: &Path) -> (u32, ChildGuard) {
  let conf_str = conf_dir.to_string_lossy().into_owned();
  let ready_str = ready_file.to_string_lossy().into_owned();
  let args = [
    PathView::new(b"--conf-dir"),
    PathView::new(conf_str.as_bytes()),
  ];
  let env_kv = [(
    PathView::new(b"ANYDB_READY_FILE"),
    PathView::new(ready_str.as_bytes()),
  )];
  let opt = SpawnOpt::new()
    .with_arg_li(&args)
    .with_env_li(&env_kv)
    .with_stdin(StdioMode::Null)
    .with_stdout(StdioMode::Null)
    .with_stderr(StdioMode::Null);
  let child = current_driver()
    .proc_spawn(
      PathView::from(Path::new(env!("CARGO_BIN_EXE_anydb-compactd"))),
      &opt,
      &[],
    )
    .unwrap();
  let pid = child.pid;
  (pid, ChildGuard(Some(pid)))
}

type KvSlice<'a> = (&'a [u8], &'a [u8]);
type OwnedKv<'a> = (&'a [u8], Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstEntry {
  pub key: Vec<u8>,
  pub seq: u64,
  pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedSstEntry {
  pub key: Vec<u8>,
  pub value: Option<Vec<u8>>,
}

fn crc32c_sw(data: &[u8]) -> u32 {
  let mut crc = !0_u32;
  for &b in data {
    crc ^= u32::from(b);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0x82F6_3B78_u32 & mask);
    }
  }
  !crc
}

fn push_var_u64(out: &mut Vec<u8>, mut v: u64) {
  while v >= 0x80 {
    out.push(((v as u8) & 0x7F) | 0x80);
    v >>= 7;
  }
  out.push(v as u8);
}

fn read_var_u64(raw: &[u8], pos: &mut usize) -> u64 {
  let (mut acc, mut shift) = (0_u64, 0_u32);
  loop {
    let b = raw[*pos];
    *pos += 1;
    acc |= u64::from(b & 0x7F) << shift;
    if b & 0x80 == 0 {
      return acc;
    }
    shift += 7;
  }
}

fn build_pblk(items: &[KvSlice<'_>]) -> Vec<u8> {
  assert!(items.len() <= 16);
  let mut data = Vec::new();
  let mut prev: &[u8] = &[];
  for (key, val) in items {
    let shared = if data.is_empty() {
      0
    } else {
      prev
        .iter()
        .zip(key.iter())
        .take_while(|(a, b)| a == b)
        .count()
    };
    push_var_u64(&mut data, shared as u64);
    push_var_u64(&mut data, (key.len() - shared) as u64);
    push_var_u64(&mut data, val.len() as u64);
    data.extend_from_slice(&key[shared..]);
    data.extend_from_slice(val);
    prev = key;
  }
  let mut out = Vec::with_capacity(data.len() + 26);
  out.extend_from_slice(&data);
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&PBLK_MAGIC);
  out.extend_from_slice(&PBLK_VER.to_le_bytes());
  out.extend_from_slice(&16_u16.to_le_bytes());
  out.extend_from_slice(&(items.len() as u32).to_le_bytes());
  out.extend_from_slice(&(data.len() as u32).to_le_bytes());
  out.extend_from_slice(&2_u32.to_le_bytes());
  out.extend_from_slice(&FLAG_U16_RESTARTS.to_le_bytes());
  out
}

/// Encodes small test fixtures into valid `anydb_kv_format` v3 Raw SSTs verified by `CompactionWorker`.
pub fn encode_sst(entry_li: &[SstEntry]) -> Vec<u8> {
  let mut sorted: Vec<&SstEntry> = entry_li.iter().collect();
  sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.seq.cmp(&a.seq)));

  let mut dedup: Vec<OwnedKv<'_>> = Vec::new();
  for e in sorted {
    if dedup.last().is_some_and(|(k, _)| *k == e.key.as_slice()) {
      continue;
    }
    let mut val = Vec::with_capacity(1 + e.value.as_ref().map_or(0, Vec::len));
    match &e.value {
      Some(v) => {
        val.push(1);
        val.extend_from_slice(v);
      }
      None => val.push(2),
    }
    dedup.push((&e.key, val));
  }
  let pairs: Vec<KvSlice<'_>> = dedup.iter().map(|(k, v)| (*k, v.as_slice())).collect();
  let last_key = pairs.last().expect("non-empty test SST").0;
  let pblk = build_pblk(&pairs);

  let mut data_blk = Vec::with_capacity(8 + pblk.len() + 4);
  data_blk.extend_from_slice(&FORMAT_VER.to_le_bytes());
  data_blk.push(0);
  data_blk.push(0);
  data_blk.extend_from_slice(&(pblk.len() as u32).to_le_bytes());
  data_blk.extend_from_slice(&pblk);
  data_blk.extend_from_slice(&crc32c_sw(&data_blk).to_le_bytes());

  let mut handle_val = Vec::new();
  push_var_u64(&mut handle_val, 0);
  push_var_u64(&mut handle_val, data_blk.len() as u64);
  let idx_pblk = build_pblk(&[(last_key, &handle_val)]);

  let mut idx_frame = Vec::with_capacity(16 + idx_pblk.len() + 4);
  idx_frame.extend_from_slice(&AIDX_MAGIC);
  idx_frame.extend_from_slice(&FORMAT_VER.to_le_bytes());
  idx_frame.push(0);
  idx_frame.push(0);
  idx_frame.extend_from_slice(&1_u32.to_le_bytes());
  idx_frame.extend_from_slice(&(idx_pblk.len() as u32).to_le_bytes());
  idx_frame.extend_from_slice(&idx_pblk);
  idx_frame.extend_from_slice(&crc32c_sw(&idx_frame).to_le_bytes());

  let mut footer = [0_u8; FOOTER_LEN];
  footer[0..4].copy_from_slice(&SST_MAGIC);
  footer[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  footer[6] = 1;
  footer[16..24].copy_from_slice(&(data_blk.len() as u64).to_le_bytes());
  footer[24..32].copy_from_slice(&(dedup.len() as u64).to_le_bytes());
  footer[52..56].copy_from_slice(&(idx_frame.len() as u32).to_le_bytes());
  let footer_crc = crc32c_sw(&footer[..60]);
  footer[60..64].copy_from_slice(&footer_crc.to_le_bytes());

  let mut sst = Vec::with_capacity(data_blk.len() + idx_frame.len() + FOOTER_LEN);
  sst.extend_from_slice(&data_blk);
  sst.extend_from_slice(&idx_frame);
  sst.extend_from_slice(&footer);
  sst
}

struct NullClassifier;

impl SpaceKeyClassifier for NullClassifier {
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

/// Validates and decodes compacted output SST bytes via `anydb_kv_format` inside `stream_compact_with_tier_and_usage`.
pub async fn decode_sst(raw: &[u8]) -> Vec<DecodedSstEntry> {
  let obj = MemObjStore::new();
  obj
    .put(
      &sst_obj_key("verify", SstId(1)).unwrap(),
      raw,
      PutCond::if_absent(),
    )
    .await
    .unwrap();
  let store = CompactionsStore::new(obj, "verify");
  let job = store
    .plan_jobs(
      ShardId::new(1),
      vec![SstId(1)],
      1,
      CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 1,
      },
      1_000,
    )
    .await
    .unwrap();
  let tier_cfg = TierCompactCfg {
    cold_level_min: 10,
    hot_block_byte: 16 * 1024,
    cold_block_byte: 32 * 1024,
    disable_compression: true,
    disable_filter: true,
    range_digest_max_len: None,
    key_domain: None,
  };
  let cfg = CompactStreamCfg {
    worker_id: "test-decoder",
    bottommost_level: 6,
    tier_cfg: Some(&tier_cfg),
    key_range: None,
  };
  let Some((raw_sst, report)) =
    stream_compact_with_tier_and_usage(&store, &job, cfg, &NullClassifier, |_| {})
      .await
      .unwrap()
  else {
    return Vec::new();
  };

  let ftr = &raw_sst[raw_sst.len() - FOOTER_LEN..];
  assert_eq!(&ftr[0..4], &SST_MAGIC);
  let data_end = u64::from_le_bytes(ftr[16..24].try_into().unwrap()) as usize;
  let mut entries = Vec::with_capacity(report.entry_cnt);
  let mut off = 0_usize;
  while off < data_end {
    assert_eq!(raw_sst[off + 2], 0, "expected uncompressed raw data block");
    let raw_len = u32::from_le_bytes(raw_sst[off + 4..off + 8].try_into().unwrap()) as usize;
    let pblk = &raw_sst[off + 8..off + 8 + raw_len];
    let pblk_ftr = &pblk[pblk.len() - 24..];
    assert_eq!(&pblk_ftr[0..4], &PBLK_MAGIC);
    let data_bytes_len = u32::from_le_bytes(pblk_ftr[12..16].try_into().unwrap()) as usize;
    let mut pos = 0_usize;
    let mut prev_key = Vec::new();
    while pos < data_bytes_len {
      let shared = read_var_u64(pblk, &mut pos) as usize;
      let suffix = read_var_u64(pblk, &mut pos) as usize;
      let val_len = read_var_u64(pblk, &mut pos) as usize;
      let mut key = prev_key[..shared].to_vec();
      key.extend_from_slice(&pblk[pos..pos + suffix]);
      pos += suffix;
      let block_val = &pblk[pos..pos + val_len];
      pos += val_len;
      let value = match block_val[0] {
        1 => Some(block_val[1..].to_vec()),
        2 => None,
        other => panic!("unexpected entry kind tag {other}"),
      };
      prev_key = key.clone();
      entries.push(DecodedSstEntry { key, value });
    }
    off += 8 + raw_len + 4;
  }
  assert_eq!(entries.len(), report.entry_cnt);
  entries
}
