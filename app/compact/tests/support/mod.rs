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
use anydb_kv_format::{DEFAULT_BLOCK_SIZE, EntryKind, SstBuilder};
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
const PBLK_MAGIC: [u8; 4] = *b"PBLK";
const FOOTER_LEN: usize = 64;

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

/// Encodes small test fixtures into valid `anydb_kv_format` v3 Raw SSTs verified by `CompactionWorker`.
pub fn encode_sst(entry_li: &[SstEntry]) -> Vec<u8> {
  assert!(!entry_li.is_empty(), "non-empty test SST");
  let mut sorted: Vec<&SstEntry> = entry_li.iter().collect();
  sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.seq.cmp(&a.seq)));

  let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE).with_small_sst_omit_filter(true);
  let mut last_key: Option<&[u8]> = None;
  for e in sorted {
    if last_key == Some(e.key.as_slice()) {
      continue;
    }
    last_key = Some(e.key.as_slice());
    match &e.value {
      Some(v) => builder
        .push(&e.key, EntryKind::Put, v)
        .expect("push test SST put"),
      None => builder
        .push(&e.key, EntryKind::Delete, &[])
        .expect("push test SST delete"),
    }
  }
  builder.finish().expect("encode test SST").bytes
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
    let raw_len = u32::from_le_bytes(raw_sst[off + 3..off + 7].try_into().unwrap()) as usize;
    let pblk = &raw_sst[off + 7..off + 7 + raw_len];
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
    off += 7 + raw_len + 4;
  }
  assert_eq!(entries.len(), report.entry_cnt);
  entries
}
