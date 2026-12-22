//! Conformance tests verifying `anydb_cluster_consensus` adapters against `anydb_spi_cluster`.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::Cell,
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cluster_consensus::{
  ConsensusCfg, CrashableMemLog, Envelope, FsDurableLog, Msg, SpiConsensusDriver, SpiFsDurableLog,
  SpiMemDurableLog, WitnessDriver, envelope_to_wire,
};
use anydb_mock_cluster::conformance::{verify_consensus_driver, verify_durable_log};
use anydb_spi_cluster::{ConsensusDriver, DriverErr, DurableLog, LogFrame};
use anydb_spi_type::{Epoch, NodeId as SpiNodeId};
use memento_hash::NodeId;

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(1) };
}

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("consensus SPI future unexpectedly returned Pending"),
  }
}

struct TempDirGuard {
  path: PathBuf,
}

impl TempDirGuard {
  fn new(tag: &str) -> Self {
    let seq = TMP_SEQ.with(|c| {
      let v = c.get();
      c.set(v + 1);
      v
    });
    let ns = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!(
      "anydb_consensus_spi_{tag}_{}_{ns}_{seq}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    Self { path }
  }

  fn path(&self) -> &Path {
    &self.path
  }
}

impl Drop for TempDirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.path);
  }
}

fn sample_frame_li() -> Vec<LogFrame> {
  vec![
    LogFrame {
      index: 1,
      epoch: Epoch(1),
      payload: b"entry-one".to_vec(),
      checksum: 0,
    },
    LogFrame {
      index: 2,
      epoch: Epoch(2),
      payload: b"entry-two".to_vec(),
      checksum: 0,
    },
  ]
}

fn single_node_cfg(self_id: NodeId) -> ConsensusCfg {
  ConsensusCfg {
    self_id,
    member_li: vec![self_id],
    retransmit_tick: 2,
    heartbeat_tick: 2,
    max_payload_byte: 4096,
  }
}

#[test]
fn mem_durable_log_passes_spi_conformance() {
  let mut log = SpiMemDurableLog::new(CrashableMemLog::new());
  let frame_li = sample_frame_li();
  poll_ready(verify_durable_log(&mut log, &frame_li, b"mem-ckpt-v1")).unwrap();

  let mut rebooted = log.reboot();
  let snap = poll_ready(rebooted.load()).unwrap();
  assert_eq!(snap.epoch, Epoch(2));
  assert_eq!(snap.checkpoint_index, 2);
  assert_eq!(snap.checkpoint, b"mem-ckpt-v1");
  assert!(snap.frame_li.is_empty());
}

#[test]
fn fs_durable_log_passes_spi_conformance() {
  let tmp = TempDirGuard::new("fs_log");
  let frame_li = sample_frame_li();
  {
    let raw = FsDurableLog::open(tmp.path().to_path_buf()).unwrap();
    let mut log = SpiFsDurableLog::new(raw);
    poll_ready(verify_durable_log(&mut log, &frame_li, b"fs-ckpt-v1")).unwrap();
  }

  let reopened = FsDurableLog::open(tmp.path().to_path_buf()).unwrap();
  let mut log = SpiFsDurableLog::new(reopened);
  let snap = poll_ready(log.load()).unwrap();
  assert_eq!(snap.epoch, Epoch(2));
  assert_eq!(snap.checkpoint_index, 2);
  assert_eq!(snap.checkpoint, b"fs-ckpt-v1");
  assert!(snap.frame_li.is_empty());
}

#[test]
fn mem_durable_log_preserves_synced_epoch_across_reboot() {
  let mut log = SpiMemDurableLog::new(CrashableMemLog::new());
  poll_ready(log.sync_epoch(Epoch(7))).unwrap();

  let mut rebooted = log.reboot();
  let snap = poll_ready(rebooted.load()).unwrap();
  assert_eq!(snap.epoch, Epoch(7));
  assert!(matches!(
    poll_ready(rebooted.sync_epoch(Epoch(6))),
    Err(DriverErr::StaleEpoch {
      expected: Epoch(7),
      actual: Epoch(6),
    })
  ));
}

#[test]
fn witness_driver_passes_spi_conformance() {
  let cfg = single_node_cfg(NodeId(1));
  let inner = WitnessDriver::open(cfg, CrashableMemLog::new(), 0).unwrap();
  let mut driver = SpiConsensusDriver::new(inner, Epoch(3));

  driver.set_quorum_rtt_us(Some(420));
  assert_eq!(driver.quorum_rtt_us(), Some(420));

  poll_ready(verify_consensus_driver(
    &mut driver,
    SpiNodeId(2),
    b"consensus-cmd",
  ))
  .unwrap();
}

#[test]
fn witness_driver_step_delivers_wire_envelope_and_step_down() {
  let cfg = single_node_cfg(NodeId(1));
  let inner = WitnessDriver::open(cfg, CrashableMemLog::new(), 0).unwrap();
  let mut driver = SpiConsensusDriver::new(inner, Epoch(1));

  let prop = poll_ready(driver.propose(b"alpha")).unwrap();
  assert_eq!(prop.index, 1);
  assert_eq!(driver.commit_index(), 1);

  let env = Envelope {
    from: NodeId(1),
    to: NodeId(1),
    msg: Msg::Heartbeat {
      sender: NodeId(1),
      committed_slot: None,
    },
  };
  let wire = icode::encode(&envelope_to_wire(&env));
  let _reply_li = poll_ready(driver.step(SpiNodeId(1), Epoch(4), &wire)).unwrap();
  assert_eq!(driver.epoch(), Epoch(4));

  driver.step_down(Epoch(9));
  assert_eq!(driver.epoch(), Epoch(9));
  driver.step_down(Epoch(5));
  assert_eq!(driver.epoch(), Epoch(9));
}
