//! The zero-call CDC state hub and consumer loop stay removed.
//!
//! Both abstractions shipped without a production caller, decoded control-plane
//! rows their own subscription never delivered and spun on a ten-millisecond
//! idle tick. The runtime must not reintroduce them or their idle constant.

use std::{
  fs, io,
  path::{Path, PathBuf},
};

/// Identifiers only the removed control-plane hub and consumer exported.
const DEAD_SYMBOL_LI: [&str; 10] = [
  "CDC_IDLE",
  "CdcBatchSink",
  "CdcConsumerLoop",
  "CdcLoopOutcome",
  "CdcSession",
  "CdcSessionOpen",
  "CdcStateEvent",
  "CdcStateHub",
  "CdcStateSnapshot",
  "spawn_reconnecting_cdc_task",
];

/// Idle-spin spellings the removed consumer carried.
const IDLE_SPIN_LI: [&str; 2] = ["10ms", "from_millis(10)"];

fn manifest_path(rel: &str) -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join(rel)
}

/// Collects every Rust source below `dir`.
fn collect_rs(dir: &Path, out_li: &mut Vec<PathBuf>) -> io::Result<()> {
  for entry in fs::read_dir(dir)? {
    let path = entry?.path();
    if path.is_dir() {
      collect_rs(&path, out_li)?;
    } else if path.extension().is_some_and(|ext| ext == "rs") {
      out_li.push(path);
    }
  }
  Ok(())
}

#[test]
fn removed_control_plane_files_are_gone() {
  for rel in [
    "src/runtime/hub.rs",
    "src/runtime/consumer.rs",
    "tests/cdc_hub.rs",
    "tests/cdc_consumer.rs",
  ] {
    assert!(!manifest_path(rel).exists(), "{rel} must stay removed");
  }
}

#[test]
fn source_tree_has_no_dead_control_plane_reference() -> io::Result<()> {
  let mut file_li = Vec::new();
  collect_rs(&manifest_path("src"), &mut file_li)?;
  assert!(!file_li.is_empty(), "the runtime source tree is empty");
  for path in file_li {
    let text = fs::read_to_string(&path)?;
    for symbol in DEAD_SYMBOL_LI {
      assert!(
        !text.contains(symbol),
        "{} still references {symbol}",
        path.display()
      );
    }
    for spin in IDLE_SPIN_LI {
      assert!(
        !text.contains(spin),
        "{} still carries the idle spin {spin}",
        path.display()
      );
    }
  }
  Ok(())
}
