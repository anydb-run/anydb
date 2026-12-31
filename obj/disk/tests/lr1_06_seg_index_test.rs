//! Property and integration tests for LR1_06 ordered segment indexes and bounded foreground reclaim.

use std::{
  env::temp_dir,
  error::Error,
  fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{
  DiskCfg, DiskObjStore, ReclaimBudget, SegIndexCheck, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE,
};
use anydb_spi_obj::{ChecksumAlg, CodecKind, ObjKey, ObjStore, PutCond};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

struct XorShift64(u64);

impl XorShift64 {
  const fn new(seed: u64) -> Self {
    Self(seed)
  }

  fn next_u64(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn next_range(&mut self, upper: u64) -> u64 {
    self.next_u64() % upper
  }
}

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  temp_dir().join(format!("anydb-lr1-06-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn test_cfg(root: PathBuf) -> DiskCfg {
  DiskCfg {
    root,
    block_byte: 4096,
    sync_policy: SyncPolicy::Buffered,
    checksum_alg: ChecksumAlg::Crc32c,
  }
}

#[test]
fn random_lifecycle_sequence_matches_full_table_scan_oracle() -> Result<(), String> {
  const MAX_SEGS: usize = 32;
  #[derive(Clone, Copy, PartialEq, Eq)]
  enum ModelState {
    Unseen,
    Free,
    Active,
    Sealed,
    Evacuating,
    Draining,
  }

  let mut rng = XorShift64::new(0x0123_4567_89ab_cdef);
  let mut idx = SegIndexCheck::new();
  let mut states = [ModelState::Unseen; MAX_SEGS];
  let mut gens = [0_u64; MAX_SEGS];
  let mut active: Option<usize> = None;
  let mut next_seg_id = 0_u64;
  let mut usable_segs = MAX_SEGS as u64;
  idx.set_usable_segs(usable_segs);

  for step in 0..6000_usize {
    let sid = rng.next_range(MAX_SEGS as u64) as usize;
    let sid_u32 = u32::try_from(sid).map_err(|e| e.to_string())?;
    let op = rng.next_range(10);
    match op {
      0 => {
        // Open a free or unseen segment slot.
        if matches!(states[sid], ModelState::Unseen | ModelState::Free) {
          let seg_gen = gens[sid];
          if let Some(prev_act) = active
            && prev_act != sid
            && states[prev_act] == ModelState::Active
          {
            idx
              .seal(prev_act as u32, gens[prev_act], 4096)
              .map_err(|e| format!("step {step}: auto-seal failed: {e}"))?;
            states[prev_act] = ModelState::Sealed;
          }
          idx
            .open(sid_u32, seg_gen, 64)
            .map_err(|e| format!("step {step}: open({sid}, {seg_gen}) failed: {e}"))?;
          states[sid] = ModelState::Active;
          active = Some(sid);
          next_seg_id = next_seg_id.max(sid as u64 + 1);
        }
      }
      1 => {
        // Seal active or evacuating segment.
        if matches!(states[sid], ModelState::Active | ModelState::Evacuating) {
          idx
            .seal(sid_u32, gens[sid], 8192)
            .map_err(|e| format!("step {step}: seal({sid}) failed: {e}"))?;
          states[sid] = ModelState::Sealed;
          if active == Some(sid) {
            active = None;
          }
        }
      }
      2 => {
        // Reclaim any seen segment with bumped generation.
        if states[sid] != ModelState::Unseen {
          let new_gen = gens[sid].saturating_add(1);
          idx
            .reclaim(sid_u32, new_gen)
            .map_err(|e| format!("step {step}: reclaim({sid}, {new_gen}) failed: {e}"))?;
          gens[sid] = new_gen;
          states[sid] = ModelState::Free;
          if active == Some(sid) {
            active = None;
          }
        }
      }
      3 | 4 => {
        // Publish frame to a seen non-free segment (including sealed to stress rank transitions).
        if matches!(
          states[sid],
          ModelState::Active | ModelState::Sealed | ModelState::Evacuating
        ) {
          let frame_len = 64 + rng.next_range(4096);
          idx.publish(sid_u32, 4096 + frame_len, frame_len);
        }
      }
      5 | 6 => {
        // Delete / overwrite live frame from any seen segment.
        if states[sid] != ModelState::Unseen {
          let stored_len = rng.next_range(4096) as u32;
          let key_len = (1 + rng.next_range(64)) as u16;
          idx.dec_live(sid_u32, key_len, stored_len);
        }
      }
      7 => {
        // Relocate live frame between segments (including same-segment relocate).
        let dst = rng.next_range(MAX_SEGS as u64) as usize;
        if states[sid] != ModelState::Unseen && states[dst] != ModelState::Unseen {
          let frame_len = 64 + rng.next_range(2048);
          idx
            .relocate((sid_u32, gens[sid]), (dst as u32, gens[dst]), frame_len)
            .map_err(|e| format!("step {step}: relocate({sid}->{dst}) failed: {e}"))?;
          if states[sid] == ModelState::Sealed {
            states[sid] = ModelState::Evacuating;
          }
        }
      }
      8 => {
        // Transition sealed/evacuating to draining or sealed to evacuating.
        if rng.next_range(2) == 0 {
          let changed = idx.mark_draining(sid_u32);
          let expect = matches!(states[sid], ModelState::Sealed | ModelState::Evacuating);
          if changed != expect {
            return Err(format!(
              "step {step}: mark_draining({sid}) returned {changed}, expected {expect}"
            ));
          }
          if changed {
            states[sid] = ModelState::Draining;
          }
        } else {
          let changed = idx.mark_evacuating(sid_u32);
          let expect = states[sid] == ModelState::Sealed;
          if changed != expect {
            return Err(format!(
              "step {step}: mark_evacuating({sid}) returned {changed}, expected {expect}"
            ));
          }
          if changed {
            states[sid] = ModelState::Evacuating;
          }
        }
      }
      _ => {
        // Resize usable_segs to simulate online expand and shrink.
        usable_segs = 4 + rng.next_range(MAX_SEGS as u64 - 3);
        idx.set_usable_segs(usable_segs);
      }
    }

    let pin_cnt = rng.next_range(6) as usize;
    let pinned: Vec<u32> = (0..pin_cnt)
      .map(|_| rng.next_range(MAX_SEGS as u64) as u32)
      .collect();
    let active_id = active.map_or(u64::MAX, |a| a as u64);
    idx
      .verify_against_full_scan(active_id, next_seg_id, usable_segs, &pinned)
      .map_err(|e| format!("step {step}: {e}"))?;
  }
  Ok(())
}

#[test]
fn foreground_urgent_budget_is_bounded_and_distinct_from_one_segment() {
  let urgent = ReclaimBudget::foreground_urgent();
  let one = ReclaimBudget::one_segment();
  assert_eq!(urgent.max_victims, 1);
  assert_eq!(urgent.target_free_segs, 1);
  assert!(!urgent.wait_for_pins);
  assert!(urgent.max_relocate_bytes < u64::MAX);
  assert!(urgent.max_relocate_items < usize::MAX);
  assert_eq!(one.max_relocate_bytes, u64::MAX);
  assert_eq!(one.max_relocate_items, usize::MAX);
  assert_eq!(one.max_victims, usize::MAX);
}

#[test]
fn grow_keeps_rotation_and_reclaim_consistent() -> TestResult {
  let dir = CleanDir(temp_root("grow-reclaim"));
  let seg_bytes = 64 * 1024_u64;
  let initial_cap = SUPERBLOCK_GUARD_SIZE as u64 + 6 * seg_bytes;
  let mem = MemVolStore::new(initial_cap, 4096)?;
  let cfg = test_cfg(dir.0.clone());
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let store = DiskObjStore::open_with_vol_and_seg(cfg, mem.clone(), seg_bytes).await?;
    let mut keys = Vec::new();
    for i in 0..3_u32 {
      let key = ObjKey::parse(&format!("lr1_06/gs/{i}")).unwrap();
      let payload = vec![0x30 + i as u8; 1024];
      store
        .put(
          &key,
          &payload,
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      keys.push((key, payload));
      assert_eq!(store.seal_active_segment().await?, u64::from(i));
    }

    let grown_cap = SUPERBLOCK_GUARD_SIZE as u64 + 10 * seg_bytes;
    mem.grow_to(grown_cap)?;
    assert_eq!(store.refresh_capacity().await?, grown_cap);

    for (key, payload) in &keys {
      assert_eq!(&store.get(key).await?.data, payload);
    }
    Ok(())
  }))
}
