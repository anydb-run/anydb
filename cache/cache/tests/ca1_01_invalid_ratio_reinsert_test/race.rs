//! Concurrency race tests for `remove()` interleaved with reclaim reading and direct reinsertion.

use std::{path::Path, rc::Rc};

use hio_buf::io_align;
use hio_cache::{RecoverMode, RegionCache, RegionCfg};
use hio_exec::spawn_local;

use super::{driver::IoGate, run_gate};

#[test]
fn ca1_01_remove_old_active_during_reclaim_read_does_not_wipe_tombstone() {
  run_gate(|driver| async move {
    let align = io_align();
    let region_byte = (6 * align) as u64;
    let val_len = align - 256;
    let dir = Path::new("/ca1_01_race_stage_tombstone");

    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(5 * align)
      .with_hot_hit_threshold(2)
      .with_reinsert_max_bytes(2 * align)
      .with_recover_mode(RecoverMode::Strict);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    let hot_val = vec![0x11_u8; val_len];
    cache
      .put(b"r0-hot", &hot_val)
      .await
      .map_err(|e| format!("{e}"))?;
    for i in 0_u32..4 {
      cache
        .put(
          format!("r0-c{i}").as_bytes(),
          &vec![0x20_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }
    cache.flush().await.map_err(|e| format!("flush r0: {e}"))?;

    for _ in 0..3 {
      assert!(
        cache
          .get_rc_checked(b"r0-hot")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }

    // Fill region 1; staged tombstones during reclaim of r0 must not land in r1's wiped stage_buf.
    let r1_k0_val = vec![0x33_u8; val_len];
    cache
      .put(b"r1-k0", &r1_k0_val)
      .await
      .map_err(|e| format!("{e}"))?;
    for i in 1_u32..5 {
      cache
        .put(
          format!("r1-k{i}").as_bytes(),
          &vec![0x40_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    IoGate::set_permits(&driver.read_gate, Some(0));
    driver.gate_reads.set(true);

    let cache_put = cache.clone();
    let trig_val = vec![0x55_u8; val_len];
    let trig_put = trig_val.clone();
    let put_task = spawn_local(async move { cache_put.put(b"trigger", &trig_put).await });

    // Pause inside `collect_hot_reinserts` while `active_id` is still region 1.
    IoGate::wait_entered(&driver.read_gate, 1).await;
    assert!(cache.remove(b"r1-k0"));
    driver.gate_reads.set(false);
    IoGate::set_permits(&driver.read_gate, None);

    put_task
      .await
      .map_err(|e| format!("join error: {e:?}"))?
      .map_err(|e| format!("put trigger: {e}"))?;

    assert_eq!(
      cache
        .get_rc_checked(b"r1-k0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"r0-hot")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot_val.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"trigger")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(trig_val.as_slice())
    );

    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(driver, cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      strict
        .get_rc_checked(b"r1-k0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      strict
        .get_rc_checked(b"r0-hot")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot_val.as_slice())
    );
    assert_eq!(
      strict
        .get_rc_checked(b"trigger")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(trig_val.as_slice())
    );
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_remove_during_direct_reinsert_preserves_reserve_and_deletes() {
  run_gate(|driver| async move {
    let align = io_align();
    let region_byte = (5 * align) as u64;
    let small_val = align - 128;
    let big_val_len = 2 * align - 128;
    let dir = Path::new("/ca1_01_race_direct_reinsert");

    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(align / 2)
      .with_hot_hit_threshold(2)
      .with_reinsert_max_bytes(2 * align)
      .with_recover_mode(RecoverMode::Strict);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    let hot0_val = vec![0x61_u8; small_val];
    let hot1_val = vec![0x62_u8; small_val];
    cache
      .put(b"hot-0", &hot0_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"hot-1", &hot1_val)
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"cold-0", &vec![0x63_u8; small_val])
      .await
      .map_err(|e| format!("{e}"))?;
    cache
      .put(b"cold-1", &vec![0x64_u8; small_val])
      .await
      .map_err(|e| format!("{e}"))?;

    for _ in 0..3 {
      assert!(
        cache
          .get_rc_checked(b"hot-0")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
      assert!(
        cache
          .get_rc_checked(b"hot-1")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }

    for i in 0_u32..4 {
      cache
        .put(
          format!("r1-{i}").as_bytes(),
          &vec![0x70_u8 + i as u8; small_val],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    // Gate only data-batch writes (`off >= align`) to pause inside `Step::Direct` for `hot-0`.
    IoGate::set_permits(&driver.write_gate, Some(0));
    driver.gate_write_min_off.set(align as u64);

    let cache_put = cache.clone();
    let big_val = vec![0x9A_u8; big_val_len];
    let big_put = big_val.clone();
    let put_task = spawn_local(async move { cache_put.put(b"k-trigger", &big_put).await });

    IoGate::wait_entered(&driver.write_gate, 1).await;
    assert!(cache.remove(b"r1-0"));
    assert!(cache.remove(b"hot-0"));
    driver.gate_write_min_off.set(u64::MAX);
    IoGate::set_permits(&driver.write_gate, None);

    put_task
      .await
      .map_err(|e| format!("join error: {e:?}"))?
      .map_err(|e| format!("put big trigger: {e}"))?;

    assert_eq!(
      cache
        .get_rc_checked(b"r1-0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"hot-0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      cache
        .get_rc_checked(b"hot-1")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot1_val.as_slice())
    );
    assert_eq!(
      cache
        .get_rc_checked(b"k-trigger")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(big_val.as_slice())
    );

    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(driver, cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      strict
        .get_rc_checked(b"r1-0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      strict
        .get_rc_checked(b"hot-0")
        .await
        .map_err(|e| format!("{e}"))?,
      None
    );
    assert_eq!(
      strict
        .get_rc_checked(b"hot-1")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot1_val.as_slice())
    );
    assert_eq!(
      strict
        .get_rc_checked(b"k-trigger")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(big_val.as_slice())
    );
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_remove_same_key_during_reclaim_read_keeps_newer_put() {
  run_gate(|driver| async move {
    let align = io_align();
    let region_byte = (6 * align) as u64;
    let val_len = align - 256;
    let dir = Path::new("/ca1_01_race_tombstone_before_put");

    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(5 * align)
      .with_hot_hit_threshold(2)
      .with_reinsert_max_bytes(2 * align)
      .with_recover_mode(RecoverMode::Strict);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    let hot_val = vec![0x11_u8; val_len];
    cache
      .put(b"r0-hot", &hot_val)
      .await
      .map_err(|e| format!("{e}"))?;
    for i in 0_u32..4 {
      cache
        .put(
          format!("r0-c{i}").as_bytes(),
          &vec![0x20_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }
    cache.flush().await.map_err(|e| format!("flush r0: {e}"))?;

    for _ in 0..3 {
      assert!(
        cache
          .get_rc_checked(b"r0-hot")
          .await
          .map_err(|e| format!("{e}"))?
          .is_some()
      );
    }

    let v_old = vec![0x33_u8; val_len];
    cache
      .put(b"k-race", &v_old)
      .await
      .map_err(|e| format!("{e}"))?;
    for i in 1_u32..5 {
      cache
        .put(
          format!("r1-k{i}").as_bytes(),
          &vec![0x40_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    IoGate::set_permits(&driver.read_gate, Some(0));
    driver.gate_reads.set(true);

    let cache_put = cache.clone();
    let v_new = vec![0x5A_u8; val_len];
    let v_put = v_new.clone();
    let put_task = spawn_local(async move { cache_put.put(b"k-race", &v_put).await });

    // Pause inside `reclaim_region_locked` while `state.reclaiming` is set.
    IoGate::wait_entered(&driver.read_gate, 1).await;
    assert!(cache.remove(b"k-race"));
    driver.gate_reads.set(false);
    IoGate::set_permits(&driver.read_gate, None);

    put_task
      .await
      .map_err(|e| format!("join error: {e:?}"))?
      .map_err(|e| format!("put k-race: {e}"))?;

    assert_eq!(
      cache
        .get_rc_checked(b"k-race")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_new.as_slice())
    );
    cache.flush().await.map_err(|e| format!("flush: {e}"))?;
    assert_eq!(
      cache
        .get_rc_checked(b"k-race")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_new.as_slice())
    );
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(driver, cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      strict
        .get_rc_checked(b"k-race")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_new.as_slice())
    );
    assert_eq!(
      strict
        .get_rc_checked(b"r0-hot")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(hot_val.as_slice())
    );
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}

#[test]
fn ca1_01_remove_same_key_during_reclaim_sync_direct_keeps_newer_put() {
  run_gate(|driver| async move {
    let align = io_align();
    let region_byte = (5 * align) as u64;
    let val_len = align - 256;
    let dir = Path::new("/ca1_01_race_tombstone_sync_direct");

    let cfg = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(align / 2)
      .with_reinsert_max_bytes(0)
      .with_recover_mode(RecoverMode::Strict);

    let cache = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .map_err(|e| format!("open: {e}"))?;

    for i in 0_u32..4 {
      cache
        .put(
          format!("r0-{i}").as_bytes(),
          &vec![0x10_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    let v_old = vec![0x33_u8; val_len];
    cache
      .put(b"k-race", &v_old)
      .await
      .map_err(|e| format!("{e}"))?;
    for i in 1_u32..4 {
      cache
        .put(
          format!("r1-{i}").as_bytes(),
          &vec![0x40_u8 + i as u8; val_len],
        )
        .await
        .map_err(|e| format!("{e}"))?;
    }

    IoGate::set_permits(&driver.sync_gate, Some(0));
    driver.gate_syncs.set(true);

    let cache_put = cache.clone();
    let v_new = vec![0x7C_u8; val_len];
    let v_put = v_new.clone();
    let put_task = spawn_local(async move { cache_put.put(b"k-race", &v_put).await });

    // Pause inside `reclaim_region_in_place` within `reclaim_region_locked`.
    IoGate::wait_entered(&driver.sync_gate, 1).await;
    assert!(cache.remove(b"k-race"));
    driver.gate_syncs.set(false);
    IoGate::set_permits(&driver.sync_gate, None);

    put_task
      .await
      .map_err(|e| format!("join error: {e:?}"))?
      .map_err(|e| format!("put k-race: {e}"))?;

    cache.flush().await.map_err(|e| format!("flush: {e}"))?;
    assert_eq!(
      cache
        .get_rc_checked(b"k-race")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_new.as_slice())
    );
    cache.close().await.map_err(|e| format!("close: {e}"))?;

    let strict = RegionCache::open(driver, cfg)
      .await
      .map_err(|e| format!("strict reopen: {e}"))?;
    assert_eq!(
      strict
        .get_rc_checked(b"k-race")
        .await
        .map_err(|e| format!("{e}"))?
        .as_deref(),
      Some(v_new.as_slice())
    );
    strict
      .close()
      .await
      .map_err(|e| format!("close strict: {e}"))?;
    Ok(())
  });
}
