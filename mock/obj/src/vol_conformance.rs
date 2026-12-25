//! Trait-only async conformance checks for `anydb_spi_obj::VolStore` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::future::Future;

use anydb_spi_obj::{VolErr, VolResult, VolStore};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond { Ok(()) } else { Err(Box::from(msg)) }
}

/// Verifies [`VolStore`] alignment validation, out-of-bounds checks, flush durability,
/// range discard preserving adjacent data, rewrite accuracy, and capacity refresh consistency.
pub async fn verify_vol_store<V: VolStore>(vol: &V) -> Result<(), Box<str>> {
  let align = vol.align_byte();
  check(
    align > 0 && align.is_power_of_two(),
    "vol align_byte must be a non-zero power of two",
  )?;
  let cap = vol.capacity_byte();
  let align_u64 = u64::from(align);
  check(
    cap >= align_u64.saturating_mul(2) && cap.is_multiple_of(align_u64),
    "vol capacity_byte must be aligned and >= 2 * align_byte",
  )?;
  let _kind = vol.vol_kind();

  if align > 1 {
    let mut bad_buf = vec![0_u8; align as usize];
    let bad_off_write = vol.write_at(1, &bad_buf).await;
    check(
      matches!(bad_off_write, Err(VolErr::Unaligned { .. })),
      "unaligned write_at offset must return VolErr::Unaligned",
    )?;
    let bad_off_read = vol.read_at(1, &mut bad_buf).await;
    check(
      matches!(bad_off_read, Err(VolErr::Unaligned { .. })),
      "unaligned read_at offset must return VolErr::Unaligned",
    )?;
    let bad_off_discard = vol.discard(1, align_u64).await;
    check(
      matches!(bad_off_discard, Err(VolErr::Unaligned { .. })),
      "unaligned discard offset must return VolErr::Unaligned",
    )?;

    let short = vec![0_u8; (align - 1) as usize];
    let bad_len_write = vol.write_at(0, &short).await;
    check(
      matches!(bad_len_write, Err(VolErr::Unaligned { .. })),
      "unaligned write_at length must return VolErr::Unaligned",
    )?;
  }

  let oob_buf = vec![0xAA_u8; align as usize];
  let oob_write = vol.write_at(cap, &oob_buf).await;
  check(
    matches!(oob_write, Err(VolErr::OutOfBounds { .. })),
    "out-of-bounds write_at must return VolErr::OutOfBounds",
  )?;
  let mut oob_read_buf = vec![0_u8; align as usize];
  let oob_read = vol.read_at(cap, &mut oob_read_buf).await;
  check(
    matches!(oob_read, Err(VolErr::OutOfBounds { .. })),
    "out-of-bounds read_at must return VolErr::OutOfBounds",
  )?;

  let mut block_0: Vec<u8> = (0..align as usize)
    .map(|i| ((i * 29 + 3) & 0xFF) as u8)
    .collect();
  if let Some(first) = block_0.first_mut() {
    *first |= 1;
  }
  let w0 = vol
    .write_at(0, &block_0)
    .await
    .map_err(|e| format!("aligned write_at block 0 failed: {e}").into_boxed_str())?;
  check(w0 == block_0.len(), "write_at block 0 byte count mismatch")?;

  let has_third = cap >= align_u64.saturating_mul(3);
  let discard_off = if has_third { align_u64 } else { 0 };
  let block_mid: Vec<u8> = (0..align as usize)
    .map(|i| ((i * 41 + 17) | 0x01) as u8)
    .collect();
  let block_next: Vec<u8> = (0..align as usize)
    .map(|i| ((i * 53 + 9) | 0x02) as u8)
    .collect();

  if has_third {
    let w1 = vol
      .write_at(align_u64, &block_mid)
      .await
      .map_err(|e| format!("aligned write_at block 1 failed: {e}").into_boxed_str())?;
    check(
      w1 == block_mid.len(),
      "write_at block 1 byte count mismatch",
    )?;
    let w2 = vol
      .write_at(align_u64 * 2, &block_next)
      .await
      .map_err(|e| format!("aligned write_at block 2 failed: {e}").into_boxed_str())?;
    check(
      w2 == block_next.len(),
      "write_at block 2 byte count mismatch",
    )?;
  } else {
    let w1 = vol
      .write_at(align_u64, &block_next)
      .await
      .map_err(|e| format!("aligned write_at block 1 failed: {e}").into_boxed_str())?;
    check(
      w1 == block_next.len(),
      "write_at block 1 byte count mismatch",
    )?;
  }

  vol
    .flush()
    .await
    .map_err(|e| format!("flush failed: {e}").into_boxed_str())?;

  let mut read_back = vec![0_u8; align as usize];
  let read_len = vol
    .read_at(0, &mut read_back)
    .await
    .map_err(|e| format!("aligned read_at failed: {e}").into_boxed_str())?;
  check(read_len == align as usize, "read_at byte count mismatch")?;
  check(read_back == block_0, "read_at payload mismatch after flush")?;

  // Discard only the target block; do not assert zeroed bytes because BLKDISCARD semantics
  // allow implementation-defined pre-rewrite contents. Verify adjacent blocks and rewrite.
  vol
    .discard(discard_off, align_u64)
    .await
    .map_err(|e| format!("discard failed: {e}").into_boxed_str())?;
  vol
    .flush()
    .await
    .map_err(|e| format!("flush after discard failed: {e}").into_boxed_str())?;

  if has_third {
    let mut adj_before = vec![0_u8; align as usize];
    let n0 = vol
      .read_at(0, &mut adj_before)
      .await
      .map_err(|e| format!("read_at before discarded range failed: {e}").into_boxed_str())?;
    check(
      n0 == align as usize && adj_before == block_0,
      "block before discarded range was modified",
    )?;
    let mut adj_after = vec![0_u8; align as usize];
    let n2 = vol
      .read_at(align_u64 * 2, &mut adj_after)
      .await
      .map_err(|e| format!("read_at after discarded range failed: {e}").into_boxed_str())?;
    check(
      n2 == align as usize && adj_after == block_next,
      "block after discarded range was modified",
    )?;
  } else {
    let mut adj_after = vec![0_u8; align as usize];
    let n1 = vol
      .read_at(align_u64, &mut adj_after)
      .await
      .map_err(|e| format!("read_at adjacent block failed: {e}").into_boxed_str())?;
    check(
      n1 == align as usize && adj_after == block_next,
      "adjacent block after discard was modified",
    )?;
  }

  let rewrite: Vec<u8> = (0..align as usize)
    .map(|i| ((i * 71 + 5) & 0xFF) as u8)
    .collect();
  let rw = vol
    .write_at(discard_off, &rewrite)
    .await
    .map_err(|e| format!("rewrite after discard failed: {e}").into_boxed_str())?;
  check(
    rw == rewrite.len(),
    "rewrite after discard byte count mismatch",
  )?;
  vol
    .flush()
    .await
    .map_err(|e| format!("flush after rewrite failed: {e}").into_boxed_str())?;

  let mut rw_back = vec![0_u8; align as usize];
  let rw_len = vol
    .read_at(discard_off, &mut rw_back)
    .await
    .map_err(|e| format!("read_at after rewrite failed: {e}").into_boxed_str())?;
  check(
    rw_len == align as usize && rw_back == rewrite,
    "rewritten discarded block payload mismatch",
  )?;

  let refreshed = vol
    .refresh_capacity()
    .await
    .map_err(|e| format!("refresh_capacity failed: {e}").into_boxed_str())?;
  check(
    refreshed == vol.capacity_byte() && refreshed >= cap,
    "refresh_capacity inconsistent with capacity_byte",
  )?;
  Ok(())
}

/// Verifies online capacity expansion via `grow` followed by `refresh_capacity` and tail I/O.
pub async fn verify_vol_grow<V, F, Fut>(vol: &V, grow: F) -> Result<(), Box<str>>
where
  V: VolStore,
  F: FnOnce(u64) -> Fut,
  Fut: Future<Output = VolResult<()>>,
{
  let align = vol.align_byte();
  let align_u64 = u64::from(align);
  let old_cap = vol.capacity_byte();
  let new_cap = old_cap.saturating_add(align_u64.saturating_mul(2));

  grow(new_cap)
    .await
    .map_err(|e| format!("volume grow failed: {e}").into_boxed_str())?;
  let refreshed = vol
    .refresh_capacity()
    .await
    .map_err(|e| format!("refresh_capacity after grow failed: {e}").into_boxed_str())?;
  check(
    refreshed >= new_cap && vol.capacity_byte() == refreshed,
    "capacity_byte did not advance after grow + refresh_capacity",
  )?;

  let tail_data = vec![0x5C_u8; align as usize];
  let written = vol
    .write_at(old_cap, &tail_data)
    .await
    .map_err(|e| format!("write_at in grown region failed: {e}").into_boxed_str())?;
  check(
    written == tail_data.len(),
    "grown region write count mismatch",
  )?;
  vol
    .flush()
    .await
    .map_err(|e| format!("flush in grown region failed: {e}").into_boxed_str())?;

  let mut got = vec![0_u8; align as usize];
  let read_len = vol
    .read_at(old_cap, &mut got)
    .await
    .map_err(|e| format!("read_at in grown region failed: {e}").into_boxed_str())?;
  check(
    read_len == tail_data.len() && got == tail_data,
    "grown region read_at mismatch",
  )?;
  Ok(())
}
