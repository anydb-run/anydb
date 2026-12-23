//! Trait-only async conformance checks for `anydb_spi_obj::VolStore` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::future::Future;

use anydb_spi_obj::{VolErr, VolResult, VolStore};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

/// Verifies [`VolStore`] alignment validation, out-of-bounds checks, flush durability,
/// discard zeroing, and capacity refresh consistency.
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

  let pattern: Vec<u8> = (0..align as usize)
    .map(|i| ((i * 29 + 3) & 0xFF) as u8)
    .collect();
  let written = vol
    .write_at(0, &pattern)
    .await
    .map_err(|e| format!("aligned write_at failed: {e}").into_boxed_str())?;
  check(written == pattern.len(), "write_at byte count mismatch")?;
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
  check(read_back == pattern, "read_at payload mismatch after flush")?;

  vol
    .discard(0, align_u64)
    .await
    .map_err(|e| format!("discard failed: {e}").into_boxed_str())?;
  vol
    .flush()
    .await
    .map_err(|e| format!("flush after discard failed: {e}").into_boxed_str())?;
  let mut after_discard = vec![0xFF_u8; align as usize];
  let discard_read_len = vol
    .read_at(0, &mut after_discard)
    .await
    .map_err(|e| format!("read_at after discard failed: {e}").into_boxed_str())?;
  check(
    discard_read_len == align as usize && after_discard.iter().all(|b| *b == 0),
    "discarded range must read back zeroed",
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
  check(written == tail_data.len(), "grown region write count mismatch")?;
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
