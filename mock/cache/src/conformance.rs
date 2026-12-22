//! Trait-only async conformance checks for `anydb_spi_cache` implementations.
//!
//! Every check returns `Result<(), Box<str>>` without panicking or asserting.

use core::result::Result as CoreResult;

use anydb_spi_cache::{AdmitDecision, BlockCache, BlockKey, CacheHint};
use hio_buf::AlignedBuf;

fn check(cond: bool, msg: impl Into<Box<str>>) -> CoreResult<(), Box<str>> {
  if cond { Ok(()) } else { Err(msg.into()) }
}

/// Verifies miss/put/get/get_aligned/invalidate/LowBypass behavior on [`BlockCache`].
pub async fn verify_block_cache<C: BlockCache>(
  cache: &C,
  key: BlockKey,
  data: &[u8],
) -> CoreResult<(), Box<str>> {
  let miss_before = cache.stat().misses;
  let absent = cache
    .get(key)
    .await
    .map_err(|err| format!("initial get failed: {err}"))?;
  check(absent.is_none(), "expected cache miss for fresh key")?;
  check(
    cache.stat().misses > miss_before,
    "miss counter did not advance on cache miss",
  )?;

  let decision = cache
    .put(key, data, CacheHint::Normal)
    .await
    .map_err(|err| format!("put failed: {err}"))?;
  check(
    decision == AdmitDecision::Admit,
    "expected CacheHint::Normal block to be admitted",
  )?;

  let hit_before = cache.stat().hits;
  let got = cache
    .get(key)
    .await
    .map_err(|err| format!("get after put failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get after put returned None"))?;
  check(got.as_slice() == data, "get returned mismatched bytes")?;
  check(
    cache.stat().hits > hit_before,
    "hit counter did not advance on cache hit",
  )?;

  let got_aligned = cache
    .get_aligned(key)
    .await
    .map_err(|err| format!("get_aligned failed: {err}"))?
    .ok_or_else(|| Box::<str>::from("get_aligned returned None"))?;
  check(
    got_aligned.as_slice() == data,
    "get_aligned returned mismatched bytes",
  )?;

  let removed = cache
    .invalidate(key)
    .await
    .map_err(|err| format!("first invalidate failed: {err}"))?;
  check(removed, "invalidate returned false for present entry")?;
  let removed_again = cache
    .invalidate(key)
    .await
    .map_err(|err| format!("second invalidate failed: {err}"))?;
  check(!removed_again, "second invalidate returned true")?;

  let after = cache
    .get(key)
    .await
    .map_err(|err| format!("get after invalidate failed: {err}"))?;
  check(after.is_none(), "entry remained visible after invalidate")?;

  let bypass = cache
    .put_aligned(key, AlignedBuf::from_slice(data), CacheHint::LowBypass)
    .await
    .map_err(|err| format!("put_aligned LowBypass failed: {err}"))?;
  check(
    bypass == AdmitDecision::Reject,
    "CacheHint::LowBypass was not rejected",
  )?;
  Ok(())
}
