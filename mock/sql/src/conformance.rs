//! Trait-only contract conformance checks for `anydb_spi_sql`.

use anydb_spi_sql::{LogicalBatch, ReplSinkSpi, ReplSourceSpi};
use anydb_spi_type::CommitTs;

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

/// Verifies anti-loop replica tagging and monotonic checkpoint advancement on [`ReplSourceSpi`].
pub async fn check_repl_source<'b, S>(
  source: &mut S,
  batch: &'b S::Batch<'b>,
  expected_min_cp: S::Checkpoint,
) -> Result<(), Box<str>>
where
  S: ReplSourceSpi,
  S::Checkpoint: PartialOrd,
{
  let tag = source.txn_source_tag().get();
  check((1..=15).contains(&tag), "txn_source_tag must be in 1..=15")?;

  let before = source.checkpoint();
  let after = source
    .apply_batch(batch)
    .await
    .map_err(|err| Box::<str>::from(format!("apply_batch failed: {err}")))?;
  check(after >= before, "checkpoint must not move backwards")?;
  check(
    source.checkpoint() == after,
    "checkpoint() must match value returned by apply_batch",
  )?;
  check(
    after >= expected_min_cp,
    "checkpoint did not advance to expected watermark",
  )?;
  Ok(())
}

/// Verifies batch encoding and monotonic watermark acknowledgement on [`ReplSinkSpi`].
pub async fn check_repl_sink<K>(sink: &mut K, batch: &LogicalBatch<'_>) -> Result<(), Box<str>>
where
  K: ReplSinkSpi,
{
  let has_frame = sink
    .encode_batch(batch)
    .await
    .map_err(|err| Box::<str>::from(format!("encode_batch failed: {err}")))?
    .is_some();
  check(
    has_frame,
    "encode_batch on non-empty local batch must return Some",
  )?;
  sink
    .ack_watermark(batch.resolved_ts)
    .await
    .map_err(|err| Box::<str>::from(format!("ack_watermark failed: {err}")))?;
  let physical_ms = batch.resolved_ts.get().physical_ms;
  if physical_ms > 0 {
    let earlier = CommitTs::from_part(physical_ms - 1, 0);
    check(
      sink.ack_watermark(earlier).await.is_err(),
      "ack_watermark must reject backwards watermark",
    )?;
  }
  Ok(())
}
