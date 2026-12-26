//! Shared bounded-retry Manifest loader and bounded-concurrency `!Send` async batch executor.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};

use crate::{
  error::FormatErr,
  filter::FilterKeyDomain,
  manifest::{
    Manifest, ManifestLimits, apply_version_edit_with_domain,
    decode_manifest_with_limits_with_domain, decode_version_edit_with_limits_with_domain,
  },
};

/// Maximum checkpoint + edit convergence attempts when concurrent GC prunes folded edits.
pub const MAX_MANIFEST_LOAD_ATTEMPTS: usize = 4;

/// Reconstructed shard Manifest state returned by [`load_manifest_with_edits`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedManifestState {
  /// Latest Manifest snapshot after folding all incremental `VersionEdit` entries.
  pub manifest: Manifest,
  /// Whether a persisted `shard/<id>/manifest` checkpoint object existed.
  pub has_checkpoint: bool,
  /// Persisted object version of the checkpoint when present.
  pub ckpt_ver: Option<u64>,
  /// `edit_seq` stored directly inside the persisted checkpoint (`0` when absent).
  pub ckpt_edit_seq: u64,
  /// Number of incremental edits applied after the persisted checkpoint.
  pub edits_since_ckpt: u64,
}

/// Error returned by [`load_manifest_with_edits`], separating format corruption from storage errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestLoadErr<E> {
  /// Checkpoint or incremental edit log failed format or sequence-continuity validation.
  Format(FormatErr),
  /// Storage callback error surfaced during checkpoint/edit reads or listing.
  Storage(E),
}

/// Loads a shard's `Manifest` checkpoint and folds trailing `VersionEdit` entries with up to
/// [`MAX_MANIFEST_LOAD_ATTEMPTS`] bounded convergence retries if a concurrent checkpoint/prune
/// removes edits after `fetch_ckpt` and before `list_edits` / `fetch_edit`.
pub async fn load_manifest_with_edits<
  K,
  E,
  FGetCkpt,
  FutGetCkpt,
  FListEdits,
  FutListEdits,
  FGetEdit,
  FutGetEdit,
>(
  shard_id: u64,
  limits: ManifestLimits,
  fetch_ckpt: FGetCkpt,
  list_edits: FListEdits,
  fetch_edit: FGetEdit,
) -> Result<Option<LoadedManifestState>, ManifestLoadErr<E>>
where
  K: Ord,
  FGetCkpt: FnMut() -> FutGetCkpt,
  FutGetCkpt: Future<Output = Result<Option<(u64, Vec<u8>)>, E>>,
  FListEdits: FnMut(u64) -> FutListEdits,
  FutListEdits: Future<Output = Result<Vec<(u64, K)>, E>>,
  FGetEdit: FnMut(&K) -> FutGetEdit,
  FutGetEdit: Future<Output = Result<Option<Vec<u8>>, E>>,
{
  load_manifest_with_edits_with_domain(
    shard_id,
    limits,
    FilterKeyDomain::FullKey,
    fetch_ckpt,
    list_edits,
    fetch_edit,
  )
  .await
}

/// Loads and folds Manifest checkpoint + incremental edits validating SST key bounds under `domain`.
pub async fn load_manifest_with_edits_with_domain<
  K,
  E,
  FGetCkpt,
  FutGetCkpt,
  FListEdits,
  FutListEdits,
  FGetEdit,
  FutGetEdit,
>(
  shard_id: u64,
  limits: ManifestLimits,
  domain: FilterKeyDomain,
  mut fetch_ckpt: FGetCkpt,
  mut list_edits: FListEdits,
  mut fetch_edit: FGetEdit,
) -> Result<Option<LoadedManifestState>, ManifestLoadErr<E>>
where
  K: Ord,
  FGetCkpt: FnMut() -> FutGetCkpt,
  FutGetCkpt: Future<Output = Result<Option<(u64, Vec<u8>)>, E>>,
  FListEdits: FnMut(u64) -> FutListEdits,
  FutListEdits: Future<Output = Result<Vec<(u64, K)>, E>>,
  FGetEdit: FnMut(&K) -> FutGetEdit,
  FutGetEdit: Future<Output = Result<Option<Vec<u8>>, E>>,
{
  for attempt in 0..MAX_MANIFEST_LOAD_ATTEMPTS {
    let ckpt = fetch_ckpt().await.map_err(ManifestLoadErr::Storage)?;
    let (mut manifest, has_checkpoint, ckpt_ver) = match ckpt {
      Some((ver, bytes)) => {
        let decoded = decode_manifest_with_limits_with_domain(&bytes, limits, domain)
          .map_err(ManifestLoadErr::Format)?;
        if decoded.shard_id != shard_id {
          return Err(ManifestLoadErr::Format(FormatErr::InvalidBlock(
            format!(
              "manifest shard_id mismatch: expected {shard_id}, got {}",
              decoded.shard_id
            )
            .into(),
          )));
        }
        (decoded, true, Some(ver))
      }
      None => (
        Manifest {
          shard_id,
          epoch: 0,
          edit_seq: 0,
          next_sst_id: 1,
          wal_flushed_seq: 0,
          low_watermark_seq: 0,
          sst_li: Vec::new(),
          checkpoints: Vec::new(),
        },
        false,
        None,
      ),
    };
    let ckpt_edit_seq = manifest.edit_seq;
    let after_seq = if has_checkpoint { manifest.edit_seq } else { 0 };
    let mut edit_keys = list_edits(after_seq)
      .await
      .map_err(ManifestLoadErr::Storage)?;
    if !has_checkpoint && edit_keys.is_empty() {
      return Ok(None);
    }

    edit_keys.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut edits_since_ckpt = 0_u64;
    let mut need_retry = false;

    for (seq, key) in edit_keys {
      if seq == 0 {
        return Err(ManifestLoadErr::Format(FormatErr::InvalidBlock(
          "manifest edit sequence 0 is invalid".into(),
        )));
      }
      if seq <= manifest.edit_seq {
        continue;
      }
      let expected = manifest.edit_seq.checked_add(1).ok_or_else(|| {
        ManifestLoadErr::Format(FormatErr::InvalidBlock(
          "manifest edit_seq u64 overflow".into(),
        ))
      })?;
      if seq != expected {
        if attempt + 1 < MAX_MANIFEST_LOAD_ATTEMPTS {
          need_retry = true;
          break;
        }
        return Err(ManifestLoadErr::Format(FormatErr::InvalidBlock(
          format!("manifest edit gap: expected seq {expected}, got {seq}").into(),
        )));
      }
      let Some(raw) = fetch_edit(&key).await.map_err(ManifestLoadErr::Storage)? else {
        if attempt + 1 < MAX_MANIFEST_LOAD_ATTEMPTS {
          need_retry = true;
          break;
        }
        return Err(ManifestLoadErr::Format(FormatErr::InvalidBlock(
          format!("manifest edit gap: missing edit seq {seq}").into(),
        )));
      };
      let edit = decode_version_edit_with_limits_with_domain(&raw, limits, domain)
        .map_err(ManifestLoadErr::Format)?;
      apply_version_edit_with_domain(&mut manifest, &edit, limits, domain)
        .map_err(ManifestLoadErr::Format)?;
      edits_since_ckpt = edits_since_ckpt.saturating_add(1);
    }

    if !need_retry {
      return Ok(Some(LoadedManifestState {
        manifest,
        has_checkpoint,
        ckpt_ver,
        ckpt_edit_seq,
        edits_since_ckpt,
      }));
    }
  }

  Err(ManifestLoadErr::Format(FormatErr::InvalidBlock(
    "manifest load exceeded bounded retry budget".into(),
  )))
}

/// Executes `op` across `items` in bounded concurrent batches without `Arc` or `Send` bounds.
pub async fn join_bounded<T, R, E, F, Fut>(
  items: &[T],
  concurrency: usize,
  mut op: F,
) -> Result<Vec<R>, E>
where
  F: FnMut(&T) -> Fut,
  Fut: Future<Output = Result<R, E>>,
{
  let width = concurrency.max(1);
  let mut out = Vec::with_capacity(items.len());
  for chunk in items.chunks(width) {
    let mut futs: Vec<Option<Pin<Box<Fut>>>> = Vec::with_capacity(chunk.len());
    let mut results: Vec<Option<R>> = (0..chunk.len()).map(|_| None).collect();
    for item in chunk {
      futs.push(Some(Box::pin(op(item))));
    }
    let mut remaining = futs.len();
    let mut first_err: Option<E> = None;

    poll_fn(|cx| {
      for (idx, slot) in futs.iter_mut().enumerate() {
        let Some(fut) = slot.as_mut() else {
          continue;
        };
        if let Poll::Ready(res) = fut.as_mut().poll(cx) {
          *slot = None;
          remaining = remaining.saturating_sub(1);
          match res {
            Ok(val) => results[idx] = Some(val),
            Err(err) => {
              if first_err.is_none() {
                first_err = Some(err);
              }
            }
          }
        }
      }
      if remaining == 0 {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;

    if let Some(err) = first_err {
      return Err(err);
    }
    for res in results.into_iter().flatten() {
      out.push(res);
    }
  }
  Ok(out)
}
