//! Stateless indexed and header-based [`VersionEdit`] validation over declared SST key domains.

use ihash::{HashSet, HashSetExt};

use crate::{
  error::{FormatErr, FormatResult},
  manifest::{
    DEFAULT_MAX_MANIFEST_CHECKPOINTS, Manifest, ManifestCheckpoint, ManifestLimits, VersionEdit,
    bad_block, check_next_sst_id, commit_edit_tail, too_large, validate_checkpoints,
    validate_sst_li,
  },
};

type EditIdSets = (HashSet<u64>, HashSet<u64>);

/// Borrowed Manifest header fields used for stateless [`VersionEdit`] validation.
#[derive(Clone, Copy, Debug)]
pub struct ManifestHeaderRef<'a> {
  /// Virtual shard identifier.
  pub shard_id: u64,
  /// Current manifest edit sequence.
  pub edit_seq: u64,
  /// Current fencing epoch.
  pub epoch: u64,
  /// Currently persisted read-view checkpoints.
  pub checkpoints: &'a [ManifestCheckpoint],
}

impl<'a> ManifestHeaderRef<'a> {
  fn of_manifest(manifest: &'a Manifest) -> Self {
    Self {
      shard_id: manifest.shard_id,
      edit_seq: manifest.edit_seq,
      epoch: manifest.epoch,
      checkpoints: manifest.checkpoints.as_slice(),
    }
  }
}

fn validate_edit_core(
  header: ManifestHeaderRef<'_>,
  live_ids: Option<&HashSet<u64>>,
  sst_cnt: usize,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> FormatResult<EditIdSets> {
  if edit.shard_id != header.shard_id {
    return Err(bad_block(format!(
      "version edit shard mismatch: expected {}, got {}",
      header.shard_id, edit.shard_id
    )));
  }
  let expected_seq = header
    .edit_seq
    .checked_add(1)
    .ok_or_else(|| FormatErr::InvalidBlock("manifest edit_seq u64 overflow".into()))?;
  if edit.edit_seq != expected_seq {
    return Err(bad_block(format!(
      "non-monotonic version edit seq: expected {expected_seq}, got {}",
      edit.edit_seq
    )));
  }
  if edit.epoch < header.epoch {
    return Err(bad_block(format!(
      "version edit epoch regression: current {}, got {}",
      header.epoch, edit.epoch
    )));
  }

  let mut del_set = HashSet::with_capacity(edit.del_sst_id_li.len());
  for &del_id in &edit.del_sst_id_li {
    if !del_set.insert(del_id) {
      return Err(bad_block(format!(
        "duplicate deleted sst_id {del_id} in version edit"
      )));
    }
    if let Some(live) = live_ids
      && !live.contains(&del_id)
    {
      return Err(bad_block(
        "version edit references missing deleted SST".to_owned(),
      ));
    }
  }

  validate_sst_li(&edit.add_sst_li, limits)?;
  let mut add_set = HashSet::with_capacity(edit.add_sst_li.len());
  for meta in &edit.add_sst_li {
    if !add_set.insert(meta.sst_id) {
      return Err(bad_block(format!(
        "duplicate added sst_id {} in version edit",
        meta.sst_id
      )));
    }
    if let Some(live) = live_ids
      && !del_set.contains(&meta.sst_id)
      && live.contains(&meta.sst_id)
    {
      return Err(bad_block(format!("duplicate added sst_id {}", meta.sst_id)));
    }
  }

  let resulting_len = sst_cnt
    .saturating_sub(del_set.len())
    .saturating_add(add_set.len());
  if resulting_len > limits.max_sst_cnt {
    return Err(too_large(resulting_len, limits.max_sst_cnt));
  }
  validate_checkpoints(&edit.add_checkpoints, limits)?;
  if !edit.add_checkpoints.is_empty() || !edit.del_checkpoint_id_li.is_empty() {
    let surviving = |id: u64| !edit.del_checkpoint_id_li.contains(&id);
    let kept = header
      .checkpoints
      .iter()
      .filter(|c| surviving(c.id))
      .count();
    let added = edit
      .add_checkpoints
      .iter()
      .enumerate()
      .filter(|&(i, cp)| {
        !edit.add_checkpoints[..i].iter().any(|p| p.id == cp.id)
          && !header
            .checkpoints
            .iter()
            .any(|o| o.id == cp.id && surviving(o.id))
      })
      .count();
    let after_len = kept.saturating_add(added);
    if after_len > DEFAULT_MAX_MANIFEST_CHECKPOINTS {
      return Err(too_large(after_len, DEFAULT_MAX_MANIFEST_CHECKPOINTS));
    }
  }
  Ok((del_set, add_set))
}

pub(super) fn validate_edit_basics(
  manifest: &Manifest,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> FormatResult<EditIdSets> {
  validate_edit_core(
    ManifestHeaderRef::of_manifest(manifest),
    None,
    manifest.sst_li.len(),
    edit,
    limits,
  )
}

fn validate_edit_sets_indexed(
  manifest: &Manifest,
  edit: &VersionEdit,
  live_ids: &HashSet<u64>,
  limits: ManifestLimits,
) -> FormatResult<EditIdSets> {
  validate_edit_core(
    ManifestHeaderRef::of_manifest(manifest),
    Some(live_ids),
    manifest.sst_li.len(),
    edit,
    limits,
  )
}

/// Validates a [`VersionEdit`] against an explicit Manifest header and live SST index.
pub fn validate_edit_against_header(
  header: ManifestHeaderRef<'_>,
  live_ids: &HashSet<u64>,
  edit: &VersionEdit,
  limits: ManifestLimits,
) -> FormatResult<()> {
  let _ = validate_edit_core(header, Some(live_ids), live_ids.len(), edit, limits)?;
  Ok(())
}

/// Validates a [`VersionEdit`] against `manifest` and `live_ids` before persistence without mutating state.
pub fn validate_edit_against_indexed(
  manifest: &Manifest,
  edit: &VersionEdit,
  live_ids: &HashSet<u64>,
  limits: ManifestLimits,
) -> FormatResult<()> {
  let _ = validate_edit_sets_indexed(manifest, edit, live_ids, limits)?;
  Ok(())
}

/// Applies one verified [`VersionEdit`] in `O(|edit|)` time using caller-maintained `live_ids`
/// (avoiding full `manifest.sst_li` scans on steady-state single-SST flushes).
pub fn apply_version_edit_indexed(
  manifest: &mut Manifest,
  edit: &VersionEdit,
  live_ids: &mut HashSet<u64>,
  limits: ManifestLimits,
) -> FormatResult<()> {
  let (del_set, add_set) = validate_edit_sets_indexed(manifest, edit, live_ids, limits)?;
  let mut max_added = 0_u64;
  for meta in &edit.add_sst_li {
    max_added = max_added.max(meta.sst_id);
  }
  let next_after_added = check_next_sst_id(max_added)?;
  if !del_set.is_empty() {
    manifest.sst_li.retain(|m| !del_set.contains(&m.sst_id));
    for &del_id in &del_set {
      live_ids.remove(&del_id);
    }
  }
  if !add_set.is_empty() {
    for meta in &edit.add_sst_li {
      live_ids.insert(meta.sst_id);
    }
    manifest.sst_li.extend(edit.add_sst_li.iter().cloned());
  }
  commit_edit_tail(manifest, edit, next_after_added);
  Ok(())
}
