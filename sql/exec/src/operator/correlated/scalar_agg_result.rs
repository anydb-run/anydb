use super::*;
use super::plan::{
  CorrelatedExecMode, CorrelatedSubqueryPlan, DecorrelatedScalarAgg, ResultAggMap, ScalarAggKey,
};
use super::scalar_agg::{
  ScalarAggFinalized, finalize_scalar_agg_groups, init_scalar_agg_empty, scan_scalar_agg_groups,
};

/// Memory charged for one inline key entry, including the map slot overhead.
pub(super) fn scalar_agg_key_entry_byte(key_len: usize) -> usize {
  key_len
    .saturating_add(size_of::<ScalarAggKey>())
    .saturating_add(32)
}

/// Memory charged for one cached scalar result value.
pub(super) fn scalar_agg_value_byte(value: &OwnedDatum) -> usize {
  row_work_mem_byte(slice::from_ref(value))
}

/// Memory charged for one cached finalized aggregate row.
pub(super) fn scalar_agg_row_byte(row: Option<&Vec<OwnedDatum>>) -> usize {
  row.map_or(0, |values| row_work_mem_byte(values))
}

/// Resident bytes held by a scalar aggregate result map.
pub(super) fn scalar_agg_result_map_byte<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> usize {
  if let Some(map) = &agg.result_map {
    map.iter().fold(0usize, |used, (key, value)| {
      used
        .saturating_add(scalar_agg_key_entry_byte(key.len()))
        .saturating_add(scalar_agg_value_byte(value))
    })
  } else if let Some(map) = &agg.result_agg_map {
    map.iter().fold(0usize, |used, (key, value)| {
      used
        .saturating_add(scalar_agg_key_entry_byte(key.len()))
        .saturating_add(scalar_agg_row_byte(value.as_ref()))
    })
  } else {
    0
  }
}

/// Resident bytes held by every scalar aggregate result map in a plan list.
pub(super) fn scalar_agg_total_result_byte<B: KvClient>(
  plan_li: &[CorrelatedSubqueryPlan<B>],
) -> usize {
  plan_li.iter().fold(0usize, |used, plan| {
    let CorrelatedExecMode::HashScalarAgg(agg) = &plan.mode else {
      return used;
    };
    used.saturating_add(scalar_agg_result_map_byte(agg))
  })
}

/// Sentinel map key marking a completed full inner scan of a scalar aggregate.
///
/// Canonical correlation keys always contain at least one length-prefixed
/// segment (five bytes), so one-byte sentinels cannot collide with real keys.
const SCALAR_AGG_SCAN_KEY: &[u8] = &[0];
/// Sentinel map key marking on-demand outer-key filtered aggregation.
const SCALAR_AGG_FILTERED_KEY: &[u8] = &[1];

/// Initialization state of the scalar aggregate result cache.
enum ScalarAggInitState {
  /// Empty aggregate values have not been computed yet.
  Uninit,
  /// Empty values are ready but neither scan strategy has run.
  EmptyReady,
  /// One full inner scan cached every group.
  FullDone,
  /// Results are computed only for requested outer correlation keys.
  Filtered,
}

pub(super) fn scalar_agg_map_contains<B: KvClient>(
  agg: &DecorrelatedScalarAgg<B>,
  key: &[u8],
) -> bool {
  agg.result_map.as_ref().is_some_and(|map| map.contains_key(key))
    || agg
      .result_agg_map
      .as_ref()
      .is_some_and(|map| map.contains_key(key))
}

/// Whether the scalar aggregate already cached every inner group.
pub(super) fn scalar_agg_full_done<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> bool {
  scalar_agg_map_contains(agg, SCALAR_AGG_SCAN_KEY)
}

fn scalar_agg_init_state<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> ScalarAggInitState {
  if agg.result_map.is_none() && agg.result_agg_map.is_none() {
    ScalarAggInitState::Uninit
  } else if scalar_agg_full_done(agg) {
    ScalarAggInitState::FullDone
  } else if scalar_agg_map_contains(agg, SCALAR_AGG_FILTERED_KEY) {
    ScalarAggInitState::Filtered
  } else {
    ScalarAggInitState::EmptyReady
  }
}

fn insert_scalar_agg_sentinel<B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  bytes: &'static [u8],
) -> usize {
  let key_byte = scalar_agg_key_entry_byte(bytes.len());
  let key = ScalarAggKey::from_slice(bytes);
  if let Some(map) = agg.result_map.as_mut() {
    let value = OwnedDatum::Bool(false);
    let value_byte = scalar_agg_value_byte(&value);
    map.insert(key, OwnedDatum::Bool(false));
    key_byte.saturating_add(value_byte)
  } else if let Some(map) = agg.result_agg_map.as_mut() {
    map.insert(key, None);
    key_byte
  } else {
    key_byte
  }
}

fn install_full_scalar_agg<B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  finalized: ScalarAggFinalized,
) -> usize {
  let scan_key = ScalarAggKey::from_slice(SCALAR_AGG_SCAN_KEY);
  let mut used_byte = scalar_agg_key_entry_byte(scan_key.len());
  match finalized {
    ScalarAggFinalized::Value(li) => {
      let mut map: HashMap<ScalarAggKey, OwnedDatum> = HashMap::default();
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_value_byte(&value));
        map.insert(key, value);
      }
      let sentinel = OwnedDatum::Bool(false);
      used_byte = used_byte.saturating_add(scalar_agg_value_byte(&sentinel));
      map.insert(scan_key, OwnedDatum::Bool(false));
      agg.result_map = Some(map);
      agg.result_agg_map = None;
    }
    ScalarAggFinalized::AggRow(li) => {
      let mut map: ResultAggMap = ResultAggMap::default();
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_row_byte(value.as_ref()));
        map.insert(key, value);
      }
      map.insert(scan_key, None);
      agg.result_agg_map = Some(map);
      agg.result_map = None;
    }
  }
  used_byte
}

type ResultKeyByteMap<'a> = HashMap<&'a [u8], usize>;

/// Bytes required to commit finalized results plus empty entries for misses.
fn filtered_commit_byte<B: KvClient>(
  agg: &DecorrelatedScalarAgg<B>,
  finalized: &ScalarAggFinalized,
  batch_li: &[ScalarAggKey],
) -> usize {
  let result_byte: ResultKeyByteMap<'_> = match finalized {
    ScalarAggFinalized::Value(li) => li
      .iter()
      .map(|(key, value)| (key.as_slice(), scalar_agg_value_byte(value)))
      .collect(),
    ScalarAggFinalized::AggRow(li) => li
      .iter()
      .map(|(key, value)| (key.as_slice(), scalar_agg_row_byte(value.as_ref())))
      .collect(),
  };
  let empty_byte = match finalized {
    ScalarAggFinalized::Value(_) => scalar_agg_value_byte(&agg.empty_value),
    ScalarAggFinalized::AggRow(_) => scalar_agg_row_byte(agg.empty_agg_row.as_ref()),
  };
  batch_li.iter().fold(0usize, |used, key| {
    used
      .saturating_add(scalar_agg_key_entry_byte(key.len()))
      .saturating_add(
        result_byte
          .get(key.as_slice())
          .copied()
          .unwrap_or(empty_byte),
      )
  })
}

fn commit_filtered_scalar_agg<B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  batch_li: &[ScalarAggKey],
  finalized: ScalarAggFinalized,
) -> Result<usize> {
  let mut used_byte = 0usize;
  match finalized {
    ScalarAggFinalized::Value(li) => {
      let empty_value = agg.empty_value.clone();
      let Some(map) = agg.result_map.as_mut() else {
        return Err(Error::Invalid("missing scalar aggregate result map"));
      };
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_value_byte(&value));
        map.insert(key, value);
      }
      for key in batch_li {
        if !map.contains_key(key.as_slice()) {
          used_byte = used_byte
            .saturating_add(scalar_agg_key_entry_byte(key.len()))
            .saturating_add(scalar_agg_value_byte(&empty_value));
          map.insert(key.clone(), empty_value.clone());
        }
      }
    }
    ScalarAggFinalized::AggRow(li) => {
      let empty_row = agg.empty_agg_row.clone();
      let Some(map) = agg.result_agg_map.as_mut() else {
        return Err(Error::Invalid("missing scalar aggregate result row map"));
      };
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_row_byte(value.as_ref()));
        map.insert(key, value);
      }
      for key in batch_li {
        if !map.contains_key(key.as_slice()) {
          let row_byte = scalar_agg_row_byte(empty_row.as_ref());
          used_byte = used_byte
            .saturating_add(scalar_agg_key_entry_byte(key.len()))
            .saturating_add(row_byte);
          map.insert(key.clone(), empty_row.clone());
        }
      }
    }
  }
  Ok(used_byte)
}

/// Releases cached filtered scalar aggregate results after their outer rows
/// have been consumed, retaining only the mode sentinel.
pub(super) fn release_filtered_scalar_agg<B: KvClient>(agg: &mut DecorrelatedScalarAgg<B>) {
  if !matches!(scalar_agg_init_state(agg), ScalarAggInitState::Filtered) {
    return;
  }
  if let Some(map) = agg.result_map.as_mut() {
    map.retain(|key, _| key.as_slice() == SCALAR_AGG_FILTERED_KEY);
    map.shrink_to_fit();
  } else if let Some(map) = agg.result_agg_map.as_mut() {
    map.retain(|key, _| key.as_slice() == SCALAR_AGG_FILTERED_KEY);
    map.shrink_to_fit();
  }
}

async fn run_filtered_batch_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  missing_li: Vec<ScalarAggKey>,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  let mut pending = vec![missing_li];
  let mut remaining = budget;
  let mut added_byte = 0usize;
  while let Some(mut batch_li) = pending.pop() {
    if batch_li.is_empty() {
      continue;
    }
    let finalized = {
      let filter: HashSet<&[u8]> = batch_li.iter().map(|key| key.as_slice()).collect();
      if let Some(inner) = agg.inner.as_mut() {
        inner.reset()?;
      }
      match scan_scalar_agg_groups(agg, Some(&filter), remaining, ctx).await? {
        Some((state_map, state_byte)) => {
          let result_budget = remaining.saturating_sub(state_byte);
          match finalize_scalar_agg_groups(agg, state_map, result_budget, ctx)? {
            Some((item, _)) => {
              let commit_byte = filtered_commit_byte(agg, &item, &batch_li);
              (commit_byte <= result_budget).then_some(item)
            }
            None => None,
          }
        }
        None => None,
      }
    };
    let Some(finalized) = finalized else {
      if batch_li.len() <= 1 {
        return Err(Error::WorkMemExceeded);
      }
      let mid = batch_li.len() / 2;
      let tail = batch_li.split_off(mid);
      pending.push(tail);
      pending.push(batch_li);
      continue;
    };
    let used = commit_filtered_scalar_agg(agg, &batch_li, finalized)?;
    remaining = remaining.saturating_sub(used);
    added_byte = added_byte.saturating_add(used);
  }
  Ok(added_byte)
}

async fn run_filtered_borrowed<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: &[&[u8]],
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  let mut remaining = budget;
  let mut added_byte = 0usize;
  let mut batch_li: Vec<ScalarAggKey> = Vec::new();
  let mut batch_byte = 0usize;
  for key in needed {
    if scalar_agg_map_contains(agg, key) {
      continue;
    }
    let key_byte = scalar_agg_key_entry_byte(key.len()).saturating_add(32);
    if !batch_li.is_empty() && batch_byte.saturating_add(key_byte) > remaining {
      let scan_budget = remaining.saturating_sub(batch_byte);
      let batch = take(&mut batch_li);
      let used = run_filtered_batch_li(agg, batch, scan_budget, ctx).await?;
      remaining = remaining.saturating_sub(used);
      added_byte = added_byte.saturating_add(used);
      batch_byte = 0;
    }
    if key_byte > remaining {
      return Err(Error::WorkMemExceeded);
    }
    batch_li.push(ScalarAggKey::from_slice(key));
    batch_byte = batch_byte.saturating_add(key_byte);
  }
  if !batch_li.is_empty() {
    let scan_budget = remaining.saturating_sub(batch_byte);
    let used = run_filtered_batch_li(agg, batch_li, scan_budget, ctx).await?;
    added_byte = added_byte.saturating_add(used);
  }
  Ok(added_byte)
}

enum ScalarAggNeeded<'a, 'b> {
  Owned(Vec<ScalarAggKey>),
  Borrowed(&'a [&'b [u8]]),
}

impl<'a, 'b> ScalarAggNeeded<'a, 'b> {
  fn is_empty(&self) -> bool {
    match self {
      Self::Owned(keys) => keys.is_empty(),
      Self::Borrowed(keys) => keys.is_empty(),
    }
  }

  fn all_contained<B: KvClient>(&self, agg: &DecorrelatedScalarAgg<B>) -> bool {
    match self {
      Self::Owned(keys) => keys
        .iter()
        .all(|key| scalar_agg_map_contains(agg, key.as_slice())),
      Self::Borrowed(keys) => keys
        .iter()
        .all(|key| scalar_agg_map_contains(agg, key)),
    }
  }

  async fn run<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    self,
    agg: &mut DecorrelatedScalarAgg<B>,
    budget: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<usize> {
    match self {
      Self::Owned(keys) => run_filtered_batch_li(agg, keys, budget, ctx).await,
      Self::Borrowed(keys) => run_filtered_borrowed(agg, keys, budget, ctx).await,
    }
  }
}

async fn ensure_scalar_agg_needed<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: ScalarAggNeeded<'_, '_>,
  all_outer_known: bool,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  match scalar_agg_init_state(agg) {
    ScalarAggInitState::Uninit => init_scalar_agg_empty(agg, ctx)?,
    ScalarAggInitState::FullDone => return Ok(0),
    ScalarAggInitState::Filtered => {
      if needed.all_contained(agg) {
        return Ok(0);
      }
      return needed.run(agg, budget, ctx).await;
    }
    ScalarAggInitState::EmptyReady => {}
  }
  if needed.is_empty() {
    return Ok(0);
  }
  if !all_outer_known {
    let scan = scan_scalar_agg_groups(agg, None, budget, ctx).await?;
    if let Some((state_map, state_byte)) = scan {
      let result_budget = budget.saturating_sub(state_byte);
      if let Some((finalized, result_byte)) =
        finalize_scalar_agg_groups(agg, state_map, result_budget, ctx)?
      {
        let sentinel = scalar_agg_key_entry_byte(SCALAR_AGG_SCAN_KEY.len())
          .saturating_add(scalar_agg_value_byte(&OwnedDatum::Bool(false)));
        if result_byte.saturating_add(sentinel) <= result_budget {
          let total = install_full_scalar_agg(agg, finalized);
          return Ok(total);
        }
      }
    }
    if let Some(inner) = agg.inner.as_mut() {
      inner.reset()?;
    }
  }
  let sentinel = insert_scalar_agg_sentinel(agg, SCALAR_AGG_FILTERED_KEY);
  if sentinel > budget {
    return Err(Error::WorkMemExceeded);
  }
  let remaining = budget.saturating_sub(sentinel);
  let added = needed.run(agg, remaining, ctx).await?;
  Ok(sentinel.saturating_add(added))
}

/// Ensures scalar aggregate results exist for the requested borrowed outer keys.
///
/// `budget` is the memory available beyond the operator's resident outer
/// blocks and result entries. When `all_outer_known` is false the first
/// request attempts one full inner scan so common cases keep a single pass.
/// If unrelated inner groups exceed the budget, it resets the inner pipeline
/// and retains only the requested outer keys, splitting key batches until
/// each fits. When the caller has already collected every outer key it skips
/// the full scan, which would only waste work before the filtered pass.
pub(super) async fn ensure_decorrelated_scalar_agg_keys<
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvClient,
>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: &[&[u8]],
  all_outer_known: bool,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  ensure_scalar_agg_needed(
    agg,
    ScalarAggNeeded::Borrowed(needed),
    all_outer_known,
    budget,
    ctx,
  )
  .await
}

/// Ensures scalar aggregate results exist for the requested owned outer keys.
///
/// Owned keys are already charged to the shared operator budget by the caller,
/// so they are moved directly into key-filter sets without a second copy.
pub(super) async fn ensure_decorrelated_scalar_agg_keys_owned<
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvClient,
>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: Vec<ScalarAggKey>,
  all_outer_known: bool,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  ensure_scalar_agg_needed(
    agg,
    ScalarAggNeeded::Owned(needed),
    all_outer_known,
    budget,
    ctx,
  )
  .await
}

