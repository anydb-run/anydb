//! Bounded `HSCAN` cursor and `HRANDFIELD` sampling.
//!
//! `HSCAN` walks the ordered `D` rows of one version from an opaque field
//! cursor, so a page costs one ordered `Scan` and never materialises the whole
//! hash. Expired fields are filtered and removed lazily on the way. The work
//! of one call is bounded independently from `COUNT`, letting a selective
//! `MATCH` resume instead of sweeping the whole container.

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, Result, ValkeyStore,
  glob::glob_match,
  hash::{
    HRandField, HRandFieldCfg, HashField, HashViewCtx, hash_inline_decode, hash_inline_live,
    hash_is_inline, hash_live, hash_row_decode,
  },
  key::{KeyValue, counter_shard_of},
  rand::rand_below,
  store::View,
};

/// Rows requested from one `HSCAN` page when `COUNT` is omitted.
pub const HSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `HSCAN` page, regardless of the requested `COUNT`.
pub const HSCAN_MAX_COUNT: usize = 4_096;
/// Rows one `HSCAN` call may examine per requested result.
pub const HSCAN_WORK_FACTOR: usize = 10;
/// Largest negative `HRANDFIELD` repetition count accepted in one call.
const HRANDFIELD_MAX: usize = 1_000_000;

/// Opaque `HSCAN` cursor built from the last examined field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HScanCursor {
  /// Field to resume after; `None` starts a fresh scan.
  pub field: Option<Vec<u8>>,
}

use crate::store_ctx::MetaDst;
impl HScanCursor {
  /// Cursor that starts a fresh scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self { field: None }
  }

  /// Whether this cursor starts a fresh scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    self.field.is_none()
  }
}

/// Options of one `HSCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HScanCfg {
  /// Optional glob matched against field names.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched fields returned.
  pub count: usize,
  /// Return field names without values.
  pub no_value: bool,
}

impl HScanCfg {
  /// Page size actually requested, never zero and never unbounded.
  #[inline]
  #[must_use]
  pub fn page_size(&self) -> usize {
    if self.count == 0 {
      HSCAN_DEFAULT_COUNT
    } else {
      self.count.min(HSCAN_MAX_COUNT)
    }
  }
}

/// One `HSCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HScanPage {
  /// Cursor to pass to the next call; [`HScanCursor::start`] means finished.
  pub cursor: HScanCursor,
  /// Matched pairs of this page; values are empty when `NOVALUES` is set.
  pub pair_li: Vec<KeyValue>,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `HSCAN`: walks live fields in opaque field-cursor order.
  pub async fn hscan(&self, key: &[u8], cursor: &HScanCursor, cfg: &HScanCfg) -> Result<HScanPage> {
    let count = cfg.page_size();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(HScanPage::default());
    };
    let now = self.now_ms(&view);
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    let page = if hash_is_inline(&meta) {
      self
        .hscan_inline(&ctx, cursor, cfg, count, &mut mutation_li)
        .await?
    } else {
      self
        .hscan_external(&ctx, cursor, cfg, count, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(page)
  }

  /// `HRANDFIELD`: returns one field, a distinct sample or a repeated sample.
  pub async fn hrandfield(&self, key: &[u8], cfg: &HRandFieldCfg) -> Result<HRandField> {
    if cfg.with_value && cfg.count.is_none() {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let start_ts = view.start_ts();
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(empty_rand(cfg));
    };
    let now = self.now_ms(&view);
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    let live = self.hash_all_live(&ctx, &mut mutation_li).await?;
    self.finish_txn(txn, mutation_li).await?;
    let live: Vec<HashField> = live
      .into_iter()
      .filter(|field| hash_live(field.expire_at_ms, now))
      .collect();
    // Reuse timestamps the transaction already owns instead of spending a TSO
    // round trip purely to seed a sampling cursor.
    let mut state = (start_ts ^ meta.version) | 1;
    let Some(count) = cfg.count else {
      if live.is_empty() {
        return Ok(HRandField::Field(None));
      }
      let idx = rand_below(&mut state, live.len());
      return Ok(HRandField::Field(Some(live[idx].field.clone())));
    };
    if count >= 0 {
      let take = usize::try_from(count)
        .map_err(|_| Error::TooLarge)?
        .min(live.len());
      let mut pool = live;
      for idx in 0..take {
        let swap = idx + rand_below(&mut state, pool.len() - idx);
        pool.swap(idx, swap);
      }
      pool.truncate(take);
      return Ok(rand_list(pool, cfg.with_value));
    }
    let cnt = usize::try_from(count.unsigned_abs()).map_err(|_| Error::TooLarge)?;
    if cnt > HRANDFIELD_MAX {
      return Err(Error::TooLarge);
    }
    if live.is_empty() {
      return Ok(rand_list(Vec::new(), cfg.with_value));
    }
    let mut chosen = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      let idx = rand_below(&mut state, live.len());
      chosen.push(live[idx].clone());
    }
    Ok(rand_list(chosen, cfg.with_value))
  }

  async fn hscan_inline(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    cursor: &HScanCursor,
    cfg: &HScanCfg,
    count: usize,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<HScanPage> {
    let (mut live, changed) = hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
    if changed || live.is_empty() {
      self
        .hash_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          live.clone(),
          mutation_li,
        )
        .await?;
    }
    live.sort_by(|left, right| left.field.cmp(&right.field));
    let start = cursor.field.as_deref();
    let mut pair_li = Vec::with_capacity(count);
    let mut last = None;
    let mut finished = true;
    for field in &live {
      if start.is_some_and(|start| field.field.as_slice() <= start) {
        continue;
      }
      if pair_li.len() >= count {
        finished = false;
        break;
      }
      if cfg
        .pattern
        .as_deref()
        .is_some_and(|pattern| !glob_match(pattern, &field.field))
      {
        continue;
      }
      let value = if cfg.no_value {
        Vec::new()
      } else {
        field.value.clone()
      };
      pair_li.push((field.field.clone(), value));
      last = Some(field.field.clone());
    }
    let cursor = if finished {
      HScanCursor::start()
    } else {
      HScanCursor { field: last }
    };
    Ok(HScanPage { cursor, pair_li })
  }

  async fn hscan_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    cursor: &HScanCursor,
    cfg: &HScanCfg,
    count: usize,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<HScanPage> {
    let (start, end) = self.hash_range(ctx.meta.version);
    let prefix = start.clone();
    let mut begin = match &cursor.field {
      Some(field) => {
        let mut key = self.hash_field_key_of(ctx.meta.version, field);
        key.push(0);
        key
      }
      None => start,
    };
    let budget = count.saturating_mul(HSCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut pair_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    while pair_li.len() < count && scanned < budget {
      let need = (count - pair_li.len()).min(budget - scanned);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let page_li = self.view_scan(ctx.view, &begin, &end, need).await?;
      if page_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = page_li.len();
      let mut stop = false;
      for (key, raw) in page_li {
        let field = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptHash)?
          .to_vec();
        begin = key;
        begin.push(0);
        last = Some(field.clone());
        let (expire, value) = hash_row_decode(&raw)?;
        if !hash_live(expire, ctx.now) {
          self.push_row_cleanup(ctx.meta.version, expire, &field, mutation_li);
          *delta_by_slot.entry(counter_shard_of(&field)).or_insert(0) -= 1;
          continue;
        }
        if cfg
          .pattern
          .as_deref()
          .is_some_and(|pattern| !glob_match(pattern, &field))
        {
          continue;
        }
        let value = if cfg.no_value { Vec::new() } else { value };
        pair_li.push((field, value));
        if pair_li.len() >= count {
          stop = true;
          break;
        }
      }
      scanned = scanned.saturating_add(page_len);
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
        exhausted = true;
      }
      if stop || exhausted {
        break;
      }
    }
    if !delta_by_slot.is_empty() {
      if ctx.meta.len_mode != 0 {
        self.share_meta(ctx.key, mutation_li);
      }
      self
        .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
    }
    let cursor = if exhausted {
      HScanCursor::start()
    } else {
      HScanCursor { field: last }
    };
    Ok(HScanPage { cursor, pair_li })
  }
}

fn empty_rand(cfg: &HRandFieldCfg) -> HRandField {
  match cfg.count {
    None => HRandField::Field(None),
    Some(_) => rand_list(Vec::new(), cfg.with_value),
  }
}

fn rand_list(field_li: Vec<HashField>, with_value: bool) -> HRandField {
  if with_value {
    HRandField::PairList(
      field_li
        .into_iter()
        .map(|field| (field.field, field.value))
        .collect(),
    )
  } else {
    HRandField::FieldList(field_li.into_iter().map(|field| field.field).collect())
  }
}
