//! Bounded `SSCAN` cursor and O(1) `SRANDMEMBER` / `SPOP` sampling.
//!
//! `SSCAN` walks the ordered `D` rows of one version from an opaque member
//! cursor, so a page costs one ordered `Scan` and never materialises the whole
//! set. Sampling performs a random `Seek` on the `I` index and wraps to the
//! first row when the random rank lies past the last one. A positive `count`
//! retries a bounded number of times and rejects duplicates, which yields
//! distinct members; a negative `SRANDMEMBER` count repeats with replacement.

use anydb_base::glob_match;
use anydb_kv::KvClient;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  rand::{mix64, partial_shuffle, rand_below, rand_next},
  set::{set_inline_decode, set_is_inline},
  store::View,
  store_ctx::TxnCtx,
};

/// Members requested from one `SSCAN` page when `COUNT` is omitted.
pub const SSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `SSCAN` page, regardless of the requested `COUNT`.
pub const SSCAN_MAX_COUNT: usize = 4_096;
/// Rows one `SSCAN` call may examine per requested result.
const SSCAN_WORK_FACTOR: usize = 10;
/// Rows read by one continued `SSCAN` page.
const SSCAN_SCAN_PAGE: usize = 1_024;
/// Largest negative repeat count accepted by one `SRANDMEMBER`.
const SRANDMEMBER_MAX: u64 = 1_000_000;
/// Members fetched by one page of a random-cursor sample.
const SAMPLE_PAGE: usize = 1_024;

/// Opaque `SSCAN` cursor built from the last examined member.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SScanCursor {
  /// Member to resume after; `None` starts a fresh scan.
  pub member: Option<Vec<u8>>,
}

impl SScanCursor {
  /// Cursor that starts a fresh scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self { member: None }
  }

  /// Whether this cursor starts a fresh scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    self.member.is_none()
  }
}

/// Options of one `SSCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SScanCfg {
  /// Optional glob matched against member bytes.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched members returned.
  pub count: usize,
}

impl SScanCfg {
  /// Page size actually requested, never zero and never unbounded.
  #[inline]
  #[must_use]
  pub fn page_size(&self) -> usize {
    if self.count == 0 {
      SSCAN_DEFAULT_COUNT
    } else {
      self.count.min(SSCAN_MAX_COUNT)
    }
  }
}

/// One `SSCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SScanPage {
  /// Cursor to pass to the next call; [`SScanCursor::start`] means finished.
  pub cursor: SScanCursor,
  /// Matched members of this page.
  pub member_li: Vec<Vec<u8>>,
}

/// Result shape of one `SRANDMEMBER` or `SPOP`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SRandMember {
  /// Single member form, `None` when the key is missing or empty.
  Member(Option<Vec<u8>>),
  /// Member list form used whenever a count was supplied.
  MemberList(Vec<Vec<u8>>),
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SSCAN`: walks live members in opaque member-cursor order.
  pub async fn sscan(&self, key: &[u8], cursor: &SScanCursor, cfg: &SScanCfg) -> Result<SScanPage> {
    let count = cfg.page_size();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(SScanPage::default());
    };
    let page = if set_is_inline(&meta) {
      self.sscan_inline(&meta, cursor, cfg, count)?
    } else {
      self
        .sscan_external(&view, &meta, cursor, cfg, count)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(page)
  }

  /// `SRANDMEMBER`: returns one member, a distinct sample or a repeated sample.
  pub async fn srandmember(&self, key: &[u8], count: Option<i64>) -> Result<SRandMember> {
    if count.is_some_and(|cnt| cnt < 0 && cnt.unsigned_abs() > SRANDMEMBER_MAX) {
      return Err(Error::TooLarge);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(empty_rand(count));
    };
    let mut state = self.set_sample_seed(&view, &meta);
    let out = match count {
      None => SRandMember::Member(self.set_sample_one(&view, &meta, &mut state).await?),
      Some(0) => SRandMember::MemberList(Vec::new()),
      Some(cnt) if cnt > 0 => {
        let take = usize::try_from(cnt).map_err(|_| Error::TooLarge)?;
        SRandMember::MemberList(
          self
            .set_sample_distinct(&view, &meta, take, &mut state)
            .await?,
        )
      }
      Some(cnt) => {
        let take = usize::try_from(cnt.unsigned_abs()).map_err(|_| Error::TooLarge)?;
        SRandMember::MemberList(
          self
            .set_sample_repeat(&view, &meta, take, &mut state)
            .await?,
        )
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `SPOP`: removes and returns one member or a distinct sample.
  pub async fn spop(&self, key: &[u8], count: Option<i64>) -> Result<SRandMember> {
    if count.is_some_and(|cnt| cnt < 0) {
      return Err(Error::BadCount);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(empty_rand(count));
    };
    if meta.owns_external_rows() && meta.len_mode != 0 {
      self.share_meta(key, &mut mutation_li);
    }
    let mut state = self.set_sample_seed(&view, &meta);
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let out = match count {
      None => {
        let member = self.set_sample_one(&view, &meta, &mut state).await?;
        if let Some(member) = &member {
          let member_li = [member.clone()];
          self
            .set_remove_member_li(&ctx, key, &meta, &member_li, &mut mutation_li)
            .await?;
        }
        SRandMember::Member(member)
      }
      Some(cnt) => {
        let take = usize::try_from(cnt).map_err(|_| Error::TooLarge)?;
        let member_li = self
          .set_sample_distinct(&view, &meta, take, &mut state)
          .await?;
        if !member_li.is_empty() {
          self
            .set_remove_member_li(&ctx, key, &meta, &member_li, &mut mutation_li)
            .await?;
        }
        SRandMember::MemberList(member_li)
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Builds one per-command sampling seed without spending a TSO round trip.
  ///
  /// The transaction start timestamp and the container version are both
  /// PD-issued values, so their mixing is unique per command yet free.
  fn set_sample_seed(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> u64 {
    mix64(view.start_ts() ^ meta.version) | 1
  }

  /// Draws one member uniformly through a random `Seek` on the index.
  async fn set_seek_one(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    state: &mut u64,
  ) -> Result<Option<Vec<u8>>> {
    let rank = rand_next(state).to_be_bytes();
    let begin = self.set_index_seek_of(meta.version, &rank);
    let end = self.set_index_end_of(meta.version);
    let page_li = self.view_scan(view, &begin, &end, 1).await?;
    if let Some((row_key, _)) = page_li.into_iter().next() {
      return Self::set_index_member(&row_key).map(Some);
    }
    let start = self.set_index_start_of(meta.version);
    let page_li = self.view_scan(view, &start, &begin, 1).await?;
    page_li
      .into_iter()
      .next()
      .map(|(row_key, _)| Self::set_index_member(&row_key))
      .transpose()
  }

  /// Draws one member from an inline or external set.
  async fn set_sample_one(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    state: &mut u64,
  ) -> Result<Option<Vec<u8>>> {
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      if live.is_empty() {
        return Ok(None);
      }
      let idx = rand_below(state, live.len());
      return Ok(live.get(idx).cloned());
    }
    self.set_seek_one(view, meta, state).await
  }

  /// Draws up to `take` distinct members.
  async fn set_sample_distinct(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    take: usize,
    state: &mut u64,
  ) -> Result<Vec<Vec<u8>>> {
    if take == 0 {
      return Ok(Vec::new());
    }
    if set_is_inline(meta) {
      let mut live = set_inline_decode(&meta.ext_header)?;
      let take = take.min(live.len());
      partial_shuffle(&mut live, take, state);
      live.truncate(take);
      return Ok(live);
    }
    let card = self.counter_total(view, meta).await?;
    let card = usize::try_from(card).unwrap_or(usize::MAX);
    let take = take.min(card);
    if take == 0 {
      return Ok(Vec::new());
    }
    if take >= card {
      // The reply itself is bounded by the cardinality, so reading every
      // member is output-bound rather than a sampling fallback.
      let mut live = self.set_member_li(view, meta).await?;
      partial_shuffle(&mut live, take, state);
      return Ok(live);
    }
    // One random cursor on the uniformly ranked sampling index reaches a
    // random rank; a contiguous block of index rows is then a uniform sample
    // of distinct members and costs one bounded scan per page.
    let rank = rand_next(state).to_be_bytes();
    let begin = self.set_index_seek_of(meta.version, &rank);
    let end = self.set_index_end_of(meta.version);
    let mut out = Vec::with_capacity(take);
    self
      .set_sample_index_scan(view, &begin, &end, take, &mut out)
      .await?;
    if out.len() < take {
      // Wrap to the rows before the random cursor. The continuation scan must
      // target the absolute `take` count: `out` already holds the rows found
      // after the cursor, and the helper stops once `out.len()` reaches it.
      let start = self.set_index_start_of(meta.version);
      self
        .set_sample_index_scan(view, &start, &begin, take, &mut out)
        .await?;
    }
    Ok(out)
  }

  /// Streams distinct members out of one sampling-index range.
  async fn set_sample_index_scan(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    take: usize,
    out: &mut Vec<Vec<u8>>,
  ) -> Result<()> {
    let mut cursor = begin.to_vec();
    while out.len() < take {
      let need = (take - out.len()).min(SAMPLE_PAGE);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(view, &cursor, end, need).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let member = Self::set_index_member(&row_key)?;
        cursor = row_key;
        cursor.push(0);
        out.push(member);
        if out.len() >= take {
          return Ok(());
        }
      }
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
        break;
      }
    }
    Ok(())
  }

  /// Draws `take` members with replacement.
  async fn set_sample_repeat(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    take: usize,
    state: &mut u64,
  ) -> Result<Vec<Vec<u8>>> {
    let mut out = Vec::with_capacity(take);
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      if live.is_empty() {
        return Ok(out);
      }
      for _ in 0..take {
        let idx = rand_below(state, live.len());
        if let Some(member) = live.get(idx) {
          out.push(member.clone());
        }
      }
      return Ok(out);
    }
    for _ in 0..take {
      match self.set_seek_one(view, meta, state).await? {
        Some(member) => out.push(member),
        None => break,
      }
    }
    Ok(out)
  }

  fn sscan_inline(
    &self,
    meta: &ValkeyMeta,
    cursor: &SScanCursor,
    cfg: &SScanCfg,
    count: usize,
  ) -> Result<SScanPage> {
    let mut live = set_inline_decode(&meta.ext_header)?;
    live.sort_unstable();
    let start = cursor.member.as_deref();
    let mut member_li = Vec::with_capacity(count);
    let mut last = None;
    let mut finished = true;
    for member in live {
      if start.is_some_and(|start| member.as_slice() <= start) {
        continue;
      }
      if member_li.len() >= count {
        finished = false;
        break;
      }
      if cfg
        .pattern
        .as_deref()
        .is_some_and(|pattern| !glob_match(pattern, &member))
      {
        continue;
      }
      last = Some(member.clone());
      member_li.push(member);
    }
    let cursor = if finished {
      SScanCursor::start()
    } else {
      SScanCursor { member: last }
    };
    Ok(SScanPage { cursor, member_li })
  }

  async fn sscan_external(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cursor: &SScanCursor,
    cfg: &SScanCfg,
    count: usize,
  ) -> Result<SScanPage> {
    let (start, end) = self.set_data_range(meta.version);
    let prefix = start.clone();
    let mut begin = match &cursor.member {
      Some(member) => {
        let mut key = self.set_data_key_of(meta.version, member);
        key.push(0);
        key
      }
      None => start,
    };
    let budget = count.saturating_mul(SSCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut member_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    while member_li.len() < count && scanned < budget {
      // A selective match must keep reading a page even when one result is
      // still missing, so the page length is independent from the remaining
      // result quota. An unfiltered scan stays as small as its missing reply.
      let want = if cfg.pattern.is_some() {
        if scanned == 0 {
          count.min(SSCAN_SCAN_PAGE)
        } else {
          SSCAN_SCAN_PAGE
        }
      } else {
        count - member_li.len()
      };
      let need = want.min(budget - scanned);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let page_li = self.view_scan(view, &begin, &end, need).await?;
      if page_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = page_li.len();
      let mut examined = 0_usize;
      let mut full = false;
      for (key, _) in page_li {
        begin = key.clone();
        begin.push(0);
        examined = examined.saturating_add(1);
        let member = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptSet)?
          .to_vec();
        last = Some(member.clone());
        if cfg
          .pattern
          .as_deref()
          .is_some_and(|pattern| !glob_match(pattern, &member))
        {
          continue;
        }
        member_li.push(member);
        if member_li.len() >= count {
          full = true;
          break;
        }
      }
      scanned = scanned.saturating_add(examined);
      if full {
        break;
      }
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
        exhausted = true;
        break;
      }
    }
    let cursor = if exhausted {
      SScanCursor::start()
    } else {
      SScanCursor { member: last }
    };
    Ok(SScanPage { cursor, member_li })
  }
}

fn empty_rand(count: Option<i64>) -> SRandMember {
  match count {
    None => SRandMember::Member(None),
    Some(_) => SRandMember::MemberList(Vec::new()),
  }
}
