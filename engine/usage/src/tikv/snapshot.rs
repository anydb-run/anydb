//! Consistent point-in-time snapshot scans.

use super::*;

/// Every range and page of a projection shares a keyspace, timestamp and deadline.
pub(crate) struct Snapshot<'a, B> {
  pub(super) backend: &'a B,
  pub(super) target: UsageTarget,
  pub(crate) ts: u64,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
}

impl<B: KvClient> Snapshot<'_, B> {
  /// Scans the rows of one keyspace page by page and hands each row to `on_row`.
  pub(crate) async fn scan(
    &self,
    range: &KeyRange,
    mut on_row: impl FnMut(UsageRow) -> Result<()>,
  ) -> Result<()> {
    let Self {
      backend,
      ts,
      target,
      budget,
      abort,
    } = *self;
    let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
      return Ok(());
    };
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let pair_li = cold_fut(|| {
        backend.scan(ScanReq {
          begin: cursor,
          end: end.clone(),
          limit: SCAN_PAGE_CNT,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
      })
      .await?;
      if pair_li.is_empty() {
        break;
      }
      let next = pair_li
        .last()
        .filter(|_| pair_li.len() == SCAN_PAGE_CNT as usize)
        .map(|(key, _)| next_key(key));
      for (key, value) in pair_li {
        on_row(row_of(target, key, value)?)?;
      }
      let Some(next) = next else {
        break;
      };
      cursor = next;
      hio::yield_now().await;
    }
    Ok(())
  }

  /// Reads one bounded page starting at `cursor` and advances it when full.
  pub(crate) async fn scan_page_from(
    &self,
    range: &KeyRange,
    cursor: &mut Vec<u8>,
  ) -> Result<(Vec<UsageRow>, bool)> {
    ensure_live(self.budget, self.abort)?;
    let Some((_, end)) = range.try_to_kv_bounds() else {
      return Ok((Vec::new(), false));
    };
    if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
      return Ok((Vec::new(), false));
    }
    let Self {
      backend,
      ts,
      target,
      budget,
      abort: _,
    } = *self;
    let begin = cursor.clone();
    let pair_li = cold_fut(|| {
      backend.scan(ScanReq {
        begin,
        end: end.clone(),
        limit: SCAN_PAGE_CNT,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
    })
    .await?;
    let more = pair_li.len() == SCAN_PAGE_CNT as usize;
    let last_key = pair_li.last().map(|(key, _)| key.clone());
    let mut row_li = Vec::with_capacity(pair_li.len());
    for (key, value) in pair_li {
      row_li.push(row_of(target, key, value)?);
    }
    if more && let Some(last_key) = last_key {
      *cursor = next_key(&last_key);
    }
    Ok((row_li, more))
  }

  /// Reads the highest key of one range at this snapshot.
  pub(crate) async fn scan_reverse_one(&self, range: &KeyRange) -> Result<Option<UsageRow>> {
    ensure_live(self.budget, self.abort)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(None);
    };
    let Self {
      backend,
      ts,
      target,
      budget,
      abort: _,
    } = *self;
    let pair_li = cold_fut(|| {
      backend.scan_reverse(ScanReq {
        begin,
        end,
        limit: 1,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
    })
    .await?;
    let Some((key, value)) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    Ok(Some(row_of(target, key, value)?))
  }

  /// Reads the lowest key of one range at this snapshot.
  pub(crate) async fn scan_forward_one(&self, range: &KeyRange) -> Result<Option<UsageRow>> {
    ensure_live(self.budget, self.abort)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(None);
    };
    let Self {
      backend,
      ts,
      target,
      budget,
      abort: _,
    } = *self;
    let pair_li = cold_fut(|| {
      backend.scan(ScanReq {
        begin,
        end,
        limit: 1,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: REQUEST_SOURCE.into(),
        budget,
        now: Instant::now(),
      })
    })
    .await?;
    let Some((key, value)) = pair_li.into_iter().next() else {
      return Ok(None);
    };
    Ok(Some(row_of(target, key, value)?))
  }
}
