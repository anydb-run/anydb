//! Usage store trait implementation, streaming scans and active-org sweeps.

use super::*;

impl<B: KvClient + Clone + 'static> UsageStore for TiKvUsageStore<B> {
  async fn writer_epoch(&self) -> Result<u64> {
    Ok(self.sys.tso().await?)
  }

  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    cold_fut(|| {
      race(
        budget,
        abort,
        self.merge_bounded(target, token, row_li, budget, abort),
      )
    })
    .await?
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    let mut row_li = Vec::new();
    cold_fut(|| {
      self.scan_stream(target, range, budget, abort, |row| {
        row_li.push(row);
        Ok(())
      })
    })
    .await?;
    Ok(row_li)
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    cold_fut(|| {
      race(
        budget,
        abort,
        self.delete_bounded(target, range, budget, abort),
      )
    })
    .await?
  }
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Streams one keyspace range page by page into `on_row`.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout, cancellation or `on_row` failure.
  pub async fn scan_stream<F: FnMut(UsageRow) -> Result<()>>(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
    on_row: F,
  ) -> Result<()> {
    cold_fut(|| {
      race(budget, abort, async {
        self
          .snapshot(target, budget, abort)
          .await?
          .scan(range, on_row)
          .await
      })
    })
    .await?
  }

  /// Lists the distinct orgs that were active in `[begin_bucket, end_bucket)`.
  ///
  /// The activity directory is read through its sixteen shards, so the result is
  /// proportional to the orgs actually active in the window rather than to
  /// every org that ever wrote a bill.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout or cancellation failure.
  pub async fn active_org_li(
    &self,
    begin_bucket: u64,
    end_bucket: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<(u64, u64)>> {
    let mut org_set = HashSet::new();
    for shard in 0..ACTIVE_SHARD_CNT as u8 {
      let range = active_shard_range(shard, begin_bucket, end_bucket);
      self
        .scan_stream(UsageTarget::Sys, &range, budget, abort, |row| {
          let (org_id, bucket) = decode_active_key(&row.key).ok_or(Error::CorruptValue)?;
          org_set.insert((org_id, bucket));
          Ok(())
        })
        .await?;
    }
    let mut out: Vec<(u64, u64)> = org_set.into_iter().collect();
    out.sort_unstable();
    Ok(out)
  }

  /// Deletes expired bills of every org active in `[begin_bucket, end_bucket)`.
  ///
  /// Both bounds are hourly bucket identifiers. Hourly and daily keyspaces keep
  /// their own identifiers, so the hourly upper bound is converted into the last
  /// fully expired day: `end_bucket * HOUR_MS / DAY_MS`. Feeding the hourly index
  /// straight into a daily range would delete about 24 times the expired window,
  /// including the current and future daily bills.
  ///
  /// For each directory hit this deletes the org-contiguous retention range
  /// of the given keyspaces, then removes the directory markers themselves. The
  /// cost therefore follows the active orgs of the window, not the whole
  /// historical org set.
  ///
  /// # Errors
  ///
  /// Forwards the store, timeout or cancellation failure.
  pub async fn sweep_expired<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    begin_bucket: u64,
    end_bucket: u64,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    let daily_end = end_bucket.saturating_mul(HOUR_MS) / DAY_MS;
    let target_li: Vec<UsageTarget> = target_li.into_iter().collect();
    let mut ledger_cutoff_li = Vec::with_capacity(target_li.len());
    for target in &target_li {
      let cutoff = match target {
        UsageTarget::Sys => 0,
        UsageTarget::Engine(_) => {
          let snapshot = self.snapshot(*target, budget, abort).await?;
          let confirmed = snapshot.confirmed_hour_opt().await?.unwrap_or(0);
          end_bucket.min(confirmed)
        }
      };
      ledger_cutoff_li.push(cutoff);
    }
    let org_li = self
      .active_org_li(begin_bucket, end_bucket, budget, abort)
      .await?;
    let mut removed = 0_usize;
    let mut seen = HashSet::new();
    for &(org_id, _) in &org_li {
      // One org may appear in several hourly buckets; delete its retention
      // ranges once.
      if !seen.insert(org_id) {
        continue;
      }
      for (target, &ledger_cutoff) in target_li.iter().zip(&ledger_cutoff_li) {
        // Every row leads with the org, so one retention range per resolution
        // covers the whole expired window.
        let (hourly_table, daily_table) = match target {
          UsageTarget::Sys => (SYS_USAGE_ORG_HOURLY, SYS_USAGE_ORG_DAILY),
          UsageTarget::Engine(_) => (SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ENGINE_DAILY),
        };
        let hourly = org_retention_range(hourly_table, org_id, end_bucket);
        let daily = org_retention_range(daily_table, org_id, daily_end);
        cold_fut(|| self.delete_bounded(*target, &hourly, budget, abort)).await?;
        cold_fut(|| self.delete_bounded(*target, &daily, budget, abort)).await?;
        if matches!(target, UsageTarget::Engine(_)) && ledger_cutoff > 0 {
          let _blocked =
            cold_fut(|| self.checkpoint_storage(*target, org_id, ledger_cutoff, budget, abort))
              .await?;
          for table in [
            SYS_USAGE_STORAGE_HOURLY,
            SYS_USAGE_CPU_HOURLY,
            SYS_USAGE_STORAGE_GAP,
          ] {
            let range = storage::ledger_org_range(table, org_id);
            // Re-scan gap evidence at the same snapshot timestamp as this
            // deletion page so a gap committed after the checkpoint scan
            // still blocks its holder's ledger and gap rows.
            cold_fut(|| {
              self.delete_bounded_filtered(
                *target,
                (&range, Some((org_id, ledger_cutoff))),
                |key, blocked| {
                  if ledger_hour(key, table)? >= ledger_cutoff {
                    return Ok(false);
                  }
                  if table != SYS_USAGE_CPU_HOURLY {
                    let owner = storage::row_owner_bytes(key)?;
                    if storage::owner_blocked(blocked, owner) {
                      return Ok(false);
                    }
                  }
                  Ok(true)
                },
                budget,
                abort,
              )
            })
            .await?;
          }
        }
      }
      removed = removed.saturating_add(1);
    }
    for shard in 0..ACTIVE_SHARD_CNT as u8 {
      let range = active_shard_range(shard, begin_bucket, end_bucket);
      cold_fut(|| self.delete_bounded(UsageTarget::Sys, &range, budget, abort)).await?;
    }
    Ok(removed)
  }
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Collects owners with durable storage-gap evidence below `cutoff_hour`
  /// at one fixed snapshot timestamp.
  pub(crate) async fn blocked_storage_owner_li_at(
    &self,
    target: UsageTarget,
    guard: (u64, u64, u64),
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<KeyBuf>> {
    let (org_id, cutoff_hour, ts) = guard;
    if cutoff_hour == 0 {
      return Ok(Vec::new());
    }
    let backend = self.client(target)?;
    let range = storage::ledger_org_range(SYS_USAGE_STORAGE_GAP, org_id);
    let Some((mut cursor, end)) = range.try_to_kv_bounds() else {
      return Ok(Vec::new());
    };
    let mut blocked = Vec::<KeyBuf>::new();
    loop {
      ensure_live(budget, abort)?;
      if !end.is_empty() && cursor.as_slice() >= end.as_slice() {
        break;
      }
      let pair_li = cold_fut(|| {
        backend.scan(ScanReq {
          begin: cursor.clone(),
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
      let page_cnt = pair_li.len();
      let last_key = pair_li.last().map(|(key, _)| key.clone());
      for (key, value) in &pair_li {
        if ledger_hour(key, SYS_USAGE_STORAGE_GAP)? >= cutoff_hour {
          continue;
        }
        storage::validate_gap_value(value)?;
        let owner = storage::row_owner_bytes(key)?;
        if !storage::owner_blocked(&blocked, owner) {
          blocked.push(KeyBuf::from_slice(owner));
        }
      }
      if page_cnt < SCAN_PAGE_CNT as usize {
        break;
      }
      let Some(last_key) = last_key else {
        break;
      };
      cursor = next_key(&last_key);
      hio::yield_now().await;
    }
    Ok(blocked)
  }
}

/// Builds one scanned row.
pub(super) fn row_of(target: UsageTarget, key: Vec<u8>, value: Vec<u8>) -> Result<UsageRow> {
  let mut key_buf = KeyBuf::with_capacity(key.len());
  key_buf.extend_from_slice(&key);
  let mut value_buf = KeyBuf::with_capacity(value.len());
  value_buf.extend_from_slice(&value);
  Ok(UsageRow {
    target,
    key: key_buf,
    value: value_buf,
  })
}

/// Decodes the UTC hour embedded in one production ledger key.
fn ledger_hour(key: &[u8], table: i64) -> Result<u64> {
  if key.len() != PREFIX_LEN + TAIL_LEN {
    return Err(Error::CorruptValue);
  }
  let offset = if table == SYS_USAGE_CPU_HOURLY {
    PREFIX_LEN + TAIL_LEN - 2 * ID_LEN
  } else {
    PREFIX_LEN + TAIL_LEN - ID_LEN
  };
  let bytes = key
    .get(offset..offset + ID_LEN)
    .ok_or(Error::CorruptValue)?;
  Ok(u64::from_be_bytes(
    bytes.try_into().map_err(|_| Error::CorruptValue)?,
  ))
}
