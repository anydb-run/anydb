//! Rate-limited, digest-verified, resumable cold-object rebalancer and online pool decommission (`O08`).

mod stream;

use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond,
  StreamClass,
};
use hio_exec::yield_now;

use crate::{
  balance_types::{RebalanceCfg, RebalanceCheckpoint, RebalanceStats},
  budget::{BudgetClock, HealBudget, HioClock, IoPressureHook, NoopIoPressure},
  error::{HealErr, HealResult},
  switch::{LocatorSwitch, NoopLocatorSwitch, SwitchCommit, meta_matches, verify_dst_meta_matches},
};

/// Conditionally removes an uncommitted destination copy after a source conflict.
pub(super) async fn rollback_dst_copy<D: ObjStore>(
  dst: &D,
  key: &ObjKey,
  dst_version: u64,
) -> HealResult<()> {
  let _ = dst
    .delete(key, DeleteCond::if_version(dst_version))
    .await
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  Ok(())
}

/// Destination version produced by the current rebalance pass.
pub(super) struct DstCopy {
  pub(super) version: u64,
  /// True only when this pass created the copy via `put`/`put_stream`.
  pub(super) created: bool,
}

/// Destination store paired with the copy metadata of the current pass.
pub(super) struct DstTarget<'a, D: ObjStore> {
  pub(super) store: &'a D,
  pub(super) copy: DstCopy,
}

/// Clears a committed switch record only after confirming `pinned` is gone or superseded on `src`.
///
/// Cross-store rebalancing has no atomic CAS across independent stores, so `dst` must never be
/// blindly deleted when `src.delete(IfVersion(v1))` returns `Ok(false)` (another rebalancer may
/// have already removed `v1`, leaving `dst` as the only surviving copy).
async fn clear_stale_switch_if_gone<S: ObjStore, C: LocatorSwitch>(
  src: &S,
  switch: &C,
  pinned: &ObjMeta,
) -> HealResult<()> {
  match src.head(&pinned.key).await {
    Ok(cur) if !meta_matches(pinned, &cur) => {
      switch.clear_commit(&pinned.key, pinned.version).await?;
    }
    Err(ObjErr::NotFound) => {
      switch.clear_commit(&pinned.key, pinned.version).await?;
    }
    Ok(_) | Err(_) => {}
  }
  Ok(())
}

/// Borrowed source, destination, switch journal, and key prefix for a rebalance pass.
pub struct RebalanceTarget<'a, S, D, C> {
  /// Source object store being drained.
  pub src: &'a S,
  /// Destination object store receiving migrated objects.
  pub dst: &'a D,
  /// Locator switch journal coordinating cutover.
  pub switch: &'a C,
  /// Key prefix scope for this pass.
  pub prefix: &'a str,
}

impl<S, D, C> Clone for RebalanceTarget<'_, S, D, C> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<S, D, C> Copy for RebalanceTarget<'_, S, D, C> {}

impl<'a, S, D, C> RebalanceTarget<'a, S, D, C> {
  /// Creates a rebalance pass target descriptor.
  #[must_use]
  pub const fn new(src: &'a S, dst: &'a D, switch: &'a C, prefix: &'a str) -> Self {
    Self {
      src,
      dst,
      switch,
      prefix,
    }
  }
}

/// Verified committed-switch context for cleaning up a leftover source generation.
#[derive(Clone, Copy)]
pub(super) struct SwitchRecovery<'a> {
  pub(super) pinned: &'a ObjMeta,
  pub(super) committed: &'a SwitchCommit,
  pub(super) dst_matched: bool,
}

pub(super) async fn recover_committed_switch<S: ObjStore, C: LocatorSwitch>(
  src: &S,
  switch: &C,
  recovery: SwitchRecovery<'_>,
  ckpt: &mut RebalanceCheckpoint,
  stats: &mut RebalanceStats,
) -> HealResult<()> {
  let SwitchRecovery {
    pinned,
    committed,
    dst_matched,
  } = recovery;
  if committed.size_byte != pinned.size_byte
    || committed.checksum != pinned.checksum
    || !dst_matched
  {
    return Err(HealErr::Switch(Box::from(
      "committed switch destination failed digest verification",
    )));
  }
  let deleted = src
    .delete(&pinned.key, DeleteCond::if_version(pinned.version))
    .await
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  if deleted {
    stats.cleaned_up += 1;
    ckpt
      .seen_generations
      .insert((pinned.key.as_str().into(), pinned.version));
    switch.clear_commit(&pinned.key, pinned.version).await?;
  } else {
    clear_stale_switch_if_gone(src, switch, pinned).await?;
    stats.skipped += 1;
    stats.version_conflicts += 1;
  }
  Ok(())
}

pub(super) async fn commit_and_delete_pinned<S: ObjStore, D: ObjStore, C: LocatorSwitch>(
  src: &S,
  dst: &DstTarget<'_, D>,
  switch: &C,
  pinned: &ObjMeta,
  ckpt: &mut RebalanceCheckpoint,
  stats: &mut RebalanceStats,
) -> HealResult<()> {
  let dst_version = dst.copy.version;
  let dst_created = dst.copy.created;
  let pre_switch = match src.head(&pinned.key).await {
    Ok(meta) => meta,
    Err(ObjErr::NotFound) => {
      if dst_created {
        rollback_dst_copy(dst.store, &pinned.key, dst_version).await?;
      }
      stats.skipped += 1;
      stats.version_conflicts += 1;
      return Ok(());
    }
    Err(err) => return Err(HealErr::Obj(err.to_string().into())),
  };
  if !meta_matches(pinned, &pre_switch) {
    if dst_created {
      rollback_dst_copy(dst.store, &pinned.key, dst_version).await?;
    }
    stats.skipped += 1;
    stats.version_conflicts += 1;
    return Ok(());
  }

  let commit = SwitchCommit {
    key: pinned.key.clone(),
    src_version: pinned.version,
    src_epoch: pinned.epoch,
    dst_version,
    size_byte: pinned.size_byte,
    checksum: pinned.checksum,
  };
  switch.commit_switch(&commit).await?;

  let deleted = src
    .delete(&pinned.key, DeleteCond::if_version(pinned.version))
    .await
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  if deleted {
    stats.migrated += 1;
    stats.bytes_moved = stats.bytes_moved.saturating_add(pinned.size_byte);
    ckpt
      .seen_generations
      .insert((pinned.key.as_str().into(), pinned.version));
    switch.clear_commit(&pinned.key, pinned.version).await?;
  } else {
    // Keep `dst` intact so a concurrent rebalancer that already deleted `v1` cannot lose the
    // sole surviving copy; clear the stale switch only after `src.head` confirms `v1` is gone.
    clear_stale_switch_if_gone(src, switch, pinned).await?;
    stats.skipped += 1;
    stats.version_conflicts += 1;
  }
  Ok(())
}

pub(super) fn finish_batch(
  ckpt: &mut RebalanceCheckpoint,
  stats: RebalanceStats,
  stopped_early: bool,
  last_cursor: Option<ListCursor>,
  page_next_cursor: Option<ListCursor>,
  page_truncated: bool,
) {
  ckpt.batch_cnt += 1;
  ckpt.total.migrated += stats.migrated;
  ckpt.total.skipped += stats.skipped;
  ckpt.total.conflicts += stats.conflicts;
  ckpt.total.version_conflicts += stats.version_conflicts;
  ckpt.total.cleaned_up += stats.cleaned_up;
  ckpt.total.bytes_moved = ckpt.total.bytes_moved.saturating_add(stats.bytes_moved);
  if stopped_early {
    // Preserve the incoming cursor when this batch stopped before consuming any object,
    // so a resumed pass never rewinds to the prefix start.
    if last_cursor.is_some() {
      ckpt.next_cursor = last_cursor;
    }
    ckpt.completed = false;
  } else {
    ckpt.next_cursor = page_next_cursor;
    ckpt.completed = !page_truncated;
  }
}

/// Gradually migrates cold objects with full digest checks, cursor resumption,
/// foreground yielding, and conditional source deletion.
pub struct PoolRebalancer {
  cfg: RebalanceCfg,
  allow_oversized_single_stream: bool,
}

impl PoolRebalancer {
  /// Creates a rebalancer bounded by `cfg`.
  pub fn new(cfg: RebalanceCfg) -> Self {
    Self {
      cfg,
      allow_oversized_single_stream: false,
    }
  }

  /// Allows streaming a single object larger than `max_byte_per_pass` in bounded chunks when
  /// no object has been migrated yet in the current pass.
  #[must_use]
  pub fn with_allow_oversized_single_stream(mut self, allow: bool) -> Self {
    self.allow_oversized_single_stream = allow;
    self
  }

  /// Convenience wrapper using atomic version-conditional deletion and no external switch journal.
  pub async fn rebalance_prefix<S: ObjStore, D: ObjStore>(
    &self,
    src: &S,
    dst: &D,
    prefix: &str,
  ) -> HealResult<RebalanceStats> {
    self
      .rebalance_prefix_checked(src, dst, &NoopLocatorSwitch, prefix)
      .await
  }

  /// Migrates objects under `prefix`, pinning source versions, verifying destination digests,
  /// committing via `switch`, and deleting only the pinned source generation.
  ///
  /// Because two independent [`ObjStore`]s provide no cross-store atomic CAS, if a concurrent
  /// write replaces `v1` with `v2` after `commit_switch` and before conditional source deletion:
  /// `src` retains `v2`, `dst` retains `v1` (never blindly deleted, protecting the sole surviving
  /// copy if another rebalancer removed `v1`), and the stale switch record for `v1` is cleared
  /// once `src.head` confirms `v1` is gone or superseded.
  pub async fn rebalance_prefix_checked<S, D, C>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    prefix: &str,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore,
    D: ObjStore,
    C: LocatorSwitch,
  {
    let mut ckpt = RebalanceCheckpoint::default();
    self
      .rebalance_prefix_resumable(src, dst, switch, prefix, &mut ckpt)
      .await
  }

  /// Resumable, cursor-checkpointed prefix migration with strict byte-budget enforcement
  /// (rejecting oversized first objects with `HealErr::BudgetExceeded`).
  pub async fn rebalance_prefix_resumable<S, D, C>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    prefix: &str,
    ckpt: &mut RebalanceCheckpoint,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore,
    D: ObjStore,
    C: LocatorSwitch,
  {
    self
      .rebalance_prefix_inner::<S, D, C, NoopIoPressure, HioClock>(
        RebalanceTarget::new(src, dst, switch, prefix),
        ckpt,
        None,
      )
      .await
  }

  /// Rate-limited, pressure-aware prefix rebalance governed by a shared [`HealBudget`].
  pub async fn rebalance_prefix_budgeted<S, D, C, P, K>(
    &self,
    target: RebalanceTarget<'_, S, D, C>,
    ckpt: &mut RebalanceCheckpoint,
    budget: &mut HealBudget<P, K>,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore,
    D: ObjStore,
    C: LocatorSwitch,
    P: IoPressureHook,
    K: BudgetClock,
  {
    self
      .rebalance_prefix_inner(target, ckpt, Some(budget))
      .await
  }

  /// Saves `ckpt` durably to `meta_store` at `ckpt_key`.
  pub async fn save_checkpoint<M: ObjStore>(
    &self,
    meta_store: &M,
    ckpt_key: &ObjKey,
    ckpt: &RebalanceCheckpoint,
  ) -> HealResult<ObjMeta> {
    meta_store
      .put(
        ckpt_key,
        &ckpt.encode()?,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await
      .map_err(|e| HealErr::Obj(e.to_string().into()))
  }

  /// Loads a previously persisted [`RebalanceCheckpoint`] from `meta_store`.
  pub async fn load_checkpoint<M: ObjStore>(
    &self,
    meta_store: &M,
    ckpt_key: &ObjKey,
  ) -> HealResult<Option<RebalanceCheckpoint>> {
    match meta_store.get(ckpt_key).await {
      Ok(obj) => Ok(Some(RebalanceCheckpoint::decode(&obj.data)?)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(HealErr::Obj(err.to_string().into())),
    }
  }

  /// Runs one rate-limited rebalance batch while loading and persisting `RebalanceCheckpoint`.
  pub async fn rebalance_prefix_persisted<S, D, C, M, P, K>(
    &self,
    target: RebalanceTarget<'_, S, D, C>,
    ckpt_target: (&M, &ObjKey),
    budget: Option<&mut HealBudget<P, K>>,
  ) -> HealResult<(RebalanceCheckpoint, RebalanceStats)>
  where
    S: ObjStore,
    D: ObjStore,
    C: LocatorSwitch,
    M: ObjStore,
    P: IoPressureHook,
    K: BudgetClock,
  {
    let (meta_store, ckpt_key) = ckpt_target;
    let mut ckpt = self
      .load_checkpoint(meta_store, ckpt_key)
      .await?
      .unwrap_or_default();
    let stats = self
      .rebalance_prefix_inner(target, &mut ckpt, budget)
      .await?;
    let _ = self.save_checkpoint(meta_store, ckpt_key, &ckpt).await?;
    Ok((ckpt, stats))
  }

  async fn rebalance_prefix_inner<S, D, C, P, K>(
    &self,
    target: RebalanceTarget<'_, S, D, C>,
    ckpt: &mut RebalanceCheckpoint,
    mut budget: Option<&mut HealBudget<P, K>>,
  ) -> HealResult<RebalanceStats>
  where
    S: ObjStore,
    D: ObjStore,
    C: LocatorSwitch,
    P: IoPressureHook,
    K: BudgetClock,
  {
    let RebalanceTarget {
      src,
      dst,
      switch,
      prefix,
    } = target;
    if self.cfg.max_obj_per_pass == 0 {
      return Err(HealErr::BudgetExceeded {
        limit: 0,
        actual: 1,
      });
    }
    let page = src
      .list_page(&ListPageReq {
        prefix: prefix.into(),
        start_after: ckpt.next_cursor.clone(),
        limit: self.cfg.max_obj_per_pass,
      })
      .await
      .map_err(|e| HealErr::Obj(e.to_string().into()))?;

    let mut stats = RebalanceStats::default();
    let mut last_cursor: Option<ListCursor> = None;
    let mut stopped_early = false;

    for listed in page.item_li {
      if stats.migrated >= self.cfg.max_obj_per_pass {
        stopped_early = true;
        break;
      }
      // Listing metadata is only a prefilter: the object read below may resolve to a newer
      // generation whose payload size differs from the listed one.
      if stats.migrated > 0
        && stats.bytes_moved.saturating_add(listed.size_byte) > self.cfg.max_byte_per_pass
      {
        stopped_early = true;
        break;
      }
      // A pass budget already spent by earlier work ends the batch before reading another
      // payload, because the pinned byte check below would only stop early anyway.
      if let Some(b) = budget.as_deref_mut()
        && b.is_exhausted()
        && (stats.migrated > 0 || b.rebuilt_byte() > 0)
      {
        stopped_early = true;
        break;
      }
      if stats.migrated > 0
        && let Some(b) = budget.as_deref_mut()
        && (listed.size_byte > b.remaining_rebuild_byte()
          || b.would_exceed_time_for(listed.size_byte))
      {
        stopped_early = true;
        break;
      }

      let gen_key: (Box<str>, u64) = (listed.key.as_str().into(), listed.version);
      if ckpt.seen_generations.contains(&gen_key) {
        last_cursor = Some(ListCursor::new(listed.key.as_str()));
        continue;
      }

      // Atomically read source metadata and payload from the same generation.
      let src_obj = match src.get(&listed.key).await {
        Ok(obj) => obj,
        Err(ObjErr::NotFound) => {
          last_cursor = Some(ListCursor::new(listed.key.as_str()));
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      let pinned = src_obj.meta;
      let data = src_obj.data;
      if data.len() as u64 != pinned.size_byte {
        stats.skipped += 1;
        stats.version_conflicts += 1;
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        continue;
      }
      pinned
        .checksum
        .verify(&data)
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;

      // Recovery path: switch already committed for this exact source version.
      if let Some(committed) = switch.lookup_commit(&pinned.key, pinned.version).await? {
        let dst_ok = verify_dst_meta_matches(dst, &pinned.key, pinned.size_byte, pinned.checksum)
          .await?
          .is_some();
        recover_committed_switch(
          src,
          switch,
          SwitchRecovery {
            pinned: &pinned,
            committed: &committed,
            dst_matched: dst_ok,
          },
          ckpt,
          &mut stats,
        )
        .await?;
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        yield_now().await;
        continue;
      }

      // The pinned generation carries the authoritative length, so the per-pass byte limit is
      // enforced here regardless of whether a shared budget is attached.
      if stats.bytes_moved.saturating_add(pinned.size_byte) > self.cfg.max_byte_per_pass {
        if stats.migrated == 0 {
          return Err(HealErr::BudgetExceeded {
            limit: self.cfg.max_byte_per_pass,
            actual: pinned.size_byte,
          });
        }
        stopped_early = true;
        break;
      }

      if let Some(b) = budget.as_deref_mut() {
        // Re-check against the pinned generation: listing metadata may be stale, and the
        // shared budget cap must hold even when the listed size underestimates the payload.
        if pinned.size_byte > b.remaining_rebuild_byte()
          || b.would_exceed_time_for(pinned.size_byte)
        {
          if stats.migrated == 0
            && b.rebuilt_byte() == 0
            && pinned.size_byte > b.max_byte_per_pass()
          {
            return Err(HealErr::BudgetExceeded {
              limit: b.max_byte_per_pass(),
              actual: pinned.size_byte,
            });
          }
          stopped_early = true;
          break;
        }
        if b.is_exhausted() {
          stopped_early = true;
          break;
        }
        let _ = b.pace_io(pinned.size_byte).await;
        if b.is_exhausted() {
          stopped_early = true;
          break;
        }
      }

      let put_cond = PutCond::if_absent()
        .with_codec(pinned.codec)
        .with_high_entropy_hint(pinned.high_entropy_hint)
        .with_stream_class(StreamClass::ColdRepack);
      let (verified_dst, dst_created) = match dst.put(&pinned.key, &data, put_cond).await {
        Ok(dst_meta) => {
          if dst_meta.size_byte != pinned.size_byte || dst_meta.checksum != pinned.checksum {
            return Err(HealErr::Obj(Box::from(
              "rebalanced object size or checksum mismatch on destination",
            )));
          }
          (dst_meta, true)
        }
        Err(ObjErr::AlreadyExists) => {
          match verify_dst_meta_matches(dst, &pinned.key, pinned.size_byte, pinned.checksum).await?
          {
            Some(meta) => (meta, false),
            None => {
              stats.conflicts += 1;
              stats.skipped += 1;
              last_cursor = Some(ListCursor::new(pinned.key.as_str()));
              continue;
            }
          }
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };

      if let Some(b) = budget.as_deref_mut() {
        b.consume_rebuild(pinned.size_byte);
        b.record_obj_done();
      }
      commit_and_delete_pinned(
        src,
        &DstTarget {
          store: dst,
          copy: DstCopy {
            version: verified_dst.version,
            created: dst_created,
          },
        },
        switch,
        &pinned,
        ckpt,
        &mut stats,
      )
      .await?;
      last_cursor = Some(ListCursor::new(pinned.key.as_str()));
      yield_now().await;
    }

    finish_batch(
      ckpt,
      stats,
      stopped_early,
      last_cursor,
      page.next_cursor,
      page.truncated,
    );
    Ok(stats)
  }
}
