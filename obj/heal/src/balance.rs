//! Rate-limited, digest-verified, resumable cold-object rebalancer and online pool decommission (`O08`).

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, ListCursor, ListPage, ListPageReq, ObjData, ObjErr,
  ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamClass,
  StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;

use crate::{
  error::{HealErr, HealResult},
  switch::{ConditionalDeleteStore, LocatorSwitch, NoopLocatorSwitch, SwitchCommit, meta_matches},
};

/// Budget limits applied per rebalance pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalanceCfg {
  /// Maximum objects migrated per pass.
  pub max_obj_per_pass: usize,
  /// Maximum bytes migrated per pass.
  pub max_byte_per_pass: u64,
}

impl Default for RebalanceCfg {
  fn default() -> Self {
    Self {
      max_obj_per_pass: 32,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

/// Summary counters returned by [`PoolRebalancer`] passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RebalanceStats {
  /// Newly committed object migrations whose pinned source generation was deleted.
  pub migrated: usize,
  /// Objects skipped due to destination conflict or concurrent source change.
  pub skipped: usize,
  /// Objects skipped because destination already held different content.
  pub conflicts: usize,
  /// Objects skipped because source changed concurrently after being pinned.
  pub version_conflicts: usize,
  /// Previously switch-committed source generations cleaned up during recovery.
  pub cleaned_up: usize,
  /// Total payload bytes newly migrated during this pass.
  pub bytes_moved: u64,
}

/// Resumable pagination cursor and generation deduplication state across rebalance batches.
#[derive(Debug, Clone, Default)]
pub struct RebalanceCheckpoint {
  /// Next pagination cursor (`None` = start from prefix beginning).
  pub next_cursor: Option<ListCursor>,
  /// `(key, version)` pairs already migrated or reconciled in this run.
  pub seen_generations: BTreeSet<(Box<str>, u64)>,
  /// Cumulative migration counters across resumed passes.
  pub total: RebalanceStats,
  /// Number of batches executed so far.
  pub batch_cnt: usize,
  /// `true` once the entire prefix listing has been drained without truncation.
  pub completed: bool,
  /// Optional stream chunk size (`0` uses bounded pass budget up to 1 MiB).
  pub stream_chunk_byte: usize,
}

/// Summary produced after draining and decommissioning a pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DecommissionReport {
  /// Total batches executed until the source pool reached zero live objects.
  pub batches: usize,
  /// Cumulative migration statistics across all batches.
  pub stats: RebalanceStats,
  /// Remaining live objects verified on source before topology removal (must be `0`).
  pub remaining_objects: usize,
}

/// Topology lifecycle hook invoked during online pool decommissioning (`O08`).
pub trait PoolTopologyDrain {
  /// Transitions the retiring pool into read-only `Draining` state before migration starts.
  fn enter_draining(&self) -> impl Future<Output = HealResult<()>>;

  /// Transitions the drained pool into `Decommissioned` and detaches it from cluster routing.
  fn complete_decommission(&self) -> impl Future<Output = HealResult<()>>;
}

struct YieldOnce {
  yielded: bool,
}

impl Future for YieldOnce {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.yielded {
      Poll::Ready(())
    } else {
      self.yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  }
}

#[inline]
async fn yield_foreground() {
  YieldOnce { yielded: false }.await;
}

struct HeadCheckedSrc<'a, S>(&'a S);

impl<S: ObjStore> ObjStore for HeadCheckedSrc<'_, S> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl<S: ObjStore> ConditionalDeleteStore for HeadCheckedSrc<'_, S> {
  async fn delete_if_match(&self, key: &ObjKey, expected: &ObjMeta) -> ObjResult<bool> {
    let cur = match self.0.head(key).await {
      Ok(meta) => meta,
      Err(ObjErr::NotFound) => return Ok(false),
      Err(err) => return Err(err),
    };
    if !meta_matches(&cur, expected) {
      return Ok(false);
    }
    self.0.delete(key).await
  }
}

async fn verify_dst_matches<D: ObjStore>(
  dst: &D,
  key: &ObjKey,
  src_data: &[u8],
  src_crc32c: Checksum,
) -> HealResult<Option<ObjMeta>> {
  let dst_obj = match dst.get(key).await {
    Ok(obj) => obj,
    Err(ObjErr::NotFound) => return Ok(None),
    Err(err) => return Err(HealErr::Obj(err.to_string().into())),
  };
  let dst_meta = dst_obj.meta;
  let dst_data = dst_obj.data;
  dst_meta
    .checksum
    .verify(&dst_data)
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  if dst_meta.size_byte != src_data.len() as u64
    || Checksum::crc32c(&dst_data) != src_crc32c
    || dst_data != src_data
  {
    return Ok(None);
  }
  Ok(Some(dst_meta))
}

async fn verify_dst_stream_matches<D: ObjStore + ObjStreamStore>(
  dst: &D,
  key: &ObjKey,
  expected_size: u64,
  expected_checksum: Checksum,
  chunk_byte: usize,
) -> HealResult<Option<ObjMeta>> {
  let dst_meta = match dst.head(key).await {
    Ok(meta) => meta,
    Err(ObjErr::NotFound) => return Ok(None),
    Err(err) => return Err(HealErr::Obj(err.to_string().into())),
  };
  if dst_meta.size_byte != expected_size || dst_meta.checksum != expected_checksum {
    return Ok(None);
  }
  let mut req = StreamGetReq::new(key.clone());
  req.chunk_byte = chunk_byte;
  let mut hasher = ChecksumHasher::new(expected_checksum.alg);
  let mut seen = 0_u64;
  dst
    .get_stream(req, |chunk| {
      seen = seen.saturating_add(chunk.len() as u64);
      hasher.update(&chunk);
      async { Ok(()) }
    })
    .await
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  if seen != expected_size || hasher.finalize() != expected_checksum {
    return Ok(None);
  }
  Ok(Some(dst_meta))
}

/// Gradually migrates cold objects with full digest checks, cursor resumption,
/// foreground yielding, and conditional source deletion.
pub struct PoolRebalancer {
  cfg: RebalanceCfg,
}

impl PoolRebalancer {
  /// Creates a rebalancer bounded by `cfg`.
  pub fn new(cfg: RebalanceCfg) -> Self {
    Self { cfg }
  }

  /// Convenience wrapper using head-checked conditional deletion and no external switch journal.
  pub async fn rebalance_prefix<S: ObjStore, D: ObjStore>(
    &self,
    src: &S,
    dst: &D,
    prefix: &str,
  ) -> HealResult<RebalanceStats> {
    let checked = HeadCheckedSrc(src);
    self
      .rebalance_prefix_checked(&checked, dst, &NoopLocatorSwitch, prefix)
      .await
  }

  /// Migrates objects under `prefix`, pinning source versions, verifying destination digests,
  /// committing via `switch`, and deleting only the pinned source generation.
  pub async fn rebalance_prefix_checked<S, D, C>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    prefix: &str,
  ) -> HealResult<RebalanceStats>
  where
    S: ConditionalDeleteStore,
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
    S: ConditionalDeleteStore,
    D: ObjStore,
    C: LocatorSwitch,
  {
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
      if stats.bytes_moved.saturating_add(listed.size_byte) > self.cfg.max_byte_per_pass {
        if stats.migrated == 0 {
          return Err(HealErr::BudgetExceeded {
            limit: self.cfg.max_byte_per_pass,
            actual: listed.size_byte,
          });
        }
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
      let src_crc32c = Checksum::crc32c(&data);

      // Recovery path: switch already committed for this exact source version.
      if let Some(committed) = switch.lookup_commit(&pinned.key, pinned.version).await? {
        if committed.size_byte != pinned.size_byte
          || committed.checksum != pinned.checksum
          || verify_dst_matches(dst, &pinned.key, &data, src_crc32c)
            .await?
            .is_none()
        {
          return Err(HealErr::Switch(Box::from(
            "committed switch destination failed digest verification",
          )));
        }
        let deleted = src
          .delete_if_match(&pinned.key, &pinned)
          .await
          .map_err(|e| HealErr::Obj(e.to_string().into()))?;
        if deleted {
          stats.cleaned_up += 1;
          ckpt.seen_generations.insert((pinned.key.as_str().into(), pinned.version));
        } else {
          stats.skipped += 1;
          stats.version_conflicts += 1;
        }
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        yield_foreground().await;
        continue;
      }

      let put_cond = PutCond::if_absent()
        .with_codec(pinned.codec)
        .with_high_entropy_hint(pinned.high_entropy_hint)
        .with_stream_class(StreamClass::ColdRepack);
      let verified_dst = match dst.put(&pinned.key, &data, put_cond).await {
        Ok(dst_meta) => {
          if dst_meta.size_byte != pinned.size_byte {
            return Err(HealErr::Obj(Box::from(
              "rebalanced object size mismatch on destination",
            )));
          }
          match verify_dst_matches(dst, &pinned.key, &data, src_crc32c).await? {
            Some(meta) => meta,
            None => {
              return Err(HealErr::Obj(Box::from(
                "rebalanced object digest mismatch on destination",
              )));
            }
          }
        }
        Err(ObjErr::AlreadyExists) => {
          match verify_dst_matches(dst, &pinned.key, &data, src_crc32c).await? {
            Some(meta) => meta,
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

      let pre_switch = match src.head(&pinned.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => {
          stats.skipped += 1;
          stats.version_conflicts += 1;
          last_cursor = Some(ListCursor::new(pinned.key.as_str()));
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      if !meta_matches(&pinned, &pre_switch) {
        stats.skipped += 1;
        stats.version_conflicts += 1;
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        continue;
      }

      let commit = SwitchCommit {
        key: pinned.key.clone(),
        src_version: pinned.version,
        src_epoch: pinned.epoch,
        dst_version: verified_dst.version,
        size_byte: pinned.size_byte,
        checksum: pinned.checksum,
      };
      switch.commit_switch(&commit).await?;

      let deleted = src
        .delete_if_match(&pinned.key, &pinned)
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      if deleted {
        stats.migrated += 1;
        stats.bytes_moved = stats.bytes_moved.saturating_add(pinned.size_byte);
        ckpt.seen_generations.insert((pinned.key.as_str().into(), pinned.version));
      } else {
        stats.skipped += 1;
        stats.version_conflicts += 1;
      }
      last_cursor = Some(ListCursor::new(pinned.key.as_str()));
      yield_foreground().await;
    }

    ckpt.batch_cnt += 1;
    ckpt.total.migrated += stats.migrated;
    ckpt.total.skipped += stats.skipped;
    ckpt.total.conflicts += stats.conflicts;
    ckpt.total.version_conflicts += stats.version_conflicts;
    ckpt.total.cleaned_up += stats.cleaned_up;
    ckpt.total.bytes_moved = ckpt.total.bytes_moved.saturating_add(stats.bytes_moved);
    if stopped_early {
      ckpt.next_cursor = last_cursor;
      ckpt.completed = false;
    } else {
      ckpt.next_cursor = page.next_cursor;
      ckpt.completed = !page.truncated;
    }
    Ok(stats)
  }

  /// Streams large objects chunk-by-chunk across pools without whole-object buffering (`O08`),
  /// yielding foreground bandwidth between chunks and persisting checkpoint cursors across batches.
  pub async fn rebalance_stream_resumable<S, D, C>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    prefix: &str,
    ckpt: &mut RebalanceCheckpoint,
  ) -> HealResult<RebalanceStats>
  where
    S: ConditionalDeleteStore + ObjStreamStore,
    D: ObjStore + ObjStreamStore,
    C: LocatorSwitch,
  {
    let step_chunk = if ckpt.stream_chunk_byte == 0 {
      (self.cfg.max_byte_per_pass as usize).clamp(4096, 1024 * 1024)
    } else {
      ckpt.stream_chunk_byte.max(4096)
    };
    if (step_chunk as u64) > self.cfg.max_byte_per_pass {
      return Err(HealErr::BudgetExceeded {
        limit: self.cfg.max_byte_per_pass,
        actual: step_chunk as u64,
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
      let pinned = match src.head(&listed.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => {
          last_cursor = Some(ListCursor::new(listed.key.as_str()));
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };

      if let Some(committed) = switch.lookup_commit(&pinned.key, pinned.version).await? {
        if committed.size_byte != pinned.size_byte
          || committed.checksum != pinned.checksum
          || verify_dst_stream_matches(
            dst,
            &pinned.key,
            pinned.size_byte,
            pinned.checksum,
            step_chunk,
          )
          .await?
          .is_none()
        {
          return Err(HealErr::Switch(Box::from(
            "committed switch destination failed stream digest verification",
          )));
        }
        let deleted = src
          .delete_if_match(&pinned.key, &pinned)
          .await
          .map_err(|e| HealErr::Obj(e.to_string().into()))?;
        if deleted {
          stats.cleaned_up += 1;
        } else {
          stats.skipped += 1;
          stats.version_conflicts += 1;
        }
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        continue;
      }

      // Stream object from src -> dst in bounded `step_chunk` pieces (`range_read` window).
      let put_cond = PutCond::if_absent()
        .with_codec(pinned.codec)
        .with_high_entropy_hint(pinned.high_entropy_hint)
        .with_stream_class(StreamClass::ColdRepack);
      let mut init = StreamPutInit::new(pinned.key.clone(), put_cond);
      init.chunk_byte = step_chunk;
      init.checksum_alg = pinned.checksum.alg;

      let state = Rc::new(RefCell::new((0_u64, ChecksumHasher::new(pinned.checksum.alg))));
      let key_ref = pinned.key.clone();
      let total = pinned.size_byte;
      let put_res = dst
        .put_stream(init, || {
          let st = Rc::clone(&state);
          let key_c = key_ref.clone();
          async move {
            let cur_off = st.borrow().0;
            if cur_off >= total {
              return Ok(None);
            }
            let take = (total - cur_off).min(step_chunk as u64) as u32;
            let piece = src
              .range_read(
                &key_c,
                RangeSpec {
                  off: cur_off,
                  len: take,
                },
              )
              .await?;
            {
              let mut guard = st.borrow_mut();
              guard.0 = cur_off.saturating_add(piece.len() as u64);
              guard.1.update(&piece);
            }
            yield_foreground().await;
            Ok(Some(piece))
          }
        })
        .await;
      let final_digest = state.borrow_mut().1.clone().finalize();

      let verified_dst = match put_res {
        Ok(dst_meta) => {
          if final_digest != pinned.checksum || dst_meta.size_byte != pinned.size_byte {
            return Err(HealErr::Obj(Box::from(
              "streamed object digest or size mismatch",
            )));
          }
          match verify_dst_stream_matches(
            dst,
            &pinned.key,
            pinned.size_byte,
            pinned.checksum,
            step_chunk,
          )
          .await?
          {
            Some(meta) => meta,
            None => {
              return Err(HealErr::Obj(Box::from(
                "destination stream digest verification failed",
              )));
            }
          }
        }
        Err(ObjErr::AlreadyExists) => {
          match verify_dst_stream_matches(
            dst,
            &pinned.key,
            pinned.size_byte,
            pinned.checksum,
            step_chunk,
          )
          .await?
          {
            Some(meta) => meta,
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

      let pre_switch = match src.head(&pinned.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => {
          stats.skipped += 1;
          stats.version_conflicts += 1;
          last_cursor = Some(ListCursor::new(pinned.key.as_str()));
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      if !meta_matches(&pinned, &pre_switch) {
        stats.skipped += 1;
        stats.version_conflicts += 1;
        last_cursor = Some(ListCursor::new(pinned.key.as_str()));
        continue;
      }

      switch
        .commit_switch(&SwitchCommit {
          key: pinned.key.clone(),
          src_version: pinned.version,
          src_epoch: pinned.epoch,
          dst_version: verified_dst.version,
          size_byte: pinned.size_byte,
          checksum: pinned.checksum,
        })
        .await?;

      let deleted = src
        .delete_if_match(&pinned.key, &pinned)
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      if deleted {
        stats.migrated += 1;
        stats.bytes_moved = stats.bytes_moved.saturating_add(pinned.size_byte);
      } else {
        stats.skipped += 1;
        stats.version_conflicts += 1;
      }
      last_cursor = Some(ListCursor::new(pinned.key.as_str()));
    }

    ckpt.batch_cnt += 1;
    ckpt.total.migrated += stats.migrated;
    ckpt.total.skipped += stats.skipped;
    ckpt.total.conflicts += stats.conflicts;
    ckpt.total.version_conflicts += stats.version_conflicts;
    ckpt.total.cleaned_up += stats.cleaned_up;
    ckpt.total.bytes_moved = ckpt.total.bytes_moved.saturating_add(stats.bytes_moved);
    if stopped_early {
      ckpt.next_cursor = last_cursor;
      ckpt.completed = false;
    } else {
      ckpt.next_cursor = page.next_cursor;
      ckpt.completed = !page.truncated;
    }
    Ok(stats)
  }

  /// Online pool decommission flow (`O08`): marks pool read-only draining, migrates all live
  /// objects across resumable batches, verifies zero remaining objects, and detaches pool.
  pub async fn decommission_pool<S, D, C, T>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    topology: &T,
    prefix: &str,
  ) -> HealResult<DecommissionReport>
  where
    S: ConditionalDeleteStore + ObjStreamStore,
    D: ObjStore + ObjStreamStore,
    C: LocatorSwitch,
    T: PoolTopologyDrain,
  {
    topology.enter_draining().await?;
    let mut ckpt = RebalanceCheckpoint {
      stream_chunk_byte: (self.cfg.max_byte_per_pass as usize).clamp(4096, 1024 * 1024),
      ..RebalanceCheckpoint::default()
    };

    loop {
      let _ = self
        .rebalance_stream_resumable(src, dst, switch, prefix, &mut ckpt)
        .await?;
      if ckpt.completed {
        let probe = src
          .list_page(&ListPageReq::prefix(prefix, 1))
          .await
          .map_err(|e| HealErr::Obj(e.to_string().into()))?;
        if probe.item_li.is_empty() {
          break;
        }
        // New sweep pass if residual objects remain under prefix.
        ckpt.next_cursor = None;
        ckpt.completed = false;
      }
      // Check bounded progress guard when zero objects were moved or cleaned in a non-empty pass.
      if ckpt.total.conflicts > 0 {
        let remaining = src
          .list_page(&ListPageReq::prefix(prefix, 1))
          .await
          .map_err(|e| HealErr::Obj(e.to_string().into()))?;
        if !remaining.item_li.is_empty() && ckpt.completed {
          return Err(HealErr::Switch(Box::from(
            "decommission aborted: destination digest conflicts remain on source pool",
          )));
        }
      }
    }

    let remaining = src
      .list_page(&ListPageReq::prefix(prefix, 1))
      .await
      .map_err(|e| HealErr::Obj(e.to_string().into()))?
      .item_li
      .len();
    if remaining != 0 {
      return Err(HealErr::Switch(Box::from(
        "decommission aborted: source pool still contains objects",
      )));
    }

    topology.complete_decommission().await?;
    Ok(DecommissionReport {
      batches: ckpt.batch_cnt,
      stats: ckpt.total,
      remaining_objects: remaining,
    })
  }
}

/// Ensures `ChecksumAlg` stays imported even when only used via `ChecksumHasher`.
const _: ChecksumAlg = ChecksumAlg::Crc32c;
const _: fn(&mut Pin<&mut ()>) = |_| {};
const _: fn() -> Poll<()> = || Poll::Pending;
