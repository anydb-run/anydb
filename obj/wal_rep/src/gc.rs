//! Bounded stale `d/` blob garbage collection preserving `m/` tombstone slots.

use std::{
  ops::ControlFlow,
  time::{Duration, Instant},
};

use anydb_spi_obj::{DeleteCond, ListCursor, ListPage, ListPageReq, ObjKey, ObjResult, ObjStore};
use hio_exec::now_instant;
use ihash::{HashMap, HashMapExt};

use crate::{
  quorum::race_slice,
  record::{StateEntry, WriteVer, meta_key, parse_blob_key},
  replica::WalRepStore,
  slot::read_slot_on,
};

type SlotVerPair = (Option<StateEntry>, Option<StateEntry>);

const BLOB_LIST_PREFIX: &str = "d/";

/// Policy knobs controlling bounded stale-blob garbage collection on [`WalRepStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalGcCfg {
  /// Grace window before deleting a blob superseded by a higher committed slot version.
  pub superseded_grace: Duration,
  /// Grace window before deleting an orphan blob absent from every replica slot.
  pub orphan_grace: Duration,
  /// Maximum `d/` keys scanned per online replica in a single GC call.
  pub max_scan_per_replica: usize,
  /// Maximum stale blobs deleted per online replica in a single GC call.
  pub max_delete_per_replica: usize,
  /// Maximum candidate keys retained per replica in each grace-tracking map.
  pub max_tracked: usize,
}

impl Default for WalGcCfg {
  fn default() -> Self {
    Self {
      superseded_grace: Duration::from_secs(30),
      orphan_grace: Duration::from_secs(300),
      max_scan_per_replica: 256,
      max_delete_per_replica: 128,
      max_tracked: 4096,
    }
  }
}

/// Summary counters returned by [`WalRepStore::gc_stale_blobs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalGcStats {
  /// Number of `d/` keys inspected across online replicas.
  pub scanned: usize,
  /// Superseded blobs deleted after passing `superseded_grace`.
  pub deleted_superseded: usize,
  /// Orphan blobs deleted after all replicas confirmed absence and `orphan_grace` elapsed.
  pub deleted_orphan: usize,
  /// Candidate blobs retained because their grace period or tracking cap deferred deletion.
  pub deferred_grace: usize,
  /// Candidate blobs deferred because a required replica was offline or failed a slot read.
  pub deferred_offline: usize,
  /// Delete operations against a replica blob key that returned an error.
  pub delete_errs: usize,
  /// True when at least one replica has more `d/` keys left to scan or delete.
  pub has_more: bool,
}

#[derive(Clone, Copy)]
enum SeenKind {
  Superseded,
  Orphan,
}

enum OrphanVerify {
  SafeToDelete,
  HeldByReplica,
  Unavailable,
}

struct GraceReq<'a> {
  rep_idx: usize,
  raw_key: &'a str,
  pass: u64,
  grace: Duration,
  max_tracked: usize,
  now: Instant,
}

struct GcPassCtx {
  cfg: WalGcCfg,
  now: Instant,
  stats: WalGcStats,
}

struct ReplicaGcCtx<B> {
  rep_idx: usize,
  store: B,
  pass: u64,
  deleted: usize,
  last_key: Option<String>,
  broke_early: bool,
  slot_cache: HashMap<String, Option<SlotVerPair>>,
}

/// Per-replica pagination cursors and grace-period trackers kept separate from `WalRepState`.
pub(crate) struct WalGcState {
  cursors: Vec<Option<ListCursor>>,
  pass_seq: Vec<u64>,
  superseded_seen: Vec<HashMap<String, (u64, Instant)>>,
  orphan_seen: Vec<HashMap<String, (u64, Instant)>>,
}

impl WalGcState {
  pub(crate) fn new(replica_cnt: usize) -> Self {
    Self {
      cursors: vec![None; replica_cnt],
      pass_seq: vec![0; replica_cnt],
      superseded_seen: (0..replica_cnt).map(|_| HashMap::new()).collect(),
      orphan_seen: (0..replica_cnt).map(|_| HashMap::new()).collect(),
    }
  }

  fn ensure_len(&mut self, len: usize) {
    if self.cursors.len() < len {
      self.cursors.resize(len, None);
      self.pass_seq.resize(len, 0);
      self.superseded_seen.resize_with(len, HashMap::new);
      self.orphan_seen.resize_with(len, HashMap::new);
    }
  }

  fn cursor_and_pass(&self, rep_idx: usize) -> (Option<ListCursor>, u64) {
    (
      self.cursors.get(rep_idx).cloned().flatten(),
      self.pass_seq.get(rep_idx).copied().unwrap_or(0),
    )
  }

  fn map_mut(
    &mut self,
    kind: SeenKind,
    rep_idx: usize,
  ) -> Option<&mut HashMap<String, (u64, Instant)>> {
    match kind {
      SeenKind::Superseded => self.superseded_seen.get_mut(rep_idx),
      SeenKind::Orphan => self.orphan_seen.get_mut(rep_idx),
    }
  }

  fn check_grace(&mut self, kind: SeenKind, req: &GraceReq<'_>) -> bool {
    let Some(map) = self.map_mut(kind, req.rep_idx) else {
      return false;
    };
    if req.grace.is_zero() {
      map.remove(req.raw_key);
      return true;
    }
    if let Some(entry) = map.get_mut(req.raw_key) {
      entry.0 = req.pass;
      return req.now.saturating_duration_since(entry.1) >= req.grace;
    }
    if map.len() < req.max_tracked {
      map.insert(req.raw_key.to_owned(), (req.pass, req.now));
    }
    false
  }

  fn remove_seen(&mut self, kind: SeenKind, rep_idx: usize, raw_key: &str) {
    if let Some(map) = self.map_mut(kind, rep_idx) {
      map.remove(raw_key);
    }
  }

  fn remove_orphan_all(&mut self, raw_key: &str) {
    for map in &mut self.orphan_seen {
      map.remove(raw_key);
    }
  }

  fn clear_key(&mut self, rep_idx: usize, raw_key: &str) {
    self.remove_seen(SeenKind::Superseded, rep_idx, raw_key);
    self.remove_seen(SeenKind::Orphan, rep_idx, raw_key);
  }

  fn finish_page(
    &mut self,
    rep_idx: usize,
    pass: u64,
    next_cursor: Option<ListCursor>,
    finished_pass: bool,
  ) {
    if let Some(slot) = self.cursors.get_mut(rep_idx) {
      *slot = next_cursor;
    }
    if finished_pass {
      if let Some(map) = self.superseded_seen.get_mut(rep_idx) {
        map.retain(|_, (seen_pass, _)| *seen_pass == pass);
      }
      if let Some(map) = self.orphan_seen.get_mut(rep_idx) {
        map.retain(|_, (seen_pass, _)| *seen_pass == pass);
      }
      if let Some(seq) = self.pass_seq.get_mut(rep_idx) {
        *seq = pass.wrapping_add(1);
      }
    }
  }
}

fn slot_holds_ver(slot: Option<&SlotVerPair>, ver: WriteVer) -> bool {
  slot.is_some_and(|(committed, prepared)| {
    committed.is_some_and(|c| c.ver == ver) || prepared.is_some_and(|p| p.ver == ver)
  })
}

fn is_locally_superseded(slot: Option<&SlotVerPair>, ver: WriteVer) -> bool {
  slot.is_some_and(|(committed, prepared)| {
    committed.is_some_and(|c| c.ver > ver) && prepared.is_none_or(|p| p.ver != ver)
  })
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  /// Scans a bounded page of `d/` blobs per online replica and removes stale payloads
  /// while preserving all `m/` metadata and tombstone slots.
  pub async fn gc_stale_blobs(&self, cfg: WalGcCfg) -> ObjResult<WalGcStats> {
    if cfg.max_scan_per_replica == 0 || cfg.max_delete_per_replica == 0 {
      return Ok(WalGcStats::default());
    }
    let replicas: Vec<(usize, bool, B)> = {
      let state = self.state.borrow();
      state
        .replica_li
        .iter()
        .enumerate()
        .map(|(idx, node)| (idx, node.online, node.store.clone()))
        .collect()
    };
    let online_reps: Vec<(usize, B, Option<ListCursor>, u64)> = {
      let mut gc = self.gc_state.borrow_mut();
      gc.ensure_len(replicas.len());
      replicas
        .into_iter()
        .filter(|(_, online, _)| *online)
        .map(|(rep_idx, _, store)| {
          let (prev_cursor, pass) = gc.cursor_and_pass(rep_idx);
          (rep_idx, store, prev_cursor, pass)
        })
        .collect()
    };

    let reqs: Vec<ListPageReq> = online_reps
      .iter()
      .map(|(_, _, prev_cursor, _)| ListPageReq {
        prefix: BLOB_LIST_PREFIX.into(),
        start_after: prev_cursor.clone(),
        limit: cfg.max_scan_per_replica,
      })
      .collect();
    let mut fetched: Vec<Option<ObjResult<ListPage>>> =
      (0..online_reps.len()).map(|_| None).collect();
    let _ = race_slice(
      &online_reps,
      |idx, (_, store, ..)| {
        let req = &reqs[idx];
        async move { (idx, store.list_page(req).await) }
      },
      |_, (idx, res)| {
        fetched[idx] = Some(res);
        ControlFlow::<()>::Continue(())
      },
    )
    .await;

    let mut pass_ctx = GcPassCtx {
      cfg,
      now: now_instant(),
      stats: WalGcStats::default(),
    };
    for ((rep_idx, store, prev_cursor, pass), page_res) in online_reps.into_iter().zip(fetched) {
      let Some(res) = page_res else {
        continue;
      };
      let page = match res {
        Ok(page) => {
          self.record_replica_success(rep_idx);
          page
        }
        Err(err) => {
          self.record_replica_outcome(rep_idx, &Err::<(), _>(err));
          continue;
        }
      };
      if self
        .gc_one_replica_page(&mut pass_ctx, rep_idx, store, (prev_cursor, pass, page))
        .await
      {
        pass_ctx.stats.has_more = true;
      }
    }
    Ok(pass_ctx.stats)
  }

  async fn gc_one_replica_page(
    &self,
    pass_ctx: &mut GcPassCtx,
    rep_idx: usize,
    store: B,
    (prev_cursor, pass, page): (Option<ListCursor>, u64, ListPage),
  ) -> bool {
    let mut rep_ctx = ReplicaGcCtx {
      rep_idx,
      store,
      pass,
      deleted: 0,
      last_key: None,
      broke_early: false,
      slot_cache: HashMap::new(),
    };

    for item in &page.item_li {
      pass_ctx.stats.scanned += 1;
      if !self.gc_one_blob(pass_ctx, &mut rep_ctx, &item.key).await {
        rep_ctx.broke_early = true;
        break;
      }
      rep_ctx.last_key = Some(item.key.as_str().to_owned());
    }

    let has_more = rep_ctx.broke_early || page.truncated;
    let finished_pass = !has_more;
    let next_cursor = if rep_ctx.broke_early {
      rep_ctx.last_key.map(ListCursor::new).or(prev_cursor)
    } else if page.truncated {
      page
        .next_cursor
        .or_else(|| rep_ctx.last_key.map(ListCursor::new))
    } else {
      None
    };
    self
      .gc_state
      .borrow_mut()
      .finish_page(rep_idx, pass, next_cursor, finished_pass);
    has_more
  }

  async fn read_local_slot_cached(
    &self,
    rep_ctx: &mut ReplicaGcCtx<B>,
    logical_str: &str,
    mkey: &ObjKey,
  ) -> Option<Option<SlotVerPair>> {
    if let Some(&cached) = rep_ctx.slot_cache.get(logical_str) {
      return Some(cached);
    }
    match read_slot_on(&rep_ctx.store, mkey).await {
      Ok(snap) => {
        self.record_replica_success(rep_ctx.rep_idx);
        let slot = snap.map(|s| (s.state.committed, s.state.prepared));
        rep_ctx.slot_cache.insert(logical_str.to_owned(), slot);
        Some(slot)
      }
      Err(err) => {
        self.record_replica_outcome(rep_ctx.rep_idx, &Err::<(), _>(err));
        None
      }
    }
  }

  async fn verify_orphan_all_replicas(&self, mkey: &ObjKey, ver: WriteVer) -> OrphanVerify {
    let all_replicas: Option<Vec<(usize, B)>> = {
      let state = self.state.borrow();
      if state.replica_li.iter().any(|node| !node.online) {
        None
      } else {
        Some(
          state
            .replica_li
            .iter()
            .enumerate()
            .map(|(idx, node)| (idx, node.store.clone()))
            .collect(),
        )
      }
    };
    let Some(all_replicas) = all_replicas else {
      return OrphanVerify::Unavailable;
    };

    let mut done_cnt = 0_usize;
    let total = all_replicas.len();
    race_slice(
      &all_replicas,
      |_, (peer_idx, peer_store)| async move {
        let res = read_slot_on(peer_store, mkey).await;
        (*peer_idx, res)
      },
      |_, (peer_idx, res)| {
        done_cnt += 1;
        match res {
          Ok(snap) => {
            self.record_replica_success(peer_idx);
            let ver_pair = snap.as_ref().map(|s| (s.state.committed, s.state.prepared));
            if slot_holds_ver(ver_pair.as_ref(), ver) {
              return ControlFlow::Break(OrphanVerify::HeldByReplica);
            }
          }
          Err(err) => {
            self.record_replica_outcome(peer_idx, &Err::<(), _>(err));
            return ControlFlow::Break(OrphanVerify::Unavailable);
          }
        }
        if done_cnt == total {
          ControlFlow::Break(OrphanVerify::SafeToDelete)
        } else {
          ControlFlow::Continue(())
        }
      },
    )
    .await
    .unwrap_or(OrphanVerify::Unavailable)
  }

  async fn delete_gc_blob(
    &self,
    pass_ctx: &mut GcPassCtx,
    rep_ctx: &mut ReplicaGcCtx<B>,
    bkey: &ObjKey,
    raw_key: &str,
    kind: SeenKind,
  ) {
    let del_res = rep_ctx.store.delete(bkey, DeleteCond::any()).await;
    self.record_replica_outcome(rep_ctx.rep_idx, &del_res);
    match del_res {
      Ok(true) => {
        match kind {
          SeenKind::Superseded => pass_ctx.stats.deleted_superseded += 1,
          SeenKind::Orphan => pass_ctx.stats.deleted_orphan += 1,
        }
        rep_ctx.deleted += 1;
        self
          .gc_state
          .borrow_mut()
          .remove_seen(kind, rep_ctx.rep_idx, raw_key);
      }
      Ok(false) => {
        self
          .gc_state
          .borrow_mut()
          .remove_seen(kind, rep_ctx.rep_idx, raw_key);
      }
      Err(_) => {
        pass_ctx.stats.delete_errs += 1;
      }
    }
  }

  async fn gc_one_blob(
    &self,
    pass_ctx: &mut GcPassCtx,
    rep_ctx: &mut ReplicaGcCtx<B>,
    bkey: &ObjKey,
  ) -> bool {
    let raw_key = bkey.as_str();
    let Some((ver, logical_str)) = parse_blob_key(raw_key) else {
      return true;
    };
    let Ok(logical_key) = ObjKey::parse(logical_str) else {
      return true;
    };
    let Ok(mkey) = meta_key(&logical_key) else {
      return true;
    };
    let Some(local_slot) = self
      .read_local_slot_cached(rep_ctx, logical_str, &mkey)
      .await
    else {
      pass_ctx.stats.deferred_offline += 1;
      return true;
    };

    if is_locally_superseded(local_slot.as_ref(), ver) {
      let grace_req = GraceReq {
        rep_idx: rep_ctx.rep_idx,
        raw_key,
        pass: rep_ctx.pass,
        grace: pass_ctx.cfg.superseded_grace,
        max_tracked: pass_ctx.cfg.max_tracked,
        now: pass_ctx.now,
      };
      let ready = {
        let mut gc = self.gc_state.borrow_mut();
        gc.remove_seen(SeenKind::Orphan, rep_ctx.rep_idx, raw_key);
        gc.check_grace(SeenKind::Superseded, &grace_req)
      };
      if !ready {
        pass_ctx.stats.deferred_grace += 1;
        return true;
      }
      if rep_ctx.deleted >= pass_ctx.cfg.max_delete_per_replica {
        return false;
      }
      self
        .delete_gc_blob(pass_ctx, rep_ctx, bkey, raw_key, SeenKind::Superseded)
        .await;
      return true;
    }

    if slot_holds_ver(local_slot.as_ref(), ver) {
      self
        .gc_state
        .borrow_mut()
        .clear_key(rep_ctx.rep_idx, raw_key);
      return true;
    }

    let grace_req = GraceReq {
      rep_idx: rep_ctx.rep_idx,
      raw_key,
      pass: rep_ctx.pass,
      grace: pass_ctx.cfg.orphan_grace,
      max_tracked: pass_ctx.cfg.max_tracked,
      now: pass_ctx.now,
    };
    let ready = {
      let mut gc = self.gc_state.borrow_mut();
      gc.remove_seen(SeenKind::Superseded, rep_ctx.rep_idx, raw_key);
      gc.check_grace(SeenKind::Orphan, &grace_req)
    };
    if !ready {
      pass_ctx.stats.deferred_grace += 1;
      return true;
    }

    if rep_ctx.deleted >= pass_ctx.cfg.max_delete_per_replica {
      return false;
    }
    match self.verify_orphan_all_replicas(&mkey, ver).await {
      OrphanVerify::SafeToDelete => {}
      OrphanVerify::HeldByReplica => {
        self.gc_state.borrow_mut().remove_orphan_all(raw_key);
        return true;
      }
      OrphanVerify::Unavailable => {
        pass_ctx.stats.deferred_offline += 1;
        return true;
      }
    }

    self
      .delete_gc_blob(pass_ctx, rep_ctx, bkey, raw_key, SeenKind::Orphan)
      .await;
    true
  }
}
