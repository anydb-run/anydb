//! Linearizable quorum replication, tombstones, version-bound payloads, and read-repair.

use std::{
  cell::{Cell, RefCell},
  ops::ControlFlow,
  rc::Rc,
};

use anydb_spi_obj::{ChecksumAlg, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, PutMatch};
use anydb_spi_type::Epoch;
use ihash::{HashSet, HashSetExt};

use crate::{
  quorum::{FutList, KeyGate, LocalFut, pick_higher_stale, race_until},
  record::{RecordKind, SlotState, StateEntry, WriteVer, blob_key, meta_key},
};

pub(crate) type OnlineList<B> = Vec<(usize, B)>;
type SlotReadOut = (usize, ObjResult<Option<SlotState>>);
type PrepOut<B> = (usize, B, ObjResult<SlotState>);

thread_local! {
  static NEXT_WRITER_ID: Cell<u64> = const { Cell::new(1) };
}

fn alloc_writer_id() -> u64 {
  NEXT_WRITER_ID.with(|cell| {
    let cur = cell.get();
    cell.set(cur.wrapping_add(1).max(1));
    cur
  })
}

/// Single storage replica participating in a WAL/Manifest quorum group.
#[derive(Debug, Clone)]
pub struct ReplicaNode<B> {
  /// Stable identifier unique within this quorum group.
  pub id: Box<str>,
  /// Whether this replica is currently reachable.
  pub online: bool,
  /// Backing per-core object store handle.
  pub store: B,
}

impl<B> ReplicaNode<B> {
  /// Creates an online replica node.
  pub fn new(id: impl Into<Box<str>>, store: B) -> Self {
    Self {
      id: id.into(),
      online: true,
      store,
    }
  }
}

pub(crate) struct WalRepState<B> {
  pub(crate) replica_li: Vec<ReplicaNode<B>>,
  pub(crate) quorum: usize,
  pub(crate) writer_id: u64,
  pub(crate) checksum_alg: ChecksumAlg,
  pub(crate) gate: KeyGate,
}

/// Quorum-replicated [`ObjStore`] with version-bound payloads, tombstones, and read-repair.
#[derive(Clone)]
pub struct WalRepStore<B> {
  pub(crate) state: Rc<RefCell<WalRepState<B>>>,
}

pub(crate) struct DiscoverRes {
  pub(crate) max_seq: u64,
  pub(crate) max_epoch: Epoch,
  pub(crate) best_committed: Option<StateEntry>,
  pub(crate) committed_holders: Vec<usize>,
  pub(crate) lagging: Vec<usize>,
}

impl<B> WalRepStore<B> {
  /// Validates an odd replica group of size `>= 3` with unique node IDs.
  pub fn new(replica_li: Vec<ReplicaNode<B>>) -> ObjResult<Self> {
    Self::with_writer_id(replica_li, alloc_writer_id())
  }

  /// Validates an odd replica group with an explicit unique `writer_id`.
  pub fn with_writer_id(replica_li: Vec<ReplicaNode<B>>, writer_id: u64) -> ObjResult<Self> {
    let cnt = replica_li.len();
    if cnt < 3 || cnt % 2 == 0 {
      return Err(ObjErr::Backend(
        "wal replica count must be odd and >= 3".into(),
      ));
    }
    let mut seen = HashSet::with_capacity(cnt);
    for node in &replica_li {
      if node.id.is_empty() || !seen.insert(node.id.clone()) {
        return Err(ObjErr::Backend("duplicate or empty replica id".into()));
      }
    }
    Ok(Self {
      state: Rc::new(RefCell::new(WalRepState {
        replica_li,
        quorum: cnt / 2 + 1,
        writer_id,
        checksum_alg: ChecksumAlg::default(),
        gate: KeyGate::default(),
      })),
    })
  }

  /// Overrides the checksum algorithm used for newly written payloads.
  pub fn with_checksum_alg(self, alg: ChecksumAlg) -> Self {
    self.state.borrow_mut().checksum_alg = alg;
    self
  }

  /// Quorum size required to acknowledge writes, reads, deletes, and fencing transitions.
  pub fn quorum(&self) -> usize {
    self.state.borrow().quorum
  }

  /// Marks a replica node online or offline by ID.
  pub fn set_online(&self, id: &str, online: bool) -> bool {
    let mut state = self.state.borrow_mut();
    for node in &mut state.replica_li {
      if node.id.as_ref() == id {
        node.online = online;
        return true;
      }
    }
    false
  }

  pub(crate) fn snapshot_online(&self) -> (usize, OnlineList<B>)
  where
    B: Clone,
  {
    let state = self.state.borrow();
    let active = state
      .replica_li
      .iter()
      .enumerate()
      .filter(|(_, n)| n.online)
      .map(|(i, n)| (i, n.store.clone()))
      .collect();
    (state.quorum, active)
  }

  pub(crate) fn snapshot_cfg(&self) -> (u64, ChecksumAlg, KeyGate) {
    let state = self.state.borrow();
    (state.writer_id, state.checksum_alg, state.gate.clone())
  }
}

pub(crate) async fn read_slot_on<B: ObjStore>(store: &B, mkey: &ObjKey) -> ObjResult<Option<SlotState>> {
  match store.get(mkey).await {
    Ok(raw) => SlotState::decode(&raw).map(Some),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(err),
  }
}

fn slot_put_cond(cond: &PutCond) -> PutCond {
  PutCond {
    fence: cond.fence.clone(),
    match_cond: PutMatch::Overwrite,
    codec: cond.codec,
    high_entropy_hint: cond.high_entropy_hint,
    stream_class: cond.stream_class,
  }
}

async fn write_slot_on<B: ObjStore>(
  store: &B,
  mkey: &ObjKey,
  cond: &PutCond,
  entry: StateEntry,
  is_commit: bool,
) -> ObjResult<SlotState> {
  let cur = match read_slot_on(store, mkey).await {
    Ok(Some(s)) => s,
    Ok(None) => SlotState::default(),
    Err(err) => return Err(err),
  };
  if !is_commit {
    match cond.match_cond {
      PutMatch::Overwrite => {}
      PutMatch::IfAbsent => {
        let live_committed = cur.committed.is_some_and(|e| e.kind == RecordKind::Live);
        let live_prepared = cur
          .prepared
          .is_some_and(|e| e.kind == RecordKind::Live && e.ver != entry.ver);
        if live_committed || live_prepared {
          return Err(ObjErr::AlreadyExists);
        }
      }
      PutMatch::IfVersion(want) => {
        let actual = cur
          .committed
          .filter(|e| e.kind == RecordKind::Live)
          .map_or(0, |e| e.ver.seq);
        if actual != want {
          return Err(ObjErr::VersionConflict {
            expected: want,
            actual,
          });
        }
      }
    }
  }
  let next = if is_commit {
    cur.with_commit(entry)
  } else {
    cur.with_prepare(entry)
  };
  let encoded = next.encode();
  store.put(mkey, &encoded, slot_put_cond(cond)).await?;
  Ok(next)
}

async fn clear_prepared_on<B: ObjStore>(store: &B, mkey: &ObjKey, ver: WriteVer) {
  if let Ok(Some(cur)) = read_slot_on(store, mkey).await {
    let next = cur.clear_prepared_if(ver);
    if next != cur {
      let _ = store.put(mkey, &next.encode(), PutCond::overwrite()).await;
    }
  }
}

impl<B: ObjStore + Clone> WalRepStore<B> {
  pub(crate) async fn discover_quorum(&self, key: &ObjKey) -> ObjResult<DiscoverRes> {
    let (quorum, online) = self.snapshot_online();
    if online.len() < quorum {
      return Err(ObjErr::Backend("wal quorum unreachable".into()));
    }
    let mkey = meta_key(key)?;
    let futs: FutList<'_, SlotReadOut> = online
      .iter()
      .map(|(rep_idx, store)| {
        let rep_idx = *rep_idx;
        let store = store.clone();
        let mkey = mkey.clone();
        Some(Box::pin(async move {
          (rep_idx, read_slot_on(&store, &mkey).await)
        }) as LocalFut<'_, SlotReadOut>)
      })
      .collect();

    let total = futs.len();
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut responses: Vec<(usize, Option<SlotState>)> = Vec::with_capacity(quorum);
    let outcome = race_until(futs, |_, (rep_idx, res)| {
      done_cnt += 1;
      if let Ok(slot) = res {
        ok_cnt += 1;
        responses.push((rep_idx, slot));
        if ok_cnt >= quorum {
          return ControlFlow::Break(true);
        }
      }
      let remaining = total - done_cnt;
      if ok_cnt + remaining < quorum {
        return ControlFlow::Break(false);
      }
      ControlFlow::Continue(())
    })
    .await;

    if outcome != Some(true) {
      return Err(ObjErr::Backend("wal quorum read failed".into()));
    }

    let mut max_seq = 0_u64;
    let mut max_epoch = Epoch(0);
    let mut best_committed: Option<StateEntry> = None;
    for (_, slot_opt) in &responses {
      if let Some(slot) = slot_opt {
        max_seq = max_seq.max(slot.max_seq());
        max_epoch = max_epoch.max(slot.max_epoch());
        if let Some(c) = slot.committed
          && best_committed.is_none_or(|cur| c.ver > cur.ver)
        {
          best_committed = Some(c);
        }
      }
    }

    let mut committed_holders = Vec::new();
    let mut lagging = Vec::new();
    if let Some(best) = best_committed {
      for (rep_idx, slot_opt) in &responses {
        let matches = slot_opt
          .as_ref()
          .and_then(|s| s.committed)
          .is_some_and(|c| c.ver == best.ver);
        if matches {
          committed_holders.push(*rep_idx);
        } else {
          lagging.push(*rep_idx);
        }
      }
    }

    Ok(DiscoverRes {
      max_seq,
      max_epoch,
      best_committed,
      committed_holders,
      lagging,
    })
  }

  pub(crate) async fn fetch_verified_blob(
    &self,
    key: &ObjKey,
    entry: StateEntry,
    preferred: &[usize],
  ) -> ObjResult<Vec<u8>> {
    let (_, online) = self.snapshot_online();
    let bkey = blob_key(key, entry.ver)?;
    let pref_set: HashSet<usize> = preferred.iter().copied().collect();
    let first_batch: Vec<(usize, B)> = online
      .iter()
      .filter(|(i, _)| pref_set.contains(i))
      .cloned()
      .collect();
    let fallback_batch: Vec<(usize, B)> = online
      .iter()
      .filter(|(i, _)| !pref_set.contains(i))
      .cloned()
      .collect();

    for batch in [first_batch, fallback_batch] {
      if batch.is_empty() {
        continue;
      }
      let futs: FutList<'_, ObjResult<Vec<u8>>> = batch
        .into_iter()
        .map(|(_, store)| {
          let bkey = bkey.clone();
          Some(Box::pin(async move {
            let data = store.get(&bkey).await?;
            entry.checksum.verify(&data)?;
            Ok(data)
          }) as LocalFut<'_, ObjResult<Vec<u8>>>)
        })
        .collect();
      let mut last_err: Option<ObjErr> = None;
      let found = race_until(futs, |_, res| match res {
        Ok(data) => ControlFlow::Break(data),
        Err(err) => {
          last_err = Some(err);
          ControlFlow::Continue(())
        }
      })
      .await;
      if let Some(data) = found {
        return Ok(data);
      }
      if let Some(ObjErr::NotFound) = last_err {
        continue;
      }
    }
    Err(ObjErr::Backend("wal committed blob unavailable".into()))
  }

  pub(crate) async fn repair_committed(
    &self,
    key: &ObjKey,
    entry: StateEntry,
    holders: &[usize],
    payload: Option<&[u8]>,
  ) -> ObjResult<()> {
    let (quorum, online) = self.snapshot_online();
    let holder_set: HashSet<usize> = holders.iter().copied().collect();
    let mut confirmed = holders
      .iter()
      .filter(|i| online.iter().any(|(idx, _)| idx == *i))
      .count();
    if confirmed >= quorum {
      return Ok(());
    }
    let targets: Vec<(usize, B)> = online
      .into_iter()
      .filter(|(i, _)| !holder_set.contains(i))
      .collect();
    if confirmed + targets.len() < quorum {
      return Err(ObjErr::Backend("wal quorum unreachable for repair".into()));
    }
    let owned_payload = if entry.kind == RecordKind::Live {
      match payload {
        Some(bytes) => Some(bytes.to_vec()),
        None => Some(self.fetch_verified_blob(key, entry, holders).await?),
      }
    } else {
      None
    };

    let mkey = meta_key(key)?;
    let bkey = blob_key(key, entry.ver)?;
    let futs: Vec<Option<LocalFut<'_, ObjResult<()>>>> = targets
      .into_iter()
      .map(|(_, store)| {
        let mkey = mkey.clone();
        let bkey = bkey.clone();
        let data = owned_payload.clone();
        Some(Box::pin(async move {
          if let Some(bytes) = data {
            store.put(&bkey, &bytes, PutCond::overwrite()).await?;
          }
          let _ = write_slot_on(&store, &mkey, &PutCond::overwrite(), entry, true).await?;
          Ok(())
        }) as LocalFut<'_, ObjResult<()>>)
      })
      .collect();

    let total = futs.len();
    let mut done = 0_usize;
    let res = race_until(futs, |_, r| {
      done += 1;
      if r.is_ok() {
        confirmed += 1;
        if confirmed >= quorum {
          return ControlFlow::Break(true);
        }
      }
      if confirmed + (total - done) < quorum {
        return ControlFlow::Break(false);
      }
      ControlFlow::Continue(())
    })
    .await;

    if res == Some(true) {
      Ok(())
    } else {
      Err(ObjErr::Backend("wal quorum repair failed".into()))
    }
  }

  pub(crate) async fn commit_prepared_quorum(
    &self,
    mkey: &ObjKey,
    cond: &PutCond,
    entry: StateEntry,
    prepared: &[(usize, B)],
    quorum: usize,
  ) -> ObjResult<()> {
    let futs: Vec<Option<LocalFut<'_, ObjResult<SlotState>>>> = prepared
      .iter()
      .map(|(_, store)| {
        let store = store.clone();
        let mkey = mkey.clone();
        let cond = cond.clone();
        Some(Box::pin(async move {
          write_slot_on(&store, &mkey, &cond, entry, true).await
        }) as LocalFut<'_, ObjResult<SlotState>>)
      })
      .collect();

    let total = futs.len();
    let mut ok_cnt = 0_usize;
    let mut done_cnt = 0_usize;
    let mut stale_err: Option<ObjErr> = None;
    let res = race_until(futs, |_, r| {
      done_cnt += 1;
      match r {
        Ok(_) => {
          ok_cnt += 1;
          if ok_cnt >= quorum {
            return ControlFlow::Break(true);
          }
        }
        Err(err @ ObjErr::StaleEpoch { .. }) => {
          stale_err = pick_higher_stale(stale_err.take(), err);
        }
        Err(_) => {}
      }
      if ok_cnt + (total - done_cnt) < quorum {
        return ControlFlow::Break(false);
      }
      ControlFlow::Continue(())
    })
    .await;

    if res == Some(true) {
      return Ok(());
    }
    if let Some(err) = stale_err {
      return Err(err);
    }
    Err(ObjErr::Backend("wal quorum commit failed".into()))
  }

  pub(crate) async fn prepare_and_commit_meta(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    entry: StateEntry,
    data: Option<&[u8]>,
    targets: Option<Vec<(usize, B)>>,
  ) -> ObjResult<()> {
    let (quorum, online) = match targets {
      Some(t) => (self.quorum(), t),
      None => self.snapshot_online(),
    };
    if online.len() < quorum {
      return Err(ObjErr::Backend("wal quorum unreachable".into()));
    }
    let mkey = meta_key(key)?;
    let bkey = blob_key(key, entry.ver)?;
    let if_absent = matches!(cond.match_cond, PutMatch::IfAbsent);
    let owned = data.map(<[u8]>::to_vec);

    let futs: FutList<'_, PrepOut<B>> = online
      .into_iter()
      .map(|(rep_idx, store)| {
        let mkey = mkey.clone();
        let bkey = bkey.clone();
        let cond = cond.clone();
        let bytes = owned.clone();
        let s_clone = store.clone();
        Some(Box::pin(async move {
          if let Some(payload) = bytes
            && let Err(err) = s_clone.put(&bkey, &payload, PutCond::overwrite()).await
          {
            return (rep_idx, store, Err(err));
          }
          let res = write_slot_on(&s_clone, &mkey, &cond, entry, false).await;
          (rep_idx, store, res)
        }) as LocalFut<'_, PrepOut<B>>)
      })
      .collect();

    let total = futs.len();
    let mut done_cnt = 0_usize;
    let mut prepared: Vec<(usize, B)> = Vec::with_capacity(quorum);
    let mut exists_cnt = 0_usize;
    let mut ver_conflict: Option<ObjErr> = None;
    let mut stale_err: Option<ObjErr> = None;

    let prep_ok = race_until(futs, |_, (rep_idx, store, res)| {
      done_cnt += 1;
      match res {
        Ok(_) => {
          prepared.push((rep_idx, store));
          if prepared.len() >= quorum {
            return ControlFlow::Break(true);
          }
        }
        Err(ObjErr::AlreadyExists) => exists_cnt += 1,
        Err(err @ ObjErr::VersionConflict { .. }) => {
          if ver_conflict.is_none() {
            ver_conflict = Some(err);
          }
        }
        Err(err @ ObjErr::StaleEpoch { .. }) => {
          stale_err = pick_higher_stale(stale_err.take(), err);
        }
        Err(_) => {}
      }
      if prepared.len() + (total - done_cnt) < quorum {
        return ControlFlow::Break(false);
      }
      ControlFlow::Continue(())
    })
    .await;

    if prep_ok != Some(true) {
      if if_absent {
        for (_, store) in &prepared {
          clear_prepared_on(store, &mkey, entry.ver).await;
        }
      }
      if let Some(err) = stale_err {
        return Err(err);
      }
      if let Some(err) = ver_conflict {
        return Err(err);
      }
      if exists_cnt > 0 {
        return Err(ObjErr::AlreadyExists);
      }
      return Err(ObjErr::Backend("wal quorum prepare failed".into()));
    }

    self
      .commit_prepared_quorum(&mkey, cond, entry, &prepared, quorum)
      .await
  }

  pub(crate) async fn resolve_live_meta(&self, key: &ObjKey) -> ObjResult<Option<ObjMeta>> {
    let disc = self.discover_quorum(key).await?;
    let Some(best) = disc.best_committed else {
      return Ok(None);
    };
    if best.kind == RecordKind::Tombstone {
      if disc.committed_holders.len() < self.quorum() {
        let _ = self
          .repair_committed(key, best, &disc.committed_holders, None)
          .await;
      }
      return Ok(None);
    }
    if disc.committed_holders.len() < self.quorum() {
      self
        .repair_committed(key, best, &disc.committed_holders, None)
        .await?;
    }
    Ok(Some(best.into_meta(key.clone())))
  }
}
