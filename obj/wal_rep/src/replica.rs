//! Quorum replication and monotonic `EpochFence` across an odd replica set.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutMode, RangeSpec};
use ihash::{HashSet, HashSetExt};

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

struct WalRepState<B> {
  replica_li: Vec<ReplicaNode<B>>,
  quorum: usize,
}

/// Quorum-replicated [`ObjStore`] enforcing atomic monotonic `EpochFence`.
#[derive(Clone)]
pub struct WalRepStore<B> {
  state: Rc<RefCell<WalRepState<B>>>,
}

impl<B> WalRepStore<B> {
  /// Validates an odd replica group of size `>= 3` with unique node IDs.
  pub fn new(replica_li: Vec<ReplicaNode<B>>) -> ObjResult<Self> {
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
      })),
    })
  }

  /// Quorum size required to acknowledge writes and fencing transitions.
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
}

fn snapshot_online<B: Clone>(state: &WalRepState<B>) -> (usize, Vec<B>) {
  let active = state
    .replica_li
    .iter()
    .filter(|n| n.online)
    .map(|n| n.store.clone())
    .collect();
  (state.quorum, active)
}

fn pick_higher_stale(current: Option<ObjErr>, incoming: ObjErr) -> Option<ObjErr> {
  match (current, incoming) {
    (
      Some(ObjErr::StaleEpoch {
        expected: cur_exp,
        actual: cur_act,
      }),
      ObjErr::StaleEpoch {
        expected: new_exp,
        actual: new_act,
      },
    ) => {
      if new_exp > cur_exp {
        Some(ObjErr::StaleEpoch {
          expected: new_exp,
          actual: new_act,
        })
      } else {
        Some(ObjErr::StaleEpoch {
          expected: cur_exp,
          actual: cur_act,
        })
      }
    }
    (_, err) => Some(err),
  }
}

impl<B: ObjStore + Clone> ObjStore for WalRepStore<B> {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut ok_meta: Option<ObjMeta> = None;
    let mut ok_cnt = 0_usize;
    let mut stale_err: Option<ObjErr> = None;
    let mut exists_cnt = 0_usize;

    for store in node_li {
      match store.put(key, data, mode.clone()).await {
        Ok(meta) => {
          ok_cnt += 1;
          if ok_meta
            .as_ref()
            .is_none_or(|cur| (meta.epoch, meta.version) > (cur.epoch, cur.version))
          {
            ok_meta = Some(meta);
          }
        }
        Err(err @ ObjErr::StaleEpoch { .. }) => {
          stale_err = pick_higher_stale(stale_err, err);
        }
        Err(ObjErr::AlreadyExists) => {
          exists_cnt += 1;
        }
        Err(_) => {}
      }
    }

    if let Some(err) = stale_err
      && ok_cnt < quorum
    {
      return Err(err);
    }
    if exists_cnt >= quorum {
      return Err(ObjErr::AlreadyExists);
    }
    if ok_cnt >= quorum
      && let Some(meta) = ok_meta
    {
      return Ok(meta);
    }
    Err(ObjErr::Backend("wal quorum write failed".into()))
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut best: Option<(ObjMeta, Vec<u8>)> = None;
    let mut not_found_cnt = 0_usize;

    for store in node_li {
      let meta = match store.head(key).await {
        Ok(meta) => meta,
        Err(ObjErr::NotFound) => {
          not_found_cnt += 1;
          continue;
        }
        Err(_) => continue,
      };
      if let Ok(data) = store.get(key).await
        && best
          .as_ref()
          .is_none_or(|(cur, _)| (meta.epoch, meta.version) > (cur.epoch, cur.version))
      {
        best = Some((meta, data));
      }
    }

    if let Some((_, data)) = best {
      return Ok(data);
    }
    if not_found_cnt >= quorum {
      return Err(ObjErr::NotFound);
    }
    Err(ObjErr::Backend("wal quorum read failed".into()))
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut best: Option<(ObjMeta, Vec<u8>)> = None;
    let mut not_found_cnt = 0_usize;
    let mut bad_range = false;

    for store in node_li {
      let meta = match store.head(key).await {
        Ok(meta) => meta,
        Err(ObjErr::NotFound) => {
          not_found_cnt += 1;
          continue;
        }
        Err(_) => continue,
      };
      match store.range_read(key, range).await {
        Ok(chunk) => {
          if best
            .as_ref()
            .is_none_or(|(cur, _)| (meta.epoch, meta.version) > (cur.epoch, cur.version))
          {
            best = Some((meta, chunk));
          }
        }
        Err(ObjErr::InvalidRange) => bad_range = true,
        Err(_) => {}
      }
    }

    if let Some((_, chunk)) = best {
      return Ok(chunk);
    }
    if bad_range {
      return Err(ObjErr::InvalidRange);
    }
    if not_found_cnt >= quorum {
      return Err(ObjErr::NotFound);
    }
    Err(ObjErr::Backend("wal quorum range read failed".into()))
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut best: Option<ObjMeta> = None;
    let mut not_found_cnt = 0_usize;

    for store in node_li {
      match store.head(key).await {
        Ok(meta) => {
          if best
            .as_ref()
            .is_none_or(|cur| (meta.epoch, meta.version) > (cur.epoch, cur.version))
          {
            best = Some(meta);
          }
        }
        Err(ObjErr::NotFound) => not_found_cnt += 1,
        Err(_) => {}
      }
    }

    if let Some(meta) = best {
      return Ok(meta);
    }
    if not_found_cnt >= quorum {
      return Err(ObjErr::NotFound);
    }
    Err(ObjErr::Backend("wal quorum head failed".into()))
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut ok_cnt = 0_usize;
    let mut removed_any = false;
    for store in node_li {
      if let Ok(removed) = store.delete(key).await {
        ok_cnt += 1;
        removed_any |= removed;
      }
    }
    if ok_cnt >= quorum {
      Ok(removed_any)
    } else {
      Err(ObjErr::Backend("wal quorum delete failed".into()))
    }
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut ok_cnt = 0_usize;
    let mut merged: BTreeMap<String, ObjMeta> = BTreeMap::new();
    for store in node_li {
      if let Ok(meta_li) = store.list_prefix(prefix, limit).await {
        ok_cnt += 1;
        for meta in meta_li {
          let entry = merged
            .entry(meta.key.as_str().to_owned())
            .or_insert_with(|| meta.clone());
          if (meta.epoch, meta.version) > (entry.epoch, entry.version) {
            *entry = meta;
          }
        }
      }
    }
    if ok_cnt < quorum {
      return Err(ObjErr::Backend("wal quorum list failed".into()));
    }
    Ok(merged.into_values().take(limit).collect())
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    let (quorum, node_li) = snapshot_online(&self.state.borrow());
    let mut ok_cnt = 0_usize;
    let mut stale_err: Option<ObjErr> = None;

    for store in node_li {
      match store.fence_epoch(scope, epoch).await {
        Ok(_) => ok_cnt += 1,
        Err(err @ ObjErr::StaleEpoch { .. }) => {
          stale_err = pick_higher_stale(stale_err, err);
        }
        Err(_) => {}
      }
    }

    if let Some(err) = stale_err
      && ok_cnt < quorum
    {
      return Err(err);
    }
    if ok_cnt >= quorum {
      return Ok(epoch);
    }
    Err(ObjErr::Backend("wal quorum fence failed".into()))
  }
}
