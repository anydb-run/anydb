//! Decommission pending-GC gating and cached orphan-intent topology lookups (`LR2_22`).

use anydb_spi_obj::{ListCursor, ListPageReq, ObjErr, ObjStore, ReadPageReq};
use anydb_spi_type::{PoolId, SetId};
use ihash::{HashSet, HashSetExt};

use super::{
  OBJ_GC_PREFIX,
  intent::GcIntent,
  sweep::{GcPageRow, fetch_gc_page},
};
use crate::{
  catalog::{OBJ_GC_HANDOFF_PREFIX, PersistedGcHandoff},
  cluster::{PoolCluster, load_persisted_topo},
  error::PoolResult,
  types::PoolState,
};

fn decode_handoff_target(raw: &[u8]) -> Option<(PoolId, SetId)> {
  let handoff = PersistedGcHandoff::decode(raw).ok()?;
  Some((PoolId(handoff.pool_id), SetId(handoff.set_id)))
}

fn decode_gc_intent_target(raw: &[u8]) -> Option<(PoolId, SetId)> {
  let intent = GcIntent::decode(raw).ok()?;
  Some((PoolId(intent.pool_id), SetId(intent.set_id)))
}

/// Per-sweep-round cache identifying unmounted pools marked `Decommissioned` in persisted topo.
pub(super) struct DecommTopoCache {
  loaded: bool,
  decommissioned_pools: HashSet<PoolId>,
}

impl DecommTopoCache {
  pub(super) fn new() -> Self {
    Self {
      loaded: false,
      decommissioned_pools: HashSet::new(),
    }
  }

  /// Returns `true` when `pool_id` is absent from memory and persisted topo marks it `Decommissioned`.
  pub(super) async fn is_decommissioned_unmounted<B, M: ObjStore>(
    &mut self,
    cluster: &PoolCluster<B, M>,
    meta: &M,
    pool_id: PoolId,
  ) -> bool {
    if cluster.state.borrow().pool_idx_map.contains_key(&pool_id) {
      return false;
    }
    if !self.loaded {
      self.loaded = true;
      if let Ok(Some(topo)) = load_persisted_topo(meta).await {
        for pmeta in topo.pools {
          if pmeta.state == PoolState::Decommissioned {
            self.decommissioned_pools.insert(pmeta.pool_id);
          }
        }
      }
    }
    self.decommissioned_pools.contains(&pool_id)
  }
}

impl<B, M> PoolCluster<B, M> {
  fn is_drive_group_all_online(&self, pool_id: PoolId, set_id: SetId) -> bool {
    let st = self.state.borrow();
    st.pool_idx_map
      .get(&pool_id)
      .and_then(|&pidx| {
        let pool = &st.pool_li[pidx];
        pool
          .set_idx_map
          .get(&set_id)
          .map(|&sidx| pool.set_li[sidx].drive_li.iter().all(|d| d.online))
      })
      .unwrap_or(false)
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  async fn has_online_target_under(
    &self,
    meta: &M,
    prefix: &str,
    pool_id: PoolId,
    decode: fn(&[u8]) -> Option<(PoolId, SetId)>,
  ) -> PoolResult<bool> {
    let mut cursor: Option<ListCursor> = None;
    loop {
      let scan = ListPageReq {
        prefix: prefix.into(),
        start_after: cursor.take(),
        limit: ReadPageReq::MAX_ITEM,
      };
      let (rows, page_truncated, page_next_cursor) = fetch_gc_page(meta, &scan).await?;
      if rows.is_empty() {
        break;
      }
      for row in rows {
        let obj = match row {
          GcPageRow::Data(obj) => obj,
          GcPageRow::Key(key) => match meta.get(&key).await {
            Ok(obj) => obj,
            Err(ObjErr::NotFound) => continue,
            Err(err) => return Err(err.into()),
          },
        };
        if let Some((intent_pool, intent_set)) = decode(&obj.data)
          && intent_pool == pool_id
          && self.is_drive_group_all_online(intent_pool, intent_set)
        {
          return Ok(true);
        }
      }
      if !page_truncated || page_next_cursor.is_none() {
        break;
      }
      cursor = page_next_cursor;
    }
    Ok(false)
  }

  /// Returns `true` when `sys/pool/handoff/` or `sys/pool/gc/` holds a pending intent for
  /// `pool_id` whose target drive group currently has every drive online.
  pub async fn has_pending_gc_or_handoff(&self, pool_id: PoolId) -> PoolResult<bool> {
    let meta = self.state.borrow().meta_store.clone();
    if self
      .has_online_target_under(&meta, OBJ_GC_HANDOFF_PREFIX, pool_id, decode_handoff_target)
      .await?
    {
      return Ok(true);
    }
    self
      .has_online_target_under(&meta, OBJ_GC_PREFIX, pool_id, decode_gc_intent_target)
      .await
  }
}
