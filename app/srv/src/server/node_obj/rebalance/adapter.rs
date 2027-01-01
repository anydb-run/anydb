//! `ObjStore` and `LocatorSwitch` adapters bridging `PoolRebalancer` to `PoolCluster` CAS relocation.

use core::future::Future;
use std::{cell::RefCell, rc::Rc};

use anydb_obj_heal::{HealErr, HealResult, LocatorSwitch, SwitchCommit};
use anydb_obj_pool::{PoolCluster, PoolErr};
use anydb_spi_obj::{
  DeleteCond, DeleteMatch, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId};
use ihash::{HashMap, HashSet};

#[derive(Default)]
pub(super) struct RelocatePassState {
  pub(super) relocated: HashMap<(Box<str>, u64), bool>,
  pub(super) staged: HashSet<(Box<str>, u64)>,
}

impl RelocatePassState {
  pub(super) async fn discard_uncommitted<B: ObjStore + Clone, M: ObjStore + Clone>(
    this: &Rc<RefCell<Self>>,
    pool: &PoolCluster<B, M>,
  ) {
    let leftover: Vec<(Box<str>, u64)> = this.borrow_mut().staged.drain().collect();
    for (raw_key, dst_ver) in leftover {
      if let Ok(key) = ObjKey::parse(&raw_key) {
        let _ = pool.discard_staged_relocate(&key, dst_ver).await;
      }
    }
  }
}

pub(super) struct PoolRebalanceSrc<B, M> {
  pub(super) pool: PoolCluster<B, M>,
  pub(super) src_pool_id: PoolId,
  pub(super) pass_state: Rc<RefCell<RelocatePassState>>,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> ObjStore for PoolRebalanceSrc<B, M> {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    Err(ObjErr::Protocol("rebalance source is read-only".into()))
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self
      .pool
      .get_ec_data_in_pool(key, self.src_pool_id)
      .await
      .map_err(ObjErr::from)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .pool
      .range_read_ec_in_pool(key, self.src_pool_id, range)
      .await
      .map_err(ObjErr::from)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self
      .pool
      .head_ec_in_pool(key, self.src_pool_id)
      .await
      .map_err(ObjErr::from)
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let DeleteMatch::IfVersion(ver) = cond.match_cond else {
      return Ok(false);
    };
    if let Some(ok) = self
      .pass_state
      .borrow_mut()
      .relocated
      .remove(&(key.as_str().into(), ver))
    {
      return Ok(ok);
    }
    match self.pool.head_ec_in_pool(key, self.src_pool_id).await {
      Err(PoolErr::Obj(ObjErr::NotFound)) => Ok(true),
      Ok(_) => Ok(false),
      Err(err) => Err(ObjErr::from(err)),
    }
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self
      .pool
      .list_page_in_pool(self.src_pool_id, req)
      .await
      .map_err(ObjErr::from)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self
      .pool
      .fence_epoch_async(scope, epoch)
      .await
      .map_err(ObjErr::from)
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> ObjStreamStore for PoolRebalanceSrc<B, M> {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, _init: StreamPutInit, _next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    Err(ObjErr::Protocol("rebalance source is read-only".into()))
  }

  async fn get_stream<F, Fut>(&self, _req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Err(ObjErr::Protocol(
      "get_stream unsupported on rebalance source".into(),
    ))
  }
}

pub(super) struct PoolRebalanceDst<B, M> {
  pub(super) pool: PoolCluster<B, M>,
  pub(super) src_pool_id: PoolId,
  pub(super) preferred_dst_pool: Option<PoolId>,
  pub(super) pass_state: Rc<RefCell<RelocatePassState>>,
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> ObjStore
  for PoolRebalanceDst<B, M>
{
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self
      .pool
      .stage_relocate_put(key, data, cond, self.src_pool_id, self.preferred_dst_pool)
      .await
      .map_err(ObjErr::from)?;
    self
      .pass_state
      .borrow_mut()
      .staged
      .insert((key.as_str().into(), meta.version));
    Ok(meta)
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    Err(ObjErr::Protocol(
      "get unsupported on rebalance target".into(),
    ))
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    Err(ObjErr::Protocol(
      "range_read unsupported on rebalance target".into(),
    ))
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self
      .pool
      .head_ec_outside_pool(key, self.src_pool_id)
      .await
      .map_err(ObjErr::from)
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let DeleteMatch::IfVersion(dst_ver) = cond.match_cond else {
      return Ok(false);
    };
    self
      .pool
      .discard_staged_relocate(key, dst_ver)
      .await
      .map_err(ObjErr::from)?;
    self
      .pass_state
      .borrow_mut()
      .staged
      .remove(&(key.as_str().into(), dst_ver));
    Ok(true)
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    Err(ObjErr::Protocol(
      "list_page unsupported on rebalance target".into(),
    ))
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self
      .pool
      .fence_epoch_async(scope, epoch)
      .await
      .map_err(ObjErr::from)
  }
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> ObjStreamStore
  for PoolRebalanceDst<B, M>
{
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let meta = self
      .pool
      .stage_relocate_put_stream(init, self.src_pool_id, self.preferred_dst_pool, next_chunk)
      .await
      .map_err(ObjErr::from)?;
    self
      .pass_state
      .borrow_mut()
      .staged
      .insert((meta.key.as_str().into(), meta.version));
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, _req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Err(ObjErr::Protocol(
      "get_stream unsupported on rebalance target".into(),
    ))
  }
}

pub(super) struct PoolRebalanceSwitch<B, M> {
  pub(super) pool: PoolCluster<B, M>,
  pub(super) src_pool_id: PoolId,
  pub(super) pass_state: Rc<RefCell<RelocatePassState>>,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> LocatorSwitch for PoolRebalanceSwitch<B, M> {
  async fn lookup_commit(
    &self,
    _key: &ObjKey,
    _src_version: u64,
  ) -> HealResult<Option<SwitchCommit>> {
    Ok(None)
  }

  async fn commit_switch(&self, commit: &SwitchCommit) -> HealResult<()> {
    let relocated = self
      .pool
      .commit_relocate_cas(
        &commit.key,
        self.src_pool_id,
        commit.src_version,
        commit.dst_version,
      )
      .await
      .map_err(|err| HealErr::Switch(err.to_string().into()))?;
    let mut state = self.pass_state.borrow_mut();
    state
      .staged
      .remove(&(commit.key.as_str().into(), commit.dst_version));
    state
      .relocated
      .insert((commit.key.as_str().into(), commit.src_version), relocated);
    Ok(())
  }

  async fn clear_commit(&self, _key: &ObjKey, _src_version: u64) -> HealResult<()> {
    Ok(())
  }
}
