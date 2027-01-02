//! Quorum shard dispatch and tail-handoff coordination for slab and owned shard buffers.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_obj::{ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond};

use super::{
  pipeline::{LocalShardPool, ShardSlab},
  tail::{TailHandoffReq, settle_write_quorum_outcome},
  write::ShardDispatchBatch,
};
use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::PoolErr,
  hedged::{WriteQuorumCfg, join_writes_quorum_with_tail},
  io::PreparedCasWrite,
  types::verify_confirmed_fault_domain_budget,
};

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  pub(super) async fn put_shard(
    drive: B,
    key: ObjKey,
    bytes: Vec<u8>,
    cond: PutCond,
  ) -> ObjResult<ObjMeta> {
    drive.put(&key, &bytes, cond).await
  }

  async fn put_shard_slab(
    drive: B,
    key: ObjKey,
    slab: Rc<ShardSlab>,
    shard_idx: usize,
    pool: LocalShardPool,
    cond: PutCond,
  ) -> ObjResult<ObjMeta> {
    let res = drive.put(&key, slab.shard(shard_idx), cond).await;
    if let Ok(owned) = Rc::try_unwrap(slab) {
      owned.recycle_into(&pool);
    }
    res
  }

  async fn dispatch_shard_jobs<Fut: Future<Output = ObjResult<ObjMeta>> + 'static>(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    put_jobs: Vec<(usize, &str, Fut)>,
  ) -> Result<(bool, u8, bool), (PoolErr, bool)> {
    let attempted_all = put_jobs.len() == prep.drive_li.len();
    let profile = prep.target.codec.profile();
    let domains: Vec<&str> = prep.durability.domain_li.iter().map(Box::as_ref).collect();
    let durability = &prep.durability;
    let tail_window = self.adaptive_write_tail_window(&prep.drive_li);
    let saw_cancelled = Rc::new(Cell::new(false));
    let outcome = join_writes_quorum_with_tail(
      WriteQuorumCfg {
        needed: durability.needed,
        tail_window,
      },
      put_jobs.into_iter().map(|(shard_idx, ep, fut)| {
        let saw_cancelled = Rc::clone(&saw_cancelled);
        (shard_idx, ep, async move {
          let res = fut.await;
          if matches!(res, Err(ObjErr::Cancelled)) {
            saw_cancelled.set(true);
          }
          res
        })
      }),
      |slots| {
        verify_confirmed_fault_domain_budget(
          profile,
          &domains,
          slots,
          durability.fault_budget,
          durability.meta_fault_tolerance,
        )
        .is_ok()
      },
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_err(ep),
      |ep| self.record_drive_slow(ep),
    )
    .await;

    let settled = settle_write_quorum_outcome(
      outcome,
      profile,
      durability,
      attempted_all,
      saw_cancelled.get(),
    )?;
    if settled.tail_writes.is_empty() {
      return Ok((settled.sync_ok, settled.margin, settled.sync_abandoned));
    }
    let handed_off = self.handoff_write_tails(
      TailHandoffReq {
        key: key.clone(),
        pool_id: prep.target.pool_id,
        set_id: prep.target.set_id,
        version: prep.new_ver,
        tail_cancel: Rc::clone(&prep.tail_cancel),
      },
      settled.tail_writes,
    );
    if handed_off {
      Ok((settled.sync_ok, settled.margin, true))
    } else {
      Ok((false, settled.margin, true))
    }
  }

  pub(super) async fn dispatch_shard_slab(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    chunk_idx: usize,
    slab: ShardSlab,
    shard_cond: PutCond,
  ) -> Result<(bool, u8, bool), (PoolErr, bool)> {
    let pool = self.state.borrow().shard_pool.clone();
    let slab = Rc::new(slab);
    let mut put_jobs = Vec::with_capacity(prep.drive_li.len());
    for (shard_idx, (ep, drive_opt)) in prep.drive_li.iter().enumerate() {
      let Some(drive) = drive_opt.as_ref() else {
        continue;
      };
      let shard_key = make_chunk_shard_key(
        prep.target.pool_id,
        prep.target.set_id,
        prep.new_ver,
        chunk_idx,
        key,
        shard_idx,
      )
      .map_err(|err| (err, false))?;
      put_jobs.push((
        shard_idx,
        ep.as_ref(),
        Self::put_shard_slab(
          drive.clone(),
          shard_key,
          Rc::clone(&slab),
          shard_idx,
          pool.clone(),
          shard_cond.clone(),
        ),
      ));
    }
    drop(slab);
    self.dispatch_shard_jobs(key, prep, put_jobs).await
  }

  pub(super) async fn dispatch_shard_bufs<Fut: Future<Output = ObjResult<ObjMeta>> + 'static>(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    batch: ShardDispatchBatch,
    put: fn(B, ObjKey, Vec<u8>, PutCond) -> Fut,
  ) -> Result<(bool, u8, bool), (PoolErr, bool)> {
    let ShardDispatchBatch {
      chunk_idx,
      shard_li,
      shard_cond,
    } = batch;
    let mut put_jobs = Vec::with_capacity(prep.drive_li.len());
    for (shard_idx, ((ep, drive_opt), shard_buf)) in prep.drive_li.iter().zip(shard_li).enumerate()
    {
      let Some(drive) = drive_opt.as_ref() else {
        continue;
      };
      let shard_key = make_chunk_shard_key(
        prep.target.pool_id,
        prep.target.set_id,
        prep.new_ver,
        chunk_idx,
        key,
        shard_idx,
      )
      .map_err(|err| (err, false))?;
      put_jobs.push((
        shard_idx,
        ep.as_ref(),
        put(drive.clone(), shard_key, shard_buf, shard_cond.clone()),
      ));
    }
    self.dispatch_shard_jobs(key, prep, put_jobs).await
  }
}
