//! Persistent deferred EC shard garbage collection (`sys/pool/gc/`) and bounded sweep executor.

use std::time::{SystemTime, UNIX_EPOCH};

use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use icode::{Decode, Encode};

use crate::{
  catalog::{finish_frame, make_chunk_shard_key, verify_frame},
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::{CONCURRENT_BATCH_MAX, join_boxed_concurrent},
};

pub(crate) const OBJ_GC_PREFIX: &str = "sys/pool/gc/";
const GC_MAGIC: [u8; 4] = *b"PGCI";
const GC_VERSION: u16 = 1;

/// Counters summarizing one [`PoolCluster::run_gc_pass`] sweep over `sys/pool/gc/`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcPassStats {
  /// Number of persisted GC intents inspected from `sys/pool/gc/`.
  pub scanned: usize,
  /// Number of eligible GC intents completely reclaimed and removed from `sys/pool/gc/`.
  pub reclaimed_intents: usize,
  /// Number of shard objects confirmed deleted or already absent across drives.
  pub deleted_shards: usize,
  /// Number of intents skipped because their `not_before_ms` grace window has not elapsed.
  pub deferred_grace: usize,
  /// Number of intents retained for retry because one or more drives failed or were offline.
  pub retry_later: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
struct GcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  not_before_ms: u64,
  key: String,
}

impl GcIntent {
  fn encode(&self) -> Vec<u8> {
    let payload = icode::encode(self);
    let mut out = Vec::with_capacity(6 + payload.len() + 4);
    out.extend_from_slice(&GC_MAGIC);
    out.extend_from_slice(&GC_VERSION.to_le_bytes());
    out.extend_from_slice(&payload);
    finish_frame(out)
  }

  fn decode(raw: &[u8]) -> PoolResult<Self> {
    let body = verify_frame(raw, GC_MAGIC, GC_VERSION)?;
    icode::decode(body).map_err(|_| {
      PoolErr::Obj(ObjErr::Corrupt {
        expected: u32::from(GC_VERSION),
        actual: 0,
      })
    })
  }
}

fn now_epoch_ms() -> u64 {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => u64::try_from(dur.as_millis()).unwrap_or(u64::MAX),
    Err(_) => 0,
  }
}

pub(crate) struct GcIntentReq<'a> {
  pub(crate) pool_id: PoolId,
  pub(crate) set_id: SetId,
  pub(crate) version: u64,
  pub(crate) chunk_cnt: u32,
  pub(crate) key: &'a ObjKey,
  pub(crate) defer_grace: bool,
}

type SetDriveBatch<B> = (Vec<(usize, B)>, bool);

fn gc_intent_key(not_before_ms: u64, version: u64, key: &ObjKey) -> PoolResult<ObjKey> {
  Ok(ObjKey::parse(&format!(
    "{OBJ_GC_PREFIX}{not_before_ms:016x}/{version:016x}/{}",
    key.as_str()
  ))?)
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn enqueue_gc_intent(&self, req: GcIntentReq<'_>) -> PoolResult<()> {
    let GcIntentReq {
      pool_id,
      set_id,
      version,
      chunk_cnt,
      key,
      defer_grace,
    } = req;
    if chunk_cnt == 0 {
      return Ok(());
    }
    let (meta, grace) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.cfg.gc_grace)
    };
    let grace_ms = if defer_grace {
      u64::try_from(grace.as_millis()).unwrap_or(u64::MAX)
    } else {
      0
    };
    let not_before_ms = if defer_grace && grace_ms > 0 {
      now_epoch_ms().saturating_add(grace_ms)
    } else {
      0
    };
    let intent = GcIntent {
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
      chunk_cnt,
      not_before_ms,
      key: key.as_str().to_owned(),
    };
    let gkey = gc_intent_key(not_before_ms, version, key)?;
    let encoded = intent.encode();
    let _ = meta
      .put(
        &gkey,
        &encoded,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    Ok(())
  }

  /// Reclaims eligible obsolete EC shard intents up to `limit` using wall-clock time.
  pub async fn run_gc_pass(&self, limit: usize) -> PoolResult<GcPassStats> {
    self.run_gc_pass_at(now_epoch_ms(), limit).await
  }

  /// Reclaims eligible obsolete EC shard intents whose `not_before_ms <= now_ms`, up to `limit`.
  pub async fn run_gc_pass_at(&self, now_ms: u64, limit: usize) -> PoolResult<GcPassStats> {
    let mut stats = GcPassStats::default();
    if limit == 0 {
      return Ok(stats);
    }
    let meta = self.state.borrow().meta_store.clone();
    let mut cursor = None;

    while stats.scanned < limit {
      let remaining = limit - stats.scanned;
      let page = meta
        .list_page(&ListPageReq {
          prefix: OBJ_GC_PREFIX.into(),
          start_after: cursor,
          limit: remaining.min(256),
        })
        .await?;
      if page.item_li.is_empty() {
        break;
      }

      let mut hit_future_grace = false;
      for meta_item in page.item_li {
        if stats.scanned >= limit {
          break;
        }
        let obj = match meta.get(&meta_item.key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => continue,
          Err(err) => return Err(err.into()),
        };
        let intent = GcIntent::decode(&obj.data)?;
        stats.scanned += 1;

        if intent.not_before_ms > now_ms {
          stats.deferred_grace += 1;
          hit_future_grace = true;
          break;
        }

        if intent.chunk_cnt == 0 {
          let _ = meta
            .delete_if_version(&meta_item.key, obj.meta.version)
            .await?;
          stats.reclaimed_intents += 1;
          continue;
        }

        let logical_key = ObjKey::parse(&intent.key)?;
        let chunk_cnt = usize::try_from(intent.chunk_cnt)
          .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("gc chunk_cnt overflow".into())))?;

        let set_drives: Option<SetDriveBatch<B>> = {
          let st = self.state.borrow();
          st.pool_idx_map
            .get(&PoolId(intent.pool_id))
            .and_then(|&pidx| {
              let pool = &st.pool_li[pidx];
              pool.set_idx_map.get(&SetId(intent.set_id)).map(|&sidx| {
                let set = &pool.set_li[sidx];
                let mut all_online = true;
                let mut online = Vec::with_capacity(set.drive_li.len());
                for (shard_idx, drv) in set.drive_li.iter().enumerate() {
                  if drv.online {
                    online.push((shard_idx, drv.store.clone()));
                  } else {
                    all_online = false;
                  }
                }
                (online, all_online)
              })
            })
        };

        let Some((online_drives, mut all_ok)) = set_drives else {
          stats.retry_later += 1;
          continue;
        };

        let mut delete_jobs = Vec::with_capacity(chunk_cnt.saturating_mul(online_drives.len()));
        for chunk_idx in 0..chunk_cnt {
          for &(shard_idx, ref drv) in &online_drives {
            let shard_key = make_chunk_shard_key(
              PoolId(intent.pool_id),
              SetId(intent.set_id),
              intent.version,
              chunk_idx,
              &logical_key,
              shard_idx,
            )?;
            delete_jobs.push((drv.clone(), shard_key));
          }
        }

        for wave in delete_jobs.chunks(CONCURRENT_BATCH_MAX) {
          let results = join_boxed_concurrent(
            wave
              .iter()
              .map(|(drv, shard_key)| async move { drv.delete(shard_key).await }),
          )
          .await;
          for res in results {
            match res {
              Ok(removed) => {
                if removed {
                  stats.deleted_shards += 1;
                }
              }
              Err(ObjErr::NotFound) => {}
              Err(_) => all_ok = false,
            }
          }
        }

        if all_ok {
          let _ = meta
            .delete_if_version(&meta_item.key, obj.meta.version)
            .await?;
          stats.reclaimed_intents += 1;
        } else {
          stats.retry_later += 1;
        }
      }

      if hit_future_grace || !page.truncated || page.next_cursor.is_none() {
        break;
      }
      cursor = page.next_cursor;
    }

    Ok(stats)
  }
}
