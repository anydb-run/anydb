//! Bounded-memory streaming EC pack writer (`ObjStreamStore::put_stream`) and CAS commit.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  hash::Hasher,
  mem,
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, DEFAULT_CHUNK_BYTE, ObjErr, ObjKey, ObjMeta,
  ObjStore, ObjStreamStore, PutCond, StreamPutInit,
};
use crc32c_simd::{Crc32cHasher, crc32c};
use hio_sync::Notify;
use ihash::IHasher;

use super::{
  CasCommitInput, ChunkWriteReq, LocalShardPool, PreparedCasWrite,
  codec::shard_len_within_small_limit,
  stripe_queue::{
    QueueDispatcher, ShardQueue, ShardRxGuard, StripeStreamEncoder, abort_all_queues,
    recv_shard_chunk,
  },
  tail::{TailHandoffReq, settle_write_quorum_outcome},
};
use crate::{
  catalog::make_chunk_shard_key,
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::{WriteQuorumCfg, join_writes_quorum_with_tail},
  types::{ChunkMeta, verify_confirmed_fault_domain_budget},
};

pub(crate) const COMPACT_UNARY_INLINE_CAP: usize = DEFAULT_CHUNK_BYTE;

type SharedShardQueue = Rc<RefCell<ShardQueue>>;
type SharedShardQueues = Rc<RefCell<Vec<Option<SharedShardQueue>>>>;

struct StreamDriveJob<B> {
  shard_idx: usize,
  endpoint: Box<str>,
  drive: B,
  shard_key: ObjKey,
  queue: SharedShardQueue,
}

enum PackStartPayload<B> {
  Unary(Vec<u8>),
  Stream(Vec<StreamDriveJob<B>>),
}

enum SinkMode {
  Buffering {
    buf: Vec<u8>,
    unary_cap: usize,
  },
  Streaming {
    encoder: StripeStreamEncoder,
    disp: QueueDispatcher,
  },
  Uninit,
}

/// Bounded-memory byte sink encoding pack bytes into EC stripes and drive streams.
pub(crate) struct PackByteSink<B> {
  key: ObjKey,
  prep: Rc<PreparedCasWrite<B>>,
  shard_pool: LocalShardPool,
  tail_window: Duration,
  mode: SinkMode,
  total_len: u64,
  checksum_hasher: ChecksumHasher,
  crc32c_hasher: Crc32cHasher,
  digest_hasher: IHasher,
  start_slot: Rc<RefCell<Option<PackStartPayload<B>>>>,
  start_notify: Rc<Notify>,
  started_flag: Rc<Cell<bool>>,
  queues_abort_ref: SharedShardQueues,
}

impl<B> Drop for PackByteSink<B> {
  fn drop(&mut self) {
    if !matches!(self.mode, SinkMode::Uninit) {
      let queues = self.queues_abort_ref.borrow();
      abort_all_queues(&queues);
    }
  }
}

impl<B: Clone> PackByteSink<B> {
  fn spill_to_stream(&mut self) -> PoolResult<()> {
    let mut queues = vec![None; self.prep.drive_li.len()];
    let space = Rc::new(Notify::new());
    let mut jobs = Vec::with_capacity(self.prep.drive_li.len());
    for (shard_idx, (ep, drive_opt)) in self.prep.drive_li.iter().enumerate() {
      let Some(drive) = drive_opt.as_ref() else {
        continue;
      };
      let shard_key = make_chunk_shard_key(
        self.prep.target.pool_id,
        self.prep.target.set_id,
        self.prep.new_ver,
        0,
        &self.key,
        shard_idx,
      )?;
      let queue = Rc::new(RefCell::new(ShardQueue::new(
        Rc::clone(&space),
        self.shard_pool.clone(),
      )));
      queues[shard_idx] = Some(Rc::clone(&queue));
      jobs.push(StreamDriveJob {
        shard_idx,
        endpoint: ep.clone(),
        drive: drive.clone(),
        shard_key,
        queue,
      });
    }
    *self.queues_abort_ref.borrow_mut() = queues.clone();
    *self.start_slot.borrow_mut() = Some(PackStartPayload::Stream(jobs));
    self.started_flag.set(true);
    self.start_notify.notify_one();

    let encoder = StripeStreamEncoder::new(
      &self.prep.target.codec,
      self.prep.drive_li.len(),
      self.shard_pool.clone(),
    );
    let disp = QueueDispatcher::new(
      self.prep.target.codec.clone(),
      self.prep.durability.clone(),
      queues,
      space,
      self.tail_window,
    );
    self.mode = SinkMode::Streaming { encoder, disp };
    Ok(())
  }

  pub(crate) async fn write_all(&mut self, data: &[u8]) -> PoolResult<()> {
    if data.is_empty() {
      return Ok(());
    }
    let next_total = self.total_len.checked_add(data.len() as u64).ok_or({
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: usize::MAX,
      })
    })?;
    if next_total > u64::from(u32::MAX) {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: next_total as usize,
      }));
    }
    self.total_len = next_total;
    self.checksum_hasher.update(data);
    self.crc32c_hasher.update(data);
    self.digest_hasher.write(data);

    let mode = mem::replace(&mut self.mode, SinkMode::Uninit);
    match mode {
      SinkMode::Buffering { mut buf, unary_cap } => {
        if buf.len().saturating_add(data.len()) <= unary_cap {
          buf.extend_from_slice(data);
          self.mode = SinkMode::Buffering { buf, unary_cap };
          return Ok(());
        }
        self.spill_to_stream()?;
        if let SinkMode::Streaming {
          ref mut encoder,
          ref mut disp,
        } = self.mode
        {
          if !buf.is_empty() {
            encoder.push_bytes(&buf, disp).await?;
          }
          drop(buf);
          encoder.push_bytes(data, disp).await?;
        }
        Ok(())
      }
      SinkMode::Streaming {
        mut encoder,
        mut disp,
      } => {
        let res = encoder.push_bytes(data, &mut disp).await;
        self.mode = SinkMode::Streaming { encoder, disp };
        res
      }
      SinkMode::Uninit => Ok(()),
    }
  }

  async fn finish(mut self) -> PoolResult<(u64, Checksum, u32, [u8; 16], bool)> {
    let digest = self.checksum_hasher.clone().finalize();
    let stored_crc32c = self.crc32c_hasher.clone().finalize();
    let content_digest = self.digest_hasher.finish_u128().to_le_bytes();
    let orig_len = self.total_len;

    let mode = mem::replace(&mut self.mode, SinkMode::Uninit);
    match mode {
      SinkMode::Buffering { buf, .. } => {
        if shard_len_within_small_limit(&self.prep.target.codec, buf.len()) {
          *self.start_slot.borrow_mut() = Some(PackStartPayload::Unary(buf));
          self.started_flag.set(true);
          self.start_notify.notify_one();
          return Ok((orig_len, digest, stored_crc32c, content_digest, false));
        }
        self.spill_to_stream()?;
        let SinkMode::Streaming {
          mut encoder,
          mut disp,
        } = mem::replace(&mut self.mode, SinkMode::Uninit)
        else {
          return Ok((orig_len, digest, stored_crc32c, content_digest, false));
        };
        if !buf.is_empty() {
          encoder.push_bytes(&buf, &mut disp).await?;
        }
        drop(buf);
        encoder.finish(&mut disp).await?;
        Ok((
          orig_len,
          digest,
          stored_crc32c,
          content_digest,
          disp.any_lag_shed,
        ))
      }
      SinkMode::Streaming { encoder, mut disp } => {
        encoder.finish(&mut disp).await?;
        Ok((
          orig_len,
          digest,
          stored_crc32c,
          content_digest,
          disp.any_lag_shed,
        ))
      }
      SinkMode::Uninit => Ok((orig_len, digest, stored_crc32c, content_digest, false)),
    }
  }
}

impl<B: ObjStore + ObjStreamStore + Clone + 'static, M: ObjStore + Clone + 'static>
  PoolCluster<B, M>
{
  /// Drives a bounded streaming pack write (`chunk_idx = 0`) concurrently with `feed`,
  /// committing the CAS catalog entry upon quorum confirmation.
  pub(crate) async fn run_packed_stream_commit<F, Fut, T>(
    &self,
    key: &ObjKey,
    mut cond: PutCond,
    unary_cap: usize,
    feed: F,
  ) -> PoolResult<(ObjMeta, T)>
  where
    F: FnOnce(PackByteSink<B>) -> Fut,
    Fut: Future<Output = PoolResult<(PackByteSink<B>, u64, T)>>,
  {
    cond.codec = CodecKind::Raw;
    let prep = self.prepare_cas_write(key, &cond, None).await?;
    self
      .run_packed_stream_commit_prepared(key, cond, prep, unary_cap, feed)
      .await
  }

  /// Same as [`Self::run_packed_stream_commit`], reusing an already-prepared CAS write.
  pub(crate) async fn run_packed_stream_commit_prepared<F, Fut, T>(
    &self,
    key: &ObjKey,
    mut cond: PutCond,
    prep: PreparedCasWrite<B>,
    unary_cap: usize,
    feed: F,
  ) -> PoolResult<(ObjMeta, T)>
  where
    F: FnOnce(PackByteSink<B>) -> Fut,
    Fut: Future<Output = PoolResult<(PackByteSink<B>, u64, T)>>,
  {
    cond.codec = CodecKind::Raw;
    let alg = self.state.borrow().cfg.checksum_alg;
    let shard_pool = self.state.borrow().shard_pool.clone();
    let tail_window = self.adaptive_write_tail_window(&prep.drive_li);
    let prep = Rc::new(prep);
    let start_slot: Rc<RefCell<Option<PackStartPayload<B>>>> = Rc::new(RefCell::new(None));
    let start_notify = Rc::new(Notify::new());
    let started_flag = Rc::new(Cell::new(false));
    let queues_abort_ref: SharedShardQueues = Rc::new(RefCell::new(Vec::new()));

    let sink = PackByteSink {
      key: key.clone(),
      prep: Rc::clone(&prep),
      shard_pool,
      tail_window,
      mode: SinkMode::Buffering {
        buf: Vec::with_capacity(unary_cap.min(DEFAULT_CHUNK_BYTE)),
        unary_cap,
      },
      total_len: 0,
      checksum_hasher: ChecksumHasher::new(alg),
      crc32c_hasher: Crc32cHasher::new(),
      digest_hasher: IHasher::new(),
      start_slot: Rc::clone(&start_slot),
      start_notify: Rc::clone(&start_notify),
      started_flag: Rc::clone(&started_flag),
      queues_abort_ref: Rc::clone(&queues_abort_ref),
    };

    let mut gc_guard =
      self.new_unpublished_guard(key, prep.target.pool_id, prep.target.set_id, prep.new_ver);
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));
    let cond_ref = &cond;
    let prep_ref = prep.as_ref();
    let runner = async {
      start_notify.notified().await;
      let Some(payload) = start_slot.borrow_mut().take() else {
        return Err((
          PoolErr::Obj(ObjErr::Backend("missing pack stream payload".into())),
          false,
        ));
      };
      match payload {
        PackStartPayload::Unary(buf) => {
          gc_guard.record_chunk(1);
          let pre_crc = (alg == ChecksumAlg::Crc32c).then(|| crc32c(&buf));
          let out = self
            .write_chunk_shards(
              key,
              prep_ref,
              ChunkWriteReq {
                chunk_idx: 0,
                raw_chunk: &buf,
                cond: cond_ref,
                precomputed_crc32c: pre_crc,
              },
            )
            .await?;
          Ok((out.all_written, out.abandoned_inflight))
        }
        PackStartPayload::Stream(jobs) => {
          gc_guard.record_chunk(1);
          let shard_cond = PutCond::if_absent()
            .with_codec(CodecKind::Raw)
            .with_high_entropy_hint(cond_ref.high_entropy_hint)
            .with_stream_class(cond_ref.stream_class);
          let attempted_all = jobs.len() == prep_ref.drive_li.len();
          let profile = prep_ref.target.codec.profile();
          let saw_cancelled = Rc::new(Cell::new(false));
          let outcome = join_writes_quorum_with_tail(
            WriteQuorumCfg {
              needed: prep_ref.durability.needed,
              tail_window,
            },
            jobs.iter().map(|job| {
              let drive = job.drive.clone();
              let skey = job.shard_key.clone();
              let sc = shard_cond.clone();
              let queue = Rc::clone(&job.queue);
              let saw_cancelled = Rc::clone(&saw_cancelled);
              (job.shard_idx, job.endpoint.as_ref(), async move {
                let _guard = ShardRxGuard(Rc::clone(&queue));
                let init = StreamPutInit::new(skey, sc);
                let res = drive
                  .put_stream(init, move || recv_shard_chunk(Rc::clone(&queue)))
                  .await;
                if matches!(res, Err(ObjErr::Cancelled)) {
                  saw_cancelled.set(true);
                }
                res
              })
            }),
            |slots| {
              verify_confirmed_fault_domain_budget(
                profile,
                &prep_ref.durability.domain_li,
                slots,
                prep_ref.durability.fault_budget,
                prep_ref.durability.meta_fault_tolerance,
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
            &prep_ref.durability,
            attempted_all,
            saw_cancelled.get(),
          )?;
          if settled.tail_writes.is_empty() {
            Ok((settled.sync_ok, settled.sync_abandoned))
          } else {
            let handed_off = self.handoff_write_tails(
              TailHandoffReq {
                key: key.clone(),
                pool_id: prep_ref.target.pool_id,
                set_id: prep_ref.target.set_id,
                version: prep_ref.new_ver,
                tail_cancel: Rc::clone(&prep_ref.tail_cancel),
              },
              settled.tail_writes,
            );
            if handed_off {
              Ok((settled.sync_ok, true))
            } else {
              Ok((false, true))
            }
          }
        }
      }
    };

    let mut prod_out = None;
    let mut run_out = None;
    let coord_res = {
      let mut produce_fut = pin!(async {
        let (sink, needle_bytes, user_out) = feed(sink).await?;
        let (orig_len, digest, stored_crc32c, content_digest, any_lag_shed) = sink.finish().await?;
        Ok::<_, PoolErr>((
          needle_bytes,
          user_out,
          orig_len,
          digest,
          stored_crc32c,
          content_digest,
          any_lag_shed,
        ))
      });
      let mut runner_fut = pin!(runner);
      poll_fn(|cx| {
        if prod_out.is_none()
          && let Poll::Ready(res) = produce_fut.as_mut().poll(cx)
        {
          match res {
            Ok(v) => prod_out = Some(v),
            Err(err) => {
              abort_all_queues(&queues_abort_ref.borrow());
              return Poll::Ready(Err((err, started_flag.get())));
            }
          }
        }
        if run_out.is_none()
          && let Poll::Ready(res) = runner_fut.as_mut().poll(cx)
        {
          match res {
            Ok(v) => run_out = Some(v),
            Err((err, abandoned)) => return Poll::Ready(Err((err, abandoned))),
          }
        }
        if prod_out.is_some() && run_out.is_some() {
          return Poll::Ready(Ok(()));
        }
        Poll::Pending
      })
      .await
    };

    if let Err((err, abandoned)) = coord_res {
      if started_flag.get() {
        gc_guard.record_chunk(1);
        return Err(
          self
            .settle_unpublished_guard(&mut gc_guard, abandoned, err)
            .await,
        );
      }
      return Err(err);
    }

    let (
      Some((needle_bytes, user_out, orig_len, digest, stored_crc32c, content_digest, any_lag_shed)),
      Some((all_written, abandoned_inflight)),
    ) = (prod_out, run_out)
    else {
      return Err(PoolErr::Obj(ObjErr::Backend(
        "incomplete packed stream coordination".into(),
      )));
    };
    let prep_owned = Rc::try_unwrap(prep).map_err(|_| {
      PoolErr::Obj(ObjErr::Backend(
        "dangling pack write preparation reference".into(),
      ))
    })?;
    let raw_len = u32::try_from(orig_len).map_err(|_| {
      PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: orig_len as usize,
      })
    })?;
    let chunk_meta = ChunkMeta {
      raw_len,
      stored_len: raw_len,
      stored_crc32c,
      codec: CodecKind::Raw,
      high_entropy_hint: cond.high_entropy_hint,
      tier_id: 0,
      dict_id: 0,
    };
    let obj_high_entropy = cond.high_entropy_hint;
    let etag = u64::from_le_bytes([
      content_digest[0],
      content_digest[1],
      content_digest[2],
      content_digest[3],
      content_digest[4],
      content_digest[5],
      content_digest[6],
      content_digest[7],
    ]) ^ prep_owned.new_ver;
    let tail_cancel = Rc::clone(&prep_owned.tail_cancel);
    let meta = self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond,
          base: prep_owned.base,
          slot: prep_owned.slot,
          target: prep_owned.target,
          orig_len,
          etag,
          content_digest,
          checksum: digest,
          epoch: prep_owned.epoch,
          new_ver: prep_owned.new_ver,
          obj_codec: CodecKind::Raw,
          obj_high_entropy,
          chunks: vec![chunk_meta],
          pack_needle_bytes: Some(needle_bytes),
          inline_data: None,
          abandoned_inflight: abandoned_inflight || any_lag_shed,
        },
        gc_guard,
      )
      .await?;
    if !all_written || any_lag_shed || tail_cancel.has_failed() {
      self.enqueue_repair_durable_or_mem(key).await;
    }
    Ok((meta, user_out))
  }
}
