//! Bounded-chunk streaming L0 SST construction and `ObjStreamStore::put_stream` upload.

use core::{cmp::Ordering, time::Duration};
use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use anydb_kv_format::{CompressionKind, EntryKind, FilterKeyDomain, SstMeta, SstStreamBuilder};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, CodecKind, ObjErr, ObjResult, ObjStore, ObjStreamStore,
  PutCond, PutMatch, StreamPutInit,
};
use hio_exec::{sleep, try_now_ns};
use loser_tree::LoserTree;

use crate::{
  config::{LsmCfg, TierStatSnapshot},
  error::{LsmErr, LsmResult},
  keys::{map_obj_err, parse_key, sst_key_str},
  memtable::MemRangeIter,
  replay::MemTable,
  retrying_obj::is_retryable_obj_err,
};

type MemKvEntry<'a> = (&'a [u8], Option<&'a [u8]>);
type MemInitItem<'a> = Option<MemKvEntry<'a>>;
type MemSliceCmp = for<'a> fn(&MemKvEntry<'a>, &MemKvEntry<'a>) -> Ordering;

fn cmp_mem_full(a: &MemKvEntry<'_>, b: &MemKvEntry<'_>) -> Ordering {
  a.0.cmp(b.0)
}

fn cmp_mem_prefix(a: &MemKvEntry<'_>, b: &MemKvEntry<'_>) -> Ordering {
  FilterKeyDomain::UserKeyPrefix.cmp_keys(a.0, b.0)
}

type MemTree<'a> = LoserTree<MemKvEntry<'a>, MemSliceCmp>;

struct SstChunkQueue {
  chunk_byte: usize,
  pending: VecDeque<Vec<u8>>,
  head_off: usize,
  pending_bytes: usize,
  total_bytes: u64,
  hasher: ChecksumHasher,
}

impl SstChunkQueue {
  fn new(chunk_byte: usize, alg: ChecksumAlg) -> Self {
    Self {
      chunk_byte: chunk_byte.max(1),
      pending: VecDeque::new(),
      head_off: 0,
      pending_bytes: 0,
      total_bytes: 0,
      hasher: ChecksumHasher::new(alg),
    }
  }

  fn push_piece(&mut self, piece: Vec<u8>) {
    if piece.is_empty() {
      return;
    }
    self.pending_bytes = self.pending_bytes.saturating_add(piece.len());
    self.pending.push_back(piece);
  }

  fn pop_chunk(&mut self) -> Option<Vec<u8>> {
    if self.pending_bytes == 0 {
      return None;
    }
    if self.head_off == 0
      && let Some(front) = self.pending.front()
      && front.len() <= self.chunk_byte
      && (self.pending.len() == 1 || front.len() == self.chunk_byte)
    {
      let chunk = self.pending.pop_front()?;
      self.pending_bytes = self.pending_bytes.saturating_sub(chunk.len());
      self.total_bytes = self.total_bytes.saturating_add(chunk.len() as u64);
      self.hasher.update(&chunk);
      return Some(chunk);
    }
    let out_len = self.pending_bytes.min(self.chunk_byte);
    let mut out = Vec::with_capacity(out_len);
    while out.len() < out_len {
      let Some(front) = self.pending.front() else {
        break;
      };
      let avail = front.len() - self.head_off;
      let take = avail.min(out_len - out.len());
      out.extend_from_slice(&front[self.head_off..self.head_off + take]);
      self.head_off += take;
      self.pending_bytes = self.pending_bytes.saturating_sub(take);
      if self.head_off >= front.len() {
        let _ = self.pending.pop_front();
        self.head_off = 0;
      }
    }
    self.total_bytes = self.total_bytes.saturating_add(out.len() as u64);
    self.hasher.update(&out);
    Some(out)
  }
}

enum MemFeedSrc<'a> {
  Single(MemRangeIter<'a>),
  Multi {
    iters: Vec<MemRangeIter<'a>>,
    tree: MemTree<'a>,
    last_key: Option<&'a [u8]>,
  },
}

struct SstDoneMeta {
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
  tombstone_cnt: u64,
}

struct MemSstFeeder<'a> {
  src: MemFeedSrc<'a>,
  builder: Option<SstStreamBuilder>,
  chunks: SstChunkQueue,
  tombstone_cnt: u64,
  done_meta: Option<SstDoneMeta>,
}

impl<'a> MemSstFeeder<'a> {
  fn new(
    cfg: &LsmCfg,
    layers: &'a [Rc<MemTable>],
    chunk_byte: usize,
    alg: ChecksumAlg,
  ) -> LsmResult<Self> {
    let domain = cfg.filter_key_domain;
    let mut builder = SstStreamBuilder::new(cfg.block_size_byte)
      .with_level(0)?
      .with_key_domain(domain);
    if let Some(codec) = cfg.l0_compression {
      builder = builder.with_compression(codec);
    }
    let src = if layers.len() == 1 {
      MemFeedSrc::Single(layers[0].iter())
    } else {
      let mut iters: Vec<MemRangeIter<'_>> = Vec::with_capacity(layers.len());
      let mut init_items: Vec<MemInitItem<'_>> = Vec::with_capacity(layers.len());
      for layer in layers.iter().rev() {
        let mut it = layer.iter();
        init_items.push(it.next());
        iters.push(it);
      }
      let cmp_fn: MemSliceCmp = match domain {
        FilterKeyDomain::FullKey => cmp_mem_full as MemSliceCmp,
        FilterKeyDomain::UserKeyPrefix => cmp_mem_prefix as MemSliceCmp,
      };
      MemFeedSrc::Multi {
        iters,
        tree: LoserTree::new(init_items, cmp_fn),
        last_key: None,
      }
    };
    Ok(Self {
      src,
      builder: Some(builder),
      chunks: SstChunkQueue::new(chunk_byte, alg),
      tombstone_cnt: 0,
      done_meta: None,
    })
  }

  fn next_kv(&mut self) -> Option<MemKvEntry<'a>> {
    match &mut self.src {
      MemFeedSrc::Single(it) => it.next(),
      MemFeedSrc::Multi {
        iters,
        tree,
        last_key,
      } => {
        while let Some((_, (top_key, top_val))) = {
          let next_item = tree.peek_winner().and_then(|(idx, _)| iters[idx].next());
          tree.replace_winner(next_item)
        } {
          if *last_key == Some(top_key) {
            continue;
          }
          *last_key = Some(top_key);
          return Some((top_key, top_val));
        }
        None
      }
    }
  }

  fn next_chunk(&mut self) -> ObjResult<Option<Vec<u8>>> {
    while self.chunks.pending_bytes < self.chunks.chunk_byte {
      if self.builder.is_none() {
        break;
      }
      if let Some((k, v)) = self.next_kv() {
        let Some(builder) = self.builder.as_mut() else {
          break;
        };
        let block_opt = match v {
          Some(bytes) => builder.push(k, EntryKind::Put, bytes),
          None => {
            self.tombstone_cnt = self.tombstone_cnt.saturating_add(1);
            builder.push(k, EntryKind::Delete, &[])
          }
        }
        .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
        if let Some(block) = block_opt {
          self.chunks.push_piece(block);
        }
      } else if let Some(finished_builder) = self.builder.take() {
        let tail = finished_builder
          .finish()
          .map_err(|e| ObjErr::Backend(e.to_string().into()))?;
        if let Some(last_block) = tail.last_block {
          self.chunks.push_piece(last_block);
        }
        for part in tail.index_partitions {
          self.chunks.push_piece(part);
        }
        self.chunks.push_piece(tail.filter_bytes);
        self.chunks.push_piece(tail.index_bytes);
        self.chunks.push_piece(tail.footer_bytes.to_vec());
        self.done_meta = Some(SstDoneMeta {
          min_key: tail.min_key,
          max_key: tail.max_key,
          entry_cnt: tail.entry_cnt,
          tombstone_cnt: self.tombstone_cnt,
        });
      }
    }
    Ok(self.chunks.pop_chunk())
  }

  fn drain_checksum(mut self) -> ObjResult<(u64, Checksum, SstDoneMeta)> {
    while self.next_chunk()?.is_some() {}
    let sum = self.chunks.hasher.finalize();
    let meta = self
      .done_meta
      .take()
      .ok_or_else(|| ObjErr::Backend(Box::from("empty SST stream missing metadata")))?;
    Ok((self.chunks.total_bytes, sum, meta))
  }
}

pub(crate) async fn write_sst_once<O: ObjStore + ObjStreamStore>(
  obj: &O,
  cfg: &LsmCfg,
  tier_stats: &RefCell<TierStatSnapshot>,
  gen_id: u64,
  layers: &[Rc<MemTable>],
) -> LsmResult<SstMeta> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let t0 = try_now_ns().unwrap_or(0);
  let obj_key_str = sst_key_str(shard_id, gen_id);
  let obj_key = parse_key(&obj_key_str)?;
  let max_attempts = 5_u32;
  let mut final_meta: Option<(SstDoneMeta, u64)> = None;

  for attempt in 0..max_attempts {
    let init = StreamPutInit::new(
      obj_key.clone(),
      PutCond::fence(&*cfg.scope, epoch)
        .with_match(PutMatch::IfAbsent)
        .with_codec(CodecKind::Raw),
    );
    let feeder = MemSstFeeder::new(cfg, layers, init.chunk_byte, init.checksum_alg)?;
    let feeder_cell = RefCell::new(Some(feeder));
    let res = obj
      .put_stream(init, || async {
        let mut f = feeder_cell
          .borrow_mut()
          .take()
          .ok_or_else(|| ObjErr::Backend(Box::from("SST stream feeder unavailable")))?;
        let chunk_res = f.next_chunk();
        let _ = feeder_cell.borrow_mut().replace(f);
        chunk_res
      })
      .await;
    match res {
      Ok(_) => {
        let f = feeder_cell
          .into_inner()
          .ok_or_else(|| LsmErr::Obj(Box::from("missing finished SST feeder")))?;
        let (size, _, done) = f.drain_checksum().map_err(map_obj_err)?;
        final_meta = Some((done, size));
        break;
      }
      Err(ObjErr::AlreadyExists) => {
        let f = feeder_cell
          .into_inner()
          .ok_or_else(|| LsmErr::Obj(Box::from("missing SST feeder on AlreadyExists")))?;
        let (total_bytes, sum, done) = f.drain_checksum().map_err(map_obj_err)?;
        let existing = obj.head(&obj_key).await.map_err(map_obj_err)?;
        if existing.epoch > epoch {
          return Err(LsmErr::Fenced {
            expected: existing.epoch,
            actual: epoch,
          });
        }
        if existing.epoch == epoch && existing.size_byte == total_bytes && existing.checksum == sum
        {
          final_meta = Some((done, total_bytes));
          break;
        }
        return Err(LsmErr::ManifestConflict { version: gen_id });
      }
      Err(err) if is_retryable_obj_err(&err) && attempt + 1 < max_attempts => {
        let wait_ms = (2_u64 << attempt.min(6)).min(128);
        sleep(Duration::from_millis(wait_ms)).await;
      }
      Err(err) => return Err(map_obj_err(err)),
    }
  }

  let Some((done, size)) = final_meta else {
    return Err(LsmErr::Obj(Box::from(
      "exhausted SST stream upload retries",
    )));
  };
  let elapsed_ns = try_now_ns().unwrap_or(t0).saturating_sub(t0);
  {
    let mut ts = tier_stats.borrow_mut();
    match cfg.l0_compression {
      Some(CompressionKind::Raw) => ts.off_write.record(size, elapsed_ns),
      Some(CompressionKind::Mzstd) => ts.cold_write.record(size, elapsed_ns),
      _ => ts.hot_write.record(size, elapsed_ns),
    }
  }

  let mut meta = SstMeta::new(gen_id, 0, done.min_key, done.max_key, size, done.entry_cnt);
  meta.tombstone_cnt = done.tombstone_cnt;
  Ok(meta)
}
