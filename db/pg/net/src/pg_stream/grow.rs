//! Progressive receive-buffer growth shared by the frame channel.

use anydb_net::RecvBuf;
use hio::buf::{BufPool, SizeClass};

use super::{KEEP_CHUNK_CNT, StreamCfg};

/// Class of a fresh receive or write block.
const INITIAL_BLOCK: SizeClass = SizeClass::K4;

pub(super) fn reserve_recv(
  rbuf: &mut Option<RecvBuf>,
  pool: &BufPool,
  cfg: StreamCfg,
  rpos: &mut usize,
  want: usize,
) {
  let Some(mut buf) = rbuf.take() else {
    let target = want.min(cfg.read_chunk).max(initial_size(cfg));
    *rbuf = Some(RecvBuf::alloc(pool, target));
    return;
  };
  let len = buf.len();
  if *rpos == len {
    buf.clear();
    *rpos = 0;
    if buf.cap() > cfg.read_chunk.saturating_mul(KEEP_CHUNK_CNT) {
      // Shrink directly to one read chunk instead of borrowing a small block
      // and immediately replacing it, while still growing an untrusted wire
      // length gradually.
      let target = want.min(cfg.read_chunk).max(initial_size(cfg));
      *rbuf = Some(RecvBuf::alloc(pool, target));
      return;
    }
  } else if *rpos > 0 && buf.cap() - len < want {
    buf.compact(*rpos);
    *rpos = 0;
  }
  let len = buf.len();
  let spare = buf.cap() - len;
  if spare >= want {
    *rbuf = Some(buf);
    return;
  }
  let grow = (want - spare).min(buf.cap().max(cfg.read_chunk));
  let target = len + spare + grow;
  let mut next = RecvBuf::alloc(pool, target);
  next.push(&buf.as_slice()[..len]);
  *rbuf = Some(next);
}

/// Reclaims consumed bytes and guarantees `cap - len >= need` afterwards.
pub(super) fn reserve_exact_recv(
  rbuf: &mut Option<RecvBuf>,
  pool: &BufPool,
  cfg: StreamCfg,
  rpos: &mut usize,
  need: usize,
) {
  let Some(mut buf) = rbuf.take() else {
    *rbuf = Some(RecvBuf::alloc(pool, need.max(initial_size(cfg))));
    return;
  };
  let len = buf.len();
  if *rpos == len {
    buf.clear();
    *rpos = 0;
  } else if *rpos > 0 {
    buf.compact(*rpos);
    *rpos = 0;
  }
  let len = buf.len();
  let spare = buf.cap() - len;
  if spare >= need {
    *rbuf = Some(buf);
    return;
  }
  let target = len.saturating_add(need).max(initial_size(cfg));
  let mut next = RecvBuf::alloc(pool, target);
  next.push(&buf.as_slice()[..len]);
  *rbuf = Some(next);
}

/// Grows `buf` so its spare capacity holds `need` more bytes.
///
/// A batch that keeps growing doubles the block, which keeps `push_frame`
/// amortized `O(1)` instead of copying the whole prefix on every append.
pub(super) fn grow_segment(buf: &mut RecvBuf, pool: &BufPool, cfg: StreamCfg, need: usize) {
  let len = buf.len();
  if buf.cap().saturating_sub(len) >= need {
    return;
  }
  let target = len
    .saturating_add(need)
    .max(buf.cap().saturating_mul(2))
    .max(initial_size(cfg));
  let mut next = RecvBuf::alloc(pool, target);
  next.push(&buf.as_slice()[..len]);
  *buf = next;
}

/// Size of the first pooled block.
///
/// `cfg` is already normalized, so `read_chunk` is at least one byte.
#[inline]
pub(super) fn initial_size(cfg: StreamCfg) -> usize {
  let class = INITIAL_BLOCK.block_size();
  if cfg.read_chunk < class {
    cfg.read_chunk
  } else {
    class
  }
}
