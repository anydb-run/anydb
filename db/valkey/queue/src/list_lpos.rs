//! `LPOS` scan helpers over inline, chunked and auto-id lists.

use anydb_base::cpu;
use anydb_kv::KvClient;
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;

use crate::{
  cfg::LIST_ENC_INLINE,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `LPOS`: positions of matching elements under `RANK`/`COUNT`/`MAXLEN`.
  pub async fn lpos(
    &self,
    key: &[u8],
    element: &[u8],
    rank: i64,
    count: Option<usize>,
    maxlen: usize,
  ) -> Result<Vec<usize>> {
    if rank == 0 {
      return Err(Error::BadOption);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let out = if meta.encoding_tag() == LIST_ENC_INLINE {
      let item_li = self.list_read_all(&mut ctx, &meta).await?;
      lpos_scan(&item_li, element, rank, count, maxlen)
    } else {
      self
        .lpos_paged(
          &mut ctx,
          &meta,
          LposArgs {
            element,
            rank,
            count,
            maxlen,
          },
        )
        .await?
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LPOS` over chunked or auto-id storage without materializing the list.
  ///
  /// Only one bounded page is resident at a time, and `MAXLEN` counts the
  /// elements actually visited rather than the whole list.
  async fn lpos_paged(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    args: LposArgs<'_>,
  ) -> Result<Vec<usize>> {
    const PAGE_LEN: usize = 256;
    let LposArgs {
      element,
      rank,
      count,
      maxlen,
    } = args;
    let len = self.list_len_view(ctx, meta).await?;
    if len == 0 {
      return Ok(Vec::new());
    }
    let all = count == Some(0);
    let want = match count {
      Some(0) => 1,
      Some(count) => count,
      None => 1,
    };
    let mut skip = match usize::try_from(rank.unsigned_abs()) {
      Ok(value) => value,
      Err(_) => usize::MAX,
    }
    .saturating_sub(1);
    let mut scanned = 0_usize;
    let mut out = Vec::new();
    if rank > 0 {
      let mut begin = 0_usize;
      while begin < len {
        cpu::checkpoint()?;
        if maxlen != 0 && scanned >= maxlen {
          break;
        }
        let end = begin.saturating_add(PAGE_LEN).min(len);
        let page = self.list_read_range(ctx, meta, begin, end).await?;
        for (offset, item) in page.iter().enumerate() {
          cpu::checkpoint()?;
          if maxlen != 0 && scanned >= maxlen {
            break;
          }
          scanned = scanned.saturating_add(1);
          if item.as_slice() != element {
            continue;
          }
          if skip > 0 {
            skip -= 1;
            continue;
          }
          out.push(begin.saturating_add(offset));
          if !all && out.len() >= want {
            return Ok(out);
          }
        }
        begin = end;
      }
    } else {
      let mut end = len;
      while end > 0 {
        cpu::checkpoint()?;
        if maxlen != 0 && scanned >= maxlen {
          break;
        }
        let begin = end.saturating_sub(PAGE_LEN);
        let page = self.list_read_range(ctx, meta, begin, end).await?;
        for offset in (0..page.len()).rev() {
          cpu::checkpoint()?;
          if maxlen != 0 && scanned >= maxlen {
            break;
          }
          scanned = scanned.saturating_add(1);
          if page[offset].as_slice() != element {
            continue;
          }
          if skip > 0 {
            skip -= 1;
            continue;
          }
          out.push(begin.saturating_add(offset));
          if !all && out.len() >= want {
            return Ok(out);
          }
        }
        end = begin;
      }
    }
    Ok(out)
  }
}

/// Options of one paged `LPOS` scan.
struct LposArgs<'a> {
  /// Element to match.
  element: &'a [u8],
  /// One-based rank; a negative value scans from the tail.
  rank: i64,
  /// Requested match count; `Some(0)` returns every match.
  count: Option<usize>,
  /// Maximum number of elements to visit; zero means unlimited.
  maxlen: usize,
}

fn lpos_scan(
  item_li: &[Vec<u8>],
  element: &[u8],
  rank: i64,
  count: Option<usize>,
  maxlen: usize,
) -> Vec<usize> {
  let all = count == Some(0);
  let want = match count {
    Some(0) => 1,
    Some(count) => count,
    None => 1,
  };
  let limit = match usize::try_from(rank.unsigned_abs()) {
    Ok(value) => value,
    Err(_) => usize::MAX,
  };
  let mut skip = limit.saturating_sub(1);
  let mut seen = 0_usize;
  let mut out = Vec::new();
  let len = item_li.len();
  let step_li: Vec<usize> = if rank > 0 {
    (0..len).collect()
  } else {
    (0..len).rev().collect()
  };
  for (scanned, idx) in step_li.into_iter().enumerate() {
    if maxlen != 0 && scanned >= maxlen {
      break;
    }
    let Some(item) = item_li.get(idx) else {
      continue;
    };
    if item.as_slice() != element {
      continue;
    }
    if skip > 0 {
      skip -= 1;
      continue;
    }
    out.push(idx);
    seen += 1;
    if !all && seen >= want {
      break;
    }
  }
  out
}
