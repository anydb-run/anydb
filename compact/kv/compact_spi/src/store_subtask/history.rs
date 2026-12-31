//! Versioned `.compactions` checkpoint archive keys, listing, and retention pruning.

use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{CodecKind, DeleteCond, ListPageReq, ObjKey, ObjStore, PutCond, PutMatch};

use crate::{
  codec::{CompactionsRecord, encode_record},
  store::{CompactionsStore, map_obj_err},
};

const HISTORY_LIST_LIMIT: usize = 256;

impl<B: ObjStore> CompactionsStore<B> {
  fn history_prefix(&self) -> String {
    format!("compactions/{}/history/", self.scope())
  }

  fn history_key(&self, version: u64, ts_ms: u64) -> CompactResult<ObjKey> {
    ObjKey::parse(&format!(
      "{}{version:020}_{ts_ms:020}.acmp",
      self.history_prefix()
    ))
    .map_err(map_obj_err)
  }

  pub(crate) async fn archive_history_record(
    &self,
    version: u64,
    ts_ms: u64,
    rec: &CompactionsRecord,
  ) -> CompactResult<ObjKey> {
    let key = self.history_key(version, ts_ms)?;
    let payload = encode_record(rec)?;
    let cond = PutCond::fence(self.fence_scope(), self.epoch())
      .with_match(PutMatch::Overwrite)
      .with_codec(CodecKind::Raw);
    self
      .inner()
      .put(&key, &payload, cond)
      .await
      .map_err(map_obj_err)?;
    Ok(key)
  }

  /// Persists a versioned `.compactions` checkpoint snapshot at `history/{version}_{now_ms}.acmp`
  /// for asynchronous retention and `sweep_compactions_gc` pruning.
  pub async fn save_versioned_checkpoint(&self, now_ms: u64) -> CompactResult<ObjKey> {
    let (_, rec) = self.load_record_with_obj_ver().await?;
    self
      .archive_history_record(rec.state.version, now_ms, &rec)
      .await
  }

  /// Lists archived `.compactions` checkpoints sorted from oldest to newest `(version, ts_ms, key)`.
  pub async fn list_versioned_checkpoints(&self) -> CompactResult<Vec<(u64, u64, ObjKey)>> {
    let mut req = ListPageReq {
      prefix: self.history_prefix().into_boxed_str(),
      start_after: None,
      limit: HISTORY_LIST_LIMIT,
    };
    let mut out = Vec::new();
    loop {
      let page = self.inner().list_page(&req).await.map_err(map_obj_err)?;
      if page.truncated && page.next_cursor.is_none() {
        return Err(CompactErr::Unavailable(Box::from(
          "truncated compactions history list_page missing next_cursor",
        )));
      }
      // A repeated newest key would survive the retention pop as a deletion candidate.
      if !page.valid_for(&req) {
        return Err(CompactErr::CorruptFormat);
      }
      for meta in page.item_li {
        if let Some((ver, ts_ms)) = parse_history_key(&req.prefix, meta.key.as_str()) {
          out.push((ver, ts_ms, meta.key));
        }
      }
      if !page.truncated {
        break;
      }
      req.start_after = page.next_cursor;
    }
    out.sort_unstable_by(|a, b| {
      a.0
        .cmp(&b.0)
        .then_with(|| a.1.cmp(&b.1))
        .then_with(|| a.2.as_str().cmp(b.2.as_str()))
    });
    Ok(out)
  }

  /// Reclaims archived `.compactions` versions older than `min_age_ms` at `now_ms` while
  /// unconditionally retaining at least the newest checkpoint version.
  pub async fn sweep_compactions_gc(&self, now_ms: u64, min_age_ms: u64) -> CompactResult<usize> {
    let mut entries = self.list_versioned_checkpoints().await?;
    if entries.len() <= 1 {
      return Ok(0);
    }
    // Never delete the latest valid checkpoint version.
    let _latest = entries.pop();
    let mut deleted = 0_usize;
    for (_ver, ts_ms, key) in entries {
      if now_ms >= ts_ms
        && now_ms.saturating_sub(ts_ms) >= min_age_ms
        && self
          .inner()
          .delete(&key, DeleteCond::fence(self.fence_scope(), self.epoch()))
          .await
          .map_err(map_obj_err)?
      {
        deleted += 1;
      }
    }
    Ok(deleted)
  }
}

fn parse_history_key(prefix: &str, key: &str) -> Option<(u64, u64)> {
  let rest = key.strip_prefix(prefix)?.strip_suffix(".acmp")?;
  let (ver_s, ts_s) = rest.split_once('_')?;
  if ver_s.len() != 20
    || ts_s.len() != 20
    || !ver_s.bytes().all(|b| b.is_ascii_digit())
    || !ts_s.bytes().all(|b| b.is_ascii_digit())
  {
    return None;
  }
  Some((ver_s.parse::<u64>().ok()?, ts_s.parse::<u64>().ok()?))
}
