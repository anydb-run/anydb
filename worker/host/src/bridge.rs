//! Adapters bridging `ObjStore`, `KvStore`, and summary error records to worker SPI.

use anydb_kv_spi::{KeyRange, KvPair, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_obj_api::{
  ListCursor, ListPageReq, ObjErr, ObjKey, ObjListPaginated, ObjMeta, ObjStore, PutMode, RangeSpec,
};
use anydb_worker_spi::{
  DbHost, ErrorRecord, ErrorSink, ObjBody, ObjGetOpt, ObjGetRes, ObjHost, ObjInfo, ObjListOpt,
  ObjListRes, ObjPutMode, ObjPutOpt, ObjRange, WorkerErr, WorkerResult,
};
use ihash::{HashSet, HashSetExt};

/// Canonical key prefix for summary error records written by [`KvErrorSink`].
pub const ERROR_KEY_PREFIX: &str = "sys/err/";

/// Adapter implementing Cloudflare R2-compatible [`ObjHost`] directly over `ObjStore`.
#[derive(Clone)]
pub struct ObjHostAdapter<S> {
  store: S,
  scope_prefix: Option<Box<str>>,
  read_only: bool,
}

impl<S: ObjStore + ObjListPaginated> ObjHostAdapter<S> {
  /// Wraps an object store handle with unscoped read-write access (for system/bundle loading).
  pub fn new(store: S) -> Self {
    Self {
      store,
      scope_prefix: None,
      read_only: false,
    }
  }

  /// Wraps an object store handle restricted to keys beneath `prefix` with optional read-only mode.
  pub fn scoped(store: S, prefix: &str, read_only: bool) -> WorkerResult<Self> {
    let trimmed = prefix.trim_matches('/');
    validate_rel_segments(trimmed, true)?;
    Ok(Self {
      store,
      scope_prefix: Some(Box::from(format!("{trimmed}/"))),
      read_only,
    })
  }

  fn resolve_key(&self, raw: &str) -> WorkerResult<ObjKey> {
    validate_rel_segments(raw, false)?;
    let full = match &self.scope_prefix {
      Some(prefix) => format!("{prefix}{raw}"),
      None => raw.to_owned(),
    };
    ObjKey::parse(&full).map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  fn resolve_prefix(&self, raw: Option<&str>) -> WorkerResult<String> {
    let rel = raw.unwrap_or("");
    if !rel.is_empty() {
      validate_prefix_segments(rel)?;
    }
    Ok(match &self.scope_prefix {
      Some(prefix) => format!("{prefix}{rel}"),
      None => rel.to_owned(),
    })
  }

  fn strip_scope<'a>(&self, full: &'a str) -> Option<&'a str> {
    match &self.scope_prefix {
      Some(prefix) => full.strip_prefix(prefix.as_ref()),
      None => Some(full),
    }
  }

  fn to_info(&self, meta: ObjMeta, range: Option<ObjRange>) -> Option<ObjInfo> {
    let rel = self.strip_scope(meta.key.as_str())?;
    Some(ObjInfo {
      key: Box::from(rel),
      size_byte: meta.size_byte,
      etag: meta.etag,
      crc32c: meta.checksum.value,
      version: meta.version,
      range,
    })
  }

  fn ensure_writable(&self) -> WorkerResult<()> {
    if self.read_only {
      return Err(WorkerErr::EgressDenied(Box::from(
        "bucket binding is read-only",
      )));
    }
    Ok(())
  }
}

fn validate_rel_segments(raw: &str, allow_single: bool) -> WorkerResult<()> {
  if raw.is_empty() || raw.starts_with('/') || raw.ends_with('/') {
    return Err(WorkerErr::InvalidPath(
      format!("invalid object key `{raw}`").into(),
    ));
  }
  let mut seg_cnt = 0_usize;
  for seg in raw.split('/') {
    seg_cnt += 1;
    if seg.is_empty()
      || seg == "."
      || seg == ".."
      || seg.bytes().any(|b| b == 0 || b == b'\\')
    {
      return Err(WorkerErr::EgressDenied(
        format!("path traversal or invalid segment in `{raw}`").into(),
      ));
    }
  }
  if !allow_single && seg_cnt == 0 {
    return Err(WorkerErr::InvalidPath(Box::from("empty object key")));
  }
  Ok(())
}

fn validate_prefix_segments(raw: &str) -> WorkerResult<()> {
  if raw.starts_with('/') || raw.bytes().any(|b| b == 0 || b == b'\\') {
    return Err(WorkerErr::EgressDenied(
      format!("invalid prefix `{raw}`").into(),
    ));
  }
  for seg in raw.split('/') {
    if seg == "." || seg == ".." {
      return Err(WorkerErr::EgressDenied(
        format!("path traversal in prefix `{raw}`").into(),
      ));
    }
  }
  Ok(())
}

impl<S: ObjStore + ObjListPaginated> ObjHost for ObjHostAdapter<S> {
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjInfo>> {
    let obj_key = self.resolve_key(key)?;
    match self.store.head(&obj_key).await {
      Ok(meta) => Ok(self.to_info(meta, None)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let obj_key = self.resolve_key(key)?;
    let meta = match self.store.head(&obj_key).await {
      Ok(meta) => meta,
      Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
    };
    if let Some(cond) = opt.only_if {
      let match_ok = cond.etag_matches.is_none_or(|etag| meta.etag == etag);
      let not_match_ok = cond
        .etag_does_not_match
        .is_none_or(|etag| meta.etag != etag);
      if !match_ok || !not_match_ok {
        return match self.to_info(meta, None) {
          Some(info) => Ok(ObjGetRes::PreconditionFailed(info)),
          None => Ok(ObjGetRes::NotFound),
        };
      }
    }
    let data = match opt.range {
      Some(r) => self
        .store
        .range_read(
          &obj_key,
          RangeSpec {
            off: r.offset,
            len: r.length,
          },
        )
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?,
      None => self
        .store
        .get(&obj_key)
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?,
    };
    match self.to_info(meta, opt.range) {
      Some(info) => Ok(ObjGetRes::Body(ObjBody { info, data })),
      None => Ok(ObjGetRes::NotFound),
    }
  }

  async fn put(
    &self,
    key: &str,
    data: &[u8],
    opt: ObjPutOpt,
  ) -> WorkerResult<Option<ObjInfo>> {
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    let mode = match opt.mode {
      ObjPutMode::Overwrite => PutMode::Overwrite,
      ObjPutMode::IfAbsent => PutMode::IfAbsent,
    };
    match self.store.put(&obj_key, data, mode).await {
      Ok(meta) => Ok(self.to_info(meta, None)),
      Err(ObjErr::AlreadyExists) => Ok(None),
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    self.ensure_writable()?;
    let mut deleted = 0_usize;
    for raw in key_li {
      let obj_key = self.resolve_key(raw)?;
      let existed = self
        .store
        .delete(&obj_key)
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
      if existed {
        deleted += 1;
      }
    }
    Ok(deleted)
  }

  async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
    if opt.limit == 0 {
      return Ok(ObjListRes::default());
    }
    let full_prefix = self.resolve_prefix(opt.prefix.as_deref())?;
    let scope_prefix = self.scope_prefix.as_deref().unwrap_or("");
    let mut cursor_full = match opt.cursor.as_deref() {
      Some(cursor) => {
        validate_rel_segments(cursor, false)?;
        Some(ListCursor::new(format!("{scope_prefix}{cursor}")))
      }
      None => None,
    };
    let mut object_li = Vec::new();
    let mut delimited_prefix_li = Vec::new();
    let mut seen_prefix: HashSet<String> = HashSet::new();
    let mut truncated = false;
    let mut last_rel: Option<Box<str>> = opt.cursor.clone();
    let base_rel = opt.prefix.as_deref().unwrap_or("");

    loop {
      let remaining = opt.limit.saturating_sub(object_li.len() + delimited_prefix_li.len());
      if remaining == 0 {
        break;
      }
      let page = self
        .store
        .list_page(&ListPageReq {
          prefix: full_prefix.clone().into_boxed_str(),
          start_after: cursor_full,
          limit: remaining,
        })
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
      let page_len = page.item_li.len();
      if page_len == 0 {
        break;
      }
      let mut stopped = false;
      let mut page_last_full: Option<String> = None;
      let mut page_last_rel: Option<Box<str>> = None;
      for meta in page.item_li {
        let Some(info) = self.to_info(meta.clone(), None) else {
          continue;
        };
        page_last_full = Some(meta.key.as_str().to_owned());
        page_last_rel = Some(info.key.clone());
        if let Some(delim) = opt.delimiter.as_deref()
          && !delim.is_empty()
          && let Some(rest) = info.key.strip_prefix(base_rel)
          && let Some(pos) = rest.find(delim)
        {
          let group = format!("{base_rel}{}", &rest[..pos + delim.len()]);
          if !seen_prefix.contains(&group) {
            if object_li.len() + delimited_prefix_li.len() >= opt.limit {
              stopped = true;
              truncated = true;
              break;
            }
            seen_prefix.insert(group.clone());
            delimited_prefix_li.push(group.into_boxed_str());
          }
          last_rel = page_last_rel.clone();
          continue;
        }
        if object_li.len() + delimited_prefix_li.len() >= opt.limit {
          stopped = true;
          truncated = true;
          break;
        }
        last_rel = page_last_rel.clone();
        object_li.push(info);
      }
      if stopped {
        break;
      }
      if let Some(last) = page_last_rel {
        last_rel = Some(last);
      }
      if !page.truncated {
        break;
      }
      if object_li.len() + delimited_prefix_li.len() >= opt.limit {
        truncated = true;
        break;
      }
      cursor_full = page.next_cursor.or_else(|| page_last_full.map(ListCursor::new));
      if cursor_full.is_none() || page_len == 0 {
        break;
      }
    }

    Ok(ObjListRes {
      object_li,
      delimited_prefix_li,
      truncated,
      cursor: if truncated { last_rel } else { None },
    })
  }
}

/// Adapter implementing [`DbHost`] directly over any `anydb_kv_spi::KvStore`.
#[derive(Clone)]
pub struct DbHostAdapter<S> {
  store: S,
}

impl<S: KvStore> DbHostAdapter<S> {
  /// Wraps a KV store handle.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<S: KvStore> DbHost for DbHostAdapter<S> {
  async fn get(&self, key: &[u8]) -> WorkerResult<Option<Vec<u8>>> {
    self
      .store
      .get(key, None, None)
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }

  async fn scan(&self, range: &KeyRange) -> WorkerResult<Vec<KvPair>> {
    self
      .store
      .scan(range, None, None)
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }

  async fn write_batch(&self, item_li: &[WriteItem]) -> WorkerResult<()> {
    self
      .store
      .write_batch(item_li, None)
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}

/// Persists terminal worker/trigger failures under [`ERROR_KEY_PREFIX`] in `KvStore`.
#[derive(Clone)]
pub struct KvErrorSink<S> {
  store: S,
}

impl<S: KvStore> KvErrorSink<S> {
  /// Wraps a KV store handle used as the summary error table backing store.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<S: KvStore> ErrorSink for KvErrorSink<S> {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    let key = format!(
      "{ERROR_KEY_PREFIX}{}/{:020}/{:020}",
      rec.tenant_id, rec.ts.physical_ms, rec.event_id
    )
    .into_bytes();
    let payload = format!(
      "{}\t{}\t{}\t{}\t{}",
      rec.event_id, rec.target_path, rec.err_code, rec.attempt, rec.err_msg
    )
    .into_bytes();
    let item = WriteItem {
      key,
      op: WriteOp::Put(payload),
      cond: WriteCond::None,
    };
    self
      .store
      .write_batch(&[item], None)
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}
