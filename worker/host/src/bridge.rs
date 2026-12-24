//! Adapters bridging `ObjStore`, `KvStore`, and summary error records to worker SPI.

use anydb_spi_kv::{KeyRange, KvPair, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use core::str;

use anydb_spi_obj::{
  ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond,
  PutMatch,
};
use anydb_spi_worker::{
  DbHost, ErrorRecord, ErrorSink, ObjBody, ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes,
  ObjOnlyIf, ObjPutOpt, WorkerErr, WorkerResult,
};
use ihash::{HashSet, HashSetExt};

/// Canonical key prefix for summary error records written by [`KvErrorSink`].
pub const ERROR_KEY_PREFIX: &str = "sys/err/";
/// Internal key prefix storing R2 HTTP/custom metadata sidecars (`content_type` and `custom_meta`).
const R2_META_PREFIX: &str = "~r2meta/";
/// Binary format magic tag for persisted [`ObjR2Meta`] records.
const R2_META_MAGIC: &[u8; 4] = b"R2M1";

/// Key/value custom metadata pair stored alongside an object.
pub type ObjMetaPair = (Box<str>, Box<str>);

/// R2 HTTP and user-defined custom metadata persisted alongside an object.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjR2Meta {
  /// MIME content type supplied on `put`, if any.
  pub content_type: Option<Box<str>>,
  /// Custom key/value metadata pairs supplied on `put`.
  pub custom_meta: Vec<ObjMetaPair>,
}

impl ObjR2Meta {
  fn is_empty(&self) -> bool {
    self.content_type.is_none() && self.custom_meta.is_empty()
  }

  fn encode(&self) -> WorkerResult<Vec<u8>> {
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(R2_META_MAGIC);
    match &self.content_type {
      Some(ct) => {
        buf.push(1);
        push_len_prefixed(&mut buf, ct.as_bytes())?;
      }
      None => buf.push(0),
    }
    let pair_cnt = u32::try_from(self.custom_meta.len())
      .map_err(|_| WorkerErr::Obj(Box::from("custom_meta count exceeds u32")))?;
    buf.extend_from_slice(&pair_cnt.to_le_bytes());
    for (k, v) in &self.custom_meta {
      push_len_prefixed(&mut buf, k.as_bytes())?;
      push_len_prefixed(&mut buf, v.as_bytes())?;
    }
    if buf.len() > MAX_SMALL_OBJ_BYTE {
      return Err(WorkerErr::Obj(Box::from("r2 metadata exceeds max object size")));
    }
    Ok(buf)
  }

  fn decode(raw: &[u8]) -> WorkerResult<Self> {
    if raw.len() < 9 || &raw[..4] != R2_META_MAGIC {
      return Err(WorkerErr::Obj(Box::from("corrupt r2 metadata header")));
    }
    let mut pos = 4_usize;
    let has_ct = raw[pos];
    pos += 1;
    let content_type = match has_ct {
      0 => None,
      1 => Some(read_len_prefixed_str(raw, &mut pos)?),
      _ => return Err(WorkerErr::Obj(Box::from("corrupt r2 content_type flag"))),
    };
    let pair_cnt = read_u32(raw, &mut pos)? as usize;
    let mut custom_meta = Vec::with_capacity(pair_cnt.min(256));
    for _ in 0..pair_cnt {
      let k = read_len_prefixed_str(raw, &mut pos)?;
      let v = read_len_prefixed_str(raw, &mut pos)?;
      custom_meta.push((k, v));
    }
    if pos != raw.len() {
      return Err(WorkerErr::Obj(Box::from("corrupt trailing r2 metadata bytes")));
    }
    Ok(Self {
      content_type,
      custom_meta,
    })
  }
}

fn push_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) -> WorkerResult<()> {
  let len = u32::try_from(bytes.len())
    .map_err(|_| WorkerErr::Obj(Box::from("metadata entry exceeds u32 length")))?;
  buf.extend_from_slice(&len.to_le_bytes());
  buf.extend_from_slice(bytes);
  Ok(())
}

fn read_u32(raw: &[u8], pos: &mut usize) -> WorkerResult<u32> {
  let end = pos.saturating_add(4);
  let slice = raw
    .get(*pos..end)
    .ok_or_else(|| WorkerErr::Obj(Box::from("truncated r2 metadata integer")))?;
  *pos = end;
  Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_len_prefixed_str(raw: &[u8], pos: &mut usize) -> WorkerResult<Box<str>> {
  let len = read_u32(raw, pos)? as usize;
  let end = pos.saturating_add(len);
  let slice = raw
    .get(*pos..end)
    .ok_or_else(|| WorkerErr::Obj(Box::from("truncated r2 metadata string")))?;
  *pos = end;
  let text = str::from_utf8(slice)
    .map_err(|_| WorkerErr::Obj(Box::from("non-utf8 r2 metadata string")))?;
  Ok(Box::from(text))
}

fn only_if_matches(meta: &ObjMeta, cond: ObjOnlyIf) -> bool {
  let match_ok = cond.etag_matches.is_none_or(|etag| meta.etag == etag);
  let not_match_ok = cond.etag_does_not_match.is_none_or(|etag| meta.etag != etag);
  match_ok && not_match_ok
}

/// Adapter implementing Cloudflare R2-compatible [`ObjHost`] directly over `ObjStore`.
#[derive(Clone)]
pub struct ObjHostAdapter<S> {
  store: S,
  scope_prefix: Option<Box<str>>,
  read_only: bool,
}

impl<S: ObjStore> ObjHostAdapter<S> {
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
    let scope_full = format!("{trimmed}/");
    if scope_full.starts_with(R2_META_PREFIX) {
      return Err(WorkerErr::EgressDenied(Box::from(
        "reserved r2 metadata scope prefix",
      )));
    }
    Ok(Self {
      store,
      scope_prefix: Some(Box::from(scope_full)),
      read_only,
    })
  }

  fn resolve_key(&self, raw: &str) -> WorkerResult<ObjKey> {
    validate_rel_segments(raw, false)?;
    let full = match &self.scope_prefix {
      Some(prefix) => format!("{prefix}{raw}"),
      None => raw.to_owned(),
    };
    if full.starts_with(R2_META_PREFIX) {
      return Err(WorkerErr::EgressDenied(Box::from(
        "reserved r2 metadata key prefix",
      )));
    }
    ObjKey::parse(&full).map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  fn sidecar_key(obj_key: &ObjKey) -> WorkerResult<ObjKey> {
    ObjKey::parse(&format!("{R2_META_PREFIX}{}", obj_key.as_str()))
      .map_err(|e| WorkerErr::Obj(e.to_string().into()))
  }

  /// Reads persisted R2 HTTP/custom metadata (`content_type` and `custom_meta`) for `key`.
  ///
  /// Returns `Ok(None)` when the object does not exist.
  pub async fn r2_meta(&self, key: &str) -> WorkerResult<Option<ObjR2Meta>> {
    let obj_key = self.resolve_key(key)?;
    let meta_key = Self::sidecar_key(&obj_key)?;
    match self.store.get(&meta_key).await {
      Ok(obj) => Ok(Some(ObjR2Meta::decode(&obj.data)?)),
      Err(ObjErr::NotFound) => match self.store.head(&obj_key).await {
        Ok(_) => Ok(Some(ObjR2Meta::default())),
        Err(ObjErr::NotFound) => Ok(None),
        Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
      },
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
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

  fn to_meta(&self, mut meta: ObjMeta) -> Option<ObjMeta> {
    let rel = self.strip_scope(meta.key.as_str())?;
    meta.key = ObjKey::parse(rel).ok()?;
    Some(meta)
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
    if seg.is_empty() || seg == "." || seg == ".." || seg.bytes().any(|b| b == 0 || b == b'\\') {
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

impl<S: ObjStore> ObjHost for ObjHostAdapter<S> {
  async fn head(&self, key: &str) -> WorkerResult<Option<ObjMeta>> {
    let obj_key = self.resolve_key(key)?;
    match self.store.head(&obj_key).await {
      Ok(meta) => Ok(self.to_meta(meta)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(e) => Err(WorkerErr::Obj(e.to_string().into())),
    }
  }

  async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
    let obj_key = self.resolve_key(key)?;
    let (meta, data) = match opt.range {
      Some(r) => {
        let meta = match self.store.head(&obj_key).await {
          Ok(meta) => meta,
          Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        if let Some(cond) = opt.only_if
          && !only_if_matches(&meta, cond)
        {
          return match self.to_meta(meta) {
            Some(meta) => Ok(ObjGetRes::PreconditionFailed(meta)),
            None => Ok(ObjGetRes::NotFound),
          };
        }
        let data = match self.store.range_read(&obj_key, r).await {
          Ok(data) => data,
          Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        (meta, data)
      }
      None => {
        let obj = match self.store.get(&obj_key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => return Ok(ObjGetRes::NotFound),
          Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
        };
        if let Some(cond) = opt.only_if
          && !only_if_matches(&obj.meta, cond)
        {
          return match self.to_meta(obj.meta) {
            Some(meta) => Ok(ObjGetRes::PreconditionFailed(meta)),
            None => Ok(ObjGetRes::NotFound),
          };
        }
        (obj.meta, obj.data)
      }
    };
    match self.to_meta(meta) {
      Some(meta) => Ok(ObjGetRes::Body(ObjBody {
        meta,
        range: opt.range,
        data,
      })),
      None => Ok(ObjGetRes::NotFound),
    }
  }

  async fn put(&self, key: &str, data: &[u8], opt: ObjPutOpt) -> WorkerResult<Option<ObjMeta>> {
    self.ensure_writable()?;
    let obj_key = self.resolve_key(key)?;
    let is_if_absent = matches!(opt.cond.match_cond, PutMatch::IfAbsent);
    let r2_meta = ObjR2Meta {
      content_type: opt.content_type,
      custom_meta: opt.custom_meta,
    };
    let encoded_meta = if r2_meta.is_empty() {
      None
    } else {
      Some(r2_meta.encode()?)
    };
    let meta = match self.store.put(&obj_key, data, opt.cond).await {
      Ok(meta) => meta,
      Err(ObjErr::AlreadyExists) => return Ok(None),
      Err(e) => return Err(WorkerErr::Obj(e.to_string().into())),
    };
    let sidecar_key = Self::sidecar_key(&obj_key)?;
    if let Some(payload) = encoded_meta {
      self
        .store
        .put(&sidecar_key, &payload, PutCond::overwrite())
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    } else if !is_if_absent {
      let _ = self
        .store
        .delete(&sidecar_key)
        .await
        .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
    }
    Ok(self.to_meta(meta))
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
        let sidecar_key = Self::sidecar_key(&obj_key)?;
        self
          .store
          .delete(&sidecar_key)
          .await
          .map_err(|e| WorkerErr::Obj(e.to_string().into()))?;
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
      let remaining = opt
        .limit
        .saturating_sub(object_li.len() + delimited_prefix_li.len());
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
        if meta.key.as_str().starts_with(R2_META_PREFIX) {
          page_last_full = Some(meta.key.as_str().to_owned());
          continue;
        }
        let Some(info) = self.to_meta(meta.clone()) else {
          continue;
        };
        page_last_full = Some(meta.key.as_str().to_owned());
        page_last_rel = Some(Box::from(info.key.as_str()));
        if let Some(delim) = opt.delimiter.as_deref()
          && !delim.is_empty()
          && let Some(rest) = info.key.as_str().strip_prefix(base_rel)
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
      cursor_full = page
        .next_cursor
        .or_else(|| page_last_full.map(ListCursor::new));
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

/// Adapter implementing [`DbHost`] directly over any `anydb_spi_kv::KvStore`.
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
    let mut fence_li: Vec<ShardFence> = Vec::new();
    for item in item_li {
      let fence = self
        .store
        .shard_fence(&item.key)
        .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
      if !fence_li.iter().any(|existing| existing.shard == fence.shard) {
        fence_li.push(fence);
      }
    }
    self
      .store
      .write_batch(&fence_li, item_li, None)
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
      rec.tenant_id.get(), rec.ts.physical_ms, rec.event_id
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
    let fence = self
      .store
      .shard_fence(&item.key)
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    self
      .store
      .write_batch(&[fence], &[item], None)
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}
