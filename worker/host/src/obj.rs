//! R2 sidecar encoding, bounded metadata cache, and optional streaming backend helpers.

use std::{cell::RefCell, collections::VecDeque, future::Future, pin::Pin, rc::Rc};

use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjMeta, ObjStore,
  ObjStreamStore, PutCond, StreamPutInit,
};
use anydb_spi_worker::{
  ObjHttpMeta, ObjListOpt, ObjOnlyIf, ObjPutExOpt, ObjRichMeta, WorkerErr, WorkerResult,
  decode_magic_frame, encode_magic_frame, validate_rel_key,
};
use ihash::{HashMap, HashSet, HashSetExt};

/// Internal key prefix storing R2 HTTP/custom metadata sidecars.
pub(crate) const R2_META_PREFIX: &str = "~r2meta/";
/// Fixed magic and format version header prefixing every persisted R2 sidecar value.
const R2_META_MAGIC_VER: [u8; 4] = *b"R2M\x01";
/// Maximum entries kept in the per-adapter metadata/sidecar presence cache.
const META_CACHE_CAP: usize = 8192;

/// Key/value custom metadata pair stored alongside an object.
pub type ObjMetaPair = (Box<str>, Box<str>);
/// Ordered list of key/value custom metadata pairs stored alongside an object.
pub type ObjMetaPairList = Vec<ObjMetaPair>;

/// R2 HTTP and user-defined custom metadata persisted alongside an object.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjR2Meta {
  /// MIME content type supplied on `put`, if any.
  pub content_type: Option<Box<str>>,
  /// Custom key/value metadata pairs supplied on `put`.
  pub custom_meta: ObjMetaPairList,
}

/// Full R2 HTTP metadata fields stored in sidecars.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HttpMetaFields {
  /// Content-Type header value.
  pub content_type: Option<Box<str>>,
  /// Content-Language header value.
  pub content_language: Option<Box<str>>,
  /// Content-Disposition header value.
  pub content_disposition: Option<Box<str>>,
  /// Content-Encoding header value.
  pub content_encoding: Option<Box<str>>,
  /// Cache-Control header value.
  pub cache_control: Option<Box<str>>,
  /// Cache expiry timestamp in epoch milliseconds.
  pub cache_expiry_ms: Option<u64>,
}

impl HttpMetaFields {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.content_type.is_none()
      && self.content_language.is_none()
      && self.content_disposition.is_none()
      && self.content_encoding.is_none()
      && self.cache_control.is_none()
      && self.cache_expiry_ms.is_none()
  }
}

/// Full R2 HTTP, custom, and storage-class metadata attached to a `put` operation.
#[derive(Debug, Clone, Default)]
pub struct PutSidecarFields {
  /// HTTP metadata fields.
  pub http_meta: HttpMetaFields,
  /// Custom key/value metadata pairs.
  pub custom_meta: ObjMetaPairList,
  /// Optional storage class hint.
  pub storage_class: Option<Box<str>>,
}

impl PutSidecarFields {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.http_meta.is_empty() && self.custom_meta.is_empty() && self.storage_class.is_none()
  }

  pub(crate) fn from_put_ex(opt: &ObjPutExOpt) -> Self {
    Self {
      http_meta: HttpMetaFields {
        content_type: opt.http_meta.content_type.clone(),
        content_language: opt.http_meta.content_language.clone(),
        content_disposition: opt.http_meta.content_disposition.clone(),
        content_encoding: opt.http_meta.content_encoding.clone(),
        cache_control: opt.http_meta.cache_control.clone(),
        cache_expiry_ms: opt.http_meta.cache_expiry_ms,
      },
      custom_meta: opt.custom_meta.clone(),
      storage_class: None,
    }
  }
}

#[derive(icode::Encode)]
struct WireR2MetaRef<'a> {
  content_type: Option<&'a str>,
  custom_meta: Vec<(&'a str, &'a str)>,
  uploaded_ms: Option<u64>,
  content_language: Option<&'a str>,
  content_disposition: Option<&'a str>,
  content_encoding: Option<&'a str>,
  cache_control: Option<&'a str>,
  cache_expiry_ms: Option<u64>,
  storage_class: Option<&'a str>,
  obj_version: Option<u64>,
}

#[derive(icode::Decode)]
#[icode(default)]
pub(crate) struct WireR2Meta {
  pub(crate) content_type: Option<Box<str>>,
  pub(crate) custom_meta: ObjMetaPairList,
  pub(crate) uploaded_ms: Option<u64>,
  pub(crate) content_language: Option<Box<str>>,
  pub(crate) content_disposition: Option<Box<str>>,
  pub(crate) content_encoding: Option<Box<str>>,
  pub(crate) cache_control: Option<Box<str>>,
  pub(crate) cache_expiry_ms: Option<u64>,
  pub(crate) storage_class: Option<Box<str>>,
  pub(crate) obj_version: Option<u64>,
}

pub(crate) fn encode_sidecar(
  fields: &PutSidecarFields,
  uploaded_ms: u64,
  obj_version: Option<u64>,
) -> WorkerResult<Vec<u8>> {
  let wire = WireR2MetaRef {
    content_type: fields.http_meta.content_type.as_deref(),
    custom_meta: fields
      .custom_meta
      .iter()
      .map(|(k, v)| (k.as_ref(), v.as_ref()))
      .collect(),
    uploaded_ms: Some(uploaded_ms),
    content_language: fields.http_meta.content_language.as_deref(),
    content_disposition: fields.http_meta.content_disposition.as_deref(),
    content_encoding: fields.http_meta.content_encoding.as_deref(),
    cache_control: fields.http_meta.cache_control.as_deref(),
    cache_expiry_ms: fields.http_meta.cache_expiry_ms,
    storage_class: fields.storage_class.as_deref(),
    obj_version,
  };
  let buf = encode_magic_frame(R2_META_MAGIC_VER, &wire);
  if buf.len() > MAX_SMALL_OBJ_BYTE {
    return Err(WorkerErr::Obj(Box::from(
      "r2 metadata exceeds max object size",
    )));
  }
  Ok(buf)
}

pub(crate) fn decode_sidecar(raw: &[u8]) -> WorkerResult<WireR2Meta> {
  if raw.len() > MAX_SMALL_OBJ_BYTE {
    return Err(WorkerErr::Obj(Box::from(
      "r2 metadata exceeds max object size",
    )));
  }
  decode_magic_frame(R2_META_MAGIC_VER, raw)
    .map_err(|e| WorkerErr::Obj(format!("corrupt r2 metadata: {e}").into()))
}

/// Resolved sidecar metadata paired with upload timestamp.
#[derive(Debug, Clone, Default)]
pub struct ResolvedSidecar {
  /// Version of the object when this sidecar state was resolved.
  pub version: u64,
  /// Whether a persisted `~r2meta/` sidecar exists for this version.
  pub has_sidecar: bool,
  /// Upload epoch milliseconds if known.
  pub uploaded_ms: Option<u64>,
  /// HTTP metadata fields.
  pub http_meta: HttpMetaFields,
  /// Custom key/value metadata pairs.
  pub custom_meta: ObjMetaPairList,
  /// Storage class hint if provided.
  pub storage_class: Option<Box<str>>,
}

impl ResolvedSidecar {
  pub(crate) fn from_wire(version: u64, wire: WireR2Meta) -> Self {
    Self {
      version,
      has_sidecar: true,
      uploaded_ms: wire.uploaded_ms,
      http_meta: HttpMetaFields {
        content_type: wire.content_type,
        content_language: wire.content_language,
        content_disposition: wire.content_disposition,
        content_encoding: wire.content_encoding,
        cache_control: wire.cache_control,
        cache_expiry_ms: wire.cache_expiry_ms,
      },
      custom_meta: wire.custom_meta,
      storage_class: wire.storage_class,
    }
  }

  pub(crate) fn from_fields(
    version: u64,
    has_sidecar: bool,
    uploaded_ms: Option<u64>,
    fields: PutSidecarFields,
  ) -> Self {
    Self {
      version,
      has_sidecar,
      uploaded_ms,
      http_meta: fields.http_meta,
      custom_meta: fields.custom_meta,
      storage_class: fields.storage_class,
    }
  }

  pub(crate) fn empty(version: u64, uploaded_ms: Option<u64>) -> Self {
    Self {
      version,
      has_sidecar: false,
      uploaded_ms,
      ..Self::default()
    }
  }

  pub(crate) fn into_r2_meta(self) -> ObjR2Meta {
    ObjR2Meta {
      content_type: self.http_meta.content_type,
      custom_meta: self.custom_meta,
    }
  }

  pub(crate) fn into_rich_meta(
    self,
    meta: ObjMeta,
    include_http: bool,
    include_custom: bool,
  ) -> ObjRichMeta {
    let http_meta = if include_http {
      ObjHttpMeta {
        content_type: self.http_meta.content_type,
        content_language: self.http_meta.content_language,
        content_disposition: self.http_meta.content_disposition,
        content_encoding: self.http_meta.content_encoding,
        cache_control: self.http_meta.cache_control,
        cache_expiry_ms: self.http_meta.cache_expiry_ms,
      }
    } else {
      ObjHttpMeta::default()
    };
    let custom_meta = if include_custom {
      self.custom_meta
    } else {
      Vec::new()
    };
    ObjRichMeta {
      meta,
      uploaded_ms: self.uploaded_ms.unwrap_or(0),
      http_meta,
      custom_meta,
    }
  }
}

#[derive(Default)]
pub(crate) struct MetaCache {
  map: HashMap<Box<str>, ResolvedSidecar>,
  order: VecDeque<Box<str>>,
}

impl MetaCache {
  pub(crate) fn get(&self, full_key: &str, version: u64) -> Option<ResolvedSidecar> {
    self
      .map
      .get(full_key)
      .filter(|entry| entry.version == version)
      .cloned()
  }

  pub(crate) fn insert(&mut self, full_key: &str, entry: ResolvedSidecar) {
    if let Some(slot) = self.map.get_mut(full_key) {
      *slot = entry;
      return;
    }
    while self.map.len() >= META_CACHE_CAP {
      let Some(evict) = self.order.pop_front() else {
        self.map.clear();
        break;
      };
      self.map.remove(evict.as_ref());
    }
    let key_box: Box<str> = Box::from(full_key);
    self.order.push_back(key_box.clone());
    self.map.insert(key_box, entry);
  }

  pub(crate) fn remove(&mut self, full_key: &str) {
    self.map.remove(full_key);
  }
}

pub(crate) type DynChunkFuture<'a> =
  Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>, ObjErr>> + 'a>>;
pub(crate) type DynChunkReader<'a> = Box<dyn FnMut() -> DynChunkFuture<'a> + 'a>;
pub(crate) type DynPutStreamFuture<'a> =
  Pin<Box<dyn Future<Output = Result<ObjMeta, ObjErr>> + 'a>>;

pub(crate) trait ObjStreamOps {
  fn put_stream<'a>(
    &'a self,
    init: StreamPutInit,
    next_chunk: DynChunkReader<'a>,
  ) -> DynPutStreamFuture<'a>;
}

impl<S: ObjStreamStore + 'static> ObjStreamOps for S {
  fn put_stream<'a>(
    &'a self,
    init: StreamPutInit,
    next_chunk: DynChunkReader<'a>,
  ) -> DynPutStreamFuture<'a> {
    let reader = Rc::new(RefCell::new(next_chunk));
    Box::pin(async move {
      <Self as ObjStreamStore>::put_stream(self, init, || {
        let reader = Rc::clone(&reader);
        async move {
          let fut = {
            let mut guard = reader.borrow_mut();
            guard()
          };
          fut.await
        }
      })
      .await
    })
  }
}

#[inline]
pub(crate) fn needs_uploaded_ms(cond: ObjOnlyIf) -> bool {
  cond.uploaded_before_ms.is_some() || cond.uploaded_after_ms.is_some()
}

#[inline]
pub(crate) fn only_if_matches(meta: &ObjMeta, uploaded_ms: Option<u64>, cond: ObjOnlyIf) -> bool {
  let match_ok = cond.etag_matches.is_none_or(|etag| meta.etag == etag);
  let not_match_ok = cond
    .etag_does_not_match
    .is_none_or(|etag| meta.etag != etag);
  let before_ok = cond
    .uploaded_before_ms
    .is_none_or(|limit| uploaded_ms.is_some_and(|ts| ts < limit));
  let after_ok = cond
    .uploaded_after_ms
    .is_none_or(|limit| uploaded_ms.is_some_and(|ts| ts > limit));
  match_ok && not_match_ok && before_ok && after_ok
}

pub(crate) fn validate_prefix_segments(raw: &str) -> WorkerResult<()> {
  if raw.starts_with('/') || raw.bytes().any(|b| b.is_ascii_control() || b == b'\\') {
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

pub(crate) fn sidecar_key(obj_key: &ObjKey) -> WorkerResult<ObjKey> {
  ObjKey::parse(&format!("{R2_META_PREFIX}{}", obj_key.as_str()))
    .map_err(|e| WorkerErr::Obj(e.to_string().into()))
}

pub(crate) async fn finish_put_sidecar<S: ObjStore>(
  store: &S,
  meta_cache: &RefCell<MetaCache>,
  obj_key: &ObjKey,
  meta: &ObjMeta,
  uploaded_ms: u64,
  fields: PutSidecarFields,
) -> WorkerResult<ResolvedSidecar> {
  if fields.is_empty() {
    let resolved = ResolvedSidecar::empty(meta.version, Some(uploaded_ms));
    meta_cache
      .borrow_mut()
      .insert(obj_key.as_str(), resolved.clone());
    return Ok(resolved);
  }
  let payload = encode_sidecar(&fields, uploaded_ms, Some(meta.version))?;
  let skey = sidecar_key(obj_key)?;
  if let Err(err) = store.put(&skey, &payload, PutCond::overwrite()).await {
    // Compensate on sidecar failure so the main object and metadata never diverge silently.
    let _ = store.delete(obj_key, DeleteCond::any()).await;
    meta_cache.borrow_mut().remove(obj_key.as_str());
    return Err(WorkerErr::Obj(err.to_string().into()));
  }
  let resolved = ResolvedSidecar::from_fields(meta.version, true, Some(uploaded_ms), fields);
  meta_cache
    .borrow_mut()
    .insert(obj_key.as_str(), resolved.clone());
  Ok(resolved)
}

pub(crate) async fn list_pages_raw<S: ObjStore>(
  store: &S,
  scope_prefix: Option<&str>,
  opt: &ObjListOpt,
) -> WorkerResult<(Vec<ObjMeta>, Vec<Box<str>>, bool, Option<Box<str>>)> {
  if opt.limit == 0 {
    return Ok((Vec::new(), Vec::new(), false, None));
  }
  let rel = opt.prefix.as_deref().unwrap_or("");
  if !rel.is_empty() {
    validate_prefix_segments(rel)?;
  }
  let scope = scope_prefix.unwrap_or("");
  let full_prefix = format!("{scope}{rel}");
  let mut cursor_full = match opt.cursor.as_deref() {
    Some(cursor) => {
      validate_rel_key(cursor)?;
      Some(ListCursor::new(format!("{scope}{cursor}")))
    }
    None => None,
  };
  let mut raw_meta_li = Vec::new();
  let mut delimited_prefix_li = Vec::new();
  let mut seen_prefix: HashSet<String> = HashSet::new();
  let mut truncated = false;
  let mut last_rel: Option<Box<str>> = opt.cursor.clone();

  loop {
    let remaining = opt
      .limit
      .saturating_sub(raw_meta_li.len() + delimited_prefix_li.len());
    if remaining == 0 {
      break;
    }
    let page = store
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
      let Some(stripped) = (match scope_prefix {
        Some(prefix) => meta.key.as_str().strip_prefix(prefix),
        None => Some(meta.key.as_str()),
      }) else {
        continue;
      };
      page_last_full = Some(meta.key.as_str().to_owned());
      page_last_rel = Some(Box::from(stripped));
      if let Some(delim) = opt.delimiter.as_deref()
        && !delim.is_empty()
        && let Some(rest) = stripped.strip_prefix(rel)
        && let Some(pos) = rest.find(delim)
      {
        let group = format!("{rel}{}", &rest[..pos + delim.len()]);
        if !seen_prefix.contains(&group) {
          if raw_meta_li.len() + delimited_prefix_li.len() >= opt.limit {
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
      if raw_meta_li.len() + delimited_prefix_li.len() >= opt.limit {
        stopped = true;
        truncated = true;
        break;
      }
      last_rel = page_last_rel.clone();
      raw_meta_li.push(meta);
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
    if raw_meta_li.len() + delimited_prefix_li.len() >= opt.limit {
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

  let cursor = if truncated { last_rel } else { None };
  Ok((raw_meta_li, delimited_prefix_li, truncated, cursor))
}
