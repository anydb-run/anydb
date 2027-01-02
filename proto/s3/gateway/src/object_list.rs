//! S3 object listing (`ListObjects`, `ListObjectsV2`, `ListObjectVersions`) with `O(K log N)` delimiter skip-scan.

use core::{mem::take, str::from_utf8};
use std::borrow::Cow;

use anydb_obj_s3::key::OBJ_PREFIX;
use anydb_spi_kv::{CdcSource, KeyRange, KvBatch, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use hio::srv::{Response, StatusCode};
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::{CAP_S3_READ, QueryParams},
  bucket_cfg::BucketVersioningState,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    OBJ_VERSION_LIST, ObjectVersionMeta, S3Store, StoredVersionId, VersionListEntry,
    common_prefix_past_cursor, decode_cfg_exact, decode_row_exact, decode_version_list_parts,
    format_etag_bytes, intersect_list_bounds, parse_version_id, version_list_bucket_range,
    version_list_key, version_list_object_range, version_list_prefix_bounds, version_meta_key,
  },
  policy_eval::CallerSession,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::{ListObjectsXml, ObjectXmlEntry, render_list_objects},
  xml_version::{ListVersionsXml, VersionXmlEntry, render_list_object_versions},
};

const MAX_LIST_KEYS: usize = 1_000;
const SCAN_BATCH_CAP: usize = MAX_LIST_KEYS;
const MIN_SCAN_BATCH: usize = 16;
const VERSION_LIST_TRAILER_BYTES: usize = 20;

#[derive(Clone, Copy)]
enum LastListCursor {
  Item,
  Common,
}

struct BorrowedVersionListKey<'a> {
  bucket_id: u64,
  key: Cow<'a, str>,
  hlc_ms: u64,
  hlc_logical: u32,
  seq: u64,
}

fn decode_version_list_parts_cow(raw: &[u8]) -> Option<BorrowedVersionListKey<'_>> {
  const HEADER_BYTES: usize = 2 + 8;
  const TERM_BYTES: usize = 2;
  if raw.len() < HEADER_BYTES + TERM_BYTES + VERSION_LIST_TRAILER_BYTES
    || raw[0] != OBJ_PREFIX
    || raw[1] != OBJ_VERSION_LIST
  {
    return None;
  }
  let trailer_start = raw.len() - VERSION_LIST_TRAILER_BYTES;
  let term_start = trailer_start - TERM_BYTES;
  let body = &raw[HEADER_BYTES..term_start];
  if raw[term_start..trailer_start] == [0, 0] && !body.contains(&0) {
    let bucket_id = u64::from_be_bytes(raw[2..10].try_into().ok()?);
    let key = from_utf8(body).ok()?;
    let trailer = &raw[trailer_start..];
    let hlc_ms = !u64::from_be_bytes(trailer[..8].try_into().ok()?);
    let hlc_logical = !u32::from_be_bytes(trailer[8..12].try_into().ok()?);
    let seq = !u64::from_be_bytes(trailer[12..20].try_into().ok()?);
    return Some(BorrowedVersionListKey {
      bucket_id,
      key: Cow::Borrowed(key),
      hlc_ms,
      hlc_logical,
      seq,
    });
  }
  let (bucket_id, key, hlc_ms, hlc_logical, seq) = decode_version_list_parts(raw)?;
  Some(BorrowedVersionListKey {
    bucket_id,
    key: Cow::Owned(key),
    hlc_ms,
    hlc_logical,
    seq,
  })
}

fn version_list_prefix_bounds_checked(
  bucket_id: u64,
  prefix: &str,
) -> S3Result<(Vec<u8>, Vec<u8>)> {
  version_list_prefix_bounds(bucket_id, prefix)
    .filter(|(_, end)| !end.is_empty())
    .ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "failed to compute VersionList prefix bounds",
      )
    })
}

fn version_list_prefix_range(bucket_id: u64, prefix: &str) -> S3Result<Option<(Vec<u8>, Vec<u8>)>> {
  if prefix.is_empty() {
    return Ok(None);
  }
  Ok(Some(version_list_prefix_bounds_checked(bucket_id, prefix)?))
}

fn version_list_prefix_end(bucket_id: u64, prefix: &str) -> S3Result<Vec<u8>> {
  let (_, end) = version_list_prefix_bounds_checked(bucket_id, prefix)?;
  Ok(end)
}

/// Encodes a listing cursor as an opaque continuation token.
///
/// The encoding is fixed (unpadded URL-safe base64) and independent of the `encoding-type`
/// display option, so the token contains no characters that interact with query-string
/// percent-encoding and survives a verbatim client round-trip.
fn encode_list_token(cursor: &str) -> String {
  byte_b64::encode_url(cursor.as_bytes())
}

/// Decodes a continuation token previously produced by [`encode_list_token`].
fn decode_list_token(token: &str) -> S3Result<String> {
  let raw = byte_b64::decode_url(token.as_bytes())
    .map_err(|_| S3Error::new(S3ErrCode::InvalidArgument, "invalid continuation-token"))?;
  String::from_utf8(raw)
    .map_err(|_| S3Error::new(S3ErrCode::InvalidArgument, "invalid continuation-token"))
}

fn parse_list_common(query: &QueryParams) -> S3Result<(Option<&str>, usize, bool)> {
  let delimiter = query.get("delimiter");
  if let Some(delim) = delimiter
    && (delim.is_empty() || delim.as_bytes().contains(&0))
  {
    return Err(S3Error::new(
      S3ErrCode::InvalidArgument,
      "invalid delimiter parameter",
    ));
  }
  let max_keys = match query.get("max-keys") {
    Some(raw) => raw
      .parse::<usize>()
      .map_err(|_| S3Error::new(S3ErrCode::InvalidArgument, "invalid max-keys"))?
      .min(MAX_LIST_KEYS),
    None => MAX_LIST_KEYS,
  };
  let url_encode = match query.get("encoding-type") {
    None => false,
    Some("url") => true,
    Some(_) => {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "unsupported encoding-type",
      ));
    }
  };
  Ok((delimiter, max_keys, url_encode))
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// `GET /{bucket}` — `ListObjects` (v1) and `ListObjectsV2` (v2) with `O(K log N)` delimiter skip-scan.
  pub async fn list_objects(
    &self,
    session: &AuthSession,
    bucket: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    self
      .list_objects_caller(CallerSession::signed(session), bucket, query)
      .await
  }

  pub(crate) async fn list_objects_caller(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    let prefix = query.get("prefix").unwrap_or("");
    let res = self
      .authorize_bucket_prefix_caller(
        caller,
        bucket,
        "s3:ListBucket",
        Some(prefix),
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let bucket_id = res.resource_id;
    let is_v2 = query.get("list-type") == Some("2");
    let (delimiter, max_keys, url_encode) = parse_list_common(query)?;

    let cont_token = query.get("continuation-token");
    let start_after = query.get("start-after");
    let marker = query.get("marker");
    let cursor_decoded = if is_v2 {
      match cont_token {
        // The query string is already percent-decoded; the token only needs its own
        // paired decode, never a second percent decode.
        Some(tok) => Some(decode_list_token(tok)?),
        None => start_after.map(str::to_owned),
      }
    } else {
      marker.map(str::to_owned)
    };

    let mut item_li: Vec<ObjectXmlEntry> = Vec::new();
    let mut common_li: Vec<String> = Vec::new();
    let mut common_seen: HashSet<String> = HashSet::new();
    let mut last_cursor_kind: Option<LastListCursor> = None;
    let mut is_truncated = false;

    if max_keys > 0 {
      let kv = self.plane.store();
      let cursor_lower = cursor_decoded
        .as_deref()
        .map(|cur| version_list_object_range(bucket_id, cur).1);
      let prefix_bounds = version_list_prefix_range(bucket_id, prefix)?;
      let (mut lower, upper) = intersect_list_bounds(
        version_list_bucket_range(bucket_id),
        prefix_bounds,
        cursor_lower,
      );
      let mut prev_obj_key = String::new();
      let mut prev_obj_prefix = Vec::new();
      let mut has_prev_obj = false;
      let mut scan_batch = KvBatch::new();

      'outer: loop {
        if lower >= upper {
          break;
        }
        let need = max_keys
          .saturating_sub(item_li.len() + common_li.len())
          .saturating_add(1)
          .clamp(MIN_SCAN_BATCH, SCAN_BATCH_CAP);
        scan_batch.clear();
        let status = kv
          .scan_into(
            &KeyRange::forward(take(&mut lower), upper.clone(), need),
            None,
            &mut scan_batch,
            None,
          )
          .await?;
        let Some((batch_last_key, _)) = scan_batch.iter().next_back() else {
          break;
        };
        let mut advanced_by_skip = false;
        let mut skip_floor: Option<Vec<u8>> = None;

        for (raw_key, raw_val) in scan_batch.iter() {
          if let Some(floor) = skip_floor.as_deref() {
            if raw_key < floor {
              continue;
            }
            skip_floor = None;
          }
          if has_prev_obj
            && raw_key.len() > VERSION_LIST_TRAILER_BYTES
            && &raw_key[..raw_key.len() - VERSION_LIST_TRAILER_BYTES] == prev_obj_prefix.as_slice()
          {
            let skip = version_list_object_range(bucket_id, &prev_obj_key).1;
            if skip >= upper {
              break 'outer;
            }
            if batch_last_key >= skip.as_slice() {
              skip_floor = Some(skip);
              continue;
            }
            if !status.has_more() {
              break 'outer;
            }
            lower = skip;
            advanced_by_skip = true;
            break;
          }

          let Some(parts) = decode_version_list_parts_cow(raw_key) else {
            return Err(S3Error::new(
              S3ErrCode::InternalError,
              "corrupt VersionList key",
            ));
          };
          if parts.bucket_id != bucket_id || !parts.key.starts_with(prefix) {
            break 'outer;
          }
          prev_obj_key.clear();
          prev_obj_key.push_str(&parts.key);
          prev_obj_prefix.clear();
          if raw_key.len() > VERSION_LIST_TRAILER_BYTES {
            prev_obj_prefix
              .extend_from_slice(&raw_key[..raw_key.len() - VERSION_LIST_TRAILER_BYTES]);
          }
          has_prev_obj = true;

          let entry: VersionListEntry = decode_cfg_exact(raw_val)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;
          if entry.is_delete_marker() {
            let skip = version_list_object_range(bucket_id, &parts.key).1;
            if skip >= upper {
              break 'outer;
            }
            if batch_last_key >= skip.as_slice() {
              skip_floor = Some(skip);
              continue;
            }
            if !status.has_more() {
              break 'outer;
            }
            lower = skip;
            advanced_by_skip = true;
            break;
          }

          if let Some(delim) = delimiter {
            let rest = &parts.key[prefix.len()..];
            if let Some(pos) = rest.find(delim) {
              let mut common = String::with_capacity(prefix.len() + pos + delim.len());
              common.push_str(prefix);
              common.push_str(&rest[..pos]);
              common.push_str(delim);
              let skip = version_list_prefix_end(bucket_id, &common)?;
              let past_cursor = common_prefix_past_cursor(&common, cursor_decoded.as_deref());
              if past_cursor && !common_seen.contains(common.as_str()) {
                if item_li.len() + common_li.len() >= max_keys {
                  is_truncated = true;
                  break 'outer;
                }
                common_seen.insert(common.clone());
                common_li.push(common);
                last_cursor_kind = Some(LastListCursor::Common);
              }
              if skip >= upper {
                break 'outer;
              }
              // Continue scanning past the collapsed prefix instead of probing 1 raw key so
              // trailing delete markers (and their older versions) do not set IsTruncated.
              if batch_last_key >= skip.as_slice() {
                skip_floor = Some(skip);
                continue;
              }
              if !status.has_more() {
                break 'outer;
              }
              lower = skip;
              advanced_by_skip = true;
              break;
            }
          }
          if item_li.len() + common_li.len() >= max_keys {
            is_truncated = true;
            break 'outer;
          }
          let etag = format_etag_bytes(&entry.etag, entry.multipart_parts);
          last_cursor_kind = Some(LastListCursor::Item);
          item_li.push(ObjectXmlEntry {
            key: parts.key.into_owned(),
            updated_ms: parts.hlc_ms,
            etag,
            size_byte: entry.size_byte,
          });
        }
        if !advanced_by_skip {
          if !status.has_more() {
            break;
          }
          lower.clear();
          lower.extend_from_slice(batch_last_key);
          lower.push(0);
        }
      }
    }

    let next_tok = if is_truncated {
      let cursor = match last_cursor_kind {
        Some(LastListCursor::Item) => item_li.last().map(|item| item.key.as_str()),
        Some(LastListCursor::Common) => common_li.last().map(String::as_str),
        None => None,
      };
      cursor.map(|c| {
        if is_v2 {
          encode_list_token(c)
        } else {
          c.to_owned()
        }
      })
    } else {
      None
    };
    let owner_str = (is_v2 && query.get("fetch-owner") == Some("true"))
      .then(|| format!("tenant-{}", caller.session.tenant_id.get()));
    let xml = render_list_objects(&ListObjectsXml {
      bucket,
      prefix,
      delimiter,
      max_keys,
      is_v2,
      is_truncated,
      marker_or_start_after: if is_v2 { start_after } else { marker },
      continuation_token: cont_token,
      next_token: next_tok.as_deref(),
      url_encode,
      owner_id: owner_str.as_deref(),
      item_li: &item_li,
      common_prefix_li: &common_li,
    });
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }

  pub(crate) async fn list_object_versions_caller(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
    query: &QueryParams,
  ) -> S3Result<Response> {
    let prefix = query.get("prefix").unwrap_or("");
    let res = self
      .authorize_bucket_prefix_caller(
        caller,
        bucket,
        "s3:ListBucketVersions",
        Some(prefix),
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let bucket_id = res.resource_id;
    let (delimiter, max_keys, url_encode) = parse_list_common(query)?;
    let key_marker = query.get("key-marker").filter(|s| !s.is_empty());
    let version_id_marker = query.get("version-id-marker").filter(|s| !s.is_empty());
    if version_id_marker.is_some() && key_marker.is_none() {
      return Err(S3Error::new(
        S3ErrCode::InvalidArgument,
        "version-id-marker requires key-marker",
      ));
    }
    let vim_coords = match version_id_marker {
      None | Some("null") => None,
      Some(vim) => Some(
        parse_version_id(vim)
          .ok_or_else(|| S3Error::new(S3ErrCode::InvalidArgument, "invalid version-id-marker"))?,
      ),
    };

    let mut item_li: Vec<VersionXmlEntry> = Vec::new();
    let mut common_li: Vec<String> = Vec::new();
    let mut common_seen: HashSet<String> = HashSet::new();
    let mut last_cursor_kind: Option<LastListCursor> = None;
    let mut is_truncated = false;

    if max_keys > 0 {
      let kv = self.plane.store();
      let cursor_lower = if let Some(km) = key_marker {
        match version_id_marker {
          Some("null") => {
            let vm_key = version_meta_key(bucket_id, km, "null");
            if let Some(raw) = kv.get(&vm_key, None, None).await? {
              let vm: ObjectVersionMeta = decode_row_exact(&raw).map_err(|_| {
                S3Error::new(
                  S3ErrCode::InvalidArgument,
                  "corrupt version-id-marker target",
                )
              })?;
              if !vm.is_null_version() {
                return Err(S3Error::new(
                  S3ErrCode::InvalidArgument,
                  "version-id-marker does not reference a null version",
                ));
              }
              let mut bound = version_list_key(bucket_id, km, vm.hlc_ms, vm.hlc_logical, vm.seq);
              bound.push(0);
              Some(bound)
            } else if let Some((cur, ex_opt)) = self.load_current_object(bucket_id, km).await? {
              let is_unversioned = match ex_opt.as_ref() {
                Some(ex) => {
                  ex.stored_version(cur.updated_ms, cur.version_seq) == StoredVersionId::Unversioned
                }
                None => {
                  self.load_versioning_state(bucket_id).await? == BucketVersioningState::Unversioned
                }
              };
              if !is_unversioned {
                return Err(S3Error::new(
                  S3ErrCode::InvalidArgument,
                  "version-id-marker does not reference a null version",
                ));
              }
              let hlc_ms = if cur.hlc_physical_ms != 0 {
                cur.hlc_physical_ms
              } else {
                cur.updated_ms
              };
              let mut bound =
                version_list_key(bucket_id, km, hlc_ms, cur.hlc_logical, cur.version_seq);
              bound.push(0);
              Some(bound)
            } else {
              return Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "version-id-marker does not reference a null version",
              ));
            }
          }
          Some(_) => {
            let Some((hlc_ms, hlc_logical, seq)) = vim_coords else {
              return Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "invalid version-id-marker",
              ));
            };
            let mut bound = version_list_key(bucket_id, km, hlc_ms, hlc_logical, seq);
            bound.push(0);
            Some(bound)
          }
          None => Some(version_list_object_range(bucket_id, km).1),
        }
      } else {
        None
      };
      let prefix_bounds = version_list_prefix_range(bucket_id, prefix)?;
      let (mut lower, upper) = intersect_list_bounds(
        version_list_bucket_range(bucket_id),
        prefix_bounds,
        cursor_lower,
      );

      let mut cur_key = String::new();
      let mut has_cur_key = false;
      let mut checked_resume_latest = !(key_marker.is_some() && version_id_marker.is_some());
      let mut scan_batch = KvBatch::new();

      'outer: loop {
        if lower >= upper {
          break;
        }
        let need = max_keys
          .saturating_sub(item_li.len() + common_li.len())
          .saturating_add(1)
          .clamp(MIN_SCAN_BATCH, SCAN_BATCH_CAP);
        scan_batch.clear();
        let status = kv
          .scan_into(
            &KeyRange::forward(take(&mut lower), upper.clone(), need),
            None,
            &mut scan_batch,
            None,
          )
          .await?;
        let Some((batch_last_key, _)) = scan_batch.iter().next_back() else {
          break;
        };
        let mut advanced_by_skip = false;
        let mut skip_floor: Option<Vec<u8>> = None;

        for (raw_key, raw_val) in scan_batch.iter() {
          if let Some(floor) = skip_floor.as_deref() {
            if raw_key < floor {
              continue;
            }
            skip_floor = None;
          }
          let Some(parts) = decode_version_list_parts_cow(raw_key) else {
            return Err(S3Error::new(
              S3ErrCode::InternalError,
              "corrupt VersionList key",
            ));
          };
          if parts.bucket_id != bucket_id || !parts.key.starts_with(prefix) {
            break 'outer;
          }

          let entry: VersionListEntry = decode_cfg_exact(raw_val)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;

          if let Some(delim) = delimiter {
            let rest = &parts.key[prefix.len()..];
            if let Some(pos) = rest.find(delim) {
              let mut common = String::with_capacity(prefix.len() + pos + delim.len());
              common.push_str(prefix);
              common.push_str(&rest[..pos]);
              common.push_str(delim);
              let skip = version_list_prefix_end(bucket_id, &common)?;
              let past_cursor = common_prefix_past_cursor(&common, key_marker);
              if past_cursor && !common_seen.contains(common.as_str()) {
                if item_li.len() + common_li.len() >= max_keys {
                  is_truncated = true;
                  break 'outer;
                }
                common_seen.insert(common.clone());
                common_li.push(common);
                last_cursor_kind = Some(LastListCursor::Common);
              }
              if skip >= upper {
                break 'outer;
              }
              if past_cursor && item_li.len() + common_li.len() >= max_keys {
                let probe = kv
                  .scan(&KeyRange::forward(skip, upper.clone(), 1), None, None)
                  .await?;
                is_truncated = probe.into_iter().any(|p| {
                  matches!(
                    decode_version_list_parts_cow(&p.key),
                    Some(parts) if parts.bucket_id == bucket_id && parts.key.starts_with(prefix)
                  )
                });
                break 'outer;
              }
              if batch_last_key >= skip.as_slice() {
                skip_floor = Some(skip);
                continue;
              }
              lower = skip;
              advanced_by_skip = true;
              break;
            }
          }

          if item_li.len() + common_li.len() >= max_keys {
            is_truncated = true;
            break 'outer;
          }
          let vid_str = entry.version_id_str(parts.hlc_ms, parts.hlc_logical, parts.seq);
          let key = parts.key.into_owned();
          let mut is_latest = !has_cur_key || cur_key.as_str() != key.as_str();
          if is_latest {
            cur_key.clear();
            cur_key.push_str(&key);
            has_cur_key = true;
            if !checked_resume_latest {
              checked_resume_latest = true;
              if key_marker == Some(key.as_str()) {
                let probe = kv
                  .scan(
                    &KeyRange::forward(
                      version_list_object_range(bucket_id, &key).0,
                      raw_key.to_vec(),
                      1,
                    ),
                    None,
                    None,
                  )
                  .await?;
                is_latest = probe.is_empty();
              }
            }
          }
          let etag = if entry.is_delete_marker() {
            String::new()
          } else {
            entry.etag_str()
          };
          last_cursor_kind = Some(LastListCursor::Item);
          item_li.push(VersionXmlEntry {
            key,
            version_id: vid_str,
            is_latest,
            updated_ms: parts.hlc_ms,
            etag,
            size_byte: entry.size_byte,
            is_delete_marker: entry.is_delete_marker(),
          });
        }
        if !advanced_by_skip {
          if !status.has_more() {
            break;
          }
          lower.clear();
          lower.extend_from_slice(batch_last_key);
          lower.push(0);
        }
      }
    }

    let (next_key_marker, next_vid_marker) = if is_truncated {
      match last_cursor_kind {
        Some(LastListCursor::Item) => (
          item_li.last().map(|item| item.key.as_str()),
          item_li.last().map(|item| item.version_id.as_str()),
        ),
        Some(LastListCursor::Common) => (common_li.last().map(String::as_str), None),
        None => (None, None),
      }
    } else {
      (None, None)
    };

    let xml = render_list_object_versions(&ListVersionsXml {
      bucket,
      prefix,
      delimiter,
      key_marker,
      version_id_marker,
      next_key_marker,
      next_version_id_marker: next_vid_marker,
      max_keys,
      is_truncated,
      url_encode,
      item_li: &item_li,
      common_prefix_li: &common_li,
    });
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }
}
