//! S3 object listing (`ListObjects`, `ListObjectsV2`, `ListObjectVersions`) with `O(K log N)` delimiter skip-scan.

use anydb_spi_kv::{CdcSource, KeyRange, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use hio::srv::{Response, StatusCode};
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::{CAP_S3_READ, QueryParams},
  error::{S3ErrCode, S3Error, S3Result},
  meta::{
    ObjectVersionMeta, S3Store, VersionListEntry, common_prefix_past_cursor,
    decode_version_list_key, decode_version_list_parts, format_etag_bytes, intersect_list_bounds,
    parse_version_id, version_list_bucket_range, version_list_key, version_list_object_range,
    version_list_prefix_bounds, version_meta_key,
  },
  policy_eval::CallerSession,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
  xml::{ListObjectsXml, ObjectXmlEntry, render_list_objects},
  xml_version::{ListVersionsXml, VersionXmlEntry, render_list_object_versions},
};

const MAX_LIST_KEYS: usize = 1_000;
const SCAN_BATCH_CAP: usize = 128;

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
    let mut last_cursor: Option<String> = None;
    let mut is_truncated = false;

    if max_keys > 0 {
      let kv = self.plane.store();
      let cursor_lower = cursor_decoded
        .as_deref()
        .map(|cur| version_list_object_range(bucket_id, cur).1);
      let (mut lower, upper) = intersect_list_bounds(
        version_list_bucket_range(bucket_id),
        (!prefix.is_empty())
          .then(|| version_list_prefix_bounds(bucket_id, prefix))
          .flatten(),
        cursor_lower,
      );
      let mut prev_obj_key: Option<String> = None;

      'outer: loop {
        if lower >= upper {
          break;
        }
        let need = max_keys
          .saturating_sub(item_li.len() + common_li.len())
          .saturating_add(1)
          .clamp(16, SCAN_BATCH_CAP);
        let batch = kv
          .scan(
            &KeyRange::forward(lower.clone(), upper.clone(), need),
            None,
            None,
          )
          .await?;
        if batch.is_empty() {
          break;
        }
        let batch_len = batch.len();
        let batch_last_key = batch.last().map(|p| p.key.clone()).unwrap_or_default();
        let mut advanced_by_skip = false;
        let mut last_raw_key = Vec::new();
        let mut skip_floor: Option<Vec<u8>> = None;
        for pair in batch {
          last_raw_key = pair.key.clone();
          if let Some(floor) = skip_floor.as_ref() {
            if &pair.key < floor {
              continue;
            }
            skip_floor = None;
          }
          let Some((row_bid, key, hlc_ms, ..)) = decode_version_list_parts(&pair.key) else {
            return Err(S3Error::new(
              S3ErrCode::InternalError,
              "corrupt VersionList key",
            ));
          };
          if row_bid != bucket_id || !key.starts_with(prefix) {
            break 'outer;
          }
          if prev_obj_key.as_deref() == Some(key.as_str()) {
            let skip = version_list_object_range(bucket_id, &key).1;
            if skip >= upper {
              break 'outer;
            }
            if batch_last_key >= skip {
              skip_floor = Some(skip);
              continue;
            }
            lower = skip;
            advanced_by_skip = true;
            break;
          }
          prev_obj_key = Some(key.clone());

          let entry: VersionListEntry = icode::decode(&pair.val)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;
          if entry.is_delete_marker() {
            let skip = version_list_object_range(bucket_id, &key).1;
            if skip >= upper {
              break 'outer;
            }
            if batch_last_key >= skip {
              skip_floor = Some(skip);
              continue;
            }
            lower = skip;
            advanced_by_skip = true;
            break;
          }

          if let Some(delim) = delimiter {
            let rest = &key[prefix.len()..];
            if let Some(pos) = rest.find(delim) {
              let mut common = String::with_capacity(prefix.len() + pos + delim.len());
              common.push_str(prefix);
              common.push_str(&rest[..pos]);
              common.push_str(delim);
              let past_cursor = common_prefix_past_cursor(&common, cursor_decoded.as_deref());
              if past_cursor && common_seen.insert(common.clone()) {
                if item_li.len() + common_li.len() >= max_keys {
                  is_truncated = true;
                  break 'outer;
                }
                common_li.push(common.clone());
                last_cursor = Some(common.clone());
              }
              let skip = version_list_prefix_bounds(bucket_id, &common)
                .map_or_else(Vec::new, |(_, end)| end);
              if skip.is_empty() || skip >= upper {
                break 'outer;
              }
              if past_cursor && item_li.len() + common_li.len() >= max_keys {
                let probe = kv
                  .scan(&KeyRange::forward(skip, upper.clone(), 1), None, None)
                  .await?;
                is_truncated = probe.into_iter().any(|p| {
                  matches!(
                    decode_version_list_key(&p.key),
                    Some((b, k)) if b == bucket_id && k.starts_with(prefix)
                  )
                });
                break 'outer;
              }
              if batch_last_key >= skip {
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
          let etag = format_etag_bytes(&entry.etag, entry.multipart_parts);
          last_cursor = Some(key.clone());
          item_li.push(ObjectXmlEntry {
            key,
            updated_ms: hlc_ms,
            etag,
            size_byte: entry.size_byte,
          });
        }
        if !advanced_by_skip {
          if batch_len < need {
            break;
          }
          last_raw_key.push(0);
          lower = last_raw_key;
        }
      }
    }

    let next_tok = if is_truncated {
      last_cursor.map(|cursor| {
        if is_v2 {
          encode_list_token(&cursor)
        } else {
          cursor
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
    let mut next_key_marker: Option<String> = None;
    let mut next_vid_marker: Option<String> = None;
    let mut is_truncated = false;

    if max_keys > 0 {
      let kv = self.plane.store();
      let cursor_lower = if let Some(km) = key_marker {
        match version_id_marker {
          Some("null") => {
            let vm_key = version_meta_key(bucket_id, km, "null");
            let Some(raw) = kv.get(&vm_key, None, None).await? else {
              return Err(S3Error::new(
                S3ErrCode::InvalidArgument,
                "version-id-marker does not reference a null version",
              ));
            };
            let vm: ObjectVersionMeta = icode::decode(&raw).map_err(|_| {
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
      let (mut lower, upper) = intersect_list_bounds(
        version_list_bucket_range(bucket_id),
        (!prefix.is_empty())
          .then(|| version_list_prefix_bounds(bucket_id, prefix))
          .flatten(),
        cursor_lower,
      );

      let mut cur_key: Option<String> = None;
      let mut checked_resume_latest = !(key_marker.is_some() && version_id_marker.is_some());

      'outer: loop {
        if lower >= upper {
          break;
        }
        let need = max_keys
          .saturating_sub(item_li.len() + common_li.len())
          .saturating_add(1)
          .clamp(16, SCAN_BATCH_CAP);
        let batch = kv
          .scan(
            &KeyRange::forward(lower.clone(), upper.clone(), need),
            None,
            None,
          )
          .await?;
        if batch.is_empty() {
          break;
        }
        let batch_len = batch.len();
        let batch_last_key = batch.last().map(|p| p.key.clone()).unwrap_or_default();
        let mut advanced_by_skip = false;
        let mut last_raw_key = Vec::new();
        let mut skip_floor: Option<Vec<u8>> = None;
        for pair in batch {
          last_raw_key = pair.key.clone();
          if let Some(floor) = skip_floor.as_ref() {
            if &pair.key < floor {
              continue;
            }
            skip_floor = None;
          }
          let Some((row_bid, key, hlc_ms, hlc_logical, seq)) = decode_version_list_parts(&pair.key)
          else {
            return Err(S3Error::new(
              S3ErrCode::InternalError,
              "corrupt VersionList key",
            ));
          };
          if row_bid != bucket_id || !key.starts_with(prefix) {
            break 'outer;
          }

          let entry: VersionListEntry = icode::decode(&pair.val)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;
          let vid_str = entry.version_id_str(hlc_ms, hlc_logical, seq);

          if let Some(delim) = delimiter {
            let rest = &key[prefix.len()..];
            if let Some(pos) = rest.find(delim) {
              let mut common = String::with_capacity(prefix.len() + pos + delim.len());
              common.push_str(prefix);
              common.push_str(&rest[..pos]);
              common.push_str(delim);
              let past_cursor = common_prefix_past_cursor(&common, key_marker);
              if past_cursor && common_seen.insert(common.clone()) {
                if item_li.len() + common_li.len() >= max_keys {
                  is_truncated = true;
                  break 'outer;
                }
                common_li.push(common.clone());
                next_key_marker = Some(common.clone());
                next_vid_marker = None;
              }
              let skip = version_list_prefix_bounds(bucket_id, &common)
                .map_or_else(Vec::new, |(_, end)| end);
              if skip.is_empty() || skip >= upper {
                break 'outer;
              }
              if past_cursor && item_li.len() + common_li.len() >= max_keys {
                let probe = kv
                  .scan(&KeyRange::forward(skip, upper.clone(), 1), None, None)
                  .await?;
                is_truncated = probe.into_iter().any(|p| {
                  matches!(
                    decode_version_list_key(&p.key),
                    Some((b, k)) if b == bucket_id && k.starts_with(prefix)
                  )
                });
                break 'outer;
              }
              if batch_last_key >= skip {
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
          let mut is_latest = cur_key.as_deref() != Some(key.as_str());
          if is_latest {
            cur_key = Some(key.clone());
            if !checked_resume_latest {
              checked_resume_latest = true;
              if key_marker == Some(key.as_str()) {
                let probe = kv
                  .scan(
                    &KeyRange::forward(
                      version_list_object_range(bucket_id, &key).0,
                      pair.key.clone(),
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
          next_key_marker = Some(key.clone());
          next_vid_marker = Some(vid_str.clone());
          item_li.push(VersionXmlEntry {
            key,
            version_id: vid_str,
            is_latest,
            updated_ms: hlc_ms,
            etag,
            size_byte: entry.size_byte,
            is_delete_marker: entry.is_delete_marker(),
          });
        }
        if !advanced_by_skip {
          if batch_len < need {
            break;
          }
          last_raw_key.push(0);
          lower = last_raw_key;
        }
      }
    }

    let xml = render_list_object_versions(&ListVersionsXml {
      bucket,
      prefix,
      delimiter,
      key_marker,
      version_id_marker,
      next_key_marker: if is_truncated {
        next_key_marker.as_deref()
      } else {
        None
      },
      next_version_id_marker: if is_truncated {
        next_vid_marker.as_deref()
      } else {
        None
      },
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
