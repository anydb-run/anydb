//! S3 XML serialization, lightweight request parsing, and ISO-8601 / IMF-fixdate formatting.

use core::{fmt::Write as _, str::from_utf8};

use aws_sigv4::uri_encode;
use civil_date::{format_http_date_gmt, parse_hms, parse_month_abbrev};
use itoa::Buffer;

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  post_policy::parse_iso8601_utc_secs,
};

pub(crate) const S3_XMLNS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

/// Escapes special XML characters inside element text or attribute values.
#[must_use]
pub fn escape_xml(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len() + 8);
  for ch in raw.chars() {
    match ch {
      '&' => out.push_str("&amp;"),
      '<' => out.push_str("&lt;"),
      '>' => out.push_str("&gt;"),
      '"' => out.push_str("&quot;"),
      '\'' => out.push_str("&apos;"),
      c => out.push(c),
    }
  }
  out
}

/// Unescapes standard XML entities inside element text.
#[must_use]
pub fn unescape_xml(raw: &str) -> String {
  if !raw.contains('&') {
    return raw.to_owned();
  }
  let mut out = String::with_capacity(raw.len());
  let mut rest = raw;
  while let Some(amp) = rest.find('&') {
    out.push_str(&rest[..amp]);
    let after = &rest[amp..];
    if let Some(semi) = after.find(';') {
      let entity = &after[1..semi];
      match entity {
        "amp" => out.push('&'),
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "quot" => out.push('"'),
        "apos" => out.push('\''),
        _ if entity.starts_with("#x") || entity.starts_with("#X") => {
          if let Ok(code) = u32::from_str_radix(&entity[2..], 16)
            && let Some(ch) = char::from_u32(code)
          {
            out.push(ch);
          } else {
            out.push_str(&after[..=semi]);
          }
        }
        _ if entity.starts_with('#') => {
          if let Ok(code) = entity[1..].parse::<u32>()
            && let Some(ch) = char::from_u32(code)
          {
            out.push(ch);
          } else {
            out.push_str(&after[..=semi]);
          }
        }
        _ => out.push_str(&after[..=semi]),
      }
      rest = &after[semi + 1..];
    } else {
      out.push_str(after);
      rest = "";
    }
  }
  out.push_str(rest);
  out
}

/// UTC conversion helpers re-exported from `aws_sigv4`.
pub use aws_sigv4::{unix_secs_from_utc, utc_components_from_secs};

/// Formats epoch milliseconds as ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SS.000Z`).
#[must_use]
pub fn format_iso8601_ms(ms: u64) -> String {
  let secs = i64::try_from(ms / 1_000).unwrap_or(0);
  let millis = ms % 1_000;
  let (year, month, day, hour, minute, second, _) = utc_components_from_secs(secs);
  let mut out = String::with_capacity(28);
  let _ = write!(
    out,
    "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
  );
  out
}

/// Formats epoch milliseconds as an HTTP IMF-fixdate header (`Thu, 01 Jan 1970 00:00:00 GMT`).
#[must_use]
pub fn format_http_date_ms(ms: u64) -> String {
  let mut out = String::with_capacity(29);
  let _ = format_http_date_gmt(ms, &mut out);
  out
}

/// Listed bucket summary for `ListAllMyBucketsResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketXmlEntry {
  /// Bucket name.
  pub name: String,
  /// Creation timestamp in epoch ms.
  pub created_ms: u64,
}

/// Renders `ListAllMyBucketsResult` XML (`GET /`).
#[must_use]
pub fn render_list_buckets(owner_id: &str, bucket_li: &[BucketXmlEntry]) -> String {
  let mut out = String::with_capacity(256 + bucket_li.len() * 96);
  out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
  let _ = write!(
    out,
    "<ListAllMyBucketsResult xmlns=\"{S3_XMLNS}\"><Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner><Buckets>",
    escape_xml(owner_id),
    escape_xml(owner_id),
  );
  for b in bucket_li {
    let _ = write!(
      out,
      "<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>",
      escape_xml(&b.name),
      format_iso8601_ms(b.created_ms),
    );
  }
  out.push_str("</Buckets></ListAllMyBucketsResult>");
  out
}

/// Listed object summary for `ListBucketResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectXmlEntry {
  /// Object key.
  pub key: String,
  /// Last modified timestamp in epoch ms.
  pub updated_ms: u64,
  /// Formatted ETag without surrounding quotes.
  pub etag: String,
  /// Object byte size.
  pub size_byte: u64,
}

/// Inputs for rendering `ListObjects` (v1) and `ListObjectsV2` (v2) XML.
pub struct ListObjectsXml<'a> {
  /// Bucket name.
  pub bucket: &'a str,
  /// Prefix filter.
  pub prefix: &'a str,
  /// Optional delimiter.
  pub delimiter: Option<&'a str>,
  /// Maximum keys requested.
  pub max_keys: usize,
  /// Whether `list-type=2` was requested.
  pub is_v2: bool,
  /// Whether more items exist beyond this page.
  pub is_truncated: bool,
  /// V1 `Marker` or V2 `StartAfter`.
  pub marker_or_start_after: Option<&'a str>,
  /// V2 `ContinuationToken` echo.
  pub continuation_token: Option<&'a str>,
  /// Next pagination cursor (`NextContinuationToken` opaque token for V2, last key for V1).
  ///
  /// Rendered with XML escaping only, never with the `encoding-type` display transform.
  pub next_token: Option<&'a str>,
  /// Whether `encoding-type=url` was requested.
  pub url_encode: bool,
  /// Optional owner id included when `fetch-owner=true`.
  pub owner_id: Option<&'a str>,
  /// Object entries.
  pub item_li: &'a [ObjectXmlEntry],
  /// Folded common prefix strings.
  pub common_prefix_li: &'a [String],
}

pub(crate) fn fmt_xml_val(raw: &str, url_encode: bool) -> String {
  if url_encode {
    escape_xml(&uri_encode(raw, false))
  } else {
    escape_xml(raw)
  }
}

/// Renders `ListBucketResult` XML for `ListObjects` and `ListObjectsV2`.
#[must_use]
pub fn render_list_objects(spec: &ListObjectsXml<'_>) -> String {
  let mut out = String::with_capacity(512 + spec.item_li.len() * 192);
  let mut ibuf = Buffer::new();
  out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
  let _ = write!(
    out,
    "<ListBucketResult xmlns=\"{S3_XMLNS}\"><Name>{}</Name><Prefix>{}</Prefix>",
    escape_xml(spec.bucket),
    fmt_xml_val(spec.prefix, spec.url_encode),
  );
  if spec.url_encode {
    out.push_str("<EncodingType>url</EncodingType>");
  }
  if spec.is_v2 {
    if let Some(tok) = spec.continuation_token {
      let _ = write!(
        out,
        "<ContinuationToken>{}</ContinuationToken>",
        escape_xml(tok)
      );
    }
    if let Some(sa) = spec.marker_or_start_after {
      let _ = write!(
        out,
        "<StartAfter>{}</StartAfter>",
        fmt_xml_val(sa, spec.url_encode)
      );
    }
    let key_cnt = spec.item_li.len() + spec.common_prefix_li.len();
    let _ = write!(out, "<KeyCount>{}</KeyCount>", ibuf.format(key_cnt));
  } else {
    let marker = spec.marker_or_start_after.unwrap_or("");
    let _ = write!(
      out,
      "<Marker>{}</Marker>",
      fmt_xml_val(marker, spec.url_encode)
    );
  }
  let _ = write!(out, "<MaxKeys>{}</MaxKeys>", ibuf.format(spec.max_keys));
  if let Some(delim) = spec.delimiter {
    let _ = write!(
      out,
      "<Delimiter>{}</Delimiter>",
      fmt_xml_val(delim, spec.url_encode)
    );
  }
  let _ = write!(
    out,
    "<IsTruncated>{}</IsTruncated>",
    if spec.is_truncated { "true" } else { "false" }
  );
  if spec.is_truncated
    && let Some(next) = spec.next_token
  {
    if spec.is_v2 {
      let _ = write!(
        out,
        "<NextContinuationToken>{}</NextContinuationToken>",
        escape_xml(next)
      );
    } else {
      let _ = write!(out, "<NextMarker>{}</NextMarker>", escape_xml(next));
    }
  }
  for item in spec.item_li {
    let _ = write!(
      out,
      "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>&quot;{}&quot;</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass>",
      fmt_xml_val(&item.key, spec.url_encode),
      format_iso8601_ms(item.updated_ms),
      escape_xml(&item.etag),
      ibuf.format(item.size_byte),
    );
    if let Some(owner) = spec.owner_id {
      let esc = escape_xml(owner);
      let _ = write!(
        out,
        "<Owner><ID>{esc}</ID><DisplayName>{esc}</DisplayName></Owner>"
      );
    }
    out.push_str("</Contents>");
  }
  for cp in spec.common_prefix_li {
    let _ = write!(
      out,
      "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
      fmt_xml_val(cp, spec.url_encode)
    );
  }
  out.push_str("</ListBucketResult>");
  out
}

/// Renders `CopyObjectResult` XML (`PUT /{bucket}/{key}` with `x-amz-copy-source`).
#[must_use]
pub fn render_copy_object(updated_ms: u64, etag: &str) -> String {
  format!(
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
     <CopyObjectResult xmlns=\"{S3_XMLNS}\"><LastModified>{}</LastModified><ETag>&quot;{}&quot;</ETag></CopyObjectResult>",
    format_iso8601_ms(updated_ms),
    escape_xml(etag),
  )
}

/// Deleted object receipt entry rendered inside `DeleteResult`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedXmlEntry {
  /// Deleted object key.
  pub key: String,
  /// Deleted version id (when versioned).
  pub version_id: Option<String>,
  /// Whether a delete marker was created or deleted.
  pub delete_marker: bool,
  /// Delete marker version id.
  pub delete_marker_version_id: Option<String>,
}

/// Renders `DeleteResult` XML (`POST /{bucket}?delete`).
#[must_use]
pub fn render_delete_objects(
  quiet: bool,
  deleted_li: &[DeletedXmlEntry],
  err_li: &[(String, S3ErrCode, String)],
) -> String {
  let mut out = String::with_capacity(128 + deleted_li.len() * 64);
  out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
  let _ = write!(out, "<DeleteResult xmlns=\"{S3_XMLNS}\">");
  if !quiet {
    for item in deleted_li {
      let _ = write!(out, "<Deleted><Key>{}</Key>", escape_xml(&item.key));
      if let Some(vid) = &item.version_id {
        let _ = write!(out, "<VersionId>{}</VersionId>", escape_xml(vid));
      }
      if item.delete_marker {
        out.push_str("<DeleteMarker>true</DeleteMarker>");
      }
      if let Some(dmv) = &item.delete_marker_version_id {
        let _ = write!(
          out,
          "<DeleteMarkerVersionId>{}</DeleteMarkerVersionId>",
          escape_xml(dmv)
        );
      }
      out.push_str("</Deleted>");
    }
  }
  for (key, code, msg) in err_li {
    let _ = write!(
      out,
      "<Error><Key>{}</Key><Code>{}</Code><Message>{}</Message></Error>",
      escape_xml(key),
      code.as_str(),
      escape_xml(msg),
    );
  }
  out.push_str("</DeleteResult>");
  out
}

pub use crate::xml_version::{
  CompletePartReq, ListPartsXml, ListUploadsXml, PartXmlEntry, UploadXmlEntry,
  parse_complete_multipart_xml, render_complete_multipart, render_create_multipart,
  render_list_parts, render_list_uploads,
};

/// One target object inside `DeleteObjects`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteTarget {
  /// Object key.
  pub key: String,
  /// Optional target version id.
  pub version_id: Option<String>,
}

/// Parsed `POST /{bucket}?delete` request body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteObjectsReq {
  /// Whether to suppress `<Deleted>` items in the response.
  pub quiet: bool,
  /// Object targets requested for deletion.
  pub target_li: Vec<DeleteTarget>,
}

fn reject_unsafe_xml_decls(xml: &str) -> S3Result<()> {
  let bytes = xml.as_bytes();
  let mut pos = 0usize;
  while let Some(rel) = xml[pos..].find('<') {
    let lt = pos + rel;
    let tail = &bytes[lt..];
    if tail.get(1) == Some(&b'!')
      && (tail
        .get(..9)
        .is_some_and(|s| s.eq_ignore_ascii_case(b"<!doctype"))
        || tail
          .get(..8)
          .is_some_and(|s| s.eq_ignore_ascii_case(b"<!entity")))
    {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "DOCTYPE and ENTITY declarations are forbidden",
      ));
    }
    pos = lt + 1;
  }
  Ok(())
}

fn skip_comment_or_cdata(xml: &str, pos: usize) -> S3Result<Option<usize>> {
  let rest = &xml[pos..];
  if let Some(after) = rest.strip_prefix("<!--") {
    let Some(end) = after.find("-->") else {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "unclosed XML comment",
      ));
    };
    return Ok(Some(pos + 4 + end + 3));
  }
  if let Some(after) = rest.strip_prefix("<![CDATA[") {
    let Some(end) = after.find("]]>") else {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "unclosed XML CDATA section",
      ));
    };
    return Ok(Some(pos + 9 + end + 3));
  }
  Ok(None)
}

fn find_tag_end(xml: &str, start: usize) -> S3Result<usize> {
  let bytes = xml.as_bytes();
  let mut quote: Option<u8> = None;
  let mut i = start;
  while i < bytes.len() {
    let b = bytes[i];
    match quote {
      Some(q) if b == q => quote = None,
      Some(_) => {}
      None if b == b'"' || b == b'\'' => quote = Some(b),
      None if b == b'>' => return Ok(i),
      None => {}
    }
    i += 1;
  }
  Err(S3Error::new(S3ErrCode::MalformedXml, "unclosed XML tag"))
}

fn is_tag_boundary(b: Option<u8>) -> bool {
  matches!(b, Some(b'>' | b' ' | b'\t' | b'\r' | b'\n' | b'/'))
}

fn extract_matching_element<'a>(
  xml: &'a str,
  lt: usize,
  tag_bytes: &[u8],
) -> S3Result<Option<(&'a str, usize)>> {
  let bytes = xml.as_bytes();
  let after_lt = &bytes[lt + 1..];
  if !(after_lt.starts_with(tag_bytes) && is_tag_boundary(after_lt.get(tag_bytes.len()).copied())) {
    return Ok(None);
  }
  let gt = find_tag_end(xml, lt + 1 + tag_bytes.len())?;
  if gt > lt && bytes[gt - 1] == b'/' {
    return Ok(Some(("", gt + 1)));
  }
  let body_start = gt + 1;
  let mut j = body_start;
  let mut depth = 1usize;
  while j < bytes.len() && depth > 0 {
    let Some(inner_rel) = xml[j..].find('<') else {
      break;
    };
    let inner_lt = j + inner_rel;
    if let Some(next_j) = skip_comment_or_cdata(xml, inner_lt)? {
      j = next_j;
      continue;
    }
    let after_inner = &bytes[inner_lt + 1..];
    if after_inner.first().copied() == Some(b'/') && after_inner[1..].starts_with(tag_bytes) {
      let after_name = &xml[inner_lt + 2 + tag_bytes.len()..];
      let trimmed = after_name.trim_start_matches([' ', '\t', '\r', '\n']);
      if trimmed.starts_with('>') {
        let close_gt = inner_lt + 2 + tag_bytes.len() + (after_name.len() - trimmed.len());
        depth -= 1;
        if depth == 0 {
          return Ok(Some((&xml[body_start..inner_lt], close_gt + 1)));
        }
        j = close_gt + 1;
        continue;
      }
    } else if after_inner.starts_with(tag_bytes)
      && is_tag_boundary(after_inner.get(tag_bytes.len()).copied())
    {
      let inner_gt = find_tag_end(xml, inner_lt + 1 + tag_bytes.len())?;
      if inner_gt > inner_lt && bytes[inner_gt - 1] != b'/' {
        depth += 1;
      }
      j = inner_gt + 1;
      continue;
    }
    j = inner_lt + 1;
  }
  Err(S3Error::new(
    S3ErrCode::MalformedXml,
    "missing closing XML tag",
  ))
}

/// Decodes UTF-8, runs a single-pass `<!DOCTYPE`/`<!ENTITY` check, validates the root element,
/// and returns its inner slice.
pub(crate) fn parse_xml_root<'a>(
  raw: &'a [u8],
  root_tag: &str,
  missing_msg: &'static str,
  utf8_msg: &'static str,
) -> S3Result<&'a str> {
  let text = from_utf8(raw).map_err(|_| S3Error::new(S3ErrCode::MalformedXml, utf8_msg))?;
  reject_unsafe_xml_decls(text)?;
  let text = text.strip_prefix('\u{feff}').unwrap_or(text);
  let bytes = text.as_bytes();
  let mut pos = 0usize;
  while pos < bytes.len() {
    while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
      pos += 1;
    }
    if pos >= bytes.len() || bytes[pos] != b'<' {
      break;
    }
    if let Some(next_pos) = skip_comment_or_cdata(text, pos)? {
      pos = next_pos;
      continue;
    }
    if text[pos..].starts_with("<?") {
      let Some(end) = text[pos + 2..].find("?>") else {
        return Err(S3Error::new(
          S3ErrCode::MalformedXml,
          "unclosed XML processing instruction",
        ));
      };
      pos += 2 + end + 2;
      continue;
    }
    if let Some((body, _)) = extract_matching_element(text, pos, root_tag.as_bytes())? {
      return Ok(body);
    }
    break;
  }
  Err(S3Error::new(S3ErrCode::MalformedXml, missing_msg))
}

fn scan_tag_blocks<'a>(xml: &'a str, tag: &str, first_only: bool) -> S3Result<Vec<&'a str>> {
  let bytes = xml.as_bytes();
  let tag_bytes = tag.as_bytes();
  let mut out = Vec::new();
  let mut i = 0usize;

  while i < bytes.len() {
    let Some(rel) = xml[i..].find('<') else {
      break;
    };
    let lt = i + rel;
    if let Some(next_i) = skip_comment_or_cdata(xml, lt)? {
      i = next_i;
      continue;
    }
    if let Some((body, next_i)) = extract_matching_element(xml, lt, tag_bytes)? {
      out.push(body);
      if first_only {
        break;
      }
      i = next_i;
    } else {
      i = lt + 1;
    }
  }
  Ok(out)
}

/// Extracts every top-level `<tag>...</tag>` (or self-closing `<tag/>`) inner slice in source order.
///
/// Caller must already have validated the root document via [`parse_xml_root`].
pub(crate) fn iter_tag_blocks<'a>(xml: &'a str, tag: &str) -> S3Result<Vec<&'a str>> {
  scan_tag_blocks(xml, tag, false)
}

/// Returns the direct child element names of a validated element body in source order.
pub(crate) fn direct_child_tags(xml: &str) -> S3Result<Vec<String>> {
  let bytes = xml.as_bytes();
  let mut names = Vec::new();
  let mut i = 0usize;
  while i < bytes.len() {
    let Some(rel) = xml[i..].find('<') else {
      break;
    };
    let lt = i + rel;
    if let Some(next_i) = skip_comment_or_cdata(xml, lt)? {
      i = next_i;
      continue;
    }
    let after_lt = &bytes[lt + 1..];
    if after_lt.starts_with(b"?") {
      let Some(end) = xml[lt + 2..].find("?>") else {
        return Err(S3Error::new(
          S3ErrCode::MalformedXml,
          "unclosed XML processing instruction",
        ));
      };
      i = lt + 2 + end + 2;
      continue;
    }
    if after_lt.is_empty() || after_lt[0] == b'/' || after_lt[0] == b'!' {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "unexpected XML markup",
      ));
    }
    let mut name_end = 0usize;
    while name_end < after_lt.len() && !is_tag_boundary(Some(after_lt[name_end])) {
      name_end += 1;
    }
    if name_end == 0 {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "missing XML tag name",
      ));
    }
    let name = from_utf8(&after_lt[..name_end])
      .map_err(|_| S3Error::new(S3ErrCode::MalformedXml, "invalid XML tag name"))?;
    let gt = find_tag_end(xml, lt + 1 + name_end)?;
    if gt > lt && bytes[gt - 1] == b'/' {
      names.push(name.to_owned());
      i = gt + 1;
      continue;
    }
    let Some((_, next_i)) = extract_matching_element(xml, lt, name.as_bytes())? else {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "malformed XML element",
      ));
    };
    names.push(name.to_owned());
    i = next_i;
  }
  Ok(names)
}

pub(crate) fn first_tag_text(xml: &str, tag: &str) -> S3Result<Option<String>> {
  let blocks = scan_tag_blocks(xml, tag, true)?;
  Ok(blocks.first().map(|raw| unescape_xml(raw.trim())))
}

/// Single-pass scanner for `<NotificationConfiguration>` body collecting `<CloudFunctionConfiguration>`
/// while rejecting unsupported target elements.
pub(crate) fn scan_notification_blocks<'a>(
  body: &'a str,
  unsupported_msg: &'static str,
) -> S3Result<Vec<&'a str>> {
  let bytes = body.as_bytes();
  let mut out = Vec::new();
  let mut i = 0usize;
  while i < bytes.len() {
    let Some(rel) = body[i..].find('<') else {
      break;
    };
    let lt = i + rel;
    if let Some(next_i) = skip_comment_or_cdata(body, lt)? {
      i = next_i;
      continue;
    }
    let after_lt = &bytes[lt + 1..];
    for bad in [
      b"QueueConfiguration".as_slice(),
      b"TopicConfiguration".as_slice(),
    ] {
      if after_lt.starts_with(bad) && is_tag_boundary(after_lt.get(bad.len()).copied()) {
        return Err(S3Error::new(S3ErrCode::InvalidArgument, unsupported_msg));
      }
    }
    if let Some((inner, next_i)) =
      extract_matching_element(body, lt, b"CloudFunctionConfiguration")?
    {
      out.push(inner);
      i = next_i;
    } else {
      i = lt + 1;
    }
  }
  Ok(out)
}

/// Parses `<Delete>` XML payload for `DeleteObjects`.
pub fn parse_delete_xml(raw: &[u8]) -> S3Result<DeleteObjectsReq> {
  let text = parse_xml_root(
    raw,
    "Delete",
    "missing <Delete> root",
    "XML payload must be UTF-8",
  )?;
  let quiet = first_tag_text(text, "Quiet")?.is_some_and(|v| v.eq_ignore_ascii_case("true"));
  let obj_blocks = iter_tag_blocks(text, "Object")?;
  if obj_blocks.is_empty() || obj_blocks.len() > 1_000 {
    return Err(S3Error::new(
      S3ErrCode::MalformedXml,
      "DeleteObjects requires 1..=1000 <Object> entries",
    ));
  }
  let mut target_li = Vec::with_capacity(obj_blocks.len());
  for block in obj_blocks {
    let Some(key) = first_tag_text(block, "Key")? else {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "missing <Key> inside <Object>",
      ));
    };
    if key.is_empty() {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "empty <Key> inside <Object>",
      ));
    }
    let version_id = first_tag_text(block, "VersionId")?.filter(|v| !v.is_empty());
    target_li.push(DeleteTarget { key, version_id });
  }
  Ok(DeleteObjectsReq { quiet, target_li })
}

/// Parses an HTTP-date (`IMF-fixdate`, `RFC 850`, `asctime`) or ISO-8601 UTC timestamp into Unix seconds.
pub fn parse_http_or_iso_secs(raw: &str) -> Option<i64> {
  let s = raw.trim();
  if s.is_empty() {
    return None;
  }
  if let Ok(iso) = parse_iso8601_utc_secs(s) {
    return Some(iso);
  }
  if let Some((_, rest)) = s.split_once(',') {
    let mut it = rest.split_whitespace();
    let tok = [
      it.next(),
      it.next(),
      it.next(),
      it.next(),
      it.next(),
      it.next(),
    ];
    let count = tok.iter().filter(|item| item.is_some()).count();
    if count == 5
      && let (Some(day_s), Some(mon_s), Some(year_s), Some(time_s), Some(gmt_s)) =
        (tok[0], tok[1], tok[2], tok[3], tok[4])
      && gmt_s.eq_ignore_ascii_case("GMT")
    {
      let day = day_s.parse::<u8>().ok()?;
      let month = parse_month_abbrev(mon_s)?;
      let year = year_s.parse::<i64>().ok()?;
      let (h, m, sec) = parse_hms(time_s)?;
      return unix_secs_from_utc(year, month, day, h, m, sec);
    }
    if count == 3
      && let (Some(first), Some(time_s), Some(gmt_s)) = (tok[0], tok[1], tok[2])
      && gmt_s.eq_ignore_ascii_case("GMT")
      && let Some((day_s, mon_year)) = first.split_once('-')
      && let Some((mon_s, year_s)) = mon_year.split_once('-')
      && !year_s.contains('-')
    {
      let day = day_s.parse::<u8>().ok()?;
      let month = parse_month_abbrev(mon_s)?;
      let y_short = year_s.parse::<i64>().ok()?;
      let year = if y_short < 70 {
        2000 + y_short
      } else {
        1900 + y_short
      };
      let (h, m, sec) = parse_hms(time_s)?;
      return unix_secs_from_utc(year, month, day, h, m, sec);
    }
  }
  let mut it = s.split_whitespace();
  let _weekday = it.next()?;
  let month_s = it.next()?;
  let day_s = it.next()?;
  let time_s = it.next()?;
  let year_s = it.next()?;
  if it.next().is_some() {
    return None;
  }
  let month = parse_month_abbrev(month_s)?;
  let day = day_s.parse::<u8>().ok()?;
  let (h, m, sec) = parse_hms(time_s)?;
  let year = year_s.parse::<i64>().ok()?;
  unix_secs_from_utc(year, month, day, h, m, sec)
}
