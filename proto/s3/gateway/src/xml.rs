//! S3 XML serialization, lightweight request parsing, and ISO-8601 / IMF-fixdate formatting.

use core::{fmt::Write as _, ops::ControlFlow, str::from_utf8};

use aws_sigv4::uri_encode;
use civil_date::format_http_date_gmt;
use itoa::Buffer;

use crate::error::{S3ErrCode, S3Error, S3Result};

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
  parse_complete_multipart_xml, parse_http_or_iso_secs, render_complete_multipart,
  render_create_multipart, render_list_parts, render_list_uploads,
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

const MAX_XML_DEPTH: usize = 32;

#[inline]
fn malformed(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::MalformedXml, msg)
}

fn check_bang_decl(tail: &[u8]) -> S3Error {
  if tail
    .get(..9)
    .is_some_and(|s| s.eq_ignore_ascii_case(b"<!doctype"))
    || tail
      .get(..8)
      .is_some_and(|s| s.eq_ignore_ascii_case(b"<!entity"))
  {
    malformed("DOCTYPE and ENTITY declarations are forbidden")
  } else {
    malformed("unexpected XML declaration")
  }
}

fn skip_ws(bytes: &[u8], mut pos: usize) -> usize {
  while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
    pos += 1;
  }
  pos
}

fn skip_delimited(
  xml: &str,
  pos: usize,
  open: &str,
  close: &str,
  msg: &'static str,
) -> S3Result<Option<usize>> {
  let Some(after) = xml[pos..].strip_prefix(open) else {
    return Ok(None);
  };
  let Some(end) = after.find(close) else {
    return Err(malformed(msg));
  };
  Ok(Some(pos + open.len() + end + close.len()))
}

fn skip_comment_or_pi(xml: &str, pos: usize) -> S3Result<Option<usize>> {
  if let Some(next) = skip_delimited(xml, pos, "<!--", "-->", "unclosed XML comment")? {
    return Ok(Some(next));
  }
  skip_delimited(xml, pos, "<?", "?>", "unclosed XML processing instruction")
}

fn skip_comment_cdata_or_pi(xml: &str, pos: usize) -> S3Result<Option<usize>> {
  if let Some(next) = skip_comment_or_pi(xml, pos)? {
    return Ok(Some(next));
  }
  skip_delimited(xml, pos, "<![CDATA[", "]]>", "unclosed XML CDATA section")
}

fn is_tag_boundary(b: Option<u8>) -> bool {
  matches!(b, Some(b'>' | b' ' | b'\t' | b'\r' | b'\n' | b'/'))
}

fn parse_tag_name(xml: &str, start: usize) -> S3Result<(&str, usize)> {
  let bytes = xml.as_bytes();
  let mut end = start;
  while end < bytes.len() && !is_tag_boundary(Some(bytes[end])) {
    if matches!(bytes[end], b'<' | b'"' | b'\'') {
      return Err(malformed("invalid XML tag name"));
    }
    end += 1;
  }
  if end == start {
    return Err(malformed("missing XML tag name"));
  }
  Ok((&xml[start..end], end))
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
      None if b == b'<' => return Err(malformed("unexpected '<' inside XML tag")),
      None if b == b'>' => return Ok(i),
      None => {}
    }
    i += 1;
  }
  Err(malformed("unclosed XML tag"))
}

fn parse_close_tag(xml: &str, lt: usize) -> S3Result<(&str, usize)> {
  let bytes = xml.as_bytes();
  let (name, name_end) = parse_tag_name(xml, lt + 2)?;
  let gt = skip_ws(bytes, name_end);
  if bytes.get(gt) != Some(&b'>') {
    return Err(malformed("malformed closing XML tag"));
  }
  Ok((name, gt + 1))
}

fn extract_any_element<'a>(xml: &'a str, lt: usize) -> S3Result<(&'a str, &'a str, usize)> {
  let bytes = xml.as_bytes();
  let (name, name_end) = parse_tag_name(xml, lt + 1)?;
  let gt = find_tag_end(xml, name_end)?;
  if gt > lt && bytes[gt - 1] == b'/' {
    return Ok((name, "", gt + 1));
  }
  let body_start = gt + 1;
  let mut j = body_start;
  let mut depth = 1usize;
  while j < bytes.len() && depth > 0 {
    let Some(rel) = xml[j..].find('<') else {
      break;
    };
    let inner_lt = j + rel;
    if let Some(next_j) = skip_comment_cdata_or_pi(xml, inner_lt)? {
      j = next_j;
      continue;
    }
    if bytes.get(inner_lt + 1) == Some(&b'/') {
      let (_cname, next_j) = parse_close_tag(xml, inner_lt)?;
      depth -= 1;
      if depth == 0 {
        return Ok((name, &xml[body_start..inner_lt], next_j));
      }
      j = next_j;
      continue;
    }
    if bytes.get(inner_lt + 1) == Some(&b'!') {
      return Err(check_bang_decl(&bytes[inner_lt..]));
    }
    let (_inner_name, inner_end) = parse_tag_name(xml, inner_lt + 1)?;
    let inner_gt = find_tag_end(xml, inner_end)?;
    if inner_gt > inner_lt && bytes[inner_gt - 1] != b'/' {
      depth += 1;
    }
    j = inner_gt + 1;
  }
  Err(malformed("missing closing XML tag"))
}

/// Decodes UTF-8, runs a single-pass lexical cursor validating depth `<= 32`,
/// rejecting `<!DOCTYPE`/`<!ENTITY` and trailing dirty data, and returns the root body.
pub(crate) fn parse_xml_root<'a>(
  raw: &'a [u8],
  root_tag: &str,
  missing_msg: &'static str,
  utf8_msg: &'static str,
) -> S3Result<&'a str> {
  let text = from_utf8(raw).map_err(|_| malformed(utf8_msg))?;
  let text = text.strip_prefix('\u{feff}').unwrap_or(text);
  let bytes = text.as_bytes();
  let mut pos = skip_ws(bytes, 0);
  while pos < bytes.len() {
    if bytes[pos] != b'<' {
      return Err(malformed(missing_msg));
    }
    if let Some(next_pos) = skip_comment_or_pi(text, pos)? {
      pos = skip_ws(bytes, next_pos);
      continue;
    }
    if bytes.get(pos + 1) == Some(&b'!') {
      return Err(check_bang_decl(&bytes[pos..]));
    }
    if bytes.get(pos + 1) == Some(&b'/') {
      return Err(malformed(missing_msg));
    }
    let (name, name_end) = parse_tag_name(text, pos + 1)?;
    if name != root_tag {
      return Err(malformed(missing_msg));
    }
    let gt = find_tag_end(text, name_end)?;
    let (body, mut after_root) = if gt > pos && bytes[gt - 1] == b'/' {
      ("", gt + 1)
    } else {
      let body_start = gt + 1;
      let mut j = body_start;
      let mut stack = Vec::with_capacity(MAX_XML_DEPTH);
      stack.push(root_tag);
      let mut body_end = None;
      let mut end_pos = body_start;
      while j < bytes.len() {
        let Some(rel) = text[j..].find('<') else {
          break;
        };
        let lt = j + rel;
        if let Some(next_j) = skip_comment_cdata_or_pi(text, lt)? {
          j = next_j;
          continue;
        }
        if bytes.get(lt + 1) == Some(&b'!') {
          return Err(check_bang_decl(&bytes[lt..]));
        }
        if bytes.get(lt + 1) == Some(&b'/') {
          let (cname, next_j) = parse_close_tag(text, lt)?;
          if stack.pop() != Some(cname) {
            return Err(malformed("mismatched closing XML tag"));
          }
          j = next_j;
          if stack.is_empty() {
            body_end = Some(lt);
            end_pos = next_j;
            break;
          }
          continue;
        }
        let (child, child_end) = parse_tag_name(text, lt + 1)?;
        let inner_gt = find_tag_end(text, child_end)?;
        if stack.len() >= MAX_XML_DEPTH {
          return Err(malformed("XML nesting depth exceeds 32"));
        }
        if bytes[inner_gt - 1] != b'/' {
          stack.push(child);
        }
        j = inner_gt + 1;
      }
      let end_lt = body_end.ok_or_else(|| malformed("missing closing XML tag"))?;
      (&text[body_start..end_lt], end_pos)
    };
    after_root = skip_ws(bytes, after_root);
    while after_root < bytes.len() {
      if bytes[after_root] != b'<' {
        return Err(malformed("trailing data after XML root"));
      }
      if let Some(next_pos) = skip_comment_or_pi(text, after_root)? {
        after_root = skip_ws(bytes, next_pos);
        continue;
      }
      if bytes.get(after_root + 1) == Some(&b'!') && !text[after_root..].starts_with("<![CDATA[") {
        return Err(check_bang_decl(&bytes[after_root..]));
      }
      return Err(malformed("trailing data after XML root"));
    }
    return Ok(body);
  }
  Err(malformed(missing_msg))
}

fn visit_direct_children<'a, F>(xml: &'a str, mut visitor: F) -> S3Result<()>
where
  F: FnMut(&'a str, &'a str) -> S3Result<ControlFlow<()>>,
{
  let bytes = xml.as_bytes();
  let mut i = 0usize;
  while i < bytes.len() {
    let Some(rel) = xml[i..].find('<') else {
      break;
    };
    let lt = i + rel;
    if let Some(next_i) = skip_comment_cdata_or_pi(xml, lt)? {
      i = next_i;
      continue;
    }
    if matches!(bytes.get(lt + 1), None | Some(b'/' | b'!')) {
      return Err(S3Error::new(
        S3ErrCode::MalformedXml,
        "unexpected XML markup",
      ));
    }
    let (name, inner, next_i) = extract_any_element(xml, lt)?;
    if visitor(name, inner)?.is_break() {
      break;
    }
    i = next_i;
  }
  Ok(())
}

/// Extracts every direct-child `<tag>...</tag>` (or self-closing `<tag/>`) inner slice in source order.
///
/// Caller must already have validated the root document via [`parse_xml_root`].
pub(crate) fn iter_tag_blocks<'a>(xml: &'a str, tag: &str) -> S3Result<Vec<&'a str>> {
  let mut out = Vec::new();
  visit_direct_children(xml, |name, inner| {
    if name == tag {
      out.push(inner);
    }
    Ok(ControlFlow::Continue(()))
  })?;
  Ok(out)
}

/// Returns the direct child element names of a validated element body in source order.
pub(crate) fn direct_child_tags(xml: &str) -> S3Result<Vec<String>> {
  let mut names = Vec::new();
  visit_direct_children(xml, |name, _| {
    names.push(name.to_owned());
    Ok(ControlFlow::Continue(()))
  })?;
  Ok(names)
}

pub(crate) fn first_tag_text(xml: &str, tag: &str) -> S3Result<Option<String>> {
  let mut found = None;
  visit_direct_children(xml, |name, inner| {
    if name == tag {
      found = Some(unescape_xml(inner.trim()));
      return Ok(ControlFlow::Break(()));
    }
    Ok(ControlFlow::Continue(()))
  })?;
  Ok(found)
}

/// Single-pass scanner for `<NotificationConfiguration>` body collecting `<CloudFunctionConfiguration>`
/// while rejecting unsupported target elements.
pub(crate) fn scan_notification_blocks<'a>(
  body: &'a str,
  unsupported_msg: &'static str,
) -> S3Result<Vec<&'a str>> {
  let mut out = Vec::new();
  visit_direct_children(body, |name, inner| {
    if matches!(name, "QueueConfiguration" | "TopicConfiguration") {
      return Err(S3Error::new(S3ErrCode::InvalidArgument, unsupported_msg));
    }
    if name == "CloudFunctionConfiguration" {
      out.push(inner);
    }
    Ok(ControlFlow::Continue(()))
  })?;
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
