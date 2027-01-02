//! `<QuotaConfiguration>` XML parsing and rendering (`GV8_04`).

use itoa::Buffer;

use crate::{
  error::{S3ErrCode, S3Error, S3Result},
  xml::{S3_XMLNS, direct_child_tags, first_tag_text, parse_xml_root},
};

#[inline]
fn malformed(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::MalformedXml, msg)
}

#[inline]
fn invalid_arg(msg: &'static str) -> S3Error {
  S3Error::new(S3ErrCode::InvalidArgument, msg)
}

/// Parses `<QuotaConfiguration>` XML into `(max_logical_bytes, max_object_count)`.
pub fn parse_quota_xml(raw: &[u8]) -> S3Result<(u64, u64)> {
  let text = parse_xml_root(
    raw,
    "QuotaConfiguration",
    "missing <QuotaConfiguration>",
    "Quota XML must be UTF-8",
  )?;
  let children = direct_child_tags(text)?;
  let mut seen_bytes = false;
  let mut seen_objs = false;
  let mut seen_incarnation = false;
  for name in children {
    match name.as_str() {
      "MaxLogicalBytes" if !seen_bytes => seen_bytes = true,
      "MaxObjectCount" if !seen_objs => seen_objs = true,
      "Incarnation" if !seen_incarnation => seen_incarnation = true,
      "MaxLogicalBytes" | "MaxObjectCount" | "Incarnation" => {
        return Err(malformed("duplicate QuotaConfiguration element"));
      }
      _ => return Err(malformed("unknown element in QuotaConfiguration")),
    }
  }
  let max_bytes_raw = first_tag_text(text, "MaxLogicalBytes")?
    .filter(|s| !s.is_empty())
    .ok_or_else(|| invalid_arg("missing or empty MaxLogicalBytes"))?;
  let max_bytes = max_bytes_raw
    .parse::<u64>()
    .map_err(|_| invalid_arg("invalid MaxLogicalBytes"))?;
  let max_objs_raw = first_tag_text(text, "MaxObjectCount")?
    .filter(|s| !s.is_empty())
    .ok_or_else(|| invalid_arg("missing or empty MaxObjectCount"))?;
  let max_objs = max_objs_raw
    .parse::<u64>()
    .map_err(|_| invalid_arg("invalid MaxObjectCount"))?;
  if seen_incarnation {
    let inc_raw = first_tag_text(text, "Incarnation")?
      .filter(|s| !s.is_empty())
      .ok_or_else(|| invalid_arg("empty Incarnation"))?;
    inc_raw
      .parse::<u64>()
      .map_err(|_| invalid_arg("invalid Incarnation"))?;
  }
  Ok((max_bytes, max_objs))
}

/// Renders `<QuotaConfiguration>` XML.
#[must_use]
pub fn render_quota_xml(max_logical_bytes: u64, max_object_count: u64, incarnation: u64) -> String {
  let mut b1 = Buffer::new();
  let mut b2 = Buffer::new();
  let mut b3 = Buffer::new();
  format!(
    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
     <QuotaConfiguration xmlns=\"{S3_XMLNS}\"><MaxLogicalBytes>{}</MaxLogicalBytes><MaxObjectCount>{}</MaxObjectCount><Incarnation>{}</Incarnation></QuotaConfiguration>",
    b1.format(max_logical_bytes),
    b2.format(max_object_count),
    b3.format(incarnation),
  )
}
