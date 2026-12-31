//! Parsing helpers and row types for FD1 list regression tests.

use crate::common::xml_tag;

/// One `ListObjectVersions` row (version or delete marker).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VersionRow {
  pub(crate) key: String,
  pub(crate) version_id: String,
  pub(crate) is_latest: bool,
  pub(crate) is_delete_marker: bool,
}

/// Ordered `ListObjectsV2` entry distinguishing keys from common prefixes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ListToken {
  Key(String),
  Common(String),
}

/// Collected version paging rows together with scan cost metrics.
#[derive(Debug)]
pub(crate) struct PagedVersionList {
  pub(crate) row_li: Vec<VersionRow>,
  pub(crate) max_page_pairs: u64,
  pub(crate) max_page_calls: u64,
  pub(crate) total_pairs: u64,
  pub(crate) total_calls: u64,
}

pub(crate) fn tag_block_slice<'a>(xml: &'a str, open: &str, close: &str) -> Vec<&'a str> {
  let mut block_li = Vec::new();
  let mut pos = 0usize;
  while let Some(rel) = xml[pos..].find(open) {
    let start = pos + rel + open.len();
    let Some(end_rel) = xml[start..].find(close) else {
      break;
    };
    block_li.push(&xml[start..start + end_rel]);
    pos = start + end_rel + close.len();
  }
  block_li
}

pub(crate) fn parse_content_key(xml: &str) -> Vec<String> {
  tag_block_slice(xml, "<Contents>", "</Contents>")
    .into_iter()
    .map(|block| xml_tag(block, "Key").expect("Contents key"))
    .collect()
}

pub(crate) fn parse_common_prefix(xml: &str) -> Vec<String> {
  tag_block_slice(xml, "<CommonPrefixes>", "</CommonPrefixes>")
    .into_iter()
    .filter_map(|block| xml_tag(block, "Prefix"))
    .collect()
}

pub(crate) fn parse_version_list(xml: &str) -> Vec<VersionRow> {
  let mut row_li = Vec::new();
  let mut pos = 0usize;
  loop {
    let rest = &xml[pos..];
    let version_pos = rest.find("<Version>");
    let marker_pos = rest.find("<DeleteMarker>");
    let (offset, is_delete_marker, open, close) = match (version_pos, marker_pos) {
      (Some(v), Some(m)) if v < m => (v, false, "<Version>", "</Version>"),
      (Some(v), None) => (v, false, "<Version>", "</Version>"),
      (_, Some(m)) => (m, true, "<DeleteMarker>", "</DeleteMarker>"),
      (None, None) => break,
    };
    let body_start = pos + offset + open.len();
    let end_rel = xml[body_start..].find(close).expect("version closing tag");
    let block = &xml[body_start..body_start + end_rel];
    row_li.push(VersionRow {
      key: xml_tag(block, "Key").expect("version key"),
      version_id: xml_tag(block, "VersionId").expect("version id"),
      is_latest: xml_tag(block, "IsLatest").as_deref() == Some("true"),
      is_delete_marker,
    });
    pos = body_start + end_rel + close.len();
  }
  row_li
}
