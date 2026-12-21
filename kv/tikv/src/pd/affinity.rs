// PD 9 HTTP API v2 affinity-group lifecycle for database physical extents.

use core::fmt::Write as _;

use crate::http::request_status;

/// One start/end key pair sent to the PD affinity-group API.
type AffinityRange = (Vec<u8>, Vec<u8>);

/// Standard base64 encoding used by the PD JSON `[]byte` representation.
fn affinity_base64(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3).saturating_mul(4));
  let mut index = 0usize;
  while index < raw.len() {
    let b0 = raw[index];
    let b1 = raw.get(index + 1).copied();
    let b2 = raw.get(index + 2).copied();
    let triple = (u32::from(b0) << 16)
      | (u32::from(b1.unwrap_or(0)) << 8)
      | u32::from(b2.unwrap_or(0));
    let chars = [
      TABLE[((triple >> 18) & 0x3f) as usize],
      TABLE[((triple >> 12) & 0x3f) as usize],
      if b1.is_some() {
        TABLE[((triple >> 6) & 0x3f) as usize]
      } else {
        b'='
      },
      if b2.is_some() {
        TABLE[(triple & 0x3f) as usize]
      } else {
        b'='
      },
    ];
    for ch in chars {
      out.push(char::from(ch));
    }
    index = index.saturating_add(3);
  }
  out
}

/// Serializes one affinity key-range array for the PD HTTP API v2.
fn affinity_ranges_json(range_li: &[AffinityRange]) -> String {
  let mut out = String::from("[");
  for (index, (start, end)) in range_li.iter().enumerate() {
    if index > 0 {
      out.push(',');
    }
    let _ = write!(
      out,
      "{{\"start_key\":\"{}\",\"end_key\":\"{}\"}}",
      affinity_base64(start),
      affinity_base64(end)
    );
  }
  out.push(']');
  out
}

/// Checks one affinity group path identifier against the PD API constraint.
fn valid_affinity_group_id(group_id: &str) -> bool {
  !group_id.is_empty()
    && group_id.len() <= 64
    && group_id
      .bytes()
      .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

impl PdClient {
  /// Deterministic affinity group identifier owned by one database.
  pub fn database_affinity_group_id(org_id: u64, db_id: u64) -> String {
    format!("anydb_db_{org_id}_{db_id}")
  }

  /// Creates one affinity group covering every range of a database.
  pub async fn create_affinity_group(
    &self,
    group_id: &str,
    range_li: &[AffinityRange],
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let body = format!(
      "{{\"affinity_groups\":{{{}:{{\"ranges\":{}}}}}}}",
      escape_json_str(group_id),
      affinity_ranges_json(range_li)
    );
    let status = request_status(
      "POST",
      &self.http_base()?,
      "/pd/api/v2/affinity-groups",
      &body,
      budget,
    )
    .await?;
    if (200..300).contains(&status) || status == 409 {
      return Ok(());
    }
    Err(KvError::RegionError("pd create affinity group failed"))
  }

  /// Appends new physical extent ranges to an existing affinity group.
  pub async fn update_affinity_group_ranges(
    &self,
    group_id: &str,
    add_range_li: &[AffinityRange],
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    let body = format!(
      "{{\"add\":[{{\"id\":{},\"ranges\":{}}}]}}",
      escape_json_str(group_id),
      affinity_ranges_json(add_range_li)
    );
    let status = request_status(
      "PATCH",
      &self.http_base()?,
      "/pd/api/v2/affinity-groups",
      &body,
      budget,
    )
    .await?;
    if (200..300).contains(&status) {
      return Ok(());
    }
    Err(KvError::RegionError(
      "pd update affinity group ranges failed",
    ))
  }

  /// Deletes one affinity group after its extents are queued for reclamation.
  pub async fn delete_affinity_group(
    &self,
    group_id: &str,
    force: bool,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    if !valid_affinity_group_id(group_id) {
      return Err(KvError::RegionError("pd affinity group id is invalid"));
    }
    let path = if force {
      format!("/pd/api/v2/affinity-groups/{group_id}?force=true")
    } else {
      format!("/pd/api/v2/affinity-groups/{group_id}")
    };
    let status = request_status("DELETE", &self.http_base()?, &path, "", budget).await?;
    if (200..300).contains(&status) || status == 404 {
      return Ok(());
    }
    Err(KvError::RegionError("pd delete affinity group failed"))
  }
}
