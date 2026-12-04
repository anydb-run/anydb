//! `/v1/usage` filters and JSON/Prometheus rendering.

use core::fmt::Write as _;

use anydb_base::{EngineKind, UsageSlice};
use ihash::HashMap;

use crate::{
  bucket::{BucketKind, UsageKey},
  error::{Error, Result},
  rollup::UsageRollup,
};

/// Optional filters parsed from a `/v1/usage` query string.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UsageFilter {
  /// Tenant identifier.
  pub tenant_id: Option<u64>,
  /// Engine that emitted the usage.
  pub engine: Option<EngineKind>,
  /// Database identifier.
  pub db_id: Option<u64>,
  /// Role or ACL user identifier.
  pub role_id: Option<u64>,
  /// Restrict output to one bucket resolution.
  pub kind: Option<BucketKind>,
}

impl UsageFilter {
  /// Whether a key passes every configured filter.
  #[inline]
  #[must_use]
  pub fn matches(&self, key: &UsageKey) -> bool {
    if let Some(tenant_id) = self.tenant_id
      && key.tenant_id != tenant_id
    {
      return false;
    }
    if let Some(engine) = self.engine
      && key.engine != engine
    {
      return false;
    }
    if let Some(db_id) = self.db_id
      && key.db_id != db_id
    {
      return false;
    }
    if let Some(role_id) = self.role_id
      && key.role_id != role_id
    {
      return false;
    }
    true
  }

  /// Parses a query string such as `tenant_id=7&engine=pg&db_id=3`.
  ///
  /// Unknown parameter names are ignored so a future client can append hints.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Query`] for a malformed number or unknown engine name.
  pub fn parse_query(raw: &str) -> Result<Self> {
    let mut filter = Self::default();
    for pair in raw.trim_start_matches('?').split('&') {
      if pair.is_empty() {
        continue;
      }
      let Some((name, value)) = pair.split_once('=') else {
        return Err(Error::Query(format!("missing value for `{pair}`")));
      };
      match name {
        "tenant_id" => filter.tenant_id = Some(parse_u64(name, value)?),
        "db_id" => filter.db_id = Some(parse_u64(name, value)?),
        "role_id" => filter.role_id = Some(parse_u64(name, value)?),
        "engine" => {
          filter.engine = Some(
            EngineKind::from_name(value)
              .ok_or_else(|| Error::Query(format!("unknown engine `{value}`")))?,
          );
        }
        "kind" | "bucket" => {
          filter.kind = Some(match value {
            "hourly" => BucketKind::Hourly,
            "daily" => BucketKind::Daily,
            _ => return Err(Error::Query(format!("unknown bucket `{value}`"))),
          });
        }
        _ => {}
      }
    }
    Ok(filter)
  }
}

fn parse_u64(name: &str, value: &str) -> Result<u64> {
  value
    .parse()
    .map_err(|_| Error::Query(format!("invalid {name} `{value}`")))
}

impl UsageRollup {
  /// Renders the filtered hourly and daily buckets as one JSON object.
  #[must_use]
  pub fn render_json(&self, filter: &UsageFilter) -> String {
    let mut out = String::with_capacity(512);
    let hourly = filter.kind != Some(BucketKind::Daily);
    let daily = filter.kind != Some(BucketKind::Hourly);
    out.push_str("{\"hourly\":[");
    if hourly {
      let mut row_li: Vec<_> = self
        .hourly_map
        .iter()
        .filter(|((key, _), _)| filter.matches(key))
        .collect();
      row_li.sort_unstable_by_key(|((key, bucket), _)| (*key, *bucket));
      let mut first = true;
      for ((key, bucket), slice) in row_li {
        if !first {
          out.push(',');
        }
        first = false;
        write_slice_json(&mut out, key, BucketKind::Hourly, *bucket, slice);
      }
    }
    out.push_str("],\"daily\":[");
    if daily {
      let mut row_li: Vec<_> = self
        .daily_map
        .iter()
        .filter(|((key, _), _)| filter.matches(key))
        .collect();
      row_li.sort_unstable_by_key(|((key, bucket), _)| (*key, *bucket));
      let mut first = true;
      for ((key, bucket), slice) in row_li {
        if !first {
          out.push(',');
        }
        first = false;
        write_slice_json(&mut out, key, BucketKind::Daily, *bucket, slice);
      }
    }
    out.push_str("]}");
    out
  }

  /// Renders cumulative per-key counters in the Prometheus text format.
  #[must_use]
  pub fn render_prometheus(&self) -> String {
    let mut total_map: HashMap<UsageKey, UsageSlice> = HashMap::default();
    for (&(key, _), slice) in &self.daily_map {
      total_map
        .entry(key)
        .and_modify(|prev| prev.merge(*slice))
        .or_insert(*slice);
    }
    let mut key_li: Vec<(UsageKey, UsageSlice)> = total_map.into_iter().collect();
    key_li.sort_unstable_by_key(|(key, _)| *key);
    let mut out = String::with_capacity(512);
    out.push_str(
      "# HELP anydb_usage_sql_cpu_us_total SQL CPU microseconds per tenant database role.\n",
    );
    out.push_str("# TYPE anydb_usage_sql_cpu_us_total counter\n");
    for (key, slice) in &key_li {
      let _ = writeln!(
        out,
        "anydb_usage_sql_cpu_us_total{} {}",
        label_set(key),
        slice.sql_cpu_us
      );
    }
    out.push_str("# TYPE anydb_usage_tikv_cpu_us_total counter\n");
    for (key, slice) in &key_li {
      let _ = writeln!(
        out,
        "anydb_usage_tikv_cpu_us_total{} {}",
        label_set(key),
        slice.tikv_cpu_us
      );
    }
    out.push_str("# TYPE anydb_usage_read_op_total counter\n");
    for (key, slice) in &key_li {
      let _ = writeln!(
        out,
        "anydb_usage_read_op_total{} {}",
        label_set(key),
        slice.read_op_cnt
      );
    }
    out.push_str("# TYPE anydb_usage_write_op_total counter\n");
    for (key, slice) in &key_li {
      let _ = writeln!(
        out,
        "anydb_usage_write_op_total{} {}",
        label_set(key),
        slice.write_op_cnt
      );
    }
    out.push_str("# TYPE anydb_usage_net_byte_total counter\n");
    for (key, slice) in &key_li {
      let _ = writeln!(
        out,
        "anydb_usage_net_byte_total{} {}",
        label_set(key),
        slice.net_byte_cnt
      );
    }
    out
  }
}

fn label_set(key: &UsageKey) -> String {
  format!(
    "{{engine=\"{}\",tenant_id=\"{}\",db_id=\"{}\",role_id=\"{}\"}}",
    key.engine.as_str(),
    key.tenant_id,
    key.db_id,
    key.role_id
  )
}

fn write_slice_json(
  out: &mut String,
  key: &UsageKey,
  kind: BucketKind,
  bucket: u64,
  slice: &UsageSlice,
) {
  let bucket_name = match kind {
    BucketKind::Hourly => "bucket_hour",
    BucketKind::Daily => "bucket_day",
  };
  let _ = write!(
    out,
    "{{\"engine\":\"{}\",\"node_id\":{},\"tenant_id\":{},\"db_id\":{},\"role_id\":{},\
     \"{bucket_name}\":{bucket},\"bucket_start_ms\":{},\"sql_cpu_us\":{},\"tikv_cpu_us\":{},\
     \"read_op_cnt\":{},\"write_op_cnt\":{},\"processed_byte_cnt\":{},\"write_byte_cnt\":{},\
     \"net_byte_cnt\":{},\"logical_byte_delta\":{}}}",
    key.engine.as_str(),
    key.node_id,
    key.tenant_id,
    key.db_id,
    key.role_id,
    kind.start_ms(bucket),
    slice.sql_cpu_us,
    slice.tikv_cpu_us,
    slice.read_op_cnt,
    slice.write_op_cnt,
    slice.processed_byte_cnt,
    slice.write_byte_cnt,
    slice.net_byte_cnt,
    slice.logical_byte_delta,
  );
}

/// Renders one filtered usage report.
#[must_use]
pub fn render_json(rollup: &UsageRollup, filter: &UsageFilter) -> String {
  rollup.render_json(filter)
}

/// Renders the accumulated usage counters as Prometheus text.
#[must_use]
pub fn render_prometheus(rollup: &UsageRollup) -> String {
  rollup.render_prometheus()
}
