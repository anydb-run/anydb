//! `/v1/usage` filters and JSON/Prometheus rendering.

use core::fmt::Write as _;

use anydb_base::EngineKind;
use itoa::Buffer as ItoBuf;

use crate::{
  bucket::{BucketKind, UsageCounter, UsageKey},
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
  /// Parameters are matched by name before their value is validated, so an
  /// unknown parameter is ignored whether or not it carries `=`. A known
  /// parameter without a value, a malformed integer or an unknown engine is
  /// reported as a structured error that never embeds the raw input.
  ///
  /// # Errors
  ///
  /// Returns a structured query error for a malformed known parameter.
  pub fn parse_query(raw: &str) -> Result<Self> {
    let mut filter = Self::default();
    for pair in raw.trim_start_matches('?').split('&') {
      if pair.is_empty() {
        continue;
      }
      let (name, value) = match pair.split_once('=') {
        Some((name, value)) => (name, Some(value)),
        None => (pair, None),
      };
      match name {
        "tenant_id" => filter.tenant_id = Some(parse_u64("tenant_id", value)?),
        "db_id" => filter.db_id = Some(parse_u64("db_id", value)?),
        "role_id" => filter.role_id = Some(parse_u64("role_id", value)?),
        "engine" => {
          let value = value.ok_or(Error::MissingQueryValue("engine"))?;
          filter.engine = Some(EngineKind::from_name(value).ok_or(Error::UnknownEngine)?);
        }
        "kind" | "bucket" => {
          let value = value.ok_or(Error::MissingQueryValue("kind"))?;
          filter.kind = Some(match value {
            "hourly" => BucketKind::Hourly,
            "daily" => BucketKind::Daily,
            _ => return Err(Error::UnknownBucket),
          });
        }
        _ => {}
      }
    }
    Ok(filter)
  }
}

/// Parses one required integer parameter.
fn parse_u64(name: &'static str, value: Option<&str>) -> Result<u64> {
  let value = value.ok_or(Error::MissingQueryValue(name))?;
  value.parse().map_err(|_| Error::InvalidQueryInt(name))
}

impl UsageRollup {
  /// Renders the filtered hourly and daily buckets as one JSON object.
  #[must_use]
  pub fn render_json(&self, filter: &UsageFilter) -> String {
    let mut out = String::with_capacity(512);
    out.push_str("{\"hourly\":[");
    if filter.kind != Some(BucketKind::Daily) {
      render_bucket(
        &mut out,
        BucketKind::Hourly,
        self
          .hourly_pending
          .iter()
          .map(|(&(key, bucket), counter)| (key, bucket, *counter)),
        filter,
      );
    }
    out.push_str("],\"daily\":[");
    if filter.kind != Some(BucketKind::Hourly) {
      render_bucket(
        &mut out,
        BucketKind::Daily,
        self
          .daily_pending
          .iter()
          .map(|(&(key, bucket), counter)| (key, bucket, *counter)),
        filter,
      );
    }
    out.push_str("]}");
    out
  }

  /// Renders cumulative per-key counters in the Prometheus text format.
  ///
  /// Counters are read from the monotonic realtime map, not the flushed
  /// deltas, so a scrape after a flush never regresses. The node id is part of
  /// the label set, so two nodes reporting the same tenant never produce a
  /// duplicate time series.
  #[must_use]
  pub fn render_prometheus(&self) -> String {
    let mut key_li: Vec<(&UsageKey, &UsageCounter)> = self.realtime.iter().collect();
    key_li.sort_unstable_by_key(|(key, _)| **key);
    let mut out = String::with_capacity(512);
    for def in &METRIC_LI {
      out.push_str("# HELP ");
      out.push_str(def.name);
      out.push(' ');
      out.push_str(def.help);
      out.push_str("\n# TYPE ");
      out.push_str(def.name);
      out.push(' ');
      out.push_str(def.kind.as_str());
      out.push('\n');
      for (key, counter) in &key_li {
        out.push_str(def.name);
        push_label_set(&mut out, key);
        match def.kind {
          MetricKind::Counter(read) => {
            out.push(' ');
            push_u64(&mut out, read(counter));
            out.push('\n');
          }
          MetricKind::Gauge(read) => {
            out.push(' ');
            push_i64(&mut out, read(counter));
            out.push('\n');
          }
        }
      }
    }
    out
  }
}

/// One Prometheus metric descriptor.
struct MetricDef {
  name: &'static str,
  help: &'static str,
  kind: MetricKind,
}

/// Value accessor and Prometheus type of one metric.
#[derive(Clone, Copy)]
enum MetricKind {
  Counter(fn(&UsageCounter) -> u64),
  Gauge(fn(&UsageCounter) -> i64),
}

impl MetricKind {
  const fn as_str(self) -> &'static str {
    match self {
      Self::Counter(_) => "counter",
      Self::Gauge(_) => "gauge",
    }
  }
}

/// Every billable counter exported to `/metrics`.
static METRIC_LI: [MetricDef; 8] = [
  MetricDef {
    name: "anydb_usage_sql_cpu_us_total",
    help: "SQL CPU microseconds per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.sql_cpu_us),
  },
  MetricDef {
    name: "anydb_usage_tikv_cpu_us_total",
    help: "TiKV CPU microseconds per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.tikv_cpu_us),
  },
  MetricDef {
    name: "anydb_usage_read_op_total",
    help: "Logical read operations per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.read_op_cnt),
  },
  MetricDef {
    name: "anydb_usage_write_op_total",
    help: "Logical write operations per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.write_op_cnt),
  },
  MetricDef {
    name: "anydb_usage_processed_byte_total",
    help: "Bytes scanned or read per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.processed_byte_cnt),
  },
  MetricDef {
    name: "anydb_usage_write_byte_total",
    help: "Bytes written per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.write_byte_cnt),
  },
  MetricDef {
    name: "anydb_usage_net_byte_total",
    help: "Wire bytes exchanged per tenant database role.",
    kind: MetricKind::Counter(|counter| counter.net_byte_cnt),
  },
  MetricDef {
    name: "anydb_usage_logical_byte_delta",
    help: "Net logical storage byte change per tenant database role.",
    kind: MetricKind::Gauge(|counter| counter.logical_byte_delta),
  },
];

/// Appends one filtered bucket list.
fn render_bucket(
  out: &mut String,
  kind: BucketKind,
  row_li: impl Iterator<Item = (UsageKey, u64, UsageCounter)>,
  filter: &UsageFilter,
) {
  let mut row_li: Vec<_> = row_li.filter(|(key, ..)| filter.matches(key)).collect();
  row_li.sort_unstable_by_key(|(key, bucket, _)| (*key, *bucket));
  let mut first = true;
  for (key, bucket, counter) in row_li {
    if !first {
      out.push(',');
    }
    first = false;
    write_slice_json(out, &key, kind, bucket, &counter);
  }
}

/// Appends the node id and identifiers as a Prometheus label set.
fn push_label_set(out: &mut String, key: &UsageKey) {
  out.push_str("{engine=\"");
  out.push_str(key.engine.as_str());
  out.push_str("\",node_id=\"");
  push_u64(out, u64::from(key.node_id));
  out.push_str("\",tenant_id=\"");
  push_u64(out, key.tenant_id);
  out.push_str("\",db_id=\"");
  push_u64(out, key.db_id);
  out.push_str("\",role_id=\"");
  push_u64(out, key.role_id);
  out.push_str("\"}");
}

/// Appends one unsigned integer without a temporary allocation.
fn push_u64(out: &mut String, value: u64) {
  let mut buf = ItoBuf::new();
  out.push_str(buf.format(value));
}

/// Appends one signed integer without a temporary allocation.
fn push_i64(out: &mut String, value: i64) {
  let mut buf = ItoBuf::new();
  out.push_str(buf.format(value));
}

/// Appends one JSON bucket row.
fn write_slice_json(
  out: &mut String,
  key: &UsageKey,
  kind: BucketKind,
  bucket: u64,
  counter: &UsageCounter,
) {
  let bucket_name = match kind {
    BucketKind::Hourly => "bucket_hour",
    BucketKind::Daily => "bucket_day",
  };
  let _ = write!(
    out,
    "{{\"engine\":\"{}\",\"node_id\":{},\"tenant_id\":{},\"db_id\":{},\"role_id\":{},\
     \"{bucket_name}\":{},\"bucket_start_ms\":{},\"sql_cpu_us\":{},\"tikv_cpu_us\":{},\
     \"read_op_cnt\":{},\"write_op_cnt\":{},\"processed_byte_cnt\":{},\"write_byte_cnt\":{},\
     \"net_byte_cnt\":{},\"logical_byte_delta\":{}}}",
    key.engine.as_str(),
    key.node_id,
    key.tenant_id,
    key.db_id,
    key.role_id,
    bucket,
    kind.start_ms(bucket),
    counter.sql_cpu_us,
    counter.tikv_cpu_us,
    counter.read_op_cnt,
    counter.write_op_cnt,
    counter.processed_byte_cnt,
    counter.write_byte_cnt,
    counter.net_byte_cnt,
    counter.logical_byte_delta,
  );
}
