//! `/v1/usage` filters and JSON/Prometheus rendering.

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
        "kind" => {
          let value = value.ok_or(Error::MissingQueryValue("kind"))?;
          filter.kind = Some(parse_kind(value)?);
        }
        "bucket" => {
          let value = value.ok_or(Error::MissingQueryValue("bucket"))?;
          filter.kind = Some(parse_kind(value)?);
        }
        _ => {}
      }
    }
    Ok(filter)
  }
}

/// Parses one bucket resolution name.
fn parse_kind(value: &str) -> Result<BucketKind> {
  match value {
    "hourly" => Ok(BucketKind::Hourly),
    "daily" => Ok(BucketKind::Daily),
    _ => Err(Error::UnknownBucket),
  }
}

/// Parses one required integer parameter.
fn parse_u64(name: &'static str, value: Option<&str>) -> Result<u64> {
  let value = value.ok_or(Error::MissingQueryValue(name))?;
  value.parse().map_err(|_| Error::InvalidQueryInt(name))
}

impl UsageRollup {
  /// Renders the filtered rolling hourly and daily windows as one JSON object.
  #[must_use]
  pub fn render_json(&self, filter: &UsageFilter) -> String {
    let mut out = String::with_capacity(512);
    out.push_str("{\"hourly\":[");
    if filter.kind != Some(BucketKind::Daily) {
      let mut row_li = self.recent_hourly_li();
      render_bucket(&mut out, BucketKind::Hourly, &mut row_li, filter);
    }
    out.push_str("],\"daily\":[");
    if filter.kind != Some(BucketKind::Hourly) {
      let mut row_li = self.recent_daily_li();
      render_bucket(&mut out, BucketKind::Daily, &mut row_li, filter);
    }
    out.push_str("]}");
    out
  }

  /// Renders cumulative per-key counters in the Prometheus text format.
  ///
  /// Billable counters are read from the bounded lifetime LRU, not the flushed
  /// deltas, so a scrape after a flush never regresses. Non-billable internal
  /// counters are exported as their own metric family with only engine and node
  /// labels, and never appear in the billable family.
  #[must_use]
  pub fn render_prometheus(&self) -> String {
    let mut out = String::with_capacity(1024);
    let mut key_li = self.realtime_li();
    key_li.sort_unstable_by_key(|(key, _)| *key);
    for def in &METRIC_LI {
      push_metric_header(&mut out, def);
      for (key, counter) in &key_li {
        push_billable_sample(&mut out, def, key, counter);
      }
    }
    let mut internal_li = self.internal_li();
    internal_li.sort_unstable_by_key(|((engine, node_id), _)| (*engine, *node_id));
    for def in &INTERNAL_METRIC_LI {
      push_metric_header(&mut out, def);
      for ((engine, node_id), counter) in &internal_li {
        push_internal_sample(&mut out, def, *engine, *node_id, counter);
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

/// Every non-billable internal counter exported to `/metrics`.
static INTERNAL_METRIC_LI: [MetricDef; 8] = [
  MetricDef {
    name: "anydb_usage_internal_sql_cpu_us_total",
    help: "Internal SQL CPU microseconds per engine and node.",
    kind: MetricKind::Counter(|counter| counter.sql_cpu_us),
  },
  MetricDef {
    name: "anydb_usage_internal_tikv_cpu_us_total",
    help: "Internal TiKV CPU microseconds per engine and node.",
    kind: MetricKind::Counter(|counter| counter.tikv_cpu_us),
  },
  MetricDef {
    name: "anydb_usage_internal_read_op_total",
    help: "Internal logical read operations per engine and node.",
    kind: MetricKind::Counter(|counter| counter.read_op_cnt),
  },
  MetricDef {
    name: "anydb_usage_internal_write_op_total",
    help: "Internal logical write operations per engine and node.",
    kind: MetricKind::Counter(|counter| counter.write_op_cnt),
  },
  MetricDef {
    name: "anydb_usage_internal_processed_byte_total",
    help: "Internal bytes scanned or read per engine and node.",
    kind: MetricKind::Counter(|counter| counter.processed_byte_cnt),
  },
  MetricDef {
    name: "anydb_usage_internal_write_byte_total",
    help: "Internal bytes written per engine and node.",
    kind: MetricKind::Counter(|counter| counter.write_byte_cnt),
  },
  MetricDef {
    name: "anydb_usage_internal_net_byte_total",
    help: "Internal wire bytes exchanged per engine and node.",
    kind: MetricKind::Counter(|counter| counter.net_byte_cnt),
  },
  MetricDef {
    name: "anydb_usage_internal_logical_byte_delta",
    help: "Net internal logical storage byte change per engine and node.",
    kind: MetricKind::Gauge(|counter| counter.logical_byte_delta),
  },
];

/// Appends one filtered bucket list.
fn render_bucket(
  out: &mut String,
  kind: BucketKind,
  row_li: &mut Vec<(UsageKey, u64, UsageCounter)>,
  filter: &UsageFilter,
) {
  row_li.retain(|(key, ..)| filter.matches(key));
  row_li.sort_unstable_by_key(|(key, bucket, _)| (*key, *bucket));
  let mut first = true;
  for (key, bucket, counter) in row_li.iter() {
    if !first {
      out.push(',');
    }
    first = false;
    write_slice_json(out, key, kind, *bucket, counter);
  }
}

/// Appends a metric header.
fn push_metric_header(out: &mut String, def: &MetricDef) {
  out.push_str("# HELP ");
  out.push_str(def.name);
  out.push(' ');
  out.push_str(def.help);
  out.push_str("\n# TYPE ");
  out.push_str(def.name);
  out.push(' ');
  out.push_str(def.kind.as_str());
  out.push('\n');
}

/// Appends one billable sample with its full label set.
fn push_billable_sample(out: &mut String, def: &MetricDef, key: &UsageKey, counter: &UsageCounter) {
  out.push_str(def.name);
  push_label_set(out, key);
  push_sample_value(out, def.kind, counter);
}

/// Appends one non-billable internal sample labeled by engine and node.
fn push_internal_sample(
  out: &mut String,
  def: &MetricDef,
  engine: EngineKind,
  node_id: u64,
  counter: &UsageCounter,
) {
  out.push_str(def.name);
  out.push_str("{engine=\"");
  out.push_str(engine.as_str());
  out.push_str("\",node_id=\"");
  push_u64(out, node_id);
  out.push_str("\"}");
  push_sample_value(out, def.kind, counter);
}

/// Appends the numeric value of one sample.
fn push_sample_value(out: &mut String, kind: MetricKind, counter: &UsageCounter) {
  out.push(' ');
  match kind {
    MetricKind::Counter(read) => push_u64(out, read(counter)),
    MetricKind::Gauge(read) => push_i64(out, read(counter)),
  }
  out.push('\n');
}

/// Appends the identifiers as a Prometheus label set.
fn push_label_set(out: &mut String, key: &UsageKey) {
  out.push_str("{engine=\"");
  out.push_str(key.engine.as_str());
  out.push_str("\",node_id=\"");
  push_u64(out, key.node_id);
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

/// Appends one JSON bucket row without `core::fmt`.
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
  out.push_str("{\"engine\":\"");
  out.push_str(key.engine.as_str());
  out.push_str("\",\"node_id\":");
  push_u64(out, key.node_id);
  out.push_str(",\"tenant_id\":");
  push_u64(out, key.tenant_id);
  out.push_str(",\"db_id\":");
  push_u64(out, key.db_id);
  out.push_str(",\"role_id\":");
  push_u64(out, key.role_id);
  out.push_str(",\"");
  out.push_str(bucket_name);
  out.push_str("\":");
  push_u64(out, bucket);
  out.push_str(",\"bucket_start_ms\":");
  push_u64(out, kind.start_ms(bucket));
  out.push_str(",\"sql_cpu_us\":");
  push_u64(out, counter.sql_cpu_us);
  out.push_str(",\"tikv_cpu_us\":");
  push_u64(out, counter.tikv_cpu_us);
  out.push_str(",\"read_op_cnt\":");
  push_u64(out, counter.read_op_cnt);
  out.push_str(",\"write_op_cnt\":");
  push_u64(out, counter.write_op_cnt);
  out.push_str(",\"processed_byte_cnt\":");
  push_u64(out, counter.processed_byte_cnt);
  out.push_str(",\"write_byte_cnt\":");
  push_u64(out, counter.write_byte_cnt);
  out.push_str(",\"net_byte_cnt\":");
  push_u64(out, counter.net_byte_cnt);
  out.push_str(",\"logical_byte_delta\":");
  push_i64(out, counter.logical_byte_delta);
  out.push('}');
}
