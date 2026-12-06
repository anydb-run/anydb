//! Statistics collection requests and responses of `tipb`.

use prost::Message;

use super::dag::ColumnInfo;

/// Kind of an `AnalyzeReq`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum AnalyzeType {
  /// Index statistics.
  TypeIndex = 0,
  /// Column statistics.
  TypeColumn = 1,
  /// Column statistics of a clustered common handle.
  TypeCommonHandle = 2,
  /// Index statistics sampled from storage.
  TypeSampleIndex = 3,
  /// Mixed column and index statistics.
  TypeMixed = 4,
  /// Full-table sampling without a histogram.
  TypeFullSampling = 5,
}

/// One group of columns analyzed together.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeColumnGroup {
  /// Offsets of the analyzed columns inside the request column list.
  #[prost(int64, repeated, tag = "1")]
  pub column_offset_li: Vec<i64>,
  /// Prefix lengths of a composite index.
  #[prost(int64, repeated, tag = "2")]
  pub prefix_length_li: Vec<i64>,
}

/// Column statistics request.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeColumnsReq {
  /// Maximum histogram buckets.
  #[prost(int64, tag = "1")]
  pub bucket_size: i64,
  /// Rows sampled per range.
  #[prost(int64, tag = "2")]
  pub sample_size: i64,
  /// Sketch capacity in bytes.
  #[prost(int64, tag = "3")]
  pub sketch_size: i64,
  /// Metadata of the analyzed columns.
  #[prost(message, repeated, tag = "4")]
  pub column_info_li: Vec<ColumnInfo>,
  /// CMSketch depth.
  #[prost(int32, optional, tag = "5")]
  pub cmsketch_depth: Option<i32>,
  /// CMSketch width.
  #[prost(int32, optional, tag = "6")]
  pub cmsketch_width: Option<i32>,
  /// Primary key column identifiers.
  #[prost(int64, repeated, tag = "7")]
  pub primary_column_id_li: Vec<i64>,
  /// Statistics version.
  #[prost(int32, optional, tag = "8")]
  pub version: Option<i32>,
  /// Prefix columns of a composite primary key.
  #[prost(int64, repeated, tag = "9")]
  pub primary_prefix_column_id_li: Vec<i64>,
  /// Column groups analyzed together.
  #[prost(message, repeated, tag = "10")]
  pub column_group_li: Vec<AnalyzeColumnGroup>,
  /// Fraction of rows sampled from storage.
  #[prost(double, optional, tag = "11")]
  pub sample_rate: Option<f64>,
}

/// Index statistics request.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeIndexReq {
  /// Maximum histogram buckets.
  #[prost(int64, tag = "1")]
  pub bucket_size: i64,
  /// Number of columns in the index.
  #[prost(int32, tag = "2")]
  pub num_column: i32,
  /// CMSketch depth.
  #[prost(int32, optional, tag = "3")]
  pub cmsketch_depth: Option<i32>,
  /// CMSketch width.
  #[prost(int32, optional, tag = "4")]
  pub cmsketch_width: Option<i32>,
  /// Rows sampled per range.
  #[prost(int64, tag = "5")]
  pub sample_size: i64,
  /// Sketch capacity in bytes.
  #[prost(int64, tag = "6")]
  pub sketch_size: i64,
  /// Maximum top-N entries.
  #[prost(int32, optional, tag = "7")]
  pub top_n_size: Option<i32>,
  /// Statistics version.
  #[prost(int32, optional, tag = "8")]
  pub version: Option<i32>,
}

/// Request of one `REQ_TYPE_ANALYZE` call.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeReq {
  /// Statistics kind.
  #[prost(enumeration = "AnalyzeType", tag = "1")]
  pub tp: i32,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "2")]
  pub start_ts_fallback: u64,
  /// Execution flags.
  #[prost(uint64, tag = "3")]
  pub flag: u64,
  /// Time zone offset in seconds.
  #[prost(int64, tag = "4")]
  pub time_zone_offset: i64,
  /// Index statistics payload.
  #[prost(message, optional, boxed, tag = "5")]
  pub idx_req: Option<Box<AnalyzeIndexReq>>,
  /// Column statistics payload.
  #[prost(message, optional, boxed, tag = "6")]
  pub col_req: Option<Box<AnalyzeColumnsReq>>,
}

/// One histogram bucket.
#[derive(Clone, PartialEq, Message)]
pub struct Bucket {
  /// Number of rows in the bucket.
  #[prost(int64, tag = "1")]
  pub count: i64,
  /// Inclusive lower bound.
  #[prost(bytes = "vec", tag = "2")]
  pub lower_bound: Vec<u8>,
  /// Inclusive upper bound.
  #[prost(bytes = "vec", tag = "3")]
  pub upper_bound: Vec<u8>,
  /// Repeated occurrences of the upper bound.
  #[prost(int64, tag = "4")]
  pub repeat: i64,
  /// Distinct values in the bucket.
  #[prost(int64, optional, tag = "5")]
  pub ndv: Option<i64>,
}

/// Equi-depth histogram of one column.
#[derive(Clone, PartialEq, Message)]
pub struct Histogram {
  /// Number of distinct values.
  #[prost(int64, tag = "1")]
  pub ndv: i64,
  /// Histogram buckets.
  #[prost(message, repeated, tag = "2")]
  pub bucket_li: Vec<Bucket>,
}

/// Flajolet-Martin sketch used to estimate distinct values.
#[derive(Clone, PartialEq, Message)]
pub struct FmSketch {
  /// Bit mask of the sketch.
  #[prost(uint64, tag = "1")]
  pub mask: u64,
  /// Hashed values.
  #[prost(uint64, repeated, tag = "2")]
  pub hashset_li: Vec<u64>,
}

/// One row of a count-min sketch.
#[derive(Clone, PartialEq, Message)]
pub struct CmSketchRow {
  /// Counters of the row.
  #[prost(uint32, repeated, tag = "1")]
  pub counter_li: Vec<u32>,
}

/// One heavy hitter tracked by a count-min sketch.
#[derive(Clone, PartialEq, Message)]
pub struct CmSketchTopN {
  /// Encoded value.
  #[prost(bytes = "vec", tag = "1")]
  pub data: Vec<u8>,
  /// Observed count.
  #[prost(uint64, tag = "2")]
  pub count: u64,
}

/// Count-min sketch of one column.
#[derive(Clone, PartialEq, Message)]
pub struct CmSketch {
  /// Sketch rows.
  #[prost(message, repeated, tag = "1")]
  pub row_li: Vec<CmSketchRow>,
  /// Heavy hitters.
  #[prost(message, repeated, tag = "2")]
  pub top_n_li: Vec<CmSketchTopN>,
  /// Value returned for absent entries.
  #[prost(uint64, tag = "3")]
  pub default_value: u64,
}

/// Samples collected for one column.
#[derive(Clone, PartialEq, Message)]
pub struct SampleCollector {
  /// Collected samples.
  #[prost(bytes = "vec", repeated, tag = "1")]
  pub sample_li: Vec<Vec<u8>>,
  /// Number of null values.
  #[prost(int64, tag = "2")]
  pub null_count: i64,
  /// Number of rows.
  #[prost(int64, tag = "3")]
  pub count: i64,
  /// Distinct value sketch.
  #[prost(message, optional, boxed, tag = "4")]
  pub fm_sketch: Option<Box<FmSketch>>,
  /// Frequency sketch.
  #[prost(message, optional, boxed, tag = "5")]
  pub cm_sketch: Option<Box<CmSketch>>,
  /// Total encoded size of the samples.
  #[prost(int64, optional, tag = "6")]
  pub total_size: Option<i64>,
}

/// One sampled row.
#[derive(Clone, PartialEq, Message)]
pub struct RowSample {
  /// Encoded column values.
  #[prost(bytes = "vec", repeated, tag = "1")]
  pub row_li: Vec<Vec<u8>>,
  /// Sampling weight.
  #[prost(int64, tag = "2")]
  pub weight: i64,
}

/// Row samples collected for a table.
#[derive(Clone, PartialEq, Message)]
pub struct RowSampleCollector {
  /// Collected rows.
  #[prost(message, repeated, tag = "1")]
  pub sample_li: Vec<RowSample>,
  /// Null counts per column.
  #[prost(int64, repeated, tag = "2")]
  pub null_count_li: Vec<i64>,
  /// Number of sampled rows.
  #[prost(int64, tag = "3")]
  pub count: i64,
  /// Distinct value sketches per column.
  #[prost(message, repeated, tag = "4")]
  pub fm_sketch_li: Vec<FmSketch>,
  /// Total encoded size per column.
  #[prost(int64, repeated, tag = "5")]
  pub total_size_li: Vec<i64>,
}

/// Result of column statistics collection.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeColumnsResp {
  /// Sample collectors per column.
  #[prost(message, repeated, tag = "1")]
  pub collector_li: Vec<SampleCollector>,
  /// Histogram of the primary key when it is the handle.
  #[prost(message, optional, boxed, tag = "2")]
  pub pk_hist: Option<Box<Histogram>>,
  /// Row sample collector.
  #[prost(message, optional, boxed, tag = "3")]
  pub row_collector: Option<Box<RowSampleCollector>>,
}

/// Result of index statistics collection.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeIndexResp {
  /// Index histogram.
  #[prost(message, optional, boxed, tag = "1")]
  pub hist: Option<Box<Histogram>>,
  /// Index count-min sketch.
  #[prost(message, optional, boxed, tag = "2")]
  pub cms: Option<Box<CmSketch>>,
  /// Index sample collector.
  #[prost(message, optional, boxed, tag = "3")]
  pub collector: Option<Box<SampleCollector>>,
}
